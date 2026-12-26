import { deepStrictEqual, ok, rejects, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { test, type TestContext } from 'node:test'
import { type Callback } from '../../../src/apis/definitions.ts'
import { type Base, kApis, kFeatures, kGetApi, kListApis } from '../../../src/clients/base/base.ts'
import {
  type ApiVersionContext,
  type ConnectionDiagnosticEvent,
  connectionsApiChannel,
  EndTxnId,
  FetchIsolationLevels,
  type Message,
  MessagesStreamModes,
  MultipleErrors,
  protocolAPIsById,
  stringDeserializers,
  stringSerializers
} from '../../../src/index.ts'
import { kInstance } from '../../../src/symbols.ts'
import { createConsumer, createProducer, createTopic, mockMethod, mockUnavailableAPI, waitFor } from '../../helpers.ts'

// The requests which the client writes from now on, as "Name vVersion"
function recordRequests (t: TestContext, client: Base<any>): string[] {
  const requests: string[] = []

  function onStart (context: ConnectionDiagnosticEvent<{ operation: string; apiKey: number; apiVersion: number }>) {
    if (context.operation === 'send' && context.connection.ownerId === client[kInstance]) {
      requests.push(`${protocolAPIsById[context.apiKey]} v${context.apiVersion}`)
    }
  }

  connectionsApiChannel.start.subscribe(onStart as (message: unknown) => void)
  t.after(() => connectionsApiChannel.start.unsubscribe(onStart as (message: unknown) => void))

  return requests
}

// The highest version of each of the given requests
function versions (requests: string[], ...names: string[]): Record<string, number> {
  const found: Record<string, number> = {}

  for (const request of requests) {
    const [name, version] = request.split(' v')

    if (names.includes(name)) {
      found[name] = Math.max(found[name] ?? -1, Number(version))
    }
  }

  return found
}

function featuresOf (client: Base<any>): Map<string, number> | undefined {
  return client[kFeatures]
}

async function supportsTransactionsV2 (t: TestContext): Promise<boolean> {
  const probe = createProducer(t)
  await probe.listApis()
  return (probe[kFeatures]?.get('transaction.version') ?? 0) >= 2
}

function createTransactionalProducer (t: TestContext, options: Record<string, unknown> = {}) {
  return createProducer<string, string, string, string>(t, {
    idempotent: true,
    transactionalId: randomUUID(),
    serializers: stringSerializers,
    ...options
  })
}

// Reads the values of a topic as a read committed consumer sees them, until there are as many as expected
async function readCommitted (t: TestContext, topic: string, expected: number): Promise<string[]> {
  const consumer = createConsumer<string, string, string, string>(t, { deserializers: stringDeserializers })
  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxWaitTime: 500,
    isolationLevel: FetchIsolationLevels.READ_COMMITTED
  })

  const values: string[] = []
  const timeout = setTimeout(() => stream.close(), 15000)

  for await (const message of stream) {
    values.push(message.value)

    if (values.length === expected) {
      break
    }
  }

  clearTimeout(timeout)
  await stream.close()

  return values.sort()
}

// EndTxn below v5 keeps the producer on the first version of the transaction protocol
const transactionsV1ApiVersions = { [EndTxnId]: (context: ApiVersionContext) => Math.min(context.candidateVersion, 4) }

test('transactions let the brokers add the partitions when they support the second version of the protocol', async t => {
  if (!(await supportsTransactionsV2(t))) {
    t.skip('the brokers do not support the second version of the transaction protocol')
    return
  }

  const topic = await createTopic(t, true, 3)
  const producer = createTransactionalProducer(t)
  const requests = recordRequests(t, producer)

  const transaction = await producer.beginTransaction()
  const { producerId, producerEpoch } = producer

  await transaction.send({ messages: [0, 1, 2].map(partition => ({ topic, partition, value: `first-${partition}` })) })
  await transaction.send({ messages: [{ topic, partition: 0, value: 'second-0' }] })
  await transaction.commit()

  deepStrictEqual(versions(requests, 'AddPartitionsToTxn', 'Produce', 'EndTxn'), { Produce: 12, EndTxn: 5 })
  strictEqual(producer.producerId, producerId)
  strictEqual(producer.producerEpoch, producerEpoch! + 1)

  deepStrictEqual(await readCommitted(t, topic, 4), ['first-0', 'first-1', 'first-2', 'second-0'])
})

test('aborted transactions of the second version of the protocol are not visible to read committed consumers', async t => {
  if (!(await supportsTransactionsV2(t))) {
    t.skip('the brokers do not support the second version of the transaction protocol')
    return
  }

  const topic = await createTopic(t, true, 3)
  const producer = createTransactionalProducer(t)

  for (const action of ['commit', 'abort', 'commit'] as const) {
    const transaction = await producer.beginTransaction()
    await transaction.send({ messages: [0, 1, 2].map(partition => ({ topic, partition, value: `${action}-${partition}` })) })
    await transaction[action]()
  }

  // Wait for one more committed record, so that a leaked aborted record would be read before the end
  const last = await producer.beginTransaction()
  await last.send({ messages: [{ topic, partition: 0, value: 'last' }] })
  await last.commit()

  deepStrictEqual(await readCommitted(t, topic, 7), [
    'commit-0',
    'commit-0',
    'commit-1',
    'commit-1',
    'commit-2',
    'commit-2',
    'last'
  ])
})

test('the second version of the protocol commits the offsets of a consumer without AddOffsetsToTxn', async t => {
  if (!(await supportsTransactionsV2(t))) {
    t.skip('the brokers do not support the second version of the transaction protocol')
    return
  }

  const input = await createTopic(t, true)
  const output = await createTopic(t, true)

  const seeder = createProducer<string, string, string, string>(t, { serializers: stringSerializers })
  await seeder.send({ messages: [0, 1, 2, 3, 4].map(i => ({ topic: input, partition: 0, value: `input-${i}` })) })

  const consumer = createConsumer<string, string, string, string>(t, {
    autocommit: false,
    deserializers: stringDeserializers
  })
  const stream = await consumer.consume({ topics: [input], mode: MessagesStreamModes.EARLIEST, maxWaitTime: 500 })

  const producer = createTransactionalProducer(t)
  const requests = recordRequests(t, producer)

  const committed = await producer.beginTransaction()
  await committed.addConsumer(consumer)

  const consumed: Message<string, string, string, string>[] = []
  for await (const message of stream) {
    consumed.push(message)

    if (consumed.length === 5) {
      break
    }
  }

  for (const message of consumed) {
    await committed.send({ messages: [{ topic: output, value: message.value.replace('input', 'output') }] })
    await committed.addOffset(message)
  }

  await committed.commit()

  deepStrictEqual(versions(requests, 'AddOffsetsToTxn', 'TxnOffsetCommit', 'EndTxn'), { TxnOffsetCommit: 5, EndTxn: 5 })

  await waitFor(
    async () => {
      const offsets = await consumer.listCommittedOffsets({ topics: [{ topic: input, partitions: [0] }] })
      deepStrictEqual(offsets.get(input), [5n])
    },
    { timeout: 10000 }
  )

  // The offsets of an aborted transaction are not committed
  const aborted = await producer.beginTransaction()
  await aborted.addConsumer(consumer)
  await aborted.addOffset(consumed[4])
  await aborted.addOffset({ ...consumed[4], offset: 9n })
  await aborted.abort()

  const offsets = await consumer.listCommittedOffsets({ topics: [{ topic: input, partitions: [0] }] })
  deepStrictEqual(offsets.get(input), [5n])

  deepStrictEqual(await readCommitted(t, output, 5), ['output-0', 'output-1', 'output-2', 'output-3', 'output-4'])
})

test('every transaction of the second version of the protocol ends with a new producer epoch', async t => {
  if (!(await supportsTransactionsV2(t))) {
    t.skip('the brokers do not support the second version of the transaction protocol')
    return
  }

  const topic = await createTopic(t, true, 2)
  const producer = createTransactionalProducer(t)

  let committed = 0
  let previous: number | undefined
  let producerId: bigint | undefined

  for (let i = 0; i < 20; i++) {
    const transaction = await producer.beginTransaction()

    if (typeof previous === 'number') {
      strictEqual(producer.producerEpoch, previous + 1)
      strictEqual(producer.producerId, producerId)
    }

    previous = producer.producerEpoch
    producerId = producer.producerId

    await transaction.send({ messages: [{ topic, partition: i % 2, value: `value-${i}` }] })

    // Every third transaction is aborted
    if (i % 3 === 2) {
      await transaction.abort()
    } else {
      await transaction.commit()
      committed++
    }
  }

  strictEqual(producer.producerEpoch, previous! + 1)
  strictEqual((await readCommitted(t, topic, committed)).length, committed)
})

test('a producer fenced by a newer one with the same transactional ID cannot complete its transaction', async t => {
  const topic = await createTopic(t, true)
  const transactionalId = randomUUID()

  const zombie = createTransactionalProducer(t, { transactionalId, retries: 0 })
  const stale = await zombie.beginTransaction()
  await stale.send({ messages: [{ topic, partition: 0, value: 'zombie' }] })

  // Initializing the new producer aborts the transaction of the old one and fences it
  const producer = createTransactionalProducer(t, { transactionalId })
  const transaction = await producer.beginTransaction()
  await transaction.send({ messages: [{ topic, partition: 0, value: 'current' }] })

  await rejects(() => stale.send({ messages: [{ topic, partition: 0, value: 'zombie-again' }] }))
  await rejects(() => stale.commit())

  await transaction.commit()

  deepStrictEqual(await readCommitted(t, topic, 1), ['current'])
})

test('transactions use the first version of the protocol when the brokers have not finalized the second', async t => {
  const topic = await createTopic(t, true, 2)
  const producer = createTransactionalProducer(t)
  const requests = recordRequests(t, producer)

  // As reported by a cluster which does not support it
  producer[kFeatures] = new Map()

  const transaction = await producer.beginTransaction()
  const { producerId, producerEpoch } = producer

  await transaction.send({ messages: [0, 1].map(partition => ({ topic, partition, value: `value-${partition}` })) })
  await transaction.commit()

  const sent = versions(requests, 'AddPartitionsToTxn', 'Produce', 'EndTxn')
  ok('AddPartitionsToTxn' in sent)
  ok(sent.Produce <= 11)
  ok(sent.EndTxn <= 4)
  strictEqual(producer.producerId, producerId)
  strictEqual(producer.producerEpoch, producerEpoch)

  deepStrictEqual(await readCommitted(t, topic, 2), ['value-0', 'value-1'])
})

test('the apiVersions option can keep transactions on the first version of the protocol', async t => {
  const input = await createTopic(t, true)
  const output = await createTopic(t, true)

  const seeder = createProducer<string, string, string, string>(t, { serializers: stringSerializers })
  await seeder.send({ messages: [{ topic: input, partition: 0, value: 'input' }] })

  const consumer = createConsumer<string, string, string, string>(t, {
    autocommit: false,
    deserializers: stringDeserializers
  })
  const stream = await consumer.consume({ topics: [input], mode: MessagesStreamModes.EARLIEST, maxWaitTime: 500 })
  const [message] = (await once(stream, 'data')) as [Message<string, string, string, string>]

  const producer = createTransactionalProducer(t, { apiVersions: transactionsV1ApiVersions })
  const requests = recordRequests(t, producer)

  const transaction = await producer.beginTransaction()
  const { producerId, producerEpoch } = producer

  await transaction.send({ messages: [{ topic: output, partition: 0, value: 'output' }] })
  await transaction.addConsumer(consumer)
  await transaction.addOffset(message)
  await transaction.commit()

  const sent = versions(requests, 'AddPartitionsToTxn', 'AddOffsetsToTxn', 'Produce', 'TxnOffsetCommit', 'EndTxn')
  ok('AddPartitionsToTxn' in sent)
  ok('AddOffsetsToTxn' in sent)
  ok(sent.Produce <= 11)
  ok(sent.TxnOffsetCommit <= 4)
  ok(sent.EndTxn <= 4)
  strictEqual(producer.producerId, producerId)
  strictEqual(producer.producerEpoch, producerEpoch)

  deepStrictEqual(await readCommitted(t, output, 1), ['output'])
  await waitFor(
    async () => {
      const offsets = await consumer.listCommittedOffsets({ topics: [{ topic: input, partitions: [0] }] })
      deepStrictEqual(offsets.get(input), [1n])
    },
    { timeout: 10000 }
  )
})

test('the producer uses the producer ID and epoch returned by EndTxn', async t => {
  const topic = await createTopic(t, true)
  const producer = createTransactionalProducer(t)

  const transaction = await producer.beginTransaction()
  await transaction.send({ messages: [{ topic, partition: 0, value: 'value' }] })

  // As when the epoch is exhausted and the coordinator moves to a new producer ID
  mockMethod(
    producer,
    kGetApi,
    () => true,
    null,
    undefined,
    (original, name: string, callback: Callback<unknown>, maxVersion?: number) => {
      if (name !== 'EndTxn') {
        original(name, callback, maxVersion)
        return true
      }

      callback(null, (...args: unknown[]) => {
        const apiCallback = args.at(-1) as Callback<unknown>
        apiCallback(null, { throttleTimeMs: 0, errorCode: 0, producerId: 1234n, producerEpoch: 0 })
      })

      return false
    }
  )

  await transaction.commit()

  strictEqual(producer.producerId, 1234n)
  strictEqual(producer.producerEpoch, 0)
  strictEqual(producer.transaction, undefined)
})

test('beginTransaction should fail when the transaction protocol cannot be detected', async t => {
  const producer = createTransactionalProducer(t)

  mockMethod(producer, kListApis)

  await rejects(
    () => producer.beginTransaction(),
    error => {
      ok(error instanceof MultipleErrors)
      return true
    }
  )

  strictEqual(producer.transaction, undefined)

  // Nothing was decided, so the next attempt detects it again. The transaction is empty: the first version of the
  // protocol refuses to end it, so it is only cancelled.
  const transaction = await producer.beginTransaction()
  strictEqual(producer.transaction, transaction)
  await transaction.cancel()
})

test('beginTransaction should fail when the APIs of the second version cannot be loaded', async t => {
  if (!(await supportsTransactionsV2(t))) {
    t.skip('the brokers do not support the second version of the transaction protocol')
    return
  }

  const producer = createTransactionalProducer(t)

  mockUnavailableAPI(producer, 'TxnOffsetCommit')

  await rejects(
    () => producer.beginTransaction(),
    error => {
      ok(error instanceof MultipleErrors)
      strictEqual((error as Error).message, 'Detecting the transaction protocol failed.')
      return true
    }
  )
})

test('a producer whose APIs were set without ApiVersions asks the brokers for the features', async t => {
  const topic = await createTopic(t, true)
  const probe = createProducer(t)
  const producer = createTransactionalProducer(t)

  producer[kApis] = await probe.listApis()
  strictEqual(featuresOf(producer), undefined)

  const transaction = await producer.beginTransaction()
  await transaction.send({ messages: [{ topic, partition: 0, value: 'value' }] })
  await transaction.commit()

  ok(featuresOf(producer) instanceof Map)
  deepStrictEqual(await readCommitted(t, topic, 1), ['value'])
})
