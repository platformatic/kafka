import { deepStrictEqual, ok, rejects, strictEqual } from 'node:assert'
import { EventEmitter, once } from 'node:events'
import { test, type TestContext } from 'node:test'
import { setImmediate, setTimeout } from 'node:timers/promises'
import * as Prometheus from 'prom-client'
import type { FetchResponse, FetchResponsePartition } from '../../../src/apis/consumer/fetch-v17.ts'
import type { Callback } from '../../../src/apis/definitions.ts'
import { kCreateConnectionPool, kPrometheus } from '../../../src/clients/base/base.ts'
import { partitionKey } from '../../../src/clients/consumer/utils.ts'
import type { Metrics } from '../../../src/clients/metrics.ts'
import {
  consumerReceivesChannel,
  defaultBatchSize,
  DeserializationErrorActions,
  IS_CONTROL,
  IS_LOG_APPEND_TIME,
  MessagesStream,
  MessagesStreamFallbackModes,
  MessagesStreamModes,
  noopCallback,
  ResponseError,
  UserError,
  type CommitOptions,
  type ConsumeOptions,
  type Consumer,
  type FetchOptions,
  type GroupAssignment,
  type KafkaRecord,
  type Message,
  type MessagesBatch,
  type RecordsBatch,
  TimestampTypes
} from '../../../src/index.ts'
import { MultipleErrors, NetworkError } from '../../../src/errors.ts'
import { kForgetRevokedPartitions, kGetFetchNode, kResumeFetch, kRevokingPartitions } from '../../../src/symbols.ts'
import { createConsumer, createProducer, createTopic } from '../../helpers.ts'

const topic = 'test-topic'
const topicId = 'test-topic-id'

type BatchStream = MessagesStream<Buffer, Buffer, Buffer, Buffer, MessagesBatch>
type TestConsumeOptions = ConsumeOptions<Buffer, Buffer, Buffer, Buffer>
type TestFetchOptions = FetchOptions<Buffer, Buffer, Buffer, Buffer>
interface ReceiveTrace {
  raw: KafkaRecord
}

function recordBatch (firstOffset: number, count: number, attributes = 0, partitionLeaderEpoch = 4): RecordsBatch {
  return {
    firstOffset: BigInt(firstOffset),
    length: 0,
    partitionLeaderEpoch,
    magic: 2,
    crc: 0,
    attributes,
    lastOffsetDelta: count - 1,
    firstTimestamp: 10n,
    maxTimestamp: 10n,
    producerId: -1n,
    producerEpoch: -1,
    firstSequence: -1,
    records: Array.from({ length: count }, (_, offsetDelta) => ({
      length: 0,
      attributes: 0,
      offsetDelta,
      timestampDelta: 0n,
      key: null,
      value: Buffer.from(String(firstOffset + offsetDelta)),
      headers: []
    }))
  }
}

function partitionResponse (partitionIndex: number, ...records: RecordsBatch[]): FetchResponsePartition {
  return {
    partitionIndex,
    errorCode: 0,
    highWatermark: 0n,
    lastStableOffset: 0n,
    logStartOffset: 0n,
    abortedTransactions: null,
    preferredReadReplica: -1,
    records
  }
}

class FakeConsumer extends EventEmitter {
  [kPrometheus]: Metrics | undefined
  assignments: GroupAssignment[]
  topics: Pick<Consumer['topics'], 'current'>
  groupId: string
  memberId: string
  generationId: number
  coordinatorId: number
  leaders: number[]
  committedOffsets: bigint[]
  commits: CommitOptions['offsets']
  fetches: TestFetchOptions[]
  responses: FetchResponsePartition[][]

  constructor () {
    super()
    this.assignments = [{ topic, partitions: [0, 1] }]
    this.topics = { current: [topic] }
    this.groupId = 'test-group'
    this.memberId = 'test-member'
    this.generationId = 1
    this.coordinatorId = 1
    this.leaders = [1, 1]
    this.committedOffsets = [0n, 0n]
    this.commits = []
    this.fetches = []
    this.responses = []
    this[kPrometheus] = undefined
  }

  [kGetFetchNode] (_metadata: unknown, _topic: string, partition: number) {
    return this.leaders[partition]
  }

  [kCreateConnectionPool] () {
    return {
      close (callback: Callback<void>) {
        callback(null)
      }
    }
  }

  metadata (_options: unknown, callback: Callback<unknown>) {
    const partitions = this.leaders.map(leader => ({ leader, leaderEpoch: 7 }))
    callback(null, { topics: new Map([[topic, { id: topicId, partitions }]]) })
  }

  listOffsets (_options: unknown, callback: Callback<unknown>) {
    callback(null, new Map([[topic, [0n, 0n]]]))
  }

  listCommittedOffsets (_options: unknown, callback: Callback<unknown>) {
    callback(null, new Map([[topic, this.committedOffsets]]))
  }

  fetch (options: TestFetchOptions, callback: Callback<FetchResponse>) {
    this.fetches.push(options)
    const partitions = this.responses.shift()
    const delay = partitions ? setImmediate() : setTimeout(5)
    delay.then(() =>
      callback(null, {
        throttleTimeMs: 0,
        errorCode: 0,
        sessionId: 0,
        responses: [{ topicId, partitions: partitions ?? [] }]
      }))
  }

  isActive () {
    return true
  }

  commit ({ offsets }: CommitOptions, callback: Callback<void>) {
    this.commits.push(...offsets)
    callback(null)
  }
}

function createStream (t: TestContext, fake: FakeConsumer, overrides: Partial<TestConsumeOptions> = {}): BatchStream {
  const stream: BatchStream = new MessagesStream(fake as unknown as Consumer, {
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    autocommit: false,
    batch: 2,
    ...overrides
  })
  t.after(() => {
    stream.destroy()
  })
  return stream
}

function readBatches (stream: BatchStream, count: number): Promise<MessagesBatch[]> {
  const { promise, resolve, reject } = Promise.withResolvers<MessagesBatch[]>()
  const batches: MessagesBatch[] = []
  const onData = (batch: MessagesBatch) => {
    batches.push(batch)
    if (batches.length === count) {
      stream.pause()
      stream.removeListener('data', onData)
      stream.removeListener('error', reject)
      resolve(batches)
    }
  }
  stream.once('error', reject)
  stream.on('data', onData)
  stream.resume()
  return promise
}

for (const batch of [100, true] as const) {
  test(`batch: ${batch} splits a partition across wire record batches`, async t => {
    const fake = new FakeConsumer()
    fake.responses.push([
      partitionResponse(0, recordBatch(0, 75), recordBatch(75, 175, 0, 5)),
      partitionResponse(1, recordBatch(0, 2))
    ])
    const stream = createStream(t, fake, { batch, maxFetches: 1 })
    const batches = await Array.fromAsync(stream)
    deepStrictEqual(
      batches.map(b => [b.partition, b.messages.length, b.firstOffset, b.lastOffset, b.leaderEpoch]),
      [
        [0, defaultBatchSize, 0n, 99n, 5],
        [0, 100, 100n, 199n, 5],
        [0, 50, 200n, 249n, 5],
        [1, 2, 0n, 1n, 4]
      ]
    )
    for (const batch of batches) {
      strictEqual(batch.topic, topic)
      for (const message of batch.messages) {
        strictEqual(message.partition, batch.partition)
        strictEqual(message.commit, noopCallback)
      }
    }
    strictEqual(fake.fetches.length, 1)
  })
}

for (const batch of [false, 2] as const) {
  for (const partitions of [1, 2]) {
    test(`a suspended delivery resumes from its batch (batch: ${batch}, partitions: ${partitions})`, async t => {
      const fake = new FakeConsumer()
      const count = 200
      let clock = 0
      const visits: Set<number>[] = []
      const responses = Array.from({ length: partitions }, (_, partition) => {
        const batches = Array.from({ length: count }, (_, offset) => {
          const seen = new Set<number>()
          visits.push(seen)

          // Count deliveries which inspect a batch, rather than relying on timing.
          return new Proxy(recordBatch(offset, 1), {
            get (target, property, receiver) {
              seen.add(clock)
              return Reflect.get(target, property, receiver)
            }
          })
        })

        return partitionResponse(partition, ...batches)
      })
      fake.responses.push(responses)

      // maxFetches also limits the readable buffer to a single item.
      const stream = createStream(t, fake, { batch, maxFetches: 1 })
      const received: Array<[number, bigint]> = []
      for await (const item of stream) {
        const messages = batch === false ? [item as unknown as Message] : item.messages
        received.push(...messages.map(message => [message.partition, message.offset] as [number, bigint]))
        clock++
      }

      // Maintenance releases keep delivering every partition in order, without taking turns.
      deepStrictEqual(received, Array.from({ length: partitions }, (_, partition) =>
        Array.from({ length: count }, (_, offset) => [partition, BigInt(offset)])).flat())

      const walked = Math.max(...visits.map(seen => seen.size))
      ok(walked <= 4, `a batch was inspected by ${walked} deliveries`)
      strictEqual(fake.fetches.length, 1)
    })
  }

  test(`a suspended delivery does not reuse a revoked partition cursor (batch: ${batch})`, async t => {
    const fake = new FakeConsumer()
    const revoking = new Set<string>()
    Object.assign(fake, { [kRevokingPartitions]: revoking })
    fake.responses.push([0, 1].map(partition =>
      partitionResponse(partition, ...Array.from({ length: 20 }, (_, offset) => recordBatch(offset, 1)))))

    const stream = createStream(t, fake, { batch, maxFetches: 1 })
    const received: bigint[] = []
    for await (const item of stream) {
      const messages = batch === false ? [item as unknown as Message] : item.messages
      for (const message of messages) {
        if (message.partition === 0 && message.offset >= 6n) {
          // Skip the suspended partition while its cursor points past the first batch.
          revoking.add(partitionKey(topic, 0))
        } else if (message.partition === 1) {
          received.push(message.offset)
        }
      }
    }

    ok(revoking.has(partitionKey(topic, 0)))
    deepStrictEqual(received, Array.from({ length: 20 }, (_, offset) => BigInt(offset)))
    strictEqual(fake.fetches.length, 1)
  })

  test(`a suspended delivery preserves control batches and offset gaps (batch: ${batch})`, async t => {
    const fake = new FakeConsumer()
    fake.responses.push([
      partitionResponse(
        0,
        recordBatch(0, 3),
        recordBatch(3, 1, IS_CONTROL),
        recordBatch(4, 1),
        // Compaction removed offsets 5 through 9 and offset 11.
        { ...recordBatch(10, 3), records: recordBatch(10, 3).records.filter(record => record.offsetDelta !== 1) },
        recordBatch(13, 1, IS_CONTROL),
        recordBatch(14, 2),
        recordBatch(16, 1, IS_CONTROL)
      )
    ], [])
    const stream = createStream(t, fake, { batch, maxFetches: 2 })
    const received: bigint[] = []

    for await (const item of stream) {
      const messages = batch === false ? [item as unknown as Message] : item.messages
      received.push(...messages.map(message => message.offset))
      await item.commit()
    }

    deepStrictEqual(received, [0n, 1n, 2n, 4n, 10n, 12n, 14n, 15n])
    deepStrictEqual(
      fake.fetches[1].topics.flatMap(topic => topic.partitions).map(({ partition, fetchOffset }) => [partition, fetchOffset]),
      [[0, 17n], [1, 0n]]
    )
    strictEqual(fake.commits.at(-1)?.offset, batch === false ? 16n : 17n)
  })
}

test('a delivery suspended with a larger buffer resumes from its batch', async t => {
  const fake = new FakeConsumer()
  const count = 256
  let clock = 0
  const visits: Set<number>[] = []
  fake.responses.push([0, 1].map(partition =>
    partitionResponse(partition, ...Array.from({ length: count }, (_, offset) => {
      const seen = new Set<number>()
      visits.push(seen)

      // Count visits across deliveries rather than relying on timing.
      return new Proxy(recordBatch(offset, 1), {
        get (target, property, receiver) {
          seen.add(clock)
          return Reflect.get(target, property, receiver)
        }
      })
    }))))
  const stream = createStream(t, fake, { batch: false, highWaterMark: 64 })

  const received: Array<[number, bigint]> = []
  for await (const message of stream as unknown as AsyncIterable<Message>) {
    received.push([message.partition, message.offset])
    clock++
    if (received.length === count * 2) {
      break
    }
  }

  // Maintenance releases finish each partition before delivering the next one.
  deepStrictEqual(received, [0, 1].flatMap(partition =>
    Array.from({ length: count }, (_, offset) => [partition, BigInt(offset)])))

  const walked = Math.max(...visits.map(seen => seen.size))
  ok(walked <= 4, `a batch was inspected by ${walked} deliveries`)
})

test('batch mode converts the message high-water mark unless maxFetches overrides it', t => {
  const fake = new FakeConsumer()
  for (const [options, expected] of [
    [{ batch: 100 }, 11],
    [{ batch: true, highWaterMark: 50 }, 1],
    [{ batch: 7, highWaterMark: 50 }, 8],
    [{ batch: 10, maxFetches: 3 }, 3],
    [{ batch: undefined, maxFetches: 3 }, 3],
    [{ batch: false }, 1024]
  ] as const) {
    strictEqual(createStream(t, fake, options).readableHighWaterMark, expected)
  }
})

test('batch commit uses the next delivered offset or the end of the fetch', async t => {
  const fake = new FakeConsumer()
  fake.responses.push([partitionResponse(0, recordBatch(0, 5), recordBatch(5, 1, IS_CONTROL))])
  const stream = createStream(t, fake, { maxFetches: 1 })
  const batches = await Array.fromAsync(stream)
  await batches[0].messages[0].commit()
  deepStrictEqual(fake.commits, [])
  for (const batch of batches) {
    await batch.commit()
  }
  deepStrictEqual(
    fake.commits,
    [2n, 4n, 6n].map(offset => ({ topic, partition: 0, offset, leaderEpoch: 7 }))
  )
  strictEqual(batches[2].lastOffset, 4n)
})

test('batch autocommit advances past control records and batch.commit is a no-op', async t => {
  const fake = new FakeConsumer()
  fake.responses.push([
    partitionResponse(0, recordBatch(0, 2), recordBatch(2, 1, IS_CONTROL)),
    partitionResponse(1, recordBatch(0, 1, IS_CONTROL))
  ])
  const stream = createStream(t, fake, { autocommit: true, maxFetches: 1 })
  const batches = await Array.fromAsync(stream)
  strictEqual(batches.length, 1)
  strictEqual(batches[0].commit, noopCallback)
  strictEqual(batches[0].messages[0].commit, noopCallback)
  deepStrictEqual(
    fake.commits.map(commit => [commit.partition, commit.offset]),
    [[0, 3n], [1, 1n]]
  )
})

test('destroying a batch stream does not autocommit an unfinished partition', async t => {
  const fake = new FakeConsumer()
  fake.responses.push([partitionResponse(0, recordBatch(0, 5))])
  const stream = createStream(t, fake, { autocommit: true })
  const closed = once(stream, 'close')
  stream.once('data', () => stream.destroy())
  await closed
  deepStrictEqual(fake.commits, [])
})

for (const action of [DeserializationErrorActions.SKIP, DeserializationErrorActions.CONTINUE]) {
  test(`${action} excludes failed batch records but keeps their error context commit`, async t => {
    const fake = new FakeConsumer()
    fake.responses.push([partitionResponse(0, recordBatch(0, 4))])
    const committed = Promise.withResolvers<void>()
    const stream = createStream(t, fake, {
      maxFetches: 1,
      deserializers: {
        value (value) {
          if (value?.toString() === '2') {
            throw Error('Invalid test record')
          }
          return value
        }
      },
      onDeserializationError (context) {
        strictEqual(context.offset, 2n)
        committed.resolve(context.commit())
        // The error handler can commit before the preceding batch is pushed.
        deepStrictEqual(fake.commits.map(commit => commit.offset), [3n])
        return action
      }
    })
    const [first, last] = await Array.fromAsync(stream)
    deepStrictEqual(
      [first, last].map(b => b.messages.map(m => m.offset)),
      [[0n, 1n], [3n]]
    )
    await committed.promise
  })
}

// Consumes a stream in either mode and returns its messages
async function consumeMessages (stream: BatchStream): Promise<Message[]> {
  const items: Array<Message | MessagesBatch> = await Array.fromAsync(stream as AsyncIterable<Message | MessagesBatch>)
  return items.flatMap(item => ('messages' in item ? item.messages : [item]))
}

// A batch whose records were produced at 10, 11 and 12 and appended by the broker at 99
function timestampedBatch (attributes: number): RecordsBatch {
  const batch = recordBatch(0, 3, attributes)
  batch.maxTimestamp = 99n
  batch.records.forEach((record, i) => {
    record.timestampDelta = BigInt(i)
  })
  return batch
}

for (const batch of [false, 3] as const) {
  test(`batch: ${batch} uses MaxTimestamp for every record of a LogAppendTime batch`, async t => {
    const fake = new FakeConsumer()
    fake.responses.push([partitionResponse(0, timestampedBatch(IS_LOG_APPEND_TIME))])
    const messages = await consumeMessages(createStream(t, fake, { batch, maxFetches: 1 }))
    deepStrictEqual(
      messages.map(m => [m.timestamp, m.timestampType]),
      [
        [99n, TimestampTypes.LOG_APPEND_TIME],
        [99n, TimestampTypes.LOG_APPEND_TIME],
        [99n, TimestampTypes.LOG_APPEND_TIME]
      ]
    )
    const json = messages[0].toJSON()
    strictEqual(json.timestamp, '99')
    strictEqual(json.timestampType, 'LogAppendTime')
  })

  test(`batch: ${batch} keeps the producer timestamps of a CreateTime batch`, async t => {
    const fake = new FakeConsumer()
    fake.responses.push([partitionResponse(0, timestampedBatch(0))])
    const messages = await consumeMessages(createStream(t, fake, { batch, maxFetches: 1 }))
    deepStrictEqual(
      messages.map(m => [m.timestamp, m.timestampType]),
      [
        [10n, TimestampTypes.CREATE_TIME],
        [11n, TimestampTypes.CREATE_TIME],
        [12n, TimestampTypes.CREATE_TIME]
      ]
    )
    strictEqual(messages[0].toJSON().timestampType, 'CreateTime')
  })
}

test('the deserialization error context reports the LogAppendTime timestamp', async t => {
  const fake = new FakeConsumer()
  fake.responses.push([partitionResponse(0, timestampedBatch(IS_LOG_APPEND_TIME))])
  const timestamps: bigint[] = []
  const stream = createStream(t, fake, {
    maxFetches: 1,
    deserializers: {
      value (value) {
        if (value?.toString() === '1') {
          throw Error('Invalid test record')
        }
        return value
      }
    },
    onDeserializationError (context) {
      timestamps.push(context.timestamp)
      return DeserializationErrorActions.SKIP
    }
  })
  await Array.fromAsync(stream)
  deepStrictEqual(timestamps, [99n])
})

test('diagnostics wrap the batch push and the metrics count individual records', async t => {
  const fake = new FakeConsumer()
  const registry = new Prometheus.Registry()
  fake[kPrometheus] = { registry, client: Prometheus }
  const events: string[] = []
  for (const phase of ['start', 'end', 'asyncStart', 'asyncEnd'] as const) {
    const subscriber = (context: unknown) => {
      events.push(`${phase}:${(context as ReceiveTrace).raw.offsetDelta}`)
    }
    consumerReceivesChannel[phase].subscribe(subscriber)
    t.after(() => consumerReceivesChannel[phase].unsubscribe(subscriber))
  }

  fake.responses.push([partitionResponse(0, recordBatch(0, 3))])
  const stream = createStream(t, fake, { maxFetches: 1 })
  stream.on('data', batch => events.push(`push:${batch.firstOffset}`))
  await once(stream, 'end')
  deepStrictEqual(events, [
    'start:0',
    'end:0',
    'start:1',
    'end:1',
    'start:2',
    'asyncStart:0',
    'asyncStart:1',
    'push:0',
    'asyncEnd:0',
    'asyncEnd:1',
    'end:2',
    'asyncStart:2',
    'push:2',
    'asyncEnd:2'
  ])
  const metric = registry.getSingleMetric('kafka_consumed_messages')!
  strictEqual((await metric.get()).values[0].value, 3)
})

test('backoff expiry waits for pending hooks before refetching healthy partitions', { timeout: 5000 }, async t => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 })
  const fake = new FakeConsumer()
  const started = Promise.withResolvers<void>()
  const released = Promise.withResolvers<void>()
  t.after(() => released.resolve())
  t.mock.method(fake, 'fetch', (options: TestFetchOptions, callback: Callback<FetchResponse>) => {
    fake.fetches.push(options)
    if (fake.fetches.length > 3) {
      return
    }
    const partitions = options.topics.flatMap(topic => topic.partitions).map(({ partition, fetchOffset }) =>
      partitionResponse(partition, ...(fake.fetches.length > 1 ? [recordBatch(Number(fetchOffset), 1)] : [])))
    const response: FetchResponse = {
      throttleTimeMs: 0,
      errorCode: 0,
      sessionId: 0,
      responses: [{ topicId, partitions }]
    }
    if (fake.fetches.length === 1) {
      partitions[0].errorCode = -1
      queueMicrotask(() => callback(new ResponseError(1, 17, { '/responses/0/partitions/0': [-1, null] }, response)))
    } else {
      queueMicrotask(() => callback(null, response))
    }
  })
  const stream = createStream(t, fake, {
    fetchErrorBackoff: 50,
    async beforeDeserialization (_data, type, message) {
      if (message.partition === 1 && type === 'value' && message.value?.toString() === '0') {
        started.resolve()
        await released.promise
      }
    }
  })
  const batches = readBatches(stream, 3)
  await started.promise
  t.mock.timers.tick(50)
  await setImmediate()
  strictEqual(fake.fetches.length, 2)
  released.resolve()
  const received = await batches
  deepStrictEqual(received.filter(batch => batch.partition === 1).map(batch => batch.firstOffset), [0n, 1n])
  const retried = fake.fetches[2].topics.flatMap(topic => topic.partitions)
  deepStrictEqual(retried.map(partition => [partition.partition, partition.fetchOffset]), [[0, 0n], [1, 1n]])
})

for (const releaseOldHook of [false, true]) {
  test(`revoked hooks do not block retries or release current hooks (release old: ${releaseOldHook})`, {
    timeout: 5000
  }, async t => {
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 })
    const fake = new FakeConsumer()
    fake.assignments = [{ topic, partitions: [0] }]
    const started = [Promise.withResolvers<void>(), Promise.withResolvers<void>()]
    const released = [Promise.withResolvers<void>(), Promise.withResolvers<void>()]
    t.after(() => {
      for (const gate of released) {
        gate.resolve()
      }
    })
    t.mock.method(fake, 'fetch', (options: TestFetchOptions, callback: Callback<FetchResponse>) => {
      fake.fetches.push(options)
      const request = options.topics[0].partitions[0]
      const partition = partitionResponse(request.partition, recordBatch(Number(request.fetchOffset), 1))
      const response: FetchResponse = {
        throttleTimeMs: 0,
        errorCode: 0,
        sessionId: 0,
        responses: [{ topicId, partitions: [partition] }]
      }
      if (fake.fetches.length === 2) {
        partition.errorCode = -1
        queueMicrotask(() => callback(new ResponseError(1, 17, { '/responses/0/partitions/0': [-1, null] }, response)))
      } else if (fake.fetches.length <= 3) {
        queueMicrotask(() => callback(null, response))
      }
    })
    const stream = createStream(t, fake, {
      mode: MessagesStreamModes.COMMITTED,
      fallbackMode: MessagesStreamFallbackModes.EARLIEST,
      fetchErrorBackoff: 50,
      async beforeDeserialization (_data, type, message) {
        if (type === 'value') {
          started[message.partition].resolve()
          await released[message.partition].promise
        }
      }
    })
    const received = once(stream, 'data')
    await started[0].promise

    // The old response is invalidated, but its hook deliberately remains unresolved.
    fake.assignments = []
    stream[kForgetRevokedPartitions]()
    fake.assignments = [{ topic, partitions: [1] }]
    fake.generationId++
    const failed = once(stream, 'partitionError')
    fake.emit('consumer:group:join')
    await failed
    await setImmediate()
    t.mock.timers.tick(50)
    await started[1].promise
    strictEqual(fake.fetches.length, 3)

    // A stale completion must not decrement the current generation's hook count.
    if (releaseOldHook) {
      released[0].resolve()
      await setImmediate()
      strictEqual(fake.fetches.length, 3)
    }

    released[1].resolve()
    const [batch] = await received
    strictEqual(batch.partition, 1)
    strictEqual(batch.firstOffset, 0n)
    await setImmediate()
    strictEqual(fake.fetches[3].topics[0].partitions[0].fetchOffset, 1n)
  })
}

test('partitionError listeners are typed and destruction stops reporting and scheduling retries', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const fake = new FakeConsumer()
  t.mock.method(fake, 'fetch', (options: TestFetchOptions, callback: Callback<FetchResponse>) => {
    fake.fetches.push(options)
    const partitions = [0, 1].map(index => ({ ...partitionResponse(index), errorCode: -1 }))
    const response: FetchResponse = {
      throttleTimeMs: 0,
      errorCode: 0,
      sessionId: 0,
      responses: [{ topicId, partitions }]
    }
    queueMicrotask(() => callback(new ResponseError(1, 17, { '/responses/0/partitions/0': [-1, null] }, response)))
  })
  const stream = createStream(t, fake, { fetchErrorBackoff: 50 })
  let events = 0
  const listener = (error: { topic: string; partition: number; offset: bigint }) => {
    strictEqual(error.topic, topic)
    strictEqual(error.partition, 0)
    strictEqual(error.offset, 0n)
    events++
  }
  stream.addListener('partitionError', listener)
  stream.once('partitionError', listener)
  stream.prependListener('partitionError', listener)
  stream.prependOnceListener('partitionError', listener)
  stream.on('partitionError', error => {
    const offset: bigint = error.offset
    strictEqual(offset, 0n)
    stream.destroy()
  })
  const closed = once(stream, 'close')
  stream.resume()
  await closed
  strictEqual(events, 4)
  t.mock.timers.tick(100)
  await setImmediate()
  strictEqual(fake.fetches.length, 1)
})

test('all failed partitions resume at the same offset when backoff expires', async t => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 })
  const fake = new FakeConsumer()
  fake.assignments = [{ topic, partitions: [0] }]
  t.mock.method(fake, 'fetch', (options: TestFetchOptions, callback: Callback<FetchResponse>) => {
    fake.fetches.push(options)
    const partition = partitionResponse(0, recordBatch(0, 1))
    const response: FetchResponse = {
      throttleTimeMs: 0,
      errorCode: 0,
      sessionId: 0,
      responses: [{ topicId, partitions: [partition] }]
    }
    if (fake.fetches.length === 1) {
      partition.errorCode = -1
      queueMicrotask(() => callback(new ResponseError(1, 17, { '/responses/0/partitions/0': [-1, null] }, response)))
    } else {
      queueMicrotask(() => callback(null, response))
    }
  })
  const stream = createStream(t, fake, { fetchErrorBackoff: 50, maxFetches: 2 })
  const failure = once(stream, 'partitionError')
  const received = once(stream, 'data')
  await failure
  await setImmediate()
  strictEqual(fake.fetches.length, 1)
  t.mock.timers.tick(49)
  await setImmediate()
  strictEqual(fake.fetches.length, 1)
  t.mock.timers.tick(1)
  await received
  strictEqual(fake.fetches.length, 2)
  strictEqual(fake.fetches[1].topics[0].partitions[0].fetchOffset, 0n)
})

for (const backoff of [0, 50, 500]) {
  test(`partition errors preserve healthy records and retry after ${backoff} ms`, async t => {
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 })
    const fake = new FakeConsumer()
    const failed = partitionResponse(0)
    failed.errorCode = -1
    fake.responses.push([failed, partitionResponse(1, recordBatch(0, 1))])
    const fetch = fake.fetch.bind(fake)
    t.mock.method(fake, 'fetch', (options: TestFetchOptions, callback: Callback<FetchResponse>) => {
      fetch(options, (_error, response) => {
        if (response!.responses[0].partitions.includes(failed)) {
          callback(new ResponseError(1, 17, { '/responses/0/partitions/0': [-1, null] }, response!))
        } else {
          callback(null, response!)
        }
      })
    })
    const stream = createStream(t, fake, { fetchErrorBackoff: backoff })
    const error = once(stream, 'partitionError')
    const healthy = once(stream, 'data')
    await error
    const [batch] = await healthy
    strictEqual(batch.partition, 1)
    strictEqual(stream.offsetsToFetch.get(`${topic}:0`), 0n)
    await setImmediate()
    const requested = fake.fetches[1].topics.flatMap(topic => topic.partitions)
    deepStrictEqual(requested.map(partition => partition.partition), backoff ? [1] : [0, 1])
    stream.pause()
    t.mock.timers.tick(backoff || 1)
    await setImmediate()
    strictEqual(stream.destroyed, false)
  })
}

// A fetch which ran out of retries on connection errors, as the consumer reports it
function retriableFetchError (): MultipleErrors {
  return new MultipleErrors('fetch failed 4 times.', [new NetworkError('Connection closed')])
}

// Waits a bounded number of turns of the event loop, so that a broken stream fails the test instead of hanging it
async function until (condition: () => boolean): Promise<void> {
  for (let turns = 0; turns < 1000 && !condition(); turns++) {
    await setImmediate()
  }
  strictEqual(condition(), true)
}

function recordsFor (options: TestFetchOptions): FetchResponse {
  const partitions = options.topics
    .flatMap(topic => topic.partitions)
    .map(({ partition, fetchOffset }) => partitionResponse(partition, recordBatch(Number(fetchOffset), 1)))
  return { throttleTimeMs: 0, errorCode: 0, sessionId: 0, responses: [{ topicId, partitions }] }
}

for (const fallbackMode of [MessagesStreamFallbackModes.LATEST, MessagesStreamFallbackModes.FAIL]) {
  test(`recoverFetchErrors fetches again from the same offset after a fetch runs out of retries (fallback: ${fallbackMode})`, async t => {
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 })
    const fake = new FakeConsumer()
    fake.assignments = [{ topic, partitions: [0] }]
    const error = retriableFetchError()
    t.mock.method(fake, 'fetch', (options: TestFetchOptions, callback: Callback<FetchResponse>) => {
      fake.fetches.push(options)
      if (fake.fetches.length === 1) {
        queueMicrotask(() => callback(error))
      } else if (fake.fetches.length === 2) {
        queueMicrotask(() => callback(null, recordsFor(options)))
      }
    })
    const stream = createStream(t, fake, { recoverFetchErrors: true, fetchErrorBackoff: 50, fallbackMode })
    const errors: Error[] = []
    stream.on('fetchError', (error: Error) => errors.push(error))
    const failed = once(stream, 'fetchError')
    const received = once(stream, 'data')
    await failed
    await setImmediate()
    deepStrictEqual(errors, [error])
    strictEqual(stream.destroyed, false)
    strictEqual(fake.fetches.length, 1)
    t.mock.timers.tick(49)
    await setImmediate()
    strictEqual(fake.fetches.length, 1)
    t.mock.timers.tick(1)
    const [batch] = await received
    strictEqual(batch.firstOffset, 0n)
    strictEqual(fake.fetches[1].topics[0].partitions[0].fetchOffset, 0n)
  })
}

test('without recoverFetchErrors a fetch which runs out of retries destroys the stream', async t => {
  const fake = new FakeConsumer()
  const error = retriableFetchError()
  t.mock.method(fake, 'fetch', (options: TestFetchOptions, callback: Callback<FetchResponse>) => {
    fake.fetches.push(options)
    queueMicrotask(() => callback(error))
  })
  const stream = createStream(t, fake)
  stream.on('fetchError', () => {
    stream.destroy(new Error('The error was recovered without recoverFetchErrors.'))
  })
  stream.resume()
  const [destroyedWith] = await once(stream, 'error')
  strictEqual(destroyedWith, error)
})

test('recoverFetchErrors still destroys the stream on an error which cannot be retried', async t => {
  const fake = new FakeConsumer()
  const error = new MultipleErrors('fetch failed 1 times.', [new UserError('Cannot find broker with node id 1')])
  t.mock.method(fake, 'fetch', (options: TestFetchOptions, callback: Callback<FetchResponse>) => {
    fake.fetches.push(options)
    queueMicrotask(() => callback(error))
  })
  const stream = createStream(t, fake, { recoverFetchErrors: true, fetchErrorBackoff: 50 })
  stream.on('fetchError', () => {
    stream.destroy(new Error('An error which cannot be retried was recovered.'))
  })
  stream.resume()
  const [destroyedWith] = await once(stream, 'error')
  strictEqual(destroyedWith, error)
})

test('recoverFetchErrors backs off only the partitions of the failed request', async t => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 })
  const fake = new FakeConsumer()
  fake.leaders = [1, 2]
  const error = retriableFetchError()
  t.mock.method(fake, 'fetch', (options: TestFetchOptions, callback: Callback<FetchResponse>) => {
    fake.fetches.push(options)
    const calls = fake.fetches.filter(fetch => fetch.node === options.node).length
    if (options.node === 1 && calls === 1) {
      queueMicrotask(() => callback(error))
    } else if (calls === (options.node === 1 ? 2 : 1)) {
      queueMicrotask(() => callback(null, recordsFor(options)))
    }
  })
  const stream = createStream(t, fake, { recoverFetchErrors: true, fetchErrorBackoff: 50 })
  const received: MessagesBatch[] = []
  stream.on('data', (batch: MessagesBatch) => received.push(batch))
  await once(stream, 'fetchError')
  await until(() => received.length > 0)

  // The partition of the other broker is delivered while the failed one waits
  deepStrictEqual(received.map(batch => batch.partition), [1])
  strictEqual(fake.fetches.filter(fetch => fetch.node === 1).length, 1)
  t.mock.timers.tick(50)
  await until(() => received.length > 1)

  deepStrictEqual(received.map(batch => [batch.partition, batch.firstOffset]), [[1, 0n], [0, 0n]])
  const retried = fake.fetches.filter(fetch => fetch.node === 1)[1]
  deepStrictEqual(retried.topics[0].partitions.map(partition => [partition.partition, partition.fetchOffset]), [[0, 0n]])
  strictEqual(stream.destroyed, false)
})

test('recoverFetchErrors fetches again at once when fetchErrorBackoff is 0', async t => {
  const fake = new FakeConsumer()
  fake.assignments = [{ topic, partitions: [0] }]
  t.mock.method(fake, 'fetch', (options: TestFetchOptions, callback: Callback<FetchResponse>) => {
    fake.fetches.push(options)
    if (fake.fetches.length === 1) {
      queueMicrotask(() => callback(retriableFetchError()))
    } else if (fake.fetches.length === 2) {
      queueMicrotask(() => callback(null, recordsFor(options)))
    }
  })
  const stream = createStream(t, fake, { recoverFetchErrors: true, fetchErrorBackoff: 0 })
  const failed = once(stream, 'fetchError')
  const [batch] = await once(stream, 'data')
  await failed
  strictEqual(batch.firstOffset, 0n)
  strictEqual(fake.fetches.length, 2)
})

test('recoverFetchErrors fetches again after the backoff when the metadata cannot be refreshed', async t => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 })
  const fake = new FakeConsumer()
  fake.assignments = [{ topic, partitions: [0] }]
  fake.responses.push([partitionResponse(0, recordBatch(0, 1))])
  const error = new MultipleErrors('metadata failed 4 times.', [new NetworkError('Connection closed')])
  const metadata = fake.metadata.bind(fake)
  let failures = 2
  t.mock.method(fake, 'metadata', (options: unknown, callback: Callback<unknown>) => {
    if (failures-- > 0) {
      callback(error)
      return
    }
    metadata(options, callback)
  })
  const stream = createStream(t, fake, { recoverFetchErrors: true, fetchErrorBackoff: 50 })
  let errors = 0
  stream.on('fetchError', (failure: Error) => {
    strictEqual(failure, error)
    errors++
  })
  const received = once(stream, 'data')
  await until(() => errors > 0)

  // A second failure while the first one waits does not schedule another wakeup
  stream.pause()
  stream.resume()
  await until(() => errors > 1)

  strictEqual(fake.fetches.length, 0)
  t.mock.timers.tick(50)
  const [batch] = await received
  strictEqual(batch.firstOffset, 0n)
  strictEqual(errors, 2)
  strictEqual(stream.destroyed, false)
})

test('destroying the stream cancels the fetch after a failed metadata refresh', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const fake = new FakeConsumer()
  let calls = 0
  t.mock.method(fake, 'metadata', (_options: unknown, callback: Callback<unknown>) => {
    calls++
    callback(new MultipleErrors('metadata failed 4 times.', [new NetworkError('Connection closed')]))
  })
  const stream = createStream(t, fake, { recoverFetchErrors: true, fetchErrorBackoff: 50 })
  const failed = once(stream, 'fetchError')
  stream.resume()
  await failed
  const resumed = t.mock.method(stream, kResumeFetch)
  const closed = once(stream, 'close')
  stream.destroy()
  await closed
  t.mock.timers.tick(100)
  await setImmediate()
  strictEqual(calls, 1)
  strictEqual(resumed.mock.callCount(), 0)
})

test('recoverFetchErrors waits for pending deserialization hooks before fetching again', async t => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 })
  const fake = new FakeConsumer()
  fake.leaders = [1, 2]
  const started = Promise.withResolvers<void>()
  const released = Promise.withResolvers<void>()
  t.after(() => released.resolve())
  t.mock.method(fake, 'fetch', (options: TestFetchOptions, callback: Callback<FetchResponse>) => {
    fake.fetches.push(options)
    const calls = fake.fetches.filter(fetch => fetch.node === options.node).length
    if (options.node === 1 && calls === 1) {
      queueMicrotask(() => callback(retriableFetchError()))
    } else if (calls === (options.node === 1 ? 2 : 1)) {
      queueMicrotask(() => callback(null, recordsFor(options)))
    }
  })
  const stream = createStream(t, fake, {
    recoverFetchErrors: true,
    fetchErrorBackoff: 50,
    async beforeDeserialization (_data, type, message) {
      if (message.partition === 1 && type === 'value') {
        started.resolve()
        await released.promise
      }
    }
  })
  const batches = readBatches(stream, 2)
  await started.promise
  t.mock.timers.tick(50)
  await setImmediate()
  strictEqual(fake.fetches.filter(fetch => fetch.node === 1).length, 1)
  released.resolve()
  const received = await batches
  deepStrictEqual(received.map(batch => batch.partition).sort(), [0, 1])
  strictEqual(fake.fetches.filter(fetch => fetch.node === 1).length, 2)
})

test('the before-deserialization hook enriches batch messages and toJSON converts offsets', async t => {
  const fake = new FakeConsumer()
  fake.responses.push([partitionResponse(0, recordBatch(0, 1))])
  const stream = createStream(t, fake, {
    maxFetches: 1,
    async beforeDeserialization (_data, _type, message) {
      message.metadata = { fromHook: true }
    }
  })
  const [batch] = await Array.fromAsync(stream)
  strictEqual(batch.messages[0].metadata.fromHook, true)
  deepStrictEqual(batch.toJSON(), {
    topic,
    partition: 0,
    firstOffset: '0',
    lastOffset: '0',
    leaderEpoch: 4,
    messages: batch.messages.map(message => message.toJSON())
  })
  strictEqual(JSON.parse(JSON.stringify(batch)).messages[0].offset, '0')
})

test('batch mode reports a thrown data listener for every message in the batch', async t => {
  const fake = new FakeConsumer()
  fake.responses.push([partitionResponse(0, recordBatch(0, 3))])
  const cause = new Error('data listener failed')
  const errors: unknown[] = []
  const subscriber = (context: unknown) => {
    errors.push((context as ReceiveTrace & { error: unknown }).error)
  }
  consumerReceivesChannel.error.subscribe(subscriber)
  t.after(() => consumerReceivesChannel.error.unsubscribe(subscriber))

  const stream = createStream(t, fake)
  stream.once('data', () => {
    throw cause
  })
  const [error] = await once(stream, 'error')
  strictEqual(error.code, UserError.code)
  strictEqual(error.cause, cause)
  deepStrictEqual(errors, [cause, cause])
})

test('batch consumption does not fetch while paused and resumes at the next offset', async t => {
  const fake = new FakeConsumer()
  fake.responses.push([partitionResponse(0, recordBatch(0, 1))], [partitionResponse(0, recordBatch(1, 1))])
  const stream = createStream(t, fake)
  strictEqual((await readBatches(stream, 1))[0].firstOffset, 0n)
  await setImmediate()
  strictEqual(fake.fetches.length, 1)
  strictEqual((await readBatches(stream, 1))[0].firstOffset, 1n)
})

test('batch consumption restores committed offsets and metadata after a rebalance', async t => {
  const fake = new FakeConsumer()
  fake.responses.push([partitionResponse(0, recordBatch(0, 4))])
  const stream = createStream(t, fake, {
    mode: MessagesStreamModes.COMMITTED,
    fallbackMode: MessagesStreamFallbackModes.EARLIEST
  })
  const [first] = await readBatches(stream, 1)
  strictEqual(first.firstOffset, 0n)
  deepStrictEqual(first.messages[0].metadata.consumer, {
    groupId: 'test-group',
    memberId: 'test-member',
    generationId: 1,
    coordinatorId: 1
  })

  // Drain the buffered data from the first fetch before simulating a rejoin.
  strictEqual((await readBatches(stream, 1))[0].firstOffset, 2n)
  await setImmediate()
  fake.generationId = 2
  fake.committedOffsets[0] = 5n
  fake.responses.push([partitionResponse(0, recordBatch(4, 3))])
  const offsets = once(stream, 'offsets')
  fake.emit('consumer:group:join')
  await offsets
  const [next] = await readBatches(stream, 1)
  strictEqual(next.firstOffset, 5n)
  deepStrictEqual(next.messages[0].metadata.consumer, {
    groupId: 'test-group',
    memberId: 'test-member',
    generationId: 2,
    coordinatorId: 1
  })
})

test('maxFetches ignores responses from other brokers after EOF', async t => {
  const fake = new FakeConsumer()
  fake.leaders[1] = 2
  fake.responses.push([partitionResponse(0, recordBatch(0, 4))], [partitionResponse(1, recordBatch(0, 4))])
  const stream = createStream(t, fake, { maxFetches: 1 })
  const batches: MessagesBatch[] = []
  stream.on('data', batch => batches.push(batch))
  stream.once('data', () => stream.pause())
  const firstFetch = once(stream, 'fetch')
  await firstFetch
  await once(stream, 'fetch')
  const ended = once(stream, 'end')
  stream.resume()
  await ended
  deepStrictEqual(
    batches.map(b => [b.partition, b.firstOffset]),
    [
      [0, 0n],
      [0, 2n]
    ]
  )
  strictEqual(fake.fetches.length, 2)
})

test('strict consumption rejects invalid batch sizes', async t => {
  const consumer = createConsumer(t, { strict: true })
  for (const batch of [0, -1, 1.5, NaN, Infinity]) {
    await rejects(consumer.consume({ topics: [topic], batch }), { code: UserError.code, message: /\/options\/batch/ })
  }
})

for (const autocommit of [true, false]) {
  test(`broker: batch consumption in COMMITTED mode with autocommit ${autocommit}`, { timeout: 15000 }, async t => {
    const topic = await createTopic(t, true)
    const producer = createProducer(t)
    await producer.send({ messages: Array.from({ length: 5 }, (_, i) => ({ topic, value: Buffer.from(String(i)) })) })
    const consumer = createConsumer(t, { strict: true })
    const options = {
      topics: [topic],
      mode: MessagesStreamModes.COMMITTED,
      fallbackMode: MessagesStreamFallbackModes.EARLIEST,
      maxWaitTime: 100,
      batch: 2,
      autocommit
    }
    const stream = await consumer.consume(options)
    const committed = autocommit ? once(stream, 'autocommit') : undefined
    const [first] = await readBatches(stream, 1)
    deepStrictEqual(
      first.messages.map(message => message.offset),
      [0n, 1n]
    )
    if (committed) {
      const [error] = await committed
      strictEqual(error, null)
    } else {
      await first.commit()
    }
    await stream.close()

    const offsets = await consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] })
    strictEqual(offsets.get(topic)?.[0], autocommit ? 5n : 2n)

    // Use the callback overload as well: its data listener must receive a batch.
    if (!autocommit) {
      const nextOffset = await new Promise<bigint>((resolve, reject) => {
        consumer.consume(options, (error, next) => {
          if (error) {
            reject(error)
            return
          }
          next!.once('error', reject)
          next!.once('data', batch => {
            next!.pause()
            resolve(batch.firstOffset)
          })
        })
      })
      strictEqual(nextOffset, 2n)
    }
  })
}
