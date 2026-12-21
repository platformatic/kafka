import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { subscribe, unsubscribe } from 'node:diagnostics_channel'
import { once } from 'node:events'
import type { Socket } from 'node:net'
import { test, type TestContext } from 'node:test'
import {
  type Connection,
  type ConsumerOptions,
  type Message,
  type MessagesStream,
  MessagesStreamModes,
  stringDeserializers,
  stringSerializers
} from '../../src/index.ts'
import {
  createAdmin,
  createConsumer,
  createProducer,
  createTopic,
  executeWithTimeout,
  kafkaSingleBootstrapServers,
  waitFor
} from '../helpers.ts'
import { createBrokerFaults } from './broker-faults.ts'

type BrokerFaults = ReturnType<typeof createBrokerFaults>

const PRODUCE = 0
const FETCH = 1
const OFFSET_COMMIT = 8
const options = { bootstrapBrokers: kafkaSingleBootstrapServers, retryDelay: 100 }

function range (from: number, to: number): string[] {
  return Array.from({ length: to - from }, (_, i) => String(from + i))
}

async function produce (t: TestContext, topic: string, values: string[]): Promise<void> {
  const producer = createProducer(t, { ...options, serializers: stringSerializers })
  await producer.send({ messages: values.map(value => ({ topic, partition: 0, value })) })
}

async function readUntil (t: TestContext, topic: string, last: string): Promise<string[]> {
  const consumer = createConsumer(t, { ...options, deserializers: stringDeserializers })
  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST })
  const values: string[] = []

  for await (const message of stream) {
    values.push(message.value)

    if (message.value === last) {
      break
    }
  }

  return values
}

// Returns a function which waits until the stream has delivered at least that many records
function collect (stream: MessagesStream<string, string, string, string>): (count: number) => Promise<string[]> {
  const values: string[] = []
  stream.on('data', message => values.push(message.value))

  return count =>
    waitFor(
      () => {
        ok(values.length >= count, `${values.length} of ${count} records`)
        return [...values]
      },
      { timeout: 20000 }
    )
}

// A producer whose connections go through the faults. send() returns the offset of the record.
function createFaultyProducer (t: TestContext, faults: BrokerFaults, topic: string, idempotent = false) {
  const producer = createProducer(t, {
    ...options,
    idempotent,
    retries: 5,
    socketFactory: faults.socketFactory,
    serializers: stringSerializers
  })
  let disconnects = 0
  producer.on('client:broker:disconnect', () => disconnects++)

  return {
    get disconnects () {
      return disconnects
    },

    async send (value: string): Promise<bigint> {
      const { offsets } = await producer.send({ messages: [{ topic, partition: 0, value }] })
      return offsets![0].offset
    }
  }
}

// A consumer whose connections go through the faults. disconnected lists the socket of each closed connection.
function createFaultyConsumer (
  t: TestContext,
  faults: BrokerFaults,
  overrides: Partial<ConsumerOptions<string, string, string, string>> = {}
) {
  const consumer = createConsumer(t, {
    ...options,
    socketFactory: faults.socketFactory,
    deserializers: stringDeserializers,
    ...overrides
  })
  const disconnected: Socket[] = []
  consumer.on('client:broker:disconnect', ({ connection }) => disconnected.push(connection.socket))

  return { consumer, disconnected }
}

for (const idempotent of [false, true]) {
  test(`dropResponse loses the response of a Produce the broker appended (idempotent: ${idempotent})`, async t => {
    const topic = await createTopic(t, true, 1, kafkaSingleBootstrapServers)
    const faults = createBrokerFaults(t)
    const producer = createFaultyProducer(t, faults, topic, idempotent)

    faults.dropResponse(PRODUCE)
    await producer.send('A')
    const end = await producer.send('end')

    // The retry appends A again, unless the broker discards it as a duplicate of an idempotent batch
    const expected = idempotent ? ['A', 'end'] : ['A', 'A', 'end']
    strictEqual(producer.disconnects, 1)
    strictEqual(end, BigInt(expected.length - 1))
    deepStrictEqual(await readUntil(t, topic, 'end'), expected)
  })
}

test('closeOnRequest closes the connection before the broker receives the Produce', async t => {
  const topic = await createTopic(t, true, 1, kafkaSingleBootstrapServers)
  const faults = createBrokerFaults(t)
  const producer = createFaultyProducer(t, faults, topic)

  faults.closeOnRequest(PRODUCE)
  await producer.send('A')

  // Only the retry was appended
  strictEqual(producer.disconnects, 1)
  strictEqual(await producer.send('end'), 1n)
  deepStrictEqual(await readUntil(t, topic, 'end'), ['A', 'end'])
})

test('closeOnRequest closes the connection instead of sending a Fetch', async t => {
  const topic = await createTopic(t, true, 1, kafkaSingleBootstrapServers)
  await produce(t, topic, range(0, 5))
  const faults = createBrokerFaults(t)
  const { consumer, disconnected } = createFaultyConsumer(t, faults)

  faults.closeOnRequest(FETCH)
  const read = collect(await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST }))
  deepStrictEqual(await read(5), range(0, 5))
  strictEqual(disconnected.length, 1)

  await produce(t, topic, range(5, 10))
  deepStrictEqual(await read(10), range(0, 10))
  strictEqual(disconnected.length, 1)
})

test('holdResponse delivers an OffsetCommit response only on release', async t => {
  const topic = await createTopic(t, true, 1, kafkaSingleBootstrapServers)
  await produce(t, topic, ['A'])
  const faults = createBrokerFaults(t)
  // A request timeout longer than the hold
  const { consumer } = createFaultyConsumer(t, faults, { autocommit: false, timeout: 20000 })
  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST })
  const [message] = (await once(stream, 'data')) as [Message<string, string, string, string>]

  const commit = faults.holdResponse(OFFSET_COMMIT)
  let settled = false
  const committed = new Promise<void>((resolve, reject) => {
    message.commit(error => {
      settled = true
      return error ? reject(error) : resolve()
    })
  })

  // The broker stores the offset, but the client does not see the response
  const admin = createAdmin(t, { bootstrapBrokers: kafkaSingleBootstrapServers })
  await waitFor(
    async () => {
      const [group] = await admin.listConsumerGroupOffsets({ groups: [consumer.groupId] })
      strictEqual(group.topics[0]?.partitions[0]?.committedOffset, 1n)
    },
    { timeout: 10000 }
  )
  strictEqual(settled, false)

  // The commit settles because of the release, well before the request timeout
  commit.release()
  strictEqual(await executeWithTimeout(committed, 5000), undefined)
})

test('times applies a rule that many times', async t => {
  const topic = await createTopic(t, true, 1, kafkaSingleBootstrapServers)
  const faults = createBrokerFaults(t)
  const producer = createFaultyProducer(t, faults, topic)

  faults.dropResponse(PRODUCE, { times: 2 })
  await producer.send('A')
  await producer.send('B')

  strictEqual(producer.disconnects, 2)
  deepStrictEqual(await readUntil(t, topic, 'B'), ['A', 'A', 'A', 'B'])
})

test('broker limits a rule to the connections to that broker', async t => {
  const topic = await createTopic(t, true, 1, kafkaSingleBootstrapServers)
  const faults = createBrokerFaults(t)
  const producer = createFaultyProducer(t, faults, topic)

  // The first rule stays armed, as no connection goes to that broker
  faults.dropResponse(PRODUCE, { broker: 'localhost:1' })
  faults.dropResponse(PRODUCE, { broker: kafkaSingleBootstrapServers[0] })
  await producer.send('A')
  await producer.send('B')
  await producer.send('C')

  strictEqual(producer.disconnects, 1)
  deepStrictEqual(await readUntil(t, topic, 'C'), ['A', 'A', 'B', 'C'])
})

test('closeAll closes the fetch connection and the stream resumes without gaps or repeats', async t => {
  const topic = await createTopic(t, true, 1, kafkaSingleBootstrapServers)
  await produce(t, topic, range(0, 5))
  const faults = createBrokerFaults(t)

  // The sockets on which a Fetch was sent
  const fetchSockets = new Set<Socket>()
  const channel = 'tracing:plt:kafka:connections:api:start'
  const onRequest = (event: unknown) => {
    const { connection, apiKey } = event as { connection: Connection; apiKey: number }

    if (apiKey === FETCH) {
      fetchSockets.add(connection.socket)
    }
  }
  subscribe(channel, onRequest)
  t.after(() => unsubscribe(channel, onRequest))

  const { consumer, disconnected } = createFaultyConsumer(t, faults)
  const read = collect(await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST }))
  deepStrictEqual(await read(5), range(0, 5))

  const before = [...fetchSockets]
  ok(before.length > 0 && before.every(socket => !socket.destroyed))
  faults.closeAll()
  ok(before.every(socket => socket.destroyed))

  await produce(t, topic, range(5, 10))
  deepStrictEqual(await read(10), range(0, 10))

  // The consumer saw the fetch connection close, and fetched again on a new one
  ok(before.every(socket => disconnected.includes(socket)))
  ok([...fetchSockets].some(socket => !before.includes(socket)))
})
