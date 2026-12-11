import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { test, type TestContext } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import {
  type FetchOptions,
  type Message,
  type MessagesBatch,
  MessagesStreamFallbackModes,
  MessagesStreamModes,
  stringDeserializer
} from '../../../src/index.ts'
import { kRefreshOffsetsAndFetch } from '../../../src/symbols.ts'
import { createConsumer, createProducer, createTopic, mockMethod, retry, waitFor } from '../../helpers.ts'

/*
  A single Fetch response can carry far more records than the highWaterMark of the stream. These tests produce
  all the records before consuming, so that the first response contains most or all of them, and check that
  the stream stops deserializing and pushing as soon as its queue is full.
*/

const total = 2000
const highWaterMark = 16

async function produceRecords (t: TestContext, transactional = false): Promise<string> {
  /*
    The timeout of the producer is also the timeout of its transactions. With the default of 5 seconds a
    slow test cluster aborts the transaction before it is committed, and the commit then fails as fenced.

    Should it still fail, it is retried on a new topic, so no aborted record is left.
  */
  return retry(transactional ? 3 : 0, 500, async () => {
    const topic = await createTopic(t, true)
    const producer = createProducer(
      t,
      transactional ? { idempotent: true, transactionalId: randomUUID(), timeout: 60_000 } : {}
    )
    const messages = Array.from({ length: total }, (_, i) => ({ topic, value: Buffer.from(String(i)) }))

    if (transactional) {
      const transaction = await producer.beginTransaction()
      await transaction.send({ messages })
      await transaction.commit()
    } else {
      await producer.send({ messages })
    }

    return topic
  })
}

function createCountingConsumer (t: TestContext) {
  const counters = { deserialized: 0 }
  const consumer = createConsumer<string, string, string, string>(t, {
    deserializers: {
      key: stringDeserializer,
      value: data => {
        counters.deserialized++
        return stringDeserializer(data)
      },
      headerKey: stringDeserializer,
      headerValue: stringDeserializer
    }
  })

  return { consumer, counters }
}

test('should bound the queue and the deserialization within a single fetch response', async t => {
  const topic = await produceRecords(t)
  const { consumer, counters } = createCountingConsumer(t)
  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, highWaterMark })

  const offsets: bigint[] = []
  let maxReadableLength = 0
  let maxAhead = 0

  for await (const message of stream as AsyncIterable<Message<string, string, string, string>>) {
    offsets.push(message.offset)
    maxReadableLength = Math.max(maxReadableLength, stream.readableLength)
    maxAhead = Math.max(maxAhead, counters.deserialized - offsets.length)

    if (offsets.length % 100 === 0) {
      await setImmediate()
    }

    if (offsets.length === total) {
      break
    }
  }

  deepStrictEqual(
    offsets,
    Array.from({ length: total }, (_, i) => BigInt(i))
  )
  ok(maxReadableLength <= highWaterMark, `readableLength ${maxReadableLength} exceeds ${highWaterMark}`)
  ok(maxAhead <= highWaterMark + 1, `${maxAhead} messages were deserialized ahead of the consumer`)
})

test('should bound the queue within a single fetch response in batch mode', async t => {
  const topic = await produceRecords(t)
  const { consumer, counters } = createCountingConsumer(t)
  const batchSize = 10
  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    highWaterMark,
    batch: batchSize
  })

  const offsets: bigint[] = []
  const sizes = new Set<number>()
  let maxReadableLength = 0
  let maxAhead = 0

  for await (const batch of stream as AsyncIterable<MessagesBatch<string, string, string, string>>) {
    sizes.add(batch.messages.length)
    offsets.push(...batch.messages.map(message => message.offset))
    maxReadableLength = Math.max(maxReadableLength, stream.readableLength)
    maxAhead = Math.max(maxAhead, counters.deserialized - offsets.length)

    if (offsets.length === total) {
      break
    }
  }

  deepStrictEqual(
    offsets,
    Array.from({ length: total }, (_, i) => BigInt(i))
  )
  deepStrictEqual([...sizes], [batchSize])

  // The stream highWaterMark is measured in batches. A full batch is pushed before suspending.
  const batchesHighWaterMark = Math.ceil(highWaterMark / batchSize)
  ok(maxReadableLength <= batchesHighWaterMark + 1, `readableLength ${maxReadableLength} exceeds the limit`)
  ok(maxAhead <= (batchesHighWaterMark + 2) * batchSize, `${maxAhead} messages were deserialized ahead`)
})

test('should end a maxFetches stream only after the suspended response was delivered', async t => {
  const topic = await produceRecords(t)
  const { consumer } = createCountingConsumer(t)
  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, maxFetches: 1 })

  const offsets: bigint[] = []
  for await (const message of stream as AsyncIterable<Message<string, string, string, string>>) {
    offsets.push(message.offset)
  }

  // The first response may not contain every record, but it must be delivered in full and in order
  ok(offsets.length > highWaterMark, `only ${offsets.length} messages were delivered`)
  deepStrictEqual(
    offsets,
    Array.from({ length: offsets.length }, (_, i) => BigInt(i))
  )
})

test('should not autocommit the records retained by a suspended response', async t => {
  const topic = await produceRecords(t)
  const { consumer } = createCountingConsumer(t)
  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    highWaterMark,
    autocommit: 100
  })

  let consumed = 0
  // eslint-disable-next-line @typescript-eslint/no-unused-vars
  for await (const _ of stream as AsyncIterable<Message<string, string, string, string>>) {
    if (++consumed === 50) {
      const [error] = await once(stream, 'autocommit')
      strictEqual(error, null)
      break
    }
  }

  // Only the records which were pushed to the stream can be committed
  const committed = (await consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] })).get(topic)![0]
  ok(committed > 0n && committed <= BigInt(50 + highWaterMark + 1), `committed offset ${committed}`)
})

test('should resume fetching after the trailing control batch', async t => {
  const topic = await produceRecords(t, true)
  const { consumer } = createCountingConsumer(t)

  const fetchOffsets: bigint[] = []
  mockMethod(consumer, 'fetch', () => true, undefined, undefined, (original, options: FetchOptions<string, string, string, string>, callback) => {
    fetchOffsets.push(options.topics[0].partitions[0].fetchOffset)
    original(options, callback)
    return true
  })

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    highWaterMark,
    autocommit: false
  })

  const offsets: bigint[] = []
  stream.on('data', (message: Message<string, string, string, string>) => {
    offsets.push(message.offset)
  })

  // The commit marker follows the last record: the stream must fetch after it, without refetching it
  await waitFor(() => {
    ok(fetchOffsets.includes(BigInt(total + 1)), `fetched from ${fetchOffsets.join(', ')}`)
  })
  deepStrictEqual(
    offsets,
    Array.from({ length: total }, (_, i) => BigInt(i))
  )
  ok(!fetchOffsets.includes(BigInt(total)), `fetched from ${fetchOffsets.join(', ')}`)
  ok(fetchOffsets.every((offset, i) => i === 0 || offset >= fetchOffsets[i - 1]))
  await stream.close()
})

test('should drop a suspended response when the offsets are refreshed', async t => {
  const topic = await produceRecords(t)
  const { consumer } = createCountingConsumer(t)
  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.COMMITTED,
    fallbackMode: MessagesStreamFallbackModes.EARLIEST,
    highWaterMark,
    autocommit: false
  })

  const offsets: bigint[] = []
  for await (const message of stream as AsyncIterable<Message<string, string, string, string>>) {
    offsets.push(message.offset)

    if (offsets.length === 50) {
      await message.commit()

      // Simulates a rebalance: the retained records must be discarded and fetched again from the commit
      stream[kRefreshOffsetsAndFetch]()
    }

    if (offsets.length > 50 && message.offset === 50n) {
      break
    }

    ok(offsets.length < total * 2, 'the stream did not restart from the committed offset')
  }

  // Delivery never skips forward: every offset follows the previous one or restarts from the commit
  for (let i = 1; i < offsets.length; i++) {
    ok(offsets[i] === offsets[i - 1] + 1n || offsets[i] === 50n, `offset ${offsets[i]} after ${offsets[i - 1]}`)
  }
})
