import { deepStrictEqual, ok, rejects, strictEqual } from 'node:assert'
import { test, type TestContext } from 'node:test'
import {
  type CommitOptions,
  type Consumer,
  type Message,
  type MessagesProcessOptions,
  type MessagesStream,
  MessagesStreamModes,
  sleep,
  stringDeserializers,
  stringSerializers,
  UserError
} from '../../../src/index.ts'
import { MessagesProcessor } from '../../../src/clients/consumer/messages-processor.ts'
import { createConsumer, createProducer, createTopic, waitFor } from '../../helpers.ts'

type StringMessage = Message<string, string, string, string>

async function produce (
  t: TestContext,
  topic: string,
  messages: { key?: string; value: string; partition?: number }[]
) {
  const producer = createProducer(t, { serializers: stringSerializers })
  await producer.send({ messages: messages.map(message => ({ topic, ...message })) })
}

async function consume (t: TestContext, topic: string, autocommit: boolean | number = false) {
  const consumer = createConsumer<string, string, string, string>(t, { deserializers: stringDeserializers })
  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, autocommit })
  t.after(() => stream.close())
  return { consumer, stream }
}

// Records the offsets committed by the stream, in order
function spyCommits (consumer: Consumer<string, string, string, string>): bigint[][] {
  const commits: bigint[][] = []
  const original = consumer.commit.bind(consumer)
  consumer.commit = ((options: CommitOptions, callback: (error?: Error | null) => void) => {
    commits.push(options.offsets.map(({ offset }) => offset))
    return original(options, callback)
  }) as typeof consumer.commit
  return commits
}

async function committed (consumer: Consumer<string, string, string, string>, topic: string, partitions: number[]) {
  const offsets = await consumer.listCommittedOffsets({ topics: [{ topic, partitions }] })
  return offsets.get(topic)!
}

// Ends the stream once the expected number of messages is handled
function closeAfter (stream: MessagesStream<string, string, string, string>, expected: number) {
  let handled = 0
  return () => {
    if (++handled === expected) {
      setTimeout(() => stream.close(), 100)
    }
  }
}

test('process should refuse a stream with autocommit', async t => {
  const topic = await createTopic(t, true)
  const { stream } = await consume(t, topic, true)

  await rejects(
    stream.process(() => {}),
    (error: Error) => {
      ok(error instanceof UserError)
      ok(error.message.includes('autocommit'))
      return true
    }
  )
})

test('process should refuse a stream in batch mode', async t => {
  const topic = await createTopic(t, true)
  const consumer = createConsumer<string, string, string, string>(t, { deserializers: stringDeserializers })
  const stream = await consumer.consume({ topics: [topic], autocommit: false, batch: 10 })
  t.after(() => stream.close())

  await rejects(
    stream.process(() => {}),
    UserError
  )
})

test('process should validate its options', async t => {
  const topic = await createTopic(t, true)
  const { stream } = await consume(t, topic)

  await rejects(
    stream.process(() => {}, { concurrency: 0 }),
    /concurrency must be a positive integer/
  )
  await rejects(
    stream.process(() => {}, { concurrency: 1.5 }),
    /concurrency must be a positive integer/
  )
  await rejects(
    stream.process(() => {}, { ordering: 'topic' } as unknown as MessagesProcessOptions),
    /ordering must be one of: partition, key, none/
  )
})

test('process should refuse a stream which is already consumed', async t => {
  const topic = await createTopic(t, true)
  const { stream } = await consume(t, topic)

  stream.on('data', () => {})
  await rejects(
    stream.process(() => {}),
    /already being consumed/
  )
})

test('process should handle one message at a time by default and commit each one', async t => {
  const topic = await createTopic(t, true)
  await produce(
    t,
    topic,
    Array.from({ length: 20 }, (_, i) => ({ value: String(i) }))
  )

  const { consumer, stream } = await consume(t, topic)
  const done = closeAfter(stream, 20)
  const values: string[] = []
  let active = 0
  let maxActive = 0

  await stream.process(async message => {
    maxActive = Math.max(maxActive, ++active)
    await sleep(2)
    values.push(message.value)
    active--
    done()
  })

  strictEqual(maxActive, 1)
  deepStrictEqual(
    values,
    Array.from({ length: 20 }, (_, i) => String(i))
  )
  deepStrictEqual(await committed(consumer, topic, [0]), [20n])
})

test('process should not commit a message while an earlier one of its partition is running', async t => {
  const topic = await createTopic(t, true)
  await produce(
    t,
    topic,
    Array.from({ length: 8 }, (_, i) => ({ value: String(i) }))
  )

  const { consumer, stream } = await consume(t, topic)
  const commits = spyCommits(consumer)
  const { promise: gate, resolve: open } = Promise.withResolvers<void>()
  const handled: string[] = []
  const done = closeAfter(stream, 8)

  const processing = stream.process(
    async message => {
      if (message.offset === 0n) {
        await gate
      }

      handled.push(message.value)
      done()
    },
    { concurrency: 4, ordering: 'none' }
  )

  await waitFor(() => {
    if (handled.length < 7) {
      throw new Error('Not handled yet.')
    }
  })
  await sleep(200)

  // Every message after the first one is handled, but the first one holds the commit
  deepStrictEqual(commits, [])

  open()
  await processing

  ok(commits.flat().every(offset => offset === 8n))
  deepStrictEqual(await committed(consumer, topic, [0]), [8n])
})

test('process should keep the order of the messages with the same key and run the other keys in parallel', async t => {
  const topic = await createTopic(t, true, 3)
  const keys = 12
  const total = 360
  await produce(
    t,
    topic,
    Array.from({ length: total }, (_, i) => ({ key: `key-${i % keys}`, value: String(i) }))
  )

  const { consumer, stream } = await consume(t, topic)
  const done = closeAfter(stream, total)
  const byKey = new Map<string, number[]>()
  const activeKeys = new Set<string>()
  let maxActive = 0
  let overlaps = 0

  await stream.process(
    async (message: StringMessage) => {
      if (activeKeys.has(message.key)) {
        overlaps++
      }

      activeKeys.add(message.key)
      maxActive = Math.max(maxActive, activeKeys.size)
      await sleep(Math.random() * 5)
      activeKeys.delete(message.key)

      const values = byKey.get(message.key) ?? []
      values.push(Number(message.value))
      byKey.set(message.key, values)
      done()
    },
    { concurrency: 8, ordering: 'key' }
  )

  strictEqual(overlaps, 0)
  ok(maxActive > 1 && maxActive <= 8, `maxActive was ${maxActive}`)
  strictEqual(byKey.size, keys)

  for (const values of byKey.values()) {
    deepStrictEqual(
      values,
      values.toSorted((a, b) => a - b)
    )
  }

  const offsets = await committed(consumer, topic, [0, 1, 2])
  strictEqual(
    offsets.reduce((sum, offset) => sum + offset, 0n),
    BigInt(total)
  )
})

test('process should not run two messages of the same partition at once with the partition ordering', async t => {
  const topic = await createTopic(t, true, 3)
  const total = 90
  await produce(
    t,
    topic,
    Array.from({ length: total }, (_, i) => ({ key: `key-${i}`, value: String(i), partition: i % 3 }))
  )

  const { stream } = await consume(t, topic)
  const done = closeAfter(stream, total)
  const active = new Set<number>()
  const byPartition = new Map<number, bigint[]>()
  let overlaps = 0
  let maxActive = 0

  await stream.process(
    async (message: StringMessage) => {
      if (active.has(message.partition)) {
        overlaps++
      }

      active.add(message.partition)
      maxActive = Math.max(maxActive, active.size)
      await sleep(Math.random() * 3)
      active.delete(message.partition)

      const offsets = byPartition.get(message.partition) ?? []
      offsets.push(message.offset)
      byPartition.set(message.partition, offsets)
      done()
    },
    { concurrency: 8 }
  )

  strictEqual(overlaps, 0)
  strictEqual(maxActive, 3)

  for (const offsets of byPartition.values()) {
    deepStrictEqual(
      offsets,
      offsets.toSorted((a, b) => (a < b ? -1 : 1))
    )
  }
})

test('process should order the messages without a key with their partition', async t => {
  const topic = await createTopic(t, true)
  const total = 30
  await produce(
    t,
    topic,
    Array.from({ length: total }, (_, i) => ({ value: String(i) }))
  )

  const { stream } = await consume(t, topic)
  const done = closeAfter(stream, total)
  const values: number[] = []
  let active = 0
  let maxActive = 0

  await stream.process(
    async message => {
      maxActive = Math.max(maxActive, ++active)
      await sleep(Math.random() * 3)
      active--
      values.push(Number(message.value))
      done()
    },
    { concurrency: 8, ordering: 'key' }
  )

  strictEqual(maxActive, 1)
  deepStrictEqual(
    values,
    Array.from({ length: total }, (_, i) => i)
  )
})

test('process should stop, commit what is done and reject when the handler fails', async t => {
  const topic = await createTopic(t, true)
  await produce(
    t,
    topic,
    Array.from({ length: 20 }, (_, i) => ({ value: String(i) }))
  )

  const { consumer, stream } = await consume(t, topic)
  const failure = new Error('Handling failed.')
  const started: bigint[] = []

  await rejects(
    stream.process(
      async message => {
        started.push(message.offset)
        if (message.offset === 5n) {
          throw failure
        }

        // The messages already running when the failure happens are awaited
        await sleep(message.offset > 5n ? 50 : 1)
      },
      { concurrency: 4, ordering: 'none' }
    ),
    error => error === failure
  )

  ok(stream.closed || stream.destroyed)
  // Nothing starts once the handler failed
  ok(started.length < 20, `started ${started.length} messages`)
  // The failed message and the ones after it are delivered again
  deepStrictEqual(await committed(consumer, topic, [0]), [5n])
})

test('process should not read ahead more messages than the buffer of the stream', async () => {
  // The stream delivers a fetch partition by partition: partition 1 comes after 2,000 messages of partition 0
  const messages = [
    ...Array.from({ length: 2000 }, (_, i) => ({ partition: 0, offset: BigInt(i) })),
    ...Array.from({ length: 10 }, (_, i) => ({ partition: 1, offset: BigInt(i) }))
  ].map(({ partition, offset }) => ({
    topic: 'topic',
    partition,
    offset,
    key: null,
    commit (callback: (error?: Error) => void) {
      process.nextTick(callback)
    }
  }))

  let read = 0
  const stream = {
    readableHighWaterMark: 100,
    iterator () {
      return (async function * () {
        for (const message of messages) {
          read++
          yield message
        }
      })()
    },
    async close () {}
  }

  const { promise: gate, resolve: release } = Promise.withResolvers<void>()
  const handled: number[] = []
  const processor = new MessagesProcessor<string, string, string, string>(
    stream,
    async message => {
      if (message.partition === 0) {
        await gate
      }

      handled.push(message.partition)
    },
    { concurrency: 4, ordering: 'partition' },
    () => true
  )

  const running = processor.run()
  await sleep(100)

  // Partition 0 is busy and every message read waits behind it: reading stops at the buffer of the stream
  strictEqual(read, 100)
  strictEqual(handled.length, 0)

  release()
  await running

  strictEqual(handled.length, messages.length)
})
