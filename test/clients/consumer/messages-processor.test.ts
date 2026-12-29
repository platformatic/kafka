import { deepStrictEqual, ok, rejects, strictEqual } from 'node:assert'
import { AsyncLocalStorage } from 'node:async_hooks'
import { EventEmitter } from 'node:events'
import { test, type TestContext } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { setFlagsFromString } from 'node:v8'
import { runInNewContext } from 'node:vm'
import { kCreateConnectionPool } from '../../../src/clients/base/base.ts'
import {
  type ClientDiagnosticEvent,
  type CommitOptions,
  type Consumer,
  consumerHandlesChannel,
  type ConsumerOptions,
  type ConsumeOptions,
  COOPERATIVE_STICKY_ASSIGNOR,
  type DiagnosticContext,
  type Message,
  type MessagesProcessOptions,
  MessagesStream,
  MessagesStreamFallbackModes,
  MessagesStreamModes,
  sleep,
  stringDeserializers,
  stringSerializers,
  UserError
} from '../../../src/index.ts'
import { MessagesProcessor } from '../../../src/clients/consumer/messages-processor.ts'
import { kForgetRevokedPartitions } from '../../../src/symbols.ts'
import {
  createConsumer,
  createGroupId,
  createProducer,
  createTopic,
  createTracingChannelVerifier,
  isKafka,
  mockedOperationId,
  waitFor
} from '../../helpers.ts'

type StringMessage = Message<string, string, string, string>
type HandleContext = DiagnosticContext<{ client: unknown; stream: unknown; message: StringMessage }>

const skipConsumerGroupProtocol = { skip: isKafka(['7.5.0', '7.6.0', '7.7.0', '7.8.0', '7.9.0']) }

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

// A stream of a single partition whose commits end with the given callback
function fakeStream (count: number, commit: (offset: bigint, callback: (error?: Error) => void) => void) {
  const messages = Array.from({ length: count }, (_, i) => ({
    topic: 'topic',
    partition: 0,
    offset: BigInt(i),
    key: null,
    commit (callback: (error?: Error) => void) {
      commit(BigInt(i), callback)
    }
  }))

  return {
    consumer: {} as Consumer<string, string, string, string>,
    readableHighWaterMark: 100,
    closed: false,
    iterator () {
      return (async function * () {
        yield * messages
      })()
    },
    async close () {
      this.closed = true
    }
  }
}

// Records the order of the events published on the diagnostic channel, which createTracingChannelVerifier does not keep
function spyHandles (t: TestContext) {
  const events: string[] = []
  const contexts: HandleContext[] = []
  const record = (event: string) => (context: object) => {
    const handleContext = context as HandleContext
    if (event === 'start') {
      contexts.push(handleContext)
    }

    events.push(`${event}:${handleContext.message.offset}`)
  }
  const subscribers = {
    start: record('start'),
    end: record('end'),
    asyncStart: record('asyncStart'),
    asyncEnd: record('asyncEnd'),
    error: record('error')
  }

  consumerHandlesChannel.subscribe(subscribers)
  t.after(() => consumerHandlesChannel.unsubscribe(subscribers))
  return { events, contexts }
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
    consumer: {} as Consumer<string, string, string, string>,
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

test('process should not retain the messages which are already handled', async () => {
  setFlagsFromString('--expose-gc')
  const gc = runInNewContext('gc') as () => void

  const total = 2000
  const handled: WeakRef<object>[] = []
  let retained = total

  const stream = {
    ...fakeStream(0, () => {}),
    iterator () {
      return (async function * () {
        for (let i = 0; i < total; i++) {
          yield {
            topic: 'topic',
            partition: 0,
            offset: BigInt(i),
            key: null,
            commit (callback: (error?: Error) => void) {
              callback()
            }
          }
        }
      })()
    }
  }

  const processor = new MessagesProcessor<string, string, string, string>(
    stream as unknown as MessagesStream<string, string, string, string>,
    async message => {
      handled.push(new WeakRef(message))

      if (handled.length === total) {
        // A WeakRef keeps its target until the end of the job which created it
        await setImmediate()
        gc()
        retained = handled.filter(reference => reference.deref()).length
      }
    },
    { concurrency: 1, ordering: 'partition' },
    () => true
  )

  await processor.run()

  // The processor compacts its queues after 1024 records, so it can still hold some of them
  ok(retained < total * 0.75, `${retained} of the ${total} messages are still retained`)
})

test('process should run the messages of a partition at once with the none ordering', async t => {
  const topic = await createTopic(t, true)
  await produce(
    t,
    topic,
    Array.from({ length: 20 }, (_, i) => ({ key: 'same', value: String(i) }))
  )

  const { consumer, stream } = await consume(t, topic)
  const done = closeAfter(stream, 20)
  let active = 0
  let maxActive = 0

  await stream.process(
    async () => {
      maxActive = Math.max(maxActive, ++active)
      await sleep(20)
      active--
      done()
    },
    { concurrency: 4, ordering: 'none' }
  )

  // Neither the partition nor the key holds the messages back
  strictEqual(maxActive, 4)
  deepStrictEqual(await committed(consumer, topic, [0]), [20n])
})

test('process should reject when a commit fails, without sending it again', async () => {
  const failure = new Error('Commit failed.')
  const commits: bigint[] = []
  const stream = fakeStream(3, (offset, callback) => {
    commits.push(offset)
    setTimeout(() => callback(failure), 10)
  })

  const processor = new MessagesProcessor<string, string, string, string>(
    stream,
    async () => {},
    { concurrency: 1, ordering: 'partition' },
    () => true
  )

  await rejects(processor.run(), error => error === failure)
  ok(stream.closed)
  // The client retries a commit before failing it: process() does not send it again
  strictEqual(commits.filter(offset => offset === 2n).length, 1)
})

test('process should ignore a failed commit of a partition which is no longer assigned', async () => {
  let assigned = true
  const stream = fakeStream(1, (_, callback) => {
    // The partition is revoked while the commit is in flight
    assigned = false
    setTimeout(() => callback(new Error('Commit failed.')), 10)
  })

  const processor = new MessagesProcessor<string, string, string, string>(
    stream,
    async () => {},
    { concurrency: 1, ordering: 'partition' },
    () => assigned
  )

  await processor.run()
  strictEqual(stream.closed, false)
})

test('process should reject, not hang, when the stream is closed while the consumer is not active', async t => {
  const topic = await createTopic(t, true)
  await produce(t, topic, [{ value: '0' }])

  const { consumer, stream } = await consume(t, topic)
  const { promise: gate, resolve: open } = Promise.withResolvers<void>()
  let started = false

  const rejected = rejects(
    stream.process(async () => {
      started = true
      await gate
    }),
    (error: Error) => {
      ok(error instanceof UserError)
      strictEqual(error.message, 'The stream was closed before the offset could be committed.')
      return true
    }
  )

  await waitFor(() => strictEqual(started, true))

  // As after consumer:group:lost: the commit would wait for the next group join, which a closed stream does not see
  t.mock.method(consumer, 'isActive', () => false)
  await stream.close()
  open()

  await rejected
})

const rebalances: {
  name: string
  consumerOptions: Partial<ConsumerOptions<string, string, string, string>>
  consumeOptions: Partial<ConsumeOptions<string, string, string, string>>
  testOptions: { skip?: boolean }
}[] = [
  { name: 'eager', consumerOptions: {}, consumeOptions: {}, testOptions: {} },
  {
    name: 'cooperative',
    consumerOptions: { protocols: [{ name: COOPERATIVE_STICKY_ASSIGNOR, version: 3 }] },
    // Without it, the kept partitions go back to their committed offset and their messages are handled again
    consumeOptions: { keepPositionsOnRebalance: true },
    testOptions: {}
  },
  {
    name: 'consumer protocol',
    consumerOptions: { groupProtocol: 'consumer' },
    consumeOptions: {},
    testOptions: skipConsumerGroupProtocol
  }
]

for (const { name, consumerOptions, consumeOptions, testOptions } of rebalances) {
  test(
    `process should hand over the revoked partitions without losing or overlapping messages (${name})`,
    { ...testOptions, timeout: 60_000 },
    async t => {
      const topic = await createTopic(t, true, 4)
      const groupId = createGroupId()
      const batch = (from: number, length: number) =>
        Array.from({ length }, (_, i) => ({ partition: (from + i) % 4, key: `key-${(from + i) % 40}`, value: String(from + i) }))

      const handled = new Map<string, number>()
      const running = new Map<string, string>()
      let overlaps = 0

      async function start (member: string) {
        const consumer = createConsumer<string, string, string, string>(t, {
          groupId,
          deserializers: stringDeserializers,
          heartbeatInterval: 200,
          ...consumerOptions
        })
        const stream = await consumer.consume({
          topics: [topic],
          mode: MessagesStreamModes.COMMITTED,
          fallbackMode: MessagesStreamFallbackModes.EARLIEST,
          autocommit: false,
          ...consumeOptions
        })
        const counts = { handled: 0 }

        const processing = stream.process(
          async message => {
            const key = `${message.partition}:${message.key}`
            // The key ordering keeps a key on one handler of a member: another one running means the other member
            if (running.has(key)) {
              overlaps++
            }

            running.set(key, member)
            await sleep(20)
            if (running.get(key) === member) {
              running.delete(key)
            }

            counts.handled++
            handled.set(message.value, (handled.get(message.value) ?? 0) + 1)
          },
          { concurrency: 4, ordering: 'key' }
        )

        return { consumer, stream, processing, counts }
      }

      await produce(t, topic, batch(0, 400))
      const first = await start('first')
      await waitFor(() => ok(first.counts.handled >= 50))

      // The second member joins while the first one has messages read and running
      const second = await start('second')
      await waitFor(() => ok((second.consumer.assignments?.[0]?.partitions.length ?? 0) > 0), { timeout: 30_000 })
      await waitFor(() => strictEqual(handled.size, 400), { timeout: 30_000 })

      const secondBefore = second.counts.handled
      await produce(t, topic, batch(400, 200))
      await waitFor(() => strictEqual(handled.size, 600), { timeout: 30_000 })

      await Promise.all([first.stream.close(), second.stream.close()])
      await Promise.all([first.processing, second.processing])

      // Both members handle their own partitions after the rebalance
      ok(second.counts.handled > secondBefore)
      strictEqual(overlaps, 0)
      deepStrictEqual(
        [...handled].filter(([, count]) => count > 1),
        []
      )
      deepStrictEqual(await committed(first.consumer, topic, [0, 1, 2, 3]), [150n, 150n, 150n, 150n])
    }
  )
}

test('process should rejoin in time when an eager revocation waits for a slow handler', { timeout: 60_000 }, async t => {
  const topic = await createTopic(t, true, 2)
  const options = { groupId: createGroupId(), heartbeatInterval: 200, sessionTimeout: 10000, rebalanceTimeout: 10000 }
  await produce(t, topic, [
    { partition: 0, value: '0' },
    { partition: 1, value: '1' }
  ])

  const first = createConsumer<string, string, string, string>(t, { ...options, deserializers: stringDeserializers })
  const stream = await first.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, autocommit: false })
  const { promise: gate, resolve: open } = Promise.withResolvers<void>()
  let started = 0

  // The handlers outlast the rebalance timeout, so the revocation waits until its timeout
  const processing = stream.process(
    async () => {
      started++
      await gate
    },
    { concurrency: 2, ordering: 'partition' }
  )
  await waitFor(() => strictEqual(started, 2))

  const second = createConsumer(t, options)
  await second.topics.trackAll(topic)
  await second.joinGroup()

  // The first member is not left out of the group
  strictEqual(second.assignments?.[0]?.partitions.length, 1)
  await waitFor(() => strictEqual(first.assignments?.[0]?.partitions.length, 1))

  open()
  await stream.close()
  await processing
})

test('process should trace each call of the handler on the diagnostic channel', async t => {
  const { events, contexts } = spyHandles(t)
  const stream = fakeStream(2, (_, callback) => process.nextTick(callback))
  const handled: unknown[] = []

  const processor = new MessagesProcessor<string, string, string, string>(
    stream,
    message => {
      handled.push(message)
      // A sync handler, then an async one
      return message.offset === 0n ? undefined : Promise.resolve()
    },
    { concurrency: 1, ordering: 'partition' },
    () => true
  )

  await processor.run()

  deepStrictEqual(events, [
    'start:0',
    'end:0',
    'asyncStart:0',
    'asyncEnd:0',
    'start:1',
    'end:1',
    'asyncStart:1',
    'asyncEnd:1'
  ])

  for (let i = 0; i < 2; i++) {
    strictEqual(contexts[i].client, stream.consumer)
    strictEqual(contexts[i].stream, stream)
    strictEqual(contexts[i].message, handled[i])
    strictEqual(typeof contexts[i].operationId, 'bigint')
    strictEqual(contexts[i].error, undefined)
  }
})

const failure = new Error('Handler failed.')
const failingHandlers = {
  throws: () => {
    throw failure
  },
  rejects: async () => {
    throw failure
  }
}

for (const [name, handler] of Object.entries(failingHandlers)) {
  test(`process should trace a handler which ${name} as an error on the diagnostic channel`, async t => {
    const { events, contexts } = spyHandles(t)

    const processor = new MessagesProcessor<string, string, string, string>(
      fakeStream(1, (_, callback) => process.nextTick(callback)),
      handler,
      { concurrency: 1, ordering: 'partition' },
      () => true
    )

    await rejects(processor.run(), error => error === failure)

    // A sync throw is published like a rejection, so that every call ends with asyncStart and asyncEnd
    deepStrictEqual(events, ['start:0', 'end:0', 'error:0', 'asyncStart:0', 'asyncEnd:0'])
    strictEqual(contexts[0].error, failure)
  })
}

test('process should run the handler within the stores bound to the diagnostic channel', async t => {
  const { contexts } = spyHandles(t)
  const storage = new AsyncLocalStorage<ClientDiagnosticEvent>()
  consumerHandlesChannel.start.bindStore(storage)
  t.after(() => consumerHandlesChannel.start.unbindStore(storage))

  const seen: unknown[] = []
  const processor = new MessagesProcessor<string, string, string, string>(
    fakeStream(2, (_, callback) => process.nextTick(callback)),
    async () => {
      seen.push(storage.getStore())
      await Promise.resolve()
      seen.push(storage.getStore())
    },
    { concurrency: 1, ordering: 'partition' },
    () => true
  )

  await processor.run()

  // The store of each call is its context, before and after an await
  deepStrictEqual(
    seen.map(store => contexts.indexOf(store as HandleContext)),
    [0, 0, 1, 1]
  )
  strictEqual(storage.getStore(), undefined)
})

test('process should publish its consumer and stream on the diagnostic channel', async t => {
  const topic = await createTopic(t, true)
  await produce(t, topic, [{ value: '0' }])
  const { consumer, stream } = await consume(t, topic)
  let handled: StringMessage | undefined

  const verifyTracingChannel = createTracingChannelVerifier(consumerHandlesChannel, ['client', 'stream', 'message'], {
    start (context: ClientDiagnosticEvent) {
      deepStrictEqual(context, { client: consumer, stream, message: handled, operationId: mockedOperationId })
    },
    asyncStart (context: ClientDiagnosticEvent) {
      strictEqual(context.message, handled)
    },
    error (context: ClientDiagnosticEvent) {
      ok(typeof context === 'undefined')
    }
  })

  await stream.process(message => {
    handled = message
    stream.close(() => {})
  })

  strictEqual(handled?.value, '0')
  verifyTracingChannel()
})

function createProcessStream (partitions: number[] = [0]) {
  const consumer = Object.assign(new EventEmitter(), {
    assignments: [{ topic: 'topic', partitions }],
    isActive: () => true,
    isConnected: () => true,
    [kCreateConnectionPool]: () => ({
      close (callback: (error: Error | null) => void) {
        callback(null)
      }
    })
  }) as unknown as Consumer<string, string, string, string>

  const stream = new MessagesStream<string, string, string, string>(consumer, {
    topics: ['topic'],
    mode: MessagesStreamModes.MANUAL,
    offsets: partitions.map(partition => ({ topic: 'topic', partition, offset: 0n })),
    autocommit: false
  })
  stream._construct = callback => callback()
  stream._read = () => {}

  const committed: string[] = []
  function push (offset: bigint, partition = 0, commit?: (callback: (error?: Error) => void) => void) {
    stream.push({
      topic: 'topic',
      partition,
      offset,
      key: 'same',
      commit (callback: (error?: Error) => void) {
        committed.push(`${partition}:${offset}`)
        if (commit) {
          commit(callback)
        } else {
          process.nextTick(callback)
        }
      }
    })
  }

  function reassign () {
    consumer.assignments = [{ topic: 'topic', partitions: partitions.filter(partition => partition !== 0) }]
    stream[kForgetRevokedPartitions]()
    consumer.assignments = [{ topic: 'topic', partitions }]
    stream[kForgetRevokedPartitions]()
  }

  return { stream, committed, push, reassign }
}

test('process should forget revoked partition tracks before stale handlers finish', { timeout: 5_000 }, async () => {
  const { stream, committed, push, reassign } = createProcessStream()
  const old = Promise.withResolvers<void>()
  const processing = stream.process(message => message.offset === 0n ? old.promise : undefined, {
    concurrency: 2,
    ordering: 'none'
  })

  push(0n)
  await setImmediate()
  reassign()
  push(10n)
  await setImmediate()

  // The new assignment can commit before the old handler finishes.
  deepStrictEqual(committed, ['0:10'])
  old.resolve()
  stream.push(null)
  await processing
  deepStrictEqual(committed, ['0:10'])
})

for (const ordering of ['key', 'partition'] as const) {
  test(`process should isolate lanes across reassignment (${ordering})`, { timeout: 5_000 }, async () => {
    const { stream, committed, push, reassign } = createProcessStream()
    const started: bigint[] = []
    const old = Promise.withResolvers<void>()
    const current = Promise.withResolvers<void>()
    const processing = stream.process(async message => {
      started.push(message.offset)
      if (message.offset === 0n) await old.promise
      if (message.offset === 10n) await current.promise
    }, { concurrency: 3, ordering })

    push(0n)
    push(1n)
    await setImmediate()
    deepStrictEqual(started, [0n])
    reassign()
    push(10n)
    push(11n)
    await setImmediate()
    deepStrictEqual(started, [0n, 10n])

    // Completing the old handler must neither start offset 1 nor release offset 11 early.
    old.resolve()
    await setImmediate()
    deepStrictEqual(started, [0n, 10n])
    current.resolve()
    stream.push(null)
    await processing
    deepStrictEqual(started, [0n, 10n, 11n])
    deepStrictEqual(committed, ['0:10', '0:11'])
  })
}

test('process should ignore a failed commit from before revocation after reassignment', { timeout: 5_000 }, async () => {
  const { stream, push, reassign } = createProcessStream()
  const started = Promise.withResolvers<(error?: Error) => void>()
  const processing = stream.process(() => {})
  push(0n, 0, started.resolve)
  const finish = await started.promise
  reassign()
  finish(new Error('stale commit'))
  stream.push(null)
  await processing
})

test('process should keep a reassigned track when skipping stale runnable entries', { timeout: 5_000 }, async () => {
  const { stream, committed, push, reassign } = createProcessStream([0, 1])
  const handled: string[] = []
  const gate = Promise.withResolvers<void>()
  const processing = stream.process(async message => {
    if (message.partition === 1) await gate.promise
    handled.push(`${message.partition}:${message.offset}`)
  }, { concurrency: 1, ordering: 'none' })

  // Partition 1 occupies the only slot. Both assignments of partition 0 queue behind it.
  push(0n, 1)
  push(0n)
  await setImmediate()
  reassign()
  push(10n)
  await setImmediate()
  gate.resolve()
  stream.push(null)
  await processing
  deepStrictEqual(handled, ['1:0', '0:10'])
  deepStrictEqual(committed, ['1:0', '0:10'])
})
