import { deepStrictEqual, ok, rejects, strictEqual, throws } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { type AddressInfo, connect, createServer, type Socket } from 'node:net'
import { Readable } from 'node:stream'
import { test, type TestContext } from 'node:test'
import * as Prometheus from 'prom-client'
import { kConnections } from '../../../src/clients/base/base.ts'
import { ProtocolError } from '../../../src/errors.ts'
import {
  type CallbackWithPromise,
  type ClientDiagnosticEvent,
  type CommitOptions,
  Consumer,
  type ConsumerOptions,
  consumerReceivesChannel,
  type Deserializers,
  DeserializationErrorActions,
  type DeserializationErrorContext,
  instancesChannel,
  jsonDeserializer,
  type KafkaRecord,
  kNoopCallbackReturnValue,
  type MessageToConsume,
  type Message,
  MessagesStream,
  MessagesStreamFallbackModes,
  MessagesStreamModes,
  MultipleErrors,
  NetworkError,
  parseBroker,
  ProduceAcks,
  Producer,
  type ProducerOptions,
  ResponseError,
  type Serializers,
  sleep,
  type StreamOptions,
  stringDeserializers,
  stringSerializers,
  TimestampTypes,
  UserError
} from '../../../src/index.ts'
import { kFlushLingeringCommits, kHasLingeringCommits } from '../../../src/symbols.ts'
import {
  createAdmin,
  createCreationChannelVerifier,
  createTestGroupId,
  createTestTopic,
  createTopic,
  createTracingChannelVerifier,
  executeWithTimeout,
  isKafka,
  kafkaBootstrapServers,
  kafkaSingleBootstrapServers,
  mockedErrorMessage,
  mockedOperationId,
  mockMetadata,
  mockMethod,
  waitFor
} from '../../helpers.ts'

const defaultRetryDelay = 500

interface ConsumeResult<K = string, V = string, HK = string, HV = string> {
  messages: Message<K, V, HK, HV>[]
  stream: MessagesStream<K, V, HK, HV>
  consumer: Consumer<K, V, HK, HV>
  timeout: boolean
}

// Helper functions
function createProducer<K = string, V = string, HK = string, HV = string> (
  t: TestContext,
  options?: Partial<ProducerOptions<K, V, HK, HV>>
): Producer<K, V, HK, HV> {
  options ??= {}

  const producer = new Producer({
    clientId: `test-producer-${randomUUID()}`,
    bootstrapBrokers: kafkaBootstrapServers,
    serializers: stringSerializers as Serializers<K, V, HK, HV>,
    autocreateTopics: false,
    retryDelay: defaultRetryDelay,
    ...options
  })

  t.after(() => producer.close())

  return producer
}

// This helper creates a consumer and ensure proper termination
function createConsumer<K = string, V = string, HK = string, HV = string> (
  t: TestContext,
  groupId?: string,
  options?: Partial<ConsumerOptions<K, V, HK, HV>>
): Consumer<K, V, HK, HV> {
  options ??= {}

  const consumer = new Consumer<K, V, HK, HV>({
    clientId: `test-consumer-${randomUUID()}`,
    bootstrapBrokers: kafkaBootstrapServers,
    groupId: groupId ?? createTestGroupId(),
    deserializers: stringDeserializers as unknown as Deserializers<K, V, HK, HV>,
    timeout: 1000,
    sessionTimeout: 6000,
    rebalanceTimeout: 6000,
    heartbeatInterval: 1000,
    retries: 1,
    retryDelay: defaultRetryDelay,
    ...options
  })

  t.after(async () => {
    await consumer.close(true)
  })

  return consumer
}

// This function produces sample messages to a topic for testing the consumer
async function produceTestMessages (
  t: TestContext,
  topic: string,
  count = 3,
  options?: Partial<ProducerOptions<string, string, string, string>>,
  startIndex: number = 0
) {
  const producer = createProducer(t, options)

  for (let i = startIndex; i < count + startIndex; i++) {
    await producer.send({
      messages: [
        {
          topic,
          key: `key-${i}`,
          value: `value-${i}`,
          headers: { headerKey: `headerValue-${i}` }
        }
      ],
      acks: ProduceAcks.LEADER
    })
  }
}

// This helper produces test messages with the given timestamp
async function produceTestMessagesAt (
  t: TestContext,
  topic: string,
  timestamp: bigint,
  count: number,
  startIndex: number,
  partition: number = 0
) {
  const producer = createProducer(t)

  for (let i = startIndex; i < count + startIndex; i++) {
    await producer.send({
      messages: [{ topic, partition, key: `key-${i}`, value: `value-${i}`, timestamp }],
      acks: ProduceAcks.LEADER
    })
  }
}

// This helper consumes messages from a topic using a stream
async function consumeMessages<K = string, V = string, HK = string, HV = string> (
  t: TestContext,
  groupId: string,
  topic: string,
  options: Partial<ConsumerOptions<K, V, HK, HV> & StreamOptions> = {}
): Promise<ConsumeResult<K, V, HK, HV>> {
  const consumer = createConsumer<K, V, HK, HV>(t, groupId, options)
  await consumer.topics.trackAll(topic)
  await consumer.joinGroup()
  options.metrics = undefined
  const { groupProtocol, ...consumeOptions } = options

  const stream: MessagesStream<K, V, HK, HV> = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxWaitTime: 4000,
    autocommit: false,
    ...consumeOptions
  })

  const messages: Message<K, V, HK, HV>[] = []
  const { promise, resolve, reject } = Promise.withResolvers<void>()

  function onData (message: Message<K, V, HK, HV>) {
    messages.push(message)

    if (messages.length >= 3) {
      resolve()
    }
  }

  function onEnd () {
    resolve()
  }

  function onError (error: Error) {
    reject(error)
  }

  stream.on('end', onEnd)
  stream.on('error', onError)
  stream.on('data', onData)

  const result = await executeWithTimeout(promise, 5000, 'timeout')

  stream.removeListener('end', onEnd)
  stream.removeListener('error', onError)
  stream.removeListener('data', onData)

  return { messages, stream, consumer, timeout: result === 'timeout' }
}

test('should be an instance of Readable', async t => {
  const created = createCreationChannelVerifier(
    instancesChannel,
    (data: { type: string }) => data.type === 'messages-stream'
  )
  const topic = await createTopic(t, true)

  // Produce test messages
  await produceTestMessages(t, topic)

  const consumer = createConsumer(t, createTestGroupId())

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST
  })

  ok(stream instanceof Readable, 'MessagesStream should be an instance of Readable')
  deepStrictEqual(created(), { type: 'messages-stream', instance: stream })
})

test('should throw error when specifying offsets with non-MANUAL mode', async t => {
  const consumer = createConsumer(t)

  throws(
    () => {
      return new MessagesStream(consumer, {
        topics: [createTestTopic()],
        mode: MessagesStreamModes.LATEST,
        offsets: [{ topic: 'test', partition: 0, offset: 0n }]
      })
    },
    error => {
      ok(error instanceof UserError)
      strictEqual(error.message, 'Cannot specify offsets when the stream mode is not MANUAL.')
      return true
    }
  )
})

test('should throw error when not specifying offsets with MANUAL mode', async t => {
  const consumer = createConsumer(t)

  throws(
    () => {
      return new MessagesStream(consumer, {
        topics: [createTestTopic()],
        mode: MessagesStreamModes.MANUAL
      })
    },
    error => {
      ok(error instanceof UserError)
      strictEqual(error.message, 'Must specify offsets when the stream mode is MANUAL.')
      return true
    }
  )
})

test('should throw error when not specifying fallbackDuration with DURATION fallback mode', async t => {
  const consumer = createConsumer(t)

  throws(
    () => {
      return new MessagesStream(consumer, {
        topics: [createTestTopic()],
        mode: MessagesStreamModes.COMMITTED,
        fallbackMode: MessagesStreamFallbackModes.DURATION
      })
    },
    error => {
      ok(error instanceof UserError)
      strictEqual(error.message, 'Must specify fallbackDuration when the fallback mode is DURATION.')
      return true
    }
  )
})

test('should throw error when specifying fallbackDuration with another fallback mode', async t => {
  const consumer = createConsumer(t)

  throws(
    () => {
      return new MessagesStream(consumer, {
        topics: [createTestTopic()],
        mode: MessagesStreamModes.COMMITTED,
        fallbackMode: MessagesStreamFallbackModes.EARLIEST,
        fallbackDuration: 1000
      })
    },
    error => {
      ok(error instanceof UserError)
      strictEqual(error.message, 'Cannot specify fallbackDuration when the fallback mode is not DURATION.')
      return true
    }
  )
})

test('should reject multiple deserialization error handlers', async t => {
  const consumer = createConsumer(t)

  throws(
    () => {
      return new MessagesStream(consumer, {
        topics: [createTestTopic()],
        onDeserializationError () {
          return DeserializationErrorActions.FAIL
        },
        onCorruptedMessage () {
          return true
        }
      })
    },
    error => {
      ok(error instanceof UserError)
      strictEqual(error.message, 'Cannot specify both onCorruptedMessage and onDeserializationError.')
      return true
    }
  )

  await rejects(
    consumer.consume({
      topics: [createTestTopic()],
      onDeserializationError () {
        return DeserializationErrorActions.FAIL
      },
      onCorruptedMessage () {
        return true
      }
    }),
    error => {
      ok(error instanceof UserError)
      strictEqual(error.message, 'Cannot specify both onCorruptedMessage and onDeserializationError.')
      return true
    }
  )
})

test('should expose context and forward stream context to the stream pool', async t => {
  const streamContext = { scope: 'stream' }
  const consumer = createConsumer(t, undefined, { context: { scope: 'consumer' } })
  const stream = new MessagesStream(consumer, {
    topics: [createTestTopic()],
    context: streamContext
  })

  strictEqual(stream.context, streamContext)
  strictEqual(stream[kConnections].context, streamContext)

  await stream.close()
})

test('should support diagnostic channels', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce test messages
  await produceTestMessages(t, topic, 1)

  const verifyTracingChannel = createTracingChannelVerifier(consumerReceivesChannel, ['client', 'stream', 'result'], {
    start (context: ClientDiagnosticEvent) {
      const raw = context.raw as KafkaRecord
      deepStrictEqual(Buffer.from(raw.key!).toString(), 'key-0')
      deepStrictEqual(Buffer.from(raw.value!).toString(), 'value-0')
      deepStrictEqual(Buffer.from(raw.headers[0][0]!).toString(), 'headerKey')
      deepStrictEqual(Buffer.from(raw.headers[0][1]!).toString(), 'headerValue-0')
      delete context.raw

      deepStrictEqual(context, {
        client: consumer,
        stream,
        operation: 'receive',
        operationId: mockedOperationId
      })
    },
    asyncStart (context: ClientDiagnosticEvent) {
      const message = context.result as Message
      ok(typeof message.timestamp, 'bigint')
      message.timestamp = 0n
      ok(message.leaderEpoch >= 0, 'leaderEpoch should be non-negative')
      message.leaderEpoch = 0

      // The headers and commit are not among the own properties of the message
      deepStrictEqual({ ...message, headers: message.headers, commit: message.commit }, {
        key: 'key-0',
        value: 'value-0',
        headers: new Map([['headerKey', 'headerValue-0']]),
        headerEntries: [['headerKey', 'headerValue-0']],
        topic,
        partition: 0,
        timestamp: 0n,
        timestampType: TimestampTypes.CREATE_TIME,
        offset: 0n,
        leaderEpoch: 0,
        metadata: message.metadata,
        commit: Object.getPrototypeOf(message).commit
      })
    },
    error (context: ClientDiagnosticEvent) {
      ok(typeof context === 'undefined')
    }
  })

  // Consume messages with autocommit
  const { consumer, stream, messages } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    autocommit: true
  })

  strictEqual(messages.length, 1)
  verifyTracingChannel()
})

test('should support autocommit and COMMITTED mode', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce test messages
  await produceTestMessages(t, topic)

  // Consume messages with autocommit
  const {
    consumer: firstConsumer,
    stream: firstStream,
    messages: firstBatch
  } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    autocommit: true
  })

  // Have the first consumer leave the group so that we are sure assignments are sent to the second consumer
  await firstStream.close()
  await firstConsumer.leaveGroup()

  // Consume again with same group ID but using COMMITTED mode
  // If autocommit worked, we shouldn't see any messages
  const { messages: secondBatch } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.COMMITTED
  })

  strictEqual(firstBatch.length, 3, 'Should consume 3 messages in first batch')
  strictEqual(secondBatch.length, 0, 'Should not consume any messages in second batch')
})

test('should expose message.toJSON for easy serialization', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic)

  const { messages } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    autocommit: false
  })

  const message = messages[0]
  const payload = JSON.parse(JSON.stringify(message))

  strictEqual(typeof payload.offset, 'string')
  strictEqual(typeof payload.timestamp, 'string')
  strictEqual(typeof payload.leaderEpoch, 'number')
  deepStrictEqual(payload.headers, [['headerKey', 'headerValue-0']])
})

test('should preserve duplicate header keys and their order', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic, 1)

  const consumer = createConsumer(t, groupId, {
    beforeDeserialization (_payload, type, message, callback) {
      if (type === 'key') {
        message.headers = [
          [Buffer.from('duplicate'), Buffer.from('first')],
          [Buffer.from('duplicate'), Buffer.from('second')]
        ]
      }
      callback(null)
    }
  })
  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxFetches: 1
  })

  const messages = []
  for await (const message of stream) {
    messages.push(message)
  }

  strictEqual(messages.length, 1)
  deepStrictEqual(messages[0].headerEntries, [
    ['duplicate', 'first'],
    ['duplicate', 'second']
  ])
  strictEqual(messages[0].headers.get('duplicate'), 'second')
  const jsonHeaders = messages[0].toJSON().headers
  deepStrictEqual(jsonHeaders, messages[0].headerEntries)
  jsonHeaders.pop()
  jsonHeaders[0][1] = 'changed'
  strictEqual(messages[0].headerEntries.length, 2)
  strictEqual(messages[0].headerEntries[0][1], 'first')
})

test('should preserve duplicate header keys when deserialization errors are continued', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic, 1)

  const consumer = createConsumer(t, groupId, {
    deserializers: {
      ...stringDeserializers,
      headerValue () {
        throw new Error('Cannot deserialize the header value.')
      }
    },
    beforeDeserialization (_payload, type, message, callback) {
      if (type === 'key') {
        message.headers = [
          [Buffer.from('duplicate'), Buffer.from('first')],
          [Buffer.from('duplicate'), Buffer.from('second')]
        ]
      }
      callback(null)
    }
  })
  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxFetches: 1,
    onDeserializationError () {
      return DeserializationErrorActions.CONTINUE
    }
  })

  const messages = await Array.fromAsync(stream)

  strictEqual(messages.length, 1)
  deepStrictEqual(messages[0].headerEntries, [
    [Buffer.from('duplicate'), Buffer.from('first')],
    [Buffer.from('duplicate'), Buffer.from('second')]
  ])
})

test('should support timed autocommits', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce test messages
  await produceTestMessages(t, topic)

  // Consume messages without autocommit
  const { stream, consumer, messages } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    autocommit: 1000
  })

  deepStrictEqual(await messages[0].commit(), kNoopCallbackReturnValue)

  strictEqual(messages.length, 3, 'Should consume 3 messages')

  // Try to get committed offsets for the topic, it should return none
  {
    const committedOffsets = await consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] })
    deepStrictEqual(committedOffsets.get(topic), [-1n])
  }

  // Close the stream, this should wait for autocommitting to finish
  await stream.close()

  // Get committed offsets again
  {
    const committedOffsets = await consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] })
    deepStrictEqual(committedOffsets.get(topic), [messages.at(-1)!.offset + 1n])
  }
})

test('should support timed empty autocommits', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce test messages
  await produceTestMessages(t, topic)

  const consumer = createConsumer(t, groupId)
  const stream = await consumer.consume({
    topics: [topic],
    autocommit: 100
  })

  await sleep(1000)

  // No error should have happened
  strictEqual(stream.errored, null)
})

test('should support manual commits', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce test messages
  await produceTestMessages(t, topic)

  // Consume messages without autocommit
  const {
    consumer: firstConsumer,
    stream: firstStream,
    messages: firstBatch
  } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    autocommit: false
  })

  strictEqual(firstBatch.length, 3, 'Should consume 3 messages in first batch')
  // Manually commit the first message
  await firstBatch[0].commit()

  // Verify committed offset is offset + 1 (next offset to consume)
  const offsets = await firstConsumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] })
  deepStrictEqual(offsets.get(topic), [1n], 'Committed offset should be 1n (offset 0 + 1)')

  // Have the first consumer leave the group so that we are sure assignments are sent to the second consumer
  await firstStream.close()
  await firstConsumer.leaveGroup()

  // Consume again with same group ID but using COMMITTED mode
  const { messages: secondBatch } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.COMMITTED
  })

  // Should receive messages starting from offset after the committed one
  strictEqual(secondBatch.length, 2, 'Should consume 2 messages in second batch')
  deepStrictEqual(secondBatch[0].key, 'key-1', 'First message in second batch should be key-1')
  deepStrictEqual(secondBatch[1].key, 'key-2', 'Second message in second batch should be key-2')
})

test('should commit a message through a method shared by all the messages', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic)

  const { consumer, messages } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    autocommit: false
  })

  strictEqual(messages.length, 3)
  strictEqual(messages[0].commit, messages[1].commit)
  ok(!Object.hasOwn(messages[0], 'commit'))

  // With a callback
  const { promise, resolve, reject } = Promise.withResolvers<void>()
  const returned = messages[1].commit(error => (error ? reject(error) : resolve()))
  strictEqual(returned, undefined)
  await promise

  const offsets = await consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] })
  deepStrictEqual(offsets.get(topic), [2n])
})

test('should commit the offset a message was consumed at when the message is changed', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)
  const otherTopic = await createTopic(t, true)

  await produceTestMessages(t, topic)

  const { consumer, messages } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    autocommit: false
  })

  strictEqual(messages.length, 3)

  const message = messages[1]
  message.topic = otherTopic
  message.partition = 5
  message.offset = 100n
  await message.commit()

  const offsets = await consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] })
  deepStrictEqual(offsets.get(topic), [2n])
})

test('manual commits for the same partition must not let a stale response regress the committed offset', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic)

  const { consumer, messages } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    autocommit: false
  })

  strictEqual(messages.length, 3, 'Should consume 3 messages')

  // Simulate what a slow broker/network round-trip can do to two concurrent manual
  // commits on the same partition: the request for the low offset (message[0]) is sent
  // first and held back, and a second, higher-offset commit (message[2]) is requested
  // while it is still in flight. Without any coordination, that second request would go
  // out on the wire independently and could land before the stale low-offset response is
  // released, which is later overwritten by it. kAutocommit protects against this with a
  // per-partition monotonic merge and a single-flight guard; this test checks manual
  // commit gets the same guarantee.
  const originalCommit = consumer.commit.bind(consumer)
  let heldCall: [CommitOptions, CallbackWithPromise<void>] | null = null

  consumer.commit = ((options: CommitOptions, callback: CallbackWithPromise<void>) => {
    if (options.offsets[0].offset === 1n && !heldCall) {
      heldCall = [options, callback]
      return
    }

    originalCommit(options, callback)
  }) as typeof consumer.commit

  // Fire the low-offset commit first, but its network call gets held back above.
  const lowCommitPromise = messages[0].commit()
  await waitFor(() => {
    if (!heldCall) throw new Error('low-offset commit was not intercepted yet')
  }, { interval: 10, timeout: 2000 })

  // Fire the high-offset commit while the low one is still held. It must not race ahead
  // with its own independent request: it should only be able to land after the held
  // request settles, so do not await it yet or the test would deadlock on the response
  // we are intentionally withholding below.
  const highCommitPromise = messages[2].commit()

  // Release the held, low-offset response.
  consumer.commit = originalCommit
  originalCommit(...(heldCall as unknown as [CommitOptions, CallbackWithPromise<void>]))

  await lowCommitPromise
  await highCommitPromise

  const afterOffsets = await consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] })

  // The stale, lower-offset response must never be allowed to overwrite the higher offset
  // requested while it was in flight — a silent regression that would cause reprocessing
  // of already-handled messages on restart.
  deepStrictEqual(afterOffsets.get(topic), [3n], 'Committed offset must never regress below the highest committed offset')
})

test('manual commit must reject, not hang, when its flush fails with a rejoin-required error', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic)

  const { consumer, stream, messages } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    autocommit: false
  })

  strictEqual(messages.length, 3, 'Should consume 3 messages')

  // The destroy triggered below emits 'error' on the stream; swallow it here so it doesn't
  // surface as an unhandled exception — asserting the destroy itself is this test's concern.
  stream.on('error', () => {})

  // Simulate the broker requiring a group rejoin (e.g. ILLEGAL_GENERATION) right when the
  // flush carrying this manual commit lands. The stream is destroyed in that case, and a
  // destroyed stream never gets another chance to flush a queued commit — the waiter must
  // be rejected immediately instead of being left to hang forever.
  const rejoinError = new ProtocolError('ILLEGAL_GENERATION', null, {}, {})
  consumer.commit = ((_options: CommitOptions, callback: CallbackWithPromise<void>) => {
    callback(rejoinError)
  }) as typeof consumer.commit

  await rejects(messages[0].commit() as Promise<void>, (error: Error) => {
    ok(error instanceof ProtocolError, 'must reject with the rejoin error, not hang')
    return true
  })

  ok(stream.destroyed, 'the stream must be destroyed after a rejoin-required commit failure')
})

test('manual commit queued during a failed, non-rejoin flush gets its own follow-up attempt', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic)

  const { consumer, messages } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    autocommit: false
  })

  strictEqual(messages.length, 3, 'Should consume 3 messages')

  const originalCommit = consumer.commit.bind(consumer)
  let heldCall: [CommitOptions, CallbackWithPromise<void>] | null = null
  let dispatchedCommits = 0

  consumer.commit = ((options: CommitOptions, callback: CallbackWithPromise<void>) => {
    if (options.offsets[0].offset === 1n && !heldCall) {
      heldCall = [options, callback]
      return
    }

    dispatchedCommits++
    originalCommit(options, callback)
  }) as typeof consumer.commit

  // The low-offset commit starts a flush; its network call is held back so a second,
  // higher-offset commit can be queued while it is still in flight — after the snapshot
  // that flush already took, so it is not part of what is about to fail below.
  const lowCommitPromise = messages[0].commit()
  await waitFor(() => {
    if (!heldCall) throw new Error('low-offset commit was not intercepted yet')
  }, { interval: 10, timeout: 2000 })

  const highCommitPromise = messages[2].commit()

  // Without the fix's single-flight coalescing, the high-offset commit would dispatch its
  // own independent request right here instead of waiting for the held flush to settle —
  // which would make this test pass "by accident" regardless of whether the follow-up-flush
  // logic under test actually runs. Catch that directly, not just via the eventual outcome.
  strictEqual(dispatchedCommits, 0, 'the high-offset commit must not dispatch while the low one is still in flight')

  // Fail the held flush with a transient, non-rejoin error. Autocommit is disabled, so
  // there is no periodic timer to retry the still-queued high-offset commit: without a
  // follow-up flush driven right after this failure, it would be stranded forever.
  const transientError = new ProtocolError('NOT_COORDINATOR', null, {}, {})
  const [, heldCallback] = heldCall as unknown as [CommitOptions, CallbackWithPromise<void>]
  heldCallback(transientError)

  await rejects(lowCommitPromise as Promise<void>, (error: Error) => {
    ok(error instanceof ProtocolError, 'must reject with the transient error')
    return true
  })
  await highCommitPromise

  strictEqual(dispatchedCommits, 1, 'the high-offset commit must get exactly one follow-up dispatch after the failed flush')

  const afterOffsets = await consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] })
  deepStrictEqual(afterOffsets.get(topic), [3n], 'The high-offset commit must land via its own follow-up flush')
})

test('commitLinger should commit the messages committed within the linger in one request', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic)

  const { consumer, messages } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    autocommit: false,
    commitLinger: 1000
  })

  strictEqual(messages.length, 3)

  const originalCommit = consumer.commit.bind(consumer)
  const requests: CommitOptions[] = []
  consumer.commit = ((options: CommitOptions, callback: CallbackWithPromise<void>) => {
    requests.push(options)
    originalCommit(options, callback)
  }) as typeof consumer.commit

  const commits: (void | Promise<void>)[] = []
  for (const message of messages) {
    commits.push(message.commit())
    await sleep(50)
  }

  // Nothing is sent before the linger expires
  strictEqual(requests.length, 0)

  await Promise.all(commits)

  strictEqual(requests.length, 1)
  deepStrictEqual(
    requests[0].offsets.map(({ partition, offset }) => [partition, offset]),
    [[0, 3n]]
  )

  const offsets = await consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] })
  deepStrictEqual(offsets.get(topic), [3n])
})

test('commitLinger should wait again for the commits made while a commit is in flight', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic)

  const { consumer, messages } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    autocommit: false,
    commitLinger: 100
  })

  strictEqual(messages.length, 3)

  const originalCommit = consumer.commit.bind(consumer)
  const requests: CommitOptions[] = []
  let heldCall: [CommitOptions, CallbackWithPromise<void>] | null = null
  consumer.commit = ((options: CommitOptions, callback: CallbackWithPromise<void>) => {
    requests.push(options)

    if (!heldCall) {
      heldCall = [options, callback]
      return
    }

    originalCommit(options, callback)
  }) as typeof consumer.commit

  const firstCommit = messages[0].commit()
  await waitFor(() => {
    if (!heldCall) throw new Error('the first commit was not sent yet')
  }, { interval: 10, timeout: 2000 })

  // The linger of the second commit expires while the first one is still in flight
  const secondCommit = messages[2].commit()
  await sleep(300)
  strictEqual(requests.length, 1)

  originalCommit(...(heldCall as unknown as [CommitOptions, CallbackWithPromise<void>]))
  await firstCommit

  // The second commit is not sent at once when the first one completes, but after the linger
  strictEqual(requests.length, 1)
  await secondCommit
  strictEqual(requests.length, 2)
  deepStrictEqual(
    requests[1].offsets.map(({ partition, offset }) => [partition, offset]),
    [[0, 3n]]
  )

  const offsets = await consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] })
  deepStrictEqual(offsets.get(topic), [3n])
})

test('commitLinger should commit the waiting messages when the stream is closed', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic)

  // The linger is longer than the test, so only closing the stream can send the commit
  const { consumer, stream, messages } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    autocommit: false,
    commitLinger: 600_000
  })

  strictEqual(messages.length, 3)

  const commit = messages[2].commit()
  await stream.close()
  await commit

  const offsets = await consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] })
  deepStrictEqual(offsets.get(topic), [3n])
})

test('commitLinger should commit the waiting messages when the stream is destroyed', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic)

  const { consumer, stream, messages } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    autocommit: false,
    commitLinger: 600_000
  })

  strictEqual(messages.length, 3)

  const commit = messages[1].commit()
  stream.destroy()
  await commit

  // A commit made after the stream is destroyed is sent without waiting for the linger
  await messages[2].commit()

  const offsets = await consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] })
  deepStrictEqual(offsets.get(topic), [3n])
})

test('commitLinger should commit the waiting messages when the consumer is closed with force', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic)

  const { consumer, messages } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    autocommit: false,
    commitLinger: 600_000
  })

  strictEqual(messages.length, 3)

  const commit = messages[2].commit()
  await consumer.close(true)
  await commit

  const admin = createAdmin(t)
  const [group] = await admin.listConsumerGroupOffsets({ groups: [groupId] })
  deepStrictEqual(
    group.topics
      .find(({ name }) => name === topic)
      ?.partitions.map(({ partitionIndex, committedOffset }) => [partitionIndex, committedOffset]),
    [[0, 3n]]
  )
})

test('commitLinger should not retry the waiting commits when their flush on close fails', { timeout: 10_000 }, async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic)

  const { consumer, messages } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    autocommit: false,
    commitLinger: 600_000
  })

  strictEqual(messages.length, 3)

  // A transient error, like a coordinator which is not available
  let attempts = 0
  consumer.commit = ((_options: CommitOptions, callback: CallbackWithPromise<void>) => {
    attempts++
    setImmediate(() => callback(new ProtocolError('NOT_COORDINATOR', null, {}, {})))
  }) as typeof consumer.commit

  const rejected = rejects(messages[2].commit() as Promise<void>, (error: Error) => error instanceof ProtocolError)
  await consumer.close(true)
  await rejected

  strictEqual(attempts, 1)
})

test('commitLinger should not destroy the stream when the waiting commits fail with a rejoin-required error on a flush', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic)

  const { consumer, stream, messages } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    autocommit: false,
    commitLinger: 600_000
  })

  strictEqual(messages.length, 3)

  const originalCommit = consumer.commit.bind(consumer)
  consumer.commit = ((_options: CommitOptions, callback: CallbackWithPromise<void>) => {
    callback(new ProtocolError('ILLEGAL_GENERATION', null, {}, {}))
  }) as typeof consumer.commit

  const commit = messages[2].commit() as Promise<void>
  strictEqual(stream[kHasLingeringCommits](), true)

  // As before an eager rejoin, which recovers the membership
  const { promise, resolve } = Promise.withResolvers<Error | null>()
  stream[kFlushLingeringCommits](resolve)
  ok((await promise) instanceof ProtocolError)
  await rejects(commit, (error: Error) => error instanceof ProtocolError)

  strictEqual(stream.destroyed, false)
  strictEqual(stream[kHasLingeringCommits](), false)

  consumer.commit = originalCommit
})

for (const end of ['close', 'destroy'] as const) {
  test(
    `manual commit queued while the consumer is not active must reject, not hang, on stream ${end}`,
    { timeout: 30_000 },
    async t => {
      const groupId = createTestGroupId()
      const topic = await createTopic(t, true)

      await produceTestMessages(t, topic)

      const { consumer, stream, messages } = await consumeMessages(t, groupId, topic, {
        mode: MessagesStreamModes.EARLIEST,
        autocommit: false
      })

      strictEqual(messages.length, 3, 'Should consume 3 messages')

      // The membership is not active, as after consumer:group:lost: the commit waits for the next group join
      t.mock.method(consumer, 'isActive', () => false)
      let dispatchedCommits = 0
      const originalCommit = consumer.commit.bind(consumer)
      consumer.commit = ((options: CommitOptions, callback: CallbackWithPromise<void>) => {
        dispatchedCommits++
        originalCommit(options, callback)
      }) as typeof consumer.commit

      let settled = false
      const commit = messages[0].commit() as Promise<void>
      commit.then(
        () => {
          settled = true
        },
        () => {
          settled = true
        }
      )

      await sleep(100)
      strictEqual(settled, false, 'the commit must wait for the next group join')

      // The stream no longer listens for the join, so nothing would ever send the commit
      if (end === 'close') {
        await stream.close()
      } else {
        stream.destroy()
      }

      const checkError = (error: Error) => {
        ok(error instanceof UserError)
        strictEqual(error.message, 'The stream was closed before the offset could be committed.')
        return true
      }

      await rejects(commit, checkError)

      // A commit made after the stream was closed is rejected at once
      await rejects(messages[1].commit() as Promise<void>, checkError)

      strictEqual(dispatchedCommits, 0)
    }
  )
}

test('manual commit callbacks must be called once when a stream with waiting commits is destroyed', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic)

  const { consumer, stream, messages } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    autocommit: false
  })

  strictEqual(messages.length, 3, 'Should consume 3 messages')
  t.mock.method(consumer, 'isActive', () => false)

  const calls: string[] = []
  messages[0].commit(error => {
    calls.push(`first: ${error?.message}`)

    // Commit again from the callback, as a retry would
    messages[2].commit(error => {
      calls.push(`third: ${error?.message}`)
    })
  })
  messages[1].commit(error => {
    calls.push(`second: ${error?.message}`)
  })

  stream.destroy()

  const message = 'The stream was closed before the offset could be committed.'
  deepStrictEqual(calls, [`first: ${message}`, `third: ${message}`, `second: ${message}`])
})

for (const end of ['close', 'destroy'] as const) {
  test(`commitLinger should reject the waiting commits on stream ${end} while the consumer is not active`, async t => {
    const groupId = createTestGroupId()
    const topic = await createTopic(t, true)

    await produceTestMessages(t, topic)

    const { consumer, stream, messages } = await consumeMessages(t, groupId, topic, {
      mode: MessagesStreamModes.EARLIEST,
      autocommit: false,
      commitLinger: 600_000
    })

    strictEqual(messages.length, 3)

    // As after consumer:group:lost: without the linger, the commit would wait for the next group join
    t.mock.method(consumer, 'isActive', () => false)
    let dispatchedCommits = 0
    const originalCommit = consumer.commit.bind(consumer)
    consumer.commit = ((options: CommitOptions, callback: CallbackWithPromise<void>) => {
      dispatchedCommits++
      originalCommit(options, callback)
    }) as typeof consumer.commit

    const rejected = rejects(messages[2].commit() as Promise<void>, (error: Error) => {
      ok(error instanceof UserError)
      strictEqual(error.message, 'The stream was closed before the offset could be committed.')
      return true
    })

    if (end === 'close') {
      await stream.close()
    } else {
      stream.destroy()
    }

    await rejected
    strictEqual(dispatchedCommits, 0)
  })
}

test('should expose the record batch leader epoch for manual batched commits', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic)

  const { consumer, messages } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    autocommit: false
  })

  strictEqual(messages.length, 3, 'Should consume 3 messages')

  for (const message of messages) {
    ok(message.leaderEpoch >= 0, 'Each message should carry the record batch leader epoch')
  }

  // Commit the last processed offset using the exposed epoch, as a batching application would
  const last = messages.at(-1)!
  await consumer.commit({
    offsets: [{ topic, partition: last.partition, offset: last.offset + 1n, leaderEpoch: last.leaderEpoch }]
  })

  const offsets = await consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] })
  deepStrictEqual(offsets.get(topic), [last.offset + 1n], 'Committed offset should be the last offset + 1')
})

test('should consume messages with LATEST mode', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // LATEST by default
  let messages = []
  const { stream, messages: _messages } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.LATEST,
    maxWaitTime: 1000
  })
  messages = _messages

  // Verify no messages are returned initially
  strictEqual(messages.length, 0, 'Should consume 0 messages')

  const { promise, resolve } = Promise.withResolvers<void>()
  function onData (message: Message<string, string, string, string>) {
    messages.push(message)

    if (messages.length >= 3) {
      stream.removeListener('data', onData)
      resolve()
    }
  }

  stream.on('data', onData)

  // Produce another test messages and wait for them to be consumed
  await produceTestMessages(t, topic, 3, {}, 3)
  await promise

  strictEqual(messages.length, 3, 'Should consume 3 messages')

  for (let i = 0; i < 3; i++) {
    const j = i + 3

    deepStrictEqual(messages[i].key, `key-${j}`, `Message ${j} should have correct key`)
    deepStrictEqual(messages[i].value, `value-${j}`, `Message ${j} should have correct value`)
    deepStrictEqual(messages[i].headers.get('headerKey'), `headerValue-${j}`, `Message ${j} should have correct header`)
    strictEqual(messages[i].topic, topic, `Message ${j} should have correct topic`)
    strictEqual(typeof messages[i].offset, 'bigint', `Message ${j} should have bigint offset`)
    strictEqual(typeof messages[i].timestamp, 'bigint', `Message ${j} should have bigint timestamp`)
    strictEqual(typeof messages[i].commit, 'function', `Message ${j} should have commit function`)
  }
})

test('should keep fetching from an idle topic when requestTimeout is lower than maxWaitTime', async t => {
  const topic = await createTopic(t, true)
  const consumer = createConsumer(t, undefined, { requestTimeout: 1000 })

  let disconnects = 0
  consumer.on('client:broker:disconnect', () => {
    disconnects++
  })

  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.LATEST, maxWaitTime: 2000 })
  const errors: Error[] = []
  stream.on('error', error => {
    errors.push(error)
  })

  // Reading before the wait, so that the stream keeps fetching from the idle topic
  const { promise, resolve } = Promise.withResolvers<Message<string, string, string, string>>()
  stream.on('data', resolve)

  // With nothing to fetch, the broker holds each fetch for maxWaitTime, which is longer than requestTimeout
  await sleep(4500)

  deepStrictEqual(errors, [])
  strictEqual(disconnects, 0)

  await produceTestMessages(t, topic, 1)
  strictEqual((await promise).key, 'key-0')
})

test('should consume messages with EARLIEST mode', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce test messages
  await produceTestMessages(t, topic)

  const { messages } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST
  })

  // Verify messages
  strictEqual(messages.length, 3, 'Should consume 3 messages')

  for (let i = 0; i < 3; i++) {
    deepStrictEqual(messages[i].key, `key-${i}`, `Message ${i} should have correct key`)
    deepStrictEqual(messages[i].value, `value-${i}`, `Message ${i} should have correct value`)
    deepStrictEqual(messages[i].headers.get('headerKey'), `headerValue-${i}`, `Message ${i} should have correct header`)
    strictEqual(messages[i].topic, topic, `Message ${i} should have correct topic`)
    strictEqual(typeof messages[i].offset, 'bigint', `Message ${i} should have bigint offset`)
    strictEqual(typeof messages[i].timestamp, 'bigint', `Message ${i} should have bigint timestamp`)
    ok(messages[i].leaderEpoch >= 0, `Message ${i} should have a non-negative leader epoch`)
    strictEqual(typeof messages[i].commit, 'function', `Message ${i} should have commit function`)
  }
})

test('should consume messages with MANUAL mode', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce test messages
  await produceTestMessages(t, topic)

  // First consume to get current offsets
  const { messages: firstBatch } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST
  })

  strictEqual(firstBatch.length, 3, 'Should consume 3 messages in first batch')

  // Get second message offset
  const secondMessageOffset = firstBatch[1].offset

  // Now use MANUAL mode to start from specific offset
  const secondConsumer = createConsumer(t, createTestGroupId(), {
    clientId: `test-consumer-${randomUUID()}`,
    bootstrapBrokers: kafkaBootstrapServers,
    groupId: createTestGroupId(), // Use different group ID
    deserializers: stringDeserializers
  })

  await secondConsumer.topics.trackAll(topic)
  await secondConsumer.joinGroup()

  const stream = await secondConsumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.MANUAL,
    offsets: [{ topic, partition: 0, offset: secondMessageOffset! }],
    maxWaitTime: 1000
  })

  const manualMessages = []
  for await (const message of stream) {
    manualMessages.push(message)
    if (manualMessages.length >= 2) {
      break // Only consume 2 messages
    }
  }

  strictEqual(manualMessages.length, 2, 'Should consume 2 messages with MANUAL mode')
  deepStrictEqual(manualMessages[0].key, 'key-1', 'First message should be key-1')
  deepStrictEqual(manualMessages[1].key, 'key-2', 'Second message should be key-2')
})

test('should support different fallback modes', async t => {
  const groupIdFail = createTestGroupId()
  const groupIdLatest = createTestGroupId()
  const groupIdEarliest = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce test messages
  await produceTestMessages(t, topic)

  // Test with COMMITTED mode and FAIL fallback
  await rejects(
    async () => {
      await consumeMessages(t, groupIdFail, topic, {
        mode: MessagesStreamModes.COMMITTED,
        fallbackMode: MessagesStreamFallbackModes.FAIL
      })
    },
    error => {
      ok(error instanceof UserError)
      ok(error.message.includes('has no committed offset'), 'Error message should mention no committed offset')
      return true
    }
  )

  // Test with COMMITTED mode and LATEST fallback
  const { messages: latestMessages } = await consumeMessages(t, groupIdLatest, topic, {
    mode: MessagesStreamModes.COMMITTED,
    fallbackMode: MessagesStreamFallbackModes.LATEST
  })

  // With LATEST fallback, we should have no messages (since we haven't produced any after creating the consumer)
  strictEqual(latestMessages.length, 0, 'With LATEST fallback, should not consume any messages')

  // Test with COMMITTED mode and EARLIEST fallback
  const { messages: earliestMessages } = await consumeMessages(t, groupIdEarliest, topic, {
    mode: MessagesStreamModes.COMMITTED,
    fallbackMode: MessagesStreamFallbackModes.EARLIEST
  })

  // With EARLIEST fallback, we should get all messages
  strictEqual(earliestMessages.length, 3, 'With EARLIEST fallback, should consume all messages')
})

test('should start from the first message not older than fallbackDuration with DURATION fallback mode', async t => {
  const topic = await createTopic(t, true)
  const now = BigInt(Date.now())

  await produceTestMessagesAt(t, topic, now - 7_200_000n, 3, 0)
  await produceTestMessagesAt(t, topic, now - 60_000n, 3, 3)

  const { messages } = await consumeMessages(t, createTestGroupId(), topic, {
    deserializers: stringDeserializers,
    mode: MessagesStreamModes.COMMITTED,
    fallbackMode: MessagesStreamFallbackModes.DURATION,
    fallbackDuration: 3_600_000
  })

  deepStrictEqual(
    messages.map(message => message.key),
    ['key-3', 'key-4', 'key-5']
  )
})

test('should start from the latest offset with DURATION fallback mode when no message is recent enough', async t => {
  const topic = await createTopic(t, true)

  await produceTestMessagesAt(t, topic, BigInt(Date.now()) - 7_200_000n, 3, 0)

  const consumer = createConsumer(t, createTestGroupId(), { deserializers: stringDeserializers })
  await consumer.topics.trackAll(topic)
  await consumer.joinGroup()

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.COMMITTED,
    fallbackMode: MessagesStreamFallbackModes.DURATION,
    fallbackDuration: 3_600_000,
    maxWaitTime: 1000
  })

  await once(stream, 'offsets')
  await produceTestMessages(t, topic, 1, {}, 3)

  const [message] = await once(stream, 'data')

  strictEqual(message.key, 'key-3')
  await stream.close()
})

test('should prefer the committed offset over the DURATION fallback mode', async t => {
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic, 6)

  const consumer = createConsumer(t, createTestGroupId(), { deserializers: stringDeserializers })
  await consumer.topics.trackAll(topic)
  await consumer.joinGroup()
  await consumer.commit({ offsets: [{ topic, partition: 0, offset: 4n, leaderEpoch: -1 }] })

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.COMMITTED,
    fallbackMode: MessagesStreamFallbackModes.DURATION,
    fallbackDuration: 3_600_000,
    maxWaitTime: 1000
  })

  const [message] = await once(stream, 'data')

  strictEqual(message.key, 'key-4')
  await stream.close()
})

test('should apply DURATION fallback mode to the partitions without manual offsets', async t => {
  const topic = await createTopic(t, true, 2)
  const now = BigInt(Date.now())

  for (const partition of [0, 1]) {
    await produceTestMessagesAt(t, topic, now - 7_200_000n, 3, partition * 10, partition)
    await produceTestMessagesAt(t, topic, now - 60_000n, 3, partition * 10 + 3, partition)
  }

  const consumer = createConsumer(t, createTestGroupId(), { deserializers: stringDeserializers })

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.MANUAL,
    offsets: [{ topic, partition: 0, offset: 1n }],
    fallbackMode: MessagesStreamFallbackModes.DURATION,
    fallbackDuration: 3_600_000,
    maxWaitTime: 1000
  })

  const firstKeys = new Map<number, string>()
  for await (const message of stream) {
    if (!firstKeys.has(message.partition)) {
      firstKeys.set(message.partition, message.key)
    }

    if (firstKeys.size === 2) {
      break
    }
  }

  deepStrictEqual(Object.fromEntries(firstKeys), { 0: 'key-1', 1: 'key-13' })
})

test('should consume messages from committed transaction, filtering out control markers', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)
  let i = 0
  const { promise, resolve } = Promise.withResolvers<void>()

  // Create a consumer
  const producer = createProducer(t, {
    idempotent: true,
    transactionalId: randomUUID(),
    retryDelay: defaultRetryDelay
  })
  const consumer = createConsumer(t, groupId)

  const messages: Message<string, string, string, string>[] = []
  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.LATEST,
    maxWaitTime: 4000,
    autocommit: false
  })

  stream.on('data', message => {
    messages.push(message)

    if (message.key === 'key-end') {
      resolve()
    }
  })

  // The stream starts from the last stable offset, which it only lists after consume() has returned.
  // Producing before that would make it start after the first transaction.
  await once(stream, 'offsets')

  // Create a first transaction and commit it
  const t1 = await producer.beginTransaction()
  for (let j = 0; j < 3; j++) {
    i++
    await t1.send({ messages: [{ topic, key: `key-${i}`, value: `value-${i}` }] })
  }
  await t1.commit()

  // Create a second transaction and abort it
  const t2 = await producer.beginTransaction()
  for (let j = 0; j < 3; j++) {
    i++
    await t2.send({ messages: [{ topic, key: `key-${i}`, value: `value-${i}` }] })
  }
  await t2.abort()

  // Create a third transaction and commit it
  const t3 = await producer.beginTransaction()
  for (let j = 0; j < 3; j++) {
    i++
    await t3.send({ messages: [{ topic, key: `key-${i}`, value: `value-${i}` }] })
  }
  await t3.commit()

  // Send a final message wihtout a transaction to end consumption
  await producer.send({ messages: [{ topic, key: 'key-end', value: 'value-end' }] })

  await promise

  deepStrictEqual(
    messages.map(m => ({ key: m.key, value: m.value })),
    [
      {
        key: 'key-1',
        value: 'value-1'
      },
      {
        key: 'key-2',
        value: 'value-2'
      },
      {
        key: 'key-3',
        value: 'value-3'
      },
      {
        key: 'key-7',
        value: 'value-7'
      },
      {
        key: 'key-8',
        value: 'value-8'
      },
      {
        key: 'key-9',
        value: 'value-9'
      },
      {
        key: 'key-end',
        value: 'value-end'
      }
    ]
  )
})

test('should support consume-transform-produce patterns', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce 10 messages which will be fed to the consumer
  await produceTestMessages(t, topic, 10)

  // Create a consumer and a producer
  const consumer = createConsumer(t, groupId, { autocommit: false })
  const producer = createProducer(t, {
    idempotent: true,
    transactionalId: randomUUID(),
    retries: 1
  })

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.COMMITTED,
    fallbackMode: MessagesStreamFallbackModes.EARLIEST,
    maxWaitTime: 4000
  })

  const transaction = await producer.beginTransaction()
  await transaction.addConsumer(consumer)

  // Consumer and immediately commit each message
  let i = 0
  for await (const message of stream) {
    await transaction.addOffset(message)

    if (++i === 10) {
      break
    }
  }

  await transaction.commit()
  await waitFor(async () => {
    const committedOffsets = await consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] })
    deepStrictEqual(committedOffsets.get(topic), [10n])
  })
  await consumer.close(true)

  // Now consume again to verify all messages were committed
  const { promise, resolve } = Promise.withResolvers<string>()
  const consumer2 = createConsumer(t, groupId, { autocommit: false })
  const stream2 = await consumer2.consume({
    topics: [topic],
    mode: MessagesStreamModes.COMMITTED,
    fallbackMode: MessagesStreamFallbackModes.EARLIEST,
    maxWaitTime: 4000
  })

  stream2.on('data', message => resolve(message.key))

  // This will return immediately if there are messages
  deepStrictEqual(await executeWithTimeout(promise, 3000, 'timeout'), 'timeout')
})

test('should support maxFetches option', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce test messages
  await produceTestMessages(t, topic, 5)

  const consumer = createConsumer(t, groupId, { deserializers: stringDeserializers })

  await consumer.topics.trackAll(topic)
  await consumer.joinGroup()

  const stream1 = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxWaitTime: 1000,
    maxFetches: 2
  })

  const messages1 = []

  for await (const message of stream1) {
    messages1.push(message)
  }

  const stream2 = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxWaitTime: 1000
  })

  const messages2 = []
  for await (const message of stream2) {
    messages2.push(message)

    if (messages2.length === 3) {
      break
    }
  }

  strictEqual(messages2.length, 3)
})

test('should ignore part of records batchs already consumed', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce test messages - Note that these are parte of the same batch
  // Create a producer with string serializers (uppercase values)
  const producer = createProducer(t, { serializers: stringSerializers })

  // Produce messages
  const messages = []
  for (let i = 0; i < 6; i++) {
    messages.push({
      topic,
      key: `key-${i}`,
      value: `value-${i}`,
      headers: { headerKey: `headerValue-${i}` }
    })
  }

  await producer.send({
    messages,
    acks: ProduceAcks.LEADER
  })

  // Consume messages and commit the fouth one
  const {
    consumer: firstConsumer,
    stream: firstStream,
    messages: firstBatch
  } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    autocommit: false
  })

  // The group coordinator can still be transitioning after the first join.
  // Retry the same offset commit until the coordinator is ready.
  await waitFor(() => firstBatch[3].commit(), { interval: 100, timeout: 10_000 })

  // Have the first consumer leave the group so that we are sure assignments are sent to the second consumer
  await firstStream.close()
  await firstConsumer.leaveGroup()

  // Consume again with same group ID but using COMMITTED mode
  // We should only see the last two messages
  const { messages: secondBatch } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.COMMITTED
  })

  strictEqual(firstBatch.length, 6, 'Should consume 6 messages in first batch')
  strictEqual(secondBatch.length, 2, 'Should consume 2 messages in second batch')
})

test('should support asyncIterator interface', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce test messages
  await produceTestMessages(t, topic)

  const consumer = createConsumer(t, groupId, { deserializers: stringDeserializers })

  await consumer.topics.trackAll(topic)
  await consumer.joinGroup()

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxWaitTime: 1000
  })

  const messages = []
  for await (const message of stream) {
    messages.push(message)
    if (messages.length >= 3) {
      break // Only consume 3 messages
    }
  }

  strictEqual(messages.length, 3, 'Should consume 3 messages using asyncIterator')
  for (let i = 0; i < 3; i++) {
    deepStrictEqual(messages[i].key, `key-${i}`, `Message ${i} should have correct key`)
    deepStrictEqual(messages[i].value, `value-${i}`, `Message ${i} should have correct value`)
  }
})

test('should handle deserialization errors', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Create a producer with string serializers (uppercase values)
  const producer = createProducer(t, { serializers: stringSerializers })

  // Produce messages
  const messages = []
  for (let i = 0; i < 3; i++) {
    messages.push({
      topic,
      key: `key-${i}`,
      value: `value-${i}`,
      headers: { headerKey: `headerValue-${i}` }
    })
  }

  await producer.send({
    messages,
    acks: ProduceAcks.LEADER
  })

  // Consume messages with JSON deserializer for value
  let deserializationError: unknown
  await rejects(
    consumeMessages(t, groupId, topic, {
      mode: MessagesStreamModes.EARLIEST,
      deserializers: {
        ...stringDeserializers,
        value: jsonDeserializer
      },
      onDeserializationError (context) {
        deserializationError = context.error
        strictEqual(context.payloadType, 'value')
        return DeserializationErrorActions.FAIL
      }
    }),
    error => {
      ok(error instanceof UserError)
      strictEqual(error.message, 'Failed to deserialize a message.')
      strictEqual(error.cause, deserializationError)
      ok(error.cause instanceof Error)
      strictEqual(error.cause.message.includes('Unexpected token \'v\', "value-0" is not valid JSON'), true)
      return true
    }
  )
})

test('should allow resuming deserialization errors', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Create a producer with string serializers (uppercase values)
  const producer = createProducer(t, { serializers: stringSerializers })

  // Produce messages
  const messages = []
  for (let i = 0; i < 3; i++) {
    messages.push({
      topic,
      key: `key-${i}`,
      value: `value-${i}`,
      headers: { headerKey: `headerValue-${i}` }
    })
  }

  await producer.send({
    messages,
    acks: ProduceAcks.LEADER
  })

  const deserializationError = new Error('Deserialization error')
  let corruptedKey: string = ''
  let corruptedError: unknown
  const { messages: deserializedMessages } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    deserializers: {
      ...stringDeserializers,
      key (buffer?: Buffer) {
        const deserialized = buffer!.toString('utf-8')

        if (deserialized === 'key-1') {
          throw deserializationError
        }

        return deserialized
      }
    },
    onCorruptedMessage (record, _topic, _partition, _firstTimestamp, _firstOffset, _commit, error) {
      corruptedKey = record.key!.toString('utf-8')
      corruptedError = error
      return false
    }
  })

  deepStrictEqual(
    deserializedMessages.map(m => m.key),
    ['key-0', 'key-2']
  )
  deepStrictEqual(corruptedKey, 'key-1')
  strictEqual(corruptedError, deserializationError)
})

test('should support custom deserializers', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Create a producer with custom serializers (uppercase values)
  const producer = createProducer(t, {
    serializers: {
      key: (key?: string) => Buffer.from(key!),
      value: (value?: string) => Buffer.from(value!.toUpperCase()),
      headerKey: (key?: string) => Buffer.from(key!),
      headerValue: (value?: string) => Buffer.from(value!)
    }
  })

  // Produce test messages
  const messages = []
  for (let i = 0; i < 3; i++) {
    messages.push({
      topic,
      key: `key-${i}`,
      value: `value-${i}`,
      headers: { headerKey: `headerValue-${i}` }
    })
  }

  await producer.send({
    messages,
    acks: ProduceAcks.LEADER
  })

  // Consume messages with custom deserializers
  const { messages: consumedMessages } = await consumeMessages(t, groupId, topic, {
    mode: MessagesStreamModes.EARLIEST,
    deserializers: {
      key: (key?: Buffer) => key?.toString(),
      value: (value?: Buffer) => value?.toString().toLowerCase(),
      headerKey: (key?: Buffer) => key?.toString(),
      headerValue: (value?: Buffer) => value?.toString()
    }
  })

  strictEqual(consumedMessages.length, 3, 'Should consume 3 messages')

  // Values should have been uppercase in Kafka but lowercased by our deserializer
  for (let i = 0; i < 3; i++) {
    deepStrictEqual(consumedMessages[i].key, `key-${i}`, `Message ${i} should have correct key`)
    deepStrictEqual(consumedMessages[i].value, `value-${i}`, `Message ${i} should have lowercase value`)
    deepStrictEqual(
      consumedMessages[i].headers.get('headerKey'),
      `headerValue-${i}`,
      `Message ${i} should have correct header`
    )
  }
})

test('should properly handle close', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce test messages
  await produceTestMessages(t, topic, 1)

  const consumer = createConsumer(t, groupId)

  await consumer.topics.trackAll(topic)
  await consumer.joinGroup()

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    autocommit: true,
    maxWaitTime: 1000
  })

  // Consume one message
  const message = await new Promise(resolve => {
    stream.once('data', message => {
      resolve(message)
    })
  })

  ok(message, 'Should receive at least one message')

  // Close the stream - Issue a second call before the first has completed
  const promise = new Promise<void>((resolve, reject) => {
    stream.close(error => {
      if (error) {
        reject(error)
        return
      }

      resolve()
    })
  })

  await stream.close()
  await promise

  // Wait for a bit to ensure we're properly closed
  await new Promise(resolve => setTimeout(resolve, 100))

  strictEqual(stream.destroyed, true, 'Stream should be destroyed after close')
  strictEqual(stream.readable, false, 'Stream should not be readable after close')

  // Subsequent call to close are no harm
  await stream.close()
})

test('should properly handle going back and forth to empty assignments', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce test messages
  await produceTestMessages(t, topic, 1)

  const firstConsumer = createConsumer(t, groupId)
  const secondConsumer = createConsumer(t, groupId)

  await firstConsumer.topics.trackAll(topic)
  await firstConsumer.joinGroup()
  const rejoinPromise = once(firstConsumer, 'consumer:group:join')
  await secondConsumer.topics.trackAll(topic)
  await secondConsumer.joinGroup()
  await rejoinPromise

  let consumerWithAssignments = firstConsumer
  let consumerWithoutAssignments = secondConsumer

  if (firstConsumer.assignments?.length === 0) {
    consumerWithAssignments = secondConsumer
    consumerWithoutAssignments = firstConsumer
  }

  strictEqual(consumerWithAssignments.assignments!.length, 1, 'Should have one assignment')
  strictEqual(consumerWithoutAssignments.assignments!.length, 0, 'Should have no assignment')

  // Create a stream - It should not process any messages
  const stream = await consumerWithoutAssignments.consume({
    topics: [topic],
    mode: MessagesStreamModes.COMMITTED,
    fallbackMode: MessagesStreamFallbackModes.EARLIEST,
    maxWaitTime: 1000
  })

  // Produce messages
  await produceTestMessages(t, topic, 1)

  // The stream should not receive any message since it has no assignment
  deepStrictEqual(await executeWithTimeout(once(stream, 'data'), 2000), 'timeout')

  // Remove the consumerWithAssignments - The stream should now receive messages
  await consumerWithAssignments.close()
  const [response] = await once(stream, 'data')

  deepStrictEqual(response.key, 'key-0')
})

test('should handle errors from Base.metadata', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce test messages
  await produceTestMessages(t, topic)

  const consumer = createConsumer(t, groupId, { deserializers: stringDeserializers })
  await consumer.topics.trackAll(topic)
  await consumer.joinGroup()

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxWaitTime: 1000
  })

  mockMetadata(consumer, 2)

  const errorPromise = once(stream, 'error')
  const [dataOrError] = (await Promise.race([once(stream, 'data'), errorPromise])) as (Error | object)[]

  strictEqual(dataOrError instanceof MultipleErrors, true)
  strictEqual((dataOrError as Error).message.includes(mockedErrorMessage), true)
})

test('should handle errors from Consumer.fetch', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce test messages
  await produceTestMessages(t, topic)

  const consumer = createConsumer(t, groupId, { deserializers: stringDeserializers })
  await consumer.topics.trackAll(topic)
  await consumer.joinGroup()

  // Override the fetch method to simulate a connection error
  consumer.fetch = function (_options: any, callback: CallbackWithPromise<any>) {
    const connectionError = new MultipleErrors(mockedErrorMessage, [new Error('Connection failed to localhost:9092')])

    callback(connectionError, undefined)
  } as typeof consumer.fetch

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxWaitTime: 1000
  })

  const errorPromise = once(stream, 'error')
  const [dataOrError] = (await Promise.race([once(stream, 'data'), errorPromise])) as (Error | object)[]

  strictEqual(dataOrError instanceof MultipleErrors, true)
  strictEqual((dataOrError as Error).message.includes(mockedErrorMessage), true)
})

test('should consume retained records after a fetch retry returns OFFSET_OUT_OF_RANGE', { timeout: 30_000 }, async t => {
  const topic = await createTopic(t, true)
  await produceTestMessages(t, topic, 10)
  const admin = createAdmin(t)
  await admin.deleteRecords({ topics: [{ name: topic, partitions: [{ partition: 0, offset: 5n }] }] })

  const consumer = createConsumer(t)
  await consumer.topics.trackAll(topic)
  await consumer.joinGroup()

  // Simulate a dropped connection before the broker rejects the expired offset.
  mockMethod(consumer, 'fetch', 1, null, undefined, (original, options, callback) => {
    original(options, (error: Error | null) => {
      ok(error instanceof ResponseError)
      ok(error.findBy('apiId', 'OFFSET_OUT_OF_RANGE'))
      callback(new MultipleErrors('fetch failed 2 times.', [new NetworkError('Connection closed'), error]))
    })
  })

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.MANUAL,
    offsets: [{ topic, partition: 0, offset: 0n }],
    fallbackMode: MessagesStreamFallbackModes.EARLIEST
  })

  const offsets: bigint[] = []
  for await (const message of stream) {
    offsets.push(message.offset)
    if (offsets.length === 5) {
      break
    }
  }

  deepStrictEqual(offsets, [5n, 6n, 7n, 8n, 9n])
})

test('should apply fallback mode after offset out of range fetch errors', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic)

  const consumer = createConsumer(t, groupId, { deserializers: stringDeserializers })
  await consumer.topics.trackAll(topic)
  await consumer.joinGroup()

  const recoveredOffsets: bigint[] = []
  let calls = 0

  mockMethod(
    consumer,
    'fetch',
    () => true,
    null,
    undefined,
    (original, options: any, callback: CallbackWithPromise<any>) => {
      calls++

      if (calls !== 1) {
        recoveredOffsets.push(options.topics[0].partitions[0].fetchOffset)
        original(options, callback)
        return true
      }

      const topicId = options.topics[0].topicId
      const partition = options.topics[0].partitions[0].partition
      const response = {
        throttleTimeMs: 0,
        errorCode: 0,
        sessionId: 0,
        responses: [
          {
            topicId,
            partitions: [
              {
                partitionIndex: partition,
                errorCode: 1,
                highWatermark: 3n,
                lastStableOffset: 3n,
                logStartOffset: 0n,
                abortedTransactions: [],
                preferredReadReplica: -1
              }
            ]
          }
        ]
      }

      callback(new ResponseError(1, 17, { '/responses/0/partitions/0': [1, null] }, response), undefined)
      return true
    }
  )

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.COMMITTED,
    fallbackMode: MessagesStreamFallbackModes.EARLIEST,
    maxWaitTime: 1000
  })

  const [message] = await once(stream, 'data')

  strictEqual(message.key, 'key-0')
  strictEqual(recoveredOffsets[0], 0n)
  await stream.close()
})

for (const { title, recentMessages, expected } of [
  { title: 'the first message not older than fallbackDuration', recentMessages: 3, expected: 3n },
  { title: 'the latest offset when no message is recent enough', recentMessages: 0, expected: 3n }
]) {
  test(`should recover from offset out of range fetch errors with DURATION fallback mode to ${title}`, async t => {
    const topic = await createTopic(t, true)
    const now = BigInt(Date.now())

    await produceTestMessagesAt(t, topic, now - 7_200_000n, 3, 0)
    if (recentMessages) {
      await produceTestMessagesAt(t, topic, now - 60_000n, recentMessages, 3)
    }

    const consumer = createConsumer(t, createTestGroupId(), { deserializers: stringDeserializers })
    await consumer.topics.trackAll(topic)
    await consumer.joinGroup()
    // Start from an offset which is neither the earliest, the latest nor the first recent one
    await consumer.commit({ offsets: [{ topic, partition: 0, offset: 1n, leaderEpoch: -1 }] })

    const { promise: recovered, resolve } = Promise.withResolvers<bigint>()
    let calls = 0

    mockMethod(
      consumer,
      'fetch',
      () => true,
      null,
      undefined,
      (original, options: any, callback: CallbackWithPromise<any>) => {
        calls++

        if (calls !== 1) {
          resolve(options.topics[0].partitions[0].fetchOffset)
          original(options, callback)
          return true
        }

        const topicId = options.topics[0].topicId
        const partition = options.topics[0].partitions[0].partition
        const response = {
          throttleTimeMs: 0,
          errorCode: 0,
          sessionId: 0,
          responses: [
            {
              topicId,
              partitions: [
                {
                  partitionIndex: partition,
                  errorCode: 1,
                  highWatermark: 0n,
                  lastStableOffset: 0n,
                  logStartOffset: 0n,
                  abortedTransactions: [],
                  preferredReadReplica: -1
                }
              ]
            }
          ]
        }

        callback(new ResponseError(1, 17, { '/responses/0/partitions/0': [1, null] }, response), undefined)
        return true
      }
    )

    const stream = await consumer.consume({
      topics: [topic],
      mode: MessagesStreamModes.COMMITTED,
      fallbackMode: MessagesStreamFallbackModes.DURATION,
      fallbackDuration: 3_600_000,
      maxWaitTime: 1000
    })
    const onRecovery = t.mock.fn()
    stream.on('offsetRecovered', onRecovery)
    stream.resume()

    strictEqual(await recovered, expected)
    strictEqual(onRecovery.mock.callCount(), 1)
    deepStrictEqual(onRecovery.mock.calls[0].arguments, [
      { topic, partition: 0, previousOffset: 1n, newOffset: expected, fallbackMode: 'duration' }
    ])
    await stream.close()
  })
}

test('should handle errors from Consumer.commit', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce test messages
  await produceTestMessages(t, topic)

  const consumer = createConsumer(t, groupId, { deserializers: stringDeserializers })
  await consumer.topics.trackAll(topic)
  await consumer.joinGroup()

  // Override the fetch method to simulate a connection error
  consumer.commit = function (_options: any, callback: CallbackWithPromise<any>) {
    const connectionError = new MultipleErrors(mockedErrorMessage, [new Error('Connection failed to localhost:9092')])

    callback(connectionError, undefined)
  } as typeof consumer.commit

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxWaitTime: 1000,
    autocommit: 300
  })

  const autocommitPromise = once(stream, 'autocommit')
  stream.resume()

  const [error] = await autocommitPromise
  stream.pause()

  strictEqual(error instanceof MultipleErrors, true)
  strictEqual(error.message.includes(mockedErrorMessage), true)

  await stream.close()
})

test('should handle errors from Consumer.listOffsets', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce test messages
  await produceTestMessages(t, topic)

  const consumer = createConsumer(t, groupId, { deserializers: stringDeserializers })
  await consumer.topics.trackAll(topic)
  await consumer.joinGroup()

  // Override the fetch method to simulate a connection error
  consumer.listOffsets = function (_options: any, callback: CallbackWithPromise<any>) {
    const connectionError = new MultipleErrors(mockedErrorMessage, [new Error('Connection failed to localhost:9092')])

    callback(connectionError, undefined)
  } as typeof consumer.listOffsets

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxWaitTime: 1000
  })

  const errorPromise = once(stream, 'error')
  const [dataOrError] = (await Promise.race([once(stream, 'data'), errorPromise])) as (Error | object)[]

  strictEqual(dataOrError instanceof MultipleErrors, true)
  strictEqual((dataOrError as Error).message.includes(mockedErrorMessage), true)
})

test('should handle errors from Consumer.listCommittedOffsets', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce test messages
  await produceTestMessages(t, topic)

  const consumer = createConsumer(t, groupId, { deserializers: stringDeserializers })
  await consumer.topics.trackAll(topic)
  await consumer.joinGroup()

  // Override the fetch method to simulate a connection error
  consumer.listCommittedOffsets = function (_options: any, callback: CallbackWithPromise<any>) {
    const connectionError = new MultipleErrors(mockedErrorMessage, [new Error('Connection failed to localhost:9092')])

    callback(connectionError, undefined)
  } as typeof consumer.listCommittedOffsets

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.COMMITTED,
    maxWaitTime: 1000
  })

  const errorPromise = once(stream, 'error')
  const [dataOrError] = (await Promise.race([once(stream, 'data'), errorPromise])) as (Error | object)[]

  strictEqual(dataOrError instanceof MultipleErrors, true)
  strictEqual((dataOrError as Error).message.includes(mockedErrorMessage), true)
})

test('metrics should track the number of consumed messages', async t => {
  const registry = new Prometheus.Registry()
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce test messages
  await produceTestMessages(t, topic)

  {
    const { consumer, messages } = await consumeMessages(t, groupId, topic, {
      mode: MessagesStreamModes.EARLIEST,
      metrics: { registry, client: Prometheus }
    })

    // Verify messages
    strictEqual(messages.length, 3, 'Should consume 3 messages')

    const metrics = await registry.getMetricsAsJSON()
    const consumedMessages = metrics.find(m => m.name === 'kafka_consumed_messages')!

    deepStrictEqual(consumedMessages, {
      aggregator: 'sum',
      help: 'Number of consumed Kafka messages',
      name: 'kafka_consumed_messages',
      type: 'counter',
      values: [
        {
          labels: {},
          value: 3
        }
      ]
    })

    await consumer.close(true)
  }

  {
    const { messages } = await consumeMessages(t, groupId, topic, {
      mode: MessagesStreamModes.EARLIEST,
      metrics: { registry, client: Prometheus }
    })

    // Verify messages
    strictEqual(messages.length, 3, 'Should consume 3 messages')

    const metrics = await registry.getMetricsAsJSON()
    const consumedMessages = metrics.find(m => m.name === 'kafka_consumed_messages')!

    deepStrictEqual(consumedMessages.values[0].value, 6)
  }
})

for (const groupProtocol of ['classic', 'consumer'] as const) {
  const skip = groupProtocol === 'consumer' && isKafka(['7.5.0', '7.6.0', '7.7.0', '7.8.0', '7.9.0'])
  test(`a deleted topic does not stop the other topic (${groupProtocol})`, { skip, timeout: 60_000 }, async t => {
    const admin = createAdmin(t)
    const producer = createProducer(t)
    const groupId = createTestGroupId()
    const kept = await createTopic(t, true, 2)
    const removed = await createTopic(t, true, 2)
    const received = new Set<string>()
    const options = { groupProtocol, groupRemoteAssignor: 'range', heartbeatInterval: 300 }
    const consumers = [createConsumer(t, groupId, options), createConsumer(t, groupId, { ...options, recoverFetchErrors: true })]
    const deletions: string[][] = []

    for (const consumer of consumers) {
      const stream = await consumer.consume({
        topics: [kept, removed],
        mode: MessagesStreamModes.COMMITTED,
        fallbackMode: MessagesStreamFallbackModes.EARLIEST,
        autocommit: 1000
      })
      const deleted: string[] = []
      deletions.push(deleted)
      stream.on('topicDeleted', topic => deleted.push(topic))
      stream.on('data', message => received.add(message.value!))
    }

    async function deliver (topic: string, stage: string) {
      const messages = [0, 1].map(partition => ({ topic, partition, value: `${stage}-${partition}` }))
      await producer.send({ messages })
      await waitFor(() => {
        for (const { value } of messages) {
          ok(received.has(value), value)
        }
      }, { timeout: 15_000 })
    }

    const assigned = () => consumers.map(c => c.assignments?.find(a => a.topic === removed)?.partitions.length ?? 0)
    await waitFor(() => deepStrictEqual(assigned(), [1, 1]), { timeout: 15_000 })
    await deliver(kept, 'before')

    await admin.deleteTopics({ topics: [removed] })
    await waitFor(() => deepStrictEqual(deletions, [[removed], [removed]]), { timeout: 15_000 })
    await deliver(kept, 'after')

    // Let the group revoke the old partitions before recreating the topic with the same name.
    await waitFor(() => deepStrictEqual(assigned(), [0, 0]), { timeout: 15_000 })
    let returnedStaleMetadata = false
    if (groupProtocol === 'consumer') {
      // The coordinator can assign the new UUID before a metadata broker sees the creation.
      const consumer = consumers[0]
      const stale = await consumer.metadata({ topics: [kept, removed], forceUpdate: true })
      strictEqual(stale.topics.get(removed)?.partitionsCount, 0)
      mockMetadata(consumer, () => true, null, null, (original, options, callback) => {
        if (options.forceUpdate && options.topics?.includes(removed)) {
          returnedStaleMetadata = true
          callback(null, stale)
          return false
        }

        original(options, callback)
        return true
      })
    }

    await admin.createTopics({ topics: [removed], partitions: 2 })
    await deliver(removed, 'recreated')
    strictEqual(returnedStaleMetadata, groupProtocol === 'consumer')
    deepStrictEqual(deletions, [[removed], [removed]])
  })
}

test('should properly handle deleting topics in between', { timeout: 30_000 }, async t => {
  const admin = createAdmin(t)
  const topic1 = await createTopic(t)
  const topic2 = await createTopic(t)
  const topic3 = await createTopic(t)

  const consumer = createConsumer(t, undefined, { retries: true })
  await admin.createTopics({ topics: [topic1, topic2, topic3] })

  const stream1 = await consumer.consume({
    topics: [topic1],
    mode: MessagesStreamModes.EARLIEST,
    autocommit: true,
    maxWaitTime: 1000
  })

  t.after(() => stream1.close())
  stream1.resume()

  const deleted = once(stream1, 'topicDeleted')

  await admin.deleteTopics({ topics: [topic1] })

  // Create a second stream. Since it adds a new topic, it will force a metadata refresh
  const stream2 = await consumer.consume({
    topics: [topic2],
    mode: MessagesStreamModes.EARLIEST,
    autocommit: true,
    maxWaitTime: 1000
  })

  t.after(() => stream2.close())
  stream2.resume()

  deepStrictEqual(await deleted, [topic1])
  await once(stream2, 'fetch')
  strictEqual(stream1.destroyed, false)

  // Create a third stream. Since it adds a new topic, it will force a metadata refresh
  const stream3 = await consumer.consume({
    topics: [topic3],
    mode: MessagesStreamModes.EARLIEST,
    autocommit: true,
    maxWaitTime: 1000
  })

  t.after(() => stream3.close())
  stream3.resume()
})

test('should report correct isActive status', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)
  await produceTestMessages(t, topic, 1)

  const consumer = createConsumer(t, groupId)

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxWaitTime: 1000
  })

  await once(stream, 'data')

  // Stream should be live when consumer is live and stream is not closed
  ok(consumer.isActive())
  ok(stream.isActive())

  // Close the stream
  await stream.close()

  // Stream should not be live after close
  strictEqual(stream.isActive(), false)
})

test('should report correct isConnected status', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)
  await produceTestMessages(t, topic, 1)

  const consumer = createConsumer(t, groupId)

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxWaitTime: 1000,
    autocommit: false
  })

  await once(stream, 'data')

  // Stream should be connect when consumer is connected and stream is not closed
  ok(consumer.isConnected())
  ok(stream.isConnected())

  // Close the stream
  await stream.close()

  // Stream should not be live after close
  strictEqual(stream.isConnected(), false)
})

test('should automatically reconnect and resume operations when retries=true', async t => {
  const disconnectPromise = Promise.withResolvers<void>()
  const endPromise = Promise.withResolvers<void>()
  const reconnectionPromise = Promise.withResolvers<void>()
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true, 1, kafkaSingleBootstrapServers)

  // Create a sample server that forwards data to the Kafka broker
  const broker = parseBroker(kafkaSingleBootstrapServers[0])

  const upstreams = new Set<Socket>()
  const proxy = createServer(client => {
    const server = connect(broker.port, broker.host, () => {
      client.pipe(server)
      server.pipe(client)
    })

    upstreams.add(server)
    server.once('close', () => upstreams.delete(server))
    client.on('error', () => server.end())
    server.on('error', () => client.end())
  }).listen(0)

  function disconnect () {
    proxy.close()
    for (const server of upstreams) {
      server.end()
    }
  }
  t.after(disconnect)

  const producer = createProducer(t, { bootstrapBrokers: kafkaSingleBootstrapServers })
  const port = (proxy.address() as AddressInfo).port

  // Create the consumer to the proxy
  const consumer = createConsumer(t, groupId, { bootstrapBrokers: [`localhost:${port}`], retries: true })
  consumer.on('client:broker:disconnect', () => disconnectPromise.resolve())

  // Continously consume messages
  const messages: Message<string, string, string, string>[] = []
  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxWaitTime: 100,
    maxBytes: 10
  })

  stream.on('data', message => {
    messages.push(message)

    if (message.value === 'end') {
      endPromise.resolve()
      stream.removeAllListeners('data')
    }
  })

  // Keep producing during the outage, but never leave a send running after the test.
  const stop = new AbortController()
  const signal = AbortSignal.any([stop.signal, t.signal])
  async function produce () {
    while (!signal.aborted) {
      await producer.send({
        messages: [{ topic, key: randomUUID(), value: randomUUID() }],
        acks: ProduceAcks.NO_RESPONSE
      })
      await sleep(100)
    }
  }

  const production = produce()
  try {
    disconnect()
    await Promise.race([disconnectPromise.promise, production])

    // Let the consumer attempt reconnection before reopening the proxy.
    await sleep(1000)
    consumer.once('client:broker:connect', reconnectionPromise.resolve)
    proxy.listen(port)
    await Promise.race([reconnectionPromise.promise, production])
  } finally {
    stop.abort()
    await production
  }

  // End the production and wait for all messages to be consumed
  await producer.send({ messages: [{ topic, key: randomUUID(), value: 'end' }], acks: ProduceAcks.NO_RESPONSE })
  await endPromise.promise

  // Verify that no messages were lost
  for (let i = 1; i < messages.length; i++) {
    deepStrictEqual(messages[i].offset - messages[i - 1].offset, 1n)
  }
})

test('should retry fetch when all partition leaders are inflight', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce test messages
  await produceTestMessages(t, topic, 3)

  const consumer = createConsumer(t, groupId, { deserializers: stringDeserializers })
  await consumer.topics.trackAll(topic)
  await consumer.joinGroup()

  // Wrap consumer.fetch to delay the first call, simulating a slow broker.
  // This forces the stream into the state where inflightNodes is non-empty
  // but no new requests can be built, triggering the delayed retry.
  const originalFetch = consumer.fetch.bind(consumer)
  let calls = 0
  consumer.fetch = function (options: any, callback: CallbackWithPromise<any>) {
    calls++

    if (calls === 1) {
      // Delay the first fetch callback so the node stays inflight
      // while the stream attempts another fetch cycle
      setTimeout(() => {
        originalFetch(options, callback)
      }, 100)
      return
    }

    originalFetch(options, callback)
  } as typeof consumer.fetch

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxWaitTime: 1000,
    autocommit: false
  })

  const messages: Message<string, string, string, string>[] = []

  for await (const message of stream) {
    messages.push(message)

    if (messages.length >= 3) {
      break
    }
  }

  strictEqual(messages.length, 3)
  // Verify the fetch was called more than once, confirming the retry path was exercised
  ok(calls >= 2, `Expected at least 2 fetch calls, got ${calls}`)

  await stream.close()
})

test('should handle close errors from ConnectionPool.close', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  // Produce test messages
  await produceTestMessages(t, topic, 1)

  const consumer = createConsumer(t, groupId)

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    autocommit: true,
    maxWaitTime: 1000
  })

  // Mock the connection to fail
  mockMethod(
    stream[kConnections],
    'close',
    1,
    new MultipleErrors('Cannot close the pool.', [new Error('Cannot close the pool.')])
  )

  // Attempt to find coordinator with the mocked connection
  try {
    await stream.close()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes('Cannot close the pool.'), true)
  }
})

test('should support sync beforeDeserialization hooks', async t => {
  const originalEmitWarning = process.emitWarning
  process.emitWarning = ((..._args: Parameters<typeof process.emitWarning>) => {}) as typeof process.emitWarning

  try {
    const groupId = createTestGroupId()
    const topic = await createTopic(t, true)

    // Produce test messages
    await produceTestMessages(t, topic, 1)

    // Consume messages with autocommit
    const consumer = await createConsumer(t, groupId, {
      deserializers: stringDeserializers,
      beforeDeserialization (_, type, message, callback) {
        if (type === 'key') {
          message.key = message.key!.reverse()
          message.value = message.value!.reverse()
        }

        callback(null)
      }
    })

    const stream = await consumer.consume({
      topics: [topic],
      mode: MessagesStreamModes.EARLIEST,
      maxFetches: 1
    })

    const messages = []
    for await (const message of stream) {
      messages.push(message)
    }

    strictEqual(messages.length, 1)
    deepStrictEqual(messages[0].key, '0-yek')
    deepStrictEqual(messages[0].value, '0-eulav')
  } finally {
    process.emitWarning = originalEmitWarning
  }
})

test('should shortcircuit beforeDeserialization hooks when no records are fetched', async t => {
  const originalEmitWarning = process.emitWarning
  process.emitWarning = ((..._args: Parameters<typeof process.emitWarning>) => {}) as typeof process.emitWarning

  try {
    const groupId = createTestGroupId()
    const topic = await createTopic(t, true)
    let hookCalls = 0

    const consumer = await createConsumer(t, groupId, {
      deserializers: stringDeserializers,
      beforeDeserialization () {
        hookCalls++
      }
    })

    const stream = await consumer.consume({
      topics: [topic],
      mode: MessagesStreamModes.EARLIEST,
      maxFetches: 1
    })

    const messages = []
    for await (const message of stream) {
      messages.push(message)
    }

    strictEqual(messages.length, 0)
    strictEqual(hookCalls, 0)
  } finally {
    process.emitWarning = originalEmitWarning
  }
})

test('should handle sync beforeDeserialization errors', async t => {
  const originalEmitWarning = process.emitWarning
  process.emitWarning = ((..._args: Parameters<typeof process.emitWarning>) => {}) as typeof process.emitWarning

  try {
    const groupId = createTestGroupId()
    const topic = await createTopic(t, true)

    // Produce test messages
    await produceTestMessages(t, topic, 1)

    // Consume messages with autocommit
    const consumer = await createConsumer(t, groupId, {
      deserializers: stringDeserializers,
      beforeDeserialization (_u1, _u2, _u3, callback) {
        callback(new MultipleErrors(mockedErrorMessage, []))
      }
    })

    const stream = await consumer.consume({
      topics: [topic],
      mode: MessagesStreamModes.EARLIEST,
      maxFetches: 1
    })

    try {
      const messages = []
      for await (const message of stream) {
        messages.push(message)
      }

      throw new Error('Expected error not thrown')
    } catch (error) {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual(error.message.includes(mockedErrorMessage), true)
    }
  } finally {
    process.emitWarning = originalEmitWarning
  }
})

test('should support async beforeDeserialization hooks', async t => {
  const originalEmitWarning = process.emitWarning
  process.emitWarning = ((..._args: Parameters<typeof process.emitWarning>) => {}) as typeof process.emitWarning

  try {
    const groupId = createTestGroupId()
    const topic = await createTopic(t, true)

    // Produce test messages
    await produceTestMessages(t, topic, 1)

    // Consume messages with autocommit
    const consumer = await createConsumer(t, groupId, {
      deserializers: stringDeserializers,
      async beforeDeserialization (_, type, message) {
        if (type === 'key') {
          message.key = message.key!.reverse()
          message.value = message.value!.reverse()
        }
      }
    })

    const stream = await consumer.consume({
      topics: [topic],
      mode: MessagesStreamModes.EARLIEST,
      maxFetches: 1
    })

    const messages = []
    for await (const message of stream) {
      messages.push(message)
    }

    strictEqual(messages.length, 1)
    deepStrictEqual(messages[0].key, '0-yek')
    deepStrictEqual(messages[0].value, '0-eulav')
  } finally {
    process.emitWarning = originalEmitWarning
  }
})

test('should handle async beforeDeserialization hooks errors', async t => {
  const originalEmitWarning = process.emitWarning
  process.emitWarning = ((..._args: Parameters<typeof process.emitWarning>) => {}) as typeof process.emitWarning

  try {
    const groupId = createTestGroupId()
    const topic = await createTopic(t, true)

    // Produce test messages
    await produceTestMessages(t, topic, 1)

    // Consume messages with autocommit
    const consumer = await createConsumer(t, groupId, {
      deserializers: stringDeserializers,
      async beforeDeserialization () {
        throw new MultipleErrors(mockedErrorMessage, [])
      }
    })

    const stream = await consumer.consume({
      topics: [topic],
      mode: MessagesStreamModes.EARLIEST,
      maxFetches: 1
    })

    try {
      const messages = []
      for await (const message of stream) {
        messages.push(message)
      }

      throw new Error('Expected error not thrown')
    } catch (error) {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual(error.message.includes(mockedErrorMessage), true)
    }
  } finally {
    process.emitWarning = originalEmitWarning
  }
})

test('should expose the metadata added by deserializers on the consumed messages', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic, 2)

  const consumer = createConsumer(t, groupId, {
    deserializers: {
      ...stringDeserializers,
      value (data?: Buffer, _?: Map<string, string>, message?: MessageToConsume) {
        message!.metadata = { valueLength: data!.length }
        return stringDeserializers.value(data)
      }
    } as unknown as Deserializers<string, string, string, string>
  })

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxFetches: 1
  })

  const messages: Message<string, string, string, string>[] = []
  for await (const message of stream) {
    messages.push(message)
  }

  strictEqual(messages.length, 2)
  strictEqual(messages[0].metadata.valueLength, 7)
  strictEqual(messages[1].metadata.valueLength, 7)

  // The metadata added by the consumer is preserved and each message gets its own object
  strictEqual((messages[0].metadata.consumer as { groupId: string }).groupId, groupId)
  ok(messages[0].metadata !== messages[1].metadata)
})

test('should deliver the raw payload when deserialization errors are continued', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  const producer = createProducer(t, { serializers: stringSerializers })
  await producer.send({
    messages: [
      { topic, key: 'key-0', value: 'value-0', headers: { headerKey: 'headerValue-0' } },
      { topic, key: 'key-1', value: '{"a":1}', headers: { headerKey: 'headerValue-1' } }
    ],
    acks: ProduceAcks.LEADER
  })

  const failures: DeserializationErrorContext[] = []
  const consumer = createConsumer(t, groupId, {
    deserializers: {
      ...stringDeserializers,
      value: jsonDeserializer
    } as unknown as Deserializers<string, string, string, string>
  })

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxFetches: 1,
    onDeserializationError (context) {
      failures.push(context)
      return DeserializationErrorActions.CONTINUE
    }
  })

  const messages = await Array.fromAsync(stream)

  strictEqual(messages.length, 2)
  strictEqual(failures.length, 1)
  strictEqual(failures[0].payloadType, 'value')

  // The value which could not be parsed is delivered as it was received
  deepStrictEqual(messages[0].value, Buffer.from('value-0'))
  deepStrictEqual(messages[0].metadata.deserializationError, {
    error: failures[0].error,
    payloadType: 'value'
  })

  // Whatever was deserialized before the failure is kept
  strictEqual(messages[0].key, 'key-0')
  deepStrictEqual(Array.from(messages[0].headers.entries()), [['headerKey', 'headerValue-0']])

  // The messages which could be deserialized are unaffected
  deepStrictEqual(messages[1].value, { a: 1 })
  strictEqual(messages[1].metadata.deserializationError, undefined)
})

test('should deliver the whole message raw when a key deserialization error is continued', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  const producer = createProducer(t, { serializers: stringSerializers })
  await producer.send({
    messages: [{ topic, key: 'key-0', value: 'value-0', headers: { headerKey: 'headerValue-0' } }],
    acks: ProduceAcks.LEADER
  })

  const consumer = createConsumer(t, groupId, {
    deserializers: {
      ...stringDeserializers,
      key () {
        throw new Error('Cannot deserialize the key.')
      }
    } as unknown as Deserializers<string, string, string, string>
  })

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxFetches: 1,
    onDeserializationError () {
      return DeserializationErrorActions.CONTINUE
    }
  })

  const messages = await Array.fromAsync(stream)

  strictEqual(messages.length, 1)

  // The key failed, so it and the value which was never attempted are raw, the headers are kept
  deepStrictEqual(messages[0].key, Buffer.from('key-0'))
  deepStrictEqual(messages[0].value, Buffer.from('value-0'))
  deepStrictEqual(Array.from(messages[0].headers.entries()), [['headerKey', 'headerValue-0']])
  strictEqual(
    (messages[0].metadata.deserializationError as { payloadType: string }).payloadType,
    'key'
  )
})

test('should deliver all the headers raw when a header deserialization error is continued', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  const producer = createProducer(t, { serializers: stringSerializers })
  await producer.send({
    messages: [{ topic, key: 'key-0', value: 'value-0', headers: { first: 'one', second: 'two', third: 'three' } }],
    acks: ProduceAcks.LEADER
  })

  const consumer = createConsumer(t, groupId, {
    deserializers: {
      ...stringDeserializers,
      headerValue (data?: Buffer) {
        if (data?.toString() === 'two') {
          throw new Error('Cannot deserialize the header value.')
        }

        return data?.toString()
      }
    } as unknown as Deserializers<string, string, string, string>
  })

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxFetches: 1,
    onDeserializationError () {
      return DeserializationErrorActions.CONTINUE
    }
  })

  const messages = await Array.fromAsync(stream)
  const expected = [
    [Buffer.from('first'), Buffer.from('one')],
    [Buffer.from('second'), Buffer.from('two')],
    [Buffer.from('third'), Buffer.from('three')]
  ]

  strictEqual(messages.length, 1)
  strictEqual((messages[0].metadata.deserializationError as { payloadType: string }).payloadType, 'headerValue')

  // The header which was deserialized before the failure and the one which was never attempted are raw as well
  deepStrictEqual(messages[0].headerEntries, expected)
  deepStrictEqual(Array.from(messages[0].headers.entries()), expected)
  deepStrictEqual(messages[0].key, Buffer.from('key-0'))
  deepStrictEqual(messages[0].value, Buffer.from('value-0'))
})

test('should continue past a failing beforeDeserialization hook when errors are continued', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic, 2)

  const consumer = createConsumer(t, groupId, {
    deserializers: stringDeserializers as unknown as Deserializers<string, string, string, string>,
    beforeDeserialization (_payload, type, _message, callback) {
      callback(type === 'value' ? new UserError('Hook failed.') : null)
    }
  })

  const failures: DeserializationErrorContext[] = []
  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxFetches: 1,
    onDeserializationError (context) {
      failures.push(context)
      return DeserializationErrorActions.CONTINUE
    }
  })

  const messages = await Array.fromAsync(stream)

  strictEqual(messages.length, 2)
  strictEqual(failures.length, 2)
  strictEqual(failures[0].payloadType, 'value')
  strictEqual((failures[0].error as UserError).message, 'Hook failed.')

  // Nothing was deserialized, so the whole message is delivered raw
  deepStrictEqual(messages[0].key, Buffer.from('key-0'))
  deepStrictEqual(messages[0].value, Buffer.from('value-0'))
  deepStrictEqual(Array.from(messages[0].headers.entries()), [[Buffer.from('headerKey'), Buffer.from('headerValue-0')]])
})

test('should skip messages whose beforeDeserialization hook failed when errors are skipped', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic, 2)

  const consumer = createConsumer(t, groupId, {
    deserializers: stringDeserializers as unknown as Deserializers<string, string, string, string>,
    beforeDeserialization (_payload, type, _message, callback) {
      callback(type === 'value' ? new UserError('Hook failed.') : null)
    }
  })

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxFetches: 1,
    onDeserializationError () {
      return DeserializationErrorActions.SKIP
    }
  })

  const messages = await Array.fromAsync(stream)
  strictEqual(messages.length, 0)
})

test('should destroy the stream with the original error when a hook failure is not continued', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic, 1)

  const consumer = createConsumer(t, groupId, {
    deserializers: stringDeserializers as unknown as Deserializers<string, string, string, string>,
    beforeDeserialization (_payload, type, _message, callback) {
      callback(type === 'value' ? new UserError('Hook failed.') : null)
    }
  })

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxFetches: 1,
    onDeserializationError () {
      return DeserializationErrorActions.FAIL
    }
  })

  const error = (await Array.fromAsync(stream).catch((error: Error) => error)) as UserError

  /*
    Routing hook failures through the handler must not change the error the caller already saw:
    a hook failure which is not continued still surfaces as the error the hook produced.
  */
  strictEqual(error instanceof UserError, true)
  strictEqual(error.message, 'Hook failed.')
  strictEqual(error.cause, undefined)
})

test('should skip only the message whose beforeDeserialization hook throws synchronously', async t => {
  const groupId = createTestGroupId()
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic, 3)

  const consumer = createConsumer(t, groupId, {
    beforeDeserialization (payload, type, _message, callback) {
      if (type === 'value' && payload!.toString() === 'value-1') {
        throw new UserError('Hook failed.')
      }

      callback(null)
    }
  })

  const failures: DeserializationErrorContext[] = []
  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxFetches: 1,
    onDeserializationError (context) {
      failures.push(context)
      return DeserializationErrorActions.SKIP
    }
  })

  const messages = await Array.fromAsync(stream)

  deepStrictEqual(
    messages.map(message => message.value),
    ['value-0', 'value-2']
  )
  strictEqual(failures.length, 1)
  strictEqual(failures[0].offset, 1n)
  strictEqual(failures[0].payloadType, 'value')
  strictEqual((failures[0].error as UserError).message, 'Hook failed.')
})

test('should destroy the stream when a beforeDeserialization hook throws synchronously', async t => {
  const topic = await createTopic(t, true)

  await produceTestMessages(t, topic, 1)

  const consumer = createConsumer(t, undefined, {
    beforeDeserialization () {
      throw new UserError('Hook failed.')
    }
  })

  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, maxFetches: 1 })

  await rejects(Array.fromAsync(stream), { code: 'PLT_KFK_USER', message: 'Hook failed.' })
})

test('should create the headers of a message without headers when they are read', async t => {
  const topic = await createTopic(t, true)
  const producer = createProducer<string, string, string, string>(t, { serializers: stringSerializers })
  await producer.send({
    messages: [
      { topic, key: 'key-0', value: 'value-0' },
      { topic, key: 'key-1', value: 'value-1' },
      { topic, key: 'key-2', value: 'value-2', headers: { name: 'value' } }
    ]
  })

  const consumer = createConsumer(t)
  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, maxFetches: 1 })
  const [first, second, third] = await Array.fromAsync(stream)

  // The same empty map is returned every time, and it belongs to its message only
  ok(first.headers instanceof Map)
  strictEqual(first.headers.size, 0)
  strictEqual(first.headers, first.headers)
  first.headers.set('added', 'later')
  deepStrictEqual(first.headers, new Map([['added', 'later']]))
  strictEqual(second.headers.size, 0)
  deepStrictEqual(first.headerEntries, [])

  // The headers can be replaced
  const replacement = new Map([['other', 'headers']])
  second.headers = replacement
  strictEqual(second.headers, replacement)

  deepStrictEqual(third.headers, new Map([['name', 'value']]))
  deepStrictEqual(third.headerEntries, [['name', 'value']])

  deepStrictEqual(first.toJSON().headers, [])
  deepStrictEqual(third.toJSON().headers, [['name', 'value']])
  deepStrictEqual(JSON.parse(JSON.stringify(third)).headers, [['name', 'value']])
})

test('should build the headers of a message with headers when they are read', async t => {
  const topic = await createTopic(t, true)
  const producer = createProducer<string, string, string, string>(t, { serializers: stringSerializers })
  await producer.send({
    messages: [
      { topic, key: 'key-0', value: 'value-0', headers: { first: 'one', second: 'two' } },
      { topic, key: 'key-1', value: 'value-1', headers: { first: 'three' } }
    ]
  })

  const consumer = createConsumer(t)
  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, maxFetches: 1 })
  const [first, second] = await Array.fromAsync(stream)

  deepStrictEqual(first.headerEntries, [
    ['first', 'one'],
    ['second', 'two']
  ])
  deepStrictEqual(
    first.headers,
    new Map([
      ['first', 'one'],
      ['second', 'two']
    ])
  )

  // The same map is returned every time, and it belongs to its message only
  strictEqual(first.headers, first.headers)
  first.headers.set('added', 'later')
  strictEqual(first.headers.get('added'), 'later')
  deepStrictEqual(second.headers, new Map([['first', 'three']]))
})

test('should give the headers to custom deserializers when a message has headers', async t => {
  const topic = await createTopic(t, true)
  const producer = createProducer<string, string, string, string>(t, { serializers: stringSerializers })
  await producer.send({ messages: [{ topic, key: 'key-0', value: 'value-0', headers: { first: 'one', second: 'two' } }] })

  const received: unknown[] = []
  const consumer = createConsumer<string, string, string, string>(t, undefined, {
    deserializers: {
      key (data, headers) {
        received.push(new Map(headers))
        return data?.toString()
      },
      value (data, headers) {
        received.push(headers)
        return data?.toString()
      },
      headerKey: stringDeserializers.headerKey,
      headerValue: stringDeserializers.headerValue
    }
  })

  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, maxFetches: 1 })
  const [message] = await Array.fromAsync(stream)
  const expected = new Map([
    ['first', 'one'],
    ['second', 'two']
  ])

  deepStrictEqual(received, [expected, expected])
  // The deserializers are given the map of the message itself
  strictEqual(message.headers, received[1])
})

test('should give the headers to custom deserializers when a message has no headers', async t => {
  const topic = await createTopic(t, true)
  const producer = createProducer<string, string, string, string>(t, { serializers: stringSerializers })
  await producer.send({ messages: [{ topic, key: 'key-0', value: 'value-0' }] })

  const received: unknown[] = []
  const consumer = createConsumer<string, string, string, string>(t, undefined, {
    deserializers: {
      key (data, headers) {
        received.push(headers)
        return data?.toString()
      },
      value (data, headers) {
        received.push(headers)
        return data?.toString()
      },
      headerKey: stringDeserializers.headerKey,
      headerValue: stringDeserializers.headerValue
    }
  })

  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, maxFetches: 1 })
  const [message] = await Array.fromAsync(stream)

  strictEqual(received.length, 2)
  ok(received[0] instanceof Map)
  strictEqual(received[0], received[1])
  // The deserializers are given the map of the message itself
  strictEqual(message.headers, received[0])
  strictEqual(message.value, 'value-0')
})

// Produces count messages to each partition of the topic
async function producePartitionedMessages (t: TestContext, topic: string, partitions: number, count: number) {
  const producer = createProducer(t)
  const messages = []

  for (let partition = 0; partition < partitions; partition++) {
    for (let i = 0; i < count; i++) {
      messages.push({ topic, partition, key: `key-${i}`, value: `value-${partition}-${i}` })
    }
  }

  await producer.send({ messages, acks: ProduceAcks.LEADER })
}

test('pausePartitions stops fetching the paused partitions until they are resumed', async t => {
  const topic = await createTopic(t, true, 2)
  await producePartitionedMessages(t, topic, 2, 10)

  const consumer = createConsumer(t)
  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, maxWaitTime: 100 })
  stream.pausePartitions([{ topic, partitions: [1] }])
  deepStrictEqual(stream.pausedPartitions(), [{ topic, partitions: [1] }])

  const received: Array<[number, bigint]> = []
  stream.on('data', message => {
    received.push([message.partition, message.offset])
  })

  await waitFor(() => strictEqual(received.length, 10), { timeout: 10_000 })

  // A few fetches later, the paused partition is still not delivered
  let fetches = 0
  stream.on('fetch', () => {
    fetches++
  })
  await waitFor(() => ok(fetches >= 3), { timeout: 10_000 })
  ok(received.every(([partition]) => partition === 0))

  stream.resumePartitions([{ topic, partitions: [1] }])
  deepStrictEqual(stream.pausedPartitions(), [])

  await waitFor(() => strictEqual(received.length, 20), { timeout: 10_000 })
  deepStrictEqual(
    received.filter(([partition]) => partition === 1).map(([, offset]) => offset),
    Array.from({ length: 10 }, (_, i) => BigInt(i))
  )
})

test('pausePartitions without partitions pauses every partition of the topic', async t => {
  const topic = await createTopic(t, true, 2)
  await producePartitionedMessages(t, topic, 2, 5)

  const consumer = createConsumer(t)
  const fetch = t.mock.method(consumer, 'fetch')
  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, maxWaitTime: 100 })
  stream.pausePartitions([{ topic }])
  deepStrictEqual(stream.pausedPartitions(), [{ topic, partitions: [0, 1] }])

  const received: Array<[number, bigint]> = []
  stream.on('data', message => {
    received.push([message.partition, message.offset])
  })

  // Resuming one partition of a paused topic leaves the others paused
  stream.resumePartitions([{ topic, partitions: [0] }])
  deepStrictEqual(stream.pausedPartitions(), [{ topic, partitions: [1] }])
  await waitFor(() => strictEqual(received.length, 5), { timeout: 10_000 })
  ok(received.every(([partition]) => partition === 0))
  ok(
    fetch.mock.calls.every(call =>
      call.arguments[0].topics.every(requested => requested.partitions.every(({ partition }) => partition === 0)))
  )

  stream.resumePartitions([{ topic }])
  deepStrictEqual(stream.pausedPartitions(), [])
  await waitFor(() => strictEqual(received.length, 10), { timeout: 10_000 })
})

test('pausePartitions and resumePartitions refuse topics which the stream does not consume and invalid partitions', async t => {
  const topic = await createTopic(t, true)
  const consumer = createConsumer(t)
  const stream = await consumer.consume({ topics: [topic] })

  for (const method of ['pausePartitions', 'resumePartitions'] as const) {
    throws(() => stream[method]([{ topic: 'not-consumed' }]), {
      code: UserError.code,
      message: 'Topic not-consumed is not consumed by this stream.'
    })
    throws(() => stream[method]([{ topic, partitions: [-1] }]), {
      code: UserError.code,
      message: `The partitions of topic ${topic} must be an array of non-negative integers.`
    })
    throws(() => stream[method]({ topic } as unknown as Parameters<typeof stream.pausePartitions>[0]), {
      code: UserError.code,
      message: 'The partitions must be an array of topics and partitions.'
    })
    throws(() => stream[method]([{ partitions: [0] }] as unknown as Parameters<typeof stream.pausePartitions>[0]), {
      code: UserError.code,
      message: 'Each entry of the partitions must have a topic.'
    })
  }

  deepStrictEqual(stream.pausedPartitions(), [])
})

test('pausePartitions keeps to the topics of its stream when another stream subscribes the consumer to more', async t => {
  const topic = await createTopic(t, true)
  const other = await createTopic(t, true)
  const consumer = createConsumer(t)
  const stream = await consumer.consume({ topics: [topic] })
  stream.pausePartitions([{ topic }])

  // The second stream subscribes the consumer to another topic, which rebalances the group
  const otherStream = await consumer.consume({ topics: [other] })
  throws(() => stream.pausePartitions([{ topic: other }]), {
    code: UserError.code,
    message: `Topic ${other} is not consumed by this stream.`
  })
  otherStream.pausePartitions([{ topic: other }])

  // Each stream keeps its own paused partitions through the rebalance
  await waitFor(() => deepStrictEqual(stream.pausedPartitions(), [{ topic, partitions: [0] }]), { timeout: 10_000 })
  await waitFor(() => deepStrictEqual(otherStream.pausedPartitions(), [{ topic: other, partitions: [0] }]), {
    timeout: 10_000
  })
})
