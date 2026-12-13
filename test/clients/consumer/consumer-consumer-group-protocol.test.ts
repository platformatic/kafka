import { deepStrictEqual, ok, rejects, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { test, type TestContext } from 'node:test'
import { kClosed, kConnections, kGetApi, kMetadata } from '../../../src/clients/base/base.ts'
import { consumerGroupHeartbeatV0, offsetCommitV9 } from '../../../src/apis/index.ts'
import {
  MessagesStreamModes,
  MultipleErrors,
  ProduceAcks,
  protocolErrors,
  ProtocolError,
  ResponseError,
  sleep,
  TimeoutError,
  UnsupportedApiError,
  UserError,
  type API,
  type Callback,
  type CallbackWithPromise,
  type ClusterMetadata,
  type Consumer,
  type MessagesStream,
  type MessageToProduce,
  type ProducerOptions
} from '../../../src/index.ts'
import {
  createAdmin,
  createConsumer,
  createGroupId,
  createProducer,
  createTopic,
  isKafka,
  mockAPI,
  mockedErrorMessage,
  mockMetadata,
  mockMethod,
  mockUnavailableAPI,
  waitFor
} from '../../helpers.ts'

async function produceTestMessages ({
  t,
  messages,
  batchSize = 3,
  delay = 0,
  overrideOptions
}: {
  t: TestContext
  messages: MessageToProduce<string, string, string, string>[]
  batchSize?: number
  delay?: number
  overrideOptions?: Partial<ProducerOptions<Buffer, Buffer, Buffer, Buffer>>
}): Promise<void> {
  const producer = createProducer(t, overrideOptions)

  for (let i = 0; i < messages.length; i += batchSize) {
    await producer.send({
      messages: messages.slice(i, i + batchSize).map(msg => ({
        topic: msg.topic,
        key: Buffer.from(msg.key ?? ''),
        value: Buffer.from(msg.value ?? ''),
        headers: new Map(
          Object.entries(msg.headers ?? {}).map(([key, value]) => [Buffer.from(key), Buffer.from(value)])
        )
      })),
      acks: ProduceAcks.LEADER
    })
    await sleep(delay)
  }
}

const skipConsumerGroupProtocol = { skip: isKafka(['7.5.0', '7.6.0', '7.7.0', '7.8.0', '7.9.0']) }

for (const groupInstanceId of [undefined, randomUUID()]) {
  test(
    `consumer.memberEpoch exposes the current epoch for ${groupInstanceId ? 'static' : 'dynamic'} members`,
    skipConsumerGroupProtocol,
    async t => {
      const topic = await createTopic(t, true)
      const consumer = createConsumer(t, { groupProtocol: 'consumer', groupInstanceId, autocommit: false })
      strictEqual(consumer.memberEpoch, 0)
      strictEqual(Reflect.set(consumer, 'memberEpoch', 42), false)
      strictEqual(consumer.memberEpoch, 0)

      const stream = await consumer.consume({ topics: [topic] })
      t.after(() => stream.close())
      ok(consumer.memberEpoch > 0)

      await consumer.close(true)
      strictEqual(consumer.memberEpoch, groupInstanceId ? -2 : -1)
    }
  )
}

test('consumer should consume messages with new consumer protocol', skipConsumerGroupProtocol, async t => {
  const topic = await createTopic(t, true, 3)
  await produceTestMessages({
    t,
    messages: ['1', '2', '3'].map(v => ({ topic, value: v }))
  })
  const consumer = createConsumer(t, { groupProtocol: 'consumer', maxWaitTime: 100 })
  const stream = await consumer.consume({ topics: [topic], mode: 'committed', fallbackMode: 'earliest' })
  t.after(() => stream.close())
  let count = 0
  stream.on('data', () => count++)
  await waitFor(
    () => {
      strictEqual(count, 3)
    },
    { timeout: 3000 }
  )

  ok(consumer.isActive())

  await stream.close()
})

test(
  'consumer.assignments should change on rebalance with new consumer protocol',
  skipConsumerGroupProtocol,
  async t => {
    const topic = await createTopic(t, true, 2)
    const groupId = `test-consumer-group-${randomUUID()}`

    const consumer1 = createConsumer(t, { groupId, groupProtocol: 'consumer', maxWaitTime: 100 })
    const stream1 = await consumer1.consume({ topics: [topic] })
    t.after(() => stream1.close())

    await waitFor(() => {
      strictEqual(consumer1.assignments?.length, 1)
      strictEqual(consumer1.assignments[0].partitions.length, 2)
    })

    const consumer2 = createConsumer(t, { groupId, groupProtocol: 'consumer', maxWaitTime: 100 })
    const stream2 = await consumer2.consume({ topics: [topic] })
    t.after(() => stream2.close())

    await waitFor(() => {
      strictEqual(consumer1.assignments?.length, 1)
      strictEqual(consumer1.assignments[0].partitions.length, 1)
    })
    await Promise.all([stream1.close(), stream2.close()])
  }
)

test(
  'an initially idle consumer exposes an empty assignment and later receives partitions',
  skipConsumerGroupProtocol,
  async t => {
    const topic = await createTopic(t, true, 2)
    const groupId = `test-consumer-group-${randomUUID()}`
    const consumer1 = createConsumer(t, { groupId, groupProtocol: 'consumer', maxWaitTime: 100 })
    const stream1 = await consumer1.consume({ topics: [topic], mode: 'committed', fallbackMode: 'earliest' })
    t.after(() => stream1.close())
    await waitFor(() => strictEqual(consumer1.assignments?.[0]?.partitions.length, 2))

    const consumer2 = createConsumer(t, { groupId, groupProtocol: 'consumer', maxWaitTime: 100 })
    const stream2 = await consumer2.consume({ topics: [topic], mode: 'committed', fallbackMode: 'earliest' })
    t.after(() => stream2.close())
    await waitFor(() => {
      strictEqual(consumer1.assignments?.[0]?.partitions.length, 1)
      strictEqual(consumer2.assignments?.[0]?.partitions.length, 1)
    })

    const idle = createConsumer(t, { groupId, groupProtocol: 'consumer', maxWaitTime: 100 })
    strictEqual(idle.assignments, null)
    const stream = await idle.consume({ topics: [topic], mode: 'committed', fallbackMode: 'earliest' })
    t.after(() => stream.close())
    await waitFor(() => deepStrictEqual(idle.assignments, []))

    await consumer1.close(true)
    await waitFor(() => strictEqual(idle.assignments?.[0]?.partitions.length, 1))
    const producer = createProducer(t)
    await producer.send({
      messages: [{ topic, partition: idle.assignments![0].partitions[0], value: Buffer.from('assigned') }],
      acks: ProduceAcks.LEADER
    })
    const [message] = await once(stream, 'data')
    strictEqual(message.value.toString(), 'assigned')
  }
)

test(
  'an omitted assignment stays unknown until a later explicit empty assignment',
  skipConsumerGroupProtocol,
  async t => {
    const topic = await createTopic(t, true, 1)
    const consumer = createConsumer(t, { groupProtocol: 'consumer', maxWaitTime: 100 })
    let explicitEmpty = false
    mockAPI(consumer[kConnections], consumerGroupHeartbeatV0.api.key, null, null, (
      originalSend,
      apiKey,
      apiVersion,
      payload,
      responseParser,
      hasRequestHeaderTaggedFields,
      hasResponseHeaderTaggedFields,
      callback
    ) => {
      originalSend(
        apiKey,
        apiVersion,
        payload,
        responseParser,
        hasRequestHeaderTaggedFields,
        hasResponseHeaderTaggedFields,
        (error: Error | null, response: Record<string, unknown>) => {
          callback(
            error,
            error
              ? response
              : {
                  ...response,
                  assignment: explicitEmpty ? { topicPartitions: [] } : null
                }
          )
        }
      )
      return true
    })
    const stream = await consumer.consume({ topics: [topic], mode: 'committed', fallbackMode: 'earliest' })
    t.after(() => stream.close())
    await once(stream, 'offsets')
    strictEqual(consumer.assignments, null)

    const refreshed = once(stream, 'offsets')
    explicitEmpty = true
    await refreshed
    deepStrictEqual(consumer.assignments, [])
  }
)

test('consumer.close should close active streams with new consumer protocol', skipConsumerGroupProtocol, async t => {
  const topic = await createTopic(t, true, 3)
  const consumer = createConsumer(t, { groupProtocol: 'consumer', maxWaitTime: 100 })

  const stream = await consumer.consume({ topics: [topic] })
  const errors: Error[] = []
  stream.on('data', () => {})
  stream.on('error', error => errors.push(error))

  // Wait for the fetch loop to be running against a real assignment
  await waitFor(() => ok(consumer.assignments?.length), { timeout: 5000 })
  await once(stream, 'fetch')

  // Without force the consumer refuses to leave the group, as documented and as the classic protocol does
  await rejects(
    () => consumer.close(),
    (error: Error) => {
      ok(error instanceof UserError)
      strictEqual(error.message, 'Cannot leave group while consuming messages.')
      return true
    }
  )
  strictEqual(consumer.closed, false, 'a failed close must leave the consumer usable')
  strictEqual(stream.closed, false, 'a failed close must leave the stream running')

  // With force the streams are closed before leaving the group. If they were not, their fetch loop
  // would keep running against a closed client and destroy them with "Client is closed."
  await consumer.close(true)

  strictEqual(stream.closed, true, 'close(true) must close all the active streams')
  strictEqual(stream.errored, null, `the stream must not be destroyed with an error, got ${stream.errored}`)
  deepStrictEqual(
    errors.map(error => error.message),
    [],
    'closing the consumer must not emit any error on its streams'
  )
})

test('OffsetCommit UNKNOWN_MEMBER_ID should preserve the member ID', skipConsumerGroupProtocol, async t => {
  const topic = await createTopic(t, true)
  const consumer = createConsumer(t, { groupProtocol: 'consumer', autocommit: false })
  const stream = await consumer.consume({ topics: [topic] })
  t.after(() => stream.close())
  const memberId = consumer.memberId
  ok(memberId)

  // The retry after the rejoin only commits partitions which are still assigned
  await waitFor(() => deepStrictEqual(consumer.assignments, [{ topic, partitions: [0] }]))

  mockAPI(consumer[kConnections], offsetCommitV9.api.key, new ProtocolError('UNKNOWN_MEMBER_ID'))
  await consumer.commit({ offsets: [{ topic, partition: 0, offset: 1n, leaderEpoch: -1 }] })
  strictEqual(consumer.memberId, memberId)
})

test('consumer should handle fenced member epoch error', skipConsumerGroupProtocol, async t => {
  const topic = await createTopic(t, true)
  const consumer = createConsumer(t, { groupProtocol: 'consumer', maxWaitTime: 100 })
  const stream = await consumer.consume({ topics: [topic] })
  t.after(() => stream.close())

  const heartbeatError = once(consumer, 'consumer:heartbeat:error')

  mockAPI(
    consumer[kConnections],
    consumerGroupHeartbeatV0.api.key,
    new ResponseError(
      consumerGroupHeartbeatV0.api.key,
      0,
      { '/': [110, null] },
      {
        throttleTimeMs: 0,
        errorCode: 110,
        errorMessage: 'fenced',
        memberId: '',
        memberEpoch: 0,
        heartbeatIntervalMs: 100,
        assignment: null
      }
    )
  )

  const [{ error }] = await heartbeatError
  strictEqual(error.response.errorCode, 110)
  strictEqual(consumer.isActive(), false)
  strictEqual(consumer.memberEpoch, 0)
  await stream.close()
})

test('#consumerGroupHeartbeat should handle unavailable API errors', skipConsumerGroupProtocol, async t => {
  const consumer = createConsumer(t, { groupProtocol: 'consumer', maxWaitTime: 100 })
  const topic = await createTopic(t, true, 1)

  mockUnavailableAPI(consumer, 'ConsumerGroupHeartbeat')

  try {
    await consumer.consume({ topics: [topic] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    ok(error instanceof UnsupportedApiError)
    ok(error.message.includes('Unsupported API ConsumerGroupHeartbeat.'))
  }
})

test('#consumerGroupHeartbeat should ignore response when closed ', skipConsumerGroupProtocol, async t => {
  const consumer = createConsumer(t, { groupProtocol: 'consumer', maxWaitTime: 100 })
  const topic = await createTopic(t, true, 1)
  const stream = await consumer.consume({ topics: [topic] })
  consumer[kClosed] = true
  await once(consumer, 'consumer:heartbeat:end')
  consumer[kClosed] = false
  await stream.close()
})

test('#consumerGroupHeartbeat should timeout and schedule another heartbeat', skipConsumerGroupProtocol, async t => {
  const consumer = createConsumer(t, { groupProtocol: 'consumer', maxWaitTime: 100 })
  const topic = await createTopic(t, true, 1)
  const stream = await consumer.consume({ topics: [topic] })
  mockAPI(consumer[kConnections], consumerGroupHeartbeatV0.api.key, null, null, (
    _originalSend,
    _apiKey,
    _apiVersion,
    _payload,
    _responseParser,
    _hasRequestHeaderTaggedFields,
    _hasResponseHeaderTaggedFields,
    callback
  ) => {
    callback(new TimeoutError('Request timed out'), null)
    return false
  })
  await once(consumer, 'consumer:heartbeat:error')
  await once(consumer, 'consumer:heartbeat:end')
  await stream.close()
})

test(
  '#consumerGroupHeartbeat should emit a stalled event when heartbeats stop succeeding',
  skipConsumerGroupProtocol,
  async t => {
    const consumer = createConsumer(t, { groupProtocol: 'consumer', maxWaitTime: 100, heartbeatStallTimeout: 1000 })
    const topic = await createTopic(t, true, 1)
    const stream = await consumer.consume({ topics: [topic] })
    t.after(() => stream.close())

    await once(consumer, 'consumer:heartbeat:end')

    mockUnavailableAPI(consumer, 'ConsumerGroupHeartbeat', false)

    const [payload] = await once(consumer, 'consumer:heartbeat:stalled')

    ok(payload.lastError instanceof UnsupportedApiError)
    ok(payload.lastError.message.includes('Unsupported API ConsumerGroupHeartbeat.'))
    ok(payload.lastHeartbeat instanceof Date)
    ok(payload.stalledFor >= 900)

    // Heartbeat handling is unchanged after the event: the retry loop keeps running
    await once(consumer, 'consumer:heartbeat:error')
  }
)

test(
  '#consumerGroupHeartbeat should reset stall tracking after a successful heartbeat',
  skipConsumerGroupProtocol,
  async t => {
    const consumer = createConsumer(t, { groupProtocol: 'consumer', maxWaitTime: 100, heartbeatStallTimeout: 1200 })
    const topic = await createTopic(t, true, 1)
    const stream = await consumer.consume({ topics: [topic] })
    t.after(() => stream.close())

    let stalled = false
    consumer.on('consumer:heartbeat:stalled', () => {
      stalled = true
    })

    // Fail a single heartbeat, then let the following ones succeed
    mockAPI(consumer[kConnections], consumerGroupHeartbeatV0.api.key, null, null, (...args) => {
      const callback = args.at(-1) as (error: Error | null, response: null) => void
      callback(new TimeoutError('Request timed out'), null)
      return false
    })

    await once(consumer, 'consumer:heartbeat:error')
    await once(consumer, 'consumer:heartbeat:end')
    await sleep(1500)

    strictEqual(stalled, false)
  }
)

test('#leaveGroupNewProtocol should handle unavailable API errors', skipConsumerGroupProtocol, async t => {
  const consumer = createConsumer(t, { groupProtocol: 'consumer', maxWaitTime: 100 })
  const topic = await createTopic(t, true, 1)
  const stream = await consumer.consume({ topics: [topic] })
  mockUnavailableAPI(consumer, 'ConsumerGroupHeartbeat', false)
  await stream.close()
})

test('#updateAssignments should handle metadata error', skipConsumerGroupProtocol, async t => {
  const consumer = createConsumer(t, { groupProtocol: 'consumer', maxWaitTime: 100 })
  const topic = await createTopic(t, true, 1)

  let metadataErrorDelivered = false

  // #updateAssignments is invoked synchronously while a ConsumerGroupHeartbeat response is being
  // handled, so the metadata mock is armed only for the duration of that handling. Arming it from a
  // 'consumer:heartbeat:start' listener instead leaves it live across the whole request/response
  // round trip, where the stream's own metadata calls can consume it and destroy the stream with the
  // mocked error - which surfaced as an uncaught exception under load. See #341.
  mockAPI(consumer[kConnections], consumerGroupHeartbeatV0.api.key, null, null, (
    originalSend,
    apiKey,
    apiVersion,
    payload,
    responseParser,
    hasRequestHeaderTaggedFields,
    hasResponseHeaderTaggedFields,
    callback
  ) => {
    originalSend(
      apiKey,
      apiVersion,
      payload,
      responseParser,
      hasRequestHeaderTaggedFields,
      hasResponseHeaderTaggedFields,
      (error: Error | null, response: unknown) => {
        if (metadataErrorDelivered) {
          callback(error, response)
          return
        }

        const originalMetadata = consumer[kMetadata]

        mockMetadata(consumer, 1, undefined, undefined, (_original, ...args: unknown[]) => {
          // A prior heartbeat may already have confirmed an empty assignment. The metadata
          // failure must preserve whichever assignment was present when it was delivered.
          const assignmentsBeforeError = consumer.assignments
          metadataErrorDelivered = true
          ;(args.at(-1) as CallbackWithPromise<ClusterMetadata>)(
            new MultipleErrors(mockedErrorMessage, [new Error(mockedErrorMessage + ' (internal)')], {
              canRetry: false
            })
          )
          strictEqual(consumer.assignments, assignmentsBeforeError)
          return false
        })

        try {
          callback(error, response)
        } finally {
          consumer[kMetadata] = originalMetadata
        }
      }
    )

    return true
  })

  const stream = await consumer.consume({ topics: [topic] })
  await waitFor(() => ok(metadataErrorDelivered), { timeout: 10000 })

  // The error was handled rather than thrown, and the assignment was unchanged at delivery.
  await stream.close()
})

interface TracedConsumerGroupHeartbeat {
  epoch: number
  topics: string[]
  ownedPartitions: number
  responseEpoch?: number
  error?: Error
}

// Records the ConsumerGroupHeartbeat requests of a consumer. When intercept returns an error, the request is not sent
// and fails with that error.
function traceConsumerGroupHeartbeats (
  consumer: Consumer<Buffer, Buffer, Buffer, Buffer>,
  intercept?: (request: TracedConsumerGroupHeartbeat) => Error | undefined
): TracedConsumerGroupHeartbeat[] {
  const requests: TracedConsumerGroupHeartbeat[] = []

  mockMethod(
    consumer,
    kGetApi,
    () => true,
    null,
    null,
    (original, ...args) => {
      const [name, callback] = args as [string, Callback<API<unknown[], { memberEpoch: number }>>]

      if (name !== 'ConsumerGroupHeartbeat') {
        original(...args)
        return true
      }

      original(name, (error: Error | null, api: API<unknown[], { memberEpoch: number }>) => {
        if (error) {
          callback(error)
          return
        }

        const traced = (...apiArgs: unknown[]) => {
          const request: TracedConsumerGroupHeartbeat = {
            epoch: apiArgs[3] as number,
            topics: [...(apiArgs[7] as string[])],
            ownedPartitions: ((apiArgs[10] as { partitions: number[] }[] | null) ?? []).reduce(
              (total, { partitions }) => total + partitions.length,
              0
            )
          }
          requests.push(request)

          const apiCallback = apiArgs.at(-1) as Callback<{ memberEpoch: number }>
          const injected = intercept?.(request)
          if (injected) {
            request.error = injected
            apiCallback(injected, undefined as unknown as { memberEpoch: number })
            return
          }

          apiArgs[apiArgs.length - 1] = (error: Error | null, response: { memberEpoch: number }) => {
            if (error) {
              request.error = error
            } else {
              request.responseEpoch = response.memberEpoch
            }

            apiCallback(error, response)
          }

          api(...(apiArgs as Parameters<typeof api>))
        }

        callback(null, Object.assign(traced, { version: api.version }) as unknown as typeof api)
      })

      return true
    }
  )

  return requests
}

async function consumeOneMessage (
  t: TestContext,
  stream: MessagesStream<Buffer, Buffer, Buffer, Buffer>,
  topic: string
): Promise<void> {
  const received = once(stream, 'data')
  await produceTestMessages({ t, messages: [{ topic, key: 'key', value: 'value' }] })
  await received
}

// Before Kafka 4.2 (KAFKA-19233) the coordinator fences a heartbeat with epoch 0 from a member which it knows, once the
// member epoch has changed since the member joined. The first heartbeat of the consumer must be its only join.
function assertSingleJoin (requests: TracedConsumerGroupHeartbeat[]): void {
  deepStrictEqual(
    requests.filter(request => request.epoch === 0).length,
    1,
    'only the first heartbeat should use epoch 0'
  )
  deepStrictEqual(
    requests.filter(request => request.error).map(request => request.error!.message),
    []
  )
}

test(
  'consume of a new topic should change the subscription of a member at its current epoch',
  skipConsumerGroupProtocol,
  async t => {
    const consumer = createConsumer(t, { groupProtocol: 'consumer' })
    const topics = [await createTopic(t, true), await createTopic(t, true), await createTopic(t, true)]
    const requests = traceConsumerGroupHeartbeats(consumer)

    for (const [i, topic] of topics.entries()) {
      const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST })
      await consumeOneMessage(t, stream, topic)

      // Except for the first call, the topic is subscribed with an epoch above 0 and with the partitions already owned
      const subscription = requests.find(request => request.topics.includes(topic))!
      if (i > 0) {
        ok(subscription.epoch > 0, 'the subscription change should keep the member epoch')
        ok(subscription.ownedPartitions > 0, 'the subscription change should report the owned partitions')
      }
    }

    strictEqual(consumer.isActive(), true)
    assertSingleJoin(requests)
  }
)

test(
  'consume of a topic whose stream was closed should not join the group again',
  skipConsumerGroupProtocol,
  async t => {
    const consumer = createConsumer(t, { groupProtocol: 'consumer' })
    const topic = await createTopic(t, true)
    const requests = traceConsumerGroupHeartbeats(consumer)

    const first = await consumer.consume({ topics: [topic] })
    await first.close()

    // The heartbeats with the now empty subscription move the member to a new epoch
    await waitFor(() => ok(requests.some(request => request.topics.length === 0 && (request.responseEpoch ?? 0) > 1)), {
      timeout: 5000
    })

    const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST })
    await consumeOneMessage(t, stream, topic)

    strictEqual(consumer.isActive(), true)
    assertSingleJoin(requests)
  }
)

test(
  'consume of a new topic should not join the group again after another member joined',
  skipConsumerGroupProtocol,
  async t => {
    const groupId = createGroupId()
    const topicA = await createTopic(t, true)
    const topicB = await createTopic(t, true)
    const consumer1 = createConsumer(t, { groupId, groupProtocol: 'consumer' })
    const consumer2 = createConsumer(t, { groupId, groupProtocol: 'consumer' })
    const requests = traceConsumerGroupHeartbeats(consumer1)

    await consumer1.consume({ topics: [topicA] })
    await consumer2.consume({ topics: [topicA] })

    // The join of the second member moves the first one to a new epoch
    await waitFor(() => ok(requests.some(request => (request.responseEpoch ?? 0) > 1)), { timeout: 5000 })

    const stream = await consumer1.consume({ topics: [topicB], mode: MessagesStreamModes.EARLIEST })
    await consumeOneMessage(t, stream, topicB)

    strictEqual(consumer1.isActive(), true)
    assertSingleJoin(requests)
  }
)

for (const errorId of ['UNKNOWN_MEMBER_ID', 'FENCED_MEMBER_EPOCH'] as const) {
  test(
    `consume should join the group again from epoch 0 when its subscription change fails with ${errorId}`,
    skipConsumerGroupProtocol,
    async t => {
      const consumer = createConsumer(t, { groupProtocol: 'consumer' })
      const topicA = await createTopic(t, true)
      const topicB = await createTopic(t, true)

      // The error as the broker returns it, so that the heartbeat handler sees it too
      const errorCode = protocolErrors[errorId].code
      let failing = false
      const requests = traceConsumerGroupHeartbeats(consumer, request => {
        if (failing && request.epoch > 0 && request.topics.includes(topicB)) {
          failing = false
          return new ResponseError(
            consumerGroupHeartbeatV0.api.key,
            1,
            { '/': [errorCode, null] },
            {
              throttleTimeMs: 0,
              errorCode,
              errorMessage: errorId,
              memberId: null,
              memberEpoch: 0,
              heartbeatIntervalMs: 0,
              assignment: null
            }
          )
        }
      })

      await consumer.consume({ topics: [topicA] })

      failing = true
      const stream = await consumer.consume({ topics: [topicB], mode: MessagesStreamModes.EARLIEST })
      await consumeOneMessage(t, stream, topicB)

      const failed = requests.findIndex(request => request.error)
      ok(failed > 0, 'the subscription change should have failed')
      ok(
        requests
          .slice(failed + 1)
          .some(request => request.epoch === 0 && request.topics.includes(topicB) && !request.error),
        'the member should join again from epoch 0'
      )
      strictEqual(consumer.isActive(), true)
    }
  )
}

test(
  'listCommittedOffsets should work for a classic member of a group converted to the consumer protocol',
  skipConsumerGroupProtocol,
  async t => {
    const topic = await createTopic(t, true, 1)
    const groupId = createGroupId()

    const classic = createConsumer(t, { groupId })
    classic.topics.track(topic)
    await classic.joinGroup()
    await classic.commit({ offsets: [{ topic, partition: 0, offset: 5n, leaderEpoch: 0 }] })

    // The first member on the consumer protocol converts the group, which keeps the classic member.
    const member = createConsumer(t, { groupId, groupProtocol: 'consumer', maxWaitTime: 100 })
    const stream = await member.consume({ topics: [topic] })
    t.after(() => stream.close())

    const admin = createAdmin(t)
    await waitFor(
      async () => {
        const groups = await admin.listGroups({ types: ['consumer'] })
        ok(groups.has(groupId))
      },
      { timeout: 10000 }
    )

    deepStrictEqual(
      await classic.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] }),
      new Map([[topic, [5n]]])
    )
  }
)

test(
  'a classic member should keep consuming when a consumer protocol member joins its group',
  skipConsumerGroupProtocol,
  async t => {
    const topic = await createTopic(t, true, 2)
    const groupId = createGroupId()
    const values = new Set<string>()
    const errors: Error[] = []

    const classic = createConsumer(t, { groupId, maxWaitTime: 100 })
    const classicStream = await classic.consume({ topics: [topic], mode: 'committed', fallbackMode: 'earliest' })
    t.after(() => classicStream.close())
    classicStream.on('data', message => values.add(message.value.toString()))
    classicStream.on('error', error => errors.push(error))
    await waitFor(() => strictEqual(classic.assignments?.[0]?.partitions.length, 2))

    const member = createConsumer(t, { groupId, groupProtocol: 'consumer', maxWaitTime: 100 })
    const memberStream = await member.consume({ topics: [topic], mode: 'committed', fallbackMode: 'earliest' })
    t.after(() => memberStream.close())
    memberStream.on('data', message => values.add(message.value.toString()))
    await waitFor(
      () => {
        strictEqual(classic.assignments?.[0]?.partitions.length, 1)
        strictEqual(member.assignments?.[0]?.partitions.length, 1)
      },
      { timeout: 20000 }
    )

    const producer = createProducer(t)
    await producer.send({
      messages: Array.from({ length: 10 }, (_, i) => ({ topic, partition: i % 2, value: Buffer.from(`value-${i}`) })),
      acks: ProduceAcks.LEADER
    })

    await waitFor(() => strictEqual(values.size, 10), { timeout: 10000 })
    deepStrictEqual(errors, [])
  }
)
