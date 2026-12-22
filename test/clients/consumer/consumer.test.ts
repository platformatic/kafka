import { deepStrictEqual, ok, rejects, strictEqual, throws } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { type ChannelListener, subscribe, unsubscribe } from 'node:diagnostics_channel'
import { once } from 'node:events'
import { test, type TestContext } from 'node:test'
import zlib from 'node:zlib'
import * as Prometheus from 'prom-client'
import type { FetchResponse } from '../../../src/apis/consumer/fetch-v17.ts'
import {
  type FindCoordinatorRequest,
  type FindCoordinatorResponse
} from '../../../src/apis/metadata/find-coordinator-v6.ts'
import { kApis, kConnections, kCreateConnectionPool, kGetApi, kOptions } from '../../../src/clients/base/base.ts'
import { TopicsMap } from '../../../src/clients/consumer/topics-map.ts'
import { encodeConsumerProtocolAssignment } from '../../../src/clients/consumer/consumer-protocol.ts'
import {
  consumerGroupHeartbeatV1,
  fetchV12,
  fetchV17,
  findCoordinatorV6,
  heartbeatV1,
  heartbeatV2,
  heartbeatV3,
  heartbeatV4,
  joinGroupV2,
  joinGroupV3,
  joinGroupV4,
  joinGroupV5,
  joinGroupV9,
  leaveGroupV5,
  offsetCommitV9,
  offsetFetchV3,
  offsetFetchV9,
  syncGroupV5
} from '../../../src/apis/index.ts'
import {
  type API,
  type Callback,
  type CallbackWithPromise,
  type ClientDiagnosticEvent,
  type ClusterMetadata,
  CompressionAlgorithms,
  ConfluentSchemaRegistry,
  type Connection,
  type ConsumeOptions,
  Consumer,
  consumerCommitsChannel,
  consumerConsumesChannel,
  consumerFetchesChannel,
  consumerGroupChannel,
  type ConsumerGroupLostPayload,
  consumerHeartbeatChannel,
  type ConsumerHeartbeatStalledPayload,
  consumerLagChannel,
  consumerOffsetsChannel,
  COOPERATIVE_STICKY_ASSIGNOR,
  defaultConsumerOptions,
  defaultMaxBytesPerPartition,
  type ExtendedGroupProtocolSubscription,
  FetchIsolationLevels,
  findErrorBy,
  GenericError,
  type GroupPartitionsAssignments,
  instancesChannel,
  MessagesStream,
  MessagesStreamFallbackModes,
  MessagesStreamModes,
  type MessageToProduce,
  MultipleErrors,
  NetworkError,
  type Offsets,
  type OffsetsWithTimestamps,
  parseBroker,
  ProduceAcks,
  type ProducerOptions,
  ProtocolError,
  Reader,
  readRecord,
  type RecordsBatch,
  ResponseError,
  sleep,
  UnsupportedApiError,
  UserError,
  type Writer
} from '../../../src/index.ts'
import { kAutocommit, kGetFetchNode, kRevokingPartitions } from '../../../src/symbols.ts'
import {
  createAdmin,
  createConsumer,
  createCreationChannelVerifier,
  createGroupId,
  createProducer,
  createTopic,
  createTracingChannelVerifier,
  isKafka,
  kafkaBootstrapServers,
  mockAPI,
  mockConnectionAPI,
  mockConnectionPoolGet,
  mockConnectionPoolGetFirstAvailable,
  mockedErrorMessage,
  mockedOperationId,
  mockMetadata,
  mockMethod,
  mockUnavailableAPI,
  waitFor
} from '../../helpers.ts'

const skipConsumerGroupProtocol = { skip: isKafka(['7.5.0', '7.6.0', '7.7.0', '7.8.0', '7.9.0']) }

// This function produces sample messages to a topic for testing the consumer
async function produceTestMessages ({
  t,
  messages,
  batchSize = 3,
  delay = 0,
  acks = ProduceAcks.LEADER,
  overrideOptions
}: {
  t: TestContext
  messages: MessageToProduce<string, string, string, string>[]
  batchSize?: number
  delay?: number
  acks?: number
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
        ),
        partition: msg.partition
      })),
      acks
    })
    await sleep(delay)
  }
}

async function fetchFromOffset ({
  consumer,
  topic,
  fetchOffset = 0n,
  partition = 0
}: {
  consumer: Consumer<Buffer, Buffer, Buffer, Buffer>
  topic: string
  fetchOffset: bigint
  partition?: number
}): Promise<FetchResponse> {
  const metadata = await consumer.metadata({ topics: [topic] })
  const { id: topicId, partitions } = metadata.topics.get(topic)!
  const reqPartition = partitions[partition]
  return consumer.fetch({
    node: reqPartition.leader,
    topics: [
      {
        topicId,
        partitions: [
          {
            partition,
            currentLeaderEpoch: reqPartition.leaderEpoch,
            fetchOffset,
            lastFetchedEpoch: -1,
            partitionMaxBytes: 1048576 // Default max bytes per partition
          }
        ]
      }
    ]
  })
}

const broker = parseBroker(kafkaBootstrapServers[0])

test('fetch normalizes legacy response error topic names to IDs', async t => {
  const consumer = createConsumer(t, { retries: false })
  const topic = 'legacy-offset-reset'
  const topicId = randomUUID()
  const metadata: ClusterMetadata = {
    id: 'cluster',
    controllerId: 1,
    brokers: new Map([[1, { nodeId: 1, ...broker, rack: null }]]),
    topics: new Map([
      [
        topic,
        {
          id: topicId,
          partitions: [{ leader: 1, leaderEpoch: -1, replicas: [1], isr: [1], offlineReplicas: [] }],
          partitionsCount: 1,
          lastUpdate: Date.now()
        }
      ]
    ]),
    lastUpdate: Date.now()
  }
  const response: FetchResponse = {
    throttleTimeMs: 0,
    errorCode: 0,
    sessionId: 123,
    nodeEndpoints: [],
    responses: [
      {
        topicId: topic,
        partitions: [
          {
            partitionIndex: 0,
            errorCode: 1,
            highWatermark: 0n,
            lastStableOffset: 0n,
            logStartOffset: 0n,
            divergingEpoch: { epoch: -1, endOffset: -1n },
            currentLeader: { leaderId: -1, leaderEpoch: -1 },
            snapshotId: { endOffset: -1n, epoch: -1 },
            abortedTransactions: [],
            preferredReadReplica: -1,
            records: []
          }
        ]
      }
    ]
  }
  const connection = {
    send (
      _apiKey: number,
      _apiVersion: number,
      _payload: () => Writer,
      _parser: unknown,
      _requestTags: boolean,
      _responseTags: boolean,
      callback: Callback<unknown>
    ): void {
      callback(
        new ResponseError(fetchV12.api.key, fetchV12.api.version, { '/responses/0/partitions/0': [1, null] }, response)
      )
    }
  } as unknown as Connection

  consumer[kApis] = [{ apiKey: fetchV12.api.key, name: 'Fetch', minVersion: 12, maxVersion: 12 }]
  mockMetadata(
    consumer,
    () => true,
    null,
    null,
    (_original, _options, callback) => {
      callback(null, metadata)
      return true
    }
  )
  mockConnectionPoolGet(
    consumer[kConnections],
    () => true,
    null,
    null,
    (_original, _broker, callback) => {
      callback(null, connection)
      return true
    }
  )

  await rejects(
    consumer.fetch({
      node: 1,
      topics: [
        {
          topicId,
          partitions: [
            { partition: 0, currentLeaderEpoch: -1, fetchOffset: 0n, lastFetchedEpoch: -1, partitionMaxBytes: 1024 }
          ]
        }
      ]
    }),
    error => {
      strictEqual((error as ResponseError).response.responses[0].topicId, topicId)
      return true
    }
  )
})

function createPreferredReplicaMetadata (
  topic: string,
  topicId: string,
  partitions = 1,
  preferredReplicaOffline = false
): ClusterMetadata {
  return {
    id: 'cluster-id',
    controllerId: 0,
    brokers: new Map([
      [0, { nodeId: 0, ...broker, rack: 'rack-a' }],
      [1, { nodeId: 1, host: 'preferred-broker-1', port: 9092, rack: 'rack-b' }],
      [2, { nodeId: 2, host: 'preferred-broker-2', port: 9092, rack: 'rack-c' }]
    ]),
    topics: new Map([
      [
        topic,
        {
          id: topicId,
          partitions: Array.from({ length: partitions }, () => {
            return {
              leader: 0,
              leaderEpoch: 0,
              replicas: [0, 1, 2],
              isr: [0, 1, 2],
              offlineReplicas: preferredReplicaOffline ? [1] : []
            }
          }),
          partitionsCount: partitions,
          lastUpdate: Date.now()
        }
      ]
    ]),
    lastUpdate: Date.now()
  }
}

function mockConsumerGroupCoordinator (
  consumer: Consumer<Buffer, Buffer, Buffer, Buffer>,
  coordinatorId: number,
  operationError?: Error,
  legacyFindCoordinator: boolean = false
): void {
  mockConnectionPoolGetFirstAvailable(consumer[kConnections], 1, null, {} as any)

  mockMetadata(
    consumer,
    () => true,
    null,
    undefined,
    (_original, _options, callback) => {
      callback(null, {
        id: 'test-cluster',
        brokers: new Map([[coordinatorId, broker]]),
        topics: new Map(),
        lastUpdate: Date.now(),
        controllerId: coordinatorId
      })
      return true
    }
  )

  mockMethod(
    consumer,
    kGetApi,
    () => true,
    null,
    undefined,
    (_original, name, callback: Callback<API<FindCoordinatorRequest, FindCoordinatorResponse>>) => {
      if (name === 'FindCoordinator') {
        const findCoordinator = (
          _connection: Connection,
          _keyType: number,
          keys: string[],
          apiCallback: Callback<FindCoordinatorResponse>
        ) => {
          apiCallback(null, {
            throttleTimeMs: 0,
            coordinators: [
              {
                key: legacyFindCoordinator ? '' : keys[0],
                nodeId: coordinatorId,
                host: broker.host,
                port: broker.port,
                errorCode: 0,
                errorMessage: null
              }
            ]
          })
        }
        Object.assign(findCoordinator, { version: legacyFindCoordinator ? 3 : 6 })
        callback(null, findCoordinator as unknown as API<FindCoordinatorRequest, FindCoordinatorResponse>)
        return true
      }

      if (name === 'OffsetCommit' && operationError) {
        callback(null, ((...args: any[]) => args.at(-1)(operationError)) as any)
        return true
      }

      return true
    }
  )
}

async function seedPreferredReadReplicas (
  t: TestContext,
  consumer: Consumer,
  metadata: ClusterMetadata,
  response: FetchResponse
): Promise<void> {
  const pool = consumer[kCreateConnectionPool]()
  const connection = { instanceId: 0, send () {} }

  t.after(() => pool.close())

  mockMetadata(consumer, 1, null, metadata)
  mockConnectionPoolGet(pool, 1, null, connection)
  mockMethod(consumer, kGetApi, 1, null, null, (
    _original,
    _name,
    callback: CallbackWithPromise<typeof fetchV17.api>
  ) => {
    callback(null, ((
      _connection,
      _maxWaitMs,
      _minBytes,
      _maxBytes,
      _isolationLevel,
      _sessionId,
      _sessionEpoch,
      _topics,
      _forgottenTopicsData,
      _rackId,
      callback
    ) => {
      callback!(null, response)
    }) as typeof fetchV17.api)
  })

  await consumer.fetch({
    connectionPool: pool,
    node: 0,
    topics: response.responses.map(topicResponse => {
      return {
        topicId: topicResponse.topicId,
        partitions: topicResponse.partitions.map(({ partitionIndex }) => {
          return {
            partition: partitionIndex,
            currentLeaderEpoch: 0,
            fetchOffset: 0n,
            lastFetchedEpoch: 0,
            partitionMaxBytes: 1048576
          }
        })
      }
    })
  })
}

test('constructor should initialize properly with default options', t => {
  const created = createCreationChannelVerifier(instancesChannel)
  const consumer = createConsumer(t)

  // Verify instance type
  strictEqual(consumer instanceof Consumer, true)
  strictEqual(consumer.closed, false)
  deepStrictEqual(created(), { type: 'consumer', instance: consumer })

  // Verify group properties
  strictEqual(typeof consumer.groupId, 'string')
  strictEqual(consumer.groupInstanceId, null)
  strictEqual(consumer.generationId, 0)
  strictEqual(consumer.memberId, null)
  deepStrictEqual(consumer.assignments, null)
  strictEqual(consumer.topics instanceof TopicsMap, true)
  strictEqual(defaultConsumerOptions.maxBytes, 1_048_576 * 50)
})

test('constructor should initialize with custom options', t => {
  const groupId = `custom-group-${randomUUID()}`
  const consumer = createConsumer(t, {
    groupId,
    sessionTimeout: 30000,
    rebalanceTimeout: 60000,
    heartbeatInterval: 2000,
    protocols: [{ name: 'customprotocol', version: 2 }],
    minBytes: 100,
    maxBytes: 5242880, // 5MB
    maxBytesPerPartition: 1048576, // 1MB
    maxWaitTime: 3000,
    isolationLevel: FetchIsolationLevels.READ_UNCOMMITTED,
    highWaterMark: 512
  })

  // Verify instance properties
  strictEqual(consumer.groupId, groupId)
  strictEqual(consumer.groupInstanceId, null)
  strictEqual(consumer.generationId, 0)
  strictEqual(consumer.memberId, null)
  deepStrictEqual(consumer.assignments, null)
  strictEqual(consumer.topics instanceof TopicsMap, true)

  // Clean up
  consumer.close()
})

test('constructor should expose context and default streamContext', t => {
  const context = { scope: 'consumer' }
  const streamContext = { scope: 'stream' }
  const consumer = createConsumer(t, { context, streamContext })

  strictEqual(consumer.context, context)
  strictEqual(consumer.streamContext, streamContext)
  strictEqual(consumer[kConnections].context, context)
})

test('consume should prefer per-call context over the constructor streamContext', async t => {
  const consumer = createConsumer(t, { context: { scope: 'consumer' }, streamContext: { scope: 'default-stream' } })
  const streamContext = { scope: 'call-stream' }
  const topic = 'test-topic'
  consumer.memberId = 'test-member'
  consumer.topics.track(topic)

  const stream = await consumer.consume({
    topics: [topic],
    context: streamContext
  })

  strictEqual(stream.context, streamContext)
  strictEqual(stream[kConnections].context, streamContext)

  await stream.close()
})

test('constructor should initialize with groupInstanceId for static membership (KIP-345)', t => {
  const groupId = `static-group-${randomUUID()}`
  const groupInstanceId = `static-instance-${randomUUID()}`
  const consumer = createConsumer(t, {
    groupId,
    groupInstanceId
  })

  // Verify instance properties
  strictEqual(consumer.groupId, groupId)
  strictEqual(consumer.groupInstanceId, groupInstanceId)
  strictEqual(consumer.generationId, 0)
  strictEqual(consumer.memberId, null)

  // Clean up
  consumer.close()
})

test('constructor should throw on invalid options when strict mode is enabled', () => {
  // Test with missing required groupId
  try {
    // @ts-expect-error - Intentionally passing invalid options
    // eslint-disable-next-line no-new
    new Consumer({
      clientId: 'test-consumer',
      bootstrapBrokers: ['localhost:9092'],
      strict: true
    })
    throw new Error('Should have thrown for missing groupId')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('groupId'), true)
  }

  // Test with invalid sessionTimeout
  try {
    // eslint-disable-next-line no-new
    new Consumer({
      clientId: 'test-consumer',
      bootstrapBrokers: ['localhost:9092'],
      groupId: 'test-group',
      // @ts-expect-error - Intentionally passing invalid option
      sessionTimeout: 'not-a-number',
      strict: true
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('sessionTimeout'), true)
  }

  // Test with invalid negative sessionTimeout value
  try {
    // eslint-disable-next-line no-new
    new Consumer({
      clientId: 'test-consumer',
      bootstrapBrokers: ['localhost:9092'],
      groupId: 'test-group',
      sessionTimeout: -1, // Negative value
      strict: true
    })
    throw new Error('Should have thrown for negative sessionTimeout')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('sessionTimeout'), true)
  }

  // Test with invalid protocols type
  try {
    // eslint-disable-next-line no-new
    new Consumer({
      clientId: 'test-consumer',
      bootstrapBrokers: ['localhost:9092'],
      groupId: 'test-group',
      // @ts-expect-error - Intentionally passing invalid option
      protocols: 'not-an-array',
      strict: true
    })
    throw new Error('Should have thrown for invalid protocols')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('protocols'), true)
  }

  // Test with invalid groupInstanceId containing whitespace
  try {
    // eslint-disable-next-line no-new
    new Consumer({
      clientId: 'test-consumer',
      bootstrapBrokers: ['localhost:9092'],
      groupId: 'test-group',
      groupInstanceId: 'invalid instance id',
      strict: true
    })
    throw new Error('Should have thrown for invalid groupInstanceId')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('groupInstanceId'), true)
  }

  // Valid options should not throw
  const consumer = new Consumer({
    clientId: 'test-consumer',
    bootstrapBrokers: ['localhost:9092'],
    groupId: 'test-group',
    sessionTimeout: 30000,
    rebalanceTimeout: 60000,
    heartbeatInterval: 2000,
    strict: true
  })

  strictEqual(consumer instanceof Consumer, true)
  consumer.close()
})

test('constructor should validate necessary options even not in strict mode', () => {
  const originalEmitWarning = process.emitWarning
  process.emitWarning = ((..._args: Parameters<typeof process.emitWarning>) => {}) as typeof process.emitWarning

  try {
    // Test no groupId
    try {
      // @ts-expect-error No group ID
      // eslint-disable-next-line no-new
      new Consumer({
        clientId: 'test-consumer',
        bootstrapBrokers: ['localhost:9092']
      })
      throw new Error('Should have thrown for missing groupID')
    } catch (error) {
      strictEqual(error instanceof UserError, true)
      strictEqual(error.message, "/options must have required property 'groupId'.")
    }

    // Test with rebalanceTimeout < sessionTimeout (invalid)
    try {
      // eslint-disable-next-line no-new
      new Consumer({
        clientId: 'test-consumer',
        bootstrapBrokers: ['localhost:9092'],
        groupId: 'test-group',
        sessionTimeout: 30000,
        rebalanceTimeout: 20000 // Less than sessionTimeout
      })
      throw new Error('Should have thrown for rebalanceTimeout < sessionTimeout')
    } catch (error) {
      strictEqual(error instanceof UserError, true)
      strictEqual(error.message, '/options/rebalanceTimeout must be greater than or equal to /options/sessionTimeout.')
    }

    // Test with heartbeatInterval > sessionTimeout and heartbeatInterval > rebalanceTimeout (invalid)
    try {
      // eslint-disable-next-line no-new
      new Consumer({
        clientId: 'test-consumer',
        bootstrapBrokers: ['localhost:9092'],
        groupId: 'test-group',
        sessionTimeout: 30000,
        rebalanceTimeout: 60000,
        heartbeatInterval: 40000 // Greater than sessionTimeout
      })
      throw new Error('Should have thrown for heartbeatInterval > sessionTimeout')
    } catch (error) {
      strictEqual(error instanceof UserError, true)
      strictEqual(error.message, '/options/heartbeatInterval must be less than or equal to /options/sessionTimeout.')
    }

    // Test with heartbeatInterval > rebalanceTimeout (invalid)
    try {
      // eslint-disable-next-line no-new
      new Consumer({
        clientId: 'test-consumer',
        bootstrapBrokers: ['localhost:9092'],
        groupId: 'test-group',
        sessionTimeout: 30000,
        rebalanceTimeout: 60000,
        heartbeatInterval: 70000 // Greater than rebalanceTimeout
      })
      throw new Error('Should have thrown for heartbeatInterval > rebalanceTimeout')
    } catch (error) {
      strictEqual(error instanceof UserError, true)
      strictEqual(
        error.message,
        '/options/heartbeatInterval must be less than or equal to /options/sessionTimeout, /options/heartbeatInterval must be less than or equal to /options/rebalanceTimeout.'
      )
    }

    try {
      const registry = new ConfluentSchemaRegistry({ url: '' })
      // eslint-disable-next-line no-new
      new Consumer({
        clientId: 'test-consumer',
        bootstrapBrokers: ['localhost:9092'],
        groupId: 'test-group',
        deserializers: registry.getDeserializers(),
        registry
      })
    } catch (error) {
      strictEqual(error instanceof UserError, true)
      strictEqual(error.message, '/options/deserializers cannot be provided when /options/registry is provided.')
    }

    try {
      const registry = new ConfluentSchemaRegistry({ url: '' })
      // eslint-disable-next-line no-new
      new Consumer({
        clientId: 'test-consumer',
        bootstrapBrokers: ['localhost:9092'],
        groupId: 'test-group',
        beforeDeserialization: registry.getBeforeDeserializationHook(),
        registry
      })
    } catch (error) {
      strictEqual(error instanceof UserError, true)
      strictEqual(
        error.message,
        '/options/beforeDeserialization cannot be provided when /options/registry is provided.'
      )
    }

    // Valid relationship between options
    const consumer = new Consumer({
      clientId: 'test-consumer',
      bootstrapBrokers: ['localhost:9092'],
      groupId: 'test-group',
      sessionTimeout: 30000,
      rebalanceTimeout: 60000,
      heartbeatInterval: 5000 // Valid: less than both sessionTimeout and rebalanceTimeout
    })

    strictEqual(consumer instanceof Consumer, true)
    consumer.close()
  } finally {
    process.emitWarning = originalEmitWarning
  }
})

test('constructor should emit warnings for experimental APIs', () => {
  const warnings: string[] = []
  const originalEmitWarning = process.emitWarning

  process.emitWarning = ((warning: string | Error) => {
    warnings.push(String(warning))
  }) as typeof process.emitWarning

  try {
    // eslint-disable-next-line no-new
    new Consumer({
      clientId: 'test-consumer',
      bootstrapBrokers: ['localhost:9092'],
      groupId: 'test-group',
      beforeDeserialization (_u1, _u2, _u3, callback) {
        callback(null)
      }
    })

    const registry = new ConfluentSchemaRegistry({ url: '' })

    // eslint-disable-next-line no-new
    new Consumer({
      clientId: 'test-consumer',
      bootstrapBrokers: ['localhost:9092'],
      groupId: 'test-group',
      registry
    })
  } finally {
    process.emitWarning = originalEmitWarning
  }

  strictEqual(warnings.length, 2)
  ok(warnings.some(warning => warning.includes('beforeDeserialization')))
  ok(warnings.some(warning => warning.includes('registry (Confluent Schema Registry integration)')))
})

test('close should properly clean up resources and set closed state', async t => {
  const consumer = createConsumer(t)

  // Verify initial state
  strictEqual(consumer.closed, false)

  // Close the consumer
  await consumer.close()

  // Verify closed state
  strictEqual(consumer.closed, true)
})

test('close should support both promise and callback API', t => {
  return new Promise<void>((resolve, reject) => {
    const consumer = createConsumer(t)

    // Use callback API
    consumer.close(err => {
      if (err) {
        reject(err)
        return
      }

      // Verify consumer is closed
      strictEqual(consumer.closed, true)

      // Create another consumer to test promise API
      const promiseConsumer = createConsumer(t)

      // Use promise API
      promiseConsumer
        .close()
        .then(() => {
          strictEqual(promiseConsumer.closed, true)
          resolve()
        })
        .catch(reject)
    })
  })
})

test('close should leave consumer group if currently joined', async t => {
  const consumer = createConsumer(t)

  // Join a group first
  await consumer.joinGroup()

  // Verify we're in a group
  strictEqual(typeof consumer.memberId, 'string')
  ok(consumer.memberId!.length > 0, 'Member ID should be a non-empty string')
  strictEqual(consumer.generationId > 0, true, 'Generation ID should be greater than 0')

  // Close the consumer
  await consumer.close()

  // Verify we're no longer in a group and the consumer is closed
  strictEqual(consumer.memberId, null, 'Member ID should be reset to null')
  strictEqual(consumer.generationId, 0, 'Generation ID should be reset to 0')
  strictEqual(consumer.closed, true, 'Consumer should be marked as closed')
})

test('close should not let an inflight rejoin without a member id revive the consumer', async t => {
  const consumer = createConsumer(t)
  await consumer.joinGroup()

  // Hold the next JoinGroup response until close completed, as for a rejoin after UNKNOWN_MEMBER_ID
  const joinAnswered = Promise.withResolvers<() => void>()
  mockAPI(consumer[kConnections], joinGroupV9.api.key, null, null, (originalSend, ...args) => {
    const callback = args.pop()
    originalSend(...args, (error: Error | null, response: unknown) => {
      joinAnswered.resolve(() => callback(error, response))
    })
  })

  consumer.memberId = null
  const rejoin = consumer.joinGroup()
  const answerJoin = await joinAnswered.promise

  await consumer.close()
  answerJoin()
  await rejoin

  strictEqual(consumer.memberId, null)
  strictEqual(consumer.isActive(), false)
})

test('close should be idempotent - calling it multiple times has no effect', async t => {
  const consumer = createConsumer(t)

  // Close the consumer
  await consumer.close()
  strictEqual(consumer.closed, true)

  // Close it again
  await consumer.close()
  strictEqual(consumer.closed, true)

  // And again
  await consumer.close()
  strictEqual(consumer.closed, true)
})

test('close should handle errors from leaveGroup', async t => {
  const consumer = createConsumer(t)

  // Join a group first
  await consumer.joinGroup()

  const broker = consumer.currentMetadata!.brokers.get(consumer.coordinatorId!)!
  const connection = await consumer[kConnections].get(broker)
  mockConnectionAPI(connection, leaveGroupV5.api.key)

  // Attempt to leave the group with the mocked connection
  try {
    await consumer.close()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }

  // Without force the consumer stays open, so that the close can be tried again
  strictEqual(consumer.closed, false)
  strictEqual(connection.isConnected(), true)
})

test('close with force=true should close the connections even if leaveGroup fails', async t => {
  const consumer = createConsumer(t)
  const stream = await consumer.consume({ topics: [] })

  const broker = consumer.currentMetadata!.brokers.get(consumer.coordinatorId!)!
  const connection = await consumer[kConnections].get(broker)
  mockConnectionAPI(connection, leaveGroupV5.api.key)

  let closeEvents = 0
  consumer.on('client:close', () => {
    closeEvents++
  })

  await rejects(consumer.close(true), (error: Error) => {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
    return true
  })

  strictEqual(consumer.closed, true)
  strictEqual(stream.closed, true)
  strictEqual(connection.isConnected(), false)
  strictEqual(closeEvents, 1)

  // The consumer is closed: another close is a no-op
  await consumer.close(true)
  strictEqual(closeEvents, 1)
})

test('close with force=true should report both errors if leaveGroup and Base.close fail', async t => {
  const consumer = createConsumer(t)
  await consumer.joinGroup()

  const broker = consumer.currentMetadata!.brokers.get(consumer.coordinatorId!)!
  const connection = await consumer[kConnections].get(broker)
  mockConnectionAPI(connection, leaveGroupV5.api.key)
  mockMethod(consumer[kConnections], 'close')

  await rejects(consumer.close(true), (error: Error) => {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Closing the consumer failed.')
    strictEqual((error as MultipleErrors).errors.length, 2)
    return true
  })

  strictEqual(consumer.closed, false)
})

test('close should stop retrying leaveGroup when the broker is unavailable', async t => {
  const consumer = createConsumer(t, { retries: true })
  await consumer.joinGroup()

  let attempts = 0
  const broker = consumer.currentMetadata!.brokers.get(consumer.coordinatorId!)!
  const connection = await consumer[kConnections].get(broker)
  mockConnectionAPI(connection, leaveGroupV5.api.key, null, null, (
    _original,
    _apiKey,
    _apiVersion,
    _payload,
    _parser,
    _requestTags,
    _responseTags,
    callback
  ) => {
    attempts++
    callback(new NetworkError('Broker is unavailable.'))
    return true
  })

  await consumer.close()

  strictEqual(attempts, 1)
  strictEqual(consumer.memberId, null)
  strictEqual(consumer.generationId, 0)
  strictEqual(consumer.closed, true)
})

test(
  'close should stop retrying the consumer group heartbeat when the broker is unavailable',
  skipConsumerGroupProtocol,
  async t => {
    const consumer = createConsumer(t, { groupProtocol: 'consumer', retries: true })
    await consumer.metadata({ topics: [] })
    await consumer.findGroupCoordinator()
    await consumer.joinGroup()

    let attempts = 0
    const broker = consumer.currentMetadata!.brokers.get(consumer.coordinatorId!)!
    const connection = await consumer[kConnections].get(broker)
    mockConnectionAPI(connection, consumerGroupHeartbeatV1.api.key, null, null, (
      _original,
      _apiKey,
      _apiVersion,
      _payload,
      _parser,
      _requestTags,
      _responseTags,
      callback
    ) => {
      attempts++
      callback(new NetworkError('Broker is unavailable.'))
      return true
    })

    await consumer.close()

    strictEqual(attempts, 1)
    strictEqual(consumer.memberId, null)
    deepStrictEqual(consumer.assignments, [])
    strictEqual(consumer.closed, true)
  }
)

test('close should not refresh metadata while leaving the classic consumer group', async t => {
  const consumer = createConsumer(t, { retries: true })
  await consumer.joinGroup()
  const broker = consumer.currentMetadata!.brokers.get(consumer.coordinatorId!)!
  await consumer[kConnections].get(broker)

  let metadataAttempts = 0
  mockMetadata(
    consumer,
    () => true,
    null,
    null,
    (_original, _options, callback) => {
      metadataAttempts++
      callback(new NetworkError('Metadata is unavailable.'))
      return true
    }
  )

  await consumer.close()

  strictEqual(metadataAttempts, 0)
  strictEqual(consumer.memberId, null)
  strictEqual(consumer.generationId, 0)
  strictEqual(consumer.closed, true)
})

test(
  'close should not refresh metadata while leaving the consumer group protocol',
  skipConsumerGroupProtocol,
  async t => {
    const consumer = createConsumer(t, { groupProtocol: 'consumer', retries: true })
    await consumer.metadata({ topics: [] })
    await consumer.findGroupCoordinator()
    await consumer.joinGroup()
    const broker = consumer.currentMetadata!.brokers.get(consumer.coordinatorId!)!
    await consumer[kConnections].get(broker)

    let metadataAttempts = 0
    mockMetadata(
      consumer,
      () => true,
      null,
      null,
      (_original, _options, callback) => {
        metadataAttempts++
        callback(new NetworkError('Metadata is unavailable.'))
        return true
      }
    )

    await consumer.close()

    strictEqual(metadataAttempts, 0)
    strictEqual(consumer.memberId, null)
    deepStrictEqual(consumer.assignments, [])
    strictEqual(consumer.closed, true)
  }
)

test('close should skip leaveGroup when the consumer is disconnected', async t => {
  const consumer = createConsumer(t)
  await consumer.joinGroup()
  await consumer[kConnections].close()

  await consumer.close()

  strictEqual(consumer.memberId, null)
  strictEqual(consumer.generationId, 0)
  strictEqual(consumer.closed, true)
})

test('constructor should validate leaveGroupTimeout', async t => {
  for (const leaveGroupTimeout of [-1, NaN, Infinity, 'invalid']) {
    throws(
      () =>
        new Consumer({
          clientId: 'test-client',
          bootstrapBrokers: kafkaBootstrapServers,
          groupId: 'test-group',
          // @ts-expect-error - Intentionally passing an invalid option.
          leaveGroupTimeout,
          strict: true
        }),
      (error: Error) =>
        error instanceof UserError && error.code === UserError.code && error.message.includes('leaveGroupTimeout')
    )
  }

  for (const leaveGroupTimeout of [undefined, 0, 20, 2_147_483_648]) {
    const consumer = createConsumer(t, { leaveGroupTimeout, strict: true })
    await consumer.close()
  }
})

test('constructor should validate groupLostRejoinDelay', async t => {
  for (const groupLostRejoinDelay of [-1, NaN, Infinity, 2_147_483_648, 'invalid']) {
    throws(
      () =>
        new Consumer({
          clientId: 'test-client',
          bootstrapBrokers: kafkaBootstrapServers,
          groupId: 'test-group',
          // @ts-expect-error - Intentionally passing an invalid option.
          groupLostRejoinDelay,
          strict: true
        }),
      (error: Error) =>
        error instanceof UserError && error.code === UserError.code && error.message.includes('groupLostRejoinDelay')
    )
  }

  for (const groupLostRejoinDelay of [undefined, 0, 20, 2_147_483_647]) {
    const consumer = createConsumer(t, { groupLostRejoinDelay, strict: true })
    await consumer.close()
  }
})

for (const groupProtocol of ['classic', 'consumer'] as const) {
  const options = groupProtocol === 'consumer' ? skipConsumerGroupProtocol : {}

  for (const membership of ['static', 'dynamic'] as const) {
    test(`close should preserve ${groupProtocol} ${membership} membership semantics`, { ...options, timeout: 30_000 }, async t => {
      const topic = await createTopic(t, true, 2)
      const groupId = createGroupId()
      const start = async (id: string) => {
        const consumer = createConsumer(t, {
          groupId,
          groupProtocol,
          groupInstanceId: membership === 'static' ? id : undefined,
          sessionTimeout: 30_000,
          rebalanceTimeout: 30_000,
          heartbeatInterval: 300
        })
        await consumer.consume({ topics: [topic] })
        return consumer
      }

      const peer = await start('peer')
      const member = await start('member')
      await waitFor(() => {
        strictEqual(peer.assignments?.[0]?.partitions.length, 1)
        strictEqual(member.assignments?.[0]?.partitions.length, 1)
      }, { timeout: 10_000 })

      const peerAssignment = peer.assignments
      const memberAssignment = member.assignments
      await member.close(true)

      if (membership === 'dynamic') {
        // The peer takes over before the session could expire.
        await waitFor(() => strictEqual(peer.assignments?.[0]?.partitions.length, 2), { timeout: 10_000 })
        return
      }

      // Let the peer heartbeat while the static member is offline and again after it rejoins.
      await once(peer, 'consumer:heartbeat:end')
      const restarted = await start('member')
      await waitFor(() => deepStrictEqual(restarted.assignments, memberAssignment), { timeout: 10_000 })
      await once(peer, 'consumer:heartbeat:end')
      strictEqual(peer.assignments, peerAssignment)
    })
  }

  test(`close should bound a hung ${groupProtocol} group leave`, options, async t => {
    for (const leaveGroupTimeout of [0, 20]) {
      for (const force of [false, true]) {
        await t.test(`timeout=${leaveGroupTimeout}, force=${force}`, { timeout: 5000 }, async t => {
          const consumer = createConsumer(t, { groupProtocol, leaveGroupTimeout, requestTimeout: 30_000 })
          await consumer.metadata({ topics: [] })
          await consumer.findGroupCoordinator()
          await consumer.joinGroup()
          const stream = force ? await consumer.consume({ topics: [] }) : undefined
          const broker = consumer.currentMetadata!.brokers.get(consumer.coordinatorId!)!
          const connection = await consumer[kConnections].get(broker)
          const apiKey = groupProtocol === 'classic' ? leaveGroupV5.api.key : consumerGroupHeartbeatV1.api.key
          let leaveCallback: CallbackWithPromise<unknown> | undefined
          let attempts = 0
          let leaveEvents = 0
          let closeEvents = 0
          let closeCallbacks = 0
          consumer.on('consumer:group:leave', () => {
            leaveEvents++
          })
          consumer.on('client:close', () => {
            closeEvents++
          })
          mockConnectionAPI(connection, apiKey, null, null, (
            _original,
            _apiKey,
            _apiVersion,
            _payload,
            _parser,
            _requestTags,
            _responseTags,
            callback
          ) => {
            attempts++
            leaveCallback = callback
            return true
          })

          // Exercise both public completion styles while the broker never responds.
          if (force) {
            await new Promise<void>((resolve, reject) => {
              consumer.close(true, error => {
                closeCallbacks++
                if (error) {
                  reject(error)
                } else {
                  resolve()
                }
              })
            })
          } else {
            await consumer.close()
          }

          strictEqual(attempts, leaveGroupTimeout === 0 ? 0 : 1)
          strictEqual(consumer.closed, true)
          strictEqual(connection.isConnected(), false)
          strictEqual(consumer.memberId, null)
          if (groupProtocol === 'classic') {
            strictEqual(consumer.generationId, 0)
            strictEqual(consumer.assignments, null)
          } else {
            deepStrictEqual(consumer.assignments, [])
          }
          if (stream) {
            strictEqual(stream.closed, true)
          }

          // Both late success and late failure must be ignored after the timeout.
          leaveCallback?.(null, {})
          leaveCallback?.(new NetworkError('Late network error.'))
          strictEqual(leaveEvents, 1)
          strictEqual(closeEvents, 1)
          strictEqual(closeCallbacks, force ? 1 : 0)
        })
      }
    }
  })

  test(`close should cancel the ${groupProtocol} leave timer after a response`, options, async t => {
    const consumer = createConsumer(t, { groupProtocol, leaveGroupTimeout: 100 })
    await consumer.metadata({ topics: [] })
    await consumer.findGroupCoordinator()
    await consumer.joinGroup()
    const broker = consumer.currentMetadata!.brokers.get(consumer.coordinatorId!)!
    const connection = await consumer[kConnections].get(broker)
    const apiKey = groupProtocol === 'classic' ? leaveGroupV5.api.key : consumerGroupHeartbeatV1.api.key
    let leaveEvents = 0
    consumer.on('consumer:group:leave', () => {
      leaveEvents++
    })
    mockConnectionAPI(connection, apiKey, null, {})

    await consumer.close()
    await sleep(150)

    strictEqual(leaveEvents, 1)
    strictEqual(consumer.closed, true)
  })
}

test('leaveGroupTimeout should not affect explicit leaveGroup', async t => {
  const consumer = createConsumer(t, { leaveGroupTimeout: 0 })
  await consumer.joinGroup()
  const broker = consumer.currentMetadata!.brokers.get(consumer.coordinatorId!)!
  const connection = await consumer[kConnections].get(broker)
  let attempts = 0
  mockConnectionAPI(connection, leaveGroupV5.api.key, null, null, (
    _original,
    _apiKey,
    _apiVersion,
    _payload,
    _parser,
    _requestTags,
    _responseTags,
    callback
  ) => {
    attempts++
    callback(null, {})
    return true
  })

  await consumer.leaveGroup()

  strictEqual(attempts, 1)
  strictEqual(consumer.closed, false)
})

test('close should handle errors from Base.close', async t => {
  const consumer = createConsumer(t)

  // Join a group first
  await consumer.joinGroup()

  // Mock the super.close method to fail
  mockMethod(consumer[kConnections], 'close')

  // Attempt to close with the mocked error
  try {
    await consumer.close()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }
})

test('close with force=true should force close all resources', async t => {
  const consumer = createConsumer(t)

  // Create a stream
  const stream = await consumer.consume({ topics: [] })

  // Close with force=true
  const closing: Promise<void> = consumer.close(true)
  await closing

  // Verify consumer is closed regardless of active streams
  strictEqual(consumer.closed, true)
  strictEqual(consumer.memberId, null)
  strictEqual(consumer.generationId, 0)

  // Verify the stream was closed
  strictEqual(stream.closed, true)
})

test('isActive should return false when base client is not live', async t => {
  const consumer = await createConsumer(t)

  // Close the consumer to make base not ready
  await consumer.close()

  // Consumer should not be ready when base is not ready
  strictEqual(consumer.isActive(), false)
})

test('isActive should return false when consumer is not in group', async t => {
  const consumer = await createConsumer(t)

  // Consumer should not be ready when not in a group (no group membership)
  strictEqual(consumer.isActive(), false)
})

test('isActive should return true when consumer is in active membership', async t => {
  const consumer = await createConsumer(t)

  await consumer.joinGroup()

  strictEqual(consumer.isActive(), true)
})

test('isActive should return false after the consumer leaves the group', async t => {
  const consumer = await createConsumer(t)

  await consumer.joinGroup()

  strictEqual(consumer.isActive(), true)

  await consumer.leaveGroup()

  strictEqual(consumer.isActive(), false)
})

test('isActive should return false during rebalance', async t => {
  const groupId = createGroupId()
  const consumer = await createConsumer(t, { groupId })
  const otherConsumer = await createConsumer(t, { groupId })

  await consumer.joinGroup()

  strictEqual(consumer.isActive(), true)

  const otherJoin = otherConsumer.joinGroup()

  await once(consumer, 'consumer:group:rebalance')
  strictEqual(consumer.isActive(), false)
  strictEqual(otherConsumer.isActive(), false)

  await once(consumer, 'consumer:group:join')
  strictEqual(consumer.isActive(), true)

  await otherJoin
  strictEqual(otherConsumer.isActive(), true)
})

test('consume should return a MessagesStream instance and support diagnostic channels', async t => {
  const consumer = createConsumer(t)

  const verifyTracingChannel = createTracingChannelVerifier(consumerConsumesChannel, ['client', 'result'], {
    start (context: ClientDiagnosticEvent) {
      deepStrictEqual(context, {
        client: consumer,
        operation: 'consume',
        options: {
          beforeDeserialization: undefined,
          context: undefined,
          registry: undefined,
          topics: [],
          autocommit: true,
          deserializers: {},
          highWaterMark: defaultConsumerOptions.highWaterMark,
          maxBytes: defaultConsumerOptions.maxBytes,
          fetchErrorBackoff: defaultConsumerOptions.fetchErrorBackoff,
          maxBytesPerPartition: defaultMaxBytesPerPartition
        },
        operationId: mockedOperationId
      })
    },
    asyncStart (context: ClientDiagnosticEvent) {
      ok(context.result instanceof MessagesStream, 'Should return a MessagesStream instance')
    },
    error (context: ClientDiagnosticEvent) {
      ok(typeof context === 'undefined')
    }
  })

  // Call consume with empty topics array
  consumer[kOptions].autocommit = undefined
  const stream = await consumer.consume({ topics: [] })

  // Verify the stream is a MessagesStream instance
  ok(stream instanceof MessagesStream, 'Should return a MessagesStream instance')
  strictEqual(stream.closed, false, 'Stream should not be closed initially')

  verifyTracingChannel()
})

test('consume should default maxBytesPerPartition to 1MB', async t => {
  const consumer = createConsumer(t)
  const options: ConsumeOptions<Buffer, Buffer, Buffer, Buffer> = { topics: [] }

  const stream = await consumer.consume(options)
  t.after(() => stream.close())

  strictEqual(defaultMaxBytesPerPartition, 1_048_576)
  strictEqual(options.maxBytes, defaultConsumerOptions.maxBytes)
  strictEqual(options.maxBytesPerPartition, defaultMaxBytesPerPartition)
})

test('consume should not default maxBytesPerPartition above maxBytes', async t => {
  const consumer = createConsumer(t)
  const options: ConsumeOptions<Buffer, Buffer, Buffer, Buffer> = { topics: [], maxBytes: 1000 }

  const stream = await consumer.consume(options)
  t.after(() => stream.close())

  strictEqual(options.maxBytesPerPartition, 1000)
})

test('consume should use the maxBytesPerPartition of the consumer when not specified', async t => {
  const consumer = createConsumer(t, { maxBytesPerPartition: 1_048_576 * 8 })
  const options: ConsumeOptions<Buffer, Buffer, Buffer, Buffer> = { topics: [] }

  const stream = await consumer.consume(options)
  t.after(() => stream.close())

  strictEqual(options.maxBytesPerPartition, 1_048_576 * 8)
})

test('consume should automatically join the group if not already joined', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true)

  // Initially we're not in a group
  strictEqual(consumer.memberId, null)

  // Call consume which should join the group
  const stream = await consumer.consume({ topics: [topic] })

  // Verify we're now in a group
  strictEqual(typeof consumer.memberId, 'string')
  ok(consumer.memberId!.length > 0, 'Should have a valid member ID')
  strictEqual(consumer.generationId > 0, true, 'Should have a valid generation ID')

  // Clean up
  await stream.close()
})

test('consume should support both promise and callback API', t => {
  return new Promise<void>((resolve, reject) => {
    const consumer = createConsumer(t)

    // Use callback API
    consumer.consume({ topics: [] }, (err, stream) => {
      if (err) {
        reject(err)
        return
      }

      // Verify returned stream
      ok(stream instanceof MessagesStream, 'Should return a MessagesStream instance')

      // Now try with Promise API
      const promiseConsumer = createConsumer(t)

      promiseConsumer
        .consume({ topics: [] })
        .then(promiseStream => {
          ok(promiseStream instanceof MessagesStream, 'Should return a MessagesStream instance')

          // Clean up
          return Promise.all([stream.close(), promiseStream.close()])
        })
        .then(() => resolve())
        .catch(reject)
    })
  })
})

test('consume should fail when consumer is closed', async t => {
  const consumer = createConsumer(t)

  // Close the consumer first
  await consumer.close()

  // Attempt to consume on a closed consumer
  try {
    await consumer.consume({ topics: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof NetworkError, true)
    strictEqual(error.message, 'Client is closed.')
    // A closed client never reopens, so the error must not be retried.
    strictEqual(error.canRetry, false)
    strictEqual(error.closed, true)
  }
})

test('consume should validate the supplied options', async t => {
  const consumer = createConsumer(t, { strict: true })
  const originalEmitWarning = process.emitWarning
  process.emitWarning = ((..._args: Parameters<typeof process.emitWarning>) => {}) as typeof process.emitWarning

  try {
    // Test with invalid topics type
    try {
      await consumer.consume({
        // @ts-expect-error - Intentionally passing invalid option
        topics: 'not-an-array'
      })
      throw new Error('Expected error not thrown')
    } catch (error) {
      strictEqual(error instanceof UserError, true)
      strictEqual(error.message.includes('topics'), true)
    }

    // Test with invalid autocommit type
    try {
      await consumer.consume({
        topics: [],
        // @ts-expect-error - Intentionally passing invalid option
        autocommit: 'not-a-boolean'
      })
      throw new Error('Expected error not thrown')
    } catch (error) {
      strictEqual(error instanceof UserError, true)
      strictEqual(error.message.includes('autocommit'), true)
    }

    // Test with invalid maxBytes type
    try {
      await consumer.consume({
        topics: [],
        // @ts-expect-error - Intentionally passing invalid option
        maxBytes: 'not-a-number'
      })
      throw new Error('Expected error not thrown')
    } catch (error) {
      strictEqual(error instanceof UserError, true)
      strictEqual(error.message.includes('maxBytes'), true)
    }

    // Test with invalid maxBytesPerPartition type
    try {
      await consumer.consume({
        topics: [],
        // @ts-expect-error - Intentionally passing invalid option
        maxBytesPerPartition: 'not-a-number'
      })
      throw new Error('Expected error not thrown')
    } catch (error) {
      strictEqual(error instanceof UserError, true)
      strictEqual(error.message.includes('maxBytesPerPartition'), true)
    }

    // Test with invalid commitLinger values. A timeout above 2147483647 ms would fire at once.
    for (const commitLinger of [-1, 2147483648]) {
      try {
        await consumer.consume({
          topics: [],
          commitLinger
        })
        throw new Error('Expected error not thrown')
      } catch (error) {
        strictEqual(error instanceof UserError, true)
        strictEqual(error.message.includes('commitLinger'), true)
      }
    }

    // Test with invalid fallbackDuration value
    try {
      await consumer.consume({
        topics: [],
        fallbackMode: MessagesStreamFallbackModes.DURATION,
        fallbackDuration: -1
      })
      throw new Error('Expected error not thrown')
    } catch (error) {
      strictEqual(error instanceof UserError, true)
      strictEqual(error.message.includes('fallbackDuration'), true)
    }

    try {
      const registry = new ConfluentSchemaRegistry({ url: '' })

      await consumer.consume({
        topics: [],
        deserializers: registry.getDeserializers(),
        registry
      })
    } catch (error) {
      strictEqual(error instanceof UserError, true)
      strictEqual(error.message, '/options/deserializers cannot be provided when /options/registry is provided.')
    }

    try {
      const registry = new ConfluentSchemaRegistry({ url: '' })

      await consumer.consume({
        topics: [],
        beforeDeserialization: registry.getBeforeDeserializationHook(),
        registry
      })
    } catch (error) {
      strictEqual(error instanceof UserError, true)
      strictEqual(
        error.message,
        '/options/beforeDeserialization cannot be provided when /options/registry is provided.'
      )
    }
  } finally {
    process.emitWarning = originalEmitWarning
  }
})

test('consume should emit warnings for experimental APIs', async t => {
  const consumer = createConsumer(t)
  const warnings: string[] = []
  const originalEmitWarning = process.emitWarning

  process.emitWarning = ((warning: string | Error) => {
    warnings.push(String(warning))
  }) as typeof process.emitWarning

  try {
    const registry = new ConfluentSchemaRegistry({ url: '' })

    await consumer.consume({
      topics: [],
      beforeDeserialization: registry.getBeforeDeserializationHook(),
      registry
    })
  } catch {}

  process.emitWarning = originalEmitWarning

  ok(warnings.some(warning => warning.includes('beforeDeserialization')))
  ok(warnings.some(warning => warning.includes('registry (Confluent Schema Registry integration)')))
})

test('consume should track topics in the consumer', async t => {
  const consumer = createConsumer(t)
  const testTopic = await createTopic(t, true)

  // Mock the topics.track method to verify it's called
  let called = false
  mockMethod(consumer.topics, 'track', 1, null, null, (original, ...args) => {
    called = true
    original(...args)
  })

  // Call consume with our test topic
  const stream = await consumer.consume({ topics: [testTopic] })

  // Verify topics are tracked
  strictEqual(called, true, 'Should call topics.track')
  strictEqual(consumer.topics.has(testTopic), true, 'Topic should be tracked')

  // Clean up
  await stream.close()
})

test('consume should join group if needed due to new topic', async t => {
  const consumer = createConsumer(t)
  const testTopic1 = await createTopic(t, true)
  const testTopic2 = await createTopic(t, true)

  // First join with one topic
  await consumer.joinGroup()

  // Spy on joinGroup to see if it's called again
  let called = false
  mockMethod(consumer, 'joinGroup', 1, null, null, (original, ...args) => {
    called = true
    original(...args)
  })

  // Consume with a new topic should trigger rejoin
  const stream = await consumer.consume({ topics: [testTopic1, testTopic2] })

  // Verify join was triggered
  strictEqual(called, true, 'Should call joinGroup for new topic')

  // Clean up
  await stream.close()
})

async function createTopicsWithPrefix (t: TestContext, names: string[]) {
  const admin = createAdmin(t)
  await admin.createTopics({ topics: names, partitions: 1 })
  await waitFor(async () => {
    const topics = await admin.listTopics()

    if (!names.every(name => topics.includes(name))) {
      throw new Error('Topics are not ready.')
    }
  })
}

test('consume should subscribe to the topics matching a regular expression', async t => {
  const prefix = `regex-${randomUUID()}`
  const matching = [`${prefix}-a`, `${prefix}-b`]
  await createTopicsWithPrefix(t, [...matching, `other-${prefix}`])

  // strict validates the options, which must accept the regular expression
  const consumer = createConsumer(t, { strict: true })
  const stream = await consumer.consume({ topics: [new RegExp(`^${prefix}-`)] })

  deepStrictEqual(consumer.topics.current.sort(), matching)

  await stream.close()
})

test('consume should merge regular expressions with topic names', async t => {
  const prefix = `regex-${randomUUID()}`
  const matching = [`${prefix}-a`, `${prefix}-b`]
  const named = await createTopic(t, true)
  await createTopicsWithPrefix(t, matching)

  const consumer = createConsumer(t)
  // A global expression keeps its lastIndex between calls of test(), which must not skip topics
  const stream = await consumer.consume({ topics: [named, new RegExp(`^${prefix}-`, 'g'), `${prefix}-a`] })

  deepStrictEqual(consumer.topics.current.sort(), [...matching, named].sort())

  await stream.close()
})

test(
  'consume should subscribe to the topics matching a regular expression with the consumer protocol',
  skipConsumerGroupProtocol,
  async t => {
    const prefix = `regex-${randomUUID()}`
    const matching = [`${prefix}-a`, `${prefix}-b`]
    await createTopicsWithPrefix(t, matching)

    const consumer = createConsumer(t, { groupProtocol: 'consumer' })
    const stream = await consumer.consume({ topics: [new RegExp(`^${prefix}-`)] })

    deepStrictEqual(consumer.topics.current.sort(), matching)

    await stream.close()
  }
)

test('consume should fail when a regular expression matches no topic', async t => {
  const consumer = createConsumer(t)

  await rejects(() => consumer.consume({ topics: [new RegExp(`^missing-${randomUUID()}$`)] }), {
    code: 'PLT_KFK_USER',
    message: /No topic matches/
  })

  strictEqual(consumer.topics.current.length, 0)
})

test('consume should not match internal topics with a regular expression', async t => {
  // Joining a group makes sure that __consumer_offsets exists
  const member = createConsumer(t)
  await member.joinGroup()

  const internal = await createAdmin(t).listTopics({ includeInternals: true })
  ok(internal.includes('__consumer_offsets'))

  const consumer = createConsumer(t)

  await rejects(() => consumer.consume({ topics: [/^__consumer_offsets$/] }), {
    code: 'PLT_KFK_USER',
    message: /No topic matches/
  })
})

test('consume should support a regular expression with the callback API', async t => {
  const prefix = `regex-${randomUUID()}`
  await createTopicsWithPrefix(t, [`${prefix}-a`])

  const consumer = createConsumer(t)
  const { promise, resolve, reject } = Promise.withResolvers<MessagesStream<Buffer, Buffer, Buffer, Buffer>>()

  consumer.consume({ topics: [new RegExp(`^${prefix}-`)] }, (error, stream) => {
    if (error) {
      reject(error)
      return
    }

    resolve(stream!)
  })

  const stream = await promise
  deepStrictEqual(consumer.topics.current, [`${prefix}-a`])

  await stream.close()
})

test('consume should fail when the topics for a regular expression cannot be listed', async t => {
  const consumer = createConsumer(t, { retries: false })

  mockConnectionPoolGetFirstAvailable(consumer[kConnections])

  await rejects(() => consumer.consume({ topics: [/^any-/] }), (error: Error) => {
    ok(error instanceof MultipleErrors)
    strictEqual(error.message, 'Listing topics failed.')
    return true
  })

  strictEqual(consumer.topics.current.length, 0)
})

test('consume should fail when the consumer is closed while the topics are listed', async t => {
  const prefix = `regex-${randomUUID()}`
  await createTopicsWithPrefix(t, [`${prefix}-a`])

  const consumer = createConsumer(t)
  // The rejection is observed before close() resolves, so it must be awaited from the start
  const consuming = rejects(consumer.consume({ topics: [new RegExp(`^${prefix}-`)] }), { message: 'Client is closed.' })
  await consumer.close()

  await consuming
  strictEqual(consumer.topics.current.length, 0)
})

test('consume should reject topics which are neither names nor regular expressions in strict mode', async t => {
  const consumer = createConsumer(t, { strict: true })

  await rejects(
    // @ts-expect-error - Intentionally passing an invalid topic
    () => consumer.consume({ topics: [1] }),
    (error: Error) => {
      ok(error instanceof UserError)
      ok(error.message.includes('/options/topics/0'))
      return true
    }
  )
})

test('consume should not mutate the topics of the supplied options', async t => {
  const prefix = `regex-${randomUUID()}`
  await createTopicsWithPrefix(t, [`${prefix}-a`])

  const consumer = createConsumer(t)
  const pattern = new RegExp(`^${prefix}-`)
  const options = { topics: [pattern] }
  const stream = await consumer.consume(options)

  deepStrictEqual(options.topics, [pattern])

  await stream.close()
})

test('consume should add stream to internal streams set', async t => {
  const consumer = createConsumer(t)

  // Call consume
  const stream = await consumer.consume({ topics: [] })

  // Verify stream is in the internal streams set
  deepStrictEqual(consumer.streamsCount, 1)

  // Clean up
  await stream.close()

  // Verify stream is removed from set when closed
  deepStrictEqual(consumer.streamsCount, 0)
})

test('consume should handle errors from joinGroup', async t => {
  const consumer = createConsumer(t)

  mockMethod(consumer, 'joinGroup')

  // Attempt to consume
  try {
    await consumer.consume({ topics: ['test-topic'] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, mockedErrorMessage)
  }
})

for (const groupProtocol of ['classic', 'consumer'] as const) {
  // The consumer group protocol joins through ConsumerGroupHeartbeat
  const joinApi = groupProtocol === 'consumer' ? 'ConsumerGroupHeartbeat' : 'JoinGroup'

  test(
    `consume should untrack its topics when its join fails, so that the next consume joins again (${groupProtocol})`,
    groupProtocol === 'consumer' ? skipConsumerGroupProtocol : {},
    async t => {
      const consumer = createConsumer(t, { groupProtocol })
      const topic = await createTopic(t, true)

      // Join, then close the stream, as an application does before calling consume() again
      const first = await consumer.consume({ topics: [topic] })
      await first.close()

      // Every join fails until failing is reset
      let failing = true
      let joins = 0
      consumer[kOptions].retries = 0
      mockMethod(
        consumer,
        kGetApi,
        () => true,
        null,
        null,
        (original, ...args) => {
          const [name, callback] = args

          if (name === joinApi) {
            joins++

            if (failing) {
              callback(new ProtocolError('COORDINATOR_NOT_AVAILABLE'))
              return true
            }
          }

          original(...args)
          return true
        }
      )

      await rejects(consumer.consume({ topics: [topic] }))
      deepStrictEqual(consumer.topics.current, [])

      // With the classic protocol the failed join ends the membership. With the consumer group protocol the member
      // only failed to change its subscription with a heartbeat at its current epoch, so it keeps that epoch.
      strictEqual(consumer.isActive(), groupProtocol === 'consumer')

      // The next consume() must send its subscription to the coordinator rather than fetch without one
      failing = false
      const joinsBefore = joins
      const stream = await consumer.consume({ topics: [topic] })
      ok(joins > joinsBefore, `consume should send a ${joinApi} request`)
      strictEqual(consumer.isActive(), true)

      await stream.close()
    }
  )
}

test('consume should integrate with custom deserializers', async t => {
  // Define custom string deserializers
  const stringDeserializers = {
    key: (buffer?: Buffer) => buffer!.toString('utf8'),
    value: (buffer?: Buffer) => buffer!.toString('utf8'),
    headerKey: (buffer?: Buffer) => buffer!.toString('utf8'),
    headerValue: (buffer?: Buffer) => buffer!.toString('utf8')
  }

  // Create consumer with custom deserializers
  const consumer = createConsumer<string, string, string, string>(t, { deserializers: stringDeserializers })

  // Call consume with the same deserializers
  const stream = await consumer.consume({ topics: [] })

  // Verify stream is created with string types
  ok(stream instanceof MessagesStream, 'Should return a MessagesStream instance')

  // Clean up
  await stream.close()
})

test('consumer should properly consume messages with maxBytes limit', async t => {
  const topic = await createTopic(t, true)
  const producer = await createProducer(t)

  const publishMessages = 100
  const batchSize = 10

  const batch: MessageToProduce[] = []
  for (let i = 0; i < publishMessages; i++) {
    const message = JSON.stringify({ id: i })

    batch.push({
      key: Buffer.from('customer_id'),
      value: Buffer.from(message),
      topic
    })

    if (batch.length >= batchSize) {
      await producer.send({ messages: batch })
      batch.length = 0
    }
  }
  if (batch.length > 0) {
    await producer.send({ messages: batch })
  }

  const consumer = createConsumer(t, {})

  const stream = await consumer.consume({
    topics: [topic],
    autocommit: true,
    mode: 'earliest',
    maxWaitTime: 1000,
    maxBytes: 1024 // magic number that will make the stream receive messages in more "onData" calls
  })

  let receivedMessages = 0

  for await (const message of stream) {
    strictEqual(JSON.parse(message.value.toString()).id, receivedMessages)
    if (++receivedMessages === publishMessages) {
      break
    }
  }

  strictEqual(receivedMessages, publishMessages)
})

test('consumer should properly consume messages with maxBytesPerPartition limit', async t => {
  const topic = await createTopic(t, true)
  const producer = await createProducer(t)

  const publishMessages = 100
  const batchSize = 10

  const batch: MessageToProduce[] = []
  for (let i = 0; i < publishMessages; i++) {
    const message = JSON.stringify({ id: i })

    batch.push({
      key: Buffer.from('customer_id'),
      value: Buffer.from(message),
      topic
    })

    if (batch.length >= batchSize) {
      await producer.send({ messages: batch })
      batch.length = 0
    }
  }
  if (batch.length > 0) {
    await producer.send({ messages: batch })
  }

  const consumer = createConsumer(t, {})

  const stream = await consumer.consume({
    topics: [topic],
    autocommit: true,
    mode: 'earliest',
    maxWaitTime: 1000,
    maxBytesPerPartition: 1024 // magic number that will make the stream receive messages in more "onData" calls
  })

  let receivedMessages = 0

  for await (const message of stream) {
    strictEqual(JSON.parse(message.value.toString()).id, receivedMessages)
    if (++receivedMessages === publishMessages) {
      break
    }
  }

  strictEqual(receivedMessages, publishMessages)
})

test('fetch should return compressed raw records when decoding is disabled', async t => {
  const consumer = createConsumer(t)
  const producer = createProducer(t, { compression: 'gzip' })
  const topic = await createTopic(t, true)
  await producer.send({ messages: [{ topic, partition: 0, value: Buffer.from('raw-value') }] })

  const metadata = await consumer.metadata({ topics: [topic] })
  const topicInfo = metadata.topics.get(topic)!
  const options = {
    node: topicInfo.partitions[0].leader,
    maxWaitTime: 0,
    minBytes: 0,
    topics: [{
      topicId: topicInfo.id,
      partitions: [{
        partition: 0,
        currentLeaderEpoch: -1,
        fetchOffset: 0n,
        lastFetchedEpoch: -1,
        partitionMaxBytes: 1048576
      }]
    }]
  }
  const [response, decoded] = await Promise.all([
    consumer.fetch({ ...options, rawRecords: true }),
    consumer.fetch(options)
  ])

  const batch = response.responses[0].partitions[0].records![0]
  deepStrictEqual(batch.records, [])
  strictEqual(batch.recordsCount, 1)
  ok(Buffer.isBuffer(batch.rawRecords))
  strictEqual(batch.attributes & 0b111, 1)
  const record = readRecord(Reader.from(zlib.gunzipSync(batch.rawRecords)))
  strictEqual(record.value!.toString(), 'raw-value')
  const decodedBatch = decoded.responses[0].partitions[0].records![0]
  strictEqual(decodedBatch.records[0].value!.toString(), 'raw-value')
  strictEqual('rawRecords' in decodedBatch, false)
})

test('fetch should return data and support diagnostic channels', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true)

  const metadata = await consumer.metadata({ topics: [topic] })
  const topicInfo = metadata.topics.get(topic)!

  const options = {
    node: topicInfo.partitions[0].leader,
    // Empty-topic fetches must not long-poll, otherwise a loaded broker may return no topic responses.
    maxWaitTime: 0,
    minBytes: 0,
    topics: [
      {
        topicId: topicInfo.id,
        partitions: [
          {
            partition: 0,
            currentLeaderEpoch: 0,
            fetchOffset: 0n,
            lastFetchedEpoch: 0,
            partitionMaxBytes: 1048576
          }
        ]
      }
    ]
  }

  const verifyTracingChannel = createTracingChannelVerifier(consumerFetchesChannel, 'client', {
    start (context: ClientDiagnosticEvent) {
      deepStrictEqual(context, {
        client: consumer,
        operation: 'fetch',
        options,
        operationId: mockedOperationId
      })
    },
    asyncStart (context: ClientDiagnosticEvent) {
      deepStrictEqual((context.result as FetchResponse).responses[0].topicId, topicInfo.id)
    },
    error (context: ClientDiagnosticEvent) {
      ok(typeof context === 'undefined')
    }
  })

  try {
    const response = await consumer.fetch(options)
    const { throttleTimeMs, ...responseWithoutThrottleTime } = response

    ok(throttleTimeMs >= 0)
    responseWithoutThrottleTime.sessionId = 0
    deepStrictEqual(responseWithoutThrottleTime, {
      errorCode: 0,
      sessionId: 0,
      nodeEndpoints: [],
      responses: [
        {
          topicId: topicInfo.id,
          partitions: [
            {
              partitionIndex: 0,
              errorCode: 0,
              highWatermark: 0n,
              lastStableOffset: 0n,
              logStartOffset: 0n,
              divergingEpoch: { epoch: -1, endOffset: -1n },
              currentLeader: { leaderId: -1, leaderEpoch: -1 },
              snapshotId: { endOffset: -1n, epoch: -1 },
              abortedTransactions: [],
              preferredReadReplica: -1,
              records: []
            }
          ]
        }
      ]
    })

    verifyTracingChannel()
  } finally {
    verifyTracingChannel.unsubscribe()
  }
})

test('fetch should support both promise and callback API', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true)

  const metadata = await consumer.metadata({ topics: [topic] })
  const topicInfo = metadata.topics.get(topic)!

  await new Promise<void>((resolve, reject) => {
    const consumer = createConsumer(t, { requestTimeout: 100000 })

    // First test callback API
    consumer.fetch(
      {
        node: topicInfo.partitions[0].leader,
        maxWaitTime: 1000,
        topics: [
          {
            topicId: topicInfo.id,
            partitions: [
              {
                partition: 0,
                currentLeaderEpoch: 0,
                fetchOffset: 0n,
                lastFetchedEpoch: 0,
                partitionMaxBytes: 1048576
              }
            ]
          }
        ]
      },
      (err, result) => {
        if (err) {
          reject(err)
          return
        }

        strictEqual(result!.errorCode, 0)
        strictEqual(Array.isArray(result!.responses), true)

        // Now test Promise API
        consumer
          .fetch({
            node: topicInfo.partitions[0].leader,
            topics: [
              {
                topicId: topicInfo.id,
                partitions: [
                  {
                    partition: 0,
                    currentLeaderEpoch: 0,
                    fetchOffset: 0n,
                    lastFetchedEpoch: 0,
                    partitionMaxBytes: 1048576
                  }
                ]
              }
            ]
          })
          .then(promiseResult => {
            strictEqual(promiseResult.errorCode, 0)
            strictEqual(Array.isArray(promiseResult.responses), true)
            resolve()
          })
          .catch(reject)
      }
    )
  })
})

test('fetch should send clientRack as the fetch rack id', async t => {
  const clientRack = 'rack-1'
  const topicId = '00000000-0000-0000-0000-000000000001'
  const consumer = createConsumer(t, { clientRack })
  const pool = consumer[kCreateConnectionPool]()
  const connection = { instanceId: 1, send () {} }
  let requestRackId = ''

  t.after(() => pool.close())

  mockMetadata(consumer, 1, null, {
    brokers: new Map([[0, { nodeId: 0, ...broker }]]),
    topics: new Map()
  })
  mockConnectionPoolGet(pool, 1, null, connection)
  mockMethod(consumer, kGetApi, 1, null, fetchV17.api)
  mockAPI(pool, fetchV17.api.key, null, null, (
    _original,
    _apiKey,
    _apiVersion,
    payload,
    _responseParser,
    _requestTags,
    _responseTags,
    callback
  ) => {
    const reader = Reader.from(payload())

    reader.readInt32()
    reader.readInt32()
    reader.readInt32()
    reader.readInt8()
    reader.readInt32()
    reader.readInt32()
    reader.readArray(r => {
      r.readUUID()
      r.readArray(r => {
        r.readInt32()
        r.readInt32()
        r.readInt64()
        r.readInt32()
        r.readInt64()
        r.readInt32()
      })
    })
    reader.readArray(r => {
      r.readUUID()
      r.readArray(r => r.readInt32(), true, false)
    })
    requestRackId = reader.readString()

    callback(null, {
      throttleTimeMs: 0,
      errorCode: 0,
      sessionId: 0,
      nodeEndpoints: [],
      responses: []
    })

    return false
  })

  await consumer.fetch({
    connectionPool: pool,
    node: 0,
    topics: [
      {
        topicId,
        partitions: [
          {
            partition: 0,
            currentLeaderEpoch: 0,
            fetchOffset: 0n,
            lastFetchedEpoch: 0,
            partitionMaxBytes: 1048576
          }
        ]
      }
    ]
  })

  strictEqual(requestRackId, clientRack)
})

test('fetch should send incremental fetch requests and forget partitions no longer requested', async t => {
  const topicId = '00000000-0000-0000-0000-000000000001'
  const otherTopicId = '00000000-0000-0000-0000-000000000002'
  const consumer = createConsumer(t)
  const pool = consumer[kCreateConnectionPool]()
  const connection = { instanceId: 1, send () {} }
  const fetchRequests: {
    sessionId: number
    sessionEpoch: number
    topics: { topicId: string; partitions: string[] }[]
    forgottenTopicsData: { topic: string; partitions: number[] }[]
  }[] = []

  t.after(() => pool.close())

  mockMetadata(
    consumer,
    () => true,
    null,
    null,
    (_original, _options, callback: CallbackWithPromise<unknown>) => {
      callback(null, {
        brokers: new Map([[0, { nodeId: 0, ...broker }]]),
        topics: new Map()
      })

      return true
    }
  )
  mockConnectionPoolGet(
    pool,
    () => true,
    null,
    null,
    (_original, _broker, callback: CallbackWithPromise<unknown>) => {
      callback(null, connection)
      return true
    }
  )
  mockMethod(
    consumer,
    kGetApi,
    () => true,
    null,
    null,
    (_original, _name, callback: CallbackWithPromise<unknown>) => {
      const api = (
        _connection: unknown,
        _maxWaitMs: number,
        _minBytes: number,
        _maxBytes: number,
        _isolationLevel: number,
        sessionId: number,
        sessionEpoch: number,
        topics: { topicId: string; partitions: { partition: number; fetchOffset: bigint }[] }[],
        forgottenTopicsData: { topic: string; partitions: number[] }[],
        _rackId: string,
        callback: CallbackWithPromise<FetchResponse>
      ) => {
        fetchRequests.push({
          sessionId,
          sessionEpoch,
          topics: topics.map(topic => {
            return {
              topicId: topic.topicId,
              partitions: topic.partitions.map(partition => `${partition.partition}@${partition.fetchOffset}`)
            }
          }),
          forgottenTopicsData
        })
        callback(null, { throttleTimeMs: 0, errorCode: 0, sessionId: 123, nodeEndpoints: [], responses: [] })
      }

      callback(null, api)
      return true
    }
  )

  function fetchOptions (topics: [string, number[], bigint][]) {
    return {
      connectionPool: pool,
      node: 0,
      topics: topics.map(([topicId, partitions, fetchOffset]) => {
        return {
          topicId,
          partitions: partitions.map(partition => {
            return {
              partition,
              currentLeaderEpoch: 0,
              fetchOffset,
              lastFetchedEpoch: 0,
              partitionMaxBytes: 1048576
            }
          })
        }
      })
    }
  }

  // Full fetch establishing the session
  await consumer.fetch(
    fetchOptions([
      [topicId, [0, 1], 0n],
      [otherTopicId, [0], 0n]
    ])
  )
  // Same state for partition 0, the others are dropped: only forgotten data is sent
  await consumer.fetch(fetchOptions([[topicId, [0], 0n]]))
  // The offset of partition 0 advanced: only that partition is sent
  await consumer.fetch(fetchOptions([[topicId, [0], 5n]]))
  // Nothing changed: the request is empty and just polls the session
  await consumer.fetch(fetchOptions([[topicId, [0], 5n]]))

  deepStrictEqual(fetchRequests, [
    {
      sessionId: 0,
      sessionEpoch: 0,
      topics: [
        { topicId, partitions: ['0@0', '1@0'] },
        { topicId: otherTopicId, partitions: ['0@0'] }
      ],
      forgottenTopicsData: []
    },
    {
      sessionId: 123,
      sessionEpoch: 1,
      topics: [],
      forgottenTopicsData: [
        { topic: topicId, partitions: [1] },
        { topic: otherTopicId, partitions: [0] }
      ]
    },
    {
      sessionId: 123,
      sessionEpoch: 2,
      topics: [{ topicId, partitions: ['0@5'] }],
      forgottenTopicsData: []
    },
    {
      sessionId: 123,
      sessionEpoch: 3,
      topics: [],
      forgottenTopicsData: []
    }
  ])
})

test('fetch should not share incremental fetch sessions across connection pools', async t => {
  const topicId = '00000000-0000-0000-0000-000000000001'
  const consumer = createConsumer(t)
  const pool = consumer[kCreateConnectionPool]()
  const otherPool = consumer[kCreateConnectionPool]()
  const connection = { instanceId: 1, send () {} }
  const fetchRequests: { sessionId: number; sessionEpoch: number; partitions: number }[] = []

  t.after(() => pool.close())
  t.after(() => otherPool.close())

  mockMetadata(
    consumer,
    () => true,
    null,
    null,
    (_original, _options, callback: CallbackWithPromise<unknown>) => {
      callback(null, {
        brokers: new Map([[0, { nodeId: 0, ...broker }]]),
        topics: new Map()
      })

      return true
    }
  )

  for (const target of [pool, otherPool]) {
    mockConnectionPoolGet(
      target,
      () => true,
      null,
      null,
      (_original, _broker, callback: CallbackWithPromise<unknown>) => {
        callback(null, connection)
        return true
      }
    )
  }

  mockMethod(
    consumer,
    kGetApi,
    () => true,
    null,
    null,
    (_original, _name, callback: CallbackWithPromise<unknown>) => {
      const api = (
        _connection: unknown,
        _maxWaitMs: number,
        _minBytes: number,
        _maxBytes: number,
        _isolationLevel: number,
        sessionId: number,
        sessionEpoch: number,
        topics: { partitions: unknown[] }[],
        _forgottenTopicsData: unknown[],
        _rackId: string,
        callback: CallbackWithPromise<FetchResponse>
      ) => {
        fetchRequests.push({ sessionId, sessionEpoch, partitions: topics.reduce((c, t) => c + t.partitions.length, 0) })
        callback(null, { throttleTimeMs: 0, errorCode: 0, sessionId: 123, nodeEndpoints: [], responses: [] })
      }

      callback(null, api)
      return true
    }
  )

  function fetchOptions (connectionPool: typeof pool) {
    return {
      connectionPool,
      node: 0,
      topics: [
        {
          topicId,
          partitions: [
            {
              partition: 0,
              currentLeaderEpoch: 0,
              fetchOffset: 0n,
              lastFetchedEpoch: 0,
              partitionMaxBytes: 1048576
            }
          ]
        }
      ]
    }
  }

  await consumer.fetch(fetchOptions(pool))
  // A different pool must not reuse the session: full fetch with all partitions
  await consumer.fetch(fetchOptions(otherPool))

  deepStrictEqual(fetchRequests, [
    { sessionId: 0, sessionEpoch: 0, partitions: 1 },
    { sessionId: 0, sessionEpoch: 0, partitions: 1 }
  ])
})

test('fetch should retry with a full fetch when the broker evicts the session', async t => {
  const topicId = '00000000-0000-0000-0000-000000000001'
  const consumer = createConsumer(t, { retryDelay: 0 })
  const pool = consumer[kCreateConnectionPool]()
  const connection = { instanceId: 1, send () {} }
  const fetchRequests: { sessionId: number; sessionEpoch: number; partitions: number }[] = []

  t.after(() => pool.close())

  mockMetadata(
    consumer,
    () => true,
    null,
    null,
    (_original, _options, callback: CallbackWithPromise<unknown>) => {
      callback(null, {
        brokers: new Map([[0, { nodeId: 0, ...broker }]]),
        topics: new Map()
      })

      return true
    }
  )
  mockConnectionPoolGet(
    pool,
    () => true,
    null,
    null,
    (_original, _broker, callback: CallbackWithPromise<unknown>) => {
      callback(null, connection)
      return true
    }
  )
  mockMethod(
    consumer,
    kGetApi,
    () => true,
    null,
    null,
    (_original, _name, callback: CallbackWithPromise<unknown>) => {
      const api = (
        _connection: unknown,
        _maxWaitMs: number,
        _minBytes: number,
        _maxBytes: number,
        _isolationLevel: number,
        sessionId: number,
        sessionEpoch: number,
        topics: { partitions: unknown[] }[],
        _forgottenTopicsData: unknown[],
        _rackId: string,
        callback: CallbackWithPromise<FetchResponse>
      ) => {
        fetchRequests.push({ sessionId, sessionEpoch, partitions: topics.reduce((c, t) => c + t.partitions.length, 0) })

        // The broker evicted the session: fail the second request (the first incremental one)
        if (fetchRequests.length === 2) {
          const response = { throttleTimeMs: 0, errorCode: 70, sessionId: 0, nodeEndpoints: [], responses: [] }
          callback(new ResponseError(1, 17, { '': [70, null] }, response), undefined)
          return
        }

        callback(null, { throttleTimeMs: 0, errorCode: 0, sessionId: 123, nodeEndpoints: [], responses: [] })
      }

      callback(null, api)
      return true
    }
  )

  function fetchOptions () {
    return {
      connectionPool: pool,
      node: 0,
      topics: [
        {
          topicId,
          partitions: [
            {
              partition: 0,
              currentLeaderEpoch: 0,
              fetchOffset: 0n,
              lastFetchedEpoch: 0,
              partitionMaxBytes: 1048576
            }
          ]
        }
      ]
    }
  }

  await consumer.fetch(fetchOptions())
  // The eviction error is retried transparently with a new full fetch
  await consumer.fetch(fetchOptions())

  deepStrictEqual(fetchRequests, [
    { sessionId: 0, sessionEpoch: 0, partitions: 1 },
    { sessionId: 123, sessionEpoch: 1, partitions: 0 },
    { sessionId: 0, sessionEpoch: 0, partitions: 1 }
  ])
})

test('fetch should refresh metadata and reset leader epoch when leadership moves (NOT_LEADER_OR_FOLLOWER)', async t => {
  const topicId = '00000000-0000-0000-0000-000000000001'
  const consumer = createConsumer(t, { retryDelay: 0 })
  const pool = consumer[kCreateConnectionPool]()
  const connection = { instanceId: 1, send () {} }
  const fetchAttempts: { currentLeaderEpoch: number; lastFetchedEpoch: number }[] = []
  let metadataCalls = 0
  let metadataCleared = false

  t.after(() => pool.close())

  t.mock.method(consumer, 'clearMetadata', () => {
    metadataCleared = true
  })

  mockMetadata(
    consumer,
    () => true,
    null,
    null,
    (_original, _options, callback: CallbackWithPromise<unknown>) => {
      metadataCalls++
      callback(null, {
        brokers: new Map([[0, { nodeId: 0, ...broker }]]),
        topics: new Map()
      })

      return true
    }
  )
  mockConnectionPoolGet(
    pool,
    () => true,
    null,
    null,
    (_original, _broker, callback: CallbackWithPromise<unknown>) => {
      callback(null, connection)
      return true
    }
  )
  mockMethod(
    consumer,
    kGetApi,
    () => true,
    null,
    null,
    (_original, _name, callback: CallbackWithPromise<unknown>) => {
      const api = (
        _connection: unknown,
        _maxWaitMs: number,
        _minBytes: number,
        _maxBytes: number,
        _isolationLevel: number,
        _sessionId: number,
        _sessionEpoch: number,
        topics: { partitions: { currentLeaderEpoch: number; lastFetchedEpoch: number }[] }[],
        _forgottenTopicsData: unknown[],
        _rackId: string,
        callback: CallbackWithPromise<FetchResponse>
      ) => {
        const partition = topics[0].partitions[0]
        fetchAttempts.push({
          currentLeaderEpoch: partition.currentLeaderEpoch,
          lastFetchedEpoch: partition.lastFetchedEpoch
        })

        // First attempt hits the (now stale) cached leader: the broker rejects it because
        // leadership moved to a different node.
        if (fetchAttempts.length === 1) {
          const response = { throttleTimeMs: 0, errorCode: 0, sessionId: 0, nodeEndpoints: [], responses: [] }
          callback(new ResponseError(1, 17, { '': [6, null] }, response), undefined)
          return
        }

        callback(null, { throttleTimeMs: 0, errorCode: 0, sessionId: 0, nodeEndpoints: [], responses: [] })
      }

      callback(null, api)
      return true
    }
  )

  await consumer.fetch({
    connectionPool: pool,
    node: 0,
    topics: [
      {
        topicId,
        partitions: [
          {
            partition: 0,
            currentLeaderEpoch: 5,
            fetchOffset: 0n,
            lastFetchedEpoch: 3,
            partitionMaxBytes: 1048576
          }
        ]
      }
    ]
  })

  // The retry must have cleared cached metadata (forcing a fresh lookup of the new leader)
  // and reset the leader-epoch fence, instead of blindly repeating the same failing request.
  strictEqual(metadataCleared, true)
  ok(metadataCalls >= 2)
  deepStrictEqual(fetchAttempts, [
    { currentLeaderEpoch: 5, lastFetchedEpoch: 3 },
    { currentLeaderEpoch: -1, lastFetchedEpoch: -1 }
  ])
})

// Fails the first Fetch request as a broker does when the leader moved, naming currentLeader for its partitions
function failFirstFetchWithLeader (
  consumer: Consumer<any, any, any, any>,
  errorCode: number,
  currentLeader: { leaderId: number; leaderEpoch: number } | undefined,
  nodeEndpoints: { nodeId: number; host: string; port: number; rack: string | null }[] = []
): void {
  let failed = false

  mockMethod(
    consumer,
    kGetApi,
    () => true,
    null,
    undefined,
    (original, name: string, callback: CallbackWithPromise<any>) => {
      if (name !== 'Fetch' || failed) {
        original(name, callback)
        return true
      }

      original(name, (error: Error | null, api: any) => {
        const fetch = (...args: any[]) => {
          if (failed) {
            api(...args)
            return
          }

          failed = true
          const topics = args[7] as { topicId: string; partitions: { partition: number }[] }[]
          const errors: Record<string, [number, null]> = {}
          const response = {
            throttleTimeMs: 0,
            errorCode: 0,
            sessionId: 0,
            nodeEndpoints,
            responses: topics.map(({ topicId, partitions }, i) => ({
              topicId,
              partitions: partitions.map(({ partition }, j) => {
                errors[`/responses/${i}/partitions/${j}`] = [errorCode, null]

                return {
                  partitionIndex: partition,
                  errorCode,
                  highWatermark: -1n,
                  lastStableOffset: -1n,
                  logStartOffset: -1n,
                  currentLeader,
                  abortedTransactions: null,
                  preferredReadReplica: -1,
                  records: null
                }
              })
            }))
          }

          args.at(-1)(new ResponseError(1, api.version, errors, response), undefined)
        }

        fetch.version = api?.version
        callback(error, fetch)
      })

      return true
    }
  )
}

// The leader is moved to a new node id, whose endpoint is the address of the real leader
const movedLeaderId = 1000

test('fetch should regroup at once when the broker names the new leader (KIP-951, NOT_LEADER_OR_FOLLOWER)', async t => {
  const topic = await createTopic(t, true)
  // Without the leader of the response, the request is retried after 60 seconds
  const consumer = createConsumer(t, { retryDelay: 60_000 })
  consumer.topics.track(topic)

  const metadata = await consumer.metadata({ topics: [topic] })
  const { id: topicId, partitions } = metadata.topics.get(topic)!
  const { leader, leaderEpoch } = partitions[0]
  const { host, port } = metadata.brokers.get(leader)!
  let refreshes = 0

  consumer.on('client:metadata', () => {
    refreshes++
  })

  failFirstFetchWithLeader(consumer, 6, { leaderId: movedLeaderId, leaderEpoch: leaderEpoch + 1 }, [
    { nodeId: movedLeaderId, host, port, rack: null }
  ])

  const partition = {
    partition: 0,
    currentLeaderEpoch: leaderEpoch,
    fetchOffset: 0n,
    lastFetchedEpoch: leaderEpoch,
    partitionMaxBytes: 1048576
  }

  const started = Date.now()
  const response = await consumer.fetch({ node: leader, topics: [{ topicId, partitions: [partition] }] })

  ok(Date.now() - started < 10_000)
  deepStrictEqual(response.responses, [])
  strictEqual(refreshes, 0)
  deepStrictEqual(consumer.currentMetadata!.brokers.get(movedLeaderId), { host, port, rack: null })
  strictEqual(consumer.currentMetadata!.topics.get(topic)!.partitions[0].leader, movedLeaderId)
  strictEqual(consumer.currentMetadata!.topics.get(topic)!.partitions[0].leaderEpoch, leaderEpoch + 1)
  deepStrictEqual([partition.currentLeaderEpoch, partition.lastFetchedEpoch], [-1, -1])
})

test('fetch should fetch again at once when the broker names a newer epoch of its own (KIP-951, FENCED_LEADER_EPOCH)', async t => {
  const topic = await createTopic(t, true)
  // Without the leader of the response, the request is retried after 60 seconds
  const consumer = createConsumer(t, { retryDelay: 60_000 })
  consumer.topics.track(topic)

  const metadata = await consumer.metadata({ topics: [topic] })
  const { id: topicId, partitions } = metadata.topics.get(topic)!
  const { leader, leaderEpoch } = partitions[0]
  let refreshes = 0

  consumer.on('client:metadata', () => {
    refreshes++
  })

  failFirstFetchWithLeader(consumer, 74, { leaderId: leader, leaderEpoch: leaderEpoch + 1 })

  const partition = {
    partition: 0,
    currentLeaderEpoch: leaderEpoch,
    fetchOffset: 0n,
    lastFetchedEpoch: leaderEpoch,
    partitionMaxBytes: 1048576
  }

  const started = Date.now()
  const response = await consumer.fetch({ node: leader, topics: [{ topicId, partitions: [partition] }] })

  ok(Date.now() - started < 10_000)
  deepStrictEqual(response.responses, [])
  strictEqual(refreshes, 0)
  strictEqual(consumer.currentMetadata!.topics.get(topic)!.partitions[0].leader, leader)
  strictEqual(consumer.currentMetadata!.topics.get(topic)!.partitions[0].leaderEpoch, leaderEpoch + 1)
  deepStrictEqual([partition.currentLeaderEpoch, partition.lastFetchedEpoch], [-1, -1])
})

for (const [description, getCurrentLeader] of [
  ['names no leader', () => undefined],
  ['does not know the leader', () => ({ leaderId: -1, leaderEpoch: -1 })],
  ['names itself', (leader: number, leaderEpoch: number) => ({ leaderId: leader, leaderEpoch: leaderEpoch + 1 })]
] as const) {
  test(`fetch should refresh the metadata when the broker ${description}`, async t => {
    const topic = await createTopic(t, true)
    const producer = createProducer(t)
    // The partition is readable before the fetch, so that the retry does not fail too
    await producer.send({ messages: [{ topic, key: Buffer.from('key'), value: Buffer.from('value') }] })

    const consumer = createConsumer(t, { retryDelay: 100 })
    consumer.topics.track(topic)

    const metadata = await consumer.metadata({ topics: [topic] })
    const { id: topicId, partitions } = metadata.topics.get(topic)!
    const { leader, leaderEpoch } = partitions[0]
    const clearMetadata = t.mock.method(consumer, 'clearMetadata')

    failFirstFetchWithLeader(consumer, 6, getCurrentLeader(leader, leaderEpoch))

    await consumer.fetch({
      node: leader,
      topics: [
        {
          topicId,
          partitions: [
            {
              partition: 0,
              currentLeaderEpoch: leaderEpoch,
              fetchOffset: 0n,
              lastFetchedEpoch: leaderEpoch,
              partitionMaxBytes: 1048576
            }
          ]
        }
      ]
    })

    ok(clearMetadata.mock.callCount() >= 1)
    strictEqual(consumer.currentMetadata!.topics.get(topic)!.partitions[0].leaderEpoch, leaderEpoch)
  })
}

test('consume should not wait for the retry delay when the broker names the new leader (KIP-951)', async t => {
  const topic = await createTopic(t, true)
  const producer = createProducer(t)

  await producer.send({
    messages: [0, 1, 2].map(i => ({ topic, key: Buffer.from(`key-${i}`), value: Buffer.from(`value-${i}`) }))
  })

  // Only the fetch retry is slow, so that it shows
  const consumer = createConsumer(t, {
    retryDelay: (_client: unknown, operationId: string) => (operationId === 'fetch' ? 60_000 : 100)
  })
  const metadata = await consumer.metadata({ topics: [topic] })
  const { leader, leaderEpoch } = metadata.topics.get(topic)!.partitions[0]
  const { host, port } = metadata.brokers.get(leader)!

  failFirstFetchWithLeader(consumer, 6, { leaderId: movedLeaderId, leaderEpoch: leaderEpoch + 1 }, [
    { nodeId: movedLeaderId, host, port, rack: null }
  ])

  const started = Date.now()
  // The simulated leader epoch is only valid for the fetch, not for a real offset commit.
  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    maxWaitTime: 500,
    autocommit: false
  })
  const keys: string[] = []
  const { promise, resolve } = Promise.withResolvers<void>()

  stream.on('data', message => {
    keys.push(message.key.toString())

    if (keys.length === 3) {
      resolve()
    }
  })

  await promise
  await stream.close()

  ok(Date.now() - started < 30_000)
  deepStrictEqual(keys, ['key-0', 'key-1', 'key-2'])
})

async function fetchAcrossLeadershipChange (
  t: TestContext,
  leadersBefore: number[],
  leadersAfter: number[],
  replaceTopic = false
): Promise<{ sentTo: number[]; response: FetchResponse }> {
  const topic = 'test-topic'
  const topicId = '00000000-0000-0000-0000-000000000001'
  const consumer = createConsumer(t, { retryDelay: 0 })
  const pool = consumer[kCreateConnectionPool]()
  const sentTo: number[] = []
  let metadataCalls = 0
  let connectedTo = -1

  t.after(() => pool.close())

  const createMetadata = (leaders: number[]): ClusterMetadata => ({
    id: 'cluster',
    controllerId: 0,
    brokers: new Map([0, 1, 2].map(nodeId => [nodeId, { nodeId, ...broker, rack: null }])),
    topics: new Map([
      [
        topic,
        {
          id: topicId,
          partitions: leaders.map(leader => ({
            leader,
            leaderEpoch: 1,
            replicas: [0, 1, 2],
            isr: [0, 1, 2],
            offlineReplicas: []
          })),
          partitionsCount: leaders.length,
          lastUpdate: Date.now()
        }
      ]
    ]),
    lastUpdate: Date.now()
  })

  mockMetadata(
    consumer,
    () => true,
    null,
    null,
    (_original, _options, callback: CallbackWithPromise<unknown>) => {
      const metadata = createMetadata(metadataCalls++ === 0 ? leadersBefore : leadersAfter)
      if (replaceTopic && metadataCalls > 1) {
        metadata.topics.get(topic)!.id = randomUUID()
      }
      callback(null, metadata)
      return true
    }
  )
  mockConnectionPoolGet(
    pool,
    () => true,
    null,
    null,
    (_original, target: { nodeId: number }, callback: CallbackWithPromise<unknown>) => {
      connectedTo = target.nodeId
      callback(null, { instanceId: 1, send () {} })
      return true
    }
  )
  mockMethod(
    consumer,
    kGetApi,
    () => true,
    null,
    null,
    (_original, _name, callback: CallbackWithPromise<unknown>) => {
      const api = (...args: unknown[]) => {
        const done = args.at(-1) as CallbackWithPromise<FetchResponse>
        const response = { throttleTimeMs: 0, errorCode: 0, sessionId: 0, nodeEndpoints: [], responses: [] }
        sentTo.push(connectedTo)

        // The first request reaches the old leader, which has just lost the leadership
        if (sentTo.length === 1) {
          done(new ResponseError(1, 17, { '': [6, null] }, response), undefined)
          return
        }

        done(null, { ...response, sessionId: 42 })
      }

      callback(null, api)
      return true
    }
  )

  const response = await consumer.fetch({
    connectionPool: pool,
    node: 0,
    topics: [
      {
        topicId,
        partitions: leadersBefore.map((_, partition) => ({
          partition,
          currentLeaderEpoch: 1,
          fetchOffset: 0n,
          lastFetchedEpoch: 1,
          partitionMaxBytes: 1048576
        }))
      }
    ]
  })

  return { sentTo, response }
}

test('fetch should regroup when the topic UUID changes before a retry', async t => {
  const { sentTo, response } = await fetchAcrossLeadershipChange(t, [0], [0], true)

  deepStrictEqual(sentTo, [0])
  deepStrictEqual(response.responses, [])
})

test('fetch should regroup when the topic ID still resolves but its partitions disappeared', async t => {
  const { sentTo, response } = await fetchAcrossLeadershipChange(t, [0], [])

  deepStrictEqual(sentTo, [0])
  deepStrictEqual(response.responses, [])
})

test('fetch should not retry against the new leader when the request partitions move to another node', async t => {
  // Retrying against node 1 would reuse the fetch session of the caller's own requests to node 1
  const { sentTo, response } = await fetchAcrossLeadershipChange(t, [0], [1])

  deepStrictEqual(sentTo, [0])
  deepStrictEqual(response, { throttleTimeMs: 0, errorCode: 0, sessionId: 0, responses: [], nodeEndpoints: [] })
})

test('fetch should not retry against the requested node when the request partitions get different leaders', async t => {
  // Node 0 leads none of the partitions anymore, so every retry against it would fail with NOT_LEADER_OR_FOLLOWER
  const { sentTo, response } = await fetchAcrossLeadershipChange(t, [0, 0], [1, 2])

  deepStrictEqual(sentTo, [0])
  deepStrictEqual(response, { throttleTimeMs: 0, errorCode: 0, sessionId: 0, responses: [], nodeEndpoints: [] })
})

test('fetch should keep retrying against the requested node while it still leads the request partitions', async t => {
  const { sentTo, response } = await fetchAcrossLeadershipChange(t, [0, 0], [0, 0])

  deepStrictEqual(sentTo, [0, 0])
  strictEqual(response.sessionId, 42)
})

test('fetch should keep retrying against the preferred read replica the request was sent to', async t => {
  const topic = 'test-topic'
  const topicId = '00000000-0000-0000-0000-000000000001'
  const consumer = createConsumer(t, { retryDelay: 0 })
  const metadata = createPreferredReplicaMetadata(topic, topicId)
  const pool = consumer[kCreateConnectionPool]()
  const sentTo: number[] = []
  let apiCalls = 0
  let connectedTo = -1

  t.after(() => pool.close())

  // Node 0 leads the partition and points the consumer to its replica on node 1
  await seedPreferredReadReplicas(t, consumer, metadata, {
    throttleTimeMs: 0,
    errorCode: 0,
    sessionId: 0,
    nodeEndpoints: [],
    responses: [
      {
        topicId,
        partitions: [
          {
            partitionIndex: 0,
            errorCode: 0,
            highWatermark: 0n,
            lastStableOffset: 0n,
            logStartOffset: 0n,
            divergingEpoch: { epoch: -1, endOffset: -1n },
            currentLeader: { leaderId: -1, leaderEpoch: -1 },
            snapshotId: { endOffset: -1n, epoch: -1 },
            abortedTransactions: [],
            preferredReadReplica: 1,
            records: []
          }
        ]
      }
    ]
  })

  mockMetadata(
    consumer,
    () => true,
    null,
    null,
    (_original, _options, callback: CallbackWithPromise<unknown>) => {
      callback(null, metadata)
      return true
    }
  )
  mockConnectionPoolGet(
    pool,
    () => true,
    null,
    null,
    (_original, target: { nodeId: number }, callback: CallbackWithPromise<unknown>) => {
      connectedTo = target.nodeId
      callback(null, { instanceId: 1, send () {} })
      return true
    }
  )
  mockMethod(
    consumer,
    kGetApi,
    () => true,
    null,
    null,
    (_original, _name, callback: CallbackWithPromise<unknown>) => {
      // The first attempt fails before reaching the broker, so the preferred read replica stays cached
      if (apiCalls++ === 0) {
        callback(new Error('Temporary failure'))
        return true
      }

      callback(null, (...args: unknown[]) => {
        sentTo.push(connectedTo)
        ;(args.at(-1) as CallbackWithPromise<FetchResponse>)(null, {
          throttleTimeMs: 0,
          errorCode: 0,
          sessionId: 42,
          nodeEndpoints: [],
          responses: []
        })
      })
      return true
    }
  )

  const response = await consumer.fetch({
    connectionPool: pool,
    node: 1,
    topics: [
      {
        topicId,
        partitions: [
          { partition: 0, currentLeaderEpoch: 0, fetchOffset: 0n, lastFetchedEpoch: 0, partitionMaxBytes: 1048576 }
        ]
      }
    ]
  })

  deepStrictEqual(sentTo, [1])
  strictEqual(response.sessionId, 42)
})

test('fetch should start a new session with no forgotten partitions when the broker drops the session', async t => {
  const topicId = '00000000-0000-0000-0000-000000000001'
  const consumer = createConsumer(t)
  const pool = consumer[kCreateConnectionPool]()
  const connection = { instanceId: 1, send () {} }
  const fetchRequests: {
    sessionId: number
    sessionEpoch: number
    forgottenTopicsData: { topic: string; partitions: number[] }[]
  }[] = []

  t.after(() => pool.close())

  mockMetadata(
    consumer,
    () => true,
    null,
    null,
    (_original, _options, callback: CallbackWithPromise<unknown>) => {
      callback(null, {
        brokers: new Map([[0, { nodeId: 0, ...broker }]]),
        topics: new Map()
      })

      return true
    }
  )
  mockConnectionPoolGet(
    pool,
    () => true,
    null,
    null,
    (_original, _broker, callback: CallbackWithPromise<unknown>) => {
      callback(null, connection)
      return true
    }
  )
  mockMethod(
    consumer,
    kGetApi,
    () => true,
    null,
    null,
    (_original, _name, callback: CallbackWithPromise<unknown>) => {
      const api = (
        _connection: unknown,
        _maxWaitMs: number,
        _minBytes: number,
        _maxBytes: number,
        _isolationLevel: number,
        sessionId: number,
        sessionEpoch: number,
        _topics: unknown,
        forgottenTopicsData: { topic: string; partitions: number[] }[],
        _rackId: string,
        callback: CallbackWithPromise<FetchResponse>
      ) => {
        fetchRequests.push({ sessionId, sessionEpoch, forgottenTopicsData })
        // The broker never establishes a session
        callback(null, { throttleTimeMs: 0, errorCode: 0, sessionId: 0, nodeEndpoints: [], responses: [] })
      }

      callback(null, api)
      return true
    }
  )

  function fetchOptions (partitions: number[]) {
    return {
      connectionPool: pool,
      node: 0,
      topics: [
        {
          topicId,
          partitions: partitions.map(partition => {
            return {
              partition,
              currentLeaderEpoch: 0,
              fetchOffset: 0n,
              lastFetchedEpoch: 0,
              partitionMaxBytes: 1048576
            }
          })
        }
      ]
    }
  }

  await consumer.fetch(fetchOptions([0, 1]))
  await consumer.fetch(fetchOptions([0]))

  deepStrictEqual(fetchRequests, [
    { sessionId: 0, sessionEpoch: 0, forgottenTopicsData: [] },
    { sessionId: 0, sessionEpoch: 0, forgottenTopicsData: [] }
  ])
})

test('fetch should route direct requests to cached preferred read replicas', async t => {
  const topic = 'test-topic'
  const topicId = '00000000-0000-0000-0000-000000000001'
  const consumer = createConsumer(t)
  const pool = consumer[kCreateConnectionPool]()
  const connection = {
    instanceId: 1,
    send (
      _apiKey: number,
      _apiVersion: number,
      _payload: unknown,
      _parser: unknown,
      _requestTags: unknown,
      _responseTags: unknown,
      callback: CallbackWithPromise<FetchResponse>
    ) {
      callback(null, {
        throttleTimeMs: 0,
        errorCode: 0,
        sessionId: 0,
        nodeEndpoints: [],
        responses: []
      })
    }
  }
  const metadata = createPreferredReplicaMetadata(topic, topicId)
  let fetchedNode: number | undefined

  t.after(() => pool.close())

  await seedPreferredReadReplicas(t, consumer, metadata, {
    throttleTimeMs: 0,
    errorCode: 0,
    sessionId: 0,
    nodeEndpoints: [],
    responses: [
      {
        topicId,
        partitions: [
          {
            partitionIndex: 0,
            errorCode: 0,
            highWatermark: 0n,
            lastStableOffset: 0n,
            logStartOffset: 0n,
            divergingEpoch: { epoch: -1, endOffset: -1n },
            currentLeader: { leaderId: -1, leaderEpoch: -1 },
            snapshotId: { endOffset: -1n, epoch: -1 },
            abortedTransactions: [],
            preferredReadReplica: 1,
            records: []
          }
        ]
      }
    ]
  })

  mockMetadata(consumer, 1, null, metadata)
  mockMethod(consumer, kGetApi, 1, null, fetchV17.api)
  pool.get = ((broker, callback) => {
    fetchedNode = (broker as { nodeId?: number }).nodeId
    callback(null, connection as any)
  }) as typeof pool.get

  await consumer.fetch({
    connectionPool: pool,
    node: 0,
    topics: [
      {
        topicId,
        partitions: [
          {
            partition: 0,
            currentLeaderEpoch: 0,
            fetchOffset: 0n,
            lastFetchedEpoch: 0,
            partitionMaxBytes: 1048576
          }
        ]
      }
    ]
  })

  strictEqual(fetchedNode, 1)
})

test('fetch should clear preferred read replicas for all partitions in a failed request', async t => {
  const topic = 'test-topic'
  const topicId = '00000000-0000-0000-0000-000000000001'
  const consumer = createConsumer(t, { retries: false })
  const metadata = createPreferredReplicaMetadata(topic, topicId, 2)
  const topics = [
    {
      topicId,
      partitions: [
        {
          partition: 0,
          currentLeaderEpoch: 0,
          fetchOffset: 0n,
          lastFetchedEpoch: 0,
          partitionMaxBytes: 1048576
        },
        {
          partition: 1,
          currentLeaderEpoch: 0,
          fetchOffset: 0n,
          lastFetchedEpoch: 0,
          partitionMaxBytes: 1048576
        }
      ]
    }
  ]
  const preferredResponse: FetchResponse = {
    throttleTimeMs: 0,
    errorCode: 0,
    sessionId: 0,
    nodeEndpoints: [],
    responses: [
      {
        topicId,
        partitions: [
          {
            partitionIndex: 0,
            errorCode: 0,
            highWatermark: 0n,
            lastStableOffset: 0n,
            logStartOffset: 0n,
            divergingEpoch: { epoch: -1, endOffset: -1n },
            currentLeader: { leaderId: -1, leaderEpoch: -1 },
            snapshotId: { endOffset: -1n, epoch: -1 },
            abortedTransactions: [],
            preferredReadReplica: 1,
            records: []
          },
          {
            partitionIndex: 1,
            errorCode: 0,
            highWatermark: 0n,
            lastStableOffset: 0n,
            logStartOffset: 0n,
            divergingEpoch: { epoch: -1, endOffset: -1n },
            currentLeader: { leaderId: -1, leaderEpoch: -1 },
            snapshotId: { endOffset: -1n, epoch: -1 },
            abortedTransactions: [],
            preferredReadReplica: 1,
            records: []
          }
        ]
      }
    ]
  }
  let fetchedNode: number | undefined

  await seedPreferredReadReplicas(t, consumer, metadata, preferredResponse)
  mockMetadata(consumer, () => true, null, metadata)
  mockMethod(consumer, kGetApi, () => true, null, fetchV17.api)

  const failingPool = consumer[kCreateConnectionPool]()
  t.after(() => failingPool.close())
  failingPool.get = ((broker, callback) => {
    fetchedNode = (broker as { nodeId?: number }).nodeId
    callback(new Error('preferred replica unavailable'))
  }) as typeof failingPool.get

  await rejects(
    consumer.fetch({
      connectionPool: failingPool,
      node: 0,
      topics: structuredClone(topics)
    })
  )
  strictEqual(fetchedNode, 1)
  mockMetadata(consumer, 1, null, metadata)

  const successfulPool = consumer[kCreateConnectionPool]()
  const connection = {
    instanceId: 1,
    send (
      _apiKey: number,
      _apiVersion: number,
      _payload: unknown,
      _parser: unknown,
      _requestTags: unknown,
      _responseTags: unknown,
      callback: CallbackWithPromise<FetchResponse>
    ) {
      callback(null, {
        throttleTimeMs: 0,
        errorCode: 0,
        sessionId: 0,
        nodeEndpoints: [],
        responses: []
      })
    }
  }
  t.after(() => successfulPool.close())
  successfulPool.get = ((broker, callback) => {
    fetchedNode = (broker as { nodeId?: number }).nodeId
    callback(null, connection as any)
  }) as typeof successfulPool.get

  await consumer.fetch({
    connectionPool: successfulPool,
    node: 0,
    topics
  })

  strictEqual(fetchedNode, 0)
})

test('preferred read replica should expire and fall back to leader', async t => {
  const topic = 'test-topic'
  const topicId = '00000000-0000-0000-0000-000000000001'
  const consumer = createConsumer(t)
  const metadata = createPreferredReplicaMetadata(topic, topicId)
  let now = 1000
  t.mock.method(Date, 'now', () => now)

  await seedPreferredReadReplicas(t, consumer, metadata, {
    throttleTimeMs: 0,
    errorCode: 0,
    sessionId: 0,
    nodeEndpoints: [],
    responses: [
      {
        topicId,
        partitions: [
          {
            partitionIndex: 0,
            errorCode: 0,
            highWatermark: 0n,
            lastStableOffset: 0n,
            logStartOffset: 0n,
            divergingEpoch: { epoch: -1, endOffset: -1n },
            currentLeader: { leaderId: -1, leaderEpoch: -1 },
            snapshotId: { endOffset: -1n, epoch: -1 },
            abortedTransactions: [],
            preferredReadReplica: 1,
            records: []
          }
        ]
      }
    ]
  })

  strictEqual(consumer[kGetFetchNode](metadata, topic, 0, now), 1)

  now += consumer[kOptions].metadataMaxAge! + 1
  strictEqual(consumer[kGetFetchNode](metadata, topic, 0, now), 0)
})

test('preferred read replica should clear and refresh metadata when cached node is offline', async t => {
  const topic = 'test-topic'
  const topicId = '00000000-0000-0000-0000-000000000001'
  const consumer = createConsumer(t)
  const metadata = createPreferredReplicaMetadata(topic, topicId)
  const offlineMetadata = createPreferredReplicaMetadata(topic, topicId, 1, true)
  let metadataCleared = false
  t.mock.method(consumer, 'clearMetadata', () => {
    metadataCleared = true
  })

  await seedPreferredReadReplicas(t, consumer, metadata, {
    throttleTimeMs: 0,
    errorCode: 0,
    sessionId: 0,
    nodeEndpoints: [],
    responses: [
      {
        topicId,
        partitions: [
          {
            partitionIndex: 0,
            errorCode: 0,
            highWatermark: 0n,
            lastStableOffset: 0n,
            logStartOffset: 0n,
            divergingEpoch: { epoch: -1, endOffset: -1n },
            currentLeader: { leaderId: -1, leaderEpoch: -1 },
            snapshotId: { endOffset: -1n, epoch: -1 },
            abortedTransactions: [],
            preferredReadReplica: 1,
            records: []
          }
        ]
      }
    ]
  })

  strictEqual(consumer[kGetFetchNode](offlineMetadata, topic, 0, Date.now()), 0)
  strictEqual(metadataCleared, true)
  strictEqual(consumer[kGetFetchNode](metadata, topic, 0, Date.now()), 0)
})

test('fetch should fall back to requested node when partitions prefer different replicas', async t => {
  const topic = 'test-topic'
  const topicId = '00000000-0000-0000-0000-000000000001'
  const consumer = createConsumer(t)
  const metadata = createPreferredReplicaMetadata(topic, topicId, 2)
  const pool = consumer[kCreateConnectionPool]()
  const connection = {
    instanceId: 1,
    send (
      _apiKey: number,
      _apiVersion: number,
      _payload: unknown,
      _parser: unknown,
      _requestTags: unknown,
      _responseTags: unknown,
      callback: CallbackWithPromise<FetchResponse>
    ) {
      callback(null, {
        throttleTimeMs: 0,
        errorCode: 0,
        sessionId: 0,
        nodeEndpoints: [],
        responses: []
      })
    }
  }
  let fetchedNode: number | undefined

  t.after(() => pool.close())

  await seedPreferredReadReplicas(t, consumer, metadata, {
    throttleTimeMs: 0,
    errorCode: 0,
    sessionId: 0,
    nodeEndpoints: [],
    responses: [
      {
        topicId,
        partitions: [
          {
            partitionIndex: 0,
            errorCode: 0,
            highWatermark: 0n,
            lastStableOffset: 0n,
            logStartOffset: 0n,
            divergingEpoch: { epoch: -1, endOffset: -1n },
            currentLeader: { leaderId: -1, leaderEpoch: -1 },
            snapshotId: { endOffset: -1n, epoch: -1 },
            abortedTransactions: [],
            preferredReadReplica: 1,
            records: []
          },
          {
            partitionIndex: 1,
            errorCode: 0,
            highWatermark: 0n,
            lastStableOffset: 0n,
            logStartOffset: 0n,
            divergingEpoch: { epoch: -1, endOffset: -1n },
            currentLeader: { leaderId: -1, leaderEpoch: -1 },
            snapshotId: { endOffset: -1n, epoch: -1 },
            abortedTransactions: [],
            preferredReadReplica: 2,
            records: []
          }
        ]
      }
    ]
  })

  mockMetadata(consumer, 1, null, metadata)
  mockMethod(consumer, kGetApi, 1, null, fetchV17.api)
  pool.get = ((broker, callback) => {
    fetchedNode = (broker as { nodeId?: number }).nodeId
    callback(null, connection as any)
  }) as typeof pool.get

  await consumer.fetch({
    connectionPool: pool,
    node: 0,
    topics: [
      {
        topicId,
        partitions: [
          {
            partition: 0,
            currentLeaderEpoch: 0,
            fetchOffset: 0n,
            lastFetchedEpoch: 0,
            partitionMaxBytes: 1048576
          },
          {
            partition: 1,
            currentLeaderEpoch: 0,
            fetchOffset: 0n,
            lastFetchedEpoch: 0,
            partitionMaxBytes: 1048576
          }
        ]
      }
    ]
  })

  strictEqual(fetchedNode, 0)
})

test('fetch should fail when consumer is closed', async t => {
  const consumer = createConsumer(t)

  // Close the consumer first
  await consumer.close()

  // Attempt to fetch with a closed consumer
  try {
    await consumer.fetch({
      node: 0,
      topics: [
        {
          topicId: 'test-topic',
          partitions: [
            {
              partition: 0,
              currentLeaderEpoch: 0,
              fetchOffset: 0n,
              lastFetchedEpoch: 0,
              partitionMaxBytes: 1048576
            }
          ]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof NetworkError, true)
    strictEqual(error.message, 'Client is closed.')
  }
})

test('fetch should validate the supplied options', async t => {
  const consumer = createConsumer(t, { strict: true })

  // Test with missing node
  try {
    // @ts-expect-error - intentionally omitting required field
    await consumer.fetch({
      topics: [
        {
          topicId: 'test-topic',
          partitions: [
            {
              partition: 0,
              currentLeaderEpoch: 0,
              fetchOffset: 0n,
              lastFetchedEpoch: 0,
              partitionMaxBytes: 1048576
            }
          ]
        }
      ]
    })
    throw new Error('Expected validation error')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('node'), true)
  }

  // Test with missing topics
  try {
    // @ts-expect-error - intentionally omitting required field
    await consumer.fetch({ node: 0 })
    throw new Error('Expected validation error')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid topics type
  try {
    // @ts-expect-error - intentionally passing invalid type
    await consumer.fetch({ node: 0, topics: 'not-an-array' })
    throw new Error('Expected validation error')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('topics'), true)
  }
})

test('fetch should handle errors from Connection.get', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true)

  mockMetadata(consumer, 1, null, {
    brokers: new Map([[0, { nodeId: 0, ...broker }]]),
    topics: new Map()
  })

  const pool = consumer[kCreateConnectionPool]()
  t.after(() => pool.close())

  mockConnectionPoolGet(pool, 1)

  // Attempt to fetch with the mocked connection
  try {
    await consumer.fetch({
      connectionPool: pool,
      node: 0,
      topics: [
        {
          topicId: topic,
          partitions: [
            {
              partition: 0,
              currentLeaderEpoch: 0,
              fetchOffset: 0n,
              lastFetchedEpoch: 0,
              partitionMaxBytes: 1048576
            }
          ]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }
})

test('fetch should handle errors from Base.metadata', async t => {
  const consumer = createConsumer(t)

  mockMetadata(consumer, 1)

  // Attempt to fetch with mocked metadata
  try {
    await consumer.fetch({
      node: 0,
      topics: [
        {
          topicId: 'test-topic',
          partitions: [
            {
              partition: 0,
              currentLeaderEpoch: 0,
              fetchOffset: 0n,
              lastFetchedEpoch: 0,
              partitionMaxBytes: 1048576
            }
          ]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }
})

test('fetch should handle missing nodes from Base.metadata', async t => {
  const consumer = createConsumer(t)

  // Mock metadata to fail
  mockMetadata(consumer, 1, null, {
    brokers: new Map([[0, { nodeId: 0, ...broker }]]),
    topics: new Map()
  })

  // Attempt to fetch with mocked metadata
  try {
    await consumer.fetch({
      node: 1,
      topics: [
        {
          topicId: 'test-topic',
          partitions: [
            {
              partition: 0,
              currentLeaderEpoch: 0,
              fetchOffset: 0n,
              lastFetchedEpoch: 0,
              partitionMaxBytes: 1048576
            }
          ]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('Cannot find broker with node id 1'), true)
  }
})

test('fetch should handle errors from the API', async t => {
  const consumer = createConsumer(t)

  mockMetadata(consumer, 1, null, {
    brokers: new Map([[0, { nodeId: 0, ...broker }]]),
    topics: new Map()
  })

  const pool = consumer[kCreateConnectionPool]()
  mockAPI(pool, fetchV17.api.key)
  t.after(() => pool.close())

  // Attempt to fetch with the mocked API
  try {
    await consumer.fetch({
      connectionPool: pool,
      node: 0,
      topics: [
        {
          topicId: 'test-topic',
          partitions: [
            {
              partition: 0,
              currentLeaderEpoch: 0,
              fetchOffset: 0n,
              lastFetchedEpoch: 0,
              partitionMaxBytes: 1048576
            }
          ]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }
})

test('fetch should handle unavailable API errors', async t => {
  const consumer = createConsumer(t)

  mockMetadata(consumer, 1, null, {
    brokers: new Map([[0, { nodeId: 0, ...broker }]]),
    topics: new Map()
  })

  mockUnavailableAPI(consumer, 'Fetch')

  // Attempt to fetch with the mocked API
  try {
    await consumer.fetch({
      node: 0,
      topics: [
        {
          topicId: 'test-topic',
          partitions: [
            {
              partition: 0,
              currentLeaderEpoch: 0,
              fetchOffset: 0n,
              lastFetchedEpoch: 0,
              partitionMaxBytes: 1048576
            }
          ]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UnsupportedApiError, true)
    strictEqual(error.message.includes('Unsupported API Fetch.'), true)
  }
})

test('fetch should retrieve messages from multiple batches', async t => {
  const topic = await createTopic(t, true)
  const count = 9
  const batchSize = 3

  const messages = Array.from({ length: count }, (_, i) => ({
    topic,
    key: `key-${i}`,
    value: `value-${i}`,
    headers: { [`headerKey-${i}`]: `headerValue-${i}` }
  }))

  // Produce test messages
  await produceTestMessages({
    t,
    messages,
    batchSize,
    delay: 100,
    overrideOptions: {
      partitioner: () => 0
    }
  })

  const consumer = createConsumer(t, {
    minBytes: 1024 * 1024,
    maxBytes: 1024 * 1024 * 10,
    maxWaitTime: 500
  })
  const fetchResult = await fetchFromOffset({
    consumer,
    topic,
    fetchOffset: 0n,
    partition: 0
  })

  strictEqual(fetchResult.errorCode, 0, 'Should succeed fetching')
  strictEqual(fetchResult.responses.length, 1, 'Should return one topic')
  strictEqual(fetchResult.responses[0].partitions.length, 1, 'Should return one partition')
  const fetchPartition = fetchResult.responses[0].partitions[0]!
  strictEqual(fetchPartition.errorCode, 0, 'Should succeed fetching partition')
  strictEqual(
    fetchPartition.records?.length,
    3,
    'Should return all messages in a single batch since they fit in min/max bytes'
  )
  for (let batchNo = 0; batchNo < fetchPartition.records.length; ++batchNo) {
    const recordsBatch: RecordsBatch = fetchPartition.records[batchNo]

    strictEqual(recordsBatch.attributes, 0)
    strictEqual(recordsBatch.magic, 2)
    strictEqual(recordsBatch.firstOffset, BigInt(batchNo * batchSize))
    strictEqual(recordsBatch.lastOffsetDelta, batchSize - 1)
    strictEqual(recordsBatch.length, 184)

    const records = recordsBatch.records
    strictEqual(records.length, batchSize, 'Should get all messages in batch')

    const fetchMessages = records.map((record, i) => {
      strictEqual(record.offsetDelta, i, 'Should have correct offset delta for each record')
      return {
        topic,
        key: record.key!.toString('utf-8'),
        value: record.value!.toString('utf-8'),
        headers: Object.fromEntries(
          record.headers.map(([key, value]) => [key!.toString('utf-8'), value!.toString('utf-8')])
        )
      }
    })
    deepStrictEqual(
      fetchMessages,
      messages.slice(batchNo * batchSize, batchNo * batchSize + batchSize),
      'Should match produced messages in batch'
    )
  }
})

for (const [name, compression] of Object.entries(CompressionAlgorithms)) {
  test(
    `fetch should retrieve messages from multiple batches (compressed with CompressionAlgorithms.${name})`,
    { skip: compression === 'zstd' && !('zstdCompressSync' in zlib) },
    async t => {
      const topic = await createTopic(t, true)
      const producer = await createProducer(t)

      await producer.send({
        compression,
        messages: [{ key: Buffer.from('test1'), value: Buffer.from('test1'), topic }]
      })
      await producer.send({
        compression,
        messages: [{ key: Buffer.from('test2'), value: Buffer.from('test2'), topic }]
      })
      await producer.send({
        compression,
        messages: [{ key: Buffer.from('test3'), value: Buffer.from('test3'), topic }]
      })

      const consumer = createConsumer(t, {})

      const stream = await consumer.consume({
        autocommit: true,
        topics: [topic],
        mode: MessagesStreamModes.EARLIEST,
        fallbackMode: MessagesStreamFallbackModes.EARLIEST,
        minBytes: 1024 * 1024,
        maxBytes: 1024 * 1024,
        maxWaitTime: 100
      })

      let i = 0
      for await (const message of stream) {
        i++

        strictEqual(message.topic, topic)
        strictEqual(message.key.toString(), 'test' + i)
        strictEqual(message.value.toString(), 'test' + i)

        if (i === 3) {
          break
        }
      }
    }
  )
}

test('fetch with READ_COMMITTED should not crash on an abort marker with no matching aborted transaction', async t => {
  const topic = 'test-topic'
  const topicId = '00000000-0000-0000-0000-000000000001'
  const consumer = createConsumer(t)
  const pool = consumer[kCreateConnectionPool]()
  const metadata = createPreferredReplicaMetadata(topic, topicId)

  // The control batch is not included in abortedTransactions because the fetch starts
  // after the transaction's first offset.
  const abortMarker: RecordsBatch = {
    firstOffset: 1n,
    length: 0,
    partitionLeaderEpoch: 0,
    magic: 2,
    crc: 0,
    attributes: 32,
    lastOffsetDelta: 0,
    firstTimestamp: 0n,
    maxTimestamp: 0n,
    producerId: 5n,
    producerEpoch: 0,
    firstSequence: 0,
    records: [
      {
        length: 0,
        attributes: 0,
        timestampDelta: 0n,
        offsetDelta: 0,
        key: Buffer.from([0, 0, 0, 0]),
        value: null,
        headers: []
      }
    ]
  }
  const committedBatch: RecordsBatch = {
    firstOffset: 2n,
    length: 0,
    partitionLeaderEpoch: 0,
    magic: 2,
    crc: 0,
    attributes: 0,
    lastOffsetDelta: 0,
    firstTimestamp: 0n,
    maxTimestamp: 0n,
    producerId: 5n,
    producerEpoch: 0,
    firstSequence: 0,
    records: [
      {
        length: 0,
        attributes: 0,
        timestampDelta: 0n,
        offsetDelta: 0,
        key: Buffer.from('key'),
        value: Buffer.from('committed'),
        headers: []
      }
    ]
  }
  const response: FetchResponse = {
    throttleTimeMs: 0,
    errorCode: 0,
    sessionId: 0,
    nodeEndpoints: [],
    responses: [
      {
        topicId,
        partitions: [
          {
            partitionIndex: 0,
            errorCode: 0,
            highWatermark: 3n,
            lastStableOffset: 3n,
            logStartOffset: 0n,
            divergingEpoch: { epoch: -1, endOffset: -1n },
            currentLeader: { leaderId: -1, leaderEpoch: -1 },
            snapshotId: { endOffset: -1n, epoch: -1 },
            abortedTransactions: [{ producerId: 99n, firstOffset: 0n }],
            preferredReadReplica: -1,
            records: [abortMarker, committedBatch]
          }
        ]
      }
    ]
  }
  const connection = {
    instanceId: 1,
    send (
      _apiKey: number,
      _apiVersion: number,
      _payload: unknown,
      _parser: unknown,
      _requestTags: unknown,
      _responseTags: unknown,
      callback: CallbackWithPromise<FetchResponse>
    ) {
      callback(null, response)
    }
  }

  t.after(() => pool.close())

  mockMetadata(consumer, 1, null, metadata)
  mockMethod(consumer, kGetApi, 1, null, fetchV17.api)
  pool.get = ((_broker, callback) => {
    callback(null, connection as any)
  }) as typeof pool.get

  const result = await consumer.fetch({
    connectionPool: pool,
    isolationLevel: FetchIsolationLevels.READ_COMMITTED,
    node: 0,
    topics: [
      {
        topicId,
        partitions: [
          {
            partition: 0,
            currentLeaderEpoch: 0,
            fetchOffset: 1n,
            lastFetchedEpoch: 0,
            partitionMaxBytes: 1048576
          }
        ]
      }
    ]
  })

  const records = result.responses[0].partitions[0].records!
  strictEqual(records.length, 2)
  strictEqual(records[1].records[0].value!.toString(), 'committed')
})

test('commit should commit offsets to Kafka and support diagnostic channels', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true)
  const options = {
    offsets: [{ topic, partition: 0, offset: 100n, leaderEpoch: 0 }]
  }

  // First join the group
  await consumer.joinGroup()

  const verifyTracingChannel = createTracingChannelVerifier(consumerCommitsChannel, 'client', {
    start (context: ClientDiagnosticEvent) {
      deepStrictEqual(context, {
        client: consumer,
        operation: 'commit',
        options,
        operationId: mockedOperationId
      })
    },
    error (context: ClientDiagnosticEvent) {
      ok(typeof context === 'undefined')
    }
  })

  // Commit offsets
  await consumer.commit(options)

  // Verification is implicit - if commit doesn't throw, it succeeded
  strictEqual(consumer.closed, false)

  verifyTracingChannel()
})

test('commit should support both promise and callback API', async t => {
  const topic = await createTopic(t, true)

  await new Promise<void>((resolve, reject) => {
    const consumer = createConsumer(t)

    consumer
      .joinGroup()
      .then(() => {
        const commitOptions = {
          offsets: [{ topic, partition: 0, offset: 100n, leaderEpoch: 0 }]
        }

        // Test callback API
        consumer.commit(commitOptions, err => {
          if (err) {
            reject(err)
            return
          }

          // Now test Promise API
          consumer
            .commit(commitOptions)
            .then(() => resolve())
            .catch(reject)
        })
      })
      .catch(reject)
  })
})

test('commit should fail when consumer is closed', async t => {
  const consumer = createConsumer(t)

  // Close the consumer
  await consumer.close()

  // Attempt to commit on a closed consumer
  try {
    await consumer.commit({
      offsets: [{ topic: 'test-topic', partition: 0, offset: 100n, leaderEpoch: 0 }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof NetworkError, true)
    strictEqual(error.message, 'Client is closed.')
  }
})

test('commit should validate the supplied options', async t => {
  const consumer = createConsumer(t, { strict: true })

  // Test with missing offsets array
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await consumer.commit({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('offsets'), true)
  }

  // Test with invalid offset type
  try {
    await consumer.commit({
      offsets: [
        {
          topic: 'test-topic',
          partition: 0,
          // @ts-expect-error - Intentionally passing invalid option
          offset: 'not-a-bigint',
          leaderEpoch: 0
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('offset'), true)
  }
})

test('commit should handle errors from the API (findGroupCoordinator)', async t => {
  const consumer = createConsumer(t)

  mockAPI(consumer[kConnections], findCoordinatorV6.api.key)

  // Attempt to commit with mocked error
  try {
    await consumer.commit({
      offsets: [{ topic: 'test-topic', partition: 0, offset: 100n, leaderEpoch: 0 }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, mockedErrorMessage)
  }
})

test('commit should handle errors from Base.metadata', async t => {
  const consumer = createConsumer(t)

  // First join the group to set memberId
  await consumer.joinGroup()

  mockMetadata(consumer)

  // Attempt to commit with mocked error
  try {
    await consumer.commit({
      offsets: [{ topic: 'test-topic', partition: 0, offset: 100n, leaderEpoch: 0 }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, mockedErrorMessage)
  }
})

test('commit should handle errors from the API (offsetCommit)', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true)

  // First join the group
  await consumer.joinGroup()

  mockAPI(consumer[kConnections], offsetCommitV9.api.key)

  // Attempt to commit with mocked error
  try {
    await consumer.commit({
      offsets: [{ topic, partition: 0, offset: 100n, leaderEpoch: 0 }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof Error, true)
    strictEqual(error.message, mockedErrorMessage)
  }
})

test('commit should handle unavailable API errors', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true)

  // First join the group
  await consumer.joinGroup()

  mockUnavailableAPI(consumer, 'OffsetCommit')

  try {
    await consumer.commit({
      offsets: [{ topic, partition: 0, offset: 100n, leaderEpoch: 0 }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UnsupportedApiError, true)
    strictEqual(error.message.includes('Unsupported API OffsetCommit.'), true)
  }
})

test('listOffsets should return offset values for topics and partitions and support diagnostic channels', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true, 2)

  const verifyTracingChannel = createTracingChannelVerifier(consumerOffsetsChannel, 'client', {
    start (context: ClientDiagnosticEvent) {
      deepStrictEqual(context, {
        client: consumer,
        operation: 'listOffsets',
        options: { topics: [topic] },
        operationId: mockedOperationId
      })
    },
    asyncStart (context: ClientDiagnosticEvent) {
      deepStrictEqual((context.result as Offsets).get(topic), [0n, 0n])
    },
    error (context: ClientDiagnosticEvent) {
      ok(typeof context === 'undefined')
    }
  })

  // Get offsets for the test topic
  const offsets = await consumer.listOffsets({ topics: [topic] })

  // Verify the offsets structure
  strictEqual(offsets instanceof Map, true, 'Should return a Map of offsets')
  strictEqual(offsets.has(topic), true, 'Should contain the requested topic')

  const topicOffsets = offsets.get(topic)!
  strictEqual(Array.isArray(topicOffsets), true, 'Topic offsets should be an array')
  strictEqual(topicOffsets.length, 2, 'Should have offsets for all partitions')

  // For new topics, offsets should typically be 0
  strictEqual(typeof topicOffsets[0], 'bigint', 'Offset should be a bigint')
  strictEqual(typeof topicOffsets[1], 'bigint', 'Offset should be a bigint')

  verifyTracingChannel()
})

test('listOffsets should return offset values for all consumed topics when none are explicitly requested', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true, 2)

  const verifyTracingChannel = createTracingChannelVerifier(consumerOffsetsChannel, 'client', {
    start (context: ClientDiagnosticEvent) {
      deepStrictEqual(context, {
        client: consumer,
        operation: 'listOffsets',
        options: { topics: [] },
        operationId: mockedOperationId
      })
    },
    asyncStart (context: ClientDiagnosticEvent) {
      deepStrictEqual((context.result as Offsets).get(topic), [0n, 0n])
    },
    error (context: ClientDiagnosticEvent) {
      ok(typeof context === 'undefined')
    }
  })

  // Get offsets for the test topic
  consumer.topics.track(topic)
  const offsets = await consumer.listOffsets({ topics: [] })

  // Verify the offsets structure
  strictEqual(offsets instanceof Map, true, 'Should return a Map of offsets')
  strictEqual(offsets.has(topic), true, 'Should contain the requested topic')

  const topicOffsets = offsets.get(topic)!
  strictEqual(Array.isArray(topicOffsets), true, 'Topic offsets should be an array')
  strictEqual(topicOffsets.length, 2, 'Should have offsets for all partitions')

  // For new topics, offsets should typically be 0
  strictEqual(typeof topicOffsets[0], 'bigint', 'Offset should be a bigint')
  strictEqual(typeof topicOffsets[1], 'bigint', 'Offset should be a bigint')

  verifyTracingChannel()
})

test('listOffsets should support both promise and callback API', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true)

  // Test callback API
  await new Promise<void>((resolve, reject) => {
    consumer.listOffsets({ topics: [topic] }, (err, offsets) => {
      if (err) {
        reject(err)
        return
      }

      // Verify structure
      strictEqual(offsets instanceof Map, true, 'Should return a Map of offsets')
      strictEqual(offsets!.has(topic), true, 'Should contain the requested topic')

      // Now test the promise API
      consumer
        .listOffsets({ topics: [topic] })
        .then(promiseOffsets => {
          strictEqual(promiseOffsets instanceof Map, true, 'Promise API should return a Map of offsets')
          strictEqual(promiseOffsets.has(topic), true, 'Promise result should contain the requested topic')
          resolve()
        })
        .catch(reject)
    })
  })
})

test('listOffsets should fail when consumer is closed', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true)

  // Close the consumer first
  await consumer.close()

  // Attempt to list offsets with a closed consumer
  try {
    await consumer.listOffsets({ topics: [topic] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof NetworkError, true)
    strictEqual(error.message, 'Client is closed.')
  }
})

test('listOffsets should validate the supplied options', async t => {
  const consumer = createConsumer(t, { strict: true })

  // Test with missing topics
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await consumer.listOffsets({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid topics type
  try {
    await consumer.listOffsets({
      // @ts-expect-error - Intentionally passing invalid option
      topics: 'not-an-array'
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid timestamp type
  try {
    await consumer.listOffsets({
      topics: ['test-topic'],
      // @ts-expect-error - Intentionally passing invalid option
      timestamp: 'not-a-bigint'
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('timestamp'), true)
  }
})

test('listOffsets should handle errors from Base.metadata', async t => {
  const consumer = createConsumer(t)

  mockMetadata(consumer)

  // Attempt to list offsets with the mocked error
  try {
    await consumer.listOffsets({ topics: ['test-topic'] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }
})

test('listOffsets should handle errors from Connection.get', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true)
  await consumer.metadata({ topics: [topic] })

  mockConnectionPoolGet(consumer[kConnections], 1)

  // Attempt to list offsets with the mocked connection
  try {
    await consumer.listOffsets({ topics: [topic] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes('Listing offsets failed.'), true)
  }
})

test('listOffsets should handle unavailable API errors', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true)
  await consumer.metadata({ topics: [topic] })

  mockUnavailableAPI(consumer, 'ListOffsets')

  try {
    await consumer.listOffsets({ topics: [topic] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.errors[0].message.includes('Unsupported API ListOffsets.'), true)
  }
})

test('listOffsets should use custom isolation level when provided', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true)

  // Use a specific isolation level
  const offsets = await consumer.listOffsets({ topics: [topic], isolationLevel: FetchIsolationLevels.READ_COMMITTED })

  // Verification is implicit - if the call doesn't throw, it succeeded
  strictEqual(offsets instanceof Map, true, 'Should return a Map of offsets')
  strictEqual(offsets.has(topic), true, 'Should contain the requested topic')
})

test('listOffsets should accept a custom isolation level in strict mode', async t => {
  // The option schema declared isolationLevel as a string while FetchIsolationLevels are numbers,
  // so strict consumers rejected every value: `1` failed the type check, `'1'` the enum.
  const consumer = createConsumer(t, { strict: true })
  const topic = await createTopic(t, true)

  const offsets = await consumer.listOffsets({ topics: [topic], isolationLevel: FetchIsolationLevels.READ_COMMITTED })

  strictEqual(offsets instanceof Map, true, 'Should return a Map of offsets')
  strictEqual(offsets.has(topic), true, 'Should contain the requested topic')
})

test('listOffsets should retry when a partition is still unknown after refreshing metadata', async t => {
  const topic = 'test-topic'
  const consumer = createConsumer(t, { retryDelay: 0 })
  const metadata = createPreferredReplicaMetadata(topic, randomUUID())
  const refreshes: boolean[] = []
  let attempts = 0

  mockMethod(consumer, 'joinGroup', 1, null, null, (_original, _options, callback) => {
    consumer.memberId = 'member'
    callback(null, consumer.memberId)
  })
  mockMetadata(consumer, () => true, null, null, (_original, options, callback) => {
    refreshes.push(!!options.forceUpdate)
    callback(null, metadata)
    return true
  })
  mockConnectionPoolGet(consumer[kConnections], () => true, null, null, (_original, _broker, callback) => {
    callback(null, { instanceId: 1 })
    return true
  })
  mockMethod(consumer, kGetApi, () => true, null, null, (_original, name, callback) => {
    strictEqual(name, 'ListOffsets')
    callback(null, (...args: unknown[]) => {
      const done = args.at(-1) as Callback<unknown>
      // The leader is still unavailable immediately after the first metadata refresh.
      if (++attempts <= 2) {
        done(new ProtocolError('UNKNOWN_TOPIC_OR_PARTITION'))
        return
      }

      done(null, { topics: [{ name: topic, partitions: [{ partitionIndex: 0, offset: 42n }] }] })
    })
    return true
  })

  const stream = await consumer.consume({ topics: [topic], mode: 'earliest' })
  await once(stream, 'offsets')
  deepStrictEqual(refreshes, [false, true, true])
  strictEqual(stream.offsetsToFetch.get(`${topic}:0`), 42n)
})

for (const scenario of ['recreated', 'healthy', 'unassigned', 'failed refresh'] as const) {
  test(`joinGroup should refresh cached deletions only for assigned partitions (${scenario})`, async t => {
    const topic = 'test-topic'
    const consumer = createConsumer(t, { groupProtocol: 'classic', retries: 0 })
    let metadata = createPreferredReplicaMetadata(topic, randomUUID(), scenario === 'healthy' ? 1 : 0)
    const assignments = [{ topic, partitions: scenario === 'unassigned' ? [] : [0] }]
    const refreshes: string[][] = []
    const error = new NetworkError('Metadata refresh failed.', { canRetry: false })
    consumer.topics.track(topic)
    t.mock.getter(consumer, 'currentMetadata', () => metadata)

    mockMetadata(consumer, () => true, null, null, (_original, options, callback) => {
      if (options.forceUpdate) {
        refreshes.push(options.topics)
        // The assignment must not become visible before its metadata is refreshed.
        strictEqual(consumer.assignments, null)
        if (scenario === 'failed refresh') {
          callback(error)
          return true
        }
        metadata = createPreferredReplicaMetadata(topic, randomUUID())
      }
      callback(null, metadata)
      return true
    })
    mockConnectionPoolGetFirstAvailable(consumer[kConnections], 1, null, { instanceId: 0 })
    mockConnectionPoolGet(consumer[kConnections], () => true, null, null, (_original, _broker, callback) => {
      callback(null, { instanceId: 0 })
      return true
    })
    mockMethod(consumer, kGetApi, () => true, null, null, (_original, name, callback) => {
      callback(null, (...args: unknown[]) => {
        const done = args.at(-1) as Callback<unknown>
        if (name === 'FindCoordinator') {
          done(null, { coordinators: [{ key: consumer.groupId, nodeId: 0 }] })
        } else if (name === 'JoinGroup') {
          done(null, { memberId: 'follower', leader: 'leader', generationId: 1, protocolName: 'roundrobin', members: [] })
        } else if (name === 'SyncGroup') {
          done(null, { assignment: encodeConsumerProtocolAssignment({ version: 0, assignedPartitions: assignments }) })
        } else {
          strictEqual(name, 'LeaveGroup')
          done(null, {})
        }
      })
      return true
    })

    if (scenario === 'failed refresh') {
      await rejects(consumer.joinGroup(), /Metadata refresh failed/)
      strictEqual(consumer.assignments, null)
    } else {
      await consumer.joinGroup()
      deepStrictEqual(consumer.assignments, scenario === 'unassigned' ? [] : assignments)
      strictEqual(metadata.topics.get(topic)!.partitionsCount, scenario === 'unassigned' ? 0 : 1)
    }

    deepStrictEqual(refreshes, scenario === 'recreated' || scenario === 'failed refresh' ? [[topic]] : [])
  })
}

test('listOffsets should refresh metadata and retry when leadership moves (NOT_LEADER_OR_FOLLOWER)', async t => {
  const topic = 'test-topic'
  // retries: 0 isolates the outer forceUpdateMetadata retry (the fix under test) from
  // kPerformWithRetry's own internal retry loop, which would otherwise resend the same
  // request against the same stale leader before this code ever sees the error.
  const consumer = createConsumer(t, { retryDelay: 0, retries: 0 })
  const connection = { instanceId: 1, send () {} }
  let apiCalls = 0
  let metadataCleared = false

  t.mock.method(consumer, 'clearMetadata', () => {
    metadataCleared = true
  })

  mockMetadata(
    consumer,
    () => true,
    null,
    null,
    (_original, _options, callback: CallbackWithPromise<unknown>) => {
      callback(null, {
        brokers: new Map([[0, { nodeId: 0, ...broker }]]),
        topics: new Map([[topic, { partitionsCount: 1, partitions: [{ leader: 0, leaderEpoch: 5 }] }]])
      })

      return true
    }
  )

  mockConnectionPoolGet(
    consumer[kConnections],
    () => true,
    null,
    null,
    (_original, _broker, callback: CallbackWithPromise<unknown>) => {
      callback(null, connection)
      return true
    }
  )

  mockMethod(
    consumer,
    kGetApi,
    () => true,
    null,
    null,
    (_original, _name, callback: CallbackWithPromise<unknown>) => {
      const api = (
        _connection: unknown,
        _replicaId: number,
        _isolationLevel: number,
        _topics: unknown[],
        callback: CallbackWithPromise<unknown>
      ) => {
        apiCalls++

        // First attempt hits the (now stale) cached leader: the broker rejects it because
        // leadership moved to a different node.
        if (apiCalls === 1) {
          callback(new ResponseError(2, 9, { '': [6, null] }, { throttleTimeMs: 0, topics: [] }), undefined)
          return
        }

        callback(null, {
          throttleTimeMs: 0,
          topics: [
            {
              name: topic,
              partitions: [{ partitionIndex: 0, errorCode: 0, timestamp: -1n, offset: 42n, leaderEpoch: 5 }]
            }
          ]
        })
      }

      callback(null, api)
      return true
    }
  )

  const offsets = await consumer.listOffsets({ topics: [topic] })

  // The retry must have cleared cached metadata (forcing a fresh lookup of the new leader)
  // and reissued the request, instead of surfacing the stale-leader error.
  strictEqual(metadataCleared, true)
  strictEqual(apiCalls, 2)
  deepStrictEqual(offsets.get(topic), [42n])
})

test('listOffsetsWithTimestamps should return offset values for topics and partitions and support diagnostic channels', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true, 2)

  const verifyTracingChannel = createTracingChannelVerifier(consumerOffsetsChannel, 'client', {
    start (context: ClientDiagnosticEvent) {
      deepStrictEqual(context, {
        client: consumer,
        operation: 'listOffsets',
        options: { topics: [topic] },
        operationId: mockedOperationId
      })
    },
    asyncStart (context: ClientDiagnosticEvent) {
      deepStrictEqual((context.result as OffsetsWithTimestamps).get(topic)!.get(0), { offset: 0n, timestamp: -1n })
    },
    error (context: ClientDiagnosticEvent) {
      ok(typeof context === 'undefined')
    }
  })

  // Get offsets for the test topic
  const offsets = await consumer.listOffsetsWithTimestamps({ topics: [topic] })

  // Verify the offsets structure
  strictEqual(offsets instanceof Map, true, 'Should return a Map of offsets')
  strictEqual(offsets.has(topic), true, 'Should contain the requested topic')

  const topicOffsets = offsets.get(topic)!
  strictEqual(topicOffsets instanceof Map, true, 'Should return a Map of partition offsets')
  strictEqual(topicOffsets.size, 2, 'Should have offsets for all partitions')

  // For new topics, offsets should typically be 0
  strictEqual(typeof topicOffsets.get(0)!.offset, 'bigint', 'Offset should be a bigint')
  strictEqual(typeof topicOffsets.get(0)!.timestamp, 'bigint', 'Timestamp should be a bigint')

  verifyTracingChannel()
})

test('listOffsetsWithTimestamps should support filtering out partitions', async t => {
  const consumer = createConsumer(t, { strict: true })
  const topic = await createTopic(t, true, 2)

  // Get offsets for the test topic
  const offsets = await consumer.listOffsetsWithTimestamps({ topics: [topic], partitions: { [topic]: [1] } })

  // Verify the offsets structure
  strictEqual(offsets instanceof Map, true, 'Should return a Map of offsets')
  strictEqual(offsets.has(topic), true, 'Should contain the requested topic')

  const topicOffsets = offsets.get(topic)!
  strictEqual(topicOffsets instanceof Map, true, 'Should return a Map of partition offsets')
  strictEqual(topicOffsets.size, 1, 'Should have offsets only for selected partitions')

  strictEqual(typeof topicOffsets.get(0), 'undefined', 'No information for partition 0')
  strictEqual(typeof topicOffsets.get(1)!.offset, 'bigint', 'Offset should be a bigint')
  strictEqual(typeof topicOffsets.get(1)!.timestamp, 'bigint', 'Timestamp should be a bigint')
})

test('listOffsets should validate the supplied options', async t => {
  const consumer = createConsumer(t, { strict: true })

  // Test with missing topics
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await consumer.listOffsetsWithTimestamps({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid topics type
  try {
    await consumer.listOffsetsWithTimestamps({
      // @ts-expect-error - Intentionally passing invalid option
      topics: 'not-an-array'
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid timestamp type
  try {
    await consumer.listOffsetsWithTimestamps({
      topics: ['test-topic'],
      // @ts-expect-error - Intentionally passing invalid option
      timestamp: 'not-a-bigint'
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('timestamp'), true)
  }
})

test('listOffsetsWithTimestamps should fail when consumer is closed', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true)

  // Close the consumer first
  await consumer.close()

  // Attempt to list offsets with a closed consumer
  try {
    await consumer.listOffsetsWithTimestamps({ topics: [topic] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof NetworkError, true)
    strictEqual(error.message, 'Client is closed.')
  }
})

test('listOffsetsWithTimestamps should fail if partition does not exist', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true)

  try {
    await consumer.listOffsetsWithTimestamps({ topics: [topic], partitions: { [topic]: [0, 4] } })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message, `Specified partition(s) not found in topic ${topic}`)
  }
})

test('listCommittedOffsets should return committed offset values for topics and partitions and support diagnostic channels', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true, 2)

  // First join the group
  await consumer.joinGroup()

  // Commit some offsets
  await consumer.commit({
    offsets: [
      { topic, partition: 0, offset: 100n, leaderEpoch: 0 },
      { topic, partition: 1, offset: 200n, leaderEpoch: 0 }
    ]
  })

  const options = {
    topics: [{ topic, partitions: [0, 1] }]
  }

  const verifyTracingChannel = createTracingChannelVerifier(consumerOffsetsChannel, 'client', {
    start (context: ClientDiagnosticEvent) {
      deepStrictEqual(context, {
        client: consumer,
        operation: 'listCommittedOffsets',
        options,
        operationId: mockedOperationId
      })
    },
    asyncStart (context: ClientDiagnosticEvent) {
      deepStrictEqual((context.result as Offsets).get(topic), [100n, 200n])
    },
    error (context: ClientDiagnosticEvent) {
      ok(typeof context === 'undefined')
    }
  })

  // Get the committed offsets for the test topic
  const committed = await consumer.listCommittedOffsets(options)

  // Verify the offsets structure
  strictEqual(committed instanceof Map, true, 'Should return a Map of offsets')
  strictEqual(committed.has(topic), true, 'Should contain the requested topic')

  const topicOffsets = committed.get(topic)!
  strictEqual(Array.isArray(topicOffsets), true, 'Topic offsets should be an array')
  strictEqual(topicOffsets.length, 2, 'Should have offsets for all partitions')

  // Verify the committed offsets match what we committed
  strictEqual(topicOffsets[0], 100n, 'Partition 0 offset should be 100n')
  strictEqual(topicOffsets[1], 200n, 'Partition 1 offset should be 200n')

  verifyTracingChannel()
})

test('listCommittedOffsets should support both promise and callback API', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true)

  // First join the group
  await consumer.joinGroup()

  // Commit an offset
  await consumer.commit({
    offsets: [{ topic, partition: 0, offset: 100n, leaderEpoch: 0 }]
  })

  // Test callback API
  await new Promise<void>((resolve, reject) => {
    consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] }, (err, committed) => {
      if (err) {
        reject(err)
        return
      }

      // Verify structure
      strictEqual(committed instanceof Map, true, 'Should return a Map of offsets')
      strictEqual(committed!.has(topic), true, 'Should contain the requested topic')

      // Now test the promise API
      consumer
        .listCommittedOffsets({ topics: [{ topic, partitions: [0] }] })
        .then(promiseOffsets => {
          strictEqual(promiseOffsets instanceof Map, true, 'Promise API should return a Map of offsets')
          strictEqual(promiseOffsets.has(topic), true, 'Promise result should contain the requested topic')
          resolve()
        })
        .catch(reject)
    })
  })
})

test('listCommittedOffsets should fail when consumer is closed', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true)

  // First join the group and commit an offset
  await consumer.joinGroup()
  await consumer.commit({
    offsets: [{ topic, partition: 0, offset: 100n, leaderEpoch: 0 }]
  })

  // Close the consumer
  await consumer.close()

  // Attempt to list committed offsets with a closed consumer
  try {
    await consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof NetworkError, true)
    strictEqual(error.message, 'Client is closed.')
  }
})

test('listCommittedOffsets should validate the supplied options', async t => {
  const consumer = createConsumer(t, { strict: true })
  await consumer.joinGroup()

  // Test with missing topics
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await consumer.listCommittedOffsets({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid topics type
  try {
    await consumer.listCommittedOffsets({
      // @ts-expect-error - Intentionally passing invalid option
      topics: 'not-an-array'
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid topic object (missing partitions)
  try {
    await consumer.listCommittedOffsets({
      topics: [
        {
          topic: 'test-topic',
          // @ts-expect-error - Intentionally omitting required field
          wrongField: []
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('partitions'), true)
  }
})

test('listCommittedOffsets should handle errors from the API', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true, 2)

  mockAPI(consumer[kConnections], offsetFetchV9.api.key)

  // First join the group
  await consumer.joinGroup()

  // Commit some offsets
  await consumer.commit({
    offsets: [
      { topic, partition: 0, offset: 100n, leaderEpoch: 0 },
      { topic, partition: 1, offset: 200n, leaderEpoch: 0 }
    ]
  })

  try {
    await consumer.listCommittedOffsets({
      topics: [{ topic, partitions: [0, 1] }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }
})

test('listCommittedOffsets should normalize legacy OffsetFetch responses', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true)

  await consumer.joinGroup()
  consumer[kApis] = consumer[kApis].map(api =>
    api.name === 'OffsetFetch' ? { ...api, minVersion: 0, maxVersion: 3 } : api)

  mockAPI(consumer[kConnections], offsetFetchV3.api.key, null, null, (
    _original,
    _apiKey,
    apiVersion,
    payload,
    _responseParser,
    requestTaggedFields,
    responseTaggedFields,
    callback
  ) => {
    strictEqual(apiVersion, 3)
    strictEqual(requestTaggedFields, false)
    strictEqual(responseTaggedFields, false)

    const reader = Reader.from(payload())
    strictEqual(reader.readString(false), consumer.groupId)
    deepStrictEqual(
      reader.readArray(
        r => ({ name: r.readString(false), partitionIndexes: r.readArray(r => r.readInt32(), false, false) }),
        false,
        false
      ),
      [{ name: topic, partitionIndexes: [0] }]
    )
    strictEqual(reader.remaining, 0)

    callback(null, {
      throttleTimeMs: 0,
      topics: [
        {
          name: topic,
          partitions: [
            { partitionIndex: 0, committedOffset: 42n, committedLeaderEpoch: -1, metadata: null, errorCode: 0 }
          ]
        }
      ],
      errorCode: 0
    })
    return true
  })

  const committed = await consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] })
  deepStrictEqual(committed.get(topic), [42n])
})

test('listCommittedOffsets should refresh member epoch and retry STALE_MEMBER_EPOCH with consumer group protocol', async t => {
  const clientRack = 'rack-2'
  const consumer = createConsumer(t, { groupProtocol: 'consumer', retries: 2, clientRack })
  strictEqual(consumer.memberEpoch, 0)
  const topic = 'test-topic'
  const groupId = consumer.groupId
  const connection = { instanceId: 1, send () {} }
  const broker = { nodeId: 1, host: 'localhost', port: 9092, rack: null }
  let offsetFetchCalls = 0
  let heartbeatCalls = 0
  let heartbeatRackId: string | null = null

  consumer.memberId = 'test-member'

  mockConnectionPoolGet(
    consumer[kConnections],
    () => true,
    null,
    null,
    (_original, _broker: any, callback: CallbackWithPromise<any>) => {
      callback(null, connection)
      return true
    }
  )

  mockMetadata(
    consumer,
    () => true,
    null,
    null,
    (_original, _options: any, callback: CallbackWithPromise<any>) => {
      callback(null, { brokers: new Map([[1, broker]]), topics: new Map() })
      return true
    }
  )

  mockMethod(
    consumer,
    kGetApi,
    () => true,
    null,
    null,
    (_original, name: string, callback: CallbackWithPromise<any>) => {
      if (name === 'FindCoordinator') {
        callback(null, function (_connection: any, _keyType: any, _keys: any, apiCallback: CallbackWithPromise<any>) {
          apiCallback(null, { coordinators: [{ key: groupId, nodeId: 1 }] })
        })
        return true
      }

      if (name === 'OffsetFetch') {
        callback(null, offsetFetchV9.api)
        return true
      }

      if (name === 'ConsumerGroupHeartbeat') {
        callback(null, consumerGroupHeartbeatV1.api)
        return true
      }

      callback(new Error(`Unexpected API ${name}`), undefined)
      return true
    }
  )

  mockAPI(
    consumer[kConnections],
    apiKey => apiKey === offsetFetchV9.api.key || apiKey === consumerGroupHeartbeatV1.api.key,
    null,
    null,
    (_original, apiKey, _apiVersion, payload, _responseParser, _requestTags, _responseTags, callback) => {
      if (apiKey === consumerGroupHeartbeatV1.api.key) {
        heartbeatCalls++
        const reader = Reader.from(payload())
        reader.readString()
        reader.readString()
        reader.readInt32()
        reader.readNullableString()
        heartbeatRackId = reader.readNullableString()
        callback(null, { memberId: 'test-member', memberEpoch: 2, heartbeatIntervalMs: 0 })
        return true
      }

      if (apiKey === offsetFetchV9.api.key) {
        offsetFetchCalls++

        if (offsetFetchCalls === 1) {
          callback(new ProtocolError('STALE_MEMBER_EPOCH'), undefined)
          return true
        }

        callback(null, {
          groups: [
            {
              topics: [
                {
                  name: topic,
                  partitions: [
                    { partitionIndex: 0, committedOffset: 90n },
                    { partitionIndex: 1, committedOffset: 91n }
                  ]
                }
              ]
            }
          ]
        })
        return true
      }

      return false
    }
  )

  const committed = await consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0, 1] }] })

  deepStrictEqual(committed.get(topic), [90n, 91n])
  strictEqual(offsetFetchCalls, 2)
  strictEqual(heartbeatCalls, 1)
  strictEqual(heartbeatRackId, clientRack)
  strictEqual(consumer.memberEpoch, 2)
})

test('listCommittedOffsets should handle unavailable API errors', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true, 2)

  // First join the group
  await consumer.joinGroup()

  mockUnavailableAPI(consumer, 'OffsetFetch')

  try {
    await consumer.listCommittedOffsets({
      topics: [{ topic, partitions: [0, 1] }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UnsupportedApiError, true)
    strictEqual(error.message.includes('Unsupported API OffsetFetch.'), true)
  }
})

test('getLag should return the consumer lag', async t => {
  const topic = await createTopic(t, true, 3)
  const groupId = createGroupId()

  // We have 15 messages, 5 in each partition
  const messages = Array.from({ length: 15 }, (_, i) => ({
    topic,
    key: `key-${i}`,
    value: `value-${i}`,
    headers: { [`headerKey-${i}`]: `headerValue-${i}` },
    partition: i % 3
  }))

  await produceTestMessages({ t, messages, acks: ProduceAcks.ALL })

  // Create three consumers and join the group
  const consumer1 = createConsumer(t, { groupId })
  const consumer2 = createConsumer(t, { groupId })
  const consumer3 = createConsumer(t, { groupId })
  const consumers = [consumer1, consumer2, consumer3]

  await Promise.all(consumers.map(consumer => consumer.topics.trackAll(topic)))

  await consumer1.joinGroup()

  const consumer1Rejoined = once(consumer1, 'consumer:group:join')
  await consumer2.joinGroup()
  await consumer1Rejoined

  const consumersRejoined = [consumer1, consumer2].map(consumer => once(consumer, 'consumer:group:join'))
  await consumer3.joinGroup()
  await Promise.all(consumersRejoined)

  strictEqual(new Set(consumers.map(consumer => consumer.generationId)).size, 1)
  deepStrictEqual(
    consumers
      .flatMap(consumer => consumer.assignments!.find(assignment => assignment.topic === topic)!.partitions)
      .sort((a, b) => a - b),
    [0, 1, 2]
  )

  // joinGroup resolves once a consumer synced, but the consumers that joined earlier only rejoin
  // after their next heartbeat, so the group rebalances again behind this await. Capturing an
  // assignment before it settles picks a partition that a later rebalance can take away.
  async function waitForOnePartitionEach (): Promise<void> {
    let assigned: number[][] = []

    for (let i = 0; i < 100; i++) {
      assigned = consumers.map(consumer => consumer.assignments?.find(a => a.topic === topic)?.partitions ?? [])

      if (assigned.every(partitions => partitions.length === 1) && new Set(assigned.flat()).size === 3) {
        return
      }

      await sleep(50)
    }

    throw new Error(`The group never settled on one partition per consumer, got ${JSON.stringify(assigned)}.`)
  }

  // A group join clears the committed offsets a stream reports, and getLag reads exactly those, so
  // a partition whose offset has not been republished yet reads as unassigned.
  async function waitForCommittedOffset (
    stream: MessagesStream<Buffer, Buffer, Buffer, Buffer>,
    partition: number
  ): Promise<void> {
    const key = `${topic}:${partition}`

    for (let i = 0; i < 100 && !stream.offsetsCommitted.has(key); i++) {
      await sleep(50)
    }

    ok(stream.offsetsCommitted.has(key), `No committed offset for partition ${partition}.`)
  }

  await waitForOnePartitionEach()

  async function setup (
    consumer: Consumer,
    offset: bigint
  ): Promise<[number, MessagesStream<Buffer, Buffer, Buffer, Buffer>]> {
    const assignment = consumer.assignments!.find(assignment => assignment.topic === topic)!
    const partition = assignment.partitions[0]

    const stream = await consumer.consume({
      topics: [topic],
      autocommit: false,
      mode: MessagesStreamModes.MANUAL,
      offsets: [{ topic, partition, offset }],
      maxWaitTime: 1000,
      maxBytes: 10
    })

    await waitForCommittedOffset(stream, partition)

    return [partition, stream]
  }

  // Create one stream for each consumer
  const [consumerPartition1, stream1] = await setup(consumer1, 1n)
  const [consumerPartition2, stream2] = await setup(consumer2, 2n)
  const [consumerPartition3, stream3] = await setup(consumer3, 3n)

  try {
    // Creating the later streams can have triggered another join, so recheck before reading the lag.
    await waitForCommittedOffset(stream1, consumerPartition1)
    await waitForCommittedOffset(stream2, consumerPartition2)
    await waitForCommittedOffset(stream3, consumerPartition3)

    const lag1 = (await consumer1.getLag({ topics: [topic] })).get(topic)!
    const lag2 = (await consumer2.getLag({ topics: [topic] })).get(topic)!
    const lag3 = (await consumer3.getLag({ topics: [topic] })).get(topic)!

    deepStrictEqual(lag1[consumerPartition1], 4n)
    deepStrictEqual(lag1[(consumerPartition1 + 1) % 3], -1n)
    deepStrictEqual(lag1[(consumerPartition1 + 2) % 3], -1n)

    deepStrictEqual(lag2[consumerPartition2], 3n)
    deepStrictEqual(lag2[(consumerPartition2 + 1) % 3], -1n)
    deepStrictEqual(lag2[(consumerPartition2 + 2) % 3], -1n)

    deepStrictEqual(lag3[consumerPartition3], 2n)
    deepStrictEqual(lag3[(consumerPartition3 + 1) % 3], -1n)
    deepStrictEqual(lag3[(consumerPartition3 + 2) % 3], -1n)
  } finally {
    await Promise.all([stream1.close(), stream2.close(), stream3.close()])
  }
})

test('getLag should reflect successful manual commits for streams with the partition', async t => {
  const topic = await createTopic(t, true)
  const otherTopic = await createTopic(t, true)
  const consumer = createConsumer(t)

  await produceTestMessages({
    t,
    messages: Array.from({ length: 3 }, (_, i) => ({ topic, key: `key-${i}`, value: `value-${i}` }))
  })

  const streams: MessagesStream<Buffer, Buffer, Buffer, Buffer>[] = []
  for (let i = 0; i < 2; i++) {
    streams.push(
      await consumer.consume({
        topics: [topic],
        autocommit: false,
        mode: MessagesStreamModes.MANUAL,
        offsets: [{ topic, partition: 0, offset: 0n }],
        maxWaitTime: 1000
      })
    )
  }
  const key = `${topic}:0`

  try {
    await waitFor(
      () => {
        for (const stream of streams) {
          strictEqual(stream.offsetsCommitted.get(key), 0n)
        }
      },
      { interval: 50, timeout: 5000 }
    )

    deepStrictEqual((await consumer.getLag({ topics: [topic] })).get(topic), [3n])

    await consumer.commit({ offsets: [{ topic, partition: 0, offset: 2n, leaderEpoch: 0 }] })
    for (const stream of streams) {
      strictEqual(stream.offsetsCommitted.get(key), 2n)
    }
    deepStrictEqual((await consumer.getLag({ topics: [topic] })).get(topic), [1n])

    // A commit for a topic without a stream must not make its lag look assigned.
    await consumer.commit({ offsets: [{ topic: otherTopic, partition: 0, offset: 1n, leaderEpoch: 0 }] })
    deepStrictEqual((await consumer.getLag({ topics: [otherTopic] })).get(otherTopic), [-1n])

    // Neither an older successful commit nor a failed commit can advance the local high-water mark.
    await consumer.commit({ offsets: [{ topic, partition: 0, offset: 1n, leaderEpoch: 0 }] })
    mockMethod(consumer, kGetApi)
    await rejects(consumer.commit({ offsets: [{ topic, partition: 0, offset: 3n, leaderEpoch: 0 }] }))
    for (const stream of streams) {
      strictEqual(stream.offsetsCommitted.get(key), 2n)
    }
    deepStrictEqual((await consumer.getLag({ topics: [topic] })).get(topic), [1n])
  } finally {
    await Promise.all(streams.map(stream => stream.close()))
  }
})

test('getLag should allow to filter out topics and partitions', async t => {
  const topic = await createTopic(t, true, 3)
  const consumer = createConsumer(t)

  const stream = await consumer.consume({
    topics: [topic],
    autocommit: true,
    mode: 'earliest',
    maxWaitTime: 1000,
    maxBytes: 10
  })

  // Wait for the topics to be fetched
  await once(stream, 'offsets')

  await new Promise<void>((resolve, reject) => {
    consumer.getLag({ topics: [topic], partitions: { [topic]: [0, 2] } }, (err, offsets) => {
      if (err) {
        reject(err)
        return
      }

      deepStrictEqual(offsets, new Map([[topic, [0n, -2n, 0n]]]))
      resolve()
    })
  })
})

test('getLag should support both promise and callback API', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true)

  // Test callback API
  await new Promise<void>((resolve, reject) => {
    consumer.getLag({ topics: [topic] }, (err, offsets) => {
      if (err) {
        reject(err)
        return
      }

      // Verify structure
      strictEqual(offsets instanceof Map, true, 'Should return a Map of offsets')
      strictEqual(offsets!.has(topic), true, 'Should contain the requested topic')

      // Now test the promise API
      consumer
        .listOffsets({ topics: [topic] })
        .then(promiseOffsets => {
          strictEqual(promiseOffsets instanceof Map, true, 'Promise API should return a Map of offsets')
          strictEqual(promiseOffsets.has(topic), true, 'Promise result should contain the requested topic')
          resolve()
        })
        .catch(reject)
    })
  })
})

test('getLag should fail when consumer is closed', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true)

  // Close the consumer first
  await consumer.close()

  // Attempt to list offsets with a closed consumer
  try {
    await consumer.getLag({ topics: [topic] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof NetworkError, true)
    strictEqual(error.message, 'Client is closed.')
  }
})

test('getLag should validate the supplied options', async t => {
  const consumer = createConsumer(t, { strict: true })

  // Test with missing topics
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await consumer.getLag({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid topics type
  try {
    await consumer.getLag({
      // @ts-expect-error - Intentionally passing invalid option
      topics: 'not-an-array'
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('topics'), true)
  }
})

test('getLag should handle errors from Base.metadata', async t => {
  const consumer = createConsumer(t)

  mockMetadata(consumer)

  // Attempt to list offsets with the mocked error
  try {
    await consumer.getLag({ topics: ['test-topic'] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }
})

test('getLag should handle errors from Connection.get', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true)
  await consumer.metadata({ topics: [topic] })

  mockConnectionPoolGet(consumer[kConnections], 1)

  // Attempt to list offsets with the mocked connection
  try {
    await consumer.getLag({ topics: [topic] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes('Listing offsets failed.'), true)
  }
})

test('getLag should handle unavailable API errors', async t => {
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true)
  await consumer.metadata({ topics: [topic] })

  mockUnavailableAPI(consumer, 'ListOffsets')

  try {
    await consumer.getLag({ topics: [topic] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.errors[0].message.includes('Unsupported API ListOffsets.'), true)
  }
})

test('startLagMonitoring should regularly check consumer lag', async t => {
  const topic = await createTopic(t, true, 3)
  const consumer = createConsumer(t)
  const { promise, resolve } = Promise.withResolvers<Offsets[]>()
  const lagsViaEvent: Offsets[] = []
  const lagsViaChannel: Offsets[] = []

  function onLag ({ lag }: { lag: Offsets }) {
    lagsViaChannel.push(lag)
  }

  subscribe(consumerLagChannel.name, onLag as ChannelListener)

  consumer.on('consumer:lag', lag => {
    lagsViaEvent.push(lag)

    if (lagsViaEvent.length === 2) {
      resolve(lagsViaEvent)
    }
  })

  const stream = await consumer.consume({
    topics: [topic],
    autocommit: true,
    mode: 'earliest',
    maxWaitTime: 1000,
    maxBytes: 10
  })

  // getLag reports -1n for partitions without a committed offset. Start monitoring only
  // once autocommit has covered all three, otherwise the first reading races the commits.
  while (stream.offsetsCommitted.size < 3) {
    await once(stream, 'offsets')
  }

  consumer.startLagMonitoring({ topics: [topic] }, 1000)

  await promise
  unsubscribe(consumerLagChannel.name, onLag as ChannelListener)

  deepStrictEqual(lagsViaEvent, [new Map([[topic, [0n, 0n, 0n]]]), new Map([[topic, [0n, 0n, 0n]]])])

  consumer.stopLagMonitoring()
})

test('startLagMonitoring should validate the supplied options', async t => {
  const consumer = createConsumer(t, { strict: true })

  // Test with missing topics
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await consumer.startLagMonitoring({}, 1000)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid topics type
  try {
    await consumer.startLagMonitoring(
      {
        // @ts-expect-error - Intentionally passing invalid option
        topics: 'not-an-array'
      },
      1000
    )
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('topics'), true)
  }
})

test('startLagMonitoring should handle errors', async t => {
  const topic = await createTopic(t, true, 3)
  const consumer = createConsumer(t)

  const { promise, resolve } = Promise.withResolvers<UserError>()
  consumer.startLagMonitoring({ topics: ['invalid'] }, 1000)

  consumer.on('consumer:lag:error', error => {
    resolve(error as UserError)
  })

  await consumer.consume({
    topics: [topic],
    autocommit: true,
    mode: 'earliest',
    maxWaitTime: 1000,
    maxBytes: 10
  })

  const error = await promise
  ok(error instanceof UserError)
  ok(error.message.startsWith('Unknown topic '))
})

test('startLagMonitoring should skip checking lag while the consumer is not active', async t => {
  const consumer = createConsumer(t)

  // A freshly created consumer that never joined a group is not active — getLag would only
  // add load to the cluster and compute a meaningless figure against absent assignments.
  strictEqual(consumer.isActive(), false)

  let getLagCalls = 0
  consumer.getLag = ((_options: unknown, callback: CallbackWithPromise<unknown>) => {
    getLagCalls++
    callback(null, new Map())
  }) as typeof consumer.getLag

  consumer.startLagMonitoring({ topics: ['test-topic'] }, 20)
  await new Promise(resolve => setTimeout(resolve, 100))
  consumer.stopLagMonitoring()

  strictEqual(getLagCalls, 0, 'getLag must not be called while the consumer is not active')
})

test('findGroupCoordinator should return the coordinator nodeId and support diagnostic channels', async t => {
  const consumer = createConsumer(t)

  const verifyTracingChannel = createTracingChannelVerifier(consumerGroupChannel, 'client', {
    start (context: ClientDiagnosticEvent) {
      deepStrictEqual(context, {
        client: consumer,
        operation: 'findGroupCoordinator',
        operationId: mockedOperationId
      })
    },
    asyncStart (context: ClientDiagnosticEvent) {
      ok(typeof context.result === 'number')
    },
    error (context: ClientDiagnosticEvent) {
      ok(typeof context === 'undefined')
    }
  })

  // First call - should find the coordinator
  const coordinatorId = await consumer.findGroupCoordinator()

  // Verify the result is a positive number
  strictEqual(typeof coordinatorId, 'number')
  ok(coordinatorId >= 0, 'Coordinator ID should be a non-negative number')

  // Second call - should return the cached coordinator
  const cachedCoordinatorId = await consumer.findGroupCoordinator()

  // Should be the same coordinator ID from the cache
  strictEqual(cachedCoordinatorId, coordinatorId)

  verifyTracingChannel()
})

test('findGroupCoordinator should restore legacy coordinator keys', async t => {
  const consumer = createConsumer(t)
  mockConsumerGroupCoordinator(consumer, 1, undefined, true)

  strictEqual(await consumer.findGroupCoordinator(), 1)
})

test('commit should invalidate cached coordinator on coordinator protocol errors', async t => {
  const consumer = createConsumer(t, { retries: 0 })
  mockConsumerGroupCoordinator(consumer, 1, new ProtocolError('NOT_COORDINATOR'))

  const coordinatorId = await consumer.findGroupCoordinator()

  strictEqual(consumer.coordinatorId, coordinatorId)

  mockConnectionPoolGet(consumer[kConnections], 1, null, {} as any)

  await rejects(
    async () => {
      await consumer.commit({ offsets: [{ topic: 'test-topic', partition: 0, offset: 100n, leaderEpoch: 0 }] })
    },
    () => true
  )

  strictEqual(consumer.coordinatorId, null)
})

test('commit should invalidate cached coordinator on coordinator connection errors', async t => {
  const consumer = createConsumer(t, { retries: 0 })
  mockConsumerGroupCoordinator(consumer, 1)

  const coordinatorId = await consumer.findGroupCoordinator()

  strictEqual(consumer.coordinatorId, coordinatorId)

  mockConnectionPoolGet(consumer[kConnections], 1, new NetworkError('Cannot connect to coordinator.'))

  await rejects(
    async () => {
      await consumer.commit({ offsets: [{ topic: 'test-topic', partition: 0, offset: 100n, leaderEpoch: 0 }] })
    },
    error => {
      strictEqual(error instanceof NetworkError, true)
      return true
    }
  )

  strictEqual(consumer.coordinatorId, null)
})

test('commit should not crash when the error is not a library error', async t => {
  const consumer = createConsumer(t, { retries: 0 })
  // A plain Error has no findBy, so classifying it must degrade instead of throwing a TypeError.
  const plainError = new Error('Connection pool is closed.')
  mockConsumerGroupCoordinator(consumer, 1, plainError)

  const coordinatorId = await consumer.findGroupCoordinator()

  strictEqual(consumer.coordinatorId, coordinatorId)

  await rejects(
    async () => {
      await consumer.commit({ offsets: [{ topic: 'test-topic', partition: 0, offset: 100n, leaderEpoch: 0 }] })
    },
    error => {
      strictEqual(error, plainError)
      return true
    }
  )

  // Nothing could be classified, so the cached coordinator is left alone.
  strictEqual(consumer.coordinatorId, coordinatorId)
})

test('a closed connection pool should surface a library error rather than an uncaught TypeError', async t => {
  const consumer = createConsumer(t, { retries: 0 })
  const topic = await createTopic(t, true)

  // Resolve the coordinator first so the next call asks the pool for a specific broker.
  await consumer.findGroupCoordinator()

  // Close the pool underneath the running client, which is the state the original crash hit.
  await consumer[kConnections].close()

  await rejects(
    async () => {
      await consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] })
    },
    error => {
      ok(GenericError.isGenericError(error as Error))

      const closedPoolError = (error as GenericError).findBy('closed', true)
      ok(closedPoolError)
      strictEqual(closedPoolError.message, 'Connection pool is closed.')
      strictEqual(closedPoolError.code, 'PLT_KFK_NETWORK')
      strictEqual(closedPoolError.canRetry, false)
      return true
    }
  )

  // The closed pool error is a network error, so the cached coordinator is invalidated.
  strictEqual(consumer.coordinatorId, null)
})

test('findGroupCoordinator should support both promise and callback API', t => {
  return new Promise<void>((resolve, reject) => {
    const consumer = createConsumer(t)

    // Use callback API
    consumer.findGroupCoordinator((err, coordinatorId) => {
      if (err) {
        reject(err)
        return
      }

      // Verify the result is a positive number
      strictEqual(typeof coordinatorId, 'number')
      ok(coordinatorId! >= 0, 'Coordinator ID should be a non-negative number')

      // Now try with Promise API to verify both work
      consumer
        .findGroupCoordinator()
        .then(promiseCoordinatorId => {
          // Should be the same coordinator ID from the cache
          strictEqual(promiseCoordinatorId, coordinatorId)
          resolve()
        })
        .catch(reject)
    })
  })
})

test('findGroupCoordinator should fail when consumer is closed', async t => {
  const consumer = createConsumer(t)

  // Close the consumer first
  await consumer.close()

  // Attempt to find coordinator on a closed consumer
  try {
    await consumer.findGroupCoordinator()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof NetworkError, true)
    strictEqual(error.message, 'Client is closed.')
  }
})

test('findGroupCoordinator should handle errors from Connection.getFirstAvailable', async t => {
  const consumer = createConsumer(t)

  mockConnectionPoolGetFirstAvailable(consumer[kConnections])

  // Attempt to find coordinator with the mocked connection
  try {
    await consumer.findGroupCoordinator()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }
})

test('findGroupCoordinator should handle errors from the API', async t => {
  const consumer = createConsumer(t)

  mockAPI(consumer[kConnections], findCoordinatorV6.api.key)

  try {
    await consumer.findGroupCoordinator()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, mockedErrorMessage)
  }
})

test('findGroupCoordinator should handle unavailable API errors', async t => {
  const consumer = createConsumer(t)

  mockUnavailableAPI(consumer, 'FindCoordinator')

  // Attempt to commit with mocked error
  try {
    await consumer.findGroupCoordinator()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UnsupportedApiError, true)
    strictEqual(error.message.includes('Unsupported API FindCoordinator.'), true)
  }
})

test('joinGroup should join the consumer group and return memberId and support diagnostic channels', async t => {
  const consumer = createConsumer(t)

  const verifyJoinTracingChannel = createTracingChannelVerifier(
    consumerGroupChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: consumer,
          operation: 'joinGroup',
          options: {
            heartbeatInterval: 1000,
            protocols: defaultConsumerOptions.protocols,
            sessionTimeout: 6000,
            rebalanceTimeout: 6000
          },
          operationId: mockedOperationId
        })
      },
      asyncStart (context: ClientDiagnosticEvent) {
        ok(typeof context.result === 'string')
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'joinGroup'
  )

  const verifySyncTracingChannel = createTracingChannelVerifier(
    consumerGroupChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: consumer,
          operation: 'syncGroup',
          operationId: mockedOperationId
        })
      },
      asyncStart (context: ClientDiagnosticEvent) {
        deepStrictEqual(context.result, [])
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'syncGroup'
  )

  // Join the group
  const memberId = await consumer.joinGroup()

  // Verify memberId is a non-empty string
  strictEqual(typeof memberId, 'string')
  ok(memberId.length > 0, 'Member ID should be a non-empty string')

  // Verify internal state was updated
  strictEqual(consumer.memberId, memberId)
  strictEqual(consumer.generationId > 0, true, 'Generation ID should be greater than 0')
  ok(Array.isArray(consumer.assignments), 'Assignments should be an array')

  verifyJoinTracingChannel()
  verifySyncTracingChannel()
})

test('joinGroup should use negotiated legacy APIs and continue to SyncGroup', async t => {
  for (const { api, groupInstanceId } of [
    { api: joinGroupV5.api, groupInstanceId: 'test-instance' },
    { api: joinGroupV4.api, groupInstanceId: null },
    { api: joinGroupV3.api, groupInstanceId: null },
    { api: joinGroupV2.api, groupInstanceId: null }
  ]) {
    const version = api.version

    await t.test(`JoinGroup v${version}`, async t => {
      const consumer = createConsumer(t, { groupInstanceId: 'test-instance' })
      let syncGroupCalled = false
      const connection = {
        instanceId: 1,
        send (
          apiKey: number,
          apiVersion: number,
          payload: () => Writer,
          _responseParser: unknown,
          requestHeaderTaggedFields: boolean,
          responseHeaderTaggedFields: boolean,
          callback: CallbackWithPromise<unknown>
        ) {
          if (apiKey === api.key) {
            strictEqual(apiVersion, version)
            strictEqual(requestHeaderTaggedFields, false)
            strictEqual(responseHeaderTaggedFields, false)

            const reader = Reader.from(payload())
            strictEqual(reader.readString(false), consumer.groupId)
            strictEqual(reader.readInt32(), 6000)
            strictEqual(reader.readInt32(), 6000)
            strictEqual(reader.readString(false), '')

            if (version === 5) {
              strictEqual(reader.readNullableString(false), groupInstanceId)
            }

            strictEqual(reader.readString(false), 'consumer')
            const protocols = reader.readArray(
              r => ({ name: r.readString(false), metadata: r.readBytes(false) }),
              false,
              false
            )
            deepStrictEqual(
              protocols.map(protocol => protocol.name),
              defaultConsumerOptions.protocols.map(protocol => protocol.name)
            )
            for (const protocol of protocols) {
              ok(Buffer.isBuffer(protocol.metadata))
            }
            strictEqual(reader.remaining, 0)

            callback(null, {
              throttleTimeMs: 0,
              errorCode: 0,
              generationId: 1,
              protocolType: null,
              protocolName: defaultConsumerOptions.protocols[0].name,
              leader: 'another-member',
              skipAssignment: false,
              memberId: 'test-member',
              members: []
            })
            return
          }

          if (apiKey === syncGroupV5.api.key) {
            syncGroupCalled = true
            callback(null, {
              throttleTimeMs: 0,
              errorCode: 0,
              protocolType: null,
              protocolName: null,
              assignment: Buffer.from([0, 0])
            })
            return
          }

          if (apiKey === leaveGroupV5.api.key) {
            callback(null, {})
            return
          }

          throw new Error(`Unexpected API key ${apiKey}`)
        }
      }

      consumer[kApis] = [
        { apiKey: joinGroupV5.api.key, name: 'JoinGroup', minVersion: version, maxVersion: version },
        { apiKey: syncGroupV5.api.key, name: 'SyncGroup', minVersion: 5, maxVersion: 5 },
        { apiKey: leaveGroupV5.api.key, name: 'LeaveGroup', minVersion: 5, maxVersion: 5 }
      ]

      mockConnectionPoolGet(
        consumer[kConnections],
        () => true,
        null,
        null,
        (_original, _broker, callback) => {
          callback(null, connection as unknown as Connection)
          return true
        }
      )
      mockMetadata(
        consumer,
        () => true,
        null,
        null,
        (_original, _options, callback) => {
          callback(null, { brokers: new Map([[1, broker]]), topics: new Map() })
          return true
        }
      )
      mockMethod(
        consumer,
        kGetApi,
        () => true,
        null,
        null,
        (original, name, callback) => {
          if (name === 'FindCoordinator') {
            const findCoordinator = (
              _connection: Connection,
              _keyType: number,
              _keys: string[],
              apiCallback: Callback<unknown>
            ) => {
              apiCallback(null, { coordinators: [{ key: consumer.groupId, nodeId: 1 }] })
            }
            Object.assign(findCoordinator, { version: 3 })
            callback(null, findCoordinator as unknown as API<FindCoordinatorRequest, FindCoordinatorResponse>)
            return true
          }

          original(name, callback)
          return true
        }
      )

      strictEqual(await consumer.joinGroup(), 'test-member')
      strictEqual(syncGroupCalled, true)
    })
  }
})

test('joinGroup should use negotiated legacy SyncGroup APIs and continue with assignments', async t => {
  for (const version of [3, 2, 1]) {
    await t.test(`SyncGroup v${version}`, async t => {
      const groupInstanceId = 'test-instance'
      const consumer = createConsumer(t, { groupInstanceId })
      const connection = {
        instanceId: 1,
        send (
          apiKey: number,
          apiVersion: number,
          payload: () => Writer,
          _responseParser: unknown,
          requestHeaderTaggedFields: boolean,
          responseHeaderTaggedFields: boolean,
          callback: CallbackWithPromise<unknown>
        ) {
          if (apiKey === joinGroupV5.api.key) {
            callback(null, {
              throttleTimeMs: 0,
              errorCode: 0,
              generationId: 1,
              protocolType: 'ignored-protocol-type',
              protocolName: 'ignored-protocol-name',
              leader: 'another-member',
              skipAssignment: false,
              memberId: 'test-member',
              members: []
            })
            return
          }

          if (apiKey === syncGroupV5.api.key) {
            strictEqual(apiVersion, version)
            strictEqual(requestHeaderTaggedFields, false)
            strictEqual(responseHeaderTaggedFields, false)

            const reader = Reader.from(payload())
            strictEqual(reader.readString(false), consumer.groupId)
            strictEqual(reader.readInt32(), 1)
            strictEqual(reader.readString(false), 'test-member')
            if (version === 3) {
              strictEqual(reader.readNullableString(false), groupInstanceId)
            }
            deepStrictEqual(
              reader.readArray(r => ({ memberId: r.readString(false), assignment: r.readBytes(false) }), false, false),
              []
            )
            strictEqual(reader.remaining, 0)

            callback(null, {
              throttleTimeMs: 0,
              errorCode: 0,
              protocolType: null,
              protocolName: null,
              assignment: Buffer.from([0, 0])
            })
            return
          }

          if (apiKey === leaveGroupV5.api.key) {
            callback(null, {})
            return
          }

          throw new Error(`Unexpected API key ${apiKey}`)
        }
      }

      consumer[kApis] = [
        { apiKey: joinGroupV5.api.key, name: 'JoinGroup', minVersion: 5, maxVersion: 5 },
        { apiKey: syncGroupV5.api.key, name: 'SyncGroup', minVersion: version, maxVersion: version },
        { apiKey: leaveGroupV5.api.key, name: 'LeaveGroup', minVersion: 5, maxVersion: 5 }
      ]

      mockConnectionPoolGet(
        consumer[kConnections],
        () => true,
        null,
        null,
        (_original, _broker, callback) => {
          callback(null, connection as unknown as Connection)
          return true
        }
      )
      mockMetadata(
        consumer,
        () => true,
        null,
        null,
        (_original, _options, callback) => {
          callback(null, { brokers: new Map([[1, broker]]), topics: new Map() })
          return true
        }
      )
      mockMethod(
        consumer,
        kGetApi,
        () => true,
        null,
        null,
        (original, name, callback) => {
          if (name === 'FindCoordinator') {
            const findCoordinator = (
              _connection: Connection,
              _keyType: number,
              _keys: string[],
              apiCallback: Callback<unknown>
            ) => {
              apiCallback(null, { coordinators: [{ key: consumer.groupId, nodeId: 1 }] })
            }
            Object.assign(findCoordinator, { version: 3 })
            callback(null, findCoordinator as unknown as API<FindCoordinatorRequest, FindCoordinatorResponse>)
            return true
          }

          original(name, callback)
          return true
        }
      )

      strictEqual(await consumer.joinGroup(), 'test-member')
      deepStrictEqual(consumer.assignments, [])
    })
  }
})

test('heartbeat should use negotiated legacy APIs and continue the consumer state', async t => {
  for (const api of [heartbeatV3.api, heartbeatV2.api, heartbeatV1.api]) {
    const version = api.version

    await t.test(`Heartbeat v${version}`, async t => {
      const groupInstanceId = 'test-instance'
      const consumer = createConsumer(t, { groupInstanceId, heartbeatInterval: 10 })
      let heartbeatCalls = 0
      const connection = {
        instanceId: 1,
        send (
          apiKey: number,
          apiVersion: number,
          payload: () => Writer,
          _responseParser: unknown,
          requestHeaderTaggedFields: boolean,
          responseHeaderTaggedFields: boolean,
          callback: CallbackWithPromise<unknown>
        ) {
          if (apiKey === joinGroupV5.api.key) {
            callback(null, {
              throttleTimeMs: 0,
              errorCode: 0,
              generationId: 1,
              protocolType: null,
              protocolName: defaultConsumerOptions.protocols[0].name,
              leader: 'another-member',
              skipAssignment: false,
              memberId: 'test-member',
              members: []
            })
            return
          }

          if (apiKey === syncGroupV5.api.key) {
            callback(null, {
              throttleTimeMs: 0,
              errorCode: 0,
              protocolType: null,
              protocolName: null,
              assignment: Buffer.from([0, 0])
            })
            return
          }

          if (apiKey === api.key) {
            heartbeatCalls++
            strictEqual(apiVersion, version)
            strictEqual(requestHeaderTaggedFields, false)
            strictEqual(responseHeaderTaggedFields, false)

            const reader = Reader.from(payload())
            strictEqual(reader.readString(false), consumer.groupId)
            strictEqual(reader.readInt32(), consumer.generationId)
            strictEqual(reader.readString(false), consumer.memberId)
            if (version === 3) {
              strictEqual(reader.readNullableString(false), groupInstanceId)
            }
            strictEqual(reader.remaining, 0)

            callback(null, { throttleTimeMs: 0, errorCode: 0 })
            return
          }

          if (apiKey === leaveGroupV5.api.key) {
            callback(null, {})
            return
          }

          throw new Error(`Unexpected API key ${apiKey}`)
        }
      }

      consumer[kApis] = [
        { apiKey: joinGroupV5.api.key, name: 'JoinGroup', minVersion: 5, maxVersion: 5 },
        { apiKey: syncGroupV5.api.key, name: 'SyncGroup', minVersion: 5, maxVersion: 5 },
        { apiKey: api.key, name: 'Heartbeat', minVersion: version, maxVersion: version },
        { apiKey: leaveGroupV5.api.key, name: 'LeaveGroup', minVersion: 5, maxVersion: 5 }
      ]

      mockConnectionPoolGet(
        consumer[kConnections],
        () => true,
        null,
        null,
        (_original, _broker, callback) => {
          callback(null, connection as unknown as Connection)
          return true
        }
      )
      mockMetadata(
        consumer,
        () => true,
        null,
        null,
        (_original, _options, callback) => {
          callback(null, { brokers: new Map([[1, broker]]), topics: new Map() })
          return true
        }
      )
      mockMethod(
        consumer,
        kGetApi,
        () => true,
        null,
        null,
        (original, name, callback) => {
          if (name === 'FindCoordinator') {
            const findCoordinator = (
              _connection: Connection,
              _keyType: number,
              _keys: string[],
              apiCallback: Callback<unknown>
            ) => {
              apiCallback(null, { coordinators: [{ key: consumer.groupId, nodeId: 1 }] })
            }
            Object.assign(findCoordinator, { version: 3 })
            callback(null, findCoordinator as unknown as API<FindCoordinatorRequest, FindCoordinatorResponse>)
            return true
          }

          original(name, callback)
          return true
        }
      )

      await consumer.joinGroup()
      await once(consumer, 'consumer:heartbeat:end')
      await once(consumer, 'consumer:heartbeat:end')

      strictEqual(heartbeatCalls, 2)
      ok(consumer.lastHeartbeat !== null)
      strictEqual(consumer.memberId, 'test-member')
      strictEqual(consumer.generationId, 1)
    })
  }
})

test('joinGroup should setup assignment for a topic', async t => {
  const topic = await createTopic(t, true, 3)
  const consumer = createConsumer(t)

  await consumer.topics.trackAll(topic)

  await consumer.joinGroup()

  deepStrictEqual(consumer.assignments, [{ topic, partitions: [0, 1, 2] }])
})

test('joinGroup should be no-op in new consumer protocol', async t => {
  await createTopic(t, true, 3)
  const consumer = createConsumer(t, { groupProtocol: 'consumer' })
  await consumer.joinGroup()
  deepStrictEqual(consumer.assignments, null)
})

test('joinGroup should setup assignment with a round robin policy', async t => {
  const topic = await createTopic(t, true, 3)
  const groupId = createGroupId()

  const consumer1 = createConsumer(t, { groupId })
  const consumer2 = createConsumer(t, { groupId })

  await consumer1.topics.trackAll(topic)
  await consumer2.topics.trackAll(topic)

  await consumer1.joinGroup({ protocols: [{ name: 'roundrobin', version: 1, metadata: '123' }] })
  const rejoinPromise = once(consumer1, 'consumer:group:join')
  await consumer2.joinGroup({ protocols: [{ name: 'roundrobin', version: 1, metadata: Buffer.from('123') }] })
  await rejoinPromise

  if (consumer1.assignments![0].partitions.length === 2) {
    deepStrictEqual(consumer1.assignments, [{ topic, partitions: [0, 2] }])
    deepStrictEqual(consumer2.assignments, [{ topic, partitions: [1] }])
  } else {
    deepStrictEqual(consumer1.assignments, [{ topic, partitions: [1] }])
    deepStrictEqual(consumer2.assignments, [{ topic, partitions: [0, 2] }])
  }
})

test('joinGroup should setup assignment with a cooperative sticky policy', async t => {
  const topic = await createTopic(t, true, 4)
  const groupId = createGroupId()
  const protocols = [{ name: COOPERATIVE_STICKY_ASSIGNOR, version: 3 }]

  const consumer1 = createConsumer(t, { groupId, protocols })
  const consumer2 = createConsumer(t, { groupId, protocols })

  await consumer1.topics.trackAll(topic)
  await consumer2.topics.trackAll(topic)

  await consumer1.joinGroup()
  deepStrictEqual(consumer1.assignments, [{ topic, partitions: [0, 1, 2, 3] }])

  const rejoinPromise = once(consumer1, 'consumer:group:join')
  await consumer2.joinGroup()
  await rejoinPromise

  await waitFor(
    () => {
      const assignments1 = consumer1.assignments?.[0]?.partitions ?? []
      const assignments2 = consumer2.assignments?.[0]?.partitions ?? []
      deepStrictEqual(
        [...assignments1, ...assignments2].sort((a, b) => a - b),
        [0, 1, 2, 3]
      )
      strictEqual(assignments1.length, 2)
      strictEqual(assignments2.length, 2)
    },
    { timeout: 10_000 }
  )
})

test('cooperative sticky rebalance should keep consuming after a second member joins', async t => {
  const topic = await createTopic(t, true, 4)
  const groupId = createGroupId()
  const protocols = [{ name: COOPERATIVE_STICKY_ASSIGNOR, version: 3 }]

  await produceTestMessages({
    t,
    messages: Array.from({ length: 8 }, (_, i) => ({
      topic,
      key: `key-${i}`,
      value: `value-${i}`,
      partition: i % 4
    }))
  })

  const consumer1 = createConsumer(t, { groupId, protocols })
  const consumer2 = createConsumer(t, { groupId, protocols })

  await consumer1.topics.trackAll(topic)
  await consumer2.topics.trackAll(topic)
  await consumer1.joinGroup()

  const stream1 = await consumer1.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    autocommit: true,
    maxWaitTime: 2000
  })

  const receivedByMember = new Map<string, Set<string>>([
    ['consumer-1', new Set()],
    ['consumer-2', new Set()]
  ])

  stream1.on('data', message => {
    receivedByMember.get('consumer-1')!.add(`${message.partition}:${message.offset}`)
  })

  await waitFor(() => strictEqual(receivedByMember.get('consumer-1')!.size >= 4, true), { timeout: 15_000 })

  const rejoinPromise = once(consumer1, 'consumer:group:join')
  await consumer2.joinGroup()
  const stream2 = await consumer2.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    autocommit: true,
    maxWaitTime: 2000
  })
  stream2.on('data', message => {
    receivedByMember.get('consumer-2')!.add(`${message.partition}:${message.offset}`)
  })

  await rejoinPromise

  await waitFor(
    () => {
      const assignments1 = consumer1.assignments?.[0]?.partitions ?? []
      const assignments2 = consumer2.assignments?.[0]?.partitions ?? []
      strictEqual(assignments1.length, 2)
      strictEqual(assignments2.length, 2)
      deepStrictEqual(
        [...assignments1, ...assignments2].sort((a, b) => a - b),
        [0, 1, 2, 3]
      )
    },
    { timeout: 15_000 }
  )

  await waitFor(
    () => {
      const total = receivedByMember.get('consumer-1')!.size + receivedByMember.get('consumer-2')!.size
      strictEqual(total >= 8, true)
    },
    { timeout: 20_000 }
  )

  await stream1.close()
  await stream2.close()
})

test('keepPositionsOnRebalance should not deliver again the records of the partitions kept through a cooperative rebalance', async t => {
  const topic = await createTopic(t, true, 4)
  const groupId = createGroupId()
  const protocols = [{ name: COOPERATIVE_STICKY_ASSIGNOR, version: 3 }]
  const streamOptions = {
    topics: [topic],
    mode: MessagesStreamModes.COMMITTED,
    fallbackMode: MessagesStreamFallbackModes.EARLIEST,
    autocommit: false,
    maxWaitTime: 500
  }

  await produceTestMessages({
    t,
    messages: Array.from({ length: 40 }, (_, i) => ({
      topic,
      key: `key-${i}`,
      value: `value-${i}`,
      partition: i % 4
    }))
  })

  const consumer1 = createConsumer(t, { groupId, protocols })
  const consumer2 = createConsumer(t, { groupId, protocols })

  const stream1 = await consumer1.consume({ ...streamOptions, keepPositionsOnRebalance: true })

  // How many times each record reached the first member. Only the first 5 records of each partition are committed.
  const deliveries = new Map<string, number>()
  const commits: (void | Promise<void>)[] = []
  stream1.on('data', message => {
    const key = `${message.partition}:${message.offset}`
    deliveries.set(key, (deliveries.get(key) ?? 0) + 1)

    if (message.offset === 4n && deliveries.get(key) === 1) {
      commits.push(message.commit())
    }
  })

  await waitFor(() => strictEqual(deliveries.size, 40), { timeout: 15_000 })
  await Promise.all(commits)

  // The second member joins, so the first one keeps 2 partitions
  const stream2 = await consumer2.consume(streamOptions)
  stream2.on('data', () => {})

  await waitFor(
    () => {
      strictEqual(consumer1.assignments?.[0]?.partitions.length, 2)
      strictEqual(consumer2.assignments?.[0]?.partitions.length, 2)
    },
    { timeout: 15_000 }
  )

  const kept = consumer1.assignments![0].partitions
  const regained = [0, 1, 2, 3].filter(partition => !kept.includes(partition))

  // The second member leaves, so the first one gets the other 2 partitions back, from their committed offset
  await stream2.close()
  await consumer2.close()

  await waitFor(
    () => {
      for (const partition of regained) {
        for (let offset = 5; offset < 10; offset++) {
          strictEqual(deliveries.get(`${partition}:${offset}`), 2)
        }
      }
    },
    { timeout: 15_000 }
  )

  for (const partition of kept) {
    for (let offset = 0; offset < 10; offset++) {
      strictEqual(deliveries.get(`${partition}:${offset}`), 1)
    }
  }

  await stream1.close()
})

for (const { rebalance, groupOptions, streamOptions, testOptions } of [
  { rebalance: 'cooperative', groupOptions: { protocols: [{ name: COOPERATIVE_STICKY_ASSIGNOR, version: 3 }] } },
  {
    rebalance: 'consumer protocol',
    groupOptions: { groupProtocol: 'consumer' as const },
    testOptions: skipConsumerGroupProtocol
  },
  { rebalance: 'eager', groupOptions: {} },
  {
    rebalance: 'eager with waitForPendingCommitsOnRebalance',
    groupOptions: {},
    streamOptions: { waitForPendingCommitsOnRebalance: true }
  }
]) {
  test(`commitLinger should commit the waiting messages before partitions are revoked (${rebalance})`, testOptions ?? {}, async t => {
    const topic = await createTopic(t, true, 4)
    const groupId = createGroupId()
    const baseStreamOptions = {
      topics: [topic],
      mode: MessagesStreamModes.COMMITTED,
      fallbackMode: MessagesStreamFallbackModes.EARLIEST,
      autocommit: false,
      maxWaitTime: 500
    }

    await produceTestMessages({
      t,
      messages: Array.from({ length: 8 }, (_, i) => ({ topic, key: `key-${i}`, value: `value-${i}`, partition: i % 4 }))
    })

    const consumer1 = createConsumer(t, { groupId, ...groupOptions })
    const consumer2 = createConsumer(t, { groupId, ...groupOptions })

    // The linger is longer than the test, so only the rebalance can send the commits
    const stream1 = await consumer1.consume({ ...baseStreamOptions, ...streamOptions, commitLinger: 600_000 })
    const commits: (void | Promise<void>)[] = []
    stream1.on('data', message => {
      commits.push(message.commit())
    })

    await waitFor(() => strictEqual(commits.length, 8), { timeout: 15_000 })

    const stream2 = await consumer2.consume(baseStreamOptions)
    stream2.on('data', () => {})

    await waitFor(() => strictEqual(consumer2.assignments?.[0]?.partitions.length, 2), { timeout: 15_000 })

    const revoked = consumer2.assignments![0].partitions
    await waitFor(
      async () => {
        const offsets = await consumer1.listCommittedOffsets({ topics: [{ topic, partitions: revoked }] })
        deepStrictEqual(
          revoked.map(partition => offsets.get(topic)![partition]),
          [2n, 2n]
        )
      },
      { timeout: 5_000 }
    )

    await stream2.close()
    await stream1.close()
    await Promise.all(commits)
  })
}

for (const cooperative of [false, true]) {
  test(`manual commits during ${cooperative ? 'cooperative' : 'eager'} revocation`, async t => {
    const topic = await createTopic(t, true, 2)
    const options = {
      groupId: createGroupId(),
      heartbeatInterval: 200,
      rebalanceTimeout: 20000,
      ...(cooperative && { protocols: [{ name: COOPERATIVE_STICKY_ASSIGNOR, version: 3 }] })
    }
    const first = createConsumer(t, options)
    const second = createConsumer(t, options)
    await produceTestMessages({ t, messages: [0, 1].map(partition => ({ topic, partition, value: 'value' })) })
    const stream = await first.consume({
      topics: [topic],
      mode: MessagesStreamModes.EARLIEST,
      batch: true,
      autocommit: false,
      waitForPendingCommitsOnRebalance: true
    })
    const commits: (() => Promise<void> | void)[] = []
    stream.on('data', batch => commits.push(() => batch.commit()))
    await waitFor(() => strictEqual(commits.length, 2))

    await second.topics.trackAll(topic)
    const join = second.joinGroup()
    await waitFor(() => strictEqual(first[kRevokingPartitions]?.size, cooperative ? 1 : 2), { timeout: 10_000 })
    const generation = first.generationId
    if (cooperative) {
      // Hold the commit beyond the 6s session timeout, but within the rebalance deadline.
      await sleep(7000)
      strictEqual(first.generationId, generation)
      strictEqual(first[kRevokingPartitions]?.size, 1)
    }
    await Promise.all(commits.map(commit => commit()))
    await join
    await waitFor(() => strictEqual(second.assignments?.[0]?.partitions.length, 1))
    await stream.close()
  })
}

test('eager revocation should stop waiting for commits in time to rejoin the group', async t => {
  const topic = await createTopic(t, true, 2)
  const options = { groupId: createGroupId(), heartbeatInterval: 200, sessionTimeout: 10000, rebalanceTimeout: 10000 }
  const first = createConsumer(t, options)
  const second = createConsumer(t, options)
  await produceTestMessages({ t, messages: [0, 1].map(partition => ({ topic, partition, value: 'value' })) })
  const stream = await first.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    batch: true,
    autocommit: false,
    waitForPendingCommitsOnRebalance: true
  })

  // The batches are never committed, so the revocation waits until its timeout
  let batches = 0
  stream.on('data', () => batches++)
  await waitFor(() => strictEqual(batches, 2))

  await second.topics.trackAll(topic)
  await second.joinGroup()

  strictEqual(second.assignments?.[0]?.partitions.length, 1)
  await waitFor(() => strictEqual(first.assignments?.[0]?.partitions.length, 1))
  await stream.close()
})

test('cooperative sticky rebalance should autocommit revoked partition offsets before rejoin', async t => {
  const topic = await createTopic(t, true, 4)
  const groupId = createGroupId()
  const protocols = [{ name: COOPERATIVE_STICKY_ASSIGNOR, version: 3 }]

  await produceTestMessages({
    t,
    messages: Array.from({ length: 4 }, (_, i) => ({
      topic,
      key: `key-${i}`,
      value: `value-${i}`,
      partition: i
    }))
  })

  const consumer1 = createConsumer(t, { groupId, protocols })
  await consumer1.topics.trackAll(topic)
  await consumer1.joinGroup()

  const stream1 = await consumer1.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    autocommit: true,
    maxWaitTime: 2000
  })

  let consumed = 0
  const consumedAll = new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('Timed out waiting for messages')), 15_000)
    stream1.on('data', () => {
      consumed++
      if (consumed >= 4) {
        clearTimeout(timer)
        resolve()
      }
    })
  })
  await consumedAll
  strictEqual(consumed, 4)

  const consumer2 = createConsumer(t, { groupId, protocols })
  await consumer2.topics.trackAll(topic)

  const rejoinPromise = once(consumer1, 'consumer:group:join')
  await consumer2.joinGroup()
  await rejoinPromise

  await waitFor(
    () => {
      strictEqual(consumer1.assignments?.[0]?.partitions.length, 2)
      strictEqual(consumer2.assignments?.[0]?.partitions.length, 2)
    },
    { timeout: 15_000 }
  )

  await stream1.close()

  const commits = await consumer1.listCommittedOffsets({
    topics: [{ topic, partitions: [0, 1, 2, 3] }]
  })
  const topicCommits = commits.get(topic)!

  strictEqual(topicCommits[0], 1n)
  strictEqual(topicCommits[1], 1n)
  strictEqual(topicCommits[2], 1n)
  strictEqual(topicCommits[3], 1n)

  await consumer2.leaveGroup()
})

test('cooperative sticky rebalance should continue when autocommit fails', async t => {
  const topic = await createTopic(t, true, 4)
  const groupId = createGroupId()
  const protocols = [{ name: COOPERATIVE_STICKY_ASSIGNOR, version: 3 }]

  await produceTestMessages({
    t,
    messages: Array.from({ length: 4 }, (_, i) => ({
      topic,
      key: `key-${i}`,
      value: `value-${i}`,
      partition: i
    }))
  })

  const consumer1 = createConsumer(t, { groupId, protocols })
  await consumer1.topics.trackAll(topic)
  await consumer1.joinGroup()

  const stream1 = await consumer1.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    autocommit: true,
    maxWaitTime: 2000
  })

  let consumed = 0
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('Timed out waiting for messages')), 15_000)
    stream1.on('data', () => {
      consumed++
      if (consumed >= 4) {
        clearTimeout(timer)
        resolve()
      }
    })
  })

  // Force the very next commit (the one issued during the cooperative revoke) to fail.
  const originalCommit = consumer1.commit.bind(consumer1)
  let commitFailures = 0
  t.mock.method(consumer1, 'commit', (options: any, callback?: any) => {
    if (commitFailures === 0) {
      commitFailures++
      const error = new UserError('Simulated autocommit failure during rebalance.')
      if (typeof callback === 'function') {
        callback(error)
        return
      }
      return Promise.reject(error)
    }
    return originalCommit(options, callback)
  })

  // With `autocommit: true` and no interval, the stream commits after every fetch cycle, so the
  // offsets consumed above are usually already flushed by the time the rebalance starts. The
  // revoke round would then find nothing to commit, never call the mock, and never emit
  // `consumer:group:autocommit:error` — leaving the awaits below hanging. Seed a pending offset
  // so the commit issued during the revoke is guaranteed to happen, and to fail.
  stream1.offsetsToCommit.set(`${topic}:0`, { topic, partition: 0, offset: 1n, leaderEpoch: 0 })

  const autocommitErrorPromise = once(consumer1, 'consumer:group:autocommit:error')
  const consumer2 = createConsumer(t, { groupId, protocols })
  await consumer2.topics.trackAll(topic)

  const rejoinPromise = once(consumer1, 'consumer:group:join')
  await consumer2.joinGroup()
  await rejoinPromise

  // The rebalance must have continued despite the autocommit failure.
  await waitFor(
    () => {
      strictEqual(consumer1.assignments?.[0]?.partitions.length, 2)
      strictEqual(consumer2.assignments?.[0]?.partitions.length, 2)
    },
    { timeout: 15_000 }
  )

  const [{ groupId: payloadGroupId, error: autocommitError }] = (await autocommitErrorPromise) as [
    { groupId: string; error: Error }
  ]
  strictEqual(payloadGroupId, groupId)
  strictEqual(autocommitError instanceof Error, true)
  strictEqual(commitFailures, 1)

  await stream1.close()
  await consumer2.leaveGroup()
})

test('cooperative sticky rebalance should redistribute partitions when a member leaves', async t => {
  const topic = await createTopic(t, true, 6)
  const groupId = createGroupId()
  const protocols = [{ name: COOPERATIVE_STICKY_ASSIGNOR, version: 3 }]

  const consumer1 = createConsumer(t, { groupId, protocols })
  const consumer2 = createConsumer(t, { groupId, protocols })
  const consumer3 = createConsumer(t, { groupId, protocols })

  await consumer1.topics.trackAll(topic)
  await consumer2.topics.trackAll(topic)
  await consumer3.topics.trackAll(topic)

  await consumer1.joinGroup()
  await consumer2.joinGroup()
  await consumer3.joinGroup()

  await waitFor(
    () => {
      const total =
        (consumer1.assignments?.[0]?.partitions.length ?? 0) +
        (consumer2.assignments?.[0]?.partitions.length ?? 0) +
        (consumer3.assignments?.[0]?.partitions.length ?? 0)
      strictEqual(total, 6)
    },
    { timeout: 15_000 }
  )

  const rejoinPromise = once(consumer1, 'consumer:group:join')
  await consumer3.leaveGroup()
  await rejoinPromise

  await waitFor(
    () => {
      strictEqual(consumer1.assignments?.[0]?.partitions.length, 3)
      strictEqual(consumer2.assignments?.[0]?.partitions.length, 3)
    },
    { timeout: 15_000 }
  )
})

test('joinGroup should setup assignment with a custom policy', async t => {
  const topic = await createTopic(t, true, 3)
  const groupId = createGroupId()

  function partitionAssigner (
    _current: string,
    members: Map<string, ExtendedGroupProtocolSubscription>,
    topics: Set<string>,
    metadata: ClusterMetadata
  ): GroupPartitionsAssignments[] {
    const assignments: GroupPartitionsAssignments[] = []

    // Assign all partitions to all members. This is conceptually incorrect, but we just want to test the assigner.
    for (const memberId of members.keys()) {
      const member = { memberId, assignments: new Map() }
      assignments.push(member)

      for (const topic of topics) {
        const partitionsCount = metadata.topics.get(topic)!.partitionsCount

        for (let i = 0; i < partitionsCount; i++) {
          let topicAssignments = member.assignments.get(topic)

          if (!topicAssignments) {
            topicAssignments = { topic, partitions: [] }
            member.assignments.set(topic, topicAssignments)
          }

          topicAssignments?.partitions.push(i)
        }
      }
    }

    return assignments
  }

  const consumer1 = createConsumer(t, { groupId, partitionAssigner })
  const consumer2 = createConsumer(t, { groupId, partitionAssigner })

  await consumer1.topics.trackAll(topic)
  await consumer2.topics.trackAll(topic)

  await consumer1.joinGroup({ protocols: [{ name: 'roundrobin', version: 1, metadata: '123' }] })
  const rejoinPromise = once(consumer1, 'consumer:group:join')
  await consumer2.joinGroup({ protocols: [{ name: 'roundrobin', version: 1, metadata: Buffer.from('123') }] })
  await rejoinPromise

  deepStrictEqual(consumer1.assignments, [{ topic, partitions: [0, 1, 2] }])
  deepStrictEqual(consumer2.assignments, [{ topic, partitions: [0, 1, 2] }])
})

test('joinGroup should invoke a custom assigner for a single member without a topic selector', async t => {
  const topic = await createTopic(t, true, 2)
  let called = false
  const consumer = createConsumer(t, {
    partitionAssigner (current, members, _topics, metadata) {
      called = true
      strictEqual(members.size, 1)
      strictEqual(metadata.topics.get(topic)?.partitionsCount, 2)
      return [{ memberId: current, assignments: new Map([[topic, { topic, partitions: [0] }]]) }]
    }
  })

  await consumer.topics.trackAll(topic)
  await consumer.joinGroup()

  strictEqual(called, true)
  deepStrictEqual(consumer.assignments, [{ topic, partitions: [0] }])
})

test('joinGroup should request only the topics selected by a custom assigner', async t => {
  const leaderTopic = await createTopic(t, true, 1)
  const otherTopic = await createTopic(t, true, 1)
  const groupId = createGroupId()
  const requested: string[][] = []
  const selected: string[][] = []

  const consumer1 = createConsumer(t, {
    groupId,
    partitionAssignerTopicsSelector (leader, members) {
      strictEqual(leader, members.get(leader.memberId))
      selected.push([...members.keys()])
      return leader.topics!
    },
    partitionAssigner (_current, members, _topics, metadata) {
      deepStrictEqual([...metadata.topics.keys()], [leaderTopic])
      return [...members].map(([memberId, member]) => ({
        memberId,
        assignments: new Map([[member.topics![0], { topic: member.topics![0], partitions: [0] }]])
      }))
    }
  })
  const consumer2 = createConsumer(t, { groupId })

  await consumer1.topics.trackAll(leaderTopic)
  await consumer2.topics.trackAll(otherTopic)
  mockMetadata(
    consumer1,
    () => true,
    null,
    null,
    (original, options, callback) => {
      requested.push([...options.topics])
      if (options.topics.includes(otherTopic)) {
        callback(new UserError('Unexpected metadata request for another member.'))
        return true
      }
      original(options, callback)
      return true
    }
  )

  await consumer1.joinGroup()
  const rejoinPromise = once(consumer1, 'consumer:group:join')
  await consumer2.joinGroup()
  await rejoinPromise

  deepStrictEqual(consumer1.assignments, [{ topic: leaderTopic, partitions: [0] }])
  deepStrictEqual(consumer2.assignments, [{ topic: otherTopic, partitions: [0] }])
  ok(selected.some(members => members.length === 2))
  ok(requested.every(topics => !topics.includes(otherTopic)))
})

test('joinGroup should let a custom assigner request no topic metadata', async t => {
  const topic = await createTopic(t, true, 1)
  const consumer = createConsumer(t)
  await consumer.topics.trackAll(topic)

  await consumer.joinGroup({
    partitionAssignerTopicsSelector: () => [],
    partitionAssigner (current, members, _topics, metadata) {
      strictEqual(members.size, 1)
      strictEqual(metadata.topics.size, 0)
      return [{ memberId: current, assignments: new Map([[topic, { topic, partitions: [0] }]]) }]
    }
  })

  deepStrictEqual(consumer.assignments, [{ topic, partitions: [0] }])
})

test('joinGroup should require all member topics when no custom topic selector is supplied', async t => {
  const firstTopic = await createTopic(t, true, 1)
  const secondTopic = await createTopic(t, true, 1)
  const groupId = createGroupId()
  const seen: string[][] = []

  const consumer1 = createConsumer(t, {
    groupId,
    partitionAssigner (_current, members, _topics, metadata) {
      seen.push([...metadata.topics.keys()])
      return [...members.keys()].map(memberId => ({ memberId, assignments: new Map() }))
    }
  })
  const consumer2 = createConsumer(t, { groupId })
  await consumer1.topics.trackAll(firstTopic)
  await consumer2.topics.trackAll(secondTopic)

  await consumer1.joinGroup()
  const rejoinPromise = once(consumer1, 'consumer:group:join')
  await consumer2.joinGroup()
  await rejoinPromise

  ok(seen.some(topics => topics.includes(firstTopic) && topics.includes(secondTopic)))
})

test('joinGroup should ignore a topic selector without a custom assigner', async t => {
  const topic = await createTopic(t, true, 1)
  const consumer = createConsumer(t)
  await consumer.topics.trackAll(topic)

  await consumer.joinGroup({
    partitionAssignerTopicsSelector () {
      throw new Error('The built-in assigner must not call the topic selector.')
    }
  })

  deepStrictEqual(consumer.assignments, [{ topic, partitions: [0] }])
})

test('joinGroup should reject an invalid custom topic selection', async t => {
  const consumer = createConsumer(t)
  await rejects(
    consumer.joinGroup({
      partitionAssigner: () => [],
      // @ts-expect-error - Test the return value at runtime.
      partitionAssignerTopicsSelector: () => 'invalid'
    }),
    { code: 'PLT_KFK_USER', message: 'partitionAssignerTopicsSelector must return an array of topic names.' }
  )
})

test('joinGroup should not fail when the partition assigner misses a member', async t => {
  const topic = await createTopic(t, true, 3)
  const groupId = createGroupId()

  function partitionAssigner (
    _current: string,
    _members: Map<string, ExtendedGroupProtocolSubscription>,
    topics: Set<string>,
    metadata: ClusterMetadata
  ): GroupPartitionsAssignments[] {
    const assignments: GroupPartitionsAssignments[] = []

    // Assign all partitions to only consumer1

    const member = { memberId: consumer1.memberId!, assignments: new Map() }
    assignments.push(member)

    for (const topic of topics) {
      const partitionsCount = metadata.topics.get(topic)!.partitionsCount

      for (let i = 0; i < partitionsCount; i++) {
        let topicAssignments = member.assignments.get(topic)

        if (!topicAssignments) {
          topicAssignments = { topic, partitions: [] }
          member.assignments.set(topic, topicAssignments)
        }

        topicAssignments?.partitions.push(i)
      }
    }

    return assignments
  }

  const consumer1 = createConsumer(t, { groupId, partitionAssigner })
  const consumer2 = createConsumer(t, { groupId, partitionAssigner })

  await consumer1.topics.trackAll(topic)
  await consumer2.topics.trackAll(topic)

  await consumer1.joinGroup({ protocols: [{ name: 'roundrobin', version: 1, metadata: '123' }] })
  const rejoinPromise = once(consumer1, 'consumer:group:join')
  await consumer2.joinGroup({ protocols: [{ name: 'roundrobin', version: 1, metadata: Buffer.from('123') }] })
  await rejoinPromise

  deepStrictEqual(consumer1.assignments, [{ topic, partitions: [0, 1, 2] }])
  deepStrictEqual(consumer2.assignments, [])
})

test('joinGroup should expose protocolsMetadata to the partition assigner', async t => {
  const topic = await createTopic(t, true, 3)
  const groupId = createGroupId()
  const seenUserData: Record<string, number[]>[] = []

  function protocolsMetadata (_protocols: unknown, topics: string[], metadata: ClusterMetadata): Buffer {
    const userData: Record<string, number[]> = {}

    for (const topic of topics) {
      userData[topic] = metadata.topics.get(topic)!.partitions.map((_partition, partitionId) => partitionId)
    }

    return Buffer.from(JSON.stringify(userData), 'utf8')
  }

  function partitionAssigner (
    _current: string,
    members: Map<string, ExtendedGroupProtocolSubscription>,
    topics: Set<string>,
    metadata: ClusterMetadata
  ): GroupPartitionsAssignments[] {
    const assignments: GroupPartitionsAssignments[] = []

    seenUserData.length = 0
    for (const [memberId, member] of members) {
      seenUserData.push(JSON.parse(member.metadata!.toString('utf8')))
      assignments.push({ memberId, assignments: new Map() })
    }

    for (const topic of topics) {
      const partitionsCount = metadata.topics.get(topic)!.partitionsCount

      for (let i = 0; i < partitionsCount; i++) {
        const member = assignments[i % assignments.length]
        let topicAssignments = member.assignments.get(topic)

        if (!topicAssignments) {
          topicAssignments = { topic, partitions: [] }
          member.assignments.set(topic, topicAssignments)
        }

        topicAssignments.partitions.push(i)
      }
    }

    return assignments
  }

  const consumer1 = createConsumer(t, { groupId, partitionAssigner, protocolsMetadata })
  const consumer2 = createConsumer(t, { groupId, partitionAssigner, protocolsMetadata })

  await consumer1.topics.trackAll(topic)
  await consumer2.topics.trackAll(topic)

  await consumer1.joinGroup()
  const rejoinPromise = once(consumer1, 'consumer:group:join')
  await consumer2.joinGroup()
  await rejoinPromise

  deepStrictEqual(seenUserData, [{ [topic]: [0, 1, 2] }, { [topic]: [0, 1, 2] }])
})

test('joinGroup should support callback style protocolsMetadata', async t => {
  const topic = await createTopic(t, true, 3)
  const consumer = createConsumer(t)
  let sawForceUpdate = false

  await consumer.topics.trackAll(topic)

  mockMetadata(consumer, 1, null, null, (original, options, callback) => {
    sawForceUpdate = options.forceUpdate === true
    original(options, callback)
  })

  await consumer.joinGroup({
    protocolsMetadata (_protocols, topics, metadata, callback) {
      strictEqual(topics[0], topic)
      strictEqual(metadata.topics.get(topic)!.partitionsCount, 3)
      callback(null, Buffer.from('callback-metadata'))
      return undefined
    }
  })

  strictEqual(sawForceUpdate, true)
  deepStrictEqual(consumer.assignments, [{ topic, partitions: [0, 1, 2] }])
})

test('joinGroup should support promise style protocolsMetadata', async t => {
  const topic = await createTopic(t, true, 3)
  const consumer = createConsumer(t)

  await consumer.topics.trackAll(topic)

  await consumer.joinGroup({
    async protocolsMetadata (_protocols, topics, metadata, callback) {
      callback(null, Buffer.from('ignored-callback-metadata'))
      strictEqual(topics[0], topic)
      strictEqual(metadata.topics.get(topic)!.partitionsCount, 3)
      return Buffer.from('promise-metadata')
    }
  })

  deepStrictEqual(consumer.assignments, [{ topic, partitions: [0, 1, 2] }])
})

test('joinGroup should fail when protocolsMetadata does not resolve to a buffer', async t => {
  const topic = await createTopic(t, true, 3)
  const consumer = createConsumer(t)

  await consumer.topics.trackAll(topic)

  await rejects(
    consumer.joinGroup({
      protocolsMetadata () {
        return 'not-a-buffer' as any
      }
    }),
    /protocolsMetadata must resolve to a Buffer\./
  )
})

test('joinGroup might receive no assignment', async t => {
  const topic = await createTopic(t, true)
  const groupId = createGroupId()

  const consumer1 = createConsumer(t, { groupId })
  const consumer2 = createConsumer(t, { groupId })

  await consumer1.topics.trackAll(topic)
  await consumer2.topics.trackAll(topic)

  await consumer1.joinGroup()
  const rejoinPromise = once(consumer1, 'consumer:group:join')
  await consumer2.joinGroup()
  await rejoinPromise

  ok(consumer1.assignments!.length === 0 || consumer2.assignments!.length === 0)
})

test('joinGroup should support both promise and callback API', t => {
  return new Promise<void>((resolve, reject) => {
    const consumer = createConsumer(t)

    // Use callback API
    consumer.joinGroup({}, (err, memberId) => {
      if (err) {
        reject(err)
        return
      }

      // Verify the result is a non-empty string
      strictEqual(typeof memberId, 'string')
      ok(memberId!.length > 0, 'Member ID should be a non-empty string')

      // Now try with Promise API to verify both work
      consumer
        .joinGroup()
        .then(promiseMemberId => {
          // Should be the same member ID
          strictEqual(promiseMemberId, memberId)
          resolve()
        })
        .catch(reject)
    })
  })
})

test('joinGroup should fail when consumer is closed', async t => {
  const consumer = createConsumer(t)

  // Close the consumer first
  await consumer.close()

  // Attempt to join group on a closed consumer
  try {
    await consumer.joinGroup()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof NetworkError, true)
    strictEqual(error.message, 'Client is closed.')
  }
})

test('joinGroup should validate the supplied options', async t => {
  const consumer = createConsumer(t, { strict: true })

  await rejects(
    consumer.joinGroup({
      // @ts-expect-error - Intentionally passing an invalid option.
      partitionAssignerTopicsSelector: true
    }),
    { code: 'PLT_KFK_USER' }
  )

  // Test with invalid sessionTimeout
  try {
    await consumer.joinGroup({
      // @ts-expect-error - Intentionally passing invalid option
      sessionTimeout: 'not-a-number'
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message.includes('sessionTimeout'), true)
  }

  // Attempt to join with invalid rebalanceTimeout < sessionTimeout
  try {
    await consumer.joinGroup({
      sessionTimeout: 30000,
      rebalanceTimeout: 20000 // Less than sessionTimeout
    })

    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message, '/options/rebalanceTimeout must be greater than or equal to /options/sessionTimeout.')
  }

  // Attempt to join with invalid heartbeatInterval > sessionTimeout
  try {
    await consumer.joinGroup({
      sessionTimeout: 30000,
      rebalanceTimeout: 60000,
      heartbeatInterval: 40000 // Greater than sessionTimeout
    })

    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message, '/options/heartbeatInterval must be less than or equal to /options/sessionTimeout.')
  }
})

test('joinGroup should provide default values for missing options', async t => {
  const consumer = createConsumer(t, {
    sessionTimeout: 11000,
    rebalanceTimeout: 22000,
    heartbeatInterval: 3000,
    protocols: [{ name: 'default-protocol', version: 1 }]
  })

  // Define a custom set of group options with some values missing
  const groupOptions = {
    sessionTimeout: 10000
    // other options are intentionally omitted to test defaults
  }

  // Join with partial options
  const memberId = await consumer.joinGroup(groupOptions)

  // Just verify join worked and returned valid memberId
  strictEqual(typeof memberId, 'string')
  ok(memberId.length > 0, 'Member ID should be a non-empty string')
})

test('joinGroup should handle errors from Connection.get', async t => {
  const consumer = createConsumer(t)

  mockConnectionPoolGet(consumer[kConnections], 3)

  // Attempt to join group with the mocked error
  try {
    await consumer.joinGroup()
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should contain our mock error message
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }
})

test('joinGroup should handle errors from the API (joinGroup)', async t => {
  const consumer = createConsumer(t)

  mockAPI(consumer[kConnections], joinGroupV9.api.key)

  // Attempt to join group with the mocked error
  try {
    await consumer.joinGroup()
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should contain our mock error message
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }
})

test('joinGroup should handle errors from the API (syncGroup)', async t => {
  const consumer = createConsumer(t)

  mockAPI(consumer[kConnections], syncGroupV5.api.key)

  // Attempt to join group with the mocked error
  try {
    await consumer.joinGroup()
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should contain our mock error message
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }
})

test('joinGroup should handle errors from the API (findCoordinator)', async t => {
  const consumer = createConsumer(t)

  mockAPI(consumer[kConnections], findCoordinatorV6.api.key)

  // Attempt to join group with the mocked error
  try {
    await consumer.joinGroup()
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should contain our mock error message
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }
})

test('joinGroup should handle unavailable API errors (JoinGroup)', async t => {
  const consumer = createConsumer(t)

  mockUnavailableAPI(consumer, 'JoinGroup')

  try {
    await consumer.joinGroup()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UnsupportedApiError, true)
    strictEqual(error.message.includes('Unsupported API JoinGroup.'), true)
  }
})

test('joinGroup should handle unavailable API errors (SyncGroup)', async t => {
  const consumer = createConsumer(t)

  mockUnavailableAPI(consumer, 'SyncGroup')

  try {
    await consumer.joinGroup()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UnsupportedApiError, true)
    strictEqual(error.message.includes('Unsupported API SyncGroup.'), true)
  }
})

test('joinGroup should handle errors from Base.metadata', async t => {
  const consumer = createConsumer(t)

  mockMetadata(consumer, 1)

  // Attempt to join group with the mocked error
  try {
    await consumer.joinGroup()
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should contain our mock error message
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }
})

test('joinGroup should preserve metadata retry errors without appending child messages', async t => {
  const consumer = createConsumer(t)
  const attempts = Array.from({ length: 3 }, () => {
    const cause = new Error('connect ECONNREFUSED 127.0.0.1:9092')
    const connectionError = new NetworkError('Connection to localhost:9092 failed.', { cause })
    return new MultipleErrors('Cannot connect to any broker.', [connectionError])
  })
  const metadataError = new MultipleErrors('metadata failed 3 times.', attempts)

  mockMetadata(consumer, 1, metadataError)

  // Resolve protocol metadata first so the failure does not require a broker connection.
  await rejects(consumer.joinGroup({ protocolsMetadata: () => Buffer.alloc(0) }), error => {
    ok(error instanceof MultipleErrors)
    strictEqual(error, metadataError)
    strictEqual(error.message, 'metadata failed 3 times.')
    strictEqual(error.code, 'PLT_KFK_MULTIPLE')
    strictEqual(error.errors.length, 3)

    for (let index = 0; index < attempts.length; index++) {
      strictEqual(error.errors[index], attempts[index])
      strictEqual(error.errors[index].errors[0].code, 'PLT_KFK_NETWORK')
      strictEqual(error.errors[index].errors[0].cause, attempts[index].errors[0].cause)
    }

    return true
  })
})

test('joinGroup should handle errors from Base.metadata during sync', async t => {
  const topic = await createTopic(t, true, 3)
  const groupId = createGroupId()

  const consumer1 = createConsumer(t, { groupId })
  const consumer2 = createConsumer(t, { groupId })

  await consumer1.topics.trackAll(topic)
  await consumer2.topics.trackAll(topic)

  await consumer1.joinGroup()
  consumer1.on('consumer:group:rebalance', () => {
    mockMetadata(consumer1, 2)
  })

  const errorPromise = once(consumer1, 'error')
  await consumer2.joinGroup()

  const [error] = await errorPromise
  // Error should contain our mock error message
  strictEqual(error instanceof MultipleErrors, true)
  strictEqual(error.message.includes(mockedErrorMessage), true)
})

test('joinGroup should cancel when membership has been cancelled during join', async t => {
  const consumer = createConsumer(t)

  const promise = consumer.joinGroup()
  consumer.leaveGroup()
  deepStrictEqual(await promise, undefined)
})

test('joinGroup should cancel when membership has been cancelled during sync', async t => {
  const consumer = createConsumer(t)

  mockAPI(consumer[kConnections], syncGroupV5.api.key, null, null, (original: Function, ...args: any[]) => {
    consumer.leaveGroup()
    original(...args)
  })

  deepStrictEqual(await consumer.joinGroup(), undefined)
})

test('joinGroup should cancel when membership has been cancelled during metadata-insync', async t => {
  const topic = await createTopic(t, true, 3)
  const groupId = createGroupId()

  const consumer1 = createConsumer(t, { groupId })
  const consumer2 = createConsumer(t, { groupId })

  await consumer1.topics.trackAll(topic)
  await consumer2.topics.trackAll(topic)

  await consumer1.joinGroup()
  consumer1.on('consumer:group:rebalance', () => {
    mockMetadata(consumer1, 2, null, null, (original, ...args) => {
      consumer1.leaveGroup()
      original(...args)
    })
  })

  await consumer2.joinGroup()

  deepStrictEqual(consumer1.assignments, null)
  deepStrictEqual(consumer2.assignments, [{ topic, partitions: [0, 1, 2] }])
})

test('joinGroup should cancel when membership has been cancelled during rejoin (rebalance)', async t => {
  const consumer = createConsumer(t)

  mockAPI(
    consumer[kConnections],
    syncGroupV5.api.key,
    new ProtocolError('REBALANCE_IN_PROGRESS', null, { cancelMembership: true })
  )

  deepStrictEqual(await consumer.joinGroup(), undefined)
})

test('joinGroup should cancel when membership has been cancelled during rejoin (membership expired)', async t => {
  const consumer = createConsumer(t)

  mockAPI(
    consumer[kConnections],
    syncGroupV5.api.key,
    new ProtocolError('UNKNOWN_MEMBER_ID', null, { cancelMembership: true })
  )

  deepStrictEqual(await consumer.joinGroup(), undefined)
})

test('joinGroup should fail with a bounded error rather than retrying forever when the broker keeps requesting a rejoin', async t => {
  const consumer = createConsumer(t, { retries: 1, retryDelay: 0 })

  mockAPI(consumer[kConnections], syncGroupV5.api.key, null, null, (_original: Function, ...args: any[]) => {
    const groupCallback = args.at(-1)
    groupCallback(new ProtocolError('REBALANCE_IN_PROGRESS'))
    return true // Keep mocking: the broker never stops asking for a rejoin
  })

  try {
    await consumer.joinGroup()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'joinGroup failed 2 times.')
  }
})

test('joinGroup should bound retries when JoinGroup keeps requesting a rejoin', async t => {
  const consumer = createConsumer(t, { retries: 1, retryDelay: 0 })

  mockAPI(consumer[kConnections], joinGroupV5.api.key, null, null, (_original: Function, ...args: any[]) => {
    const groupCallback = args.at(-1)
    groupCallback(new ProtocolError('MEMBER_ID_REQUIRED'))
    return true
  })

  await rejects(consumer.joinGroup(), error => {
    ok(error instanceof MultipleErrors)
    strictEqual(error.message, 'joinGroup failed 2 times.')
    return true
  })
})

test('joinGroup should not consume retries for the MEMBER_ID_REQUIRED handshake', async t => {
  let retryDelayCalls = 0
  const consumer = createConsumer(t, {
    retries: 0,
    retryDelay: () => {
      retryDelayCalls++
      return 1000
    }
  })
  let joinGroupCalls = 0

  mockAPI(consumer[kConnections], joinGroupV9.api.key, null, null, (_original: Function, ...args: any[]) => {
    joinGroupCalls++
    const groupCallback = args.at(-1)

    if (joinGroupCalls === 1) {
      groupCallback(new ProtocolError('MEMBER_ID_REQUIRED', null, {}, { memberId: 'assigned-member' }))
      return true
    }

    groupCallback(new ProtocolError('MEMBER_ID_REQUIRED'))
    return true
  })

  await rejects(consumer.joinGroup())
  strictEqual(joinGroupCalls, 2)
  strictEqual(retryDelayCalls, 0)
})

test('leaveGroup should reset group state and leave the consumer group and support diagnostic channels', async t => {
  const consumer = createConsumer(t)

  await consumer.joinGroup()

  const verifyTracingChannel = createTracingChannelVerifier(
    consumerGroupChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: consumer,
          operation: 'leaveGroup',
          force: undefined,
          operationId: mockedOperationId
        })
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'leaveGroup'
  )

  // Verify we're in a group
  strictEqual(typeof consumer.memberId, 'string')
  ok(consumer.memberId!.length > 0, 'Member ID should be a non-empty string')
  strictEqual(consumer.generationId > 0, true, 'Generation ID should be greater than 0')

  // Leave the group
  await consumer.leaveGroup()

  // Verify group state is reset
  strictEqual(consumer.memberId, null, 'Member ID should be reset to null')
  strictEqual(consumer.generationId, 0, 'Generation ID should be reset to 0')

  verifyTracingChannel()
})

test('leaveGroup should support both promise and callback API', t => {
  return new Promise<void>((resolve, reject) => {
    const consumer = createConsumer(t)

    // First join the group
    consumer.joinGroup({}, joinErr => {
      if (joinErr) {
        reject(joinErr)
        return
      }

      // Now test the callback API for leaving
      consumer.leaveGroup(leaveErr => {
        if (leaveErr) {
          reject(leaveErr)
          return
        }

        // Verify state has been reset
        strictEqual(consumer.memberId, null, 'Member ID should be reset to null')
        strictEqual(consumer.generationId, 0, 'Generation ID should be reset to 0')

        // Now test the promise API
        consumer
          .joinGroup()
          .then(() => {
            return consumer.leaveGroup()
          })
          .then(() => {
            // Verify state has been reset again
            strictEqual(consumer.memberId, null, 'Member ID should be reset to null')
            strictEqual(consumer.generationId, 0, 'Generation ID should be reset to 0')
            resolve()
          })
          .catch(reject)
      })
    })
  })
})

test('leaveGroup should be no-op in new consumer protocol', async t => {
  const consumer = createConsumer(t, { groupProtocol: 'consumer' })
  await consumer.joinGroup()
  await consumer.leaveGroup()
})

test('leaveGroup should fail when consumer is closed', async t => {
  const consumer = createConsumer(t)

  // First join the group
  await consumer.joinGroup()

  // Now close the consumer
  await consumer.close()

  // Attempt to leave group on a closed consumer
  try {
    await consumer.leaveGroup()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof NetworkError, true)
    strictEqual(error.message, 'Client is closed.')
  }
})

test('leaveGroup should silently succeed if not in a group', async t => {
  const consumer = createConsumer(t)

  // We haven't joined a group yet, so memberId should be null
  strictEqual(consumer.memberId, null)

  // Leave group should just succeed without errors
  await consumer.leaveGroup()

  // State should remain unchanged
  strictEqual(consumer.memberId, null)
  strictEqual(consumer.generationId, 0)
})

test('leaveGroup should use a negotiated legacy API with one member', async t => {
  const consumer = createConsumer(t)
  consumer.memberId = 'test-member'
  consumer.generationId = 1
  let members: Array<{ memberId: string }> | undefined

  mockConsumerGroupCoordinator(consumer, 1)
  mockMethod(
    consumer,
    kGetApi,
    () => true,
    null,
    null,
    (original, name, callback) => {
      if (name === 'LeaveGroup') {
        const leaveGroup = Object.assign(
          (
            _connection: Connection,
            _groupId: string,
            requestMembers: Array<{ memberId: string }>,
            apiCallback: Callback<unknown>
          ) => {
            members = requestMembers
            apiCallback(null, {})
          },
          { key: 13, version: 1 }
        ) as unknown as API<[string, Array<{ memberId: string }>], unknown>
        callback(null, leaveGroup)
        return true
      }

      original(name, callback)
      return true
    }
  )

  await consumer.leaveGroup()
  deepStrictEqual(members, [{ memberId: 'test-member' }])
})

test('leaveGroup should handle errors from Connection.get', async t => {
  const consumer = createConsumer(t)

  // First join the group
  await consumer.joinGroup()

  mockConnectionPoolGet(consumer[kConnections], 1)

  // Attempt to leave group with the mocked connection
  try {
    await consumer.leaveGroup()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }
})

test('leaveGroup should handle errors from the API', async t => {
  const consumer = createConsumer(t)

  // First join the group
  await consumer.joinGroup()

  mockAPI(consumer[kConnections], leaveGroupV5.api.key)

  // Attempt to leave group with the mocked API
  try {
    await consumer.leaveGroup()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }
})

test('leaveGroup should handle unavailable API errors', async t => {
  const consumer = createConsumer(t)

  mockUnavailableAPI(consumer, 'LeaveGroup')

  await consumer.joinGroup()

  try {
    await consumer.leaveGroup()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UnsupportedApiError, true)
    strictEqual(error.message.includes('Unsupported API LeaveGroup.'), true)
  }
})

test('leaveGroup should handle unknown member errors gracefully', async t => {
  const consumer = createConsumer(t)

  // First join the group
  await consumer.joinGroup()

  mockAPI(consumer[kConnections], leaveGroupV5.api.key, new ProtocolError('UNKNOWN_MEMBER_ID'))

  // This should succeed despite the error because we handle the unknown member case
  await consumer.leaveGroup()

  // State should be reset
  strictEqual(consumer.memberId, null)
  strictEqual(consumer.generationId, 0)
})

test('leaveGroup should fail when consumer is actively consuming messages', async t => {
  const consumer = createConsumer(t)
  await consumer.consume({ topics: [] })

  // Attempt to leave group without force - should fail
  try {
    await consumer.leaveGroup()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message, 'Cannot leave group while consuming messages.')
  }

  // Now try with force=true - should close streams and succeed
  await consumer.leaveGroup(true)

  // State should be reset
  strictEqual(consumer.memberId, null)
  strictEqual(consumer.generationId, 0)
})

test('leaveGroup handle stream closing error', async t => {
  const consumer = createConsumer(t)
  const stream = await consumer.consume({ topics: [] })

  mockMethod(stream, 'close', 1, new UserError('Stream close error'))

  try {
    await consumer.leaveGroup(true)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.errors[0].message, 'Stream close error')
  }
})

test('leaveGroup should ignore closed streams', async t => {
  const consumer = createConsumer(t)
  const stream = await consumer.consume({ topics: [] })

  stream.removeAllListeners('close')

  await stream.close()
  await consumer.leaveGroup()
})

test('#heartbeat should regularly trigger events and support diagnostic channels', async t => {
  const consumer = createConsumer(t)

  const verifyTracingChannel = createTracingChannelVerifier(consumerHeartbeatChannel, 'client', {
    start (context: ClientDiagnosticEvent) {
      deepStrictEqual(context, {
        client: consumer,
        operation: 'heartbeat',
        operationId: mockedOperationId
      })
    },
    error (context: ClientDiagnosticEvent) {
      ok(typeof context === 'undefined')
    }
  })

  await consumer.joinGroup()

  await once(consumer, 'consumer:heartbeat:start')
  await once(consumer, 'consumer:heartbeat:end')

  ok(consumer.lastHeartbeat !== null)
  verifyTracingChannel()
})

test('#heartbeat should handle errors from the API', async t => {
  const consumer = createConsumer(t)

  mockAPI(consumer[kConnections], heartbeatV4.api.key)

  await consumer.joinGroup()

  const [{ error }] = await once(consumer, 'consumer:heartbeat:error')

  // Error should contain our mock error message
  strictEqual(error instanceof MultipleErrors, true)
  strictEqual(error.message.includes(mockedErrorMessage), true)
})

test('#heartbeat should handle unavailable API errors', async t => {
  const consumer = createConsumer(t)

  mockUnavailableAPI(consumer, 'Heartbeat')

  await consumer.joinGroup()

  const [{ error }] = await once(consumer, 'consumer:heartbeat:error')

  strictEqual(error instanceof UnsupportedApiError, true)
  strictEqual(error.message.includes('Unsupported API Heartbeat.'), true)
})

test('#heartbeat should recover after a non-group error', async t => {
  const consumer = createConsumer(t, { heartbeatInterval: 500 })

  await consumer.joinGroup()

  // Fail a single heartbeat, then let the following ones succeed
  mockUnavailableAPI(consumer, 'Heartbeat')

  await once(consumer, 'consumer:heartbeat:error')
  await once(consumer, 'consumer:heartbeat:end')
})

test('#heartbeat should keep scheduling heartbeats while a non-group error persists', async t => {
  const consumer = createConsumer(t, { heartbeatInterval: 500 })

  await consumer.joinGroup()

  mockUnavailableAPI(consumer, 'Heartbeat', false)

  await once(consumer, 'consumer:heartbeat:error')
  await once(consumer, 'consumer:heartbeat:error')
})

test('#heartbeat should emit events when it was cancelled while waiting for API response', async t => {
  const consumer = createConsumer(t)

  consumer.on('consumer:heartbeat:start', () => {
    mockMetadata(consumer, 1, null, null, (original, options, callback) => {
      consumer.leaveGroup(false, () => {})
      original(options, callback)
    })
  })

  await consumer.joinGroup()
  await once(consumer, 'consumer:heartbeat:start')
  await once(consumer, 'consumer:heartbeat:cancel')
})

test('group loss should report failed heartbeat recovery and re-arm after a successful join', async t => {
  const consumer = createConsumer(t, { heartbeatInterval: 300 })
  const losses: ConsumerGroupLostPayload[] = []
  consumer.on('consumer:group:lost', payload => losses.push(payload))
  consumer.on('error', () => {})

  await consumer.joinGroup()
  consumer[kOptions].retries = 0

  for (let episode = 0; episode < 2; episode++) {
    const lost = new Promise<ConsumerGroupLostPayload>(resolve => consumer.once('consumer:group:lost', resolve))
    const failure = new ProtocolError('COORDINATOR_NOT_AVAILABLE')
    mockAPI(consumer[kConnections], joinGroupV9.api.key, failure)
    mockAPI(consumer[kConnections], heartbeatV4.api.key, new ProtocolError('REBALANCE_IN_PROGRESS'))

    const payload = await lost
    strictEqual(payload.groupId, consumer.groupId)
    strictEqual(payload.memberId, consumer.memberId)
    strictEqual(payload.generationId, consumer.generationId)
    strictEqual(payload.operation, 'joinGroup')
    ok(findErrorBy(payload.error, 'apiId', 'COORDINATOR_NOT_AVAILABLE'))
    strictEqual(consumer.isActive(), false)

    // Another failed manual recovery does not start a new membership episode.
    mockUnavailableAPI(consumer, 'JoinGroup')
    await rejects(consumer.joinGroup(), UnsupportedApiError)
    strictEqual(losses.length, episode + 1)

    await consumer.joinGroup()
  }
})

test('group loss should report exhausted rejoin retries once', async t => {
  const consumer = createConsumer(t)
  const losses: ConsumerGroupLostPayload[] = []
  consumer.on('consumer:group:lost', payload => losses.push(payload))
  await consumer.joinGroup()

  consumer[kOptions].retries = 1
  consumer[kOptions].retryDelay = 10
  mockMethod(
    consumer,
    kGetApi,
    () => true,
    null,
    null,
    (original, ...args) => {
      const [name, callback] = args
      if (name === 'JoinGroup') {
        callback(new ProtocolError('UNKNOWN_MEMBER_ID'))
      } else {
        original(...args)
      }
      return true
    }
  )
  await rejects(consumer.joinGroup(), MultipleErrors)

  strictEqual(losses.length, 1)
  strictEqual(losses[0].operation, 'joinGroup')
  ok(losses[0].error instanceof MultipleErrors)
})

test('group loss should report a failed sync during recovery', async t => {
  const consumer = createConsumer(t)
  await consumer.joinGroup()

  const losses: ConsumerGroupLostPayload[] = []
  consumer.on('consumer:group:lost', payload => losses.push(payload))
  mockUnavailableAPI(consumer, 'SyncGroup')
  await rejects(consumer.joinGroup(), UnsupportedApiError)

  strictEqual(losses.length, 1)
  strictEqual(losses[0].operation, 'syncGroup')
  ok(losses[0].error instanceof UnsupportedApiError)
})

test('group loss should not report an initial join failure or voluntary leave', async t => {
  const consumer = createConsumer(t)
  const losses: ConsumerGroupLostPayload[] = []
  consumer.on('consumer:group:lost', payload => losses.push(payload))

  mockUnavailableAPI(consumer, 'JoinGroup')
  await rejects(consumer.joinGroup(), UnsupportedApiError)
  await consumer.joinGroup()
  await consumer.leaveGroup()
  mockUnavailableAPI(consumer, 'JoinGroup')
  await rejects(consumer.joinGroup(), UnsupportedApiError)

  strictEqual(losses.length, 0)
})

// Answers JoinGroup with COORDINATOR_NOT_AVAILABLE while failing() is true, and counts the JoinGroup requests.
function failJoinGroupWhile (consumer: Consumer, failing: () => boolean): { joins: number } {
  const counter = { joins: 0 }

  mockMethod(
    consumer,
    kGetApi,
    () => true,
    null,
    null,
    (original, ...args) => {
      const [name, callback] = args
      if (name === 'JoinGroup') {
        counter.joins++

        if (failing()) {
          callback(new ProtocolError('COORDINATOR_NOT_AVAILABLE'))
          return true
        }
      }

      original(...args)
      return true
    }
  )

  return counter
}

// A heartbeat asks for a rejoin, and the rejoin fails at once, so the membership is lost.
async function loseGroup (consumer: Consumer, failing: () => boolean): Promise<{ joins: number }> {
  await consumer.joinGroup()
  consumer[kOptions].retries = 0

  const counter = failJoinGroupWhile(consumer, failing)
  const lost = once(consumer, 'consumer:group:lost')
  mockAPI(consumer[kConnections], heartbeatV4.api.key, new ProtocolError('REBALANCE_IN_PROGRESS'))
  await lost

  strictEqual(consumer.isActive(), false)
  return counter
}

test('group loss should not join again without groupLostRejoinDelay', async t => {
  const consumer = createConsumer(t, { heartbeatInterval: 300 })
  consumer.on('error', () => {})

  let failing = true
  const counter = await loseGroup(consumer, () => failing)
  failing = false
  await sleep(1000)

  strictEqual(counter.joins, 1)
  strictEqual(consumer.isActive(), false)
})

test('group loss should join again after groupLostRejoinDelay until a join succeeds', async t => {
  const consumer = createConsumer(t, { heartbeatInterval: 300, groupLostRejoinDelay: 200 })
  consumer.on('error', () => {})
  const losses: ConsumerGroupLostPayload[] = []
  consumer.on('consumer:group:lost', payload => losses.push(payload))

  let failing = true
  const counter = await loseGroup(consumer, () => failing)

  // Each failed join is followed by another one, without another consumer:group:lost
  await waitFor(() => ok(counter.joins >= 3), { timeout: 5000 })
  strictEqual(consumer.isActive(), false)
  strictEqual(losses.length, 1)

  failing = false
  await once(consumer, 'consumer:group:join')
  await waitFor(() => strictEqual(consumer.isActive(), true), { timeout: 5000 })

  // Once joined, it stops joining again
  const joins = counter.joins
  await sleep(600)
  strictEqual(counter.joins, joins)
  strictEqual(losses.length, 1)
})

test('group loss should join again after groupLostRejoinDelay on every loss', async t => {
  const consumer = createConsumer(t, { heartbeatInterval: 300, groupLostRejoinDelay: 200 })
  consumer.on('error', () => {})

  for (let episode = 0; episode < 2; episode++) {
    let failing = true
    const counter = await loseGroup(consumer, () => failing)
    failing = false

    await once(consumer, 'consumer:group:join')
    await waitFor(() => strictEqual(consumer.isActive(), true), { timeout: 5000 })
    ok(counter.joins >= 2)
  }
})

test('group loss should not join again after groupLostRejoinDelay once the group is left or the consumer closed', async t => {
  for (const stop of ['leaveGroup', 'close'] as const) {
    const consumer = createConsumer(t, { heartbeatInterval: 300, groupLostRejoinDelay: 300 })
    consumer.on('error', () => {})

    let failing = true
    const counter = await loseGroup(consumer, () => failing)
    failing = false
    if (stop === 'leaveGroup') {
      await consumer.leaveGroup()
    } else {
      await consumer.close(true)
    }
    await sleep(1000)

    strictEqual(counter.joins, 1, stop)
    strictEqual(consumer.isActive(), false, stop)
  }
})

test('a late UNKNOWN_MEMBER_ID from OffsetCommit should preserve the rejoined membership', async t => {
  const topic = await createTopic(t, true)
  const consumer = createConsumer(t, { protocols: [{ name: COOPERATIVE_STICKY_ASSIGNOR, version: 3 }] })
  consumer.topics.track(topic)
  const firstMember = await consumer.joinGroup()

  const request = Promise.withResolvers<() => void>()
  mockAPI(consumer[kConnections], offsetCommitV9.api.key, null, null, (_original, ...args) => {
    request.resolve(() => args.at(-1)(new ProtocolError('UNKNOWN_MEMBER_ID')))
  })
  const commit = consumer.commit({ offsets: [{ topic, partition: 0, offset: 1n, leaderEpoch: -1 }] })
  const reply = await request.promise

  await consumer.leaveGroup()
  const rejoinedMember = await consumer.joinGroup()
  ok(rejoinedMember && rejoinedMember !== firstMember)

  // Inspect the membership before the recovery JoinGroup can replace it or restore assignments.
  mockAPI(consumer[kConnections], joinGroupV9.api.key, null, null, (original, ...args) => {
    strictEqual(consumer.memberId, rejoinedMember)
    deepStrictEqual(consumer.assignments, [{ topic, partitions: [0] }])
    original(...args)
  })
  reply()
  await commit
  strictEqual(consumer.memberId, rejoinedMember)
})

test('group loss should report a failed commit-triggered rejoin', async t => {
  const consumer = createConsumer(t, { autocommit: false, retries: 1 })
  const topic = await createTopic(t, true)
  const stream = await consumer.consume({ topics: [topic] })
  stream.on('error', () => {})

  const losses: ConsumerGroupLostPayload[] = []
  consumer.on('consumer:group:lost', payload => losses.push(payload))
  mockAPI(consumer[kConnections], offsetCommitV9.api.key, new ProtocolError('ILLEGAL_GENERATION'))
  mockUnavailableAPI(consumer, 'JoinGroup')

  await rejects(
    consumer.commit({ offsets: [{ topic, partition: 0, offset: 1n, leaderEpoch: -1 }] }),
    UnsupportedApiError
  )

  strictEqual(losses.length, 1)
  strictEqual(losses[0].operation, 'joinGroup')
  strictEqual(consumer.isActive(), false)
})

test('group loss should report a failed OffsetFetch-triggered rejoin', async t => {
  const consumer = createConsumer(t, { retries: 1 })
  const topic = await createTopic(t)
  await consumer.joinGroup()

  const losses: ConsumerGroupLostPayload[] = []
  consumer.on('consumer:group:lost', payload => losses.push(payload))
  mockAPI(consumer[kConnections], offsetFetchV9.api.key, new ProtocolError('UNKNOWN_MEMBER_ID'))
  mockUnavailableAPI(consumer, 'JoinGroup')

  await rejects(consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] }), UnsupportedApiError)

  strictEqual(losses.length, 1)
  strictEqual(losses[0].operation, 'joinGroup')
  strictEqual(consumer.isActive(), false)
})

test('group loss should not fire during a successful OffsetFetch-triggered rejoin', async t => {
  const consumer = createConsumer(t, { retries: 1 })
  const topic = await createTopic(t)
  await consumer.joinGroup()

  let lost = false
  consumer.on('consumer:group:lost', () => {
    lost = true
  })
  mockAPI(consumer[kConnections], offsetFetchV9.api.key, new ProtocolError('UNKNOWN_MEMBER_ID'))

  await consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] })

  strictEqual(lost, false)
  strictEqual(consumer.isActive(), true)
})

test('group loss and errors should not fire when closing during a rejoin retry delay', async t => {
  const consumer = createConsumer(t, { heartbeatInterval: 300, retries: 1, retryDelay: 10000 })
  let lost = false
  const errors: Error[] = []
  consumer.on('consumer:group:lost', () => {
    lost = true
  })
  consumer.on('error', error => errors.push(error))
  await consumer.joinGroup()

  const retrying = new Promise<void>(resolve => {
    mockAPI(consumer[kConnections], joinGroupV9.api.key, null, null, (_original, ...args) => {
      args.at(-1)(new ProtocolError('UNKNOWN_MEMBER_ID'))
      resolve()
      return false
    })
  })
  mockAPI(consumer[kConnections], heartbeatV4.api.key, new ProtocolError('REBALANCE_IN_PROGRESS'))

  await retrying
  await consumer.close(true)

  strictEqual(lost, false)
  deepStrictEqual(errors, [])
})

test('#heartbeat should emit a stalled event when heartbeats stop succeeding', async t => {
  const consumer = createConsumer(t, { heartbeatInterval: 500, heartbeatStallTimeout: 1000 })

  await consumer.joinGroup()
  await once(consumer, 'consumer:heartbeat:end')

  mockUnavailableAPI(consumer, 'Heartbeat', false)

  const [payload] = await once(consumer, 'consumer:heartbeat:stalled')

  strictEqual(payload.lastError instanceof UnsupportedApiError, true)
  strictEqual(payload.lastError.message.includes('Unsupported API Heartbeat.'), true)
  ok(payload.lastHeartbeat instanceof Date)
  ok(payload.stalledFor >= 900)
})

test('#heartbeat should not emit a stalled event while heartbeats succeed', async t => {
  const consumer = createConsumer(t, { heartbeatInterval: 300, heartbeatStallTimeout: 800 })

  let stalled = false
  consumer.on('consumer:heartbeat:stalled', () => {
    stalled = true
  })

  await consumer.joinGroup()
  await sleep(1600)

  strictEqual(stalled, false)
})

test('#heartbeat should emit a stalled event when a rejoin fails', async t => {
  const consumer = createConsumer(t, { heartbeatInterval: 500, heartbeatStallTimeout: 1000 })

  // A failed rejoin also emits a consumer level error, which would reject events.once
  consumer.on('error', () => {})
  const stalled = new Promise(resolve => {
    consumer.once('consumer:heartbeat:stalled', resolve)
  })

  await consumer.joinGroup()
  await once(consumer, 'consumer:heartbeat:end')

  mockUnavailableAPI(consumer, 'JoinGroup', false)
  mockAPI(consumer[kConnections], heartbeatV4.api.key, new ProtocolError('REBALANCE_IN_PROGRESS'))

  const payload = (await stalled) as ConsumerHeartbeatStalledPayload

  // lastError remains the heartbeat error which triggered the rejoin, not the JoinGroup failure
  ok(findErrorBy(payload.lastError!, 'rebalanceInProgress', true))
  strictEqual(payload.lastError!.message.includes('Unsupported API'), false)
  ok(payload.lastHeartbeat instanceof Date)
  ok(payload.stalledFor >= 900)
})

test('#heartbeat should emit a stalled event when a rejoin retries indefinitely', async t => {
  const consumer = createConsumer(t, {
    heartbeatInterval: 500,
    heartbeatStallTimeout: 1000,
    retries: 100,
    retryDelay: 250
  })

  consumer.on('error', () => {})
  let lost = false
  consumer.on('consumer:group:lost', () => {
    lost = true
  })
  const stalled = new Promise(resolve => {
    consumer.once('consumer:heartbeat:stalled', resolve)
  })

  await consumer.joinGroup()
  await once(consumer, 'consumer:heartbeat:end')

  // Fail every JoinGroup lookup with a retriable error so the rejoin loop never terminates
  mockMethod(
    consumer,
    kGetApi,
    () => true,
    null,
    null,
    (original, ...args) => {
      const [name, callback] = args

      if (name === 'JoinGroup') {
        callback(new MultipleErrors(mockedErrorMessage, [new Error(mockedErrorMessage)], { canRetry: true }))
        return true
      }

      original(...args)
      return true
    }
  )
  mockAPI(consumer[kConnections], heartbeatV4.api.key, new ProtocolError('REBALANCE_IN_PROGRESS'))

  const payload = (await stalled) as ConsumerHeartbeatStalledPayload

  ok(payload.lastError)
  // The rejoin pause is bounded: rebalanceTimeout (6 seconds in these tests) plus the stall timeout
  ok(payload.stalledFor >= 6900)
  strictEqual(lost, false)
})

test('#heartbeat should not emit a stalled event when a rejoin succeeds within the extended window', async t => {
  const consumer = createConsumer(t, { heartbeatInterval: 3000, heartbeatStallTimeout: 300 })

  let stalled = false
  let lost = false
  consumer.on('consumer:group:lost', () => {
    lost = true
  })
  consumer.on('consumer:heartbeat:stalled', () => {
    stalled = true
  })
  consumer.on('error', () => {})

  await consumer.joinGroup()
  await once(consumer, 'consumer:heartbeat:end')

  // Delay the first rejoin attempt so it succeeds close to the rebalance bound
  mockMethod(
    consumer,
    kGetApi,
    () => true,
    null,
    null,
    (original, ...args) => {
      const [name] = args

      if (name === 'JoinGroup') {
        setTimeout(() => original(...args), 4000)
        return false
      }

      original(...args)
      return true
    }
  )
  mockAPI(consumer[kConnections], heartbeatV4.api.key, new ProtocolError('REBALANCE_IN_PROGRESS'))

  await once(consumer, 'consumer:group:join')
  // Cover the rest of the extended window (rejoin entry + rebalanceTimeout + stall timeout)
  await sleep(3500)

  strictEqual(stalled, false)
  strictEqual(lost, false)
})

test('#heartbeat should honor a per-operation heartbeatStallTimeout', async t => {
  const consumer = createConsumer(t, { heartbeatInterval: 500 })

  await consumer.joinGroup({ heartbeatStallTimeout: 1000 })
  await once(consumer, 'consumer:heartbeat:end')

  mockUnavailableAPI(consumer, 'Heartbeat', false)

  const started = Date.now()
  const [payload] = await once(consumer, 'consumer:heartbeat:stalled')

  ok(payload.stalledFor >= 900)
  ok(Date.now() - started < 4000)
})

test('#heartbeat should emit events when it was cancelled while waiting for Heartbeat API response', async t => {
  const consumer = createConsumer(t)

  mockAPI(consumer[kConnections], heartbeatV4.api.key, null, null, (original: Function, ...args: any[]) => {
    consumer.leaveGroup(false, () => {})
    original(...args)
  })

  await consumer.joinGroup()
  await once(consumer, 'consumer:heartbeat:start')
  await once(consumer, 'consumer:heartbeat:cancel')
})

test('metrics should track the number of active consumers', async t => {
  const registry = new Prometheus.Registry()

  const consumer1 = await createConsumer(t, { metrics: { registry, client: Prometheus } })

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeConsumers = metrics.find(m => m.name === 'kafka_consumers')!

    deepStrictEqual(activeConsumers, {
      aggregator: 'sum',
      help: 'Number of active Kafka consumers',
      name: 'kafka_consumers',
      type: 'gauge',
      values: [
        {
          labels: {},
          value: 1
        }
      ]
    })
  }

  const consumer2 = await createConsumer(t, { metrics: { registry, client: Prometheus } })

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeConsumers = metrics.find(m => m.name === 'kafka_consumers')!
    deepStrictEqual(activeConsumers.values[0].value, 2)
  }

  await consumer2.close()

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeConsumers = metrics.find(m => m.name === 'kafka_consumers')!
    deepStrictEqual(activeConsumers.values[0].value, 1)
  }

  await consumer1.close()

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeConsumers = metrics.find(m => m.name === 'kafka_consumers')!
    deepStrictEqual(activeConsumers.values[0].value, 0)
  }
})

test('metrics should track the number of active consumers with different labels', async t => {
  const registry = new Prometheus.Registry()

  const consumer1 = await createConsumer(t, { metrics: { registry, client: Prometheus, labels: { a: 1, b: 2 } } })

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeConsumers = metrics.find(m => m.name === 'kafka_consumers')!

    deepStrictEqual(activeConsumers, {
      aggregator: 'sum',
      help: 'Number of active Kafka consumers',
      name: 'kafka_consumers',
      type: 'gauge',
      values: [
        {
          labels: {
            a: 1,
            b: 2
          },
          value: 1
        }
      ]
    })
  }

  const consumer2 = await createConsumer(t, { metrics: { registry, client: Prometheus, labels: { b: 3, c: 4 } } })

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeConsumers = metrics.find(m => m.name === 'kafka_consumers')!

    deepStrictEqual(activeConsumers, {
      aggregator: 'sum',
      help: 'Number of active Kafka consumers',
      name: 'kafka_consumers',
      type: 'gauge',
      values: [
        {
          labels: {
            a: 1,
            b: 2
          },
          value: 1
        },
        {
          labels: {
            b: 3,
            c: 4
          },
          value: 1
        }
      ]
    })
  }

  await consumer2.close()

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeConsumers = metrics.find(m => m.name === 'kafka_consumers')!

    deepStrictEqual(activeConsumers, {
      aggregator: 'sum',
      help: 'Number of active Kafka consumers',
      name: 'kafka_consumers',
      type: 'gauge',
      values: [
        {
          labels: {
            a: 1,
            b: 2
          },
          value: 1
        },
        {
          labels: {
            b: 3,
            c: 4
          },
          value: 0
        }
      ]
    })
  }

  await consumer1.close()

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeConsumers = metrics.find(m => m.name === 'kafka_consumers')!

    deepStrictEqual(activeConsumers, {
      aggregator: 'sum',
      help: 'Number of active Kafka consumers',
      name: 'kafka_consumers',
      type: 'gauge',
      values: [
        {
          labels: {
            a: 1,
            b: 2
          },
          value: 0
        },
        {
          labels: {
            b: 3,
            c: 4
          },
          value: 0
        }
      ]
    })
  }
})

test('metrics should track the number of active streams', async t => {
  const registry = new Prometheus.Registry()
  const topic = await createTopic(t, true, 3)

  const consumer = await createConsumer(t, { metrics: { registry, client: Prometheus } })

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeConsumers = metrics.find(m => m.name === 'kafka_consumers_streams')!

    deepStrictEqual(activeConsumers, {
      aggregator: 'sum',
      help: 'Number of active Kafka consumers streams',
      name: 'kafka_consumers_streams',
      type: 'gauge',
      values: [
        {
          labels: {},
          value: 0
        }
      ]
    })
  }

  const stream1 = await consumer.consume({ topics: [topic] })
  await consumer.consume({ topics: [topic] })

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeConsumers = metrics.find(m => m.name === 'kafka_consumers_streams')!
    deepStrictEqual(activeConsumers.values[0].value, 2)
  }

  await stream1.close()

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeConsumers = metrics.find(m => m.name === 'kafka_consumers_streams')!
    deepStrictEqual(activeConsumers.values[0].value, 1)
  }

  await consumer.close(true)

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeConsumers = metrics.find(m => m.name === 'kafka_consumers_streams')!
    deepStrictEqual(activeConsumers.values[0].value, 0)
  }
})

test('metrics should track the number of active topics', async t => {
  const registry = new Prometheus.Registry()
  const topic1 = await createTopic(t, true, 3)
  const topic2 = await createTopic(t, true, 3)
  const topic3 = await createTopic(t, true, 3)

  const consumer1 = await createConsumer(t, { metrics: { registry, client: Prometheus } })
  const consumer2 = await createConsumer(t, { metrics: { registry, client: Prometheus } })

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeTopics = metrics.find(m => m.name === 'kafka_consumers_topics')!

    deepStrictEqual(activeTopics, {
      aggregator: 'sum',
      help: 'Number of topics being consumed',
      name: 'kafka_consumers_topics',
      type: 'gauge',
      values: [
        {
          labels: {},
          value: 0
        }
      ]
    })
  }

  await consumer1.consume({ topics: [topic1] })

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeTopics = metrics.find(m => m.name === 'kafka_consumers_topics')!
    deepStrictEqual(activeTopics.values[0].value, 1)
  }

  await consumer1.consume({ topics: [topic2] })

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeTopics = metrics.find(m => m.name === 'kafka_consumers_topics')!
    deepStrictEqual(activeTopics.values[0].value, 2)
  }

  await consumer2.consume({ topics: [topic2, topic3] })

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeTopics = metrics.find(m => m.name === 'kafka_consumers_topics')!
    deepStrictEqual(activeTopics.values[0].value, 4)
  }

  await consumer2.close(true)

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeTopics = metrics.find(m => m.name === 'kafka_consumers_topics')!
    deepStrictEqual(activeTopics.values[0].value, 2)
  }

  await consumer1.close(true)

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeTopics = metrics.find(m => m.name === 'kafka_consumers_topics')!
    deepStrictEqual(activeTopics.values[0].value, 0)
  }
})

test('metrics should track the consumer lag', async t => {
  const registry = new Prometheus.Registry()
  const topic = await createTopic(t, true, 3)
  const consumer = await createConsumer(t, { metrics: { registry, client: Prometheus } })

  {
    const metrics = await registry.getMetricsAsJSON()
    const consumersLags = metrics.find(m => m.name === 'kafka_consumers_lags')!

    deepStrictEqual(
      { ...consumersLags, values: null },
      {
        aggregator: 'sum',
        help: 'Lag of active Kafka consumers',
        name: 'kafka_consumers_lags',
        type: 'histogram',
        values: null
      }
    )
  }
  // We have 15 messages, 5 in each partition
  const messages = Array.from({ length: 15 }, (_, i) => ({
    topic,
    key: `key-${i}`,
    value: `value-${i}`,
    headers: { [`headerKey-${i}`]: `headerValue-${i}` },
    partition: i % 3
  }))

  await produceTestMessages({ t, messages })

  const stream = await consumer.consume({
    topics: [topic],
    autocommit: true,
    mode: 'earliest',
    maxWaitTime: 1000,
    maxBytes: 10
  })

  let fetches = 0
  stream.on('fetch', () => {
    fetches++
    if (fetches === 3) {
      stream.pause()
    }
  })

  const paused = once(stream, 'pause')
  stream.resume()
  await paused
  const lag = await consumer.getLag({ topics: [topic] })

  const expectedSum = Number(lag.get(topic)!.reduce((a: bigint, c: bigint) => a + c, 0n))

  {
    const metrics = await registry.getMetricsAsJSON()
    const consumersLags = metrics.find(m => m.name === 'kafka_consumers_lags')!

    const sum = consumersLags.values.find(
      v => (v as Prometheus.MetricValueWithName<string>).metricName === 'kafka_consumers_lags_sum'
    )!.value
    const count = consumersLags.values.find(
      v => (v as Prometheus.MetricValueWithName<string>).metricName === 'kafka_consumers_lags_count'
    )!.value

    deepStrictEqual(sum, expectedSum)
    deepStrictEqual(count, 3)
  }
})

test('cooperative sticky rebalance should only pause streams subscribed to revoked topics', async t => {
  const topicA = await createTopic(t, true, 4)
  const topicB = await createTopic(t, true, 4)
  const groupId = createGroupId()
  const protocols = [{ name: COOPERATIVE_STICKY_ASSIGNOR, version: 3 }]

  await produceTestMessages({
    t,
    messages: Array.from({ length: 16 }, (_, i) => ({
      topic: topicB,
      key: `key-${i}`,
      value: `value-${i}`,
      partition: i % 4
    }))
  })

  const consumer1 = createConsumer(t, { groupId, protocols })
  await consumer1.topics.trackAll(topicA)
  await consumer1.topics.trackAll(topicB)
  await consumer1.joinGroup()

  const streamA = await consumer1.consume({
    topics: [topicA],
    mode: MessagesStreamModes.EARLIEST,
    autocommit: true,
    maxWaitTime: 2000
  })
  const streamB = await consumer1.consume({
    topics: [topicB],
    mode: MessagesStreamModes.EARLIEST,
    autocommit: true,
    maxWaitTime: 2000
  })

  const streamBMessages: string[] = []
  streamB.on('data', message => {
    streamBMessages.push(message.value.toString())
  })

  await waitFor(() => strictEqual(streamBMessages.length >= 4, true), { timeout: 15_000 })

  // Count the pauses and the flushes of streamB before triggering the cooperative rebalance
  let streamBPauses = 0
  let streamBFlushes = 0
  mockMethod(streamB, 'pause', () => true, null, null, original => {
    streamBPauses++
    original()
    return true
  })
  mockMethod(streamB, kAutocommit, () => true, null, null, (original, ...args) => {
    streamBFlushes++
    original(...args)
    return true
  })

  // consumer2 joins for topicA only — triggers a cooperative revoke of topicA partitions on consumer1.
  // topicB partitions are not revoked, so streamB must not be paused.
  const consumer2 = createConsumer(t, { groupId, protocols })
  await consumer2.topics.trackAll(topicA)

  const rejoinPromise = once(consumer1, 'consumer:group:join')
  await consumer2.joinGroup()
  const streamC = await consumer2.consume({
    topics: [topicA],
    mode: MessagesStreamModes.EARLIEST,
    autocommit: true,
    maxWaitTime: 2000
  })

  await rejoinPromise

  await waitFor(() => {
    const a1 = consumer1.assignments?.find(a => a.topic === topicA)?.partitions.length ?? 0
    const b1 = consumer1.assignments?.find(a => a.topic === topicB)?.partitions.length ?? 0
    const a2 = consumer2.assignments?.find(a => a.topic === topicA)?.partitions.length ?? 0
    strictEqual(a1, 0)
    strictEqual(b1, 4)
    strictEqual(a2, 4)
  }, { timeout: 15_000 })

  // streamB was never paused — only streamA's topic was revoked
  strictEqual(streamBPauses, 0)
  // streamB's offsets were still flushed — generationId changes on rejoin and pending offsets
  // for non-revoked partitions must be committed before that happens to avoid ILLEGAL_GENERATION
  strictEqual(streamBFlushes >= 1, true)

  await streamA.close()
  await streamB.close()
  await streamC.close()
})

test(
  'consumer group protocol rebalance should only pause streams subscribed to revoked topics',
  skipConsumerGroupProtocol,
  async t => {
    const topicA = await createTopic(t, true, 4)
    const topicB = await createTopic(t, true, 4)
    const groupId = createGroupId()

    await produceTestMessages({
      t,
      messages: Array.from({ length: 16 }, (_, i) => ({
        topic: topicB,
        key: `key-${i}`,
        value: `value-${i}`,
        partition: i % 4
      }))
    })

    const consumer1 = createConsumer(t, { groupId, groupProtocol: 'consumer' })
    await consumer1.topics.trackAll(topicA)
    await consumer1.topics.trackAll(topicB)
    await consumer1.joinGroup()

    const streamA = await consumer1.consume({ topics: [topicA], mode: MessagesStreamModes.EARLIEST, maxWaitTime: 2000 })
    const streamB = await consumer1.consume({ topics: [topicB], mode: MessagesStreamModes.EARLIEST, maxWaitTime: 2000 })

    let streamBMessages = 0
    streamB.on('data', () => {
      streamBMessages++
    })

    await waitFor(() => strictEqual(streamBMessages >= 4, true), { timeout: 15_000 })

    let streamBPauses = 0
    let streamBFlushes = 0
    mockMethod(streamB, 'pause', () => true, null, null, original => {
      streamBPauses++
      original()
      return true
    })
    mockMethod(streamB, kAutocommit, () => true, null, null, (original, ...args) => {
      streamBFlushes++
      original(...args)
      return true
    })

    // The coordinator moves partitions of topicA to consumer2, while topicB stays with consumer1
    const consumer2 = createConsumer(t, { groupId, groupProtocol: 'consumer' })
    await consumer2.topics.trackAll(topicA)
    await consumer2.joinGroup()
    const streamC = await consumer2.consume({ topics: [topicA], mode: MessagesStreamModes.EARLIEST, maxWaitTime: 2000 })

    await waitFor(
      () => {
        ok((consumer2.assignments?.find(a => a.topic === topicA)?.partitions.length ?? 0) > 0)
        strictEqual(consumer1.assignments?.find(a => a.topic === topicB)?.partitions.length, 4)
      },
      { timeout: 15_000 }
    )

    strictEqual(streamBPauses, 0)
    ok(streamBFlushes >= 1)

    await streamA.close()
    await streamB.close()
    await streamC.close()
  }
)

for (const recoverFetchErrors of [true, false]) {
  test(`consume should ${recoverFetchErrors ? 'keep' : 'destroy'} the stream when its fetches run out of retries (recoverFetchErrors: ${recoverFetchErrors})`, async t => {
    const topic = await createTopic(t, true)
    const producer = createProducer(t)
    await producer.send({ messages: [{ topic, key: Buffer.from('key'), value: Buffer.from('value') }] })

    const consumer = createConsumer(t, { retries: 1, fetchErrorBackoff: 100, ...(recoverFetchErrors ? { recoverFetchErrors } : {}) })
    const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST })

    // The connections of the stream are refused four times: two fetches of two attempts each
    let refused = 0
    mockConnectionPoolGet(stream[kConnections], () => true, null, null, (_original, _broker, callback) => {
      refused++
      callback(new NetworkError('Connection refused by the test.'))
      return refused < 4
    })

    const fetchErrors: Error[] = []
    stream.on('fetchError', (error: Error) => {
      fetchErrors.push(error)
    })

    if (!recoverFetchErrors) {
      stream.resume()
      const [error] = await once(stream, 'error')
      ok(error instanceof MultipleErrors)
      strictEqual(error.message, 'fetch failed 2 times.')
      strictEqual(stream.destroyed, true)
      strictEqual(fetchErrors.length, 0)
      return
    }

    const [message] = await once(stream, 'data')
    strictEqual(message.value.toString(), 'value')
    strictEqual(refused, 4)
    strictEqual(fetchErrors.length, 2)
    for (const error of fetchErrors) {
      ok(error instanceof MultipleErrors)
      ok(findErrorBy(error, 'code', 'PLT_KFK_NETWORK'))
    }
    strictEqual(stream.destroyed, false)
    await stream.close()
  })
}
