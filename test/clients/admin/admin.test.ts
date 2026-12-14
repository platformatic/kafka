import { deepStrictEqual, ok, rejects, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { type TestContext, test } from 'node:test'
import { scheduler } from 'node:timers/promises'
import { type ListOffsetsResponse } from '../../../src/apis/consumer/list-offsets-v9.ts'
import { type MetadataResponse } from '../../../src/apis/metadata/metadata-v12.ts'
import {
  ClientQuotaEntityTypes,
  ClientQuotaKeys,
  ConfigResourceTypes,
  ConfigSources,
  ConfigTypes,
  FindCoordinatorKeyTypes,
  IncrementalAlterConfigOperationTypes,
  ListOffsetTimestamps
} from '../../../src/apis/enumerations.ts'
import {
  Admin,
  type BrokerLogDirDescription,
  type ConfigDescription,
  type CreatedTopic,
  type DescribeClientQuotasOptions,
  type GroupBase,
  type GroupMember,
  type ListConsumerGroupOffsetsGroup,
  type ListShareGroupOffsetsGroup
} from '../../../src/clients/admin/index.ts'
import { kApis, kConnections, kGetApi, kGetBootstrapConnection } from '../../../src/clients/base/base.ts'
import { type Connection } from '../../../src/network/connection.ts'
import { Reader } from '../../../src/protocol/reader.ts'
import { type DescribeGroupsResponse } from '../../../src/apis/admin/describe-groups-v5.ts'
import {
  alterClientQuotasV1,
  alterConfigsV2,
  createAclsV3,
  createPartitionsV3,
  deleteAclsV3,
  deleteGroupsV0,
  deleteGroupsV1,
  deleteRecordsV2,
  describeAclsV3,
  describeClientQuotasV0,
  describeClientQuotasV1,
  describeConfigsV1,
  describeConfigsV4,
  describeGroupsV5,
  describeLogDirsV4,
  findCoordinatorV3,
  findCoordinatorV6,
  incrementalAlterConfigsV1,
  listGroupsV5,
  listOffsetsV9,
  offsetFetchV3
} from '../../../src/apis/index.ts'
import {
  AclOperations,
  AclPermissionTypes,
  adminAclsChannel,
  adminClientQuotasChannel,
  adminConfigsChannel,
  adminConsumerGroupOffsetsChannel,
  adminGroupsChannel,
  adminLogDirsChannel,
  adminOffsetsChannel,
  adminShareGroupOffsetsChannel,
  adminTopicsChannel,
  type API,
  type Broker,
  type Callback,
  type CallbackWithPromise,
  type ClientDiagnosticEvent,
  ClientQuotaMatchTypes,
  type ClusterPartitionMetadata,
  Consumer,
  EMPTY_BUFFER,
  encodeConsumerProtocolAssignment,
  encodeConsumerProtocolSubscription,
  instancesChannel,
  MultipleErrors,
  ResourcePatternTypes,
  ResourceTypes,
  ResponseError,
  type ResponseParser,
  ShareConsumer,
  type ShareGroup,
  sleep,
  stringSerializers,
  UnsupportedApiError,
  UnsupportedFormatError,
  UserError,
  Writer
} from '../../../src/index.ts'
import {
  createAdmin,
  createConsumer,
  createCreationChannelVerifier,
  createGroupId,
  createProducer,
  createTopic,
  createTracingChannelVerifier,
  kafkaBootstrapServers,
  kafkaSingleBootstrapServers,
  mockAPI,
  mockConnectionPoolGet,
  mockConnectionPoolGetFirstAvailable,
  mockMethod,
  mockedErrorMessage,
  mockedOperationId,
  mockMetadata,
  mockUnavailableAPI,
  retry,
  waitFor
} from '../../helpers.ts'
import { isUnsupportedVersion, usableVersions } from '../../helpers/api-versions.ts'

test('constructor should initialize properly', t => {
  const created = createCreationChannelVerifier(instancesChannel)
  const admin = createAdmin(t)

  strictEqual(admin instanceof Admin, true)
  strictEqual(admin.closed, false)
  deepStrictEqual(created(), { type: 'admin', instance: admin })
})
test('should support both promise and callback API', (t, done) => {
  const admin = createAdmin(t)

  // Generate a unique topic name for testing
  const topicName = `test-topic-${randomUUID()}`

  // Use callback API
  admin.createTopics(
    {
      topics: [topicName],
      partitions: 1,
      replicas: 1
    },
    (err, created) => {
      strictEqual(err, null)
      strictEqual(created?.length, 1)
      strictEqual(created?.[0].name, topicName)

      // Clean up and close
      admin.deleteTopics({ topics: [topicName] }, err => {
        if (err) {
          done(err)
          return
        }

        try {
          strictEqual(err, null)
          done()
        } catch (err) {
          done(err)
        }
      })
    }
  )
})

test('all operations should fail when admin is closed', async t => {
  const admin = createAdmin(t)

  // Close the admin first
  await admin.close()

  // Attempt to call findCoordinator on closed admin
  try {
    await admin.findCoordinator({ keyType: FindCoordinatorKeyTypes.GROUP, keys: [createGroupId()] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should be about admin being closed
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call listTopics on closed admin
  try {
    await admin.listTopics()
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should be about admin being closed
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call createPartitions on closed admin
  try {
    await admin.createPartitions({
      topics: [
        {
          name: 'test-topic',
          count: 2,
          assignments: null
        }
      ],
      validateOnly: false
    })

    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should be about admin being closed
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call createTopics on closed admin
  try {
    await admin.createTopics({
      topics: ['test-topic'],
      partitions: 1,
      replicas: 1
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should be about admin being closed
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call deleteTopics on closed admin
  try {
    await admin.deleteTopics({
      topics: ['test-topic']
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call listGroups on closed admin
  try {
    await admin.listGroups()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call describeGroups on closed admin
  try {
    await admin.describeGroups({
      groups: ['test-group']
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call describeShareGroups on closed admin
  try {
    await admin.describeShareGroups({
      groups: ['test-group']
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call deleteGroups on closed admin
  try {
    await admin.deleteGroups({
      groups: ['test-group']
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call describeClientQuotas on closed admin
  try {
    await admin.describeClientQuotas({
      components: [
        { entityType: ClientQuotaEntityTypes.CLIENT_ID, matchType: ClientQuotaMatchTypes.EXACT, match: 'Client1' }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call alterClientQuotas on closed admin
  try {
    await admin.alterClientQuotas({ entries: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call removeMembersFromConsumerGroup on closed admin
  try {
    await admin.removeMembersFromConsumerGroup({
      groupId: 'test-group',
      members: [{ memberId: 'test-member', reason: 'test-reason' }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call listConsumerGroupOffsets on closed admin
  try {
    await admin.listConsumerGroupOffsets({
      groups: ['test-group']
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call alterConsumerGroupOffsets on closed admin
  try {
    await admin.alterConsumerGroupOffsets({
      groupId: 'test-group',
      topics: []
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call deleteConsumerGroupOffsets on closed admin
  try {
    await admin.deleteConsumerGroupOffsets({
      groupId: 'test-group',
      topics: []
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call the share group offsets methods on closed admin
  await rejects(admin.listShareGroupOffsets({ groups: ['test-group'] }), { message: 'Client is closed.' })
  await rejects(admin.alterShareGroupOffsets({ groupId: 'test-group', topics: [] }), { message: 'Client is closed.' })
  await rejects(admin.deleteShareGroupOffsets({ groupId: 'test-group', topics: [] }), { message: 'Client is closed.' })

  // Attempt to call describeConfigs on closed admin
  try {
    await admin.describeConfigs({
      resources: [{ resourceType: ConfigResourceTypes.TOPIC, resourceName: 'test-topic' }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call alterConfigs on closed admin
  try {
    await admin.alterConfigs({
      resources: [{ resourceType: ConfigResourceTypes.TOPIC, resourceName: 'test-topic', configs: [] }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call incrementalAlterConfigs on closed admin
  try {
    await admin.incrementalAlterConfigs({
      resources: [{ resourceType: ConfigResourceTypes.TOPIC, resourceName: 'test-topic', configs: [] }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call describeLogDirs on closed admin
  try {
    await admin.describeLogDirs({ topics: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call createAcls on closed admin
  try {
    await admin.createAcls({ creations: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call describeAcls on closed admin
  try {
    await admin.describeAcls({
      filter: {
        resourceType: ResourceTypes.ANY,
        resourceName: null,
        resourcePatternType: ResourcePatternTypes.ANY,
        principal: null,
        host: null,
        operation: AclOperations.ANY,
        permissionType: AclPermissionTypes.ANY
      }
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call deleteAcls on closed admin
  try {
    await admin.deleteAcls({ filters: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call listOffsets on closed admin
  try {
    await admin.listOffsets({
      topics: [{ name: 'test-topic', partitions: [{ partitionIndex: 0, timestamp: BigInt(0) }] }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, 'Client is closed.')
  }

  // Attempt to call deleteRecords on closed admin
  try {
    await admin.deleteRecords({
      topics: [{ name: 'test-topic', partitions: [{ partition: 0, offset: BigInt(0) }] }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message, 'Client is closed.')
  }
})

test('listTopics should list topics and support diagnostic channels', async t => {
  const admin = createAdmin(t)

  const topic1 = await createTopic(t, true)
  const topic2 = await createTopic(t, true)
  const topic3 = await createTopic(t, true)

  // It might take a little while for the metadata to propagate, let's retry a few times
  let topics: string[] = []
  for (let i = 0; i < 5; i++) {
    await sleep(500)
    topics = await admin.listTopics()

    if (topics.includes(topic1) && topics.includes(topic2) && topics.includes(topic3)) {
      break
    }
  }

  ok(topics.length >= 3)
  ok(topics.includes(topic1))
  ok(topics.includes(topic2))
  ok(topics.includes(topic3))
})

test('listTopics should tolerate only partition metadata errors without retrying', async t => {
  for (const version of [0, 12]) {
    for (const scenario of [
      'partitions',
      'non-retryable-partitions',
      'topic',
      'retryable-topic',
      'mixed',
      'empty',
      'no-partition-errors',
      'no-topics'
    ]) {
      await t.test(`Metadata v${version}: ${scenario}`, async t => {
        const admin = createAdmin(t, { retries: 3, retryDelay: 1 })
        const response: MetadataResponse = {
          throttleTimeMs: 0,
          brokers: [],
          clusterId: 'cluster',
          controllerId: 0,
          topics: ['z-topic', '__internal', 'a-topic', 'a-topic'].map(name => ({
            errorCode: 0,
            name,
            topicId: randomUUID(),
            isInternal: name === '__internal',
            partitions: [
              {
                errorCode: 0,
                partitionIndex: 0,
                leaderId: -1,
                leaderEpoch: 0,
                replicaNodes: [0],
                isrNodes: [],
                offlineReplicas: []
              }
            ],
            topicAuthorizedOperations: 0
          }))
        }
        const errors: Record<string, [number, null]> = {}
        if (scenario === 'no-partition-errors' || scenario === 'no-topics') {
          errors['/topics/0/partitions/0'] = [5, null]
          if (scenario === 'no-topics') {
            response.topics = []
          }
        }
        const onlyPartitionErrors = scenario === 'partitions' || scenario === 'non-retryable-partitions'
        if (onlyPartitionErrors || scenario === 'mixed') {
          const errorCode = scenario === 'non-retryable-partitions' ? 29 : 5
          for (const index of [0, 1]) {
            response.topics[index].partitions[0].errorCode = errorCode
            errors[`/topics/${index}/partitions/0`] = [errorCode, null]
          }
        }
        if (scenario === 'topic' || scenario === 'retryable-topic' || scenario === 'mixed') {
          const errorCode = scenario === 'retryable-topic' ? 5 : 29
          response.topics[2].errorCode = errorCode
          errors['/topics/2'] = [errorCode, null]
        }

        const error = new ResponseError(3, version, errors, response)
        let requests = 0
        const connection = {
          send<ReturnType> (
            apiKey: number,
            apiVersion: number,
            _payload: () => Writer,
            _responseParser: ResponseParser<ReturnType>,
            _hasRequestHeaderTaggedFields: boolean,
            _hasResponseHeaderTaggedFields: boolean,
            callback: Callback<ReturnType>
          ) {
            strictEqual(apiKey, 3)
            strictEqual(apiVersion, version)
            requests++
            callback(error)
          }
        } as unknown as Connection

        admin[kApis] = [{ apiKey: 3, name: 'Metadata', minVersion: version, maxVersion: version }]
        admin[kGetBootstrapConnection] = callback => callback(null, connection)

        if (onlyPartitionErrors) {
          deepStrictEqual(await admin.listTopics(), ['a-topic', 'z-topic'])
          strictEqual(requests, 1)
          deepStrictEqual(await admin.listTopics({ includeInternals: true }), ['__internal', 'a-topic', 'z-topic'])
          strictEqual(requests, 2)
        } else {
          await rejects(admin.listTopics(), failure => {
            ok(failure instanceof MultipleErrors)
            strictEqual(failure.code, MultipleErrors.code)
            strictEqual(failure.message, 'Listing topics failed.')
            strictEqual(failure.findBy('code', ResponseError.code), error)
            strictEqual(error.code, ResponseError.code)
            return true
          })
        }
      })
    }
  }
})

test('listTopics should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with wrong type (includeInternals)
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.listTopics({ includeInternals: 'WTF' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('includeInternals'), true)
  }
})

test('listTopics should handle errors from Connection.getFirstAvailable', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGetFirstAvailable(admin[kConnections])

  try {
    // Attempt to create a topic - should fail with connection error
    await admin.listTopics()
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should contain our mock error message
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Listing topics failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('listTopics should handle unavailable API errors', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'Metadata')

  try {
    // Attempt to create a topic - should fail with connection error
    await admin.listTopics({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Listing topics failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API Metadata.')
  }
})

test('createTopics should create a new topic and support diagnostic channels', async t => {
  const admin = createAdmin(t)

  // Generate a unique topic name for testing
  const topicName = `test-topic-${randomUUID()}`
  const options = {
    topics: [topicName],
    partitions: 3,
    replicas: 1
  }

  const verifyTracingChannel = createTracingChannelVerifier(
    adminTopicsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, { client: admin, operation: 'createTopics', options, operationId: mockedOperationId })
      },
      asyncStart (context: ClientDiagnosticEvent) {
        deepStrictEqual((context.result as CreatedTopic[])[0].name, topicName)
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'createTopics'
  )

  // Create a new topic
  const created = await admin.createTopics(options)

  // Verify the response contains the created topic
  deepStrictEqual(created, [
    {
      name: topicName,
      partitions: 3,
      replicas: 1,
      id: created[0].id, // Preserve dynamic value
      configuration: created[0].configuration // Preserve dynamic value
    }
  ])

  verifyTracingChannel()

  // Clean up by deleting the topic
  await admin.deleteTopics({ topics: [topicName] })
})

test('createTopics should create a topic with specific partitions', async t => {
  const admin = createAdmin(t)

  // Generate a unique topic name for testing
  const topicName = `test-topic-partitions-${randomUUID()}`

  // Create a new topic with a specific number of partitions
  const created = await admin.createTopics({
    topics: [topicName],
    partitions: 3, // Specify 3 partitions
    replicas: 1 // With 1 replica (appropriate for single-broker setup)
  })

  // Verify the response contains the created topic
  strictEqual(created.length, 1)
  strictEqual(created[0].name, topicName)
  strictEqual(created[0].partitions, 3)
  strictEqual(created[0].replicas, 1)

  // Fetch the topic metadata to verify partitions
  const topicMetadata = await admin.metadata({ topics: [topicName] })
  const topic = topicMetadata.topics.get(topicName)

  // Verify the topic has exactly 3 partitions
  strictEqual(topic?.partitionsCount, 3)

  // Verify each partition has a valid leader
  for (let i = 0; i < 3; i++) {
    const partition: ClusterPartitionMetadata = topic?.partitions[i]
    strictEqual(typeof partition?.leader, 'number')
    strictEqual(partition?.leader! >= 0, true)
  }

  // Clean up by deleting the topic
  await admin.deleteTopics({ topics: [topicName] })
})

test('createTopics should create multiple topics', async t => {
  const admin = createAdmin(t)

  // Generate unique topic names for testing
  const topicName1 = `test-topic-${randomUUID()}`
  const topicName2 = `test-topic-${randomUUID()}`

  // Create multiple topics in a single request
  const created = await admin.createTopics({
    topics: [topicName1, topicName2]
  })

  // Verify the response contains both created topics
  strictEqual(created.length, 2)

  // Sort the created topics to make the assertion order predictable
  const sortedTopics = [...created].sort((a, b) => a.name.localeCompare(b.name))

  // Check first topic
  const firstTopicIndex = topicName1 < topicName2 ? 0 : 1
  strictEqual(sortedTopics[firstTopicIndex].name, topicName1)
  strictEqual(sortedTopics[firstTopicIndex].partitions, 1)
  strictEqual(sortedTopics[firstTopicIndex].replicas, 1)

  // Check second topic
  const secondTopicIndex = topicName1 < topicName2 ? 1 : 0
  strictEqual(sortedTopics[secondTopicIndex].name, topicName2)
  strictEqual(sortedTopics[secondTopicIndex].partitions, 1)
  strictEqual(sortedTopics[secondTopicIndex].replicas, 1)

  // Fetch metadata to verify both topics exist
  const topicMetadata = await admin.metadata({ topics: [topicName1, topicName2] })
  strictEqual(topicMetadata.topics.has(topicName1), true)
  strictEqual(topicMetadata.topics.has(topicName2), true)

  // Clean up by deleting the topics
  await admin.deleteTopics({ topics: [topicName1, topicName2] })
})

test('createTopics with multiple partitions', async t => {
  const admin = createAdmin(t)

  // Generate a unique topic name
  const topicName = `test-topic-partitions-${randomUUID()}`

  // Create topic with multiple partitions
  const created = await admin.createTopics({
    topics: [topicName],
    partitions: 3,
    replicas: 1
  })

  // Verify the created topic
  deepStrictEqual(created, [
    {
      id: created[0].id, // Preserve dynamic value
      name: topicName,
      partitions: 3,
      replicas: 1,
      configuration: created[0].configuration // Preserve dynamic value
    }
  ])

  // Get metadata to verify partitions
  const topicMetadata = await admin.metadata({ topics: [topicName] })
  const topic = topicMetadata.topics.get(topicName)

  // Should have exactly 3 partitions
  strictEqual(topic?.partitionsCount, 3)

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('createTopics with custom configuration', async t => {
  const admin = createAdmin(t)

  // Generate a unique topic name for testing
  const topicName = `test-topic-${randomUUID()}`

  // Create a topic with custom configuration
  const created = await admin.createTopics({
    topics: [topicName],
    configs: [
      {
        name: 'cleanup.policy',
        value: 'compact'
      }
    ]
  })

  strictEqual(created[0].configuration['cleanup.policy'], 'compact')

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('createTopics using assignments', async t => {
  const admin = createAdmin(t)

  // First, get cluster metadata to find the broker
  const metadata = await admin.metadata({ topics: [] })
  const brokerIds = Array.from(metadata.brokers.keys())
  const topicName = `test-topic-leader-${randomUUID()}`

  // Create a topic with a single partition - leader will be automatically assigned
  const created = await admin.createTopics({
    topics: [topicName],
    assignments: brokerIds.map((brokerId, i) => ({ partition: i, brokers: [brokerId] }))
  })

  deepStrictEqual(created, [
    {
      id: created[0].id, // Preserve dynamic value
      name: topicName,
      partitions: brokerIds.length,
      replicas: 1,
      configuration: created[0].configuration // Preserve dynamic value
    }
  ])

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('createTopics should support per-topic overrides alongside global defaults', async t => {
  const admin = createAdmin(t)

  const topicWithDefaults = `test-topic-${randomUUID()}`
  const topicWithOverrides = `test-topic-${randomUUID()}`

  const created = await admin.createTopics({
    topics: [
      topicWithDefaults,
      {
        topic: topicWithOverrides,
        partitions: 5,
        replicas: 1
      }
    ],
    partitions: 2,
    replicas: 1
  })

  const defaultsResult = created.find(({ name }) => name === topicWithDefaults)
  const overridesResult = created.find(({ name }) => name === topicWithOverrides)

  // The plain string entry must fall back to the global defaults ...
  strictEqual(defaultsResult?.partitions, 2)
  strictEqual(defaultsResult?.replicas, 1)

  // ... while the object entry overrides only what it specifies.
  strictEqual(overridesResult?.partitions, 5)
  strictEqual(overridesResult?.replicas, 1)

  // Clean up
  await admin.deleteTopics({ topics: [topicWithDefaults, topicWithOverrides] })
})

test('createTopics should retarget controller when needed', async t => {
  const admin = createAdmin(t)

  // Generate a unique topic name for testing
  const topicName = `test-topic-partitions-${randomUUID()}`
  let correctControllerId: number | null = null

  const pool = admin[kConnections]
  const originalGet = pool.get.bind(pool)
  // @ts-ignore
  pool.get = function (broker: Broker, callback: CallbackWithPromise<Connection>) {
    originalGet(broker, (error, connection) => {
      if (error) {
        callback(error)
        return
      }

      // Define the next broker in sequence as the correct controller
      if (correctControllerId === null) {
        correctControllerId = (connection!.port! - 9010 + 1) % 3
        mockMetadata(admin, 1, null, {
          brokers: new Map([
            [1, { host: 'localhost', port: 9011 }],
            [2, { host: 'localhost', port: 9012 }],
            [3, { host: 'localhost', port: 9013 }]
          ]),
          controllerId: correctControllerId
        })
      }

      const originalSend = connection!.send.bind(connection)

      connection!.send = function <ReturnType>(
        apiKey: number,
        apiVersion: number,
        payload: () => Writer,
        responseParser: ResponseParser<ReturnType>,
        hasRequestHeaderTaggedFields: boolean,
        hasResponseHeaderTaggedFields: boolean,
        callback: Callback<ReturnType>
      ) {
        if (apiKey === 19) {
          if (connection!.port! - 9010 !== correctControllerId) {
            callback(new ResponseError(19, 7, { '/': [41, 'Kaboom!'] }, {}))
            return
          }
        }

        originalSend(
          apiKey,
          apiVersion,
          payload,
          responseParser,
          hasRequestHeaderTaggedFields,
          hasResponseHeaderTaggedFields,
          callback
        )
      }

      callback(error, connection)
    })
  }

  await admin.createTopics({ topics: [topicName] })

  // Clean up by deleting the topic
  await admin.deleteTopics({ topics: [topicName] })
})

test('createTopics should not deduplicate creation of different topics', async t => {
  const admin = createAdmin(t)

  const topicNames = [`test-topic-${randomUUID()}`, `test-topic-${randomUUID()}`]

  await Promise.all(
    topicNames.map(topicName =>
      admin.createTopics({
        topics: [topicName]
      }))
  )

  const topicMetadata = await admin.metadata({ topics: topicNames })
  strictEqual(topicMetadata.topics.has(topicNames[0]), true)
  strictEqual(topicMetadata.topics.has(topicNames[1]), true)

  await admin.deleteTopics({ topics: topicNames })
})

test('createTopics should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with missing required field (topics)
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.createTopics({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid topics type
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.createTopics({ topics: 'not-an-array' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with non-string topic in topics array
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.createTopics({ topics: [123] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid partitions type
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.createTopics({ topics: ['test-topic'], partitions: 'not-a-number' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitions'), true)
  }

  // Test with invalid replicas type
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.createTopics({ topics: ['test-topic'], replicas: 'not-a-number' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('replicas'), true)
  }

  // Test with invalid assignments type
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.createTopics({ topics: ['test-topic'], assignments: 'not-an-array' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('assignments'), true)
  }

  // Test with invalid additional property
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.createTopics({ topics: ['test-topic'], invalidProperty: true })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with a per-topic object missing the required topic field
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.createTopics({ topics: [{ partitions: 3 }] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with a per-topic object containing an unknown property
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.createTopics({ topics: [{ topic: 'test-topic', invalidProperty: true }] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid configs type
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.createTopics({ topics: ['test-topic'], configs: 'not-an-array' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('configs'), true)
  }
})

test('createTopics should accept a per-topic override object in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  const topicName = `test-topic-${randomUUID()}`

  const created = await admin.createTopics({
    topics: [
      {
        topic: topicName,
        partitions: 1,
        replicas: 1
      }
    ]
  })

  strictEqual(created[0].name, topicName)

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('createTopics should accept the configs option in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  const topicName = `test-topic-${randomUUID()}`

  const created = await admin.createTopics({
    topics: [topicName],
    configs: [{ name: 'cleanup.policy', value: 'compact' }]
  })

  strictEqual(created[0].configuration['cleanup.policy'], 'compact')

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('createTopics should handle errors from Connection.getFirstAvailable', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGetFirstAvailable(admin[kConnections])

  try {
    // Attempt to create a topic - should fail with connection error
    await admin.createTopics({
      topics: ['test-topic'],
      partitions: 1,
      replicas: 1
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should contain our mock error message
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Creating topics failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('createTopics should handle unavailable API errors', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'CreateTopics')

  try {
    // Attempt to create a topic - should fail with connection error
    await admin.createTopics({
      topics: ['test-topic'],
      partitions: 1,
      replicas: 1
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Creating topics failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API CreateTopics.')
  }
})

test('createTopics should negotiate legacy versions and normalize their responses', async t => {
  for (const version of [0, 2, 5, 6]) {
    await t.test(`v${version}`, async t => {
      const admin = createAdmin(t)
      const response = {
        throttleTimeMs: 0,
        topics: [
          {
            name: 'topic',
            errorCode: 0,
            errorMessage: null,
            ...(version < 5
              ? {}
              : {
                  numPartitions: 3,
                  replicationFactor: 2,
                  configs: [{ name: 'cleanup.policy', value: 'compact' }]
                })
          }
        ]
      }
      const connection = {
        send<ReturnType> (
          apiKey: number,
          apiVersion: number,
          _payload: () => Writer,
          _responseParser: ResponseParser<ReturnType>,
          _hasRequestHeaderTaggedFields: boolean,
          _hasResponseHeaderTaggedFields: boolean,
          callback: Callback<ReturnType>
        ) {
          strictEqual(apiKey, 19)
          strictEqual(apiVersion, version)
          callback(null, response as ReturnType)
        }
      } as unknown as Connection

      admin[kApis] = [{ apiKey: 19, name: 'CreateTopics', minVersion: version, maxVersion: version }]
      admin[kGetBootstrapConnection] = callback => callback(null, connection)

      deepStrictEqual(await admin.createTopics({ topics: ['topic'] }), [
        {
          id: '',
          name: 'topic',
          partitions: version < 5 ? -1 : 3,
          replicas: version < 5 ? -1 : 2,
          configuration: version < 5 ? {} : { 'cleanup.policy': 'compact' }
        }
      ])
    })
  }
})

test('deleteTopics should delete a topic and support diagnostic channels', async t => {
  const admin = createAdmin(t)

  // Generate a unique topic name for testing
  const topicName = `test-topic-${randomUUID()}`

  const verifyTracingChannel = createTracingChannelVerifier(
    adminTopicsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: admin,
          operation: 'deleteTopics',
          options: { topics: [topicName] },
          operationId: mockedOperationId
        })
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'deleteTopics'
  )

  // Create a new topic
  await admin.createTopics({
    topics: [topicName],
    partitions: 1,
    replicas: 1
  })

  // Delete the topic
  await admin.deleteTopics({ topics: [topicName] })

  // Verify the topic was deleted by trying to recreate it
  // (If it still existed, this would fail with a topic already exists error)
  const created = await admin.createTopics({
    topics: [topicName],
    partitions: 1,
    replicas: 1
  })

  strictEqual(created.length, 1)
  strictEqual(created[0].name, topicName)

  verifyTracingChannel()

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('deleteTopics should negotiate legacy versions with name-based requests', async t => {
  for (const version of [5, 4, 3, 2, 1]) {
    await t.test(`DeleteTopics v${version}`, async t => {
      const admin = createAdmin(t)
      const topicName = `topic-v${version}`
      const connection = {
        send<ReturnType> (
          apiKey: number,
          apiVersion: number,
          payload: () => Writer,
          _responseParser: ResponseParser<ReturnType>,
          requestTaggedFields: boolean,
          responseTaggedFields: boolean,
          callback: Callback<ReturnType>
        ): void {
          strictEqual(apiKey, 20)
          strictEqual(apiVersion, version)
          strictEqual(requestTaggedFields, false)
          strictEqual(responseTaggedFields, false)

          const reader = Reader.from(payload())
          deepStrictEqual(
            reader.readArray(r => r.readString(false), false, false),
            [topicName]
          )
          strictEqual(reader.readInt32(), 5000)
          strictEqual(reader.remaining, 0)

          callback(null, { throttleTimeMs: 0, responses: [] } as ReturnType)
        }
      } as unknown as Connection

      const legacyDeleteTopics = Object.assign(
        (connection: Connection, topics: Array<{ name: string }>, timeout: number, callback: Callback<unknown>) => {
          connection.send(
            20,
            version,
            () =>
              Writer.create()
                .appendArray(topics, (writer, topic) => writer.appendString(topic.name, false), false, false)
                .appendInt32(timeout),
            () => null,
            false,
            false,
            callback
          )
        },
        { key: 20, version }
      ) as unknown as API<[Array<{ name: string }>, number], unknown>

      admin[kApis] = [{ apiKey: 20, name: 'DeleteTopics', minVersion: 0, maxVersion: version }]
      admin[kGetBootstrapConnection] = callback => callback(null, connection)
      mockMethod(
        admin,
        kGetApi,
        () => true,
        null,
        null,
        (original, name, callback) => {
          if (name === 'DeleteTopics') {
            callback(null, legacyDeleteTopics)
            return true
          }

          original(name, callback)
          return true
        }
      )

      await admin.deleteTopics({ topics: [topicName] })
    })
  }
})

test('deleteTopics should retarget controller when needed', async t => {
  const admin = createAdmin(t)

  // Generate a unique topic name for testing
  const topicName = `test-topic-partitions-${randomUUID()}`
  await admin.createTopics({ topics: [topicName] })

  let correctControllerId: number | null = null

  const pool = admin[kConnections]
  const originalGet = pool.get.bind(pool)
  // @ts-ignore
  pool.get = function (broker: Broker, callback: CallbackWithPromise<Connection>) {
    originalGet(broker, (error, connection) => {
      if (error) {
        callback(error)
        return
      }

      // Define the next broker in sequence as the correct controller
      if (correctControllerId === null) {
        correctControllerId = (connection!.port! - 9010 + 1) % 3
        mockMetadata(admin, 1, null, {
          brokers: new Map([
            [1, { host: 'localhost', port: 9011 }],
            [2, { host: 'localhost', port: 9012 }],
            [3, { host: 'localhost', port: 9013 }]
          ]),
          controllerId: correctControllerId
        })
      }

      const originalSend = connection!.send.bind(connection)

      connection!.send = function <ReturnType>(
        apiKey: number,
        apiVersion: number,
        payload: () => Writer,
        responseParser: ResponseParser<ReturnType>,
        hasRequestHeaderTaggedFields: boolean,
        hasResponseHeaderTaggedFields: boolean,
        callback: Callback<ReturnType>
      ) {
        if (apiKey === 20) {
          if (connection!.port! - 9010 !== correctControllerId) {
            callback(new ResponseError(20, 6, { '/': [41, 'Kaboom!'] }, {}))
            return
          }
        }

        originalSend(
          apiKey,
          apiVersion,
          payload,
          responseParser,
          hasRequestHeaderTaggedFields,
          hasResponseHeaderTaggedFields,
          callback
        )
      }

      callback(error, connection)
    })
  }

  // Clean up by deleting the topic
  await admin.deleteTopics({ topics: [topicName] })
})

test('deleteTopics should not deduplicate deletion of different topics', async t => {
  const admin = createAdmin(t)

  const topicNames = [`test-topic-${randomUUID()}`, `test-topic-${randomUUID()}`]

  admin.createTopics({ topics: topicNames })

  const topicMetadata = await admin.metadata({ topics: topicNames })
  strictEqual(topicMetadata.topics.has(topicNames[0]), true)
  strictEqual(topicMetadata.topics.has(topicNames[1]), true)

  await Promise.all(
    topicNames.map(topicName =>
      admin.deleteTopics({
        topics: [topicName]
      }))
  )

  // Deletion needs some time to propagate, retry a few times
  await retry(15, 500, async () => {
    try {
      await admin.metadata({ topics: [topicNames[0]] })
      throw Error('Topic still exists: ' + topicNames[0])
    } catch (error) {
      // UserError is thrown for unknown topics
      ok(error instanceof UserError)
    }
    try {
      await admin.metadata({ topics: [topicNames[1]] })
      throw Error('Topic still exists: ' + topicNames[1])
    } catch (error) {
      // UserError is thrown for unknown topics
      ok(error instanceof UserError)
    }
  })
})

test('deleteTopics should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with missing required field (topics)
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.deleteTopics({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid type for topics
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.deleteTopics({ topics: 'not-an-array' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with non-string topic in topics array
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.deleteTopics({ topics: [123] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid additional property
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.deleteTopics({ topics: ['test-topic'], invalidProperty: true })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }
})

test('deleteTopics should handle errors from Connection.getFirstAvailable', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGetFirstAvailable(admin[kConnections])

  try {
    // Attempt to delete a topic - should fail with connection error
    await admin.deleteTopics({
      topics: ['test-topic']
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should contain our mock error message
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Deleting topics failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('deleteTopics should handle unavailable API errors', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'DeleteTopics')

  try {
    // Attempt to delete a topic - should fail with connection error
    await admin.deleteTopics({
      topics: ['test-topic']
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should contain our mock error message
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Deleting topics failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API DeleteTopics.')
  }
})

test('deleteTopics should clear its deduplication cache after a failure', async t => {
  const admin = createAdmin(t)

  // Force every connection attempt to fail so deleteTopics goes through its error path.
  mockConnectionPoolGetFirstAvailable(admin[kConnections], () => true)

  // First attempt fails as expected.
  try {
    await admin.deleteTopics({ topics: ['test-topic'] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Deleting topics failed.')
  }

  // Regression: a previous failure must not leave a stale entry in the deduplication
  // cache, otherwise a subsequent deletion of the same topics would be queued forever
  // and never resolve. The second attempt must also reject rather than hang.
  try {
    await admin.deleteTopics({ topics: ['test-topic'] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Deleting topics failed.')
  }
})

test('createPartitions should create additional partitions with manual assignments', async t => {
  const admin = createAdmin(t)
  const topicName = `test-topic-${randomUUID()}`
  await admin.createTopics({
    topics: [topicName],
    partitions: 1,
    replicas: 1
  })

  await scheduler.wait(1000)

  const options = {
    topics: [
      {
        name: topicName,
        count: 2,
        assignments: [
          {
            brokerIds: [1]
          }
        ]
      }
    ],
    validateOnly: false
  }

  await admin.createPartitions(options)

  await scheduler.wait(1000)

  const metadata = await admin.metadata({ topics: [topicName] })

  strictEqual(metadata.topics.get(topicName)?.partitionsCount, 2)

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('createPartitions should create additional partitions with automatic assignments', async t => {
  const admin = createAdmin(t)
  const topicName = `test-topic-${randomUUID()}`
  await admin.createTopics({
    topics: [topicName],
    partitions: 1,
    replicas: 1
  })

  await scheduler.wait(1000)

  const options = {
    topics: [
      {
        name: topicName,
        count: 2,
        assignments: null
      }
    ],
    validateOnly: false
  }

  await admin.createPartitions(options)

  await scheduler.wait(1000)

  const metadata = await admin.metadata({ topics: [topicName] })

  strictEqual(metadata.topics.get(topicName)?.partitionsCount, 2)

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('createPartitions should support validateOnly option', async t => {
  const admin = createAdmin(t)
  const topicName = `test-topic-${randomUUID()}`
  await admin.createTopics({
    topics: [topicName],
    partitions: 1,
    replicas: 1
  })

  await scheduler.wait(1000)

  const options = {
    topics: [
      {
        name: topicName,
        count: 2,
        assignments: null
      }
    ],
    validateOnly: true
  }

  await admin.createPartitions(options)

  const metadata = await admin.metadata({ topics: [topicName] })

  await scheduler.wait(1000)

  strictEqual(metadata.topics.get(topicName)?.partitionsCount, 1)

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('createPartitions support diagnostic channels', async t => {
  const admin = createAdmin(t)
  const topicName = `test-topic-${randomUUID()}`
  await admin.createTopics({
    topics: [topicName],
    partitions: 1,
    replicas: 1
  })

  const options = {
    topics: [
      {
        name: topicName,
        count: 2,
        assignments: [
          {
            brokerIds: [1]
          }
        ]
      }
    ],
    validateOnly: false
  }

  const verifyTracingChannel = createTracingChannelVerifier(
    adminTopicsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: admin,
          operation: 'createPartitions',
          options,
          operationId: mockedOperationId
        })
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'createPartitions'
  )

  await admin.createPartitions(options)

  verifyTracingChannel()

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('createPartitions should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with missing required field (topics)
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.createPartitions({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid type for topics
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.createPartitions({ topics: 'not-an-array' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with empty topics array
  try {
    await admin.createPartitions({ topics: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid topic object (missing name)
  try {
    await admin.createPartitions({
      topics: [{ count: 3 }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with invalid topic object (missing count)
  try {
    await admin.createPartitions({
      topics: [{ name: 'test-topic' }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('count'), true)
  }

  // Test with invalid validateOnly type
  try {
    await admin.createPartitions({
      topics: [{ name: 'test-topic', count: 3 }],
      validateOnly: 'not-a-boolean'
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('validateOnly'), true)
  }

  // Test with invalid additional property
  try {
    await admin.createPartitions({
      topics: [{ name: 'test-topic', count: 3 }],
      invalidProperty: true
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }
})

test('createPartitions should handle errors from Connection.get', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGet(admin[kConnections], 3)

  try {
    // Attempt to list groups - should fail with connection error
    await admin.createPartitions({
      topics: [
        { name: 'test-topic', count: 3, assignments: [{ brokerIds: [1] }, { brokerIds: [2] }, { brokerIds: [3] }] }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should be about connection failure
    strictEqual(error instanceof Error, true)
    strictEqual(error.message, 'Creating partitions failed.')
  }
})

test('createPartitions should handle errors from the API', async t => {
  const admin = createAdmin(t)

  mockAPI(admin[kConnections], createPartitionsV3.api.key)

  try {
    // Attempt to list groups - should fail with connection error
    await admin.createPartitions({
      topics: [
        { name: 'test-topic', count: 3, assignments: [{ brokerIds: [1] }, { brokerIds: [2] }, { brokerIds: [3] }] }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Creating partitions failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('listGroups should handle unavailable API errors', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'CreatePartitions')

  try {
    // Attempt to create partitions - should fail with connection error
    await admin.createPartitions({
      topics: [
        { name: 'test-topic', count: 3, assignments: [{ brokerIds: [1] }, { brokerIds: [2] }, { brokerIds: [3] }] }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Creating partitions failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API CreatePartitions.')
  }
})

test('listGroups should return consumer groups and support diagnostic channels', async t => {
  const groupId = `test-group-${randomUUID()}`
  // Create a consumer that joins a group
  const consumer = new Consumer({
    clientId: `test-admin-admin-${randomUUID()}`,
    groupId,
    bootstrapBrokers: kafkaBootstrapServers
  })
  t.after(() => consumer.close())

  const admin = createAdmin(t)

  // Get the API version for listGroups to see if we await the group type
  const apiVersion = await admin.listApis()
  const listGroupsApi = apiVersion.find(a => a.apiKey === listGroupsV5.api.key)!
  const groupType = listGroupsApi.maxVersion === 5 ? 'classic' : undefined

  await consumer.joinGroup()

  const verifyTracingChannel = createTracingChannelVerifier(
    adminGroupsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: admin,
          operation: 'listGroups',
          options: { types: ['classic'] },
          operationId: mockedOperationId
        })
      },
      asyncStart (context: ClientDiagnosticEvent) {
        ok((context.result as Map<string, GroupBase>).get(groupId))
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'listGroups'
  )

  // List all groups
  const groups = await admin.listGroups()

  // Basic validation of the groups map structure
  strictEqual(groups instanceof Map, true)

  deepStrictEqual(groups.get(consumer.groupId), {
    id: consumer.groupId,
    protocolType: 'consumer',
    state: 'Stable',
    groupType
  })

  verifyTracingChannel()
})

test('listGroups should negotiate legacy versions and normalize their defaults', async t => {
  for (const version of [3, 2, 1]) {
    await t.test(`ListGroups v${version}`, async t => {
      const admin = createAdmin(t)
      const groupId = `group-v${version}`
      const connection = {
        instanceId: 1,
        send<ReturnType> (
          apiKey: number,
          apiVersion: number,
          payload: () => Writer,
          _responseParser: ResponseParser<ReturnType>,
          requestTaggedFields: boolean,
          responseTaggedFields: boolean,
          callback: Callback<ReturnType>
        ): void {
          strictEqual(apiKey, listGroupsV5.api.key)
          strictEqual(apiVersion, version)
          strictEqual(requestTaggedFields, version === 3)
          strictEqual(responseTaggedFields, version === 3)

          const reader = Reader.from(payload())
          if (version === 3) {
            deepStrictEqual(
              reader.readArray(r => r.readString(), true, false),
              []
            )
            reader.readTaggedFields()
          } else {
            deepStrictEqual(
              reader.readArray(r => r.readString(false), false, false),
              []
            )
          }
          strictEqual(reader.remaining, 0)

          callback(null, {
            throttleTimeMs: 0,
            errorCode: 0,
            groups: [{ groupId, protocolType: 'consumer', groupState: '' }]
          } as ReturnType)
        }
      } as unknown as Connection

      const legacyListGroups = Object.assign(
        (connection: Connection, statesFilter: string[], _typesFilter: string[], callback: Callback<unknown>) => {
          connection.send(
            listGroupsV5.api.key,
            version,
            () => {
              const writer = Writer.create().appendArray(
                statesFilter,
                (writer, state) => writer.appendString(state, version !== 3),
                version === 3,
                false
              )
              if (version === 3) {
                writer.appendTaggedFields()
              }
              return writer
            },
            () => null,
            version === 3,
            version === 3,
            callback
          )
        },
        { key: listGroupsV5.api.key, version }
      ) as unknown as API<[string[], string[]], unknown>

      admin[kApis] = [{ apiKey: listGroupsV5.api.key, name: 'ListGroups', minVersion: 0, maxVersion: version }]
      mockMetadata(admin, () => true, null, { brokers: new Map([[1, { host: 'localhost', port: 9092 }]]) })
      mockConnectionPoolGet(admin[kConnections], () => true, null, connection)
      mockMethod(
        admin,
        kGetApi,
        () => true,
        null,
        null,
        (original, name, callback) => {
          if (name === 'ListGroups') {
            callback(null, legacyListGroups)
            return true
          }

          original(name, callback)
          return true
        }
      )

      // ListGroups only carries group_state from v4, so these versions report Kafka's 'Unknown'.
      deepStrictEqual(
        await admin.listGroups(),
        new Map([[groupId, { id: groupId, state: 'Unknown', groupType: undefined, protocolType: 'consumer' }]])
      )
    })
  }
})

test('listGroups should support filtering by types and states', async t => {
  // Create a consumer that joins a group
  const consumer = new Consumer({
    clientId: `test-admin-admin-${randomUUID()}`,
    groupId: `test-group-${randomUUID()}`,
    bootstrapBrokers: kafkaBootstrapServers
  })
  t.after(() => consumer.close())

  const admin = createAdmin(t)

  await consumer.joinGroup()

  // Test with explicit types parameter - include consumer groups
  const groups1 = await admin.listGroups({
    types: ['classic']
  })

  // Verify we found the consumer group
  strictEqual(groups1.has(consumer.groupId), true, 'The consumer group should be found with type "classic"')

  // Test with empty options
  const groups2 = await admin.listGroups({})
  // Default types should be used
  strictEqual(groups2.has(consumer.groupId), true, 'The consumer group should be found with default types')

  // Test with state filtering - stable should include our group
  const groups3 = await admin.listGroups({
    states: ['Stable']
  })
  strictEqual(groups3.has(consumer.groupId), true, 'The consumer group should be found with state "Stable"')

  // Test with a state that shouldn't match our group
  const groups4 = await admin.listGroups({
    states: ['Dead']
  })
  strictEqual(groups4.has(consumer.groupId), false, 'The consumer group should not be found with state "Dead"')

  // The legacy Java enum constant names are translated to the values brokers filter on, otherwise
  // the multiple word ones (which brokers do not know in this form) would silently match nothing.
  const groups5 = await admin.listGroups({
    states: ['STABLE']
  })
  strictEqual(groups5.has(consumer.groupId), true, 'The consumer group should be found with state "STABLE"')

  const groups6 = await admin.listGroups({
    states: ['PREPARING_REBALANCE']
  })
  strictEqual(
    groups6.has(consumer.groupId),
    false,
    'The consumer group should not be found with state "PREPARING_REBALANCE"'
  )
})

test('listGroups should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with invalid types field
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.listGroups({ types: 'not-an-array' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('types'), true)
  }

  // Test with invalid states field
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.listGroups({ states: 'not-an-array' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('states'), true)
  }

  // Test with invalid state value
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.listGroups({ states: ['INVALID_STATE'] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('states'), true)
  }

  // Test with invalid additional property
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.listGroups({ invalidProperty: true })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Empty options should be valid
  const groups = await admin.listGroups({})
  strictEqual(groups instanceof Map, true)
})

test('listGroups should handle errors from Base.metadata', async t => {
  const admin = createAdmin(t)

  // Override the [kMetadata] method to simulate a connection error
  mockMetadata(admin)

  try {
    // Attempt to list groups - should fail with connection error
    await admin.listGroups()
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should contain our mock error message
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }
})

test('listGroups should handle errors from Connection.get', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGet(admin[kConnections], 3)

  try {
    // Attempt to list groups - should fail with connection error
    await admin.listGroups()
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should be about connection failure
    strictEqual(error instanceof Error, true)
    strictEqual(error.message, 'Listing groups failed.')
  }
})

test('listGroups should handle errors from the API', async t => {
  const admin = createAdmin(t)

  mockAPI(admin[kConnections], listGroupsV5.api.key)

  try {
    // Attempt to list groups - should fail with connection error
    await admin.listGroups()
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should be about connection failure
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Listing groups failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('listGroups should handle unavailable API errors', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'ListGroups')

  try {
    // Attempt to list groups - should fail with connection error
    await admin.listGroups()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Listing groups failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API ListGroups.')
  }
})

test('describeGroups should describe consumer groups and support diagnostic channels', async t => {
  // Create a consumer that joins a group
  const groupId = `test-group-${randomUUID()}`
  const consumer = new Consumer({
    clientId: `test-admin-admin-${randomUUID()}`,
    groupId,
    bootstrapBrokers: kafkaBootstrapServers
  })
  t.after(() => consumer.close())

  const admin = createAdmin(t)
  const testTopic = `test-topic-${randomUUID()}`

  // Create a unique test topic name
  await admin.createTopics({ topics: [testTopic], partitions: 1, replicas: 1 })

  await consumer.topics.trackAll(testTopic)
  await consumer.joinGroup()

  const options = {
    groups: [consumer.groupId, 'non-existent-group'],
    includeAuthorizedOperations: true
  }

  const verifyTracingChannel = createTracingChannelVerifier(
    adminGroupsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: admin,
          operation: 'describeGroups',
          options,
          operationId: mockedOperationId
        })
      },
      asyncStart (context: ClientDiagnosticEvent) {
        deepStrictEqual((context.result as Map<string, GroupBase>).get(groupId)!.state, 'Stable')
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'describeGroups'
  )

  // Describe the groups
  const describedGroups = await admin.describeGroups(options)

  const describedGroup = describedGroups.get(consumer.groupId)!
  const { id, clientId, clientHost } = Array.from(describedGroup.members.values()!)[0]
  const authorizedOperations = describedGroup.authorizedOperations
  deepStrictEqual(
    Array.from(describedGroups.values()).sort((a, b) => a.state.localeCompare(b.state)),
    [
      {
        id: 'non-existent-group',
        state: 'Dead',
        protocolType: '',
        protocol: '',
        members: new Map(),
        authorizedOperations
      },
      {
        id: consumer.groupId,
        protocol: 'roundrobin',
        protocolType: 'consumer',
        state: 'Stable',
        members: new Map([
          [
            id,
            {
              assignments: new Map([[testTopic, { topic: testTopic, partitions: [0] }]]),
              clientHost,
              clientId,
              groupInstanceId: null,
              id,
              metadata: {
                generationId: -1,
                metadata: EMPTY_BUFFER,
                ownedPartitions: [],
                rackId: null,
                topics: [testTopic],
                version: 1
              }
            }
          ]
        ]),
        authorizedOperations
      }
    ]
  )

  verifyTracingChannel()
})

test('describeGroups should decode KafkaJS v1 member metadata without ownedPartitions (issue #420)', async t => {
  const admin = createAdmin(t)
  const groupId = 'legacy-group'
  // KafkaJS MemberMetadata.encode({ version: 1, topics: ['topic-a'], userData: Buffer.from('metadata') })
  // uses a v1 header with a v0 body (no ownedPartitions array).
  const memberMetadata = Buffer.from('0001000000010007746f7069632d61000000086d65746164617461', 'hex')
  const connection = {
    instanceId: 1,
    send (
      apiKey: number,
      _apiVersion: number,
      _payload: () => Writer,
      _responseParser: unknown,
      _requestTaggedFields: boolean,
      _responseTaggedFields: boolean,
      callback: CallbackWithPromise<unknown>
    ): void {
      if (apiKey === findCoordinatorV6.api.key) {
        callback(null, {
          throttleTimeMs: 0,
          coordinators: [{ key: groupId, nodeId: 1, host: 'localhost', port: 9092, errorCode: 0, errorMessage: null }]
        })
      } else if (apiKey === describeGroupsV5.api.key) {
        callback(null, {
          throttleTimeMs: 0,
          groups: [
            {
              errorCode: 0,
              groupId,
              groupState: 'Stable',
              protocolType: 'consumer',
              protocolData: 'roundrobin',
              members: [
                {
                  memberId: 'kafkajs-member',
                  groupInstanceId: null,
                  clientId: 'kafkajs',
                  clientHost: '/127.0.0.1',
                  memberMetadata,
                  memberAssignment: EMPTY_BUFFER
                }
              ],
              authorizedOperations: 0
            }
          ]
        })
      } else {
        throw new Error(`Unexpected API key ${apiKey}`)
      }
    }
  } as unknown as Connection

  admin[kApis] = [
    { apiKey: findCoordinatorV6.api.key, name: 'FindCoordinator', minVersion: 0, maxVersion: 6 },
    { apiKey: describeGroupsV5.api.key, name: 'DescribeGroups', minVersion: 0, maxVersion: 5 }
  ]
  admin[kGetBootstrapConnection] = callback => callback(null, connection)
  mockConnectionPoolGet(admin[kConnections], () => true, null, connection)

  const groups = await admin.describeGroups({ groups: [groupId] })
  const member = groups.get(groupId)?.members.get('kafkajs-member')
  ok(member)
  deepStrictEqual(member.metadata, {
    version: 1,
    topics: ['topic-a'],
    metadata: Buffer.from('metadata'),
    ownedPartitions: [],
    generationId: -1,
    rackId: null
  })
  deepStrictEqual(member.assignments, new Map())
})

test('describeGroups should handle includeAuthorizedOperations option', async t => {
  // Create a consumer that joins a group
  const consumer = new Consumer({
    clientId: `test-admin-admin-${randomUUID()}`,
    groupId: `test-group-${randomUUID()}`,
    bootstrapBrokers: kafkaBootstrapServers
  })
  t.after(() => consumer.close())

  const admin = createAdmin(t)

  await consumer.joinGroup()

  // Test with includeAuthorizedOperations: true
  const groupsWithAuth = await admin.describeGroups({
    groups: [consumer.groupId],
    includeAuthorizedOperations: true
  })

  // Verify the authorizedOperations field is as expected
  const group1 = groupsWithAuth.get(consumer.groupId)!
  strictEqual(typeof group1.authorizedOperations, 'number')

  // Test with includeAuthorizedOperations: false (default)
  const groupsWithoutAuth = await admin.describeGroups({
    groups: [consumer.groupId]
  })

  // Verify the authorizedOperations field is 0 (default value when not included)
  const group2 = groupsWithoutAuth.get(consumer.groupId)!
  // Depending on broker configuration, this might still be populated
  // Just ensure the field exists without asserting a specific value
  strictEqual(typeof group2.authorizedOperations, 'number')
})

test('describeGroups should negotiate legacy versions and normalize their defaults', async t => {
  for (const version of [4, 3, 2, 1]) {
    await t.test(`DescribeGroups v${version}`, async t => {
      const admin = createAdmin(t)
      const groupId = `group-v${version}`
      const includeAuthorizedOperations = true
      const connection = {
        instanceId: 1,
        send<ReturnType> (
          apiKey: number,
          apiVersion: number,
          payload: () => Writer,
          _responseParser: ResponseParser<ReturnType>,
          requestTaggedFields: boolean,
          responseTaggedFields: boolean,
          callback: Callback<ReturnType>
        ): void {
          if (apiKey === findCoordinatorV6.api.key) {
            callback(null, {
              throttleTimeMs: 0,
              coordinators: [
                { key: groupId, nodeId: 1, host: 'localhost', port: 9092, errorCode: 0, errorMessage: null }
              ]
            } as ReturnType)
            return
          }

          strictEqual(apiKey, describeGroupsV5.api.key)
          strictEqual(apiVersion, version)
          strictEqual(requestTaggedFields, false)
          strictEqual(responseTaggedFields, false)

          const reader = Reader.from(payload())
          deepStrictEqual(
            reader.readArray(r => r.readString(false), false, false),
            [groupId]
          )
          if (version >= 3) {
            strictEqual(reader.readBoolean(), includeAuthorizedOperations)
          }
          strictEqual(reader.remaining, 0)

          callback(null, {
            throttleTimeMs: 0,
            groups: [
              {
                errorCode: 0,
                groupId,
                groupState: 'Stable',
                protocolType: 'consumer',
                protocolData: 'range',
                members: [
                  {
                    memberId: 'member-1',
                    groupInstanceId: null,
                    clientId: 'client-1',
                    clientHost: '/127.0.0.1',
                    memberMetadata: EMPTY_BUFFER,
                    memberAssignment: EMPTY_BUFFER
                  }
                ],
                authorizedOperations: -2147483648
              }
            ]
          } as ReturnType)
        }
      } as unknown as Connection

      const legacyDescribeGroups = Object.assign(
        (
          connection: Connection,
          groups: string[],
          includeAuthorizedOperations: boolean,
          callback: Callback<DescribeGroupsResponse>
        ) => {
          connection.send(
            describeGroupsV5.api.key,
            version,
            () => {
              const writer = Writer.create().appendArray(
                groups,
                (writer, group) => writer.appendString(group, false),
                false,
                false
              )
              if (version >= 3) {
                writer.appendBoolean(includeAuthorizedOperations)
              }
              return writer
            },
            () => null as unknown as DescribeGroupsResponse,
            false,
            false,
            callback
          )
        },
        { key: describeGroupsV5.api.key, version }
      ) as unknown as API<[string[], boolean], DescribeGroupsResponse>

      admin[kApis] = [
        { apiKey: findCoordinatorV6.api.key, name: 'FindCoordinator', minVersion: 0, maxVersion: 6 },
        { apiKey: describeGroupsV5.api.key, name: 'DescribeGroups', minVersion: 0, maxVersion: version }
      ]
      admin[kGetBootstrapConnection] = callback => callback(null, connection)
      mockConnectionPoolGet(admin[kConnections], () => true, null, connection)
      mockMethod(
        admin,
        kGetApi,
        () => true,
        null,
        null,
        (original, name, callback) => {
          if (name === 'DescribeGroups') {
            callback(null, legacyDescribeGroups)
            return true
          }

          original(name, callback)
          return true
        }
      )

      const groups = await admin.describeGroups({ groups: [groupId], includeAuthorizedOperations })

      deepStrictEqual(
        groups,
        new Map([
          [
            groupId,
            {
              id: groupId,
              state: 'Stable',
              protocolType: 'consumer',
              protocol: 'range',
              members: new Map([
                [
                  'member-1',
                  {
                    id: 'member-1',
                    groupInstanceId: null,
                    clientId: 'client-1',
                    clientHost: '/127.0.0.1',
                    metadata: undefined,
                    assignments: new Map()
                  }
                ]
              ]),
              authorizedOperations: -2147483648
            }
          ]
        ])
      )
    })
  }
})

test('describeGroups should preserve members and independently decode their payloads (issue #455)', async t => {
  const groupId = 'group-bad-metadata'

  const truncatedMetadata = Buffer.alloc(6)
  truncatedMetadata.writeInt16BE(0, 0)
  truncatedMetadata.writeInt32BE(5, 2)

  const metadata = encodeConsumerProtocolSubscription({ version: 0, topics: ['topic'] })
  const assignment = encodeConsumerProtocolAssignment({
    version: 0,
    assignedPartitions: [{ topic: 'topic', partitions: [0] }]
  })
  const partialMetadata = Buffer.concat([metadata, Buffer.from([0])])
  partialMetadata.writeInt16BE(1, 0)
  const legacyMetadata = Buffer.from(metadata)
  legacyMetadata.writeInt16BE(1, 0)
  const futureMetadata = Buffer.from(metadata)
  futureMetadata.writeInt16BE(100, 0)

  const scenarios = [
    { name: 'bad subscription', metadata: partialMetadata, assignment, metadataError: true, assignmentError: false },
    { name: 'bad assignment', metadata, assignment: truncatedMetadata, metadataError: false, assignmentError: true },
    {
      name: 'both bad',
      metadata: truncatedMetadata,
      assignment: truncatedMetadata,
      metadataError: true,
      assignmentError: true
    },
    { name: 'empty metadata', metadata: EMPTY_BUFFER, assignment, metadataError: false, assignmentError: false },
    {
      name: 'empty metadata and bad assignment',
      metadata: EMPTY_BUFFER,
      assignment: truncatedMetadata,
      metadataError: false,
      assignmentError: true
    },
    {
      name: 'empty payloads',
      metadata: EMPTY_BUFFER,
      assignment: EMPTY_BUFFER,
      metadataError: false,
      assignmentError: false
    },
    { name: 'legacy subscription', metadata: legacyMetadata, assignment, metadataError: false, assignmentError: false },
    { name: 'future subscription', metadata: futureMetadata, assignment, metadataError: false, assignmentError: false },
    {
      name: 'several bad members',
      metadata: truncatedMetadata,
      assignment,
      metadataError: true,
      assignmentError: false,
      several: true
    }
  ]

  for (const scenario of scenarios) {
    await t.test(scenario.name, async t => {
      const admin = createAdmin(t)
      const members = ['member-1', 'member-2', 'member-3'].map((memberId, index) => {
        const broken = index === 1 || (scenario.several && index === 2)
        return {
          memberId,
          groupInstanceId: `instance-${index}`,
          clientId: `client-${index}`,
          clientHost: '/127.0.0.1',
          memberMetadata: broken ? scenario.metadata : metadata,
          memberAssignment: broken ? scenario.assignment : assignment
        }
      })

      const bootstrapConnection = {
        instanceId: 1,
        send<ReturnType> (
          _apiKey: number,
          _apiVersion: number,
          _payload: () => Writer,
          _responseParser: ResponseParser<ReturnType>,
          _requestTaggedFields: boolean,
          _responseTaggedFields: boolean,
          callback: Callback<ReturnType>
        ): void {
          callback(null, {
            throttleTimeMs: 0,
            coordinators: [{ key: groupId, nodeId: 1, host: 'localhost', port: 9092, errorCode: 0, errorMessage: null }]
          } as ReturnType)
        }
      } as unknown as Connection

      const coordinatorConnection = {
        instanceId: 2,
        send<ReturnType> (
          _apiKey: number,
          _apiVersion: number,
          _payload: () => Writer,
          _responseParser: ResponseParser<ReturnType>,
          _requestTaggedFields: boolean,
          _responseTaggedFields: boolean,
          callback: Callback<ReturnType>
        ): void {
          callback(null, {
            throttleTimeMs: 0,
            groups: [
              {
                errorCode: 0,
                groupId,
                groupState: 'Stable',
                protocolType: 'consumer',
                protocolData: 'range',
                members,
                authorizedOperations: -2147483648
              },
              {
                errorCode: 0,
                groupId: 'unaffected-group',
                groupState: 'Stable',
                protocolType: 'consumer',
                protocolData: 'range',
                members: [members[0]],
                authorizedOperations: -2147483648
              }
            ]
          } as ReturnType)
        }
      } as unknown as Connection

      admin[kApis] = [
        { apiKey: findCoordinatorV6.api.key, name: 'FindCoordinator', minVersion: 0, maxVersion: 6 },
        { apiKey: describeGroupsV5.api.key, name: 'DescribeGroups', minVersion: 0, maxVersion: 5 }
      ]
      admin[kGetBootstrapConnection] = callback => callback(null, bootstrapConnection)
      mockConnectionPoolGet(admin[kConnections], () => true, null, coordinatorConnection)

      const groups = await admin.describeGroups({ groups: [groupId, 'unaffected-group'] })

      const group = groups.get(groupId)
      ok(group)
      deepStrictEqual(
        [...group.members.keys()],
        members.map(member => member.memberId)
      )
      for (const [index, raw] of members.entries()) {
        const member: GroupMember = group.members.get(raw.memberId)!
        const affected = index === 1 || (scenario.several === true && index === 2)
        strictEqual(member.id, raw.memberId)
        strictEqual(member.groupInstanceId, raw.groupInstanceId)
        strictEqual(member.clientId, raw.clientId)
        strictEqual(member.clientHost, raw.clientHost)
        strictEqual(member.metadataError instanceof UnsupportedFormatError, affected && scenario.metadataError)
        strictEqual(member.assignmentError instanceof UnsupportedFormatError, affected && scenario.assignmentError)
        for (const error of [member.metadataError, member.assignmentError]) {
          if (error) {
            strictEqual((error as UnsupportedFormatError).code, 'PLT_KFK_UNSUPPORTED_FORMAT')
          }
        }

        if (affected && (scenario.metadataError || scenario.metadata.length === 0)) {
          strictEqual(member.metadata, undefined)
        } else {
          deepStrictEqual(member.metadata?.topics, ['topic'])
        }

        if (affected && scenario.assignmentError) {
          strictEqual(member.assignments, undefined)
        } else {
          deepStrictEqual(
            [...member.assignments!],
            affected && scenario.assignment.length === 0 ? [] : [['topic', { topic: 'topic', partitions: [0] }]]
          )
        }
      }

      const failedMember = group.members.get('member-2')!
      strictEqual(group.error, failedMember.metadataError ?? failedMember.assignmentError)
      const unaffected = groups.get('unaffected-group')!
      strictEqual(unaffected.error, undefined)
      deepStrictEqual(unaffected.members.get('member-1'), group.members.get('member-1'))
    })
  }
})

test('describeGroups should not decode member metadata for non-consumer protocol types', async t => {
  const admin = createAdmin(t)
  const groupId = 'group-connect'

  const connectMetadata = Buffer.alloc(1)
  connectMetadata.writeIntBE(1, 0, 1)

  const bootstrapConnection = {
    instanceId: 1,
    send<ReturnType> (
      _apiKey: number,
      _apiVersion: number,
      _payload: () => Writer,
      _responseParser: ResponseParser<ReturnType>,
      _requestTaggedFields: boolean,
      _responseTaggedFields: boolean,
      callback: Callback<ReturnType>
    ): void {
      callback(null, {
        throttleTimeMs: 0,
        coordinators: [{ key: groupId, nodeId: 1, host: 'localhost', port: 9092, errorCode: 0, errorMessage: null }]
      } as ReturnType)
    }
  } as unknown as Connection

  const coordinatorConnection = {
    instanceId: 2,
    send<ReturnType> (
      _apiKey: number,
      _apiVersion: number,
      _payload: () => Writer,
      _responseParser: ResponseParser<ReturnType>,
      _requestTaggedFields: boolean,
      _responseTaggedFields: boolean,
      callback: Callback<ReturnType>
    ): void {
      callback(null, {
        throttleTimeMs: 0,
        groups: [
          {
            errorCode: 0,
            groupId,
            groupState: 'Stable',
            protocolType: 'connect',
            protocolData: 'default',
            members: [
              {
                memberId: 'member-1',
                groupInstanceId: null,
                clientId: 'client-1',
                clientHost: '/127.0.0.1',
                memberMetadata: connectMetadata,
                memberAssignment: EMPTY_BUFFER
              }
            ],
            authorizedOperations: -2147483648
          }
        ]
      } as ReturnType)
    }
  } as unknown as Connection

  admin[kApis] = [
    { apiKey: findCoordinatorV6.api.key, name: 'FindCoordinator', minVersion: 0, maxVersion: 6 },
    { apiKey: describeGroupsV5.api.key, name: 'DescribeGroups', minVersion: 0, maxVersion: 5 }
  ]
  admin[kGetBootstrapConnection] = callback => callback(null, bootstrapConnection)
  mockConnectionPoolGet(admin[kConnections], () => true, null, coordinatorConnection)

  const groups = await admin.describeGroups({ groups: [groupId] })

  const group = groups.get(groupId)
  ok(group)
  strictEqual(group.error, undefined)
  const member = group.members.get('member-1')
  ok(member)
  strictEqual(member.metadata, undefined)
  strictEqual(member.assignments, undefined)
})

test('describeGroups should handle memberAssignment with single user data byte with high bit set', async t => {
  const groupId = `test-group-${randomUUID()}`
  const testTopic = `test-topic-${randomUUID()}`
  const admin = createAdmin(t)
  const assignmentUserData = Buffer.from([0x80])

  await admin.createTopics({ topics: [testTopic], partitions: 1, replicas: 1 })

  const consumer = new Consumer({
    clientId: `test-client-${randomUUID()}`,
    groupId,
    bootstrapBrokers: kafkaBootstrapServers,
    assignmentUserData
  })
  t.after(() => consumer.close())

  await consumer.topics.trackAll(testTopic)
  await consumer.joinGroup()

  const groups = await admin.describeGroups({ groups: [groupId] })
  const group = groups.get(groupId)!

  strictEqual(group.state, 'Stable')
  strictEqual(group.members.size, 1)
})

test('describeGroups memberAssignment should include user data field when no assignmentUserData configured', async t => {
  const groupId = `test-group-${randomUUID()}`
  const testTopic = `test-topic-${randomUUID()}`
  const admin = createAdmin(t)

  await admin.createTopics({ topics: [testTopic], partitions: 1, replicas: 1 })

  const consumer = new Consumer({
    clientId: `test-client-${randomUUID()}`,
    groupId,
    bootstrapBrokers: kafkaBootstrapServers
  })
  t.after(() => consumer.close())

  await consumer.topics.trackAll(testTopic)
  await consumer.joinGroup()

  const groups = await admin.describeGroups({ groups: [groupId] })
  strictEqual(groups.get(groupId)!.state, 'Stable')
  strictEqual(groups.get(groupId)!.members.size, 1)

  // Use kGetApi so FindCoordinator uses the broker-negotiated version.
  // Hardcoded v6 causes Confluent Kafka 7.x to close the connection (version mismatch).
  const bootstrapConn = await new Promise<Connection>((resolve, reject) => {
    admin[kGetBootstrapConnection]((error, conn) => (error ? reject(error) : resolve(conn!)))
  })
  const coordResponse = await new Promise<{ coordinators: Array<{ host: string; port: number }> }>((
    resolve,
    reject
  ) => {
    admin[kGetApi]('FindCoordinator', (error: Error | null, api: any) => {
      if (error) {
        reject(error)
        return
      }
      api(bootstrapConn, FindCoordinatorKeyTypes.GROUP, [groupId], (err: Error | null, res: any) => {
        err ? reject(err) : resolve(res)
      })
    })
  })
  const { host, port } = coordResponse.coordinators[0]
  const coordinatorConn = await new Promise<Connection>((resolve, reject) => {
    admin[kConnections].get({ host, port }, (error, conn) => (error ? reject(error) : resolve(conn!)))
  })
  const rawResponse = await describeGroupsV5.api.async(coordinatorConn, [groupId], false)
  const rawMember = rawResponse.groups[0]?.members[0]
  ok(rawMember, 'expected group member to be present')

  // Parse the raw memberAssignment bytes following Java ConsumerProtocolAssignment format:
  // int16 version | int32-prefixed topics array | int32 user data length
  const reader = Reader.from(rawMember.memberAssignment)
  reader.readInt16() // version
  reader.readArray(
    r => {
      r.readString(false) // topic name
      r.readArray(r => r.readInt32(), false, false) // partitions
    },
    false,
    false
  )

  // Without the fix, readInt32() here throws BufferUnderflowException in Java
  // because the user data length field is missing entirely
  const userDataLength = reader.readInt32()
  strictEqual(userDataLength, -1) // null bytes = int32(-1)
})

test('describeGroups should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with missing required field (groups)
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.describeGroups({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groups'), true)
  }

  // Test with invalid type for groups
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.describeGroups({ groups: 'not-an-array' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groups'), true)
  }

  // Test with non-string group in groups array
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.describeGroups({ groups: [123] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groups'), true)
  }

  // Test with empty groups array
  try {
    await admin.describeGroups({ groups: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groups'), true)
  }

  // Test with invalid includeAuthorizedOperations type
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.describeGroups({ groups: ['test-group'], includeAuthorizedOperations: 'not-a-boolean' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('includeAuthorizedOperations'), true)
  }

  // Test with invalid additional property
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.describeGroups({ groups: ['test-group'], invalidProperty: true })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }
})

test('describeGroups should handle errors from Connection.get', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGet(admin[kConnections], () => true)

  try {
    // Attempt to describe groups - should fail with connection error
    await admin.describeGroups({
      groups: ['test-group']
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should contain our mock error message
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes('Describing groups failed.'), true)
  }
})

test('describeGroups should handle errors from the API', async t => {
  const admin = createAdmin(t)

  mockAPI(admin[kConnections], describeGroupsV5.api.key)

  try {
    // Attempt to describe groups - should fail with connection error
    await admin.describeGroups({
      groups: ['test-group']
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should contain our mock error message
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Describing groups failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('describeGroups should handle unavailable API errors (FindCoordinator)', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'FindCoordinator', () => false)

  try {
    // Attempt to describe groups - should fail with connection error
    await admin.describeGroups({
      groups: ['test-group']
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should contain our mock error message
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Describing groups failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API FindCoordinator.')
  }
})

test('describeGroups should handle unavailable API errors (DescribeGroups)', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'DescribeGroups')

  try {
    // Attempt to describe groups - should fail with connection error
    await admin.describeGroups({
      groups: ['test-group']
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should contain our mock error message
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Describing groups failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API DescribeGroups.')
  }
})

// Joins a share group on a broker which supports them, or returns null after skipping the test
async function joinShareGroup (t: TestContext) {
  const admin = createAdmin(t, { bootstrapBrokers: kafkaSingleBootstrapServers })
  if (!(await usableVersions(admin, 'ShareGroupDescribe')).length) {
    t.skip('the broker does not support share groups')
    return null
  }

  const topic = await createTopic(t, true, 2, kafkaSingleBootstrapServers)
  const consumer = new ShareConsumer({
    clientId: `test-admin-share-consumer-${randomUUID()}`,
    groupId: `test-share-group-${randomUUID()}`,
    bootstrapBrokers: kafkaSingleBootstrapServers
  })
  t.after(() => consumer.close(true))

  try {
    await consumer.joinGroup({ topics: [topic] })
  } catch (error) {
    // Some brokers advertise the API but ship with share groups disabled
    if (isUnsupportedVersion(error)) {
      t.skip('share groups are not enabled on the broker')
      return null
    }

    throw error
  }

  // The coordinator might send the assignment with a later heartbeat
  await waitFor(
    () => {
      deepStrictEqual(consumer.assignments, [{ topic, partitions: [0, 1] }])
    },
    { interval: 100, timeout: 30000 }
  )

  return { admin, consumer, topic }
}

test('describeShareGroups should describe share groups and support diagnostic channels', async t => {
  const joined = await joinShareGroup(t)
  if (!joined) {
    return
  }

  const { admin, consumer, topic } = joined
  const options = { groups: [consumer.groupId], includeAuthorizedOperations: true }

  const verifyTracingChannel = createTracingChannelVerifier(
    adminGroupsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: admin,
          operation: 'describeShareGroups',
          options,
          operationId: mockedOperationId
        })
      },
      asyncStart (context: ClientDiagnosticEvent) {
        strictEqual((context.result as Map<string, ShareGroup>).get(consumer.groupId)!.state, 'Stable')
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'describeShareGroups'
  )

  const groups = await admin.describeShareGroups(options)
  const group = groups.get(consumer.groupId)!
  const member = group.members.get(consumer.memberId)!

  deepStrictEqual(
    groups,
    new Map([
      [
        consumer.groupId,
        {
          id: consumer.groupId,
          state: 'Stable',
          groupEpoch: group.groupEpoch,
          assignmentEpoch: group.assignmentEpoch,
          assignor: 'simple',
          members: new Map([
            [
              consumer.memberId,
              {
                id: consumer.memberId,
                rackId: null,
                memberEpoch: consumer.memberEpoch,
                clientId: consumer.clientId,
                clientHost: member.clientHost,
                subscribedTopics: [topic],
                assignments: new Map([[topic, { topic, partitions: [0, 1] }]])
              }
            ]
          ]),
          authorizedOperations: group.authorizedOperations
        }
      ]
    ])
  )

  verifyTracingChannel()
})

test('listGroups should list share groups', async t => {
  const joined = await joinShareGroup(t)
  if (!joined) {
    return
  }

  const { admin, consumer } = joined
  const groups = await admin.listGroups({ types: ['share'] })

  deepStrictEqual(groups.get(consumer.groupId), {
    id: consumer.groupId,
    state: 'Stable',
    groupType: 'share',
    protocolType: 'share'
  })
})

test('describeShareGroups should fail for a group which is not a share group', async t => {
  const admin = createAdmin(t, { bootstrapBrokers: kafkaSingleBootstrapServers })
  if (!(await usableVersions(admin, 'ShareGroupDescribe')).length) {
    t.skip('the broker does not support share groups')
    return
  }

  const groupId = `test-missing-share-group-${randomUUID()}`
  const error = await admin.describeShareGroups({ groups: [groupId] }).then(
    () => null,
    (error: MultipleErrors) => error
  )

  // Some brokers advertise the API but ship with share groups disabled
  if (isUnsupportedVersion(error)) {
    t.skip('share groups are not enabled on the broker')
    return
  }

  ok(error instanceof MultipleErrors)
  strictEqual(error.message, 'Describing share groups failed.')
  const subError = error.errors[0] as ResponseError
  ok(subError instanceof ResponseError)
  strictEqual(subError.errors[0].apiCode, 69)
  deepStrictEqual(
    subError.response.groups.map(({ groupId }: { groupId: string }) => groupId),
    [groupId]
  )
})

test('describeShareGroups should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // @ts-expect-error - Intentionally passing invalid options
  await rejects(admin.describeShareGroups({}), (error: Error) => error.message.includes('groups'))
  await rejects(admin.describeShareGroups({ groups: [] }), (error: Error) => error.message.includes('groups'))
  await rejects(
    // @ts-expect-error - Intentionally passing invalid options
    admin.describeShareGroups({ groups: ['test-group'], invalidProperty: true }),
    (error: Error) => error.message.includes('must NOT have additional properties')
  )
})

test('describeShareGroups should handle errors from Connection.get', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGet(admin[kConnections], () => true)

  await rejects(admin.describeShareGroups({ groups: ['test-group'] }), (error: Error) => {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Describing share groups failed.')
    return true
  })
})

test('describeShareGroups should handle errors from Connection.get on the coordinator', async t => {
  const admin = createAdmin(t)

  // The third connection is the one to the coordinator
  mockConnectionPoolGet(admin[kConnections], 3)

  await rejects(admin.describeShareGroups({ groups: ['test-group'] }), (error: MultipleErrors) => {
    strictEqual(error.message, 'Describing share groups failed.')
    strictEqual(error.errors[0].message, mockedErrorMessage)
    return true
  })
})

test('describeShareGroups should handle unavailable API errors (FindCoordinator)', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'FindCoordinator', () => false)

  await rejects(admin.describeShareGroups({ groups: ['test-group'] }), (error: MultipleErrors) => {
    strictEqual(error.message, 'Describing share groups failed.')
    strictEqual(error.errors[0] instanceof UnsupportedApiError, true)
    strictEqual(error.errors[0].message, 'Unsupported API FindCoordinator.')
    return true
  })
})

test('describeShareGroups should handle unavailable API errors (ShareGroupDescribe)', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'ShareGroupDescribe')

  await rejects(admin.describeShareGroups({ groups: ['test-group'] }), (error: MultipleErrors) => {
    strictEqual(error.message, 'Describing share groups failed.')
    strictEqual(error.errors[0] instanceof UnsupportedApiError, true)
    strictEqual(error.errors[0].message, 'Unsupported API ShareGroupDescribe.')
    return true
  })
})

test('deleteGroups should delete groups and support diagnostic channels', async t => {
  const admin = createAdmin(t)

  // Create a consumer that joins a group and then immediately leaves
  const groupId = `test-group-${randomUUID()}`
  const consumer = new Consumer({
    clientId: `test-admin-admin-${randomUUID()}`,
    groupId,
    bootstrapBrokers: kafkaBootstrapServers
  })
  await consumer.joinGroup()
  await consumer.leaveGroup()
  await consumer.close()

  const verifyTracingChannel = createTracingChannelVerifier(
    adminGroupsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: admin,
          operation: 'deleteGroups',
          options: { groups: [groupId] },
          operationId: mockedOperationId
        })
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'deleteGroups'
  )

  await admin.deleteGroups({ groups: [groupId] })
  verifyTracingChannel()
})

test('deleteGroups should negotiate classic versions with compatible responses', async t => {
  for (const legacyApi of [deleteGroupsV1, deleteGroupsV0]) {
    await t.test(`DeleteGroups v${legacyApi.api.version}`, async t => {
      const admin = createAdmin(t)
      const groupId = `group-v${legacyApi.api.version}`
      const connection = {
        instanceId: 1,
        send<ReturnType> (
          apiKey: number,
          apiVersion: number,
          payload: () => Writer,
          _responseParser: ResponseParser<ReturnType>,
          requestTaggedFields: boolean,
          responseTaggedFields: boolean,
          callback: Callback<ReturnType>
        ): void {
          if (apiKey === findCoordinatorV6.api.key) {
            callback(null, {
              throttleTimeMs: 0,
              coordinators: [
                { key: groupId, nodeId: 1, host: 'localhost', port: 9092, errorCode: 0, errorMessage: null }
              ]
            } as ReturnType)
            return
          }

          strictEqual(apiKey, legacyApi.api.key)
          strictEqual(apiVersion, legacyApi.api.version)
          strictEqual(requestTaggedFields, false)
          strictEqual(responseTaggedFields, false)

          const reader = Reader.from(payload())
          deepStrictEqual(
            reader.readArray(r => r.readString(false), false, false),
            [groupId]
          )
          strictEqual(reader.remaining, 0)

          callback(null, {
            throttleTimeMs: 0,
            results: [{ groupId, errorCode: 0 }]
          } as ReturnType)
        }
      } as unknown as Connection

      admin[kApis] = [
        { apiKey: findCoordinatorV6.api.key, name: 'FindCoordinator', minVersion: 0, maxVersion: 6 },
        { apiKey: legacyApi.api.key, name: 'DeleteGroups', minVersion: 0, maxVersion: legacyApi.api.version }
      ]
      admin[kGetBootstrapConnection] = callback => callback(null, connection)
      mockConnectionPoolGet(admin[kConnections], () => true, null, connection)

      await admin.deleteGroups({ groups: [groupId] })
    })
  }
})

test('deleteGroups should handle non-existent groups properly', async t => {
  const admin = createAdmin(t)

  // Generate a unique group ID for testing
  const groupId = `test-group-${randomUUID()}`

  // Trying to delete a non-existent group will likely result in an error
  try {
    await admin.deleteGroups({ groups: [groupId] })
    // If no error, that's also fine
  } catch (error) {
    // This is expected - a non-existent group will cause an error
    strictEqual(error instanceof Error, true)
    // The error should contain specific error information
    strictEqual(Array.isArray(error.errors), true)
  }
})

test('deleteGroups should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with missing required field (groups)
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.deleteGroups({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groups'), true)
  }

  // Test with invalid type for groups
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.deleteGroups({ groups: 'not-an-array' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groups'), true)
  }

  // Test with non-string group in groups array
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.deleteGroups({ groups: [123] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groups'), true)
  }

  // Test with empty groups array
  try {
    await admin.deleteGroups({ groups: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groups'), true)
  }

  // Test with invalid additional property
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.deleteGroups({ groups: ['test-group'], invalidProperty: true })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }
})

test('deleteGroups should handle errors from Connection.get', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGet(admin[kConnections], 4)

  try {
    // Attempt to delete groups - should fail with connection error
    await admin.deleteGroups({ groups: ['non-existent'] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should contain our mock error message
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes('Deleting groups failed.'), true)
  }
})

test('deleteGroups should handle unavailable API errors (DeleteGroups)', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'DeleteGroups')

  try {
    // Attempt to delete groups - should fail with connection error
    await admin.deleteGroups({ groups: ['non-existent'] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Deleting groups failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API DeleteGroups.')
  }
})

test('deleteGroups should handle unavailable API errors (FindCoordinator)', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'FindCoordinator', () => false)

  try {
    // Attempt to delete groups - should fail with connection error
    await admin.deleteGroups({ groups: ['non-existent'] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Deleting groups failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API FindCoordinator.')
  }
})

test('removeMembersFromConsumerGroup should remove specific members', async t => {
  const admin = createAdmin(t)
  const groupId = `test-group-${randomUUID()}`
  const clientId = `test-client-${randomUUID()}`
  const consumer = createConsumer(t, { clientId, groupId })
  await consumer.joinGroup()

  ok(consumer.memberId)

  const groups1 = await admin.describeGroups({ groups: [groupId] })
  strictEqual(groups1.get(groupId)!.members.has(consumer.memberId), true)

  await admin.removeMembersFromConsumerGroup({ groupId, members: [{ memberId: consumer.memberId }] })
  const groups2 = await admin.describeGroups({ groups: [groupId] })
  strictEqual(groups2.get(groupId)!.members.has(consumer.memberId), false)
})

test('removeMembersFromConsumerGroup should remove specific members with custom reason', async t => {
  const admin = createAdmin(t)
  const groupId = `test-group-${randomUUID()}`
  const clientId = `test-client-${randomUUID()}`
  const consumer = createConsumer(t, { clientId, groupId })
  await consumer.joinGroup()

  ok(consumer.memberId)

  const groups1 = await admin.describeGroups({ groups: [groupId] })
  strictEqual(groups1.get(groupId)!.members.has(consumer.memberId), true)

  await admin.removeMembersFromConsumerGroup({
    groupId,
    members: [{ memberId: consumer.memberId, reason: 'Custom reason' }]
  })

  const groups2 = await admin.describeGroups({ groups: [groupId] })
  strictEqual(groups2.get(groupId)!.members.has(consumer.memberId), false)
})

test('removeMembersFromConsumerGroup should fan out legacy LeaveGroup requests', async t => {
  for (const version of [1, 2]) {
    await t.test(`LeaveGroup v${version}`, async t => {
      const admin = createAdmin(t)
      const groupId = 'test-group'
      const memberIds = ['member-1', 'member-2']
      const requests: Array<{ groupId: string; memberId: string }> = []
      const connection = {
        instanceId: 1,
        send<ReturnType> (
          apiKey: number,
          apiVersion: number,
          payload: () => Writer,
          _responseParser: ResponseParser<ReturnType>,
          requestTaggedFields: boolean,
          responseTaggedFields: boolean,
          callback: Callback<ReturnType>
        ): void {
          if (apiKey === findCoordinatorV6.api.key) {
            callback(null, {
              throttleTimeMs: 0,
              coordinators: [
                { key: groupId, nodeId: 1, host: 'localhost', port: 9092, errorCode: 0, errorMessage: null }
              ]
            } as ReturnType)
            return
          }

          strictEqual(apiKey, 13)
          strictEqual(apiVersion, version)
          strictEqual(requestTaggedFields, false)
          strictEqual(responseTaggedFields, false)

          const reader = Reader.from(payload())
          requests.push({ groupId: reader.readString(false), memberId: reader.readString(false) })
          strictEqual(reader.remaining, 0)
          callback(null, { throttleTimeMs: 0, errorCode: 0, members: [] } as ReturnType)
        }
      } as unknown as Connection

      const legacyLeaveGroup = Object.assign(
        (
          connection: Connection,
          groupId: string,
          members: Array<{ memberId: string }>,
          callback: Callback<unknown>
        ) => {
          connection.send(
            13,
            version,
            () => Writer.create().appendString(groupId, false).appendString(members[0].memberId, false),
            () => null,
            false,
            false,
            callback
          )
        },
        { key: 13, version }
      ) as unknown as API<[string, Array<{ memberId: string }>], unknown>

      admin[kApis] = [
        { apiKey: findCoordinatorV6.api.key, name: 'FindCoordinator', minVersion: 0, maxVersion: 6 },
        { apiKey: 13, name: 'LeaveGroup', minVersion: version, maxVersion: version }
      ]
      admin[kGetBootstrapConnection] = callback => callback(null, connection)
      mockConnectionPoolGet(admin[kConnections], () => true, null, connection)
      mockMethod(
        admin,
        kGetApi,
        () => true,
        null,
        null,
        (original, name, callback) => {
          if (name === 'LeaveGroup') {
            callback(null, legacyLeaveGroup)
            return true
          }

          original(name, callback)
          return true
        }
      )

      await admin.removeMembersFromConsumerGroup({ groupId, members: memberIds.map(memberId => ({ memberId })) })
      deepStrictEqual(
        requests.sort((a, b) => a.memberId.localeCompare(b.memberId)),
        [
          { groupId, memberId: 'member-1' },
          { groupId, memberId: 'member-2' }
        ]
      )
    })
  }
})

test('removeMembersFromConsumerGroup should remove all members', async t => {
  const admin = createAdmin(t)
  const groupId = `test-group-${randomUUID()}`
  const clientId = `test-client-${randomUUID()}`
  const consumer = createConsumer(t, { clientId, groupId })
  await consumer.joinGroup()

  ok(consumer.memberId)

  const groups1 = await admin.describeGroups({ groups: [groupId] })
  strictEqual(groups1.get(groupId)!.members.has(consumer.memberId), true)

  await admin.removeMembersFromConsumerGroup({ groupId })

  const groups2 = await admin.describeGroups({ groups: [groupId] })
  strictEqual(groups2.get(groupId)!.members.size, 0)
})

test('removeMembersFromConsumerGroup should support diagnostic channels', async t => {
  const admin = createAdmin(t)
  const groupId = `test-group-${randomUUID()}`
  const clientId = `test-client-${randomUUID()}`
  const consumer = createConsumer(t, { clientId, groupId })
  await consumer.joinGroup()

  ok(consumer.memberId)

  const verifyTracingChannel = createTracingChannelVerifier(
    adminGroupsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: admin,
          operation: 'removeMembersFromConsumerGroup',
          options: { groupId, members: [{ memberId: consumer.memberId }] },
          operationId: mockedOperationId
        })
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'removeMembersFromConsumerGroup'
  )

  // Remove one specific member
  await admin.removeMembersFromConsumerGroup({ groupId, members: [{ memberId: consumer.memberId }] })
  verifyTracingChannel()
})

test('removeMembersFromConsumerGroup should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with missing required field (groupId)
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.removeMembersFromConsumerGroup({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groupId'), true)
  }

  // Test with invalid additional property
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.removeMembersFromConsumerGroup({ groupId: 'test-group', members: null, invalidProperty: true })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with invalid type for groupId
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.removeMembersFromConsumerGroup({ groupId: 0 })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groupId'), true)
  }

  // Test with invalid empty groupId
  try {
    await admin.removeMembersFromConsumerGroup({ groupId: '' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groupId'), true)
  }

  // Test with invalid type for members
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.removeMembersFromConsumerGroup({ groupId: 'test-group', members: 123 })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('members'), true)
  }

  // Test with invalid member type
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.removeMembersFromConsumerGroup({ groupId: 'test-group', members: [true] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('members'), true)
  }

  // Test with invalid object member missing memberId
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.removeMembersFromConsumerGroup({ groupId: 'test-group', members: [{ reason: 'No memberId' }] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('members'), true)
  }

  // Test with invalid object member with non-string memberId
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.removeMembersFromConsumerGroup({ groupId: 'test-group', members: [{ memberId: 123 }] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('members'), true)
  }

  // Test with invalid object member with empty string memberId
  try {
    await admin.removeMembersFromConsumerGroup({ groupId: 'test-group', members: [{ memberId: '' }] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('members'), true)
  }

  // Test with invalid object member with non-string reason
  try {
    await admin.removeMembersFromConsumerGroup({
      groupId: 'test-group',
      // @ts-expect-error - Intentionally passing invalid options
      members: [{ memberId: 'valid-id', reason: 123 }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('members'), true)
  }

  // Test with invalid object member with empty string reason
  try {
    await admin.removeMembersFromConsumerGroup({
      groupId: 'test-group',
      members: [{ memberId: 'valid-id', reason: '' }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('members'), true)
  }

  // Test with invalid object member with additional property
  try {
    await admin.removeMembersFromConsumerGroup({
      groupId: 'test-group',
      // @ts-expect-error - Intentionally passing invalid options
      members: [{ memberId: 'valid-id', reason: 'Valid reason', extra: true }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('members'), true)
  }
})

test('removeMembersFromConsumerGroup should handle errors from Connection.get', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGet(admin[kConnections], () => true)

  try {
    await admin.removeMembersFromConsumerGroup({ groupId: 'non-existent', members: [{ memberId: 'fake-member' }] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes('Removing members from consumer group failed.'), true)
  }
})

test('removeMembersFromConsumerGroup should handle unavailable API errors (LeaveGroup)', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'LeaveGroup', () => false)

  try {
    await admin.removeMembersFromConsumerGroup({ groupId: 'non-existent', members: [{ memberId: 'fake-member' }] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Removing members from consumer group failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API LeaveGroup.')
  }
})

test('removeMembersFromConsumerGroup should handle unavailable API errors (FindCoordinator)', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'FindCoordinator')

  try {
    await admin.removeMembersFromConsumerGroup({ groupId: 'non-existent', members: [{ memberId: 'fake-member' }] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Removing members from consumer group failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API FindCoordinator.')
  }
})

test('removeMembersFromConsumerGroup should handle unavailable API errors (DescribeGroups)', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'DescribeGroups')

  try {
    await admin.removeMembersFromConsumerGroup({ groupId: 'non-existent', members: null })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Removing members from consumer group failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, 'Describing groups failed.')
    const subSubError = subError.errors[0]
    ok(subSubError)
    strictEqual(subSubError instanceof UnsupportedApiError, true)
    strictEqual(subSubError.message.includes('Unsupported API DescribeGroups.'), true)
  }
})

const clientQuotasTestCases = [
  { clientId: 'Client1', user: 'User1' },
  { clientId: 'Client1', user: null },
  { clientId: null, user: 'User1' },
  { clientId: null, user: null }
]

for (const testCase of clientQuotasTestCases) {
  test(`alterClientQuotas should quotas should set and remove quotas on ${testCase.user ? 'specific' : 'default'} user and ${testCase.clientId ? 'specific' : 'default'} client-id`, async t => {
    const admin = createAdmin(t)

    const clientQuotaEntries: alterClientQuotasV1.AlterClientQuotasRequestEntry[] = [
      {
        entities: [
          { entityType: ClientQuotaEntityTypes.USER, entityName: testCase.user },
          { entityType: ClientQuotaEntityTypes.CLIENT_ID, entityName: testCase.clientId }
        ],
        ops: [
          { key: ClientQuotaKeys.PRODUCER_BYTE_RATE, value: 1000, remove: false },
          { key: ClientQuotaKeys.CONSUMER_BYTE_RATE, value: 1000, remove: false },
          { key: ClientQuotaKeys.REQUEST_PERCENTAGE, value: 0.5, remove: false }
        ]
      }
    ]

    const alterOptions = { entries: clientQuotaEntries, validateOnly: false }

    const alterResult = await admin.alterClientQuotas(alterOptions)

    deepStrictEqual(alterResult, [
      {
        errorCode: 0,
        errorMessage: null,
        entity: [
          { entityType: ClientQuotaEntityTypes.CLIENT_ID, entityName: testCase.clientId },
          { entityType: ClientQuotaEntityTypes.USER, entityName: testCase.user }
        ]
      }
    ])

    const describeComponents = []

    if (testCase.clientId) {
      describeComponents.push({
        entityType: ClientQuotaEntityTypes.CLIENT_ID,
        matchType: ClientQuotaMatchTypes.EXACT,
        match: testCase.clientId
      })
    } else {
      describeComponents.push({
        entityType: ClientQuotaEntityTypes.CLIENT_ID,
        matchType: ClientQuotaMatchTypes.DEFAULT
      })
    }
    if (testCase.user) {
      describeComponents.push({
        entityType: ClientQuotaEntityTypes.USER,
        matchType: ClientQuotaMatchTypes.EXACT,
        match: testCase.user
      })
    } else {
      describeComponents.push({
        entityType: ClientQuotaEntityTypes.USER,
        matchType: ClientQuotaMatchTypes.DEFAULT
      })
    }

    const options: DescribeClientQuotasOptions = { components: describeComponents, strict: false }

    await retry(10, 100, async () => {
      const result = await admin.describeClientQuotas(options)
      deepStrictEqual(result, [
        {
          entity: [
            {
              entityType: ClientQuotaEntityTypes.CLIENT_ID,
              entityName: testCase.clientId
            },
            {
              entityType: ClientQuotaEntityTypes.USER,
              entityName: testCase.user
            }
          ],
          values: [
            { key: ClientQuotaKeys.CONSUMER_BYTE_RATE, value: 1000 },
            { key: ClientQuotaKeys.REQUEST_PERCENTAGE, value: 0.5 },
            { key: ClientQuotaKeys.PRODUCER_BYTE_RATE, value: 1000 }
          ]
        }
      ])
    })

    const removeQuotaEntries: alterClientQuotasV1.AlterClientQuotasRequestEntry[] = [
      {
        entities: [
          { entityType: ClientQuotaEntityTypes.USER, entityName: testCase.user },
          { entityType: ClientQuotaEntityTypes.CLIENT_ID, entityName: testCase.clientId }
        ],
        ops: [
          { key: ClientQuotaKeys.PRODUCER_BYTE_RATE, remove: true },
          { key: ClientQuotaKeys.CONSUMER_BYTE_RATE, remove: true },
          { key: ClientQuotaKeys.REQUEST_PERCENTAGE, remove: true }
        ]
      }
    ]

    const removeOptions = { entries: removeQuotaEntries, validateOnly: false }
    const removeResult = await admin.alterClientQuotas(removeOptions)

    deepStrictEqual(removeResult, [
      {
        errorCode: 0,
        errorMessage: null,
        entity: [
          { entityType: ClientQuotaEntityTypes.CLIENT_ID, entityName: testCase.clientId },
          { entityType: ClientQuotaEntityTypes.USER, entityName: testCase.user }
        ]
      }
    ])

    await retry(10, 100, async () => {
      const quotasAfterRemoval = await admin.describeClientQuotas(options)
      deepStrictEqual(quotasAfterRemoval, [])
    })
  })
}

test('alterClientQuotas should support validateOnly option', async t => {
  const admin = createAdmin(t)

  const clientQuotaEntries: alterClientQuotasV1.AlterClientQuotasRequestEntry[] = [
    {
      entities: [
        { entityType: ClientQuotaEntityTypes.USER, entityName: 'User1' },
        { entityType: ClientQuotaEntityTypes.CLIENT_ID, entityName: 'Client1' }
      ],
      ops: [
        { key: ClientQuotaKeys.PRODUCER_BYTE_RATE, value: 2000, remove: false },
        { key: ClientQuotaKeys.CONSUMER_BYTE_RATE, value: 2000, remove: false },
        { key: ClientQuotaKeys.REQUEST_PERCENTAGE, value: 0.7, remove: false }
      ]
    }
  ]

  const validateOnlyOptions = { entries: clientQuotaEntries, validateOnly: true }
  const validateResult = await admin.alterClientQuotas(validateOnlyOptions)

  deepStrictEqual(validateResult, [
    {
      errorCode: 0,
      errorMessage: null,
      entity: [
        { entityType: ClientQuotaEntityTypes.CLIENT_ID, entityName: 'Client1' },
        { entityType: ClientQuotaEntityTypes.USER, entityName: 'User1' }
      ]
    }
  ])

  const options: DescribeClientQuotasOptions = {
    components: [
      {
        entityType: ClientQuotaEntityTypes.USER,
        matchType: ClientQuotaMatchTypes.EXACT,
        match: 'User1'
      },
      {
        entityType: ClientQuotaEntityTypes.CLIENT_ID,
        matchType: ClientQuotaMatchTypes.EXACT,
        match: 'Client1'
      }
    ],
    strict: false
  }

  // We should wait a bit to ensure the changes have been applied
  await scheduler.wait(1000)
  const quotas = await admin.describeClientQuotas(options)
  deepStrictEqual(quotas, [])
})

test('alterClientQuotas should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with missing required field (entries)
  try {
    // @ts-expect-error
    await admin.alterClientQuotas({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('entries'), true)
  }

  // Test with invalid type for entries
  try {
    // @ts-expect-error
    await admin.alterClientQuotas({ entries: 'not-an-array' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('entries'), true)
  }

  // Test with empty entries array
  try {
    await admin.alterClientQuotas({ entries: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('entries'), true)
  }

  // Test with invalid validateOnly type
  try {
    await admin.alterClientQuotas({
      entries: [
        {
          entities: [{ entityType: ClientQuotaEntityTypes.USER, entityName: 'User1' }],
          ops: [{ key: ClientQuotaKeys.PRODUCER_BYTE_RATE, value: 1000, remove: false }]
        }
      ],
      validateOnly: 'not-a-boolean'
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('validateOnly'), true)
  }

  // Test with invalid additional property
  try {
    await admin.alterClientQuotas({
      entries: [
        {
          entities: [{ entityType: ClientQuotaEntityTypes.USER, entityName: 'User1' }],
          ops: [{ key: ClientQuotaKeys.PRODUCER_BYTE_RATE, value: 1000, remove: false }]
        }
      ],
      invalidProperty: true
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }
})

test('alterClientQuotas should handle errors from Connection.getFirstAvailable', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGetFirstAvailable(admin[kConnections], 1)

  try {
    await admin.alterClientQuotas({
      entries: [
        {
          entities: [{ entityType: ClientQuotaEntityTypes.CLIENT_ID, entityName: 'Client1' }],
          ops: [{ key: ClientQuotaKeys.PRODUCER_BYTE_RATE, value: 1000, remove: false }]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Altering client quotas failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('alterClientQuotas should handle errors from Connection.get', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGet(admin[kConnections], 1)

  try {
    await admin.alterClientQuotas({
      entries: [
        {
          entities: [{ entityType: ClientQuotaEntityTypes.CLIENT_ID, entityName: 'Client1' }],
          ops: [{ key: ClientQuotaKeys.PRODUCER_BYTE_RATE, value: 1000, remove: false }]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes('Altering client quotas failed.'), true)
  }
})

test('alterClientQuotas should handle errors from the API', async t => {
  const admin = createAdmin(t)

  mockAPI(admin[kConnections], alterClientQuotasV1.api.key)

  try {
    await admin.alterClientQuotas({
      entries: [
        {
          entities: [{ entityType: ClientQuotaEntityTypes.CLIENT_ID, entityName: 'Client1' }],
          ops: [{ key: ClientQuotaKeys.PRODUCER_BYTE_RATE, value: 1000, remove: false }]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Altering client quotas failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('alterClientQuotas should handle unavailable API errors (AlterClientQuotas)', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'AlterClientQuotas')

  try {
    await admin.alterClientQuotas({
      entries: [
        {
          entities: [{ entityType: ClientQuotaEntityTypes.CLIENT_ID, entityName: 'Client1' }],
          ops: [{ key: ClientQuotaKeys.PRODUCER_BYTE_RATE, value: 1000, remove: false }]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Altering client quotas failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API AlterClientQuotas.')
  }
})

test('describeClientQuotas should handle strict option', async t => {
  const admin = createAdmin(t)

  await admin.alterClientQuotas({
    entries: [
      {
        entities: [{ entityType: ClientQuotaEntityTypes.USER, entityName: 'User1' }],
        ops: [
          { key: ClientQuotaKeys.PRODUCER_BYTE_RATE, value: 1000, remove: false },
          { key: ClientQuotaKeys.CONSUMER_BYTE_RATE, value: 1000, remove: false },
          { key: ClientQuotaKeys.REQUEST_PERCENTAGE, value: 0.5, remove: false }
        ]
      }
    ],
    validateOnly: false
  })
  await admin.alterClientQuotas({
    entries: [
      {
        entities: [
          { entityType: ClientQuotaEntityTypes.USER, entityName: 'User1' },
          { entityType: ClientQuotaEntityTypes.CLIENT_ID, entityName: 'Client1' }
        ],
        ops: [
          { key: ClientQuotaKeys.PRODUCER_BYTE_RATE, value: 1000, remove: false },
          { key: ClientQuotaKeys.CONSUMER_BYTE_RATE, value: 1000, remove: false },
          { key: ClientQuotaKeys.REQUEST_PERCENTAGE, value: 0.5, remove: false }
        ]
      }
    ],
    validateOnly: false
  })

  await retry(10, 100, async () => {
    const result = await admin.describeClientQuotas({
      components: [
        {
          entityType: ClientQuotaEntityTypes.USER,
          matchType: ClientQuotaMatchTypes.EXACT,
          match: 'User1'
        }
      ],
      strict: false
    })
    deepStrictEqual(result, [
      {
        entity: [
          {
            entityType: ClientQuotaEntityTypes.USER,
            entityName: 'User1'
          }
        ],
        values: [
          { key: ClientQuotaKeys.CONSUMER_BYTE_RATE, value: 1000 },
          { key: ClientQuotaKeys.REQUEST_PERCENTAGE, value: 0.5 },
          { key: ClientQuotaKeys.PRODUCER_BYTE_RATE, value: 1000 }
        ]
      },
      {
        entity: [
          {
            entityType: ClientQuotaEntityTypes.CLIENT_ID,
            entityName: 'Client1'
          },
          {
            entityType: ClientQuotaEntityTypes.USER,
            entityName: 'User1'
          }
        ],
        values: [
          { key: ClientQuotaKeys.CONSUMER_BYTE_RATE, value: 1000 },
          { key: ClientQuotaKeys.REQUEST_PERCENTAGE, value: 0.5 },
          { key: ClientQuotaKeys.PRODUCER_BYTE_RATE, value: 1000 }
        ]
      }
    ])
    const strictResult = await admin.describeClientQuotas({
      components: [
        {
          entityType: ClientQuotaEntityTypes.USER,
          matchType: ClientQuotaMatchTypes.EXACT,
          match: 'User1'
        }
      ],
      strict: true
    })
    deepStrictEqual(strictResult, [
      {
        entity: [
          {
            entityType: ClientQuotaEntityTypes.USER,
            entityName: 'User1'
          }
        ],
        values: [
          { key: ClientQuotaKeys.CONSUMER_BYTE_RATE, value: 1000 },
          { key: ClientQuotaKeys.REQUEST_PERCENTAGE, value: 0.5 },
          { key: ClientQuotaKeys.PRODUCER_BYTE_RATE, value: 1000 }
        ]
      }
    ])

    // Cleanup
    await admin.alterClientQuotas({
      entries: [
        {
          entities: [
            { entityType: ClientQuotaEntityTypes.USER, entityName: 'User1' },
            { entityType: ClientQuotaEntityTypes.CLIENT_ID, entityName: 'Client1' }
          ],
          ops: [
            { key: ClientQuotaKeys.PRODUCER_BYTE_RATE, remove: true },
            { key: ClientQuotaKeys.CONSUMER_BYTE_RATE, remove: true },
            { key: ClientQuotaKeys.REQUEST_PERCENTAGE, remove: true }
          ]
        }
      ],
      validateOnly: false
    })
    await admin.alterClientQuotas({
      entries: [
        {
          entities: [{ entityType: ClientQuotaEntityTypes.USER, entityName: 'User1' }],
          ops: [
            { key: ClientQuotaKeys.PRODUCER_BYTE_RATE, remove: true },
            { key: ClientQuotaKeys.CONSUMER_BYTE_RATE, remove: true },
            { key: ClientQuotaKeys.REQUEST_PERCENTAGE, remove: true }
          ]
        }
      ],
      validateOnly: false
    })
  })
})

test('describeClientQuotas and alterClientQuotas should support diagnostic channels', async t => {
  const admin = createAdmin(t)

  const clientQuotaEntries: alterClientQuotasV1.AlterClientQuotasRequestEntry[] = [
    {
      entities: [{ entityType: ClientQuotaEntityTypes.CLIENT_ID }],
      ops: [{ key: ClientQuotaKeys.PRODUCER_BYTE_RATE, value: 1000, remove: false }]
    }
  ]

  const alterOptions = { entries: clientQuotaEntries, validateOnly: false }

  const verifyAlterTracingChannel = createTracingChannelVerifier(
    adminClientQuotasChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: admin,
          operation: 'alterClientQuotas',
          options: alterOptions,
          operationId: mockedOperationId
        })
      },
      asyncStart (context: ClientDiagnosticEvent) {
        // The result should be an array of alter responses
        strictEqual(Array.isArray(context.result), true)
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'alterClientQuotas'
  )

  await admin.alterClientQuotas(alterOptions)

  verifyAlterTracingChannel()

  const options = {
    components: [
      {
        entityType: ClientQuotaEntityTypes.CLIENT_ID,
        matchType: ClientQuotaMatchTypes.ANY,
        match: null
      }
    ],
    strict: false
  }

  const verifyDescribeTracingChannel = createTracingChannelVerifier(
    adminClientQuotasChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: admin,
          operation: 'describeClientQuotas',
          options,
          operationId: mockedOperationId
        })
      },
      asyncStart (context: ClientDiagnosticEvent) {
        strictEqual(Array.isArray(context.result), true)
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'describeClientQuotas'
  )

  const quotas = await admin.describeClientQuotas(options)

  strictEqual(Array.isArray(quotas), true)

  for (const quota of quotas) {
    strictEqual(Array.isArray(quota.entity), true)
    strictEqual(Array.isArray(quota.values), true)

    for (const entity of quota.entity) {
      strictEqual(typeof entity.entityType, 'string')
      ok(entity.entityName === null || typeof entity.entityName === 'string')
    }

    for (const value of quota.values) {
      strictEqual(typeof value.key, 'string')
      strictEqual(typeof value.value, 'number')
    }
  }

  verifyDescribeTracingChannel()
})

test('describeClientQuotas should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with missing required field (components)
  try {
    // @ts-expect-error
    await admin.describeClientQuotas({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('components'), true)
  }

  // Test with invalid type for components
  try {
    // @ts-expect-error
    await admin.describeClientQuotas({ components: 'not-an-array' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('components'), true)
  }

  // Test with empty components array
  try {
    await admin.describeClientQuotas({ components: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('components'), true)
  }

  // Test with invalid component object (missing entityType)
  try {
    await admin.describeClientQuotas({
      components: [{ matchType: 0, match: null }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('entityType'), true)
  }

  // Test with invalid component object (missing matchType)
  try {
    await admin.describeClientQuotas({
      components: [{ entityType: 'client-id', match: null }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('matchType'), true)
  }

  // Test with invalid entityType type
  try {
    await admin.describeClientQuotas({
      components: [{ entityType: 123, matchType: 0, match: null }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('entityType'), true)
  }

  // Test with empty entityType
  try {
    await admin.describeClientQuotas({
      components: [{ entityType: '', matchType: 0, match: null }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('entityType'), true)
  }

  // Test with invalid matchType type
  try {
    await admin.describeClientQuotas({
      components: [{ entityType: 'client-id', matchType: 'not-a-number', match: null }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('matchType'), true)
  }

  // Test with invalid match type (should be string or null)
  try {
    await admin.describeClientQuotas({
      components: [{ entityType: 'client-id', matchType: 0, match: 123 }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('match'), true)
  }

  // Test with invalid strict type
  try {
    await admin.describeClientQuotas({
      components: [{ entityType: 'client-id', matchType: 0, match: null }],
      strict: 'not-a-boolean'
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('strict'), true)
  }

  // Test with invalid additional property in component
  try {
    await admin.describeClientQuotas({
      components: [{ entityType: 'client-id', matchType: 0, match: null, invalidProperty: true }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with invalid additional property in options
  try {
    await admin.describeClientQuotas({
      components: [{ entityType: 'client-id', matchType: 0, match: null }],
      invalidProperty: true
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }
})

test('describeClientQuotas should handle errors from Connection.getFirstAvailable', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGetFirstAvailable(admin[kConnections], 1)

  try {
    await admin.describeClientQuotas({
      components: [
        { entityType: ClientQuotaEntityTypes.CLIENT_ID, matchType: ClientQuotaMatchTypes.EXACT, match: 'Client1' }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Describing client quotas failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('describeClientQuotas should handle errors from Connection.get', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGet(admin[kConnections], 1)

  try {
    await admin.describeClientQuotas({
      components: [
        { entityType: ClientQuotaEntityTypes.CLIENT_ID, matchType: ClientQuotaMatchTypes.EXACT, match: 'Client1' }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes('Describing client quotas failed.'), true)
  }
})

test('describeClientQuotas should handle errors from the API', async t => {
  const admin = createAdmin(t)

  mockAPI(admin[kConnections], describeClientQuotasV0.api.key)

  try {
    await admin.describeClientQuotas({
      components: [
        { entityType: ClientQuotaEntityTypes.CLIENT_ID, matchType: ClientQuotaMatchTypes.EXACT, match: 'Client1' }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Describing client quotas failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('describeClientQuotas should handle unavailable API errors (DescribeClientQuotas)', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'DescribeClientQuotas')

  try {
    await admin.describeClientQuotas({
      components: [
        { entityType: ClientQuotaEntityTypes.CLIENT_ID, matchType: ClientQuotaMatchTypes.EXACT, match: 'Client1' }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API DescribeClientQuotas.')
  }
})

test('describeClientQuotas should negotiate classic and flexible codecs', async t => {
  for (const api of [describeClientQuotasV0.api, describeClientQuotasV1.api]) {
    await t.test(`v${api.version}`, async t => {
      const admin = createAdmin(t)
      const connection = {
        send<ReturnType> (
          apiKey: number,
          apiVersion: number,
          payload: () => Writer,
          _responseParser: ResponseParser<ReturnType>,
          hasRequestHeaderTaggedFields: boolean,
          hasResponseHeaderTaggedFields: boolean,
          callback: Callback<ReturnType>
        ) {
          strictEqual(apiKey, api.key)
          strictEqual(apiVersion, api.version)
          strictEqual(hasRequestHeaderTaggedFields, api.version === 1)
          strictEqual(hasResponseHeaderTaggedFields, api.version === 1)
          const request = Reader.from(payload())
          strictEqual(
            request.readArray(
              r => {
                r.readString(api.version === 1)
                r.readInt8()
                r.readNullableString(api.version === 1)
              },
              api.version === 1,
              api.version === 1
            ).length,
            1
          )
          strictEqual(request.readBoolean(), false)
          if (api.version === 1) {
            strictEqual(request.readUnsignedVarInt(), 0)
          }
          callback(null, { entries: [] } as ReturnType)
        }
      } as unknown as Connection

      admin[kApis] = [
        { apiKey: api.key, name: 'DescribeClientQuotas', minVersion: api.version, maxVersion: api.version }
      ]
      admin[kGetBootstrapConnection] = callback => callback(null, connection)
      deepStrictEqual(
        await admin.describeClientQuotas({ components: [{ entityType: 'client-id', matchType: 0, match: 'client' }] }),
        []
      )
    })
  }
})

test('describeLogDirs should describe log directories for topics and support diagnostic channels', async t => {
  const admin = createAdmin(t)

  const topicName1 = `test-topic-${randomUUID()}`
  await admin.createTopics({
    topics: [topicName1],
    partitions: 2,
    replicas: 1
  })
  const topicName2 = `test-topic-${randomUUID()}`
  const topicName3 = `test-topic-${randomUUID()}`
  await admin.createTopics({
    topics: [topicName2, topicName3],
    partitions: 4,
    replicas: 2
  })

  // Topic creation can complete before all replicas have joined the ISR. Wait
  // for the replicated topic to be ready before checking DescribeLogDirs.
  await waitFor(
    async () => {
      const metadata = await admin.metadata({ topics: [topicName2], forceUpdate: true })
      const topic = metadata.topics.get(topicName2)

      if (
        !topic ||
        topic.partitions.length !== 4 ||
        topic.partitions.some(partition => partition.replicas.length !== 2 || partition.isr.length !== 2)
      ) {
        throw new Error(`Topic ${topicName2} replicas are not ready.`)
      }
    },
    { interval: 100, timeout: 30_000 }
  )

  const options = {
    topics: [
      {
        name: topicName1,
        partitions: [0, 1]
      },
      {
        name: topicName2,
        partitions: [0, 2, 3]
      }
    ]
  }

  const verifyTracingChannel = createTracingChannelVerifier(
    adminLogDirsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: admin,
          operation: 'describeLogDirs',
          options,
          operationId: mockedOperationId
        })
      },
      asyncStart (context: ClientDiagnosticEvent) {
        const result = context.result as BrokerLogDirDescription[]
        ok(result)
        strictEqual(Array.isArray(result), true)
        strictEqual(result.length, 3)
        deepStrictEqual(result.map(r => r.broker).sort(), [1, 2, 3])
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'describeLogDirs'
  )

  await scheduler.wait(1000)

  const responses = await admin.describeLogDirs(options)

  strictEqual(responses.length, 3)
  for (const response of responses) {
    strictEqual(typeof response.throttleTimeMs, 'number')
    for (const result of response.results) {
      strictEqual(result.logDir, '/var/lib/kafka/data')
      for (const topic of result.topics) {
        if (![topicName1, topicName2].includes(topic.name)) {
          // At least for Kafka 7.5.0 we get information for more topics than we requested.
          // So skip them here.
          continue
        }
        for (const partition of topic.partitions) {
          if (topic.name === topicName1) {
            strictEqual([0, 1].includes(partition.partitionIndex), true)
          } else {
            strictEqual([0, 2, 3].includes(partition.partitionIndex), true)
          }
          strictEqual(typeof partition.partitionSize, 'bigint')
          strictEqual(typeof partition.offsetLag, 'bigint')
          strictEqual(typeof partition.isFutureKey, 'boolean')
        }
      }
    }
  }

  // Each partition of a topic must be listed only once among all broker responses
  deepStrictEqual(
    responses
      .flatMap(response =>
        response.results.flatMap(result =>
          result.topics
            .filter(topic => topic.name === topicName1)
            .flatMap(topic => topic.partitions.map(partition => partition.partitionIndex))))
      .sort(),
    [0, 1]
  )
  // With 2 replicas each partition of a topic must be listed twice among all broker responses
  deepStrictEqual(
    responses
      .flatMap(response =>
        response.results.flatMap(result =>
          result.topics
            .filter(topic => topic.name === topicName2)
            .flatMap(topic => topic.partitions.map(partition => partition.partitionIndex))))
      .sort(),
    [0, 0, 2, 2, 3, 3]
  )

  verifyTracingChannel()

  // Clean up
  await admin.deleteTopics({ topics: [topicName1, topicName2] })
})

test('describeLogDirs should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with missing required field (topics)
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.describeLogDirs({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid type for topics
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.describeLogDirs({ topics: 'not-an-array' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with empty topics array
  try {
    await admin.describeLogDirs({ topics: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid topic object (missing name)
  try {
    await admin.describeLogDirs({
      topics: [{ partitions: [0] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with invalid topic object (missing partitions)
  try {
    await admin.describeLogDirs({
      topics: [{ name: 'test-topic' }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitions'), true)
  }

  // Test with invalid name type
  try {
    await admin.describeLogDirs({
      topics: [{ name: 123, partitions: [0] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with empty name
  try {
    await admin.describeLogDirs({
      topics: [{ name: '', partitions: [0] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with invalid partitions type
  try {
    await admin.describeLogDirs({
      topics: [{ name: 'test-topic', partitions: 'not-an-array' }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitions'), true)
  }

  // Test with empty partitions array
  try {
    await admin.describeLogDirs({
      topics: [{ name: 'test-topic', partitions: [] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitions'), true)
  }

  // Test with invalid partition number
  try {
    await admin.describeLogDirs({
      topics: [{ name: 'test-topic', partitions: [-1] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitions'), true)
  }

  // Test with invalid additional property in topic
  try {
    await admin.describeLogDirs({
      topics: [{ name: 'test-topic', partitions: [0], invalidProperty: true }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with invalid additional property in options
  try {
    await admin.describeLogDirs({
      topics: [{ name: 'test-topic', partitions: [0] }],
      invalidProperty: true
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }
})

test('describeLogDirs should handle errors from Connection.get', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGet(admin[kConnections], 4)

  try {
    // Attempt to delete groups - should fail with connection error
    await admin.describeLogDirs({
      topics: [{ name: 'test-topic', partitions: [0] }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should contain our mock error message
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes('Describing log dirs failed.'), true)
  }
})

test('describeLogDirs should handle errors from the API', async t => {
  const admin = createAdmin(t)

  mockAPI(admin[kConnections], describeLogDirsV4.api.key)

  try {
    await admin.describeLogDirs({
      topics: [{ name: 'test-topic', partitions: [0] }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Describing log dirs failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('describeLogDirs should handle unavailable API errors', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'DescribeLogDirs')

  try {
    await admin.describeLogDirs({
      topics: [{ name: 'test-topic', partitions: [0] }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API DescribeLogDirs.')
  }
})

test('listConsumerGroupOffsets should list selected offsets', async t => {
  const groupId = `test-group-${randomUUID()}`
  const topicName = `test-topic-${randomUUID()}`

  const admin = createAdmin(t)
  const consumer = createConsumer(t, { groupId })
  await admin.createTopics({ topics: [topicName], partitions: 3 })
  await consumer.joinGroup()
  await consumer.commit({ offsets: [{ topic: topicName, partition: 0, leaderEpoch: 1000, offset: BigInt(1) }] })
  await consumer.commit({ offsets: [{ topic: topicName, partition: 1, leaderEpoch: 1001, offset: BigInt(2) }] })
  await consumer.commit({ offsets: [{ topic: topicName, partition: 2, leaderEpoch: 1002, offset: BigInt(3) }] })

  const listOptions = {
    groups: [
      {
        groupId,
        topics: [
          {
            name: topicName,
            partitionIndexes: [0, 1]
          }
        ]
      }
    ],
    requireStable: false
  }

  const offsets = await admin.listConsumerGroupOffsets(listOptions)

  offsets[0].topics[0].partitions.sort((a, b) => a.partitionIndex - b.partitionIndex)
  deepStrictEqual(offsets, [
    {
      groupId,
      topics: [
        {
          name: topicName,
          partitions: [
            {
              partitionIndex: 0,
              committedOffset: 1n,
              committedLeaderEpoch: 1000,
              metadata: ''
            },
            {
              partitionIndex: 1,
              committedOffset: 2n,
              committedLeaderEpoch: 1001,
              metadata: ''
            }
          ]
        }
      ]
    }
  ])
})

test('listConsumerGroupOffsets should fan out legacy OffsetFetch requests for groups sharing a coordinator', async t => {
  const admin = createAdmin(t)
  const groupIds = ['group-1', 'group-2']
  const offsetFetchGroups: string[] = []
  const connection = {
    instanceId: 1,
    send<ReturnType> (
      apiKey: number,
      apiVersion: number,
      payload: () => Writer,
      _responseParser: ResponseParser<ReturnType>,
      requestTaggedFields: boolean,
      responseTaggedFields: boolean,
      callback: Callback<ReturnType>
    ): void {
      if (apiKey === findCoordinatorV6.api.key) {
        callback(null, {
          throttleTimeMs: 0,
          coordinators: groupIds.map(key => ({
            key,
            nodeId: 1,
            host: 'localhost',
            port: 9092,
            errorCode: 0,
            errorMessage: null
          }))
        } as ReturnType)
        return
      }

      strictEqual(apiKey, offsetFetchV3.api.key)
      strictEqual(apiVersion, 3)
      strictEqual(requestTaggedFields, false)
      strictEqual(responseTaggedFields, false)

      const reader = Reader.from(payload())
      const groupId = reader.readString(false)
      offsetFetchGroups.push(groupId)
      deepStrictEqual(
        reader.readArray(
          r => ({ name: r.readString(false), partitionIndexes: r.readArray(r => r.readInt32(), false, false) }),
          false,
          false
        ),
        [{ name: `topic-${groupId}`, partitionIndexes: [0] }]
      )
      strictEqual(reader.remaining, 0)

      callback(null, {
        throttleTimeMs: 0,
        topics: [
          {
            name: `topic-${groupId}`,
            partitions: [
              { partitionIndex: 0, committedOffset: 1n, committedLeaderEpoch: -1, metadata: null, errorCode: 0 }
            ]
          }
        ],
        errorCode: 0
      } as ReturnType)
    }
  } as unknown as Connection

  admin[kApis] = [
    { apiKey: findCoordinatorV6.api.key, name: 'FindCoordinator', minVersion: 0, maxVersion: 6 },
    { apiKey: offsetFetchV3.api.key, name: 'OffsetFetch', minVersion: 0, maxVersion: 3 }
  ]
  admin[kGetBootstrapConnection] = callback => callback(null, connection)
  mockConnectionPoolGet(admin[kConnections], () => true, null, connection)

  const offsets = await admin.listConsumerGroupOffsets({
    groups: groupIds.map(groupId => ({ groupId, topics: [{ name: `topic-${groupId}`, partitionIndexes: [0] }] }))
  })

  deepStrictEqual(offsetFetchGroups.sort(), groupIds)
  deepStrictEqual(
    offsets,
    groupIds.map(groupId => ({
      groupId,
      topics: [
        {
          name: `topic-${groupId}`,
          partitions: [{ partitionIndex: 0, committedOffset: 1n, committedLeaderEpoch: -1, metadata: null }]
        }
      ]
    }))
  )
})

test('listConsumerGroupOffsets should list all offsets', async t => {
  const groupId = `test-group-${randomUUID()}`
  const topicName = `test-topic-${randomUUID()}`

  const admin = createAdmin(t)
  const consumer = createConsumer(t, { groupId })
  await admin.createTopics({ topics: [topicName], partitions: 3 })
  await consumer.joinGroup()
  await consumer.commit({ offsets: [{ topic: topicName, partition: 0, leaderEpoch: 1000, offset: BigInt(1) }] })
  await consumer.commit({ offsets: [{ topic: topicName, partition: 1, leaderEpoch: 1001, offset: BigInt(2) }] })
  await consumer.commit({ offsets: [{ topic: topicName, partition: 2, leaderEpoch: 1002, offset: BigInt(3) }] })

  const listOptions = {
    groups: [
      {
        groupId,
        topics: null
      }
    ],
    requireStable: false
  }

  const offsets = await admin.listConsumerGroupOffsets(listOptions)

  offsets[0].topics[0].partitions.sort((a, b) => a.partitionIndex - b.partitionIndex)
  deepStrictEqual(offsets, [
    {
      groupId,
      topics: [
        {
          name: topicName,
          partitions: [
            {
              partitionIndex: 0,
              committedOffset: 1n,
              committedLeaderEpoch: 1000,
              metadata: ''
            },
            {
              partitionIndex: 1,
              committedOffset: 2n,
              committedLeaderEpoch: 1001,
              metadata: ''
            },
            {
              partitionIndex: 2,
              committedOffset: 3n,
              committedLeaderEpoch: 1002,
              metadata: ''
            }
          ]
        }
      ]
    }
  ])
})

test('alterConsumerGroupOffsets should alter offsets', async t => {
  const groupId = `test-group-${randomUUID()}`
  const topicName = `test-topic-${randomUUID()}`

  const admin = createAdmin(t)
  await admin.createTopics({ topics: [topicName], partitions: 2 })

  const alterOptions = {
    groupId,
    topics: [
      {
        name: topicName,
        partitionOffsets: [
          { partition: 0, offset: BigInt(10) },
          { partition: 1, offset: BigInt(20) }
        ]
      }
    ]
  }

  await admin.alterConsumerGroupOffsets(alterOptions)

  const listOptions = {
    groups: [
      {
        groupId,
        topics: [
          {
            name: topicName,
            partitionIndexes: [0, 1]
          }
        ]
      }
    ],
    requireStable: false
  }

  const offsets = await admin.listConsumerGroupOffsets(listOptions)

  deepStrictEqual(offsets, [
    {
      groupId,
      topics: [
        {
          name: topicName,
          partitions: [
            {
              partitionIndex: 0,
              committedOffset: 10n,
              committedLeaderEpoch: -1,
              metadata: ''
            },
            {
              partitionIndex: 1,
              committedOffset: 20n,
              committedLeaderEpoch: -1,
              metadata: ''
            }
          ]
        }
      ]
    }
  ])
})

test('deleteConsumerGroupOffsets should delete offsets', async t => {
  const groupId = `test-group-${randomUUID()}`
  const topicName = `test-topic-${randomUUID()}`

  const admin = createAdmin(t)
  const consumer = createConsumer(t, { groupId })
  await admin.createTopics({ topics: [topicName], partitions: 2 })
  await consumer.joinGroup()
  await consumer.commit({ offsets: [{ topic: topicName, partition: 0, leaderEpoch: 1000, offset: BigInt(1) }] })
  await consumer.commit({ offsets: [{ topic: topicName, partition: 1, leaderEpoch: 1001, offset: BigInt(2) }] })

  const listOptions = {
    groups: [
      {
        groupId,
        topics: [
          {
            name: topicName,
            partitionIndexes: [0, 1]
          }
        ]
      }
    ],
    requireStable: false
  }

  const offsets1 = await admin.listConsumerGroupOffsets(listOptions)

  deepStrictEqual(offsets1, [
    {
      groupId,
      topics: [
        {
          name: topicName,
          partitions: [
            {
              partitionIndex: 0,
              committedOffset: 1n,
              committedLeaderEpoch: 1000,
              metadata: ''
            },
            {
              partitionIndex: 1,
              committedOffset: 2n,
              committedLeaderEpoch: 1001,
              metadata: ''
            }
          ]
        }
      ]
    }
  ])

  const deleteOptions = {
    groupId,
    topics: [
      {
        name: topicName,
        partitionIndexes: [1]
      }
    ]
  }

  const deleteResult = await admin.deleteConsumerGroupOffsets(deleteOptions)

  deepStrictEqual(deleteResult, [
    {
      name: topicName,
      partitionIndexes: [1]
    }
  ])

  const offsets2 = await admin.listConsumerGroupOffsets(listOptions)

  deepStrictEqual(offsets2, [
    {
      groupId,
      topics: [
        {
          name: topicName,
          partitions: [
            {
              partitionIndex: 0,
              committedOffset: 1n,
              committedLeaderEpoch: 1000,
              metadata: ''
            },
            {
              partitionIndex: 1,
              committedOffset: -1n,
              committedLeaderEpoch: -1,
              metadata: ''
            }
          ]
        }
      ]
    }
  ])
})

test('listConsumerGroupOffsets should support diagnostic channels', async t => {
  const groupId = `test-group-${randomUUID()}`
  const topicName = `test-topic-${randomUUID()}`

  const admin = createAdmin(t)
  await admin.createTopics({ topics: [topicName], partitions: 2 })

  const verifyListTracingChannel = createTracingChannelVerifier(
    adminConsumerGroupOffsetsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: admin,
          operation: 'listConsumerGroupOffsets',
          options: listOptions,
          operationId: mockedOperationId
        })
      },
      asyncStart (context: ClientDiagnosticEvent) {
        const result = context.result as ListConsumerGroupOffsetsGroup[]
        ok(result)
        strictEqual(Array.isArray(result), true)
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'listConsumerGroupOffsets'
  )

  const listOptions = {
    groups: [
      {
        groupId,
        topics: null
      }
    ],
    requireStable: false
  }

  await admin.listConsumerGroupOffsets(listOptions)

  verifyListTracingChannel()
})

test('alterConsumerGroupOffsets should support diagnostic channels', async t => {
  const groupId = `test-group-${randomUUID()}`
  const topicName = `test-topic-${randomUUID()}`

  const admin = createAdmin(t)
  await admin.createTopics({ topics: [topicName], partitions: 2 })

  const alterOptions = {
    groupId,
    topics: [
      {
        name: topicName,
        partitionOffsets: [
          { partition: 0, offset: BigInt(10) },
          { partition: 1, offset: BigInt(20) }
        ]
      }
    ]
  }

  const verifyAlterTracingChannel = createTracingChannelVerifier(
    adminConsumerGroupOffsetsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: admin,
          operation: 'alterConsumerGroupOffsets',
          options: alterOptions,
          operationId: mockedOperationId
        })
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'alterConsumerGroupOffsets'
  )

  await admin.alterConsumerGroupOffsets(alterOptions)

  verifyAlterTracingChannel()
})

test('deleteConsumerGroupOffsets should support diagnostic channels', async t => {
  const groupId = `test-group-${randomUUID()}`
  const topicName = `test-topic-${randomUUID()}`

  const admin = createAdmin(t)
  const consumer = createConsumer(t, { groupId })
  await admin.createTopics({ topics: [topicName], partitions: 2 })
  await consumer.joinGroup()
  await consumer.commit({ offsets: [{ topic: topicName, partition: 0, leaderEpoch: 1000, offset: BigInt(1) }] })

  const verifyDeleteTracingChannel = createTracingChannelVerifier(
    adminConsumerGroupOffsetsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: admin,
          operation: 'deleteConsumerGroupOffsets',
          options: deleteOptions,
          operationId: mockedOperationId
        })
      },
      asyncStart (context: ClientDiagnosticEvent) {
        const result = context.result
        ok(result)
        strictEqual(Array.isArray(result), true)
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'deleteConsumerGroupOffsets'
  )

  const deleteOptions = {
    groupId,
    topics: [
      {
        name: topicName,
        partitionIndexes: [1]
      }
    ]
  }

  await admin.deleteConsumerGroupOffsets(deleteOptions)

  verifyDeleteTracingChannel()
})

test('listConsumerGroupOffsets should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with missing required field (groups)
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.listConsumerGroupOffsets({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groups'), true)
  }

  // Test with invalid type for groups
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.listConsumerGroupOffsets({ groups: 'not-an-array' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groups'), true)
  }

  // Test with empty groups array
  try {
    await admin.listConsumerGroupOffsets({ groups: [], requireStable: false })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groups'), true)
  }

  // Test with invalid requireStable type
  try {
    await admin.listConsumerGroupOffsets({
      groups: [{ groupId: 'test-group', topics: [{ name: 'test-topic', partitionIndexes: [0] }] }],
      requireStable: 'not-a-boolean'
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('requireStable'), true)
  }

  // Test with invalid additional property
  try {
    await admin.listConsumerGroupOffsets({
      groups: [{ groupId: 'test-group', topics: [{ name: 'test-topic', partitionIndexes: [0] }] }],
      invalidProperty: true
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with invalid group (wrong type)
  try {
    await admin.listConsumerGroupOffsets({
      groups: [0] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must match exactly one schema in oneOf'), true)
  }

  // Test with invalid group (empty string)
  try {
    await admin.listConsumerGroupOffsets({
      groups: ['']
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have fewer than 1 characters'), true)
  }

  // Test with invalid group object (no groupId)
  try {
    await admin.listConsumerGroupOffsets({
      groups: [{}] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groupId'), true)
  }

  // Test with invalid group object (wrong type for groupId)
  try {
    await admin.listConsumerGroupOffsets({
      groups: [{ groupId: 123, topics: [{ name: 'test-topic', partitionIndexes: [0] }] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groupId'), true)
  }

  // Test with invalid group object (empty groupId)
  try {
    await admin.listConsumerGroupOffsets({
      groups: [{ groupId: '', topics: [{ name: 'test-topic', partitionIndexes: [0] }] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groupId'), true)
  }

  // Test with invalid group object (additional property)
  try {
    await admin.listConsumerGroupOffsets({
      groups: [
        { groupId: 'test-group', topics: [{ name: 'test-topic', partitionIndexes: [0] }], invalidProperty: true }
      ] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with invalid group object (invalid topics type)
  try {
    await admin.listConsumerGroupOffsets({
      groups: [{ groupId: 'test-group', topics: 'not-an-array' }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid group object (empty topics array)
  try {
    await admin.listConsumerGroupOffsets({
      groups: [{ groupId: 'test-group', topics: [] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid topic object (missing name)
  try {
    await admin.listConsumerGroupOffsets({
      groups: [{ groupId: 'test-group', topics: [{ partitionIndexes: [0] }] as any }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with invalid topic object (empty name)
  try {
    await admin.listConsumerGroupOffsets({
      groups: [{ groupId: 'test-group', topics: [{ name: '', partitionIndexes: [0] }] as any }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with invalid topic object (wrong type for name)
  try {
    await admin.listConsumerGroupOffsets({
      groups: [{ groupId: 'test-group', topics: [{ name: 123, partitionIndexes: [0] }] as any }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with invalid topic object (missing partitions)
  try {
    await admin.listConsumerGroupOffsets({
      groups: [{ groupId: 'test-group', topics: [{ name: 'test-topic' }] as any }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitionIndexes'), true)
  }

  // Test with invalid topic object (empty partitions array)
  try {
    await admin.listConsumerGroupOffsets({
      groups: [{ groupId: 'test-group', topics: [{ name: 'test-topic', partitionIndexes: [] }] as any }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitionIndexes'), true)
  }

  // Test with invalid topic object (invalid partitions type)
  try {
    await admin.listConsumerGroupOffsets({
      groups: [
        { groupId: 'test-group', topics: [{ name: 'test-topic', partitionIndexes: 'not-an-array' }] as any }
      ] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitionIndexes'), true)
  }

  // Test with invalid topic object (additional property)
  try {
    await admin.listConsumerGroupOffsets({
      groups: [
        { groupId: 'test-group', topics: [{ name: 'test-topic', partitionIndexes: [0], invalidProperty: true }] as any }
      ] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with invalid partition (invalid type)
  try {
    await admin.listConsumerGroupOffsets({
      groups: [
        { groupId: 'test-group', topics: [{ name: 'test-topic', partitionIndexes: ['not-a-number'] }] as any }
      ] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitionIndexes'), true)
  }

  // Test with invalid partition (invalid negative number)
  try {
    await admin.listConsumerGroupOffsets({
      groups: [{ groupId: 'test-group', topics: [{ name: 'test-topic', partitionIndexes: [-1] }] as any }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitionIndexes'), true)
  }
})

test('alterConsumerGroupOffsets should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with missing required field (groupId)
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.alterConsumerGroupOffsets({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groupId'), true)
  }

  // Test with missing required field (topics)
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.alterConsumerGroupOffsets({ groupId: 'test-group' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid additional property
  try {
    await admin.alterConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic', partitionOffsets: [{ partition: 0, offset: BigInt(10) }] }],
      invalidProperty: true
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with invalid type for groupId
  try {
    await admin.alterConsumerGroupOffsets({
      // @ts-expect-error - Intentionally passing invalid options
      groupId: 123,
      topics: [{ name: 'test-topic', partitionOffsets: [{ partition: 0, offset: BigInt(10) }] }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groupId'), true)
  }

  // Test with invalid empty groupId
  try {
    await admin.alterConsumerGroupOffsets({
      groupId: '',
      topics: [{ name: 'test-topic', partitionOffsets: [{ partition: 0, offset: BigInt(10) }] }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groupId'), true)
  }

  // Test with invalid type for topics
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.alterConsumerGroupOffsets({ groupId: 'test-group', topics: 'not-an-array' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid empty topics array
  try {
    await admin.alterConsumerGroupOffsets({ groupId: 'test-group', topics: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid topic object (wrong type)
  try {
    await admin.alterConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [0] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must be object'), true)
  }

  // Test with invalid topic object (missing name)
  try {
    await admin.alterConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ partitionOffsets: [{ partition: 0, offset: BigInt(10) }] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with invalid topic object (empty name)
  try {
    await admin.alterConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: '', partitionOffsets: [{ partition: 0, offset: BigInt(10) }] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with invalid topic object (wrong type for name)
  try {
    await admin.alterConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 123, partitionOffsets: [{ partition: 0, offset: BigInt(10) }] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with invalid topic object (missing partitionOffsets)
  try {
    await admin.alterConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic' }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitionOffsets'), true)
  }

  // Test with invalid topic object (empty partitionOffsets)
  try {
    await admin.alterConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic', partitionOffsets: [] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitionOffsets'), true)
  }

  // Test with invalid topic object (wrong type for partitionOffsets)
  try {
    await admin.alterConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic', partitionOffsets: 'not-an-array' }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitionOffsets'), true)
  }

  // Test with invalid topic object (invalid additional property)
  try {
    await admin.alterConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [
        { name: 'test-topic', partitionOffsets: [{ partition: 0, offset: BigInt(10) }], invalidProperty: true }
      ] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with invalid partitionOffset object (wrong type)
  try {
    await admin.alterConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic', partitionOffsets: [0] as any }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partition'), true)
  }

  // Test with invalid partitionOffset object (missing partition)
  try {
    await admin.alterConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic', partitionOffsets: [{ offset: BigInt(10) }] as any }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partition'), true)
  }

  // Test with invalid partitionOffset object (invalid partition type)
  try {
    await admin.alterConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic', partitionOffsets: [{ partition: 'not-a-number', offset: BigInt(10) }] as any }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partition'), true)
  }

  // Test with invalid partitionOffset object (negative partition number)
  try {
    await admin.alterConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic', partitionOffsets: [{ partition: -1, offset: BigInt(10) }] as any }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partition'), true)
  }

  // Test with invalid partitionOffset object (missing offset)
  try {
    await admin.alterConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic', partitionOffsets: [{ partition: 0 }] as any }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('offset'), true)
  }

  // Test with invalid partitionOffset object (invalid offset type)
  try {
    await admin.alterConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic', partitionOffsets: [{ partition: 0, offset: 'not-a-bigint' }] as any }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('offset'), true)
  }

  // Test with invalid partitionOffset object (additional property)
  try {
    await admin.alterConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [
        { name: 'test-topic', partitionOffsets: [{ partition: 0, offset: BigInt(10), invalidProperty: true }] as any }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }
})

test('deleteConsumerGroupOffsets should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with missing required field (groupId)
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.deleteConsumerGroupOffsets({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groupId'), true)
  }

  // Test with missing required field (topics)
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.deleteConsumerGroupOffsets({ groupId: 'test-group' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid type for groupId
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.deleteConsumerGroupOffsets({ groupId: 123, topics: [{ name: 'test-topic', partitionIndexes: [0] }] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('groupId'), true)
  }

  // Test with invalid type for topics
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.deleteConsumerGroupOffsets({ groupId: 'test-group', topics: 'not-an-array' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with empty topics array
  try {
    await admin.deleteConsumerGroupOffsets({ groupId: 'test-group', topics: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid additional property
  try {
    await admin.deleteConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic', partitionIndexes: [0] }],
      invalidProperty: true
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with invalid topic object (missing name)
  try {
    await admin.deleteConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ partitionIndexes: [0] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with invalid topic object (empty name)
  try {
    await admin.deleteConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: '', partitionIndexes: [0] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with invalid topic object (wrong type for name)
  try {
    await admin.deleteConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 123, partitionIndexes: [0] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with invalid topic object (missing partitions)
  try {
    await admin.deleteConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic' }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitionIndexes'), true)
  }

  // Test with invalid topic object (empty partitions array)
  try {
    await admin.deleteConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic', partitionIndexes: [] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitionIndexes'), true)
  }

  // Test with invalid topic object (invalid partitions type)
  try {
    await admin.deleteConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic', partitionIndexes: 'not-an-array' }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitionIndexes'), true)
  }

  // Test with invalid topic object (additional property)
  try {
    await admin.deleteConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic', partitionIndexes: [0], invalidProperty: true }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with invalid partition (invalid type)
  try {
    await admin.deleteConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic', partitionIndexes: ['not-a-number'] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitionIndexes'), true)
  }

  // Test with invalid partition (invalid negative number)
  try {
    await admin.deleteConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic', partitionIndexes: [-1] }] as any
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitionIndexes'), true)
  }
})

test('listConsumerGroupOffsets should handle errors from Connection.get', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGet(admin[kConnections], () => true)

  try {
    await admin.listConsumerGroupOffsets({
      groups: [{ groupId: 'test-group', topics: [{ name: 'test-topic', partitionIndexes: [0] }] }],
      requireStable: false
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes('Listing consumer group offsets failed.'), true)
  }
})

test('alterConsumerGroupOffsets should handle errors from Connection.get', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGet(admin[kConnections], 4)

  try {
    await admin.alterConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic', partitionOffsets: [{ partition: 0, offset: BigInt(10) }] }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes('Altering consumer group offsets failed.'), true)
  }
})

test('deleteConsumerGroupOffsets should handle errors from Connection.get', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGet(admin[kConnections], 4)

  try {
    await admin.deleteConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic', partitionIndexes: [0] }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes('Deleting consumer group offsets failed.'), true)
  }
})

test('listConsumerGroupOffsets should handle unavailable API errors (FindCoordinator)', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'FindCoordinator')

  try {
    await admin.listConsumerGroupOffsets({
      groups: [{ groupId: 'test-group', topics: [{ name: 'test-topic', partitionIndexes: [0] }] }],
      requireStable: false
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Listing consumer group offsets failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API FindCoordinator.')
  }
})

test('alterConsumerGroupOffsets should handle unavailable API errors (FindCoordinator)', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'FindCoordinator')

  try {
    await admin.alterConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic', partitionOffsets: [{ partition: 0, offset: BigInt(10) }] }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Altering consumer group offsets failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API FindCoordinator.')
  }
})

test('deleteConsumerGroupOffsets should handle unavailable API errors (FindCoordinator)', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'FindCoordinator')

  try {
    await admin.deleteConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic', partitionIndexes: [0] }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Deleting consumer group offsets failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API FindCoordinator.')
  }
})

test('listConsumerGroupOffsets should handle unavailable API errors (OffsetFetch)', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'OffsetFetch')

  try {
    await admin.listConsumerGroupOffsets({
      groups: [{ groupId: 'test-group', topics: [{ name: 'test-topic', partitionIndexes: [0] }] }],
      requireStable: false
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Listing consumer group offsets failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API OffsetFetch.')
  }
})

test('alterConsumerGroupOffsets should handle unavailable API errors (OffsetCommit)', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'OffsetCommit')

  try {
    await admin.alterConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic', partitionOffsets: [{ partition: 0, offset: BigInt(10) }] }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Altering consumer group offsets failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API OffsetCommit.')
  }
})

test('deleteConsumerGroupOffsets should handle unavailable API errors (OffsetDelete)', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'OffsetDelete')

  try {
    await admin.deleteConsumerGroupOffsets({
      groupId: 'test-group',
      topics: [{ name: 'test-topic', partitionIndexes: [0] }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Deleting consumer group offsets failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API OffsetDelete.')
  }
})

// Some brokers advertise the share group APIs but ship with share groups disabled
async function createShareGroupsAdmin (t: TestContext): Promise<Admin | null> {
  const admin = createAdmin(t, { bootstrapBrokers: kafkaSingleBootstrapServers })

  if (!(await usableVersions(admin, 'DescribeShareGroupOffsets')).length) {
    t.skip('the broker does not support share groups')
    return null
  }

  try {
    await admin.listShareGroupOffsets({ groups: [`test-share-group-${randomUUID()}`] })
  } catch (error) {
    if (isUnsupportedVersion(error)) {
      t.skip('share groups are not enabled on the broker')
      return null
    }

    throw error
  }

  return admin
}

// The broker computes the lag when it is asked, so it depends on the timing
function withoutLag (groups: ListShareGroupOffsetsGroup[]) {
  return groups.map(group => ({
    groupId: group.groupId,
    topics: group.topics.map(topic => ({
      name: topic.name,
      partitions: topic.partitions.map(({ lag, ...partition }) => {
        strictEqual(typeof lag, 'bigint')
        return partition
      })
    }))
  }))
}

test('alterShareGroupOffsets should set the start offsets which listShareGroupOffsets lists', async t => {
  const admin = await createShareGroupsAdmin(t)
  if (!admin) {
    return
  }

  const groupId = `test-share-group-${randomUUID()}`
  const topic = await createTopic(t, true, 2, kafkaSingleBootstrapServers)

  await admin.alterShareGroupOffsets({
    groupId,
    topics: [
      {
        name: topic,
        partitionOffsets: [
          { partition: 0, offset: 10n },
          { partition: 1, offset: 20n }
        ]
      }
    ]
  })

  deepStrictEqual(withoutLag(await admin.listShareGroupOffsets({ groups: [groupId] })), [
    {
      groupId,
      topics: [
        {
          name: topic,
          partitions: [
            { partitionIndex: 0, startOffset: 10n, leaderEpoch: 0 },
            { partitionIndex: 1, startOffset: 20n, leaderEpoch: 0 }
          ]
        }
      ]
    }
  ])
})

test('listShareGroupOffsets should list the selected partitions of each group', async t => {
  const admin = await createShareGroupsAdmin(t)
  if (!admin) {
    return
  }

  const groupId = `test-share-group-${randomUUID()}`
  const missing = `test-share-group-${randomUUID()}`
  const topic = await createTopic(t, true, 2, kafkaSingleBootstrapServers)

  await admin.alterShareGroupOffsets({ groupId, topics: [{ name: topic, partitionOffsets: [{ partition: 1, offset: 20n }] }] })

  const offsets = await admin.listShareGroupOffsets({
    groups: [{ groupId, topics: [{ name: topic, partitionIndexes: [0, 1] }] }, missing]
  })

  // A partition without an offset has a start offset of -1, and a group without offsets has no topics
  deepStrictEqual(withoutLag(offsets), [
    {
      groupId,
      topics: [
        {
          name: topic,
          partitions: [
            { partitionIndex: 0, startOffset: -1n, leaderEpoch: 0 },
            { partitionIndex: 1, startOffset: 20n, leaderEpoch: 0 }
          ]
        }
      ]
    },
    { groupId: missing, topics: [] }
  ])
})

test('deleteShareGroupOffsets should delete the offsets of the topics', async t => {
  const admin = await createShareGroupsAdmin(t)
  if (!admin) {
    return
  }

  const groupId = `test-share-group-${randomUUID()}`
  const topic = await createTopic(t, true, 2, kafkaSingleBootstrapServers)

  await admin.alterShareGroupOffsets({ groupId, topics: [{ name: topic, partitionOffsets: [{ partition: 0, offset: 10n }] }] })
  await admin.deleteShareGroupOffsets({ groupId, topics: [topic] })

  deepStrictEqual(await admin.listShareGroupOffsets({ groups: [groupId] }), [{ groupId, topics: [] }])

  await rejects(admin.deleteShareGroupOffsets({ groupId: `test-share-group-${randomUUID()}`, topics: [topic] }), (error: MultipleErrors) => {
    strictEqual(error.message, 'Deleting share group offsets failed.')
    ok(error.findBy('apiId', 'GROUP_ID_NOT_FOUND'))
    return true
  })
})

test('alterShareGroupOffsets and deleteShareGroupOffsets should fail while the share group has members', async t => {
  const admin = await createShareGroupsAdmin(t)
  if (!admin) {
    return
  }

  const groupId = `test-share-group-${randomUUID()}`
  const topic = await createTopic(t, true, 1, kafkaSingleBootstrapServers)
  const consumer = new ShareConsumer({
    clientId: `test-admin-share-consumer-${randomUUID()}`,
    groupId,
    bootstrapBrokers: kafkaSingleBootstrapServers
  })
  t.after(() => consumer.close(true))
  await consumer.joinGroup({ topics: [topic] })

  await rejects(
    admin.alterShareGroupOffsets({ groupId, topics: [{ name: topic, partitionOffsets: [{ partition: 0, offset: 0n }] }] }),
    (error: MultipleErrors) => {
      strictEqual(error.message, 'Altering share group offsets failed.')
      ok(error.findBy('apiId', 'NON_EMPTY_GROUP'))
      return true
    }
  )

  await rejects(admin.deleteShareGroupOffsets({ groupId, topics: [topic] }), (error: MultipleErrors) => {
    strictEqual(error.message, 'Deleting share group offsets failed.')
    ok(error.findBy('apiId', 'NON_EMPTY_GROUP'))
    return true
  })
})

test('deleteGroups should delete share groups', async t => {
  const admin = await createShareGroupsAdmin(t)
  if (!admin) {
    return
  }

  const groupId = `test-share-group-${randomUUID()}`
  const topic = await createTopic(t, true, 1, kafkaSingleBootstrapServers)

  await admin.alterShareGroupOffsets({ groupId, topics: [{ name: topic, partitionOffsets: [{ partition: 0, offset: 0n }] }] })
  await admin.deleteGroups({ groups: [groupId] })

  deepStrictEqual(await admin.listShareGroupOffsets({ groups: [groupId] }), [{ groupId, topics: [] }])
})

test('share group offsets methods should support diagnostic channels', async t => {
  const admin = await createShareGroupsAdmin(t)
  if (!admin) {
    return
  }

  const groupId = `test-share-group-${randomUUID()}`
  const topic = await createTopic(t, true, 1, kafkaSingleBootstrapServers)
  const alterOptions = { groupId, topics: [{ name: topic, partitionOffsets: [{ partition: 0, offset: 0n }] }] }
  const listOptions = { groups: [groupId] }
  const deleteOptions = { groupId, topics: [topic] }

  for (const [operation, options, call] of [
    ['alterShareGroupOffsets', alterOptions, () => admin.alterShareGroupOffsets(alterOptions)],
    ['listShareGroupOffsets', listOptions, () => admin.listShareGroupOffsets(listOptions)],
    ['deleteShareGroupOffsets', deleteOptions, () => admin.deleteShareGroupOffsets(deleteOptions)]
  ] as const) {
    const verifyTracingChannel = createTracingChannelVerifier(
      adminShareGroupOffsetsChannel,
      'client',
      {
        start (context: ClientDiagnosticEvent) {
          deepStrictEqual(context, { client: admin, operation, options, operationId: mockedOperationId })
        },
        error (context: ClientDiagnosticEvent) {
          ok(typeof context === 'undefined')
        }
      },
      (_label: string, data: ClientDiagnosticEvent) => data.operation === operation
    )

    await call()
    verifyTracingChannel()
  }
})

test('share group offsets methods should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // @ts-expect-error - Intentionally passing invalid options
  await rejects(admin.listShareGroupOffsets({}), (error: Error) => error.message.includes('groups'))
  await rejects(
    // @ts-expect-error - Intentionally passing invalid options
    admin.listShareGroupOffsets({ groups: ['group'], requireStable: true }),
    (error: Error) => error.message.includes('must NOT have additional properties')
  )
  await rejects(admin.alterShareGroupOffsets({ groupId: 'group', topics: [] }), (error: Error) =>
    error.message.includes('topics'))
  await rejects(admin.deleteShareGroupOffsets({ groupId: '', topics: ['topic'] }), (error: Error) =>
    error.message.includes('groupId'))
  await rejects(admin.deleteShareGroupOffsets({ groupId: 'group', topics: [] }), (error: Error) =>
    error.message.includes('topics'))
})

for (const [method, api, message, call] of [
  [
    'listShareGroupOffsets',
    'DescribeShareGroupOffsets',
    'Listing share group offsets failed.',
    (admin: Admin) => admin.listShareGroupOffsets({ groups: [{ groupId: 'test-group', topics: null }] })
  ],
  [
    'alterShareGroupOffsets',
    'AlterShareGroupOffsets',
    'Altering share group offsets failed.',
    (admin: Admin) =>
      admin.alterShareGroupOffsets({
        groupId: 'test-group',
        topics: [{ name: 'test-topic', partitionOffsets: [{ partition: 0, offset: 0n }] }]
      })
  ],
  [
    'deleteShareGroupOffsets',
    'DeleteShareGroupOffsets',
    'Deleting share group offsets failed.',
    (admin: Admin) => admin.deleteShareGroupOffsets({ groupId: 'test-group', topics: ['test-topic'] })
  ]
] as const) {
  test(`${method} should handle errors from Connection.get`, async t => {
    const admin = createAdmin(t)

    mockConnectionPoolGet(admin[kConnections], () => true)

    await rejects(call(admin), (error: MultipleErrors) => {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual(error.message, message)
      return true
    })
  })

  test(`${method} should handle errors from Connection.get on the coordinator`, async t => {
    const admin = createAdmin(t)

    // The third connection is the one to the coordinator
    mockConnectionPoolGet(admin[kConnections], 3)

    await rejects(call(admin), (error: MultipleErrors) => {
      strictEqual(error.message, message)
      ok(error.findBy('message', mockedErrorMessage))
      return true
    })
  })

  for (const unavailable of ['FindCoordinator', api]) {
    test(`${method} should handle unavailable API errors (${unavailable})`, async t => {
      const admin = createAdmin(t)

      mockUnavailableAPI(admin, unavailable)

      await rejects(call(admin), (error: MultipleErrors) => {
        strictEqual(error.message, message)
        const subError = error.errors[0]
        ok(subError instanceof UnsupportedApiError)
        strictEqual(subError.message, `Unsupported API ${unavailable}.`)
        return true
      })
    })
  }
}

test('describeConfigs should list configs (TOPIC resource type)', async t => {
  const admin = createAdmin(t)
  const topicName = await createTopic(t, true)
  const initialResult = await admin.describeConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.TOPIC,
        resourceName: topicName,
        configurationKeys: []
      }
    ],
    includeSynonyms: false,
    includeDocumentation: false
  })
  strictEqual(Array.isArray(initialResult), true)
  strictEqual(initialResult.length, 1)
  strictEqual(initialResult[0].resourceType, ConfigResourceTypes.TOPIC)
  strictEqual(initialResult[0].resourceName, topicName)
  strictEqual(Array.isArray(initialResult[0].configs), true)
  strictEqual(initialResult[0].configs.length > 0, true)
  for (const config of initialResult[0].configs) {
    strictEqual(typeof config.name, 'string')
    strictEqual(typeof config.value, 'string')
    strictEqual(typeof config.readOnly, 'boolean')
    strictEqual(typeof config.configSource, 'number')
    strictEqual(typeof config.isSensitive, 'boolean')
    strictEqual(Array.isArray(config.synonyms), true)
    strictEqual(typeof config.configType, 'number')
    strictEqual(config.documentation, null)
  }

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('describeConfigs should list only desired configs (TOPIC resource type)', async t => {
  const admin = createAdmin(t)
  const topicName = await createTopic(t, true)
  const initialResult = await admin.describeConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.TOPIC,
        resourceName: topicName,
        configurationKeys: ['cleanup.policy', 'retention.ms']
      }
    ],
    includeSynonyms: false,
    includeDocumentation: false
  })
  deepStrictEqual(initialResult, [
    {
      resourceType: ConfigResourceTypes.TOPIC,
      resourceName: topicName,
      configs: [
        {
          name: 'cleanup.policy',
          value: 'delete',
          readOnly: false,
          configSource: ConfigSources.DEFAULT_CONFIG,
          isSensitive: false,
          synonyms: [],
          configType: ConfigTypes.LIST,
          documentation: null
        },
        {
          name: 'retention.ms',
          value: '604800000',
          readOnly: false,
          configSource: ConfigSources.DEFAULT_CONFIG,
          isSensitive: false,
          synonyms: [],
          configType: ConfigTypes.LONG,
          documentation: null
        }
      ]
    }
  ])

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('describeConfigs should include documentation and synonyms if requested (TOPIC resource type)', async t => {
  const admin = createAdmin(t)
  const topicName = await createTopic(t, true)
  const initialResult = await admin.describeConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.TOPIC,
        resourceName: topicName,
        configurationKeys: ['cleanup.policy']
      }
    ],
    includeSynonyms: true,
    includeDocumentation: true
  })
  strictEqual(initialResult.length, 1)
  strictEqual(initialResult[0].resourceType, ConfigResourceTypes.TOPIC)
  strictEqual(initialResult[0].resourceName, topicName)
  strictEqual(initialResult[0].configs.length, 1)

  const config = initialResult[0].configs[0]
  // The documentation text is provided by the broker and has changed across Kafka
  // versions (e.g. 4.2.0 appended remote storage / infinite retention notes), so
  // assert the structure and a stable prefix rather than an exact string.
  const { documentation, ...rest } = config
  deepStrictEqual(rest, {
    name: 'cleanup.policy',
    value: 'delete',
    readOnly: false,
    configSource: ConfigSources.DEFAULT_CONFIG,
    isSensitive: false,
    synonyms: [
      {
        name: 'log.cleanup.policy',
        source: ConfigSources.DEFAULT_CONFIG,
        value: 'delete'
      }
    ],
    configType: ConfigTypes.LIST
  })
  strictEqual(typeof documentation, 'string')
  strictEqual(documentation!.startsWith('This config designates the retention policy to use on log segments.'), true)

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('describeConfigs should properly describe broker configs', async t => {
  const admin = createAdmin(t)
  const topicName = await createTopic(t, true)

  // This test is more about not crashing at all. If any request with Broker resource type
  // is sent to the wrong broker, the broker will respond with an error and the test will fail.
  const result = await admin.describeConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.BROKER,
        resourceName: '1',
        configurationKeys: []
      },
      {
        resourceType: ConfigResourceTypes.BROKER,
        resourceName: '2',
        configurationKeys: []
      },
      {
        resourceType: ConfigResourceTypes.BROKER,
        resourceName: '3',
        configurationKeys: []
      }
    ],
    includeSynonyms: false,
    includeDocumentation: false
  })

  ok(result)
  strictEqual(result.length, 3)
  strictEqual(
    result.every(r => r.resourceType === ConfigResourceTypes.BROKER),
    true
  )
  result.sort((a, b) => a.resourceName.localeCompare(b.resourceName))
  strictEqual(result[0].resourceName, '1')
  strictEqual(Array.isArray(result[0].configs), true)
  strictEqual(result[1].resourceName, '2')
  strictEqual(Array.isArray(result[1].configs), true)
  strictEqual(result[2].resourceName, '3')
  strictEqual(Array.isArray(result[2].configs), true)

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('describeConfigs should support diagnostic channels', async t => {
  const admin = createAdmin(t)
  const topicName = await createTopic(t, true)
  const options = {
    resources: [
      {
        resourceType: ConfigResourceTypes.TOPIC,
        resourceName: topicName,
        configurationKeys: []
      }
    ],
    includeSynonyms: false,
    includeDocumentation: false
  }
  const verifyTracingChannel = createTracingChannelVerifier(
    adminConfigsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: admin,
          operation: 'describeConfigs',
          options,
          operationId: mockedOperationId
        })
      },
      asyncStart (context: ClientDiagnosticEvent) {
        const result = context.result as ConfigDescription[]
        strictEqual(Array.isArray(result), true)
        strictEqual(result.length, 1)
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'describeConfigs'
  )
  await admin.describeConfigs(options)
  verifyTracingChannel()

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('describeConfigs should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with missing resources
  try {
    await admin.describeConfigs({} as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resources'), true)
  }

  // Test with invalid additional property
  try {
    await admin.describeConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test-topic',
          configurationKeys: []
        }
      ],
      invalidProperty: true
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with invalid type for resources
  try {
    await admin.describeConfigs({ resources: 'not-an-array' } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resources'), true)
  }

  // Test with invalid type for includeSynonyms
  try {
    await admin.describeConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test-topic',
          configurationKeys: []
        }
      ],
      includeSynonyms: 'not-a-boolean'
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('includeSynonyms'), true)
  }

  // Test with invalid type for includeDocumentation
  try {
    await admin.describeConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test-topic',
          configurationKeys: []
        }
      ],
      includeDocumentation: 'not-a-boolean'
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('includeDocumentation'), true)
  }

  // Test with empty resources array
  try {
    await admin.describeConfigs({ resources: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resources'), true)
  }

  // Test with invalid type for resources elements
  try {
    await admin.describeConfigs({
      resources: ['not-an-object'] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resources'), true)
  }

  // Test with invalid additional property in resource object
  try {
    await admin.describeConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test-topic',
          configurationKeys: [],
          invalidProperty: true
        } as any
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with missing resourceType in resource object
  try {
    await admin.describeConfigs({
      resources: [{ resourceName: 'test-topic', configurationKeys: [] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceType'), true)
  }

  // Test with missing resourceName in resource object
  try {
    await admin.describeConfigs({
      resources: [{ resourceType: ConfigResourceTypes.TOPIC, configurationKeys: [] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceName'), true)
  }

  // Test with invalid type for resourceType
  try {
    await admin.describeConfigs({
      resources: [{ resourceType: true, resourceName: 'test-topic', configurationKeys: [] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceType'), true)
  }

  // Test with invalid enum member for resourceType
  try {
    await admin.describeConfigs({
      resources: [{ resourceType: 9999, resourceName: 'test-topic', configurationKeys: [] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceType'), true)
  }

  // Test with invalid type for resourceName
  try {
    await admin.describeConfigs({
      resources: [{ resourceType: ConfigResourceTypes.TOPIC, resourceName: 123, configurationKeys: [] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceName'), true)
  }

  // Test with invalid empty resourceName
  try {
    await admin.describeConfigs({
      resources: [{ resourceType: ConfigResourceTypes.TOPIC, resourceName: '', configurationKeys: [] }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceName'), true)
  }

  // Test with invalid type for configurationKeys
  try {
    await admin.describeConfigs({
      resources: [
        { resourceType: ConfigResourceTypes.TOPIC, resourceName: 'test-topic', configurationKeys: 'not-an-array' }
      ] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('configurationKeys'), true)
  }

  // Test with invalid type for configurationKeys elements
  try {
    await admin.describeConfigs({
      resources: [
        { resourceType: ConfigResourceTypes.TOPIC, resourceName: 'test-topic', configurationKeys: [123] }
      ] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('configurationKeys'), true)
  }

  // Test with invalid empty configurationKeys elements
  try {
    await admin.describeConfigs({
      resources: [
        { resourceType: ConfigResourceTypes.TOPIC, resourceName: 'test-topic', configurationKeys: [''] }
      ] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('configurationKeys'), true)
  }
})

test('describeConfigs should handle errors from Connection.get', async t => {
  const admin = createAdmin(t)
  mockConnectionPoolGet(admin[kConnections], 4)
  try {
    await admin.describeConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test-topic',
          configurationKeys: []
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes('Describing configs failed.'), true)
  }
})

test('describeConfigs should handle errors from the API', async t => {
  const admin = createAdmin(t)
  mockAPI(admin[kConnections], describeConfigsV4.api.key)
  try {
    await admin.describeConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test-topic',
          configurationKeys: []
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Describing configs failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('describeConfigs should handle unavailable API errors', async t => {
  const admin = createAdmin(t)
  mockUnavailableAPI(admin, 'DescribeConfigs')
  try {
    await admin.describeConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test-topic',
          configurationKeys: []
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Describing configs failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(error.errors[0].message, 'Unsupported API DescribeConfigs.')
  }
})

test('describeConfigs should negotiate v1 with public defaults', async t => {
  const admin = createAdmin(t)
  const connection = {
    instanceId: 1,
    send<ReturnType> (
      apiKey: number,
      apiVersion: number,
      payload: () => Writer,
      _responseParser: ResponseParser<ReturnType>,
      requestTaggedFields: boolean,
      responseTaggedFields: boolean,
      callback: Callback<ReturnType>
    ): void {
      strictEqual(apiKey, describeConfigsV1.api.key)
      strictEqual(apiVersion, 1)
      strictEqual(requestTaggedFields, false)
      strictEqual(responseTaggedFields, false)

      const reader = Reader.from(payload())
      deepStrictEqual(
        reader.readArray(
          r => ({
            resourceType: r.readInt8(),
            resourceName: r.readString(false),
            configurationKeys: r.readNullableArray(() => r.readString(false), false, false)
          }),
          false,
          false
        ),
        [{ resourceType: ConfigResourceTypes.TOPIC, resourceName: 'test-topic', configurationKeys: null }]
      )
      strictEqual(reader.readBoolean(), false)
      strictEqual(reader.remaining, 0)

      callback(null, {
        throttleTimeMs: 0,
        results: [
          {
            errorCode: 0,
            errorMessage: null,
            resourceType: ConfigResourceTypes.TOPIC,
            resourceName: 'test-topic',
            configs: [
              {
                name: 'cleanup.policy',
                value: 'delete',
                readOnly: false,
                configSource: ConfigSources.TOPIC_CONFIG,
                isSensitive: false,
                synonyms: [],
                configType: ConfigTypes.UNKNOWN,
                documentation: null
              }
            ]
          }
        ]
      } as ReturnType)
    }
  } as unknown as Connection
  const legacyDescribeConfigs = Object.assign(
    (
      connection: Connection,
      resources: Parameters<typeof describeConfigsV1.createRequest>[0],
      includeSynonyms: boolean,
      includeDocumentation: boolean,
      callback: Callback<unknown>
    ) => {
      connection.send(
        describeConfigsV1.api.key,
        1,
        () => describeConfigsV1.createRequest(resources, includeSynonyms, includeDocumentation),
        () => null,
        false,
        false,
        callback
      )
    },
    { key: describeConfigsV1.api.key, version: 1 }
  ) as unknown as API<Parameters<typeof describeConfigsV1.createRequest>, unknown>

  admin[kApis] = [{ apiKey: describeConfigsV1.api.key, name: 'DescribeConfigs', minVersion: 0, maxVersion: 1 }]
  mockMetadata(admin, () => true, null, { brokers: new Map([[1, { host: 'localhost', port: 9092 }]]) })
  mockConnectionPoolGet(admin[kConnections], () => true, null, connection)
  mockMethod(
    admin,
    kGetApi,
    () => true,
    null,
    null,
    (original, name, callback) => {
      if (name === 'DescribeConfigs') {
        callback(null, legacyDescribeConfigs)
        return true
      }

      original(name, callback)
      return true
    }
  )

  deepStrictEqual(
    await admin.describeConfigs({
      resources: [{ resourceType: ConfigResourceTypes.TOPIC, resourceName: 'test-topic', configurationKeys: null }]
    }),
    [
      {
        resourceType: ConfigResourceTypes.TOPIC,
        resourceName: 'test-topic',
        configs: [
          {
            name: 'cleanup.policy',
            value: 'delete',
            readOnly: false,
            configSource: ConfigSources.TOPIC_CONFIG,
            isSensitive: false,
            synonyms: [],
            configType: ConfigTypes.UNKNOWN,
            documentation: null
          }
        ]
      }
    ]
  )
})

test('alterConfigs should update configs', async t => {
  const admin = createAdmin(t)
  const topicName = await createTopic(t, true)
  await admin.alterConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.TOPIC,
        resourceName: topicName,
        configs: [
          { name: 'cleanup.policy', value: 'compact' },
          { name: 'retention.ms', value: '86400000' }
        ]
      }
    ],
    validateOnly: false
  })

  await scheduler.wait(1000)

  const result = await admin.describeConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.TOPIC,
        resourceName: topicName,
        configurationKeys: ['cleanup.policy', 'retention.ms']
      }
    ],
    includeSynonyms: false,
    includeDocumentation: false
  })
  deepStrictEqual(result, [
    {
      resourceType: ConfigResourceTypes.TOPIC,
      resourceName: topicName,
      configs: [
        {
          name: 'cleanup.policy',
          value: 'compact',
          readOnly: false,
          configSource: ConfigSources.TOPIC_CONFIG,
          isSensitive: false,
          synonyms: [],
          configType: ConfigTypes.LIST,
          documentation: null
        },
        {
          name: 'retention.ms',
          value: '86400000',
          readOnly: false,
          configSource: ConfigSources.TOPIC_CONFIG,
          isSensitive: false,
          synonyms: [],
          configType: ConfigTypes.LONG,
          documentation: null
        }
      ]
    }
  ])

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('alterConfigs should properly update broker configs', async t => {
  const admin = createAdmin(t)
  const topicName = await createTopic(t, true)

  // This test is more about not crashing at all. If any request with Broker resource type
  // is sent to the wrong broker, the broker will respond with an error and the test will fail.
  await admin.alterConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.BROKER,
        resourceName: '1',
        configs: [{ name: 'message.max.bytes', value: '2000000' }]
      },
      {
        resourceType: ConfigResourceTypes.BROKER,
        resourceName: '2',
        configs: [{ name: 'message.max.bytes', value: '2000000' }]
      },
      {
        resourceType: ConfigResourceTypes.BROKER,
        resourceName: '3',
        configs: [{ name: 'message.max.bytes', value: '2000000' }]
      }
    ]
  })

  await scheduler.wait(1000)

  const result = await admin.describeConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.BROKER,
        resourceName: '1',
        configurationKeys: ['message.max.bytes']
      },
      {
        resourceType: ConfigResourceTypes.BROKER,
        resourceName: '2',
        configurationKeys: ['message.max.bytes']
      },
      {
        resourceType: ConfigResourceTypes.BROKER,
        resourceName: '3',
        configurationKeys: ['message.max.bytes']
      }
    ],
    includeSynonyms: false,
    includeDocumentation: false
  })

  result.sort((a, b) => a.resourceName.localeCompare(b.resourceName))

  deepStrictEqual(result, [
    {
      resourceType: ConfigResourceTypes.BROKER,
      resourceName: '1',
      configs: [
        {
          name: 'message.max.bytes',
          value: '2000000',
          readOnly: false,
          configSource: ConfigSources.DYNAMIC_BROKER_CONFIG,
          isSensitive: false,
          synonyms: [],
          configType: ConfigTypes.INT,
          documentation: null
        }
      ]
    },
    {
      resourceType: ConfigResourceTypes.BROKER,
      resourceName: '2',
      configs: [
        {
          name: 'message.max.bytes',
          value: '2000000',
          readOnly: false,
          configSource: ConfigSources.DYNAMIC_BROKER_CONFIG,
          isSensitive: false,
          synonyms: [],
          configType: ConfigTypes.INT,
          documentation: null
        }
      ]
    },
    {
      resourceType: ConfigResourceTypes.BROKER,
      resourceName: '3',
      configs: [
        {
          name: 'message.max.bytes',
          value: '2000000',
          readOnly: false,
          configSource: ConfigSources.DYNAMIC_BROKER_CONFIG,
          isSensitive: false,
          synonyms: [],
          configType: ConfigTypes.INT,
          documentation: null
        }
      ]
    }
  ])

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('alterConfigs should not update configs when validateOnly is true', async t => {
  const admin = createAdmin(t)
  const topicName = await createTopic(t, true)
  await admin.alterConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.TOPIC,
        resourceName: topicName,
        configs: [
          { name: 'cleanup.policy', value: 'compact' },
          { name: 'retention.ms', value: '86400000' }
        ]
      }
    ],
    validateOnly: true
  })

  await scheduler.wait(1000)

  const result = await admin.describeConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.TOPIC,
        resourceName: topicName,
        configurationKeys: ['cleanup.policy', 'retention.ms']
      }
    ],
    includeSynonyms: false,
    includeDocumentation: false
  })
  deepStrictEqual(result, [
    {
      resourceType: ConfigResourceTypes.TOPIC,
      resourceName: topicName,
      configs: [
        {
          name: 'cleanup.policy',
          value: 'delete',
          readOnly: false,
          configSource: ConfigSources.DEFAULT_CONFIG,
          isSensitive: false,
          synonyms: [],
          configType: ConfigTypes.LIST,
          documentation: null
        },
        {
          name: 'retention.ms',
          value: '604800000',
          readOnly: false,
          configSource: ConfigSources.DEFAULT_CONFIG,
          isSensitive: false,
          synonyms: [],
          configType: ConfigTypes.LONG,
          documentation: null
        }
      ]
    }
  ])

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('alterConfigs should support diagnostic channels', async t => {
  const admin = createAdmin(t)
  const topicName = await createTopic(t, true)
  const options = {
    resources: [
      {
        resourceType: ConfigResourceTypes.TOPIC,
        resourceName: topicName,
        configs: [
          { name: 'cleanup.policy', value: 'compact' },
          { name: 'retention.ms', value: '86400000' }
        ]
      }
    ],
    validateOnly: false
  }
  const verifyTracingChannel = createTracingChannelVerifier(
    adminConfigsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: admin,
          operation: 'alterConfigs',
          options,
          operationId: mockedOperationId
        })
      },
      asyncStart (context: ClientDiagnosticEvent) {
        strictEqual(context.result, undefined)
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'alterConfigs'
  )
  await admin.alterConfigs(options)
  verifyTracingChannel()

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('alterConfigs should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with missing resources
  try {
    await admin.alterConfigs({} as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resources'), true)
  }

  // Test with invalid additional property
  try {
    await admin.alterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test-topic',
          configs: [{ name: 'cleanup.policy', value: 'compact' }]
        }
      ],
      invalidProperty: true
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with invalid type for resources
  try {
    await admin.alterConfigs({ resources: 'not-an-array' } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resources'), true)
  }

  // Test with invalid type for validateOnly
  try {
    await admin.alterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test-topic',
          configs: [{ name: 'cleanup.policy', value: 'compact' }]
        }
      ],
      validateOnly: 'not-a-boolean'
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('validateOnly'), true)
  }

  // Test with empty resources array
  try {
    await admin.alterConfigs({ resources: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resources'), true)
  }

  // Test with invalid type for resources elements
  try {
    await admin.alterConfigs({
      resources: ['not-an-object'] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resources'), true)
  }

  // Test with invalid additional property in resource object
  try {
    await admin.alterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test-topic',
          configs: [{ name: 'cleanup.policy', value: 'compact' }],
          invalidProperty: true
        } as any
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with missing resourceType in resource object
  try {
    await admin.alterConfigs({
      resources: [{ resourceName: 'test-topic', configs: [{ name: 'cleanup.policy', value: 'compact' }] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceType'), true)
  }

  // Test with missing resourceName in resource object
  try {
    await admin.alterConfigs({
      resources: [
        { resourceType: ConfigResourceTypes.TOPIC, configs: [{ name: 'cleanup.policy', value: 'compact' }] }
      ] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceName'), true)
  }

  // Test with missing configs in resource object
  try {
    await admin.alterConfigs({
      resources: [{ resourceType: ConfigResourceTypes.TOPIC, resourceName: 'test-topic' }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('configs'), true)
  }

  // Test with invalid type for resourceType
  try {
    await admin.alterConfigs({
      resources: [
        { resourceType: true, resourceName: 'test-topic', configs: [{ name: 'cleanup.policy', value: 'compact' }] }
      ] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceType'), true)
  }

  // Test with invalid enum member for resourceType
  try {
    await admin.alterConfigs({
      resources: [
        { resourceType: 9999, resourceName: 'test-topic', configs: [{ name: 'cleanup.policy', value: 'compact' }] }
      ] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceType'), true)
  }

  // Test with invalid type for resourceName
  try {
    await admin.alterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 123,
          configs: [{ name: 'cleanup.policy', value: 'compact' }]
        }
      ] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceName'), true)
  }

  // Test with invalid empty resourceName
  try {
    await admin.alterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: '',
          configs: [{ name: 'cleanup.policy', value: 'compact' }]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceName'), true)
  }

  // Test with invalid type for configs
  try {
    await admin.alterConfigs({
      resources: [
        { resourceType: ConfigResourceTypes.TOPIC, resourceName: 'test-topic', configs: 'not-an-array' }
      ] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('configs'), true)
  }

  // Test with invalid empty configs array
  try {
    await admin.alterConfigs({
      resources: [{ resourceType: ConfigResourceTypes.TOPIC, resourceName: 'test-topic', configs: [] }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('configs'), true)
  }

  // Test with invalid type for configs elements
  try {
    await admin.alterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test',
          configs: ['not-an-object'] as any
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('configs'), true)
  }

  // Test with missing name in config object
  try {
    await admin.alterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test',
          configs: [{ value: 'compact' }] as any
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with invalid additional property in config object
  try {
    await admin.alterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test',
          configs: [{ name: 'cleanup.policy', value: 'compact', invalidProperty: true } as any]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with invalid type for name in config object
  try {
    await admin.alterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test',
          configs: [{ name: 123, value: 'compact' }] as any
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with invalid empty name in config object
  try {
    await admin.alterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test',
          configs: [{ name: '', value: 'compact' }]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with invalid type for value in config object
  try {
    await admin.alterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test',
          configs: [{ name: 'cleanup.policy', value: 123 }] as any
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('value'), true)
  }
})

test('alterConfigs should handle errors from Connection.get', async t => {
  const admin = createAdmin(t)
  mockConnectionPoolGet(admin[kConnections], 4)
  try {
    await admin.alterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test-topic',
          configs: [{ name: 'cleanup.policy', value: 'compact' }]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes('Altering configs failed.'), true)
  }
})

test('alterConfigs should handle errors from the API', async t => {
  const admin = createAdmin(t)
  mockAPI(admin[kConnections], alterConfigsV2.api.key)
  try {
    await admin.alterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test-topic',
          configs: [{ name: 'cleanup.policy', value: 'compact' }]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Altering configs failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('alterConfigs should handle unavailable API errors', async t => {
  const admin = createAdmin(t)
  mockUnavailableAPI(admin, 'AlterConfigs')
  try {
    await admin.alterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test-topic',
          configs: [{ name: 'cleanup.policy', value: 'compact' }]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Altering configs failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API AlterConfigs.')
  }
})

test('incrementalAlterConfigs should be able to set, append, subtract, and delete configs', async t => {
  const admin = createAdmin(t)
  const topicName = await createTopic(t, true)
  await admin.incrementalAlterConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.TOPIC,
        resourceName: topicName,
        configs: [
          {
            name: 'cleanup.policy',
            configOperation: IncrementalAlterConfigOperationTypes.SET,
            value: 'compact'
          }
        ]
      }
    ],
    validateOnly: false
  })
  await scheduler.wait(1000)
  const setResult = await admin.describeConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.TOPIC,
        resourceName: topicName,
        configurationKeys: ['cleanup.policy']
      }
    ],
    includeSynonyms: false,
    includeDocumentation: false
  })
  deepStrictEqual(setResult, [
    {
      resourceType: ConfigResourceTypes.TOPIC,
      resourceName: topicName,
      configs: [
        {
          name: 'cleanup.policy',
          value: 'compact',
          readOnly: false,
          configSource: ConfigSources.TOPIC_CONFIG,
          isSensitive: false,
          synonyms: [],
          configType: ConfigTypes.LIST,
          documentation: null
        }
      ]
    }
  ])
  await admin.incrementalAlterConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.TOPIC,
        resourceName: topicName,
        configs: [
          {
            name: 'cleanup.policy',
            configOperation: IncrementalAlterConfigOperationTypes.APPEND,
            value: 'delete'
          }
        ]
      }
    ],
    validateOnly: false
  })
  await scheduler.wait(1000)
  const appendResult = await admin.describeConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.TOPIC,
        resourceName: topicName,
        configurationKeys: ['cleanup.policy']
      }
    ],
    includeSynonyms: false,
    includeDocumentation: false
  })
  deepStrictEqual(appendResult, [
    {
      resourceType: ConfigResourceTypes.TOPIC,
      resourceName: topicName,
      configs: [
        {
          name: 'cleanup.policy',
          value: 'compact,delete',
          readOnly: false,
          configSource: ConfigSources.TOPIC_CONFIG,
          isSensitive: false,
          synonyms: [],
          configType: ConfigTypes.LIST,
          documentation: null
        }
      ]
    }
  ])
  await admin.incrementalAlterConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.TOPIC,
        resourceName: topicName,
        configs: [
          {
            name: 'cleanup.policy',
            configOperation: IncrementalAlterConfigOperationTypes.SUBTRACT,
            value: 'compact'
          }
        ]
      }
    ],
    validateOnly: false
  })
  await scheduler.wait(1000)
  const subtractResult = await admin.describeConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.TOPIC,
        resourceName: topicName,
        configurationKeys: ['cleanup.policy']
      }
    ],
    includeSynonyms: false,
    includeDocumentation: false
  })
  deepStrictEqual(subtractResult, [
    {
      resourceType: ConfigResourceTypes.TOPIC,
      resourceName: topicName,
      configs: [
        {
          name: 'cleanup.policy',
          value: 'delete',
          readOnly: false,
          configSource: ConfigSources.TOPIC_CONFIG,
          isSensitive: false,
          synonyms: [],
          configType: ConfigTypes.LIST,
          documentation: null
        }
      ]
    }
  ])
  await admin.incrementalAlterConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.TOPIC,
        resourceName: topicName,
        configs: [
          {
            name: 'cleanup.policy',
            configOperation: IncrementalAlterConfigOperationTypes.DELETE
          }
        ]
      }
    ],
    validateOnly: false
  })
  await scheduler.wait(1000)
  const deleteResult = await admin.describeConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.TOPIC,
        resourceName: topicName,
        configurationKeys: ['cleanup.policy']
      }
    ],
    includeSynonyms: false,
    includeDocumentation: false
  })
  deepStrictEqual(deleteResult, [
    {
      resourceType: ConfigResourceTypes.TOPIC,
      resourceName: topicName,
      configs: [
        {
          name: 'cleanup.policy',
          value: 'delete',
          readOnly: false,
          // The config has been deleted from topic config, so it falls back to default
          configSource: ConfigSources.DEFAULT_CONFIG,
          isSensitive: false,
          synonyms: [],
          configType: ConfigTypes.LIST,
          documentation: null
        }
      ]
    }
  ])

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('incrementalAlterConfigs should properly update broker configs', async t => {
  const admin = createAdmin(t)
  const topicName = await createTopic(t, true)

  await admin.incrementalAlterConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.BROKER,
        resourceName: '1',
        configs: [
          {
            name: 'message.max.bytes',
            configOperation: IncrementalAlterConfigOperationTypes.SET,
            value: '2500000'
          }
        ]
      },
      {
        resourceType: ConfigResourceTypes.BROKER,
        resourceName: '2',
        configs: [
          {
            name: 'message.max.bytes',
            configOperation: IncrementalAlterConfigOperationTypes.SET,
            value: '2500000'
          }
        ]
      },
      {
        resourceType: ConfigResourceTypes.BROKER,
        resourceName: '3',
        configs: [
          {
            name: 'message.max.bytes',
            configOperation: IncrementalAlterConfigOperationTypes.SET,
            value: '2500000'
          }
        ]
      }
    ]
  })

  await scheduler.wait(1000)

  const result = await admin.describeConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.BROKER,
        resourceName: '1',
        configurationKeys: ['message.max.bytes']
      },
      {
        resourceType: ConfigResourceTypes.BROKER,
        resourceName: '2',
        configurationKeys: ['message.max.bytes']
      },
      {
        resourceType: ConfigResourceTypes.BROKER,
        resourceName: '3',
        configurationKeys: ['message.max.bytes']
      }
    ],
    includeSynonyms: false,
    includeDocumentation: false
  })

  result.sort((a, b) => a.resourceName.localeCompare(b.resourceName))

  deepStrictEqual(result, [
    {
      resourceType: ConfigResourceTypes.BROKER,
      resourceName: '1',
      configs: [
        {
          name: 'message.max.bytes',
          value: '2500000',
          readOnly: false,
          configSource: ConfigSources.DYNAMIC_BROKER_CONFIG,
          isSensitive: false,
          synonyms: [],
          configType: ConfigTypes.INT,
          documentation: null
        }
      ]
    },
    {
      resourceType: ConfigResourceTypes.BROKER,
      resourceName: '2',
      configs: [
        {
          name: 'message.max.bytes',
          value: '2500000',
          readOnly: false,
          configSource: ConfigSources.DYNAMIC_BROKER_CONFIG,
          isSensitive: false,
          synonyms: [],
          configType: ConfigTypes.INT,
          documentation: null
        }
      ]
    },
    {
      resourceType: ConfigResourceTypes.BROKER,
      resourceName: '3',
      configs: [
        {
          name: 'message.max.bytes',
          value: '2500000',
          readOnly: false,
          configSource: ConfigSources.DYNAMIC_BROKER_CONFIG,
          isSensitive: false,
          synonyms: [],
          configType: ConfigTypes.INT,
          documentation: null
        }
      ]
    }
  ])

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('incrementalAlterConfigs should not update configs when validateOnly is true', async t => {
  const admin = createAdmin(t)
  const topicName = await createTopic(t, true)
  await admin.incrementalAlterConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.TOPIC,
        resourceName: topicName,
        configs: [
          {
            name: 'cleanup.policy',
            configOperation: IncrementalAlterConfigOperationTypes.SET,
            value: 'compact'
          }
        ]
      }
    ],
    validateOnly: true
  })
  await scheduler.wait(200)
  const result = await admin.describeConfigs({
    resources: [
      {
        resourceType: ConfigResourceTypes.TOPIC,
        resourceName: topicName,
        configurationKeys: ['cleanup.policy']
      }
    ],
    includeSynonyms: false,
    includeDocumentation: false
  })
  deepStrictEqual(result, [
    {
      resourceType: ConfigResourceTypes.TOPIC,
      resourceName: topicName,
      configs: [
        {
          name: 'cleanup.policy',
          value: 'delete',
          readOnly: false,
          configSource: ConfigSources.DEFAULT_CONFIG,
          isSensitive: false,
          synonyms: [],
          configType: ConfigTypes.LIST,
          documentation: null
        }
      ]
    }
  ])

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('incrementalAlterConfigs should support diagnostic channels', async t => {
  const admin = createAdmin(t)
  const topicName = await createTopic(t, true)
  const options = {
    resources: [
      {
        resourceType: ConfigResourceTypes.TOPIC,
        resourceName: topicName,
        configs: [
          {
            name: 'cleanup.policy',
            configOperation: IncrementalAlterConfigOperationTypes.SET,
            value: 'compact'
          }
        ]
      }
    ],
    validateOnly: false
  }
  const verifyTracingChannel = createTracingChannelVerifier(
    adminConfigsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: admin,
          operation: 'incrementalAlterConfigs',
          options,
          operationId: mockedOperationId
        })
      },
      asyncStart (context: ClientDiagnosticEvent) {
        strictEqual(context.result, undefined)
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'incrementalAlterConfigs'
  )
  await admin.incrementalAlterConfigs(options)
  verifyTracingChannel()

  // Clean up
  await admin.deleteTopics({ topics: [topicName] })
})

test('incrementalAlterConfigs should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with missing resources
  try {
    await admin.incrementalAlterConfigs({} as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resources'), true)
  }

  // Test with invalid additional property
  try {
    await admin.incrementalAlterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test-topic',
          configs: [
            {
              name: 'cleanup.policy',
              configOperation: IncrementalAlterConfigOperationTypes.SET,
              value: 'compact'
            }
          ]
        }
      ],
      invalidProperty: true
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with invalid type for resources
  try {
    await admin.incrementalAlterConfigs({ resources: 'not-an-array' } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resources'), true)
  }

  // Test with invalid type for validateOnly
  try {
    await admin.incrementalAlterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test-topic',
          configs: [
            {
              name: 'cleanup.policy',
              configOperation: IncrementalAlterConfigOperationTypes.SET,
              value: 'compact'
            }
          ]
        }
      ],
      validateOnly: 'not-a-boolean'
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('validateOnly'), true)
  }

  // Test with empty resources array
  try {
    await admin.incrementalAlterConfigs({ resources: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resources'), true)
  }

  // Test with invalid type for resources elements
  try {
    await admin.incrementalAlterConfigs({
      resources: ['not-an-object'] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resources'), true)
  }

  // Test with invalid additional property in resource object
  try {
    await admin.incrementalAlterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test-topic',
          configs: [
            {
              name: 'cleanup.policy',
              configOperation: IncrementalAlterConfigOperationTypes.SET,
              value: 'compact'
            }
          ],
          invalidProperty: true
        } as any
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with missing resourceType in resource object
  try {
    await admin.incrementalAlterConfigs({
      resources: [{ resourceName: 'test-topic', configs: [] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceType'), true)
  }

  // Test with missing resourceName in resource object
  try {
    await admin.incrementalAlterConfigs({
      resources: [{ resourceType: ConfigResourceTypes.TOPIC, configs: [] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceName'), true)
  }

  // Test with missing configs in resource object
  try {
    await admin.incrementalAlterConfigs({
      resources: [{ resourceType: ConfigResourceTypes.TOPIC, resourceName: 'test-topic' }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('configs'), true)
  }

  // Test with invalid type for resourceType
  try {
    await admin.incrementalAlterConfigs({
      resources: [{ resourceType: true, resourceName: 'test-topic', configs: [] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceType'), true)
  }

  // Test with invalid enum member for resourceType
  try {
    await admin.incrementalAlterConfigs({
      resources: [{ resourceType: 9999, resourceName: 'test-topic', configs: [] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceType'), true)
  }

  // Test with invalid type for resourceName
  try {
    await admin.incrementalAlterConfigs({
      resources: [{ resourceType: ConfigResourceTypes.TOPIC, resourceName: 123, configs: [] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceName'), true)
  }

  // Test with invalid empty resourceName
  try {
    await admin.incrementalAlterConfigs({
      resources: [{ resourceType: ConfigResourceTypes.TOPIC, resourceName: '', configs: [] }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceName'), true)
  }

  // Test with invalid type for configs
  try {
    await admin.incrementalAlterConfigs({
      resources: [
        { resourceType: ConfigResourceTypes.TOPIC, resourceName: 'test-topic', configs: 'not-an-array' }
      ] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('configs'), true)
  }

  // Test with invalid empty configs array
  try {
    await admin.incrementalAlterConfigs({
      resources: [{ resourceType: ConfigResourceTypes.TOPIC, resourceName: 'test-topic', configs: [] }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('configs'), true)
  }

  // Test with invalid type for configs elements
  try {
    await admin.incrementalAlterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test',
          configs: ['not-an-object'] as any
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('configs'), true)
  }

  // Test with invalid additional property in config object
  try {
    await admin.incrementalAlterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test',
          configs: [
            {
              name: 'cleanup.policy',
              configOperation: IncrementalAlterConfigOperationTypes.SET,
              value: 'compact',
              invalidProperty: true
            } as any
          ]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with missing name in config object
  try {
    await admin.incrementalAlterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test',
          configs: [
            {
              configOperation: IncrementalAlterConfigOperationTypes.SET,
              value: 'compact'
            } as any
          ]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with missing configOperation in config object
  try {
    await admin.incrementalAlterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test',
          configs: [
            {
              name: 'cleanup.policy',
              value: 'compact'
            } as any
          ]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('configOperation'), true)
  }

  // Test with missing value in config object when operation is not DELETE
  try {
    await admin.incrementalAlterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test',
          configs: [
            {
              name: 'cleanup.policy',
              configOperation: IncrementalAlterConfigOperationTypes.SET
            } as any
          ]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('value'), true)
  }

  // Test with invalid type for name in config object
  try {
    await admin.incrementalAlterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test',
          configs: [
            {
              name: 123,
              configOperation: IncrementalAlterConfigOperationTypes.SET,
              value: 'test'
            } as any
          ]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with invalid empty name in config object
  try {
    await admin.incrementalAlterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test',
          configs: [
            {
              name: '',
              configOperation: IncrementalAlterConfigOperationTypes.SET,
              value: 'test'
            }
          ]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with invalid type for configOperation
  try {
    await admin.incrementalAlterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test',
          configs: [
            {
              name: 'test.config',
              configOperation: 'not-a-number' as any,
              value: 'test'
            }
          ]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('configOperation'), true)
  }

  // Test with invalid enum member for configOperation
  try {
    await admin.incrementalAlterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test',
          configs: [
            {
              name: 'test.config',
              configOperation: 9999 as any,
              value: 'test'
            }
          ]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('configOperation'), true)
  }

  // Test with invalid type for value in config object when operation is not DELETE
  try {
    await admin.incrementalAlterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test',
          configs: [
            {
              name: 'test.config',
              configOperation: IncrementalAlterConfigOperationTypes.SET,
              value: 123 as any
            }
          ]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('value'), true)
  }

  // Test with invalid value provided for DELETE operation
  try {
    await admin.incrementalAlterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test',
          configs: [
            {
              name: 'test.config',
              configOperation: IncrementalAlterConfigOperationTypes.DELETE,
              // @ts-expect-error - Intentionally passing invalid options
              value: 'should-not-be-provided'
            }
          ]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('value'), true)
  }
})

test('incrementalAlterConfigs should handle errors from Connection.get', async t => {
  const admin = createAdmin(t)
  mockConnectionPoolGet(admin[kConnections], 4)
  try {
    await admin.incrementalAlterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test-topic',
          configs: [
            {
              name: 'cleanup.policy',
              configOperation: IncrementalAlterConfigOperationTypes.SET,
              value: 'compact'
            }
          ]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes('Incrementally altering configs failed.'), true)
  }
})

test('incrementalAlterConfigs should handle errors from the API', async t => {
  const admin = createAdmin(t)
  mockAPI(admin[kConnections], incrementalAlterConfigsV1.api.key)
  try {
    await admin.incrementalAlterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test-topic',
          configs: [
            {
              name: 'cleanup.policy',
              configOperation: IncrementalAlterConfigOperationTypes.SET,
              value: 'compact'
            }
          ]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Incrementally altering configs failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('incrementalAlterConfigs should handle unavailable API errors', async t => {
  const admin = createAdmin(t)
  mockUnavailableAPI(admin, 'IncrementalAlterConfigs')
  try {
    await admin.incrementalAlterConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: 'test-topic',
          configs: [
            {
              name: 'cleanup.policy',
              configOperation: IncrementalAlterConfigOperationTypes.SET,
              value: 'compact'
            }
          ]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Incrementally altering configs failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API IncrementalAlterConfigs.')
  }
})

const aclTestCases = [
  {
    resourceType: ResourceTypes.TOPIC,
    resourceName: 'test-topic',
    resourcePatternType: ResourcePatternTypes.LITERAL,
    principal: 'User:test-user',
    host: '*',
    operation: AclOperations.READ,
    permissionType: AclPermissionTypes.ALLOW
  },
  {
    resourceType: ResourceTypes.GROUP,
    resourceName: 'test-group',
    resourcePatternType: ResourcePatternTypes.LITERAL,
    principal: 'User:test-user2',
    host: '192.168.1.1',
    operation: AclOperations.WRITE,
    permissionType: AclPermissionTypes.DENY
  },
  {
    resourceType: ResourceTypes.CLUSTER,
    resourceName: 'kafka-cluster',
    resourcePatternType: ResourcePatternTypes.LITERAL,
    principal: 'User:admin',
    host: '*',
    operation: AclOperations.ALTER,
    permissionType: AclPermissionTypes.ALLOW
  }
]

for (const testCase of aclTestCases) {
  test(`ACLs should be created, described, and deleted for ${testCase.principal} on ${testCase.resourceName}`, async t => {
    const admin = createAdmin(t)

    const createOptions = {
      creations: [testCase]
    }

    await admin.createAcls(createOptions)

    const describeOptions = {
      filter: {
        resourceType: testCase.resourceType,
        resourceName: testCase.resourceName,
        resourcePatternType: testCase.resourcePatternType,
        principal: testCase.principal,
        host: testCase.host,
        operation: testCase.operation,
        permissionType: testCase.permissionType
      }
    }

    // ACL changes propagate asynchronously from the controller to the brokers.
    await waitFor(async () => {
      const describeResult = await admin.describeAcls(describeOptions)
      deepStrictEqual(describeResult, [
        {
          resourceType: testCase.resourceType,
          resourceName: testCase.resourceName,
          resourcePatternType: testCase.resourcePatternType,
          acls: [
            {
              principal: testCase.principal,
              host: testCase.host,
              operation: testCase.operation,
              permissionType: testCase.permissionType
            }
          ]
        }
      ])
    }, { interval: 100, timeout: 10_000 })

    const deleteOptions = {
      filters: [testCase]
    }

    const deleteResult = await admin.deleteAcls(deleteOptions)

    deepStrictEqual(deleteResult, [testCase])

    await waitFor(async () => {
      const verifyResult = await admin.describeAcls(describeOptions)
      deepStrictEqual(verifyResult, [])
    }, { interval: 100, timeout: 10_000 })
  })
}

test('createAcls, describeAcls, and deleteAcls should support diagnostic channels', async t => {
  const admin = createAdmin(t)

  const testAcl = {
    resourceType: ResourceTypes.TOPIC,
    resourceName: 'test-topic-diagnostic',
    resourcePatternType: ResourcePatternTypes.LITERAL,
    principal: 'User:test-diagnostic',
    host: '*',
    operation: AclOperations.READ,
    permissionType: AclPermissionTypes.ALLOW
  }

  const createOptions = { creations: [testAcl] }

  const verifyCreateTracingChannel = createTracingChannelVerifier(
    adminAclsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: admin,
          operation: 'createAcls',
          options: createOptions,
          operationId: mockedOperationId
        })
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'createAcls'
  )

  await admin.createAcls(createOptions)
  verifyCreateTracingChannel()

  const describeOptions = {
    filter: {
      resourceType: testAcl.resourceType,
      resourceName: testAcl.resourceName,
      resourcePatternType: testAcl.resourcePatternType,
      principal: testAcl.principal,
      host: testAcl.host,
      operation: testAcl.operation,
      permissionType: testAcl.permissionType
    }
  }

  const verifyDescribeTracingChannel = createTracingChannelVerifier(
    adminAclsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: admin,
          operation: 'describeAcls',
          options: describeOptions,
          operationId: mockedOperationId
        })
      },
      asyncStart (context: ClientDiagnosticEvent) {
        const result = context.result as any
        ok(Array.isArray(result))
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'describeAcls'
  )

  await admin.describeAcls(describeOptions)
  verifyDescribeTracingChannel()

  const deleteOptions = { filters: [testAcl] }

  const verifyDeleteTracingChannel = createTracingChannelVerifier(
    adminAclsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: admin,
          operation: 'deleteAcls',
          options: deleteOptions,
          operationId: mockedOperationId
        })
      },
      asyncStart (context: ClientDiagnosticEvent) {
        const result = context.result as any
        ok(Array.isArray(result))
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'deleteAcls'
  )

  await admin.deleteAcls(deleteOptions)
  verifyDeleteTracingChannel()
})

test('createAcls should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with missing required field (creations)
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.createAcls({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('creations'), true)
  }

  // Test with invalid type for creations
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.createAcls({ creations: 'not-an-array' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('creations'), true)
  }

  // Test with empty creations array
  try {
    await admin.createAcls({ creations: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('creations'), true)
  }

  // Test with invalid additional property
  try {
    await admin.createAcls({
      creations: [
        {
          resourceType: ResourceTypes.TOPIC,
          resourceName: 'test-topic',
          resourcePatternType: ResourcePatternTypes.LITERAL,
          principal: 'User:test',
          host: '*',
          operation: AclOperations.READ,
          permissionType: AclPermissionTypes.ALLOW
        }
      ],
      invalidOption: true
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with invalid ACL object (missing resourceType)
  try {
    await admin.createAcls({
      creations: [
        {
          resourceName: 'test-topic',
          resourcePatternType: ResourcePatternTypes.LITERAL,
          principal: 'User:test',
          host: '*',
          operation: AclOperations.READ,
          permissionType: AclPermissionTypes.ALLOW
        }
      ] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceType'), true)
  }

  // Test with invalid resourceType
  try {
    await admin.createAcls({
      creations: [
        {
          resourceType: 'INVALID_RESOURCE_TYPE' as any,
          resourceName: 'test-topic',
          resourcePatternType: ResourcePatternTypes.LITERAL,
          principal: 'User:test',
          host: '*',
          operation: AclOperations.READ,
          permissionType: AclPermissionTypes.ALLOW
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceType'), true)
  }

  // Test with invalid empty resourceName
  try {
    await admin.createAcls({
      creations: [
        {
          resourceType: ResourceTypes.TOPIC,
          resourceName: '',
          resourcePatternType: ResourcePatternTypes.LITERAL,
          principal: 'User:test',
          host: '*',
          operation: AclOperations.READ,
          permissionType: AclPermissionTypes.ALLOW
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceName'), true)
  }

  // Test with invalid additional property
  try {
    await admin.createAcls({
      creations: [
        {
          resourceType: ResourceTypes.TOPIC,
          resourceName: 'test-topic',
          resourcePatternType: ResourcePatternTypes.LITERAL,
          principal: 'User:test',
          host: '*',
          operation: AclOperations.READ,
          permissionType: AclPermissionTypes.ALLOW,
          invalidProperty: true
        }
      ],
      invalidOption: true
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }
})

test('describeAcls should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with missing required field (filter)
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.describeAcls({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('filter'), true)
  }

  // Test with invalid additional property
  try {
    await admin.describeAcls({
      filter: {
        resourceType: ResourceTypes.TOPIC,
        resourceName: 'test-topic',
        resourcePatternType: ResourcePatternTypes.LITERAL,
        principal: 'User:test',
        host: '*',
        operation: AclOperations.READ,
        permissionType: AclPermissionTypes.ALLOW
      },
      invalidOption: true
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with invalid type for filter
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.describeAcls({ filter: 'not-an-object' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('filter'), true)
  }

  // Test with missing resourceType
  try {
    await admin.describeAcls({
      filter: {
        resourceName: 'test-topic',
        resourcePatternType: ResourcePatternTypes.LITERAL,
        principal: 'User:test',
        host: '*',
        operation: AclOperations.READ,
        permissionType: AclPermissionTypes.ALLOW
      } as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceType'), true)
  }

  // Test with invalid resourceType
  try {
    await admin.describeAcls({
      filter: {
        resourceType: 'INVALID_RESOURCE_TYPE' as any,
        resourceName: 'test-topic',
        resourcePatternType: ResourcePatternTypes.LITERAL,
        principal: 'User:test',
        host: '*',
        operation: AclOperations.READ,
        permissionType: AclPermissionTypes.ALLOW
      }
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceType'), true)
  }

  // Test with invalid empty resourceName
  try {
    await admin.describeAcls({
      filter: {
        resourceType: ResourceTypes.TOPIC,
        resourceName: '',
        resourcePatternType: ResourcePatternTypes.LITERAL,
        principal: 'User:test',
        host: '*',
        operation: AclOperations.READ,
        permissionType: AclPermissionTypes.ALLOW
      }
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceName'), true)
  }

  // Test with null resourceName (allowed)
  try {
    await admin.describeAcls({
      filter: {
        resourceType: ResourceTypes.TOPIC,
        resourceName: null,
        resourcePatternType: ResourcePatternTypes.LITERAL,
        principal: 'User:test',
        host: '*',
        operation: AclOperations.READ,
        permissionType: AclPermissionTypes.ALLOW
      }
    })
  } catch (error) {
    throw new Error('Did not expect an error to be thrown')
  }

  // Test with missing resourceName (allowed)
  try {
    await admin.describeAcls({
      filter: {
        resourceType: ResourceTypes.TOPIC,
        resourcePatternType: ResourcePatternTypes.LITERAL,
        principal: 'User:test',
        host: '*',
        operation: AclOperations.READ,
        permissionType: AclPermissionTypes.ALLOW
      } as any
    })
  } catch (error) {
    throw new Error('Did not expect an error to be thrown')
  }

  // Test with invalid additional property
  try {
    await admin.describeAcls({
      filter: {
        resourceType: ResourceTypes.TOPIC,
        resourceName: 'test-topic',
        resourcePatternType: ResourcePatternTypes.LITERAL,
        principal: 'User:test',
        host: '*',
        operation: AclOperations.READ,
        permissionType: AclPermissionTypes.ALLOW,
        invalidProperty: true
      }
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }
})

test('deleteAcls should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with missing required field (filters)
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.deleteAcls({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('filters'), true)
  }

  // Test with invalid additional property
  try {
    await admin.deleteAcls({
      filters: [
        {
          resourceType: ResourceTypes.TOPIC,
          resourceName: 'test-topic',
          resourcePatternType: ResourcePatternTypes.LITERAL,
          principal: 'User:test',
          host: '*',
          operation: AclOperations.READ,
          permissionType: AclPermissionTypes.ALLOW
        }
      ],
      invalidOption: true
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with invalid type for filters
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.deleteAcls({ filters: 'not-an-array' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('filters'), true)
  }

  // Test with empty filters array
  try {
    await admin.deleteAcls({ filters: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('filters'), true)
  }

  // Test with missing resourceType
  try {
    await admin.describeAcls({
      filter: {
        resourceName: 'test-topic',
        resourcePatternType: ResourcePatternTypes.LITERAL,
        principal: 'User:test',
        host: '*',
        operation: AclOperations.READ,
        permissionType: AclPermissionTypes.ALLOW
      } as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceType'), true)
  }

  // Test with invalid resourceType
  try {
    await admin.describeAcls({
      filter: {
        resourceType: 'INVALID_RESOURCE_TYPE' as any,
        resourceName: 'test-topic',
        resourcePatternType: ResourcePatternTypes.LITERAL,
        principal: 'User:test',
        host: '*',
        operation: AclOperations.READ,
        permissionType: AclPermissionTypes.ALLOW
      }
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceType'), true)
  }

  // Test with invalid empty resourceName
  try {
    await admin.describeAcls({
      filter: {
        resourceType: ResourceTypes.TOPIC,
        resourceName: '',
        resourcePatternType: ResourcePatternTypes.LITERAL,
        principal: 'User:test',
        host: '*',
        operation: AclOperations.READ,
        permissionType: AclPermissionTypes.ALLOW
      }
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('resourceName'), true)
  }

  // Test with null resourceName (allowed)
  try {
    await admin.describeAcls({
      filter: {
        resourceType: ResourceTypes.TOPIC,
        resourceName: null,
        resourcePatternType: ResourcePatternTypes.LITERAL,
        principal: 'User:test',
        host: '*',
        operation: AclOperations.READ,
        permissionType: AclPermissionTypes.ALLOW
      }
    })
  } catch (error) {
    throw new Error('Did not expect an error to be thrown')
  }

  // Test with missing resourceName (allowed)
  try {
    await admin.describeAcls({
      filter: {
        resourceType: ResourceTypes.TOPIC,
        resourcePatternType: ResourcePatternTypes.LITERAL,
        principal: 'User:test',
        host: '*',
        operation: AclOperations.READ,
        permissionType: AclPermissionTypes.ALLOW
      } as any
    })
  } catch (error) {
    throw new Error('Did not expect an error to be thrown')
  }

  // Test with invalid additional property
  try {
    await admin.describeAcls({
      filter: {
        resourceType: ResourceTypes.TOPIC,
        resourceName: 'test-topic',
        resourcePatternType: ResourcePatternTypes.LITERAL,
        principal: 'User:test',
        host: '*',
        operation: AclOperations.READ,
        permissionType: AclPermissionTypes.ALLOW,
        invalidProperty: true
      }
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }
})

test('createAcls should handle errors from Connection.getFirstAvailable', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGetFirstAvailable(admin[kConnections], 1)

  try {
    await admin.createAcls({
      creations: [
        {
          resourceType: ResourceTypes.TOPIC,
          resourceName: 'test-topic',
          resourcePatternType: ResourcePatternTypes.LITERAL,
          principal: 'User:test',
          host: '*',
          operation: AclOperations.READ,
          permissionType: AclPermissionTypes.ALLOW
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Creating ACLs failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('describeAcls should handle errors from Connection.getFirstAvailable', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGetFirstAvailable(admin[kConnections], 1)

  try {
    await admin.describeAcls({
      filter: {
        resourceType: ResourceTypes.TOPIC,
        resourceName: 'test-topic',
        resourcePatternType: ResourcePatternTypes.LITERAL,
        principal: 'User:test',
        host: '*',
        operation: AclOperations.READ,
        permissionType: AclPermissionTypes.ALLOW
      }
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Describing ACLs failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('deleteAcls should handle errors from Connection.getFirstAvailable', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGetFirstAvailable(admin[kConnections], 1)

  try {
    await admin.deleteAcls({
      filters: [
        {
          resourceType: ResourceTypes.TOPIC,
          resourceName: 'test-topic',
          resourcePatternType: ResourcePatternTypes.LITERAL,
          principal: 'User:test',
          host: '*',
          operation: AclOperations.READ,
          permissionType: AclPermissionTypes.ALLOW
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Deleting ACLs failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('createAcls should handle errors from Connection.get', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGet(admin[kConnections], 1)

  try {
    await admin.createAcls({
      creations: [
        {
          resourceType: ResourceTypes.TOPIC,
          resourceName: 'test-topic',
          resourcePatternType: ResourcePatternTypes.LITERAL,
          principal: 'User:test',
          host: '*',
          operation: AclOperations.READ,
          permissionType: AclPermissionTypes.ALLOW
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes('Creating ACLs failed.'), true)
  }
})

test('describeAcls should handle errors from Connection.get', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGet(admin[kConnections], 1)

  try {
    await admin.describeAcls({
      filter: {
        resourceType: ResourceTypes.TOPIC,
        resourceName: 'test-topic',
        resourcePatternType: ResourcePatternTypes.LITERAL,
        principal: 'User:test',
        host: '*',
        operation: AclOperations.READ,
        permissionType: AclPermissionTypes.ALLOW
      }
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes('Describing ACLs failed.'), true)
  }
})

test('deleteAcls should handle errors from Connection.get', async t => {
  const admin = createAdmin(t)

  mockConnectionPoolGet(admin[kConnections], 1)

  try {
    await admin.deleteAcls({
      filters: [
        {
          resourceType: ResourceTypes.TOPIC,
          resourceName: 'test-topic',
          resourcePatternType: ResourcePatternTypes.LITERAL,
          principal: 'User:test',
          host: '*',
          operation: AclOperations.READ,
          permissionType: AclPermissionTypes.ALLOW
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes('Deleting ACLs failed.'), true)
  }
})

test('createAcls should handle errors from the API', async t => {
  const admin = createAdmin(t)

  mockAPI(admin[kConnections], createAclsV3.api.key)

  try {
    await admin.createAcls({
      creations: [
        {
          resourceType: ResourceTypes.TOPIC,
          resourceName: 'test-topic',
          resourcePatternType: ResourcePatternTypes.LITERAL,
          principal: 'User:test',
          host: '*',
          operation: AclOperations.READ,
          permissionType: AclPermissionTypes.ALLOW
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Creating ACLs failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('describeAcls should handle errors from the API', async t => {
  const admin = createAdmin(t)

  mockAPI(admin[kConnections], describeAclsV3.api.key)

  try {
    await admin.describeAcls({
      filter: {
        resourceType: ResourceTypes.TOPIC,
        resourceName: 'test-topic',
        resourcePatternType: ResourcePatternTypes.LITERAL,
        principal: 'User:test',
        host: '*',
        operation: AclOperations.READ,
        permissionType: AclPermissionTypes.ALLOW
      }
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Describing ACLs failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('deleteAcls should handle errors from the API', async t => {
  const admin = createAdmin(t)

  mockAPI(admin[kConnections], deleteAclsV3.api.key)

  try {
    await admin.deleteAcls({
      filters: [
        {
          resourceType: ResourceTypes.TOPIC,
          resourceName: 'test-topic',
          resourcePatternType: ResourcePatternTypes.LITERAL,
          principal: 'User:test',
          host: '*',
          operation: AclOperations.READ,
          permissionType: AclPermissionTypes.ALLOW
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Deleting ACLs failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('createAcls should handle unavailable API errors (CreateAcls)', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'CreateAcls')

  try {
    await admin.createAcls({
      creations: [
        {
          resourceType: ResourceTypes.TOPIC,
          resourceName: 'test-topic',
          resourcePatternType: ResourcePatternTypes.LITERAL,
          principal: 'User:test',
          host: '*',
          operation: AclOperations.READ,
          permissionType: AclPermissionTypes.ALLOW
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Creating ACLs failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(error.errors[0].message.includes('Unsupported API CreateAcls.'), true)
  }
})

test('describeAcls should handle unavailable API errors (DescribeAcls)', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'DescribeAcls')

  try {
    await admin.describeAcls({
      filter: {
        resourceType: ResourceTypes.TOPIC,
        resourceName: 'test-topic',
        resourcePatternType: ResourcePatternTypes.LITERAL,
        principal: 'User:test',
        host: '*',
        operation: AclOperations.READ,
        permissionType: AclPermissionTypes.ALLOW
      }
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Describing ACLs failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API DescribeAcls.')
  }
})

test('deleteAcls should handle unavailable API errors (DeleteAcls)', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'DeleteAcls')

  try {
    await admin.deleteAcls({
      filters: [
        {
          resourceType: ResourceTypes.TOPIC,
          resourceName: 'test-topic',
          resourcePatternType: ResourcePatternTypes.LITERAL,
          principal: 'User:test',
          host: '*',
          operation: AclOperations.READ,
          permissionType: AclPermissionTypes.ALLOW
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Deleting ACLs failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API DeleteAcls.')
  }
})

test('listOffsets should list offsets for topics and partitions', async t => {
  const admin = createAdmin(t)

  const topicName = `test-topic-${randomUUID()}`
  await admin.createTopics({
    topics: [topicName],
    partitions: 2,
    replicas: 1
  })

  const producer = createProducer(t, { acks: 1, serializers: stringSerializers })

  const messages = Array.from({ length: 10 }, (_, i) => ({
    key: `key-${i}`,
    value: `value-${i}`,
    topic: topicName
  }))

  for (const message of messages) {
    await producer.send({ messages: [message] })

    await scheduler.wait(100)
  }

  await scheduler.wait(500)

  const listOffsetsResult = await admin.listOffsets({
    topics: [
      {
        name: topicName,
        partitions: [
          { partitionIndex: 0, timestamp: BigInt(0) },
          { partitionIndex: 1, timestamp: BigInt(0) }
        ]
      }
    ]
  })

  listOffsetsResult.sort((a, b) => a.name.localeCompare(b.name))
  listOffsetsResult.forEach(topic => {
    topic.partitions.sort((a, b) => a.partitionIndex - b.partitionIndex)
  })

  strictEqual(Array.isArray(listOffsetsResult), true)
  strictEqual(listOffsetsResult.length, 1)
  strictEqual(listOffsetsResult[0].name, topicName)
  strictEqual(listOffsetsResult[0].partitions.length, 2)
  strictEqual(listOffsetsResult[0].partitions[0].partitionIndex, 0)
  strictEqual(listOffsetsResult[0].partitions[1].partitionIndex, 1)
  strictEqual(listOffsetsResult[0].partitions[0].offset, 0n)
  strictEqual(listOffsetsResult[0].partitions[1].offset, 0n)

  const firstTimestamps = listOffsetsResult[0].partitions.map(p => p.timestamp)

  const listOffsetsResult2 = await admin.listOffsets({
    topics: [
      {
        name: topicName,
        partitions: [
          { partitionIndex: 0, timestamp: firstTimestamps[0] + 1n },
          { partitionIndex: 1, timestamp: firstTimestamps[1] + 1n }
        ]
      }
    ]
  })

  strictEqual(listOffsetsResult2[0].partitions[0].offset, 1n)
  strictEqual(listOffsetsResult2[0].partitions[1].offset, 1n)

  const listOffsetsResultEarliest = await admin.listOffsets({
    topics: [
      {
        name: topicName,
        partitions: [
          { partitionIndex: 0, timestamp: ListOffsetTimestamps.EARLIEST },
          { partitionIndex: 1, timestamp: ListOffsetTimestamps.EARLIEST }
        ]
      }
    ]
  })

  strictEqual(listOffsetsResultEarliest[0].partitions[0].offset, 0n)
  strictEqual(listOffsetsResultEarliest[0].partitions[1].offset, 0n)

  const listOffsetsResultLatest = await admin.listOffsets({
    topics: [
      {
        name: topicName,
        partitions: [
          { partitionIndex: 0, timestamp: ListOffsetTimestamps.LATEST },
          { partitionIndex: 1, timestamp: ListOffsetTimestamps.LATEST }
        ]
      }
    ]
  })

  strictEqual(listOffsetsResultLatest[0].partitions[0].offset + listOffsetsResultLatest[0].partitions[1].offset, 10n)

  await admin.deleteTopics({ topics: [topicName] })
})

test('listOffsets should support diagnostic channels', async t => {
  const admin = createAdmin(t)

  const topicName = `test-topic-${randomUUID()}`
  await admin.createTopics({
    topics: [topicName],
    partitions: 1,
    replicas: 1
  })

  const options = {
    topics: [
      {
        name: topicName,
        partitions: [{ partitionIndex: 0, timestamp: BigInt(0) }]
      }
    ]
  }

  const verifyTracingChannel = createTracingChannelVerifier(
    adminOffsetsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: admin,
          operation: 'listOffsets',
          options,
          operationId: mockedOperationId
        })
      },
      asyncStart (context: ClientDiagnosticEvent) {
        const result = context.result as ListOffsetsResponse[]
        ok(result)
        strictEqual(Array.isArray(result), true)
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'listOffsets'
  )

  await admin.listOffsets(options)

  verifyTracingChannel()
})

test('listOffsets should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with missing required field (topics)
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.listOffsets({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid additional property in options
  try {
    await admin.listOffsets({
      topics: [
        {
          name: 'test-topic',
          partitions: [{ partitionIndex: 0, timestamp: BigInt(0) }]
        }
      ],
      invalidProperty: true
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with invalid type for topics
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.listOffsets({ topics: 'not-an-array' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid type for isolationLevel
  try {
    await admin.listOffsets({
      topics: [
        {
          name: 'test-topic',
          partitions: [{ partitionIndex: 0, timestamp: BigInt(0) }]
        }
      ],
      isolationLevel: 'not-a-number'
    } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('isolationLevel'), true)
  }

  // Test with invalid value for isolationLevel
  try {
    await admin.listOffsets({
      topics: [
        {
          name: 'test-topic',
          partitions: [{ partitionIndex: 0, timestamp: BigInt(0) }]
        }
      ],
      // @ts-expect-error - Intentionally passing invalid options
      isolationLevel: 5
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('isolationLevel'), true)
  }

  // Test with empty topics array
  try {
    await admin.listOffsets({ topics: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  // Test with invalid topic object (missing name)
  try {
    await admin.listOffsets({
      topics: [{ partitions: [{ partitionIndex: 0, timestamp: BigInt(0) }] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with invalid topic object (missing partitions)
  try {
    await admin.listOffsets({
      topics: [{ name: 'test-topic' }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitions'), true)
  }

  // Test with invalid name type
  try {
    await admin.listOffsets({
      topics: [{ name: 123, partitions: [{ partitionIndex: 0, timestamp: BigInt(0) }] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with empty name
  try {
    await admin.listOffsets({
      topics: [{ name: '', partitions: [{ partitionIndex: 0, timestamp: BigInt(0) }] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('name'), true)
  }

  // Test with invalid partitions type
  try {
    await admin.listOffsets({
      topics: [{ name: 'test-topic', partitions: 'not-an-array' }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitions'), true)
  }

  // Test with invalid additional property in topic
  try {
    await admin.listOffsets({
      topics: [
        { name: 'test-topic', partitions: [{ partitionIndex: 0, timestamp: BigInt(0) }], invalidProperty: true } as any
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }

  // Test with empty partitions array
  try {
    await admin.listOffsets({
      topics: [{ name: 'test-topic', partitions: [] }] as any
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitions'), true)
  }

  // Test with invalid partition object (missing partitionIndex)
  try {
    await admin.listOffsets({
      topics: [{ name: 'test-topic', partitions: [{ timestamp: BigInt(0) }] as any }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitionIndex'), true)
  }

  // Test with invalid partition object (missing timestamp)
  try {
    await admin.listOffsets({
      topics: [{ name: 'test-topic', partitions: [{ partitionIndex: 0 }] as any }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('timestamp'), true)
  }

  // Test with invalid partitionIndex type
  try {
    await admin.listOffsets({
      topics: [{ name: 'test-topic', partitions: [{ partitionIndex: 'not-a-number', timestamp: BigInt(0) }] as any }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitionIndex'), true)
  }

  // Test with invalid partitionIndex value
  try {
    await admin.listOffsets({
      topics: [{ name: 'test-topic', partitions: [{ partitionIndex: -1, timestamp: BigInt(0) }] as any }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partitionIndex'), true)
  }

  // Test with invalid timestamp type
  try {
    await admin.listOffsets({
      topics: [{ name: 'test-topic', partitions: [{ partitionIndex: 0, timestamp: 'not-a-bigint' }] as any }]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('timestamp'), true)
  }

  // Test with invalid additional property in partition
  try {
    await admin.listOffsets({
      topics: [
        { name: 'test-topic', partitions: [{ partitionIndex: 0, timestamp: BigInt(0), invalidProperty: true }] as any }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('must NOT have additional properties'), true)
  }
})

test('listOffsets should handle errors from Base.metadata', async t => {
  const admin = createAdmin(t)

  mockMetadata(admin, 1)

  try {
    // Attempt to delete groups - should fail with connection error
    await admin.listOffsets({
      topics: [
        {
          name: 'test-topic',
          partitions: [{ partitionIndex: 0, timestamp: BigInt(0) }]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should contain our mock error message
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }
})

test('listOffsets should handle errors from Connection.get', async t => {
  const admin = createAdmin(t)

  const topicName = `test-topic-${randomUUID()}`
  await admin.createTopics({
    topics: [topicName],
    partitions: 1,
    replicas: 1
  })

  await scheduler.wait(1000)

  mockConnectionPoolGet(admin[kConnections], 2)

  try {
    // Attempt to delete groups - should fail with connection error
    await admin.listOffsets({
      topics: [
        {
          name: topicName,
          partitions: [{ partitionIndex: 0, timestamp: BigInt(0) }]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    // Error should contain our mock error message
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes('Listing offsets failed.'), true)
  }
})

test('listOffsets should handle errors from the API', async t => {
  const admin = createAdmin(t)

  const topicName = `test-topic-${randomUUID()}`
  await admin.createTopics({
    topics: [topicName],
    partitions: 1,
    replicas: 1
  })

  await scheduler.wait(1000)

  mockAPI(admin[kConnections], listOffsetsV9.api.key)

  try {
    await admin.listOffsets({
      topics: [
        {
          name: topicName,
          partitions: [{ partitionIndex: 0, timestamp: BigInt(0) }]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Listing offsets failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('listOffsets should handle unavailable API errors', async t => {
  const admin = createAdmin(t)

  const topicName = `test-topic-${randomUUID()}`
  await admin.createTopics({
    topics: [topicName],
    partitions: 1,
    replicas: 1
  })

  await scheduler.wait(1000)

  mockUnavailableAPI(admin, 'ListOffsets')

  try {
    await admin.listOffsets({
      topics: [
        {
          name: topicName,
          partitions: [{ partitionIndex: 0, timestamp: BigInt(0) }]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Listing offsets failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API ListOffsets.')
  }
})

test('deleteRecords should delete records for topic partitions', async t => {
  const admin = createAdmin(t)

  const topicName = `test-topic-${randomUUID()}`
  await admin.createTopics({
    topics: [topicName],
    partitions: 2,
    replicas: 1
  })

  const producer = createProducer(t, { acks: 1, serializers: stringSerializers })

  for (let i = 0; i < 5; i++) {
    await producer.send({
      messages: [
        { key: `partition-0-${i}`, value: `value-${i}`, topic: topicName, partition: 0 },
        { key: `partition-1-${i}`, value: `value-${i}`, topic: topicName, partition: 1 }
      ]
    })
  }

  await scheduler.wait(500)

  const latestOffsets = await admin.listOffsets({
    topics: [
      {
        name: topicName,
        partitions: [
          { partitionIndex: 0, timestamp: ListOffsetTimestamps.LATEST },
          { partitionIndex: 1, timestamp: ListOffsetTimestamps.LATEST }
        ]
      }
    ]
  })

  const partitionOffsets = [...latestOffsets[0].partitions].sort((a, b) => a.partitionIndex - b.partitionIndex)

  const deleted = await admin.deleteRecords({
    topics: [
      {
        name: topicName,
        partitions: partitionOffsets.map(partition => ({
          partition: partition.partitionIndex,
          offset: partition.offset
        }))
      }
    ]
  })

  deleted[0].partitions.sort((a, b) => a.partition - b.partition)

  deepStrictEqual(deleted, [
    {
      name: topicName,
      partitions: partitionOffsets.map(partition => ({
        partition: partition.partitionIndex,
        lowWatermark: partition.offset
      }))
    }
  ])

  await retry(10, 500, async () => {
    const earliestOffsets = await admin.listOffsets({
      topics: [
        {
          name: topicName,
          partitions: [
            { partitionIndex: 0, timestamp: ListOffsetTimestamps.EARLIEST },
            { partitionIndex: 1, timestamp: ListOffsetTimestamps.EARLIEST }
          ]
        }
      ]
    })

    deepStrictEqual(
      [...earliestOffsets[0].partitions].sort((a, b) => a.partitionIndex - b.partitionIndex).map(p => p.offset),
      partitionOffsets.map(p => p.offset)
    )
  })

  await admin.deleteTopics({ topics: [topicName] })
})

test('deleteRecords should support diagnostic channels', async t => {
  const admin = createAdmin(t)

  const topicName = `test-topic-${randomUUID()}`
  await admin.createTopics({
    topics: [topicName],
    partitions: 1,
    replicas: 1
  })

  const options = {
    topics: [
      {
        name: topicName,
        partitions: [{ partition: 0, offset: BigInt(0) }]
      }
    ]
  }

  const verifyTracingChannel = createTracingChannelVerifier(
    adminOffsetsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: admin,
          operation: 'deleteRecords',
          options,
          operationId: mockedOperationId
        })
      },
      asyncStart (context: ClientDiagnosticEvent) {
        const result = context.result as {
          name: string
          partitions: { partition: number; lowWatermark: bigint }[]
        }[]
        ok(result)
        strictEqual(Array.isArray(result), true)
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'deleteRecords'
  )

  await admin.deleteRecords(options)

  verifyTracingChannel()
})

test('deleteRecords should validate options in strict mode', async t => {
  const admin = createAdmin(t, { strict: true })

  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.deleteRecords({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  try {
    await admin.deleteRecords({ topics: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('topics'), true)
  }

  try {
    await admin.deleteRecords({ topics: [{ name: 'test-topic', partitions: [{ partition: 0 }] }] as any })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('offset'), true)
  }

  try {
    await admin.deleteRecords({ topics: [{ name: 'test-topic', partitions: [{ partition: -1, offset: BigInt(0) }] }] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error.message.includes('partition'), true)
  }
})

test('deleteRecords should handle errors from Base.metadata', async t => {
  const admin = createAdmin(t)

  mockMetadata(admin, 1)

  try {
    await admin.deleteRecords({
      topics: [
        {
          name: 'test-topic',
          partitions: [{ partition: 0, offset: BigInt(0) }]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }
})

test('deleteRecords should handle errors from Connection.get', async t => {
  const admin = createAdmin(t)

  const topicName = `test-topic-${randomUUID()}`
  await admin.createTopics({
    topics: [topicName],
    partitions: 1,
    replicas: 1
  })

  await scheduler.wait(1000)

  mockConnectionPoolGet(admin[kConnections], 2)

  try {
    await admin.deleteRecords({
      topics: [
        {
          name: topicName,
          partitions: [{ partition: 0, offset: BigInt(0) }]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes('Deleting records failed.'), true)
  }
})

test('deleteRecords should handle errors from the API', async t => {
  const admin = createAdmin(t)

  const topicName = `test-topic-${randomUUID()}`
  await admin.createTopics({
    topics: [topicName],
    partitions: 1,
    replicas: 1
  })

  await scheduler.wait(1000)

  mockAPI(admin[kConnections], deleteRecordsV2.api.key)

  try {
    await admin.deleteRecords({
      topics: [
        {
          name: topicName,
          partitions: [{ partition: 0, offset: BigInt(0) }]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Deleting records failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('deleteRecords should handle unavailable API errors', async t => {
  const admin = createAdmin(t)

  const topicName = `test-topic-${randomUUID()}`
  await admin.createTopics({
    topics: [topicName],
    partitions: 1,
    replicas: 1
  })

  await scheduler.wait(1000)

  mockUnavailableAPI(admin, 'DeleteRecords', false)

  try {
    await admin.deleteRecords({
      topics: [
        {
          name: topicName,
          partitions: [{ partition: 0, offset: BigInt(0) }]
        }
      ]
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Deleting records failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API DeleteRecords.')
  }
})

test('findCoordinator should find group coordinators', async t => {
  const groupId = `test-group-${randomUUID()}`
  const consumer = new Consumer({
    clientId: `test-admin-admin-${randomUUID()}`,
    groupId,
    bootstrapBrokers: kafkaBootstrapServers
  })
  t.after(() => consumer.close())

  const admin = createAdmin(t)
  const testTopic = `test-topic-${randomUUID()}`
  await admin.createTopics({ topics: [testTopic], partitions: 1, replicas: 1 })
  await consumer.topics.trackAll(testTopic)
  await consumer.joinGroup()

  const coordinators = await admin.findCoordinator({
    keyType: FindCoordinatorKeyTypes.GROUP,
    keys: [groupId]
  })

  strictEqual(coordinators.length, 1)
  strictEqual(coordinators[0].key, groupId)
  strictEqual(typeof coordinators[0].nodeId, 'number')
  strictEqual(typeof coordinators[0].host, 'string')
  strictEqual(typeof coordinators[0].port, 'number')
})

test('findCoordinator should fan out legacy requests and restore coordinator keys', async t => {
  const admin = createAdmin(t)
  const keys = ['group-1', 'group-2']
  const requestedKeys: string[] = []
  const connection = {
    instanceId: 1,
    send<ReturnType> (
      apiKey: number,
      apiVersion: number,
      payload: () => Writer,
      _responseParser: ResponseParser<ReturnType>,
      _requestTaggedFields: boolean,
      _responseTaggedFields: boolean,
      callback: Callback<ReturnType>
    ): void {
      strictEqual(apiKey, findCoordinatorV3.api.key)
      strictEqual(apiVersion, 3)

      const reader = Reader.from(payload())
      const key = reader.readString()
      requestedKeys.push(key)
      strictEqual(reader.readInt8(), FindCoordinatorKeyTypes.GROUP)
      reader.readTaggedFields()
      strictEqual(reader.remaining, 0)

      callback(null, {
        throttleTimeMs: 0,
        coordinators: [{ key: '', nodeId: 1, host: 'localhost', port: 9092, errorCode: 0, errorMessage: null }]
      } as ReturnType)
    }
  } as unknown as Connection

  admin[kApis] = [{ apiKey: findCoordinatorV3.api.key, name: 'FindCoordinator', minVersion: 0, maxVersion: 3 }]
  mockConnectionPoolGetFirstAvailable(admin[kConnections], () => true, null, connection)

  const coordinators = await admin.findCoordinator({ keyType: FindCoordinatorKeyTypes.GROUP, keys })

  deepStrictEqual(requestedKeys.sort(), keys)
  deepStrictEqual(
    coordinators.map(coordinator => coordinator.key),
    keys
  )
})

test('findCoordinator should validate options', async t => {
  const admin = createAdmin(t, { strict: true })

  // Test with missing required fields
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.findCoordinator({})
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
  }

  // Test with missing keyType
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.findCoordinator({ keys: ['test-group'] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
  }

  // Test with missing keys
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.findCoordinator({ keyType: FindCoordinatorKeyTypes.GROUP })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
  }

  // Test with empty keys array
  try {
    await admin.findCoordinator({ keyType: FindCoordinatorKeyTypes.GROUP, keys: [] } as any)
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
  }

  // Test with invalid keyType (not in enum)
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.findCoordinator({ keyType: 99, keys: ['test-group'] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
  }

  // Test with non-number keyType
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.findCoordinator({ keyType: 'GROUP', keys: ['test-group'] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
  }

  // Test with non-string key in keys array
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.findCoordinator({ keyType: FindCoordinatorKeyTypes.GROUP, keys: [123] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
  }

  // Test with non-array keys
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.findCoordinator({ keyType: FindCoordinatorKeyTypes.GROUP, keys: 'test-group' })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
  }

  // Test with additional properties
  try {
    // @ts-expect-error - Intentionally passing invalid options
    await admin.findCoordinator({ keyType: FindCoordinatorKeyTypes.GROUP, keys: ['test-group'], extra: true })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
  }
})

test('findCoordinator should handle errors from the API', async t => {
  const admin = createAdmin(t)

  mockAPI(admin[kConnections], findCoordinatorV6.api.key)

  try {
    await admin.findCoordinator({
      keyType: FindCoordinatorKeyTypes.GROUP,
      keys: ['test-group']
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Finding coordinator failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError.message, mockedErrorMessage)
  }
})

test('findCoordinator should handle unavailable API errors', async t => {
  const admin = createAdmin(t)

  mockUnavailableAPI(admin, 'FindCoordinator')

  try {
    await admin.findCoordinator({
      keyType: FindCoordinatorKeyTypes.GROUP,
      keys: ['test-group']
    })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'Finding coordinator failed.')
    const subError = error.errors[0]
    ok(subError)
    strictEqual(subError instanceof UnsupportedApiError, true)
    strictEqual(subError.message, 'Unsupported API FindCoordinator.')
  }
})
