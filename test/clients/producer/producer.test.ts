import { deepStrictEqual, ok, rejects, strictEqual } from 'node:assert'
import { setTimeout as sleep } from 'node:timers/promises'
import { test } from 'node:test'
import * as Prometheus from 'prom-client'
import type { Callback } from '../../../src/apis/definitions.ts'
import type { ProduceResponse } from '../../../src/apis/producer/produce-v11.ts'
import {
  kConnections,
  kGetApi,
  kGetBootstrapConnection,
  kGetConnection,
  kMetadata,
  kOptions
} from '../../../src/clients/base/base.ts'
import type { ClusterMetadata } from '../../../src/clients/base/types.ts'
import { initProducerIdV5, produceV11 } from '../../../src/apis/index.ts'
import {
  baseMetadataChannel,
  type ClientDiagnosticEvent,
  compressionsAlgorithms,
  ConfluentSchemaRegistry,
  Connection,
  findErrorBy,
  GenericError,
  instancesChannel,
  MessagesStreamModes,
  MultipleErrors,
  NetworkError,
  ProduceAcks,
  Producer,
  type ProduceResult,
  producerInitIdempotentChannel,
  producerSendsChannel,
  ProtocolError,
  ResponseError,
  stringDeserializers,
  stringSerializer,
  stringSerializers,
  type TopicWithPartitionAndOffset,
  UnsupportedApiError,
  UserError
} from '../../../src/index.ts'
import type { CreateRecordsBatchOptions, MessageRecord } from '../../../src/protocol/records.ts'
import {
  createConsumer,
  createCreationChannelVerifier,
  createProducer,
  createTestGroupId,
  createTopic,
  createTracingChannelVerifier,
  kafkaBootstrapServers,
  mockAPI,
  mockConnectionPoolGet,
  mockConnectionPoolGetFirstAvailable,
  mockedErrorMessage,
  mockedOperationId,
  mockMetadata,
  mockMethod,
  mockUnavailableAPI
} from '../../helpers.ts'

type ProduceApiCallback = Callback<boolean | ProduceResponse>
type MockProduceApi = (
  connection: Connection,
  acks: number | undefined,
  timeout: number | undefined,
  messages: MessageRecord[],
  produceOptions: Partial<CreateRecordsBatchOptions> | undefined,
  apiCallback: ProduceApiCallback | undefined
) => void

function createProducerMetadata (topic: string): ClusterMetadata {
  return {
    id: 'test-cluster',
    brokers: new Map([[0, { host: 'localhost', port: 9092, rack: null }]]),
    controllerId: 0,
    topics: new Map([
      [
        topic,
        {
          id: 'test-topic-id',
          partitions: [{ leader: 0, leaderEpoch: 0, replicas: [0], isr: [0], offlineReplicas: [] }],
          partitionsCount: 1,
          lastUpdate: Date.now()
        }
      ]
    ]),
    lastUpdate: Date.now()
  }
}

function createProduceResponse (topic: string, partition: number, offset: bigint = 0n): ProduceResponse {
  return {
    responses: [
      {
        name: topic,
        partitionResponses: [
          {
            index: partition,
            errorCode: 0,
            baseOffset: offset,
            logAppendTimeMs: 0n,
            logStartOffset: 0n,
            recordErrors: [],
            errorMessage: null
          }
        ]
      }
    ],
    throttleTimeMs: 0
  }
}

function mockProducerNetwork (producer: Producer, topic: string): void {
  const connection = {} as Connection

  mockMethod(
    producer,
    kMetadata,
    () => true,
    null,
    undefined,
    (_original, _options, callback) => {
      callback(null, createProducerMetadata(topic))
      return true
    }
  )

  mockMethod(
    producer,
    kGetConnection,
    () => true,
    null,
    undefined,
    (_original, _broker, callback) => {
      callback(null, connection)
      return true
    }
  )

  mockMethod(
    producer,
    kGetBootstrapConnection,
    () => true,
    null,
    undefined,
    (_original, callback) => {
      callback(null, connection)
      return true
    }
  )
}

function mockProducerApis (producer: Producer, getProducerId: () => bigint, produceApi: MockProduceApi): void {
  mockMethod(
    producer,
    kGetApi,
    () => true,
    null,
    undefined,
    (original, name, callback) => {
      if (name === 'InitProducerId') {
        const api = (
          _connection: Connection,
          _transactionalId: string,
          _timeout: number,
          _producerId: bigint,
          _producerEpoch: number,
          apiCallback: Callback<unknown>
        ) => {
          apiCallback(null, { throttleTimeMs: 0, errorCode: 0, producerId: getProducerId(), producerEpoch: 0 })
        }

        callback(null, api as any)
        return true
      }

      if (name === 'Produce') {
        callback(null, produceApi as any)
        return true
      }

      original(name, callback)
      return true
    }
  )
}

// Mocks the brokers 0 to 2 and a topic whose partitions are led by the brokers returned by getLeaders
function mockLeaders (producer: Producer, topic: string, getLeaders: () => number[] | Error): void {
  mockMethod(
    producer,
    kMetadata,
    () => true,
    null,
    undefined,
    (_original, _options, callback) => {
      const metadata = createProducerMetadata(topic)
      const [partition] = metadata.topics.get(topic)!.partitions
      const leaders = getLeaders()

      if (leaders instanceof Error) {
        callback(leaders)
        return true
      }

      metadata.brokers = new Map([0, 1, 2].map(id => [id, { host: `broker-${id}`, port: 9092, rack: null }]))
      metadata.topics.get(topic)!.partitions = leaders.map(leader => ({ ...partition, leader }))
      metadata.topics.get(topic)!.partitionsCount = leaders.length
      callback(null, metadata)
      return true
    }
  )

  mockMethod(
    producer,
    kGetConnection,
    () => true,
    null,
    undefined,
    (_original, broker, callback) => {
      callback(null, { host: broker.host } as unknown as Connection)
      return true
    }
  )
}

function describeRequest (connection: Connection, messages: MessageRecord[]): string {
  return `${connection.host}:${[...new Set(messages.map(m => m.partition!))].sort().join(',')}`
}

// Answers like a broker: partitions with an error code fail the request with a ResponseError carrying the response
function respond (
  apiCallback: ProduceApiCallback,
  topic: string,
  partitions: { index: number; errorCode?: number; offset?: bigint }[]
): void {
  const response = createProduceResponse(topic, 0)
  const [template] = response.responses[0].partitionResponses
  const errors: Record<string, [number, null]> = {}

  response.responses[0].partitionResponses = partitions.map(({ index, errorCode = 0, offset = -1n }, i) => {
    if (errorCode) {
      errors[`/responses/0/partition_responses/${i}`] = [errorCode, null]
    }

    return { ...template, index, errorCode, baseOffset: offset }
  })

  if (Object.keys(errors).length > 0) {
    apiCallback(new ResponseError(produceV11.api.key, 11, errors, response))
    return
  }

  apiCallback(null, response)
}

// The partitions a broker appends are the ones it leads, the others are rejected with NOT_LEADER_OR_FOLLOWER
function respondAsLeader (
  apiCallback: ProduceApiCallback,
  topic: string,
  connection: Connection,
  messages: MessageRecord[],
  leaders: number[]
): void {
  const partitions = [...new Set(messages.map(m => m.partition!))].sort()

  respond(
    apiCallback,
    topic,
    partitions.map(index => {
      return `broker-${leaders[index]}` === connection.host
        ? { index, offset: BigInt((index + 1) * 10) }
        : { index, errorCode: 6 }
    })
  )
}

function sortOffsets (offsets: TopicWithPartitionAndOffset[] | undefined): TopicWithPartitionAndOffset[] {
  return [...(offsets ?? [])].sort((a, b) => a.partition - b.partition)
}

test('constructor should initialize properly', t => {
  const created = createCreationChannelVerifier(instancesChannel)
  const admin = createProducer(t)

  strictEqual(admin instanceof Producer, true)
  strictEqual(admin.closed, false)
  deepStrictEqual(created(), { type: 'producer', instance: admin })
})

test('constructor should validate options in strict mode', t => {
  // Test with an invalid acks value
  try {
    createProducer(t, {
      strict: true,
      acks: 123 // Not a valid ProduceAcks enum value
    })
    throw new Error('Should have thrown for invalid acks value')
  } catch (error) {
    ok((error as Error).message.includes('acks'), 'Error message should mention acks')
    ok((error as Error).message.includes('/options/acks should be one of'), 'Error should indicate invalid enum value')
  }

  // Test with invalid compression
  try {
    createProducer(t, {
      strict: true,
      // @ts-expect-error - Intentionally passing invalid option
      compression: 'invalid-compression' // Not a valid compression algorithm
    })
    throw new Error('Should have thrown for invalid compression')
  } catch (error) {
    ok(
      (error as Error).message.includes('/options/compression should be one of'),
      'Error message should mention compression'
    )
  }

  // Test with invalid serializers type
  try {
    createProducer(t, {
      strict: true,
      // @ts-expect-error - Intentionally passing invalid option
      serializers: 'not-an-object'
    })
    throw new Error('Should have thrown for invalid serializers')
  } catch (error) {
    ok((error as Error).message.includes('serializers'), 'Error message should mention serializers')
  }

  // Valid options should work without throwing
  const producer = createProducer(t, {
    strict: true,
    acks: ProduceAcks.LEADER,
    compression: 'none',
    serializers: stringSerializers
  })
  strictEqual(producer instanceof Producer, true)
  producer.close()
})

test('constructor should validat other options even when not in strict mode', () => {
  const originalEmitWarning = process.emitWarning
  process.emitWarning = ((..._args: Parameters<typeof process.emitWarning>) => {}) as typeof process.emitWarning

  try {
    try {
      const registry = new ConfluentSchemaRegistry({ url: '' })

      // eslint-disable-next-line no-new
      new Producer({
        clientId: 'test-producer',
        bootstrapBrokers: kafkaBootstrapServers,
        serializers: registry.getSerializers(),
        registry
      })
    } catch (error) {
      strictEqual(error instanceof UserError, true)
      strictEqual(error.message, '/options/serializers cannot be provided when /options/registry is provided.')
    }

    try {
      const registry = new ConfluentSchemaRegistry({ url: '' })

      // eslint-disable-next-line no-new
      new Producer({
        clientId: 'test-producer',
        bootstrapBrokers: kafkaBootstrapServers,
        beforeSerialization: registry.getBeforeSerializationHook(),
        registry
      })
    } catch (error) {
      strictEqual(error instanceof UserError, true)
      strictEqual(error.message, '/options/beforeSerialization cannot be provided when /options/registry is provided.')
    }
  } finally {
    process.emitWarning = originalEmitWarning
  }
})

test('constructor should keep custom retries when idempotent is enabled', t => {
  const producer = createProducer(t, {
    idempotent: true,
    retries: 7
  })

  strictEqual((producer[kOptions] as { retries: number }).retries, 7)
})

test('constructor should default retries to safe value only when not set', t => {
  const producer = createProducer(t, { idempotent: true })

  strictEqual((producer[kOptions] as { retries: number }).retries, Number.MAX_SAFE_INTEGER)
})

test('constructor should set retries to safe value when idempotent and too low', t => {
  const producerZero = createProducer(t, { idempotent: true, retries: 0 })
  const producerOne = createProducer(t, { idempotent: true, retries: 1 })
  const producerNone = createProducer(t, { idempotent: true })

  strictEqual((producerZero[kOptions] as { retries: number }).retries, Number.MAX_SAFE_INTEGER)
  strictEqual((producerOne[kOptions] as { retries: number }).retries, Number.MAX_SAFE_INTEGER)
  strictEqual((producerNone[kOptions] as { retries: number }).retries, Number.MAX_SAFE_INTEGER)
})

test('constructor should emit warnings for experimental APIs', () => {
  const warnings: string[] = []
  const originalEmitWarning = process.emitWarning

  process.emitWarning = ((warning: string | Error) => {
    warnings.push(String(warning))
  }) as typeof process.emitWarning

  try {
    // eslint-disable-next-line no-new
    new Producer({
      clientId: 'test-producer',
      bootstrapBrokers: kafkaBootstrapServers,
      beforeSerialization (_m, _t, _d, callback) {
        callback(null)
      }
    })

    const registry = new ConfluentSchemaRegistry({ url: '' })

    // eslint-disable-next-line no-new
    new Producer({
      clientId: 'test-producer',
      bootstrapBrokers: kafkaBootstrapServers,
      registry
    })
  } finally {
    process.emitWarning = originalEmitWarning
  }

  strictEqual(warnings.length, 2)
  ok(warnings.some(warning => warning.includes('beforeSerialization')))
  ok(warnings.some(warning => warning.includes('registry (Confluent Schema Registry integration)')))
})

test('close should properly clean up resources and set closed state', t => {
  return new Promise<void>((resolve, reject) => {
    const producer = createProducer(t)

    // Verify initial state
    strictEqual(producer.closed, false)

    // Close the producer
    producer.close(err => {
      if (err) {
        reject(err)
        return
      }

      // Verify closed state
      strictEqual(producer.closed, true)
      resolve()
    })
  })
})

test('close should handle errors from Base.close', async t => {
  const producer = createProducer(t)

  // Mock the super.close method to fail
  mockMethod(producer[kConnections], 'close')

  // Attempt to close with the mocked error
  try {
    await producer.close()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual((error as Error).message.includes(mockedErrorMessage), true)
  }
})

test('close should fail with active producer streams unless force is true', async t => {
  const producer = createProducer(t)
  const stream = producer.asStream({ batchTime: -1 })

  strictEqual(producer.streamsCount, 1)

  try {
    await producer.close()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message, 'Cannot close producer while producing messages.')
  }

  strictEqual(producer.closed, false)

  await stream.close()
})

test('close with force=true should close all producer streams', async t => {
  const producer = createProducer(t)
  const stream1 = producer.asStream({ batchTime: -1 })
  const stream2 = producer.asStream({ batchTime: -1 })

  strictEqual(producer.streamsCount, 2)

  const closing: Promise<void> = producer.close(true)
  await closing

  strictEqual(producer.closed, true)
  strictEqual(stream1.closed, true)
  strictEqual(stream2.closed, true)
  strictEqual(producer.streamsCount, 0)
})

test('should support both promise and callback API', async t => {
  const producer = createProducer(t)
  const testTopic = await createTopic(t)

  await new Promise((resolve, reject) => {
    // Use callback API
    producer.send(
      {
        messages: [{ topic: testTopic, value: Buffer.from('test-message') }],
        acks: ProduceAcks.LEADER
      },
      (err, result) => {
        strictEqual(err, null)
        ok(Array.isArray(result!.offsets), 'Should have offsets array')
        strictEqual(result!.offsets?.length, 1)
        strictEqual(result!.offsets?.[0].topic, testTopic)
        strictEqual(typeof result!.offsets?.[0].offset, 'bigint')

        // Clean up and close
        producer.close().then(resolve).catch(reject)
      }
    )
  })
})

test('all operations should fail when producer is closed', async t => {
  const producer = createProducer(t)
  const testTopic = await createTopic(t)

  // Close the producer first
  await producer.close()

  // Attempt to send a message on a closed producer
  await rejects(
    async () => {
      await producer.send({
        messages: [{ topic: testTopic, value: Buffer.from('test-message') }]
      })
    },
    error => {
      strictEqual(error instanceof NetworkError, true)
      strictEqual((error as Error).message, 'Client is closed.')
      return true
    }
  )

  await rejects(
    async () => {
      await producer.getSendConnections({
        messages: [{ topic: testTopic, value: Buffer.from('test-message') }]
      })
    },
    error => {
      strictEqual(error instanceof NetworkError, true)
      strictEqual((error as Error).message, 'Client is closed.')
      return true
    }
  )

  await rejects(
    async () => {
      await producer.getSendBrokers({
        messages: [{ topic: testTopic, value: Buffer.from('test-message') }]
      })
    },
    error => {
      strictEqual(error instanceof NetworkError, true)
      strictEqual((error as Error).message, 'Client is closed.')
      return true
    }
  )

  // Attempt to initialize idempotent producer on closed producer
  await rejects(
    async () => {
      await producer.initIdempotentProducer({})
    },
    error => {
      strictEqual(error instanceof NetworkError, true)
      strictEqual((error as Error).message, 'Client is closed.')
      return true
    }
  )

  await rejects(
    async () => {
      await producer.beginTransaction()
    },
    error => {
      strictEqual(error instanceof NetworkError, true)
      strictEqual((error as Error).message, 'Client is closed.')
      return true
    }
  )
})

test('initIdempotentProducer should set idempotent options correctly and support diagnostic channels', async t => {
  // Create a producer with idempotent=true
  const producer = createProducer(t, {
    idempotent: true,
    strict: true
  })

  const verifyTracingChannel = createTracingChannelVerifier(
    producerInitIdempotentChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: producer,
          operation: 'initIdempotentProducer',
          options: {},
          operationId: mockedOperationId
        })
      },
      asyncStart (context: ClientDiagnosticEvent) {
        deepStrictEqual(context.result, clientInfo)
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'initIdempotentProducer'
  )

  // Initialize and check if properly configured for idempotency
  const clientInfo = await producer.initIdempotentProducer({})

  // Verify producer info structure
  strictEqual(typeof clientInfo.producerId, 'bigint')
  strictEqual(typeof clientInfo.producerEpoch, 'number')
  ok(clientInfo.producerId >= 0n, 'Producer ID should be a positive bigint')
  ok(clientInfo.producerEpoch >= 0, 'Producer epoch should be a non-negative number')

  verifyTracingChannel()
})

test('initIdempotentProducer should validate options in strict mode', async t => {
  const producer = createProducer(t, { strict: true })

  // Test with invalid producerId type
  await rejects(
    async () => {
      await producer.initIdempotentProducer({
        // @ts-expect-error - Intentionally passing invalid option
        producerId: 'not-a-bigint'
      })
    },
    error => {
      strictEqual(error instanceof UserError, true)
      ok((error as Error).message.includes('producerId'), 'Error should mention producerId')
      return true
    }
  )

  // Test with invalid producerEpoch type
  await rejects(
    async () => {
      await producer.initIdempotentProducer({
        // @ts-expect-error - Intentionally passing invalid option
        producerEpoch: 'not-a-number'
      })
    },
    error => {
      strictEqual(error instanceof UserError, true)
      ok((error as Error).message.includes('producerEpoch'), 'Error should mention producerEpoch')
      return true
    }
  )

  // Test with invalid acks value
  await rejects(
    async () => {
      await producer.initIdempotentProducer({
        acks: 123 // Not a valid ProduceAcks enum value
      })
    },
    error => {
      strictEqual(error instanceof UserError, true)
      ok((error as Error).message.includes('acks'), 'Error should mention acks')
      return true
    }
  )

  // Test with invalid compression value
  await rejects(
    async () => {
      await producer.initIdempotentProducer({
        // @ts-expect-error - Intentionally passing invalid option
        compression: 'invalid-compression'
      })
    },
    error => {
      strictEqual(error instanceof UserError, true)
      ok((error as Error).message.includes('compression'), 'Error should mention compression')
      return true
    }
  )

  // Test with invalid partitioner type
  await rejects(
    async () => {
      await producer.initIdempotentProducer({
        // @ts-expect-error - Intentionally passing invalid option
        partitioner: 'not-a-function'
      })
    },
    error => {
      strictEqual(error instanceof UserError, true)
      ok((error as Error).message.includes('partitioner'), 'Error should mention partitioner')
      return true
    }
  )

  // Test with invalid additional property
  await rejects(
    async () => {
      await producer.initIdempotentProducer({
        // @ts-expect-error - Intentionally passing invalid options
        invalidProperty: true
      })
    },
    error => {
      strictEqual(error instanceof UserError, true)
      ok((error as Error).message.includes('additional properties'), 'Error should mention invalid property')
      return true
    }
  )

  // Valid options should succeed
  const producerInfo = await producer.initIdempotentProducer({
    acks: ProduceAcks.ALL,
    compression: 'none',
    repeatOnStaleMetadata: true
  })

  // Verify producer info structure
  strictEqual(typeof producerInfo.producerId, 'bigint')
  strictEqual(typeof producerInfo.producerEpoch, 'number')
  ok(producerInfo.producerId > 0n, 'Producer ID should be a positive bigint')
  ok(producerInfo.producerEpoch >= 0, 'Producer epoch should be a non-negative number')
})

test('initIdempotentProducer should handle errors from getFirstAvailable', async t => {
  const producer = createProducer(t)

  mockConnectionPoolGetFirstAvailable(producer[kConnections])

  // Attempt to initialize idempotent producer - should fail with connection error
  await rejects(
    async () => {
      await producer.initIdempotentProducer({})
    },
    error => {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual((error as Error).message.includes(mockedErrorMessage), true)
      return true
    }
  )
})

test('initIdempotentProducer should handle errors from the API', async t => {
  const producer = createProducer(t)

  mockAPI(producer[kConnections], initProducerIdV5.api.key)

  // Attempt to initialize idempotent producer - should fail with API error
  await rejects(
    async () => {
      await producer.initIdempotentProducer({})
    },
    error => {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual((error as Error).message.includes(mockedErrorMessage), true)
      return true
    }
  )
})

test('initIdempotentProducer should handle unavailable API errors', async t => {
  const producer = createProducer(t)

  mockUnavailableAPI(producer, 'InitProducerId')

  // Attempt to initialize idempotent producer - should fail with API error
  await rejects(
    async () => {
      await producer.initIdempotentProducer({})
    },
    error => {
      strictEqual(error instanceof UnsupportedApiError, true)
      strictEqual((error as Error).message.includes('Unsupported API InitProducerId.'), true)
      return true
    }
  )
})

test('initIdempotentProducer fails over to a healthy broker when the bootstrap broker is reachable but hung', async t => {
  // Regression: an idempotent producer running InitProducerId must rotate past a
  // bootstrap broker that accepts TCP but never serves requests (paused/fenced/GC-stalled).
  // The rotation in kGetBootstrapConnection only fires when attempt > 0 is threaded
  // through, which #initIdempotentProducer previously failed to do, so it wedged on the
  // hung broker for the whole retry budget instead of failing over.
  const producer = createProducer(t, {
    idempotent: true,
    bootstrapBrokers: ['broker-a:9092', 'broker-b:9093', 'broker-c:9094'],
    retries: 5,
    retryDelay: 0
  })

  // Every broker accepts TCP, so getFirstAvailable always returns a connection to whatever
  // broker sits at the head of the list. The "hung" broker only manifests once InitProducerId
  // is actually executed against it.
  const hungHost = 'broker-a'
  const triedHeads: string[] = []
  mockConnectionPoolGetFirstAvailable(
    producer[kConnections],
    () => true,
    null,
    undefined,
    (_original, brokers, callback) => {
      const head = brokers[0]
      triedHeads.push(head.host)
      callback(null, { host: head.host } as Connection)
      return true
    }
  )

  mockMethod(
    producer,
    kGetApi,
    () => true,
    null,
    undefined,
    (original, name, callback) => {
      if (name === 'InitProducerId') {
        const api = (
          connection: Connection,
          _transactionalId: string | undefined,
          _timeout: number,
          _producerId: bigint,
          _producerEpoch: number,
          apiCallback: Callback<unknown>
        ) => {
          if (connection.host === hungHost) {
            // TCP-reachable but never responds: surfaces as a retriable connection reset.
            apiCallback(new NetworkError('Connection closed'))
            return
          }

          apiCallback(null, { throttleTimeMs: 0, errorCode: 0, producerId: 42n, producerEpoch: 0 })
        }

        callback(null, api as any)
        return true
      }

      original(name, callback)
      return true
    }
  )

  const info = await producer.initIdempotentProducer({})

  strictEqual(info.producerId, 42n)
  // attempt 0 selected the hung bootstrap broker; attempt 1 rotated past it to a healthy one.
  strictEqual(triedHeads[0], 'broker-a')
  strictEqual(triedHeads[1], 'broker-b')
})

for (const { name, producerOptions, sendOptions, expectedAcks } of [
  { name: 'default', producerOptions: {}, sendOptions: {}, expectedAcks: ProduceAcks.LEADER },
  {
    name: 'constructor ALL',
    producerOptions: { acks: ProduceAcks.ALL },
    sendOptions: {},
    expectedAcks: ProduceAcks.ALL
  },
  {
    name: 'constructor NO_RESPONSE',
    producerOptions: { acks: ProduceAcks.NO_RESPONSE },
    sendOptions: {},
    expectedAcks: ProduceAcks.NO_RESPONSE
  },
  {
    name: 'send override',
    producerOptions: { acks: ProduceAcks.ALL },
    sendOptions: { acks: ProduceAcks.LEADER },
    expectedAcks: ProduceAcks.LEADER
  },
  {
    name: 'send NO_RESPONSE override',
    producerOptions: { acks: ProduceAcks.ALL },
    sendOptions: { acks: ProduceAcks.NO_RESPONSE },
    expectedAcks: ProduceAcks.NO_RESPONSE
  },
  {
    name: 'send ALL override',
    producerOptions: { acks: ProduceAcks.NO_RESPONSE },
    sendOptions: { acks: ProduceAcks.ALL },
    expectedAcks: ProduceAcks.ALL
  },
  {
    name: 'idempotent constructor',
    producerOptions: { idempotent: true },
    sendOptions: {},
    expectedAcks: ProduceAcks.ALL
  },
  {
    name: 'idempotent send with non-idempotent constructor',
    producerOptions: { acks: ProduceAcks.NO_RESPONSE },
    sendOptions: { idempotent: true },
    expectedAcks: ProduceAcks.ALL
  },
  {
    name: 'non-idempotent send with idempotent constructor',
    producerOptions: { idempotent: true },
    sendOptions: { idempotent: false },
    expectedAcks: ProduceAcks.ALL
  }
]) {
  test(`send should use the correct acks for ${name}`, async t => {
    const producer = createProducer(t, producerOptions)
    const topic = 'test-topic'
    const requests: Array<number | undefined> = []

    mockProducerNetwork(producer, topic)
    mockProducerApis(
      producer,
      () => 1n,
      (_connection, acks, _timeout, messages, _produceOptions, callback) => {
        requests.push(acks)
        callback!(null, acks === ProduceAcks.NO_RESPONSE ? true : createProduceResponse(topic, messages[0].partition!))
      }
    )

    const result = await producer.send({ ...sendOptions, messages: [{ topic, value: Buffer.from('test-message') }] })

    deepStrictEqual(requests, [expectedAcks])
    if (expectedAcks === ProduceAcks.NO_RESPONSE) {
      deepStrictEqual(result, { unwritableNodes: [] })
    }
  })
}

test('send should reject an explicit non-ALL acks for an idempotent send', async t => {
  const producer = createProducer(t, { acks: ProduceAcks.NO_RESPONSE })

  await rejects(
    producer.send({ idempotent: true, acks: ProduceAcks.LEADER, messages: [{ topic: 'test-topic' }] }),
    /Idempotent producer requires acks to be ALL/
  )
})

test('send should return ProduceResult with offsets and support diagnostic channels', async t => {
  const producer = createProducer(t)
  const testTopic = await createTopic(t)

  const options = {
    messages: [{ topic: testTopic, value: Buffer.from('test-message') }],
    acks: ProduceAcks.LEADER
  }

  const originalOptions = structuredClone(options)

  const verifyProducingTracingChannel = createTracingChannelVerifier(
    producerSendsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: producer,
          operation: 'send',
          options: originalOptions,
          operationId: mockedOperationId
        })
      },
      asyncStart (context: ClientDiagnosticEvent) {
        const offsets = (context.result as ProduceResult).offsets!
        deepStrictEqual(offsets[0].topic, testTopic)
        deepStrictEqual(typeof offsets[0].offset, 'bigint')
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'send'
  )

  const verifyMetadataTracingChannel = createTracingChannelVerifier(
    baseMetadataChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent[]) {
        deepStrictEqual(context[1], { client: producer, operation: 'metadata', operationId: mockedOperationId })
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    undefined,
    true
  )

  // Produce a message
  const result = await producer.send(options)

  // Verify result structure
  ok(Array.isArray(result.offsets), 'Should have offsets array')
  strictEqual(result.offsets?.length, 1)
  strictEqual(result.offsets?.[0].topic, testTopic)
  strictEqual(typeof result.offsets?.[0].offset, 'bigint')
  strictEqual(typeof result.offsets?.[0].partition, 'number')
  ok(result.offsets?.[0].offset >= 0n, 'Offset should be a non-negative bigint')

  verifyProducingTracingChannel()
  verifyMetadataTracingChannel()
})

test('send should support messages with keys', async t => {
  const producer = createProducer(t)
  const testTopic = await createTopic(t)

  // Produce a message with a key
  const result = await producer.send({
    messages: [
      {
        topic: testTopic,
        key: Buffer.from('message-key'),
        value: Buffer.from('message-value')
      }
    ],
    acks: ProduceAcks.LEADER
  })

  // Verify result structure
  ok(Array.isArray(result.offsets), 'Should have offsets array')
  strictEqual(result.offsets?.length, 1)
  strictEqual(result.offsets?.[0].topic, testTopic)
  strictEqual(typeof result.offsets?.[0].offset, 'bigint')
})

test('send should support messages with headers', async t => {
  const testTopic = await createTopic(t)

  // Produce a message with headers using Map
  const client1 = createProducer(t)
  const result1 = await client1.send({
    messages: [
      {
        topic: testTopic,
        value: Buffer.from('message-with-map-headers'),
        headers: new Map([
          [Buffer.from('header-key-1'), Buffer.from('header-value-1')],
          [Buffer.from('header-key-2'), Buffer.from('header-value-2')]
        ])
      }
    ],
    acks: ProduceAcks.LEADER
  })

  // Verify result structure
  ok(Array.isArray(result1.offsets), 'Should have offsets array')
  strictEqual(result1.offsets?.length, 1)

  // Produce a message with headers using object
  const client2 = createProducer(t, {
    serializers: { headerKey: stringSerializer }
  })

  const result2 = await client2.send({
    messages: [
      {
        topic: testTopic,
        value: Buffer.from('message-with-object-headers'),
        headers: {
          'header-key-1': Buffer.from('header-value-1'),
          'header-key-2': Buffer.from('header-value-2')
        }
      }
    ],
    acks: ProduceAcks.LEADER
  })

  // Verify result structure
  ok(Array.isArray(result2.offsets), 'Should have offsets array')
  strictEqual(result2.offsets?.length, 1)
})

test('send should produce the same headers for every message when the string serializer is used', async t => {
  const topic = await createTopic(t)
  const producer = createProducer<string, string, string, string>(t, { serializers: stringSerializers })

  // The same keys are used by several messages, across two calls, both as an object and as a map
  await producer.send({
    messages: [
      { topic, key: 'key-0', value: 'value-0', headers: { first: 'a', second: 'b' } },
      { topic, key: 'key-1', value: 'value-1', headers: { second: 'c', first: 'd' } },
      { topic, key: 'key-2', value: 'value-2' },
      { topic, key: 'key-3', value: 'value-3', headers: {} }
    ]
  })

  await producer.send({
    messages: [
      {
        topic,
        key: 'key-4',
        value: 'value-4',
        headers: new Map([
          ['first', 'e'],
          ['third', 'f']
        ])
      }
    ]
  })

  const consumer = createConsumer(t, { groupId: createTestGroupId(), deserializers: stringDeserializers })
  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, maxFetches: 1 })

  const headers = []
  for await (const message of stream) {
    headers.push([message.key, Array.from(message.headers)])
  }

  deepStrictEqual(headers, [
    [
      'key-0',
      [
        ['first', 'a'],
        ['second', 'b']
      ]
    ],
    [
      'key-1',
      [
        ['second', 'c'],
        ['first', 'd']
      ]
    ],
    ['key-2', []],
    ['key-3', []],
    [
      'key-4',
      [
        ['first', 'e'],
        ['third', 'f']
      ]
    ]
  ])
})

test('send should keep producing headers after many different keys have been used', async t => {
  const topic = await createTopic(t)
  const producer = createProducer<string, string, string, string>(t, { serializers: stringSerializers })

  // More keys than the producer keeps
  const count = 300
  const messages = []
  for (let i = 0; i < count; i++) {
    messages.push({ topic, key: `key-${i}`, value: `value-${i}`, headers: { [`header-${i}`]: `${i}` } })
  }

  await producer.send({ messages })
  await producer.send({ messages })

  const consumer = createConsumer(t, { groupId: createTestGroupId(), deserializers: stringDeserializers })
  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, maxFetches: 1 })

  const headers = []
  for await (const message of stream) {
    headers.push(Array.from(message.headers))
  }

  const expected = messages.map((_, i) => [[`header-${i}`, `${i}`]])
  deepStrictEqual(headers, [...expected, ...expected])
})

test('send should call custom header serializers for every header of every message', async t => {
  const topic = await createTopic(t)
  const headerKeys: [string, unknown][] = []
  const headerValues: [string, unknown][] = []
  const received: Map<string, string>[] = []

  const producer = createProducer<string, string, string, string>(t, {
    serializers: {
      key (data, headers) {
        received.push(headers!)
        return stringSerializer(data)
      },
      value (data, headers) {
        received.push(headers!)
        return stringSerializer(data)
      },
      headerKey (data, metadata) {
        headerKeys.push([data!, metadata])
        return Buffer.from(data!.toUpperCase())
      },
      headerValue (data, metadata) {
        headerValues.push([data!, metadata])
        return Buffer.from(data!)
      }
    }
  })

  const map = new Map([['first', 'c']])

  await producer.send({
    messages: [
      { topic, key: 'key-0', value: 'value-0', headers: { first: 'a', second: 'b' }, metadata: 'metadata-0' },
      { topic, key: 'key-1', value: 'value-1', headers: map, metadata: 'metadata-1' },
      { topic, key: 'key-2', value: 'value-2' }
    ]
  })

  deepStrictEqual(headerKeys, [
    ['first', 'metadata-0'],
    ['second', 'metadata-0'],
    ['first', 'metadata-1']
  ])
  deepStrictEqual(headerValues, [
    ['a', 'metadata-0'],
    ['b', 'metadata-0'],
    ['c', 'metadata-1']
  ])

  // The serializers of the key and the value always receive a map, which is the one of the message when it has one
  strictEqual(received.length, 6)
  deepStrictEqual(Array.from(received[0]), [
    ['first', 'a'],
    ['second', 'b']
  ])
  strictEqual(received[1], received[0])
  strictEqual(received[2], map)
  strictEqual(received[3], map)
  deepStrictEqual(Array.from(received[4]), [])
  strictEqual(received[5], received[4])

  const consumer = createConsumer(t, { groupId: createTestGroupId(), deserializers: stringDeserializers })
  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, maxFetches: 1 })

  const headers = []
  for await (const message of stream) {
    headers.push(Array.from(message.headers))
  }

  deepStrictEqual(headers, [
    [
      ['FIRST', 'a'],
      ['SECOND', 'b']
    ],
    [['FIRST', 'c']],
    []
  ])
})

test('send should only produce the own properties of an object of headers', async t => {
  const topic = await createTopic(t)

  for (const serializers of [
    stringSerializers,
    // With serializers which are not the ones of this package the headers are also given to them as a map
    { ...stringSerializers, value: (data?: string, headers?: Map<string, string>) => Buffer.from(`${data}:${headers!.size}`) }
  ]) {
    const producer = createProducer<string, string, string, string>(t, { serializers })
    const headers = Object.create({ inherited: 'no' }) as Record<string, string>
    headers.own = 'yes'

    await producer.send({ messages: [{ topic, key: 'key', value: 'value', headers }] })
  }

  const consumer = createConsumer(t, { groupId: createTestGroupId(), deserializers: stringDeserializers })
  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, maxFetches: 1 })

  const messages = []
  for await (const message of stream) {
    messages.push([message.value, Array.from(message.headers)])
  }

  deepStrictEqual(messages, [
    ['value', [['own', 'yes']]],
    ['value:1', [['own', 'yes']]]
  ])
})

test('send should support messages with no key and no partition', async t => {
  const topic = await createTopic(t, true, 4)
  const producer = createProducer(t)

  const results = await producer.send({
    messages: [
      {
        topic,
        value: Buffer.from('message-value')
      },
      {
        topic,
        value: Buffer.from('message-value')
      }
    ]
  })

  strictEqual(results.offsets![0].partition, 0)
  strictEqual(results.offsets![1].partition, 1)
})

test('send should support no response', async t => {
  const producer = createProducer(t)
  const testTopic = await createTopic(t)

  // Produce a message
  const result = await producer.send({
    messages: [{ topic: testTopic, value: Buffer.from('test-message') }],
    acks: ProduceAcks.NO_RESPONSE
  })

  deepStrictEqual(result, { unwritableNodes: [] })
})

test('send should support no response with backpressure handling', async t => {
  const producer = createProducer(t)
  const testTopic = await createTopic(t)

  mockAPI(producer[kConnections], produceV11.api.key, null, false)

  // Produce a message
  const result = await producer.send({
    messages: [{ topic: testTopic, value: Buffer.from('test-message') }],
    acks: ProduceAcks.NO_RESPONSE
  })

  strictEqual(result.unwritableNodes!.length, 1)
})

test('send should support string serialization with provided serializers', async t => {
  const producer = createProducer<string, string, string, string>(t, { serializers: stringSerializers })

  const testTopic = await createTopic(t)

  // Produce a message with string key, value and headers
  const result = await producer.send({
    messages: [
      {
        topic: testTopic,
        key: 'key1',
        value: 'value1',
        headers: {
          headerKey1: 'headerValue1',
          headerKey2: 'headerValue2'
        }
      }
    ],
    acks: ProduceAcks.LEADER
  })

  // Verify result structure
  ok(Array.isArray(result.offsets), 'Should have offsets array')
  strictEqual(result.offsets?.length, 1)
  strictEqual(result.offsets?.[0].topic, testTopic)
  strictEqual(typeof result.offsets?.[0].offset, 'bigint')
})

test('send should support specifying a partition', async t => {
  const producer = createProducer(t)
  const testTopic = await createTopic(t)

  // Produce a message to a specific partition
  const result = await producer.send({
    messages: [{ topic: testTopic, partition: 0, value: Buffer.from('test-message') }],
    acks: ProduceAcks.LEADER
  })

  // Verify result structure
  ok(Array.isArray(result.offsets), 'Should have offsets array')
  strictEqual(result.offsets?.length, 1)
  strictEqual(result.offsets?.[0].topic, testTopic)
  strictEqual(result.offsets?.[0].partition, 0, 'Should be sent to partition 0')
})

test('send should handle custom partitioning function', async t => {
  // Create a producer with a custom partitioner
  const producer = createProducer(t, {
    // Always use partition 0 regardless of input
    partitioner: () => 0
  })
  const testTopic = await createTopic(t)

  // Send a message - should use our partitioner
  const result = await producer.send({
    messages: [{ topic: testTopic, value: Buffer.from('test-message') }]
  })

  // Verify the message went to partition 0
  ok(Array.isArray(result.offsets), 'Should have offsets array')
  strictEqual(result.offsets?.[0].partition, 0, 'Should be assigned to partition 0')
})

test('send should support sending to multiple topics', async t => {
  const producer = createProducer(t)
  const testTopic1 = await createTopic(t)
  const testTopic2 = await createTopic(t)

  // Send to multiple topics in one request
  const result = await producer.send({
    messages: [
      { topic: testTopic1, value: Buffer.from('topic1-message') },
      { topic: testTopic2, value: Buffer.from('topic2-message') }
    ]
  })

  // Verify result structure
  ok(Array.isArray(result.offsets), 'Should have offsets array')

  strictEqual(result.offsets?.length, 2)

  // Find offset for each topic
  const topic1Offset = result.offsets?.find(o => o.topic === testTopic1)
  const topic2Offset = result.offsets?.find(o => o.topic === testTopic2)

  ok(topic1Offset, `Should have offset for topic ${testTopic1}`)
  ok(topic2Offset, `Should have offset for topic ${testTopic2}`)
})

test('send should initialize idempotent producer', async t => {
  const producer = createProducer(t)

  // Initialize the idempotent producer explicitly
  const clientInfo = await producer.initIdempotentProducer({})

  // Verify producer info structure
  strictEqual(typeof clientInfo.producerId, 'bigint')
  strictEqual(typeof clientInfo.producerEpoch, 'number')
  ok(clientInfo.producerId > 0n, 'Producer ID should be a positive bigint')
  ok(clientInfo.producerEpoch >= 0, 'Producer epoch should be a non-negative number')

  // Send with idempotent producer
  const testTopic = await createTopic(t)
  const result = await producer.send({
    messages: [{ topic: testTopic, value: Buffer.from('idempotent-message') }],
    idempotent: true,
    acks: ProduceAcks.ALL
  })

  // Verify result structure
  ok(Array.isArray(result.offsets), 'Should have offsets array')
  strictEqual(result.offsets?.length, 1)
})

test('send should auto-initialize idempotent producer if needed', async t => {
  const producer = createProducer(t)
  const testTopic = await createTopic(t)

  // Send with idempotent=true without initializing first
  const result = await producer.send({
    messages: [{ topic: testTopic, value: Buffer.from('auto-init-idempotent-message') }],
    idempotent: true,
    acks: ProduceAcks.ALL
  })

  // Verify producer info structure
  ok(producer.producerId! > 0n, 'Producer ID should be a positive bigint')
  ok(producer.producerEpoch! >= 0, 'Producer epoch should be a non-negative number')

  // Verify result structure
  ok(Array.isArray(result.offsets), 'Should have offsets array')
  strictEqual(result.offsets?.length, 1)
})

test('send should use asynchronous gzip compression', async t => {
  const producer = createProducer(t)
  const testTopic = await createTopic(t)
  const compressSync = t.mock.method(compressionsAlgorithms.gzip, 'compressSync', () => {
    throw new Error('synchronous gzip should not be used')
  })

  await producer.send({
    messages: [{ topic: testTopic, value: Buffer.from('async-gzip-message'.repeat(100)) }],
    compression: 'gzip'
  })

  strictEqual(compressSync.mock.calls.length, 0)
})

test('send should handle synchronuous error during payload creation', async t => {
  const producer = createProducer(t, { strict: true })
  const testTopic = await createTopic(t)

  const compression = 'lz4'
  const expectedError = new GenericError('PLT_KFK_UNSUPPORTED_COMPRESSION', 'Avoid RUD', { canRetry: false })
  t.mock.method(compressionsAlgorithms[compression], 'compressSync', () => {
    throw expectedError
  })

  await rejects(
    async () => {
      await producer.send({
        messages: [{ topic: testTopic, value: Buffer.from('auto-init-idempotent-message') }],
        compression
      })
    },
    error => {
      strictEqual(error instanceof AggregateError, true)
      strictEqual((error as AggregateError).errors[0], expectedError)
      return true
    }
  )
})

test('send should handle serializer errors', async t => {
  const producer = createProducer<string, string, string, string>(t, {
    serializers: {
      ...stringSerializers,
      value () {
        throw new Error('boom')
      }
    }
  })

  const testTopic = await createTopic(t)

  await rejects(
    async () => {
      await producer.send({ messages: [{ topic: testTopic, key: 'k', value: 'v' }] })
    },
    error => {
      strictEqual(error instanceof UserError, true)
      strictEqual((error as Error).message, 'Failed to serialize a message.')
      return true
    }
  )
})

test('send should validate options in strict mode', async t => {
  const producer = createProducer(t, { strict: true })
  const testTopic = await createTopic(t)

  // Test with missing required field (messages)
  await rejects(
    async () => {
      // @ts-expect-error - Intentionally passing invalid options
      await producer.send({})
    },
    error => {
      strictEqual(error instanceof UserError, true)
      ok((error as Error).message.includes('messages'), 'Error should mention missing messages')
      return true
    }
  )

  // Test with invalid messages type
  await rejects(
    async () => {
      // @ts-expect-error - Intentionally passing invalid options
      await producer.send({ messages: 'not-an-array' })
    },
    error => {
      strictEqual(error instanceof UserError, true)
      ok((error as Error).message.includes('messages'), 'Error should mention invalid messages type')
      return true
    }
  )

  // Test with invalid acks value
  await rejects(
    async () => {
      await producer.send({
        messages: [{ topic: testTopic, value: Buffer.from('test-message') }],
        acks: 123 // Not a valid ProduceAcks enum value
      })
    },
    error => {
      strictEqual(error instanceof UserError, true)
      ok((error as Error).message.includes('acks'), 'Error should mention invalid acks')
      return true
    }
  )

  // Test with invalid message (missing topic)
  await rejects(
    async () => {
      await producer.send({
        // @ts-expect-error - Intentionally passing invalid options
        messages: [{ value: Buffer.from('test-message') }]
      })
    },
    error => {
      strictEqual(error instanceof UserError, true)
      ok((error as Error).message.includes('topic'), 'Error should mention missing topic')
      return true
    }
  )

  // Test with invalid additional property
  await rejects(
    async () => {
      await producer.send({
        messages: [{ topic: testTopic, value: Buffer.from('test-message') }],
        // @ts-expect-error - Intentionally passing invalid options
        invalidProperty: true
      })
    },
    error => {
      strictEqual(error instanceof UserError, true)
      ok((error as Error).message.includes('additional properties'), 'Error should mention invalid property')
      return true
    }
  )
})

test('send should reject conflicting idempotent producer options', async t => {
  const producer = createProducer(t, { idempotent: true })
  const testTopic = await createTopic(t)

  // Try to send with custom clientId (should fail)
  await rejects(
    async () => {
      await producer.send({
        messages: [{ topic: testTopic, value: Buffer.from('test-message') }],
        idempotent: true,
        producerId: 123n
      })
    },
    error => {
      strictEqual(error instanceof UserError, true)
      strictEqual(
        (error as Error).message,
        'Cannot specify producerId or producerEpoch when using idempotent producer.'
      )
      return true
    }
  )

  // Try to send with custom clientEpoch (should fail)
  await rejects(
    async () => {
      await producer.send({
        messages: [{ topic: testTopic, value: Buffer.from('test-message') }],
        idempotent: true,
        producerEpoch: 1
      })
    },
    error => {
      strictEqual(error instanceof UserError, true)
      strictEqual(
        (error as Error).message,
        'Cannot specify producerId or producerEpoch when using idempotent producer.'
      )
      return true
    }
  )

  // Try to send with wrong acks value (should fail)
  await rejects(
    async () => {
      await producer.send({
        messages: [{ topic: testTopic, value: Buffer.from('test-message') }],
        idempotent: true,
        acks: ProduceAcks.LEADER
      })
    },
    error => {
      strictEqual(error instanceof UserError, true)
      strictEqual((error as Error).message, 'Idempotent producer requires acks to be ALL (-1).')
      return true
    }
  )

  // Should succeed with correct idempotent producer settings
  const result = await producer.send({
    messages: [{ topic: testTopic, value: Buffer.from('test-message') }],
    idempotent: true
  })

  // Verify result structure
  ok(Array.isArray(result.offsets), 'Should have offsets array')
  strictEqual(result.offsets?.length, 1)
})

test('send should handle unavailable API errors', async t => {
  const producer = createProducer(t)
  const testTopic = await createTopic(t)

  mockUnavailableAPI(producer, 'Produce')

  // Attempt to initialize idempotent producer - should fail with connection error
  await rejects(
    async () => {
      await producer.send({
        messages: [{ topic: testTopic, value: Buffer.from('idempotent-message') }],
        idempotent: true,
        acks: ProduceAcks.ALL
      })
    },
    error => {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual((error as MultipleErrors).errors[0].message.includes('Unsupported API Produce.'), true)
      return true
    }
  )
})

test('send should handle errors from initIdempotentProducer', async t => {
  const producer = createProducer(t)
  const testTopic = await createTopic(t)

  mockConnectionPoolGetFirstAvailable(producer[kConnections])

  // Attempt to initialize idempotent producer - should fail with connection error
  await rejects(
    async () => {
      await producer.send({
        messages: [{ topic: testTopic, value: Buffer.from('idempotent-message') }],
        idempotent: true,
        acks: ProduceAcks.ALL
      })
    },
    error => {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual((error as Error).message.includes(mockedErrorMessage), true)
      return true
    }
  )
})

test('send should handle errors from Base.metadata', async t => {
  const producer = createProducer(t)
  const testTopic = await createTopic(t)

  mockMetadata(producer)

  // Attempt to initialize idempotent producer - should fail with connection error
  await rejects(
    async () => {
      await producer.send({
        messages: [{ topic: testTopic, value: Buffer.from('idempotent-message') }],
        idempotent: true,
        acks: ProduceAcks.ALL
      })
    },
    error => {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual((error as Error).message.includes(mockedErrorMessage), true)
      return true
    }
  )
})

test('send should handle errors from Base.metadata in internal calls', async t => {
  const producer = createProducer(t, {})
  const testTopic = await createTopic(t)

  mockMetadata(producer, 2)

  // Attempt to initialize idempotent producer - should fail with connection error
  await rejects(
    async () => {
      await producer.send({
        messages: [{ topic: testTopic, value: Buffer.from('idempotent-message') }],
        idempotent: true,
        acks: ProduceAcks.ALL
      })
    },
    error => {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual((error as Error).message.includes('Producing messages failed.'), true)
      return true
    }
  )
})

test('send should return produced messages when another destination fails', async t => {
  const producer = createProducer(t)
  const testTopic = await createTopic(t, true, 3)

  const messages = [
    { topic: testTopic, value: Buffer.from('produced-message'), partition: 0 },
    { topic: testTopic, value: Buffer.from('failed-message'), partition: 1 }
  ]

  // Produce once with retries still enabled. A freshly created topic can still be settling
  // leadership, and this test needs the destination that is not mocked to reliably succeed.
  await producer.send({ messages })
  producer[kOptions].retries = 0

  let calls = 0
  mockAPI(producer[kConnections], produceV11.api.key, null, null, (
    originalSend,
    apiKey,
    apiVersion,
    payload,
    responseParser,
    hasRequestHeaderTaggedFields,
    hasResponseHeaderTaggedFields,
    callback
  ) => {
    calls++

    if (calls === 1) {
      callback(new GenericError('PLT_KFK_NETWORK', 'Produce failed.', { canRetry: false }))
    } else {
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

    return true
  })

  await rejects(
    async () => {
      await producer.send({ messages })
    },
    error => {
      // The two partitions must have different leaders, otherwise there is only one destination and
      // nothing is left to succeed.
      strictEqual(calls, 2)

      const produced = (error as MultipleErrors).produced as ProduceResult
      const offsets = produced.offsets as TopicWithPartitionAndOffset[]

      strictEqual(offsets.length, 1)
      strictEqual(offsets[0].topic, testTopic)
      return true
    }
  )
})

test('orderedSends should be validated', () => {
  try {
    // eslint-disable-next-line no-new
    new Producer({
      clientId: 'test',
      bootstrapBrokers: kafkaBootstrapServers,
      strict: true,
      orderedSends: 'yes' as unknown as boolean
    })
    throw new Error('Expected the constructor to throw.')
  } catch (error) {
    ok(error instanceof UserError)
  }
})

test('send should keep the order of concurrent calls when a request is sent again', async t => {
  const producer = createProducer(t, { orderedSends: true, autoBatching: false })
  const testTopic = await createTopic(t, true)

  // Produce once so that the leader of the partition is settled and only the mocked failure happens
  await producer.send({ messages: [{ topic: testTopic, value: Buffer.from('warmup') }] })

  let calls = 0
  mockAPI(producer[kConnections], produceV11.api.key, null, null, (originalSend, ...args) => {
    calls++

    if (calls === 1) {
      // The broker rejects the first request once the second one could already be on the wire
      const callback = args.at(-1) as (error: Error) => void
      setImmediate(() => {
        callback(new ResponseError(produceV11.api.key, 11, { '/responses/0/partition_responses/0': [6, null] }, {}))
      })
    } else {
      originalSend(...args)
    }

    return true
  })

  const results = await Promise.all([
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('first') }] }),
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('second') }] }),
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('third') }] })
  ])

  // The rejected request, its repetition, and one for the two calls which waited
  strictEqual(calls, 3)
  deepStrictEqual(
    results.map(result => result.offsets![0].offset),
    [1n, 2n, 3n]
  )
})

test('send should not wait for the calls which write to other partitions', async t => {
  const producer = createProducer(t, { orderedSends: true })
  const testTopic = await createTopic(t, true, 2)

  await producer.send({
    messages: [
      { topic: testTopic, value: Buffer.from('warmup'), partition: 0 },
      { topic: testTopic, value: Buffer.from('warmup'), partition: 1 }
    ]
  })

  const started: number[] = []
  const held: (() => void)[] = []
  mockAPI(producer[kConnections], produceV11.api.key, null, null, (originalSend, ...args) => {
    started.push(started.length)
    held.push(() => originalSend(...args))
    return true
  })

  const sends = Promise.all([
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('a'), partition: 0 }] }),
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('b'), partition: 1 }] }),
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('c'), partition: 0 }] }),
    // This one writes to both partitions, so it waits for all the previous ones, together with the third
    producer.send({
      messages: [
        { topic: testTopic, value: Buffer.from('d'), partition: 1 },
        { topic: testTopic, value: Buffer.from('e'), partition: 0 }
      ]
    })
  ])

  await sleep(100)

  // Only the first call of each partition was sent
  strictEqual(started.length, 2)

  // Release the requests as they come, until all the calls have completed
  const state = { completed: false }
  sends.then(
    () => {
      state.completed = true
    },
    () => {
      state.completed = true
    }
  )

  while (!state.completed) {
    held.shift()?.()
    await sleep(10)
  }

  const results = await sends

  deepStrictEqual(
    results.map(result => result.offsets!.map(({ partition, offset }) => [partition, offset]).sort()),
    [[[0, 1n]], [[1, 1n]], [[0, 2n]], [[0, 3n], [1, 2n]]]
  )
})

test('send should produce the calls which wait for the same partition in a single request', async t => {
  const producer = createProducer(t, { orderedSends: true, autoBatching: false })
  const testTopic = await createTopic(t, true)

  await producer.send({ messages: [{ topic: testTopic, value: Buffer.from('warmup') }] })

  let calls = 0
  mockAPI(producer[kConnections], produceV11.api.key, null, null, (originalSend, ...args) => {
    calls++
    originalSend(...args)
    return true
  })

  const sends: Promise<ProduceResult>[] = []
  for (let i = 0; i < 10; i++) {
    sends.push(
      producer.send({
        messages: [
          { topic: testTopic, value: Buffer.from(`a-${i}`) },
          { topic: testTopic, value: Buffer.from(`b-${i}`) }
        ]
      })
    )
  }

  const results = await Promise.all(sends)

  // The first call is sent right away, the others while it is in flight
  strictEqual(calls, 2)
  deepStrictEqual(
    results.map(result => result.offsets),
    Array.from({ length: 10 }, (_, i) => [{ topic: testTopic, partition: 0, offset: BigInt(1 + i * 2) }])
  )
})

test('send should not share a request between calls with different settings', async t => {
  const producer = createProducer(t, { orderedSends: true })
  const testTopic = await createTopic(t, true)

  await producer.send({ messages: [{ topic: testTopic, value: Buffer.from('warmup') }] })

  let calls = 0
  mockAPI(producer[kConnections], produceV11.api.key, null, null, (originalSend, ...args) => {
    calls++
    originalSend(...args)
    return true
  })

  const results = await Promise.all([
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('a') }] }),
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('b') }], acks: ProduceAcks.ALL }),
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('c') }], acks: ProduceAcks.ALL }),
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('d') }] })
  ])

  strictEqual(calls, 3)
  deepStrictEqual(
    results.map(result => result.offsets![0].offset),
    [1n, 2n, 3n, 4n]
  )
})

test('send should not make two waiting requests wait for each other', async t => {
  const producer = createProducer(t, { orderedSends: true })
  const testTopic = await createTopic(t, true, 2)

  await producer.send({
    messages: [
      { topic: testTopic, value: Buffer.from('warmup'), partition: 0 },
      { topic: testTopic, value: Buffer.from('warmup'), partition: 1 }
    ]
  })

  const held: (() => void)[] = []
  mockAPI(producer[kConnections], produceV11.api.key, null, null, (originalSend, ...args) => {
    held.push(() => originalSend(...args))
    return true
  })

  const both = (first: number, second: number) => {
    return producer.send({
      messages: [
        { topic: testTopic, value: Buffer.from('x'), partition: first },
        { topic: testTopic, value: Buffer.from('y'), partition: second }
      ]
    })
  }

  const sends = Promise.all([
    // These two are sent right away
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('a'), partition: 0 }] }),
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('b'), partition: 1 }] }),
    // These two wait, each for its own partition
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('c'), partition: 0 }] }),
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('d'), partition: 1 }] }),
    // These write to both partitions, so they cannot be added to either of the two above
    both(0, 1),
    both(1, 0)
  ])

  const state = { completed: false }
  sends.then(
    () => {
      state.completed = true
    },
    () => {
      state.completed = true
    }
  )

  while (!state.completed) {
    held.shift()?.()
    await sleep(10)
  }

  const results = await sends

  deepStrictEqual(
    results.map(result => result.offsets!.map(({ partition, offset }) => [partition, offset]).sort()),
    [
      [[0, 1n]],
      [[1, 1n]],
      [[0, 2n]],
      [[1, 2n]],
      [
        [0, 3n],
        [1, 3n]
      ],
      [
        [0, 4n],
        [1, 4n]
      ]
    ]
  )
})

test('send should fail all the calls which shared a request', async t => {
  const producer = createProducer(t, { orderedSends: true, autoBatching: false })
  const testTopic = await createTopic(t, true)

  await producer.send({ messages: [{ topic: testTopic, value: Buffer.from('warmup') }] })

  let calls = 0
  mockAPI(producer[kConnections], produceV11.api.key, null, null, (originalSend, ...args) => {
    calls++

    if (calls === 2) {
      const callback = args.at(-1) as (error: Error) => void
      setImmediate(() => {
        callback(new ResponseError(produceV11.api.key, 11, { '/responses/0/partition_responses/0': [10, null] }, {}))
      })
    } else {
      originalSend(...args)
    }

    return true
  })

  const results = await Promise.allSettled([
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('a') }] }),
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('b') }] }),
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('c') }] }),
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('d') }] })
  ])

  strictEqual(results[0].status, 'fulfilled')
  strictEqual(results[1].status, 'rejected')
  strictEqual(results[2].status, 'rejected')
  strictEqual(results[3].status, 'rejected')
  strictEqual((results[1] as PromiseRejectedResult).reason, (results[2] as PromiseRejectedResult).reason)

  // The next calls are not affected
  const { offsets } = await producer.send({ messages: [{ topic: testTopic, value: Buffer.from('e') }] })
  strictEqual(offsets![0].offset, 2n)
})

test('send should handle errors from ConnectionPool.get', async t => {
  const producer = createProducer(t)
  const testTopic = await createTopic(t)

  mockConnectionPoolGet(producer[kConnections], 5)

  // Attempt to initialize idempotent producer - should fail with connection error
  await rejects(
    async () => {
      await producer.send({
        messages: [{ topic: testTopic, value: Buffer.from('idempotent-message') }],
        idempotent: true,
        acks: ProduceAcks.ALL
      })
    },
    error => {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual((error as Error).message.includes('Producing messages failed.'), true)
      return true
    }
  )
})

test('send should repeat the operation in case of stale metadata', async t => {
  const producer = createProducer(t)
  const testTopic = await createTopic(t, true)

  mockAPI(
    producer[kConnections],
    produceV11.api.key,
    new ProtocolError('UNKNOWN_TOPIC_OR_PARTITION', null, { topic: testTopic })
  )

  await producer.send({
    messages: [{ topic: testTopic, value: Buffer.from('idempotent-message') }],
    idempotent: true,
    acks: ProduceAcks.ALL
  })
})

test('send should refresh metadata after a network error from the partition leader', async t => {
  const producer = createProducer(t, { retries: 1, retryDelay: 0 })
  const testTopic = await createTopic(t)
  const forceUpdates: boolean[] = []
  const metadataRetryPolicies: (number | undefined)[] = []
  const brokerHosts: string[] = []
  let metadataCalls = 0

  mockMethod(
    producer,
    kMetadata,
    () => true,
    null,
    undefined,
    (_original, options, callback) => {
      metadataCalls++
      forceUpdates.push(options.forceUpdate ?? false)
      metadataRetryPolicies.push(options.retries)

      const metadata = createProducerMetadata(testTopic)
      metadata.brokers.set(1, { host: 'new-leader', port: 9093, rack: null })
      metadata.topics.get(testTopic)!.partitions[0].leader = metadataCalls <= 2 ? 0 : 1
      callback(null, metadata)
      return true
    }
  )

  mockMethod(
    producer,
    kGetConnection,
    () => true,
    null,
    undefined,
    (_original, broker, callback) => {
      brokerHosts.push(broker.host)
      callback(null, {} as Connection)
      return true
    }
  )

  let produceCalls = 0
  mockProducerApis(
    producer,
    () => 1n,
    (_connection, _acks, _timeout, messages, _produceOptions, apiCallback) => {
      produceCalls++

      if (produceCalls === 1) {
        apiCallback!(new NetworkError('Connection closed'))
        return
      }

      apiCallback!(null, createProduceResponse(messages[0].topic, messages[0].partition!))
    }
  )

  await producer.send({ messages: [{ topic: testTopic, partition: 0, value: Buffer.from('message') }] })

  strictEqual(metadataCalls, 3)
  deepStrictEqual(forceUpdates, [false, false, true])
  deepStrictEqual(metadataRetryPolicies, [undefined, 0, 0])
  deepStrictEqual(brokerHosts, ['localhost', 'new-leader'])
})

test('send should recover idempotent producer after UNKNOWN_PRODUCER_ID', async t => {
  const producer = createProducer(t, { idempotent: true })
  const testTopic = await createTopic(t)
  let produceCalls = 0
  let initCalls = 0

  mockProducerNetwork(producer, testTopic)
  mockProducerApis(
    producer,
    () => {
      initCalls++
      return BigInt(initCalls)
    },
    (_connection, _acks, _timeout, messages, _produceOptions, apiCallback) => {
      produceCalls++

      if (produceCalls === 1) {
        apiCallback!(new ProtocolError('UNKNOWN_PRODUCER_ID'))
        return
      }

      apiCallback!(null, createProduceResponse(messages[0].topic, messages[0].partition!))
    }
  )

  await producer.send({
    messages: [{ topic: testTopic, value: Buffer.from('idempotent-message'), partition: 0 }]
  })

  strictEqual(produceCalls, 2)
  strictEqual(initCalls, 2)
})

test('send should recover idempotent producer after OUT_OF_ORDER_SEQUENCE_NUMBER', async t => {
  const producer = createProducer(t, { idempotent: true })
  const testTopic = await createTopic(t)
  let produceCalls = 0
  let initCalls = 0

  mockProducerNetwork(producer, testTopic)
  mockProducerApis(
    producer,
    () => {
      initCalls++
      return BigInt(initCalls)
    },
    (_connection, _acks, _timeout, messages, _produceOptions, apiCallback) => {
      produceCalls++

      if (produceCalls === 1) {
        apiCallback!(new ProtocolError('OUT_OF_ORDER_SEQUENCE_NUMBER'))
        return
      }

      apiCallback!(null, createProduceResponse(messages[0].topic, messages[0].partition!))
    }
  )

  await producer.send({
    messages: [{ topic: testTopic, value: Buffer.from('idempotent-message'), partition: 0 }]
  })

  strictEqual(produceCalls, 2)
  strictEqual(initCalls, 2)
})

test('send should serialize concurrent per-call idempotent sends to the same partition', async t => {
  const producer = createProducer(t, { orderedSends: false, autoBatching: false })
  const testTopic = await createTopic(t)
  const firstSequences: number[] = []
  const callbacks: (() => void)[] = []
  let initCalls = 0

  mockProducerNetwork(producer, testTopic)
  mockProducerApis(
    producer,
    () => {
      initCalls++
      return BigInt(initCalls)
    },
    (_connection, _acks, _timeout, messages, produceOptions, apiCallback) => {
      const { topic, partition } = messages[0]

      firstSequences.push(produceOptions!.sequences!.get(`${topic}:${partition}`)!)
      callbacks.push(() => {
        apiCallback!(null, createProduceResponse(topic, partition!, BigInt(callbacks.length)))
      })
    }
  )

  const sends = Promise.all([
    producer.send({ idempotent: true, messages: [{ topic: testTopic, value: Buffer.from('message-1'), partition: 0 }] }),
    producer.send({ idempotent: true, messages: [{ topic: testTopic, value: Buffer.from('message-2'), partition: 0 }] })
  ])

  deepStrictEqual(firstSequences, [0])
  callbacks[0]()
  deepStrictEqual(firstSequences, [0, 1])
  callbacks[1]()
  await sends
  strictEqual(initCalls, 1)
})

test('send should assign idempotent sequences in order for concurrent sends to the same partition', async t => {
  const producer = createProducer(t, { idempotent: true, orderedSends: true, autoBatching: false })
  const testTopic = await createTopic(t)
  const firstSequences: number[] = []
  let inflight = 0
  let maxInflight = 0
  let produced = 0
  let initCalls = 0

  mockProducerNetwork(producer, testTopic)
  mockProducerApis(
    producer,
    () => {
      initCalls++
      return BigInt(initCalls)
    },
    (_connection, _acks, _timeout, messages, produceOptions, apiCallback) => {
      const { topic, partition } = messages[0]

      firstSequences.push(produceOptions!.sequences!.get(`${topic}:${partition}`)!)
      maxInflight = Math.max(maxInflight, ++inflight)

      // The requests for a partition are sent one at a time, so that a repeated one cannot be overtaken
      setImmediate(() => {
        inflight--
        apiCallback!(null, createProduceResponse(topic, partition!, BigInt(produced++)))
      })
    }
  )

  await Promise.all([
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('message-1'), partition: 0 }] }),
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('message-2'), partition: 0 }] })
  ])

  deepStrictEqual(firstSequences, [0, 1])
  strictEqual(maxInflight, 1)
  strictEqual(initCalls, 1)
})

test('send should use the new idempotent producer for the calls which waited for a failed request', async t => {
  const producer = createProducer(t, { idempotent: true, orderedSends: true, autoBatching: false })
  const testTopic = await createTopic(t)
  const requests: [bigint, number, number][] = []
  let initCalls = 0

  mockProducerNetwork(producer, testTopic)
  mockProducerApis(
    producer,
    () => {
      initCalls++
      return BigInt(initCalls)
    },
    (_connection, _acks, _timeout, messages, produceOptions, apiCallback) => {
      const { topic, partition } = messages[0]
      const first = requests.length === 0

      requests.push([
        produceOptions!.producerId!,
        produceOptions!.sequences!.get(`${topic}:${partition}`)!,
        messages.length
      ])

      // The first request fails once the other calls are waiting for it
      setImmediate(() => {
        if (first) {
          apiCallback!(new ProtocolError('MESSAGE_TOO_LARGE'))
        } else {
          apiCallback!(null, createProduceResponse(topic, partition!))
        }
      })
    }
  )

  const results = await Promise.allSettled([
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('message-1'), partition: 0 }] }),
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('message-2'), partition: 0 }] }),
    producer.send({ messages: [{ topic: testTopic, value: Buffer.from('message-3'), partition: 0 }] })
  ])

  deepStrictEqual(
    results.map(result => result.status),
    ['rejected', 'fulfilled', 'fulfilled']
  )

  // The calls which waited are sent with the new producer ID, and its sequences start from zero
  deepStrictEqual(requests, [
    [1n, 0, 1],
    [2n, 0, 2]
  ])
  strictEqual(initCalls, 2)
})

test('send should invalidate idempotent producer after permanent produce failure', async t => {
  const producer = createProducer(t, { idempotent: true })
  const testTopic = await createTopic(t)
  const producerIds: bigint[] = []
  let produceCalls = 0
  let initCalls = 0

  mockProducerNetwork(producer, testTopic)
  mockProducerApis(
    producer,
    () => {
      initCalls++
      return BigInt(initCalls)
    },
    (_connection, _acks, _timeout, messages, produceOptions, apiCallback) => {
      produceCalls++
      producerIds.push(produceOptions!.producerId!)

      if (produceCalls === 2) {
        apiCallback!(new ProtocolError('MESSAGE_TOO_LARGE'))
        return
      }

      apiCallback!(null, createProduceResponse(messages[0].topic, messages[0].partition!))
    }
  )

  await producer.send({ messages: [{ topic: testTopic, value: Buffer.from('message-1'), partition: 0 }] })

  await rejects(
    async () => {
      await producer.send({ messages: [{ topic: testTopic, value: Buffer.from('message-2'), partition: 0 }] })
    },
    error => {
      strictEqual((error as MultipleErrors).findBy?.('apiId', 'MESSAGE_TOO_LARGE') !== null, true)
      return true
    }
  )

  await producer.send({ messages: [{ topic: testTopic, value: Buffer.from('message-3'), partition: 0 }] })

  deepStrictEqual(producerIds, [1n, 1n, 2n])
  strictEqual(initCalls, 2)
})

test('metrics should track the number of active producer', async t => {
  const registry = new Prometheus.Registry()

  const producer1 = await createProducer(t, { metrics: { registry, client: Prometheus } })

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeConsumers = metrics.find(m => m.name === 'kafka_producers')!

    deepStrictEqual(activeConsumers, {
      aggregator: 'sum',
      help: 'Number of active Kafka producers',
      name: 'kafka_producers',
      type: 'gauge',
      values: [
        {
          labels: {},
          value: 1
        }
      ]
    })
  }

  const producer2 = await createProducer(t, { metrics: { registry, client: Prometheus } })

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeConsumers = metrics.find(m => m.name === 'kafka_producers')!
    deepStrictEqual(activeConsumers.values[0].value, 2)
  }

  await producer2.close()

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeConsumers = metrics.find(m => m.name === 'kafka_producers')!
    deepStrictEqual(activeConsumers.values[0].value, 1)
  }

  await producer1.close()

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeConsumers = metrics.find(m => m.name === 'kafka_producers')!
    deepStrictEqual(activeConsumers.values[0].value, 0)
  }
})

test('metrics should track the number of active producer with different labels', async t => {
  const registry = new Prometheus.Registry()

  const producer1 = await createProducer(t, { metrics: { registry, client: Prometheus, labels: { a: 1, b: 2 } } })

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeConsumers = metrics.find(m => m.name === 'kafka_producers')!

    deepStrictEqual(activeConsumers, {
      aggregator: 'sum',
      help: 'Number of active Kafka producers',
      name: 'kafka_producers',
      type: 'gauge',
      values: [
        {
          labels: { a: 1, b: 2 },
          value: 1
        }
      ]
    })
  }

  const producer2 = await createProducer(t, { metrics: { registry, client: Prometheus, labels: { b: 3, c: 4 } } })

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeConsumers = metrics.find(m => m.name === 'kafka_producers')!

    deepStrictEqual(activeConsumers, {
      aggregator: 'sum',
      help: 'Number of active Kafka producers',
      name: 'kafka_producers',
      type: 'gauge',
      values: [
        {
          labels: { a: 1, b: 2 },
          value: 1
        },
        {
          labels: { b: 3, c: 4 },
          value: 1
        }
      ]
    })
  }

  await producer2.close()

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeConsumers = metrics.find(m => m.name === 'kafka_producers')!

    deepStrictEqual(activeConsumers, {
      aggregator: 'sum',
      help: 'Number of active Kafka producers',
      name: 'kafka_producers',
      type: 'gauge',
      values: [
        {
          labels: { a: 1, b: 2 },
          value: 1
        },
        {
          labels: { b: 3, c: 4 },
          value: 0
        }
      ]
    })
  }

  await producer1.close()

  {
    const metrics = await registry.getMetricsAsJSON()
    const activeConsumers = metrics.find(m => m.name === 'kafka_producers')!

    deepStrictEqual(activeConsumers, {
      aggregator: 'sum',
      help: 'Number of active Kafka producers',
      name: 'kafka_producers',
      type: 'gauge',
      values: [
        {
          labels: { a: 1, b: 2 },
          value: 0
        },
        {
          labels: { b: 3, c: 4 },
          value: 0
        }
      ]
    })
  }
})

test('metrics should track the number of produced messages', async t => {
  const registry = new Prometheus.Registry()
  const producer1 = createProducer(t, { metrics: { registry, client: Prometheus } })
  const producer2 = createProducer(t, { metrics: { registry, client: Prometheus } })
  const testTopic = await createTopic(t)

  await producer1.send({
    messages: [
      {
        topic: testTopic,
        key: Buffer.from('message-key'),
        value: Buffer.from('message-value')
      },
      {
        topic: testTopic,
        key: Buffer.from('message-key'),
        value: Buffer.from('message-value')
      },
      {
        topic: testTopic,
        key: Buffer.from('message-key'),
        value: Buffer.from('message-value')
      }
    ],
    acks: ProduceAcks.LEADER
  })

  {
    const metrics = await registry.getMetricsAsJSON()
    const producedMessages = metrics.find(m => m.name === 'kafka_produced_messages')!

    deepStrictEqual(producedMessages, {
      aggregator: 'sum',
      help: 'Number of produced Kafka messages',
      name: 'kafka_produced_messages',
      type: 'counter',
      values: [
        {
          labels: {},
          value: 3
        }
      ]
    })
  }

  await producer2.send({
    messages: [
      {
        topic: testTopic,
        key: Buffer.from('message-key'),
        value: Buffer.from('message-value')
      },
      {
        topic: testTopic,
        key: Buffer.from('message-key'),
        value: Buffer.from('message-value')
      }
    ],
    acks: ProduceAcks.LEADER
  })

  {
    const metrics = await registry.getMetricsAsJSON()
    const producedMessages = metrics.find(m => m.name === 'kafka_produced_messages')!

    deepStrictEqual(producedMessages.values[0].value, 5)
  }
})

test('should support sync beforeSerialization hooks', async t => {
  const originalEmitWarning = process.emitWarning
  process.emitWarning = ((..._args: Parameters<typeof process.emitWarning>) => {}) as typeof process.emitWarning

  try {
    const topic = await createTopic(t, true)

    // Consume messages with autocommit
    const producer = await createProducer(t, {
      serializers: stringSerializers,
      beforeSerialization (_, type, message, callback) {
        if (type === 'key') {
          message.key = message.key!.toUpperCase()
          message.value = message.value!.toUpperCase()
        }

        callback(null)
      }
    })

    await producer.send({
      messages: [
        {
          topic,
          key: 'key-0',
          value: 'value-0',
          headers: {
            header1: 'value1'
          }
        }
      ]
    })

    const consumer = await createConsumer(t, { groupId: createTestGroupId(), deserializers: stringDeserializers })
    const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, maxFetches: 1 })

    const messages = []
    for await (const message of stream) {
      messages.push(message)
    }

    strictEqual(messages.length, 1)
    deepStrictEqual(messages[0].key, 'KEY-0')
    deepStrictEqual(messages[0].value, 'VALUE-0')
  } finally {
    process.emitWarning = originalEmitWarning
  }
})

test('should shortcircuit beforeSerialization hooks when there are no messages', async t => {
  const originalEmitWarning = process.emitWarning
  process.emitWarning = ((..._args: Parameters<typeof process.emitWarning>) => {}) as typeof process.emitWarning

  try {
    let hookCalls = 0

    const producer = await createProducer(t, {
      serializers: stringSerializers,
      beforeSerialization () {
        hookCalls++
      }
    })

    const result = await producer.send({
      messages: []
    })

    deepStrictEqual(result, {})
    strictEqual(hookCalls, 0)
  } finally {
    process.emitWarning = originalEmitWarning
  }
})

test('should handle sync beforeSerialization errors', async t => {
  const originalEmitWarning = process.emitWarning
  process.emitWarning = ((..._args: Parameters<typeof process.emitWarning>) => {}) as typeof process.emitWarning

  try {
    const topic = await createTopic(t, true)

    // Consume messages with autocommit
    const producer = await createProducer(t, {
      serializers: stringSerializers,
      beforeSerialization (_u1, _u2, _u3, callback) {
        callback(new MultipleErrors(mockedErrorMessage, []))
      }
    })

    try {
      await producer.send({
        messages: [
          {
            topic,
            key: 'key-0',
            value: 'value-0'
          }
        ]
      })

      throw new Error('Expected error not thrown')
    } catch (error) {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual(error.message.includes(mockedErrorMessage), true)
    }
  } finally {
    process.emitWarning = originalEmitWarning
  }
})

test('should support async beforeSerialization hooks', async t => {
  const originalEmitWarning = process.emitWarning
  process.emitWarning = ((..._args: Parameters<typeof process.emitWarning>) => {}) as typeof process.emitWarning

  try {
    const topic = await createTopic(t, true)

    // Consume messages with autocommit
    const producer = await createProducer(t, {
      serializers: stringSerializers,
      async beforeSerialization (_, type, message) {
        if (type === 'key') {
          message.key = message.key!.toUpperCase()
          message.value = message.value!.toUpperCase()
        }
      }
    })

    await producer.send({
      messages: [
        {
          topic,
          key: 'key-0',
          value: 'value-0',
          headers: new Map<string, string>([['header1', 'value1']])
        }
      ]
    })

    const consumer = await createConsumer(t, { groupId: createTestGroupId(), deserializers: stringDeserializers })
    const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, maxFetches: 1 })

    const messages = []
    for await (const message of stream) {
      messages.push(message)
    }

    strictEqual(messages.length, 1)
    deepStrictEqual(messages[0].key, 'KEY-0')
    deepStrictEqual(messages[0].value, 'VALUE-0')
  } finally {
    process.emitWarning = originalEmitWarning
  }
})

test('should handle async beforeSerialization hooks errors', async t => {
  const originalEmitWarning = process.emitWarning
  process.emitWarning = ((..._args: Parameters<typeof process.emitWarning>) => {}) as typeof process.emitWarning

  try {
    const topic = await createTopic(t, true)

    // Consume messages with autocommit
    const producer = await createProducer(t, {
      serializers: stringSerializers,
      async beforeSerialization () {
        throw new MultipleErrors(mockedErrorMessage, [])
      }
    })

    try {
      await producer.send({
        messages: [
          {
            topic,
            key: 'key-0',
            value: 'value-0'
          }
        ]
      })

      throw new Error('Expected error not thrown')
    } catch (error) {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual(error.message.includes(mockedErrorMessage), true)
    }
  } finally {
    process.emitWarning = originalEmitWarning
  }
})

test('asStream should validate options', t => {
  const producer = createProducer(t, { strict: true })

  try {
    producer.asStream({
      // @ts-expect-error - invalid option
      batchSize: 'FOO'
    })

    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual((error as Error).message.includes('/options/batchSize'), true)
  }
})

test('getSendTopicPartitions should return the topic partitions for messages', async t => {
  const producer = createProducer(t)
  const testTopic1 = await createTopic(t)
  const testTopic2 = await createTopic(t)

  const topicPartitions = producer.getSendTopicPartitions({
    messages: [
      { topic: testTopic1, value: Buffer.from('message1'), partition: 1 },
      { topic: testTopic1, value: Buffer.from('message2') },
      { topic: testTopic1, value: Buffer.from('message3'), partition: 1 },
      { topic: testTopic2, value: Buffer.from('message1'), partition: 2 }
    ]
  })

  deepStrictEqual(
    topicPartitions,
    new Map([
      [testTopic1, new Set([1, 0])],
      [testTopic2, new Set([2])]
    ])
  )
})

test('getSendTopicPartitions should support custom partitioner', async t => {
  const producer = createProducer<string, Buffer, string, string>(t)
  const testTopic = await createTopic(t)

  const topicPartitions = producer.getSendTopicPartitions({
    messages: [
      { topic: testTopic, value: Buffer.from('message1') },
      { topic: testTopic, value: Buffer.from('message2') }
    ],
    partitioner: () => 2
  })

  deepStrictEqual(topicPartitions, new Map([[testTopic, new Set([2])]]))
})

test('getSendTopicPartitions should handle serializer errors', async t => {
  const producer = createProducer<string, string, string, string>(t, {
    serializers: {
      ...stringSerializers,
      key () {
        throw new Error('boom')
      }
    }
  })

  try {
    producer.getSendTopicPartitions({
      messages: [{ topic: 'test-topic', key: 'key', value: 'value' }]
    })

    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual((error as Error).message, 'Failed to serialize a message.')
  }
})

test('getSendBrokers should return the correct brokers for messages (no partitioner)', async t => {
  const producer = createProducer(t)
  const testTopic1 = await createTopic(t, true, 3)
  const testTopic2 = await createTopic(t, true, 3)

  const messages = [
    { topic: testTopic1, value: Buffer.from('message1'), partition: 1 },
    { topic: testTopic1, value: Buffer.from('message2') },
    { topic: testTopic1, value: Buffer.from('message3'), partition: 2 },
    { topic: testTopic2, value: Buffer.from('message1'), partition: 1 },
    { topic: testTopic2, value: Buffer.from('message2') },
    { topic: testTopic2, value: Buffer.from('message3'), partition: 2 }
  ]

  const brokers = await producer.getSendBrokers({ messages })

  deepStrictEqual(Object.keys(brokers), [
    `${testTopic1}:1`,
    `${testTopic1}:0`,
    `${testTopic1}:2`,
    `${testTopic2}:1`,
    `${testTopic2}:0`,
    `${testTopic2}:2`
  ])

  deepStrictEqual(Object.keys(brokers[`${testTopic1}:1`]), ['host', 'port', 'rack'])
})

test('getSendBrokers should return the correct brokers for messages (with partitioner)', async t => {
  const producer = createProducer<string, Buffer, string, string>(t)
  const testTopic1 = await createTopic(t, true, 3)
  const testTopic2 = await createTopic(t, true, 3)

  const messages = [
    { topic: testTopic1, value: Buffer.from('message1'), headers: { header1: 'value1' } },
    {
      topic: testTopic1,
      value: Buffer.from('message2'),
      headers: new Map<string, string>([['header1', 'value1']])
    },
    { topic: testTopic1, value: Buffer.from('message3') },
    { topic: testTopic2, value: Buffer.from('message1') },
    { topic: testTopic2, value: Buffer.from('message2') },
    { topic: testTopic2, value: Buffer.from('message3') }
  ]

  await new Promise<void>(resolve => {
    producer.getSendBrokers({ messages, partitioner: () => 0 }, (_, brokers) => {
      deepStrictEqual(Object.keys(brokers!), [`${testTopic1}:0`, `${testTopic2}:0`])

      resolve()
    })
  })
})

test('getSendBrokers should wrap out-of-range partitions like send does', async t => {
  const producer = createProducer(t)
  const testTopic = await createTopic(t, true, 3)

  // send() reduces the partition modulo the partition count; getSendBrokers used a bitwise AND,
  // which threw on `partition: 3` (partitions[3] does not exist) and mapped 4 to 0 instead of 1.
  const messages = [
    { topic: testTopic, value: Buffer.from('message1'), partition: 3 },
    { topic: testTopic, value: Buffer.from('message2'), partition: 4 },
    { topic: testTopic, value: Buffer.from('message3'), partition: 2 }
  ]

  const brokers = await producer.getSendBrokers({ messages })

  deepStrictEqual(Object.keys(brokers), [`${testTopic}:0`, `${testTopic}:1`, `${testTopic}:2`])
  deepStrictEqual(Object.keys(brokers[`${testTopic}:0`]), ['host', 'port', 'rack'])
})

test('getSendBrokers should handle serializer errors', async t => {
  const producer = createProducer<string, string, string, string>(t, {
    serializers: {
      ...stringSerializers,
      key () {
        throw new Error('boom')
      }
    }
  })

  await new Promise<void>(resolve => {
    producer.getSendBrokers(
      {
        messages: [{ topic: 'test-topic', key: 'key', value: 'value' }]
      },
      error => {
        strictEqual(error instanceof UserError, true)
        strictEqual((error as Error).message, 'Failed to serialize a message.')
        resolve()
      }
    )
  })
})

test('getSendBrokers should handle errors from Base.metadata', async t => {
  const producer = createProducer(t)
  const testTopic = await createTopic(t)

  mockMetadata(producer)

  await rejects(
    async () => {
      await producer.getSendBrokers({
        messages: [{ topic: testTopic, value: Buffer.from('message-value') }]
      })
    },
    error => {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual((error as Error).message.includes(mockedErrorMessage), true)
      return true
    }
  )
})

test('getSendConnections should return the correct connections for messages', async t => {
  const producer = createProducer(t)
  const testTopic = await createTopic(t, true, 3)

  const connections = await producer.getSendConnections({
    messages: [
      { topic: testTopic, value: Buffer.from('message1'), partition: 0 },
      { topic: testTopic, value: Buffer.from('message2'), partition: 1 }
    ]
  })

  deepStrictEqual(Object.keys(connections), [`${testTopic}:0`, `${testTopic}:1`])
  strictEqual(connections[`${testTopic}:0`] instanceof Connection, true)
  strictEqual(connections[`${testTopic}:1`] instanceof Connection, true)
})

test('getSendConnections should handle errors from Base.metadata', async t => {
  const producer = createProducer(t)
  const testTopic = await createTopic(t)

  mockMetadata(producer)

  await rejects(
    async () => {
      await producer.getSendConnections({
        messages: [{ topic: testTopic, value: Buffer.from('message-value') }]
      })
    },
    error => {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual((error as Error).message.includes(mockedErrorMessage), true)
      return true
    }
  )
})

test('getSendConnections should handle errors from ConnectionPool.get', async t => {
  const producer = createProducer(t)
  const testTopic = await createTopic(t, true, 2)

  await producer.getSendBrokers({
    messages: [{ topic: testTopic, value: Buffer.from('message-value'), partition: 0 }]
  })

  mockConnectionPoolGet(producer[kConnections])

  await rejects(
    async () => {
      await producer.getSendConnections({
        messages: [{ topic: testTopic, value: Buffer.from('message-value'), partition: 0 }]
      })
    },
    error => {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual((error as Error).message.includes('Preparing producer connections failed.'), true)
      return true
    }
  )
})

test('send should only resend the partitions which failed', async t => {
  const producer = createProducer(t, { idempotent: false, retryDelay: 0 })
  const testTopic = await createTopic(t)
  const requests: string[] = []

  mockLeaders(producer, testTopic, () => [0, 0])
  mockProducerApis(
    producer,
    () => 1n,
    (connection, _acks, _timeout, messages, _produceOptions, apiCallback) => {
      requests.push(describeRequest(connection, messages))

      // NOT_ENOUGH_REPLICAS, which is retried on the same broker
      respond(
        apiCallback!,
        testTopic,
        requests.length === 1
          ? [
              { index: 0, offset: 10n },
              { index: 1, errorCode: 19 }
            ]
          : [{ index: 1, offset: 20n }]
      )
    }
  )

  const result = await producer.send({
    messages: [0, 0, 1, 1].map(partition => ({ topic: testTopic, partition, value: Buffer.from('message') }))
  })

  deepStrictEqual(requests, ['broker-0:0,1', 'broker-0:1'])
  deepStrictEqual(sortOffsets(result.offsets), [
    { topic: testTopic, partition: 0, offset: 10n },
    { topic: testTopic, partition: 1, offset: 20n }
  ])
})

for (const orderedSends of [false, true]) {
  test(`send should produce the partitions whose leader moved to their new leaders (orderedSends: ${orderedSends})`, async t => {
    const producer = createProducer(t, { idempotent: false, retryDelay: 0, orderedSends })
    const testTopic = await createTopic(t)
    let leaders = [0, 0, 0]
    const requests: string[] = []

    mockLeaders(producer, testTopic, () => leaders)
    mockProducerApis(
      producer,
      () => 1n,
      (connection, _acks, _timeout, messages, _produceOptions, apiCallback) => {
        requests.push(describeRequest(connection, messages))

        // Partitions 0 and 1 move to different brokers before the first request lands, partition 2 stays
        leaders = [1, 2, 0]
        respondAsLeader(apiCallback!, testTopic, connection, messages, leaders)
      }
    )

    const result = await producer.send({
      messages: [0, 1, 2].map(partition => ({ topic: testTopic, partition, value: Buffer.from('message') }))
    })

    deepStrictEqual(requests[0], 'broker-0:0,1,2')
    deepStrictEqual(requests.slice(1).sort(), ['broker-1:0', 'broker-2:1'])
    deepStrictEqual(result.offsets, [
      { topic: testTopic, partition: 0, offset: 10n },
      { topic: testTopic, partition: 1, offset: 20n },
      { topic: testTopic, partition: 2, offset: 30n }
    ])
  })
}

test('send should only fail the merged calls whose partitions were not appended', async t => {
  const producer = createProducer(t, { idempotent: false, retries: 0 })
  const testTopic = await createTopic(t)
  const requests: string[] = []

  mockLeaders(producer, testTopic, () => [0, 0, 0])
  mockProducerApis(
    producer,
    () => 1n,
    (connection, _acks, _timeout, messages, _produceOptions, apiCallback) => {
      requests.push(describeRequest(connection, messages))

      // Partition 1 never gets enough replicas
      respond(apiCallback!, testTopic, [
        { index: 0, offset: 10n },
        { index: 1, errorCode: 19 },
        { index: 2, offset: 30n }
      ])
    }
  )

  // Ten calls made in the same tick, one message each, on partitions 0, 1, 2, 0, 1, 2 and so on
  const sends = Array.from({ length: 10 }, (_, i) => {
    return producer.send({ messages: [{ topic: testTopic, partition: i % 3, value: Buffer.from(`message-${i}`) }] })
  })

  // A call with messages on a partition which is appended and on the one which is not
  sends.push(
    producer.send({
      messages: [2, 1].map(partition => ({ topic: testTopic, partition, value: Buffer.from('message') }))
    })
  )

  const results = await Promise.allSettled(sends)

  strictEqual(requests.length, 1)

  // Each call which succeeds gets the offset of its own message
  deepStrictEqual(
    results.map(result => (result.status === 'fulfilled' ? result.value.offsets : result.status)),
    [
      [{ topic: testTopic, partition: 0, offset: 10n }],
      'rejected',
      [{ topic: testTopic, partition: 2, offset: 30n }],
      [{ topic: testTopic, partition: 0, offset: 11n }],
      'rejected',
      [{ topic: testTopic, partition: 2, offset: 31n }],
      [{ topic: testTopic, partition: 0, offset: 12n }],
      'rejected',
      [{ topic: testTopic, partition: 2, offset: 32n }],
      [{ topic: testTopic, partition: 0, offset: 13n }],
      'rejected'
    ]
  )

  // The calls which fail all get the error of the request, which tells what was appended
  const errors = results.filter(result => result.status === 'rejected').map(result => result.reason)

  strictEqual(new Set(errors).size, 1)
  ok(findErrorBy(errors[0] as Error, 'apiId', 'NOT_ENOUGH_REPLICAS'))
  deepStrictEqual((errors[0] as GenericError).produced, {
    offsets: [
      { topic: testTopic, partition: 0, offset: 10n },
      { topic: testTopic, partition: 2, offset: 30n }
    ]
  })
})

test('send should report the partitions appended before it failed', async t => {
  const producer = createProducer(t, { idempotent: false, retries: 2, retryDelay: 0 })
  const testTopic = await createTopic(t)
  const requests: string[] = []

  mockLeaders(producer, testTopic, () => [0, 0])
  mockProducerApis(
    producer,
    () => 1n,
    (connection, _acks, _timeout, messages, _produceOptions, apiCallback) => {
      requests.push(describeRequest(connection, messages))

      // Partition 1 never gets enough replicas
      respond(
        apiCallback!,
        testTopic,
        requests.length === 1
          ? [
              { index: 0, offset: 10n },
              { index: 1, errorCode: 19 }
            ]
          : [{ index: 1, errorCode: 19 }]
      )
    }
  )

  await rejects(
    () =>
      producer.send({
        messages: [0, 1].map(partition => ({ topic: testTopic, partition, value: Buffer.from('message') }))
      }),
    error => {
      ok(findErrorBy(error as Error, 'apiId', 'NOT_ENOUGH_REPLICAS'))
      deepStrictEqual((error as GenericError).produced, { offsets: [{ topic: testTopic, partition: 0, offset: 10n }] })
      return true
    }
  )

  deepStrictEqual(requests, ['broker-0:0,1', 'broker-0:1', 'broker-0:1'])
})

test('send should report the appended partitions when the metadata cannot be refreshed to produce the others', async t => {
  const producer = createProducer(t, { idempotent: false, retryDelay: 0 })
  const testTopic = await createTopic(t)
  let leaders: number[] | Error = [0, 0]

  mockLeaders(producer, testTopic, () => leaders)
  mockProducerApis(
    producer,
    () => 1n,
    (connection, _acks, _timeout, messages, _produceOptions, apiCallback) => {
      // Partition 1 moves to broker 1, and the metadata is not available anymore
      leaders = new Error('Metadata not available.')
      respondAsLeader(apiCallback!, testTopic, connection, messages, [0, 1])
    }
  )

  await rejects(
    () =>
      producer.send({
        messages: [0, 1].map(partition => ({ topic: testTopic, partition, value: Buffer.from('message') }))
      }),
    error => {
      strictEqual((error as Error).message, 'Metadata not available.')
      deepStrictEqual((error as GenericError).produced, { offsets: [{ topic: testTopic, partition: 0, offset: 10n }] })
      return true
    }
  )
})

test('send should not resend the appended partitions after recovering the idempotent producer', async t => {
  const producer = createProducer(t, { idempotent: true, retries: 3, retryDelay: 0 })
  const testTopic = await createTopic(t)
  const sent: Array<{ producerId: bigint; partitions: number[] }> = []
  let initCalls = 0

  mockLeaders(producer, testTopic, () => [0, 0])
  mockProducerApis(
    producer,
    () => BigInt(++initCalls),
    (_connection, _acks, _timeout, messages, produceOptions, apiCallback) => {
      sent.push({ producerId: produceOptions!.producerId!, partitions: [...new Set(messages.map(m => m.partition!))] })

      // OUT_OF_ORDER_SEQUENCE_NUMBER, which makes the producer get a new producer ID
      respond(
        apiCallback!,
        testTopic,
        sent.length === 1
          ? [
              { index: 0, offset: 10n },
              { index: 1, errorCode: 45 }
            ]
          : [{ index: 1, offset: 20n }]
      )
    }
  )

  const result = await producer.send({
    messages: [0, 1].map(partition => ({ topic: testTopic, partition, value: Buffer.from('message') }))
  })

  deepStrictEqual(sent, [
    { producerId: 1n, partitions: [0, 1] },
    { producerId: 2n, partitions: [1] }
  ])
  deepStrictEqual(sortOffsets(result.offsets), [
    { topic: testTopic, partition: 0, offset: 10n },
    { topic: testTopic, partition: 1, offset: 20n }
  ])
})

// Fails the first Produce request as a broker does when the leader moved, naming currentLeader for its partition
function failFirstProduceWithLeader (
  producer: Producer<any, any, any, any>,
  currentLeader: { leaderId: number; leaderEpoch: number } | undefined,
  nodeEndpoints: { nodeId: number; host: string; port: number; rack: string | null }[] = []
): void {
  let failed = false

  mockMethod(producer, kGetApi, () => true, null, undefined, (original, name: string, callback: Callback<any>) => {
    if (name !== 'Produce' || failed) {
      original(name, callback)
      return true
    }

    original(name, (error: Error | null, api: any) => {
      const produce = (...args: any[]) => {
        if (failed) {
          api(...args)
          return
        }

        failed = true
        const [{ topic, partition }] = args[3] as MessageRecord[]
        const response: ProduceResponse = {
          throttleTimeMs: 0,
          nodeEndpoints,
          responses: [
            {
              name: topic,
              partitionResponses: [
                {
                  index: partition!,
                  errorCode: 6,
                  baseOffset: -1n,
                  logAppendTimeMs: -1n,
                  logStartOffset: -1n,
                  recordErrors: [],
                  errorMessage: null,
                  currentLeader
                }
              ]
            }
          ]
        }

        args.at(-1)(new ResponseError(0, api.version, { '/responses/0/partition_responses/0': [6, null] }, response))
      }

      produce.version = api?.version
      callback(error, produce)
    })

    return true
  })
}

test('send should produce again to the leader named by the broker without a Metadata request (KIP-951)', async t => {
  const topic = await createTopic(t, true)
  const producer = createProducer(t)
  const message = { topic, key: Buffer.from('key'), value: Buffer.from('value'), partition: 0 }

  await producer.send({ messages: [message] })

  // The leader is moved to a new node id, whose endpoint is the address of the real leader
  const { leader, leaderEpoch } = producer.currentMetadata!.topics.get(topic)!.partitions[0]
  const { host, port } = producer.currentMetadata!.brokers.get(leader)!
  const clearMetadata = t.mock.method(producer, 'clearMetadata')
  let refreshes = 0

  producer.on('client:metadata', () => {
    refreshes++
  })

  failFirstProduceWithLeader(producer, { leaderId: 1000, leaderEpoch: leaderEpoch + 1 }, [
    { nodeId: 1000, host, port, rack: null }
  ])

  const result = await producer.send({ messages: [message] })

  deepStrictEqual(result.offsets, [{ topic, partition: 0, offset: 1n }])
  strictEqual(clearMetadata.mock.callCount(), 0)
  strictEqual(refreshes, 0)
  strictEqual(producer.currentMetadata!.topics.get(topic)!.partitions[0].leader, 1000)
  strictEqual(producer.currentMetadata!.topics.get(topic)!.partitions[0].leaderEpoch, leaderEpoch + 1)
})

for (const [description, getCurrentLeader] of [
  ['names no leader', () => undefined],
  ['names itself', (leader: number, leaderEpoch: number) => ({ leaderId: leader, leaderEpoch: leaderEpoch + 1 })]
] as const) {
  test(`send should refresh the metadata when the broker ${description}`, async t => {
    const topic = await createTopic(t, true)
    const producer = createProducer(t)
    const message = { topic, key: Buffer.from('key'), value: Buffer.from('value'), partition: 0 }

    await producer.send({ messages: [message] })

    const { leader, leaderEpoch } = producer.currentMetadata!.topics.get(topic)!.partitions[0]
    const clearMetadata = t.mock.method(producer, 'clearMetadata')
    let refreshes = 0

    producer.on('client:metadata', () => {
      refreshes++
    })

    failFirstProduceWithLeader(producer, getCurrentLeader(leader, leaderEpoch))

    const result = await producer.send({ messages: [message] })

    deepStrictEqual(result.offsets, [{ topic, partition: 0, offset: 1n }])
    strictEqual(clearMetadata.mock.callCount(), 1)
    strictEqual(refreshes, 1)
  })
}
