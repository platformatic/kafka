import { deepStrictEqual, ok, rejects, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { test, type TestContext } from 'node:test'
import {
  type FindCoordinatorRequest,
  type FindCoordinatorResponse
} from '../../../src/apis/metadata/find-coordinator-v6.ts'
import { kConnections, kFeatures, kGetApi, kOptions } from '../../../src/clients/base/base.ts'
import { Transaction } from '../../../src/clients/producer/transaction.ts'
import { addOffsetsToTxnV4, addPartitionsToTxnV5, endTxnV4, txnOffsetCommitV4 } from '../../../src/apis/index.ts'
import {
  type API,
  type ApiVersionContext,
  type Callback,
  type ClientDiagnosticEvent,
  type Connection,
  EndTxnId,
  type Message,
  type MessageConsumerMetadata,
  MessagesStreamModes,
  MultipleErrors,
  ProduceAcks,
  type Producer,
  producerTransactionsChannel,
  ProtocolError,
  UnsupportedApiError,
  UserError
} from '../../../src/index.ts'
import { kInstance } from '../../../src/symbols.ts'
import {
  createConsumer,
  createProducer,
  createTopic,
  createTracingChannelVerifier,
  mockAPI,
  mockConnectionPoolGet,
  mockConnectionPoolGetFirstAvailable,
  mockedErrorMessage,
  mockedOperationId,
  mockMetadata,
  mockMethod,
  mockUnavailableAPI,
  waitFor
} from '../../helpers.ts'

// EndTxn below v5 keeps the producer on the first version of the transaction protocol, which adds the partitions itself
const transactionsV1ApiVersions = { [EndTxnId]: (context: ApiVersionContext) => Math.min(context.candidateVersion, 4) }

function mockTransactionCoordinator (producer: any, coordinatorId: number, endError?: Error): void {
  // The mocked coordinator does not support the second version of the transaction protocol
  producer[kFeatures] = new Map()

  mockConnectionPoolGetFirstAvailable(producer[kConnections], 1, null, {} as any)
  mockConnectionPoolGet(
    producer[kConnections],
    () => true,
    null,
    undefined,
    (_original, _broker, callback) => {
      callback(null, {})
      return true
    }
  )

  mockMetadata(
    producer,
    () => true,
    null,
    undefined,
    (_original, _options, callback) => {
      callback(null, {
        id: 'test-cluster',
        brokers: new Map([[coordinatorId, { host: 'localhost', port: 9092 }]]),
        topics: new Map(),
        lastUpdate: Date.now(),
        controllerId: coordinatorId
      })
      return true
    }
  )

  mockMethod(
    producer,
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
                key: keys[0],
                nodeId: coordinatorId,
                host: 'localhost',
                port: 9092,
                errorCode: 0,
                errorMessage: null
              }
            ]
          })
        }
        Object.assign(findCoordinator, { version: 6 })
        callback(null, findCoordinator as unknown as API<FindCoordinatorRequest, FindCoordinatorResponse>)
        return true
      }

      if (name === 'InitProducerId') {
        callback(null, ((...args: any[]) =>
          args.at(-1)(null, { throttleTimeMs: 0, errorCode: 0, producerId: 1n, producerEpoch: 0 })) as any)
        return true
      }

      if (endError) {
        callback(null, ((...args: any[]) => args.at(-1)(endError)) as any)
      } else {
        callback(new Error(`Unexpected API ${name}`))
      }

      return true
    }
  )
}

test('beginTransaction should initialize a transaction', async t => {
  // Create a producer with idempotent=true
  const transactionalId = randomUUID()
  const producer = createProducer(t, {
    idempotent: true,
    strict: true,
    transactionalId
  })

  const verifyTracingChannel = createTracingChannelVerifier(
    producerTransactionsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: producer,
          operation: 'begin',
          operationId: mockedOperationId
        })
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'begin'
  )

  // Initialize and check if properly configured for idempotency
  const transaction = await producer.beginTransaction()

  // Verify producer info structure
  strictEqual(typeof producer.producerId, 'bigint')
  strictEqual(typeof producer.producerEpoch, 'number')
  strictEqual(transaction.id, transactionalId)
  strictEqual(typeof producer.coordinatorId, 'number')
  ok(producer.producerId! >= 0n, 'Producer ID should be a positive bigint')
  ok(producer.producerEpoch! >= 0, 'Producer epoch should be a non-negative number')

  verifyTracingChannel()

  await rejects(
    async () => {
      await producer.beginTransaction()
    },
    error => {
      strictEqual(error instanceof UserError, true)
      strictEqual((error as Error).message, 'There is already an active transaction.')
      return true
    }
  )
})

test('transaction commit should invalidate cached coordinator on coordinator protocol errors', async t => {
  const transactionalId = randomUUID()
  const producer = createProducer(t, {
    idempotent: true,
    strict: true,
    transactionalId
  })
  producer[kOptions].retries = 0
  mockTransactionCoordinator(producer, 1, new ProtocolError('NOT_COORDINATOR'))

  const transaction = await producer.beginTransaction()
  const coordinatorId = producer.coordinatorId

  strictEqual(typeof coordinatorId, 'number')

  await rejects(
    async () => {
      await transaction.commit()
    },
    error => {
      strictEqual((error as Error).message, 'This is not the correct coordinator.')
      return true
    }
  )

  strictEqual(producer.coordinatorId, undefined)
})

test('transaction commit should not crash when the error is not a library error', async t => {
  const transactionalId = randomUUID()
  const producer = createProducer(t, {
    idempotent: true,
    strict: true,
    transactionalId
  })
  producer[kOptions].retries = 0
  // A plain Error has no findBy, so classifying it must degrade instead of throwing a TypeError.
  const plainError = new Error('Connection pool is closed.')
  mockTransactionCoordinator(producer, 1, plainError)

  const transaction = await producer.beginTransaction()
  const coordinatorId = producer.coordinatorId

  strictEqual(typeof coordinatorId, 'number')

  await rejects(
    async () => {
      await transaction.commit()
    },
    error => {
      strictEqual(error, plainError)
      return true
    }
  )

  // Nothing could be classified, so the cached coordinator is left alone.
  strictEqual(producer.coordinatorId, coordinatorId)
})

test('beginTransaction should validate options in strict mode', async t => {
  const producer = createProducer(t, { strict: true })

  // Test with invalid producerId type
  await rejects(
    async () => {
      await producer.beginTransaction({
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
})

test('beginTransaction should fail when the producer is not idempotent', async t => {
  const producer = createProducer(t, {
    strict: true
  })

  await rejects(
    async () => {
      await producer.beginTransaction()
    },
    error => {
      strictEqual(error instanceof UserError, true)
      strictEqual((error as Error).message, 'Cannot begin a transaction on a non-idempotent producer.')
      return true
    }
  )
})

test('beginTransaction should handle unavailable API errors', async t => {
  const producer = createProducer(t, {
    idempotent: true,
    strict: true
  })

  mockUnavailableAPI(producer, 'FindCoordinator')

  await rejects(
    async () => {
      await producer.beginTransaction()
    },
    error => {
      strictEqual(error instanceof UnsupportedApiError, true)
      strictEqual((error as Error).message.includes('Unsupported API FindCoordinator.'), true)
      return true
    }
  )
})

test('beginTransaction should handle errors from findCoordinator', async t => {
  const producer = createProducer(t, {
    idempotent: true,
    strict: true
  })

  mockConnectionPoolGetFirstAvailable(producer[kConnections])

  await rejects(
    async () => {
      await producer.beginTransaction()
    },
    error => {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual((error as Error).message.includes(mockedErrorMessage), true)
      return true
    }
  )
})

test('beginTransaction should handle errors from initIdempotentProducer', async t => {
  const producer = createProducer(t, {
    idempotent: true,
    strict: true
  })

  mockConnectionPoolGetFirstAvailable(producer[kConnections], 3)

  await rejects(
    async () => {
      await producer.beginTransaction()
    },
    error => {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual((error as Error).message.includes(mockedErrorMessage), true)
      return true
    }
  )
})

test('commit should commit a transaction', async t => {
  // Create a producer with idempotent=true
  const transactionalId = randomUUID()
  const producer = createProducer(t, {
    idempotent: true,
    strict: true,
    transactionalId,
    retries: 0
  })
  const testTopic = await createTopic(t, true)

  const verifyTracingChannel = createTracingChannelVerifier(
    producerTransactionsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: producer,
          operation: 'commit',
          operationId: mockedOperationId,
          transaction: context.transaction
        })
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'commit'
  )

  // Create a complete transaction
  const transaction = await producer.beginTransaction()
  await transaction.send({
    messages: [
      {
        topic: testTopic,
        key: Buffer.from('message-key'),
        value: Buffer.from('message-value'),
        partition: 0
      }
    ]
  })

  await transaction.send({
    messages: [
      {
        topic: testTopic,
        key: Buffer.from('message-key'),
        value: Buffer.from('message-value'),
        partition: 0
      }
    ]
  })

  await transaction.commit()

  ok(!producer.transaction)
  ok(transaction.completed)
  verifyTracingChannel()
})

test('commit should fail if committed twice', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID()
  })
  const testTopic = await createTopic(t, true)

  const transaction = await producer.beginTransaction()
  await transaction.send({
    messages: [
      {
        topic: testTopic,
        key: Buffer.from('message-key'),
        value: Buffer.from('message-value'),
        partition: 0
      }
    ]
  })
  await transaction.commit()

  await rejects(
    async () => {
      await transaction.commit()
    },
    error => {
      strictEqual(error instanceof UserError, true)
      strictEqual((error as Error).message, 'Cannot commit an already completed transaction.')
      return true
    }
  )
})

test('commit should reject requests from another transaction', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID()
  })

  await producer.beginTransaction()
  const t2 = new Transaction(producer) // We can't use beginTransaction again as it would throw

  await rejects(
    async () => {
      await t2.commit()
    },
    error => {
      strictEqual(error instanceof UserError, true)
      strictEqual((error as Error).message, 'The producer is in use by another transaction.')
      return true
    }
  )
})

test('commit should handle errors from ConnectionPool.get', async t => {
  const producer = createProducer(t, {
    idempotent: true,
    strict: true
  })
  const testTopic = await createTopic(t, true)

  // Create a complete transaction
  const transaction = await producer.beginTransaction()
  await transaction.send({
    messages: [
      {
        topic: testTopic,
        key: Buffer.from('message-key'),
        value: Buffer.from('message-value'),
        partition: 0
      }
    ]
  })

  mockConnectionPoolGet(producer[kConnections])

  await rejects(
    async () => {
      await transaction.commit()
    },
    error => {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual((error as Error).message.includes(mockedErrorMessage), true)
      return true
    }
  )
})

test('commit should handle unavailable API errors', async t => {
  const producer = createProducer(t, {
    idempotent: true,
    strict: true
  })
  const testTopic = await createTopic(t, true)

  // Create a complete transaction
  const transaction = await producer.beginTransaction()
  await transaction.send({
    messages: [
      {
        topic: testTopic,
        key: Buffer.from('message-key'),
        value: Buffer.from('message-value'),
        partition: 0
      }
    ]
  })

  mockUnavailableAPI(producer, 'EndTxn')

  await rejects(
    async () => {
      await transaction.commit()
    },
    error => {
      strictEqual(error instanceof UnsupportedApiError, true)
      strictEqual((error as Error).message.includes('Unsupported API EndTxn.'), true)
      return true
    }
  )
})

test('commit should handle errors from the API', async t => {
  const producer = createProducer(t, {
    idempotent: true,
    strict: true
  })
  const testTopic = await createTopic(t, true)

  // Create a complete transaction
  const transaction = await producer.beginTransaction()
  await transaction.send({
    messages: [
      {
        topic: testTopic,
        key: Buffer.from('message-key'),
        value: Buffer.from('message-value'),
        partition: 0
      }
    ]
  })

  mockAPI(producer[kConnections], endTxnV4.api.key)

  await rejects(
    async () => {
      await transaction.commit()
    },
    error => {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual((error as Error).message.includes(mockedErrorMessage), true)
      return true
    }
  )

  ok(producer.transaction)
})

test('commit should handle fencing errors from the API', async t => {
  const producer = createProducer(t, {
    idempotent: true,
    strict: true
  })
  const testTopic = await createTopic(t, true)

  // Create a complete transaction
  const transaction = await producer.beginTransaction()
  await transaction.send({
    messages: [
      {
        topic: testTopic,
        key: Buffer.from('message-key'),
        value: Buffer.from('message-value'),
        partition: 0
      }
    ]
  })

  mockAPI(producer[kConnections], endTxnV4.api.key, new ProtocolError('INVALID_PRODUCER_EPOCH'))

  await rejects(
    async () => {
      await transaction.commit()
    },
    error => {
      strictEqual(error instanceof ProtocolError, true)
      return true
    }
  )

  ok(!producer.transaction)
})

test('abort should abort a transaction', async t => {
  // Create a producer with idempotent=true
  const transactionalId = randomUUID()
  const producer = createProducer(t, {
    idempotent: true,
    strict: true,
    transactionalId
  })
  const testTopic = await createTopic(t, true)

  const verifyTracingChannel = createTracingChannelVerifier(
    producerTransactionsChannel,
    'client',
    {
      start (context: ClientDiagnosticEvent) {
        deepStrictEqual(context, {
          client: producer,
          operation: 'abort',
          operationId: mockedOperationId,
          transaction: context.transaction
        })
      },
      error (context: ClientDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, data: ClientDiagnosticEvent) => data.operation === 'abort'
  )

  // Create a complete transaction
  const transaction = await producer.beginTransaction()
  await transaction.send({
    messages: [
      {
        topic: testTopic,
        key: Buffer.from('message-key'),
        value: Buffer.from('message-value')
      }
    ]
  })

  await transaction.abort()

  ok(!producer.transaction)
  ok(transaction.completed)
  verifyTracingChannel()
})

test('abort should fail if aborted twice', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID()
  })
  const testTopic = await createTopic(t, true)

  const transaction = await producer.beginTransaction()
  await transaction.send({
    messages: [
      {
        topic: testTopic,
        key: Buffer.from('message-key'),
        value: Buffer.from('message-value')
      }
    ]
  })

  await transaction.abort()

  await rejects(
    async () => {
      await transaction.abort()
    },
    error => {
      strictEqual(error instanceof UserError, true)
      strictEqual((error as Error).message, 'Cannot abort an already completed transaction.')
      return true
    }
  )
})

test('abort should reject requests from another transaction', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID()
  })

  await producer.beginTransaction()
  const t2 = new Transaction(producer) // We can't use beginTransaction again as it would throw

  await rejects(
    async () => {
      await t2.abort()
    },
    error => {
      strictEqual(error instanceof UserError, true)
      strictEqual((error as Error).message, 'The producer is in use by another transaction.')
      return true
    }
  )
})

// Other internal behaviors of abort are covered in the commit test since they share the same low level code.

test('cancel should reject requests from another transaction', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID()
  })

  await producer.beginTransaction()
  const t2 = new Transaction(producer) // We can't use beginTransaction again as it would throw

  await rejects(
    async () => {
      await t2.cancel()
    },
    error => {
      strictEqual(error instanceof UserError, true)
      strictEqual((error as Error).message, 'The producer is in use by another transaction.')
      return true
    }
  )
})

test('send should reject out-of transaction requests', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID()
  })
  const testTopic = await createTopic(t)

  const transaction = await producer.beginTransaction()

  await rejects(
    async () => {
      await producer.send({
        messages: [{ topic: testTopic, value: Buffer.from('idempotent-message') }],
        idempotent: true,
        acks: ProduceAcks.ALL
      })
    },
    error => {
      strictEqual(error instanceof UserError, true)
      deepStrictEqual((error as Error).message, 'The producer is in use by a transaction.')
      return true
    }
  )

  await transaction.cancel()

  await producer.send({
    messages: [{ topic: testTopic, value: Buffer.from('idempotent-message') }],
    idempotent: true,
    acks: ProduceAcks.ALL
  })
})

test('send should reject requests from another transaction', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID()
  })
  const testTopic = await createTopic(t)

  const t1 = await producer.beginTransaction()
  const t2 = new Transaction(producer) // We can't use beginTransaction again as it would throw

  await rejects(
    async () => {
      await t2.send({
        messages: [{ topic: testTopic, value: Buffer.from('idempotent-message') }],
        idempotent: true,
        acks: ProduceAcks.ALL
      })
    },
    error => {
      strictEqual(error instanceof UserError, true)
      deepStrictEqual((error as Error).message, 'The producer is in use by another transaction.')
      return true
    }
  )

  await t1.cancel()

  await t2.send({
    messages: [{ topic: testTopic, value: Buffer.from('idempotent-message') }],
    idempotent: true,
    acks: ProduceAcks.ALL
  })
})

test('send should reject requests from a completed transaction', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID()
  })
  const testTopic = await createTopic(t)

  const transaction = await producer.beginTransaction()

  await transaction.send({
    messages: [{ topic: testTopic, value: Buffer.from('idempotent-message') }],
    idempotent: true,
    acks: ProduceAcks.ALL
  })

  await transaction.commit()

  await rejects(
    async () => {
      await transaction.send({
        messages: [{ topic: testTopic, value: Buffer.from('idempotent-message') }],
        idempotent: true,
        acks: ProduceAcks.ALL
      })
    },
    error => {
      strictEqual(error instanceof UserError, true)
      deepStrictEqual((error as Error).message, 'Cannot produce to an already completed transaction.')
      return true
    }
  )
})

test('send should handle errors from Base.metadata during a transaction (produce)', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID()
  })
  const testTopic = await createTopic(t)

  const transaction = await producer.beginTransaction()

  mockMetadata(producer)

  await rejects(
    async () => {
      await transaction.send({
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

test('send should handle unavailable API errors during transaction', async t => {
  const producer = createProducer(t, {
    strict: true,
    apiVersions: transactionsV1ApiVersions,
    idempotent: true,
    transactionalId: randomUUID()
  })
  const testTopic = await createTopic(t)

  const transaction = await producer.beginTransaction()

  mockUnavailableAPI(producer, 'AddPartitionsToTxn')

  await rejects(
    async () => {
      await transaction.send({
        messages: [{ topic: testTopic, value: Buffer.from('idempotent-message') }],
        idempotent: true,
        acks: ProduceAcks.ALL
      })
    },
    error => {
      strictEqual(error instanceof UnsupportedApiError, true)
      strictEqual((error as Error).message.includes('Unsupported API AddPartitionsToTxn.'), true)
      return true
    }
  )
})

test('send should handle errors from ConnectionPool.get during transaction', async t => {
  const producer = createProducer(t, {
    strict: true,
    apiVersions: transactionsV1ApiVersions,
    idempotent: true,
    transactionalId: randomUUID()
  })
  const testTopic = await createTopic(t, true)

  const transaction = await producer.beginTransaction()

  mockConnectionPoolGet(producer[kConnections], 2)

  await rejects(
    async () => {
      await transaction.send({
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

test('send should handle errors from the transaction API', async t => {
  const producer = createProducer(t, {
    strict: true,
    apiVersions: transactionsV1ApiVersions,
    idempotent: true,
    transactionalId: randomUUID()
  })
  const testTopic = await createTopic(t)

  const transaction = await producer.beginTransaction()

  mockAPI(producer[kConnections], addPartitionsToTxnV5.api.key)

  await rejects(
    async () => {
      await transaction.send({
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

test('addPartitions should reject requests from another transaction', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID()
  })
  const testTopic = await createTopic(t)

  const t1 = await producer.beginTransaction()
  const t2 = new Transaction(producer) // We can't use beginTransaction again as it would throw
  const metadata = await producer.metadata({ topics: [testTopic] })

  await rejects(
    async () => {
      await t2.addPartitions(metadata, [
        {
          topic: testTopic,
          value: Buffer.from('idempotent-message')
        }
      ])
    },
    error => {
      strictEqual(error instanceof UserError, true)
      deepStrictEqual((error as Error).message, 'The producer is in use by another transaction.')
      return true
    }
  )

  await t1.cancel()

  await t2.send({
    messages: [{ topic: testTopic, value: Buffer.from('idempotent-message') }],
    idempotent: true,
    acks: ProduceAcks.ALL
  })
})

test('addPartitions should reject requests from a completed transaction', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID()
  })
  const testTopic = await createTopic(t)

  const transaction = await producer.beginTransaction()

  await transaction.send({
    messages: [{ topic: testTopic, value: Buffer.from('idempotent-message'), partition: 0 }]
  })

  await transaction.commit()

  const metadata = await producer.metadata({ topics: [testTopic] })

  metadata.topics.get(testTopic)!.partitions.push(metadata.topics.get(testTopic)!.partitions[0])
  metadata.topics.get(testTopic)!.partitionsCount = 2

  await rejects(
    async () => {
      await transaction.addPartitions(metadata, [
        {
          topic: testTopic,
          value: Buffer.from('idempotent-message'),
          partition: 1
        }
      ])
    },
    error => {
      strictEqual(error instanceof UserError, true)
      deepStrictEqual((error as Error).message, 'Cannot add partitions to an already completed transaction.')
      return true
    }
  )
})

test('addConsumer should support multiple stream for the same group', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID()
  })

  const consumer = await createConsumer(t)
  await consumer.joinGroup()
  const transaction = await producer.beginTransaction()

  await transaction.addConsumer(consumer)
  await transaction.addConsumer(consumer)
})

test('addConsumer should reject requests from another transaction', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID()
  })
  const testTopic = await createTopic(t, true)

  await producer.send({ messages: [{ topic: testTopic, key: Buffer.from('key'), value: Buffer.from('value') }] })

  const consumer = await createConsumer(t, { autocommit: false })
  const transaction = await producer.beginTransaction()
  await transaction.addConsumer(consumer)

  const t2 = new Transaction(producer) // We can't use beginTransaction again as it would throw
  await rejects(
    async () => {
      await t2.addConsumer(consumer)
    },
    error => {
      strictEqual(error instanceof UserError, true)
      strictEqual((error as Error).message, 'The producer is in use by another transaction.')
      return true
    }
  )
})

test('addConsumer should reject requests from a completed transaction', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID()
  })
  const testTopic = await createTopic(t, true)

  await producer.send({ messages: [{ topic: testTopic, key: Buffer.from('key'), value: Buffer.from('value') }] })

  const consumer = await createConsumer(t, { autocommit: false })

  const transaction = await producer.beginTransaction()

  await transaction.send({
    messages: [{ topic: testTopic, value: Buffer.from('idempotent-message'), partition: 0 }]
  })

  await transaction.commit()

  await rejects(
    async () => {
      await transaction.addConsumer(consumer)
    },
    error => {
      strictEqual(error instanceof UserError, true)
      strictEqual((error as Error).message, 'Cannot add a consumer to an already completed transaction.')
      return true
    }
  )
})

test('addConsumer should handle unavailable API errors', async t => {
  const producer = createProducer(t, {
    strict: true,
    apiVersions: transactionsV1ApiVersions,
    idempotent: true,
    transactionalId: randomUUID()
  })

  const consumer = await createConsumer(t)
  await consumer.joinGroup()
  const transaction = await producer.beginTransaction()

  mockUnavailableAPI(producer, 'AddOffsetsToTxn')

  await rejects(
    async () => {
      await transaction.addConsumer(consumer)
    },
    error => {
      strictEqual(error instanceof UnsupportedApiError, true)
      strictEqual((error as Error).message.includes('Unsupported API AddOffsetsToTxn.'), true)
      return true
    }
  )
})

test('addConsumer should handle errors from the API', async t => {
  const producer = createProducer(t, {
    strict: true,
    apiVersions: transactionsV1ApiVersions,
    idempotent: true,
    transactionalId: randomUUID()
  })

  const consumer = await createConsumer(t)
  await consumer.joinGroup()
  const transaction = await producer.beginTransaction()

  mockAPI(producer[kConnections], addOffsetsToTxnV4.api.key)

  await rejects(
    async () => {
      await transaction.addConsumer(consumer)
    },
    error => {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual((error as Error).message.includes(mockedErrorMessage), true)
      return true
    }
  )
})

test('addConsumer should handle errors from ConnectionPool.get', async t => {
  const producer = createProducer(t, {
    strict: true,
    apiVersions: transactionsV1ApiVersions,
    idempotent: true,
    transactionalId: randomUUID()
  })

  const consumer = await createConsumer(t)
  await consumer.joinGroup()
  const transaction = await producer.beginTransaction()

  mockConnectionPoolGet(producer[kConnections], 1)

  await rejects(
    async () => {
      await transaction.addConsumer(consumer)
    },
    error => {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual((error as Error).message.includes(mockedErrorMessage), true)
      return true
    }
  )
})

test('addOffset should fail when the message consumer group is not linked', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID()
  })

  const transaction = await producer.beginTransaction()

  await rejects(
    async () => {
      await transaction.addOffset({} as unknown as Message<string, string, string, string>)
    },
    error => {
      strictEqual(error instanceof UserError, true)
      strictEqual(
        (error as Error).message,
        'Cannot add an offset to a transaction when the consumer group of the message has not been added to the transaction.'
      )
      return true
    }
  )
})

test('addOffset should reject requests from another transaction', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID()
  })
  const testTopic = await createTopic(t, true)

  await producer.send({ messages: [{ topic: testTopic, key: Buffer.from('key'), value: Buffer.from('value') }] })

  const consumer = await createConsumer(t, { autocommit: false })
  const stream = await consumer.consume({ topics: [testTopic], mode: MessagesStreamModes.EARLIEST })
  const [message] = await once(stream, 'data')
  const transaction = await producer.beginTransaction()
  await transaction.addConsumer(consumer)

  const t2 = new Transaction(producer) // We can't use beginTransaction again as it would throw
  const originalId = t2[kInstance]
  t2[kInstance] = transaction[kInstance] // Temporarily set same instance to pass the check
  await t2.addConsumer(consumer)
  t2[kInstance] = originalId

  await rejects(
    async () => {
      await t2.addOffset(message)
    },
    error => {
      strictEqual(error instanceof UserError, true)
      strictEqual((error as Error).message, 'The producer is in use by another transaction.')
      return true
    }
  )
})

test('addOffset should reject requests from another transaction', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID()
  })
  const testTopic = await createTopic(t, true)

  await producer.send({ messages: [{ topic: testTopic, key: Buffer.from('key'), value: Buffer.from('value') }] })

  const consumer = await createConsumer(t, { autocommit: false })
  const stream = await consumer.consume({ topics: [testTopic], mode: MessagesStreamModes.EARLIEST })
  const [message] = await once(stream, 'data')

  const transaction = await producer.beginTransaction()

  await transaction.send({
    messages: [{ topic: testTopic, value: Buffer.from('idempotent-message'), partition: 0 }]
  })

  await transaction.commit()

  await rejects(
    async () => {
      await transaction.addOffset(message)
    },
    error => {
      strictEqual(error instanceof UserError, true)
      strictEqual((error as Error).message, 'Cannot add an offset to an already completed transaction.')
      return true
    }
  )
})

test('addOffset should handle errors from Base.metadata', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID()
  })
  const testTopic = await createTopic(t, true)

  await producer.send({ messages: [{ topic: testTopic, key: Buffer.from('key'), value: Buffer.from('value') }] })

  const consumer = await createConsumer(t, { autocommit: false })
  const stream = await consumer.consume({ topics: [testTopic], mode: MessagesStreamModes.EARLIEST })
  const [message] = await once(stream, 'data')
  const transaction = await producer.beginTransaction()
  await transaction.addConsumer(consumer)

  mockMetadata(producer)

  await rejects(
    async () => {
      await transaction.addOffset(message)
    },
    error => {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual((error as Error).message.includes(mockedErrorMessage), true)
      return true
    }
  )
})

test('addOffset should handle errors from ConnectionPool.get', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID()
  })
  const testTopic = await createTopic(t, true)

  await producer.send({ messages: [{ topic: testTopic, key: Buffer.from('key'), value: Buffer.from('value') }] })

  const consumer = await createConsumer(t, { autocommit: false })
  const stream = await consumer.consume({ topics: [testTopic], mode: MessagesStreamModes.EARLIEST })
  const [message] = await once(stream, 'data')
  const transaction = await producer.beginTransaction()
  await transaction.addConsumer(consumer)

  mockConnectionPoolGet(producer[kConnections], 1)

  await rejects(
    async () => {
      await transaction.addOffset(message)
    },
    error => {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual((error as Error).message.includes(mockedErrorMessage), true)
      return true
    }
  )
})

test('addOffset should handle unavailable API errors', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID()
  })
  const testTopic = await createTopic(t, true)

  await producer.send({ messages: [{ topic: testTopic, key: Buffer.from('key'), value: Buffer.from('value') }] })

  const consumer = await createConsumer(t, { autocommit: false })
  const stream = await consumer.consume({ topics: [testTopic], mode: MessagesStreamModes.EARLIEST })
  const [message] = await once(stream, 'data')
  const transaction = await producer.beginTransaction()
  await transaction.addConsumer(consumer)

  mockUnavailableAPI(producer, 'TxnOffsetCommit')

  await rejects(
    async () => {
      await transaction.addOffset(message)
    },
    error => {
      strictEqual(error instanceof UnsupportedApiError, true)
      strictEqual((error as Error).message.includes('Unsupported API TxnOffsetCommit.'), true)
      return true
    }
  )
})

test('addOffset should handle errors from the API', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID()
  })
  const testTopic = await createTopic(t, true)

  await producer.send({ messages: [{ topic: testTopic, key: Buffer.from('key'), value: Buffer.from('value') }] })

  const consumer = await createConsumer(t, { autocommit: false })
  const stream = await consumer.consume({ topics: [testTopic], mode: MessagesStreamModes.EARLIEST })
  const [message] = await once(stream, 'data')
  const transaction = await producer.beginTransaction()
  await transaction.addConsumer(consumer)

  mockAPI(producer[kConnections], txnOffsetCommitV4.api.key)

  await rejects(
    async () => {
      await transaction.addOffset(message)
    },
    error => {
      strictEqual(error instanceof MultipleErrors, true)
      strictEqual((error as Error).message.includes(mockedErrorMessage), true)
      return true
    }
  )
})

async function consumeForOffsets (t: TestContext, producer: Producer, partitions: number[], perPartition: number) {
  const topic = await createTopic(t, true, partitions.length)

  for (let i = 0; i < perPartition; i++) {
    await producer.send({ messages: partitions.map(partition => ({ topic, partition, value: Buffer.from('value') })) })
  }

  const consumer = createConsumer(t, { autocommit: false })
  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, maxWaitTime: 500 })
  const messages: Message[] = []

  for await (const message of stream) {
    messages.push(message)

    if (messages.length === partitions.length * perPartition) {
      break
    }
  }

  // The offsets are visible shortly after the transaction is committed
  async function verifyCommitted (expected: bigint[]): Promise<void> {
    await waitFor(
      async () => {
        const offsets = await consumer.listCommittedOffsets({ topics: [{ topic, partitions }] })
        deepStrictEqual(offsets.get(topic), expected)
      },
      { timeout: 10000 }
    )
  }

  return { consumer, messages, verifyCommitted }
}

// Runs the handler instead of each request of an API
function interceptRequests (
  producer: Producer,
  apiName: string,
  handler: (send: () => void, args: any[]) => void
): void {
  mockMethod(
    producer,
    kGetApi,
    () => true,
    null,
    undefined,
    (original, name, callback, ...rest) => {
      if (name !== apiName) {
        original(name, callback, ...rest)
        return true
      }

      original(
        name,
        (error: Error | null, api: any) => {
          const intercepted = (...args: any[]) => handler(() => api(...args), args)
          // The version of the transaction protocol is chosen from the versions of the APIs
          callback(error, Object.assign(intercepted, { version: api?.version }))
        },
        ...rest
      )
      return true
    }
  )
}

test('addOffset should commit the offsets of all the concurrent calls', async t => {
  const producer = createProducer(t, { idempotent: true, transactionalId: randomUUID() })
  const { consumer, messages, verifyCommitted } = await consumeForOffsets(t, producer, [0, 1, 2], 2)

  const transaction = await producer.beginTransaction()
  await transaction.addConsumer(consumer)
  await Promise.all(messages.map(message => transaction.addOffset(message)))
  await transaction.commit()

  await verifyCommitted([2n, 2n, 2n])
})

test('addOffset should not go back to an older offset when a call is retried', async t => {
  const producer = createProducer(t, { idempotent: true, transactionalId: randomUUID(), retryDelay: 100 })
  const { consumer, messages, verifyCommitted } = await consumeForOffsets(t, producer, [0], 3)
  let requests = 0

  interceptRequests(producer, 'TxnOffsetCommit', (send, args) => {
    if (++requests === 1) {
      args.at(-1)(new ProtocolError('CONCURRENT_TRANSACTIONS'))
      return
    }

    send()
  })

  const transaction = await producer.beginTransaction()
  await transaction.addConsumer(consumer)
  await Promise.all(messages.map(message => transaction.addOffset(message)))
  await transaction.commit()

  strictEqual(requests >= 4, true)
  await verifyCommitted([3n])
})

test('addOffset should not commit the offset of a rejected call', async t => {
  const { consumer, messages, verifyCommitted } = await consumeForOffsets(t, createProducer(t), [0], 3)
  // This producer has no metadata of the topic yet, so both calls are waiting before the first request is sent
  const producer = createProducer(t, { idempotent: true, transactionalId: randomUUID() })

  const metadata = messages[2].metadata.consumer as MessageConsumerMetadata
  const staleMessage = {
    ...messages[2],
    metadata: { ...messages[2].metadata, consumer: { ...metadata, generationId: metadata.generationId - 1 } }
  } as Message

  const transaction = await producer.beginTransaction()
  await transaction.addConsumer(consumer)
  const results = await Promise.allSettled([transaction.addOffset(messages[0]), transaction.addOffset(staleMessage)])
  await transaction.commit()

  deepStrictEqual(
    results.map(result => result.status),
    ['fulfilled', 'rejected']
  )
  await verifyCommitted([1n])
})

test('addOffset should not wait for a call of an aborted transaction', async t => {
  const producer = createProducer(t, { idempotent: true, transactionalId: randomUUID() })
  const { consumer, messages, verifyCommitted } = await consumeForOffsets(t, producer, [0], 1)
  const { promise: received, resolve: onReceived } = Promise.withResolvers<() => void>()
  let held = false

  interceptRequests(producer, 'TxnOffsetCommit', (send, args) => {
    const callback = args.at(-1)

    // Hold the first successful response, which is the one of the first transaction. An error is retried before that.
    args[args.length - 1] = (error: Error | null, ...response: any[]) => {
      if (error || held) {
        callback(error, ...response)
        return
      }

      held = true
      onReceived(() => callback(error, ...response))
    }

    send()
  })

  const aborted = await producer.beginTransaction()
  await aborted.addConsumer(consumer)
  const pending = aborted.addOffset(messages[0])
  const complete = await received
  await aborted.abort()

  const transaction = await producer.beginTransaction()
  await transaction.addConsumer(consumer)
  const added = transaction.addOffset(messages[0])
  complete()
  await Promise.all([pending, added])
  await transaction.commit()

  await verifyCommitted([1n])
})

test('addOffset should not be retried in the transaction which follows an aborted one', async t => {
  const producer = createProducer(t, { idempotent: true, transactionalId: randomUUID(), retryDelay: 100 })
  const { consumer, messages, verifyCommitted } = await consumeForOffsets(t, producer, [0], 3)
  const { promise: received, resolve: onReceived } = Promise.withResolvers<() => void>()
  let requests = 0

  interceptRequests(producer, 'TxnOffsetCommit', (send, args) => {
    // Hold the first response, which is an error that can be retried, until the next transaction is open
    if (++requests === 1) {
      onReceived(() => args.at(-1)(new ProtocolError('COORDINATOR_LOAD_IN_PROGRESS')))
      return
    }

    send()
  })

  const aborted = await producer.beginTransaction()
  await aborted.addConsumer(consumer)
  const stale = Promise.allSettled([aborted.addOffset(messages[2])])
  const fail = await received
  await aborted.abort()

  const transaction = await producer.beginTransaction()
  await transaction.addConsumer(consumer)
  await transaction.addOffset(messages[0])
  fail()
  const [result] = await stale
  await transaction.commit()

  await verifyCommitted([1n])
  strictEqual(result.status, 'rejected')
  strictEqual(result.reason.errors.at(-1).message, 'The transaction ended before the request was sent.')
})

test('commit should not wait for the commit of a cancelled transaction', async t => {
  const producer = createProducer(t, { idempotent: true, transactionalId: randomUUID(), retryDelay: 100 })
  const { consumer, messages, verifyCommitted } = await consumeForOffsets(t, producer, [0], 1)
  const { promise: received, resolve: onReceived } = Promise.withResolvers<() => void>()
  let requests = 0

  interceptRequests(producer, 'EndTxn', (send, args) => {
    // Hold the first response, which is an error that can be retried, until the next transaction is committed
    if (++requests === 1) {
      onReceived(() => args.at(-1)(new ProtocolError('COORDINATOR_LOAD_IN_PROGRESS')))
      return
    }

    send()
  })

  const cancelled = await producer.beginTransaction()
  const pending = Promise.allSettled([cancelled.commit()])
  const fail = await received
  await cancelled.cancel()

  const transaction = await producer.beginTransaction()
  await transaction.addConsumer(consumer)
  await transaction.addOffset(messages[0])
  const committed = transaction.commit()
  fail()
  await committed
  await pending

  await verifyCommitted([1n])
})

test('addConsumer should add the groups of all the concurrent calls', async t => {
  const producer = createProducer(t, {
    idempotent: true,
    transactionalId: randomUUID(),
    apiVersions: transactionsV1ApiVersions
  })
  const consumers = [createConsumer(t), createConsumer(t)]
  const transaction = await producer.beginTransaction()
  const groups: string[] = []

  mockMethod(
    producer,
    kGetApi,
    () => true,
    null,
    undefined,
    (original, name, callback) => {
      if (name !== 'AddOffsetsToTxn') {
        original(name, callback)
        return true
      }

      callback(null, (...args: any[]) => {
        groups.push(args[4])
        setImmediate(args.at(-1), null, {})
      })
      return true
    }
  )

  await Promise.all(consumers.map(consumer => transaction.addConsumer(consumer)))
  deepStrictEqual(
    groups,
    consumers.map(consumer => consumer.groupId)
  )

  await transaction.cancel()
})

test('send should add the partitions of all the concurrent calls to the transaction', async t => {
  const producer = createProducer(t, {
    idempotent: true,
    transactionalId: randomUUID(),
    apiVersions: transactionsV1ApiVersions
  })
  const testTopic = await createTopic(t, true, 3)
  const transaction = await producer.beginTransaction()

  // Without its partition in the transaction, a request is rejected by the broker
  const results = await Promise.all(
    [0, 1, 2].map(partition =>
      transaction.send({ messages: [{ topic: testTopic, partition, value: Buffer.from('value') }] })
    )
  )
  await transaction.commit()

  deepStrictEqual(
    results.map(result => result.offsets?.[0].partition),
    [0, 1, 2]
  )
})

test('transaction send should reject a sendTimeout', async t => {
  const producer = createProducer(t, { strict: true, idempotent: true, transactionalId: randomUUID() })
  const testTopic = await createTopic(t, true)

  const transaction = await producer.beginTransaction()

  await rejects(
    transaction.send({ messages: [{ topic: testTopic, value: Buffer.from('value') }], sendTimeout: 1000 }),
    (error: Error) => {
      ok(error instanceof UserError)
      strictEqual(error.message, 'Cannot use sendTimeout within a transaction.')
      return true
    }
  )

  // The transaction can still be used
  await transaction.send({ messages: [{ topic: testTopic, value: Buffer.from('value') }] })
  await transaction.commit()
})

test('transaction send should not use the sendTimeout of the producer', async t => {
  const producer = createProducer(t, {
    strict: true,
    idempotent: true,
    transactionalId: randomUUID(),
    sendTimeout: 4321
  })
  const testTopic = await createTopic(t, true)

  const transaction = await producer.beginTransaction()

  // The timer of a send is started when send() is called
  const setTimeoutSpy = t.mock.method(globalThis, 'setTimeout')
  const sent = transaction.send({ messages: [{ topic: testTopic, value: Buffer.from('value') }] })
  const timers = setTimeoutSpy.mock.calls.filter(call => call.arguments[1] === 4321).length
  setTimeoutSpy.mock.restore()

  strictEqual(timers, 0)

  await sent
  await transaction.commit()
})
