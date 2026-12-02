import { deepStrictEqual, strictEqual } from 'node:assert'
import { once } from 'node:events'
import { test } from 'node:test'
import {
  Admin,
  Base,
  Connection,
  ConnectionPool,
  Consumer,
  MessagesStream,
  Producer,
  ProducerStream,
  ShareConsumer,
  type BaseOptions,
  type ClusterMetadata
} from '../../src/index.ts'
import { Transaction } from '../../src/clients/producer/transaction.ts'

// Circular context and BigInt values must never be traversed by JSON serialization.
const context = { secret: 'context-secret', offset: 1n, self: {} }
context.self = context

const options: BaseOptions = {
  clientId: 'serialization-test',
  bootstrapBrokers: ['localhost:9092'],
  sasl: {
    mechanism: 'PLAIN',
    username: 'secret-user',
    password: 'secret-password',
    token: 'secret-token'
  },
  tls: { key: 'secret-private-key', passphrase: 'secret-passphrase' },
  context,
  ownerId: 42
}

for (const client of [
  new Base(options),
  new Admin(options),
  new Producer(options),
  new Consumer({ ...options, groupId: 'serialization-group', streamContext: context }),
  new ShareConsumer({ ...options, groupId: 'serialization-group' })
]) {
  test(`${client.constructor.name}.toJSON should expose only safe client fields`, async () => {
    const expected = {
      instanceId: client.instanceId,
      clientId: options.clientId,
      type: client.type,
      closed: false,
      currentMetadata: undefined,
      connections: {
        instanceId: client.connections.instanceId,
        clientId: options.clientId,
        ownerId: client.instanceId,
        closed: false
      },
      ...(client instanceof Producer
        ? {
            producerId: undefined,
            producerEpoch: undefined,
            transaction: undefined,
            coordinatorId: undefined,
            streamsCount: 0
          }
        : {}),
      ...(client instanceof Consumer
        ? {
            groupId: 'serialization-group',
            groupInstanceId: null,
            generationId: 0,
            memberId: null,
            topics: [],
            assignments: null,
            streamsCount: 0,
            lastHeartbeat: null,
            coordinatorId: null
          }
        : {}),
      ...(client instanceof ShareConsumer
        ? {
            groupId: 'serialization-group',
            memberId: client.memberId,
            assignments: null,
            memberEpoch: 0,
            coordinatorId: null
          }
        : {})
    }

    deepStrictEqual(client.toJSON(), expected)
    deepStrictEqual(JSON.parse(JSON.stringify({ client })), JSON.parse(JSON.stringify({ client: expected })))

    await client.close()
    deepStrictEqual(
      JSON.parse(JSON.stringify(client)),
      JSON.parse(
        JSON.stringify({
          ...expected,
          closed: true,
          connections: { ...expected.connections, closed: true }
        })
      )
    )
  })
}

test('ConnectionPool.toJSON should omit connection options and context', async () => {
  const pool = new ConnectionPool(options.clientId, options)
  const expected = { instanceId: pool.instanceId, clientId: options.clientId, ownerId: 42, closed: false }

  deepStrictEqual(pool.toJSON(), expected)
  deepStrictEqual(JSON.parse(JSON.stringify(pool)), expected)

  await pool.close()
  deepStrictEqual(JSON.parse(JSON.stringify(pool)), { ...expected, closed: true })
})

test('Connection.toJSON should omit connection options and context', async () => {
  const connection = new Connection(options.clientId, options)
  const expected = {
    instanceId: connection.instanceId,
    clientId: options.clientId,
    host: undefined,
    port: undefined,
    ownerId: 42,
    status: connection.status
  }

  deepStrictEqual(connection.toJSON(), expected)
  deepStrictEqual(JSON.parse(JSON.stringify(connection)), JSON.parse(JSON.stringify(expected)))

  await connection.close()
  strictEqual(connection.toJSON().status, connection.status)
})

test('Transaction.toJSON should omit the producer and its options', async () => {
  const producer = new Producer({ ...options, transactionalId: 'serialization-transaction' })
  const transaction = new Transaction(producer)
  const expected = {
    instanceId: transaction._instance,
    id: 'serialization-transaction',
    completed: false
  }

  deepStrictEqual(transaction.toJSON(), expected)
  deepStrictEqual(JSON.parse(JSON.stringify(transaction)), expected)

  await producer.close()
})

test('ProducerStream.toJSON should include safe producer state without stream internals', async () => {
  const producer = new Producer(options)
  const stream = new ProducerStream(producer, {})
  const expected = { instanceId: stream.instance, closed: false, producer: producer.toJSON() }

  deepStrictEqual(stream.toJSON(), expected)
  deepStrictEqual(JSON.parse(JSON.stringify(stream)), JSON.parse(JSON.stringify(expected)))

  await stream.close()
  deepStrictEqual(JSON.parse(JSON.stringify(stream)), JSON.parse(JSON.stringify({ ...expected, closed: true })))
  await producer.close()
})

test('MessagesStream.toJSON should preserve safe getters and BigInt offsets without context', async () => {
  const consumer = new Consumer({ ...options, groupId: 'serialization-group' })
  const stream = new MessagesStream(consumer, { topics: [], autocommit: false, context })
  const offset = 9007199254740993n
  stream.offsetsToFetch.set('topic:0', offset)
  stream.offsetsToCommit.set('topic:0', { topic: 'topic', partition: 0, offset, leaderEpoch: 1 })
  stream.offsetsCommitted.set('topic:0', offset)

  const expected = {
    instanceId: stream._instance,
    closed: false,
    consumer: consumer.toJSON(),
    topics: [],
    offsetsToFetch: { 'topic:0': '9007199254740993' },
    offsetsToCommit: {
      'topic:0': { topic: 'topic', partition: 0, offset: '9007199254740993', leaderEpoch: 1 }
    },
    offsetsCommitted: { 'topic:0': '9007199254740993' },
    connections: stream.connections.toJSON()
  }

  deepStrictEqual(stream.toJSON(), expected)
  deepStrictEqual(JSON.parse(JSON.stringify(stream)), JSON.parse(JSON.stringify(expected)))

  const closed = once(stream, 'close')
  stream.destroy()
  await closed
  const serialized = JSON.parse(JSON.stringify(stream))
  strictEqual(serialized.closed, true)
  strictEqual(serialized.connections.closed, true)
  await consumer.close()
})

test('Base.toJSON should preserve cluster metadata maps', async () => {
  const metadata: ClusterMetadata = {
    id: 'cluster',
    brokers: new Map([[1, { host: 'localhost', port: 9092, rack: null }]]),
    controllerId: 1,
    topics: new Map([['topic', { id: 'topic-id', partitions: [], partitionsCount: 0, lastUpdate: 123 }]]),
    lastUpdate: 123
  }
  class MetadataBase extends Base {
    get currentMetadata (): ClusterMetadata {
      return metadata
    }
  }
  const client = new MetadataBase(options)

  deepStrictEqual(JSON.parse(JSON.stringify(client)).currentMetadata, {
    id: 'cluster',
    brokers: { 1: { host: 'localhost', port: 9092, rack: null } },
    controllerId: 1,
    topics: { topic: { id: 'topic-id', partitions: [], partitionsCount: 0, lastUpdate: 123 } },
    lastUpdate: 123
  })

  await client.close()
})

test('Producer.toJSON should serialize getter values without losing BigInt precision', async () => {
  class IdentifiedProducer extends Producer {
    get producerId (): bigint {
      return 9007199254740993n
    }

    get producerEpoch (): number {
      return 2
    }

    get coordinatorId (): number {
      return 3
    }
  }
  const producer = new IdentifiedProducer(options)
  const serialized = JSON.parse(JSON.stringify(producer))

  strictEqual(serialized.producerId, '9007199254740993')
  strictEqual(serialized.producerEpoch, 2)
  strictEqual(serialized.coordinatorId, 3)

  await producer.close()
})
