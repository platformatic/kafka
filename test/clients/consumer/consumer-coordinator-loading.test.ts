import { deepStrictEqual, ok, rejects, strictEqual } from 'node:assert'
import { test, type TestContext } from 'node:test'
import { kGetApi, kGetBootstrapConnection, kGetConnection, kMetadata } from '../../../src/clients/base/base.ts'
import {
  type Callback,
  type ConsumerOptions,
  findErrorBy,
  ProtocolError,
  ResponseError,
  Writer
} from '../../../src/index.ts'
import { createConsumer, mockMethod } from '../../helpers.ts'

type MockAPI = ((...args: unknown[]) => void) & { version?: number }

function mockConsumer (
  t: TestContext,
  options: Partial<ConsumerOptions<Buffer, Buffer, Buffer, Buffer>>,
  onJoin: (attempt: number) => Error | null,
  onSync: (attempt: number) => Error | null = () => null
) {
  const consumer = createConsumer(t, { retries: 0, retryDelay: 1, ...options })
  const calls = { join: 0, sync: 0 }

  // Keep the coordinator lookup and both retry layers real, replacing only network operations.
  mockMethod(
    consumer,
    kGetBootstrapConnection,
    () => true,
    null,
    null,
    (_original, callback) => {
      callback(null, {})
      return true
    }
  )
  mockMethod(
    consumer,
    kGetConnection,
    () => true,
    null,
    null,
    (_original, _broker, callback) => {
      callback(null, {})
      return true
    }
  )
  mockMethod(
    consumer,
    kMetadata,
    () => true,
    null,
    null,
    (_original, _options, callback) => {
      callback(null, { brokers: new Map([[1, { nodeId: 1, host: 'localhost', port: 9092 }]]), topics: new Map() })
      return true
    }
  )

  const apis: Record<string, MockAPI> = {
    FindCoordinator: Object.assign(
      (...args: unknown[]) => {
        const callback = args.at(-1) as Callback<unknown>
        callback(null, { coordinators: [{ key: consumer.groupId, nodeId: 1, errorCode: 0 }] })
      },
      { version: 6 }
    ),
    JoinGroup: (...args: unknown[]) => {
      const callback = args.at(-1) as Callback<unknown>
      callback(onJoin(++calls.join), {
        throttleTimeMs: 0,
        errorCode: 0,
        generationId: 1,
        protocolType: 'consumer',
        protocolName: 'roundrobin',
        leader: 'another-member',
        skipAssignment: false,
        memberId: 'test-member',
        members: []
      })
    },
    SyncGroup: (...args: unknown[]) => {
      const callback = args.at(-1) as Callback<unknown>
      callback(onSync(++calls.sync), {
        throttleTimeMs: 0,
        errorCode: 0,
        protocolType: 'consumer',
        protocolName: 'roundrobin',
        assignment: Writer.create().appendInt16(0).appendInt32(0).appendBytes(null, false).buffer
      })
    }
  }
  mockMethod(
    consumer,
    kGetApi,
    () => true,
    null,
    null,
    (_original, name: string, callback) => {
      ok(apis[name], `Unexpected API: ${name}`)
      callback(null, apis[name])
      return true
    }
  )

  return { consumer, calls }
}

for (const retries of [0, 1]) {
  for (const operation of ['join', 'sync'] as const) {
    test(`${operation} recovers from coordinator loading beyond ${retries} generic retries`, async t => {
      const loading = new ResponseError(11, 9, { '/': [14, null] }, {})
      const onRequest = (attempt: number) => (attempt <= 5 ? loading : null)
      const { consumer, calls } = mockConsumer(
        t,
        { retries },
        operation === 'join' ? onRequest : () => null,
        operation === 'sync' ? onRequest : () => null
      )
      let losses = 0
      consumer.on('consumer:group:lost', () => losses++)

      strictEqual(await consumer.joinGroup(), 'test-member')
      strictEqual(calls[operation], 6)
      deepStrictEqual(consumer.assignments, [])
      strictEqual(losses, 0)
    })
  }
}

test('coordinator loading is bounded by rebalanceTimeout, including a longer retryDelay function', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  let now = 0
  t.mock.method(performance, 'now', () => now)
  const loading = new ProtocolError('COORDINATOR_LOAD_IN_PROGRESS')
  const { consumer, calls } = mockConsumer(
    t,
    { retries: 2, rebalanceTimeout: 6000, retryDelay: () => 10000 },
    () => loading
  )
  const joined = rejects(consumer.joinGroup(), error => {
    strictEqual(error, loading)
    strictEqual(findErrorBy(error, 'apiId', 'COORDINATOR_LOAD_IN_PROGRESS')?.code, 'PLT_KFK_PROTOCOL')
    return true
  })

  strictEqual(calls.join, 1)
  now = 6000
  t.mock.timers.tick(6000)
  await joined
  strictEqual(calls.join, 1)
  strictEqual(consumer.listenerCount('client:close'), 0)
})

test('loading retries share one rebalance deadline', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  let now = 0
  t.mock.method(performance, 'now', () => now)
  const loading = new ProtocolError('COORDINATOR_LOAD_IN_PROGRESS')
  const { consumer, calls } = mockConsumer(t, { retryDelay: 2000 }, () => loading)
  const joined = rejects(consumer.joinGroup(), error => error === loading)

  for (now = 2000; now <= 6000; now += 2000) {
    t.mock.timers.tick(2000)
  }

  await joined
  strictEqual(calls.join, 3)
})

test('an established membership is not lost while its coordinator loads', async t => {
  const { consumer, calls } = mockConsumer(t, {}, attempt => {
    return attempt > 1 && attempt <= 6 ? new ProtocolError('COORDINATOR_LOAD_IN_PROGRESS') : null
  })
  let losses = 0
  consumer.on('consumer:group:lost', () => losses++)

  await consumer.joinGroup()
  await consumer.joinGroup()
  strictEqual(calls.join, 7)
  strictEqual(losses, 0)
})

test('closing the consumer cancels a coordinator loading retry', async t => {
  const { consumer, calls } = mockConsumer(t, { retryDelay: 1000 }, () => {
    return new ProtocolError('COORDINATOR_LOAD_IN_PROGRESS')
  })
  const joined = rejects(consumer.joinGroup(), error => {
    ok(error instanceof Error)
    strictEqual(findErrorBy(error, 'code', 'PLT_KFK_USER')?.message, 'Client closed while retrying joinGroup.')
    return true
  })

  await consumer.close(true)
  await joined
  strictEqual(calls.join, 1)
  strictEqual(consumer.listenerCount('client:close'), 0)
})

test('loading retries do not consume the rejoin error budget', async t => {
  const { consumer, calls } = mockConsumer(t, { retries: 1 }, attempt => {
    if (attempt <= 3) {
      return new ProtocolError('COORDINATOR_LOAD_IN_PROGRESS')
    }
    if (attempt === 4) {
      return new ProtocolError('UNKNOWN_MEMBER_ID')
    }
    return null
  })

  strictEqual(await consumer.joinGroup(), 'test-member')
  strictEqual(calls.join, 5)
})

test('other rejoin errors remain bounded by retries', async t => {
  const { consumer, calls } = mockConsumer(t, { retries: 1 }, () => new ProtocolError('UNKNOWN_MEMBER_ID'))

  await rejects(consumer.joinGroup(), error => {
    ok(error instanceof Error)
    strictEqual(error.message, 'joinGroup failed 2 times.')
    strictEqual(findErrorBy(error, 'apiId', 'UNKNOWN_MEMBER_ID')?.code, 'PLT_KFK_PROTOCOL')
    return true
  })
  strictEqual(calls.join, 2)
})
