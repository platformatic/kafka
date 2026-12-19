import { deepStrictEqual, rejects, strictEqual } from 'node:assert'
import { test, type TestContext } from 'node:test'
import { kGetApi, kGetBootstrapConnection, kGetConnection, kMetadata } from '../../../src/clients/base/base.ts'
import { forgetRevokedOffsets } from '../../../src/clients/consumer/utils.ts'
import { type CommitOptions, type Consumer, ProtocolError, ResponseError } from '../../../src/index.ts'
import { createConsumer, mockMethod } from '../../helpers.ts'

const offsets = [
  { topic: 'topic-a', partition: 0, offset: 10n, leaderEpoch: 0 },
  { topic: 'topic-a', partition: 1, offset: 20n, leaderEpoch: 0 },
  { topic: 'topic-b', partition: 0, offset: 30n, leaderEpoch: 0 }
]

const scenarios = [
  {
    name: 'all partitions retained',
    assignments: [
      { topic: 'topic-a', partitions: [0, 1] },
      { topic: 'topic-b', partitions: [0] }
    ],
    retry: true
  },
  {
    name: 'one partition revoked',
    assignments: [
      { topic: 'topic-a', partitions: [0] },
      { topic: 'topic-b', partitions: [0] }
    ],
    retry: false
  },
  { name: 'one topic revoked', assignments: [{ topic: 'topic-a', partitions: [0, 1] }], retry: false },
  { name: 'all partitions revoked', assignments: [], retry: false },
  { name: 'assignment unavailable', assignments: null, retry: false }
]

for (const apiId of ['ILLEGAL_GENERATION', 'UNKNOWN_MEMBER_ID', 'REBALANCE_IN_PROGRESS']) {
  for (const scenario of scenarios) {
    for (const callbackAPI of [false, true]) {
      test(`commit rejoin after ${apiId}: ${scenario.name} (${callbackAPI ? 'callback' : 'promise'})`, async t => {
        const consumer = createConsumer(t, { retries: 2, retryDelay: 0 })
        consumer.assignments = [
          { topic: 'topic-a', partitions: [0, 1] },
          { topic: 'topic-b', partitions: [0] }
        ]
        consumer.memberId = 'test-member'
        consumer.generationId = 1

        const protocolError = new ProtocolError(apiId)
        const error = new ResponseError(8, 9, { 'topics.0.partitions.0': [protocolError.apiCode, null] }, {})
        const requests: any[][] = []
        let joinCalls = 0

        // Mock only network-facing operations so commits use the real coordinator and retry paths.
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
        mockMethod(
          consumer,
          kGetApi,
          () => true,
          null,
          null,
          (_original, name, callback) => {
            if (name === 'FindCoordinator') {
              callback(
                null,
                Object.assign(
                  (...args: any[]) => {
                    args.at(-1)(null, { coordinators: [{ key: consumer.groupId, nodeId: 1, errorCode: 0 }] })
                  },
                  { version: 6 }
                )
              )
              return true
            }

            strictEqual(name, 'OffsetCommit')
            callback(null, (...args: any[]) => {
              requests.push(args.slice(1, -1))
              args.at(-1)(requests.length === 1 ? error : null)
            })
            return true
          }
        )
        mockMethod(
          consumer,
          'joinGroup',
          () => true,
          null,
          null,
          (_original, _options, callback) => {
            joinCalls++
            consumer.assignments = scenario.assignments
            consumer.generationId++
            consumer.memberId = 'rejoined-member'
            callback(null, consumer.memberId)
            return true
          }
        )

        let commit: Promise<void>
        if (callbackAPI) {
          commit = new Promise<void>((resolve, reject) => {
            consumer.commit({ offsets }, error => {
              if (error) {
                reject(error)
                return
              }

              resolve()
            })
          })
        } else {
          commit = consumer.commit({ offsets })
        }

        if (scenario.retry) {
          await commit
          deepStrictEqual(requests[1], [requests[0][0], 2, 'rejoined-member', ...requests[0].slice(3)])
        } else {
          await rejects(commit, returnedError => {
            strictEqual(returnedError, error)
            strictEqual(error.code, 'PLT_KFK_RESPONSE')
            strictEqual(error.findBy('apiId', apiId)?.code, 'PLT_KFK_PROTOCOL')
            return true
          })
        }

        strictEqual(joinCalls, 1)
        strictEqual(requests.length, scenario.retry ? 2 : 1)
        deepStrictEqual(
          offsets.map(({ offset }) => offset),
          [10n, 20n, 30n]
        )
      })
    }
  }
}

async function commitWithStaleEpoch (
  t: TestContext,
  groupProtocol: 'classic' | 'consumer',
  staleCommits: number,
  onHeartbeat: (consumer: Consumer, request: CommitOptions) => Error | null = () => null
) {
  const consumer = createConsumer(t, { groupProtocol, retries: 2, retryDelay: 0 })
  consumer.assignments = [
    { topic: 'topic-a', partitions: [0, 1] },
    { topic: 'topic-b', partitions: [0] }
  ]
  consumer.memberId = 'test-member'

  const protocolError = new ProtocolError('STALE_MEMBER_EPOCH')
  const error = new ResponseError(8, 9, { 'topics.0.partitions.0': [protocolError.apiCode, null] }, {})
  const requests: any[][] = []
  let heartbeats = 0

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
  mockMethod(
    consumer,
    kGetApi,
    () => true,
    null,
    null,
    (_original, name, callback) => {
      if (name === 'FindCoordinator') {
        callback(
          null,
          Object.assign(
            (...args: any[]) => {
              args.at(-1)(null, { coordinators: [{ key: consumer.groupId, nodeId: 1, errorCode: 0 }] })
            },
            { version: 6 }
          )
        )
        return true
      }

      if (name === 'ConsumerGroupHeartbeat') {
        callback(
          null,
          Object.assign(
            (...args: any[]) => {
              heartbeats++
              const heartbeatError = onHeartbeat(consumer, request)
              args.at(-1)(
                heartbeatError,
                heartbeatError ? undefined : { memberId: 'test-member', memberEpoch: 5 + heartbeats, heartbeatIntervalMs: 0 }
              )
            },
            { version: 1 }
          )
        )
        return true
      }

      strictEqual(name, 'OffsetCommit')
      callback(null, (...args: any[]) => {
        requests.push(args.slice(1, -1))
        args.at(-1)(requests.length <= staleCommits ? error : null)
      })
      return true
    }
  )

  const request = { offsets }
  const result = await consumer.commit(request).then(
    () => null,
    (commitError: Error) => commitError
  )

  return { error, requests, heartbeats, result }
}

test('commit should refresh the member epoch and retry after STALE_MEMBER_EPOCH with the consumer protocol', async t => {
  const { requests, heartbeats, result } = await commitWithStaleEpoch(t, 'consumer', 1)

  strictEqual(result, null)
  strictEqual(heartbeats, 1)
  strictEqual(requests.length, 2)
  strictEqual(requests[0][1], 0)
  deepStrictEqual(requests[1], [requests[0][0], 6, 'test-member', ...requests[0].slice(3)])
})

test('commit should not retry after STALE_MEMBER_EPOCH when a partition is revoked by the heartbeat', async t => {
  const { error, requests, heartbeats, result } = await commitWithStaleEpoch(t, 'consumer', 1, consumer => {
    consumer.assignments = [{ topic: 'topic-a', partitions: [0, 1] }]
    return null
  })

  strictEqual(result, error)
  strictEqual(heartbeats, 1)
  strictEqual(requests.length, 1)
})

test('commit should fail with the heartbeat error when the heartbeat after STALE_MEMBER_EPOCH fails', async t => {
  const heartbeatError = new ProtocolError('GROUP_AUTHORIZATION_FAILED')
  const { requests, heartbeats, result } = await commitWithStaleEpoch(t, 'consumer', 1, () => heartbeatError)

  strictEqual(result, heartbeatError)
  strictEqual(heartbeats, 1)
  strictEqual(requests.length, 1)
})

test('commit should stop retrying after STALE_MEMBER_EPOCH once the retries are exhausted', async t => {
  const { error, requests, heartbeats, result } = await commitWithStaleEpoch(t, 'consumer', Infinity)

  strictEqual(result, error)
  strictEqual(heartbeats, 2)
  strictEqual(requests.length, 3)
})

test('commit should not send a heartbeat after STALE_MEMBER_EPOCH with the classic protocol', async t => {
  const { error, requests, heartbeats, result } = await commitWithStaleEpoch(t, 'classic', 1)

  strictEqual(result, error)
  strictEqual(heartbeats, 0)
  strictEqual(requests.length, 1)
})

test('commit should only retry partitions kept throughout a reconciliation', async t => {
  const { requests, result } = await commitWithStaleEpoch(t, 'consumer', 1, (_consumer, request) => {
    // The final assignments are identical, but topic-b:0 was revoked and then assigned back.
    forgetRevokedOffsets(request, new Set(['topic-a:0', 'topic-a:1']))
    return null
  })

  strictEqual(result, null)
  strictEqual(requests.length, 2)
  deepStrictEqual(requests[1].at(-1), [requests[0].at(-1)[0]])
})

test('commit should not retry a completely revoked request after reassignment', async t => {
  const { requests, result } = await commitWithStaleEpoch(t, 'consumer', 1, (_consumer, request) => {
    forgetRevokedOffsets(request, new Set())
    return null
  })

  strictEqual(result, null)
  strictEqual(requests.length, 1)
})
