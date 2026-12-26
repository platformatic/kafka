import { deepStrictEqual, rejects, strictEqual } from 'node:assert'
import { once } from 'node:events'
import { test, type TestContext } from 'node:test'
import type { CallbackWithPromise } from '../../../src/apis/callbacks.ts'
import type { FetchRequestTopic, FetchResponse } from '../../../src/apis/consumer/fetch-v17.ts'
import type { OffsetCommitRequestTopic } from '../../../src/apis/consumer/offset-commit-v9.ts'
import { kConnections, kGetApi, kGetBootstrapConnection, kGetConnection } from '../../../src/clients/base/base.ts'
import { consumerGroupHeartbeatV0, ProtocolError, ResponseError, type Consumer, type MessagesStream } from '../../../src/index.ts'
import type { RecordsBatch } from '../../../src/protocol/records.ts'
import { createConsumer, mockConnectionPoolGet, mockMetadata, mockMethod, waitFor } from '../../helpers.ts'

// These tests drive a real Consumer (KIP-848 consumer group protocol) and a real MessagesStream.
// Only the network is mocked: the coordinator answers heartbeats with the assignment chosen by the test,
// and the partition leader serves records from a fixed log.

const topic = 'test-topic'
const topicId = 'test-topic-id'
const heartbeatIntervalMs = 20

interface FetchRequest {
  partitions: Map<number, bigint>
  respond: (records: Map<number, RecordsBatch>) => void
}

function createRecordsBatch (firstOffset: bigint, count: number): RecordsBatch {
  return {
    firstOffset,
    length: 0,
    partitionLeaderEpoch: 0,
    magic: 2,
    crc: 0,
    attributes: 0,
    lastOffsetDelta: count - 1,
    firstTimestamp: 0n,
    maxTimestamp: 0n,
    producerId: -1n,
    producerEpoch: -1,
    firstSequence: 0,
    records: Array.from({ length: count }, (_, i) => ({
      length: 0,
      attributes: 0,
      timestampDelta: 0n,
      offsetDelta: i,
      key: Buffer.from('key'),
      value: Buffer.from(`value-${firstOffset + BigInt(i)}`),
      headers: []
    }))
  }
}

function createFetchResponse (partitions: Map<number, bigint>, records: Map<number, RecordsBatch>): FetchResponse {
  return {
    throttleTimeMs: 0,
    errorCode: 0,
    sessionId: 0,
    nodeEndpoints: [],
    responses: [
      {
        topicId,
        partitions: [...partitions.keys()].map(partition => ({
          partitionIndex: partition,
          errorCode: 0,
          highWatermark: 100n,
          lastStableOffset: 100n,
          logStartOffset: 0n,
          divergingEpoch: { epoch: -1, endOffset: -1n },
          currentLeader: { leaderId: -1, leaderEpoch: -1 },
          snapshotId: { endOffset: -1n, epoch: -1 },
          abortedTransactions: [],
          preferredReadReplica: -1,
          records: records.has(partition) ? [records.get(partition)!] : []
        }))
      }
    ]
  }
}

function createGroup (t: TestContext, rebalanceTimeout: number = 6000) {
  const timers = { heartbeatInterval: heartbeatIntervalMs, sessionTimeout: rebalanceTimeout, rebalanceTimeout }
  const consumer = createConsumer(t, {
    ...timers,
    groupProtocol: 'consumer',
    retryDelay: 0,
    maxWaitTime: 10
  })

  // What the coordinator assigns to the member on the next heartbeat, and errors to return instead
  const group = {
    consumer,
    assignment: [0, 1] as number[] | null,
    heartbeatErrors: [] as Error[],
    commitError: null as Error | null,
    onCommitLookup: undefined as ((resume: () => void) => void) | undefined,
    onCommit: undefined as ((topics: OffsetCommitRequestTopic[], callback: CallbackWithPromise<unknown>) => void) | undefined,
    fetches: [] as FetchRequest[],
    onFetch: (_request: FetchRequest): boolean => false
  }

  mockMetadata(consumer, () => true, null, null, (_original, _options, callback: CallbackWithPromise<any>) => {
    const partition = { leader: 1, leaderEpoch: 0, replicas: [1], isr: [1], offlineReplicas: [] }

    callback(null, {
      brokers: new Map([[1, { nodeId: 1, host: 'localhost', port: 9092 }]]),
      topics: new Map([
        [topic, { id: topicId, partitions: [partition, partition], partitionsCount: 2, lastUpdate: Date.now() }]
      ])
    })
    return true
  })

  mockMethod(consumer, kGetBootstrapConnection, () => true, null, null, (_original, callback) => {
    callback(null, {})
    return true
  })

  mockMethod(consumer, kGetConnection, () => true, null, null, (_original, _broker, callback) => {
    callback(null, {})
    return true
  })

  // Nothing was ever committed for the group
  mockMethod(consumer, 'listCommittedOffsets', () => true, null, null, (_original, _options, callback) => {
    callback(null, new Map([[topic, [-1n, -1n]]]))
    return true
  })

  // fallbackMode: 'earliest' resolves to offset 0
  mockMethod(consumer, 'listOffsets', () => true, null, null, (_original, _options, callback) => {
    callback(null, new Map([[topic, [0n, 0n]]]))
    return true
  })

  mockMethod(consumer, kGetApi, () => true, null, null, (_original, name: string, callback: CallbackWithPromise<any>) => {
    switch (name) {
      case 'FindCoordinator':
        callback(
          null,
          Object.assign(
            (...args: any[]) => {
              args.at(-1)(null, { coordinators: [{ key: consumer.groupId, nodeId: 1, errorCode: 0 }] })
            },
            { version: 6 }
          )
        )
        break
      case 'ConsumerGroupHeartbeat':
        callback(
          null,
          Object.assign(
            (...args: any[]) => {
              const memberEpoch = args[3]
              const heartbeatCallback = args.at(-1)

              // Leaving the group
              if (memberEpoch === -1) {
                heartbeatCallback(null, { errorCode: 0, memberId: consumer.memberId, memberEpoch: -1, assignment: null })
                return
              }

              const error = group.heartbeatErrors.shift()
              if (error) {
                heartbeatCallback(error)
                return
              }

              heartbeatCallback(null, {
                throttleTimeMs: 0,
                errorCode: 0,
                errorMessage: null,
                memberId: consumer.memberId,
                memberEpoch: 1,
                heartbeatIntervalMs,
                // A null assignment means no change
                assignment: group.assignment ? { topicPartitions: [{ topicId, partitions: [...group.assignment] }] } : null
              })
            },
            { version: 1 }
          )
        )
        break
      case 'Fetch':
        callback(
          null,
          (
            _connection: unknown,
            _maxWaitMs: number,
            _minBytes: number,
            _maxBytes: number,
            _isolationLevel: number,
            _sessionId: number,
            _sessionEpoch: number,
            topics: FetchRequestTopic[],
            _forgottenTopicsData: unknown[],
            _rackId: string,
            fetchCallback: CallbackWithPromise<FetchResponse>
          ) => {
            const partitions = new Map<number, bigint>()
            for (const requested of topics.flatMap(topic => topic.partitions)) {
              partitions.set(requested.partition, requested.fetchOffset)
            }

            const request: FetchRequest = {
              partitions,
              respond: records => fetchCallback(null, createFetchResponse(partitions, records))
            }
            group.fetches.push(request)

            // Unless the test takes over the request, behave like an idle broker waiting for maxWaitTime
            if (!group.onFetch(request)) {
              setTimeout(() => request.respond(new Map()), 10)
            }
          }
        )
        break
      case 'OffsetCommit': {
        const send = (...args: unknown[]) => {
          const finish = args.at(-1) as CallbackWithPromise<unknown>
          if (group.onCommit) {
            group.onCommit(args.at(-2) as OffsetCommitRequestTopic[], finish)
          } else {
            finish(group.commitError, {})
          }
        }
        if (group.onCommitLookup) {
          group.onCommitLookup(() => callback(null, send))
        } else {
          callback(null, send)
        }
        break
      }
      default:
        callback(new Error(`Unexpected API ${name}`))
    }

    return true
  })

  return group
}

async function createStream (group: ReturnType<typeof createGroup>, waitForPendingCommitsOnRebalance = false, commitLinger = 0) {
  const stream = (await group.consumer.consume({
    topics: [topic],
    mode: 'committed',
    fallbackMode: 'earliest',
    autocommit: false,
    commitLinger,
    waitForPendingCommitsOnRebalance
  })) as MessagesStream<Buffer, Buffer, Buffer, Buffer>

  mockConnectionPoolGet(stream[kConnections], () => true, null, null, (_original, _broker, callback) => {
    callback(null, { instanceId: 1, send () {} } as any)
    return true
  })

  return stream
}

async function startConsuming (group: ReturnType<typeof createGroup>, waitForPendingCommitsOnRebalance: boolean = false) {
  const stream = await createStream(group, waitForPendingCommitsOnRebalance)
  const received: string[] = []
  stream.on('data', message => received.push(`p${message.partition}:${message.offset}`))

  return { stream, received }
}

// Consumes offsets 0-2 of p0, and keeps the following fetch of p0 (from offset 3) inflight
async function consumeFirstBatchAndHoldNextFetch (group: ReturnType<typeof createGroup>) {
  let held: FetchRequest | undefined

  group.onFetch = request => {
    const offset = request.partitions.get(0)

    if (offset === 0n) {
      request.respond(new Map([[0, createRecordsBatch(0n, 3)]]))
      return true
    }

    if (offset === 3n && !held) {
      held = request
      return true
    }

    return false
  }

  const { stream, received } = await startConsuming(group)

  await waitFor(() => {
    deepStrictEqual(received, ['p0:0', 'p0:1', 'p0:2'])
    strictEqual(held !== undefined, true)
  })

  group.onFetch = () => false
  return { stream, received, held: held! }
}

async function waitForAssignment (consumer: Consumer, partitions: number[]) {
  await waitFor(() => {
    deepStrictEqual(consumer.assignments, partitions.length ? [{ topic, partitions }] : [])
  })
}

// Waits for the stream to fetch p0 again after it was assigned back, and returns the requested offset
async function nextFetchOffsetOfPartition0 (group: ReturnType<typeof createGroup>, from: number) {
  let offset: bigint | undefined

  await waitFor(() => {
    offset = group.fetches.slice(from).find(request => request.partitions.has(0))?.partitions.get(0)
    strictEqual(offset !== undefined, true)
  })

  return offset
}

for (const outcome of ['commit', 'timeout', 'rejoin error']) {
  test(`revocation drains the readable buffer until ${outcome}`, t => testRevocationDrain(t, outcome))
}

async function testRevocationDrain (t: TestContext, outcome: string) {
  const group = createGroup(t, outcome === 'timeout' ? 250 : 6000)
  const { stream } = await startConsuming(group, true)
  t.after(() => stream.close())
  stream.pause()
  group.onFetch = request => {
    if (request.partitions.get(0) !== 0n) {
      return false
    }
    request.respond(new Map([[0, createRecordsBatch(0n, 2)]]))
    return true
  }
  stream.once('data', () => stream.pause())
  stream.resume()
  await waitFor(() => strictEqual(stream.readableLength, 1))

  // Two coordinator replies allow the client to see the revocation and heartbeat while draining.
  group.assignment = [1]
  await once(group.consumer, 'consumer:heartbeat:end')
  await once(group.consumer, 'consumer:heartbeat:end')
  deepStrictEqual(group.consumer.assignments, [{ topic, partitions: [0, 1] }])
  const last = stream.read()
  strictEqual(last.offset, 1n)
  if (outcome === 'commit') {
    await last.commit()
  } else if (outcome === 'rejoin error') {
    const error = new ResponseError(8, 9, { 'topics.0.partitions.0': [27, null] }, {})
    group.commitError = error
    await rejects(last.commit(), { code: error.code })
  }
  await waitForAssignment(group.consumer, [1])
  strictEqual(stream.destroyed, false)
}

test('a superseding heartbeat restarts fetches for a retained partition during the drain', async t => {
  const group = createGroup(t)
  group.onFetch = request => {
    if (request.partitions.get(0) === 0n) {
      request.respond(new Map([[0, createRecordsBatch(0n, 1)], [1, createRecordsBatch(0n, 1)]]))
      return true
    }
    return false
  }
  const { stream, received } = await startConsuming(group, true)
  t.after(() => stream.close())
  await waitFor(() => strictEqual(received.length, 2))
  group.assignment = [1]
  await waitFor(() => deepStrictEqual([...group.fetches.at(-1)!.partitions.keys()], [1]))

  group.assignment = [0]
  group.onFetch = request => {
    if (request.partitions.get(0) === 1n) {
      request.respond(new Map([[0, createRecordsBatch(1n, 1)]]))
      return true
    }
    return false
  }
  await group.consumer.commit({ offsets: [{ topic, partition: 1, offset: 1n, leaderEpoch: 0 }] })
  await waitForAssignment(group.consumer, [0])
  await waitFor(() => strictEqual(received.includes('p0:1'), true))
})

test('should fetch a partition without committed offsets from the fallback offset when it is revoked and assigned back (consumer protocol)', async t => {
  const group = createGroup(t)
  const { stream, received, held } = await consumeFirstBatchAndHoldNextFetch(group)
  t.after(() => stream.close())

  // p0 moves to another member. Only a revocation: the consumer does not refresh the stream offsets
  group.assignment = [1]
  await waitForAssignment(group.consumer, [1])

  // The fetch issued before the revocation completes afterwards: its records must be dropped
  // and it must not move the fetch position of p0
  held.respond(new Map([[0, createRecordsBatch(3n, 3)]]))

  // p0 comes back, still without committed offsets
  const fetchesBeforeReassignment = group.fetches.length
  group.assignment = [0, 1]
  await waitForAssignment(group.consumer, [0, 1])

  // Offsets 0-2 were never committed, so p0 must restart from the fallback offset
  strictEqual(await nextFetchOffsetOfPartition0(group, fetchesBeforeReassignment), 0n)
  deepStrictEqual(received.slice(0, 3), ['p0:0', 'p0:1', 'p0:2'])
  strictEqual(received.includes('p0:3'), false)
})

test('should fetch a partition without committed offsets from the fallback offset after a fenced member gets it back (consumer protocol)', async t => {
  const group = createGroup(t)
  const { stream, received, held } = await consumeFirstBatchAndHoldNextFetch(group)
  t.after(() => stream.close())

  // The member is fenced: it loses all its partitions and joins again with epoch 0.
  // Hold the new assignment until the test is done with the fenced member.
  group.assignment = null
  const fenced = once(group.consumer, 'consumer:heartbeat:error')
  group.heartbeatErrors.push(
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
        heartbeatIntervalMs,
        assignment: null
      }
    )
  )
  await fenced
  deepStrictEqual(group.consumer.assignments, [])

  held.respond(new Map([[0, createRecordsBatch(3n, 3)]]))

  // The next heartbeat assigns the same partitions back
  const fetchesBeforeReassignment = group.fetches.length
  group.assignment = [0, 1]
  await waitForAssignment(group.consumer, [0, 1])

  strictEqual(await nextFetchOffsetOfPartition0(group, fetchesBeforeReassignment), 0n)
  strictEqual(received.includes('p0:3'), false)
})

test('should not skip records of a partition which stays assigned when another partition is revoked (consumer protocol)', async t => {
  const group = createGroup(t)
  const { stream, received, held } = await consumeFirstBatchAndHoldNextFetch(group)
  t.after(() => stream.close())

  // p1 moves away while a fetch of p0 is inflight, p0 stays assigned
  group.assignment = [0]
  await waitForAssignment(group.consumer, [0])

  const fetchesAfterRevocation = group.fetches.length
  held.respond(new Map([[0, createRecordsBatch(3n, 3)]]))

  // Whatever happens to the inflight fetch, p0 continues right after the last record it delivered
  const offset = await nextFetchOffsetOfPartition0(group, fetchesAfterRevocation)
  deepStrictEqual(
    received,
    Array.from({ length: Number(offset) }, (_, i) => `p0:${i}`)
  )
})

for (const { code, keepOne, duringRetry } of [
  { code: 'STALE_MEMBER_EPOCH', keepOne: false },
  { code: 'STALE_MEMBER_EPOCH', keepOne: true },
  { code: 'NOT_COORDINATOR', keepOne: false },
  { code: 'NOT_COORDINATOR', keepOne: true },
  { code: 'NOT_COORDINATOR', keepOne: false, duringRetry: true },
  { code: 'NOT_COORDINATOR', keepOne: true, duringRetry: true }
]) {
  const timing = duringRetry ? 'during retry' : 'before error'
  const scenario = `${code}, revoke ${timing}, keep one: ${keepOne}`
  test(`process retries only continuously assigned partitions (${scenario})`, { timeout: 5000 }, async t => {
    const group = createGroup(t, 250)
    const partitions = keepOne ? [0, 1] : [0]
    const requests: number[][] = []
    const first = Promise.withResolvers<CallbackWithPromise<unknown>>()
    group.onCommit = (topics, finish) => {
      requests.push(topics[0].partitions.map(partition => partition.partitionIndex))
      if (requests.length === 1) {
        first.resolve(finish)
      } else {
        finish(null, {})
      }
    }
    group.onFetch = request => {
      group.onFetch = () => false
      request.respond(new Map(partitions.map(partition => [partition, createRecordsBatch(0n, 1)])))
      return true
    }

    // Linger until the revocation flushes both partitions in the same request.
    const stream = await createStream(group, false, 60000)
    t.after(() => stream.close())
    const processing = stream.process(() => {})
    await waitFor(() => strictEqual(stream.offsetsToCommit.size, partitions.length))
    group.assignment = [1]
    const finish = await first.promise
    const flushed = once(stream, 'autocommit')
    const { apiCode } = new ProtocolError(code)
    const error = new ResponseError(8, 9, { 'topics.0.partitions.0': [apiCode, null] }, {})
    let retries = 0
    group.consumer.on('client:performWithRetry:retry', operation => {
      if (operation === 'commit') retries++
    })

    let resume = () => finish(error)
    if (duringRetry) {
      // Hold the retry at API lookup until p0 has been revoked and assigned back.
      const lookup = Promise.withResolvers<() => void>()
      group.onCommitLookup = lookup.resolve
      finish(error)
      resume = await lookup.promise
    }

    await waitForAssignment(group.consumer, [1])
    group.assignment = [0, 1]
    await waitForAssignment(group.consumer, [0, 1])
    resume()

    const [result] = await flushed
    strictEqual(retries, code === 'NOT_COORDINATOR' && (keepOne || duringRetry) ? 1 : 0)
    strictEqual(result, keepOne ? null : error)
    deepStrictEqual(requests, keepOne ? [[0, 1], [1]] : [[0]])
    strictEqual(stream.destroyed, false)
    await stream.close()
    await processing
  })
}
