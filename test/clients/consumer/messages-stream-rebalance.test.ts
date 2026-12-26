import { deepStrictEqual, ok, rejects, strictEqual } from 'node:assert'
import { EventEmitter, once } from 'node:events'
import { test, type TestContext } from 'node:test'
import { setImmediate as nextTurn } from 'node:timers/promises'
import type { CallbackWithPromise } from '../../../src/apis/callbacks.ts'
import type { FetchRequestTopic, FetchResponse } from '../../../src/apis/consumer/fetch-v17.ts'
import { IS_CONTROL, IS_TRANSACTIONAL, type Message, type RecordsBatch } from '../../../src/protocol/records.ts'
import type { ConsumeOptions } from '../../../src/clients/consumer/types.ts'
import { kConnections, kCreateConnectionPool, kGetApi, kOptions, kPrometheus } from '../../../src/clients/base/base.ts'
import {
  type Connection,
  type Consumer,
  FetchIsolationLevels,
  ListOffsetTimestamps,
  MessagesStream,
  MessagesStreamFallbackModes,
  MessagesStreamModes,
  MultipleErrors,
  NetworkError,
  type OffsetRecoveredEvent,
  ProtocolError,
  ResponseError
} from '../../../src/index.ts'
import { kAutocommit, kForgetRevokedPartitions, kGetFetchNode, kRefreshOffsetsAndFetch, kTopicDeleted } from '../../../src/symbols.ts'
import { createConsumer, mockConnectionPoolGet, mockMetadata, mockMethod } from '../../helpers.ts'

const topic = 'test-topic'
const topicId = 'test-topic-id'

function createMetadata (replicas = [1, 2]) {
  return {
    brokers: new Map([
      [1, { nodeId: 1, host: 'broker-1', port: 9092, rack: 'rack-a' }],
      [2, { nodeId: 2, host: 'broker-2', port: 9092, rack: 'rack-b' }]
    ]),
    topics: new Map([
      [
        topic,
        {
          id: topicId,
          partitions: [
            {
              leader: 1,
              leaderEpoch: 0,
              replicas,
              isr: replicas,
              offlineReplicas: []
            }
          ],
          partitionsCount: 1,
          lastUpdate: Date.now()
        }
      ]
    ])
  }
}

function createFetchResponse (preferredReadReplica: number): FetchResponse {
  return {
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
            preferredReadReplica,
            records: []
          }
        ]
      }
    ]
  }
}

function createRecordsBatch (firstOffset: bigint, values: string[]): RecordsBatch {
  return {
    firstOffset,
    length: 0,
    partitionLeaderEpoch: 0,
    magic: 2,
    crc: 0,
    attributes: 0,
    lastOffsetDelta: values.length - 1,
    firstTimestamp: 0n,
    maxTimestamp: 0n,
    producerId: -1n,
    producerEpoch: -1,
    firstSequence: 0,
    records: values.map((value, i) => {
      return {
        length: 0,
        attributes: 0,
        timestampDelta: 0n,
        offsetDelta: i,
        key: Buffer.from(`key-${i}`),
        value: Buffer.from(value),
        headers: []
      }
    })
  }
}

// Wraps a real `Consumer` so `MessagesStream` exercises the production
// rack-aware routing logic without a live cluster. Only network-facing methods
// are mocked using the standard test helpers.
function createConsumerMock (
  t: TestContext,
  fetch: (options: any, callback: CallbackWithPromise<FetchResponse>) => void,
  initialMetadata: ReturnType<typeof createMetadata> = createMetadata()
): Consumer {
  const consumer = createConsumer(t, { retryDelay: 0 })

  consumer.assignments = [{ topic, partitions: [0] }]
  consumer.topics.track(topic)
  consumer.memberId = 'test-member'
  consumer.generationId = 1

  let testMetadata = initialMetadata
  Object.defineProperty(consumer, 'testMetadata', {
    configurable: true,
    get: () => testMetadata,
    set: value => {
      testMetadata = value
    }
  })

  mockMetadata(consumer, () => true, null, null, (_original, _options, callback: CallbackWithPromise<any>) => {
    callback(null, testMetadata)
    return true
  })

  mockMethod(consumer, 'listOffsets', () => true, null, null, (_original, _options, callback: CallbackWithPromise<any>) => {
    callback(null, new Map([[topic, [0n]]]))
    return true
  })

  mockMethod(consumer, kGetApi, () => true, null, null, (_original, _name, callback: CallbackWithPromise<any>) => {
    const api = (
      connection: { instanceId: number },
      _maxWaitMs: number,
      _minBytes: number,
      _maxBytes: number,
      _isolationLevel: number,
      sessionId: number,
      sessionEpoch: number,
      topics: FetchRequestTopic[],
      _forgottenTopicsData: unknown[],
      _rackId: string,
      callback: CallbackWithPromise<FetchResponse>
    ) => {
      fetch({ node: connection.instanceId, topics, sessionId, sessionEpoch }, callback)
    }

    callback(null, api)

    return true
  })

  return consumer
}

function createStream (
  consumer: Consumer,
  options: Partial<ConsumeOptions<Buffer, Buffer, Buffer, Buffer>> = {}
): MessagesStream<Buffer, Buffer, Buffer, Buffer> {
  const stream = new MessagesStream(consumer, {
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    fallbackMode: MessagesStreamFallbackModes.EARLIEST,
    maxWaitTime: 1000,
    maxBytes: 1024,
    autocommit: false,
    ...options
  })

  mockConnectionPoolGet(stream[kConnections], () => true, null, null, (_original, broker, callback) => {
    callback(null, { instanceId: (broker as { nodeId: number }).nodeId, send () {} } as any)
    return true
  })

  return stream
}

function transactionalBatch (offset: bigint, producerId = 5n): RecordsBatch {
  return { ...createRecordsBatch(offset, [`value-${offset}`]), attributes: IS_TRANSACTIONAL, producerId }
}

function abortMarker (offset: bigint, producerId = 5n): RecordsBatch {
  const batch = transactionalBatch(offset, producerId)
  batch.attributes |= IS_CONTROL
  batch.records[0].key = Buffer.from([0, 0, 0, 0])
  return batch
}

test('should advance past aborted-only fetch responses in READ_COMMITTED', { timeout: 5_000 }, async t => {
  const offsets: bigint[] = []
  const received: string[] = []
  const consumer = createConsumerMock(t, (options, callback) => {
    const offset = options.topics[0].partitions[0].fetchOffset
    offsets.push(offset)
    // Bound retries as well as time, so a regression cannot spin on nextTick forever.
    if (offsets.length > 5) {
      callback(new Error('Consumer did not advance past aborted records'))
      return
    }
    if (offset >= 4n) {
      return
    }
    const response = createFetchResponse(-1)
    const partition = response.responses[0].partitions[0]
    partition.abortedTransactions = offset < 3n ? [{ producerId: 5n, firstOffset: 0n }] : []
    partition.records = [
      offset < 2n ? transactionalBatch(offset) : offset === 2n ? abortMarker(offset) : transactionalBatch(offset)
    ]
    callback(null, response)
  })
  const stream = createStream(consumer)
  t.after(() => stream.destroy())

  for await (const message of stream) {
    received.push(message.value.toString())
    if (message.offset === 3n) {
      break
    }
  }

  deepStrictEqual(received, ['value-3'])
  deepStrictEqual(offsets.slice(0, 4), [0n, 1n, 2n, 3n])
  strictEqual(stream.offsetsToFetch.get(`${topic}:0`), 4n)
})

for (const isolationLevel of [FetchIsolationLevels.READ_COMMITTED, FetchIsolationLevels.READ_UNCOMMITTED]) {
  test(`fetch should filter aborted transactions and preserve batch offsets at isolation level ${isolationLevel}`, async t => {
    const consumer = createConsumerMock(t, (_options, callback) => {
      const response = createFetchResponse(-1)
      const partition = response.responses[0].partitions[0]
      // Deliberately unsorted, with two aborted transactions from the same producer.
      partition.abortedTransactions = [
        { producerId: 5n, firstOffset: 5n },
        { producerId: 6n, firstOffset: 1n },
        { producerId: 5n, firstOffset: 0n },
        { producerId: 7n, firstOffset: 11n }
      ]
      const nonTransactional = createRecordsBatch(2n, ['non-transactional'])
      nonTransactional.producerId = 5n
      // Compaction can leave a batch base offset before the transaction's first offset.
      const compacted = transactionalBatch(10n, 7n)
      compacted.lastOffsetDelta = 3
      compacted.records[0].offsetDelta = 3
      partition.records = [
        transactionalBatch(0n),
        transactionalBatch(1n, 6n),
        nonTransactional,
        abortMarker(3n),
        transactionalBatch(4n),
        transactionalBatch(5n),
        abortMarker(6n),
        transactionalBatch(7n),
        transactionalBatch(8n, 6n), // Its abort marker is in a later response.
        abortMarker(9n, 99n), // No matching aborted transaction (#391).
        compacted
      ]
      response.responses[0].partitions.push({
        ...partition,
        partitionIndex: 1,
        abortedTransactions: [],
        records: [transactionalBatch(0n)]
      })
      callback(null, response)
    })
    const pool = consumer[kCreateConnectionPool]()
    t.after(() => pool.close())
    mockConnectionPoolGet(pool, () => true, null, null, (_original, _broker, callback) => {
      callback(null, { instanceId: 1, send () {} } as any)
      return true
    })

    const response = await consumer.fetch({
      node: 1,
      connectionPool: pool,
      isolationLevel,
      topics: [
        {
          topicId,
          partitions: [
            { partition: 0, fetchOffset: 0n, currentLeaderEpoch: -1, lastFetchedEpoch: -1, partitionMaxBytes: 1024 }
          ]
        }
      ]
    })
    const batches = response.responses[0].partitions[0].records!
    deepStrictEqual(
      batches.map(batch => batch.firstOffset),
      [0n, 1n, 2n, 3n, 4n, 5n, 6n, 7n, 8n, 9n, 10n]
    )
    deepStrictEqual(
      batches.map(batch => batch.records.length),
      isolationLevel === FetchIsolationLevels.READ_COMMITTED ? [0, 0, 1, 1, 1, 0, 1, 1, 0, 1, 0] : Array(11).fill(1)
    )
    strictEqual(batches[10].firstOffset + BigInt(batches[10].lastOffsetDelta) + 1n, 14n)
    strictEqual(response.responses[0].partitions[1].records![0].records.length, 1)
  })
}

test('partial fetch errors preserve session epochs and filter aborted records', async t => {
  const consumer = createConsumerMock(t, (options, callback) => {
    const response = createFetchResponse(-1)
    response.sessionId = 42
    const partition = response.responses[0].partitions[0]
    partition.abortedTransactions = [{ producerId: 5n, firstOffset: 0n }]
    partition.records = [transactionalBatch(0n), abortMarker(1n)]
    response.responses[0].partitions.push({
      ...partition, partitionIndex: 1, errorCode: -1, records: []
    })
    if (options.sessionId === 42) {
      strictEqual(options.sessionEpoch, 1)
    } else {
      strictEqual(options.sessionId, 0)
    }
    callback(new ResponseError(1, 17, { '/responses/0/partitions/1': [-1, null] }, response))
  })
  const pool = consumer[kCreateConnectionPool]()
  t.after(() => pool.close())
  mockConnectionPoolGet(pool, () => true, null, null, (_original, _broker, callback) => {
    callback(null, { instanceId: 1, send () {} } as any)
    return true
  })
  for (let i = 0; i < 2; i++) {
    await new Promise<void>((resolve, reject) => {
      consumer.fetch({
        node: 1,
        connectionPool: pool,
        isolationLevel: FetchIsolationLevels.READ_COMMITTED,
        topics: [{
          topicId,
          partitions: [
            { partition: 0, fetchOffset: 0n, currentLeaderEpoch: -1, lastFetchedEpoch: -1, partitionMaxBytes: 1024 }
          ]
        }]
      }, (error, response) => {
        try {
          strictEqual(error instanceof ResponseError, true)
          strictEqual(response!.responses[0].partitions[0].records![0].records.length, 0)
          resolve()
        } catch (error) {
          reject(error)
        }
      })
    })
  }
})

for (const records of [undefined, []]) {
  test(`should invalidate cached leader epochs after fenced fetches with ${records ? 'empty' : 'absent'} records`, async t => {
    const metadata = createMetadata()
    const epochs: number[] = []
    const completed = Promise.withResolvers<void>()
    let received = 0
    let disconnects = 0

    const consumer = createConsumerMock(
      t,
      (options, callback) => {
        const partition = options.topics[0].partitions[0]
        epochs.push(partition.currentLeaderEpoch)
        strictEqual(partition.lastFetchedEpoch, partition.currentLeaderEpoch)
        strictEqual(partition.fetchOffset, epochs.length === 1 ? 0n : 1n)

        if (epochs.length === 6) {
          completed.resolve()
          return
        }

        const response = createFetchResponse(-1)
        if (epochs.length === 1) {
          response.responses[0].partitions[0].records = [createRecordsBatch(0n, ['initial'])]
        } else if (epochs.length === 2) {
          // Refresh metadata during the retry without disconnecting or producing new records.
          metadata.topics.get(topic)!.partitions[0].leaderEpoch = 1
          callback(new ResponseError(1, 17, { '': [74, null] }, response))
          return
        } else {
          response.responses[0].partitions[0].records = records
        }

        callback(null, response)
      },
      metadata
    )
    consumer.on('client:broker:disconnect', () => {
      disconnects++
    })
    const stream = createStream(consumer)
    t.after(() => stream.destroy())
    stream.on('data', () => {
      received++
    })

    await completed.promise

    // The retry and subsequent empty polls must not reuse the cached fenced epoch.
    deepStrictEqual(epochs, [-1, 0, -1, -1, -1, -1])
    strictEqual(received, 1)
    strictEqual(disconnects, 0)
  })
}

for (const idle of [true, false]) {
  test(`should ${idle ? 'keep' : 'invalidate'} cached leader epochs on ${idle ? 'idle' : 'regular'} broker disconnects`, async t => {
    const epochs: number[] = []
    const completed = Promise.withResolvers<void>()

    const consumer = createConsumerMock(t, (options, callback) => {
      epochs.push(options.topics[0].partitions[0].currentLeaderEpoch)

      if (epochs.length === 3) {
        completed.resolve()
        return
      }

      const response = createFetchResponse(-1)
      if (epochs.length === 1) {
        response.responses[0].partitions[0].records = [createRecordsBatch(0n, ['initial'])]
      } else {
        const payload = { broker: { host: 'broker-2', port: 9092 }, connection: {} as unknown as Connection }
        consumer.emit('client:broker:disconnect', idle ? { ...payload, reason: 'idle' } : payload)
      }

      callback(null, response)
    })
    const stream = createStream(consumer)
    t.after(() => stream.destroy())
    stream.on('data', () => {})

    await completed.promise

    deepStrictEqual(epochs, [-1, 0, idle ? 0 : -1])
  })
}

test('should not fetch while offsets are refreshing after a group rejoin', async () => {
  // Minimal in-memory consumer mock used to isolate MessagesStream scheduling logic
  // from real network/Kafka interactions.
  const consumer = new EventEmitter() as any

  // Runtime state expected by MessagesStream internals.
  consumer.assignments = [{ topic: 'test-topic', partitions: [0] }]
  consumer.topics = { current: ['test-topic'] }
  consumer.groupId = 'test-group'
  consumer.memberId = 'test-member'
  consumer.generationId = 1
  consumer.coordinatorId = 1
  consumer[kGetFetchNode] = (metadata: any, topic: string, partition: number) => {
    return metadata.topics.get(topic).partitions[partition].leader
  }

  // Test-only counters/flags to observe sequencing.
  consumer.metadataCalls = 0
  consumer.delayNextCommittedOffsets = false
  consumer.onDelayedCommittedOffsets = null

  // Metrics are not relevant for this unit test.
  consumer[kPrometheus] = undefined

  // MessagesStream creates a dedicated pool per stream and closes it on destroy.
  // We provide the smallest possible compatible implementation.
  consumer[kCreateConnectionPool] = () => {
    return {
      close (callback: CallbackWithPromise<void>) {
        callback(null)
      }
    }
  }

  // metadata() is called by #fetch before building fetch requests.
  // We count invocations to verify that fetch is blocked while offsets refresh is inflight.
  consumer.metadata = (_: object, callback: CallbackWithPromise<any>) => {
    consumer.metadataCalls++

    callback(null, {
      topics: new Map([['test-topic', { id: 'test-topic-id', partitions: [{ leader: 1, leaderEpoch: 0 }] }]])
    })
  }

  // Earliest/latest offsets are not the focus here; any valid map is enough.
  consumer.listOffsets = (_: object, callback: CallbackWithPromise<any>) => {
    callback(null, new Map([['test-topic', [0n]]]))
  }

  // This method is the important one for the race.
  // We deliberately delay one call to keep #refreshOffsets inflight and then
  // check that #fetch does not proceed during that window.
  consumer.listCommittedOffsets = (_: object, callback: CallbackWithPromise<any>) => {
    if (consumer.delayNextCommittedOffsets) {
      consumer.delayNextCommittedOffsets = false

      // Signal that the delayed refresh has started and we are in the critical window.
      consumer.onDelayedCommittedOffsets?.()

      // Resolve later so the test can attempt a read while refresh is still running.
      setTimeout(() => callback(null, new Map([['test-topic', [10n]]])), 50)
      return
    }

    callback(null, new Map([['test-topic', [10n]]]))
  }

  // Keep fetch pending forever to avoid follow-up fetch loops that would add noise
  // to metadataCalls and make the assertion timing less deterministic.
  consumer.fetch = (_: object, _callback: CallbackWithPromise<any>) => {
    // Intentionally left pending to avoid scheduling follow-up fetches
  }

  const stream = new MessagesStream(consumer, {
    topics: ['test-topic'],
    mode: MessagesStreamModes.COMMITTED,
    fallbackMode: MessagesStreamFallbackModes.EARLIEST,
    maxWaitTime: 1000,
    maxBytes: 1024,
    autocommit: false
  })

  // Kick off one normal read cycle so we can capture a baseline metadata count.
  stream.resume()
  await new Promise(resolve => setTimeout(resolve, 10))
  stream.pause()

  const baselineMetadataCalls = consumer.metadataCalls

  // Promise that resolves exactly when the delayed committed-offset refresh begins.
  const refreshStarted = new Promise<void>(resolve => {
    consumer.onDelayedCommittedOffsets = resolve
  })

  // Simulate rebalance/join event. This should trigger #refreshOffsets first.
  consumer.delayNextCommittedOffsets = true
  consumer.emit('consumer:group:join')

  // Wait until refresh is definitely inflight.
  await refreshStarted

  // Try to read while refresh is still running.
  // The regression would call metadata() here (fetch not gated by refresh).
  stream.resume()
  await new Promise(resolve => setTimeout(resolve, 10))

  // No new metadata call means fetch remained blocked while refresh was inflight.
  strictEqual(consumer.metadataCalls, baselineMetadataCalls)

  // After delayed refresh finishes, fetch should resume and metadata should increase.
  await new Promise(resolve => setTimeout(resolve, 70))

  strictEqual(consumer.metadataCalls > baselineMetadataCalls, true)

  stream.destroy()
})

function createOffsetRefreshConsumerMock () {
  const consumer = new EventEmitter() as any

  consumer.assignments = [{ topic: 'test-topic', partitions: [0] }]
  consumer.topics = { current: ['test-topic'] }
  consumer.groupId = 'test-group'
  consumer.memberId = 'test-member'
  consumer.generationId = 1
  consumer.coordinatorId = 1
  consumer[kPrometheus] = undefined
  consumer[kGetFetchNode] = (metadata: any, topicName: string, partition: number) => {
    return metadata.topics.get(topicName).partitions[partition].leader
  }
  consumer[kCreateConnectionPool] = () => {
    return {
      close (callback: CallbackWithPromise<void>) {
        callback(null)
      }
    }
  }
  consumer.metadata = (_: object, callback: CallbackWithPromise<any>) => {
    callback(null, {
      topics: new Map([['test-topic', { id: 'test-topic-id', partitions: [{ leader: 1, leaderEpoch: 0 }] }]])
    })
  }
  consumer.listOffsets = (_: object, callback: CallbackWithPromise<any>) => {
    callback(null, new Map([['test-topic', [0n]]]))
  }
  consumer.listCommittedOffsets = (_: object, callback: CallbackWithPromise<any>) => {
    callback(null, new Map([['test-topic', [10n]]]))
  }
  consumer.fetch = (_: object, _callback: CallbackWithPromise<any>) => {}

  return consumer
}

const committedStreamOptions = {
  topics: ['test-topic'],
  mode: MessagesStreamModes.COMMITTED,
  fallbackMode: MessagesStreamFallbackModes.EARLIEST,
  maxWaitTime: 1000,
  maxBytes: 1024,
  autocommit: false
}

test('should rerun offset refresh when a group join arrives while a refresh is inflight', { timeout: 5_000 }, async () => {
  const consumer = createOffsetRefreshConsumerMock()
  let committedCalls = 0
  let resolveSecondCommittedStarted!: () => void
  const secondCommittedStarted = new Promise<void>(resolve => {
    resolveSecondCommittedStarted = resolve
  })
  let resolveThirdCommitted!: () => void
  const thirdCommitted = new Promise<void>(resolve => {
    resolveThirdCommitted = resolve
  })

  consumer.listCommittedOffsets = (_: object, callback: CallbackWithPromise<any>) => {
    committedCalls++

    if (committedCalls === 2) {
      resolveSecondCommittedStarted()
      setTimeout(() => callback(null, new Map([['test-topic', [10n]]])), 50)
      return
    }

    callback(null, new Map([['test-topic', [committedCalls === 3 ? 20n : 10n]]]))

    if (committedCalls === 3) {
      resolveThirdCommitted()
    }
  }

  const stream = new MessagesStream(consumer, committedStreamOptions)
  const constructed = new Promise<void>(resolve => stream.once('offsets', resolve))
  stream.resume()
  await constructed

  strictEqual(committedCalls, 1)

  consumer.emit('consumer:group:join')
  await secondCommittedStarted
  consumer.emit('consumer:group:join')
  await thirdCommitted

  strictEqual(committedCalls, 3)
  strictEqual(stream.offsetsToFetch.get('test-topic:0'), 20n)

  stream.destroy()
})

test('should not seed fallback offsets when committed mode has no assignments yet', async () => {
  const consumer = createOffsetRefreshConsumerMock()
  consumer.assignments = undefined
  let committedCalls = 0

  consumer.listOffsets = (_: object, callback: CallbackWithPromise<any>) => {
    callback(null, new Map([['test-topic', [0n, 0n]]]))
  }
  consumer.listCommittedOffsets = (_: object, callback: CallbackWithPromise<any>) => {
    committedCalls++
    callback(null, new Map([['test-topic', [42n]]]))
  }

  const stream = new MessagesStream(consumer, committedStreamOptions)

  const initialOffsets = new Promise<void>(resolve => stream.once('offsets', resolve))
  stream.resume()
  await initialOffsets

  strictEqual(committedCalls, 0)
  strictEqual(stream.offsetsToFetch.size, 0)

  const refreshedOffsets = new Promise<void>(resolve => stream.once('offsets', resolve))
  consumer.assignments = [{ topic: 'test-topic', partitions: [0] }]
  consumer.emit('consumer:group:join')
  await refreshedOffsets

  strictEqual(committedCalls, 1)
  strictEqual(stream.offsetsToFetch.get('test-topic:0'), 42n)

  stream.destroy()
})

test('should drain a pending offset refresh scheduled during stream construction', { timeout: 5_000 }, async () => {
  const consumer = createOffsetRefreshConsumerMock()
  consumer.assignments = undefined

  let listOffsetsCalls = 0
  let resolveFirstListOffsetsStarted!: () => void
  const firstListOffsetsStarted = new Promise<void>(resolve => {
    resolveFirstListOffsetsStarted = resolve
  })
  let resolveSecondCommitted!: () => void
  const secondCommitted = new Promise<void>(resolve => {
    resolveSecondCommitted = resolve
  })
  let committedCalls = 0

  consumer.listOffsets = (_: object, callback: CallbackWithPromise<any>) => {
    listOffsetsCalls++

    if (listOffsetsCalls === 1) {
      resolveFirstListOffsetsStarted()
      setTimeout(() => callback(null, new Map([['test-topic', [0n]]])), 50)
      return
    }

    callback(null, new Map([['test-topic', [0n]]]))
  }
  consumer.listCommittedOffsets = (_: object, callback: CallbackWithPromise<any>) => {
    committedCalls++
    callback(null, new Map([['test-topic', [42n]]]))

    if (committedCalls === 2) {
      resolveSecondCommitted()
    }
  }

  const stream = new MessagesStream(consumer, committedStreamOptions)
  stream.resume()
  await firstListOffsetsStarted

  consumer.assignments = [{ topic: 'test-topic', partitions: [0] }]
  consumer.emit('consumer:group:join')
  await secondCommitted

  strictEqual(committedCalls, 2)
  strictEqual(stream.offsetsToFetch.get('test-topic:0'), 42n)

  stream.destroy()
})

for (const releaseBeforeRebalance of [true, false]) {
  test(`should retain the committed rewind when a fetch completes ${releaseBeforeRebalance ? 'before' : 'after'} a rebalance`, { timeout: 5_000 }, async () => {
    const consumer = createOffsetRefreshConsumerMock()
    let committed = 10n
    consumer.listCommittedOffsets = (_: object, callback: CallbackWithPromise<any>) => {
      callback(null, new Map([[topic, [committed]]]))
    }

    let releaseFetch!: () => void
    const firstFetch = new Promise<void>(resolve => {
      consumer.fetch = (_: object, callback: CallbackWithPromise<FetchResponse>) => {
        releaseFetch = () => {
          const response = createFetchResponse(-1)
          response.responses[0].partitions[0].records = [createRecordsBatch(10n, ['old-record'])]
          callback(null, response)
        }
        resolve()
      }
    })

    const stream = new MessagesStream(consumer, committedStreamOptions)
    const received: Array<{ offset: bigint; generation: number }> = []
    stream.on('data', message => {
      received.push({ offset: message.offset, generation: (message.metadata.consumer as { generationId: number }).generationId })
    })
    stream.on('error', error => { throw error })
    await firstFetch
    stream.pause()

    if (releaseBeforeRebalance) {
      releaseFetch()
      strictEqual(stream.offsetsToFetch.get(`${topic}:0`), 11n)
    }

    committed = 0n
    consumer.generationId = 2
    const restored = new Promise<void>(resolve => stream.once('offsets', resolve))
    consumer.emit('consumer:group:join')
    await restored
    strictEqual(stream.offsetsToFetch.get(`${topic}:0`), 0n)

    if (!releaseBeforeRebalance) {
      releaseFetch()
      strictEqual(stream.offsetsToFetch.get(`${topic}:0`), 0n)
    }

    let requestedOffset!: bigint
    const replayRequest = new Promise<void>(resolve => {
      let replayed = false
      consumer.fetch = (options: { topics: FetchRequestTopic[] }, callback: CallbackWithPromise<FetchResponse>) => {
        if (replayed) return
        replayed = true
        requestedOffset = options.topics[0].partitions[0].fetchOffset
        const response = createFetchResponse(-1)
        response.responses[0].partitions[0].records = [createRecordsBatch(0n, ['replayed-record'])]
        callback(null, response)
        resolve()
      }
    })
    const replayDelivered = new Promise<void>(resolve => {
      stream.on('data', message => {
        if (message.offset === 0n) resolve()
      })
    })
    stream.resume()
    await replayRequest
    await replayDelivered

    strictEqual(requestedOffset, 0n)
    strictEqual(received.some(message => message.offset === 0n && message.generation === 2), true)
    if (!releaseBeforeRebalance) {
      strictEqual(received.some(message => message.offset === 10n), false)
    }
    stream.destroy()
  })
}

function createKeptPositionStream () {
  const consumer = createOffsetRefreshConsumerMock()
  consumer.listCommittedOffsets = (_: object, callback: CallbackWithPromise<any>) => {
    callback(null, new Map([[topic, [10n]]]))
  }

  let releaseFetch!: () => void
  const firstFetch = new Promise<void>(resolve => {
    consumer.fetch = (_: object, callback: CallbackWithPromise<FetchResponse>) => {
      releaseFetch = () => {
        const response = createFetchResponse(-1)
        response.responses[0].partitions[0].records = [createRecordsBatch(10n, ['record-10'])]
        callback(null, response)
      }
      resolve()
    }
  })

  const stream = new MessagesStream(consumer, { ...committedStreamOptions, keepPositionsOnRebalance: true })
  const received: bigint[] = []
  stream.on('data', message => {
    received.push(message.offset)
  })
  stream.on('error', error => {
    throw error
  })

  return { consumer, stream, received, firstFetch, release: () => releaseFetch() }
}

for (const trigger of ['a group join', 'an assignment change'] as const) {
  test(`keepPositionsOnRebalance should keep the position of a kept partition on ${trigger}`, { timeout: 5_000 }, async () => {
    const { consumer, stream, received, firstFetch, release } = createKeptPositionStream()
    await firstFetch
    stream.pause()
    release()
    strictEqual(stream.offsetsToFetch.get(`${topic}:0`), 11n)

    consumer.generationId = 2
    const restored = new Promise<void>(resolve => stream.once('offsets', resolve))
    if (trigger === 'a group join') {
      consumer.emit('consumer:group:join')
    } else {
      stream[kRefreshOffsetsAndFetch]()
    }
    await restored

    // The committed offset is still 10, but record 10 was already delivered
    strictEqual(stream.offsetsToFetch.get(`${topic}:0`), 11n)
    strictEqual(stream.offsetsCommitted.get(`${topic}:0`), 10n)

    const nextRequest = new Promise<bigint>(resolve => {
      consumer.fetch = (options: { topics: FetchRequestTopic[] }) => {
        resolve(options.topics[0].partitions[0].fetchOffset)
      }
    })
    stream.resume()
    strictEqual(await nextRequest, 11n)
    deepStrictEqual(received, [10n])
    stream.destroy()
  })
}

test('keepPositionsOnRebalance should restore the committed offset of a partition assigned back after a revocation', { timeout: 5_000 }, async () => {
  const { consumer, stream, firstFetch, release } = createKeptPositionStream()
  await firstFetch
  stream.pause()
  release()
  strictEqual(stream.offsetsToFetch.get(`${topic}:0`), 11n)

  consumer.assignments = []
  stream[kForgetRevokedPartitions]()
  strictEqual(stream.offsetsToFetch.has(`${topic}:0`), false)

  consumer.assignments = [{ topic, partitions: [0] }]
  consumer.generationId = 2
  const restored = new Promise<void>(resolve => stream.once('offsets', resolve))
  consumer.emit('consumer:group:join')
  await restored

  strictEqual(stream.offsetsToFetch.get(`${topic}:0`), 10n)
  strictEqual(stream.offsetsCommitted.get(`${topic}:0`), 10n)
  stream.destroy()
})

test('should discard a fetch still in deserialization when offsets are restored', { timeout: 5_000 }, async () => {
  const consumer = createOffsetRefreshConsumerMock()
  let committed = 10n
  consumer.listCommittedOffsets = (_: object, callback: CallbackWithPromise<any>) => {
    callback(null, new Map([[topic, [committed]]]))
  }
  consumer.fetch = (_: object, callback: CallbackWithPromise<FetchResponse>) => {
    const response = createFetchResponse(-1)
    response.responses[0].partitions[0].records = [createRecordsBatch(10n, ['old-record'])]
    callback(null, response)
  }

  let finishHook!: () => void
  const hookStarted = new Promise<void>(resolve => {
    finishHook = resolve
  })
  let releaseHook!: () => void
  let held = false
  const stream = new MessagesStream(consumer, {
    ...committedStreamOptions,
    beforeDeserialization (_data, _type, _message, callback) {
      if (!held) {
        held = true
        releaseHook = () => callback(null)
        finishHook()
        return
      }
      callback(null)
    }
  })
  const received: bigint[] = []
  stream.on('data', message => received.push(message.offset))
  stream.on('error', error => { throw error })
  stream.resume()
  await hookStarted
  stream.pause()

  committed = 0n
  const restored = new Promise<void>(resolve => stream.once('offsets', resolve))
  consumer.emit('consumer:group:join')
  await restored
  releaseHook()

  // Let the remaining hooks finish without allowing stale records into the stream.
  await new Promise<void>(resolve => setImmediate(resolve))
  strictEqual(stream.offsetsToFetch.get(`${topic}:0`), 0n)
  strictEqual(received.length, 0)
  stream.destroy()
})

test('should ignore data for partitions which were not part of the fetch request', async t => {
  const fetchedOffsets: bigint[] = []
  let resolveSecondFetch!: () => void
  const secondFetch = new Promise<void>(resolve => {
    resolveSecondFetch = resolve
  })

  // The topic has two partitions led by the same broker, but only partition 0 is assigned:
  // partition 1 simulates data lingering in the broker incremental fetch session after a rebalance
  const metadata = createMetadata()
  metadata.topics.get(topic)!.partitions.push({
    leader: 1,
    leaderEpoch: 0,
    replicas: [1, 2],
    isr: [1, 2],
    offlineReplicas: []
  })
  metadata.topics.get(topic)!.partitionsCount = 2

  const consumer = createConsumerMock(
    t,
    (options, callback) => {
      fetchedOffsets.push(options.topics[0].partitions[0].fetchOffset)

      if (fetchedOffsets.length === 1) {
        const response = createFetchResponse(-1)
        response.responses[0].partitions[0].records = [createRecordsBatch(0n, ['requested-0', 'requested-1'])]
        response.responses[0].partitions.push({
          partitionIndex: 1,
          errorCode: 0,
          highWatermark: 100n,
          lastStableOffset: 100n,
          logStartOffset: 0n,
          divergingEpoch: { epoch: -1, endOffset: -1n },
          currentLeader: { leaderId: -1, leaderEpoch: -1 },
          snapshotId: { endOffset: -1n, epoch: -1 },
          abortedTransactions: [],
          preferredReadReplica: -1,
          records: [createRecordsBatch(40n, ['stale-0', 'stale-1'])]
        })

        callback(null, response)
        return
      }

      resolveSecondFetch()
    },
    metadata
  )

  const stream = createStream(consumer)
  const messages: { partition: number; value: Buffer }[] = []
  stream.on('data', message => {
    messages.push(message)
  })

  await secondFetch

  strictEqual(messages.length, 2)
  strictEqual(
    messages.every(message => message.partition === 0),
    true
  )
  strictEqual(stream.offsetsToFetch.get(`${topic}:1`), undefined)
  strictEqual(fetchedOffsets[1], 2n)

  stream.destroy()
})

function createOutOfRangeError (): ResponseError {
  const response = createFetchResponse(-1)
  const partition = response.responses[0].partitions[0]
  partition.errorCode = 1
  partition.logStartOffset = 5n
  partition.highWatermark = 10n

  return new ResponseError(1, 17, { '/responses/0/partitions/0': [1, null] }, response)
}

test('should reset the offset when a fetch retry returns OFFSET_OUT_OF_RANGE', async t => {
  const error = new MultipleErrors('fetch failed 2 times.', [
    new NetworkError('Connection closed'),
    createOutOfRangeError()
  ])
  const recovered = Promise.withResolvers<bigint>()
  let first = true
  const consumer = createConsumerMock(t, (options, callback) => {
    if (first) {
      first = false
      callback(error)
      return
    }

    recovered.resolve(options.topics[0].partitions[0].fetchOffset)
  })

  const stream = createStream(consumer)
  const events: OffsetRecoveredEvent[] = []
  stream.on('offsetRecovered', event => events.push(event))
  stream.once('error', recovered.reject)
  stream.resume()
  strictEqual(await recovered.promise, 5n)
  deepStrictEqual(events, [{ topic, partition: 0, previousOffset: 0n, newOffset: 5n, fallbackMode: 'earliest' }])
  stream.destroy()
})

test('should report both latest offsets after recovery and before offsets', async t => {
  const metadata = createMetadata()
  const info = metadata.topics.get(topic)!
  info.partitions.push({ ...info.partitions[0] })
  info.partitionsCount = 2
  const response = createFetchResponse(-1)
  const partitions = response.responses[0].partitions
  partitions[0].errorCode = 1
  partitions[0].highWatermark = 10n
  partitions.push({ ...partitions[0], partitionIndex: 1, highWatermark: 20n })

  const events: (OffsetRecoveredEvent | 'offsets')[] = []
  const retried = Promise.withResolvers<void>()
  let first = true
  const consumer = createConsumerMock(
    t,
    (_options, callback) => {
      if (!first) {
        retried.resolve()
        return
      }

      first = false
      deepStrictEqual(events, ['offsets'])
      callback(
        new ResponseError(
          1,
          17,
          { '/responses/0/partitions/0': [1, null], '/responses/0/partitions/1': [1, null] },
          response
        )
      )
    },
    metadata
  )
  consumer.assignments = [{ topic, partitions: [0, 1] }]
  t.mock.method(consumer, 'listOffsets', (_options: unknown, callback: CallbackWithPromise<Map<string, bigint[]>>) => {
    callback(null, new Map([[topic, [2n, 3n]]]))
  })

  const stream = createStream(consumer, { fallbackMode: MessagesStreamFallbackModes.LATEST })
  t.after(() => stream.destroy())
  stream.once('error', retried.reject)
  stream.on('offsets', (...args) => {
    deepStrictEqual(args, [])
    events.push('offsets')
  })
  stream.on('offsetRecovered', event => {
    for (const offsets of [stream.offsetsToFetch, stream.offsetsCommitted]) {
      strictEqual(offsets.get(`${topic}:0`), 10n)
      strictEqual(offsets.get(`${topic}:1`), 20n)
    }

    events.push(event)
  })
  stream.resume()
  await retried.promise
  deepStrictEqual(events, [
    'offsets',
    { topic, partition: 0, previousOffset: 2n, newOffset: 10n, fallbackMode: 'latest' },
    { topic, partition: 1, previousOffset: 3n, newOffset: 20n, fallbackMode: 'latest' },
    'offsets'
  ])
})

for (const outcome of ['success', 'error']) {
  test(`should ignore a stale recovery ${outcome} after revocation`, { timeout: 5000 }, async t => {
    const metadata = createMetadata()
    const info = metadata.topics.get(topic)!
    info.partitions.push({ ...info.partitions[0] })
    info.partitionsCount = 2
    const resumed = Promise.withResolvers<void>()
    let fetchCalls = 0
    const consumer = createConsumerMock(t, (options, callback) => {
      if (++fetchCalls > 1) {
        const partitions: FetchRequestTopic['partitions'] = options.topics[0].partitions
        deepStrictEqual(partitions.map(p => [p.partition, p.fetchOffset]), [[1, 3n]])
        resumed.resolve()
        return
      }

      // Revoke partition 0 while the recovery lookup is outstanding, without a new group join.
      t.mock.method(consumer, 'listOffsets', (_request: unknown, done: CallbackWithPromise<Map<string, bigint[]>>) => {
        consumer.assignments = [{ topic, partitions: [1] }]
        stream[kForgetRevokedPartitions]()
        if (outcome === 'error') {
          done(new NetworkError('Connection closed'))
        } else {
          done(null, new Map([[topic, [5n]]]))
        }
      })
      callback(createOutOfRangeError())
    }, metadata)
    consumer.assignments = [{ topic, partitions: [0, 1] }]
    mockMethod(consumer, 'listOffsets', 1, null, new Map([[topic, [0n, 3n]]]))
    mockMethod(consumer, 'listCommittedOffsets', 1, null, new Map([[topic, [0n, 3n]]]))

    const stream = createStream(consumer, {
      mode: MessagesStreamModes.COMMITTED,
      fallbackMode: MessagesStreamFallbackModes.DURATION,
      fallbackDuration: 1000
    })
    t.after(() => stream.destroy())
    const onRecovery = t.mock.fn()
    stream.on('offsetRecovered', onRecovery)
    stream.once('error', resumed.reject)
    stream.resume()
    await resumed.promise
    await new Promise<void>(resolve => setImmediate(resolve))
    strictEqual(fetchCalls, 2)
    strictEqual(stream.offsetsToFetch.has(`${topic}:0`), false)
    strictEqual(onRecovery.mock.callCount(), 0)
  })
}

test('should not emit offsetRecovered when the duration lookup fails', async t => {
  const error = new NetworkError('Connection closed')
  const consumer = createConsumerMock(t, (_options, callback) => {
    // Fail only the recovery lookup, after the initial assignment has succeeded.
    t.mock.method(consumer, 'listOffsets', (_request: unknown, done: CallbackWithPromise<Map<string, bigint[]>>) => {
      done(error)
    })
    callback(createOutOfRangeError())
  })
  const stream = createStream(consumer, { fallbackMode: MessagesStreamFallbackModes.DURATION, fallbackDuration: 1000 })
  const onRecovery = t.mock.fn()
  stream.on('offsetRecovered', onRecovery)
  const failed = once(stream, 'error')
  stream.resume()

  const [actual] = await failed
  strictEqual(actual, error)
  strictEqual(onRecovery.mock.callCount(), 0)
})

test('should propagate a failed fetch retry when only an earlier attempt returned OFFSET_OUT_OF_RANGE', async t => {
  const error = new MultipleErrors('fetch failed 2 times.', [
    createOutOfRangeError(),
    new NetworkError('Connection closed')
  ])
  let fetchCalls = 0
  const consumer = createConsumerMock(t, (_options, callback) => {
    strictEqual(++fetchCalls, 1)
    callback(error)
  })
  const stream = createStream(consumer)
  const onRecovery = t.mock.fn()
  stream.on('offsetRecovered', onRecovery)
  const failed = once(stream, 'error')
  stream.resume()
  const [actual] = await failed
  strictEqual(actual, error)
  strictEqual(onRecovery.mock.callCount(), 0)
})

test('should refresh fallback offsets when offset out of range fetch errors omit log start offset', async t => {
  const recoveredOffsets: bigint[] = []
  const listOffsetRequests: any[] = []
  let resolveRecoveredFetch!: () => void
  const recoveredFetch = new Promise<void>(resolve => {
    resolveRecoveredFetch = resolve
  })
  let fetchCalls = 0

  const consumer = createConsumerMock(t, (options, callback) => {
    fetchCalls++

    if (fetchCalls !== 1) {
      recoveredOffsets.push(options.topics[0].partitions[0].fetchOffset)
      resolveRecoveredFetch()
      return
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
              errorCode: 1,
              highWatermark: 3n,
              lastStableOffset: 3n,
              logStartOffset: -1n,
              divergingEpoch: { epoch: -1, endOffset: -1n },
              currentLeader: { leaderId: -1, leaderEpoch: -1 },
              snapshotId: { endOffset: -1n, epoch: -1 },
              abortedTransactions: [],
              preferredReadReplica: -1,
              records: null
            }
          ]
        }
      ]
    }

    callback(new ResponseError(1, 17, { '/responses/0/partitions/0': [1, null] }, response), undefined)
  })

  consumer.listOffsets = ((options: object, callback: CallbackWithPromise<any>) => {
    listOffsetRequests.push(options)
    // A refresh while the lookup is in flight must not change the reported fetch offset.
    if (fetchCalls > 0) {
      stream.offsetsToFetch.set(`${topic}:0`, 9n)
    }
    callback(null, new Map([[topic, [5n]]]))
  }) as typeof consumer.listOffsets

  const stream = createStream(consumer)
  const events: OffsetRecoveredEvent[] = []
  stream.on('offsetRecovered', event => events.push(event))
  stream.resume()
  await recoveredFetch

  deepStrictEqual(events, [{ topic, partition: 0, previousOffset: 5n, newOffset: 5n, fallbackMode: 'earliest' }])
  strictEqual(recoveredOffsets[0], 5n)
  strictEqual(listOffsetRequests.at(-1).timestamp, ListOffsetTimestamps.EARLIEST)
  strictEqual(listOffsetRequests.at(-1).partitions[topic][0], 0)

  stream.destroy()
})

test('a late ListOffsets response cannot restore a deleted topic', async t => {
  const consumer = createConsumerMock(t, () => {})
  const stream = createStream(consumer)
  t.after(() => stream.destroy())
  await once(stream, 'offsets')

  // Even if metadata already shows a recreation, the pending offsets belong to the old topic.
  t.mock.getter(consumer, 'currentMetadata', () => createMetadata())
  mockMethod(consumer, 'listOffsets', 1, null, null, (_original, _options, callback) => {
    stream[kTopicDeleted](topic)
    callback(null, new Map([[topic, [42n]]]))
  })

  stream[kRefreshOffsetsAndFetch]()
  strictEqual(stream.offsetsToFetch.has(`${topic}:0`), false)
  stream[kRefreshOffsetsAndFetch]()
  strictEqual(stream.offsetsToFetch.get(`${topic}:0`), 0n)
})

test('autocommit callback should wait for commit completion', async t => {
  const consumer = createConsumerMock(t, (_options, _callback) => {})
  const stream = createStream(consumer)
  let commitFinished = false
  let callbackCalled = false

  t.mock.method(consumer, 'commit', (_options: unknown, callback: CallbackWithPromise<void>) => {
    setTimeout(() => {
      commitFinished = true
      callback(null)
    }, 20)
  })

  stream.offsetsToCommit.set(`${topic}:0`, { topic, partition: 0, offset: 10n, leaderEpoch: 0 })

  const autocommitFinished = new Promise<void>((resolve, reject) => {
    stream[kAutocommit](error => {
      callbackCalled = true
      if (error) {
        reject(error)
        return
      }

      strictEqual(commitFinished, true)
      resolve()
    })
  })

  strictEqual(callbackCalled, false)
  await autocommitFinished
  strictEqual(callbackCalled, true)

  stream.destroy()
})

test('autocommit callback should settle when an inflight commit destroys the stream', async t => {
  const consumer = createConsumerMock(t, (_options, _callback) => {})
  const stream = createStream(consumer)

  // Fail the commit with a rejoin-required error: [kAutocommit] destroys the stream, which
  // means no further 'autocommit' event is ever emitted. A caller waiting on the inflight
  // commit must still be settled, otherwise a cooperative rebalance deadlocks here.
  t.mock.method(consumer, 'commit', (_options: unknown, callback: CallbackWithPromise<void>) => {
    setTimeout(() => {
      callback(new ProtocolError('REBALANCE_IN_PROGRESS'))
    }, 20)
  })

  stream.on('error', () => {})

  stream.offsetsToCommit.set(`${topic}:0`, { topic, partition: 0, offset: 10n, leaderEpoch: 0 })

  // Start the first commit, then join it while it is still inflight.
  stream[kAutocommit](() => {})

  const waiterSettled = new Promise<void>(resolve => {
    stream[kAutocommit](() => {
      resolve()
    })
  })

  const timeout = new Promise<never>((_resolve, reject) => {
    setTimeout(() => reject(new Error('autocommit callback never settled')), 1_000).unref()
  })

  await Promise.race([waiterSettled, timeout])
})

test('should route follow-up fetches to preferred read replicas', async t => {
  const nodes: number[] = []
  let resolveSecondFetch!: () => void
  const secondFetch = new Promise<void>(resolve => {
    resolveSecondFetch = resolve
  })

  const consumer = createConsumerMock(t, (options, callback) => {
    nodes.push(options.node)

    if (nodes.length === 1) {
      callback(null, createFetchResponse(2))
      return
    }

    resolveSecondFetch()
  })
  const stream = createStream(consumer)

  stream.resume()
  await secondFetch

  strictEqual(nodes[0], 1)
  strictEqual(nodes[1], 2)

  stream.destroy()
})

test('should keep preferred read replicas when Kafka returns no preference before the lease expires', async t => {
  const nodes: number[] = []
  let resolveThirdFetch!: () => void
  const thirdFetch = new Promise<void>(resolve => {
    resolveThirdFetch = resolve
  })

  const consumer = createConsumerMock(t, (options, callback) => {
    nodes.push(options.node)

    if (nodes.length === 1) {
      callback(null, createFetchResponse(2))
      return
    }

    if (nodes.length === 2) {
      callback(null, createFetchResponse(-1))
      return
    }

    resolveThirdFetch()
  })
  const stream = createStream(consumer)

  stream.resume()
  await thirdFetch

  strictEqual(nodes[0], 1)
  strictEqual(nodes[1], 2)
  strictEqual(nodes[2], 2)

  stream.destroy()
})

test('should fall back to leader when the preferred read replica lease expires', async t => {
  let now = 1000
  t.mock.method(Date, 'now', () => now)

  const nodes: number[] = []
  let resolveSecondFetch!: () => void
  const secondFetch = new Promise<void>(resolve => {
    resolveSecondFetch = resolve
  })

  const consumer = createConsumerMock(t, (options, callback) => {
    nodes.push(options.node)

    if (nodes.length === 1) {
      callback(null, createFetchResponse(2))
      now += consumer[kOptions].metadataMaxAge! + 1
      return
    }

    resolveSecondFetch()
  })
  const stream = createStream(consumer)

  stream.resume()
  await secondFetch

  strictEqual(nodes[0], 1)
  strictEqual(nodes[1], 1)

  stream.destroy()
})

test('should ignore unknown preferred read replicas', async t => {
  const nodes: number[] = []
  let resolveSecondFetch!: () => void
  const secondFetch = new Promise<void>(resolve => {
    resolveSecondFetch = resolve
  })

  const consumer = createConsumerMock(t, (options, callback) => {
    nodes.push(options.node)

    if (nodes.length === 1) {
      callback(null, createFetchResponse(3))
      return
    }

    resolveSecondFetch()
  })
  const stream = createStream(consumer)

  stream.resume()
  await secondFetch

  strictEqual(nodes[0], 1)
  strictEqual(nodes[1], 1)

  stream.destroy()
})

test('should ignore non-replica preferred read replicas', async t => {
  const nodes: number[] = []
  let resolveSecondFetch!: () => void
  const secondFetch = new Promise<void>(resolve => {
    resolveSecondFetch = resolve
  })
  const metadata = createMetadata([1])

  const consumer = createConsumerMock(t, (options, callback) => {
    nodes.push(options.node)

    if (nodes.length === 1) {
      callback(null, createFetchResponse(2))
      return
    }

    resolveSecondFetch()
  }, metadata)
  const stream = createStream(consumer)

  stream.resume()
  await secondFetch

  strictEqual(nodes[0], 1)
  strictEqual(nodes[1], 1)

  stream.destroy()
})

test('should fall back to leader when cached preferred read replica stops matching metadata', async t => {
  const nodes: number[] = []
  const validMetadata = createMetadata([1, 2])
  const leaderOnlyMetadata = createMetadata([1])
  let resolveThirdFetch!: () => void
  const thirdFetch = new Promise<void>(resolve => {
    resolveThirdFetch = resolve
  })

  const consumer = createConsumerMock(t, (options, callback) => {
    nodes.push(options.node)

    if (nodes.length === 1) {
      callback(null, createFetchResponse(2))
      ;(consumer as any).testMetadata = leaderOnlyMetadata
      return
    }

    if (nodes.length === 2) {
      callback(null, createFetchResponse(2))
      return
    }

    resolveThirdFetch()
  }, validMetadata)

  const stream = createStream(consumer)

  stream.resume()
  await thirdFetch

  strictEqual(nodes[0], 1)
  strictEqual(nodes[1], 1)
  strictEqual(nodes[2], 1)

  stream.destroy()
})

test('should fall back to leader when preferred read replica fetch fails', async t => {
  const nodes: number[] = []
  let resolveThirdFetch!: () => void
  const thirdFetch = new Promise<void>(resolve => {
    resolveThirdFetch = resolve
  })

  const consumer = createConsumerMock(t, (options, callback) => {
    nodes.push(options.node)

    if (nodes.length === 1) {
      callback(null, createFetchResponse(2))
      return
    }

    if (nodes.length === 2) {
      callback(new Error('preferred replica unavailable'))
      return
    }

    resolveThirdFetch()
  })
  const stream = createStream(consumer)

  stream.resume()
  await thirdFetch

  strictEqual(nodes[0], 1)
  strictEqual(nodes[1], 2)
  strictEqual(nodes[2], 1)

  stream.destroy()
})

function createUncommittedPartitionConsumerMock () {
  const consumer = createOffsetRefreshConsumerMock()

  // The group never committed anything for the partition
  consumer.listCommittedOffsets = (_: object, callback: CallbackWithPromise<any>) => {
    callback(null, new Map([[topic, [-1n]]]))
  }

  // Serve offsets 0-2 once, then keep every other fetch pending
  let served = false
  consumer.fetch = (_: object, callback: CallbackWithPromise<FetchResponse>) => {
    if (served) {
      return
    }

    served = true
    const response = createFetchResponse(-1)
    response.responses[0].partitions[0].records = [createRecordsBatch(0n, ['first', 'second', 'third'])]
    callback(null, response)
  }

  return consumer
}

async function consumeFirstBatch (stream: MessagesStream<unknown, unknown, unknown, unknown>) {
  stream.on('error', error => {
    throw error
  })

  await new Promise<void>(resolve => {
    stream.on('data', message => {
      if (message.offset === 2n) {
        resolve()
      }
    })
  })

  stream.pause()
  strictEqual(stream.offsetsToFetch.get(`${topic}:0`), 3n)
}

const triggers = {
  'group join': (consumer: any) => consumer.emit('consumer:group:join'),
  'assignment refresh': (_: any, stream: MessagesStream<unknown, unknown, unknown, unknown>) =>
    stream[kRefreshOffsetsAndFetch]()
}

for (const method of ['listOffsets', 'listCommittedOffsets']) {
  for (const pending of [false, true]) {
    test(
      `should fail the stream when ${method} fails on partition gain${pending ? ' with a pending refresh' : ''}`,
      { timeout: 5_000 },
      async t => {
        const consumer = createOffsetRefreshConsumerMock()
        const firstFetch = Promise.withResolvers<void>()
        let fetches = 0
        consumer.fetch = () => {
          fetches++
          firstFetch.resolve()
        }

        const stream = new MessagesStream(consumer, committedStreamOptions)
        t.after(() => stream.destroy())
        stream.resume()
        await firstFetch.promise
        strictEqual(stream.offsetsToFetch.get(`${topic}:0`), 10n)

        // A revoked partition has no position when it is assigned back.
        assign(consumer, stream, [])
        strictEqual(stream.offsetsToFetch.has(`${topic}:0`), false)
        assign(consumer, stream, [0])

        const refreshCallback = Promise.withResolvers<CallbackWithPromise<Map<string, bigint[]>>>()
        consumer[method] = (_options: object, callback: CallbackWithPromise<Map<string, bigint[]>>) => {
          refreshCallback.resolve(callback)
        }
        const failed = once(stream, 'error')
        const closed = new Promise<void>(resolve => stream.once('close', resolve))
        const fetchesBeforeRefresh = fetches
        stream[kRefreshOffsetsAndFetch]()
        const callback = await refreshCallback.promise
        if (pending) {
          stream[kRefreshOffsetsAndFetch]()
        }

        const error = new ProtocolError('COORDINATOR_NOT_AVAILABLE')
        callback(error)
        strictEqual(stream.destroyed, true)
        const [emittedError] = await failed
        await closed

        strictEqual(emittedError, error)
        strictEqual(stream.offsetsToFetch.has(`${topic}:0`), false)
        strictEqual(fetches, fetchesBeforeRefresh)
      }
    )
  }
}

for (const [name, trigger] of Object.entries(triggers)) {
  test(
    `should restart a revoked partition without committed offsets from the fallback offset on reassignment (${name})`,
    { timeout: 5_000 },
    async () => {
      const consumer = createUncommittedPartitionConsumerMock()
      const stream = new MessagesStream(consumer, committedStreamOptions)
      await consumeFirstBatch(stream)

      // The partition moves to another member before anything was committed
      let restored = new Promise<void>(resolve => stream.once('offsets', resolve))
      consumer.assignments = []
      trigger(consumer, stream)
      await restored

      // ...and later comes back. Offsets 0-2 were never committed, so they must be fetched again
      // from the fallback offset instead of resuming after the last offset this member fetched.
      restored = new Promise<void>(resolve => stream.once('offsets', resolve))
      consumer.assignments = [{ topic, partitions: [0] }]
      trigger(consumer, stream)
      await restored

      strictEqual(stream.offsetsToFetch.get(`${topic}:0`), 0n)
      stream.destroy()
    }
  )
}

test(
  'should restart a revoked partition from the fallback offset when revoke and reassign coalesce into one refresh',
  { timeout: 5_000 },
  async () => {
    const consumer = createUncommittedPartitionConsumerMock()
    const stream = new MessagesStream(consumer, committedStreamOptions)
    await consumeFirstBatch(stream)

    let committedCalls = 0
    let resolveDelayedStarted!: () => void
    const delayedStarted = new Promise<void>(resolve => {
      resolveDelayedStarted = resolve
    })
    consumer.listCommittedOffsets = (_: object, callback: CallbackWithPromise<any>) => {
      committedCalls++

      if (committedCalls === 1) {
        resolveDelayedStarted()
        setTimeout(() => callback(null, new Map([[topic, [-1n]]])), 50)
        return
      }

      callback(null, new Map([[topic, [-1n]]]))
    }

    // Revoke p0 while keeping another partition, so the first refresh queries committed offsets and stays inflight
    consumer.assignments = [{ topic, partitions: [1] }]
    consumer.emit('consumer:group:join')
    await delayedStarted

    // p0 comes back while the first refresh is still running: the two rebalances share the next refresh
    consumer.assignments = [{ topic, partitions: [0] }]
    const restored = new Promise<void>(resolve => {
      stream.on('offsets', () => {
        if (committedCalls === 2) {
          resolve()
        }
      })
    })
    consumer.emit('consumer:group:join')
    await restored

    strictEqual(stream.offsetsToFetch.get(`${topic}:0`), 0n)
    stream.destroy()
  }
)

test(
  'should keep the fetch position of a partition without committed offsets which stays assigned',
  { timeout: 5_000 },
  async () => {
    const consumer = createUncommittedPartitionConsumerMock()
    const stream = new MessagesStream(consumer, committedStreamOptions)
    await consumeFirstBatch(stream)

    const restored = new Promise<void>(resolve => stream.once('offsets', resolve))
    consumer.generationId = 2
    consumer.emit('consumer:group:join')
    await restored

    strictEqual(stream.offsetsToFetch.get(`${topic}:0`), 3n)
    stream.destroy()
  }
)

function createTwoPartitionUncommittedConsumerMock (latest: () => bigint) {
  const consumer = createOffsetRefreshConsumerMock()
  const partition = { leader: 1, leaderEpoch: 0 }

  consumer.assignments = [{ topic, partitions: [0, 1] }]
  consumer.metadata = (_: object, callback: CallbackWithPromise<any>) => {
    callback(null, { topics: new Map([[topic, { id: 'test-topic-id', partitions: [partition, partition] }]]) })
  }
  consumer.listOffsets = (_: object, callback: CallbackWithPromise<any>) => {
    callback(null, new Map([[topic, [latest(), latest()]]]))
  }
  // The group never committed anything
  consumer.listCommittedOffsets = (_: object, callback: CallbackWithPromise<any>) => {
    callback(null, new Map([[topic, [-1n, -1n]]]))
  }

  return consumer
}

// What the consumer does on every assignment change
function assign (consumer: any, stream: MessagesStream<unknown, unknown, unknown, unknown>, partitions: number[]) {
  consumer.assignments = [{ topic, partitions }]
  stream[kForgetRevokedPartitions]()
}

async function refresh (stream: MessagesStream<unknown, unknown, unknown, unknown>) {
  const restored = once(stream, 'offsets')
  stream[kRefreshOffsetsAndFetch]()
  await restored
}

test('should resume a large sparse batch without rescanning delivered records', { timeout: 5_000 }, async t => {
  const consumer = createOffsetRefreshConsumerMock()
  const total = 256
  const batch = createRecordsBatch(
    0n,
    Array.from({ length: total }, (_, i) => String(i))
  )
  let inspected = 0
  batch.lastOffsetDelta = (total - 1) * 2

  for (const [index, record] of batch.records.entries()) {
    Object.defineProperty(record, 'offsetDelta', {
      get () {
        inspected++
        return index * 2
      }
    })
  }

  consumer.fetch = (_: object, callback: CallbackWithPromise<FetchResponse>) => {
    const response = createFetchResponse(-1)
    response.responses[0].partitions[0].records = [batch]
    callback(null, response)
  }
  const stream = new MessagesStream(consumer, {
    ...committedStreamOptions,
    mode: MessagesStreamModes.EARLIEST,
    highWaterMark: 1,
    maxFetches: 1
  })
  t.after(() => stream.destroy())

  const offsets: bigint[] = []
  for await (const message of stream) {
    offsets.push(message.offset)
  }

  deepStrictEqual(
    offsets,
    Array.from({ length: total }, (_, i) => BigInt(i * 2))
  )
  ok(inspected < total * 16, `${inspected} record offsets were inspected`)
})

for (const mode of [MessagesStreamModes.EARLIEST, MessagesStreamModes.LATEST, MessagesStreamModes.COMMITTED]) {
  test(`should invalidate a suspended response on revocation in ${mode} mode`, { timeout: 5_000 }, async t => {
    const consumer = createTwoPartitionUncommittedConsumerMock(() => 0n)
    const commits: number[] = []
    consumer.commit = (options: { offsets: Array<{ partition: number }> }, callback: CallbackWithPromise<void>) => {
      commits.push(...options.offsets.map(offset => offset.partition))
      callback(null)
    }
    let first = true
    consumer.fetch = (_: object, callback: CallbackWithPromise<FetchResponse>) => {
      const response = createFetchResponse(-1)
      const partition = response.responses[0].partitions[0]
      partition.records = [createRecordsBatch(0n, ['0', '1', '2', '3', '4'])]
      if (first) {
        first = false
        response.responses[0].partitions.push({ ...partition, partitionIndex: 1 })
      } else {
        partition.partitionIndex = 1
      }
      callback(null, response)
    }
    const stream = new MessagesStream(consumer, {
      ...committedStreamOptions,
      mode,
      highWaterMark: 1,
      autocommit: 60_000
    })
    t.after(() => stream.destroy())

    const readable = once(stream, 'readable')
    stream.read(0)
    await readable
    strictEqual(stream.readableLength, 1)
    await new Promise<void>((resolve, reject) => {
      stream[kAutocommit](error => (error ? reject(error) : resolve()))
    })
    deepStrictEqual(commits, [0])
    commits.length = 0

    // Revocation must discard the retained response, not the already buffered message.
    assign(consumer, stream, [1])
    const offsets: bigint[][] = [[], []]
    for await (const message of stream) {
      offsets[message.partition].push(message.offset)
      if (message.partition === 1 && message.offset === 4n) {
        await new Promise<void>((resolve, reject) => {
          stream[kAutocommit](error => (error ? reject(error) : resolve()))
        })
        break
      }
    }

    deepStrictEqual(offsets, [[0n], [0n, 1n, 2n, 3n, 4n]])
    ok(commits.length > 0)
    ok(commits.every(partition => partition === 1))
    strictEqual(stream.offsetsToFetch.get(`${topic}:0`), mode === MessagesStreamModes.COMMITTED ? undefined : 1n)
  })
}

test(
  'should resolve the fallback offset again for a partition assigned back after a refresh while it was revoked',
  { timeout: 5_000 },
  async () => {
    let latest = 5n
    const consumer = createTwoPartitionUncommittedConsumerMock(() => latest)
    const stream = new MessagesStream(consumer, {
      ...committedStreamOptions,
      fallbackMode: MessagesStreamFallbackModes.LATEST
    })
    await refresh(stream)
    strictEqual(stream.offsetsToFetch.get(`${topic}:1`), 5n)

    // p1 is revoked, then offsets are refreshed for another reason while it is not assigned
    assign(consumer, stream, [0])
    latest = 8n
    await refresh(stream)
    strictEqual(stream.offsetsToFetch.has(`${topic}:1`), false)

    // p1 comes back without a committed offset: the fallback is resolved now, not at the previous refresh
    latest = 12n
    assign(consumer, stream, [0, 1])
    await refresh(stream)
    strictEqual(stream.offsetsToFetch.get(`${topic}:1`), 12n)

    stream.destroy()
  }
)

test(
  'should not let a refresh response that completes after a revocation restore the revoked partition',
  { timeout: 5_000 },
  async () => {
    let latest = 5n
    const consumer = createTwoPartitionUncommittedConsumerMock(() => latest)
    const stream = new MessagesStream(consumer, {
      ...committedStreamOptions,
      fallbackMode: MessagesStreamFallbackModes.LATEST
    })
    await refresh(stream)

    // A refresh queries the offsets while p1 is assigned, and p1 is revoked before the answer arrives
    let answer!: () => void
    consumer.listOffsets = (_: object, callback: CallbackWithPromise<any>) => {
      answer = () => callback(null, new Map([[topic, [latest, latest]]]))
    }
    latest = 8n
    const restored = once(stream, 'offsets')
    stream[kRefreshOffsetsAndFetch]()
    assign(consumer, stream, [0])
    answer()
    await restored

    strictEqual(stream.offsetsToFetch.has(`${topic}:1`), false)
    strictEqual(stream.offsetsToFetch.get(`${topic}:0`), 5n)
    stream.destroy()
  }
)

test('should not commit queued offsets for revoked partitions during rebalance autocommit', { timeout: 5_000 }, async t => {
  const committedPartitions: number[] = []
  let releaseFetch!: () => void
  let resolveFetchStarted!: () => void
  const fetchStarted = new Promise<void>(resolve => {
    resolveFetchStarted = resolve
  })

  const consumer = createConsumerMock(t, (_options, callback) => {
    releaseFetch = () => {
      const response = createFetchResponse(-1)
      response.responses[0].partitions[0].records = [
        createRecordsBatch(0n, ['msg-0', 'msg-1', 'msg-2', 'msg-3', 'msg-4'])
      ]
      callback(null, response)
    }
    resolveFetchStarted()
  })
  t.mock.method(consumer, 'isActive', () => true)
  mockMethod(consumer, 'listCommittedOffsets', () => true, null, null, (_original, _options, callback: CallbackWithPromise<any>) => {
    callback(null, new Map())
    return true
  })
  mockMethod(consumer, 'commit', () => true, null, null, (
    _original,
    options: { offsets: Array<{ partition: number }> },
    callback: CallbackWithPromise<void>
  ) => {
    committedPartitions.push(...options.offsets.map(offset => offset.partition))
    callback(null)
    return true
  })

  // Interval autocommit leaves the fetched offset queued until the rebalance flush.
  const stream = createStream(consumer, { mode: MessagesStreamModes.COMMITTED, autocommit: 100_000 })
  t.after(() => stream.destroy())
  stream.on('data', () => {})

  await fetchStarted
  stream.pause()
  releaseFetch()
  await new Promise<void>(resolve => setImmediate(resolve))

  strictEqual(stream.offsetsToCommit.get(`${topic}:0`)?.offset, 5n)
  strictEqual(committedPartitions.length, 0)

  const skipped: unknown[] = []
  consumer.on('consumer:group:commit:skipped', payload => skipped.push(payload))

  consumer.assignments = []
  consumer.generationId = 2
  const offsetsRestored = new Promise<void>(resolve => stream.once('offsets', resolve))
  consumer.emit('consumer:group:join')
  await offsetsRestored

  strictEqual(committedPartitions.includes(0), false)
  deepStrictEqual(skipped, [{ groupId: consumer.groupId, generationId: 2, topic, partition: 0, offset: 5n }])
})

test('manual message.commit() on a stale buffered message from a revoked partition should not advance the committed offset', { timeout: 5_000 }, async t => {
  const committedPartitions: number[] = []
  let fetchCount = 0
  const consumer = createConsumerMock(t, (_options, callback) => {
    if (++fetchCount === 1) {
      const response = createFetchResponse(-1)
      response.responses[0].partitions[0].records = [
        createRecordsBatch(0n, ['msg-0', 'msg-1', 'msg-2', 'msg-3', 'msg-4'])
      ]
      callback(null, response)
    }
  })
  t.mock.method(consumer, 'isActive', () => true)
  mockMethod(consumer, 'listCommittedOffsets', () => true, null, null, (_original, _options, callback: CallbackWithPromise<any>) => {
    callback(null, new Map())
    return true
  })
  mockMethod(consumer, 'commit', () => true, null, null, (
    _original,
    options: { offsets: Array<{ partition: number }> },
    callback: CallbackWithPromise<void>
  ) => {
    committedPartitions.push(...options.offsets.map(offset => offset.partition))
    callback(null)
    return true
  })

  const stream = createStream(consumer, { mode: MessagesStreamModes.COMMITTED })
  t.after(() => stream.destroy())
  const received: Array<Message<Buffer, Buffer, Buffer, Buffer>> = []
  const fiveMessages = new Promise<void>(resolve => {
    stream.on('data', message => {
      received.push(message)
      if (received.length === 5) resolve()
    })
  })

  await fiveMessages
  stream.pause()
  strictEqual(committedPartitions.length, 0)

  consumer.assignments = []
  consumer.generationId = 2
  const offsetsRestored = new Promise<void>(resolve => stream.once('offsets', resolve))
  consumer.emit('consumer:group:join')
  await offsetsRestored

  const skipped: unknown[] = []
  consumer.on('consumer:group:commit:skipped', payload => skipped.push(payload))

  await received[4].commit()
  strictEqual(committedPartitions.includes(0), false)
  deepStrictEqual(skipped, [{ groupId: consumer.groupId, generationId: 2, topic, partition: 0, offset: 5n }])
})

function createReassignmentStream (
  t: TestContext,
  count: number,
  options: Partial<ConsumeOptions<Buffer, Buffer, Buffer, Buffer>> = {}
) {
  let deliver = true
  let pendingFetch: CallbackWithPromise<FetchResponse> | undefined
  const consumer = createConsumerMock(t, (_options, callback) => {
    if (!deliver) {
      pendingFetch = callback
      return
    }
    deliver = false
    const response = createFetchResponse(-1)
    response.responses[0].partitions[0].records = [
      createRecordsBatch(0n, Array.from({ length: count }, (_, i) => String(i)))
    ]
    callback(null, response)
  })
  t.mock.method(consumer, 'isActive', () => true)
  t.mock.method(consumer, 'listCommittedOffsets', (_options: unknown, callback: CallbackWithPromise<Map<string, bigint[]>>) => {
    callback(null, new Map())
  })
  const stream = createStream(consumer, { mode: MessagesStreamModes.COMMITTED, highWaterMark: 128, ...options })
  t.after(() => stream.destroy())

  async function reassign (replay = false) {
    consumer.assignments = []
    stream[kForgetRevokedPartitions]()
    await nextTurn()
    pendingFetch?.(null, createFetchResponse(-1))
    deliver = replay
    consumer.assignments = [{ topic, partitions: [0] }]
    consumer.generationId = 2
    stream[kForgetRevokedPartitions]()
    const restored = once(stream, 'offsets')
    consumer.emit('consumer:group:join')
    await restored
  }
  return { consumer, stream, reassign }
}

test('process should discard buffered records after reassignment under backpressure', { timeout: 5_000 }, async t => {
  const { consumer, stream, reassign } = createReassignmentStream(t, 65)
  const handled: bigint[] = []
  const committed: bigint[] = []
  t.mock.method(consumer, 'commit', (options: { offsets: { offset: bigint }[] }, callback: CallbackWithPromise<void>) => {
    committed.push(...options.offsets.map(({ offset }) => offset))
    callback(null)
  })

  const started = Promise.withResolvers<void>()
  const gate = Promise.withResolvers<void>()
  const processing = stream.process(async message => {
    handled.push(message.offset)
    if (message.offset === 0n) {
      started.resolve()
      await gate.promise
    }
  }, { ordering: 'none', concurrency: 1 })

  await started.promise
  await nextTurn()
  // The processor has accepted offsets 0–63. Offset 64 is still in the Readable.
  strictEqual(stream.readableLength, 1)
  await reassign()
  gate.resolve()
  stream.push(null)
  await processing

  deepStrictEqual({ handled, committed }, { handled: [0n], committed: [] })
})

for (const outcome of ['success', 'ILLEGAL_GENERATION', 'NOT_COORDINATOR']) {
  test(`process should isolate an in-flight commit across reassignment (${outcome})`, { timeout: 5_000 }, async t => {
    const { consumer, stream, reassign } = createReassignmentStream(t, 1)
    const commits: CallbackWithPromise<void>[] = []
    t.mock.method(consumer, 'commit', (_options: unknown, callback: CallbackWithPromise<void>) => {
      commits.push(callback)
    })

    const processing = stream.process(() => {})
    await nextTurn()
    strictEqual(commits.length, 1)
    await reassign(true)
    await nextTurn()

    // The same offset has been processed twice. Only the second request can acknowledge the replay.
    strictEqual(stream.offsetsToCommit.get(`${topic}:0`)?.offset, 1n)
    const flushed = once(stream, 'autocommit')
    const error = outcome === 'success' ? null : new ProtocolError(outcome)
    commits[0](error)
    const [reported] = await flushed
    strictEqual(reported, error)
    strictEqual(stream.destroyed, false)
    strictEqual(stream.offsetsCommitted.get(`${topic}:0`), 0n)
    strictEqual(commits.length, 2)
    commits[1](null)
    stream.push(null)
    await processing
    strictEqual(stream.offsetsCommitted.get(`${topic}:0`), 1n)
  })
}

test('process should still fail on a membership error for the current assignment', { timeout: 5_000 }, async t => {
  const { consumer, stream } = createReassignmentStream(t, 1)
  const failure = new ProtocolError('ILLEGAL_GENERATION')
  t.mock.method(consumer, 'commit', (_options: unknown, callback: CallbackWithPromise<void>) => {
    callback(failure)
  })
  await rejects(stream.process(() => {}), error => error === failure)
})

test('process should resume a retained fetch position at the last acknowledged offset', { timeout: 5_000 }, async t => {
  const { consumer, stream, reassign } = createReassignmentStream(t, 3, { mode: MessagesStreamModes.EARLIEST })
  const committed: bigint[] = []
  t.mock.method(consumer, 'commit', (options: { offsets: { offset: bigint }[] }, callback: CallbackWithPromise<void>) => {
    committed.push(options.offsets[0].offset)
    callback(null)
  })
  const gate = Promise.withResolvers<void>()
  const processing = stream.process(async message => {
    if (message.offset === 1n) {
      await gate.promise
      await message.commit()
    }
  })

  await nextTurn()
  strictEqual(stream.offsetsToFetch.get(`${topic}:0`), 3n)
  await reassign()
  strictEqual(stream.offsetsToFetch.get(`${topic}:0`), 1n)
  gate.resolve()
  stream.push(null)
  await processing
  deepStrictEqual(committed, [1n])
})

test('process should discard a lingering commit on revocation', { timeout: 5_000 }, async t => {
  const { consumer, stream, reassign } = createReassignmentStream(t, 1, { commitLinger: 60_000 })
  const commit = t.mock.method(consumer, 'commit', (_options: unknown, callback: CallbackWithPromise<void>) => {
    callback(null)
  })
  const skipped = once(consumer, 'consumer:group:commit:skipped')
  const processing = stream.process(async message => {
    await message.commit()
  })
  await nextTurn()
  strictEqual(stream.offsetsToCommit.size, 1)
  await reassign()
  stream.push(null)
  await processing
  const [event] = await skipped
  deepStrictEqual(event, { groupId: consumer.groupId, generationId: 1, topic, partition: 0, offset: 1n })
  strictEqual(stream.offsetsToCommit.size, 0)
  strictEqual(commit.mock.callCount(), 0)
})
