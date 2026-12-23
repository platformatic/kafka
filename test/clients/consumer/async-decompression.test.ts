import { deepStrictEqual, ok, rejects, strictEqual, throws } from 'node:assert'
import { randomBytes } from 'node:crypto'
import test, { type TestContext } from 'node:test'
import type { FetchResponse } from '../../../src/apis/consumer/fetch-v17.ts'
import { kApis, kConnections } from '../../../src/clients/base/base.ts'
import { defaultAsyncDecompressionThreshold } from '../../../src/clients/consumer/async-decompression.ts'
import {
  type Callback,
  type ClusterMetadata,
  type CompressionAlgorithmValue,
  compressionsAlgorithms,
  type Connection,
  Consumer,
  createRecordsBatch,
  FetchIsolationLevels,
  IS_TRANSACTIONAL,
  MessagesStreamModes,
  ProduceAcks,
  Reader,
  type ResponseParser,
  stringDeserializers,
  stringSerializers,
  UserError,
  Writer
} from '../../../src/index.ts'
import {
  createConsumer,
  createProducer,
  createTopic,
  kafkaBootstrapServers,
  mockConnectionPoolGet,
  mockMetadata
} from '../../helpers.ts'

const topicId = '12345678-1234-1234-1234-123456789abc'

// Values which compress about twice, so that a batch of them is above the threshold once compressed
function createValues (count: number, prefix: string = ''): string[] {
  return Array.from({ length: count }, (_, i) => `${prefix}${i}-${randomBytes(256).toString('hex')}`)
}

function createBatch (
  values: string[],
  compression: CompressionAlgorithmValue,
  options: Parameters<typeof createRecordsBatch>[1] = {}
): Writer {
  return createRecordsBatch(
    values.map((value, i) => ({ topic: 'topic', key: Buffer.from(`key-${i}`), value: Buffer.from(value) })),
    { compression, ...options }
  )
}

function compressedSize (batch: Writer): number {
  return batch.buffer.length - 61
}

/*
  A consumer whose Fetch responses are the given batches, sent when an element of pending is called.

  The connection is faked here rather than with mockConnectionAPI: the response must go through the Fetch parser with
  the context of the request, which says whether to read it raw, while mockConnectionAPI returns a parsed response and
  does not forward the context.
*/
function createFetchFixture (
  t: TestContext,
  batches: Writer[],
  asyncDecompression: boolean | number,
  aborted: boolean = false,
  ignoreContext: boolean = false
) {
  const consumer = new Consumer({
    clientId: 'async-decompression',
    groupId: 'group',
    bootstrapBrokers: ['localhost:1'],
    strict: true,
    retries: false,
    asyncDecompression
  })
  t.after(() => consumer.close())

  const metadata: ClusterMetadata = {
    id: 'cluster',
    controllerId: 1,
    lastUpdate: Date.now(),
    brokers: new Map([[1, { nodeId: 1, host: 'localhost', port: 1, rack: null }]]),
    topics: new Map([
      [
        'topic',
        {
          id: topicId,
          partitionsCount: 1,
          lastUpdate: Date.now(),
          partitions: [{ leader: 1, leaderEpoch: -1, replicas: [1], isr: [1], offlineReplicas: [] }]
        }
      ]
    ])
  }

  const pending: Array<() => void> = []
  const wire = Writer.create()
    .appendInt32(0)
    .appendInt16(0)
    .appendInt32(0)
    .appendArray([topicId], w =>
      w.appendUUID(topicId).appendArray([0], w => {
        w.appendInt32(0)
          .appendInt16(0)
          .appendInt64(2n)
          .appendInt64(2n)
          .appendInt64(0n)
          .appendArray(aborted ? [1n] : [], (w, producerId) => w.appendInt64(producerId).appendInt64(0n))
          .appendInt32(-1)
          .appendBytes(Buffer.concat(batches.map(batch => batch.buffer)))
      }))
    .appendInt8(0)
  const reader = Reader.from(wire)

  const connection = {
    send (
      _key: number,
      _version: number,
      _payload: () => Writer,
      parser: ResponseParser<FetchResponse>,
      _requestTags: boolean,
      _responseTags: boolean,
      callback: Callback<FetchResponse>,
      context?: unknown
    ) {
      pending.push(() => {
        reader.position = 0
        let response: FetchResponse

        try {
          response = parser(1, 1, 17, reader, ignoreContext ? undefined : context) as FetchResponse
        } catch (error) {
          callback(error as Error)
          return
        }

        callback(null, response)
      })
    }
  } as unknown as Connection

  consumer[kApis] = [{ apiKey: 1, name: 'Fetch', minVersion: 17, maxVersion: 17 }]
  mockMetadata(consumer, () => true, null, null, (_original, _options, callback: Callback<ClusterMetadata>) => {
    callback(null, metadata)
    return true
  })
  mockConnectionPoolGet(consumer[kConnections], () => true, null, null, (_original, _broker, callback: Callback<Connection>) => {
    callback(null, connection)
    return true
  })

  const options = {
    node: 1,
    topics: [
      {
        topicId,
        partitions: [{ partition: 0, currentLeaderEpoch: -1, fetchOffset: 0n, lastFetchedEpoch: -1, partitionMaxBytes: 1024 }]
      }
    ]
  }

  return { consumer, pending, options }
}

function recordsOf (response: FetchResponse) {
  return response.responses[0].partitions[0].records!.map(batch => batch.records)
}

async function fetchOnce (
  t: TestContext,
  batches: Writer[],
  asyncDecompression: boolean | number,
  options: Record<string, unknown> = {},
  aborted: boolean = false,
  ignoreContext: boolean = false
): Promise<FetchResponse> {
  const fixture = createFetchFixture(t, batches, asyncDecompression, aborted, ignoreContext)
  const result = fixture.consumer.fetch({ ...fixture.options, ...options })
  fixture.pending[0]()
  return result
}

test('asyncDecompression decodes the batches of a response as the synchronous path does', async t => {
  const batches = [
    createBatch(createValues(100, 'zstd'), 'zstd'),
    createBatch(createValues(100, 'gzip'), 'gzip'),
    createBatch(createValues(2, 'small'), 'gzip'),
    createBatch(createValues(10, 'none'), 'none'),
    createBatch(createValues(100, 'lz4'), 'lz4'),
    createBatch(createValues(100, 'snappy'), 'snappy')
  ]
  ok(compressedSize(batches[0]) >= defaultAsyncDecompressionThreshold)
  ok(compressedSize(batches[1]) >= defaultAsyncDecompressionThreshold)
  ok(compressedSize(batches[2]) < defaultAsyncDecompressionThreshold)

  const expected = await fetchOnce(t, batches, false)

  const zstd = t.mock.method(compressionsAlgorithms.zstd, 'decompress')
  const gzip = t.mock.method(compressionsAlgorithms.gzip, 'decompress')
  const gzipSync = t.mock.method(compressionsAlgorithms.gzip, 'decompressSync')
  const actual = await fetchOnce(t, batches, true)

  // Only the large gzip and zstd batches left the main thread
  strictEqual(zstd.mock.callCount(), 1)
  strictEqual(gzip.mock.callCount(), 1)
  strictEqual(gzipSync.mock.callCount(), 1)

  const expectedBatches = expected.responses[0].partitions[0].records!
  const actualBatches = actual.responses[0].partitions[0].records!
  strictEqual(actualBatches.length, batches.length)

  for (const [index, batch] of actualBatches.entries()) {
    deepStrictEqual(batch.records, expectedBatches[index].records)
    strictEqual(batch.records.length, batch.lastOffsetDelta + 1)
    strictEqual(batch.rawRecords, undefined)
    strictEqual(batch.recordsCount, undefined)
  }
})

test('asyncDecompression delivers the response once its batches are decompressed', async t => {
  const values = createValues(100)
  const { consumer, pending, options } = createFetchFixture(t, [createBatch(values, 'zstd')], true)

  const { promise, resolve, reject } = Promise.withResolvers<FetchResponse>()
  consumer.fetch(options, (error, response) => (error ? reject(error) : resolve(response!)))
  pending[0]()

  const response = await promise
  const records = response.responses[0].partitions[0].records![0].records
  deepStrictEqual(
    records.map(record => record.value!.toString()),
    values
  )
})

test('asyncDecompression leaves the raw fetches raw', async t => {
  const batch = createBatch(createValues(100), 'zstd')
  const response = await fetchOnce(t, [batch], true, { rawRecords: true })
  const raw = response.responses[0].partitions[0].records![0]

  deepStrictEqual(raw.records, [])
  strictEqual(raw.recordsCount, 100)
  deepStrictEqual(raw.rawRecords, batch.buffer.subarray(61))
})

test('asyncDecompression fails the fetch with a batch which cannot be decompressed', async t => {
  const batch = createBatch(createValues(100), 'gzip')
  ok(compressedSize(batch) >= defaultAsyncDecompressionThreshold)
  // The gzip trailer holds the CRC of the content, which no longer matches
  batch.buffer.fill(0, 61 + 1000, 61 + 1100)

  await rejects(fetchOnce(t, [batch], false), (error: Error & { code?: string }) => error.code === 'Z_DATA_ERROR')
  await rejects(fetchOnce(t, [batch], true), (error: Error & { code?: string }) => error.code === 'Z_DATA_ERROR')
})

test('asyncDecompression fails the fetch with a batch which cannot be decoded once decompressed', async t => {
  const batch = createBatch(createValues(100), 'gzip')
  // More records than the batch holds
  batch.buffer.writeInt32BE(1000, 57)

  for (const asyncDecompression of [false, true]) {
    await rejects(fetchOnce(t, [batch], asyncDecompression), (error: Error & { code?: string }) => error.code === 'OUT_OF_BOUNDS')
  }
})

test('asyncDecompression reports a failure once, while other batches are still decompressing', async t => {
  const large = createBatch(createValues(100), 'zstd')
  const unsupported = createBatch(createValues(2), 'none')
  // Compression 5 does not exist
  unsupported.buffer.writeInt16BE(unsupported.buffer.readInt16BE(21) | 5, 21)

  const decompressed = Promise.withResolvers<void>()
  const original = compressionsAlgorithms.zstd.decompress
  t.mock.method(compressionsAlgorithms.zstd, 'decompress', (data: Buffer, callback: Callback<Buffer>) => {
    original(data, (error, result) => {
      callback(error, result)
      decompressed.resolve()
    })
  })

  const { consumer, pending, options } = createFetchFixture(t, [large, unsupported], true)
  const errors: Error[] = []
  const responses: FetchResponse[] = []
  consumer.fetch(options, (error, response) => (error ? errors.push(error) : responses.push(response!)))
  pending[0]()

  // The large batch completes after the unsupported one failed the fetch
  await decompressed.promise
  strictEqual(errors.length, 1)
  strictEqual((errors[0] as Error & { code?: string }).code, 'PLT_KFK_UNSUPPORTED_COMPRESSION')
  deepStrictEqual(responses, [])
})

test('asyncDecompression accepts the threshold in bytes', async t => {
  const small = createBatch(createValues(2), 'gzip')
  const large = createBatch(createValues(100), 'zstd')
  ok(compressedSize(small) < defaultAsyncDecompressionThreshold)
  const expected = await fetchOnce(t, [small, large], false)

  // With 0 every gzip and zstd batch leaves the main thread
  let gzip = t.mock.method(compressionsAlgorithms.gzip, 'decompress')
  let zstd = t.mock.method(compressionsAlgorithms.zstd, 'decompress')
  let actual = await fetchOnce(t, [small, large], 0)
  strictEqual(gzip.mock.callCount(), 1)
  strictEqual(zstd.mock.callCount(), 1)
  deepStrictEqual(recordsOf(actual), recordsOf(expected))
  gzip.mock.restore()
  zstd.mock.restore()

  // Above the size of both batches nothing leaves the main thread
  gzip = t.mock.method(compressionsAlgorithms.gzip, 'decompress')
  zstd = t.mock.method(compressionsAlgorithms.zstd, 'decompress')
  actual = await fetchOnce(t, [small, large], 1024 * 1024)
  strictEqual(gzip.mock.callCount(), 0)
  strictEqual(zstd.mock.callCount(), 0)
  deepStrictEqual(recordsOf(actual), recordsOf(expected))
})

test('asyncDecompression must be a boolean or a non-negative integer', () => {
  for (const asyncDecompression of [-1, 1.5, NaN, 'true', null]) {
    throws(
      () =>
        new Consumer({
          clientId: 'async-decompression',
          bootstrapBrokers: kafkaBootstrapServers,
          groupId: 'group',
          // @ts-expect-error - Intentionally passing an invalid option.
          asyncDecompression,
          strict: true
        }),
      (error: Error) =>
        error instanceof UserError && error.code === UserError.code && error.message.includes('asyncDecompression')
    )
  }
})

test('asyncDecompression keeps the batches which were decoded while the response was parsed', async t => {
  const values = createValues(100)
  const response = await fetchOnce(t, [createBatch(values, 'zstd')], true, {}, false, true)
  const batch = response.responses[0].partitions[0].records![0]

  deepStrictEqual(
    batch.records.map(record => record.value!.toString()),
    values
  )
  strictEqual('rawRecords' in batch, false)
})

test('asyncDecompression decodes the batches before the aborted ones are removed', async t => {
  const aborted = createBatch(createValues(100, 'aborted'), 'zstd', { producerId: 1n })
  aborted.buffer.writeInt16BE(aborted.buffer.readInt16BE(21) | IS_TRANSACTIONAL, 21)
  const committed = createBatch(createValues(100, 'committed'), 'zstd', { producerId: 2n })
  committed.buffer.writeInt16BE(committed.buffer.readInt16BE(21) | IS_TRANSACTIONAL, 21)

  const response = await fetchOnce(
    t,
    [aborted, committed],
    true,
    { isolationLevel: FetchIsolationLevels.READ_COMMITTED },
    true
  )
  const batches = response.responses[0].partitions[0].records!

  deepStrictEqual(batches[0].records, [])
  strictEqual(batches[1].records.length, 100)
  ok(batches[1].records[0].value!.toString().startsWith('committed0-'))
})

test('asyncDecompression delivers compressed messages of every partition in order', async t => {
  const topic = await createTopic(t, true, 2)
  const producer = createProducer(t, { serializers: stringSerializers })
  const expected = new Map<number, string[]>([
    [0, []],
    [1, []]
  ])

  // Large batches of both algorithms which decompress asynchronously, between small and uncompressed ones
  const sends: Array<[CompressionAlgorithmValue, number]> = [
    ['zstd', 100],
    ['gzip', 100],
    ['none', 5],
    ['gzip', 2],
    ['zstd', 100],
    ['lz4', 100],
    ['gzip', 100]
  ]

  for (const [index, [compression, count]] of sends.entries()) {
    const messages = []

    for (const partition of [0, 1]) {
      for (const value of createValues(count, `${index}-${partition}-`)) {
        messages.push({ topic, partition, key: `${partition}`, value })
        expected.get(partition)!.push(value)
      }
    }

    await producer.send({ messages, compression, acks: ProduceAcks.LEADER })
  }

  const zstd = t.mock.method(compressionsAlgorithms.zstd, 'decompress')
  const gzip = t.mock.method(compressionsAlgorithms.gzip, 'decompress')
  const consumer = createConsumer(t, { deserializers: stringDeserializers, asyncDecompression: true })
  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST })

  const actual = new Map<number, string[]>([
    [0, []],
    [1, []]
  ])
  const offsets = new Map<number, bigint[]>([
    [0, []],
    [1, []]
  ])
  const total = expected.get(0)!.length + expected.get(1)!.length
  let received = 0

  for await (const message of stream) {
    actual.get(message.partition)!.push(message.value)
    offsets.get(message.partition)!.push(message.offset)

    if (++received === total) {
      break
    }
  }

  deepStrictEqual(actual, expected)
  ok(zstd.mock.callCount() > 0)
  ok(gzip.mock.callCount() > 0)

  for (const partitionOffsets of offsets.values()) {
    deepStrictEqual(
      partitionOffsets,
      partitionOffsets.map((_, i) => BigInt(i))
    )
  }
})
