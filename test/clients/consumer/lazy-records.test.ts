import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { once } from 'node:events'
import { test, type TestContext } from 'node:test'
import { gzipSync } from 'node:zlib'
import type { FetchResponse } from '../../../src/apis/consumer/fetch-v17.ts'
import { kApis, kConnections, kMetadata } from '../../../src/clients/base/base.ts'
import {
  type Broker,
  type Callback,
  type ClusterMetadata,
  compressionsAlgorithms,
  type Connection,
  type ConsumeOptions,
  Consumer,
  createRecordsBatch,
  IS_CONTROL,
  IS_TRANSACTIONAL,
  type ListOffsetsOptions,
  type Message,
  type MessagesBatch,
  MessagesStream,
  MessagesStreamModes,
  type MetadataOptions,
  type Offsets,
  Reader,
  type RecordsBatch,
  type ResponseParser,
  UnsupportedCompressionError,
  Writer
} from '../../../src/index.ts'

const topic = 'topic'
const topicId = '12345678-1234-1234-1234-123456789abc'

interface BatchOptions {
  attributes?: number
  producerId?: bigint
  key?: Buffer
}

interface WirePartition {
  batches: Buffer[]
  aborted?: { producerId: bigint; firstOffset: bigint }[]
}

function gzipBatch (firstOffset: number, count: number, { attributes = 0, producerId, key }: BatchOptions = {}): Buffer {
  const { buffer } = createRecordsBatch(
    Array.from({ length: count }, (_, i) => ({ topic, key, value: Buffer.from(String(firstOffset + i)) })),
    { compression: 'gzip', producerId }
  )
  buffer.writeBigInt64BE(BigInt(firstOffset), 0)
  buffer.writeInt16BE(buffer.readInt16BE(21) | attributes, 21)
  return buffer
}

// The marker which ends a transaction: its key holds the version and the type, 0 to abort and 1 to commit
function marker (offset: number, producerId: bigint, type: number): Buffer {
  return gzipBatch(offset, 1, { attributes: IS_CONTROL | IS_TRANSACTIONAL, producerId, key: Buffer.from([0, 0, 0, type]) })
}

// The gzip payload is replaced with one which decompresses to less records than the batch declares
function truncatedBatch (firstOffset: number, count: number): Buffer {
  const batch = gzipBatch(firstOffset, count)
  const buffer = Buffer.concat([batch.subarray(0, 61), gzipSync(Buffer.from([2]))])
  buffer.writeInt32BE(buffer.length - 12, 8)
  return buffer
}

function encodeResponse (partitions: WirePartition[]): Writer {
  return Writer.create()
    .appendInt32(0)
    .appendInt16(0)
    .appendInt32(0)
    .appendArray([topicId], w =>
      w.appendUUID(topicId).appendArray(partitions, (w, { batches, aborted }) => {
        w.appendInt32(partitions.findIndex(partition => partition.batches === batches))
          .appendInt16(0)
          .appendInt64(100n)
          .appendInt64(100n)
          .appendInt64(0n)
          .appendArray(aborted ?? [], (w, { producerId, firstOffset }) =>
            w.appendInt64(producerId).appendInt64(firstOffset))
          .appendInt32(-1)
          .appendBytes(Buffer.concat(batches))
      }))
    .appendInt8(0)
}

/*
  A stream whose Fetch responses are the given ones, and then empty ones which never come. They go through the parser
  of the Fetch API with the context of the request, which says whether to decode the records.
*/
function createStreamFixture<Item = Message> (
  t: TestContext,
  responses: WirePartition[][],
  options: Partial<ConsumeOptions<Buffer, Buffer, Buffer, Buffer>> = {}
) {
  const partitions = responses[0].map((_, partition) => partition)
  const consumer = new Consumer({
    clientId: 'lazy-records',
    groupId: 'group',
    bootstrapBrokers: ['localhost:1'],
    retries: 1,
    retryDelay: 0
  })
  consumer.topics.trackAll(topic)
  consumer.assignments = [{ topic, partitions }]
  consumer[kApis] = [{ apiKey: 1, name: 'Fetch', minVersion: 17, maxVersion: 17 }]

  const metadata: ClusterMetadata = {
    id: 'cluster',
    controllerId: 1,
    lastUpdate: Date.now(),
    brokers: new Map([[1, { nodeId: 1, host: 'localhost', port: 1, rack: null }]]),
    topics: new Map([[topic, {
      id: topicId,
      partitionsCount: partitions.length,
      lastUpdate: Date.now(),
      partitions: partitions.map(() => ({ leader: 1, leaderEpoch: 0, replicas: [1], isr: [1], offlineReplicas: [] }))
    }]])
  }
  t.mock.method(consumer, kMetadata, (_options: MetadataOptions, callback: Callback<ClusterMetadata>) =>
    callback(null, metadata))
  t.mock.method(consumer, 'listOffsets', (_options: ListOffsetsOptions, callback: Callback<Offsets>) =>
    callback(null, new Map([[topic, partitions.map(() => 0n)]])))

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
      const response = responses.shift()
      if (!response) {
        return
      }

      setImmediate(() => {
        let parsed: FetchResponse
        try {
          parsed = parser(1, 1, 17, Reader.from(encodeResponse(response)), context) as FetchResponse
        } catch (error) {
          callback(error as Error)
          return
        }
        batches.push(...parsed.responses[0].partitions.flatMap(partition => partition.records!))
        callback(null, parsed)
      })
    }
  } as unknown as Connection

  const batches: RecordsBatch[] = []
  const fetch = t.mock.method(consumer, 'fetch')
  const stream = new MessagesStream<Buffer, Buffer, Buffer, Buffer, Item>(consumer, {
    topics: [topic],
    mode: MessagesStreamModes.MANUAL,
    offsets: partitions.map(partition => ({ topic, partition, offset: 0n })),
    autocommit: false,
    maxWaitTime: 1000,
    ...options
  })
  t.mock.method(stream[kConnections], 'get', (_broker: Broker, callback: Callback<Connection>) =>
    callback(null, connection))
  t.after(async () => {
    stream.destroy()
    await consumer.close(true)
  })

  return {
    stream,
    // The batches of the responses parsed so far
    batches,
    // The offsets requested by each fetch
    fetchOffsets: () =>
      fetch.mock.calls.map(call =>
        call.arguments[0].topics.flatMap(topic => topic.partitions.map(partition => partition.fetchOffset)))
  }
}

function values (messages: Message[]): string[] {
  return messages.map(message => message.value!.toString())
}

function range (from: number, to: number): string[] {
  return Array.from({ length: to - from }, (_, i) => String(from + i))
}

test('the batches of a response are decoded while the stream is read', async t => {
  const decompress = t.mock.method(compressionsAlgorithms.gzip, 'decompressSync')
  const wire = Array.from({ length: 20 }, (_, i) => gzipBatch(i * 5, 5))
  const { stream, batches } = createStreamFixture(t, [[{ batches: wire }]], { highWaterMark: 5 })

  const messages: Message[] = []
  const decoded: number[] = []
  for await (const message of stream) {
    messages.push(message)
    decoded.push(decompress.mock.callCount())
    if (messages.length === 100) {
      break
    }
  }

  deepStrictEqual(values(messages), range(0, 100))
  strictEqual(decompress.mock.callCount(), 20)
  // Never more than the batches of the messages read and of the messages buffered
  for (const [index, count] of decoded.entries()) {
    ok(count <= Math.floor(index / 5) + 3, `${count} batches were decoded for ${index + 1} messages`)
  }
  // Neither the raw records nor the decoded ones are kept once delivered
  for (const batch of batches) {
    strictEqual(batch.undecodedRecords, undefined)
    strictEqual(batch.records.length, 0)
  }
})

test('a delivered message is not kept by the batch it comes from', async t => {
  const { stream, batches } = createStreamFixture(t, [[{ batches: [gzipBatch(0, 10)] }]], { highWaterMark: 1 })
  const iterator = stream[Symbol.asyncIterator]()
  const messages: Message[] = []

  for (let i = 0; i < 5; i++) {
    messages.push((await iterator.next()).value!)
  }

  const [{ records }] = batches
  strictEqual(records.length, 10)
  for (let i = 0; i < 5; i++) {
    strictEqual(records[i].value, null)
  }

  for (let i = 5; i < 10; i++) {
    messages.push((await iterator.next()).value!)
  }
  deepStrictEqual(values(messages), range(0, 10))
})

test('the batches of a paused partition, and the ones left when the stream closes, are not decoded', async t => {
  const decompress = t.mock.method(compressionsAlgorithms.gzip, 'decompressSync')
  const partitions = [0, 1].map(() => ({ batches: Array.from({ length: 10 }, (_, i) => gzipBatch(i, 1)) }))
  const { stream } = createStreamFixture(t, [partitions], { highWaterMark: 2 })

  stream.pausePartitions([{ topic, partitions: [1] }])
  const [message] = await stream.take(1).toArray()

  strictEqual(message.partition, 0)
  ok(stream.destroyed)
  ok(decompress.mock.callCount() < 5)
})

test('aborted transactions are filtered when their batches are not decoded yet', async t => {
  const decompress = t.mock.method(compressionsAlgorithms.gzip, 'decompressSync')
  const transactional = { attributes: IS_TRANSACTIONAL, producerId: 1n }
  const batches = [
    gzipBatch(0, 2),
    gzipBatch(2, 2, transactional),
    marker(4, 1n, 0),
    // The same producer commits its next transaction
    gzipBatch(5, 2, transactional),
    marker(7, 1n, 1),
    gzipBatch(8, 2)
  ]
  const { stream } = createStreamFixture(t, [[{ batches, aborted: [{ producerId: 1n, firstOffset: 2n }] }]], {
    maxFetches: 1
  })

  deepStrictEqual(values(await Array.fromAsync(stream)), ['0', '1', '5', '6', '8', '9'])
  strictEqual(stream.offsetsToFetch.get(`${topic}:0`), 10n)
  // The aborted batch is the only one which is never decoded
  strictEqual(decompress.mock.callCount(), 5)
})

test('a batch which cannot be decoded fails the stream after the usual retries', async t => {
  const partition = { batches: [gzipBatch(0, 3), truncatedBatch(3, 3)] }
  const { stream, fetchOffsets } = createStreamFixture(t, [[partition], [partition], [partition]])

  const messages: Message[] = []
  stream.on('data', message => messages.push(message))
  const [error] = await once(stream, 'error')

  strictEqual(error.message, 'fetch failed 2 times.')
  deepStrictEqual(error.errors.map((error: Error) => error.message), ['Out of bounds.', 'Out of bounds.'])
  deepStrictEqual(values(messages), range(0, 3))
  deepStrictEqual(fetchOffsets(), [[0n], [3n]])
})

test('an unknown compression fails the stream without retries', async t => {
  const batch = gzipBatch(0, 1)
  batch.writeInt16BE(7, 21)
  const { stream } = createStreamFixture(t, [[{ batches: [batch] }], [{ batches: [batch] }]])

  stream.resume()
  const [error] = await once(stream, 'error')
  ok(error instanceof UnsupportedCompressionError)
})

for (const batch of [false, 4] as const) {
  test(`a batch which can be decoded once fetched again loses and repeats nothing (batch: ${batch})`, async t => {
    const good = [gzipBatch(0, 3), gzipBatch(3, 3), gzipBatch(6, 3)]
    const bad = [good[0], truncatedBatch(3, 3), good[2]]
    const other = { batches: [gzipBatch(0, 9)] }
    const { stream } = createStreamFixture<Message | MessagesBatch>(
      t,
      [[{ batches: bad }, other], [{ batches: good }, other]],
      { batch, highWaterMark: 4 }
    )

    const received: Message[] = []
    for await (const item of stream) {
      received.push(...('messages' in item ? item.messages : [item]))
      if (received.length === 18) {
        break
      }
    }

    for (const partition of [0, 1]) {
      deepStrictEqual(values(received.filter(message => message.partition === partition)), range(0, 9))
    }
  })
}

test('the records are decoded with the response when a before-deserialization hook reads them', async t => {
  const hooked: string[] = []
  const { stream } = createStreamFixture(t, [[{ batches: [gzipBatch(0, 2), gzipBatch(2, 2)] }]], {
    maxFetches: 1,
    beforeDeserialization (data, type, _message, callback) {
      if (type === 'value') {
        hooked.push(data!.toString())
      }
      callback!(null)
    }
  })

  deepStrictEqual(values(await Array.fromAsync(stream)), range(0, 4))
  deepStrictEqual(hooked, range(0, 4))
})
