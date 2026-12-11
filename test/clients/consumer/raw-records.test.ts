import { deepStrictEqual, rejects, strictEqual } from 'node:assert'
import test, { type TestContext } from 'node:test'
import * as apis from '../../../src/apis/index.ts'
import { kApis, kConnections, kMetadata } from '../../../src/clients/base/base.ts'
import type { FetchResponse } from '../../../src/apis/consumer/fetch-v17.ts'
import {
  type Broker,
  type Callback,
  type ClusterMetadata,
  compressionsAlgorithms,
  type Connection,
  Consumer,
  createRecordsBatch,
  FetchIsolationLevels,
  IS_CONTROL,
  IS_TRANSACTIONAL,
  type MetadataOptions,
  Reader,
  type ResponseParser,
  Writer
} from '../../../src/index.ts'

const fetchApis = [
  apis.fetchV4, apis.fetchV5, apis.fetchV6, apis.fetchV7, apis.fetchV8, apis.fetchV9, apis.fetchV10,
  apis.fetchV11, apis.fetchV12, apis.fetchV13, apis.fetchV14, apis.fetchV15, apis.fetchV16, apis.fetchV17
]

for (const [index, api] of fetchApis.entries()) {
  const version = index + 4
  test(`Fetch v${version} propagates raw record decoding`, () => {
    const batch = createRecordsBatch([{ topic: 'topic', value: Buffer.from('value') }], { compression: 'gzip' })
    const compact = version >= 12
    const writer = Writer.create().appendInt32(0)
    if (version >= 7) {
      writer.appendInt16(0).appendInt32(0)
    }
    if (compact) {
      writer.appendUnsignedVarInt(2)
    } else {
      writer.appendInt32(1)
    }
    if (version >= 13) {
      writer.appendUUID('12345678-1234-1234-1234-123456789abc')
    } else {
      writer.appendString('topic', compact)
    }
    if (compact) {
      writer.appendUnsignedVarInt(2)
    } else {
      writer.appendInt32(1)
    }
    writer.appendInt32(0).appendInt16(0).appendInt64(1n).appendInt64(1n)
    if (version >= 5) {
      writer.appendInt64(0n)
    }
    if (compact) {
      writer.appendUnsignedVarInt(1)
    } else {
      writer.appendInt32(0)
    }
    if (version >= 11) {
      writer.appendInt32(-1)
    }
    writer.appendBytes(batch.buffer, compact)
    if (compact) {
      writer.appendInt8(0).appendInt8(0).appendInt8(0)
    }

    const reader = Reader.from(writer)
    const response = api.parseResponse(1, 1, version, reader, { rawRecords: true })
    const records = response.responses[0].partitions[0].records!
    strictEqual(records.length, 1)
    deepStrictEqual(records[0].records, [])
    strictEqual(records[0].recordsCount, 1)
    deepStrictEqual(records[0].rawRecords, batch.buffer.subarray(61))
  })
}

function createFetchFixture (t: TestContext, batches: Writer[], aborted: boolean = false) {
  const topicId = '12345678-1234-1234-1234-123456789abc'
  const consumer = new Consumer({ clientId: 'raw-records', groupId: 'group', bootstrapBrokers: ['localhost:1'], strict: true, retries: false })
  t.after(() => consumer.close())
  const metadata: ClusterMetadata = {
    id: 'cluster',
    controllerId: 1,
    lastUpdate: Date.now(),
    brokers: new Map([[1, { nodeId: 1, host: 'localhost', port: 1, rack: null }]]),
    topics: new Map([['topic', {
      id: topicId,
      partitionsCount: 1,
      lastUpdate: Date.now(),
      partitions: [{ leader: 1, leaderEpoch: -1, replicas: [1], isr: [1], offlineReplicas: [] }]
    }]])
  }
  const pending: Array<() => void> = []
  const wire = Writer.create().appendInt32(0).appendInt16(0).appendInt32(0)
    .appendArray([topicId], w => w.appendUUID(topicId).appendArray([0], w => {
      w.appendInt32(0).appendInt16(0).appendInt64(2n).appendInt64(2n).appendInt64(0n)
        .appendArray(aborted ? [1n] : [], (w, producerId) => w.appendInt64(producerId).appendInt64(0n))
        .appendInt32(-1).appendBytes(Buffer.concat(batches.map(batch => batch.buffer)))
    })).appendInt8(0)
  const reader = Reader.from(wire)
  const connection = {
    send (
      _key: number, _version: number, _payload: () => Writer, parser: ResponseParser<FetchResponse>,
      _requestTags: boolean, _responseTags: boolean, callback: Callback<FetchResponse>, context?: unknown
    ) {
      pending.push(() => {
        reader.position = 0
        try {
          const response = parser(1, 1, 17, reader, context) as FetchResponse
          callback(null, response)
        } catch (error) {
          callback(error as Error)
        }
      })
    }
  } as unknown as Connection
  consumer[kApis] = [{ apiKey: 1, name: 'Fetch', minVersion: 17, maxVersion: 17 }]
  t.mock.method(consumer, kMetadata, (_options: MetadataOptions, callback: Callback<ClusterMetadata>) => callback(null, metadata))
  t.mock.method(consumer[kConnections], 'get', (_broker: Broker, callback: Callback<Connection>) => callback(null, connection))
  const options = {
    node: 1,
    topics: [{
      topicId,
      partitions: [{
        partition: 0, currentLeaderEpoch: -1, fetchOffset: 0n, lastFetchedEpoch: -1, partitionMaxBytes: 1024
      }]
    }]
  }
  return { consumer, connection, pending, options, reader }
}

test('raw and decoded fetches on the same consumer do not interfere', async t => {
  const batch = createRecordsBatch([{ topic: 'topic', value: Buffer.from('value') }], { compression: 'gzip' })
  const { consumer, connection, pending, options } = createFetchFixture(t, [batch])
  const send = connection.send
  const raw = consumer.fetch({ ...options, rawRecords: true })
  const decoded = consumer.fetch(options)
  const explicit = consumer.fetch({ ...options, rawRecords: false })
  strictEqual(pending.length, 3)
  strictEqual(connection.send, send)

  // Complete responses in a different order from their requests.
  pending[1]()
  pending[0]()
  pending[2]()
  const [rawResponse, decodedResponse, explicitResponse] = await Promise.all([raw, decoded, explicit])
  const rawBatch = rawResponse.responses[0].partitions[0].records![0]
  deepStrictEqual(rawBatch.records, [])
  strictEqual(rawBatch.recordsCount, 1)
  deepStrictEqual(rawBatch.rawRecords, batch.buffer.subarray(61))
  for (const response of [decodedResponse, explicitResponse]) {
    const decodedBatch = response.responses[0].partitions[0].records![0]
    strictEqual(decodedBatch.records[0].value!.toString(), 'value')
    strictEqual('rawRecords' in decodedBatch, false)
    strictEqual('recordsCount' in decodedBatch, false)
  }
})

test('read-committed raw fetches do not decode control or aborted records', async t => {
  const control = createRecordsBatch([{ topic: 'topic', value: Buffer.from('control') }], { compression: 'gzip', producerId: 1n })
  control.buffer.writeInt16BE(control.buffer.readInt16BE(21) | IS_CONTROL | IS_TRANSACTIONAL, 21)
  const data = createRecordsBatch([{ topic: 'topic', value: Buffer.from('data') }], { compression: 'gzip', producerId: 1n })
  data.buffer.writeInt16BE(data.buffer.readInt16BE(21) | IS_TRANSACTIONAL, 21)
  const decompress = t.mock.method(compressionsAlgorithms.gzip, 'decompressSync', () => {
    throw new Error('Raw control records must not be decompressed.')
  })
  const { consumer, pending, options } = createFetchFixture(t, [control, data], true)
  const result = consumer.fetch({ ...options, rawRecords: true, isolationLevel: FetchIsolationLevels.READ_COMMITTED })
  pending[0]()

  const response = await result
  const records = response.responses[0].partitions[0].records!
  strictEqual(records.length, 2)
  strictEqual(records[0].attributes & IS_CONTROL, IS_CONTROL)
  strictEqual(records[1].attributes & IS_TRANSACTIONAL, IS_TRANSACTIONAL)
  strictEqual(decompress.mock.callCount(), 0)
  for (const [index, batch] of records.entries()) {
    deepStrictEqual(batch.records, [])
    strictEqual(batch.recordsCount, 1)
    deepStrictEqual(batch.rawRecords, [control, data][index].buffer.subarray(61))
  }
})

test('a failed raw fetch does not affect the context of the next fetch', async t => {
  const batch = createRecordsBatch([{ topic: 'topic', value: Buffer.from('value') }])
  const { consumer, pending, options, reader } = createFetchFixture(t, [batch])
  const result = consumer.fetch({ ...options, rawRecords: true })
  const readArray = t.mock.method(reader, 'readArray', () => {
    throw new Error('Parser failed.')
  })
  pending[0]()
  await rejects(result, /Parser failed/)

  readArray.mock.restore()
  const decoded = consumer.fetch(options)
  pending[1]()
  const response = await decoded
  strictEqual(response.responses[0].partitions[0].records![0].records[0].value!.toString(), 'value')
})
