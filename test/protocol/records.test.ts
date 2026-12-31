import { DynamicBuffer } from '@platformatic/dynamic-buffer'
import { deepStrictEqual, ok, strictEqual, throws } from 'node:assert'
import test from 'node:test'
import { gunzipSync } from 'node:zlib'
import {
  compressionsAlgorithms,
  type CorruptedRecordsBatchError,
  createRecord,
  createRecordsBatch,
  createRecordsBatchAsync,
  decodeRawRecordsBatch,
  NumericMap,
  Reader,
  readRecord,
  readRecordsBatch,
  readRecordsBatches,
  Writer,
  type CompressionAlgorithmSpecification,
  type Message,
  type MessageRecord
} from '../../src/index.ts'
import { clearBufferPool, idlePooledBytes, releaseBuffer } from '../../src/protocol/buffer-pool.ts'

for (const compression of ['none', 'gzip', 'snappy', 'lz4', 'zstd'] as const) {
  test(`raw batches preserve ${compression} records without decoding`, t => {
    const algorithm = compressionsAlgorithms[compression]
    if (!algorithm.available) {
      t.skip('Compression algorithm is unavailable.')
      return
    }

    const writer = createRecordsBatch(
      [{ topic: 'topic', value: Buffer.from('value'), headers: new Map([[Buffer.from('key'), Buffer.from('header')]]) }],
      { compression }
    )
    const decoded = readRecordsBatch(Reader.from(writer))
    const decompress = t.mock.method(algorithm, 'decompressSync', () => {
      throw new Error('Raw records must not be decompressed.')
    })
    const reader = Reader.from(Buffer.concat([writer.buffer, writer.buffer]))
    const batches = readRecordsBatches(reader, true)

    strictEqual(batches.length, 2)
    strictEqual(reader.remaining, 0)
    strictEqual(decompress.mock.callCount(), 0)
    for (const batch of batches) {
      deepStrictEqual(batch.records, [])
      strictEqual(batch.recordsCount, 1)
      ok(Buffer.isBuffer(batch.rawRecords))
      deepStrictEqual(batch.rawRecords, writer.buffer.subarray(61))
      const { rawRecords, recordsCount, ...metadata } = batch
      deepStrictEqual(metadata, { ...decoded, records: [] })
    }
    strictEqual('rawRecords' in decoded, false)
    strictEqual('recordsCount' in decoded, false)
  })
}

test('raw batches do not parse malformed records', () => {
  const writer = createRecordsBatch([{ topic: 'topic', value: Buffer.from('value') }])
  const buffer = Buffer.from(writer.buffer)
  buffer.fill(0xff, 61)

  const reader = Reader.from(buffer)
  const batch = readRecordsBatch(reader, true)
  deepStrictEqual(batch.records, [])
  strictEqual(batch.recordsCount, 1)
  deepStrictEqual(batch.rawRecords, buffer.subarray(61))
})

for (const checkCrcs of [false, true]) {
  test(`records which span several chunks are decoded on demand (checkCrcs: ${checkCrcs})`, () => {
    const writer = createRecordsBatch(
      Array.from({ length: 10 }, (_, i) => ({ topic: 'topic', value: Buffer.from(`value-${i}`) })),
      { compression: 'gzip' }
    )
    const buffer = Buffer.from(writer.buffer)
    const middle = 61 + Math.floor((buffer.length - 61) / 2)
    const reader = Reader.from(new DynamicBuffer([buffer.subarray(0, middle), buffer.subarray(middle), buffer]))
    const [batch, next] = readRecordsBatches(reader, 'data', checkCrcs)

    strictEqual(reader.remaining, 0)
    deepStrictEqual(batch.records, [])
    // Without a CRC to check, the chunks are referenced rather than copied into a new buffer
    strictEqual(DynamicBuffer.isDynamicBuffer(batch.undecodedRecords), !checkCrcs)
    if (!checkCrcs) {
      strictEqual((batch.undecodedRecords as DynamicBuffer).buffers[0].buffer, buffer.buffer)
    }

    decodeRawRecordsBatch(batch)
    decodeRawRecordsBatch(next)
    strictEqual(batch.undecodedRecords, undefined)
    deepStrictEqual(batch.records, readRecordsBatch(Reader.from(buffer)).records)
    deepStrictEqual(next.records, batch.records)
  })
}

test('a single record is decoded at once, unless it is compressed', () => {
  for (const compression of ['none', 'gzip'] as const) {
    const writer = createRecordsBatch([{ topic: 'topic', value: Buffer.from('value') }], { compression })
    const batch = readRecordsBatch(Reader.from(writer), 'data')

    strictEqual(batch.records.length, compression === 'none' ? 1 : 0)
    strictEqual(typeof batch.undecodedRecords, compression === 'none' ? 'undefined' : 'object')
  }
})

test('raw parsing does not affect default decoding', () => {
  const writer = createRecordsBatch([{ topic: 'topic', value: Buffer.from('value') }])
  const reader = Reader.from(writer)
  deepStrictEqual(readRecordsBatch(reader, true).records, [])
  strictEqual(readRecordsBatch(Reader.from(writer)).records.length, 1)
})

test('custom messages and their JSON representation can omit timestampType', () => {
  const message: Message = {
    key: Buffer.from('key'),
    value: Buffer.from('value'),
    topic: 'test-topic',
    partition: 0,
    timestamp: 10n,
    headers: new Map(),
    headerEntries: [],
    offset: 0n,
    leaderEpoch: 0,
    metadata: { partition: { highWatermark: 1n, lastStableOffset: 1n, logStartOffset: 0n } },
    commit () {},
    toJSON () {
      const { highWatermark, lastStableOffset, logStartOffset } = this.metadata.partition

      return {
        key: this.key,
        value: this.value,
        topic: this.topic,
        partition: this.partition,
        timestamp: this.timestamp.toString(),
        headers: this.headerEntries,
        offset: this.offset.toString(),
        leaderEpoch: this.leaderEpoch,
        metadata: {
          partition: {
            highWatermark: highWatermark.toString(),
            lastStableOffset: lastStableOffset.toString(),
            logStartOffset: logStartOffset.toString()
          }
        }
      }
    }
  }

  strictEqual('timestampType' in message, false)
  strictEqual('timestampType' in message.toJSON(), false)
})

test('createRecord should create a buffer with the correct format', () => {
  const timestamp = BigInt(1720000000000) // Fixed timestamp for testing
  const firstTimestamp = BigInt(1720000000000) // Same timestamp for simplicity
  const message: MessageRecord = {
    key: Buffer.from('key'),
    value: Buffer.from('value'),
    headers: new Map([
      [Buffer.from('header1'), Buffer.from('value1')],
      [Buffer.from('header2'), Buffer.from('value2')]
    ]),
    topic: 'test-topic',
    timestamp
  }

  const offsetDelta = 5
  const recordBuffer = createRecord(message, offsetDelta, firstTimestamp)

  // Verify the record has the expected format
  const reader = Reader.from(recordBuffer)

  const length = reader.readVarInt()
  strictEqual(length > 0, true, 'Length should be greater than 0')

  const attributes = reader.readInt8()
  strictEqual(attributes, 0, 'Attributes should be 0')

  const timestampDelta = reader.readVarInt64()
  strictEqual(timestampDelta, 0n, 'Timestamp delta should be 0 (same as firstTimestamp)')

  const readOffsetDelta = reader.readVarInt()
  strictEqual(readOffsetDelta, offsetDelta, 'Offset delta should match')

  const key = reader.readVarIntBytes()
  ok(Buffer.isBuffer(key), 'Key should be a buffer')
  strictEqual(key.toString(), 'key', 'Key should match')

  const value = reader.readVarIntBytes()
  ok(Buffer.isBuffer(value), 'Value should be a buffer')
  strictEqual(value.toString(), 'value', 'Value should match')

  const headers = reader.readVarIntArray(r => [r.readVarIntBytes(), r.readVarIntBytes()])
  strictEqual(headers.length, 2, 'Should have two headers')
  strictEqual(headers[0][0]!.toString(), 'header1', 'First header key should match')
  strictEqual(headers[0][1]!.toString(), 'value1', 'First header value should match')
  strictEqual(headers[1][0]!.toString(), 'header2', 'Second header key should match')
  strictEqual(headers[1][1]!.toString(), 'value2', 'Second header value should match')
})

test('createRecord should handle null/undefined values', () => {
  const firstTimestamp = BigInt(1720000000000)
  const message: MessageRecord = {
    value: Buffer.from('value'),
    topic: 'test-topic'
    // No key, headers, or timestamp specified
  }

  const offsetDelta = 0
  const recordBuffer = createRecord(message, offsetDelta, firstTimestamp)

  const reader = Reader.from(recordBuffer)

  const length = reader.readVarInt()
  strictEqual(length > 0, true, 'Length should be greater than 0')

  reader.readInt8() // Skip attributes

  // When timestamp is not provided, it should use Date.now()
  const timestampDelta = reader.readVarInt64()
  strictEqual(typeof timestampDelta, 'bigint', 'Timestamp delta should be a bigint')

  reader.readVarInt() // Skip offset delta

  const key = reader.readVarIntBytes()
  // When key is not provided, appendVarIntBytes(undefined) writes null
  strictEqual(key, null, 'Key should be null')

  const value = reader.readVarIntBytes()
  ok(Buffer.isBuffer(value), 'Value should be a buffer')
  strictEqual(value.toString(), 'value', 'Value should match')

  const headers = reader.readVarIntArray(r => [r.readVarIntBytes(), r.readVarIntBytes()])
  strictEqual(headers.length, 0, 'Should have no headers')
})

test('readRecord should correctly parse a record buffer', () => {
  // Create a mock record buffer
  const writer = Writer.create()
    .appendVarInt(20) // Length
    .appendInt8(0) // Attributes
    .appendVarInt64(10n) // Timestamp delta
    .appendVarInt(5) // Offset delta
    .appendVarIntBytes(Buffer.from('key')) // Key
    .appendVarIntBytes(Buffer.from('value')) // Value
    .appendVarInt(2) // 2 headers
    .appendVarIntBytes(Buffer.from('header1'))
    .appendVarIntBytes(Buffer.from('value1'))
    .appendVarIntBytes(Buffer.from('header2'))
    .appendVarIntBytes(Buffer.from('value2'))

  const reader = Reader.from(writer)
  const record = readRecord(reader)

  strictEqual(record.length, 20, 'Length should match')
  strictEqual(record.attributes, 0, 'Attributes should match')
  strictEqual(record.timestampDelta, 10n, 'Timestamp delta should match')
  strictEqual(record.offsetDelta, 5, 'Offset delta should match')
  strictEqual(record.key!.toString(), 'key', 'Key should match')
  strictEqual(record.value!.toString(), 'value', 'Value should match')
  strictEqual(record.headers.length, 2, 'Should have two headers')
  strictEqual(record.headers[0][0]!.toString(), 'header1', 'First header key should match')
  strictEqual(record.headers[0][1]!.toString(), 'value1', 'First header value should match')
  strictEqual(record.headers[1][0]!.toString(), 'header2', 'Second header key should match')
  strictEqual(record.headers[1][1]!.toString(), 'value2', 'Second header value should match')
})

test('createRecordsBatch should create a batch with the correct format', () => {
  const messages: MessageRecord[] = [
    {
      key: Buffer.from('key1'),
      value: Buffer.from('value1'),
      topic: 'test-topic',
      partition: 0,
      timestamp: BigInt(1720000000000)
    },
    {
      key: Buffer.from('key2'),
      value: Buffer.from('value2'),
      topic: 'test-topic',
      partition: 0,
      timestamp: BigInt(1720000000100)
    }
  ]

  const options = {
    producerId: 123456789n,
    producerEpoch: 42,
    partitionLeaderEpoch: 5,
    compression: 'none' as const
  }

  const batchBuffer = createRecordsBatch(messages, options)

  // Verify the batch has the expected format
  const reader = Reader.from(batchBuffer)

  const firstOffset = reader.readInt64()
  strictEqual(firstOffset, 0n, 'First offset should be 0')

  const length = reader.readInt32()
  strictEqual(length > 0, true, 'Length should be greater than 0')

  const partitionLeaderEpoch = reader.readInt32()
  strictEqual(partitionLeaderEpoch, 5, 'Partition leader epoch should match')

  const magic = reader.readInt8()
  strictEqual(magic, 2, 'Magic should be 2')

  const crc = reader.readUnsignedInt32()
  strictEqual(typeof crc, 'number', 'CRC should be a number')

  const attributes = reader.readInt16()
  strictEqual(attributes, 0, 'Attributes should be 0 for no compression')

  const lastOffsetDelta = reader.readInt32()
  strictEqual(lastOffsetDelta, 1, 'Last offset delta should be 1')

  const firstTimestamp = reader.readInt64()
  strictEqual(firstTimestamp, BigInt(1720000000000), 'First timestamp should match')

  const maxTimestamp = reader.readInt64()
  strictEqual(maxTimestamp, BigInt(1720000000100), 'Max timestamp should match')

  const producerId = reader.readInt64()
  strictEqual(producerId, 123456789n, 'Producer ID should match')

  const producerEpoch = reader.readInt16()
  strictEqual(producerEpoch, 42, 'Producer epoch should match')

  const firstSequence = reader.readInt32()
  strictEqual(firstSequence, 0, 'First sequence should be 0')

  const recordsLength = reader.readInt32()
  strictEqual(recordsLength, 2, 'Records length should be 2')

  // Verify each record
  const record1 = readRecord(reader)
  strictEqual(record1.offsetDelta, 0, 'First record offset delta should be 0')
  strictEqual(record1.key!.toString(), 'key1', 'First record key should match')
  strictEqual(record1.value!.toString(), 'value1', 'First record value should match')

  const record2 = readRecord(reader)
  strictEqual(record2.offsetDelta, 1, 'Second record offset delta should be 1')
  strictEqual(record2.key!.toString(), 'key2', 'Second record key should match')
  strictEqual(record2.value!.toString(), 'value2', 'Second record value should match')
})

test('createRecordsBatch should handle minimal options', () => {
  const messages: MessageRecord[] = [
    {
      value: Buffer.from('value'),
      topic: 'test-topic'
    }
  ]

  // Minimal options
  const options = {
    producerId: 0n,
    compression: 'none' as const
  }

  const batchBuffer = createRecordsBatch(messages, options)

  // Just verify we can read it without errors
  const reader = Reader.from(batchBuffer)
  const batch = readRecordsBatch(reader)

  strictEqual(batch.records.length, 1, 'Should have one record')
  strictEqual(batch.records[0].value!.toString(), 'value', 'Record value should match')
})

test('createRecordsBatch with compression should compress the records', () => {
  const messages: MessageRecord[] = [
    {
      value: Buffer.from('value1'.repeat(100)), // Make it bigger to see compression effect
      topic: 'test-topic'
    },
    {
      value: Buffer.from('value2'.repeat(100)),
      topic: 'test-topic'
    }
  ]

  // Use gzip compression
  const options = {
    producerId: 0n,
    compression: 'gzip' as const
  }

  const batchBuffer = createRecordsBatch(messages, options)

  // Verify it's compressed
  const reader = Reader.from(batchBuffer)
  const batch = readRecordsBatch(reader)

  strictEqual(batch.attributes & 0b111, 1, 'Attributes should have gzip compression bit set')
  strictEqual(batch.records.length, 2, 'Should have two records after decompression')
  strictEqual(batch.records[0].value!.toString(), 'value1'.repeat(100), 'First record value should match')
  strictEqual(batch.records[1].value!.toString(), 'value2'.repeat(100), 'Second record value should match')
})

test('createRecordsBatchAsync should use asynchronous gzip compression', async t => {
  const compressSync = t.mock.method(compressionsAlgorithms.gzip, 'compressSync', () => {
    throw new Error('synchronous gzip should not be used')
  })
  const messages = [
    {
      value: Buffer.from('value1'.repeat(100)),
      topic: 'test-topic'
    },
    {
      value: Buffer.from('value2'.repeat(100)),
      topic: 'test-topic'
    }
  ]

  const writer = await createRecordsBatchAsync(messages, { compression: 'gzip' })
  const batch = readRecordsBatch(Reader.from(writer))

  strictEqual(compressSync.mock.calls.length, 0)
  strictEqual(batch.attributes & 0b111, 1)
  strictEqual(batch.records.length, 2)
  strictEqual(batch.records[0].value!.toString(), 'value1'.repeat(100))
  strictEqual(batch.records[1].value!.toString(), 'value2'.repeat(100))
})

test('createRecordsBatch should throw on unsupported compression', () => {
  const messages: MessageRecord[] = [
    {
      value: Buffer.from('value'),
      topic: 'test-topic'
    }
  ]

  // Invalid compression
  const options = {
    producerId: 0n,
    compression: 'invalid-algorithm' as any
  }

  let error: Error | null = null
  try {
    createRecordsBatch(messages, options)
  } catch (err: any) {
    error = err
  }

  ok(error instanceof Error, 'Should throw an error')
  strictEqual(error!.message, 'Unsupported compression algorithm invalid-algorithm')
})

test('createRecordsBatch should handle transactionalId', () => {
  const messages: MessageRecord[] = [
    {
      value: Buffer.from('value'),
      topic: 'test-topic'
    }
  ]

  const options = {
    producerId: 0n,
    compression: 'none' as const,
    transactionalId: 'transaction-1'
  }

  const batchBuffer = createRecordsBatch(messages, options)

  // Verify transaction bit is set
  const reader = Reader.from(batchBuffer)
  reader.readInt64() // firstOffset
  reader.readInt32() // length
  reader.readInt32() // partitionLeaderEpoch
  reader.readInt8() // magic
  reader.readUnsignedInt32() // crc

  const attributes = reader.readInt16()
  strictEqual((attributes & 0b10000) !== 0, true, 'Transaction bit should be set')
})

test('createRecordsBatch should handle sequence numbers', () => {
  const messages: MessageRecord[] = [
    {
      value: Buffer.from('value'),
      topic: 'test-topic',
      partition: 0
    }
  ]

  // Need to use NumericMap class for sequences, not a regular Map
  const sequencesMap = new NumericMap()
  sequencesMap.set('test-topic:0', 42)

  const options = {
    producerId: 0n,
    compression: 'none' as const,
    sequences: sequencesMap
  }

  const batchBuffer = createRecordsBatch(messages, options)

  // Verify first sequence is read from the map
  const reader = Reader.from(batchBuffer)
  reader.readInt64() // firstOffset
  reader.readInt32() // length
  reader.readInt32() // partitionLeaderEpoch
  reader.readInt8() // magic
  reader.readUnsignedInt32() // crc
  reader.readInt16() // attributes
  reader.readInt32() // lastOffsetDelta
  reader.readInt64() // firstTimestamp
  reader.readInt64() // maxTimestamp
  reader.readInt64() // producerId
  reader.readInt16() // producerEpoch

  const firstSequence = reader.readInt32()
  strictEqual(firstSequence, 42, 'First sequence should match the one in the map')
})

test('readRecordsBatch should handle records with compression', () => {
  // First, create a compressed batch
  const messages: MessageRecord[] = [
    {
      value: Buffer.from('compressed1'),
      topic: 'test-topic'
    },
    {
      value: Buffer.from('compressed2'),
      topic: 'test-topic'
    }
  ]

  const options = {
    producerId: 0n,
    compression: 'gzip' as const
  }

  const batchBuffer = createRecordsBatch(messages, options)

  // Now read and verify it
  const reader = Reader.from(batchBuffer)
  const batch = readRecordsBatch(reader)

  strictEqual(batch.attributes & 0b111, 1, 'Attributes should have gzip compression bit set')
  strictEqual(batch.records.length, 2, 'Should have two records')
  strictEqual(batch.records[0].value!.toString(), 'compressed1', 'First record value should match')
  strictEqual(batch.records[1].value!.toString(), 'compressed2', 'Second record value should match')
})

test('readRecordsBatch should throw on unsupported compression bitmask', () => {
  // Create a mock batch with an invalid compression bitmask
  const writer = Writer.create()
    .appendInt64(0n) // firstOffset
    .appendInt32(100) // length
    .appendInt32(0) // partitionLeaderEpoch
    .appendInt8(2) // magic
    .appendUnsignedInt32(0) // crc
    .appendInt16(0b111111) // attributes with invalid compression bits
    .appendInt32(0) // lastOffsetDelta
    .appendInt64(0n) // firstTimestamp
    .appendInt64(0n) // maxTimestamp
    .appendInt64(0n) // producerId
    .appendInt16(0) // producerEpoch
    .appendInt32(0) // firstSequence
    .appendInt32(0) // recordsLength

  const reader = Reader.from(writer)

  let error: Error | null = null
  try {
    readRecordsBatch(reader)
  } catch (err: any) {
    error = err
  }

  ok(error instanceof Error, 'Should throw an error')
  ok(
    error!.message.includes('Unsupported compression algorithm with bitmask'),
    'Error message should mention unsupported compression'
  )
})

// Test integration of createRecordsBatch and readRecordsBatch
test('createRecordsBatch and readRecordsBatch should be symmetrical', () => {
  const timestamp1 = BigInt(1720000000000)
  const timestamp2 = BigInt(1720000000100)

  const messages: MessageRecord[] = [
    {
      key: Buffer.from('roundtrip-key-1'),
      value: Buffer.from('roundtrip-value-1'),
      headers: new Map([[Buffer.from('header1'), Buffer.from('header-value-1')]]),
      topic: 'roundtrip-topic',
      partition: 2,
      timestamp: timestamp1
    },
    {
      key: Buffer.from('roundtrip-key-2'),
      value: Buffer.from('roundtrip-value-2'),
      headers: new Map([[Buffer.from('header2'), Buffer.from('header-value-2')]]),
      topic: 'roundtrip-topic',
      partition: 2,
      timestamp: timestamp2
    }
  ]

  const options = {
    producerId: 9876543210n,
    producerEpoch: 21,
    compression: 'none' as const
  }

  // Create a batch
  const batchBuffer = createRecordsBatch(messages, options)

  // Read it back
  const reader = Reader.from(batchBuffer)
  const batch = readRecordsBatch(reader)

  // Verify all the fields match
  strictEqual(batch.firstOffset, 0n, 'First offset should be 0')
  strictEqual(batch.partitionLeaderEpoch, 0, 'Partition leader epoch should be default 0')
  strictEqual(batch.magic, 2, 'Magic should be 2')
  strictEqual(batch.attributes, 0, 'Attributes should be 0')
  strictEqual(batch.lastOffsetDelta, 1, 'Last offset delta should be 1')
  strictEqual(batch.firstTimestamp, timestamp1, 'First timestamp should match')
  strictEqual(batch.maxTimestamp, timestamp2, 'Max timestamp should match')
  strictEqual(batch.producerId, 9876543210n, 'Producer ID should match')
  strictEqual(batch.producerEpoch, 21, 'Producer epoch should match')

  // Verify records
  strictEqual(batch.records.length, 2, 'Should have two records')

  // First record
  strictEqual(batch.records[0].offsetDelta, 0, 'First record offset delta should be 0')
  strictEqual(batch.records[0].key!.toString(), 'roundtrip-key-1', 'First record key should match')
  strictEqual(batch.records[0].value!.toString(), 'roundtrip-value-1', 'First record value should match')
  strictEqual(batch.records[0].headers.length, 1, 'First record should have one header')
  strictEqual(batch.records[0].headers[0][0]!.toString(), 'header1', 'First record header key should match')
  strictEqual(batch.records[0].headers[0][1]!.toString(), 'header-value-1', 'First record header value should match')

  // Second record
  strictEqual(batch.records[1].offsetDelta, 1, 'Second record offset delta should be 1')
  strictEqual(batch.records[1].key!.toString(), 'roundtrip-key-2', 'Second record key should match')
  strictEqual(batch.records[1].value!.toString(), 'roundtrip-value-2', 'Second record value should match')
  strictEqual(batch.records[1].headers.length, 1, 'Second record should have one header')
  strictEqual(batch.records[1].headers[0][0]!.toString(), 'header2', 'Second record header key should match')
  strictEqual(batch.records[1].headers[0][1]!.toString(), 'header-value-2', 'Second record header value should match')
})

// Tests with various compression algorithms
// Note: Skip these if optional compression libraries aren't available
for (const [compression, algorithm] of Object.entries<CompressionAlgorithmSpecification>(compressionsAlgorithms)) {
  test(
    `createRecordsBatch and readRecordsBatch with ${compression} compression`,
    { skip: !algorithm.available },
    () => {
      const messages: MessageRecord[] = [
        {
          key: Buffer.from('compress-key'),
          value: Buffer.from('compress-value'.repeat(10)),
          topic: 'compress-topic'
        }
      ]

      const options = {
        producerId: 0n,
        compression: compression as any
      }

      // Create a compressed batch
      const batchBuffer = createRecordsBatch(messages, options)

      // Read it back
      const reader = Reader.from(batchBuffer)
      const batch = readRecordsBatch(reader)

      // Verify compression was used and data is correct
      strictEqual(
        batch.attributes & 0b111,
        algorithm.bitmask,
        `Attributes should have ${compression} compression bit set`
      )
      strictEqual(batch.records.length, 1, 'Should have one record')
      strictEqual(batch.records[0].key!.toString(), 'compress-key', 'Record key should match')
      strictEqual(batch.records[0].value!.toString(), 'compress-value'.repeat(10), 'Record value should match')
    }
  )
}

test('readRecordsBatch decodes the same records as readRecord, however the data is chunked', () => {
  let seed = 1234

  function random (max: number): number {
    seed = (seed * 1103515245 + 12345) & 0x7fffffff
    return seed % max
  }

  function bytes (max: number): Buffer {
    const buffer = Buffer.allocUnsafe(random(max))

    for (let i = 0; i < buffer.length; i++) {
      buffer[i] = random(256)
    }

    return buffer
  }

  // Deltas which need from one to ten bytes as varints, in both directions
  const deltas = [0n, 1n, -1n, 63n, 64n, 8191n, -8192n, 134217727n, 134217728n, -134217729n, 2n ** 40n, -(2n ** 62n)]

  for (const compression of ['none', 'gzip'] as const) {
    for (let iteration = 0; iteration < 50; iteration++) {
      const firstTimestamp = 2n ** 62n + BigInt(random(1000))
      const messages: MessageRecord[] = []

      for (let i = 0; i < 1 + random(40); i++) {
        const headers = new Map<Buffer, Buffer>()

        for (let j = 0; j < random(4); j++) {
          headers.set(bytes(20), bytes(300))
        }

        messages.push({
          topic: 'topic',
          partition: 0,
          key: random(4) === 0 ? undefined : bytes(40),
          value: bytes(random(10) === 0 ? 70000 : 200),
          headers,
          timestamp: i === 0 ? firstTimestamp : firstTimestamp + deltas[random(deltas.length)]
        })
      }

      const encoded = createRecordsBatch(messages, { compression }).buffer

      // Split the batch in chunks of random sizes, and surround it with other data
      const chunks: Buffer[] = [bytes(10)]
      const prefix = chunks[0].length

      for (let position = 0; position < encoded.length;) {
        const size = 1 + random(random(3) === 0 ? 100000 : 50)
        chunks.push(encoded.subarray(position, position + size))
        position += size
      }

      chunks.push(bytes(10))

      const reader = Reader.from(new DynamicBuffer(chunks))
      reader.skip(prefix)
      const batch = readRecordsBatch(reader)

      strictEqual(reader.position, prefix + encoded.length)
      strictEqual(batch.records.length, messages.length)

      // Decode the records one by one through the Reader
      let expectedReader = Reader.from(encoded)
      expectedReader.skip(57)
      const count = expectedReader.readInt32()

      if (compression !== 'none') {
        expectedReader = Reader.from(gunzipSync(encoded.subarray(61)))
      }

      const expected = []
      for (let i = 0; i < count; i++) {
        expected.push(readRecord(expectedReader))
      }

      deepStrictEqual(batch.records, expected)
    }
  }
})

test('readRecordsBatch throws when the records are truncated', () => {
  const messages: MessageRecord[] = [
    { topic: 'topic', partition: 0, key: Buffer.from('key'), value: Buffer.from('value'), timestamp: 1n }
  ]
  const encoded = createRecordsBatch(messages).buffer

  // Claim more records than the batch contains
  encoded.writeInt32BE(5, 57)

  throws(() => readRecordsBatch(Reader.from(encoded)), { code: 'OUT_OF_BOUNDS' })
})

function createHeaderOnlyBatch (length: number): Buffer {
  const messages: MessageRecord[] = [
    { topic: 'topic', partition: 0, key: Buffer.from('key'), value: Buffer.from('value'), timestamp: 1n }
  ]
  const batch = Buffer.from(createRecordsBatch(messages).buffer.subarray(0, 61))

  batch.writeInt32BE(length, 8) // Length
  batch.writeInt32BE(0, 57) // Records count

  return batch
}

test('readRecordsBatch throws when the batch is shorter than its header', () => {
  for (let length = -64; length <= 48; length++) {
    throws(() => readRecordsBatch(Reader.from(createHeaderOnlyBatch(length))), { code: 'OUT_OF_BOUNDS' }, `length ${length}`)
  }
})

test('readRecordsBatch decodes a batch that only has its header', () => {
  const reader = Reader.from(createHeaderOnlyBatch(49))
  const batch = readRecordsBatch(reader)

  strictEqual(batch.length, 49)
  deepStrictEqual(batch.records, [])
  strictEqual(reader.position, 61)
})

test('readRecordsBatches throws when a batch is shorter than its header', () => {
  const messages: MessageRecord[] = [
    { topic: 'topic', partition: 0, key: Buffer.from('key'), value: Buffer.from('value'), timestamp: 1n }
  ]
  const valid = createRecordsBatch(messages).buffer

  for (const length of [0, 48]) {
    throws(
      () => readRecordsBatches(Reader.from(Buffer.concat([valid, createHeaderOnlyBatch(length)]))),
      { code: 'OUT_OF_BOUNDS' },
      `length ${length}`
    )
  }
})

test('readRecordsBatch throws when the headers count of a record exceeds the remaining data', () => {
  const messages: MessageRecord[] = [
    { topic: 'topic', partition: 0, key: Buffer.from('key'), value: Buffer.from('value'), timestamp: 1n }
  ]
  const encoded = createRecordsBatch(messages).buffer

  // The record has no headers, so the count is its last byte: claim 63 of them
  strictEqual(encoded[encoded.length - 1], 0)
  encoded[encoded.length - 1] = 0x7e

  throws(() => readRecordsBatch(Reader.from(encoded)), { code: 'OUT_OF_BOUNDS' })
})

test('readRecordsBatch tolerates a negative headers count', () => {
  const messages: MessageRecord[] = [
    { topic: 'topic', partition: 0, key: Buffer.from('key'), value: Buffer.from('value'), timestamp: 1n }
  ]
  const encoded = createRecordsBatch(messages).buffer

  // -1 as a zigzag varint
  encoded[encoded.length - 1] = 0x01

  deepStrictEqual(readRecordsBatch(Reader.from(encoded)).records[0].headers, [])
})

test('createRecordsBatch returns the batch as a single buffer', () => {
  const messages: MessageRecord[] = []
  for (let i = 0; i < 100; i++) {
    messages.push({ topic: 'topic', partition: 0, key: Buffer.from(`key-${i}`), value: Buffer.from(`value-${i}`) })
  }

  for (const compression of ['none', 'gzip'] as const) {
    const writer = createRecordsBatch(messages, { compression })

    // Whoever serializes the batch next must not have to merge several small buffers for each record
    strictEqual(writer.buffers.length, 1)

    const batch = readRecordsBatch(Reader.from(writer))
    strictEqual(batch.length, writer.length - 12)
    strictEqual(batch.records.length, 100)
    strictEqual(batch.records[99].key!.toString(), 'key-99')
    strictEqual(batch.records[99].value!.toString(), 'value-99')
  }
})

test('createRecordsBatch encodes records exactly as createRecord does', () => {
  const messages: MessageRecord[] = [
    { topic: 'topic', partition: 0, value: Buffer.from('first'), timestamp: 1000n },
    { topic: 'topic', partition: 0, key: Buffer.alloc(0), value: Buffer.alloc(0), timestamp: 1001n },
    { topic: 'topic', partition: 0, key: Buffer.alloc(200, 1), value: Buffer.alloc(20000, 2), timestamp: 999n },
    {
      topic: 'topic',
      partition: 0,
      key: Buffer.from('key'),
      value: Buffer.from('value'),
      headers: new Map([
        [Buffer.from('a'), Buffer.from('1')],
        [Buffer.from('b'), Buffer.alloc(0)]
      ]),
      timestamp: 1000n + 2n ** 31n - 1n
    },
    { topic: 'topic', partition: 0, value: Buffer.from('last'), headers: new Map(), timestamp: 1000n - 2n ** 31n }
  ]

  const expected = Buffer.concat(messages.map((message, i) => createRecord({ ...message }, i, 1000n).buffer))
  const batch = createRecordsBatch(messages).buffer

  deepStrictEqual(batch.subarray(61), expected)
})

test('createRecordsBatch preserves timestamps which are far from the first one', () => {
  const firstTimestamp = 1_700_000_000_000n
  // More than 2 ** 31 milliseconds, which is about 24 days, in both directions and up to the int64 limits
  const deltas = [0n, 2n ** 31n, -(2n ** 31n) - 1n, 2n ** 40n, -(2n ** 40n), 2n ** 62n, -(2n ** 62n)]

  const messages: MessageRecord[] = deltas.map(delta => {
    return { topic: 'topic', partition: 0, value: Buffer.from('value'), timestamp: firstTimestamp + delta }
  })

  const batch = readRecordsBatch(Reader.from(createRecordsBatch(messages)))

  strictEqual(batch.firstTimestamp, firstTimestamp)
  strictEqual(batch.maxTimestamp, firstTimestamp + 2n ** 62n)
  deepStrictEqual(
    batch.records.map(record => record.timestampDelta),
    deltas
  )
})

test('createRecordsBatch should take the buffer of a large batch from the pool', () => {
  clearBufferPool()

  const messages: MessageRecord[] = []
  for (let i = 0; i < 20; i++) {
    messages.push({ topic: 'topic', partition: 0, key: Buffer.from(`key-${i}`), value: Buffer.alloc(1024, i), timestamp: 0n })
  }

  const batch = createRecordsBatch(messages).buffer
  const copy = Buffer.from(batch)

  // Nothing is given back until the buffer is released
  strictEqual(idlePooledBytes(), 0)
  releaseBuffer(batch)
  strictEqual(idlePooledBytes(), 32768)

  // The same memory is used again and the batch is encoded in the same way
  const again = createRecordsBatch(messages).buffer
  strictEqual(again.buffer, batch.buffer)
  strictEqual(idlePooledBytes(), 0)
  deepStrictEqual(again, copy)

  const decoded = readRecordsBatch(Reader.from(again))
  strictEqual(decoded.records.length, 20)
  deepStrictEqual(decoded.records[19].value, Buffer.alloc(1024, 19))
})

test('createRecordsBatch should release the uncompressed records of a compressed batch', async () => {
  clearBufferPool()

  const messages: MessageRecord[] = []
  for (let i = 0; i < 20; i++) {
    messages.push({ topic: 'topic', partition: 0, key: Buffer.from(`key-${i}`), value: Buffer.alloc(1024, i), timestamp: 0n })
  }

  // The compressed batch is small, so that only the uncompressed records come from the pool
  const batch = createRecordsBatch(messages, { compression: 'gzip' }).buffer
  ok(batch.length < 8192)
  strictEqual(idlePooledBytes(), 32768)

  const asyncBatch = (await createRecordsBatchAsync(messages, { compression: 'gzip' })).buffer
  strictEqual(idlePooledBytes(), 32768)

  for (const buffer of [batch, asyncBatch]) {
    const decoded = readRecordsBatch(Reader.from(buffer))
    strictEqual(decoded.records.length, 20)
    deepStrictEqual(decoded.records[19].value, Buffer.alloc(1024, 19))
  }
})

test('readRecordsBatch should accept a batch which matches its CRC when asked to verify it', () => {
  const messages = [
    { topic: 'topic', key: Buffer.from('key-1'), value: Buffer.from('value-1') },
    { topic: 'topic', key: Buffer.from('key-2'), value: Buffer.from('value-2') }
  ]

  for (const compression of [undefined, 'gzip'] as const) {
    const encoded = createRecordsBatch(messages, { compression }).buffer

    deepStrictEqual(readRecordsBatch(Reader.from(encoded), false, true), readRecordsBatch(Reader.from(encoded)))
    strictEqual(readRecordsBatch(Reader.from(encoded), false, true).records[1].value!.toString(), 'value-2')
  }
})

test('readRecordsBatch should accept a verified batch which spans several chunks', () => {
  const encoded = createRecordsBatch([{ topic: 'topic', value: Buffer.from('value') }]).buffer
  const chunked = new DynamicBuffer(encoded.subarray(0, 30))
  chunked.append(encoded.subarray(30, 70))
  chunked.append(encoded.subarray(70))

  deepStrictEqual(readRecordsBatch(new Reader(chunked), false, true), readRecordsBatch(Reader.from(encoded)))
})

test('readRecordsBatch should reject a batch which does not match its CRC when asked to verify it', () => {
  const encoded = Buffer.from(
    createRecordsBatch([{ topic: 'topic', key: Buffer.from('key'), value: Buffer.from('value') }]).buffer
  )
  const expectedCrc = encoded.readUInt32BE(17)

  // The last byte of the value of the record
  encoded[encoded.length - 2] ^= 0xff

  throws(
    () => readRecordsBatch(Reader.from(encoded), false, true),
    (error: CorruptedRecordsBatchError) => {
      strictEqual(error.code, 'PLT_KFK_CORRUPTED_RECORDS_BATCH')
      strictEqual(error.canRetry, false)
      strictEqual(error.firstOffset, 0n)
      strictEqual(error.crc, expectedCrc)
      ok(error.computedCrc !== expectedCrc)
      return true
    }
  )

  // The batch is read as it is when the verification is not requested
  strictEqual(readRecordsBatch(Reader.from(encoded)).records.length, 1)
})

test('readRecordsBatch should reject a batch whose header was changed after the CRC', () => {
  const encoded = Buffer.from(createRecordsBatch([{ topic: 'topic', value: Buffer.from('value') }]).buffer)

  // The last offset delta, which follows the attributes
  encoded.writeInt32BE(5, 23)

  throws(() => readRecordsBatch(Reader.from(encoded), false, true), { code: 'PLT_KFK_CORRUPTED_RECORDS_BATCH' })
})

test('readRecordsBatches should verify the CRC of every batch when asked to', () => {
  const first = createRecordsBatch([{ topic: 'topic', value: Buffer.from('first') }]).buffer
  const second = Buffer.from(createRecordsBatch([{ topic: 'topic', value: Buffer.from('second') }]).buffer)
  second[second.length - 2] ^= 0xff

  const encoded = Buffer.concat([first, second])

  strictEqual(readRecordsBatches(Reader.from(encoded)).length, 2)
  throws(() => readRecordsBatches(Reader.from(encoded), false, true), { code: 'PLT_KFK_CORRUPTED_RECORDS_BATCH' })
})

test('readRecordsBatch should verify the CRC of a raw batch when asked to', () => {
  const encoded = Buffer.from(createRecordsBatch([{ topic: 'topic', value: Buffer.from('value') }]).buffer)

  const batch = readRecordsBatch(Reader.from(encoded), true, true)
  deepStrictEqual(batch.records, [])
  strictEqual(batch.recordsCount, 1)
  deepStrictEqual(batch.rawRecords, encoded.subarray(61))

  encoded[encoded.length - 2] ^= 0xff

  throws(() => readRecordsBatch(Reader.from(encoded), true, true), { code: 'PLT_KFK_CORRUPTED_RECORDS_BATCH' })
  strictEqual(readRecordsBatch(Reader.from(encoded), true).recordsCount, 1)
})
