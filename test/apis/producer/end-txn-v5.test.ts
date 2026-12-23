import { deepStrictEqual, ok, throws } from 'node:assert'
import test from 'node:test'
import { endTxnV5 } from '../../../src/apis/index.ts'
import { Reader, ResponseError, Writer } from '../../../src/index.ts'

const { createRequest, parseResponse } = endTxnV5

test('createRequest serializes parameters correctly for commit', () => {
  const transactionalId = 'transaction-123'
  const producerId = 1234567890n
  const producerEpoch = 5
  const committed = true

  const writer = createRequest(transactionalId, producerId, producerEpoch, committed)

  ok(writer instanceof Writer, 'Should return a Writer instance')

  const reader = Reader.from(writer)

  deepStrictEqual(
    {
      transactionalId: reader.readString(),
      producerId: reader.readInt64(),
      producerEpoch: reader.readInt16(),
      committed: reader.readBoolean()
    },
    {
      transactionalId,
      producerId,
      producerEpoch,
      committed
    }
  )
})

test('createRequest serializes parameters correctly for abort', () => {
  const transactionalId = 'transaction-123'
  const producerId = 1234567890n
  const producerEpoch = 5
  const committed = false

  const writer = createRequest(transactionalId, producerId, producerEpoch, committed)

  ok(writer instanceof Writer, 'Should return a Writer instance')

  const reader = Reader.from(writer)

  deepStrictEqual(
    {
      transactionalId: reader.readString(),
      producerId: reader.readInt64(),
      producerEpoch: reader.readInt16(),
      committed: reader.readBoolean()
    },
    {
      transactionalId,
      producerId,
      producerEpoch,
      committed
    }
  )
})

test('parseResponse returns the producer ID and the epoch for the next transaction', () => {
  const writer = Writer.create()
    .appendInt32(0) // throttleTimeMs
    .appendInt16(0) // errorCode
    .appendInt64(1234567890n) // producerId
    .appendInt16(6) // producerEpoch
    .appendInt8(0) // Root tagged fields

  const response = parseResponse(1, 26, 5, Reader.from(writer))

  deepStrictEqual(response, {
    throttleTimeMs: 0,
    errorCode: 0,
    producerId: 1234567890n,
    producerEpoch: 6
  })
})

test('parseResponse handles response with throttling', () => {
  const writer = Writer.create()
    .appendInt32(100) // throttleTimeMs
    .appendInt16(0) // errorCode
    .appendInt64(42n) // producerId
    .appendInt16(0) // producerEpoch
    .appendInt8(0) // Root tagged fields

  const response = parseResponse(1, 26, 5, Reader.from(writer))

  deepStrictEqual(response, {
    throttleTimeMs: 100,
    errorCode: 0,
    producerId: 42n,
    producerEpoch: 0
  })
})

test('parseResponse throws error on non-zero error code', () => {
  const writer = Writer.create()
    .appendInt32(0) // throttleTimeMs
    .appendInt16(90) // errorCode (PRODUCER_FENCED)
    .appendInt64(-1n) // producerId
    .appendInt16(-1) // producerEpoch
    .appendInt8(0) // Root tagged fields

  throws(
    () => {
      parseResponse(1, 26, 5, Reader.from(writer))
    },
    (err: any) => {
      ok(err instanceof ResponseError, 'Should be a ResponseError')
      ok(
        err.message.includes('Received response with error while executing API'),
        'Error message should mention API execution error'
      )

      deepStrictEqual(err.response, {
        throttleTimeMs: 0,
        errorCode: 90,
        producerId: -1n,
        producerEpoch: -1
      })

      return true
    }
  )
})
