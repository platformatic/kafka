import { deepStrictEqual, ok, strictEqual, throws } from 'node:assert'
import test from 'node:test'
import { alterShareGroupOffsetsV0 } from '../../../src/apis/index.ts'
import { Reader, ResponseError, Writer } from '../../../src/index.ts'
import { type AlterShareGroupOffsetsResponse } from '../../../src/apis/admin/alter-share-group-offsets-v0.ts'

const { api, createRequest, parseResponse } = alterShareGroupOffsetsV0

const topicId = '12345678-1234-1234-1234-123456789012'

function writeResponse (response: AlterShareGroupOffsetsResponse): Writer {
  return Writer.create()
    .appendInt32(response.throttleTimeMs)
    .appendInt16(response.errorCode)
    .appendString(response.errorMessage)
    .appendArray(response.responses, (w, t) => {
      w.appendString(t.topicName)
        .appendUUID(t.topicId)
        .appendArray(t.partitions, (w, p) => {
          w.appendInt32(p.partitionIndex).appendInt16(p.errorCode).appendString(p.errorMessage)
        })
    })
    .appendTaggedFields()
}

function createResponse (overrides: Partial<AlterShareGroupOffsetsResponse> = {}): AlterShareGroupOffsetsResponse {
  return {
    throttleTimeMs: 5,
    errorCode: 0,
    errorMessage: null,
    responses: [
      {
        topicName: 'topic',
        topicId,
        partitions: [
          { partitionIndex: 0, errorCode: 0, errorMessage: null },
          { partitionIndex: 1, errorCode: 0, errorMessage: null }
        ]
      }
    ],
    ...overrides
  }
}

test('api is AlterShareGroupOffsets v0', () => {
  strictEqual(api.key, 91)
  strictEqual(api.version, 0)
})

test('createRequest serializes the group and the start offsets', () => {
  const reader = Reader.from(
    createRequest('group', [
      {
        topicName: 'topic',
        partitions: [
          { partitionIndex: 0, startOffset: 10n },
          { partitionIndex: 1, startOffset: 20n }
        ]
      }
    ])
  )

  strictEqual(reader.readString(), 'group')
  deepStrictEqual(
    reader.readArray(r => {
      return {
        topicName: r.readString(),
        partitions: r.readArray(r => ({ partitionIndex: r.readInt32(), startOffset: r.readInt64() }))
      }
    }),
    [
      {
        topicName: 'topic',
        partitions: [
          { partitionIndex: 0, startOffset: 10n },
          { partitionIndex: 1, startOffset: 20n }
        ]
      }
    ]
  )
  reader.readTaggedFields()
  strictEqual(reader.remaining, 0)
})

test('parseResponse parses the results of the partitions', () => {
  const response = createResponse()
  const reader = Reader.from(writeResponse(response))

  deepStrictEqual(parseResponse(1, 91, 0, reader), response)
  strictEqual(reader.remaining, 0)
})

test('parseResponse throws ResponseError for a failing partition', () => {
  const response = createResponse()
  response.responses[0].partitions[1] = { partitionIndex: 1, errorCode: 3, errorMessage: 'Unknown partition.' }

  throws(
    () => parseResponse(1, 91, 0, Reader.from(writeResponse(response))),
    (err: any) => {
      ok(err instanceof ResponseError)
      deepStrictEqual(err.response, response)
      deepStrictEqual(
        err.errors.map((e: any) => [e.path, e.apiId, e.serverErrorMessage]),
        [['/responses/0/partitions/1', 'UNKNOWN_TOPIC_OR_PARTITION', 'Unknown partition.']]
      )
      return true
    }
  )
})

test('parseResponse throws ResponseError for a failing group', () => {
  const response = createResponse({ errorCode: 68, errorMessage: 'The group is not empty.', responses: [] })

  throws(
    () => parseResponse(1, 91, 0, Reader.from(writeResponse(response))),
    (err: any) => {
      ok(err instanceof ResponseError)
      deepStrictEqual(
        err.errors.map((e: any) => [e.path, e.apiId, e.serverErrorMessage]),
        [['', 'NON_EMPTY_GROUP', 'The group is not empty.']]
      )
      return true
    }
  )
})
