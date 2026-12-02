import { deepStrictEqual, ok, strictEqual, throws } from 'node:assert'
import test from 'node:test'
import { deleteShareGroupOffsetsV0 } from '../../../src/apis/index.ts'
import { Reader, ResponseError, Writer } from '../../../src/index.ts'
import { type DeleteShareGroupOffsetsResponse } from '../../../src/apis/admin/delete-share-group-offsets-v0.ts'

const { api, createRequest, parseResponse } = deleteShareGroupOffsetsV0

const topicId = '12345678-1234-1234-1234-123456789012'

function writeResponse (response: DeleteShareGroupOffsetsResponse): Writer {
  return Writer.create()
    .appendInt32(response.throttleTimeMs)
    .appendInt16(response.errorCode)
    .appendString(response.errorMessage)
    .appendArray(response.responses, (w, t) => {
      w.appendString(t.topicName).appendUUID(t.topicId).appendInt16(t.errorCode).appendString(t.errorMessage)
    })
    .appendTaggedFields()
}

test('api is DeleteShareGroupOffsets v0', () => {
  strictEqual(api.key, 92)
  strictEqual(api.version, 0)
})

test('createRequest serializes the group and the topics', () => {
  const reader = Reader.from(createRequest('group', ['topic-1', 'topic-2']))

  strictEqual(reader.readString(), 'group')
  deepStrictEqual(
    reader.readArray(r => r.readString()),
    ['topic-1', 'topic-2']
  )
  reader.readTaggedFields()
  strictEqual(reader.remaining, 0)
})

test('parseResponse parses the results of the topics', () => {
  const response: DeleteShareGroupOffsetsResponse = {
    throttleTimeMs: 5,
    errorCode: 0,
    errorMessage: null,
    responses: [{ topicName: 'topic', topicId, errorCode: 0, errorMessage: null }]
  }
  const reader = Reader.from(writeResponse(response))

  deepStrictEqual(parseResponse(1, 92, 0, reader), response)
  strictEqual(reader.remaining, 0)
})

test('parseResponse throws ResponseError for a failing topic and a failing group', () => {
  const response: DeleteShareGroupOffsetsResponse = {
    throttleTimeMs: 0,
    errorCode: 69,
    errorMessage: 'Group not found.',
    responses: [
      { topicName: 'topic', topicId, errorCode: 0, errorMessage: null },
      { topicName: 'other', topicId, errorCode: 3, errorMessage: 'There is no offset information to delete.' }
    ]
  }

  throws(
    () => parseResponse(1, 92, 0, Reader.from(writeResponse(response))),
    (err: any) => {
      ok(err instanceof ResponseError)
      deepStrictEqual(err.response, response)
      deepStrictEqual(
        err.errors.map((e: any) => [e.path, e.apiId, e.serverErrorMessage]),
        [
          ['/responses/1', 'UNKNOWN_TOPIC_OR_PARTITION', 'There is no offset information to delete.'],
          ['', 'GROUP_ID_NOT_FOUND', 'Group not found.']
        ]
      )
      return true
    }
  )
})
