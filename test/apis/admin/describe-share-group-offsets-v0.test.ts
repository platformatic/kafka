import { deepStrictEqual, ok, strictEqual, throws } from 'node:assert'
import test from 'node:test'
import { describeShareGroupOffsetsV0 } from '../../../src/apis/index.ts'
import { Reader, ResponseError, Writer } from '../../../src/index.ts'

const { api, parseResponse } = describeShareGroupOffsetsV0

const topicId = '12345678-1234-1234-1234-123456789012'

// Version 0 has no lag
function writeResponse (partitionErrorCode: number, groupErrorCode: number): Writer {
  return Writer.create()
    .appendInt32(0)
    .appendArray([0], w => {
      w.appendString('group')
        .appendArray([0], w => {
          w.appendString('topic')
            .appendUUID(topicId)
            .appendArray([0], w => {
              w.appendInt32(0)
                .appendInt64(10n)
                .appendInt32(1)
                .appendInt16(partitionErrorCode)
                .appendString(partitionErrorCode ? 'Partition error.' : null)
            })
        })
        .appendInt16(groupErrorCode)
        .appendString(groupErrorCode ? 'Group error.' : null)
    })
    .appendTaggedFields()
}

test('api is DescribeShareGroupOffsets v0', () => {
  strictEqual(api.key, 90)
  strictEqual(api.version, 0)
})

test('parseResponse parses the partitions without a lag', () => {
  const reader = Reader.from(writeResponse(0, 0))

  deepStrictEqual(parseResponse(1, 90, 0, reader), {
    throttleTimeMs: 0,
    groups: [
      {
        groupId: 'group',
        topics: [
          {
            topicName: 'topic',
            topicId,
            partitions: [
              { partitionIndex: 0, startOffset: 10n, leaderEpoch: 1, lag: -1n, errorCode: 0, errorMessage: null }
            ]
          }
        ],
        errorCode: 0,
        errorMessage: null
      }
    ]
  })
  strictEqual(reader.remaining, 0)
})

test('parseResponse throws ResponseError pointing at the failing group and partition', () => {
  throws(
    () => parseResponse(1, 90, 0, Reader.from(writeResponse(3, 30))),
    (err: any) => {
      ok(err instanceof ResponseError)
      deepStrictEqual(
        err.errors.map((e: any) => [e.path, e.apiId, e.serverErrorMessage]),
        [
          ['/groups/0/topics/0/partitions/0', 'UNKNOWN_TOPIC_OR_PARTITION', 'Partition error.'],
          ['/groups/0', 'GROUP_AUTHORIZATION_FAILED', 'Group error.']
        ]
      )
      return true
    }
  )
})
