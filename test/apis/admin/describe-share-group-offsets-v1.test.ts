import { deepStrictEqual, ok, strictEqual, throws } from 'node:assert'
import test from 'node:test'
import { describeShareGroupOffsetsV1 } from '../../../src/apis/index.ts'
import { Reader, ResponseError, Writer } from '../../../src/index.ts'
import { type DescribeShareGroupOffsetsResponseGroup } from '../../../src/apis/admin/describe-share-group-offsets-v1.ts'

const { api, createRequest, parseResponse } = describeShareGroupOffsetsV1

const topicId = '12345678-1234-1234-1234-123456789012'

function writeGroup (w: Writer, group: DescribeShareGroupOffsetsResponseGroup) {
  w.appendString(group.groupId)
    .appendArray(group.topics, (w, t) => {
      w.appendString(t.topicName)
        .appendUUID(t.topicId)
        .appendArray(t.partitions, (w, p) => {
          w.appendInt32(p.partitionIndex)
            .appendInt64(p.startOffset)
            .appendInt32(p.leaderEpoch)
            .appendInt64(p.lag)
            .appendInt16(p.errorCode)
            .appendString(p.errorMessage)
        })
    })
    .appendInt16(group.errorCode)
    .appendString(group.errorMessage)
}

function createGroup (overrides: Partial<DescribeShareGroupOffsetsResponseGroup> = {}): DescribeShareGroupOffsetsResponseGroup {
  return {
    groupId: 'group',
    topics: [
      {
        topicName: 'topic',
        topicId,
        partitions: [
          { partitionIndex: 0, startOffset: 10n, leaderEpoch: 1, lag: 5n, errorCode: 0, errorMessage: null },
          { partitionIndex: 1, startOffset: -1n, leaderEpoch: 0, lag: -1n, errorCode: 0, errorMessage: null }
        ]
      }
    ],
    errorCode: 0,
    errorMessage: null,
    ...overrides
  }
}

test('api is DescribeShareGroupOffsets v1', () => {
  strictEqual(api.key, 90)
  strictEqual(api.version, 1)
})

test('createRequest serializes the groups, with null topics for all the topics', () => {
  const reader = Reader.from(
    createRequest([
      { groupId: 'group-1', topics: [{ topicName: 'topic', partitions: [0, 2] }] },
      { groupId: 'group-2', topics: null }
    ])
  )

  deepStrictEqual(
    reader.readArray(r => {
      return {
        groupId: r.readString(),
        topics: r.readNullableArray(r => {
          return { topicName: r.readString(), partitions: r.readArray(r => r.readInt32(), true, false) }
        })
      }
    }),
    [
      { groupId: 'group-1', topics: [{ topicName: 'topic', partitions: [0, 2] }] },
      { groupId: 'group-2', topics: null }
    ]
  )
  reader.readTaggedFields()
  strictEqual(reader.remaining, 0)
})

test('parseResponse parses the groups, topics and partitions', () => {
  const groups = [createGroup(), createGroup({ groupId: 'empty', topics: [] })]
  const writer = Writer.create().appendInt32(5).appendArray(groups, writeGroup).appendTaggedFields()
  const reader = Reader.from(writer)

  deepStrictEqual(parseResponse(1, 90, 1, reader), { throttleTimeMs: 5, groups })
  strictEqual(reader.remaining, 0)
})

test('parseResponse throws ResponseError pointing at the failing group and partition', () => {
  const group = createGroup()
  group.topics[0].partitions[1] = {
    ...group.topics[0].partitions[1],
    errorCode: 3,
    errorMessage: 'Unknown partition.'
  }
  const groups = [
    group,
    createGroup({ groupId: 'other', topics: [], errorCode: 30, errorMessage: 'Not authorized.' })
  ]
  const writer = Writer.create().appendInt32(0).appendArray(groups, writeGroup).appendTaggedFields()

  throws(
    () => parseResponse(1, 90, 1, Reader.from(writer)),
    (err: any) => {
      ok(err instanceof ResponseError)
      deepStrictEqual(err.response.groups, groups)
      deepStrictEqual(
        err.errors.map((e: any) => [e.path, e.apiId, e.serverErrorMessage]),
        [
          ['/groups/0/topics/0/partitions/1', 'UNKNOWN_TOPIC_OR_PARTITION', 'Unknown partition.'],
          ['/groups/1', 'GROUP_AUTHORIZATION_FAILED', 'Not authorized.']
        ]
      )
      return true
    }
  )
})
