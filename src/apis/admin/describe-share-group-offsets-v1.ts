import { ResponseError } from '../../errors.ts'
import { type NullableString } from '../../protocol/definitions.ts'
import { type Reader } from '../../protocol/reader.ts'
import { Writer } from '../../protocol/writer.ts'
import { createAPI, type ResponseErrorWithLocation } from '../definitions.ts'

export interface DescribeShareGroupOffsetsRequestTopic {
  topicName: string
  partitions: number[]
}

export interface DescribeShareGroupOffsetsRequestGroup {
  groupId: string
  // null describes all the topics of the group
  topics: DescribeShareGroupOffsetsRequestTopic[] | null
}

export type DescribeShareGroupOffsetsRequest = Parameters<typeof createRequest>

export interface DescribeShareGroupOffsetsResponsePartition {
  partitionIndex: number
  startOffset: bigint
  leaderEpoch: number
  lag: bigint
  errorCode: number
  errorMessage: NullableString
}

export interface DescribeShareGroupOffsetsResponseTopic {
  topicName: string
  topicId: string
  partitions: DescribeShareGroupOffsetsResponsePartition[]
}

export interface DescribeShareGroupOffsetsResponseGroup {
  groupId: string
  topics: DescribeShareGroupOffsetsResponseTopic[]
  errorCode: number
  errorMessage: NullableString
}

export interface DescribeShareGroupOffsetsResponse {
  throttleTimeMs: number
  groups: DescribeShareGroupOffsetsResponseGroup[]
}

/*
  DescribeShareGroupOffsets Request (Version: 1) => [groups] TAG_BUFFER
    groups => group_id [topics] TAG_BUFFER
      group_id => COMPACT_STRING
      topics => topic_name [partitions] TAG_BUFFER
        topic_name => COMPACT_STRING
        partitions => INT32
*/
export function createRequest (groups: DescribeShareGroupOffsetsRequestGroup[]): Writer {
  return Writer.create()
    .appendArray(groups, (w, g) => {
      w.appendString(g.groupId).appendArray(g.topics, (w, t) => {
        w.appendString(t.topicName).appendArray(t.partitions, (w, p) => w.appendInt32(p), true, false)
      })
    })
    .appendTaggedFields()
}

/*
  DescribeShareGroupOffsets Response (Version: 1) => throttle_time_ms [groups] TAG_BUFFER
    throttle_time_ms => INT32
    groups => group_id [topics] error_code error_message TAG_BUFFER
      group_id => COMPACT_STRING
      topics => topic_name topic_id [partitions] TAG_BUFFER
        topic_name => COMPACT_STRING
        topic_id => UUID
        partitions => partition_index start_offset leader_epoch lag error_code error_message TAG_BUFFER
          partition_index => INT32
          start_offset => INT64
          leader_epoch => INT32
          lag => INT64
          error_code => INT16
          error_message => COMPACT_NULLABLE_STRING
      error_code => INT16
      error_message => COMPACT_NULLABLE_STRING
*/
export function parseResponse (
  _correlationId: number,
  apiKey: number,
  apiVersion: number,
  reader: Reader
): DescribeShareGroupOffsetsResponse {
  const errors: ResponseErrorWithLocation[] = []

  const response: DescribeShareGroupOffsetsResponse = {
    throttleTimeMs: reader.readInt32(),
    groups: reader.readArray((r, i) => {
      const group = {
        groupId: r.readString(),
        topics: r.readArray((r, j) => {
          return {
            topicName: r.readString(),
            topicId: r.readUUID(),
            partitions: r.readArray((r, k) => {
              const partition = {
                partitionIndex: r.readInt32(),
                startOffset: r.readInt64(),
                leaderEpoch: r.readInt32(),
                lag: r.readInt64(),
                errorCode: r.readInt16(),
                errorMessage: r.readNullableString()
              }

              if (partition.errorCode !== 0) {
                errors.push([
                  `/groups/${i}/topics/${j}/partitions/${k}`,
                  [partition.errorCode, partition.errorMessage]
                ])
              }

              return partition
            })
          }
        }),
        errorCode: r.readInt16(),
        errorMessage: r.readNullableString()
      }

      if (group.errorCode !== 0) {
        errors.push([`/groups/${i}`, [group.errorCode, group.errorMessage]])
      }

      return group
    })
  }

  reader.readTaggedFields()

  if (errors.length) {
    throw new ResponseError(apiKey, apiVersion, Object.fromEntries(errors), response)
  }

  return response
}

export const api = createAPI<DescribeShareGroupOffsetsRequest, DescribeShareGroupOffsetsResponse>(
  90,
  1,
  createRequest,
  parseResponse
)
