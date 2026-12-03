import { ResponseError } from '../../errors.ts'
import { type Reader } from '../../protocol/reader.ts'
import { createAPI, type ResponseErrorWithLocation } from '../definitions.ts'
import {
  createRequest,
  type DescribeShareGroupOffsetsRequest,
  type DescribeShareGroupOffsetsResponse
} from './describe-share-group-offsets-v1.ts'

export * from './describe-share-group-offsets-v1.ts'

/*
  DescribeShareGroupOffsets Request (Version: 0) => [groups] TAG_BUFFER
    groups => group_id [topics] TAG_BUFFER
      group_id => COMPACT_STRING
      topics => topic_name [partitions] TAG_BUFFER
        topic_name => COMPACT_STRING
        partitions => INT32
*/

/*
  DescribeShareGroupOffsets Response (Version: 0) => throttle_time_ms [groups] TAG_BUFFER
    throttle_time_ms => INT32
    groups => group_id [topics] error_code error_message TAG_BUFFER
      group_id => COMPACT_STRING
      topics => topic_name topic_id [partitions] TAG_BUFFER
        topic_name => COMPACT_STRING
        topic_id => UUID
        partitions => partition_index start_offset leader_epoch error_code error_message TAG_BUFFER
          partition_index => INT32
          start_offset => INT64
          leader_epoch => INT32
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
                // The lag was added in version 1
                lag: -1n,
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
  0,
  createRequest,
  parseResponse
)
