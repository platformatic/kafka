import { ResponseError } from '../../errors.ts'
import { type NullableString } from '../../protocol/definitions.ts'
import { type Reader } from '../../protocol/reader.ts'
import { Writer } from '../../protocol/writer.ts'
import { createAPI, type ResponseErrorWithLocation } from '../definitions.ts'

export interface AlterShareGroupOffsetsRequestPartition {
  partitionIndex: number
  startOffset: bigint
}

export interface AlterShareGroupOffsetsRequestTopic {
  topicName: string
  partitions: AlterShareGroupOffsetsRequestPartition[]
}

export type AlterShareGroupOffsetsRequest = Parameters<typeof createRequest>

export interface AlterShareGroupOffsetsResponsePartition {
  partitionIndex: number
  errorCode: number
  errorMessage: NullableString
}

export interface AlterShareGroupOffsetsResponseTopic {
  topicName: string
  topicId: string
  partitions: AlterShareGroupOffsetsResponsePartition[]
}

export interface AlterShareGroupOffsetsResponse {
  throttleTimeMs: number
  errorCode: number
  errorMessage: NullableString
  responses: AlterShareGroupOffsetsResponseTopic[]
}

/*
  AlterShareGroupOffsets Request (Version: 0) => group_id [topics] TAG_BUFFER
    group_id => COMPACT_STRING
    topics => topic_name [partitions] TAG_BUFFER
      topic_name => COMPACT_STRING
      partitions => partition_index start_offset TAG_BUFFER
        partition_index => INT32
        start_offset => INT64
*/
export function createRequest (groupId: string, topics: AlterShareGroupOffsetsRequestTopic[]): Writer {
  return Writer.create()
    .appendString(groupId)
    .appendArray(topics, (w, t) => {
      w.appendString(t.topicName).appendArray(t.partitions, (w, p) => {
        w.appendInt32(p.partitionIndex).appendInt64(p.startOffset)
      })
    })
    .appendTaggedFields()
}

/*
  AlterShareGroupOffsets Response (Version: 0) => throttle_time_ms error_code error_message [responses] TAG_BUFFER
    throttle_time_ms => INT32
    error_code => INT16
    error_message => COMPACT_NULLABLE_STRING
    responses => topic_name topic_id [partitions] TAG_BUFFER
      topic_name => COMPACT_STRING
      topic_id => UUID
      partitions => partition_index error_code error_message TAG_BUFFER
        partition_index => INT32
        error_code => INT16
        error_message => COMPACT_NULLABLE_STRING
*/
export function parseResponse (
  _correlationId: number,
  apiKey: number,
  apiVersion: number,
  reader: Reader
): AlterShareGroupOffsetsResponse {
  const errors: ResponseErrorWithLocation[] = []

  const response: AlterShareGroupOffsetsResponse = {
    throttleTimeMs: reader.readInt32(),
    errorCode: reader.readInt16(),
    errorMessage: reader.readNullableString(),
    responses: reader.readArray((r, i) => {
      return {
        topicName: r.readString(),
        topicId: r.readUUID(),
        partitions: r.readArray((r, j) => {
          const partition = {
            partitionIndex: r.readInt32(),
            errorCode: r.readInt16(),
            errorMessage: r.readNullableString()
          }

          if (partition.errorCode !== 0) {
            errors.push([`/responses/${i}/partitions/${j}`, [partition.errorCode, partition.errorMessage]])
          }

          return partition
        })
      }
    })
  }

  reader.readTaggedFields()

  if (response.errorCode !== 0) {
    errors.push(['', [response.errorCode, response.errorMessage]])
  }

  if (errors.length) {
    throw new ResponseError(apiKey, apiVersion, Object.fromEntries(errors), response)
  }

  return response
}

export const api = createAPI<AlterShareGroupOffsetsRequest, AlterShareGroupOffsetsResponse>(
  91,
  0,
  createRequest,
  parseResponse
)
