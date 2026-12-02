import { ResponseError } from '../../errors.ts'
import { type NullableString } from '../../protocol/definitions.ts'
import { type Reader } from '../../protocol/reader.ts'
import { Writer } from '../../protocol/writer.ts'
import { createAPI, type ResponseErrorWithLocation } from '../definitions.ts'

export type DeleteShareGroupOffsetsRequest = Parameters<typeof createRequest>

export interface DeleteShareGroupOffsetsResponseTopic {
  topicName: string
  topicId: string
  errorCode: number
  errorMessage: NullableString
}

export interface DeleteShareGroupOffsetsResponse {
  throttleTimeMs: number
  errorCode: number
  errorMessage: NullableString
  responses: DeleteShareGroupOffsetsResponseTopic[]
}

/*
  DeleteShareGroupOffsets Request (Version: 0) => group_id [topics] TAG_BUFFER
    group_id => COMPACT_STRING
    topics => topic_name TAG_BUFFER
      topic_name => COMPACT_STRING
*/
export function createRequest (groupId: string, topicNames: string[]): Writer {
  return Writer.create()
    .appendString(groupId)
    .appendArray(topicNames, (w, t) => w.appendString(t))
    .appendTaggedFields()
}

/*
  DeleteShareGroupOffsets Response (Version: 0) => throttle_time_ms error_code error_message [responses] TAG_BUFFER
    throttle_time_ms => INT32
    error_code => INT16
    error_message => COMPACT_NULLABLE_STRING
    responses => topic_name topic_id error_code error_message TAG_BUFFER
      topic_name => COMPACT_STRING
      topic_id => UUID
      error_code => INT16
      error_message => COMPACT_NULLABLE_STRING
*/
export function parseResponse (
  _correlationId: number,
  apiKey: number,
  apiVersion: number,
  reader: Reader
): DeleteShareGroupOffsetsResponse {
  const errors: ResponseErrorWithLocation[] = []

  const response: DeleteShareGroupOffsetsResponse = {
    throttleTimeMs: reader.readInt32(),
    errorCode: reader.readInt16(),
    errorMessage: reader.readNullableString(),
    responses: reader.readArray((r, i) => {
      const topic = {
        topicName: r.readString(),
        topicId: r.readUUID(),
        errorCode: r.readInt16(),
        errorMessage: r.readNullableString()
      }

      if (topic.errorCode !== 0) {
        errors.push([`/responses/${i}`, [topic.errorCode, topic.errorMessage]])
      }

      return topic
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

export const api = createAPI<DeleteShareGroupOffsetsRequest, DeleteShareGroupOffsetsResponse>(
  92,
  0,
  createRequest,
  parseResponse
)
