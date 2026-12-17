import { type KafkaRecord } from '../../protocol/records.ts'
import { type BaseOptions } from '../base/types.ts'
import { type BeforeHookPayloadType, type Deserializers } from '../serde.ts'

export const ShareAcknowledgementModes = {
  IMPLICIT: 'implicit',
  EXPLICIT: 'explicit'
} as const

export type ShareAcknowledgementMode = (typeof ShareAcknowledgementModes)[keyof typeof ShareAcknowledgementModes]
export const allowedShareAcknowledgementModes = Object.values(ShareAcknowledgementModes) as ShareAcknowledgementMode[]

// The acknowledgements an application can send for a message in the explicit acknowledgement mode
export const ShareAcknowledgementTypes = {
  ACCEPT: 'accept',
  RELEASE: 'release',
  REJECT: 'reject',
  RENEW: 'renew'
} as const

export type ShareAcknowledgementType = (typeof ShareAcknowledgementTypes)[keyof typeof ShareAcknowledgementTypes]

export const ShareDeserializationErrorActions = {
  FAIL: 'fail',
  REJECT: 'reject',
  RELEASE: 'release'
} as const

export type ShareDeserializationErrorAction =
  (typeof ShareDeserializationErrorActions)[keyof typeof ShareDeserializationErrorActions]

export interface ShareDeserializationErrorContext {
  error: unknown
  payloadType: BeforeHookPayloadType
  record: KafkaRecord
  topic: string
  partition: number
  offset: bigint
  timestamp: bigint
  deliveryCount: number
}

export type ShareDeserializationErrorHandler = (
  context: ShareDeserializationErrorContext
) => ShareDeserializationErrorAction

export interface ShareFetchOptions<Key = Buffer, Value = Buffer, HeaderKey = Buffer, HeaderValue = Buffer> {
  deserializers?: Partial<Deserializers<Key, Value, HeaderKey, HeaderValue>>
  minBytes?: number
  maxBytes?: number
  maxWaitTime?: number
  maxRecords?: number
  highWaterMark?: number
  acknowledgementMode?: ShareAcknowledgementMode
  onDeserializationError?: ShareDeserializationErrorHandler
}

export interface ShareConsumerOptions<Key = Buffer, Value = Buffer, HeaderKey = Buffer, HeaderValue = Buffer>
  extends BaseOptions, ShareFetchOptions<Key, Value, HeaderKey, HeaderValue> {
  groupId: string
  leaveGroupTimeout?: number
  checkCrcs?: boolean
}

export interface ShareGroupOptions {
  topics: string[]
}

export interface ShareConsumeOptions<Key = Buffer, Value = Buffer, HeaderKey = Buffer, HeaderValue = Buffer>
  extends ShareGroupOptions, ShareFetchOptions<Key, Value, HeaderKey, HeaderValue> {}

export interface ShareMessageJSON<Key = unknown, Value = unknown, HeaderKey = unknown, HeaderValue = unknown> {
  key: Key
  value: Value
  headers: Array<[HeaderKey, HeaderValue]>
  topic: string
  partition: number
  timestamp: string
  offset: string
  deliveryCount: number
}

export interface ShareMessage<Key = Buffer, Value = Buffer, HeaderKey = Buffer, HeaderValue = Buffer> {
  key: Key
  value: Value
  headers: Map<HeaderKey, HeaderValue>
  headerEntries: Array<[HeaderKey, HeaderValue]>
  topic: string
  partition: number
  timestamp: bigint
  offset: bigint
  deliveryCount: number
  acknowledge (type?: ShareAcknowledgementType): void
  toJSON (): ShareMessageJSON<Key, Value, HeaderKey, HeaderValue>
}

export interface ShareConsumerGroupPayload {
  groupId: string
  memberId: string
  memberEpoch: number
}

export interface ShareConsumerHeartbeatErrorPayload extends ShareConsumerGroupPayload {
  error: Error
}

export interface ShareConsumerAcknowledgementErrorPayload extends ShareConsumerGroupPayload {
  topic: string
  partition: number
  error: Error
}
