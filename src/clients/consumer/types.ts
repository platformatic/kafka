import { type FetchRequestTopic } from '../../apis/consumer/fetch-v17.ts'
import { type Callback } from '../../apis/definitions.ts'
import type { ProtocolError } from '../../errors.ts'
import { type GroupProtocols } from '../../apis/enumerations.ts'
import { type ConnectionPool } from '../../network/connection-pool.ts'
import { type KafkaRecord, type Message, type MessageJSON } from '../../protocol/records.ts'
import { type SchemaRegistry } from '../../registries/abstract.ts'
import { type BaseOptions, type ClusterMetadata, type TopicWithPartitionAndOffset } from '../base/types.ts'
import { type BeforeDeserializationHook, type BeforeHookPayloadType, type Deserializers } from '../serde.ts'

export interface PartitionFetchError extends ProtocolError {
  topic: string
  partition: number
  offset: bigint
}

export interface GroupProtocolSubscription {
  name: string
  version: number
  metadata?: Buffer | string
}

export interface TopicPartitionAssignment {
  topic: string
  partition: number
}

export interface GroupAssignment {
  topic: string
  partitions: number[]
}

// Some partitions of a topic, or every partition of it when partitions is omitted
export interface TopicPartitionsSelection {
  topic: string
  partitions?: number[]
}

export interface GroupPartitionsAssignments {
  memberId: string
  assignments: Map<string, GroupAssignment>
}

export interface ExtendedGroupProtocolSubscription extends Omit<GroupProtocolSubscription, 'name'> {
  topics?: string[]
  ownedPartitions?: GroupAssignment[]
  generationId?: number
  rackId?: string | null
  // This is only used in responses
  memberId: string
}

export type Offsets = Map<string, bigint[]>
export type OffsetsWithTimestamps = Map<string, Map<number, { offset: bigint; timestamp: bigint }>>

export interface MessagesBatch<Key = Buffer, Value = Buffer, HeaderKey = Buffer, HeaderValue = Buffer> {
  topic: string
  partition: number
  messages: Message<Key, Value, HeaderKey, HeaderValue>[]
  firstOffset: bigint
  lastOffset: bigint
  leaderEpoch: number
  commit: Message['commit']
  toJSON (): MessagesBatchJSON<Key, Value, HeaderKey, HeaderValue>
}

export interface MessagesBatchJSON<Key = Buffer, Value = Buffer, HeaderKey = Buffer, HeaderValue = Buffer> {
  topic: string
  partition: number
  messages: MessageJSON<Key, Value, HeaderKey, HeaderValue>[]
  firstOffset: string
  lastOffset: string
  leaderEpoch: number
}

export type MessagesStreamItem<Key = Buffer, Value = Buffer, HeaderKey = Buffer, HeaderValue = Buffer> =
  Message<Key, Value, HeaderKey, HeaderValue> | MessagesBatch<Key, Value, HeaderKey, HeaderValue>

export interface PreferredReadReplica {
  node: number
  expiresAt: number
}

export const DeserializationErrorActions = {
  FAIL: 'fail',
  SKIP: 'skip',
  CONTINUE: 'continue'
} as const

export type DeserializationErrorAction = (typeof DeserializationErrorActions)[keyof typeof DeserializationErrorActions]

export interface DeserializationErrorContext {
  error: unknown
  payloadType: BeforeHookPayloadType
  record: KafkaRecord
  topic: string
  partition: number
  offset: bigint
  timestamp: bigint
  commit: Message['commit']
}

// Added to the metadata of the messages delivered after a DeserializationErrorActions.CONTINUE
export interface MessageDeserializationError {
  error: unknown
  payloadType: BeforeHookPayloadType
}

export type DeserializationErrorHandler = (context: DeserializationErrorContext) => DeserializationErrorAction

/**
 * @deprecated Use `DeserializationErrorHandler` instead.
 */
export type CorruptedMessageHandler = (
  record: KafkaRecord,
  topic: string,
  partition: number,
  firstTimestamp: bigint,
  firstOffset: bigint,
  commit: Message['commit'],
  error: unknown
) => boolean

export type GroupPartitionsAssigner = (
  current: string,
  members: Map<string, ExtendedGroupProtocolSubscription>,
  topics: Set<string>,
  metadata: ClusterMetadata
) => GroupPartitionsAssignments[]

export type GroupPartitionsAssignerTopicsSelector = (
  leader: ExtendedGroupProtocolSubscription,
  members: Map<string, ExtendedGroupProtocolSubscription>
) => string[]

export type GroupProtocolsMetadataCallback = (
  protocols: GroupProtocolSubscription[],
  topics: string[],
  metadata: ClusterMetadata,
  callback: Callback<Buffer>
) => Buffer | Promise<Buffer> | undefined

export const MessagesStreamModes = {
  LATEST: 'latest',
  EARLIEST: 'earliest',
  COMMITTED: 'committed',
  MANUAL: 'manual'
} as const
export const allowedMessagesStreamModes = Object.values(MessagesStreamModes) as MessagesStreamModeValue[]

export type MessagesStreamMode = keyof typeof MessagesStreamModes
export type MessagesStreamModeValue = (typeof MessagesStreamModes)[keyof typeof MessagesStreamModes]

export const MessagesStreamFallbackModes = {
  LATEST: 'latest',
  EARLIEST: 'earliest',
  DURATION: 'duration',
  FAIL: 'fail'
} as const
export const allowedMessagesStreamFallbackModes = Object.values(
  MessagesStreamFallbackModes
) as MessagesStreamFallbackModeValue[]

export type MessagesStreamFallbackMode = keyof typeof MessagesStreamFallbackModes
export type MessagesStreamFallbackModeValue =
  (typeof MessagesStreamFallbackModes)[keyof typeof MessagesStreamFallbackModes]

export interface OffsetRecoveredEvent {
  topic: string
  partition: number
  previousOffset: bigint
  newOffset: bigint
  fallbackMode: Exclude<MessagesStreamFallbackModeValue, 'fail'>
}

export interface GroupOptions {
  groupProtocol?: typeof GroupProtocols.CLASSIC
  groupInstanceId?: string
  sessionTimeout?: number
  rebalanceTimeout?: number
  heartbeatInterval?: number
  heartbeatStallTimeout?: number
  protocols?: GroupProtocolSubscription[]
  protocolsMetadata?: GroupProtocolsMetadataCallback
  partitionAssigner?: GroupPartitionsAssigner
  partitionAssignerTopicsSelector?: GroupPartitionsAssignerTopicsSelector
  assignmentUserData?: Buffer
}

export interface ConsumerGroupOptions {
  groupProtocol: typeof GroupProtocols.CONSUMER
  groupInstanceId?: string
  groupRemoteAssignor?: string
  rebalanceTimeout?: number
  heartbeatStallTimeout?: number
  assignmentUserData?: Buffer
}

export interface ConsumeBaseOptions<Key, Value, HeaderKey, HeaderValue> {
  autocommit?: boolean | number
  waitForPendingCommitsOnRebalance?: boolean
  keepPositionsOnRebalance?: boolean
  commitLinger?: number
  minBytes?: number
  maxBytes?: number
  maxBytesPerPartition?: number
  maxWaitTime?: number
  fetchErrorBackoff?: number
  recoverFetchErrors?: boolean
  isolationLevel?: number
  deserializers?: Partial<Deserializers<Key, Value, HeaderKey, HeaderValue>>
  highWaterMark?: number
  beforeDeserialization?: BeforeDeserializationHook
  registry?: SchemaRegistry<unknown, unknown, Key, Value, HeaderKey, HeaderValue>
}

export interface StreamOptions {
  topics: string[]
  context?: unknown
  mode?: MessagesStreamModeValue
  fallbackMode?: MessagesStreamFallbackModeValue
  fallbackDuration?: number
  maxFetches?: number
  batch?: boolean | number
  offsets?: TopicWithPartitionAndOffset[]
  onDeserializationError?: DeserializationErrorHandler
  /**
   * @deprecated Use `onDeserializationError` instead.
   */
  onCorruptedMessage?: CorruptedMessageHandler
}

export type ConsumeOptions<Key, Value, HeaderKey, HeaderValue> = StreamOptions &
  ConsumeBaseOptions<Key, Value, HeaderKey, HeaderValue> &
  GroupOptions

export type ConsumeBatchOptions<Key, Value, HeaderKey, HeaderValue> = ConsumeOptions<
  Key,
  Value,
  HeaderKey,
  HeaderValue
> & {
  batch: true | number
}

/**
 * The options of `consume()`, whose topics can also be regular expressions. Each one is replaced by the topics,
 * except the internal ones, that it matches when `consume()` is called.
 */
export type WithTopicPatterns<Options extends StreamOptions> = Omit<Options, 'topics'> & {
  topics: (string | RegExp)[]
}

export type ConsumerOptions<Key, Value, HeaderKey, HeaderValue> = BaseOptions & {
  groupId: string
  context?: unknown
  streamContext?: unknown
  leaveGroupTimeout?: number
  groupLostRejoinDelay?: number
  checkCrcs?: boolean
} & (GroupOptions | ConsumerGroupOptions) &
  ConsumeBaseOptions<Key, Value, HeaderKey, HeaderValue>

export type FetchOptions<Key, Value, HeaderKey, HeaderValue> = Pick<
  ConsumeBaseOptions<Key, Value, HeaderKey, HeaderValue>,
  'minBytes' | 'maxBytes' | 'maxWaitTime' | 'isolationLevel'
> & {
  node: number
  topics: FetchRequestTopic[]
  connectionPool?: ConnectionPool
  rawRecords?: boolean
}

export interface CommitOptionsPartition extends TopicWithPartitionAndOffset {
  leaderEpoch: number
}

export interface CommitOptions {
  offsets: CommitOptionsPartition[]
}

export interface ListCommitsOptions {
  topics: GroupAssignment[]
}

export interface ListOffsetsOptions {
  topics: string[]
  partitions?: Record<string, number[]>
  timestamp?: bigint
  isolationLevel?: number
}

export type GetLagOptions = Omit<ListOffsetsOptions, 'timestamp' | 'isolationLevel'>

// Consumer Event Payloads
export interface ConsumerGroupJoinPayload {
  groupId: string
  memberId: string
  generationId?: number
  isLeader?: boolean
  assignments?: GroupAssignment[]
}

export interface ConsumerGroupLeavePayload {
  groupId: string
  memberId: string | null
  generationId?: number
}

export interface ConsumerGroupRebalancePayload {
  groupId: string
}

export interface ConsumerGroupAutocommitErrorPayload {
  groupId: string
  error: Error
}

export interface ConsumerGroupCommitSkippedPayload {
  groupId: string
  generationId: number
  topic: string
  partition: number
  offset: bigint
}

export interface ConsumerGroupLostPayload {
  groupId: string
  memberId: string | null
  generationId: number
  error: Error
  operation: 'joinGroup' | 'syncGroup'
}

export interface ConsumerHeartbeatPayload {
  groupId?: string
  memberId?: string | null
  generationId?: number
}

export interface ConsumerHeartbeatErrorPayload extends ConsumerHeartbeatPayload {
  error: Error
}

export interface ConsumerHeartbeatStalledPayload {
  lastError?: Error
  lastHeartbeat: Date | null
  stalledFor: number
}
