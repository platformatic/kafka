import type { ValidateFunction } from 'ajv'
import { randomUUID } from 'node:crypto'
import {
  type CallbackWithPromise,
  createPromisifiedCallback,
  kCallbackPromise,
  runConcurrentCallbacks
} from '../../apis/callbacks.ts'
import {
  type ConsumerGroupHeartbeatRequest,
  type ConsumerGroupHeartbeatResponse
} from '../../apis/consumer/consumer-group-heartbeat-v1.ts'
import {
  type FetchRequest,
  type FetchRequestForgottenTopicsData,
  type FetchRequestPartition,
  type FetchRequestTopic,
  type FetchResponse
} from '../../apis/consumer/fetch-v17.ts'
import { type HeartbeatRequest, type HeartbeatResponse } from '../../apis/consumer/heartbeat-v4.ts'
import {
  type JoinGroupRequest,
  type JoinGroupRequestProtocol,
  type JoinGroupResponse
} from '../../apis/consumer/join-group-v9.ts'
import { type LeaveGroupRequest, type LeaveGroupResponse } from '../../apis/consumer/leave-group-v5.ts'
import {
  type ListOffsetsRequest,
  type ListOffsetsRequestTopic,
  type ListOffsetsResponse
} from '../../apis/consumer/list-offsets-v9.ts'
import {
  type OffsetCommitRequest,
  type OffsetCommitRequestTopic,
  type OffsetCommitResponse
} from '../../apis/consumer/offset-commit-v9.ts'
import { type OffsetFetchResponse as LegacyOffsetFetchResponse } from '../../apis/consumer/offset-fetch-v3.ts'
import {
  type OffsetFetchRequest,
  type OffsetFetchRequestTopic,
  type OffsetFetchResponse
} from '../../apis/consumer/offset-fetch-v9.ts'
import {
  type SyncGroupRequest,
  type SyncGroupRequestAssignment,
  type SyncGroupResponse
} from '../../apis/consumer/sync-group-v5.ts'
import { type Callback } from '../../apis/definitions.ts'
import { FetchIsolationLevels, FindCoordinatorKeyTypes } from '../../apis/enumerations.ts'
import { type FindCoordinatorRequest, type FindCoordinatorResponse } from '../../apis/metadata/find-coordinator-v6.ts'
import type { MetadataResponse } from '../../apis/metadata/metadata-v12.ts'
import {
  consumerCommitsChannel,
  consumerConsumesChannel,
  consumerFetchesChannel,
  consumerGroupChannel,
  consumerHeartbeatChannel,
  consumerLagChannel,
  consumerOffsetsChannel,
  createDiagnosticContext
} from '../../diagnostic.ts'
import {
  findErrorBy,
  type GenericError,
  MultipleErrors,
  NetworkError,
  type ProtocolError,
  protocolErrors,
  TimeoutError,
  UserError
} from '../../errors.ts'
import { type ConnectionPool } from '../../network/connection-pool.ts'
import { type Connection } from '../../network/connection.ts'
import { IS_CONTROL, IS_TRANSACTIONAL } from '../../protocol/records.ts'
import { Writer } from '../../protocol/writer.ts'
import {
  kAutocommit,
  kDeserializationAssignments,
  kFlushLingeringCommits,
  kHasLingeringCommits,
  kPendingCommitTargets,
  kRevokingPartitions,
  kResumeFetch,
  kForgetRevokedPartitions,
  kGetFetchNode,
  kRefreshOffsetsAndFetch,
  kTopicDeleted,
  kUpdateCommittedOffset
} from '../../symbols.ts'
import { emitExperimentalApiWarning } from '../../utils.ts'
import {
  Base,
  type BaseEvents,
  type PartitionLeader,
  kAcceptMetadataResponse,
  kAfterCreate,
  kCheckNotClosed,
  kClosed,
  kConnections,
  kCreateConnectionPool,
  kFormatValidationErrors,
  kGetApi,
  kGetBootstrapConnection,
  kGetConnection,
  kMetadata,
  kOptions,
  kPerformDeduplicated,
  kPerformWithRetry,
  kPrometheus,
  kUpdateLeaders,
  kValidateOptions
} from '../base/base.ts'
import { type ClusterMetadata } from '../base/types.ts'
import { ensureMetric, type Gauge, type Histogram } from '../metrics.ts'
import {
  CONSUMER_PROTOCOL_HIGHEST_VERSION,
  decodeConsumerProtocolAssignment,
  decodeConsumerProtocolSubscription,
  decodeCooperativeStickyGeneration,
  encodeConsumerProtocolAssignment,
  encodeConsumerProtocolSubscription
} from './consumer-protocol.ts'
import { MessagesStream } from './messages-stream.ts'
import { defaultConsumerOptions, defaultMaxBytesPerPartition } from './options.ts'
import { COOPERATIVE_STICKY_ASSIGNOR, cooperativeStickyAssigner, roundRobinAssigner } from './partitions-assigners.ts'
import { TopicsMap } from './topics-map.ts'
import {
  type CommitOptions,
  type ConsumeBatchOptions,
  type ConsumeOptions,
  type ConsumerGroupAutocommitErrorPayload,
  type ConsumerGroupCommitSkippedPayload,
  type ConsumerGroupJoinPayload,
  type ConsumerGroupLeavePayload,
  type ConsumerGroupLostPayload,
  type ConsumerGroupOptions,
  type ConsumerGroupRebalancePayload,
  type ConsumerHeartbeatErrorPayload,
  type ConsumerHeartbeatPayload,
  type ConsumerHeartbeatStalledPayload,
  type ConsumerOptions,
  type ExtendedGroupProtocolSubscription,
  type FetchOptions,
  type GetLagOptions,
  type GroupAssignment,
  type GroupOptions,
  type GroupPartitionsAssigner,
  type GroupPartitionsAssignerTopicsSelector,
  type GroupProtocolsMetadataCallback,
  type GroupProtocolSubscription,
  type ListCommitsOptions,
  type ListOffsetsOptions,
  type MessagesBatch,
  type MessagesStreamItem,
  type Offsets,
  type OffsetsWithTimestamps,
  type PreferredReadReplica
} from './types.ts'
import { nextFetchEpoch, partitionKey, recoverableFetchResponse, StreamCommit } from './utils.ts'
import {
  commitOptionsValidator,
  consumeOptionsValidator,
  consumerOptionsValidator,
  fetchOptionsValidator,
  getLagOptionsValidator,
  groupIdAndOptionsValidator,
  groupOptionsValidator,
  listCommitsOptionsValidator,
  listOffsetsOptionsValidator
} from './validators.ts'

interface TopicPartition {
  topicId: string
  partitions: number[]
}

type MembershipSnapshot = Pick<Consumer, 'memberId' | 'generationId'>

interface FetchSession {
  id: number
  epoch: number
  // Each stream fetches through its own connection pool: sessions cannot be shared across pools
  pool: ConnectionPool
  // The per-partition state the broker holds for this session, used to compute incremental requests
  partitions: Map<string, Map<number, FetchRequestPartition>>
}

export interface ConsumerEvents extends BaseEvents {
  'consumer:group:join': (payload: ConsumerGroupJoinPayload) => void
  'consumer:group:leave': (payload: ConsumerGroupLeavePayload) => void
  'consumer:group:lost': (payload: ConsumerGroupLostPayload) => void
  'consumer:group:rejoin': () => void
  'consumer:group:rebalance': (payload: ConsumerGroupRebalancePayload) => void
  'consumer:group:autocommit:error': (payload: ConsumerGroupAutocommitErrorPayload) => void
  'consumer:group:commit:skipped': (payload: ConsumerGroupCommitSkippedPayload) => void
  'consumer:heartbeat:start': (payload?: ConsumerHeartbeatPayload) => void
  'consumer:heartbeat:cancel': (payload: ConsumerHeartbeatPayload) => void
  'consumer:heartbeat:end': (payload?: ConsumerHeartbeatPayload) => void
  'consumer:heartbeat:error': (payload: ConsumerHeartbeatErrorPayload) => void
  'consumer:heartbeat:stalled': (payload: ConsumerHeartbeatStalledPayload) => void
  'consumer:lag': (lag: Offsets) => void
  'consumer:lag:error': (error: Error) => void
}

export class Consumer<Key = Buffer, Value = Buffer, HeaderKey = Buffer, HeaderValue = Buffer> extends Base<
  ConsumerOptions<Key, Value, HeaderKey, HeaderValue>,
  ConsumerEvents
> {
  [kRevokingPartitions]?: Set<string>;
  // Saved commits outlive their stream. Undefined is lazy, null blocks new tokens until the next assignment.
  [kDeserializationAssignments]?: Map<string, symbol> | null
  groupId: string
  groupInstanceId: string | null
  generationId: number
  memberId: string | null
  topics: TopicsMap
  assignments: GroupAssignment[] | null
  #assignments: TopicPartition[]
  #drain?: Promise<void>
  #finishDrain?: () => void
  #pendingAssignment?: TopicPartition[]

  #members: Map<string, ExtendedGroupProtocolSubscription>
  #groupOptions: GroupOptions
  #membershipActive: boolean
  #membershipEstablished: boolean
  #isLeader: boolean
  #groupSubscriptionPartitions: Map<string, number>
  #subscriptionChanged: boolean
  #protocol: string | null
  #coordinatorId: number | null
  #heartbeatInterval: NodeJS.Timeout | null
  #lastHeartbeatIntervalMs: number
  #lastHeartbeat: Date | null
  #heartbeatStallTimer: NodeJS.Timeout | null
  #groupRejoinTimer: NodeJS.Timeout | null
  #heartbeatStallStart: number | null
  #heartbeatStalled: boolean
  #heartbeatStallError: Error | undefined
  #useConsumerGroupProtocol: boolean
  #memberEpoch: number
  #groupRemoteAssignor: string | null
  #clientRack: string
  #fetchSessions: Map<number, FetchSession>
  #preferredReadReplicas: Map<string, PreferredReadReplica>
  #streams: Set<MessagesStream<Key, Value, HeaderKey, HeaderValue, MessagesStreamItem<Key, Value, HeaderKey, HeaderValue>>>
  #lagMonitoring: NodeJS.Timeout | null
  #streamContext: unknown

  // Metrics
  #metricActiveStreams: Gauge | undefined
  #metricLags: Histogram | undefined

  constructor (options: ConsumerOptions<Key, Value, HeaderKey, HeaderValue>) {
    super({ ...defaultConsumerOptions, ...options })
    this[kValidateOptions](options, consumerOptionsValidator, '/options')

    if (options.beforeDeserialization) {
      emitExperimentalApiWarning('beforeDeserialization')
    }

    if (options.registry) {
      emitExperimentalApiWarning('registry (Confluent Schema Registry integration)')
    }

    if (options.registry) {
      if (options.beforeDeserialization) {
        throw new UserError('/options/beforeDeserialization cannot be provided when /options/registry is provided.')
      } else if (options.deserializers) {
        throw new UserError('/options/deserializers cannot be provided when /options/registry is provided.')
      }

      options.registry.getDeserializers()
    }

    this.groupId = options.groupId
    this.groupInstanceId = options.groupInstanceId ?? null
    this.generationId = 0
    this.memberId = null
    this.topics = new TopicsMap()
    this.assignments = null

    this.#assignments = []
    this.#members = new Map()
    this.#groupOptions = {}
    this.#membershipActive = false
    this.#membershipEstablished = false
    this.#isLeader = false
    this.#groupSubscriptionPartitions = new Map()
    this.#subscriptionChanged = false
    this.#protocol = null
    this.#coordinatorId = null
    this.#heartbeatInterval = null
    this.#lastHeartbeatIntervalMs = 0
    this.#lastHeartbeat = null
    this.#heartbeatStallTimer = null
    this.#groupRejoinTimer = null
    this.#heartbeatStallStart = null
    this.#heartbeatStalled = false
    this.#heartbeatStallError = undefined
    this.#streams = new Set()
    this.#lagMonitoring = null
    this.#memberEpoch = 0
    this.#useConsumerGroupProtocol = this[kOptions].groupProtocol === 'consumer'
    this.#groupRemoteAssignor = (this[kOptions] as ConsumerGroupOptions).groupRemoteAssignor ?? null
    this.#clientRack = this[kOptions].clientRack ?? ''
    this.#fetchSessions = new Map()
    this.#preferredReadReplicas = new Map()
    this.#streamContext = options.streamContext ?? options.context

    this.#validateGroupOptions(this[kOptions], groupIdAndOptionsValidator)

    if (this[kPrometheus]) {
      ensureMetric<Gauge>(this[kPrometheus], 'Gauge', 'kafka_consumers', 'Number of active Kafka consumers').inc()

      this.#metricActiveStreams = ensureMetric<Gauge>(
        this[kPrometheus],
        'Gauge',
        'kafka_consumers_streams',
        'Number of active Kafka consumers streams'
      )

      this.topics.setMetric(
        ensureMetric<Gauge>(this[kPrometheus], 'Gauge', 'kafka_consumers_topics', 'Number of topics being consumed')
      )

      this.#metricLags = ensureMetric<Histogram>(
        this[kPrometheus],
        'Histogram',
        'kafka_consumers_lags',
        'Lag of active Kafka consumers'
      )
    }

    this[kAfterCreate]('consumer')
  }

  get memberEpoch (): number {
    return this.#memberEpoch
  }

  get streamsCount (): number {
    return this.#streams.size
  }

  get lastHeartbeat (): Date | null {
    return this.#lastHeartbeat
  }

  get coordinatorId (): number | null {
    return this.#coordinatorId
  }

  get streamContext (): unknown {
    return this.#streamContext
  }

  close (force?: boolean): Promise<void>
  close (force: boolean | CallbackWithPromise<void>, callback?: CallbackWithPromise<void>): void
  close (force?: boolean | CallbackWithPromise<void>, callback?: CallbackWithPromise<void>): void | Promise<void> {
    if (typeof force === 'function') {
      callback = force
      force = false
    }

    if (!callback) {
      callback = createPromisifiedCallback<void>()
    }

    if (this[kClosed]) {
      callback(null)
      return callback[kCallbackPromise]
    }

    // Send the commits waiting for commitLinger while the consumer can still send them. They are sent once: if that
    // fails, their promises are rejected and the offsets are dropped, so that closing goes on.
    const lingering = this.#streamsWithLingeringCommits()
    if (lingering.length > 0) {
      runConcurrentCallbacks(
        'Sending the commits waiting for commitLinger failed.',
        lingering,
        (stream, concurrentCallback) => stream[kFlushLingeringCommits](concurrentCallback, true),
        () => this.close(force as boolean, callback!)
      )
      return callback[kCallbackPromise]
    }

    this[kClosed] = true
    clearTimeout(this.#lagMonitoring!)
    clearTimeout(this.#groupRejoinTimer!)
    this.#resetHeartbeatStall()

    const membershipActive = this.#membershipActive
    let closer: (force: boolean, callback: CallbackWithPromise<void>) => void
    if (this.#useConsumerGroupProtocol) {
      closer = this.#leaveGroupConsumerProtocol.bind(this)
    } else if (this.#membershipActive) {
      closer = this.#leaveGroupClassicProtocol.bind(this)
      // As in leaveGroup, so that a rejoin still inflight does not resume the membership
      this.#membershipActive = false
    } else {
      closer = function noopCloser (_: boolean, callback: CallbackWithPromise<void>) {
        callback(null)
      }
    }

    closer(force as boolean, leaveError => {
      // Without force the consumer stays open, so that the caller can close the streams and try again.
      if (leaveError && !force) {
        this[kClosed] = false
        this.#membershipActive = membershipActive
        callback(leaveError)
        return
      }

      // With force the connections are closed even if the streams could not be closed or the group could not be
      // left: there would be no other way to close them. The broker expires the membership after the session timeout.
      super.close(error => {
        if (error) {
          this[kClosed] = false
          callback(leaveError ? new MultipleErrors('Closing the consumer failed.', [leaveError, error]) : error)
          return
        }

        this.topics.clear()
        this.#fetchSessions.clear()

        if (this[kPrometheus]) {
          ensureMetric<Gauge>(this[kPrometheus], 'Gauge', 'kafka_consumers', 'Number of active Kafka consumers').dec()
        }

        callback(leaveError ?? null)
      })
    })

    return callback[kCallbackPromise]
  }

  isActive (): boolean {
    const baseReady = super.isActive()

    if (!baseReady) {
      return false
    }
    if (this.#useConsumerGroupProtocol) {
      return !!this.memberId && this.#memberEpoch > 0
    }
    // We consider the group ready if we have a groupId, a memberId and heartbeat interval
    return this.#membershipActive && Boolean(this.groupId) && Boolean(this.memberId) && this.#heartbeatInterval !== null
  }

  consume (
    options: ConsumeBatchOptions<Key, Value, HeaderKey, HeaderValue>,
    callback: CallbackWithPromise<
      MessagesStream<Key, Value, HeaderKey, HeaderValue, MessagesBatch<Key, Value, HeaderKey, HeaderValue>>
    >
  ): void
  consume (
    options: ConsumeBatchOptions<Key, Value, HeaderKey, HeaderValue>
  ): Promise<MessagesStream<Key, Value, HeaderKey, HeaderValue, MessagesBatch<Key, Value, HeaderKey, HeaderValue>>>
  consume (
    options: ConsumeOptions<Key, Value, HeaderKey, HeaderValue>,
    callback: CallbackWithPromise<MessagesStream<Key, Value, HeaderKey, HeaderValue>>
  ): void
  consume (
    options: ConsumeOptions<Key, Value, HeaderKey, HeaderValue>
  ): Promise<MessagesStream<Key, Value, HeaderKey, HeaderValue>>
  consume (
    options: ConsumeOptions<Key, Value, HeaderKey, HeaderValue>,
    streamCallback?:
      | CallbackWithPromise<MessagesStream<Key, Value, HeaderKey, HeaderValue>>
      | CallbackWithPromise<
          MessagesStream<Key, Value, HeaderKey, HeaderValue, MessagesBatch<Key, Value, HeaderKey, HeaderValue>>
        >
  ): void | Promise<
    MessagesStream<Key, Value, HeaderKey, HeaderValue, MessagesStreamItem<Key, Value, HeaderKey, HeaderValue>>
  > {
    const callback =
      (streamCallback as CallbackWithPromise<
        MessagesStream<Key, Value, HeaderKey, HeaderValue, MessagesStreamItem<Key, Value, HeaderKey, HeaderValue>>
      > | undefined) ??
      createPromisifiedCallback<
        MessagesStream<Key, Value, HeaderKey, HeaderValue, MessagesStreamItem<Key, Value, HeaderKey, HeaderValue>>
      >()

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, consumeOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    if (options.onCorruptedMessage && options.onDeserializationError) {
      callback(new UserError('Cannot specify both onCorruptedMessage and onDeserializationError.'))
      return callback[kCallbackPromise]
    }

    options.autocommit ??= this[kOptions].autocommit! ?? true
    if (this[kOptions].waitForPendingCommitsOnRebalance) {
      options.waitForPendingCommitsOnRebalance ??= true
    }
    if (this[kOptions].keepPositionsOnRebalance) {
      options.keepPositionsOnRebalance ??= true
    }
    if (this[kOptions].commitLinger) {
      options.commitLinger ??= this[kOptions].commitLinger
    }
    options.maxBytes ??= this[kOptions].maxBytes!
    options.fetchErrorBackoff ??= this[kOptions].fetchErrorBackoff
    if (this[kOptions].recoverFetchErrors) {
      options.recoverFetchErrors ??= true
    }
    // A partition can never be granted more than the limit of the whole response
    options.maxBytesPerPartition ??=
      this[kOptions].maxBytesPerPartition ?? Math.min(options.maxBytes, defaultMaxBytesPerPartition)
    options.highWaterMark ??= this[kOptions].highWaterMark!
    options.registry ??= this[kOptions].registry
    options.beforeDeserialization ??= this[kOptions].beforeDeserialization
    options.context ??= this.#streamContext

    if (options.beforeDeserialization) {
      emitExperimentalApiWarning('beforeDeserialization')
    }

    if (options.registry) {
      emitExperimentalApiWarning('registry (Confluent Schema Registry integration)')
    }

    if (options.registry) {
      if (options.beforeDeserialization) {
        throw new UserError('/options/beforeDeserialization cannot be provided when /options/registry is provided.')
        /* c8 ignore next - Hard to test */
      } else if (options.deserializers || this[kOptions].deserializers) {
        throw new UserError('/options/deserializers cannot be provided when /options/registry is provided.')
      }

      options.deserializers = options.registry.getDeserializers()
    } else {
      options.deserializers = Object.assign({}, options.deserializers, this[kOptions].deserializers)
    }

    this.#consume(options, callback)

    return callback![kCallbackPromise]
  }

  fetch (options: FetchOptions<Key, Value, HeaderKey, HeaderValue>, callback: CallbackWithPromise<FetchResponse>): void
  fetch (options: FetchOptions<Key, Value, HeaderKey, HeaderValue>): Promise<FetchResponse>
  fetch (
    options: FetchOptions<Key, Value, HeaderKey, HeaderValue>,
    callback?: CallbackWithPromise<FetchResponse>
  ): void | Promise<FetchResponse> {
    if (!callback) {
      callback = createPromisifiedCallback<FetchResponse>()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, fetchOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    consumerFetchesChannel.traceCallback(
      this.#fetch,
      1,
      createDiagnosticContext({ client: this, operation: 'fetch', options }),
      this,
      options,
      callback
    )

    return callback![kCallbackPromise]
  }

  commit (options: CommitOptions, callback: CallbackWithPromise<void>): void
  commit (options: CommitOptions): Promise<void>
  commit (options: CommitOptions, callback?: CallbackWithPromise<void>): void | Promise<void> {
    if (!callback) {
      callback = createPromisifiedCallback<void>()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, commitOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    consumerCommitsChannel.traceCallback(
      this.#commit,
      1,
      createDiagnosticContext({
        client: this,
        operation: 'commit',
        // Keep the original offsets in the trace even if a rebalance trims the request.
        options: options instanceof StreamCommit ? { offsets: options.offsets } : options
      }),
      this,
      options,
      callback
    )

    return callback![kCallbackPromise]
  }

  listOffsets (options: ListOffsetsOptions, callback: CallbackWithPromise<Offsets>): void
  listOffsets (options: ListOffsetsOptions): Promise<Offsets>
  listOffsets (options: ListOffsetsOptions, callback?: CallbackWithPromise<Offsets>): void | Promise<Offsets> {
    if (!callback) {
      callback = createPromisifiedCallback<Offsets>()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, listOffsetsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    consumerOffsetsChannel.traceCallback(
      this.#listOffsets,
      2,
      createDiagnosticContext({ client: this, operation: 'listOffsets', options }),
      this,
      false,
      options,
      callback as CallbackWithPromise<Offsets | OffsetsWithTimestamps>
    )

    return callback![kCallbackPromise]
  }

  listOffsetsWithTimestamps (options: ListOffsetsOptions, callback: CallbackWithPromise<OffsetsWithTimestamps>): void
  listOffsetsWithTimestamps (options: ListOffsetsOptions): Promise<OffsetsWithTimestamps>
  listOffsetsWithTimestamps (
    options: ListOffsetsOptions,
    callback?: CallbackWithPromise<OffsetsWithTimestamps>
  ): void | Promise<OffsetsWithTimestamps> {
    if (!callback) {
      callback = createPromisifiedCallback<OffsetsWithTimestamps>()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, listOffsetsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    consumerOffsetsChannel.traceCallback(
      this.#listOffsets,
      2,
      createDiagnosticContext({ client: this, operation: 'listOffsets', options }),
      this,
      true,
      options,
      callback as CallbackWithPromise<Offsets | OffsetsWithTimestamps>
    )

    return callback![kCallbackPromise]
  }

  listCommittedOffsets (options: ListCommitsOptions, callback: CallbackWithPromise<Offsets>): void
  listCommittedOffsets (options: ListCommitsOptions): Promise<Offsets>
  listCommittedOffsets (options: ListCommitsOptions, callback?: CallbackWithPromise<Offsets>): void | Promise<Offsets> {
    if (!callback) {
      callback = createPromisifiedCallback<Offsets>()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, listCommitsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    consumerOffsetsChannel.traceCallback(
      this.#listCommittedOffsets,
      1,
      createDiagnosticContext({ client: this, operation: 'listCommittedOffsets', options }),
      this,
      options,
      callback
    )

    return callback![kCallbackPromise]
  }

  getLag (options: GetLagOptions, callback: CallbackWithPromise<Offsets>): void
  getLag (options: GetLagOptions): Promise<Offsets>
  getLag (options: GetLagOptions, callback?: CallbackWithPromise<Offsets>): void | Promise<Offsets> {
    if (!callback) {
      callback = createPromisifiedCallback<Offsets>()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, getLagOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    this.listOffsets(options, (error, offsets) => {
      if (error) {
        this.emit('consumer:lag:error', error)
        callback(error)
        return
      }

      // Now gather the last committed offsets from each stream
      const committeds = new Map<string, bigint>()
      for (const stream of this.#streams) {
        for (const [topic, offset] of stream.offsetsCommitted) {
          committeds.set(topic, offset)
        }
      }

      // Build the lag map back. A -1n denotes that the consumer is not assigned to a certain partition
      const lag = new Map<string, bigint[]>()
      for (const [topic, partitions] of offsets as Offsets) {
        const toInclude = new Set(options.partitions?.[topic] ?? [])
        const hasPartitionsFilter = toInclude.size > 0

        const partitionLags = []
        for (let i = 0; i < partitions.length; i++) {
          if (hasPartitionsFilter && !toInclude.has(i)) {
            partitionLags.push(-2n)
            continue
          }

          const latest = partitions[i]
          const committed = committeds.get(`${topic}:${i}`)

          // If the consumer is not assigned to this partition, we return -1n.
          // Otherwise we compute the lag as latest - committed.
          partitionLags.push(typeof committed === 'undefined' ? -1n : latest - committed)
        }

        lag.set(topic, partitionLags)
      }

      // Publish to the diagnostic channel
      consumerLagChannel.publish({ client: this, lag })

      // Publish to the metric if available
      if (this.#metricLags) {
        for (const partitions of lag.values()) {
          for (const l of partitions) {
            if (l >= 0n) {
              this.#metricLags.observe(Number(l))
            }
          }
        }
      }

      this.emit('consumer:lag', lag)
      callback(null, lag)
    })

    return callback![kCallbackPromise]
  }

  startLagMonitoring (options: GetLagOptions, interval: number): void {
    const validationError = this[kValidateOptions](options, getLagOptionsValidator, '/options', false)

    if (validationError) {
      throw validationError
    }

    this.#lagMonitoring = setTimeout(() => {
      // Skip this tick while mid-(re)join: listOffsets adds load to a coordinator/cluster that
      // may already be struggling, and any lag figure computed against stale/absent assignments
      // would be meaningless anyway. Just reschedule and try again next tick.
      if (!this.isActive()) {
        this.#lagMonitoring!.refresh()
        return
      }

      this.getLag(options, () => this.#lagMonitoring!.refresh())
    }, interval)
  }

  stopLagMonitoring (): void {
    clearTimeout(this.#lagMonitoring!)
  }

  findGroupCoordinator (callback: CallbackWithPromise<number>): void
  findGroupCoordinator (): Promise<number>
  findGroupCoordinator (callback?: CallbackWithPromise<number>): void | Promise<number> {
    if (!callback) {
      callback = createPromisifiedCallback<number>()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    if (this.#coordinatorId !== null) {
      callback(null, this.#coordinatorId)
      return callback[kCallbackPromise]
    }

    this.#findGroupCoordinator(callback)

    return callback[kCallbackPromise]
  }

  [kCreateConnectionPool] (context?: unknown): ConnectionPool {
    return super[kCreateConnectionPool](context)
  }

  joinGroup (options: GroupOptions, callback: CallbackWithPromise<string>): void
  joinGroup (options?: GroupOptions): Promise<string>
  joinGroup (options?: GroupOptions, callback?: CallbackWithPromise<string>): void | Promise<string> {
    if (!callback) {
      callback = createPromisifiedCallback<string>()
    }

    if (!options) {
      options = {}
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    if (this.#useConsumerGroupProtocol) {
      callback(null, '')
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, groupOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    options.sessionTimeout ??= (this[kOptions] as GroupOptions).sessionTimeout!
    options.rebalanceTimeout ??= this[kOptions].rebalanceTimeout!
    options.heartbeatInterval ??= (this[kOptions] as GroupOptions).heartbeatInterval!
    options.protocols ??= (this[kOptions] as GroupOptions).protocols!

    const protocolsMetadata = (this[kOptions] as GroupOptions).protocolsMetadata
    if (!options.protocolsMetadata && protocolsMetadata) {
      options.protocolsMetadata = protocolsMetadata
    }

    if (!options.partitionAssigner && (this[kOptions] as GroupOptions).partitionAssigner) {
      options.partitionAssigner = (this[kOptions] as GroupOptions).partitionAssigner
    }
    if (!options.partitionAssignerTopicsSelector && (this[kOptions] as GroupOptions).partitionAssignerTopicsSelector) {
      options.partitionAssignerTopicsSelector = (this[kOptions] as GroupOptions).partitionAssignerTopicsSelector
    }

    this.#validateGroupOptions(options)

    // Internal rejoins must preserve group options supplied to consume or joinGroup.
    this.#groupOptions = {
      sessionTimeout: options.sessionTimeout,
      rebalanceTimeout: options.rebalanceTimeout,
      heartbeatInterval: options.heartbeatInterval,
      heartbeatStallTimeout: options.heartbeatStallTimeout,
      protocols: options.protocols,
      protocolsMetadata: options.protocolsMetadata,
      partitionAssigner: options.partitionAssigner,
      partitionAssignerTopicsSelector: options.partitionAssignerTopicsSelector
    }

    this.#membershipActive = true
    this.#joinGroup(options as Required<GroupOptions>, callback)

    return callback[kCallbackPromise]
  }

  leaveGroup (force?: boolean | CallbackWithPromise<void>, callback?: CallbackWithPromise<void>): void
  leaveGroup (force?: boolean): Promise<void>
  leaveGroup (force?: boolean | CallbackWithPromise<void>, callback?: CallbackWithPromise<void>): void | Promise<void> {
    if (typeof force === 'function') {
      callback = force
      force = false
    }

    if (!callback) {
      callback = createPromisifiedCallback<void>()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    if (this.#useConsumerGroupProtocol) {
      callback(null)
      return callback[kCallbackPromise]
    }

    this.#membershipActive = false
    this.#resetHeartbeatStall()
    this.#leaveGroupClassicProtocol(force as boolean, error => {
      if (error) {
        this.#membershipActive = true
        callback(error)
        return
      }

      this.#lastHeartbeat = null
      this.#membershipEstablished = false
      callback(null)
    })

    return callback[kCallbackPromise]
  }

  #consume (
    options: ConsumeOptions<Key, Value, HeaderKey, HeaderValue>,
    callback: CallbackWithPromise<
      MessagesStream<Key, Value, HeaderKey, HeaderValue, MessagesStreamItem<Key, Value, HeaderKey, HeaderValue>>
    >
  ): void {
    consumerConsumesChannel.traceCallback(
      this.#performConsume,
      2,
      createDiagnosticContext({ client: this, operation: 'consume', options }),
      this,
      options,
      true,
      callback
    )
  }

  [kGetFetchNode] (metadata: ClusterMetadata, topic: string, partition: number, now: number): number {
    const partitionMetadata = metadata.topics.get(topic)!.partitions[partition]
    const key = partitionKey(topic, partition)
    const preferredReadReplica = this.#preferredReadReplicas.get(key)

    if (preferredReadReplica === undefined) {
      return partitionMetadata.leader
    }

    if (now > preferredReadReplica.expiresAt) {
      this.#preferredReadReplicas.delete(key)
      return partitionMetadata.leader
    }

    if (
      metadata.brokers.has(preferredReadReplica.node) &&
      partitionMetadata.replicas.includes(preferredReadReplica.node) &&
      !partitionMetadata.offlineReplicas.includes(preferredReadReplica.node)
    ) {
      return preferredReadReplica.node
    }

    this.#preferredReadReplicas.delete(key)
    this.clearMetadata()
    return partitionMetadata.leader
  }

  #topicIdsById (metadata: ClusterMetadata): Map<string, string> {
    const topicIds = new Map<string, string>()

    for (const [topic, { id }] of metadata.topics) {
      topicIds.set(id, topic)
    }

    return topicIds
  }

  #fetchNodeForRequest (
    metadata: ClusterMetadata,
    fallbackNode: number,
    topics: FetchRequestTopic[],
    topicIds: Map<string, string>,
    now: number
  ): number | undefined {
    let requestNode: number | undefined

    for (const topicRequest of topics) {
      const topic = topicIds.get(topicRequest.topicId)

      if (!topic) {
        return fallbackNode
      }

      for (const { partition } of topicRequest.partitions) {
        // Legacy brokers keep the topic name as its ID even after its partitions disappear.
        if (!metadata.topics.get(topic)!.partitions[partition]) {
          return undefined
        }

        const node = this[kGetFetchNode](metadata, topic, partition, now)

        if (requestNode === undefined) {
          requestNode = node
        } else if (requestNode !== node) {
          return fallbackNode
        }
      }
    }

    return requestNode ?? fallbackNode
  }

  // Whether every partition of the request can still be fetched from node, as its leader or its preferred read replica
  #nodeServesRequest (
    metadata: ClusterMetadata,
    node: number,
    topics: FetchRequestTopic[],
    topicIds: Map<string, string>,
    now: number
  ): boolean {
    for (const topicRequest of topics) {
      const topic = topicIds.get(topicRequest.topicId)

      if (!topic) {
        continue
      }

      for (const { partition } of topicRequest.partitions) {
        if (
          !metadata.topics.get(topic)!.partitions[partition] ||
          (metadata.topics.get(topic)!.partitions[partition].leader !== node &&
            this[kGetFetchNode](metadata, topic, partition, now) !== node)
        ) {
          return false
        }
      }
    }

    return true
  }

  /*
    Applies the leaders which a failed Fetch response names for its partitions (KIP-951). False when a partition failed
    for another reason or without a leader, or when the cached metadata does not take every leader.
  */
  #updateFetchLeaders (response: FetchResponse | undefined, topicIds: Map<string, string>, node: number): boolean {
    if (!response || response.errorCode !== 0) {
      return false
    }

    const leaders: PartitionLeader[] = []

    for (const { topicId, partitions } of response.responses) {
      const topic = topicIds.get(topicId)

      for (const { partitionIndex, errorCode, currentLeader } of partitions) {
        if (errorCode === 0) {
          continue
        }

        // NOT_LEADER_OR_FOLLOWER and FENCED_LEADER_EPOCH
        if (!topic || (errorCode !== 6 && errorCode !== 74) || !currentLeader) {
          return false
        }

        // Fetching again at once from a broker which refused to lead and names itself would fail again
        if (errorCode === 6 && currentLeader.leaderId === node) {
          return false
        }

        leaders.push({ topic, partition: partitionIndex, ...currentLeader })
      }
    }

    return this[kUpdateLeaders](leaders, response.nodeEndpoints ?? [])
  }

  #fetch (
    options: FetchOptions<Key, Value, HeaderKey, HeaderValue>,
    callback: CallbackWithPromise<FetchResponse>
  ): void {
    const isolationLevel = options.isolationLevel ?? this[kOptions].isolationLevel!
    let refreshMetadata = false
    let previousTopicIds: Map<string, string> | undefined

    this[kPerformWithRetry]<FetchResponse>(
      'fetch',
      (retryCallback, attempt) => {
        this[kMetadata]({ topics: this.topics.current, forceUpdate: refreshMetadata }, (error, metadata) => {
          if (error) {
            refreshMetadata = NetworkError.isRetryable(error)
            retryCallback(error)
            return
          }

          refreshMetadata = false

          // Direct fetches may use untracked IDs. Only regroup if a previously known ID disappeared.
          const topicIds = this.#topicIdsById(metadata!)
          const removed = attempt > 0 && options.topics.some(t => previousTopicIds?.has(t.topicId) && !topicIds.has(t.topicId))
          previousTopicIds = topicIds

          const now = Date.now()
          const node = this.#fetchNodeForRequest(metadata!, options.node, options.topics, topicIds, now)

          // On a retry after leadership moved off options.node, answer empty so the caller regroups the partitions:
          // resending collides with another fetch session (INVALID_FETCH_SESSION_EPOCH) or hits NOT_LEADER_OR_FOLLOWER.
          if (
            removed ||
            node === undefined ||
            (attempt > 0 &&
              (node !== options.node || !this.#nodeServesRequest(metadata!, node, options.topics, topicIds, now)))
          ) {
            retryCallback(null, { throttleTimeMs: 0, errorCode: 0, sessionId: 0, responses: [], nodeEndpoints: [] })
            return
          }

          const broker = metadata!.brokers.get(node)

          if (!broker) {
            retryCallback(new UserError(`Cannot find broker with node id ${node}`))
            return
          }

          const pool: ConnectionPool = options.connectionPool ?? this[kConnections]

          pool.get(broker, (error, connection) => {
            if (error) {
              refreshMetadata = NetworkError.isRetryable(error)
              this.#clearPreferredReadReplicas(options.topics, topicIds)
              this.#fetchSessions.delete(node)

              // When a connection was not available (either interrupted or not available) we
              // reset the leader epoch in the options so that when connection is re-established again we can continue
              for (const topic of options.topics) {
                for (const partition of topic.partitions) {
                  partition.currentLeaderEpoch = -1
                  partition.lastFetchedEpoch = -1
                }
              }

              retryCallback(error)
              return
            }

            this[kGetApi]<FetchRequest, FetchResponse>('Fetch', (error, api) => {
              if (error) {
                refreshMetadata = NetworkError.isRetryable(error)
                retryCallback(error)
                return
              }
              let session = this.#fetchSessions.get(node)
              if (session && session.pool !== pool) {
                session = undefined
              }

              const sessionId = session?.id ?? 0
              const sessionEpoch = session?.epoch ?? 0

              // The desired state of the session: options.topics always lists all the wanted partitions
              const desired = new Map<string, Map<number, FetchRequestPartition>>()
              for (const topic of options.topics) {
                let partitions = desired.get(topic.topicId)
                if (!partitions) {
                  partitions = new Map()
                  desired.set(topic.topicId, partitions)
                }

                for (const partition of topic.partitions) {
                  // Copy the partition since the data is mutated in the error paths
                  partitions.set(partition.partition, { ...partition })
                }
              }

              let requestTopics = options.topics
              const forgottenTopicsData: FetchRequestForgottenTopicsData[] = []

              if (session) {
                // Only send the partitions which are new or whose state changed: the broker
                // keeps serving the unchanged ones from the session (KIP-227)
                requestTopics = []
                for (const [topicId, partitions] of desired) {
                  const cached = session.partitions.get(topicId)
                  const changed: FetchRequestPartition[] = []

                  for (const partition of partitions.values()) {
                    const previous = cached?.get(partition.partition)

                    if (
                      !previous ||
                      previous.fetchOffset !== partition.fetchOffset ||
                      previous.currentLeaderEpoch !== partition.currentLeaderEpoch ||
                      previous.lastFetchedEpoch !== partition.lastFetchedEpoch ||
                      previous.partitionMaxBytes !== partition.partitionMaxBytes
                    ) {
                      changed.push(partition)
                    }
                  }

                  if (changed.length > 0) {
                    requestTopics.push({ topicId, partitions: changed })
                  }
                }

                // Ask the broker to remove from the session the partitions which are no
                // longer wanted, otherwise it keeps serving them forever
                for (const [topicId, partitions] of session.partitions) {
                  const stillDesired = desired.get(topicId)
                  const forgotten: number[] = []

                  for (const partition of partitions.keys()) {
                    if (!stillDesired?.has(partition)) {
                      forgotten.push(partition)
                    }
                  }

                  if (forgotten.length > 0) {
                    forgottenTopicsData.push({ topic: topicId, partitions: forgotten })
                  }
                }
              }

              // Fetch v12 identifies topics by name, while later versions use UUIDs.
              const useTopicNames = api!.version <= 12
              let topicIdsByName: Map<string, string> | undefined

              if (useTopicNames) {
                // Built here rather than in the response callback so that the fetch loop allocates
                // it once per request instead of once per request and once per response.
                topicIdsByName = new Map()
                for (const [id, name] of topicIds) {
                  topicIdsByName.set(name, id)
                }

                requestTopics = requestTopics.map(topic => ({
                  ...topic,
                  topicId: topicIds.get(topic.topicId) ?? topic.topicId
                }))

                for (const forgotten of forgottenTopicsData) {
                  const topicId = forgotten.topicId ?? forgotten.topic
                  forgotten.topicId = topicIds.get(topicId) ?? topicId
                  delete forgotten.topic
                }
              }

              if (options.rawRecords === true) {
                api = api!.bind({ rawRecords: true })
              }

              api!(
                connection!,
                options.maxWaitTime ?? this[kOptions].maxWaitTime!,
                options.minBytes ?? this[kOptions].minBytes!,
                options.maxBytes ?? this[kOptions].maxBytes!,
                isolationLevel,
                sessionId,
                sessionEpoch,
                requestTopics,
                forgottenTopicsData,
                this.#clientRack,
                (error, result) => {
                  const response = result ?? ((error as GenericError | null)?.response as FetchResponse | undefined)
                  if (response && !response.nodeEndpoints) {
                    response.nodeEndpoints = []
                  }
                  if (useTopicNames && response) {
                    for (const topic of response.responses) {
                      topic.topicId = topicIdsByName!.get(topic.topicId) ?? topic.topicId
                    }
                  }

                  if (error && !recoverableFetchResponse(error)) {
                    refreshMetadata = NetworkError.isRetryable(error)
                    this.#clearPreferredReadReplicas(options.topics, topicIds)

                    // The broker may have handled the request and moved the session to the next epoch,
                    // so retrying on the same session fails with INVALID_FETCH_SESSION_EPOCH
                    if (findErrorBy(error, 'code', NetworkError.code) || findErrorBy(error, 'code', TimeoutError.code)) {
                      this.#fetchSessions.delete(node)
                    }

                    if (
                      findErrorBy(error, 'apiId', 'FETCH_SESSION_ID_NOT_FOUND') ||
                      findErrorBy(error, 'apiId', 'INVALID_FETCH_SESSION_EPOCH') ||
                      findErrorBy(error, 'apiId', 'FETCH_SESSION_TOPIC_ID_ERROR')
                    ) {
                      this.#fetchSessions.delete(node)
                    }

                    // The broker named the new leaders (KIP-951): answer empty so that the caller regroups the
                    // partitions at once, rather than after the retry delay and a Metadata request
                    if (this.#updateFetchLeaders(response, topicIds, node)) {
                      this.#fetchSessions.delete(node)
                      for (const topic of options.topics) {
                        for (const partition of topic.partitions) {
                          partition.currentLeaderEpoch = -1
                          partition.lastFetchedEpoch = -1
                        }
                      }

                      retryCallback(null, { throttleTimeMs: 0, errorCode: 0, sessionId: 0, responses: [], nodeEndpoints: [] })
                      return
                    }

                    // Fetch alone cannot distinguish a deleted topic from a stale partition.
                    if (
                      this.#streams.size &&
                      !findErrorBy(error, 'canRetry', false) &&
                      (findErrorBy(error, 'apiId', 'UNKNOWN_TOPIC_OR_PARTITION') ||
                        findErrorBy(error, 'apiId', 'UNKNOWN_TOPIC_ID'))
                    ) {
                      this.#fetchSessions.delete(node)
                      // Give metadata time to converge before routing the next attempt.
                      if (attempt < (this[kOptions].retries as number)) {
                        refreshMetadata = true
                        retryCallback(error)
                        return
                      }

                      const topics = options.topics.map(t => topicIds.get(t.topicId)!).filter(Boolean)
                      this[kMetadata]({ topics, forceUpdate: true }, (metadataError, updated) => {
                        if (updated?.topics.values().some(topic => topic.partitionsCount === 0)) {
                          retryCallback(null, { throttleTimeMs: 0, errorCode: 0, sessionId: 0, responses: [], nodeEndpoints: [] })
                          return
                        }

                        retryCallback(metadataError ?? error)
                      })
                      return
                    }

                    // NOT_LEADER_OR_FOLLOWER/LEADER_NOT_AVAILABLE mean leadership just moved (broker
                    // rebalance/leader election); without a refresh here, kPerformWithRetry repeats
                    // the same request against the stale cached leader until retries exhaust.
                    if (
                      findErrorBy(error, 'apiId', 'FENCED_LEADER_EPOCH') ||
                      findErrorBy(error, 'apiId', 'NOT_LEADER_OR_FOLLOWER') ||
                      findErrorBy(error, 'apiId', 'LEADER_NOT_AVAILABLE')
                    ) {
                      this.#fetchSessions.delete(node)
                      this.clearMetadata()
                      for (const topic of options.topics) {
                        for (const partition of topic.partitions) {
                          partition.currentLeaderEpoch = -1
                          partition.lastFetchedEpoch = -1
                        }
                      }
                    }
                  } else {
                    this.#updatePreferredReadReplicas(metadata!, topicIds, response!)
                    this.#updateFetchSession(node, pool, sessionEpoch, response!.sessionId, desired)
                  }

                  retryCallback(error, result)
                }
              )
            })
          })
        })
      },
      (error, response) => {
        const partialResponse = recoverableFetchResponse(error)
        if (error && !partialResponse) {
          callback(error)
          return
        }
        response ??= partialResponse

        if (isolationLevel === FetchIsolationLevels.READ_COMMITTED) {
          // Filter out aborted messages
          this.#filterUncommittedMessages(response!)
        }

        callback(error, response!)
      },
      0
    )
  }

  #updateFetchSession (
    node: number,
    pool: ConnectionPool,
    sentEpoch: number,
    responseSessionId: number,
    desired: Map<string, Map<number, FetchRequestPartition>>
  ): void {
    if (!responseSessionId) {
      this.#fetchSessions.delete(node)
      return
    }

    // After a successful fetch the broker session contains exactly the desired partitions:
    // unchanged ones already matched it, changed ones were sent and removed ones were forgotten
    this.#fetchSessions.set(node, {
      id: responseSessionId,
      epoch: nextFetchEpoch(sentEpoch),
      pool,
      partitions: desired
    })
  }

  #commit (
    options: CommitOptions,
    callback: CallbackWithPromise<void>,
    rejoinAttempts: number = 0,
    retryError: Error | null = null
  ): void {
    let sent: MembershipSnapshot | undefined

    this.#performGroupOperation<OffsetCommitResponse>(
      'commit',
      (connection, groupCallback) => {
        this[kGetApi]<OffsetCommitRequest, OffsetCommitResponse>('OffsetCommit', (error, api) => {
          if (error) {
            groupCallback(error)
            return
          }

          // A rejoin or coordinator lookup may outlive the assignment that issued this commit.
          if (options instanceof StreamCommit && options.offsets.length === 0) {
            groupCallback(null)
            return
          }

          const topics = new Map<string, OffsetCommitRequestTopic>()

          for (const { topic, partition, offset, leaderEpoch } of options.offsets) {
            let topicOffsets = topics.get(topic)
            if (!topicOffsets) {
              topicOffsets = { name: topic, partitions: [] }
              topics.set(topic, topicOffsets)
            }

            topicOffsets.partitions.push({
              partitionIndex: partition,
              committedOffset: offset,
              committedLeaderEpoch: leaderEpoch,
              committedMetadata: null
            })
          }

          // Once a retry goes on the wire its response supersedes the previous failure.
          retryError = null
          sent = { memberId: this.memberId, generationId: this.generationId }
          api!(
            connection,
            this.groupId,
            this.#useConsumerGroupProtocol ? this.#memberEpoch : sent.generationId,
            sent.memberId!,
            null,
            Array.from(topics.values()),
            groupCallback
          )
        })
      },
      error => {
        // A revocation during backoff or API lookup can skip the send after a failed attempt.
        if ((error || retryError) && options instanceof StreamCommit && options.offsets.length === 0) {
          callback(error ?? retryError)
          return
        }

        if (error && this[kRevokingPartitions] && findErrorBy(error, 'needsRejoin', true)) {
          this.#finishDrain?.()
          callback(error)
          return
        }

        if (error && rejoinAttempts < (this[kOptions].retries as number) && this.#getRejoinError(error, sent)) {
          this.joinGroup({ ...this.#groupOptions }, joinError => {
            if (joinError) {
              callback(joinError)
              return
            }

            // Kafka accepts commits for unassigned partitions under the new generation.
            // Fail the whole retry rather than moving another member's committed offsets.
            const stillAssigned = options.offsets.every(({ topic, partition }) =>
              this.assignments?.some(
                assignment => assignment.topic === topic && assignment.partitions.includes(partition)
              ))
            if (!stillAssigned) {
              callback(error)
              return
            }

            this.#commit(options, callback, rejoinAttempts + 1, error)
          })
          return
        }

        // The member epoch moves during a reconciliation: get the new one with a heartbeat and commit again,
        // unless a partition was revoked meanwhile.
        if (
          error &&
          this.#useConsumerGroupProtocol &&
          rejoinAttempts < (this[kOptions].retries as number) &&
          findErrorBy(error, 'apiId', 'STALE_MEMBER_EPOCH')
        ) {
          this.#consumerGroupHeartbeat(this[kOptions] as Required<GroupOptions>, heartbeatError => {
            if (heartbeatError) {
              callback(heartbeatError)
              return
            }

            const stillAssigned = options.offsets.every(({ topic, partition }) =>
              this.assignments?.some(
                assignment => assignment.topic === topic && assignment.partitions.includes(partition)
              ))
            if (!stillAssigned) {
              callback(error)
              return
            }

            this.#commit(options, callback, rejoinAttempts + 1, error)
          })
          return
        }

        if (!error) {
          for (const { topic, partition, offset } of options.offsets) {
            const key = partitionKey(topic, partition)
            for (const stream of this.#streams) {
              const target = stream[kPendingCommitTargets]?.get(key)
              if (target !== undefined && offset >= target) {
                stream[kPendingCommitTargets]!.delete(key)
              }

              if (stream.offsetsCommitted.has(key)) {
                stream[kUpdateCommittedOffset](topic, partition, offset)
              }
            }
          }
          this.#checkDrain()
        }

        callback(error)
      },
      error => {
        retryError = error
        return options instanceof StreamCommit && options.offsets.length === 0
      }
    )
  }

  #listOffsets (
    withTimestamps: boolean,
    options: ListOffsetsOptions,
    callback: CallbackWithPromise<Offsets | OffsetsWithTimestamps>,
    forceUpdateMetadata = false
  ): void {
    let topics = options.topics

    if (!topics || topics.length === 0) {
      topics = this.topics.current
    }

    this[kMetadata]({ topics, forceUpdate: forceUpdateMetadata }, (error, metadata) => {
      if (error) {
        callback(error)
        return
      }

      const requests = new Map<number, Map<string, ListOffsetsRequestTopic>>()

      for (const name of topics) {
        const topic = metadata!.topics.get(name)!
        const toInclude = new Set(options.partitions?.[name] ?? [])
        const hasPartitionsFilter = toInclude.size > 0

        for (let i = 0; i < topic.partitionsCount; i++) {
          if (hasPartitionsFilter && !toInclude.delete(i)) {
            continue
          }

          const partition = topic.partitions[i]
          const { leader, leaderEpoch } = partition

          let leaderRequests = requests.get(leader)
          if (!leaderRequests) {
            leaderRequests = new Map()
            requests.set(leader, leaderRequests)
          }

          let topicRequests = leaderRequests.get(name)
          if (!topicRequests) {
            topicRequests = { name, partitions: [] }
            leaderRequests.set(name, topicRequests)
          }

          topicRequests.partitions.push({
            partitionIndex: i,
            currentLeaderEpoch: leaderEpoch,
            timestamp: options.timestamp ?? -1n
          })
        }
        if (toInclude.size > 0) {
          callback(new UserError(`Specified partition(s) not found in topic ${name}`))
          return
        }
      }

      runConcurrentCallbacks(
        'Listing offsets failed.',
        requests,
        ([leader, requests], concurrentCallback) => {
          this[kPerformWithRetry]<ListOffsetsResponse>(
            'listOffsets',
            retryCallback => {
              this[kGetConnection](metadata!.brokers.get(leader)!, (error, connection) => {
                if (error) {
                  retryCallback(error)
                  return
                }

                this[kGetApi]<ListOffsetsRequest, ListOffsetsResponse>('ListOffsets', (error, api) => {
                  if (error) {
                    retryCallback(error)
                    return
                  }

                  api!(
                    connection!,
                    -1,
                    options.isolationLevel ?? this[kOptions].isolationLevel!,
                    Array.from(requests.values()),
                    retryCallback
                  )
                })
              })
            },
            concurrentCallback,
            0,
            [],
            error => this.#streams.size > 0 && !!findErrorBy(error, 'apiId', 'UNKNOWN_TOPIC_OR_PARTITION')
          )
        },
        (error, responses) => {
          if (error) {
            // A new partition may be visible in metadata before its leader serves it. Rebuild the
            // request on each retry so even unlimited retries stop targeting deleted partitions.
            if (
              !forceUpdateMetadata &&
              this.#streams.size &&
              findErrorBy(error, 'apiId', 'UNKNOWN_TOPIC_OR_PARTITION')
            ) {
              this[kPerformWithRetry]<Offsets | OffsetsWithTimestamps>(
                'listOffsets',
                retryCallback => this.#listOffsets(withTimestamps, options, retryCallback, true),
                callback,
                0,
                [],
                error => !findErrorBy(error, 'apiId', 'UNKNOWN_TOPIC_OR_PARTITION')
              )
              return
            }

            // Refresh once when a leadership change races the offset lookup.
            if (
              !forceUpdateMetadata &&
              (NetworkError.isRetryable(error) ||
                findErrorBy(error, 'apiId', 'FENCED_LEADER_EPOCH') ||
                findErrorBy(error, 'apiId', 'NOT_LEADER_OR_FOLLOWER') ||
                findErrorBy(error, 'apiId', 'LEADER_NOT_AVAILABLE'))
            ) {
              this.clearMetadata()
              this.#listOffsets(withTimestamps, options, callback, true)
              return
            }

            callback(this.#handleError(error))
            return
          }

          let offsets: Offsets | OffsetsWithTimestamps = new Map()

          if (withTimestamps) {
            offsets = new Map() as OffsetsWithTimestamps

            for (const response of responses as ListOffsetsResponse[]) {
              for (const { name: topic, partitions } of response.topics) {
                let topicOffsets = offsets.get(topic)

                if (!topicOffsets) {
                  topicOffsets = new Map()
                  offsets.set(topic, topicOffsets)
                }

                for (const { partitionIndex: index, offset, timestamp } of partitions) {
                  topicOffsets.set(index, { offset, timestamp })
                }
              }
            }
          } else {
            offsets = new Map() as Offsets

            for (const response of responses as ListOffsetsResponse[]) {
              for (const { name: topic, partitions } of response.topics) {
                let topicOffsets = offsets.get(topic)

                if (!topicOffsets) {
                  topicOffsets = Array(metadata!.topics.get(topic)!.partitionsCount)
                  offsets.set(topic, topicOffsets)
                }

                for (const { partitionIndex: index, offset } of partitions) {
                  topicOffsets[index] = offset
                }
              }
            }
          }

          callback(null, offsets)
        }
      )
    })
  }

  #listCommittedOffsets (
    options: ListCommitsOptions,
    callback: CallbackWithPromise<Offsets>,
    membershipRetries = 0
  ): void {
    let sent: MembershipSnapshot | undefined
    const topics: OffsetFetchRequestTopic[] = []

    for (const { topic: name, partitions } of options.topics) {
      topics.push({ name, partitionIndexes: partitions })
    }

    this.#performGroupOperation<OffsetFetchResponse>(
      'listCommits',
      (connection, groupCallback) => {
        this[kGetApi]<OffsetFetchRequest, OffsetFetchResponse>('OffsetFetch', (error, api) => {
          if (error) {
            groupCallback(error)
            return
          }

          sent = { memberId: this.memberId, generationId: this.generationId }
          api!(
            connection,
            [
              {
                groupId: this.groupId,
                // Only a consumer protocol member sends its id: a group converted to that protocol checks the
                // generation of a classic member that sends one, and a classic member sends none.
                memberId: this.#useConsumerGroupProtocol ? sent.memberId! : null,
                memberEpoch: this.#useConsumerGroupProtocol ? this.#memberEpoch : -1,
                topics
              }
            ],
            false,
            (error, response) => {
              if (error || api!.version >= 8) {
                groupCallback(error, response)
                return
              }

              const legacyResponse = response as unknown as LegacyOffsetFetchResponse
              groupCallback(null, {
                throttleTimeMs: legacyResponse.throttleTimeMs,
                groups: [{ groupId: this.groupId, topics: legacyResponse.topics, errorCode: legacyResponse.errorCode }]
              })
            }
          )
        })
      },
      (error, response) => {
        if (error) {
          if (
            !this.#useConsumerGroupProtocol &&
            membershipRetries < (this[kOptions].retries as number) &&
            this.#getRejoinError(error, sent)
          ) {
            this.joinGroup({ ...this.#groupOptions }, joinError => {
              if (joinError) {
                callback(joinError)
                return
              }

              this.#listCommittedOffsets(options, callback, membershipRetries + 1)
            })
            return
          }

          if (
            this.#useConsumerGroupProtocol &&
            membershipRetries < (this[kOptions].retries as number) &&
            findErrorBy(error, 'apiId', 'STALE_MEMBER_EPOCH')
          ) {
            this.#consumerGroupHeartbeat(this[kOptions] as Required<GroupOptions>, heartbeatError => {
              if (heartbeatError) {
                callback(this.#handleError(heartbeatError))
                return
              }

              this.#listCommittedOffsets(options, callback, membershipRetries + 1)
            })
            return
          }

          callback(this.#handleError(error))
          return
        }

        const committed: Offsets = new Map()
        for (const responseGroup of response!.groups) {
          for (const responseTopic of responseGroup.topics) {
            const topic = responseTopic.name

            const partitions = Array(responseTopic.partitions.length)
            for (const { partitionIndex: index, committedOffset } of responseTopic.partitions) {
              partitions[index] = committedOffset
            }

            committed.set(topic, partitions)
          }
        }

        callback(null, committed)
      }
    )
  }

  #findGroupCoordinator (callback: CallbackWithPromise<number>): void {
    if (this.#coordinatorId !== null) {
      callback(null, this.#coordinatorId)
      return
    }

    consumerGroupChannel.traceCallback(
      this.#performFindGroupCoordinator,
      0,
      createDiagnosticContext({ client: this, operation: 'findGroupCoordinator' }),
      this,
      callback
    )
  }

  #joinGroup (options: Required<GroupOptions>, callback: CallbackWithPromise<string>): void {
    consumerGroupChannel.traceCallback(
      this.#performJoinGroup,
      1,
      createDiagnosticContext({ client: this, operation: 'joinGroup', options }),
      this,
      options,
      callback
    )
  }

  #leaveGroupClassicProtocol (force: boolean, callback: CallbackWithPromise<void>): void {
    consumerGroupChannel.traceCallback(
      this.#performLeaveGroup,
      1,
      createDiagnosticContext({ client: this, operation: 'leaveGroup', force }),
      this,
      force,
      callback
    )
  }

  #syncGroup (
    partitionsAssigner: GroupPartitionsAssigner | null,
    partitionAssignerTopicsSelector: GroupPartitionsAssignerTopicsSelector | null,
    callback: CallbackWithPromise<GroupAssignment[]>
  ): void {
    consumerGroupChannel.traceCallback(
      this.#performSyncGroup,
      3,
      createDiagnosticContext({ client: this, operation: 'syncGroup' }),
      this,
      partitionsAssigner,
      partitionAssignerTopicsSelector,
      null,
      callback
    )
  }

  #heartbeat (options: Required<GroupOptions>, drain?: Promise<void>): void {
    let sent: MembershipSnapshot | undefined
    const eventPayload = { groupId: this.groupId, memberId: this.memberId, generationId: this.generationId }

    consumerHeartbeatChannel.traceCallback(
      this.#performDeduplicateGroupOperaton<HeartbeatResponse>,
      2,
      createDiagnosticContext({ client: this, operation: 'heartbeat' }),
      this,
      'heartbeat',
      (connection, groupCallback) => {
        // We have left the group in the meanwhile, abort
        if (!this.#membershipActive) {
          this.emitWithDebug('consumer:heartbeat', 'cancel', eventPayload)
          return
        }

        this.emitWithDebug('consumer:heartbeat', 'start', eventPayload)
        this.#trackHeartbeatStall(options)

        this[kGetApi]<HeartbeatRequest, HeartbeatResponse>('Heartbeat', (error, api) => {
          if (error) {
            groupCallback(error)
            return
          }

          sent = { memberId: this.memberId, generationId: this.generationId }
          api!(connection, this.groupId, sent.generationId, sent.memberId!, this.groupInstanceId, groupCallback)
        })
      },
      error => {
        // The heartbeat has been aborted elsewhere, ignore the response
        if (this.#heartbeatInterval === null || !this.#membershipActive || (drain && drain !== this.#drain)) {
          this.emitWithDebug('consumer:heartbeat', 'cancel', eventPayload)
          return
        }

        if (error || this.#subscriptionChanged) {
          this.#cancelHeartbeat()

          if ((!error && this.#subscriptionChanged) || (error && this.#getRejoinError(error, sent))) {
            if (drain) {
              // The cooperative sync already owns the next rejoin.
              this.#finishDrain?.()
              return
            }

            // A rejoin can legitimately block up to rebalanceTimeout:
            // - extend the stall window by that bound rather than pausing it
            // - a rejoin that never completes still surfaces as a stall
            this.#resetHeartbeatStall()
            this.#trackHeartbeatStall(
              options,
              error ?? undefined,
              options.rebalanceTimeout + this.#heartbeatStallTimeoutFor(options)
            )

            this.#joinGroup(options, error => {
              if (this[kClosed] || !this.#membershipActive) {
                return
              }

              if (error) {
                this.emitWithDebug(null, 'error', error)

                if (!this.#heartbeatStalled) {
                  // No more heartbeats will be scheduled: restart the stall window without
                  // the rejoin grace, keeping the triggering heartbeat error as lastError.
                  const heartbeatError = this.#heartbeatStallError
                  this.#resetHeartbeatStall()
                  this.#trackHeartbeatStall(options, heartbeatError)
                }
              } else {
                // Rejoin succeeded: drop the extended window; the next heartbeat opens the normal one.
                this.#resetHeartbeatStall()
              }

              this.emitWithDebug('consumer', 'rejoin')
            })

            return
          }

          // The error was not group related, so we schedule another heartbeat.
          // Do this before notifying listeners so they can still cancel it.
          this.#heartbeatInterval = setTimeout(() => {
            this.#heartbeat(options, drain)
          }, options.heartbeatInterval)

          this.emitWithDebug('consumer:heartbeat', 'error', { ...eventPayload, error })
          this.#trackHeartbeatStall(options, error ?? undefined)
        } else {
          this.#lastHeartbeat = new Date()
          this.#resetHeartbeatStall()
          this.emitWithDebug('consumer:heartbeat', 'end', eventPayload)
        }

        this.#heartbeatInterval?.refresh()
      }
    )
  }

  #cancelHeartbeat (): void {
    clearTimeout(this.#heartbeatInterval!)
    this.#heartbeatInterval = null
  }

  #heartbeatStallTimeoutFor (options: GroupOptions): number {
    return (
      options.heartbeatStallTimeout ??
      this[kOptions].heartbeatStallTimeout ??
      options.rebalanceTimeout ??
      this[kOptions].rebalanceTimeout ??
      defaultConsumerOptions.rebalanceTimeout
    )
  }

  // Opens the stall window on the first heartbeat attempt after the last success.
  // The window survives retries and only #resetHeartbeatStall closes it.
  #trackHeartbeatStall (options: GroupOptions, error?: Error, timeout?: number): void {
    if (error) {
      this.#heartbeatStallError = error
    }

    if (this.#heartbeatStalled || this.#heartbeatStallTimer) {
      return
    }

    timeout ??= this.#heartbeatStallTimeoutFor(options)
    this.#heartbeatStallStart = Date.now()
    this.#heartbeatStallTimer = setTimeout(() => {
      this.#heartbeatStallTimer = null
      // Emit once per stall episode. The next successful heartbeat re-arms the tracking.
      this.#heartbeatStalled = true

      if (this[kClosed] || !this.#membershipActive) {
        return
      }

      this.emitWithDebug('consumer:heartbeat', 'stalled', {
        lastError: this.#heartbeatStallError,
        lastHeartbeat: this.#lastHeartbeat,
        stalledFor: Date.now() - this.#heartbeatStallStart!
      })
    }, timeout)
  }

  #resetHeartbeatStall (): void {
    if (this.#heartbeatStallTimer) {
      clearTimeout(this.#heartbeatStallTimer)
      this.#heartbeatStallTimer = null
    }

    this.#heartbeatStallStart = null
    this.#heartbeatStalled = false
    this.#heartbeatStallError = undefined
  }

  #consumerGroupHeartbeat (options: Required<GroupOptions>, callback: CallbackWithPromise<void>): void {
    options.rebalanceTimeout ??= this[kOptions].rebalanceTimeout!

    consumerHeartbeatChannel.traceCallback(
      this.#performConsumerGroupHeartbeat,
      1,
      createDiagnosticContext({ client: this, operation: 'consumerGroupHeartbeat' }),
      this,
      options,
      callback
    )
  }

  #performConsumerGroupHeartbeat (options: Required<GroupOptions>, callback: CallbackWithPromise<void>): void {
    this.#performGroupOperation<ConsumerGroupHeartbeatResponse>(
      'consumerGroupHeartbeat',
      (connection, groupCallback) => {
        this.emitWithDebug('consumer:heartbeat', 'start')
        this.#trackHeartbeatStall(options)
        this[kGetApi]<ConsumerGroupHeartbeatRequest, ConsumerGroupHeartbeatResponse>('ConsumerGroupHeartbeat', (
          error,
          api
        ) => {
          if (error) {
            groupCallback(error)
            return
          }

          const memberId = this.#getConsumerGroupHeartbeatMemberId(api!.version)

          api!(
            connection,
            this.groupId,
            memberId,
            this.#memberEpoch,
            this.groupInstanceId,
            this.#clientRack || null,
            options.rebalanceTimeout,
            this.topics.current,
            null,
            this.#groupRemoteAssignor,
            this.#assignments,
            groupCallback
          )
        })
      },
      (error, response) => {
        if (this[kClosed]) {
          this.#resetHeartbeatStall()
          this.emitWithDebug('consumer:heartbeat', 'end')
          callback(null)
          return
        }

        if (error) {
          this.#cancelHeartbeat()
          const fenced = (error as any).response?.errorCode === protocolErrors.FENCED_MEMBER_EPOCH.code
          // A heartbeat error listener can call a saved commit synchronously.
          if (
            fenced ||
            findErrorBy(error, 'apiId', 'FENCED_MEMBER_EPOCH') ||
            findErrorBy(error, 'apiId', 'UNKNOWN_MEMBER_ID') ||
            findErrorBy(error, 'apiId', 'FENCED_INSTANCE_ID')
          ) {
            this[kDeserializationAssignments] = null
          }
          this.emitWithDebug('consumer:heartbeat', 'error', { error })
          this.#trackHeartbeatStall(options, error)

          if (fenced) {
            this.#assignments = []
            this.#setAssignments([])
            this.#memberEpoch = 0
            // Retry after a delay, not immediately: if many members get fenced around the same
            // rebalance, resending ConsumerGroupHeartbeat with no delay at all can flood the
            // coordinator faster than the group can converge.
            this.#heartbeatInterval = setTimeout(() => {
              this.#consumerGroupHeartbeat(options, () => {})
            }, this.#lastHeartbeatIntervalMs || 1000)
            callback(error)
            return
          }

          this.#heartbeatInterval = setTimeout(() => {
            this.#consumerGroupHeartbeat(options, () => {})
          }, this.#lastHeartbeatIntervalMs || 1000)

          callback(error)
          return
        }

        this.#lastHeartbeat = new Date()
        this.#resetHeartbeatStall()

        this.#memberEpoch = response!.memberEpoch
        if (this.#memberEpoch > 0 && this[kDeserializationAssignments] === null) {
          this[kDeserializationAssignments] = undefined
        }

        if (response!.memberId) {
          const changed = this.memberId !== response!.memberId
          this.memberId = response!.memberId
          if (changed) {
            this[kDeserializationAssignments] = null
            this.#consumerGroupHeartbeat(options, () => {})
            this.emitWithDebug('consumer:heartbeat', 'end')
            callback(null)
            return
          }
        }

        if (response!.heartbeatIntervalMs > 0) {
          this.#cancelHeartbeat()
          this.#lastHeartbeatIntervalMs = response!.heartbeatIntervalMs
          this.#heartbeatInterval = setTimeout(() => {
            this.#consumerGroupHeartbeat(options, () => {})
          }, response!.heartbeatIntervalMs)
        }

        const newAssignments = response!.assignment?.topicPartitions
        if (newAssignments) {
          this.#reconcileAssignment(newAssignments, options.rebalanceTimeout)
        }
        this.emitWithDebug('consumer:heartbeat', 'end')
        callback(null)
      }
    )
  }

  #reconcileAssignment (assignment: TopicPartition[], timeout: number): void {
    const current = this.#assignments
    if (this.#hasCommitTargets()) {
      // The wire and public assignments are installed together in the same topic order.
      const revoked = this.#diffAssignments(current, assignment).map(({ topicId, partitions }) => ({
        topic: this.assignments![current.findIndex(entry => entry.topicId === topicId)].topic,
        partitions
      }))
      const drain = this.#drainCommits(revoked, timeout, true)
      if (this.#pendingAssignment) {
        this.#pendingAssignment = assignment
        return
      }
      if (drain) {
        this.#pendingAssignment = assignment
        drain.then(() => {
          const latest = this.#pendingAssignment
          this.#pendingAssignment = undefined
          if (latest && this.#assignments === current && this.#membershipActive && !this[kClosed]) {
            this.#revokePartitions(latest)
            this.#assignPartitions(latest)
          }
        })
        return
      }
    }

    this.#revokePartitions(assignment)
    this.#assignPartitions(assignment)
  }

  #hasCommitTargets (): boolean {
    return this.#streams.values().some(stream => !!stream[kPendingCommitTargets])
  }

  #checkDrain (): void {
    if (this.#finishDrain && !this.#hasPendingRevokedOffsets()) {
      this.#finishDrain()
    }
  }

  #hasPendingRevokedOffsets (): boolean {
    return this.#streams
      .values()
      .some(stream => stream[kPendingCommitTargets]?.keys().some(key => this[kRevokingPartitions]?.has(key)))
  }

  #drainCommits (assignments: GroupAssignment[], timeout: number, replace: boolean = false): Promise<void> | undefined {
    const previous = this[kRevokingPartitions]
    if ((!assignments.length && !(replace && previous)) || !this.#hasCommitTargets()) {
      return
    }

    // Freeze ingress for the whole revocation, including fetch responses already in flight.
    const revoked = new Set(replace ? undefined : previous)
    for (const { topic, partitions } of assignments) {
      for (const partition of partitions) {
        revoked.add(partitionKey(topic, partition))
      }
    }
    this[kRevokingPartitions] = revoked.size ? revoked : undefined
    if (previous && !previous.isSubsetOf(revoked)) {
      // A newer heartbeat retained a blocked partition. Resume at its existing fetch position.
      for (const stream of this.#streams) {
        stream[kResumeFetch]()
      }
      this.#checkDrain()
    }
    if (this.#drain || (previous && revoked.isSubsetOf(previous)) || !this.#hasPendingRevokedOffsets()) {
      return this.#drain
    }

    const { promise, resolve } = Promise.withResolvers<void>()
    const finish = () => {
      clearTimeout(timer)
      this.#finishDrain = undefined
      this.#drain = undefined
      resolve()
    }
    const timer = setTimeout(finish, timeout)
    this.#drain = promise
    this.#finishDrain = finish
    for (const stream of this.#streams) {
      if (stream[kPendingCommitTargets]) {
        stream[kAutocommit]()
      }
    }
    return this.#drain
  }

  #diffAssignments (A: TopicPartition[], B: TopicPartition[]): TopicPartition[] {
    const result: TopicPartition[] = []
    for (const a of A) {
      const b = B.find(tp => tp.topicId === a.topicId)
      if (!b) {
        result.push(a)
      } else {
        const diff = a.partitions.filter(partition => !b.partitions.includes(partition))
        if (diff.length > 0) {
          result.push({ topicId: a.topicId, partitions: diff })
        }
      }
    }
    return result
  }

  #diffGroupAssignments (A: GroupAssignment[], B: GroupAssignment[]): GroupAssignment[] {
    const result: GroupAssignment[] = []

    for (const a of A) {
      const b = B.find(assignment => assignment.topic === a.topic)
      if (!b) {
        result.push({ topic: a.topic, partitions: [...a.partitions] })
      } else {
        const diff = a.partitions.filter(partition => !b.partitions.includes(partition))
        if (diff.length > 0) {
          result.push({ topic: a.topic, partitions: diff })
        }
      }
    }

    return result
  }

  #revokePartitions (newAssignment: TopicPartition[]): void {
    const toRevoke = this.#diffAssignments(this.#assignments, newAssignment)
    if (toRevoke.length === 0) {
      return
    }

    this.emitWithDebug('consumer', 'group:rebalance', { groupId: this.groupId })

    // The revoked partitions are identified by topic id. #updateAssignments keeps the named assignments
    // in the same order as the ones by id, so the names come from the same position.
    const revokedTopicIds = new Set(toRevoke.map(({ topicId }) => topicId))
    const revokedTopics = new Set<string>()
    for (let i = 0; i < this.#assignments.length; i++) {
      if (revokedTopicIds.has(this.#assignments[i].topicId)) {
        revokedTopics.add(this.assignments![i].topic)
      }
    }

    const affectedStreams = this.#streamsConsuming(revokedTopics)
    for (const stream of affectedStreams) {
      if (stream[kPendingCommitTargets]) {
        continue
      }
      stream.pause()
    }

    // Flush pending offsets even for streams that keep fetching during the rebalance.
    for (const stream of this.#streams) {
      stream[kAutocommit]()
    }

    this.#updateAssignments(newAssignment, (error, updated) => {
      for (const stream of affectedStreams) {
        if (!stream[kPendingCommitTargets]) {
          stream.resume()
        }
      }
      if (error || !updated) {
        return
      }
      this.#cancelHeartbeat()
      this.#consumerGroupHeartbeat(this[kOptions] as Required<GroupOptions>, () => {})
    })
  }

  // Only the streams consuming a revoked topic are paused, the others keep fetching during the rebalance
  #streamsConsuming (
    topics: Set<string>
  ): MessagesStream<Key, Value, HeaderKey, HeaderValue, MessagesStreamItem<Key, Value, HeaderKey, HeaderValue>>[] {
    return [...this.#streams].filter(stream => stream.topics.some(topic => topics.has(topic)))
  }

  #assignPartitions (newAssignment: TopicPartition[]): void {
    const toAssign = this.#diffAssignments(newAssignment, this.#assignments)
    if (toAssign.length === 0) {
      // An explicit empty initial assignment confirms an idle member, even though
      // there are no partitions to add. An omitted assignment must remain unknown.
      if (this.assignments === null && newAssignment.length === 0) {
        this.#setAssignments([])
        for (const stream of this.#streams) {
          stream[kRefreshOffsetsAndFetch]()
        }
      }
      return
    }
    this.#updateAssignments(newAssignment, (error, updated) => {
      if (error || !updated) {
        return
      }
      this.#cancelHeartbeat()
      this.#consumerGroupHeartbeat(this[kOptions] as Required<GroupOptions>, () => {})
      for (const stream of this.#streams) {
        // 3. Refresh partition offsets
        stream[kRefreshOffsetsAndFetch]()
      }
    })
  }

  #updateAssignments (newAssignments: TopicPartition[], callback: CallbackWithPromise<boolean>): void {
    // A recreated topic has a new UUID, even if the cached topic still has partitions.
    const topics = this.topics.current
    const current = this.currentMetadata
    const cached = current && this.#topicIdsById(current)
    const forceUpdate = newAssignments.some(({ topicId }) => !cached?.has(topicId))
    this[kMetadata]({ topics, forceUpdate }, (error, metadata) => {
      if (!this.#membershipActive || error) {
        callback(error, false)
        return
      }

      // Keep reporting the previous assignment until the metadata broker catches up
      // with the coordinator. Acknowledging an unknown UUID would prevent redelivery.
      const topicIds = this.#topicIdsById(metadata!)
      const assignments: GroupAssignment[] = []
      for (const { topicId, partitions } of newAssignments) {
        const topic = topicIds.get(topicId)
        if (!topic) {
          callback(null, false)
          return
        }
        assignments.push({ topic, partitions })
      }

      this.#assignments = newAssignments
      this.#setAssignments(assignments)
      callback(null, true)
    })
  }

  #joinGroupConsumerProtocol (options: Required<GroupOptions>, callback: CallbackWithPromise<void>): void {
    this.#membershipActive = true

    // A member which is already in the group changes its subscription with a regular heartbeat at its current epoch
    // (KIP-848). A heartbeat with epoch 0 joins the group again, and before Kafka 4.2 (KAFKA-19233) the coordinator
    // fences that once the member epoch has changed since the member joined.
    if (this.memberId && this.#memberEpoch > 0) {
      this.#updateSubscriptionConsumerProtocol(options, callback)
      return
    }

    this.#memberEpoch = 0
    this.#assignments = []
    this.#consumerGroupHeartbeat(options, err => {
      if (this.memberId) {
        this.emitWithDebug('consumer', 'group:join', { groupId: this.groupId, memberId: this.memberId })
      }
      callback(err)
    })
  }

  #updateSubscriptionConsumerProtocol (options: Required<GroupOptions>, callback: CallbackWithPromise<void>): void {
    // This heartbeat is sent now, so the scheduled one is not needed
    this.#cancelHeartbeat()
    this.#consumerGroupHeartbeat(options, error => {
      // A member which the coordinator fenced or no longer knows joins again from epoch 0
      if (
        error &&
        (findErrorBy(error, 'apiId', 'FENCED_MEMBER_EPOCH') || findErrorBy(error, 'apiId', 'UNKNOWN_MEMBER_ID'))
      ) {
        this.#cancelHeartbeat()
        this.#memberEpoch = 0
        this.#joinGroupConsumerProtocol(options, callback)
        return
      }

      if (this.memberId) {
        this.emitWithDebug('consumer', 'group:join', { groupId: this.groupId, memberId: this.memberId })
      }
      callback(error)
    })
  }

  #leaveGroupConsumerProtocol (force: boolean, callback: CallbackWithPromise<void>): void {
    // Remove streams that might have been exited in the meanwhile
    for (const stream of this.#streams) {
      if (stream.closed || stream.destroyed) {
        this.#streams.delete(stream)
      }
    }

    // Active streams must be closed before leaving the group, exactly like in the classic protocol.
    // Their fetch loop keeps running until they are closed and, since Consumer.close marks the client
    // as closed before leaving, any fetch scheduled in the meanwhile would fail with "Client is closed."
    // and destroy the stream with an error the user never asked for.
    if (this.#streams.size) {
      if (!force) {
        callback(new UserError('Cannot leave group while consuming messages.'))
        return
      }

      runConcurrentCallbacks(
        'Closing streams failed.',
        this.#streams,
        (stream, concurrentCallback) => {
          stream.close(concurrentCallback)
        },
        error => {
          /* c8 ignore next 4 - Hard to test */
          if (error) {
            callback(error)
            return
          }

          // All streams are closed, try the operation again without force
          this.#leaveGroupConsumerProtocol(false, callback)
        }
      )

      return
    }

    // A static member closing temporarily releases its instance ID but keeps its assignment.
    const leaveEpoch = this[kClosed] && this.groupInstanceId !== null ? -2 : -1
    const finish = () => {
      this.emitWithDebug('consumer', 'group:leave', { groupId: this.groupId, memberId: this.memberId })
      this.memberId = null
      this.#memberEpoch = leaveEpoch
      this.#assignments = []
      this.#setAssignments([])
      callback(null)
    }

    this.#cancelHeartbeat()
    const operation = (connection: Connection, groupCallback: CallbackWithPromise<ConsumerGroupHeartbeatResponse>) => {
      this[kGetApi]<ConsumerGroupHeartbeatRequest, ConsumerGroupHeartbeatResponse>('ConsumerGroupHeartbeat', (
        error,
        api
      ) => {
        if (error) {
          groupCallback(error)
          return
        }

        const memberId = this.#getConsumerGroupHeartbeatMemberId(api!.version)

        api!(
          connection,
          this.groupId,
          memberId,
          leaveEpoch,
          this.groupInstanceId,
          this.#clientRack || null,
          0, // rebalanceTimeout
          [], // subscribedTopicNames
          null, // subscribedTopicRegex
          this.#groupRemoteAssignor,
          [], // topicPartitions
          groupCallback
        )
      })
    }
    if (this[kClosed]) {
      this.#leaveGroupWhileClosing(operation, finish)
      return
    }

    this.#performDeduplicateGroupOperaton<ConsumerGroupHeartbeatResponse>(
      'leaveGroupConsumerProtocol',
      operation,
      finish
    )
  }

  #getConsumerGroupHeartbeatMemberId (apiVersion: number): string {
    if (this.memberId) {
      return this.memberId
    }

    if (apiVersion >= 1) {
      this.memberId = randomUUID()
      return this.memberId
    }

    return ''
  }

  #performConsume (
    options: ConsumeOptions<Key, Value, HeaderKey, HeaderValue>,
    trackTopics: boolean,
    callback: CallbackWithPromise<
      MessagesStream<Key, Value, HeaderKey, HeaderValue, MessagesStreamItem<Key, Value, HeaderKey, HeaderValue>>
    >
  ): void {
    // Subscribe all topics
    let joinNeeded = this.memberId === null

    if (trackTopics) {
      for (const topic of options.topics) {
        if (this.topics.track(topic)) {
          joinNeeded = true
        }
      }
    }

    // If we need to (re)join the group, do that first and then try again.
    // If the join fails, untrack the topics of this call: otherwise the next consume() would find them already
    // tracked and would create a stream without joining the group.
    if (joinNeeded) {
      if (this.#useConsumerGroupProtocol) {
        this.#joinGroupConsumerProtocol(options as Required<GroupOptions>, error => {
          if (error) {
            this.topics.untrackAll(...options.topics)
            callback(error)
            return
          }
          this.#performConsume(options, false, callback)
        })
        return
      }

      // Classic consumer protocol join
      this.joinGroup(options, error => {
        if (error) {
          this.topics.untrackAll(...options.topics)
          callback(error)
          return
        }

        this.#performConsume(options, false, callback)
      })

      return
    }

    // Create the stream and start consuming
    const stream = new MessagesStream<
      Key,
      Value,
      HeaderKey,
      HeaderValue,
      MessagesStreamItem<Key, Value, HeaderKey, HeaderValue>
    >(this, options)
    this.#streams.add(stream)

    this.#metricActiveStreams?.inc()
    stream.once('close', () => {
      this.#metricActiveStreams?.dec()
      this.topics.untrackAll(...options.topics)
      this.#streams.delete(stream)
      this.#checkDrain()
    })

    callback(null, stream)
  }

  #performFindGroupCoordinator (callback: CallbackWithPromise<number>): void {
    this[kPerformDeduplicated](
      'findGroupCoordinator',
      deduplicateCallback => {
        this[kPerformWithRetry]<FindCoordinatorResponse>(
          'findGroupCoordinator',
          retryCallback => {
            this[kGetBootstrapConnection]((error, connection) => {
              if (error) {
                retryCallback(error)
                return
              }

              this[kGetApi]<FindCoordinatorRequest, FindCoordinatorResponse>('FindCoordinator', (error, api) => {
                if (error) {
                  retryCallback(error)
                  return
                }

                api!(connection!, FindCoordinatorKeyTypes.GROUP, [this.groupId], (error, response) => {
                  if (response && api!.version < 4) {
                    response.coordinators[0].key = this.groupId
                  }

                  retryCallback(error, response)
                })
              })
            })
          },
          (error, response) => {
            if (error) {
              deduplicateCallback(error)
              return
            }

            const groupInfo = response!.coordinators.find(coordinator => coordinator.key === this.groupId)!
            this.#coordinatorId = groupInfo.nodeId
            deduplicateCallback(null, this.#coordinatorId)
          },
          0
        )
      },
      callback
    )
  }

  #performJoinGroup (options: Required<GroupOptions>, callback: CallbackWithPromise<string>): void {
    if (!this.#membershipActive) {
      callback(null)
      return
    }

    if (this.memberId && !this.#isCooperativeProtocol() && this.assignments) {
      // The coordinator waits rebalanceTimeout for the members from when the rebalance started, up to a heartbeat
      // before this member heard of it: stop waiting early enough for JoinGroup to arrive in time.
      const drainTimeout = Math.max(0, options.rebalanceTimeout - 2 * options.heartbeatInterval)
      const drain = this.#drainCommits(this.assignments, drainTimeout)
      if (drain) {
        drain.then(() => this.#performJoinGroupAttempt(options, callback, 0, []))
        return
      }
    }
    // An eager rejoin revokes every partition: send the commits waiting for commitLinger first, as they would have
    // been sent already without the linger
    const lingering = this.#streamsWithLingeringCommits()
    if (this.memberId && !this.#isCooperativeProtocol() && this.assignments && lingering.length > 0) {
      runConcurrentCallbacks(
        'Sending the commits waiting for commitLinger failed.',
        lingering,
        (stream, concurrentCallback) => stream[kFlushLingeringCommits](concurrentCallback),
        () => this.#performJoinGroupAttempt(options, callback, 0, [])
      )
      return
    }

    this.#performJoinGroupAttempt(options, callback, 0, [])
  }

  #streamsWithLingeringCommits (): MessagesStream<
    Key,
    Value,
    HeaderKey,
    HeaderValue,
    MessagesStreamItem<Key, Value, HeaderKey, HeaderValue>
  >[] {
    return [...this.#streams].filter(stream => stream[kHasLingeringCommits]())
  }

  #performJoinGroupAttempt (
    options: Required<GroupOptions>,
    callback: CallbackWithPromise<string>,
    attempt: number,
    attemptErrors: Error[],
    deadline: number = performance.now() + options.rebalanceTimeout
  ): void {
    if (!this.#membershipActive) {
      callback(null)
      return
    }

    this.#cancelHeartbeat()

    // After the eager drain, a late Fetch can still reach an error handler before SyncGroup.
    if (!this.#isCooperativeProtocol()) {
      this[kDeserializationAssignments] = null
    }

    this.#createJoinGroupProtocols(options, (error, protocols) => {
      if (error) {
        this.#retryJoinGroup(options, callback, attempt, attemptErrors, error, deadline)
        return
      }

      this.#performDeduplicateGroupOperaton<JoinGroupResponse>(
        'joinGroup',
        (connection, groupCallback) => {
          this[kGetApi]<JoinGroupRequest, JoinGroupResponse>('JoinGroup', (error, api) => {
            if (error) {
              groupCallback(error)
              return
            }

            api!(
              connection,
              this.groupId,
              options.sessionTimeout,
              options.rebalanceTimeout,
              this.memberId ?? '',
              this.groupInstanceId,
              'consumer',
              protocols!,
              '',
              groupCallback
            )
          })
        },
        (error, response) => {
          if (!this.#membershipActive) {
            callback(null)
            return
          }

          if (error) {
            this.#retryJoinGroup(options, callback, attempt, attemptErrors, error, deadline)
            return
          }

          // This is for Azure Event Hubs compatibility, which does not respond with an error on the first join
          this.memberId = response!.memberId!
          this.generationId = response!.generationId
          this.#isLeader = response!.leader === this.memberId
          this.#groupSubscriptionPartitions = new Map()
          this.#subscriptionChanged = false
          this.#protocol = response!.protocolName!

          this.#members = new Map()
          for (const member of response!.members) {
            this.#members.set(
              member.memberId,
              this.#decodeProtocolSubscriptionMetadata(member.memberId, member.metadata!)
            )
          }

          // Send a syncGroup request
          this.#syncGroup(options.partitionAssigner, options.partitionAssignerTopicsSelector, (error, response) => {
            if (!this.#membershipActive) {
              callback(null)
              return
            }

            if (error) {
              this.#retryJoinGroup(options, callback, attempt, attemptErrors, error, deadline, 'syncGroup')
              return
            }

            this.#completeClassicSyncGroup(options, response!, callback)
          })
        }
      )
    })
  }

  #retryJoinGroup (
    options: Required<GroupOptions>,
    callback: CallbackWithPromise<string>,
    attempt: number,
    attemptErrors: Error[],
    error: Error,
    deadline: number,
    operation: ConsumerGroupLostPayload['operation'] = 'joinGroup'
  ): void {
    const retries = this[kOptions].retries! as number
    const memberId = this.memberId
    const rejoinError = this.#getRejoinError(error)
    const loadingError =
      !findErrorBy(error, 'canRetry', false) &&
      findErrorBy<ProtocolError>(error, 'apiId', 'COORDINATOR_LOAD_IN_PROGRESS')

    // MEMBER_ID_REQUIRED is the normal first-join handshake. The broker assigns a member ID and
    // expects the JoinGroup request to be sent again; this progress must not consume a retry.
    if (rejoinError?.apiId === 'MEMBER_ID_REQUIRED' && this.memberId !== memberId) {
      this.#performJoinGroupAttempt(options, callback, attempt, attemptErrors, deadline)
      return
    }

    // Coordinator loading is bounded by the rebalance window, not the generic retry budget.
    // Retain only the latest loading error so a long recovery does not accumulate errors.
    if (!loadingError) {
      attemptErrors.push(error)
    }

    if (!rejoinError && !loadingError) {
      this.#reportGroupLost(error, operation)
      callback(error)
      return
    }

    const remaining = deadline - performance.now()
    if (loadingError ? remaining <= 0 : attempt >= retries) {
      if (loadingError) {
        attemptErrors.push(error)
      }

      const terminalError =
        attempt > 0 ? new MultipleErrors(`joinGroup failed ${attempt + 1} times.`, attemptErrors) : error
      this.#reportGroupLost(terminalError, operation)
      callback(terminalError)
      return
    }

    let delay = this[kOptions].retryDelay
    if (typeof delay === 'function') {
      delay = delay(this, 'joinGroup', attempt + 1, retries, error)
    }
    if (loadingError) {
      delay = Math.min(delay!, remaining)
    }

    function onClose () {
      clearTimeout(timeout)
      attemptErrors.push(new UserError('Client closed while retrying joinGroup.'))
      callback(new MultipleErrors(`joinGroup failed ${attempt + 1} times.`, attemptErrors))
    }

    const timeout = setTimeout(() => {
      this.removeListener('client:close', onClose)
      if (loadingError && performance.now() >= deadline) {
        this.#reportGroupLost(error, operation)
        callback(error)
        return
      }

      this.#performJoinGroupAttempt(options, callback, loadingError ? attempt : attempt + 1, attemptErrors, deadline)
    }, delay)

    this.once('client:close', onClose)
  }

  #reportGroupLost (error: Error, operation: ConsumerGroupLostPayload['operation']): void {
    if (this[kClosed] || !this.#membershipActive || !this.#membershipEstablished) {
      return
    }

    // A failed recovery ends this membership episode. Only a successful sync re-arms it.
    this.#membershipEstablished = false
    this[kDeserializationAssignments] = null
    this.#finishDrain?.()
    this[kRevokingPartitions] = undefined
    this.emitWithDebug('consumer', 'group:lost', {
      groupId: this.groupId,
      memberId: this.memberId,
      generationId: this.generationId,
      error,
      operation
    })

    this.#scheduleGroupRejoin()
  }

  // With groupLostRejoinDelay, a lost membership is not final: join again after the delay, and keep trying at that
  // interval until a join succeeds, the group is left or the consumer is closed.
  #scheduleGroupRejoin (): void {
    const delay = this[kOptions].groupLostRejoinDelay
    if (!delay) {
      return
    }

    clearTimeout(this.#groupRejoinTimer!)
    this.#groupRejoinTimer = setTimeout(() => {
      this.#groupRejoinTimer = null

      if (this[kClosed] || !this.#membershipActive || this.#membershipEstablished) {
        return
      }

      this.joinGroup({ ...this.#groupOptions }, error => {
        if (error) {
          this.#scheduleGroupRejoin()
        }
      })
    }, delay)
  }

  #completeClassicSyncGroup (
    options: Required<GroupOptions>,
    assignments: GroupAssignment[],
    callback: CallbackWithPromise<string>
  ): void {
    if (this.#isCooperativeProtocol()) {
      const previousAssignments = this.assignments ?? []
      const revoked = this.#diffGroupAssignments(previousAssignments, assignments)
      const addedOnRevokeRound = this.#diffGroupAssignments(assignments, previousAssignments)

      if (revoked.length > 0) {
        const drain = this.#drainCommits(revoked, options.rebalanceTimeout)
        if (drain) {
          this.#heartbeatInterval = setTimeout(() => this.#heartbeat(options, drain), options.heartbeatInterval)
          drain.then(() => {
            this.#cancelHeartbeat()
            if (!this.#membershipActive || this[kClosed]) {
              callback(null)
              return
            }
            if (this.assignments !== previousAssignments) {
              this.#performJoinGroup(options, callback)
              return
            }
            this.#completeClassicSyncGroup(options, assignments, callback)
          })
          return
        }

        const affectedStreams = this.#streamsConsuming(new Set(revoked.map(a => a.topic)))
        for (const stream of affectedStreams) {
          if (!stream[kPendingCommitTargets]) {
            stream.pause()
          }
        }

        // Snapshot the set: a failing autocommit destroys its stream, which removes it from
        // #streams while the concurrent callbacks are still iterating.
        runConcurrentCallbacks(
          'Autocommit before cooperative rebalance failed.',
          [...this.#streams],
          (stream, concurrentCallback) => {
            // A destroyed stream never settles an autocommit, so do not wait on one.
            if (stream.destroyed || stream.closed || stream[kPendingCommitTargets]) {
              concurrentCallback(null)
              return
            }

            stream[kAutocommit](concurrentCallback)
          },
          autocommitError => {
            // Mirror Kafka's reference client: capture autocommit errors but
            // continue the rebalance so the group does not get stuck mid-cycle.
            // Per-stream autocommit errors are already surfaced through the
            // `autocommit` event on each MessagesStream.
            if (autocommitError) {
              this.emitWithDebug('consumer', 'group:autocommit:error', {
                groupId: this.groupId,
                error: autocommitError
              })
            }

            this.#setAssignments(assignments)

            for (const stream of affectedStreams) {
              if (!stream[kPendingCommitTargets]) {
                stream.resume()
              }
            }

            if (addedOnRevokeRound.length > 0) {
              for (const stream of this.#streams) {
                stream[kRefreshOffsetsAndFetch]()
              }
            }

            this.emitWithDebug('consumer', 'group:rebalance', { groupId: this.groupId })
            this.#performJoinGroup(options, callback)
          }
        )
        return
      }
    }

    const added = this.#diffGroupAssignments(assignments, this.assignments ?? [])
    this.#setAssignments(assignments)

    this.#cancelHeartbeat()
    this.#heartbeatInterval = setTimeout(() => {
      this.#heartbeat(options)
    }, options.heartbeatInterval)

    this.#membershipEstablished = true
    this.emitWithDebug('consumer', 'group:join', {
      groupId: this.groupId,
      memberId: this.memberId,
      generationId: this.generationId,
      isLeader: this.#isLeader,
      assignments: this.assignments
    })

    if (this.#isCooperativeProtocol() && added.length > 0) {
      for (const stream of this.#streams) {
        stream[kRefreshOffsetsAndFetch]()
      }
    }

    callback(null, this.memberId!)
  }

  #performLeaveGroup (force: boolean, callback: CallbackWithPromise<void>): void {
    if (!this.memberId) {
      callback(null)
      return
    }

    // Remove streams that might have been exited in the meanwhile
    for (const stream of this.#streams) {
      if (stream.closed || stream.destroyed) {
        this.#streams.delete(stream)
      }
    }

    if (this.#streams.size) {
      if (!force) {
        callback(new UserError('Cannot leave group while consuming messages.'))
        return
      }

      runConcurrentCallbacks(
        'Closing streams failed.',
        this.#streams,
        (stream, concurrentCallback) => {
          stream.close(concurrentCallback)
        },
        error => {
          if (error) {
            callback(error)
            return
          }

          // All streams are closed, try the operation again without force
          this.#performLeaveGroup(false, callback)
        }
      )

      return
    }

    const finish = () => {
      this.emitWithDebug('consumer', 'group:leave', {
        groupId: this.groupId,
        memberId: this.memberId,
        generationId: this.generationId
      })
      this.memberId = null
      this.generationId = 0
      this.#setAssignments(null)
      callback(null)
    }

    this.#cancelHeartbeat()
    // Classic static members keep their assignment until the session expires.
    if (this[kClosed] && this.groupInstanceId !== null) {
      finish()
      return
    }

    const operation = (connection: Connection, groupCallback: CallbackWithPromise<LeaveGroupResponse>) => {
      this[kGetApi]<LeaveGroupRequest, LeaveGroupResponse>('LeaveGroup', (error, api) => {
        if (error) {
          groupCallback(error)
          return
        }

        api!(connection, this.groupId, [{ memberId: this.memberId! }], groupCallback)
      })
    }
    const onLeave = (error: Error | null): void => {
      if (error) {
        const unknownMemberError = findErrorBy<ProtocolError>(error, 'unknownMemberId', true)
        const unavailableBrokerWhileClosing = this[kClosed] && NetworkError.isRetryable(error)

        // This is to avoid throwing an error if a group join was cancelled.
        if (!unknownMemberError && !unavailableBrokerWhileClosing) {
          callback(error)
          return
        }
      }

      finish()
    }

    if (this[kClosed]) {
      this.#leaveGroupWhileClosing(operation, onLeave)
      return
    }

    this.#performDeduplicateGroupOperaton<LeaveGroupResponse>('leaveGroup', operation, onLeave)
  }

  #performSyncGroup (
    partitionsAssigner: GroupPartitionsAssigner | null,
    partitionAssignerTopicsSelector: GroupPartitionsAssignerTopicsSelector | null,
    assignments: SyncGroupRequestAssignment[] | null,
    callback: CallbackWithPromise<GroupAssignment[]>
  ): void {
    if (!this.#membershipActive) {
      callback(null, [])
      return
    }

    if (!Array.isArray(assignments)) {
      if (this.#isLeader) {
        const customTopics = !!(partitionsAssigner && partitionAssignerTopicsSelector)
        let subscribedTopics: string[]

        if (customTopics) {
          try {
            subscribedTopics = partitionAssignerTopicsSelector!(this.#members.get(this.memberId!)!, this.#members)
          } catch (error) {
            callback(
              this.#handleError(new UserError('partitionAssignerTopicsSelector failed.', { cause: error as Error }))
            )
            return
          }

          if (!Array.isArray(subscribedTopics) || subscribedTopics.some(topic => typeof topic !== 'string')) {
            callback(
              this.#handleError(new UserError('partitionAssignerTopicsSelector must return an array of topic names.'))
            )
            return
          }
        } else {
          // Get all the metadata for the topics the consumers are listening to, then compute the assignments.
          const topicsSubscriptions = new Map<string, ExtendedGroupProtocolSubscription[]>()

          for (const subscription of this.#members.values()) {
            for (const topic of subscription.topics!) {
              let topicSubscriptions = topicsSubscriptions.get(topic)

              if (!topicSubscriptions) {
                topicSubscriptions = []
                topicsSubscriptions.set(topic, topicSubscriptions)
              }

              topicSubscriptions.push(subscription)
            }
          }

          subscribedTopics = Array.from(topicsSubscriptions.keys())
        }

        this[kMetadata]({ topics: subscribedTopics }, (error, metadata) => {
          if (error) {
            callback(this.#handleError(error))
            return
          }

          const missingTopic = subscribedTopics.find(topic => !metadata!.topics.has(topic))

          if (missingTopic) {
            callback(
              this.#handleError(
                new NetworkError(
                  `Cannot compute group assignments: metadata for subscribed topic "${missingTopic}" is not available in the current cluster metadata.`,
                  { canRetry: true, hasStaleMetadata: true }
                )
              )
            )
            return
          }

          this.#performSyncGroup(
            partitionsAssigner,
            partitionAssignerTopicsSelector,
            this.#createAssignments(partitionsAssigner, metadata!),
            callback
          )
        })

        return
      } else {
        // Non leader simply do not send any assignments and wait
        assignments = []
      }
    }

    this.#performDeduplicateGroupOperaton<SyncGroupResponse>(
      'syncGroup',
      (connection, groupCallback) => {
        this[kGetApi]<SyncGroupRequest, SyncGroupResponse>('SyncGroup', (error, api) => {
          if (error) {
            groupCallback(error)
            return
          }

          api!(
            connection,
            this.groupId,
            this.generationId,
            this.memberId!,
            this.groupInstanceId,
            'consumer',
            this.#protocol!,
            assignments!,
            groupCallback
          )
        })
      },
      (error, response) => {
        if (!this.#membershipActive) {
          callback(null)
          return
        }

        if (error) {
          callback(error)
          return
        }

        const assigned = this.#decodeProtocolAssignment(response!.assignment)
        const topics: string[] = []
        const metadata = this.currentMetadata

        // Refresh cached deletions before the streams restore offsets for newly assigned partitions.
        for (const { topic, partitions } of assigned) {
          if (partitions.length > 0 && metadata?.topics.get(topic)?.partitionsCount === 0) {
            topics.push(topic)
          }
        }

        if (topics.length === 0) {
          callback(null, assigned)
          return
        }

        this[kMetadata]({ topics, forceUpdate: true }, error => {
          callback(error, assigned)
        })
      }
    )
  }

  #performDeduplicateGroupOperaton<ReturnType> (
    operationId: string,
    operation: (connection: Connection, callback: CallbackWithPromise<ReturnType>) => void,
    callback: CallbackWithPromise<ReturnType>
  ): void | Promise<ReturnType> {
    return this[kPerformDeduplicated](
      operationId,
      deduplicateCallback => {
        this.#performGroupOperation<ReturnType>(operationId, operation, deduplicateCallback)
      },
      callback
    )
  }

  // Kafka returns an empty partition list for a deleted topic. Keep the healthy topics and
  // let the normal metadata refresh and group assignment discover a recreation.
  override [kAcceptMetadataResponse] (response: MetadataResponse): boolean {
    const missing: string[] = []
    for (const { name, errorCode, partitions } of response.topics) {
      if (errorCode === protocolErrors.UNKNOWN_TOPIC_OR_PARTITION.code && name && !partitions.length) {
        // The classic leader also needs metadata for topics consumed only by other members.
        const subscribedByFollower =
          this.#membershipActive &&
          this.#isLeader &&
          this.#members.entries().some(([id, member]) => id !== this.memberId && member.topics?.includes(name))
        if (!subscribedByFollower && !this.#streams.values().some(stream => stream.topics.includes(name))) {
          return false
        }
        missing.push(name)
      } else if (errorCode || partitions.some(partition => partition.errorCode)) {
        return false
      }
    }

    for (const topic of missing) {
      for (const stream of this.#streamsConsuming(new Set([topic]))) {
        stream[kTopicDeleted](topic)
      }
    }

    return missing.length > 0
  }

  #performGroupOperation<ReturnType> (
    operationId: string,
    operation: (connection: Connection, callback: CallbackWithPromise<ReturnType>) => void,
    callback: CallbackWithPromise<ReturnType>,
    shouldSkipRetry?: (error: Error) => boolean
  ): void | Promise<ReturnType> {
    this[kPerformWithRetry]<ReturnType>(
      operationId,
      retryCallback => {
        this.#findGroupCoordinator((error, coordinatorId) => {
          if (error) {
            retryCallback(error)
            return
          }

          // The classic leader must watch every topic used to compute the group assignment,
          // including subscriptions of other members and topics with no local fetches.
          const watchSubscription = operationId === 'heartbeat' && this.#isLeader
          const subscription = this.#groupSubscriptionPartitions
          const topics = watchSubscription ? [...subscription.keys()] : this.topics.current
          this[kMetadata]({ topics }, (error, metadata) => {
            if (error) {
              // A deleted topic must not fail the heartbeats of the leader forever: stop watching it.
              // The coordinator rebalances the group when the members which consume it leave or rejoin.
              const deletedTopic = watchSubscription && findErrorBy(error, 'apiCode', 3) ? (error as UserError).topic : null
              if (deletedTopic && subscription === this.#groupSubscriptionPartitions) {
                this.#groupSubscriptionPartitions = new Map([...subscription].filter(([topic]) => topic !== deletedTopic))
              }

              retryCallback(this.#handleError(error))
              return
            }

            if (watchSubscription && subscription === this.#groupSubscriptionPartitions) {
              this.#subscriptionChanged = topics.some(
                topic => metadata!.topics.get(topic)?.partitionsCount !== subscription.get(topic)
              )
            }

            this[kGetConnection](metadata!.brokers.get(coordinatorId!)!, (error, connection) => {
              if (error) {
                retryCallback(this.#handleError(error))
                return
              }

              operation(connection!, (error, result) => {
                retryCallback(this.#handleError(error), result)
              })
            })
          })
        })
      },
      (error, result) => {
        callback(this.#handleError(error), result)
      },
      0,
      [],
      // Join retries own the loading deadline; generic request retries must not overrun it.
      error =>
        this[kClosed] ||
        shouldSkipRetry?.(error) ||
        ((operationId === 'joinGroup' || operationId === 'syncGroup') &&
          !!findErrorBy(error, 'apiId', 'COORDINATOR_LOAD_IN_PROGRESS'))
    )
  }

  #validateGroupOptions (options: any, validator?: ValidateFunction<unknown>): void {
    validator ??= groupOptionsValidator
    const valid = validator(options)

    if (!valid) {
      throw new UserError(this[kFormatValidationErrors](validator, '/options'))
    }
  }

  #createJoinGroupProtocols (options: Required<GroupOptions>, callback: Callback<JoinGroupRequestProtocol[]>): void {
    if (typeof options.protocolsMetadata !== 'function') {
      callback(
        null,
        options.protocols.map(protocol => ({
          name: protocol.name,
          metadata: this.#encodeProtocolSubscriptionMetadata(protocol, this.topics.current)
        }))
      )
      return
    }

    this[kMetadata]({ topics: this.topics.current, forceUpdate: true }, (error, metadata) => {
      if (error) {
        callback(this.#handleError(error))
        return
      }

      this.#resolveProtocolsMetadata(options.protocolsMetadata, options.protocols, this.topics.current, metadata!, (
        error,
        userData
      ) => {
        if (error) {
          callback(error)
          return
        } else if (!Buffer.isBuffer(userData)) {
          callback(new UserError('protocolsMetadata must resolve to a Buffer.'))
          return
        }

        callback(
          null,
          options.protocols.map(protocol => ({
            name: protocol.name,
            metadata: this.#encodeProtocolSubscriptionMetadata({ ...protocol, metadata: userData }, this.topics.current)
          }))
        )
      })
    })
  }

  #resolveProtocolsMetadata (
    protocolsMetadata: GroupProtocolsMetadataCallback,
    protocols: GroupProtocolSubscription[],
    topics: string[],
    metadata: ClusterMetadata,
    callback: Callback<Buffer>
  ): void {
    let settled = false

    function resolveCallback (error: Error | null, userData?: Buffer) {
      if (settled) {
        return
      }

      settled = true
      callback(error, userData)
    }

    let result: Buffer | Promise<Buffer> | undefined
    try {
      result = protocolsMetadata(protocols, topics, metadata, resolveCallback)

      if (typeof result !== 'undefined') {
        if (typeof (result as Promise<Buffer>).then === 'function') {
          ;(result as Promise<Buffer>).then(
            userData => process.nextTick(resolveCallback, null, userData),
            error => process.nextTick(resolveCallback, error)
          )
        } else {
          resolveCallback(null, result as Buffer)
        }
      }
    } catch (error) {
      resolveCallback(error as Error)
    }
  }

  /*
    The following two methods follow:
    https://github.com/apache/kafka/blob/trunk/clients/src/main/resources/common/message/ConsumerProtocolSubscription.json
  */
  #encodeProtocolSubscriptionMetadata (metadata: GroupProtocolSubscription, topics: string[]): Buffer {
    const cooperative = metadata.name === COOPERATIVE_STICKY_ASSIGNOR
    const ownedPartitions = cooperative ? this.#ownedPartitionsForSubscription(topics) : []
    let userData = typeof metadata.metadata === 'string' ? Buffer.from(metadata.metadata) : metadata.metadata

    if (cooperative && !userData && metadata.version < 2) {
      userData = Writer.create().appendInt32(
        this.memberId && ownedPartitions.length > 0 ? this.generationId : -1
      ).buffer
    }

    return encodeConsumerProtocolSubscription({
      version: metadata.version,
      topics,
      userData,
      ownedPartitions,
      generationId: cooperative && this.memberId && ownedPartitions.length > 0 ? this.generationId : -1,
      rackId: cooperative ? this.#clientRack || null : null
    })
  }

  #decodeProtocolSubscriptionMetadata (memberId: string, buffer: Buffer): ExtendedGroupProtocolSubscription {
    const subscription = decodeConsumerProtocolSubscription(buffer)
    const cooperative = this.#protocol === COOPERATIVE_STICKY_ASSIGNOR
    const generationId =
      cooperative && subscription.version < 2
        ? decodeCooperativeStickyGeneration(subscription.userData)
        : subscription.generationId

    return {
      memberId,
      version: subscription.version,
      topics: subscription.topics,
      metadata: subscription.userData,
      ownedPartitions: subscription.ownedPartitions,
      generationId,
      rackId: subscription.rackId
    }
  }

  /*
    The following two methods follow:
    https://github.com/apache/kafka/blob/trunk/clients/src/main/resources/common/message/ConsumerProtocolAssignment.json
  */
  #encodeProtocolAssignment (assignments: GroupAssignment[]): Buffer {
    return encodeConsumerProtocolAssignment({
      version: this.#isCooperativeProtocol() ? CONSUMER_PROTOCOL_HIGHEST_VERSION : 0,
      assignedPartitions: assignments,
      userData: this[kOptions].assignmentUserData ?? null
    })
  }

  #decodeProtocolAssignment (buffer: Buffer): GroupAssignment[] {
    return decodeConsumerProtocolAssignment(buffer).assignedPartitions
  }

  #createAssignments (
    partitionsAssigner: GroupPartitionsAssigner | null,
    metadata: ClusterMetadata
  ): SyncGroupRequestAssignment[] {
    // Keep an independent snapshot: metadata caches can be refreshed by streams between heartbeats.
    this.#groupSubscriptionPartitions = new Map(
      [...metadata.topics].map(([topic, metadata]) => [topic, metadata.partitionsCount])
    )

    const partitionTracker: Map<string, { next: number; max: number }> = new Map()

    // First of all, layout topics-partitions in a list
    for (const [topic, partitions] of metadata.topics) {
      partitionTracker.set(topic, { next: 0, max: partitions.partitionsCount })
    }

    // We are the only member of the group, assign all partitions to us
    const membersSize = this.#members.size
    if (membersSize === 1 && !partitionsAssigner) {
      const assignments: GroupAssignment[] = []

      // Another stream may have subscribed since JoinGroup. Assign only this generation's topics.
      for (const [topic, { partitionsCount }] of metadata.topics) {
        const partitions: number[] = []
        for (let i = 0; i < partitionsCount; i++) {
          partitions.push(i)
        }

        assignments.push({ topic, partitions })
      }

      return [{ memberId: this.memberId!, assignment: this.#encodeProtocolAssignment(assignments) }]
    }

    const encodedAssignments: SyncGroupRequestAssignment[] = []

    partitionsAssigner ??= this.#defaultPartitionsAssigner()
    for (const member of partitionsAssigner(this.memberId!, this.#members, new Set(this.topics.current), metadata)) {
      encodedAssignments.push({
        memberId: member.memberId,
        assignment: this.#encodeProtocolAssignment(Array.from(member.assignments.values()))
      })
    }

    return encodedAssignments
  }

  #defaultPartitionsAssigner (): GroupPartitionsAssigner {
    const configuredAssigner = (this[kOptions] as GroupOptions).partitionAssigner
    if (configuredAssigner) {
      return configuredAssigner
    }

    if (this.#isCooperativeProtocol()) {
      return cooperativeStickyAssigner
    }

    return roundRobinAssigner
  }

  #isCooperativeProtocol (): boolean {
    return this.#protocol === COOPERATIVE_STICKY_ASSIGNOR
  }

  #ownedPartitionsForSubscription (topics: string[]): GroupAssignment[] {
    if (!this.assignments) {
      return []
    }

    const currentTopics = new Set(topics)
    return this.assignments
      .filter(assignment => currentTopics.has(assignment.topic))
      .map(assignment => ({ topic: assignment.topic, partitions: [...assignment.partitions] }))
  }

  #filterUncommittedMessages (response: FetchResponse) {
    for (const topic of response.responses) {
      for (const partition of topic.partitions) {
        if (!partition.records) {
          continue
        }

        const abortedTransactions = partition.abortedTransactions ?? []
        if (abortedTransactions.length) {
          // The broker repeats overlapping aborted transactions on every fetch, so
          // this state is local to the partition response, not the consumer position.
          const pending = [...abortedTransactions].sort((a, b) =>
            a.firstOffset < b.firstOffset ? -1 : a.firstOffset > b.firstOffset ? 1 : 0)
          const abortedProducers = new Set<bigint>()
          let next = 0

          for (const batch of partition.records) {
            const lastOffset = batch.firstOffset + BigInt(batch.lastOffsetDelta)
            while (next < pending.length && pending[next].firstOffset <= lastOffset) {
              abortedProducers.add(pending[next++].producerId)
            }

            if (batch.attributes & IS_CONTROL) {
              if (batch.records[0]?.key?.readInt16BE(2) === 0) {
                abortedProducers.delete(batch.producerId)
              }
            } else if (batch.attributes & IS_TRANSACTIONAL && abortedProducers.has(batch.producerId)) {
              // Preserve batch offsets even when the entire response is aborted. Both
              // MessagesStream and low-level fetch callers need them to advance.
              batch.records = []
            }
          }
        }

        // Important: The control records are not filtered here but in the MessagesStream to allow proper offset tracking
        // otherwise the message stream would never advance consuming.
      }
    }
  }

  #getRejoinError (error: Error, sent?: MembershipSnapshot): ProtocolError | null {
    const protocolError = findErrorBy<ProtocolError>(error, 'needsRejoin', true)

    if (!protocolError) {
      return null
    }

    // A late response belongs to the previous membership, including its cooperative assignments.
    if (sent && (this.memberId !== sent.memberId || this.generationId !== sent.generationId)) {
      this.emitWithDebug('consumer', 'group:rebalance', { groupId: this.groupId })
      return protocolError
    }

    if (protocolError.rebalanceInProgress) {
      this.emitWithDebug('consumer', 'group:rebalance', { groupId: this.groupId })
    }

    if (
      protocolError.unknownMemberId ||
      protocolError.fencedInstanceId ||
      protocolError.apiId === 'ILLEGAL_GENERATION'
    ) {
      this[kDeserializationAssignments] = null
    }

    // A cooperative member which lost its membership or generation no longer owns anything:
    // clear the assignments so the next JoinGroup advertises an empty ownedPartitions set
    // instead of re-claiming partitions the group has already reassigned elsewhere.
    if (
      (this.#isCooperativeProtocol() || this.#hasCommitTargets()) &&
      ['UNKNOWN_MEMBER_ID', 'ILLEGAL_GENERATION'].includes(protocolError.apiId)
    ) {
      this.#setAssignments([])
    }

    if (protocolError.unknownMemberId || protocolError.fencedInstanceId) {
      // KIP-848 uses a client-generated member ID managed by ConsumerGroupHeartbeat.
      if (!this.#useConsumerGroupProtocol) {
        this.memberId = null
      }
    } else if (protocolError.memberId! && !this.memberId) {
      this.memberId = protocolError.memberId!
    }

    // This is only used in testing
    if (protocolError.cancelMembership) {
      this.#membershipActive = false
    }

    return protocolError
  }

  #updatePreferredReadReplicas (
    metadata: ClusterMetadata,
    topicIds: Map<string, string>,
    response: FetchResponse
  ): void {
    for (const topicResponse of response.responses) {
      const topic = topicIds.get(topicResponse.topicId)

      if (!topic) {
        continue
      }

      for (const { partitionIndex: partition, preferredReadReplica } of topicResponse.partitions) {
        if (preferredReadReplica < 0) {
          continue
        }

        const partitionMetadata = metadata.topics.get(topic)!.partitions[partition]
        const key = partitionKey(topic, partition)

        if (
          metadata.brokers.has(preferredReadReplica) &&
          partitionMetadata.replicas.includes(preferredReadReplica) &&
          !partitionMetadata.offlineReplicas.includes(preferredReadReplica)
        ) {
          const cachedPreferredReadReplica = this.#preferredReadReplicas.get(key)

          if (cachedPreferredReadReplica?.node !== preferredReadReplica) {
            this.#preferredReadReplicas.set(key, {
              node: preferredReadReplica,
              expiresAt: Date.now() + this[kOptions].metadataMaxAge!
            })
          }
        } else {
          this.#preferredReadReplicas.delete(key)
          this.clearMetadata()
        }
      }
    }
  }

  #clearPreferredReadReplicas (topics: FetchRequestTopic[], topicIds: Map<string, string>): boolean {
    let cleared = false

    for (const topicRequest of topics) {
      const topic = topicIds.get(topicRequest.topicId)

      if (!topic) {
        continue
      }

      for (const { partition } of topicRequest.partitions) {
        cleared = this.#preferredReadReplicas.delete(partitionKey(topic, partition)) || cleared
      }
    }

    return cleared
  }

  // Drops cached preferred replicas for partitions that are no longer assigned.
  // Called whenever `this.assignments` changes so the cache does not retain
  // entries for partitions the consumer has lost during a rebalance.
  // Every change of the assignments must go through here: streams need to know about revoked
  // partitions as soon as they are revoked, even when no new partition is assigned and
  // therefore their offsets are not refreshed.
  #setAssignments (assignments: GroupAssignment[] | null): void {
    this.#finishDrain?.()
    this[kRevokingPartitions] = undefined

    // Closed streams no longer receive revocations, but their saved commits can still be called.
    const tokens = this[kDeserializationAssignments]
    if (tokens === null && assignments?.length) {
      this[kDeserializationAssignments] = undefined
    } else if (tokens?.size) {
      for (const { topic, partitions } of this.#diffGroupAssignments(this.assignments ?? [], assignments ?? [])) {
        for (const partition of partitions) {
          tokens.delete(partitionKey(topic, partition))
        }
      }
    }

    this.assignments = assignments
    this.#syncPreferredReadReplicas()

    for (const stream of this.#streams) {
      stream[kForgetRevokedPartitions]()
    }
  }

  #syncPreferredReadReplicas (): void {
    if (this.#preferredReadReplicas.size === 0) {
      return
    }

    if (!this.assignments?.length) {
      this.#preferredReadReplicas.clear()
      return
    }

    const assignedKeys = new Set<string>()
    for (const { topic, partitions } of this.assignments) {
      for (const partition of partitions) {
        assignedKeys.add(partitionKey(topic, partition))
      }
    }

    for (const key of this.#preferredReadReplicas.keys()) {
      if (!assignedKeys.has(key)) {
        this.#preferredReadReplicas.delete(key)
      }
    }
  }

  #handleError (error: Error | null): Error | null {
    if (findErrorBy(error, 'hasStaleMetadata', true)) {
      this.clearMetadata()
    } else if (
      findErrorBy(error, 'code', 'PLT_KFK_NETWORK') ||
      findErrorBy(error, 'apiId', 'COORDINATOR_LOAD_IN_PROGRESS') ||
      findErrorBy(error, 'apiId', 'COORDINATOR_NOT_AVAILABLE') ||
      findErrorBy(error, 'apiId', 'NOT_COORDINATOR')
    ) {
      this.#coordinatorId = null
    }

    return error
  }

  #leaveGroupWhileClosing<Response> (
    operation: (connection: Connection, callback: CallbackWithPromise<Response>) => void,
    callback: CallbackWithPromise<void>
  ): void {
    const timeout = this[kOptions].leaveGroupTimeout
    const connection = this.#getGroupCoordinatorConnection()
    if (timeout === 0 || !connection) {
      callback(null)
      return
    }

    // Bound only the leave step, after active streams have been closed. Late responses
    // must not repeat membership cleanup or close the connection pool a second time.
    let completed = false
    let timer: NodeJS.Timeout | undefined
    const finish = (error?: Error | null): void => {
      if (completed) {
        return
      }

      completed = true
      clearTimeout(timer)
      callback(error ?? null)
    }

    if (timeout !== undefined) {
      timer = setTimeout(() => finish(null), timeout)
    }

    operation(connection, finish)
  }

  #getGroupCoordinatorConnection (): Connection | null {
    if (this.#coordinatorId === null) {
      return null
    }

    const broker = this.currentMetadata?.brokers.get(this.#coordinatorId)
    const connection = broker ? this[kConnections].getEstablishedConnection(broker) : undefined
    return connection?.isConnected() === true ? connection : null
  }
}
