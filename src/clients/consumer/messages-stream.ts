import { Readable } from 'node:stream'
import {
  createPromisifiedCallback,
  kCallbackPromise,
  noopCallback,
  type CallbackWithPromise
} from '../../apis/callbacks.ts'
import type { FetchRequestTopic, FetchResponse } from '../../apis/consumer/fetch-v17.ts'
import type { Callback } from '../../apis/definitions.ts'
import { ListOffsetTimestamps } from '../../apis/enumerations.ts'
import {
  consumerReceivesChannel,
  createDiagnosticContext,
  notifyCreation,
  type DiagnosticContext
} from '../../diagnostic.ts'
import { findErrorBy, ProtocolError, protocolErrors, ResponseError, UserError } from '../../errors.ts'
import type { ConnectionPool, ConnectionPoolEventPayload } from '../../network/connection-pool.ts'
import {
  decodeRawRecordsBatch,
  IS_CONTROL,
  IS_LOG_APPEND_TIME,
  TimestampTypes,
  type KafkaRecord,
  type Message,
  type MessageJSON,
  type MessageMetadata,
  type MessageToConsume
} from '../../protocol/records.ts'
import { runAsyncSeries } from '../../registries/abstract.ts'
import {
  kAutocommit,
  kDeserializationError,
  kFlushLingeringCommits,
  kForgetRevokedPartitions,
  kTopicDeleted,
  kHasLingeringCommits,
  kGetFetchNode,
  kInstance,
  kLazyRecords,
  kPendingCommitTargets,
  kRefreshOffsetsAndFetch,
  kResumeFetch,
  kRevokingPartitions,
  kUpdateCommittedOffset
} from '../../symbols.ts'
import { kConnections, kCreateConnectionPool, kInspect, kPrometheus } from '../base/base.ts'
import type { ClusterMetadata } from '../base/types.ts'
import { ensureMetric, type Counter } from '../metrics.ts'
import {
  jsonDeserializer,
  stringDeserializer,
  type BeforeDeserializationHook,
  type BeforeHookPayloadType,
  type Deserializer,
  type DeserializerWithHeaders
} from '../serde.ts'
import type { Consumer } from './consumer.ts'
import {
  type MessagesProcessHandler,
  type MessagesProcessOptions,
  MessagesProcessor,
  validateMessagesProcessOptions
} from './messages-processor.ts'
import { defaultBatchSize, defaultConsumerOptions } from './options.ts'
import {
  DeserializationErrorActions,
  MessagesStreamFallbackModes,
  MessagesStreamModes,
  type CommitOptionsPartition,
  type ConsumeOptions,
  type CorruptedMessageHandler,
  type DeserializationErrorContext,
  type DeserializationErrorHandler,
  type GroupAssignment,
  type MessageDeserializationError,
  type MessagesBatch,
  type MessagesBatchJSON,
  type MessagesStreamFallbackModeValue,
  type OffsetRecoveredEvent,
  type Offsets,
  type PartitionFetchError,
  type TopicPartitionsSelection
} from './types.ts'
import { partitionKey, recoverableFetchResponse, StreamCommit } from './utils.ts'

// Don't move this function as being in the same file will enable V8 to remove.
// For futher info, ask Matteo.
/* c8 ignore next 3 - Fallback deserializer, nothing to really test */
export function noopDeserializer (data?: Buffer): Buffer | undefined {
  return data
}

// The deserializers of this package which do not read the headers of the message they are given
const dataOnlyDeserializers = new Set<unknown>([noopDeserializer, stringDeserializer, jsonDeserializer])

/*
  Replaces each record once it is delivered, so that a handled message does not stay in memory until the rest of its
  batch is delivered. Its offset is before any other one, so a resumed delivery skips it.
*/
const deliveredRecord: KafkaRecord = {
  length: 0,
  attributes: 0,
  timestampDelta: 0n,
  offsetDelta: -1,
  key: null,
  value: null,
  headers: []
}

export function defaultCorruptedMessageHandler (): boolean {
  return true
}

// A message whose before-deserialization hook failed, tracked until #pushRecords can report it
type MessageToConsumeWithDeserializationError = MessageToConsume & {
  [kDeserializationError]?: MessageDeserializationError
}

type RecoveredOffset = [topic: string, partition: number, offset: bigint]

// The arguments of a #pushRecords call whose delivery was suspended by backpressure
type FetchResidual = [
  metadata: ClusterMetadata,
  topicIds: Map<string, string>,
  response: FetchResponse,
  requestedOffsets: Map<string, bigint>,
  offsetsEpoch: number
]

// The paused partitions of a topic. When the whole topic is paused, partitions holds the ones resumed since.
interface PausedTopic {
  all: boolean
  partitions: Set<number>
}

// Where the delivery of a response is, so that a suspended delivery resumes there without walking the partitions before
interface DeliveryCursor {
  topic: number
  partition: number
  // The partitions take turns in rounds, see #pushRecords
  quantum: bigint
  round: bigint
  nextRound: bigint
  // The batch each partition resumes from, in a later round or after a suspension. The offset still picks the record.
  batches: Map<string, number> | undefined
}

/*
  The messages which are pushed to the stream.

  Most records have no headers, and a Map is by far the most expensive thing a message allocates. So the
  Map of a message without headers is only created if somebody asks for it.
*/
// Commits the offset of a message. It is shared by all the messages of a stream.
type MessageCommitter = (
  topic: string,
  partition: number,
  offset: bigint,
  leaderEpoch: number,
  callback?: CallbackWithPromise<void>,
  revoked?: boolean
) => void | Promise<void>

// Shared by all messages of a partition until it is revoked, including those still in the Readable.
interface PartitionAssignment {
  commit: MessageCommitter
  revoked: boolean
  resumeOffset?: bigint
}

class ConsumedMessage<Key, Value, HeaderKey, HeaderValue> implements Message<Key, Value, HeaderKey, HeaderValue> {
  #headers: Map<HeaderKey, HeaderValue> | undefined
  #assignment: PartitionAssignment | undefined
  // What commit() uses, so that changing the public properties of a message does not change what it commits
  #committerTopic: string
  #committerPartition: number
  #committerOffset: bigint
  #committerLeaderEpoch: number
  key: Key
  value: Value
  headerEntries: Array<[HeaderKey, HeaderValue]>
  topic: string
  partition: number
  timestamp: bigint
  timestampType?: Message['timestampType']
  offset: bigint
  leaderEpoch: number
  metadata: MessageMetadata

  constructor (
    key: Key,
    value: Value,
    headers: Map<HeaderKey, HeaderValue> | undefined,
    headerEntries: Array<[HeaderKey, HeaderValue]>,
    topic: string,
    partition: number,
    timestamp: bigint,
    timestampType: Message['timestampType'],
    offset: bigint,
    leaderEpoch: number,
    assignment: PartitionAssignment | undefined,
    committerLeaderEpoch: number,
    metadata: MessageMetadata
  ) {
    this.#headers = headers
    this.#assignment = assignment
    this.#committerTopic = topic
    this.#committerPartition = partition
    this.#committerOffset = offset
    this.#committerLeaderEpoch = committerLeaderEpoch
    this.key = key
    this.value = value
    this.headerEntries = headerEntries
    this.topic = topic
    this.partition = partition
    this.timestamp = timestamp
    this.timestampType = timestampType
    this.offset = offset
    this.leaderEpoch = leaderEpoch
    this.metadata = metadata
  }

  static isRevoked (message: unknown): boolean {
    return message instanceof ConsumedMessage && !!message.#assignment?.revoked
  }

  /*
    This is a method rather than a function created for each message: with manual commits that
    function would have to be bound to the offset of its message, whether or not it is ever called.
  */
  commit (callback?: (error?: Error) => void): void | Promise<void> {
    const assignment = this.#assignment

    // Offsets are committed by the stream
    if (!assignment) {
      return noopCallback(null)
    }

    return assignment.commit(
      this.#committerTopic,
      this.#committerPartition,
      this.#committerOffset + 1n,
      this.#committerLeaderEpoch,
      callback as CallbackWithPromise<void> | undefined,
      assignment.revoked
    )
  }

  // The Map is built when it is first read, since headerEntries already holds the headers
  get headers (): Map<HeaderKey, HeaderValue> {
    let headers = this.#headers

    if (!headers) {
      const entries = this.headerEntries
      headers = new Map()

      for (let i = 0; i < entries.length; i++) {
        headers.set(entries[i][0], entries[i][1])
      }

      this.#headers = headers
    }

    return headers
  }

  set headers (headers: Map<HeaderKey, HeaderValue>) {
    this.#headers = headers
  }

  toJSON (): MessageJSON<Key, Value, HeaderKey, HeaderValue> {
    const { highWatermark, lastStableOffset, logStartOffset } = this.metadata.partition
    return {
      key: this.key,
      value: this.value,
      headers: this.headerEntries.map(([key, value]): [HeaderKey, HeaderValue] => [key, value]),
      topic: this.topic,
      partition: this.partition,
      timestamp: this.timestamp.toString(),
      timestampType: this.timestampType,
      offset: this.offset.toString(),
      leaderEpoch: this.leaderEpoch,
      metadata: {
        ...this.metadata,
        partition: {
          highWatermark: highWatermark.toString(),
          lastStableOffset: lastStableOffset.toString(),
          logStartOffset: logStartOffset.toString()
        }
      }
    }
  }
}

function messagesBatchToJSON<Key, Value, HeaderKey, HeaderValue> (
  this: MessagesBatch<Key, Value, HeaderKey, HeaderValue>
): MessagesBatchJSON<Key, Value, HeaderKey, HeaderValue> {
  return {
    topic: this.topic,
    partition: this.partition,
    messages: this.messages.map(message => message.toJSON()),
    firstOffset: this.firstOffset.toString(),
    lastOffset: this.lastOffset.toString(),
    leaderEpoch: this.leaderEpoch
  }
}

let currentInstance = 0

export class MessagesStream<
  Key,
  Value,
  HeaderKey,
  HeaderValue,
  Item = Message<Key, Value, HeaderKey, HeaderValue>
> extends Readable {
  [kPendingCommitTargets]?: Map<string, bigint>
  #consumer: Consumer<Key, Value, HeaderKey, HeaderValue>
  #mode: string
  #fallbackMode: MessagesStreamFallbackModeValue
  #fallbackDuration: number
  #paused: boolean
  #refreshOffsetsInflight: boolean
  #refreshOffsetsPending: boolean
  #offsetsEpoch: number
  #fetches: number
  #maxFetches: number
  #batchSize: number
  #options: ConsumeOptions<Key, Value, HeaderKey, HeaderValue>
  #topics: string[]
  #deletedTopics: Set<string>
  #offsetsToFetch: Map<string, bigint>
  #assignedPartitions: Map<string, PartitionAssignment>
  #offsetsToCommit: Map<string, CommitOptionsPartition>
  #offsetsCommitted: Map<string, bigint>
  #commitWaiters: Map<string, Array<{ offset: bigint; callback: Callback<void> }>>
  #partitionsEpochs: Map<string, number>
  #inflightNodes: Map<number, { startedAt: number }>
  #residuals: FetchResidual[]
  #cursors: WeakMap<FetchResponse, DeliveryCursor>
  #partitionBackoffs: Map<string, NodeJS.Timeout>
  #pausedPartitions: Map<string, PausedTopic>
  #pendingDeserializations: number
  // Whether batches are decoded when they are delivered, rather than all at once when a response is parsed
  #lazyRecords: boolean
  #backoffFetchPending: boolean
  #fetchErrorTimer: NodeJS.Timeout | undefined
  #keyDeserializer: DeserializerWithHeaders<Key, HeaderKey, HeaderValue>
  #valueDeserializer: DeserializerWithHeaders<Value, HeaderKey, HeaderValue>
  #headerKeyDeserializer: Deserializer<HeaderKey>
  #headerValueDeserializer: Deserializer<HeaderValue>
  #deserializersUseHeaders: boolean
  #autocommitEnabled: boolean
  #processing: boolean = false
  #processor: MessagesProcessor<Key, Value, HeaderKey, HeaderValue> | undefined
  #keepPositionsOnRebalance: boolean
  #commitLinger: number
  #commitLingerTimeout: NodeJS.Timeout | null
  #flushingLingeringCommits: boolean
  #autocommitInterval: NodeJS.Timeout | null
  #autocommitInflight: StreamCommit | undefined
  #closed: boolean
  #closeCallbacks: Callback<void>[]
  #metricsConsumedMessages: Counter | undefined
  #corruptedMessageHandler: CorruptedMessageHandler
  #deserializationErrorHandler: DeserializationErrorHandler | undefined
  #context: unknown
  #onConsumerGroupJoin: () => void
  #onBrokerDisconnect: (payload: ConnectionPoolEventPayload & { reason?: 'idle' }) => void
  #messageCommitter: MessageCommitter
  #pushRecordsOperation: (
    metadata: ClusterMetadata,
    topicIds: Map<string, string>,
    response: FetchResponse,
    requestedOffsets: Map<string, bigint>,
    offsetsEpoch: number
  ) => void;

  [kInstance]: number;

  /*
    The following requests are blocking in Kafka:

    FetchRequest (soprattutto con maxWaitMs)
    JoinGroupRequest
    SyncGroupRequest
    OffsetCommitRequest
    ProduceRequest
    ListOffsetsRequest
    ListGroupsRequest
    DescribeGroupsRequest

    In order to avoid consumer group problems, we separate FetchRequest only on a separate connection.
    Also, to avoid head-of-line blocking between streams, we use a pool of connections for each stream.
  */
  [kConnections]: ConnectionPool

  constructor (
    consumer: Consumer<Key, Value, HeaderKey, HeaderValue>,
    options: ConsumeOptions<Key, Value, HeaderKey, HeaderValue>
  ) {
    const {
      autocommit,
      waitForPendingCommitsOnRebalance,
      keepPositionsOnRebalance,
      commitLinger,
      mode,
      fallbackMode,
      fallbackDuration,
      maxFetches,
      batch,
      offsets,
      context,
      deserializers,
      onCorruptedMessage,
      onDeserializationError,
      registry,
      beforeDeserialization,
      // The options below are only destructured to avoid being part of structuredClone below
      partitionAssigner: _partitionAssigner,
      partitionAssignerTopicsSelector: _partitionAssignerTopicsSelector,
      protocolsMetadata: _protocolsMetadata,
      ...otherOptions
    } = options

    if (onCorruptedMessage && onDeserializationError) {
      throw new UserError('Cannot specify both onCorruptedMessage and onDeserializationError.')
    }

    if (offsets && mode !== MessagesStreamModes.MANUAL) {
      throw new UserError('Cannot specify offsets when the stream mode is not MANUAL.')
    }

    if (!offsets && mode === MessagesStreamModes.MANUAL) {
      throw new UserError('Must specify offsets when the stream mode is MANUAL.')
    }

    if (fallbackDuration === undefined && fallbackMode === MessagesStreamFallbackModes.DURATION) {
      throw new UserError('Must specify fallbackDuration when the fallback mode is DURATION.')
    }

    if (fallbackDuration !== undefined && fallbackMode !== MessagesStreamFallbackModes.DURATION) {
      throw new UserError('Cannot specify fallbackDuration when the fallback mode is not DURATION.')
    }

    const batchSize = batch === true ? defaultBatchSize : batch || 0
    /* c8 ignore next - Unless is initialized directly, highWaterMark is always defined */
    const messagesHighWaterMark = options.highWaterMark ?? defaultConsumerOptions.highWaterMark
    // maxFetches also sets the buffer threshold, measured in batches in batch mode.
    const highWaterMark =
      maxFetches ?? (batchSize ? Math.ceil(messagesHighWaterMark / batchSize) : messagesHighWaterMark)

    super({ objectMode: true, highWaterMark })
    this[kInstance] = currentInstance++
    this[kConnections] = consumer[kCreateConnectionPool](context)
    this.#consumer = consumer
    this.#mode = mode ?? MessagesStreamModes.LATEST
    this.#fallbackMode = fallbackMode ?? MessagesStreamFallbackModes.LATEST
    this.#fallbackDuration = fallbackDuration ?? 0
    this.#offsetsToCommit = new Map()
    this.#offsetsCommitted = new Map()
    if (autocommit === false && waitForPendingCommitsOnRebalance) {
      this[kPendingCommitTargets] = new Map()
    }
    this.#commitWaiters = new Map()
    this.#partitionsEpochs = new Map()
    this.#paused = false
    this.#refreshOffsetsInflight = false
    this.#refreshOffsetsPending = false
    this.#offsetsEpoch = 0
    this.#fetches = 0
    this.#maxFetches = maxFetches ?? 0
    this.#batchSize = batchSize
    this.#topics = structuredClone(options.topics)
    this.#deletedTopics = new Set()
    this.#inflightNodes = new Map()
    this.#residuals = []
    this.#cursors = new WeakMap()
    this.#partitionBackoffs = new Map()
    this.#pausedPartitions = new Map()
    this.#pendingDeserializations = 0
    // The before-deserialization hooks run on all the records of a response before any is delivered
    this.#lazyRecords = !registry && !beforeDeserialization
    this.#backoffFetchPending = false
    this.#fetchErrorTimer = undefined
    this.#keyDeserializer =
      deserializers?.key ?? (noopDeserializer as DeserializerWithHeaders<Key, HeaderKey, HeaderValue>)
    this.#valueDeserializer =
      deserializers?.value ?? (noopDeserializer as DeserializerWithHeaders<Value, HeaderKey, HeaderValue>)
    this.#headerKeyDeserializer = deserializers?.headerKey ?? (noopDeserializer as Deserializer<HeaderKey>)
    this.#headerValueDeserializer = deserializers?.headerValue ?? (noopDeserializer as Deserializer<HeaderValue>)
    this.#deserializersUseHeaders =
      !dataOnlyDeserializers.has(this.#keyDeserializer) || !dataOnlyDeserializers.has(this.#valueDeserializer)
    this.#autocommitEnabled = !!options.autocommit
    this.#keepPositionsOnRebalance = !!keepPositionsOnRebalance
    this.#commitLinger = commitLinger ?? 0
    this.#commitLingerTimeout = null
    this.#flushingLingeringCommits = false
    this.#messageCommitter = this.#commit.bind(this)
    this.#closed = false
    this.#closeCallbacks = []
    this.#corruptedMessageHandler = onCorruptedMessage ?? defaultCorruptedMessageHandler
    this.#deserializationErrorHandler = onDeserializationError
    this.#context = context

    this.#onConsumerGroupJoin = () => {
      this.#offsetsCommitted.clear()
      this.#partitionsEpochs.clear()
      this.#scheduleRefreshOffsetsAndFetch()

      // Drop any queued commit (and its waiters) for partitions that are no longer assigned
      // after this rebalance. consumer.assignments is updated before consumer:group:join fires,
      // so #assignmentsForTopic reflects the new state here. Committing a revoked partition
      // with the new generationId is accepted by Kafka and moves its committed offset forward,
      // causing the new owner to start past messages still sitting in our Readable buffer.
      for (const [key, { topic, partition, offset }] of this.#offsetsToCommit) {
        if (!this.#assignmentsForTopic(topic)?.partitions.includes(partition)) {
          this.#offsetsToCommit.delete(key)
          this.#commitSkipped(topic, partition, offset)
          const waiters = this.#commitWaiters.get(key)
          if (waiters) {
            for (const { callback } of waiters) {
              callback(null)
            }
            this.#commitWaiters.delete(key)
          }
        }
      }

      // [kAutocommit] skips flushing while mid-rejoin to avoid triggering a rejoin storm (see
      // below), leaving any queued offset waiting for the next tick of the autocommit timer.
      // With autocommit disabled there is no such timer, so a manual commit requested during a
      // rebalance would otherwise never resolve. Flush now that the rejoin has completed.
      if (this.#offsetsToCommit.size > 0) {
        this[kAutocommit]()
      }
    }

    this.#onBrokerDisconnect = payload => {
      // Closing an unused connection says nothing about partition leadership
      if (payload.reason === 'idle') {
        return
      }

      this.#partitionsEpochs.clear()
    }

    if (registry) {
      this.#pushRecordsOperation = this.#beforeDeserialization.bind(this, registry.getBeforeDeserializationHook())
    } else if (beforeDeserialization) {
      this.#pushRecordsOperation = this.#beforeDeserialization.bind(this, beforeDeserialization)
    } else {
      this.#pushRecordsOperation = this.#deliver.bind(this)
    }

    // Restore offsets
    this.#offsetsToFetch = new Map()
    this.#assignedPartitions = new Map()
    if (offsets) {
      for (const { topic, partition, offset } of offsets) {
        this.#offsetsToFetch.set(partitionKey(topic, partition), offset)
      }
    }

    // Clone the rest of the options so the user can never mutate them
    this.#options = structuredClone(otherOptions)

    // Start the autocommit interval
    if (typeof autocommit === 'number' && autocommit > 0) {
      // Invoke without a callback so the timer path keeps the mid-rejoin skip in [kAutocommit].
      this.#autocommitInterval = setInterval(() => this[kAutocommit](), autocommit as number)
    } else {
      this.#autocommitInterval = null
    }

    // When the consumer joins a group, we need to fetch again as the assignments
    // will have changed so we may have gone from last  with no assignments to
    // having some.
    this.#consumer.on('consumer:group:join', this.#onConsumerGroupJoin)

    if (consumer[kPrometheus]) {
      this.#metricsConsumedMessages = ensureMetric<Counter>(
        consumer[kPrometheus],
        'Counter',
        'kafka_consumed_messages',
        'Number of consumed Kafka messages'
      )
    }

    // Whenever the consumer loses a connection, reset all the partitions epochs
    consumer.on('client:broker:disconnect', this.#onBrokerDisconnect)

    notifyCreation('messages-stream', this)
  }

  /* c8 ignore next 3 - Simple getter */
  get consumer (): Consumer<Key, Value, HeaderKey, HeaderValue> {
    return this.#consumer
  }

  /* c8 ignore next 3 - Simple getter */
  get topics (): string[] {
    return this.#topics
  }

  /* c8 ignore next 3 - Simple getter */
  get offsetsToFetch (): Map<string, bigint> {
    return this.#offsetsToFetch
  }

  get context (): unknown {
    return this.#context
  }

  /* c8 ignore next 3 - Simple getter */
  get offsetsToCommit (): Map<string, CommitOptionsPartition> {
    return this.#offsetsToCommit
  }

  /* c8 ignore next 3 - Simple getter */
  get offsetsCommitted (): Map<string, bigint> {
    return this.#offsetsCommitted
  }

  /* c8 ignore next 3 - Simple getter */
  get connections (): ConnectionPool {
    return this[kConnections]
  }

  /*
    Runs the handler for each message, up to concurrency at a time, and commits each partition through the last
    message below which every message is handled. The ordering decides which messages wait for each other: the ones
    of a partition (the default), the ones of a partition with the same key, or none.

    The returned promise settles once the stream ends and every message read is handled and committed. If the handler
    fails, no other message starts, the ones running are awaited, the stream is closed and the promise rejects.
    A revocation waits, up to the rebalance timeout, for the messages read of the revoked partitions.
  */
  process (
    handler: MessagesProcessHandler<Key, Value, HeaderKey, HeaderValue>,
    options: MessagesProcessOptions = {}
  ): Promise<void> {
    if (this.#autocommitEnabled) {
      return Promise.reject(
        new UserError('process() requires autocommit to be disabled, as it would commit messages still running.')
      )
    }

    if (this.#batchSize) {
      return Promise.reject(new UserError('process() cannot be used with batch.'))
    }

    if (this.#processing || this.listenerCount('data') > 0 || this.listenerCount('readable') > 0) {
      return Promise.reject(new UserError('The stream is already being consumed.'))
    }

    let validated: Required<MessagesProcessOptions>
    try {
      validated = validateMessagesProcessOptions(options)
    } catch (error) {
      return Promise.reject(error)
    }

    this.#processing = true
    // A revocation waits for the commits of the messages read, see kPendingCommitTargets
    this[kPendingCommitTargets] ??= new Map()

    const processor = new MessagesProcessor<Key, Value, HeaderKey, HeaderValue>(
      this,
      handler,
      validated,
      (topic, partition) => !!this.#assignmentsForTopic(topic)?.partitions.includes(partition)
    )
    this.#processor = processor

    return processor.run(ConsumedMessage.isRevoked).finally(() => {
      this.#processor = undefined
    })
  }

  close (callback: CallbackWithPromise<void>): void
  close (): Promise<void>
  close (callback?: CallbackWithPromise<void>): void | Promise<void> {
    if (!callback) {
      callback = createPromisifiedCallback<void>()
    }

    if (this.closed || this.destroyed) {
      callback(null)
      return callback[kCallbackPromise]
    }

    this.#closeCallbacks.push(callback)

    if (this.#closed) {
      this.#afterClose(null)
      return callback[kCallbackPromise]
    }

    this.#closed = true
    this.#residuals = []
    this.push(null)

    if (this.#autocommitInterval) {
      clearInterval(this.#autocommitInterval)
    }

    if (this.readableFlowing === null || this.isPaused()) {
      this.removeAllListeners('data')
      this.removeAllListeners('readable')
      this.resume()
    }

    /* c8 ignore next 3 - Hard to test */
    this.once('error', error => {
      this.#afterClose(error)
    })

    this.once('close', () => {
      // We have offsets that were enqueued to be committed. Perform the operation
      /* c8 ignore next 3 - Hard to test */
      if (this.#offsetsToCommit.size > 0) {
        this[kAutocommit]()
      }

      // We have offsets that are being committed. These are awaited despite of the force parameters
      if (this.#autocommitInflight) {
        this.once('autocommit', error => {
          this.#afterClose(error)
        })

        return
      }

      this.#afterClose(null)
    })

    return callback[kCallbackPromise]
  }

  isActive (): boolean {
    if (this.#closed || this.closed || this.destroyed) {
      return false
    }

    return this.#consumer.isActive()
  }

  isConnected (): boolean {
    if (this.#closed || this.closed || this.destroyed) {
      return false
    }

    return this.#consumer.isConnected()
  }

  resume () {
    const wasPaused = this.#paused
    this.#paused = false
    const result = super.resume()

    // Restart the fetch loop when transitioning from paused → unpaused.
    //
    // When a downstream Duplex (e.g. a batching stream) signals backpressure,
    // pipeline()/pipe() calls pause() on this stream, setting #paused = true.
    // If a previously scheduled process.nextTick(#fetch) fires while #paused is
    // true, #fetch() returns early without scheduling another iteration — the
    // loop is now dead. Later, pipe() calls resume() when the downstream drains,
    // but super.resume() does not reliably trigger _read() when the readable
    // buffer is already empty and the stream is in flowing mode (Node.js
    // considers it "already flowing" and skips the _read() → #fetch() path).
    //
    // The wasPaused guard prevents a premature fetch during initial pipeline()
    // setup, where resume() is called before _construct() completes.
    if (wasPaused) {
      process.nextTick(() => {
        this.#fetch()
      })
    }

    return result
  }

  // We want to track if the stream is paused explicitly by the user, while isPaused from Node.js can also
  // be true if the stream is paused because there is no consumer.
  pause () {
    this.#paused = true
    return super.pause()
  }

  // Stops fetching some partitions, or every partition of a topic, until they are resumed. The other partitions keep
  // flowing. The messages of the paused partitions which are already buffered are still delivered.
  pausePartitions (topicPartitions: TopicPartitionsSelection[]): void {
    this.#validatePartitionsSelection(topicPartitions)

    for (const { topic, partitions } of topicPartitions) {
      if (!partitions) {
        this.#pausedPartitions.set(topic, { all: true, partitions: new Set() })
        continue
      }

      let paused = this.#pausedPartitions.get(topic)
      if (!paused) {
        paused = { all: false, partitions: new Set() }
        this.#pausedPartitions.set(topic, paused)
      }

      for (const partition of partitions) {
        if (paused.all) {
          paused.partitions.delete(partition)
        } else {
          paused.partitions.add(partition)
        }
      }

      if (!paused.all && paused.partitions.size === 0) {
        this.#pausedPartitions.delete(topic)
      }
    }
  }

  // Fetches paused partitions again, from where they stopped
  resumePartitions (topicPartitions: TopicPartitionsSelection[]): void {
    this.#validatePartitionsSelection(topicPartitions)

    for (const { topic, partitions } of topicPartitions) {
      const paused = this.#pausedPartitions.get(topic)

      if (!paused) {
        continue
      }

      if (!partitions) {
        this.#pausedPartitions.delete(topic)
        continue
      }

      for (const partition of partitions) {
        if (paused.all) {
          paused.partitions.add(partition)
        } else {
          paused.partitions.delete(partition)
        }
      }

      if (!paused.all && paused.partitions.size === 0) {
        this.#pausedPartitions.delete(topic)
      }
    }

    if (this.#closed || this.closed || this.destroyed) {
      return
    }

    // The fetch loop stops when every partition is paused
    if (this.#pendingDeserializations > 0) {
      this.#backoffFetchPending = true
    } else {
      this[kResumeFetch]()
    }
  }

  // The partitions of the current assignment which are paused
  pausedPartitions (): GroupAssignment[] {
    const paused: GroupAssignment[] = []

    for (const topic of this.#topics) {
      const partitions = this.#assignmentsForTopic(topic)?.partitions.filter(partition =>
        this.#isPartitionPaused(topic, partition))

      if (partitions?.length) {
        paused.push({ topic, partitions })
      }
    }

    return paused
  }

  /*
    TypeScript support - Extracted from node @types/node/stream.d.ts

    * Event emitter
    * The defined events on documents including:
    *
    * Readable:
    *   1. close
    *   2. data
    *   3. end
    *   4. error
    *   5. pause
    *   6. readable
    *   7. resume
    * Custom:
    *   8. autocommit
    *   9. fetch
  */
  addListener (event: 'autocommit', listener: (err: Error, offsets: CommitOptionsPartition[]) => void): this
  addListener (event: 'fetch', listener: () => void): this
  addListener (event: 'partitionError', listener: (error: PartitionFetchError) => void): this
  addListener (event: 'fetchError', listener: (error: Error) => void): this
  addListener (event: 'topicDeleted', listener: (topic: string) => void): this
  addListener (event: 'offsets', listener: () => void): this
  addListener (event: 'offsetRecovered', listener: (event: OffsetRecoveredEvent) => void): this
  addListener (event: 'data', listener: (item: Item) => void): this
  addListener (event: 'close', listener: () => void): this
  addListener (event: 'end', listener: () => void): this
  addListener (event: 'error', listener: (err: Error) => void): this
  addListener (event: 'pause', listener: () => void): this
  addListener (event: 'readable', listener: () => void): this
  addListener (event: 'resume', listener: () => void): this
  /* c8 ignore next 3 - Only forwards to Node.js implementation - Inserted here to please Typescript */
  addListener (event: string | symbol, listener: (...args: any[]) => void): this {
    return super.addListener(event, listener)
  }

  on (event: 'autocommit', listener: (err: Error, offsets: CommitOptionsPartition[]) => void): this
  on (event: 'fetch', listener: () => void): this
  on (event: 'partitionError', listener: (error: PartitionFetchError) => void): this
  on (event: 'fetchError', listener: (error: Error) => void): this
  on (event: 'topicDeleted', listener: (topic: string) => void): this
  on (event: 'offsets', listener: () => void): this
  on (event: 'offsetRecovered', listener: (event: OffsetRecoveredEvent) => void): this
  on (event: 'data', listener: (item: Item) => void): this
  on (event: 'close', listener: () => void): this
  on (event: 'end', listener: () => void): this
  on (event: 'error', listener: (err: Error) => void): this
  on (event: 'pause', listener: () => void): this
  on (event: 'readable', listener: () => void): this
  on (event: 'resume', listener: () => void): this
  /* c8 ignore next 3 - Only forwards to Node.js implementation - Inserted here to please Typescript */
  on (event: string | symbol, listener: (...args: any[]) => void): this {
    return super.on(event, listener)
  }

  once (event: 'autocommit', listener: (err: Error, offsets: CommitOptionsPartition[]) => void): this
  once (event: 'fetch', listener: () => void): this
  once (event: 'partitionError', listener: (error: PartitionFetchError) => void): this
  once (event: 'fetchError', listener: (error: Error) => void): this
  once (event: 'topicDeleted', listener: (topic: string) => void): this
  once (event: 'offsets', listener: () => void): this
  once (event: 'offsetRecovered', listener: (event: OffsetRecoveredEvent) => void): this
  once (event: 'data', listener: (item: Item) => void): this
  once (event: 'close', listener: () => void): this
  once (event: 'end', listener: () => void): this
  once (event: 'error', listener: (err: Error) => void): this
  once (event: 'pause', listener: () => void): this
  once (event: 'readable', listener: () => void): this
  once (event: 'resume', listener: () => void): this
  /* c8 ignore next 3 - Only forwards to Node.js implementation - Inserted here to please Typescript */
  once (event: string | symbol, listener: (...args: any[]) => void): this {
    return super.once(event, listener)
  }

  prependListener (event: 'autocommit', listener: (err: Error, offsets: CommitOptionsPartition[]) => void): this
  prependListener (event: 'fetch', listener: () => void): this
  prependListener (event: 'partitionError', listener: (error: PartitionFetchError) => void): this
  prependListener (event: 'fetchError', listener: (error: Error) => void): this
  prependListener (event: 'topicDeleted', listener: (topic: string) => void): this
  prependListener (event: 'offsets', listener: () => void): this
  prependListener (event: 'offsetRecovered', listener: (event: OffsetRecoveredEvent) => void): this
  prependListener (event: 'data', listener: (item: Item) => void): this
  prependListener (event: 'close', listener: () => void): this
  prependListener (event: 'end', listener: () => void): this
  prependListener (event: 'error', listener: (err: Error) => void): this
  prependListener (event: 'pause', listener: () => void): this
  prependListener (event: 'readable', listener: () => void): this
  prependListener (event: 'resume', listener: () => void): this
  /* c8 ignore next 3 - Only forwards to Node.js implementation - Inserted here to please Typescript */
  prependListener (event: string | symbol, listener: (...args: any[]) => void): this {
    return super.prependListener(event, listener)
  }

  prependOnceListener (event: 'autocommit', listener: (err: Error, offsets: CommitOptionsPartition[]) => void): this
  prependOnceListener (event: 'fetch', listener: () => void): this
  prependOnceListener (event: 'partitionError', listener: (error: PartitionFetchError) => void): this
  prependOnceListener (event: 'fetchError', listener: (error: Error) => void): this
  prependOnceListener (event: 'topicDeleted', listener: (topic: string) => void): this
  prependOnceListener (event: 'offsets', listener: () => void): this
  prependOnceListener (event: 'offsetRecovered', listener: (event: OffsetRecoveredEvent) => void): this
  prependOnceListener (event: 'data', listener: (item: Item) => void): this
  prependOnceListener (event: 'close', listener: () => void): this
  prependOnceListener (event: 'end', listener: () => void): this
  prependOnceListener (event: 'error', listener: (err: Error) => void): this
  prependOnceListener (event: 'pause', listener: () => void): this
  prependOnceListener (event: 'readable', listener: () => void): this
  prependOnceListener (event: 'resume', listener: () => void): this
  /* c8 ignore next 3 - Only forwards to Node.js implementation - Inserted here to please Typescript */
  prependOnceListener (event: string | symbol, listener: (...args: any[]) => void): this {
    return super.prependOnceListener(event, listener)
  }

  [Symbol.asyncIterator] (): NodeJS.AsyncIterator<Item> {
    return super[Symbol.asyncIterator]()
  }

  _construct (callback: (error?: Error) => void) {
    this.#refreshOffsetsInflight = true
    this.#refreshOffsets(error => {
      const wasPending = this.#refreshOffsetsPending
      this.#refreshOffsetsInflight = false
      this.#refreshOffsetsPending = false

      if (!error && wasPending) {
        this.#scheduleRefreshOffsetsAndFetch()
      }

      callback(error ?? undefined)
    })
  }

  _destroy (error: Error | null, callback: (error?: Error | null) => void): void {
    this.#residuals = []

    for (const timer of this.#partitionBackoffs.values()) {
      clearTimeout(timer)
    }
    this.#partitionBackoffs.clear()
    this.#backoffFetchPending = false
    clearTimeout(this.#fetchErrorTimer)
    this.#fetchErrorTimer = undefined

    if (this.#autocommitInterval) {
      clearInterval(this.#autocommitInterval)
    }

    // The commits waiting for commitLinger are sent now, so that their promises settle. If the consumer is not active,
    // they are rejected below with the other waiting manual commits, as without the linger.
    if (!this[kHasLingeringCommits]() || this.#consumer.isActive()) {
      this[kFlushLingeringCommits](noopCallback)
    } else if (this.#commitLingerTimeout) {
      clearTimeout(this.#commitLingerTimeout)
      this.#commitLingerTimeout = null
    }

    this.#consumer.removeListener('consumer:group:join', this.#onConsumerGroupJoin)
    this.#consumer.removeListener('client:broker:disconnect', this.#onBrokerDisconnect)

    // Without the listener above, the manual commits still waiting are sent now or, if the consumer is not active,
    // rejected. A commit in flight settles them when it completes.
    if (this.#commitWaiters.size > 0) {
      this[kAutocommit]()
    }

    this[kConnections].close(closeError => {
      callback(closeError ?? error)
    })
  }

  _read () {
    this.#fetch()
  }

  [kResumeFetch] (): void {
    if (this.readableLength === 0 || this.readableLength < this.readableHighWaterMark) {
      process.nextTick(() => this.#fetch())
    }
  }

  [kTopicDeleted] (topic: string): void {
    if (this.#deletedTopics.has(topic) || this.destroyed) {
      return
    }

    // Invalidate outstanding responses before dropping positions, including in non-committed modes.
    this.#deletedTopics.add(topic)
    for (const key of this.#offsetsToFetch.keys()) {
      if (key.startsWith(`${topic}:`)) {
        this.#offsetsToFetch.delete(key)
        this.#offsetsCommitted.delete(key)
        this.#partitionsEpochs.delete(key)
      }
    }
    this[kForgetRevokedPartitions]()

    for (const [key, pending] of this.#offsetsToCommit) {
      if (pending.topic === topic) {
        this.#offsetsToCommit.delete(key)
        this.#commitSkipped(topic, pending.partition, pending.offset)
        this.#settleCommitWaiters(topic, pending.partition, pending.offset, null)
      }
    }

    this.emit('topicDeleted', topic)
    this[kResumeFetch]()
  }

  // With recoverFetchErrors, a fetch which failed only because the client ran out of retries keeps the stream
  // open: the partitions of the request, or all of them when the metadata could not be refreshed, are fetched
  // again from the same offsets after fetchErrorBackoff. An error which cannot be retried still destroys it.
  #recoverFetchError (error: Error, requests: FetchRequestTopic[], topicIds: Map<string, string>): boolean {
    if (!this.#options.recoverFetchErrors || findErrorBy(error, 'canRetry', false)) {
      return false
    }

    const backoff = this.#options.fetchErrorBackoff ?? defaultConsumerOptions.fetchErrorBackoff
    const resume = () => {
      // A retry wakeup must not refetch offsets still being processed by asynchronous hooks.
      if (this.#pendingDeserializations > 0) {
        this.#backoffFetchPending = true
      } else {
        this[kResumeFetch]()
      }
    }

    if (backoff === 0) {
      resume()
    } else if (requests.length === 0) {
      this.#fetchErrorTimer ??= setTimeout(() => {
        this.#fetchErrorTimer = undefined
        resume()
      }, backoff)
    } else {
      for (const topic of requests) {
        for (const { partition } of topic.partitions) {
          const key = partitionKey(topicIds.get(topic.topicId)!, partition)

          if (!this.#partitionBackoffs.has(key)) {
            const timer = setTimeout(() => {
              this.#partitionBackoffs.delete(key)
              resume()
            }, backoff)
            this.#partitionBackoffs.set(key, timer)
          }
        }
      }
    }

    this.emit('fetchError', error)
    return true
  }

  #maxFetchesReached (): boolean {
    return this.#maxFetches > 0 && this.#fetches >= this.#maxFetches
  }

  #fetch () {
    if (this.#maxFetchesReached()) {
      return
    }

    /* c8 ignore next 4 - Hard to test */
    if (this.#closed || this.closed || this.destroyed) {
      this.push(null)
      return
    }

    // No need to fetch if nobody is consuming the data
    if (this.readableFlowing === null || this.#paused || this.#refreshOffsetsInflight || this.#refreshOffsetsPending) {
      return
    }

    /*
      Resume a suspended delivery, in order, before fetching anything new. When it completes, #pushRecords
      schedules the next fetch if the queue still has room. A refresh or a revocation invalidates the residuals.
    */
    while (this.#residuals.length > 0) {
      const residual = this.#residuals[0]

      if (residual[4] !== this.#offsetsEpoch) {
        this.#residuals.shift()
        continue
      }

      if (!this.#pushRecords(...residual)) {
        this.#residuals.shift()
      }

      return
    }

    const offsetsEpoch = this.#offsetsEpoch
    this.#consumer.metadata({ topics: this.#consumer.topics.current }, (error, metadata) => {
      if (offsetsEpoch !== this.#offsetsEpoch || this.#maxFetchesReached()) {
        return
      }

      if (error) {
        this.emit('fetch')

        // The stream has been closed, ignore any error
        /* c8 ignore next 4 - Hard to test */
        if (this.#closed || this.closed || this.destroyed) {
          this.push(null)
          return
        }

        if (this.#recoverFetchError(error, [], new Map())) {
          return
        }

        this.destroy(error)
        return
      }

      /* c8 ignore next 5 - Hard to test */
      if (this.#closed || this.closed || this.destroyed) {
        this.emit('fetch')
        this.push(null)
        return
      }

      // Remove stale inflight entries that have been pending for too long.
      // This prevents permanent partition starvation if a fetch callback is never invoked.
      const now = Date.now()
      for (const [node, inflight] of this.#inflightNodes) {
        if (now - inflight.startedAt > 120_000) {
          this.#inflightNodes.delete(node)
        }
      }

      const requests = new Map<number, FetchRequestTopic[]>()
      const topicIds = new Map<string, string>()

      // Group topic-partitions by the destination broker
      const requestedOffsets = new Map<string, bigint>()
      for (const topic of this.#topics) {
        const assignment = this.#assignmentsForTopic(topic)

        // This consumer has no assignment for the topic, continue
        if (!assignment) {
          continue
        }

        const partitions = assignment.partitions

        for (const partition of partitions) {
          // A paused partition is not fetched until it is resumed
          if (this.#pausedPartitions.size > 0 && this.#isPartitionPaused(topic, partition)) {
            continue
          }

          const targetNode = this.#consumer[kGetFetchNode](metadata!, topic, partition, now)
          const key = partitionKey(topic, partition)

          if (
            this.#inflightNodes.has(targetNode) ||
            this.#consumer[kRevokingPartitions]?.has(key) ||
            this.#partitionBackoffs.has(key)
          ) {
            continue
          }

          let nodeRequests = requests.get(targetNode)
          if (!nodeRequests) {
            nodeRequests = []
            requests.set(targetNode, nodeRequests)
          }

          const topicId = metadata!.topics.get(topic)!.id
          topicIds.set(topicId, topic)

          const fetchOffset = this.#offsetsToFetch.get(key)!
          requestedOffsets.set(key, fetchOffset)

          const leaderEpoch = this.#partitionsEpochs.get(key) ?? -1
          nodeRequests.push({
            topicId,
            partitions: [
              {
                partition,
                fetchOffset,
                partitionMaxBytes: this.#options.maxBytesPerPartition!,
                currentLeaderEpoch: leaderEpoch,
                lastFetchedEpoch: leaderEpoch
              }
            ]
          })
        }
      }

      if (requests.size === 0) {
        return
      }

      for (const [node, nodeRequests] of requests) {
        if (this.#maxFetchesReached()) {
          break
        }

        const inflight = { startedAt: Date.now() }
        this.#inflightNodes.set(node, inflight)
        this.#consumer.fetch({
          ...this.#options,
          node,
          topics: nodeRequests,
          connectionPool: this[kConnections],
          [kLazyRecords]: this.#lazyRecords
        }, (
          error,
          response
        ) => {
          const ownsNode = this.#inflightNodes.get(node) === inflight
          if (ownsNode) {
            this.#inflightNodes.delete(node)
          }
          this.emit('fetch')

          if (this.#maxFetchesReached()) {
            return
          }

          // A refresh (including a rejoin) invalidates requests issued before it.
          // Never let an old response or error undo the restored offsets.
          if (offsetsEpoch !== this.#offsetsEpoch || !ownsNode) {
            if (this.#closed || this.closed || this.destroyed) {
              if (this.#inflightNodes.size === 0) {
                this.push(null)
              }
            } else if (ownsNode) {
              // The refresh may have finished while this node was still inflight.
              // Now that it is free, resume fetching from the restored position.
              process.nextTick(() => this.#fetch())
            }
            return
          }

          const partialResponse = recoverableFetchResponse(error)
          if (partialResponse) {
            response = partialResponse
            error = null
          }

          if (error) {
            // The stream has been closed, ignore the error
            /* c8 ignore next 4 - Hard to test */
            if (this.#closed || this.closed || this.destroyed) {
              this.push(null)
              return
            }

            if (this.#fallbackMode !== MessagesStreamFallbackModes.FAIL) {
              this.#handleOffsetOutOfRange(error, topicIds, (recoveryError, recovered) => {
                if (this.#closed || this.closed || this.destroyed || this.#maxFetchesReached()) {
                  return
                }

                // A revocation or refresh during ListOffsets invalidates both its result and its error.
                if (offsetsEpoch !== this.#offsetsEpoch) {
                  this.#fetch()
                  return
                }

                if (recoveryError) {
                  this.destroy(recoveryError)
                  return
                }

                if (recovered?.length) {
                  this.#applyRecoveredOffsets(recovered, requestedOffsets)
                  process.nextTick(() => {
                    this.#fetch()
                  })
                  return
                }

                if (this.#recoverFetchError(error, nodeRequests, topicIds)) {
                  return
                }

                this.destroy(error)
              })
              return
            }

            if (this.#recoverFetchError(error, nodeRequests, topicIds)) {
              return
            }

            this.destroy(error)
            return
          }

          if (this.#closed || this.closed || this.destroyed) {
            // When it's the last inflight, we finally close the stream.
            // This is done to avoid the user exiting from consmuming metrics like for-await and still see the process up.
            if (this.#inflightNodes.size === 0) {
              this.push(null)
            }

            return
          }

          // Consumer.fetch resets request epochs during recovery. Invalidate the stream cache
          // too, even when the successful retry returns no records to update it.
          for (const topic of nodeRequests) {
            for (const partition of topic.partitions) {
              if (partition.currentLeaderEpoch === -1) {
                this.#partitionsEpochs.delete(partitionKey(topicIds.get(topic.topicId)!, partition.partition))
              }
            }
          }

          this.#pushRecordsOperation(metadata!, topicIds, response!, requestedOffsets, offsetsEpoch)
        })
      }
    })
  }

  #handleOffsetOutOfRange (error: Error, topicIds: Map<string, string>, callback: Callback<RecoveredOffset[]>): void {
    const latest = findErrorBy<ResponseError>(error, 'code', ResponseError.code, { latestAttempt: true })
    if (!findErrorBy(latest, 'apiId', 'OFFSET_OUT_OF_RANGE')) {
      callback(null)
      return
    }

    const response = latest?.response as FetchResponse | undefined
    if (!response || response.errorCode !== 0) {
      callback(null)
      return
    }

    const recoveredOffsets: RecoveredOffset[] = []
    const partitionsToRefresh = new Map<string, number[]>()
    const durationPartitions = new Map<string, number[]>()

    for (const topicResponse of response.responses) {
      const topic = topicIds.get(topicResponse.topicId)
      if (!topic) {
        callback(null)
        return
      }

      for (const partitionResponse of topicResponse.partitions) {
        if (partitionResponse.errorCode === 0) {
          continue
        }

        if (partitionResponse.errorCode !== protocolErrors.OFFSET_OUT_OF_RANGE.code) {
          callback(null)
          return
        }

        if (this.#fallbackMode === MessagesStreamFallbackModes.DURATION) {
          let partitions = durationPartitions.get(topic)
          if (!partitions) {
            partitions = []
            durationPartitions.set(topic, partitions)
          }
          partitions.push(partitionResponse.partitionIndex)
          continue
        }

        const offset =
          this.#fallbackMode === MessagesStreamFallbackModes.EARLIEST
            ? partitionResponse.logStartOffset
            : partitionResponse.highWatermark

        if (offset >= 0n) {
          recoveredOffsets.push([topic, partitionResponse.partitionIndex, offset])
          continue
        }

        let partitions = partitionsToRefresh.get(topic)
        if (!partitions) {
          partitions = []
          partitionsToRefresh.set(topic, partitions)
        }
        partitions.push(partitionResponse.partitionIndex)
      }
    }

    if (durationPartitions.size > 0) {
      this.#recoverOffsetsWithFallbackDuration(durationPartitions, recoveredOffsets, callback)
      return
    }

    if (partitionsToRefresh.size > 0) {
      this.#refreshOutOfRangeOffsets(partitionsToRefresh, recoveredOffsets, callback)
      return
    }

    callback(null, recoveredOffsets)
  }

  #recoverOffsetsWithFallbackDuration (
    durationPartitions: Map<string, number[]>,
    recoveredOffsets: RecoveredOffset[],
    callback: Callback<RecoveredOffset[]>
  ): void {
    this.#listFallbackDurationOffsets(durationPartitions, (error, offsets) => {
      if (error) {
        callback(error)
        return
      }

      // A partition without a record recent enough starts from its latest offset.
      const partitionsToRefresh = new Map<string, number[]>()

      for (const [topic, partitions] of durationPartitions) {
        const topicOffsets = offsets!.get(topic)

        for (const partition of partitions) {
          const offset = topicOffsets?.[partition]

          if (typeof offset === 'bigint' && offset >= 0n) {
            recoveredOffsets.push([topic, partition, offset])
            continue
          }

          let latestPartitions = partitionsToRefresh.get(topic)
          if (!latestPartitions) {
            latestPartitions = []
            partitionsToRefresh.set(topic, latestPartitions)
          }
          latestPartitions.push(partition)
        }
      }

      if (partitionsToRefresh.size > 0) {
        this.#refreshOutOfRangeOffsets(partitionsToRefresh, recoveredOffsets, callback)
        return
      }

      callback(null, recoveredOffsets)
    })
  }

  // Lists, for each partition, the offset of the first record whose timestamp is not older than fallbackDuration.
  // The offset is -1 for a partition with no such record.
  #listFallbackDurationOffsets (partitions: Map<string, number[]>, callback: Callback<Offsets>): void {
    this.#consumer.listOffsets(
      {
        topics: Array.from(partitions.keys()),
        partitions: Object.fromEntries(partitions),
        timestamp: BigInt(Math.max(0, Date.now() - this.#fallbackDuration))
      },
      (error, offsets) => {
        callback(error, offsets)
      }
    )
  }

  #refreshOutOfRangeOffsets (
    partitionsToRefresh: Map<string, number[]>,
    recoveredOffsets: RecoveredOffset[],
    callback: Callback<RecoveredOffset[]>
  ): void {
    const partitions = Object.fromEntries(partitionsToRefresh)

    this.#consumer.listOffsets(
      {
        topics: Array.from(partitionsToRefresh.keys()),
        partitions,
        timestamp:
          this.#fallbackMode === MessagesStreamFallbackModes.EARLIEST
            ? ListOffsetTimestamps.EARLIEST
            : ListOffsetTimestamps.LATEST
      },
      (error, offsets) => {
        if (error) {
          callback(error)
          return
        }

        for (const [topic, refreshedPartitions] of partitionsToRefresh) {
          const topicOffsets = offsets!.get(topic)

          for (const partition of refreshedPartitions) {
            const offset = topicOffsets?.[partition]

            if (typeof offset !== 'bigint' || offset < 0n) {
              callback(new UserError(`Cannot recover offset out of range for topic ${topic} partition ${partition}.`))
              return
            }

            recoveredOffsets.push([topic, partition, offset])
          }
        }

        callback(null, recoveredOffsets)
      }
    )
  }

  #applyRecoveredOffsets (offsets: RecoveredOffset[], requestedOffsets: Map<string, bigint>): void {
    // Apply the entire recovery before listeners can inspect the stream.
    for (const [topic, partition, offset] of offsets) {
      const key = partitionKey(topic, partition)
      this.#offsetsToFetch.set(key, offset)
      this.#offsetsCommitted.set(key, offset)
    }

    for (const [topic, partition, newOffset] of offsets) {
      const previousOffset = requestedOffsets.get(partitionKey(topic, partition))
      if (previousOffset !== undefined) {
        this.emit('offsetRecovered', { topic, partition, previousOffset, newOffset, fallbackMode: this.#fallbackMode })
      }
    }

    this.emit('offsets')
  }

  #pushRecords (
    metadata: ClusterMetadata,
    topicIds: Map<string, string>,
    response: FetchResponse,
    requestedOffsets: Map<string, bigint>,
    offsetsEpoch: number
  ): boolean {
    if (offsetsEpoch !== this.#offsetsEpoch || this.#maxFetchesReached()) {
      return false
    }

    const autocommit = this.#autocommitEnabled
    const batchSize = this.#batchSize
    const keyDeserializer = this.#keyDeserializer
    const valueDeserializer = this.#valueDeserializer
    const headerKeyDeserializer = this.#headerKeyDeserializer
    const headerValueDeserializer = this.#headerValueDeserializer
    const deserializersUseHeaders = this.#deserializersUseHeaders

    /*
      Publishing on the diagnostic channel requires a context object and five publications for each message.
      That is only worth paying for when somebody is listening.
    */
    const tracing = consumerReceivesChannel.hasSubscribers
    let diagnosticContext: DiagnosticContext<unknown> | undefined

    let canPush = true

    const consumer = {
      groupId: this.#consumer.groupId,
      memberId: this.#consumer.memberId,
      generationId: this.#consumer.generationId,
      coordinatorId: this.#consumer.coordinatorId
    }

    /*
      Unless the records are delivered in batches, which belong to a single partition, the partitions of the response
      take turns: in each round a partition delivers the records within the next quantum of offsets. The queue then
      holds records of every partition rather than only the first ones of the response, so handlers which run
      concurrently and keep each partition in order can work on all of them.
    */
    let cursor = this.#cursors.get(response)
    if (!cursor) {
      let partitionsWithRecords = 0
      if (!batchSize) {
        for (const topicResponse of response.responses) {
          for (const partitionResponse of topicResponse.partitions) {
            if (partitionResponse.records?.length) {
              partitionsWithRecords++
            }
          }
        }
      }

      cursor = {
        topic: 0,
        partition: 0,
        quantum: partitionsWithRecords < 2 ? 0n : BigInt(Math.ceil(this.readableHighWaterMark / partitionsWithRecords)),
        round: 0n,
        nextRound: -1n,
        batches: undefined
      }
      this.#cursors.set(response, cursor)
    }

    const quantum = cursor.quantum
    const takeTurns = quantum > 0n

    // Parse results
    while (true) {
      for (; cursor.topic < response.responses.length; cursor.topic++) {
        const topicResponse = response.responses[cursor.topic]
        const topic = topicIds.get(topicResponse.topicId)!

        for (; cursor.partition < topicResponse.partitions.length; cursor.partition++) {
          const partitionResponse = topicResponse.partitions[cursor.partition]
          const { records: recordsBatches, partitionIndex: partition } = partitionResponse
          const key = partitionKey(topic, partition)

          // The broker can return partitions which were not requested when they linger
          // in an incremental fetch session - their data is stale and must not rewind offsets
          if (!requestedOffsets.has(key) || this.#consumer[kRevokingPartitions]?.has(key)) {
            continue
          }

          // The records, or the error, of a partition paused after it was fetched are fetched again once it is resumed
          if (this.#pausedPartitions.size > 0 && this.#isPartitionPaused(topic, partition)) {
            continue
          }

          if (partitionResponse.errorCode === -1) {
            // Remove the failed partition from this delivery so backpressure cannot report it twice.
            const offset = requestedOffsets.get(key)!
            requestedOffsets.delete(key)

            const backoff = this.#options.fetchErrorBackoff ?? defaultConsumerOptions.fetchErrorBackoff
            if (backoff > 0 && !this.#partitionBackoffs.has(key)) {
              const timer = setTimeout(() => {
                this.#partitionBackoffs.delete(key)
                // A retry wakeup must not refetch offsets still being processed by asynchronous hooks.
                if (this.#pendingDeserializations > 0) {
                  this.#backoffFetchPending = true
                } else {
                  this[kResumeFetch]()
                }
              }, backoff)
              this.#partitionBackoffs.set(key, timer)
            }

            this.emit('partitionError', new ProtocolError(-1, null, { topic, partition, offset }))
            if (this.#closed || this.destroyed) {
              return false
            }
            continue
          }

          if (!recordsBatches) {
            continue
          }

          // All record batches for this partition share the same Fetch snapshot.
          const { highWatermark, lastStableOffset, logStartOffset } = partitionResponse
          const watermarks = { highWatermark, lastStableOffset, logStartOffset }
          const messageMetadata = { consumer, partition: watermarks }
          // In batch mode offsets are committed through the batch.
          const assignment = autocommit || batchSize ? undefined : this.#assignmentFor(key)
          let pending: Message<Key, Value, HeaderKey, HeaderValue>[] | undefined
          let pendingContexts: DiagnosticContext<unknown>[] | undefined = batchSize && tracing ? [] : undefined
          const roundEnd =
            takeTurns && recordsBatches.length ? recordsBatches[0].firstOffset + (cursor.round + 1n) * quantum : 0n
          const firstBatch = cursor.batches?.get(key) ?? 0
          let roundEnded = false
          let pausedWhileDelivering = false

          for (let batchIndex = firstBatch; batchIndex < recordsBatches.length; batchIndex++) {
            const batch = recordsBatches[batchIndex]
            const firstTimestamp = batch.firstTimestamp
            const firstOffset = batch.firstOffset
            /*
              With LogAppendTime the broker writes its append time into MaxTimestamp and leaves the record deltas
              untouched, so every record of the batch takes MaxTimestamp, as the Java client does.
            */
            const logAppendTime = (batch.attributes & IS_LOG_APPEND_TIME) !== 0
            const timestampType = logAppendTime ? TimestampTypes.LOG_APPEND_TIME : TimestampTypes.CREATE_TIME
            const leaderEpoch = metadata.topics.get(topic)!.partitions[partition].leaderEpoch

            this.#partitionsEpochs.set(key, leaderEpoch)

            // Filter control markers, and the batches already delivered before a suspension
            if (
              batch.attributes & IS_CONTROL ||
              batch.firstOffset + BigInt(batch.lastOffsetDelta) < requestedOffsets.get(key)!
            ) {
              continue
            }

            if (batch.undecodedRecords) {
              try {
                decodeRawRecordsBatch(batch)
              } catch {
                /*
                  Fetch again from here and decode the records while the response is parsed, so that the failure is
                  retried and reported like any other failed fetch.
                */
                const requestedOffset = requestedOffsets.get(key)!
                this.#offsetsToFetch.set(
                  key,
                  pending?.[0]?.offset ?? (requestedOffset > firstOffset ? requestedOffset : firstOffset)
                )
                this.#lazyRecords = false

                if (canPush) {
                  process.nextTick(() => this.#fetch())
                }

                return false
              }
            }

            // Find the first undelivered record without rescanning the prefix on every resume.
            const requestedDelta = requestedOffsets.get(key)! - firstOffset
            let start = 0
            let end = batch.records.length
            if (requestedDelta > 0n) {
              while (start < end) {
                const middle = start + Math.floor((end - start) / 2)
                if (BigInt(batch.records[middle].offsetDelta) < requestedDelta) {
                  start = middle + 1
                } else {
                  end = middle
                }
              }
            }

            // Process messages.
            for (let index = start; index < batch.records.length; index++) {
              const record = batch.records[index]

              /*
                The record was just decoded and is not shared with anything else, so it is extended in place rather
                than copied. The before-deserialization hook path already does the same.
              */
              const messageToConsume = record as MessageToConsumeWithDeserializationError
              messageToConsume.topic = topic
              messageToConsume.partition = partition

              const offset = batch.firstOffset + BigInt(record.offsetDelta)

              /*
                The partition was paused while its records were delivered, for instance by a data listener: the rest of
                them is fetched again once it is resumed. As when the delivery is suspended, a partial batch is pushed with
                this record as its commit boundary.
              */
              if (this.#pausedPartitions.size > 0 && this.#isPartitionPaused(topic, partition)) {
                if (pending?.length) {
                  canPush = this.#pushBatch(topic, partition, leaderEpoch, pending, pendingContexts, offset)
                  if (this.#closed || this.destroyed) {
                    return false
                  }
                }

                requestedOffsets.set(key, offset)
                this.#offsetsToFetch.set(key, offset)

                if (autocommit) {
                  this.#offsetsToCommit.set(key, { topic, partition, offset, leaderEpoch })
                }

                pausedWhileDelivering = true
                break
              }

              /*
                The queue is full: suspend before deserializing this record. The response is kept by reference and
                requestedOffsets becomes the cursor, together with the index of this batch, so that the records
                before this one are skipped when the delivery resumes. In batch mode a partial batch keeps filling, while a full one is pushed first, with
                this record as its commit boundary, so that no deserialized message is retained.
              */
              if (!canPush && (!batchSize || !pending?.length || pending.length === batchSize)) {
                if (pending?.length) {
                  this.#pushBatch(topic, partition, leaderEpoch, pending, pendingContexts, offset)
                  if (this.#closed || this.destroyed) {
                    return false
                  }
                }

                requestedOffsets.set(key, offset)
                this.#offsetsToFetch.set(key, offset)

                if (autocommit) {
                  this.#offsetsToCommit.set(key, { topic, partition, offset, leaderEpoch })
                }

                /*
                  Resume from this batch rather than from the first one of the partition: a full queue suspends
                  the delivery at every record, so walking the delivered batches again costs the square of them.
                */
                cursor.batches ??= new Map()
                cursor.batches.set(key, batchIndex)

                return true
              }

              // The partition delivered its share of the round, a later round resumes from this record
              if (takeTurns && offset >= roundEnd) {
                requestedOffsets.set(key, offset)
                this.#offsetsToFetch.set(key, offset)

                if (autocommit) {
                  this.#offsetsToCommit.set(key, { topic, partition, offset, leaderEpoch })
                }

                const partitionRound = (offset - recordsBatches[0].firstOffset) / quantum
                if (cursor.nextRound < 0n || partitionRound < cursor.nextRound) {
                  cursor.nextRound = partitionRound
                }

                cursor.batches ??= new Map()
                cursor.batches.set(key, batchIndex)
                roundEnded = true
                break
              }

              if (tracing) {
                diagnosticContext = createDiagnosticContext({
                  client: this.#consumer,
                  stream: this,
                  operation: 'receive',
                  raw: record
                })

                consumerReceivesChannel.start.publish(diagnosticContext)
              }

              try {
                // The Map is only needed here by the deserializers which read it, the message builds its own when asked
                let headers: Map<HeaderKey, HeaderValue> | undefined = deserializersUseHeaders
                  ? new Map<HeaderKey, HeaderValue>()
                  : undefined
                // Allocated at its final length, as a push on an empty array reserves room for 17 elements
                const recordHeaders = record.headers
                const headersCount = recordHeaders.length
                const headerEntries: Array<[HeaderKey, HeaderValue]> = headersCount > 0 ? new Array(headersCount) : []
                let payloadType: BeforeHookPayloadType = 'headerKey'
                let deserializedKey: Key | undefined
                let deserializedValue: Value | undefined
                let deserializationError: MessageDeserializationError | undefined
                let hookFailed = false

                try {
                  // A before-deserialization hook already failed for this message, report it as is
                  const hookError = messageToConsume[kDeserializationError]
                  if (hookError) {
                    hookFailed = true
                    payloadType = hookError.payloadType
                    throw hookError.error
                  }

                  for (let i = 0; i < headersCount; i++) {
                    const header = recordHeaders[i]
                    payloadType = 'headerKey'
                    /* c8 ignore next - Hard to test */
                    const deserializedHeaderKey = headerKeyDeserializer(header[0] ?? undefined, messageToConsume)
                    payloadType = 'headerValue'
                    /* c8 ignore next - Hard to test */
                    const deserializedHeaderValue = headerValueDeserializer(header[1] ?? undefined, messageToConsume)
                    headers?.set(deserializedHeaderKey as HeaderKey, deserializedHeaderValue as HeaderValue)
                    headerEntries[i] = [deserializedHeaderKey as HeaderKey, deserializedHeaderValue as HeaderValue]
                  }

                  payloadType = 'key'
                  /* c8 ignore next - Hard to test */
                  deserializedKey = keyDeserializer(record.key ?? undefined, headers!, messageToConsume)
                  payloadType = 'value'
                  deserializedValue = valueDeserializer(record.value ?? undefined, headers!, messageToConsume)
                } catch (error) {
                  // Handlers are given a function, which is only worth creating when deserialization fails.
                  // It can explicitly commit a failed record even in batch mode.
                  const commitFailedMessage = (
                    autocommit ? noopCallback : this.#commit.bind(this, topic, partition, offset + 1n, leaderEpoch)
                  ) as Message['commit']
                  const context: DeserializationErrorContext = {
                    error,
                    payloadType,
                    record,
                    topic,
                    partition,
                    offset,
                    timestamp: logAppendTime ? batch.maxTimestamp : firstTimestamp + record.timestampDelta,
                    commit: commitFailedMessage
                  }
                  const action = this.#deserializationErrorHandler
                    ? this.#deserializationErrorHandler(context)
                    : this.#corruptedMessageHandler(
                      record,
                      topic,
                      partition,
                      firstTimestamp,
                      firstOffset,
                      commitFailedMessage,
                      error
                    )
                      ? DeserializationErrorActions.FAIL
                      : DeserializationErrorActions.SKIP

                  if (action === DeserializationErrorActions.CONTINUE) {
                    if (diagnosticContext) {
                      diagnosticContext.error = error
                      consumerReceivesChannel.error.publish(diagnosticContext)
                    }

                    if (batchSize) {
                      continue
                    }

                    /*
                      In per-message mode, keep the fields that were already deserialized and return
                      the failed or unattempted fields as bytes. Record the error in message metadata.
                    */
                    // A hook failure happens before anything is deserialized, so nothing can be kept
                    const headersFailed = hookFailed || payloadType === 'headerKey' || payloadType === 'headerValue'

                    if (headersFailed) {
                      // The message builds the Map from the entries
                      headers = undefined

                      // Every entry is overwritten, including the ones which were never deserialized
                      for (let i = 0; i < headersCount; i++) {
                        const header = recordHeaders[i]
                        headerEntries[i] = [header[0] as HeaderKey, header[1] as HeaderValue]
                      }
                    }

                    if (headersFailed || payloadType === 'key') {
                      deserializedKey = (record.key ?? undefined) as Key | undefined
                    }

                    deserializedValue = (record.value ?? undefined) as Value | undefined
                    deserializationError = { error, payloadType }
                  } else if (action === DeserializationErrorActions.SKIP) {
                    continue
                  } else {
                    if (diagnosticContext) {
                      diagnosticContext.error = error
                      consumerReceivesChannel.error.publish(diagnosticContext)
                    }

                    this.destroy(
                      hookFailed ? (error as Error) : new UserError('Failed to deserialize a message.', { cause: error })
                    )
                    return false
                  }
                }

                const message = new ConsumedMessage<Key, Value, HeaderKey, HeaderValue>(
                  deserializedKey as Key,
                  deserializedValue as Value,
                  headers,
                  headerEntries,
                  topic,
                  partition,
                  logAppendTime ? batch.maxTimestamp : firstTimestamp + record.timestampDelta,
                  timestampType,
                  offset,
                  // The batch header epoch is the epoch of the record itself, which is what
                  // OffsetCommit expects as committedLeaderEpoch (KIP-320).
                  batch.partitionLeaderEpoch,
                  assignment,
                  leaderEpoch,
                  // Deserializers and hooks can enrich the metadata of the message they processed
                  deserializationError
                    ? { consumer, ...messageToConsume.metadata, partition: watermarks, deserializationError }
                    : messageToConsume.metadata
                      ? { consumer, ...messageToConsume.metadata, partition: watermarks }
                      : messageMetadata
                )

                if (!batchSize) {
                  if (assignment && this.#mode !== MessagesStreamModes.COMMITTED) {
                    assignment.resumeOffset ??= offset
                  }
                  this[kPendingCommitTargets]?.set(key, offset + 1n)
                }

                if (batchSize) {
                  if (this.#closed || this.destroyed) {
                    return false
                  }

                  // The next deliverable record is the commit boundary, including any skipped offsets.
                  if (pending?.length === batchSize) {
                    canPush = this.#pushBatch(topic, partition, leaderEpoch, pending, pendingContexts, offset)
                    if (this.#closed || this.destroyed) {
                      return false
                    }
                    pending = []
                    pendingContexts = tracing ? [] : undefined
                  }

                  /*
                    A data listener which received the batch, or a deserializer of this record, can have paused the
                    partition: the records already collected are pushed and this record is fetched again.
                  */
                  if (this.#pausedPartitions.size > 0 && this.#isPartitionPaused(topic, partition)) {
                    if (pending?.length) {
                      canPush = this.#pushBatch(topic, partition, leaderEpoch, pending, pendingContexts, offset)
                      if (this.#closed || this.destroyed) {
                        return false
                      }
                    }

                    requestedOffsets.set(key, offset)
                    this.#offsetsToFetch.set(key, offset)

                    if (autocommit) {
                      this.#offsetsToCommit.set(key, { topic, partition, offset, leaderEpoch })
                    }

                    pausedWhileDelivering = true
                    break
                  }

                  pending ??= []
                  pending.push(message)
                  if (diagnosticContext) {
                    diagnosticContext.result = message
                    pendingContexts!.push(diagnosticContext)
                  }
                } else if (diagnosticContext) {
                  this.#metricsConsumedMessages?.inc()
                  diagnosticContext.result = message
                  consumerReceivesChannel.asyncStart.publish(diagnosticContext)
                  canPush = this.push(message)
                  consumerReceivesChannel.asyncEnd.publish(diagnosticContext)
                } else {
                  this.#metricsConsumedMessages?.inc()
                  canPush = this.push(message)
                }
              } catch (error) {
                if (diagnosticContext) {
                  diagnosticContext.error = error
                  consumerReceivesChannel.error.publish(diagnosticContext)
                }

                this.destroy(new UserError('Failed to process a message.', { cause: error }))
                return false
              } finally {
                if (diagnosticContext) {
                  consumerReceivesChannel.end.publish(diagnosticContext)
                }
              }

              batch.records[index] = deliveredRecord
            }

            if (roundEnded) {
              break
            }

            if (pausedWhileDelivering) {
              break
            }

            // Every record was delivered, so the decoded batch is not needed anymore
            batch.records = []
          }

          if (roundEnded) {
            continue
          }

          if (pausedWhileDelivering) {
            continue
          }

          /*
            Advance the offsets only once every record of the partition was delivered, so that a suspended
            delivery never commits or skips the records it still retains. The last batch can be a control one.
          */
          if (recordsBatches.length > 0) {
            const lastBatch = recordsBatches[recordsBatches.length - 1]
            const leaderEpoch = this.#partitionsEpochs.get(key)!
            const offset = lastBatch.firstOffset + BigInt(lastBatch.lastOffsetDelta) + 1n
            this.#offsetsToFetch.set(key, offset)

            if (batchSize) {
              if (this.#closed || this.destroyed) {
                return false
              }

              if (pending) {
                canPush = this.#pushBatch(topic, partition, leaderEpoch, pending, pendingContexts, offset)
                if (this.#closed || this.destroyed) {
                  return false
                }
              }
            }

            // Do not autocommit records from a batch that was never pushed.
            if (autocommit) {
              this.#offsetsToCommit.set(key, { topic, partition, offset, leaderEpoch })
            }
          }

          // The partition is complete, a resumed delivery skips it
          requestedOffsets.delete(key)
        }

        cursor.partition = 0
      }

      if (cursor.nextRound < 0n) {
        break
      }

      cursor.topic = 0
      cursor.round = cursor.nextRound
      cursor.nextRound = -1n
    }

    this.#cursors.delete(response)

    if (this.#autocommitEnabled && !this.#autocommitInterval) {
      this[kAutocommit]()
    }

    if (this.#maxFetches > 0 && ++this.#fetches >= this.#maxFetches) {
      this.push(null)
      return false
    }

    // Schedule the next fetch only when the readable buffer still has room.
    // When push() returns false, the buffer is above highWaterMark —
    // continuing to fetch would defeat Node.js backpressure and cause
    // unbounded memory growth (see #260).
    //
    // When canPush is false, the fetch loop restarts via two mechanisms:
    //  1. _read() — called by Node.js when the buffer drains below
    //     highWaterMark in both pull and flowing modes.
    //  2. resume() — when pipeline()/pipe() transitions from paused to
    //     unpaused after downstream backpressure releases, resume()
    //     explicitly schedules process.nextTick(#fetch) (see #254).
    //
    // process.nextTick yields control back to the event loop between fetch
    // cycles, ensuring heartbeats, commits, and other I/O are not starved
    // by a tight fetch loop. It also avoids growing the call stack if
    // metadata/fetch callbacks fire synchronously.
    if (canPush) {
      process.nextTick(() => {
        this.#fetch()
      })
    }

    return false
  }

  // Delivers a response, unless the delivery of a previous one is suspended: then it waits behind it.
  #deliver (...residual: FetchResidual): void {
    if (this.#residuals.length > 0 || this.#pushRecords(...residual)) {
      this.#residuals.push(residual)
    }
  }

  #pushBatch (
    topic: string,
    partition: number,
    leaderEpoch: number,
    messages: Message<Key, Value, HeaderKey, HeaderValue>[],
    diagnosticContexts: DiagnosticContext<unknown>[] | undefined,
    commitOffset: bigint
  ): boolean {
    const last = messages[messages.length - 1]
    const batch: MessagesBatch<Key, Value, HeaderKey, HeaderValue> = {
      topic,
      partition,
      messages,
      firstOffset: messages[0].offset,
      lastOffset: last.offset,
      leaderEpoch: last.leaderEpoch,
      commit: (this.#autocommitEnabled
        ? noopCallback
        : this.#commit.bind(this, topic, partition, commitOffset, leaderEpoch)) as Message['commit'],
      toJSON: messagesBatchToJSON
    }

    try {
      this.#metricsConsumedMessages?.inc(messages.length)
      if (diagnosticContexts) {
        for (const context of diagnosticContexts) {
          consumerReceivesChannel.asyncStart.publish(context)
        }
      }
      this[kPendingCommitTargets]?.set(partitionKey(topic, partition), commitOffset)
      const canPush = this.push(batch)
      if (diagnosticContexts) {
        for (const context of diagnosticContexts) {
          consumerReceivesChannel.asyncEnd.publish(context)
        }
      }
      return canPush
    } catch (error) {
      if (diagnosticContexts) {
        for (const context of diagnosticContexts) {
          context.error = error
          consumerReceivesChannel.error.publish(context)
        }
      }
      this.destroy(new UserError('Failed to process a message.', { cause: error }))
      return false
    }
  }

  [kUpdateCommittedOffset] (topic: string, partition: number, offset: bigint): void {
    if (this.#deletedTopics.has(topic)) {
      return
    }

    const key = partitionKey(topic, partition)
    const previous = this.#offsetsCommitted.get(key)

    if (typeof previous === 'undefined' || previous < offset) {
      this.#offsetsCommitted.set(key, offset)
    }
  }

  // Manual commits share offsetsToCommit/autocommitInflight with kAutocommit instead of
  // calling Consumer#commit directly. A raw one-shot call here has no way to stop two
  // concurrent commits on the same partition from racing: whichever response the broker
  // processes last wins regardless of offset value, so a lower offset can silently overwrite
  // a higher one that already landed. Funnelling through the same single-flight/monotonic-merge
  // machinery as autocommit coalesces same-partition calls into one in-flight request.
  #commit (
    topic: string,
    partition: number,
    offset: bigint,
    leaderEpoch: number,
    callback?: CallbackWithPromise<void>,
    revoked = false
  ): void | Promise<void> {
    if (!callback) {
      callback = createPromisifiedCallback<void>()
    }

    // No-op if this partition is no longer assigned. After an eager rebalance the revoked
    // partition's messages may still be buffered here; committing them with the new
    // generationId is accepted by Kafka and would advance the committed offset, causing the
    // new owner to skip those messages permanently.
    if ((this.#processing && revoked) || !this.#assignmentsForTopic(topic)?.partitions.includes(partition)) {
      this.#commitSkipped(topic, partition, offset)
      callback(null)
      return callback[kCallbackPromise]!
    }

    const key = partitionKey(topic, partition)

    const current = this.#offsetsToCommit.get(key)
    if (!current || current.offset < offset) {
      this.#offsetsToCommit.set(key, { topic, partition, offset, leaderEpoch })
    }

    let waiters = this.#commitWaiters.get(key)
    if (!waiters) {
      waiters = []
      this.#commitWaiters.set(key, waiters)
    }
    waiters.push({ offset, callback: callback! })

    // With commitLinger, the commits made in the meantime are sent in the same request
    if (this.#commitLinger > 0 && !this.destroyed) {
      this.#scheduleCommit()
      return callback[kCallbackPromise]!
    }

    this[kAutocommit]()

    return callback[kCallbackPromise]!
  }

  #scheduleCommit (): void {
    if (this.#commitLingerTimeout) {
      return
    }

    this.#commitLingerTimeout = setTimeout(() => {
      this.#commitLingerTimeout = null
      this[kAutocommit]()
    }, this.#commitLinger)
  }

  [kHasLingeringCommits] (): boolean {
    return this.#commitLinger > 0 && this.#offsetsToCommit.size > 0
  }

  // Sends the commits waiting for commitLinger at once, before the stream or the consumer is closed and before an
  // eager rejoin, as they would have been sent already without the linger. The caller is closing or rejoining, so a
  // rejoin-required error does not destroy the stream. With dropOnError, the offsets whose commit failed are not
  // tried again: their promises have already been rejected.
  [kFlushLingeringCommits] (callback: Callback<void>, dropOnError: boolean = false): void {
    if (this.#commitLingerTimeout) {
      clearTimeout(this.#commitLingerTimeout)
      this.#commitLingerTimeout = null
    }

    if (!this[kHasLingeringCommits]()) {
      callback(null)
      return
    }

    this.#flushingLingeringCommits = true
    this[kAutocommit](error => {
      this.#flushingLingeringCommits = false

      if (error && dropOnError) {
        // The commits made during the flush still wait for theirs
        for (const key of this.#offsetsToCommit.keys()) {
          if (!this.#commitWaiters.has(key)) {
            this.#offsetsToCommit.delete(key)
          }
        }
      }

      callback(error)
    })
  }

  // Settles every waiter whose requested offset is covered by a commit that just landed for
  // its partition (offset is the monotonic max merged from possibly several manual commits, so
  // it covers every waiter queued before this flush's snapshot was taken). A waiter added after
  // the snapshot keeps waiting for the next flush, triggered by the caller of this method.
  #settleCommitWaiters (topic: string, partition: number, offset: bigint, error: Error | null): void {
    const key = partitionKey(topic, partition)
    const waiters = this.#commitWaiters.get(key)
    if (!waiters) {
      return
    }

    const remaining: Array<{ offset: bigint; callback: Callback<void> }> = []
    for (const waiter of waiters) {
      if (waiter.offset <= offset) {
        waiter.callback(error)
      } else {
        remaining.push(waiter)
      }
    }

    if (remaining.length > 0) {
      this.#commitWaiters.set(key, remaining)
    } else {
      this.#commitWaiters.delete(key)
    }
  }

  #rejectCommitWaiters (): void {
    const error = new UserError('The stream was closed before the offset could be committed.')

    // Detach the waiters before calling them: a callback can commit again, which queues a new waiter and rejects it
    const pending = Array.from(this.#commitWaiters)
    this.#commitWaiters.clear()

    for (const [key, waiters] of pending) {
      // The offset must not be sent later, as its commits have been rejected
      this.#offsetsToCommit.delete(key)

      for (const { callback } of waiters) {
        callback(error)
      }
    }
  }

  [kAutocommit] (callback?: Callback<void>): void {
    // A commit is already running: report its outcome to the caller rather than
    // starting a second one, so a cooperative rebalance waits for the in-flight
    // commit instead of proceeding as if nothing was pending.
    if (this.#autocommitInflight) {
      if (callback) {
        // A commit which fails with a rejoin-required error destroys the stream, and a destroyed
        // stream never emits 'autocommit' again. Settle on whichever comes first so an awaiting
        // rebalance cannot deadlock on a stream that is going away.
        const onAutocommit = (error: Error | null): void => {
          this.removeListener('close', onClose)

          // The in-flight commit only carried the offsets queued when it was sent. Flush the ones
          // queued since as well, or the cooperative rebalance revokes them uncommitted.
          if (!error) {
            this[kAutocommit](callback)
            return
          }

          callback(error)
        }
        const onClose = (): void => {
          this.removeListener('autocommit', onAutocommit)
          callback(null)
        }

        this.once('autocommit', onAutocommit)
        this.once('close', onClose)
      }

      // Any offset queued by a manual commit while this flush is in flight is picked up by
      // the follow-up flush triggered right after this one settles (see below).
      return
    }

    if (this.#offsetsToCommit.size === 0) {
      callback?.(null)
      return
    }

    // Skip this tick while the consumer is mid-(re)join: a commit attempted here would fail
    // with a rejoin-required error (ILLEGAL_GENERATION/UNKNOWN_MEMBER_ID/REBALANCE_IN_PROGRESS),
    // and — since this runs on its own timer, independently of the group's own rejoin flow —
    // each such failure calls joinGroup again. With a short autocommit interval and many
    // consumers in the group, this can fire fresh JoinGroups fast enough that the group never
    // completes a rebalance round. Leave the offsets queued; they are committed once the
    // consumer becomes active again (next tick, or the final flush on close/destroy). On a
    // destroyed stream the manual commits are rejected instead, see below.
    // A caller-supplied callback means an explicitly requested flush (the cooperative rebalance
    // commits before revoking partitions) rather than a timer tick: it awaits this commit
    // instead of rejoining on failure, so it must not be skipped or the revoked offsets are lost.
    const draining = this[kPendingCommitTargets] && this.#consumer[kRevokingPartitions]
    if (!callback && !this.#consumer.isActive() && !draining) {
      // A destroyed stream no longer listens for consumer:group:join, so nothing would send the manual commits still
      // waiting: reject them, so that the callers know that their offsets were not committed.
      if (this.destroyed) {
        this.#rejectCommitWaiters()
      }

      return
    }

    const snapshot = new StreamCommit(Array.from(this.#offsetsToCommit.values()))
    this.#autocommitInflight = snapshot
    this.#offsetsToCommit.clear()

    this.#consumer.commit(snapshot, error => {
      this.#autocommitInflight = undefined
      // The waiters of revoked partitions have already been settled. Neither a late success
      // nor a failure may settle new waiters, retry old offsets or close the new assignment.
      const { offsets } = snapshot

      if (error) {
        this.emit('autocommit', error)
        if (offsets.length === 0) {
          callback?.(error)
          this.#flushWaitingCommits()
          return
        }

        // Only destroy the stream when the broker requires a group rejoin
        // (ILLEGAL_GENERATION, UNKNOWN_MEMBER_ID, REBALANCE_IN_PROGRESS).
        // Transient coordinator errors must not tear down the consumption loop.
        if (findErrorBy(error, 'needsRejoin', true)) {
          // All manual waiters must observe the membership failure, including those queued mid-flush.
          for (const waiters of this.#commitWaiters.values()) {
            for (const waiter of waiters) {
              waiter.callback(error)
            }
          }
          this.#commitWaiters.clear()
          if (this.#flushingLingeringCommits) {
            this.#offsetsToCommit.clear()
            callback?.(error)
            return
          }

          if (this[kPendingCommitTargets] && this.#consumer[kRevokingPartitions]) {
            // The outer rebalance is recovering membership. Do not replay rejected commits after it.
            this.#offsetsToCommit.clear()
          } else {
            this.destroy(error)
          }
        } else {
          // Keep offsets produced while the commit was in flight, and retry the failed snapshot
          // without replacing a newer offset for the same partition.
          for (const offset of offsets) {
            if (this.#deletedTopics.has(offset.topic)) {
              continue
            }
            const key = partitionKey(offset.topic, offset.partition)
            const current = this.#offsetsToCommit.get(key)
            if (!current || current.offset < offset.offset) {
              this.#offsetsToCommit.set(key, offset)
            }
          }

          // Report the failure to whichever manual commits were part of this snapshot. The
          // offset stays queued above and is retried by the next flush regardless.
          for (const offset of offsets) {
            this.#settleCommitWaiters(offset.topic, offset.partition, offset.offset, error)
          }

          // A manual commit queued for a different, newer offset while this flush was in
          // flight was not part of the failed snapshot and must not wait on this stream's
          // autocommit timer (or never, if autocommit is disabled) to get its own attempt.
          if (this.#commitWaiters.size > 0) {
            this[kAutocommit]()
          }
        }
        callback?.(error)
        return
      }

      for (const { topic, partition, offset } of offsets) {
        if (this.#processor && this.#mode !== MessagesStreamModes.COMMITTED) {
          const assignment = this.#assignedPartitions.get(partitionKey(topic, partition))
          if (assignment) {
            assignment.resumeOffset = offset
          }
        }
        this[kUpdateCommittedOffset](topic, partition, offset)
        this.#settleCommitWaiters(topic, partition, offset, null)
      }

      this.emit('autocommit', null, offsets)
      callback?.(null)

      this.#flushWaitingCommits()
    })
  }

  // Manual commits queued during the previous flush still need their own request.
  #flushWaitingCommits (): void {
    if (this.#commitWaiters.size === 0) {
      return
    }

    if (this.#commitLinger > 0 && !this.destroyed) {
      this.#scheduleCommit()
    } else {
      this[kAutocommit]()
    }
  }

  // A skipped commit is not an error, but it explains why the new owner of the partition consumes the messages again
  #commitSkipped (topic: string, partition: number, offset: bigint): void {
    this.#consumer.emitWithDebug('consumer', 'group:commit:skipped', {
      groupId: this.#consumer.groupId,
      generationId: this.#consumer.generationId,
      topic,
      partition,
      offset
    })
  }

  #refreshOffsets (callback: Callback<void>) {
    this.#forgetRevokedPartitions()

    /* c8 ignore next 4 - Hard to test */
    if (this.#topics.length === 0) {
      callback(null)
      return
    }

    // A ListOffsets request started before a deletion cannot confirm a recreation.
    const offsetsEpoch = this.#offsetsEpoch
    this.#consumer.listOffsets(
      {
        topics: this.#topics,
        timestamp:
          this.#mode === MessagesStreamModes.EARLIEST ||
          (this.#mode !== MessagesStreamModes.LATEST && this.#fallbackMode === MessagesStreamFallbackModes.EARLIEST)
            ? ListOffsetTimestamps.EARLIEST
            : ListOffsetTimestamps.LATEST
      },
      (error, offsets) => {
        if (error) {
          /* c8 ignore next 4 - Hard to test */
          if (this.#closed || this.closed || this.destroyed) {
            callback(null)
            return
          }

          callback(error)
          return
        }

        for (const topic of this.#deletedTopics) {
          if (
            offsetsEpoch === this.#offsetsEpoch &&
            offsets!.has(topic) &&
            this.#consumer.currentMetadata?.topics.get(topic)?.partitionsCount
          ) {
            this.#deletedTopics.delete(topic)
          }
        }

        if (this.#mode !== MessagesStreamModes.COMMITTED) {
          if (
            this.#mode === MessagesStreamModes.MANUAL &&
            this.#fallbackMode === MessagesStreamFallbackModes.DURATION
          ) {
            this.#assignOffsetsWithFallbackDuration(offsets!, new Map(), callback)
            return
          }

          this.#assignOffsets(offsets!, new Map(), callback)
          return
        }

        // Now restore group offsets
        const topics: GroupAssignment[] = []
        for (const topic of this.#topics) {
          const assignment = this.#assignmentsForTopic(topic)

          if (!assignment) {
            continue
          }

          topics.push(assignment)
        }

        if (!topics.length) {
          // No assignment yet: do not seed fallback offsets for the whole topic.
          // consumer:group:join will refresh once partitions are assigned.
          this.emit('offsets')
          callback(null)
          return
        }

        this.#consumer.listCommittedOffsets({ topics }, (error, commits) => {
          if (error) {
            /* c8 ignore next 4 - Hard to test */
            if (this.#closed || this.closed || this.destroyed) {
              callback(null)
              return
            }

            callback(error)
            return
          }

          if (this.#fallbackMode === MessagesStreamFallbackModes.DURATION) {
            this.#assignOffsetsWithFallbackDuration(offsets!, commits!, callback)
            return
          }

          this.#assignOffsets(offsets!, commits!, callback)
        })
      }
    )
  }

  #scheduleRefreshOffsetsAndFetch () {
    // The epoch is bumped right below, so revocations need no separate invalidation here.
    this.#forgetRevokedPartitions()

    // Invalidate outstanding fetches immediately, not only after restoration completes.
    this.#offsetsEpoch++
    this.#pendingDeserializations = 0
    this.#backoffFetchPending = false

    /* c8 ignore next 4 - Hard to test */
    if (this.#refreshOffsetsInflight) {
      this.#refreshOffsetsPending = true
      return
    }

    this.#refreshOffsetsInflight = true

    this.#refreshOffsets(error => {
      const wasPending = this.#refreshOffsetsPending
      this.#refreshOffsetsInflight = false
      this.#refreshOffsetsPending = false

      if (error) {
        // A failed refresh leaves gained partitions without a position, so fetching cannot safely resume.
        this.destroy(error)
        return
      }

      // A new one was scheduled while the previous one was inflight, we need to run it immediately
      if (wasPending) {
        this.#scheduleRefreshOffsetsAndFetch()
        return
      }

      this.#fetch()
    })
  }

  // Called by the consumer every time its assignments change, including when partitions are
  // only revoked, which does not refresh the offsets.
  [kForgetRevokedPartitions] (): void {
    const assigned = this.#assignedPartitionKeys()
    const pending = this[kPendingCommitTargets]
    if (pending?.size) {
      for (const key of pending.keys()) {
        if (!assigned.has(key)) {
          // Non-committed modes keep their position. Do not resume past records discarded by process().
          const resumeOffset = this.#assignedPartitions.get(key)?.resumeOffset
          if (this.#processor && resumeOffset !== undefined && this.#offsetsToFetch.has(key)) {
            this.#offsetsToFetch.set(key, resumeOffset)
          }
          pending.delete(key)
        }
      }
    }

    if (this.#processor) {
      this.#processor.forgetRevokedPartitions(assigned)
      this.#autocommitInflight?.forgetRevokedPartitions(assigned)
      for (const [key, { topic, partition, offset }] of this.#offsetsToCommit) {
        if (!assigned.has(key)) {
          this.#offsetsToCommit.delete(key)
          this.#commitSkipped(topic, partition, offset)
        }
      }
      // As with message.commit() after revocation, a skipped commit resolves. A request already
      // sent to the broker can still complete, but its response belongs to the old assignment.
      for (const [key, waiters] of this.#commitWaiters) {
        if (!assigned.has(key)) {
          this.#commitWaiters.delete(key)
          for (const { callback } of waiters) {
            callback(null)
          }
        }
      }
    }

    if (this.#forgetRevokedPartitions(assigned)) {
      // A fetch issued before the revocation may still be inflight: invalidate it, otherwise its
      // response would write back the position of the revoked partition.
      // Partitions which are still assigned are fetched again from their current position.
      this.#offsetsEpoch++
      this.#pendingDeserializations = 0
      this.#backoffFetchPending = false
    }
  }

  [kRefreshOffsetsAndFetch] () {
    this.#scheduleRefreshOffsetsAndFetch()
  }

  // When a partition is revoked, the position this stream reached on it is no longer meaningful:
  // another member may have consumed it in the meanwhile, and the records this stream fetched
  // were never committed. If it is kept, #assignOffsets prefers it over the fallback offset when
  // the partition is assigned back without a committed offset, and the stream silently skips
  // every record between the fallback offset and that position.
  //
  // Returns true if any partition was revoked, regardless of the position retention mode.
  #forgetRevokedPartitions (assigned = this.#assignedPartitionKeys()): boolean {
    let forgotten = false
    for (const [key, assignment] of this.#assignedPartitions) {
      if (!assigned.has(key)) {
        assignment.revoked = true
        this.#assignedPartitions.delete(key)
        clearTimeout(this.#partitionBackoffs.get(key))
        this.#partitionBackoffs.delete(key)
        forgotten = true

        if (this.#mode === MessagesStreamModes.COMMITTED) {
          this.#offsetsToFetch.delete(key)
        }
      }
    }

    for (const key of assigned) {
      this.#assignmentFor(key)
    }
    return forgotten
  }

  #assignmentFor (key: string): PartitionAssignment {
    let assignment = this.#assignedPartitions.get(key)
    if (!assignment) {
      assignment = { commit: this.#messageCommitter, revoked: false }
      this.#assignedPartitions.set(key, assignment)
    }
    return assignment
  }

  // Unknown assignments (not joined yet, or after leaving the group) mean nothing is owned.
  #assignedPartitionKeys (): Set<string> {
    const assigned = new Set<string>()
    for (const topic of this.#topics) {
      const assignment = this.#assignmentsForTopic(topic)

      if (!assignment) {
        continue
      }

      for (const partition of assignment.partitions) {
        assigned.add(partitionKey(topic, partition))
      }
    }

    return assigned
  }

  // The offsets listed for the DURATION fallback mode are the latest ones. A partition which would start from them,
  // because it has no committed offset and no position, starts instead from the first record whose timestamp is
  // not older than fallbackDuration. It keeps the latest offset if it has no such record.
  #assignOffsetsWithFallbackDuration (offsets: Offsets, commits: Offsets, callback: Callback<void>) {
    const assigned = this.#mode === MessagesStreamModes.COMMITTED ? this.#assignedPartitionKeys() : undefined
    const durationPartitions = new Map<string, number[]>()

    for (const [topic, partitions] of offsets) {
      const topicCommits = commits.get(topic)

      for (let i = 0; i < partitions.length; i++) {
        const key = partitionKey(topic, i)

        if ((assigned && !assigned.has(key)) || this.#offsetsToFetch.has(key) || (topicCommits?.[i] ?? -1n) >= 0n) {
          continue
        }

        let topicPartitions = durationPartitions.get(topic)
        if (!topicPartitions) {
          topicPartitions = []
          durationPartitions.set(topic, topicPartitions)
        }
        topicPartitions.push(i)
      }
    }

    if (durationPartitions.size === 0) {
      this.#assignOffsets(offsets, commits, callback)
      return
    }

    this.#listFallbackDurationOffsets(durationPartitions, (error, durationOffsets) => {
      if (error) {
        /* c8 ignore next 4 - Hard to test */
        if (this.#closed || this.closed || this.destroyed) {
          callback(null)
          return
        }

        callback(error)
        return
      }

      const resolved: Offsets = new Map(offsets)

      for (const [topic, partitions] of durationPartitions) {
        const topicOffsets = [...offsets.get(topic)!]
        const found = durationOffsets!.get(topic)

        for (const partition of partitions) {
          const offset = found?.[partition]

          if (typeof offset === 'bigint' && offset >= 0n) {
            topicOffsets[partition] = offset
          }
        }

        resolved.set(topic, topicOffsets)
      }

      this.#assignOffsets(resolved, commits, callback)
    })
  }

  #assignOffsets (offsets: Offsets, commits: Offsets, callback: Callback<void>) {
    // In committed mode only the partitions assigned right now get a position. The offsets list covers the
    // whole topic and a response can arrive after a revocation: a position written for a partition this
    // stream does not own would be kept when it is assigned back, instead of resolving its offset again.
    const assigned = this.#mode === MessagesStreamModes.COMMITTED ? this.#assignedPartitionKeys() : undefined

    // A position survives only for the partitions kept through the rebalance, since #forgetRevokedPartitions
    // drops the others. With keepPositionsOnRebalance they continue from it instead of their committed offset,
    // so the records already delivered but not committed yet are not delivered again.
    const kept = new Set<string>()
    const keptCommits = new Map<string, bigint>()
    if (assigned && this.#keepPositionsOnRebalance) {
      for (const key of assigned) {
        if (this.#offsetsToFetch.has(key)) {
          kept.add(key)
        }
      }
    }

    for (const [topic, partitions] of offsets) {
      if (this.#deletedTopics.has(topic)) {
        continue
      }

      for (let i = 0; i < partitions.length; i++) {
        const key = partitionKey(topic, i)

        if (assigned && !assigned.has(key)) {
          continue
        }

        if (!this.#offsetsToFetch.has(key)) {
          this.#offsetsToFetch.set(key, partitions[i])
        }
      }
    }

    for (const [topic, partitions] of commits) {
      for (let i = 0; i < partitions.length; i++) {
        const offset = partitions[i]

        if (assigned && !assigned.has(partitionKey(topic, i))) {
          continue
        }

        if (kept.has(partitionKey(topic, i))) {
          if (offset >= 0n) {
            keptCommits.set(partitionKey(topic, i), offset)
          }

          continue
        }

        if (offset >= 0n) {
          this.#offsetsToFetch.set(`${topic}:${i}`, offset)
        } else if (this.#fallbackMode === MessagesStreamFallbackModes.FAIL) {
          callback(
            new UserError(
              `Topic ${topic} has no committed offset on partition ${i} for group ${this.#consumer.groupId}.`,
              { topic, partition: i, groupId: this.#consumer.groupId }
            )
          )
          return
        }
      }
    }

    // Rebuild the list of offsetsCommitted (which is used for consumer lag) out of the offsets to fetch
    for (const topic of this.#topics) {
      const assignment = this.#assignmentsForTopic(topic)

      // This consumer has no assignment for the topic, continue
      if (!assignment) {
        continue
      }

      const partitions = assignment.partitions

      for (const partition of partitions) {
        const key = partitionKey(topic, partition)
        const committed = this.#offsetsToFetch.get(key)!
        this.#offsetsCommitted.set(key, committed)

        // The position of a kept partition is past its committed offset
        const keptCommit = keptCommits.get(key)
        if (typeof keptCommit !== 'undefined') {
          this.#offsetsCommitted.set(key, keptCommit)
        }
      }
    }

    this.emit('offsets')
    callback(null)
  }

  #assignmentsForTopic (topic: string): GroupAssignment | undefined {
    if (this.#deletedTopics.has(topic)) {
      return
    }

    return this.#consumer.assignments?.find(assignment => assignment.topic === topic)
  }

  #isPartitionPaused (topic: string, partition: number): boolean {
    const paused = this.#pausedPartitions.get(topic)

    if (!paused) {
      return false
    }

    return paused.all ? !paused.partitions.has(partition) : paused.partitions.has(partition)
  }

  #validatePartitionsSelection (topicPartitions: TopicPartitionsSelection[]): void {
    if (!Array.isArray(topicPartitions)) {
      throw new UserError('The partitions must be an array of topics and partitions.')
    }

    for (const selection of topicPartitions) {
      if (typeof selection?.topic !== 'string') {
        throw new UserError('Each entry of the partitions must have a topic.')
      }

      if (!this.#topics.includes(selection.topic)) {
        throw new UserError(`Topic ${selection.topic} is not consumed by this stream.`)
      }

      const partitions = selection.partitions
      if (
        typeof partitions !== 'undefined' &&
        (!Array.isArray(partitions) || !partitions.every(partition => Number.isInteger(partition) && partition >= 0))
      ) {
        throw new UserError(`The partitions of topic ${selection.topic} must be an array of non-negative integers.`)
      }
    }
  }

  #afterClose (error: Error | null) {
    this[kConnections].close(closeError => {
      for (const callback of this.#closeCallbacks) {
        callback(error ?? closeError)
      }

      this.#closeCallbacks = []
    })
  }

  /* c8 ignore next 3 - This is a private API used to debug during development */
  [kInspect] (...args: unknown[]): void {
    this.#consumer[kInspect](...args)
  }

  #beforeDeserialization (
    hook: BeforeDeserializationHook,
    metadata: ClusterMetadata,
    topicIds: Map<string, string>,
    response: FetchResponse,
    requestedOffsets: Map<string, bigint>,
    offsetsEpoch: number
  ) {
    const requests: [Buffer | null, BeforeHookPayloadType, MessageToConsumeWithDeserializationError][] = []

    // Create the pre-deserialization requests
    for (const topicResponse of response.responses) {
      const topic = topicIds.get(topicResponse.topicId)!

      for (const { records: recordsBatches, partitionIndex: partition, errorCode } of topicResponse.partitions) {
        // The broker can return partitions which were not requested when they linger
        // in an incremental fetch session - do not run hooks on their stale records
        if (!requestedOffsets.has(partitionKey(topic, partition))) {
          continue
        }

        // Nor on the records of a paused partition, which are fetched again once it is resumed
        if (this.#pausedPartitions.size > 0 && this.#isPartitionPaused(topic, partition)) {
          continue
        }

        /* c8 ignore next 3 - Hard to test */
        if (errorCode !== 0 || !recordsBatches) {
          continue
        }

        for (const batch of recordsBatches) {
          // Filter control markers
          /* c8 ignore next 3 - Hard to test */
          if (batch.attributes & IS_CONTROL) {
            continue
          }

          for (const message of batch.records as MessageToConsumeWithDeserializationError[]) {
            message.topic = topic
            message.partition = partition

            requests.push([message.key, 'key', message])
            requests.push([message.value, 'value', message])

            for (const [headerKey, headerValue] of message.headers) {
              requests.push([headerKey!, 'headerKey', message])
              requests.push([headerValue!, 'headerValue', message])
            }
          }
        }
      }
    }

    if (requests.length === 0) {
      this.#deliver(metadata, topicIds, response, requestedOffsets, offsetsEpoch)
      return
    }

    this.#pendingDeserializations++
    runAsyncSeries(
      (request, cb) => {
        const [data, type, message] = request

        /*
          Without an error handler a failing hook destroys the stream, as it always did. With one,
          the failure is recorded on the message it belongs to and reported to the handler in
          #pushRecords, together with everything else which can fail while deserializing, so that
          the caller can skip or degrade that single message instead of losing the stream.
        */
        const onHookSettled: Callback<void> = error => {
          if (error && this.#deserializationErrorHandler) {
            message[kDeserializationError] ??= { error, payloadType: type }
            cb(null)
            return
          }

          cb(error)
        }

        const result = hook(data, type, message, onHookSettled) as Promise<void>

        if (typeof result?.then === 'function') {
          result.then(() => onHookSettled(null), onHookSettled)
        }
      },
      requests,
      0,
      error => {
        try {
          if (offsetsEpoch !== this.#offsetsEpoch || this.#maxFetchesReached()) {
            return
          }

          if (error) {
            this.destroy(error)
            return
          }

          this.#deliver(metadata, topicIds, response, requestedOffsets, offsetsEpoch)
        } finally {
          // Invalidated hooks must not alter the current assignment's count or retry wakeup.
          if (offsetsEpoch === this.#offsetsEpoch) {
            this.#pendingDeserializations--
            if (this.#pendingDeserializations === 0 && this.#backoffFetchPending) {
              this.#backoffFetchPending = false
              this[kResumeFetch]()
            }
          }
        }
      }
    )
  }
}
