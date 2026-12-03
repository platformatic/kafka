import { Readable } from 'node:stream'
import {
  type CallbackWithPromise,
  createPromisifiedCallback,
  kCallbackPromise,
  noopCallback,
  runConcurrentCallbacks
} from '../../apis/callbacks.ts'
import { type ShareAcknowledgeResponse } from '../../apis/consumer/share-acknowledge-v2.ts'
import {
  type ShareFetchRequestAcknowledgementBatch,
  type ShareFetchRequestForgottenTopic,
  type ShareFetchRequestTopic,
  type ShareFetchResponse,
  type ShareFetchResponseAcquiredRecords,
  type ShareFetchResponsePartition
} from '../../apis/consumer/share-fetch-v2.ts'
import { ShareAcknowledgeTypes, ShareAcquireModes } from '../../apis/enumerations.ts'
import { findErrorBy, type GenericError, MultipleErrors, ProtocolError, UserError } from '../../errors.ts'
import { protocolErrors } from '../../protocol/errors.ts'
import { type Callback } from '../../apis/definitions.ts'
import { type ConnectionPool } from '../../network/connection-pool.ts'
import { type Broker } from '../../network/connection.ts'
import { type NullableString } from '../../protocol/definitions.ts'
import { IS_CONTROL, type KafkaRecord, type MessageToConsume } from '../../protocol/records.ts'
import { kConnections, kCreateConnectionPool, kGetApi, kMetadata, kOptions } from '../base/base.ts'
import { type ClusterMetadata, type RetryDelayGetter } from '../base/types.ts'
import { type GroupAssignment } from '../consumer/types.ts'
import {
  type BeforeHookPayloadType,
  type Deserializer,
  type DeserializerWithHeaders,
  jsonDeserializer,
  stringDeserializer
} from '../serde.ts'
import { defaultShareFetchOptions } from './options.ts'
import { type ShareConsumer } from './share-consumer.ts'
import {
  ShareAcknowledgementModes,
  type ShareAcknowledgementType,
  ShareAcknowledgementTypes,
  type ShareConsumeOptions,
  type ShareDeserializationErrorAction,
  ShareDeserializationErrorActions,
  type ShareDeserializationErrorContext,
  type ShareDeserializationErrorHandler,
  type ShareMessage,
  type ShareMessageJSON
} from './types.ts'

/* c8 ignore next 3 - Fallback deserializer, nothing to really test */
function noopDeserializer (data?: Buffer): Buffer | undefined {
  return data
}

// The deserializers which do not read the headers of the message they are given
const dataOnlyDeserializers = new Set<unknown>([noopDeserializer, stringDeserializer, jsonDeserializer])

// Share session epochs wrap around to 1, since 0 opens a new session
const maxSessionEpoch = 2 ** 31 - 1

const acknowledgementTypes = new Map<string, number>([
  [ShareAcknowledgementTypes.ACCEPT, ShareAcknowledgeTypes.ACCEPT],
  [ShareAcknowledgementTypes.RELEASE, ShareAcknowledgeTypes.RELEASE],
  [ShareAcknowledgementTypes.REJECT, ShareAcknowledgeTypes.REJECT],
  [ShareAcknowledgementTypes.RENEW, ShareAcknowledgeTypes.RENEW]
])

const deserializationErrorAcknowledgementTypes = new Map<string, number>([
  [ShareDeserializationErrorActions.REJECT, ShareAcknowledgeTypes.REJECT],
  [ShareDeserializationErrorActions.RELEASE, ShareAcknowledgeTypes.RELEASE]
])

interface SharePartition {
  key: string
  topic: string
  topicId: string
  partition: number
}

interface AcknowledgementRange {
  firstOffset: bigint
  lastOffset: bigint
  type: number
  // The message of a renew, whose lock restarts once the broker confirms the renew
  message?: ShareMessage<unknown, unknown, unknown, unknown>
}

interface PendingAcknowledgements {
  partition: SharePartition
  ranges: AcknowledgementRange[]
}

// The share session of the member on a broker. The broker keys it by group and member, so there is only one per broker.
interface ShareSession {
  nodeId: number
  broker: Broker
  // 0 opens the session, and acknowledgements cannot be sent with it
  epoch: number
  inflight: boolean
  // The partitions the broker fetches for this session
  partitions: Map<string, SharePartition>
  // Sent with the next request of the session
  acknowledgements: Map<string, PendingAcknowledgements>
  failures: number
  retryTimeout: NodeJS.Timeout | null
  // Closing the stream waits for the request inflight, so that the acknowledgements of a failed one are not lost
  onSettled: (() => void) | null
}

// A record which was pushed to the stream, but not acknowledged yet
// The broker locks the acquired records for the member, so any session of the member on that broker can acknowledge them
interface BufferedRecord {
  nodeId: number
  partition: SharePartition
  offset: bigint
}

// A record which the application has to acknowledge before its acquisition lock expires
interface UnacknowledgedRecord extends BufferedRecord {
  expiresAt: number
}

type ShareFetchRequestArguments = unknown[]
type ShareAcknowledgeRequestArguments = unknown[]

// Acknowledges a message in the explicit acknowledgement mode. It is shared by all the messages of a stream.
type MessageAcknowledger<Key, Value, HeaderKey, HeaderValue> = (
  message: ShareMessage<Key, Value, HeaderKey, HeaderValue>,
  type: ShareAcknowledgementType
) => void

class ShareConsumedMessage<Key, Value, HeaderKey, HeaderValue> implements ShareMessage<
  Key,
  Value,
  HeaderKey,
  HeaderValue
> {
  #headers: Map<HeaderKey, HeaderValue> | undefined
  #acknowledger: MessageAcknowledger<Key, Value, HeaderKey, HeaderValue>
  key: Key
  value: Value
  headerEntries: Array<[HeaderKey, HeaderValue]>
  topic: string
  partition: number
  timestamp: bigint
  offset: bigint
  deliveryCount: number

  constructor (
    key: Key,
    value: Value,
    headers: Map<HeaderKey, HeaderValue> | undefined,
    headerEntries: Array<[HeaderKey, HeaderValue]>,
    topic: string,
    partition: number,
    timestamp: bigint,
    offset: bigint,
    deliveryCount: number,
    acknowledger: MessageAcknowledger<Key, Value, HeaderKey, HeaderValue>
  ) {
    this.#headers = headers
    this.#acknowledger = acknowledger
    this.key = key
    this.value = value
    this.headerEntries = headerEntries
    this.topic = topic
    this.partition = partition
    this.timestamp = timestamp
    this.offset = offset
    this.deliveryCount = deliveryCount
  }

  // A method rather than a function bound to each message, which would be created whether or not it is called
  acknowledge (type: ShareAcknowledgementType = ShareAcknowledgementTypes.ACCEPT): void {
    this.#acknowledger(this, type)
  }

  // The Map is built when it is first read, since headerEntries already holds the headers
  get headers (): Map<HeaderKey, HeaderValue> {
    if (!this.#headers) {
      this.#headers = new Map(this.headerEntries)
    }

    return this.#headers
  }

  set headers (headers: Map<HeaderKey, HeaderValue>) {
    this.#headers = headers
  }

  toJSON (): ShareMessageJSON<Key, Value, HeaderKey, HeaderValue> {
    return {
      key: this.key,
      value: this.value,
      headers: this.headerEntries.map(([key, value]): [HeaderKey, HeaderValue] => [key, value]),
      topic: this.topic,
      partition: this.partition,
      timestamp: this.timestamp.toString(),
      offset: this.offset.toString(),
      deliveryCount: this.deliveryCount
    }
  }
}

/*
  Fetches the records of the partitions assigned to the member. In the implicit acknowledgement mode a record is
  accepted once the stream has handed it to the application, while in the explicit one the application acknowledges
  it. The acknowledgement is sent with the next request to the same broker. Records which are still buffered, or not
  acknowledged, when the stream is closed are released, so the group delivers them again.
*/
export class ShareMessagesStream<
  Key = Buffer,
  Value = Buffer,
  HeaderKey = Buffer,
  HeaderValue = Buffer
> extends Readable {
  #consumer: ShareConsumer<Key, Value, HeaderKey, HeaderValue>
  #minBytes: number
  #maxBytes: number
  #maxWaitTime: number
  #maxRecords: number
  #keyDeserializer: DeserializerWithHeaders<Key, HeaderKey, HeaderValue>
  #valueDeserializer: DeserializerWithHeaders<Value, HeaderKey, HeaderValue>
  #headerKeyDeserializer: Deserializer<HeaderKey>
  #headerValueDeserializer: Deserializer<HeaderValue>
  #deserializersUseHeaders: boolean
  #deserializationErrorHandler: ShareDeserializationErrorHandler | undefined
  #explicit: boolean
  // Renewing needs version 2 of ShareAcknowledge. It is known once the stream has fetched, which it has done before it
  // delivers any message.
  #renewSupported: boolean
  // The duration of the acquisition locks, from the last ShareFetch response
  #lockDuration: number
  #messageAcknowledger: MessageAcknowledger<Key, Value, HeaderKey, HeaderValue>
  #sessions: Map<number, ShareSession>
  // In the implicit acknowledgement mode, the records pushed to the stream which may still be in its buffer, in the
  // order they were pushed
  #buffered: BufferedRecord[]
  // In the explicit acknowledgement mode, the records pushed to the stream until the application acknowledges them or
  // their acquisition lock expires, in the order they were acquired
  #unacknowledged: Map<ShareMessage<Key, Value, HeaderKey, HeaderValue>, UnacknowledgedRecord>
  // The messages whose acquisition lock expired before the application acknowledged them
  #expired: WeakMap<ShareMessage<Key, Value, HeaderKey, HeaderValue>, UnacknowledgedRecord>
  // A session is only closed once none of its records is buffered or unacknowledged, since closing it releases them
  #lockedPerNode: Map<number, number>
  // Topics of the assignment which do not exist anymore, until the heartbeats bring a new assignment
  #missingTopics: Set<string>
  #missingTopicsAssignment: GroupAssignment[] | null
  #closing: boolean
  // Records are only fetched once the stream has been read
  #readRequested: boolean
  // The buffer is full, so the loop waits for _read
  #waitingForRead: boolean
  #onHeartbeat: () => void;

  // Fetches use their own connections, since a ShareFetch waits up to maxWaitTime and would delay the heartbeats
  [kConnections]: ConnectionPool

  constructor (
    consumer: ShareConsumer<Key, Value, HeaderKey, HeaderValue>,
    options: ShareConsumeOptions<Key, Value, HeaderKey, HeaderValue>
  ) {
    const maxRecords = options.maxRecords ?? defaultShareFetchOptions.maxRecords
    super({ objectMode: true, highWaterMark: options.highWaterMark ?? maxRecords })

    this.#consumer = consumer
    this.#minBytes = options.minBytes ?? defaultShareFetchOptions.minBytes
    this.#maxBytes = options.maxBytes ?? defaultShareFetchOptions.maxBytes
    this.#maxWaitTime = options.maxWaitTime ?? defaultShareFetchOptions.maxWaitTime
    this.#maxRecords = maxRecords
    this.#keyDeserializer =
      options.deserializers?.key ?? (noopDeserializer as DeserializerWithHeaders<Key, HeaderKey, HeaderValue>)
    this.#valueDeserializer =
      options.deserializers?.value ?? (noopDeserializer as DeserializerWithHeaders<Value, HeaderKey, HeaderValue>)
    this.#headerKeyDeserializer = options.deserializers?.headerKey ?? (noopDeserializer as Deserializer<HeaderKey>)
    this.#headerValueDeserializer =
      options.deserializers?.headerValue ?? (noopDeserializer as Deserializer<HeaderValue>)
    this.#deserializersUseHeaders =
      !dataOnlyDeserializers.has(this.#keyDeserializer) || !dataOnlyDeserializers.has(this.#valueDeserializer)
    this.#deserializationErrorHandler = options.onDeserializationError
    this.#explicit = options.acknowledgementMode === ShareAcknowledgementModes.EXPLICIT
    this.#renewSupported = false
    this.#lockDuration = 0
    this.#messageAcknowledger = this.#acknowledgeMessage.bind(this)
    this.#sessions = new Map()
    this.#buffered = []
    this.#unacknowledged = new Map()
    this.#expired = new WeakMap()
    this.#lockedPerNode = new Map()
    this.#missingTopics = new Set()
    this.#missingTopicsAssignment = null
    this.#closing = false
    this.#readRequested = false
    this.#waitingForRead = false
    this[kConnections] = consumer[kCreateConnectionPool]()

    // The assignment arrives with the heartbeats, so they restart a fetch loop waiting for one. They also send the
    // acknowledgements of a loop which is stopped, for instance by a full buffer, before the acquisition locks expire.
    this.#onHeartbeat = () => {
      this.#fetch()
      this.#flushAcknowledgements()
    }

    consumer.on('share-consumer:heartbeat:end', this.#onHeartbeat)
  }

  /* c8 ignore next 3 - Simple getter */
  get consumer (): ShareConsumer<Key, Value, HeaderKey, HeaderValue> {
    return this.#consumer
  }

  close (callback: CallbackWithPromise<void>): void
  close (): Promise<void>
  close (callback?: CallbackWithPromise<void>): void | Promise<void> {
    if (!callback) {
      callback = createPromisifiedCallback<void>()
    }

    if (this.closed) {
      callback(null)
      return callback[kCallbackPromise]
    }

    let closeError: Error | null = null
    const onError = (error: Error) => {
      closeError = error
    }

    this.once('error', onError)
    this.once('close', () => {
      this.removeListener('error', onError)
      callback(closeError)
    })

    if (this.destroyed || this.#closing) {
      return callback[kCallbackPromise]
    }

    this.#closing = true
    this.#releaseUnacknowledged()

    // Ending the stream, rather than destroying it, lets a for await loop finish without an error.
    // The buffered records are released, so they are discarded instead of reaching the application.
    this.removeAllListeners('data')
    this.removeAllListeners('readable')

    // The buffer is emptied before ending the stream, since ending it emits readable synchronously and a listener
    // would read the released records. A for await loop also reads the buffer synchronously.
    while (this.read() !== null) {
      // Nothing to do, the records are discarded
    }

    this.push(null)
    this.resume()

    return callback[kCallbackPromise]
  }

  _read (): void {
    this.#readRequested = true
    this.#waitingForRead = false
    this.#fetch()
  }

  _destroy (error: Error | null, callback: (error?: Error | null) => void): void {
    this.#closing = true
    this.#consumer.removeListener('share-consumer:heartbeat:end', this.#onHeartbeat)
    this.#releaseUnacknowledged()

    // Closing the sessions sends their acknowledgements and releases the records which were not acknowledged
    runConcurrentCallbacks<void, ShareSession>(
      'Closing the share sessions failed.',
      this.#sessions.values(),
      (session, concurrentCallback) => {
        this.#closeSession(session, concurrentCallback)
      },
      () => {
        this.#sessions.clear()

        this[kConnections].close(closeError => {
          callback(error ?? closeError)
        })
      }
    )
  }

  #fetch (): void {
    // Nobody is reading or the buffer is full: _read restarts the loop
    if (this.#closing || this.destroyed || !this.#readRequested || this.#waitingForRead) {
      return
    }

    // Not a member of the group: the next heartbeat restarts the loop
    if (!this.#consumer.isActive()) {
      return
    }

    const assignments = this.#consumer.assignments ?? []

    if (assignments !== this.#missingTopicsAssignment) {
      this.#missingTopics.clear()
      this.#missingTopicsAssignment = assignments
    }

    const existing = assignments.filter(assignment => !this.#missingTopics.has(assignment.topic))

    if (!existing.length) {
      this.#sendRequests(new Map())
      return
    }

    this.#consumer[kMetadata]({ topics: existing.map(assignment => assignment.topic) }, (error, metadata) => {
      if (this.#closing || this.destroyed) {
        return
      }

      // A topic of the assignment was deleted: it is left out until the heartbeats bring a new assignment
      if (error instanceof UserError && findErrorBy(error, 'apiId', 'UNKNOWN_TOPIC_OR_PARTITION')) {
        const missing = (error as UserError & { topic?: string }).topic

        if (missing && assignments === this.#missingTopicsAssignment) {
          this.#missingTopics.add(missing)
          process.nextTick(() => {
            this.#fetch()
          })
        }

        return
      }

      if (error) {
        this.destroy(error)
        return
      }

      this.#sendRequests(this.#partitionsByLeader(metadata!, existing))
    })
  }

  #partitionsByLeader (
    metadata: ClusterMetadata,
    assignments: GroupAssignment[]
  ): Map<number, Map<string, SharePartition>> {
    const partitionsByLeader = new Map<number, Map<string, SharePartition>>()
    const brokers = new Map<number, Broker>()

    for (const { topic, partitions } of assignments) {
      const { id: topicId, partitions: topicPartitions } = metadata.topics.get(topic)!

      for (const partition of partitions) {
        const leader = topicPartitions[partition]?.leader

        // The partition was created after the metadata was loaded, or it has no leader right now
        if (leader === undefined || !metadata.brokers.has(leader)) {
          continue
        }

        let leaderPartitions = partitionsByLeader.get(leader)
        if (!leaderPartitions) {
          leaderPartitions = new Map()
          partitionsByLeader.set(leader, leaderPartitions)
          brokers.set(leader, metadata.brokers.get(leader)!)
        }

        const key = `${topicId}:${partition}`
        leaderPartitions.set(key, { key, topic, topicId, partition })
      }
    }

    for (const [nodeId, broker] of brokers) {
      const session = this.#sessions.get(nodeId)

      if (!session) {
        this.#sessions.set(nodeId, this.#createSession(nodeId, broker))
      } else {
        session.broker = broker
      }
    }

    return partitionsByLeader
  }

  #sendRequests (partitionsByLeader: Map<number, Map<string, SharePartition>>): void {
    this.#acknowledgeDelivered()
    this.#forgetExpired()

    for (const session of Array.from(this.#sessions.values())) {
      if (session.inflight || session.retryTimeout) {
        continue
      }

      const wanted = partitionsByLeader.get(session.nodeId)

      // The broker leads no assigned partition anymore, and no record of the session is left to acknowledge.
      // The session is closed so that it does not keep a slot in the share session cache of the broker.
      if (
        !wanted &&
        !session.partitions.size &&
        !session.acknowledgements.size &&
        !this.#lockedPerNode.get(session.nodeId)
      ) {
        this.#sessions.delete(session.nodeId)

        if (session.epoch > 0) {
          this.#closeSession(session, noopCallback)
        }

        continue
      }

      // A renew cannot be sent with a fetch, so it is sent on its own before fetching again
      if (hasRenew(session.acknowledgements)) {
        this.#sendAcknowledgements(session)
        continue
      }

      // Sessions on brokers which no longer lead any assigned partition still send their acknowledgements
      this.#shareFetch(session, wanted ?? new Map())
    }
  }

  // Sends the acknowledgements of the sessions which are not sending anything else
  #flushAcknowledgements (): void {
    if (this.#closing || this.destroyed || !this.#consumer.isActive()) {
      return
    }

    this.#acknowledgeDelivered()

    for (const session of this.#sessions.values()) {
      if (!session.inflight && !session.retryTimeout && session.acknowledgements.size) {
        this.#sendAcknowledgements(session)
      }
    }
  }

  #sendAcknowledgements (session: ShareSession): void {
    session.inflight = true

    // Acknowledgements cannot be sent with the request which opens a session
    if (session.epoch === 0) {
      this.#sendShareFetch(session, 0, [], [], (error, response) => {
        this.#handleShareFetch(session, [], [], new Map(), error, response, () => {
          this.#sendAcknowledgements(session)
        })
      })
      return
    }

    const acknowledgements = session.acknowledgements
    session.acknowledgements = new Map()
    const sentAt = performance.now()

    this.#sendShareAcknowledge(session, session.epoch, acknowledgements, (error, response) => {
      session.inflight = false

      // The acknowledgement errors of the partitions come with the response
      const errorResponse = (error as GenericError | null)?.response as ShareAcknowledgeResponse | undefined
      if (errorResponse?.errorCode === 0) {
        error = null
        response = errorResponse
      }

      if (!error) {
        session.epoch = nextSessionEpoch(session.epoch)
        this.#reportAcknowledgementErrors(acknowledgements, response!)
        this.#restartRenewedLocks(acknowledgements, response!, sentAt)
      }

      // Closing the stream sends the acknowledgements of a failed request again
      if (this.#closing || this.destroyed) {
        if (error) {
          this.#requeue(session, acknowledgements)

          if (isSessionLost(error)) {
            session.epoch = 0
          }
        }

        this.#settle(session)
        return
      }

      if (error) {
        this.#handleShareFetchError(session, acknowledgements, error)
        return
      }

      session.failures = 0
      process.nextTick(() => {
        this.#fetch()
      })
    })
  }

  #shareFetch (session: ShareSession, wanted: Map<string, SharePartition>): void {
    const topics = new Map<string, ShareFetchRequestTopic>()
    const forgotten = new Map<string, number[]>()
    const sent: SharePartition[] = []
    const removed: SharePartition[] = []
    let acknowledgements: Map<string, PendingAcknowledgements> = new Map()

    const addPartition = (
      partition: SharePartition,
      acknowledgementBatches: ShareFetchRequestAcknowledgementBatch[]
    ) => {
      let topic = topics.get(partition.topicId)
      if (!topic) {
        topic = { topicId: partition.topicId, partitions: [] }
        topics.set(partition.topicId, topic)
      }

      topic.partitions.push({ partitionIndex: partition.partition, acknowledgementBatches })
      sent.push(partition)
    }

    if (session.epoch === 0) {
      // A new session only has the partitions which are assigned now
      for (const partition of wanted.values()) {
        addPartition(partition, [])
      }
    } else {
      acknowledgements = session.acknowledgements
      session.acknowledgements = new Map()

      for (const { partition, ranges } of acknowledgements.values()) {
        addPartition(partition, toAcknowledgementBatches(ranges))
      }

      for (const [key, partition] of wanted) {
        if (!session.partitions.has(key) && !acknowledgements.has(key)) {
          addPartition(partition, [])
        }
      }

      // A partition can be acknowledged and removed from the session with the same request
      for (const partition of new Map([
        ...session.partitions,
        ...sent.map(sent => [sent.key, sent] as const)
      ]).values()) {
        if (!wanted.has(partition.key)) {
          let partitions = forgotten.get(partition.topicId)
          if (!partitions) {
            partitions = []
            forgotten.set(partition.topicId, partitions)
          }

          partitions.push(partition.partition)
          removed.push(partition)
        }
      }
    }

    // Nothing to fetch, acknowledge or remove from the session. A session replaced after an error is still opened
    // when it only has acknowledgements to send, as they cannot be sent with the request which opens it.
    if (!wanted.size && !sent.length && !removed.length && !(session.epoch === 0 && session.acknowledgements.size)) {
      return
    }

    session.inflight = true

    this.#sendShareFetch(
      session,
      // Without partitions to fetch the broker would only wait
      wanted.size ? this.#maxWaitTime : 0,
      Array.from(topics.values()),
      Array.from(forgotten, ([topicId, partitions]) => ({ topicId, partitions })),
      (error, response) => {
        this.#handleShareFetch(session, sent, removed, acknowledgements, error, response)
      }
    )
  }

  #sendShareFetch (
    session: ShareSession,
    maxWaitTime: number,
    topics: ShareFetchRequestTopic[],
    forgottenTopicsData: ShareFetchRequestForgottenTopic[],
    callback: Callback<ShareFetchResponse>
  ): void {
    this[kConnections].get(session.broker, (error, connection) => {
      if (error) {
        callback(error)
        return
      }

      this.#consumer[kGetApi]<ShareFetchRequestArguments, ShareFetchResponse>('ShareFetch', (error, api) => {
        if (error) {
          callback(error)
          return
        }

        const request: ShareFetchRequestArguments = [
          this.#consumer.groupId,
          this.#consumer.memberId,
          session.epoch,
          maxWaitTime,
          this.#minBytes,
          this.#maxBytes,
          this.#maxRecords,
          this.#maxRecords
        ]

        if (api!.version >= 2) {
          request.push(ShareAcquireModes.BATCH_OPTIMIZED, false)
        }

        this.#consumer[kGetApi]('ShareAcknowledge', (error, acknowledgeApi) => {
          this.#renewSupported = !error && acknowledgeApi!.version >= 2
        })

        api!(connection!, ...request, topics, forgottenTopicsData, callback)
      })
    })
  }

  #handleShareFetch (
    session: ShareSession,
    sent: SharePartition[],
    removed: SharePartition[],
    acknowledgements: Map<string, PendingAcknowledgements>,
    error: Error | null,
    response?: ShareFetchResponse,
    onOpened?: () => void
  ): void {
    session.inflight = false

    // The response of a failed partition or acknowledgement still holds the records acquired for the other partitions
    const errorResponse = (error as GenericError | null)?.response as ShareFetchResponse | undefined
    if (errorResponse?.errorCode === 0) {
      error = null
      response = errorResponse
    }

    // The records acquired by this request are released when the session is closed, which also sends the
    // acknowledgements of a failed request
    if (this.#closing || this.destroyed) {
      if (error) {
        this.#requeue(session, acknowledgements)

        if (isSessionLost(error)) {
          session.epoch = 0
        }
      } else {
        session.epoch = nextSessionEpoch(session.epoch)
      }

      this.#settle(session)
      return
    }

    if (error) {
      this.#handleShareFetchError(session, acknowledgements, error)
      return
    }

    session.epoch = nextSessionEpoch(session.epoch)

    if (onOpened) {
      onOpened()
      return
    }

    const partitions = new Map<string, SharePartition>()
    for (const partition of sent) {
      session.partitions.set(partition.key, partition)
      partitions.set(partition.key, partition)
    }

    for (const partition of removed) {
      session.partitions.delete(partition.key)
    }

    // The broker starts the locks when it answers, even after holding the fetch for up to maxWaitTime
    this.#lockDuration = response!.acquisitionLockTimeoutMs
    const expiresAt = performance.now() + this.#lockDuration
    let canPush = true
    const partitionErrors: Error[] = []

    for (const { topicId, partitions: partitionResponses } of response!.responses) {
      for (const partitionResponse of partitionResponses) {
        const key = `${topicId}:${partitionResponse.partitionIndex}`
        const partition = session.partitions.get(key) ?? partitions.get(key)

        /* c8 ignore next 3 - The broker only answers for the partitions of the session */
        if (!partition) {
          continue
        }

        if (partitionResponse.acknowledgeErrorCode !== 0) {
          this.#acknowledgementFailed(
            partition,
            partitionResponse.acknowledgeErrorCode,
            partitionResponse.acknowledgeErrorMessage
          )
        }

        if (partitionResponse.errorCode !== 0) {
          partitionErrors.push(new ProtocolError(partitionResponse.errorCode, partitionResponse.errorMessage))
          continue
        }

        canPush = this.#pushRecords(session, partition, partitionResponse, expiresAt) && canPush

        if (this.#closing || this.destroyed) {
          return
        }
      }
    }

    if (!canPush) {
      this.#waitingForRead = true
    }

    // The other partitions of the session wait too, so that a failing partition does not make the loop spin.
    // All the errors are kept, so that one which cannot be retried is not hidden by one which can.
    if (partitionErrors.length) {
      // The leader moved, or the topic was deleted or recreated
      this.#consumer.clearMetadata()
      this.#retryLater(
        session,
        partitionErrors.length === 1
          ? partitionErrors[0]
          : new MultipleErrors('Fetching some partitions failed.', partitionErrors)
      )
      return
    }

    session.failures = 0

    if (canPush) {
      process.nextTick(() => {
        this.#fetch()
      })
    }
  }

  #handleShareFetchError (
    session: ShareSession,
    acknowledgements: Map<string, PendingAcknowledgements>,
    error: Error
  ): void {
    // The records stay locked for the member, so the acknowledgements of the failed request are sent again
    this.#requeue(session, acknowledgements)

    if (findErrorBy(error, 'hasStaleMetadata', true)) {
      this.#consumer.clearMetadata()
    }

    // The broker might not know the session anymore, or the request might have changed its epoch: a new one is opened.
    // The session is only replaced when retrying, so that closing the stream still closes it on the broker.
    if (this.#retryLater(session, error, isSessionLost(error))) {
      const replacement = this.#createSession(session.nodeId, session.broker)
      replacement.failures = session.failures
      replacement.acknowledgements = session.acknowledgements
      replacement.retryTimeout = session.retryTimeout
      session.retryTimeout = null
      this.#sessions.set(session.nodeId, replacement)
    }
  }

  // Schedules the next request of the session, or destroys the stream when the error cannot be retried
  #retryLater (session: ShareSession, error: Error, retryNow: boolean = false): boolean {
    const options = this.#consumer[kOptions]
    const retries = options.retries as number
    const failures = ++session.failures

    if ((!retryNow && findErrorBy(error, 'canRetry', false)) || failures > retries) {
      this.destroy(error)
      return false
    }

    let delay = options.retryDelay
    if (typeof delay === 'function') {
      delay = (delay as RetryDelayGetter)(this.#consumer, 'shareFetch', failures, retries, error)
    }

    // A lost session is opened again right away, but only once in a row
    if (retryNow && failures === 1) {
      delay = 0
    }

    session.retryTimeout = setTimeout(() => {
      const current = this.#sessions.get(session.nodeId)!
      current.retryTimeout = null
      this.#fetch()
    }, delay)

    return true
  }

  #pushRecords (
    session: ShareSession,
    partition: SharePartition,
    response: ShareFetchResponsePartition,
    expiresAt: number
  ): boolean {
    const acquired = response.acquiredRecords

    if (!acquired.length) {
      return true
    }

    if (acquired.length > 1) {
      acquired.sort((a, b) => (a.firstOffset < b.firstOffset ? -1 : 1))
    }

    const delivered: bigint[] = []
    let canPush = true
    let range = 0

    for (const batch of response.records) {
      // The offsets of transaction markers are acknowledged as gaps below
      if (batch.attributes & IS_CONTROL) {
        continue
      }

      for (const record of batch.records) {
        // The application closed the stream while handling a record: the others are released with the session
        if (this.#closing || this.destroyed) {
          return false
        }

        const offset = batch.firstOffset + BigInt(record.offsetDelta)

        while (range < acquired.length && acquired[range].lastOffset < offset) {
          range++
        }

        // The record was acquired by another member
        if (range === acquired.length || offset < acquired[range].firstOffset) {
          continue
        }

        const message = this.#createMessage(
          session,
          record,
          partition,
          offset,
          batch.firstTimestamp + record.timestampDelta,
          acquired[range].deliveryCount
        )

        delivered.push(offset)

        // The record could not be deserialized: it was acknowledged as the handler said, or the stream failed
        if (!message) {
          if (this.destroyed) {
            return false
          }

          continue
        }

        // Tracked before pushing, as push can hand the record to a data listener synchronously
        if (this.#explicit) {
          this.#unacknowledged.set(message, { nodeId: session.nodeId, partition, offset, expiresAt })
        } else {
          this.#buffered.push({ nodeId: session.nodeId, partition, offset })
        }

        this.#lockedPerNode.set(session.nodeId, (this.#lockedPerNode.get(session.nodeId) ?? 0) + 1)
        canPush = this.push(message)
      }
    }

    this.#acknowledgeGaps(session, partition, acquired, delivered)
    return canPush
  }

  #createMessage (
    session: ShareSession,
    record: KafkaRecord,
    partition: SharePartition,
    offset: bigint,
    timestamp: bigint,
    deliveryCount: number
  ): ShareMessage<Key, Value, HeaderKey, HeaderValue> | null {
    const messageToConsume = record as MessageToConsume
    messageToConsume.topic = partition.topic
    messageToConsume.partition = partition.partition
    let payloadType: BeforeHookPayloadType = 'headerKey'

    try {
      const headers = this.#deserializersUseHeaders ? new Map<HeaderKey, HeaderValue>() : undefined
      const headerEntries: Array<[HeaderKey, HeaderValue]> = []

      for (const [headerKey, headerValue] of record.headers) {
        payloadType = 'headerKey'
        /* c8 ignore next 3 - Header keys and values are never null on the wire */
        const key = this.#headerKeyDeserializer(headerKey ?? undefined, messageToConsume) as HeaderKey
        payloadType = 'headerValue'
        const value = this.#headerValueDeserializer(headerValue ?? undefined, messageToConsume) as HeaderValue
        headers?.set(key, value)
        headerEntries.push([key, value])
      }

      payloadType = 'key'
      const key = this.#keyDeserializer(record.key ?? undefined, headers, messageToConsume) as Key
      payloadType = 'value'
      const value = this.#valueDeserializer(record.value ?? undefined, headers, messageToConsume) as Value

      return new ShareConsumedMessage<Key, Value, HeaderKey, HeaderValue>(
        key,
        value,
        headers,
        headerEntries,
        partition.topic,
        partition.partition,
        timestamp,
        offset,
        deliveryCount,
        this.#messageAcknowledger
      )
    } catch (error) {
      this.#deserializationFailed(session, partition, {
        error,
        payloadType,
        record,
        topic: partition.topic,
        partition: partition.partition,
        offset,
        timestamp,
        deliveryCount
      })

      return null
    }
  }

  // The handler can reject or release the record. Otherwise, or if the handler throws, the stream fails.
  #deserializationFailed (
    session: ShareSession,
    partition: SharePartition,
    context: ShareDeserializationErrorContext
  ): void {
    let action: ShareDeserializationErrorAction = ShareDeserializationErrorActions.FAIL

    if (this.#deserializationErrorHandler) {
      try {
        action = this.#deserializationErrorHandler(context)
      } catch (error) {
        this.destroy(error as Error)
        return
      }
    }

    const type = deserializationErrorAcknowledgementTypes.get(action)

    if (type === undefined) {
      // For instance an async handler, which returns a promise
      const message =
        action === ShareDeserializationErrorActions.FAIL
          ? 'Failed to deserialize a message.'
          : 'The onDeserializationError handler must return "fail", "reject" or "release".'

      this.destroy(new UserError(message, { cause: context.error as Error }))
      return
    }

    this.#acknowledge(session, partition, context.offset, context.offset, type)
  }

  // Offsets of the acquired records which are not delivered, like transaction markers or compacted records
  #acknowledgeGaps (
    session: ShareSession,
    partition: SharePartition,
    acquired: ShareFetchResponseAcquiredRecords[],
    delivered: bigint[]
  ): void {
    let i = 0

    for (const { firstOffset, lastOffset } of acquired) {
      let next = firstOffset

      while (i < delivered.length && delivered[i] <= lastOffset) {
        if (delivered[i] > next) {
          this.#acknowledge(session, partition, next, delivered[i] - 1n, ShareAcknowledgeTypes.GAP)
        }

        next = delivered[i] + 1n
        i++
      }

      if (next <= lastOffset) {
        this.#acknowledge(session, partition, next, lastOffset, ShareAcknowledgeTypes.GAP)
      }
    }
  }

  // Records leave the buffer in the order they were pushed, so the ones which are not in it anymore were handed to the
  // application, whether it reads the stream with an async iterator, a data listener or a pipe
  #acknowledgeDelivered (): void {
    const delivered = this.#buffered.length - this.readableLength

    if (delivered <= 0) {
      return
    }

    for (const record of this.#buffered.splice(0, delivered)) {
      this.#acknowledgeRecord(record, ShareAcknowledgeTypes.ACCEPT)
    }
  }

  #acknowledgeMessage (message: ShareMessage<Key, Value, HeaderKey, HeaderValue>, type: ShareAcknowledgementType): void {
    if (!this.#explicit) {
      throw new UserError('Messages can only be acknowledged with the explicit acknowledgement mode.')
    }

    const acknowledgementType = acknowledgementTypes.get(type)

    if (acknowledgementType === undefined) {
      throw new UserError(`Unsupported acknowledgement type "${type}".`)
    }

    let record = this.#unacknowledged.get(message)

    if (record && record.expiresAt <= performance.now()) {
      this.#expire(message, record)
      record = undefined
    }

    if (!record) {
      // Closing the stream released the record
      if (this.#closing || this.destroyed) {
        return
      }

      const expired = this.#expired.get(message)

      if (!expired) {
        throw new UserError('The message has already been acknowledged.')
      }

      this.#expired.delete(message)
      this.#acknowledgementFailed(
        expired.partition,
        protocolErrors.INVALID_RECORD_STATE.code,
        'The acquisition lock of the record expired.'
      )
      return
    }

    // The record stays locked for the application, which still has to acknowledge it. Its lock restarts once the broker
    // confirms the renew.
    if (acknowledgementType === ShareAcknowledgeTypes.RENEW) {
      if (!this.#renewSupported) {
        throw new UserError('The broker does not support renewing the acquisition locks.')
      }

      this.#renew(message, record)
      return
    }

    this.#unacknowledged.delete(message)
    this.#acknowledgeRecord(record, acknowledgementType)
  }

  // The broker releases a record once its acquisition lock expires, and can deliver it again, even to this member.
  // The record is forgotten, so that acknowledging the old message does not acknowledge the new delivery.
  #expire (message: ShareMessage<Key, Value, HeaderKey, HeaderValue>, record: UnacknowledgedRecord): void {
    this.#unacknowledged.delete(message)
    this.#lockedPerNode.set(record.nodeId, this.#lockedPerNode.get(record.nodeId)! - 1)
    this.#expired.set(message, record)
  }

  #forgetExpired (): void {
    const now = performance.now()

    // The records are in the order they were acquired, so the first one which is still locked ends the search
    for (const [message, record] of this.#unacknowledged) {
      if (record.expiresAt > now) {
        return
      }

      this.#expire(message, record)
    }
  }

  // The broker restarts the lock of a record when it gets the renew, so not before the renew was sent. A record whose
  // renew failed is forgotten like an expired one, since the broker can deliver it again. So is a record whose lock
  // expired before the renew was sent, since the renew would then apply to a new delivery of the record.
  #restartRenewedLocks (
    acknowledgements: Map<string, PendingAcknowledgements>,
    response: ShareAcknowledgeResponse,
    sentAt: number
  ): void {
    const failed = new Set<string>()
    for (const { topicId, partitions } of response.responses) {
      for (const { partitionIndex, errorCode } of partitions) {
        if (errorCode !== 0) {
          failed.add(`${topicId}:${partitionIndex}`)
        }
      }
    }

    for (const [key, { ranges }] of acknowledgements) {
      for (const range of ranges) {
        if (!range.message) {
          continue
        }

        const message = range.message as ShareMessage<Key, Value, HeaderKey, HeaderValue>
        const record = this.#unacknowledged.get(message)

        // The application acknowledged the message meanwhile, or its lock expired
        if (!record) {
          continue
        }

        if (failed.has(key) || record.expiresAt <= sentAt) {
          this.#expire(message, record)
          continue
        }

        // The record moves to the end, so that the records stay in the order their locks expire
        record.expiresAt = sentAt + this.#lockDuration
        this.#unacknowledged.delete(message)
        this.#unacknowledged.set(message, record)
      }
    }
  }

  // A renew cannot be sent with a fetch: it is sent right away when the session is idle, or after its request inflight
  #renew (message: ShareMessage<Key, Value, HeaderKey, HeaderValue>, { nodeId, partition, offset }: BufferedRecord): void {
    const session = this.#sessions.get(nodeId)!
    this.#acknowledge(session, partition, offset, offset, ShareAcknowledgeTypes.RENEW, message)

    if (!session.inflight && !session.retryTimeout && this.#consumer.isActive()) {
      this.#sendAcknowledgements(session)
    }
  }

  #acknowledgeRecord ({ nodeId, partition, offset }: BufferedRecord, type: number): void {
    this.#lockedPerNode.set(nodeId, this.#lockedPerNode.get(nodeId)! - 1)
    this.#acknowledge(this.#sessions.get(nodeId)!, partition, offset, offset, type)
  }

  // The records which are buffered, or which the application did not acknowledge, are delivered again by the group
  #releaseUnacknowledged (): void {
    this.#acknowledgeDelivered()
    this.#forgetExpired()

    for (const records of [this.#buffered, this.#unacknowledged.values()]) {
      for (const { nodeId, partition, offset } of records) {
        this.#acknowledge(this.#sessions.get(nodeId)!, partition, offset, offset, ShareAcknowledgeTypes.RELEASE)
      }
    }

    this.#buffered = []
    this.#unacknowledged.clear()
    this.#lockedPerNode.clear()
  }

  #requeue (session: ShareSession, acknowledgements: Map<string, PendingAcknowledgements>): void {
    for (const { partition, ranges } of acknowledgements.values()) {
      for (const { firstOffset, lastOffset, type, message } of ranges) {
        this.#acknowledge(session, partition, firstOffset, lastOffset, type, message)
      }
    }
  }

  #settle (session: ShareSession): void {
    const onSettled = session.onSettled
    session.onSettled = null
    onSettled?.()
  }

  #acknowledge (
    session: ShareSession,
    partition: SharePartition,
    firstOffset: bigint,
    lastOffset: bigint,
    type: number,
    message?: ShareMessage<unknown, unknown, unknown, unknown>
  ): void {
    let pending = session.acknowledgements.get(partition.key)

    if (type === ShareAcknowledgeTypes.RENEW) {
      // A renew is useless when the record already has a pending acknowledgement, or a pending renew
      if (pending?.ranges.some(range => range.firstOffset <= firstOffset && firstOffset <= range.lastOffset)) {
        return
      }
    } else if (pending) {
      // The other acknowledgements replace the pending renews of their records
      pending.ranges = pending.ranges.filter(
        range => range.type !== ShareAcknowledgeTypes.RENEW || range.firstOffset < firstOffset || range.firstOffset > lastOffset
      )
    }

    if (!pending) {
      pending = { partition, ranges: [] }
      session.acknowledgements.set(partition.key, pending)
    }

    pending.ranges.push({ firstOffset, lastOffset, type, message })
  }

  #closeSession (session: ShareSession, callback: CallbackWithPromise<void>): void {
    clearTimeout(session.retryTimeout!)
    session.retryTimeout = null

    // The request inflight is awaited, so that the acknowledgements of a failed one are sent with the closing request
    if (session.inflight) {
      session.onSettled = () => {
        this.#closeSession(session, callback)
      }
      return
    }

    if (session.epoch === 0) {
      if (!session.acknowledgements.size) {
        callback(null)
        return
      }

      // A session replaced after an error is opened first, so that it can send the acknowledgements
      this.#sendShareFetch(session, 0, [], [], error => {
        if (error) {
          callback(null)
          return
        }

        session.epoch = 1
        this.#closeSession(session, callback)
      })
      return
    }

    const acknowledgements = session.acknowledgements
    session.acknowledgements = new Map()

    // A session epoch of -1 closes the session after the acknowledgements. Errors are ignored: if the session is not
    // closed, the broker releases the records when their lock expires.
    this.#sendShareAcknowledge(session, -1, acknowledgements, (error, response) => {
      response ??= (error as GenericError | null)?.response as ShareAcknowledgeResponse | undefined

      if (response) {
        this.#reportAcknowledgementErrors(acknowledgements, response)
      }

      callback(null)
    })
  }

  #sendShareAcknowledge (
    session: ShareSession,
    epoch: number,
    acknowledgements: Map<string, PendingAcknowledgements>,
    callback: Callback<ShareAcknowledgeResponse>
  ): void {
    const topics = new Map<string, ShareFetchRequestTopic>()
    for (const { partition, ranges } of acknowledgements.values()) {
      let topic = topics.get(partition.topicId)
      if (!topic) {
        topic = { topicId: partition.topicId, partitions: [] }
        topics.set(partition.topicId, topic)
      }

      topic.partitions.push({
        partitionIndex: partition.partition,
        acknowledgementBatches: toAcknowledgementBatches(ranges)
      })
    }

    this[kConnections].get(session.broker, (error, connection) => {
      if (error) {
        callback(error)
        return
      }

      this.#consumer[kGetApi]<ShareAcknowledgeRequestArguments, ShareAcknowledgeResponse>('ShareAcknowledge', (
        error,
        api
      ) => {
        if (error) {
          callback(error)
          return
        }

        const request: ShareAcknowledgeRequestArguments = [this.#consumer.groupId, this.#consumer.memberId, epoch]
        if (api!.version >= 2) {
          request.push(hasRenew(acknowledgements))
        }

        api!(connection!, ...request, Array.from(topics.values()), callback)
      })
    })
  }

  #reportAcknowledgementErrors (
    acknowledgements: Map<string, PendingAcknowledgements>,
    response: ShareAcknowledgeResponse
  ): void {
    for (const { topicId, partitions: partitionResponses } of response.responses) {
      for (const { partitionIndex, errorCode, errorMessage } of partitionResponses) {
        const pending = acknowledgements.get(`${topicId}:${partitionIndex}`)

        if (errorCode !== 0 && pending) {
          this.#acknowledgementFailed(pending.partition, errorCode, errorMessage)
        }
      }
    }
  }

  #acknowledgementFailed (partition: SharePartition, errorCode: number, errorMessage: NullableString): void {
    this.#consumer.emitWithDebug('share-consumer', 'acknowledgement:error', {
      groupId: this.#consumer.groupId,
      memberId: this.#consumer.memberId,
      memberEpoch: this.#consumer.memberEpoch,
      topic: partition.topic,
      partition: partition.partition,
      error: new ProtocolError(errorCode, errorMessage)
    })
  }

  #createSession (nodeId: number, broker: Broker): ShareSession {
    return {
      nodeId,
      broker,
      epoch: 0,
      inflight: false,
      partitions: new Map(),
      acknowledgements: new Map(),
      failures: 0,
      retryTimeout: null,
      onSettled: null
    }
  }
}

function nextSessionEpoch (epoch: number): number {
  return epoch === maxSessionEpoch ? 1 : epoch + 1
}

function hasRenew (acknowledgements: Map<string, PendingAcknowledgements>): boolean {
  for (const { ranges } of acknowledgements.values()) {
    if (ranges.some(range => range.type === ShareAcknowledgeTypes.RENEW)) {
      return true
    }
  }

  return false
}

function isSessionLost (error: Error): boolean {
  return (
    !!findErrorBy(error, 'apiId', 'SHARE_SESSION_NOT_FOUND') ||
    !!findErrorBy(error, 'apiId', 'INVALID_SHARE_SESSION_EPOCH')
  )
}

// Adjacent offsets with the same type are acknowledged with a single batch
function toAcknowledgementBatches (ranges: AcknowledgementRange[]): ShareFetchRequestAcknowledgementBatch[] {
  ranges.sort((a, b) => (a.firstOffset < b.firstOffset ? -1 : 1))

  const batches: ShareFetchRequestAcknowledgementBatch[] = []
  let last: ShareFetchRequestAcknowledgementBatch | undefined

  for (const { firstOffset, lastOffset, type } of ranges) {
    if (last && last.acknowledgeTypes[0] === type && last.lastOffset + 1n === firstOffset) {
      last.lastOffset = lastOffset
      continue
    }

    last = { firstOffset, lastOffset, acknowledgeTypes: [type] }
    batches.push(last)
  }

  return batches
}
