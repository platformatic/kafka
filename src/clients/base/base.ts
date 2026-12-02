import type { ValidateFunction } from 'ajv'
import { type EventEmitter } from 'node:events'
import {
  createPromisifiedCallback,
  kCallbackPromise,
  runConcurrentCallbacks,
  type CallbackWithPromise
} from '../../apis/callbacks.ts'
import { type API, type Callback } from '../../apis/definitions.ts'
import { getApi, loadApi } from '../../apis/lazy.ts'
import {
  api as apiVersionsV1,
  type ApiVersionsResponse,
  type ApiVersionsResponseApi
} from '../../apis/metadata/api-versions-v1.ts'
import { api as apiVersionsV3 } from '../../apis/metadata/api-versions-v3.ts'
import { type MetadataRequest, type MetadataResponse } from '../../apis/metadata/metadata-v12.ts'
import {
  baseApisChannel,
  baseMetadataChannel,
  createDiagnosticContext,
  notifyCreation,
  type ClientType
} from '../../diagnostic.ts'
import { findErrorBy, GenericError, MultipleErrors, NetworkError, UnsupportedApiError, UserError } from '../../errors.ts'
import { TypedEventEmitter, type TypedEvents } from '../../events.ts'
import { ConnectionPool, type ConnectionPoolEventPayload } from '../../network/connection-pool.ts'
import { type Broker, type Connection } from '../../network/connection.ts'
import { parseBroker } from '../../network/utils.ts'
import { protocolAPIsByName, supportedApis } from '../../protocol/apis.ts'
import { debugDump, loggers } from '../../utils.ts'
import { type Metrics } from '../metrics.ts'
import { clientSoftwareName, clientSoftwareVersion, defaultBaseOptions, defaultPort } from './options.ts'
import {
  type ApiVersionContext,
  type BaseOptions,
  type BrokerWithRack,
  type ClusterMetadata,
  type ClusterTopicMetadata,
  type MetadataOptions
} from './types.ts'
import { baseOptionsValidator, metadataOptionsValidator } from './validators.ts'

let currentInstance = 0

interface KnownBroker extends BrokerWithRack {
  lastSeen: number
}

export interface BaseEvents extends TypedEvents {
  'client:broker:connect': (payload: ConnectionPoolEventPayload) => void
  'client:broker:disconnect': (payload: ConnectionPoolEventPayload & { reason?: 'idle' }) => void
  'client:broker:failed': (payload: ConnectionPoolEventPayload) => void
  'client:broker:drain': (payload: ConnectionPoolEventPayload) => void
  'client:broker:sasl:handshake': (payload: ConnectionPoolEventPayload & { mechanisms: string[] }) => void
  'client:broker:sasl:authentication': (payload: ConnectionPoolEventPayload & { authentication: Buffer }) => void
  'client:broker:sasl:authentication:extended': (
    payload: ConnectionPoolEventPayload & { authentication: Buffer }
  ) => void
  'client:metadata': (metadata: ClusterMetadata) => void
  'client:performWithRetry:retry': (
    operationId: string,
    attempt: number,
    retries: number,
    delay: number,
    broker?: Broker
  ) => void
  'client:close': () => void
}

export class Base<
  OptionsType extends BaseOptions = BaseOptions,
  EventsType extends BaseEvents = BaseEvents
> extends TypedEventEmitter<EventsType> {
  #instance: number
  #clientId: string
  #clientType: ClientType
  #context: unknown
  /** @internal */
  _bootstrapBrokers: Broker[]
  /** @internal */
  _apis: ApiVersionsResponseApi[]
  /** @internal */
  _options: OptionsType
  /** @internal */
  _connections: ConnectionPool
  /** @internal */
  _closed: boolean
  /** @internal */
  _prometheus: Metrics | undefined

  #metadata: ClusterMetadata | undefined
  // Every broker seen in a metadata response, by nodeId. Not reset by clearMetadata.
  #knownBrokers: Map<number, KnownBroker>
  #inflightDeduplications: Map<string, CallbackWithPromise<any>[]>
  #apiVersionsVersions: WeakMap<Connection, 1 | 3>

  constructor (options: OptionsType) {
    super()
    this.setMaxListeners(0)

    this.#clientType = 'base'
    this.#instance = currentInstance++
    this._apis = []
    this.#context = options.context
    this.#apiVersionsVersions = new WeakMap()
    this.#knownBrokers = new Map()

    // Validate options
    this._options = Object.assign({}, defaultBaseOptions as OptionsType) as OptionsType
    for (const [key, value] of Object.entries(options)) {
      if (value !== undefined) {
        this._options[key as keyof OptionsType] = value
      }
    }

    this._validateOptions(this._options, baseOptionsValidator, '/options')
    this.#clientId = options.clientId

    if (typeof this._options.retries === 'boolean') {
      this._options.retries = this._options.retries ? Number.POSITIVE_INFINITY : 0
    }

    // Initialize bootstrap brokers
    this._bootstrapBrokers = []
    for (const broker of options.bootstrapBrokers) {
      this._bootstrapBrokers.push(parseBroker(broker, defaultPort))
    }

    // Initialize main connection pool
    this._connections = this._createConnectionPool()
    this._closed = false

    this.#inflightDeduplications = new Map()

    // Initialize metrics
    if (options.metrics) {
      this._prometheus = options.metrics
    }
  }

  get instanceId (): number {
    return this.#instance
  }

  get clientId (): string {
    return this.#clientId
  }

  get closed (): boolean {
    return this._closed === true
  }

  get type (): ClientType {
    return this.#clientType
  }

  get context (): unknown {
    return this.#context
  }

  get currentMetadata (): ClusterMetadata | undefined {
    return this.#metadata
  }

  get connections (): ConnectionPool {
    return this._connections
  }

  emitWithDebug (section: string | null, name: string, ...args: any[]): boolean {
    if (!section) {
      return this.emit(name, ...args)
    }

    loggers[section]?.({ event: name, payload: args })
    return this.emit(`${section}:${name}`, ...args)
  }

  close (callback: CallbackWithPromise<void>): void
  close (): Promise<void>
  close (callback?: CallbackWithPromise<void>): void | Promise<void> {
    if (!callback) {
      callback = createPromisifiedCallback<void>()
    }

    this._closed = true
    this.emitWithDebug('client', 'close')
    this._connections.close(callback)

    return callback[kCallbackPromise]
  }

  listApis (callback: CallbackWithPromise<ApiVersionsResponseApi[]>): void
  listApis (): Promise<ApiVersionsResponseApi[]>
  listApis (callback?: CallbackWithPromise<ApiVersionsResponseApi[]>): void | Promise<ApiVersionsResponseApi[]> {
    if (!callback) {
      callback = createPromisifiedCallback<ApiVersionsResponseApi[]>()
    }

    baseApisChannel.traceCallback(
      this._listApis,
      0,
      createDiagnosticContext({ client: this, operation: 'listApis' }),
      this,
      callback
    )

    return callback[kCallbackPromise]
  }

  metadata (options: MetadataOptions, callback: CallbackWithPromise<ClusterMetadata>): void
  metadata (options: MetadataOptions): Promise<ClusterMetadata>
  metadata (
    options: MetadataOptions,
    callback?: CallbackWithPromise<ClusterMetadata>
  ): void | Promise<ClusterMetadata> {
    if (!callback) {
      callback = createPromisifiedCallback<ClusterMetadata>()
    }

    const validationError = this._validateOptions(options, metadataOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    this._metadata(options, callback)
    return callback[kCallbackPromise]
  }

  connectToBrokers (nodeIds: number[] | null, callback: CallbackWithPromise<Map<number, Connection>>): void
  connectToBrokers (nodeIds?: number[] | null): Promise<Map<number, Connection>>
  connectToBrokers (
    nodeIds: number[] | null | undefined,
    callback?: CallbackWithPromise<Map<number, Connection>>
  ): void | Promise<Map<number, Connection>> {
    if (!callback) {
      callback = createPromisifiedCallback<Map<number, Connection>>()
    }

    // Fetch the metadata
    this._metadata({ topics: [] }, (error, metadata) => {
      if (error) {
        callback(error)
        return
      }

      let nodes: number[] = []

      if (nodeIds?.length) {
        for (const node of nodeIds) {
          if (metadata!.brokers.has(node)) {
            nodes.push(node)
          }
        }
      } else {
        nodes = Array.from(metadata!.brokers.keys())
      }

      runConcurrentCallbacks<[number, Connection], number>(
        'Connecting to brokers failed.',
        nodes,
        (nodeId, concurrentCallback) => {
          this._getConnection(metadata!.brokers.get(nodeId)!, (error, connection) => {
            if (error) {
              concurrentCallback(error)
              return
            }

            concurrentCallback(null, [nodeId, connection!])
          })
        },
        (error, connections) => {
          if (error) {
            callback(error)
            return
          }

          return callback(null, new Map(connections))
        }
      )
    })

    return callback[kCallbackPromise]
  }

  isActive (): boolean {
    if (this._closed) {
      return false
    }

    return true
  }

  isConnected (): boolean {
    if (this._closed) {
      return false
    }

    return this._connections.isConnected()
  }

  toJSON () {
    const metadata = this.currentMetadata

    // Expose public state without options or user context, and preserve Map contents.
    return {
      instanceId: this.instanceId,
      clientId: this.clientId,
      type: this.type,
      closed: this.closed,
      currentMetadata: metadata && {
        id: metadata.id,
        brokers: Object.fromEntries(metadata.brokers),
        controllerId: metadata.controllerId,
        topics: Object.fromEntries(metadata.topics),
        lastUpdate: metadata.lastUpdate
      },
      connections: this.connections.toJSON()
    }
  }

  /** @internal */
  _createConnectionPool (context?: unknown): ConnectionPool {
    const pool = new ConnectionPool(this.#clientId, {
      ...this._options,
      ownerId: this.#instance,
      context: context ?? this.#context
    })

    this.#forwardEvents(pool, [
      'connect',
      'disconnect',
      'failed',
      'drain',
      'sasl:handshake',
      'sasl:authentication',
      'sasl:authentication:extended'
    ])

    return pool
  }

  /** @internal */
  _listApis (callback: CallbackWithPromise<ApiVersionsResponseApi[]>): void {
    this._performDeduplicated(
      'listApis',
      deduplicateCallback => {
        this._performWithRetry<ApiVersionsResponse>(
          'listApis',
          (retryCallback, attempt) => {
            this._getBootstrapConnection((error, connection) => {
              if (error) {
                retryCallback(error)
                return
              }

              const apiVersionsVersion = this.#apiVersionsVersions.get(connection!)

              const listApisV1 = () => {
                apiVersionsV1(connection!, clientSoftwareName, clientSoftwareVersion, (error, response) => {
                  retryCallback(error, response)
                })
              }

              if (apiVersionsVersion === 1) {
                listApisV1()
                return
              }

              apiVersionsV3(connection!, clientSoftwareName, clientSoftwareVersion, (error, response) => {
                if (!error) {
                  this.#apiVersionsVersions.set(connection!, 3)
                  retryCallback(null, response)
                  return
                }

                if (findErrorBy(error, 'apiId', 'UNSUPPORTED_VERSION')) {
                  this.#apiVersionsVersions.set(connection!, 1)
                  listApisV1()
                  return
                }

                retryCallback(error)
              })
            }, attempt)
          },
          (error, metadata) => {
            if (error) {
              deduplicateCallback(error)
              return
            }

            deduplicateCallback(null, metadata!.apiKeys)
          },
          0
        )
      },
      callback
    )
  }

  /** @internal */
  _metadata (options: MetadataOptions, callback: CallbackWithPromise<ClusterMetadata>): void {
    baseMetadataChannel.traceCallback(
      this.#performMetadata,
      1,
      createDiagnosticContext({ client: this, operation: 'metadata' }),
      this,
      options,
      callback
    )
  }

  /** @internal */
  _checkNotClosed (callback: CallbackWithPromise<any>): boolean {
    if (this._closed) {
      // A closed client never reopens, so this must not be retried.
      const error = new NetworkError('Client is closed.', {
        canRetry: false,
        closed: true,
        instance: this.#instance
      })
      callback(error, undefined)
      return true
    }

    return false
  }

  clearMetadata (): void {
    this.#metadata = undefined
  }

  /** @internal */
  _performWithRetry<ReturnType> (
    operationId: string,
    operation: (callback: Callback<ReturnType>, attempt: number) => void,
    callback: CallbackWithPromise<ReturnType>,
    attempt: number = 0,
    errors: Error[] = [],
    shouldSkipRetry?: (e: Error) => boolean,
    retryLimit?: number,
    maxRetryErrors?: number
  ): void | Promise<ReturnType> {
    const retries = retryLimit ?? (this._options.retries! as number)
    const maxErrors = maxRetryErrors ?? this._options.maxRetryErrors!
    this.emitWithDebug('client', 'performWithRetry', operationId, attempt, retries)

    operation((error, result) => {
      if (error) {
        // Only retry if all the errors in the chain are retriable.
        const retriable = !findErrorBy(error, 'canRetry', false)

        // Keep the first error and the most recent ones, so long retry runs don't grow the list forever.
        if (errors.length >= maxErrors) {
          errors.splice(maxErrors > 1 ? 1 : 0, 1)
        }

        errors.push(error)

        if (attempt < retries && retriable && !shouldSkipRetry?.(error)) {
          function onClose () {
            clearTimeout(timeout)
            errors.push(new UserError(`Client closed while retrying ${operationId}.`))
            callback(new MultipleErrors(`${operationId} failed ${attempt + 1} times.`, errors))
          }

          let delay = this._options.retryDelay
          if (typeof delay === 'function') {
            delay = delay(this, operationId, attempt + 1, retries, error)
          }

          // Only attribute the retry to a broker identified by the direct error.
          const broker = GenericError.isGenericError(error) && Object.hasOwn(error, 'broker') ? error.broker : undefined
          if (typeof broker?.host === 'string' && typeof broker.port === 'number') {
            this.emitWithDebug('client', 'performWithRetry:retry', operationId, attempt, retries, delay, {
              host: broker.host,
              port: broker.port
            })
          } else {
            this.emitWithDebug('client', 'performWithRetry:retry', operationId, attempt, retries, delay)
          }
          const timeout = setTimeout(() => {
            this.removeListener('client:close', onClose)
            try {
              this._performWithRetry(
                operationId,
                operation,
                callback,
                attempt + 1,
                errors,
                shouldSkipRetry,
                retries,
                maxErrors
              )
            } catch (error) {
              errors.push(error)
              callback(new MultipleErrors(`${operationId} failed ${attempt + 1} times.`, errors))
            }
          }, delay)

          this.once('client:close', onClose)
        } else {
          if (attempt > 0) {
            error = new MultipleErrors(`${operationId} failed ${attempt + 1} times.`, errors)
          }

          this.emitWithDebug('client', 'performWithRetry:failed', operationId, retries, errors)
          callback(error)
          return
        }

        return
      }

      // Make sure all previous errors are deleted
      if (errors.length > 0) {
        errors.splice(0, errors.length)
      }

      callback(null, result!)
    }, attempt)

    return callback[kCallbackPromise]
  }

  /** @internal */
  _performDeduplicated<ReturnType> (
    operationId: string,
    operation: (callback: CallbackWithPromise<ReturnType>) => void,
    callback: CallbackWithPromise<ReturnType>
  ): void | Promise<ReturnType> {
    let inflights = this.#inflightDeduplications.get(operationId)

    if (!inflights) {
      inflights = []
      this.#inflightDeduplications.set(operationId, inflights)
    }

    inflights.push(callback)

    if (inflights.length === 1) {
      this.emitWithDebug('client', 'performDeduplicated', operationId)
      operation((error, result) => {
        this.#inflightDeduplications.set(operationId, [])

        for (const cb of inflights!) {
          cb(error, result)
        }

        inflights = []
      })
    }

    return callback[kCallbackPromise]
  }

  /** @internal */
  _getApi<RequestArguments extends Array<unknown>, ResponseType> (
    name: string,
    callback: Callback<API<RequestArguments, ResponseType>>
  ) {
    const id = protocolAPIsByName[name]
    const supported = supportedApis[id]

    if (!supported?.supported) {
      callback(new UnsupportedApiError(`API ${name} is not supported.`))
      return
    }

    // Make sure we have APIs informations
    if (!this._apis.length) {
      this._listApis((error, apis) => {
        if (error) {
          callback(error)
          return
        }

        this._apis = apis!
        this._getApi(name, callback)
      })

      return
    }

    const broker = this._apis.find(api => api.name === name)
    if (!broker) {
      callback(new UnsupportedApiError(`Broker does not support API ${name}.`))
      return
    }

    let candidateVersion = Math.min(broker.maxVersion, supported.maxVersion)
    let overriden = false

    const context: ApiVersionContext = {
      name,
      id,
      candidateVersion,
      client: {
        minVersion: supported.minVersion,
        maxVersion: supported.maxVersion
      },
      broker: {
        minVersion: broker.minVersion,
        maxVersion: broker.maxVersion
      },
      metadata: this.#metadata!
    }

    const override = this._options.apiVersions?.[id]
    if (typeof override !== 'undefined') {
      try {
        const overridenVersion = typeof override === 'number' ? override : override(context)

        if (typeof overridenVersion === 'number') {
          candidateVersion = context.candidateVersion = overridenVersion
          overriden = true
        }
      } catch (error) {
        callback(new UserError('API override callback threw an error.', { cause: error }))
        return
      }
    }

    if (
      !Number.isInteger(candidateVersion) ||
      candidateVersion > supported.maxVersion ||
      candidateVersion > broker.maxVersion ||
      candidateVersion < supported.minVersion ||
      candidateVersion < broker.minVersion
    ) {
      callback(
        new UnsupportedApiError(
          overriden
            ? `Overriden version for API ${name} is not supported.`
            : `No usable implementation found for API ${name}.`,
          context
        )
      )
      return
    }

    // The local range is contiguous, so only the highest common version needs to be loaded.
    const apiName = supported.name.slice(0, 1).toLowerCase() + supported.name.slice(1) + 'V' + candidateVersion
    const loaded = getApi(apiName)
    if (loaded) {
      callback(null, loaded)
      return
    }

    /* c8 ignore next 5 - Only reachable when the package is bundled */
    loadApi(apiName).then(
      api => callback(null, api),
      error => callback(error)
    )
  }

  /** @internal */
  _getConnection (broker: Broker, callback: Callback<Connection>): void {
    this._connections.get(broker, callback)
  }

  /** @internal */
  _getBootstrapConnection (callback: Callback<Connection>, attempt = 0): void {
    // Each address appears once so retry rotation is not skewed
    const candidates = new Map<string, Broker>()
    const discovered = this.#metadata?.brokers.values() ?? []
    for (const broker of [...this._bootstrapBrokers, ...discovered]) {
      const key = `${broker.host}:${broker.port}`
      if (!candidates.has(key)) {
        candidates.set(key, broker)
      }
    }

    let brokers = Array.from(candidates.values())

    if (attempt > 0 && brokers.length > 1) {
      const offset = attempt % brokers.length
      brokers = [...brokers.slice(offset), ...brokers.slice(0, offset)]
    }

    // Known brokers missing from the latest metadata response go last, most recently seen first
    const known = Array.from(this.#knownBrokers.values()).sort((a, b) => b.lastSeen - a.lastSeen)
    for (const broker of known) {
      const key = `${broker.host}:${broker.port}`
      if (!candidates.has(key)) {
        candidates.set(key, broker)
        brokers.push(broker)
      }
    }

    this._connections.getFirstAvailable(brokers, callback)
  }

  /** @internal */
  _validateOptions (
    target: unknown,
    validator: ValidateFunction<unknown>,
    targetName: string,
    throwOnErrors: boolean = true
  ): Error | null {
    if (!this._options.strict) {
      return null
    }

    const valid = validator(target)

    if (!valid) {
      const error = new UserError(this._formatValidationErrors(validator, targetName))

      if (throwOnErrors) {
        throw error
      }

      return error
    }

    return null
  }

  /** @internal */
  /* c8 ignore next 3 -- This is a private API used to debug during development */
  _inspect (...args: unknown[]): void {
    debugDump(`client:${this.#instance}`, ...args)
  }

  /** @internal */
  _formatValidationErrors (validator: ValidateFunction<unknown>, targetName: string) {
    // This is what the errorsText method of ajv returns, without having to load ajv
    const errors = validator.errors ?? []
    const text = errors.length
      ? errors.map(error => `$dataVar$${error.instancePath} ${error.message}`).join(', ')
      : 'No errors'

    return text.replaceAll('$dataVar$', targetName) + '.'
  }

  /** @internal */
  _afterCreate (type: ClientType): void {
    this.#clientType = type
    notifyCreation(type, this)
  }

  #performMetadata (options: MetadataOptions, callback: CallbackWithPromise<ClusterMetadata>): void {
    const expiralDate = Date.now() - (options.metadataMaxAge ?? this._options.metadataMaxAge!)
    let topicsToFetch: string[] = []

    const topics = options.topics ?? []
    // Determine which topics we need to fetch
    if (!this.#metadata || options.forceUpdate) {
      topicsToFetch = topics
    } else {
      for (const topic of topics) {
        const existingTopic = this.#metadata.topics.get(topic)

        if (!existingTopic || existingTopic.lastUpdate < expiralDate) {
          topicsToFetch.push(topic)
        }
      }
    }

    // All topics are already up-to-date, simply return them
    if (this.#metadata && !topicsToFetch.length && !options.forceUpdate) {
      callback(null, {
        ...this.#metadata!,
        topics: new Map(topics.map(topic => [topic, this.#metadata!.topics.get(topic)!]))
      })

      return
    }

    const autocreateTopics = options.autocreateTopics ?? this._options.autocreateTopics

    this._performDeduplicated(
      // Unique key to avoid mixing callbacks
      `metadata-${topics.sort().join(',')}-${autocreateTopics}-${options.forceUpdate}-${options.retries ?? 'default'}-${options.maxRetryErrors ?? 'default'}`,
      deduplicateCallback => {
        this._performWithRetry<MetadataResponse>(
          'metadata',
          (retryCallback, attempt) => {
            this._getBootstrapConnection((error, connection) => {
              if (error) {
                retryCallback(error)
                return
              }

              this._getApi<MetadataRequest, MetadataResponse>('Metadata', (error, api) => {
                if (error) {
                  retryCallback(error)
                  return
                }

                // includeTopicAuthorizedOperations: false. The response's
                // topic_authorized_operations bitfield is parsed but never read
                // by the producer/consumer, and requesting it makes IAM brokers
                // (e.g. MSK) authorize every topic operation and emit a CloudTrail
                // AccessDenied per denied op (CreateTopic/DeleteTopic/...) — pure
                // audit-log noise for permissions the client never exercises.
                api!(connection!, topicsToFetch, autocreateTopics, false, (error, response) => {
                  // Metadata v0-v8 do not carry topic UUIDs. Topic names are stable
                  // surrogates for the consumer paths that use internal topic IDs.
                  if (!error && api!.version <= 8) {
                    for (const topic of response!.topics) {
                      topic.topicId = topic.name!
                    }
                  }

                  retryCallback(error, response)
                })
              })
            }, attempt)
          },
          (error, metadata) => {
            if (error) {
              const unknownTopicError = findErrorBy(error, 'apiCode', 3)
              if (unknownTopicError) {
                const topicIndexMatch = unknownTopicError.path?.match(/\/topics\/(\d+)/)
                /* c8 ignore next 3 - Hard to test  */
                const topicIndex = topicIndexMatch ? parseInt(topicIndexMatch[1]) : -1
                const topicName =
                  topicIndex >= 0 && topicIndex < topicsToFetch.length ? topicsToFetch[topicIndex] : 'unknown'
                deduplicateCallback(new UserError(`Unknown topic ${topicName}.`))
                return
              }

              const hasStaleMetadata = findErrorBy(error, 'hasStaleMetadata', true)

              // Stale metadata, we need to fetch everything again
              if (hasStaleMetadata) {
                this.clearMetadata()
                topicsToFetch = topics
              }

              deduplicateCallback(error)
              return
            }

            const lastUpdate = Date.now()

            if (!this.#metadata) {
              this.#metadata = {
                id: metadata!.clusterId!,
                brokers: new Map(),
                topics: new Map(),
                lastUpdate,
                controllerId: metadata!.controllerId
              }
            } else {
              this.#metadata.lastUpdate = lastUpdate
              this.#metadata.controllerId = metadata!.controllerId
            }

            const brokers: ClusterMetadata['brokers'] = new Map()

            // This should never change, but we act defensively here
            for (const broker of metadata!.brokers) {
              const { host, port, rack } = broker
              brokers.set(broker.nodeId, { host, port, rack })
              this.#knownBrokers.set(broker.nodeId, { host, port, rack, lastSeen: lastUpdate })
            }

            this.#metadata.brokers = brokers
            this.#pruneKnownBrokers(brokers, lastUpdate)

            // Update all the topics in the cache
            for (const { name, topicId: id, partitions: rawPartitions, isInternal } of metadata!.topics) {
              /* c8 ignore next 3 - Sometimes internal topics might be returned by Kafka */
              if (isInternal) {
                continue
              }

              const partitions: ClusterTopicMetadata['partitions'] = []

              for (const rawPartition of rawPartitions.sort((a, b) => a.partitionIndex - b.partitionIndex)) {
                partitions[rawPartition.partitionIndex] = {
                  leader: rawPartition.leaderId,
                  leaderEpoch: rawPartition.leaderEpoch,
                  replicas: rawPartition.replicaNodes,
                  isr: rawPartition.isrNodes,
                  offlineReplicas: rawPartition.offlineReplicas
                }
              }

              this.#metadata.topics.set(name!, { id, partitions, partitionsCount: rawPartitions.length, lastUpdate })
            }

            // Now build the object to return
            const updatedMetadata = {
              ...this.#metadata,
              topics: new Map(topics.map(topic => [topic, this.#metadata!.topics.get(topic)!]))
            }

            this.emitWithDebug('client', 'metadata', updatedMetadata)
            deduplicateCallback(null, updatedMetadata)
          },
          0,
          [],
          undefined,
          options.retries,
          options.maxRetryErrors
        )
      },
      callback
    )
  }

  #pruneKnownBrokers (reported: Map<number, Broker>, now: number): void {
    const { knownBrokersMaxAge, maxAbsentKnownBrokers } = this._options
    const reportedAddresses = new Set(Array.from(reported.values(), ({ host, port }) => `${host}:${port}`))
    const absent: [number, KnownBroker][] = []

    for (const [nodeId, broker] of this.#knownBrokers) {
      if (reported.has(nodeId)) {
        continue
      }

      // An address now reported under another nodeId is never used as a fallback
      if (now - broker.lastSeen > knownBrokersMaxAge! || reportedAddresses.has(`${broker.host}:${broker.port}`)) {
        this.#knownBrokers.delete(nodeId)
      } else {
        absent.push([nodeId, broker])
      }
    }

    // Keep the most recently seen
    if (absent.length > maxAbsentKnownBrokers!) {
      absent.sort((a, b) => a[1].lastSeen - b[1].lastSeen)

      for (const [nodeId] of absent.slice(0, absent.length - maxAbsentKnownBrokers!)) {
        this.#knownBrokers.delete(nodeId)
      }
    }
  }

  #forwardEvents (source: EventEmitter, events: string[]): void {
    for (const event of events) {
      source.on(event, (...args: unknown[]) => {
        this.emitWithDebug('client', `broker:${event}`, ...args)
      })
    }
  }
}
