import { DynamicBuffer } from '@platformatic/dynamic-buffer'
import fastq from 'fastq'
import { AsyncResource } from 'node:async_hooks'
import { createConnection, isIP, Socket, type NetConnectOpts } from 'node:net'
import { Duplex } from 'node:stream'
import { connect as createTLSConnection, type ConnectionOptions as TLSConnectionOptions, TLSSocket } from 'node:tls'
import {
  type CallbackWithPromise,
  createPromisifiedCallback,
  kCallbackPromise,
  noopCallback
} from '../apis/callbacks.ts'
import { type Callback, type ResponseParser } from '../apis/definitions.ts'
import { allowedSASLMechanisms, SASLMechanisms, type SASLMechanismValue } from '../apis/enumerations.ts'
import * as apiVersionsV1 from '../apis/metadata/api-versions-v1.ts'
import { type ApiVersionsResponse } from '../apis/metadata/api-versions-v3.ts'
import * as apiVersionsV3 from '../apis/metadata/api-versions-v3.ts'
import * as saslAuthenticateV0 from '../apis/security/sasl-authenticate-v0.ts'
import * as saslAuthenticateV1 from '../apis/security/sasl-authenticate-v1.ts'
import * as saslAuthenticateV2 from '../apis/security/sasl-authenticate-v2.ts'
import { type SaslAuthenticateResponse, type SASLAuthenticationAPI } from '../apis/security/sasl-authenticate-v2.ts'
import * as saslHandshakeV1 from '../apis/security/sasl-handshake-v1.ts'
import { clientSoftwareName, clientSoftwareVersion } from '../clients/base/options.ts'
import {
  connectionsApiChannel,
  connectionsConnectsChannel,
  createDiagnosticContext,
  type DiagnosticContext,
  notifyCreation
} from '../diagnostic.ts'
import {
  AuthenticationError,
  findErrorBy,
  type MultipleErrors,
  NetworkError,
  type ProtocolError,
  ResponseError,
  TimeoutError,
  UnexpectedCorrelationIdError,
  UserError
} from '../errors.ts'
import { TypedEventEmitter, type TypedEvents } from '../events.ts'
import { protocolAPIsById } from '../protocol/apis.ts'
import { MIN_POOLED_BUFFER_SIZE, releaseBuffer } from '../protocol/buffer-pool.ts'
import { EMPTY_OR_SINGLE_COMPACT_LENGTH_SIZE, INT32_SIZE } from '../protocol/definitions.ts'
import { saslOAuthBearer, saslPlain, saslScramSha } from '../protocol/index.ts'
import { Reader } from '../protocol/reader.ts'
import { defaultCrypto, type ScramAlgorithm } from '../protocol/sasl/scram-sha.ts'
import { Writer } from '../protocol/writer.ts'
import { loggers } from '../utils.ts'

export interface ConnectionEvents extends TypedEvents {
  connecting: () => void
  timeout: (error: TimeoutError) => void
  error: (error: Error) => void
  connect: () => void
  ready: () => void
  close: () => void
  closing: () => void
  idle: () => void
  'sasl:handshake': (mechanisms: string[]) => void
  'sasl:authentication': (authBytes?: Buffer) => void
  'sasl:authentication:extended': (authBytes?: Buffer) => void
  drain: () => void
}

export type CredentialProvider<T = string> = () => T | Promise<T>

// @deprecated Use CredentialProvider instead
export type SASLCredentialProvider<T> = CredentialProvider<T>

export interface Broker {
  host: string
  port: number
}

export type SASLCustomAuthenticator = (
  mechanism: SASLMechanismValue,
  connection: Connection,
  authenticate: SASLAuthenticationAPI,
  usernameProvider: string | CredentialProvider | undefined,
  passwordProvider: string | CredentialProvider | undefined,
  tokenProvider: string | CredentialProvider | undefined,
  callback: CallbackWithPromise<SaslAuthenticateResponse>
) => void

export interface SASLOptions {
  mechanism: SASLMechanismValue
  username?: string | CredentialProvider
  password?: string | CredentialProvider
  token?: string | CredentialProvider
  oauthBearerExtensions?: Record<string, string> | CredentialProvider<Record<string, string>>
  authenticate?: SASLCustomAuthenticator
  authBytesValidator?: (authBytes: Buffer, callback: CallbackWithPromise<Buffer>) => void
  reauthFraction?: number
  reauthLeadTime?: number
  lazyReauthentication?: boolean
}

export interface KeepAliveOptions {
  initialDelay?: number
  interval?: number
  count?: number
}

export interface SocketFactoryOptions {
  host: string
  port: number
  // The connection's connectTimeout, in milliseconds
  timeout: number
  // Aborted when the attempt times out or the connection is closed before the socket is returned
  signal: AbortSignal
}

// Returns a plain socket or stream to the broker, connected or still connecting. A stream that is not a net.Socket
// (such as an SSH channel) is used as connected. TLS, when configured, is negotiated on it.
export type SocketFactory = (options: SocketFactoryOptions) => Socket | Duplex | Promise<Socket | Duplex>

export interface ConnectionOptions {
  socketFactory?: SocketFactory
  connectTimeout?: number
  requestTimeout?: number
  /**
   * Opt-in failsafe for broker response bytes, excluding the 4-byte length prefix. Unset means unlimited.
   * Exceeding it closes the connection and fails pending requests with a non-retryable NetworkError
   * (responseTooLarge: true), making affected operations inoperable until a human reviews the situation.
   * Reconnecting does not resolve responses that still exceed the limit.
   */
  maxResponseBytes?: number
  maxInflights?: number
  keepAlive?: KeepAliveOptions
  connectionsMaxIdle?: number
  tls?: TLSConnectionOptions
  ssl?: TLSConnectionOptions // Alias for tls
  tlsServerName?: string | boolean
  sasl?: SASLOptions
  ownerId?: number
  handleBackPressure?: boolean
  // Verifies the CRC of the records batches of the Fetch responses
  checkCrcs?: boolean
  context?: unknown
}

export interface Request {
  context?: unknown
  correlationId: number
  apiKey: number
  apiVersion: number
  hasResponseHeaderTaggedFields: boolean
  noResponse: boolean
  // The request as it is written to the socket. It is emptied once written, see toSocketChunks.
  payload: Buffer[]
  parser: ResponseParser<unknown>
  callback: Callback<any>
  diagnostic: Record<string, unknown>
  timeoutHandle: NodeJS.Timeout | null
  timedOut: boolean
}

type PendingRequest = Request & { runInAsyncScope: AsyncResource['runInAsyncScope'] }

function isCertificateVerificationError (error: NodeJS.ErrnoException): boolean {
  const code = error.code ?? ''
  return (
    /^(UNABLE_TO_|SELF_SIGNED_|CERT_)/.test(code) ||
    ['DEPTH_ZERO_SELF_SIGNED_CERT', 'ERR_TLS_CERT_ALTNAME_INVALID', 'HOSTNAME_MISMATCH'].includes(code)
  )
}

/*
  Returns a function which invokes fn in the async context of the resource.

  This is what resource.bind(fn) does, but that also defines properties on each function it returns, and the
  objects which those functions reference then outlive the young generation of the garbage collector. With one
  resource for each request, almost everything which is allocated to produce a message ended up in the old one.
*/
function bindToResource<Argument, ReturnType> (
  resource: AsyncResource,
  fn: (arg: Argument) => ReturnType
): (arg: Argument) => ReturnType {
  return arg => resource.runInAsyncScope(fn, undefined, arg)
}

// Completing a task of a queue starts the next one. If that completes right away as well, it would run inside the
// previous one and a long queue would overflow the stack, so it waits here for the previous one to return.
function createCompletionRunner (): (completion: () => void) => void {
  const completions: (() => void)[] = []
  let running = false

  return completion => {
    completions.push(completion)

    if (running) {
      return
    }

    running = true

    try {
      // This also runs the completions which are added in the meantime
      let next: (() => void) | undefined
      while ((next = completions.shift())) {
        next()
      }
    } finally {
      completions.length = 0
      running = false
    }
  }
}

/*
  Returns the buffers to write to the socket for a request.

  The record batches of a Produce request can be large, and copying them next to the rest of the request doubles
  the memory which is allocated for it. They are written as they are, while the small chunks around them, which
  are a few bytes each, are merged.
*/
function toSocketChunks (writer: Writer): Buffer[] {
  const chunks = writer.buffers
  let large = false

  for (let i = 0; i < chunks.length; i++) {
    if (chunks[i].length >= MIN_POOLED_BUFFER_SIZE) {
      large = true
      break
    }
  }

  if (!large) {
    return [writer.buffer]
  }

  const merged: Buffer[] = []
  let start = 0

  for (let i = 0; i <= chunks.length; i++) {
    if (i < chunks.length && chunks[i].length < MIN_POOLED_BUFFER_SIZE) {
      continue
    }

    if (i - start === 1) {
      merged.push(chunks[start])
    } else if (i > start) {
      merged.push(Buffer.concat(chunks.slice(start, i)))
    }

    if (i < chunks.length) {
      merged.push(chunks[i])
    }

    start = i + 1
  }

  return merged
}

/*
  Invoked once the socket has written a request made of several chunks.

  The buffers are only given back to the pool when the write succeeded: after an error there is no guarantee
  on what the socket is still doing with them, so they are left to the garbage collector.
*/
function releasePayload (request: Request, error?: Error | null): void {
  const payload = request.payload
  request.payload = []

  if (error) {
    return
  }

  for (let i = 0; i < payload.length; i++) {
    releaseBuffer(payload[i])
  }
}

export const ConnectionStatuses = {
  NONE: 'none',
  CONNECTING: 'connecting',
  AUTHENTICATING: 'authenticating',
  REAUTHENTICATING: 'reauthenticating',
  CONNECTED: 'connected',
  CLOSED: 'closed',
  CLOSING: 'closing',
  ERROR: 'error'
} as const

export type ConnectionStatus = keyof typeof ConnectionStatuses
export type ConnectionStatusValue = (typeof ConnectionStatuses)[keyof typeof ConnectionStatuses]

export const defaultOptions = {
  connectTimeout: 5000,
  requestTimeout: 30000,
  maxInflights: 5
}

// @types/node does not declare interval and count yet
type SetKeepAlive = (this: Socket, enable: boolean, initialDelay: number, interval?: number, count?: number) => Socket

let currentInstance = 0

export function validateKeepAliveOptions (keepAlive: KeepAliveOptions | undefined): void {
  // Node.js accepts interval and count from 24.19.0 and 26.4.0; older versions ignore them
  if (
    (keepAlive?.interval !== undefined || keepAlive?.count !== undefined) &&
    Socket.prototype.setKeepAlive.length < 4
  ) {
    throw new UserError('keepAlive.interval and keepAlive.count require Node.js 24.19.0 or 26.4.0 and later.')
  }
}

// A connection attempt opened with a socketFactory, from the call until the connection is up
interface SocketFactoryAttempt {
  // Whether the factory has returned the socket
  attached: boolean
  // The connection is up or failed: the attempt is over
  end: () => void
  // The attempt ran out of time: every waiter gets the timeout
  expire: () => void
  // The attempt timed out: it is over and its signal is aborted
  giveUp: () => void
  // The connection was closed before the factory returned the socket
  abandon: () => void
}

export class Connection extends TypedEventEmitter<ConnectionEvents> {
  #host: string | undefined
  #port: number | undefined
  #options: ConnectionOptions
  #status: ConnectionStatusValue
  #instanceId: number
  #clientId: string | undefined
  #context: unknown
  #ownerId: number | undefined
  #handleBackPressure: boolean
  #correlationId: number
  #nextMessage: number
  // Queued requests must receive the same non-retryable failure as in-flight requests.
  #fatalError: NetworkError | undefined
  #afterDrainRequests: PendingRequest[]
  #payloadQueue: fastq.queue<(callback: CallbackWithPromise<void>) => void>
  #requestsQueue: fastq.queue<(callback: CallbackWithPromise<any>) => void>
  #completePayload = createCompletionRunner()
  #completeRequest = createCompletionRunner()
  #inflightRequests: Map<number, PendingRequest>
  #responseBuffer: DynamicBuffer
  #responseReader: Reader
  #socket!: Socket | Duplex
  // Idle timer of a stream that is not a net.Socket, which has no setTimeout()
  #idleTimer: NodeJS.Timeout | undefined
  #factoryAttempt: SocketFactoryAttempt | undefined
  #socketMustBeDrained: boolean
  #detectMissingTLS: boolean
  #reauthenticationTimeout!: NodeJS.Timeout
  #reauthenticationDue = false
  // Negotiated once per connection: reauthentication runs the same path again.
  #saslAuthenticateApi: SASLAuthenticationAPI | undefined

  constructor (clientId?: string, options: ConnectionOptions = {}) {
    super()
    this.setMaxListeners(0)

    this.#instanceId = currentInstance++
    this.#options = Object.assign({}, defaultOptions)
    for (const [key, value] of Object.entries(options)) {
      if (value !== undefined) {
        this.#options[key as keyof ConnectionOptions] = value
      }
    }
    this.#options.tls ??= this.#options.ssl
    validateKeepAliveOptions(this.#options.keepAlive)
    this.#status = ConnectionStatuses.NONE
    this.#clientId = clientId
    this.#context = options.context
    this.#ownerId = options.ownerId
    this.#handleBackPressure = options.handleBackPressure ?? false
    this.#correlationId = 0
    this.#nextMessage = 0
    this.#fatalError = undefined
    this.#afterDrainRequests = []
    this.#payloadQueue = fastq((op, cb) => op(cb), 1)
    this.#requestsQueue = fastq((op, cb) => op(cb), this.#options.maxInflights! ?? defaultOptions.maxInflights!)
    this.#inflightRequests = new Map()
    this.#responseBuffer = new DynamicBuffer()
    this.#responseReader = new Reader(this.#responseBuffer)
    this.#socketMustBeDrained = false
    this.#detectMissingTLS = !this.#options.tls

    notifyCreation('connection', this)
  }

  /* c8 ignore next 3 - Simple getter */
  get host (): string | undefined {
    return this.#status === ConnectionStatuses.CONNECTING || ConnectionStatuses.CONNECTED ? this.#host : undefined
  }

  /* c8 ignore next 3 - Simple getter */
  get port (): number | undefined {
    return this.#status === ConnectionStatuses.CONNECTING || ConnectionStatuses.CONNECTED ? this.#port : undefined
  }

  get #brokerProperties (): Pick<NetworkError, 'broker'> {
    if (this.#host === undefined || this.#port === undefined) {
      return {}
    }

    return { broker: { host: this.#host, port: this.#port } }
  }

  get instanceId (): number {
    return this.#instanceId
  }

  /* c8 ignore next 3 - Simple getter */
  get ownerId (): number | undefined {
    return this.#ownerId
  }

  get status (): ConnectionStatusValue {
    return this.#status
  }

  get context (): unknown {
    return this.#context
  }

  // For a socketFactory returning a stream that is not a net.Socket, this is that stream.
  get socket (): Socket {
    return this.#socket as Socket
  }

  isConnected (): boolean {
    return this.#status === ConnectionStatuses.CONNECTED
  }

  connect (host: string, port: number, callback?: CallbackWithPromise<void>): void | Promise<void> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    const diagnosticContext = createDiagnosticContext({ connection: this, operation: 'connect', host, port })

    connectionsConnectsChannel.start.publish(diagnosticContext)

    try {
      if (this.#status === ConnectionStatuses.CONNECTED) {
        callback(null)
        return callback[kCallbackPromise]
      }

      this.ready(callback)

      if (this.#status === ConnectionStatuses.CONNECTING) {
        return callback[kCallbackPromise]
      }

      this.#status = ConnectionStatuses.CONNECTING
      this.#fatalError = undefined
      this.#detectMissingTLS = !this.#options.tls

      const connectionOptions: Partial<NetConnectOpts & TLSConnectionOptions> = {
        timeout: this.#options.connectTimeout
      }

      if (typeof this.#options.tlsServerName === 'string' && this.#options.tlsServerName) {
        connectionOptions.servername = this.#options.tlsServerName
      } else if ((this.#options.tlsServerName ?? true) && !isIP(host) && !this.#options.tls?.servername) {
        // Infer SNI only for DNS names, preserving an explicitly configured TLS servername.
        connectionOptions.servername = host
      }

      const connectingSocketTimeoutHandler = () => {
        const error = new TimeoutError(`Connection to ${host}:${port} timed out.`, {
          canRetry: true,
          broker: { host, port }
        })
        diagnosticContext.error = error

        // The attempt is over: an error the socket emits from now on, such as the one of an aborted signal, must be
        // neither reported again nor left unhandled
        this.#socket?.removeListener('error', connectingSocketErrorHandler)
        this.#socket?.once('error', noopCallback)
        this.#socket?.destroy()

        this.#status = ConnectionStatuses.ERROR
        this.#factoryAttempt?.giveUp()

        connectionsConnectsChannel.error.publish(diagnosticContext)
        connectionsConnectsChannel.asyncStart.publish(diagnosticContext)
        this.emit('timeout', error)
        this.emit('error', error)
        connectionsConnectsChannel.asyncEnd.publish(diagnosticContext)
      }

      const connectingSocketErrorHandler = (error: Error) => {
        let cause = error
        const tlsConnectionError = error as NodeJS.ErrnoException

        if (
          this.#options.tls &&
          tlsConnectionError.code === 'ECONNRESET' &&
          tlsConnectionError.message.includes('secure TLS connection was established')
        ) {
          cause = new UserError('TLS handshake failed. Please verify the broker supports TLS.', { cause: error })
        }

        this.#onConnectionError(host, port, diagnosticContext, cause)
      }

      this.emit('connecting')

      this.#host = host
      this.#port = port

      const onSocketConnected = () => {
        this.#endFactoryAttempt()
        this.#socket.removeListener('timeout', connectingSocketTimeoutHandler)
        this.#socket.removeListener('error', connectingSocketErrorHandler)

        this.#socket.on('error', this.#onError.bind(this))
        this.#socket.on('data', this.#onData.bind(this))
        if (this.#handleBackPressure) {
          this.#socket.on('drain', this.#onDrain.bind(this))
        }
        this.#socket.on('close', this.#onClose.bind(this))

        if (this.#socket instanceof Socket) {
          this.#socket.setTimeout(0)
        }

        if (this.#options.sasl) {
          this.#authenticate(host, port, diagnosticContext)
        } else {
          this.#onConnectionSucceed(diagnosticContext)
        }
      }

      // connectedEvent is undefined for a socket that is already connected
      const attachSocket = (socket: Socket | Duplex, connectedEvent: 'connect' | 'secureConnect' | undefined) => {
        this.#socket = socket

        // A stream that is not a net.Socket has no TCP socket to tune
        if (socket instanceof Socket) {
          socket.setNoDelay(true)

          if (this.#options.keepAlive) {
            const { initialDelay, interval, count } = this.#options.keepAlive
            ;(socket.setKeepAlive as SetKeepAlive).call(socket, true, initialDelay ?? 0, interval, count)
          }
        }

        if (connectedEvent) {
          this.#socket.once(connectedEvent, onSocketConnected)
        }

        this.#socket.once('timeout', connectingSocketTimeoutHandler)
        this.#socket.once('error', connectingSocketErrorHandler)

        if (!connectedEvent) {
          onSocketConnected()
        }
      }

      if (typeof this.#options.socketFactory === 'function') {
        this.#openWithSocketFactory(host, port, connectionOptions, diagnosticContext, {
          attach: attachSocket,
          onTimeout: connectingSocketTimeoutHandler,
          onError: connectingSocketErrorHandler
        })
      } else {
        /* c8 ignore next 3 - TLS connection is not tested but we rely on Node.js tests */
        const socket = this.#options.tls
          ? createTLSConnection(port, host, { ...this.#options.tls, ...connectionOptions })
          : createConnection({ ...connectionOptions, port, host })

        attachSocket(socket, this.#options.tls ? 'secureConnect' : 'connect')
      }
    } catch (error) {
      this.#status = ConnectionStatuses.ERROR

      diagnosticContext.error = error
      connectionsConnectsChannel.error.publish(diagnosticContext)

      throw error
    } finally {
      connectionsConnectsChannel.end.publish(diagnosticContext)
    }

    return callback[kCallbackPromise]
  }

  ready (callback: CallbackWithPromise<void>): void
  ready (): Promise<void>
  ready (callback?: CallbackWithPromise<void>): void | Promise<void> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    const cleanup = () => {
      clearTimeout(timeout)
      this.removeListener('connect', onConnect)
      this.removeListener('error', onError)
      this.removeListener('close', onClose)
    }

    const onConnect = () => {
      cleanup()
      callback!(null)
    }

    const onError = (error: Error) => {
      cleanup()
      callback!(error)
    }

    const onClose = () => {
      cleanup()
      callback!(new NetworkError('Connection closed while waiting for ready.', this.#brokerProperties))
    }

    const timeout = setTimeout(() => {
      // A socketFactory attempt fails for every waiter, this one included, through the 'error' event
      if (this.#factoryAttempt) {
        this.#factoryAttempt.expire()
        return
      }

      cleanup()

      // If the connection already failed (e.g. invalid port), don't double-invoke the callback
      if (this.#status === ConnectionStatuses.ERROR || this.#status === ConnectionStatuses.CLOSED) {
        return
      }

      const brokerProperties = this.#brokerProperties
      this.#socket?.destroy()
      callback!(
        new TimeoutError(
          this.#host
            ? `Connection to ${this.#host}:${this.#port} timed out.`
            : `Connection ready timed out after ${this.#options.connectTimeout}ms.`,
          { canRetry: true, ...brokerProperties }
        )
      )
    }, this.#options.connectTimeout)

    this.once('connect', onConnect)
    this.once('error', onError)
    this.once('close', onClose)
    this.emit('ready')

    return callback[kCallbackPromise]
  }

  close (callback: CallbackWithPromise<void>): void
  close (): Promise<void>
  close (callback?: CallbackWithPromise<void>): void | Promise<void> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    clearTimeout(this.#reauthenticationTimeout)

    if (
      this.#status === ConnectionStatuses.CLOSED ||
      this.#status === ConnectionStatuses.ERROR ||
      this.#status === ConnectionStatuses.NONE
    ) {
      callback(null)
      return callback[kCallbackPromise]
    } else if (this.#status === ConnectionStatuses.CLOSING) {
      this.once('close', () => {
        callback(null)
      })

      return callback[kCallbackPromise]
    }

    // A socketFactory has not returned the socket yet: there is nothing to tear down
    if (this.#factoryAttempt && !this.#factoryAttempt.attached) {
      this.#factoryAttempt.abandon()

      this.#status = ConnectionStatuses.CLOSING
      this.emit('closing')
      this.#status = ConnectionStatuses.CLOSED
      this.emit('close')
      callback(null)
      return callback[kCallbackPromise]
    }

    this.#endFactoryAttempt()

    // Ignore all disconnection errors
    this.#socket.removeAllListeners('error')
    this.#socket.once('error', () => {})

    this.#socket.once('close', () => {
      this.#status = ConnectionStatuses.CLOSED
      this.emit('close')
      callback(null)
    })

    this.#status = ConnectionStatuses.CLOSING
    this.emit('closing')
    clearTimeout(this.#idleTimer)
    this.#idleTimer = undefined

    if (this.#socket instanceof Socket) {
      this.#socket.destroySoon()
    } else {
      this.#destroyStreamSoon(this.#socket)
    }

    return callback[kCallbackPromise]
  }

  send<ReturnType> (
    apiKey: number,
    apiVersion: number,
    createPayload: () => Writer | Promise<Writer>,
    responseParser: ResponseParser<ReturnType>,
    hasRequestHeaderTaggedFields: boolean,
    hasResponseHeaderTaggedFields: boolean,
    callback: Callback<ReturnType>,
    context?: unknown
  ) {
    if (
      (this.#status === ConnectionStatuses.REAUTHENTICATING ||
        (this.#status === ConnectionStatuses.CONNECTED && this.#reauthenticationDue)) &&
      // SASL requests must still pass through send() while reauthentication is in progress.
      apiKey !== apiVersionsV1.api.key &&
      apiKey !== saslHandshakeV1.api.key &&
      apiKey !== saslAuthenticateV2.api.key
    ) {
      this.ready(
        AsyncResource.bind((error: Error | null) => {
          if (error) {
            callback(error)
          } else {
            this.send(
              apiKey,
              apiVersion,
              createPayload,
              responseParser,
              hasRequestHeaderTaggedFields,
              hasResponseHeaderTaggedFields,
              callback,
              context
            )
          }
        })
      )

      if (this.#reauthenticationDue) {
        this.reauthenticate()
      }

      return
    }

    // Queue slots can be released by other requests, and socket events run in the socket's context.
    const resource = new AsyncResource('KafkaConnectionSend')

    // Correlation ID is a 32-bit integer in the protocol, so we need to wrap around after 2^31 - 1
    const correlationId = (this.#correlationId + 1) & 0x7fffffff
    this.#correlationId = correlationId

    const diagnostic = createDiagnosticContext({
      connection: this,
      operation: 'send',
      apiKey,
      apiVersion,
      correlationId
    })

    this.#payloadQueue.push(
      bindToResource(resource, (payloadQueueCallback: CallbackWithPromise<void>) => {
        let payloadQueueCompleted = false

        const completePayloadQueue = (): void => {
          if (!payloadQueueCompleted) {
            payloadQueueCompleted = true

            if (this.#payloadQueue.length() > 0) {
              this.#completePayload(() => payloadQueueCallback(null))
            } else {
              payloadQueueCallback(null)
            }
          }
        }

        const onPayloadError = (error: Error): void => {
          diagnostic.error = error
          connectionsApiChannel.error.publish(diagnostic)

          try {
            callback(error)
          } finally {
            completePayloadQueue()
          }
        }

        const onPayload = (payload: Writer): void => {
          try {
            const writer = Writer.create()
            writer
              .appendInt16(apiKey)
              .appendInt16(apiVersion)
              .appendInt32(correlationId)
              .appendString(this.#clientId, false)

            if (hasRequestHeaderTaggedFields) {
              writer.appendTaggedFields()
            }

            writer.appendFrom(payload).prependLength()

            const request: PendingRequest = {
              context,
              runInAsyncScope: resource.runInAsyncScope.bind(resource),
              correlationId,
              apiKey,
              apiVersion,
              parser: responseParser,
              payload: toSocketChunks(writer),
              callback: null as unknown as Callback<any>, // Will be set later
              hasResponseHeaderTaggedFields,
              noResponse: payload.context.noResponse ?? false,
              diagnostic,
              timeoutHandle: null,
              timedOut: false
            }

            this.#requestsQueue.push(
              bindToResource(resource, (fastQueueCallback: CallbackWithPromise<unknown>) => {
                request.callback = fastQueueCallback
                if (!request.noResponse) {
                  // Requests like Fetch and JoinGroup can be held by the broker before it answers.
                  // Node fires a timer after 1 ms when its delay is above 2^31 - 1 ms.
                  request.timeoutHandle = setTimeout(
                    this.#onRequestTimeout.bind(this, request),
                    Math.min(this.#options.requestTimeout! + (payload.context.brokerWait ?? 0), 2 ** 31 - 1)
                  )
                }

                if (this.#socketMustBeDrained) {
                  this.#afterDrainRequests.push(request)
                  return false
                }

                return this.#sendRequest(request)
              }),
              this.#onResponse.bind(this, request, callback)
            )
          } catch (error) {
            onPayloadError(error as Error)
            return
          }

          completePayloadQueue()
        }

        try {
          const payload = createPayload()
          if (typeof (payload as Promise<Writer>).then === 'function') {
            Promise.resolve(payload).then(onPayload, onPayloadError)
          } else {
            onPayload(payload as Writer)
          }
        } catch (error) {
          onPayloadError(error as Error)
        }
      }),
      noopCallback
    )
  }

  reauthenticate (): void {
    if (!this.#options.sasl) {
      return
    }

    const host = this.#host!
    const port = this.#port!
    const diagnosticContext = createDiagnosticContext({ connection: this, operation: 'reauthenticate', host, port })

    this.#reauthenticationDue = false
    this.#status = ConnectionStatuses.REAUTHENTICATING
    clearTimeout(this.#reauthenticationTimeout)
    this.#authenticate(host, port, diagnosticContext)
  }

  #onResponse (request: Request, callback: Callback<any>, error: Error | null, payload?: any): void {
    clearTimeout(request.timeoutHandle!)
    request.timeoutHandle = null
    callback(error, payload)
  }

  #onRequestTimeout (request: Request): void {
    request.timedOut = true
    this.#inflightRequests.delete(request.correlationId)
    this.#afterDrainRequests = this.#afterDrainRequests.filter(r => r !== request)

    const error = new TimeoutError('Request timed out', {
      canRetry: true,
      correlationId: request.correlationId,
      ...this.#brokerProperties
    })

    this.#status = ConnectionStatuses.CLOSING
    this.emit('closing')

    request.callback(error, null)

    this.#socket?.destroy()
  }

  #authenticate (host: string, port: number, diagnosticContext: DiagnosticContext): void {
    if (this.#status === ConnectionStatuses.CONNECTING) {
      this.#status = ConnectionStatuses.AUTHENTICATING
    }

    const { mechanism, username, password, token, oauthBearerExtensions, authenticate } = this.#options.sasl!

    if (!allowedSASLMechanisms.includes(mechanism)) {
      this.#onConnectionError(
        host,
        port,
        diagnosticContext,
        new UserError(`SASL mechanism ${mechanism} not supported.`)
      )

      return
    }

    this.#negotiateSaslAuthenticate(saslAuthenticate => {
      saslHandshakeV1.api(this, mechanism, (error, response) => {
        if (error) {
          this.#onConnectionError(
            host,
            port,
            diagnosticContext,
            new AuthenticationError('Cannot find a suitable SASL mechanism.', { cause: error })
          )
          return
        }

        this.emit('sasl:handshake', response!.mechanisms)
        const callback = this.#onSaslAuthenticate.bind(this, host, port, diagnosticContext)

        if (authenticate) {
          authenticate(mechanism, this, saslAuthenticate, username, password, token, callback)
        } else if (mechanism === SASLMechanisms.PLAIN) {
          saslPlain.authenticate(saslAuthenticate, this, username!, password!, callback)
        } else if (mechanism === SASLMechanisms.OAUTHBEARER) {
          saslOAuthBearer.authenticate(saslAuthenticate, this, token!, oauthBearerExtensions!, callback)
        } else if (mechanism === SASLMechanisms.GSSAPI) {
          callback(new UserError('No custom SASL/GSSAPI authenticator provided.'))
        } else {
          saslScramSha.authenticate(
            saslAuthenticate,
            this,
            mechanism.substring(6) as ScramAlgorithm,
            username!,
            password!,
            defaultCrypto,
            callback
          )
        }
      })
    })
  }

  /**
   * Chooses the SaslAuthenticate version to authenticate with.
   *
   * The version cannot be assumed: v1 arrived in Apache Kafka 2.0 and v2 in 2.4, so pinning the
   * newest makes authentication fail outright on older brokers, which answer an unparseable request
   * with InvalidRequestException and drop the connection.
   *
   * Brokers accept ApiVersions before authentication precisely so that clients can ask, and it has
   * to happen before SaslHandshake: once the handshake is sent the connection only accepts
   * SaslAuthenticate. The result is cached because reauthentication runs this path again.
   *
   * This is the only ApiVersions request most connections send, and brokers learn the name and the
   * version of the client from it (KIP-511). Those fields only exist from v3, so v1 is only used when
   * the broker refuses v3. Such a refusal leaves the connection open and waiting for another request.
   *
   * SaslHandshake itself stays at v1. v0 signals the pre-1.0 flow, where the SASL tokens are written
   * raw on the wire rather than wrapped in SaslAuthenticate requests, which this package does not
   * implement.
   */
  #negotiateSaslAuthenticate (callback: (api: SASLAuthenticationAPI) => void): void {
    if (this.#saslAuthenticateApi) {
      callback(this.#saslAuthenticateApi)
      return
    }

    const candidates: [number, SASLAuthenticationAPI][] = [
      [2, saslAuthenticateV2.api],
      [1, saslAuthenticateV1.api],
      [0, saslAuthenticateV0.api]
    ]

    const onApiVersions: Callback<ApiVersionsResponse> = (error, response) => {
      let selected: SASLAuthenticationAPI | undefined

      /* c8 ignore next 3 - Only reachable against a broker which refuses ApiVersions before authentication */
      if (error) {
        selected = undefined
      } else {
        const advertised = response!.apiKeys.find(api => api.apiKey === saslAuthenticateV2.api.key)

        selected = candidates.find(
          ([version]) => advertised && version >= advertised.minVersion && version <= advertised.maxVersion
        )?.[1]
      }

      // Falling back to the newest version keeps the previous behaviour for brokers which do not
      // answer the probe, rather than failing a connection which would otherwise have worked.
      this.#saslAuthenticateApi = selected ?? saslAuthenticateV2.api
      callback(this.#saslAuthenticateApi)
    }

    apiVersionsV3.api(this, clientSoftwareName, clientSoftwareVersion, (error, response) => {
      if (error && findErrorBy(error, 'apiId', 'UNSUPPORTED_VERSION')) {
        apiVersionsV1.api(this, clientSoftwareName, clientSoftwareVersion, onApiVersions)
        return
      }

      onApiVersions(error, response)
    })
  }

  /*
    Request => Size [Request Header v2] [payload]
    Request Header v2 => request_api_key request_api_version correlation_id client_id TAG_BUFFER
      request_api_key => INT16
      request_api_version => INT16
      correlation_id => INT32
      client_id => NULLABLE_STRING
  */
  #sendRequest (request: PendingRequest): boolean {
    connectionsApiChannel.start.publish(request.diagnostic)

    try {
      if (
        this.#status !== ConnectionStatuses.CONNECTED &&
        this.#status !== ConnectionStatuses.AUTHENTICATING &&
        this.#status !== ConnectionStatuses.REAUTHENTICATING
      ) {
        const error = this.#fatalError ?? new NetworkError('Connection closed', this.#brokerProperties)
        this.#completeRequest(() => request.runInAsyncScope(request.callback, undefined, error, undefined))
        return false
      }

      if (!request.noResponse) {
        this.#inflightRequests.set(request.correlationId, request)
      }

      this.#refreshIdleTimer()

      const payload = request.payload
      let canWrite: boolean

      if (payload.length === 1) {
        canWrite = this.#socket.write(payload[0])
      } else {
        // The chunks are handed to the socket in a single writev() call
        const last = payload.length - 1

        this.#socket.cork()

        for (let i = 0; i < last; i++) {
          this.#socket.write(payload[i])
        }

        canWrite = this.#socket.write(payload[last], releasePayload.bind(null, request))
        this.#socket.uncork()
      }

      if (!this.#handleBackPressure) {
        canWrite = true
      }

      if (!canWrite) {
        this.#socketMustBeDrained = true
      }

      if (request.noResponse) {
        this.#completeRequest(() => request.runInAsyncScope(request.callback, undefined, null, canWrite))
      }

      loggers.protocol('Sending request.', {
        apiKey: protocolAPIsById[request.apiKey],
        correlationId: request.correlationId,
        request
      })

      return canWrite
      /* c8 ignore next 8 - Hard to test */
    } catch (err) {
      request.diagnostic.error = err as Error
      connectionsApiChannel.error.publish(request.diagnostic)
      throw err
    } finally {
      connectionsApiChannel.end.publish(request.diagnostic)
    }
  }

  #onConnectionSucceed (diagnosticContext: DiagnosticContext): void {
    this.#status = ConnectionStatuses.CONNECTED

    if (this.#options.connectionsMaxIdle) {
      this.#armIdleTimer()

      if (this.#socket instanceof Socket) {
        this.#socket.on('timeout', this.#onIdleTimeout.bind(this))
      }
    }

    connectionsConnectsChannel.asyncStart.publish(diagnosticContext)
    this.emit('connect')
    connectionsConnectsChannel.asyncEnd.publish(diagnosticContext)
  }

  #onConnectionError (host: string, port: number, diagnosticContext: DiagnosticContext, cause: Error): void {
    this.#endFactoryAttempt()
    const error = new NetworkError(`Connection to ${host}:${port} failed.`, {
      cause,
      broker: { host, port },
      canRetry: !this.#options.tls || !isCertificateVerificationError(cause)
    })
    this.#status = ConnectionStatuses.ERROR
    clearTimeout(this.#reauthenticationTimeout)

    diagnosticContext.error = error
    connectionsConnectsChannel.error.publish(diagnosticContext)
    connectionsConnectsChannel.asyncStart.publish(diagnosticContext)
    this.emit('error', error)
    connectionsConnectsChannel.asyncEnd.publish(diagnosticContext)

    this.#socket?.end()
  }

  #endFactoryAttempt (): void {
    this.#factoryAttempt?.end()
  }

  #openWithSocketFactory (
    host: string,
    port: number,
    connectionOptions: Partial<NetConnectOpts & TLSConnectionOptions>,
    diagnosticContext: DiagnosticContext,
    handlers: {
      attach: (socket: Socket | Duplex, connectedEvent: 'connect' | 'secureConnect' | undefined) => void
      onTimeout: () => void
      onError: (error: Error) => void
    }
  ): void {
    const controller = new AbortController()
    const timeout = this.#options.connectTimeout!

    // Only the current attempt is ever ended: every caller reads it from #factoryAttempt, and ending it clears
    // the timer. The signal is aborted only for an attempt given up: aborting it after a success would destroy a
    // socket created with it.
    const finish = (abort: boolean): void => {
      this.#factoryAttempt = undefined
      clearTimeout(timer)

      if (abort) {
        controller.abort()
      }
    }

    // A socket that is not used has no other listener, and the aborted signal may be about to destroy it with an error
    const discard = (socket: Partial<Socket | Duplex> | undefined): void => {
      socket?.on?.('error', noopCallback)
      socket?.destroy?.()
    }

    const attempt: SocketFactoryAttempt = {
      attached: false,
      end: () => {
        finish(false)
      },
      // Bounds the factory, the TCP connect of a socket it returns still connecting and the TLS handshake
      expire: handlers.onTimeout,
      giveUp: () => {
        finish(true)
      },
      // Only called before the factory returned the socket
      abandon: () => {
        finish(true)

        diagnosticContext.error = new NetworkError('Connection closed while connecting.', {
          broker: { host, port }
        })
        connectionsConnectsChannel.error.publish(diagnosticContext)
        connectionsConnectsChannel.asyncStart.publish(diagnosticContext)
        connectionsConnectsChannel.asyncEnd.publish(diagnosticContext)
      }
    }

    const timer = setTimeout(attempt.expire, timeout)
    this.#factoryAttempt = attempt

    Promise.resolve()
      .then(() => this.#options.socketFactory!({ host, port, timeout, signal: controller.signal }))
      .then(
        socket => {
          // A socket that arrives after the attempt timed out or was closed is not used
          if (this.#factoryAttempt !== attempt || this.#status !== ConnectionStatuses.CONNECTING) {
            discard(socket)
            return
          }

          const problem = this.#socketFactoryProblem(socket)

          if (problem) {
            discard(socket)
            handlers.onError(new UserError(problem))
            return
          }

          attempt.attached = true

          if (this.#options.tls) {
            handlers.attach(
              createTLSConnection({ ...this.#options.tls, ...connectionOptions, socket, host }),
              'secureConnect'
            )
          } else {
            handlers.attach(socket, socket instanceof Socket && socket.connecting ? 'connect' : undefined)
          }
        },
        error => {
          if (this.#factoryAttempt === attempt) {
            handlers.onError(error)
          }
        }
      )
  }

  #socketFactoryProblem (socket: unknown): string | undefined {
    if (!(socket instanceof Duplex)) {
      return 'socketFactory must return a net.Socket or a stream.Duplex.'
    }

    if (socket.destroyed || (socket instanceof Socket && socket.pending && !socket.connecting)) {
      return 'socketFactory must return a socket that is connected or connecting.'
    }

    if (this.#options.tls && socket instanceof TLSSocket) {
      return 'socketFactory must return a plain socket when tls is set: the client negotiates TLS.'
    }

    return undefined
  }

  #onSaslAuthenticate (
    host: string,
    port: number,
    diagnosticContext: DiagnosticContext,
    error: Error | null,
    response?: SaslAuthenticateResponse
  ): void {
    if (error) {
      const protocolError = (error as MultipleErrors).errors?.[0] as ProtocolError

      if (protocolError?.apiId === 'SASL_AUTHENTICATION_FAILED') {
        error = new AuthenticationError('SASL authentication failed.', { cause: error })
      }

      this.#onConnectionError(host, port, diagnosticContext, error)
      return
    }

    if (this.#options.sasl!.authBytesValidator) {
      this.#options.sasl!.authBytesValidator(
        response!.authBytes,
        this.#onSaslAuthenticationValidation.bind(this, host, port, diagnosticContext, response!.sessionLifetimeMs)
      )
    } else {
      this.#onSaslAuthenticationValidation(
        host,
        port,
        diagnosticContext,
        response!.sessionLifetimeMs,
        null,
        response!.authBytes
      )
    }
  }

  #onSaslAuthenticationValidation (
    host: string,
    port: number,
    diagnosticContext: DiagnosticContext,
    sessionLifetimeMs: bigint,
    error: Error | null,
    authBytes?: Buffer
  ): void {
    if (error) {
      this.#onConnectionError(
        host,
        port,
        diagnosticContext,
        new AuthenticationError('SASL authentication failed.', { cause: error })
      )
      return
    }

    if (sessionLifetimeMs > 0) {
      const lifetime = Number(sessionLifetimeMs)
      const leadTime = lifetime - (this.#options.sasl?.reauthLeadTime ?? 0)
      const fractionTime = lifetime * (this.#options.sasl?.reauthFraction ?? 0.8)

      // Ignore a non-positive lead-time delay to avoid an immediate reauthentication loop.
      this.#reauthenticationTimeout = setTimeout(
        () => {
          if (this.#options.sasl?.lazyReauthentication) {
            this.#reauthenticationDue = true
          } else {
            this.reauthenticate()
          }
        },
        Math.min(fractionTime, leadTime > 0 ? leadTime : fractionTime)
      )
    }

    const isReauthenticating = this.#status === ConnectionStatuses.REAUTHENTICATING

    if (this.#status === ConnectionStatuses.CONNECTED || isReauthenticating) {
      this.#status = ConnectionStatuses.CONNECTED
      this.emit('sasl:authentication:extended', authBytes)

      if (isReauthenticating) {
        this.emit('connect')
      }
    } else {
      this.emit('sasl:authentication', authBytes)
      this.#onConnectionSucceed(diagnosticContext)
    }
  }

  /*
    Response Header v1 => correlation_id TAG_BUFFER
      correlation_id => INT32
  */
  #onData (chunk: Buffer): void {
    this.#refreshIdleTimer()

    if (this.#detectMissingTLS) {
      this.#detectMissingTLS = false

      if (this.#isTLSRecord(chunk)) {
        this.#status = ConnectionStatuses.ERROR
        this.#failPendingRequests(new UserError('Broker requires TLS.'))
        this.#socket.destroy()
        return
      }
    }

    this.#responseBuffer.append(chunk)

    // There is at least one message size to add
    // Note that here the initial position is always 0
    while (this.#responseBuffer.length >= INT32_SIZE) {
      if (this.#nextMessage < 1) {
        this.#nextMessage = this.#responseReader.readInt32()

        if (this.#options.maxResponseBytes !== undefined && this.#nextMessage > this.#options.maxResponseBytes) {
          this.#fatalError = new NetworkError('Broker response exceeds maxResponseBytes.', {
            canRetry: false,
            responseTooLarge: true,
            ...this.#brokerProperties
          })
          this.#status = ConnectionStatuses.ERROR
          this.#socket.destroy()
          this.#failPendingRequests(this.#fatalError)
          return
        }
      }

      // Less data than the message size, wait for more data
      if (this.#nextMessage > this.#responseBuffer.length - INT32_SIZE) {
        break
      }

      // Read the correlationId and get the handler
      const correlationId = this.#responseReader.readInt32()
      const request = this.#inflightRequests.get(correlationId)

      if (!request) {
        this.#socket.destroy(
          new UnexpectedCorrelationIdError(`Received unexpected response with correlation_id=${correlationId}`, {
            raw: this.#responseReader.buffer.slice(0, this.#nextMessage + INT32_SIZE)
          })
        )

        return
      }

      this.#inflightRequests.delete(correlationId)

      /* c8 ignore next 3 - Hard to test */
      if (request.timedOut) {
        return
      }

      request.runInAsyncScope(this.#handleResponse, this, request)
    }
  }

  #handleResponse (request: Request): void {
    const { correlationId, apiKey, apiVersion, hasResponseHeaderTaggedFields, parser, callback } = request
    let deserialized: unknown
    let responseError: Error | null = null

    try {
      // Due to inconsistency in the wire protocol, the tag buffer in the header might have to be handled by the APIs
      // For example: https://github.com/apache/kafka/blob/84caaa6e9da06435411510a81fa321d4f99c351f/clients/src/main/resources/common/message/ApiVersionsResponse.json#L24
      if (hasResponseHeaderTaggedFields) {
        this.#responseReader.skip(EMPTY_OR_SINGLE_COMPACT_LENGTH_SIZE)
      }

      const reader = new Reader(
        this.#responseReader.buffer.subarray(this.#responseReader.position, this.#nextMessage + INT32_SIZE)
      )
      reader.checkCrcs = this.#options.checkCrcs === true

      deserialized = parser(correlationId, apiKey, apiVersion, reader, request.context)
    } catch (error) {
      responseError = error

      // debugDump(Date.now() % 100000, 'received error', {
      //   owner: this.#ownerId,
      //   apiKey: protocolAPIsById[apiKey],
      //   error
      // })
    } finally {
      this.#responseBuffer.consume(this.#nextMessage + INT32_SIZE)
      this.#responseReader.position = 0
      this.#nextMessage = -1
    }

    // debugDump(Date.now() % 100000, 'receive', {
    //   owner: this.#ownerId,
    //   apiKey: protocolAPIsById[apiKey],
    //   correlationId
    // })

    loggers.protocol('Received response.', { apiKey: protocolAPIsById[apiKey], correlationId, request, deserialized })

    if (responseError) {
      if (responseError instanceof ResponseError) {
        const { broker } = this.#brokerProperties
        if (broker) {
          Reflect.defineProperty(responseError, 'broker', { value: broker, enumerable: true })
        }
      }

      request.diagnostic.error = responseError
      connectionsApiChannel.error.publish(request.diagnostic)
    } else {
      request.diagnostic.result = deserialized
    }

    connectionsApiChannel.asyncStart.publish(request.diagnostic)
    callback(responseError, deserialized)
    connectionsApiChannel.asyncEnd.publish(request.diagnostic)
  }

  #onDrain (): void {
    // First of all, send all the requests that were waiting for the socket to drain
    while (this.#afterDrainRequests.length) {
      const request = this.#afterDrainRequests.shift()

      // If no more request or  after sending the request the socket is blocked again, abort
      if (!request || !request.runInAsyncScope(this.#sendRequest, this, request)) {
        return
      }
    }

    // Start getting requests again
    this.#socketMustBeDrained = false
    this.emit('drain')
  }

  #isTLSRecord (chunk: Buffer): boolean {
    return (
      chunk.length >= 3 &&
      (chunk[0] === 0x14 || chunk[0] === 0x15 || chunk[0] === 0x16 || chunk[0] === 0x17) &&
      chunk[1] === 0x03 &&
      chunk[2] <= 0x04
    )
  }

  #onIdleTimeout (): void {
    if (
      this.#status === ConnectionStatuses.CONNECTED &&
      this.#inflightRequests.size === 0 &&
      this.#afterDrainRequests.length === 0 &&
      this.#requestsQueue.idle() &&
      this.#payloadQueue.idle()
    ) {
      this.close(noopCallback)
      this.emit('idle')
      return
    }

    // Busy or reauthenticating: re-arm, as a request with no response produces no socket activity
    this.#armIdleTimer()
  }

  // A net.Socket measures its own idle time. A stream that is not one has no setTimeout(), so the connection does it:
  // unref'd like the timeout of a socket, and refreshed on every read and write.
  #armIdleTimer (): void {
    const maxIdle = this.#options.connectionsMaxIdle!

    if (this.#socket instanceof Socket) {
      this.#socket.setTimeout(maxIdle)
      return
    }

    clearTimeout(this.#idleTimer)
    this.#idleTimer = setTimeout(this.#onIdleTimeout.bind(this), maxIdle)
    this.#idleTimer.unref()
  }

  #refreshIdleTimer (): void {
    // The timer of a net.Socket is refreshed by the socket itself
    if (this.#idleTimer) {
      this.#idleTimer.refresh()
    }
  }

  // Same as net.Socket.destroySoon(): the stream is destroyed once its writable side has finished, even if the
  // peer never ends the readable side.
  #destroyStreamSoon (stream: Duplex): void {
    if (stream.writableFinished) {
      stream.destroy()
    } else {
      stream.once('finish', () => stream.destroy())
      stream.end()
    }
  }

  #onClose (): void {
    const brokerProperties = this.#brokerProperties
    this.#status = ConnectionStatuses.CLOSED
    // A socket closed by the broker never goes through close(), so the reauthentication timer must be cleared here
    clearTimeout(this.#reauthenticationTimeout)
    clearTimeout(this.#idleTimer)
    this.#idleTimer = undefined
    this.emit('close')

    this.#failPendingRequests(new NetworkError('Connection closed', brokerProperties))
  }

  #failPendingRequests (error: Error): void {
    // Reset the state bound to the socket before failing its requests. Each failure releases a slot in the requests
    // queue and synchronously starts the next queued request, which must fail right away instead of waiting for a
    // drain which will never happen. This also leaves a clean state if the connection is connected again.
    const afterDrainRequests = this.#afterDrainRequests
    const inflightRequests = this.#inflightRequests
    this.#afterDrainRequests = []
    this.#inflightRequests = new Map()
    this.#socketMustBeDrained = false
    this.#responseBuffer = new DynamicBuffer()
    this.#responseReader = new Reader(this.#responseBuffer)
    this.#nextMessage = 0

    // Requests waiting for the drain were never written, so they all fail, including the ones that do not
    // expect a response: their callback is only invoked once written, and nothing else would complete them.
    for (const request of afterDrainRequests) {
      if (!request.timedOut) {
        request.runInAsyncScope(request.callback, undefined, error, undefined)
      }
    }

    for (const request of inflightRequests.values()) {
      if (!request.timedOut) {
        request.runInAsyncScope(request.callback, undefined, error, undefined)
      }
    }
  }

  #onError (error: Error): void {
    clearTimeout(this.#reauthenticationTimeout)
    this.emit('error', new NetworkError('Connection error', { cause: error, ...this.#brokerProperties }))
  }
}
