import { type JoinGroupResponse } from './apis/consumer/join-group-v9.ts'
import { type Broker } from './network/connection.ts'
import { protocolAPIsById } from './protocol/apis.ts'
import { type NullableString } from './protocol/definitions.ts'
import { protocolErrors, protocolErrorsCodesById } from './protocol/errors.ts'

const kGenericError = Symbol('plt.kafka.genericError')
const kMultipleErrors = Symbol('plt.kafka.multipleErrors')

export const ERROR_PREFIX = 'PLT_KFK_'

export const errorCodes = [
  'PLT_KFK_AUTHENTICATION',
  'PLT_KFK_BUFFER_FULL',
  'PLT_KFK_CORRUPTED_RECORDS_BATCH',
  'PLT_KFK_MULTIPLE',
  'PLT_KFK_NETWORK',
  'PLT_KFK_OUT_OF_BOUNDS',
  'PLT_KFK_PROTOCOL',
  'PLT_KFK_RESPONSE',
  'PLT_KFK_TIMEOUT',
  'PLT_KFK_UNEXPECTED_CORRELATION_ID',
  'PLT_KFK_UNFINISHED_WRITE_BUFFER',
  'PLT_KFK_UNSUPPORTED_API',
  'PLT_KFK_UNSUPPORTED_COMPRESSION',
  'PLT_KFK_UNSUPPORTED_FORMAT',
  'PLT_KFK_UNSUPPORTED',
  'PLT_KFK_USER'
] as const

export type ErrorCode = (typeof errorCodes)[number]

export type ErrorProperties = { cause?: Error } & Record<string, any>

export interface FindErrorOptions {
  latestAttempt?: boolean
}

export function findNestedErrorBy (
  error: Error,
  property: string,
  value: unknown,
  visited: Set<Error>,
  options?: FindErrorOptions
): Error | null {
  if (!error || visited.has(error)) {
    return null
  }

  visited.add(error)
  if ((error as Error & Record<string, unknown>)[property] === value) {
    return error
  }

  // ResponseError groups partitions from the same attempt, so search all of them.
  if (MultipleErrors.isMultipleErrors(error)) {
    const entries = options?.latestAttempt && !(error instanceof ResponseError) ? error.errors.slice(-1) : error.errors
    for (const nested of entries) {
      if (nested && typeof nested === 'object') {
        const found = findNestedErrorBy(nested, property, value, visited, options)
        if (found) {
          return found
        }
      }
    }
  }

  if (error.cause && typeof error.cause === 'object') {
    return findNestedErrorBy(error.cause as Error, property, value, visited, options)
  }

  return null
}

export class GenericError extends Error {
  code: string;
  [index: string]: any
  [kGenericError]: true

  static isGenericError (error: Error): error is GenericError | MultipleErrors {
    return (error as GenericError)[kGenericError] === true
  }

  constructor (code: ErrorCode, message: string, { cause, ...rest }: ErrorProperties = {}) {
    super(message, cause ? { cause } : {})
    this.code = code
    this[kGenericError] = true

    Reflect.defineProperty(this, 'message', { enumerable: true })
    Reflect.defineProperty(this, 'code', { enumerable: true })

    if ('stack' in this) {
      Reflect.defineProperty(this, 'stack', { enumerable: true })
    }

    for (const [key, value] of Object.entries(rest)) {
      Reflect.defineProperty(this, key, { value, enumerable: true })
    }

    Reflect.defineProperty(this, kGenericError, { value: true, enumerable: false })
  }

  findBy<ErrorType extends GenericError | MultipleErrors = GenericError> (
    property: string,
    value: unknown,
    options?: FindErrorOptions
  ): ErrorType | null {
    return findNestedErrorBy(this, property, value, new Set<Error>(), options) as ErrorType | null
  }

  toString () {
    return `Error ${this.code}: ${this.message}`
  }
}

export class MultipleErrors extends AggregateError {
  code: string;
  [index: string]: any
  [kGenericError]: true;
  [kMultipleErrors]: true

  static code: ErrorCode = 'PLT_KFK_MULTIPLE'

  static isGenericError (error: Error): error is GenericError | MultipleErrors {
    return (error as GenericError)[kGenericError] === true
  }

  static isMultipleErrors (error: Error): error is MultipleErrors {
    return (error as MultipleErrors)[kMultipleErrors] === true
  }

  constructor (message: string, errors: Error[], { cause, ...rest }: ErrorProperties = {}) {
    super(errors, message, cause ? { cause } : {})
    this.code = MultipleErrors.code
    this[kGenericError] = true
    this[kMultipleErrors] = true

    Reflect.defineProperty(this, 'message', { enumerable: true })
    Reflect.defineProperty(this, 'code', { enumerable: true })

    if ('stack' in this) {
      Reflect.defineProperty(this, 'stack', { enumerable: true })
    }

    for (const [key, value] of Object.entries(rest)) {
      Reflect.defineProperty(this, key, { value, enumerable: true })
    }

    Reflect.defineProperty(this, kGenericError, { value: true, enumerable: false })
    Reflect.defineProperty(this, kMultipleErrors, { value: true, enumerable: false })
  }

  findBy<ErrorType extends GenericError | MultipleErrors = MultipleErrors> (
    property: string,
    value: unknown,
    options?: FindErrorOptions
  ): ErrorType | null {
    return findNestedErrorBy(this, property, value, new Set<Error>(), options) as ErrorType | null
  }

  toString () {
    return `Error ${this.code}: ${this.message} (caused by: ${this.errors.map(error => error.toString()).join(', ')})`
  }
}

// findBy only exists on the library's own error classes, but errors also come from user code, Node
// internals and third parties. This brand checks first, so classification is total: an error that
// cannot be classified reports no match instead of throwing. Use it for any error whose origin is
// not statically known.
export function findErrorBy<ErrorType extends GenericError | MultipleErrors = GenericError> (
  error: Error | null | undefined,
  property: string,
  value: unknown,
  options?: FindErrorOptions
): ErrorType | null {
  if (!error || !GenericError.isGenericError(error)) {
    return null
  }

  return error.findBy<ErrorType>(property, value, options)
}

export * from './protocol/errors.ts'

export class AuthenticationError extends GenericError {
  static code: ErrorCode = 'PLT_KFK_AUTHENTICATION'

  constructor (message: string, properties: ErrorProperties = {}) {
    super(AuthenticationError.code, message, { canRetry: false, ...properties })
  }
}

export class BufferFullError extends GenericError {
  static code: ErrorCode = 'PLT_KFK_BUFFER_FULL'

  constructor (message: string, properties: ErrorProperties = {}) {
    super(BufferFullError.code, message, { canRetry: true, ...properties })
  }
}

export class NetworkError extends GenericError {
  declare broker?: Broker

  static code: ErrorCode = 'PLT_KFK_NETWORK'

  static isRetryable (error: Error | null | undefined): boolean {
    const networkError = findErrorBy(error, 'code', NetworkError.code)
    // Require a retryable network error, but reject any non-retriable error in the whole tree.
    return networkError?.canRetry === true && !findErrorBy(error, 'canRetry', false)
  }

  constructor (message: string, properties: ErrorProperties = {}) {
    super(NetworkError.code, message, { canRetry: true, ...properties })
  }
}

export class ProtocolError extends GenericError {
  static code: ErrorCode = 'PLT_KFK_PROTOCOL'

  constructor (
    codeOrId: string | number,
    serverErrorMessage: NullableString = null,
    properties: ErrorProperties = {},
    response: unknown = undefined
  ) {
    const { id, code, message, canRetry } =
      protocolErrors[typeof codeOrId === 'number' ? protocolErrorsCodesById[codeOrId] : codeOrId]

    super(ProtocolError.code, message, {
      apiId: id,
      apiCode: code,
      serverErrorMessage,
      canRetry,
      hasStaleMetadata: [
        'UNKNOWN_TOPIC_OR_PARTITION',
        'LEADER_NOT_AVAILABLE',
        'NOT_LEADER_OR_FOLLOWER',
        'FENCED_LEADER_EPOCH'
      ].includes(id),
      needsRejoin: [
        'MEMBER_ID_REQUIRED',
        'UNKNOWN_MEMBER_ID',
        'REBALANCE_IN_PROGRESS',
        'ILLEGAL_GENERATION',
        'FENCED_INSTANCE_ID'
      ].includes(id),
      producerFenced: id === 'INVALID_PRODUCER_EPOCH',
      rebalanceInProgress: id === 'REBALANCE_IN_PROGRESS',
      unknownMemberId: id === 'UNKNOWN_MEMBER_ID',
      // A fenced static member's id is permanently dead — another process already claimed
      // this group.instance.id — so, like UNKNOWN_MEMBER_ID, the cached memberId must be
      // dropped before rejoining. Without this, the client keeps resending the same invalid
      // id and the broker rejects it forever (see #getRejoinError in consumer.ts).
      fencedInstanceId: id === 'FENCED_INSTANCE_ID',
      memberId: (response as JoinGroupResponse)?.memberId as string | undefined,
      ...properties
    })
  }
}

export class ResponseError extends MultipleErrors {
  declare broker?: Broker

  static code: ErrorCode = 'PLT_KFK_RESPONSE'

  constructor (
    apiName: number,
    apiVersion: number,
    errors: Record<string, [number, NullableString]>,
    response: unknown,
    properties: ErrorProperties = {}
  ) {
    super(
      `Received response with error while executing API ${protocolAPIsById[apiName]}(v${apiVersion})`,
      Object.entries(errors).map(
        ([path, [errorCode, detailedErrorMessage]]) =>
          new ProtocolError(errorCode as number, detailedErrorMessage, { path }, response)
      ),
      {
        ...properties,
        response
      }
    )

    this.code = ResponseError.code
  }
}

export class TimeoutError extends GenericError {
  declare broker?: Broker
  declare correlationId?: number

  static code: ErrorCode = 'PLT_KFK_TIMEOUT'

  constructor (message: string, properties: ErrorProperties = {}) {
    super(NetworkError.code, message, { canRetry: false, ...properties })
  }
}

export class UnexpectedCorrelationIdError extends GenericError {
  static code: ErrorCode = 'PLT_KFK_UNEXPECTED_CORRELATION_ID'

  constructor (message: string, properties: ErrorProperties = {}) {
    super(UnexpectedCorrelationIdError.code, message, { canRetry: false, ...properties })
  }
}

export class UnfinishedWriteBufferError extends GenericError {
  static code: ErrorCode = 'PLT_KFK_UNFINISHED_WRITE_BUFFER'

  constructor (message: string, properties: ErrorProperties = {}) {
    super(UnfinishedWriteBufferError.code, message, { canRetry: false, ...properties })
  }
}

export class UnsupportedApiError extends GenericError {
  static code: ErrorCode = 'PLT_KFK_UNSUPPORTED_API'

  constructor (message: string, properties: ErrorProperties = {}) {
    super(UnsupportedApiError.code, message, { canRetry: false, ...properties })
  }
}

// A fetched records batch whose content does not match its CRC, see the checkCrcs option of the consumer
export class CorruptedRecordsBatchError extends GenericError {
  static code: ErrorCode = 'PLT_KFK_CORRUPTED_RECORDS_BATCH'

  constructor (message: string, properties: ErrorProperties = {}) {
    super(CorruptedRecordsBatchError.code, message, { canRetry: false, ...properties })
  }
}

export class UnsupportedCompressionError extends GenericError {
  static code: ErrorCode = 'PLT_KFK_UNSUPPORTED_COMPRESSION'

  constructor (message: string, properties: ErrorProperties = {}) {
    super(UnsupportedCompressionError.code, message, { canRetry: false, ...properties })
  }
}

/* c8 ignore next 7 - Format libraries are always available in tests */
export class UnsupportedFormatError extends GenericError {
  static code: ErrorCode = 'PLT_KFK_UNSUPPORTED_FORMAT'

  constructor (message: string, properties: ErrorProperties = {}) {
    super(UnsupportedFormatError.code, message, { canRetry: false, ...properties })
  }
}

export class UnsupportedError extends GenericError {
  static code: ErrorCode = 'PLT_KFK_UNSUPPORTED'

  constructor (message: string, properties: ErrorProperties = {}) {
    super(UnsupportedError.code, message, { canRetry: false, ...properties })
  }
}

export class UserError extends GenericError {
  static code: ErrorCode = 'PLT_KFK_USER'

  constructor (message: string, properties: ErrorProperties = {}) {
    super(UserError.code, message, { canRetry: false, ...properties })
  }
}
