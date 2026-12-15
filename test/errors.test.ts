import { deepStrictEqual, ok, strictEqual } from 'assert'
import { test } from 'node:test'
import {
  AuthenticationError,
  BufferFullError,
  ERROR_PREFIX,
  GenericError,
  MultipleErrors,
  NetworkError,
  ProtocolError,
  ResponseError,
  TimeoutError,
  UnexpectedCorrelationIdError,
  UnfinishedWriteBufferError,
  UnsupportedCompressionError,
  UnsupportedError,
  UserError,
  errorCodes,
  findErrorBy
} from '../src/index.ts'

test('should export error codes with correct prefix', () => {
  for (const code of errorCodes) {
    ok(code.startsWith(ERROR_PREFIX), `Error code ${code} should start with ${ERROR_PREFIX}`)
  }
})

test('GenericError constructor', () => {
  const error = new GenericError('PLT_KFK_USER', 'test message', { cause: new Error('cause'), foo: 'bar' })
  deepStrictEqual(error.message, 'test message')
  deepStrictEqual(error.code, 'PLT_KFK_USER')
  deepStrictEqual(error.foo, 'bar')
  ok(error.cause instanceof Error)
  deepStrictEqual(error.cause.message, 'cause')

  // Test enumerable properties
  const errorObj = JSON.parse(JSON.stringify(error))
  deepStrictEqual(errorObj.message, 'test message')
  deepStrictEqual(errorObj.code, 'PLT_KFK_USER')
  deepStrictEqual(errorObj.foo, 'bar')
  ok('stack' in errorObj)
})

test('GenericError.isGenericError', () => {
  const error = new GenericError('PLT_KFK_USER', 'test message')
  ok(GenericError.isGenericError(error))
  deepStrictEqual(GenericError.isGenericError(new Error('regular error')), false)
})

test('GenericError.findBy', () => {
  const error = new GenericError('PLT_KFK_USER', 'test message', { foo: 'bar', baz: 123 })
  deepStrictEqual(error.findBy('foo', 'bar'), error)
  deepStrictEqual(error.findBy('baz', 123), error)
  deepStrictEqual(error.findBy('foo', 'not-bar'), null)
  deepStrictEqual(error.findBy('unknown', 'value'), null)
})

test('NetworkError.isRetryable', () => {
  strictEqual(NetworkError.isRetryable(new NetworkError('retryable')), true)
  strictEqual(NetworkError.isRetryable(new NetworkError('not retryable', { canRetry: false })), false)
  strictEqual(
    NetworkError.isRetryable(new NetworkError('authentication failed', { cause: new AuthenticationError('invalid') })),
    false
  )
  strictEqual(NetworkError.isRetryable(new NetworkError('connection reset', { cause: new Error('ECONNRESET') })), true)
  strictEqual(NetworkError.isRetryable(new TimeoutError('timed out')), false)
  strictEqual(NetworkError.isRetryable(new ProtocolError('LEADER_NOT_AVAILABLE')), false)
  strictEqual(
    NetworkError.isRetryable(new MultipleErrors('multiple errors', [new NetworkError('retryable')])),
    true
  )
  strictEqual(
    NetworkError.isRetryable(new MultipleErrors('multiple errors', [new NetworkError('retryable'), new UserError('invalid')])),
    false
  )
  strictEqual(NetworkError.isRetryable(new Error('not a library error')), false)
  strictEqual(NetworkError.isRetryable(null), false)
})

test('MultipleErrors constructor', () => {
  const error1 = new GenericError('PLT_KFK_USER', 'error1')
  const error2 = new GenericError('PLT_KFK_NETWORK', 'error2')
  const multiError = new MultipleErrors('multiple errors', [error1, error2], {
    cause: new Error('cause'),
    meta: 'data'
  })

  deepStrictEqual(multiError.message, 'multiple errors')
  deepStrictEqual(multiError.code, 'PLT_KFK_MULTIPLE')
  deepStrictEqual(multiError.meta, 'data')
  ok(multiError.cause instanceof Error)
  deepStrictEqual(multiError.cause.message, 'cause')
  deepStrictEqual(multiError.errors.length, 2)
  deepStrictEqual(multiError.errors[0], error1)
  deepStrictEqual(multiError.errors[1], error2)

  // Test enumerable properties
  const errorObj = JSON.parse(JSON.stringify(multiError))
  deepStrictEqual(errorObj.message, 'multiple errors')
  deepStrictEqual(errorObj.code, 'PLT_KFK_MULTIPLE')
  deepStrictEqual(errorObj.meta, 'data')
  ok('stack' in errorObj)
})

test('MultipleErrors.isGenericError', () => {
  const error = new MultipleErrors('multiple errors', [])
  ok(MultipleErrors.isGenericError(error))
  deepStrictEqual(MultipleErrors.isGenericError(new Error('regular error')), false)
})

test('MultipleErrors.isMultipleErrors', () => {
  const error = new MultipleErrors('multiple errors', [])
  const genericError = new GenericError('PLT_KFK_USER', 'test message')

  ok(MultipleErrors.isMultipleErrors(error))
  deepStrictEqual(MultipleErrors.isMultipleErrors(genericError), false)
  deepStrictEqual(MultipleErrors.isMultipleErrors(new Error('regular error')), false)
})

test('MultipleErrors.findBy - direct match', () => {
  const multiError = new MultipleErrors('multiple errors', [], { foo: 'bar' })
  deepStrictEqual(multiError.findBy('foo', 'bar'), multiError)
  deepStrictEqual(multiError.findBy('foo', 'not-bar'), null)
})

test('MultipleErrors.findBy - nested errors', () => {
  const error1 = new GenericError('PLT_KFK_USER', 'error1', { foo: 'bar' })
  const error2 = new GenericError('PLT_KFK_NETWORK', 'error2', { baz: 'qux' })
  const multiError = new MultipleErrors('multiple errors', [error1, error2])

  deepStrictEqual(multiError.findBy('foo', 'bar'), error1)
  deepStrictEqual(multiError.findBy('baz', 'qux'), error2)
  deepStrictEqual(multiError.findBy('unknown', 'value'), null)
})

test('MultipleErrors.findBy - works with direct properties', () => {
  const multiError = new MultipleErrors('outer errors', [], { outerProp: 'outer-value' })
  deepStrictEqual(multiError.findBy('outerProp', 'outer-value'), multiError)
})

test('MultipleErrors.findBy - recursively finds properties in nested errors', () => {
  // This test shows how MultipleErrors.findBy actually works with the current implementation
  const innerError = new GenericError('PLT_KFK_USER', 'inner error', { deepProp: 'value' })
  const middleError = new MultipleErrors('middle errors', [innerError], { middleProp: 'middle-value' })
  const outerError = new MultipleErrors('outer errors', [middleError], { outerProp: 'outer-value' })

  // Should find middleError directly in outerError.errors array
  deepStrictEqual(outerError.findBy('middleProp', 'middle-value'), middleError)

  const foundNested = outerError.findBy('deepProp', 'value')
  ok(foundNested)
  deepStrictEqual(foundNested.code, 'PLT_KFK_USER') // innerError.code

  const foundFromMiddle = middleError.findBy('deepProp', 'value')!
  deepStrictEqual(foundFromMiddle, innerError)
  deepStrictEqual(foundFromMiddle.code, 'PLT_KFK_USER')

  // Direct property of the outer error
  deepStrictEqual(outerError.findBy('outerProp', 'outer-value'), outerError)
})

test('MultipleErrors - conversion to string', () => {
  const innerError1 = new GenericError('PLT_KFK_USER', 'inner error')
  const innerError2 = new GenericError('PLT_KFK_NETWORK', 'another inner error')
  const middleError = new MultipleErrors('middle errors', [innerError1, innerError2])
  const outerError = new MultipleErrors('outer errors', [middleError])
  strictEqual(
    `${outerError}`,
    'Error PLT_KFK_MULTIPLE: outer errors (caused by: Error PLT_KFK_MULTIPLE: middle errors (caused by: Error PLT_KFK_USER: inner error, Error PLT_KFK_NETWORK: another inner error))'
  )
})

test('AuthenticationError', () => {
  const error = new AuthenticationError('authentication failed', { detail: 'invalid credentials' })
  deepStrictEqual(error.message, 'authentication failed')
  deepStrictEqual(error.code, 'PLT_KFK_AUTHENTICATION')
  deepStrictEqual(error.detail, 'invalid credentials')
  ok(GenericError.isGenericError(error))
})

test('NetworkError', () => {
  const error = new NetworkError('connection failed', { host: 'localhost' })
  deepStrictEqual(error.message, 'connection failed')
  deepStrictEqual(error.code, 'PLT_KFK_NETWORK')
  deepStrictEqual(error.host, 'localhost')
  ok(GenericError.isGenericError(error))
})

test('ProtocolError with string code', () => {
  const error = new ProtocolError('UNKNOWN_TOPIC_OR_PARTITION', null, { topic: 'test-topic' })
  deepStrictEqual(error.code, 'PLT_KFK_PROTOCOL')
  deepStrictEqual(error.message, 'This server does not host this topic-partition.')
  deepStrictEqual(error.apiId, 'UNKNOWN_TOPIC_OR_PARTITION')
  deepStrictEqual(error.apiCode, 3)
  deepStrictEqual(error.topic, 'test-topic')
  ok(error.hasStaleMetadata)
  ok(error.canRetry)
})

test('ProtocolError with numeric code', () => {
  const error = new ProtocolError(3, null, { partition: 1 })
  deepStrictEqual(error.code, 'PLT_KFK_PROTOCOL')
  deepStrictEqual(error.message, 'This server does not host this topic-partition.')
  deepStrictEqual(error.apiId, 'UNKNOWN_TOPIC_OR_PARTITION')
  deepStrictEqual(error.apiCode, 3)
  deepStrictEqual(error.partition, 1)
  ok(error.hasStaleMetadata)
  ok(error.canRetry)
})

test('ProtocolError with response containing memberId', () => {
  const response = { memberId: 'test-member-id' }
  const error = new ProtocolError('REBALANCE_IN_PROGRESS', null, {}, response)
  deepStrictEqual(error.code, 'PLT_KFK_PROTOCOL')
  deepStrictEqual(error.apiId, 'REBALANCE_IN_PROGRESS')
  ok(error.rebalanceInProgress)
  ok(error.needsRejoin)
  deepStrictEqual(error.memberId, 'test-member-id')
})

test('ProtocolError ILLEGAL_GENERATION has needsRejoin set to true', () => {
  const error = new ProtocolError('ILLEGAL_GENERATION', null, {}, {})
  ok(error.needsRejoin, 'ILLEGAL_GENERATION requires a group rejoin')
  deepStrictEqual(error.apiId, 'ILLEGAL_GENERATION')
})

test('ProtocolError FENCED_INSTANCE_ID has needsRejoin and fencedInstanceId set to true', () => {
  const error = new ProtocolError('FENCED_INSTANCE_ID', null, {}, {})
  ok(error.needsRejoin, 'FENCED_INSTANCE_ID requires a group rejoin')
  ok(error.fencedInstanceId, 'a fenced static member id must be dropped, like an unknown member id')
  deepStrictEqual(error.apiId, 'FENCED_INSTANCE_ID')
})

test('ResponseError', () => {
  const apiName = 3 // Metadata
  const apiVersion = 1
  const errors: Record<string, [number, null]> = {
    'topics[0]': [3, null], // UNKNOWN_TOPIC_OR_PARTITION
    'topics[1]': [5, null] // LEADER_NOT_AVAILABLE
  }
  const response = { topics: ['topic1', 'topic2'] }

  const error = new ResponseError(apiName, apiVersion, errors, response, { requestId: '123' })

  deepStrictEqual(error.code, 'PLT_KFK_RESPONSE')
  deepStrictEqual(error.message, 'Received response with error while executing API Metadata(v1)')
  deepStrictEqual(error.requestId, '123')
  deepStrictEqual(error.response, response)
  deepStrictEqual(error.errors.length, 2)

  // Check that the nested errors are ProtocolErrors
  ok(error.errors[0] instanceof ProtocolError)
  ok(error.errors[1] instanceof ProtocolError)

  // Check first nested error
  deepStrictEqual(error.errors[0].apiId, 'UNKNOWN_TOPIC_OR_PARTITION')
  deepStrictEqual(error.errors[0].path, 'topics[0]')

  // Check second nested error
  deepStrictEqual(error.errors[1].apiId, 'LEADER_NOT_AVAILABLE')
  deepStrictEqual(error.errors[1].path, 'topics[1]')

  // Try finding by property
  deepStrictEqual(error.findBy('apiId', 'UNKNOWN_TOPIC_OR_PARTITION'), error.errors[0])
  deepStrictEqual(error.findBy('apiId', 'LEADER_NOT_AVAILABLE'), error.errors[1])
})

test('TimeoutError', () => {
  const error = new TimeoutError('request timed out', { requestId: '123' })
  deepStrictEqual(error.message, 'request timed out')
  deepStrictEqual(error.code, 'PLT_KFK_NETWORK') // Note: uses NetworkError.code
  deepStrictEqual(error.requestId, '123')
  ok(GenericError.isGenericError(error))
})

test('UnexpectedCorrelationIdError', () => {
  const error = new UnexpectedCorrelationIdError('wrong correlation id', { expected: 1, actual: 2 })
  deepStrictEqual(error.message, 'wrong correlation id')
  deepStrictEqual(error.code, 'PLT_KFK_UNEXPECTED_CORRELATION_ID')
  deepStrictEqual(error.expected, 1)
  deepStrictEqual(error.actual, 2)
  ok(GenericError.isGenericError(error))
})

test('UnfinishedWriteBufferError', () => {
  const error = new UnfinishedWriteBufferError('unfinished write buffer', { bytesWritten: 100 })
  deepStrictEqual(error.message, 'unfinished write buffer')
  deepStrictEqual(error.code, 'PLT_KFK_UNFINISHED_WRITE_BUFFER')
  deepStrictEqual(error.bytesWritten, 100)
  ok(GenericError.isGenericError(error))
})

test('UnsupportedCompressionError', () => {
  const error = new UnsupportedCompressionError('unsupported compression', { type: 'lz4' })
  deepStrictEqual(error.message, 'unsupported compression')
  deepStrictEqual(error.code, 'PLT_KFK_UNSUPPORTED_COMPRESSION')
  deepStrictEqual(error.type, 'lz4')
  ok(GenericError.isGenericError(error))
})

test('UnsupportedError', () => {
  const error = new UnsupportedError('unsupported feature', { feature: 'transactions' })
  deepStrictEqual(error.message, 'unsupported feature')
  deepStrictEqual(error.code, 'PLT_KFK_UNSUPPORTED')
  deepStrictEqual(error.feature, 'transactions')
  ok(GenericError.isGenericError(error))
})

test('BufferFullError', () => {
  const error = new BufferFullError('too many messages', { bufferedMessages: 10 })
  deepStrictEqual(error.message, 'too many messages')
  deepStrictEqual(error.code, 'PLT_KFK_BUFFER_FULL')
  deepStrictEqual(error.bufferedMessages, 10)
  deepStrictEqual(error.canRetry, true)
  ok(GenericError.isGenericError(error))
})

test('UserError', () => {
  const error = new UserError('invalid configuration', { param: 'clientId' })
  deepStrictEqual(error.message, 'invalid configuration')
  deepStrictEqual(error.code, 'PLT_KFK_USER')
  deepStrictEqual(error.param, 'clientId')
  ok(GenericError.isGenericError(error))
})

test('ProtocolError FENCED_LEADER_EPOCH has hasStaleMetadata', () => {
  const error = new ProtocolError('FENCED_LEADER_EPOCH')
  deepStrictEqual(error.code, 'PLT_KFK_PROTOCOL')
  deepStrictEqual(error.apiId, 'FENCED_LEADER_EPOCH')
  deepStrictEqual(error.hasStaleMetadata, true)
})

test('findErrorBy - classifies library errors and ignores everything else', () => {
  const error = new GenericError('PLT_KFK_USER', 'error', { foo: 'bar' })

  strictEqual(findErrorBy(error, 'foo', 'bar'), error)
  strictEqual(findErrorBy(error, 'foo', 'baz'), null)

  // Errors from user code, Node internals or third parties have no findBy, so they must report no
  // match rather than throwing a TypeError.
  strictEqual(findErrorBy(new Error('plain'), 'foo', 'bar'), null)
  strictEqual(findErrorBy(null, 'foo', 'bar'), null)
  strictEqual(findErrorBy(undefined, 'foo', 'bar'), null)
})

test('findErrorBy - recurses into nested errors', () => {
  const nested = new GenericError('PLT_KFK_USER', 'nested', { foo: 'bar' })
  const error = new MultipleErrors('multiple', [new Error('plain'), nested])

  strictEqual(findErrorBy(error, 'foo', 'bar'), nested)
  strictEqual(findErrorBy(error, 'foo', 'baz'), null)
})

test('findErrorBy - traverses causes and aggregate entries together', () => {
  const authentication = new AuthenticationError('authentication failed')
  const protocol = new ProtocolError('SASL_AUTHENTICATION_FAILED')
  const response = new MultipleErrors('response failed', [protocol])
  const network = new NetworkError('connection failed', { cause: new Error('wrapper', { cause: response }) })
  const errors = new MultipleErrors('brokers failed', [new NetworkError('temporary'), network], {
    cause: authentication
  })

  strictEqual(findErrorBy(network, 'canRetry', false), protocol)
  strictEqual(findErrorBy(errors, 'canRetry', false), protocol)
  strictEqual(findErrorBy(errors, 'code', AuthenticationError.code), authentication)
})

test('latestAttempt skips earlier attempts but searches every partition of the last response', () => {
  const first = new ResponseError(1, 17, { '/responses/0/partitions/0': [3, null] }, {})
  const last = new ResponseError(1, 17, {
    '/responses/0/partitions/0': [1, null],
    '/responses/0/partitions/1': [5, null]
  }, {})
  const attempts = new MultipleErrors('fetch failed 2 times.', [first, last])
  const error = new NetworkError('Fetch failed', { cause: attempts })
  const options = { latestAttempt: true }

  strictEqual(findErrorBy(error, 'code', ResponseError.code), first)
  strictEqual(findErrorBy<ResponseError>(error, 'code', ResponseError.code, options), last)
  strictEqual(error.findBy('apiId', 'UNKNOWN_TOPIC_OR_PARTITION', options), null)
  strictEqual(attempts.findBy('apiId', 'OFFSET_OUT_OF_RANGE', options), last.errors[0])
  strictEqual(attempts.findBy('apiId', 'LEADER_NOT_AVAILABLE', options), last.errors[1])
})

test('findErrorBy - terminates on cyclic cause and aggregate graphs', () => {
  const first = new NetworkError('first')
  const second = new MultipleErrors('second', [first])
  Reflect.defineProperty(first, 'cause', { value: second })

  strictEqual(findErrorBy(first, 'canRetry', false), null)
  const userError = new UserError('invalid configuration')
  second.errors.push(userError)
  strictEqual(findErrorBy(first, 'canRetry', false), userError)
})

test('MultipleErrors.findBy - handles undefined entries in errors array', () => {
  const error1 = new GenericError('PLT_KFK_USER', 'error1', { foo: 'bar' })

  // Simulate undefined entries as would happen with pre-allocated sparse arrays
  const errors = [undefined, error1, undefined] as unknown as Error[]
  const multiError = new MultipleErrors('with undefined entries', errors)

  // findBy should not crash and should find the valid error
  deepStrictEqual(multiError.findBy('foo', 'bar'), error1)
  deepStrictEqual(multiError.findBy('unknown', 'value'), null)
})
