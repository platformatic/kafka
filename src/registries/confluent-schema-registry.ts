import type { Ajv, AnySchema, ErrorObject, Options, ValidateFunction } from 'ajv'
import type { Type } from 'avsc'
import { createRequire } from 'node:module'
import { setTimeout as sleep } from 'node:timers/promises'
import { type ConnectionOptions as TLSConnectionOptions } from 'node:tls'
import type { Namespace, parse, ReflectionObject, Root, Type as ProtobufType } from 'protobufjs'
import { type Callback } from '../apis/definitions.ts'
import {
  type BeforeDeserializationHook,
  type BeforeHookPayloadType,
  type BeforeSerializationHook,
  type Deserializer,
  type Deserializers,
  jsonDeserializer,
  jsonSerializer,
  type Serializer,
  type Serializers,
  stringDeserializer,
  stringSerializer
} from '../clients/serde.ts'
import {
  type GenericError,
  MultipleErrors,
  NetworkError,
  TimeoutError,
  UnsupportedFormatError,
  UserError
} from '../errors.ts'
import { type CredentialProvider } from '../network/connection.ts'
import { EMPTY_BUFFER } from '../protocol/definitions.ts'
import { type MessageToConsume, type MessageToProduce } from '../protocol/records.ts'
import { getCredential } from '../protocol/sasl/utils.ts'
import { Writer } from '../protocol/writer.ts'
import { AbstractSchemaRegistry } from './abstract.ts'

const require = createRequire(import.meta.url)
type JsonSchemaValidator = {
  compile: (schema: AnySchema) => ValidateFunction
  errorsText: Ajv['errorsText']
}
type JsonSchemaValidators = {
  latest: JsonSchemaValidator
  draft7: JsonSchemaValidator
  draft04: JsonSchemaValidator
}

type ConfluentSchemaRegistryMessageToProduce = MessageToProduce<unknown, unknown, unknown, unknown>

/*
  Node bundles undici but does not export it, so the Agent class cannot be imported. It is taken from
  the constructor of the global dispatcher, which is the very dispatcher fetch() uses by default.
*/
export type UndiciDispatcher = NonNullable<RequestInit['dispatcher']>

export interface UndiciAgentOptions {
  connect: TLSConnectionOptions
}

export type UndiciAgentConstructor = new (options: UndiciAgentOptions) => UndiciDispatcher

const undiciGlobalDispatcherSymbol = /^undici\.globalDispatcher\.(\d+)$/

export function createUndiciAgent (options: UndiciAgentOptions): UndiciDispatcher {
  /*
    The undici globals are installed the first time undici is loaded, which creating a Request is
    enough to do and which performs no I/O.
  */
  new Request('http://localhost') // eslint-disable-line no-new

  /*
    The symbol is versioned and more than one version is registered at the same time, pointing at
    different objects: on Node 26 undici.globalDispatcher.1 is a backwards compatibility wrapper and
    only undici.globalDispatcher.2 is the Agent. The highest version available therefore wins.
  */
  const globals = globalThis as unknown as Record<symbol, { constructor: UndiciAgentConstructor } | undefined>
  let version = -1
  let Agent: UndiciAgentConstructor | undefined

  for (const symbol of Object.getOwnPropertySymbols(globalThis)) {
    const symbolVersion = symbol.description?.match(undiciGlobalDispatcherSymbol)?.[1]

    if (typeof symbolVersion === 'undefined' || Number(symbolVersion) <= version) {
      continue
    }

    version = Number(symbolVersion)
    Agent = globals[symbol]?.constructor
  }

  /* c8 ignore next 6 - Only reachable on a Node.js build which does not bundle undici */
  if (typeof Agent !== 'function') {
    throw new UserError(
      'Cannot access the undici Agent bundled with Node.js, which is required to configure TLS for the Schema Registry.'
    )
  }

  return new Agent(options)
}

export interface ConfluentSchemaRegistryMetadata {
  schemas?: Partial<Record<BeforeHookPayloadType, number>>
}

export interface ConfluentSchemaRegistryConsumedMetadata {
  lengths?: { key?: number; value?: number }
}

export type ConfluentSchemaRegistryProtobufTypeMapper = (
  id: number,
  type: BeforeHookPayloadType,
  context: ConfluentSchemaRegistryMessageToProduce | MessageToConsume
) => string

export type ConfluentSchemaRegistryHeaders = Record<string, string>

export type ConfluentSchemaRegistryHeadersProvider = () =>
  | ConfluentSchemaRegistryHeaders
  | Promise<ConfluentSchemaRegistryHeaders>

export type ConfluentSchemaRegistryRetryDelayGetter = (attempt: number, retries: number, error: Error) => number

export interface ConfluentSchemaRegistryOptions {
  url: string
  auth?: {
    username?: string | CredentialProvider
    password?: string | CredentialProvider
    token?: string | CredentialProvider
  }
  headers?: ConfluentSchemaRegistryHeaders | ConfluentSchemaRegistryHeadersProvider
  timeout?: number
  retries?: number
  retryDelay?: number | ConfluentSchemaRegistryRetryDelayGetter
  tls?: TLSConnectionOptions
  ssl?: TLSConnectionOptions // Alias for tls
  protobufTypeMapper?: ConfluentSchemaRegistryProtobufTypeMapper
  protobufLegacyFallback?: boolean
  jsonValidateSend?: boolean
  jsonAjvOptions?: Options
}

export const defaultConfluentSchemaRegistryOptions = {
  timeout: 5000,
  retries: 3,
  retryDelay: 1000
}

// Statuses which are worth retrying: the registry is overloaded, restarting or behind a proxy which is
export const retriableSchemaRegistryStatuses = [408, 425, 429, 500, 502, 503, 504]

export type SchemaValidationPhase = 'serialization' | 'deserialization'

export interface SchemaValidationErrorProperties {
  schemaId: number
  schemaType: 'json'
  phase: SchemaValidationPhase
  payloadType: BeforeHookPayloadType
  type: BeforeHookPayloadType
  data: unknown
  headers?: ReadonlyMap<unknown, unknown>
  validationErrors: ErrorObject[] | null | undefined
}

export class SchemaValidationError extends UserError {
  declare readonly schemaId: number
  declare readonly schemaType: 'json'
  declare readonly phase: SchemaValidationPhase
  declare readonly payloadType: BeforeHookPayloadType
  declare readonly type: BeforeHookPayloadType
  declare readonly data: unknown
  declare readonly headers?: ReadonlyMap<unknown, unknown>
  declare readonly validationErrors: ErrorObject[] | null | undefined

  constructor (message: string, properties: SchemaValidationErrorProperties) {
    super(message, properties)
    this.name = 'SchemaValidationError'
  }
}

export interface Schema {
  id: number
  type: 'avro' | 'protobuf' | 'json'
  schema: Type | Root | ValidateFunction
}

export function trackConsumedSchemaId (
  message: MessageToConsume | undefined,
  type: BeforeHookPayloadType,
  schemaId: number
): void {
  /* c8 ignore next 3 - The message is always provided for keys and values */
  if (!message) {
    return
  }

  const metadata = (message.metadata ??= {}) as ConfluentSchemaRegistryMetadata
  metadata.schemas ??= {}
  metadata.schemas[type] = schemaId
}

export function trackConsumedPayloadLength (
  message: MessageToConsume | undefined,
  type: 'key' | 'value',
  data: Buffer
): void {
  /* c8 ignore next 3 - The message is always provided for keys and values */
  if (!message) {
    return
  }

  const metadata = (message.metadata ??= {}) as ConfluentSchemaRegistryConsumedMetadata
  metadata.lengths ??= {}
  metadata.lengths[type] = data.length
}

function isProtobufMessageType (object: ReflectionObject): object is ProtobufType {
  return 'fields' in object
}

// The message indexes of the first message type of a schema, [0], which are written as a single 0 byte
export const protobufFirstMessageIndexes = Buffer.from([0])

const protobufMessageIndexesCache = new WeakMap<ProtobufType, Buffer>()

/*
  In the Confluent wire format a Protobuf payload is preceded, right after the schema ID, by the position
  of its message type inside the schema: a zigzag varint count followed by one zigzag varint index per
  nesting level. The most common position, [0], is written as a single 0 byte.

  The result is cached per type and shared, so it must not be modified.
*/
export function encodeProtobufMessageIndexes (type: ProtobufType): Buffer {
  let encoded = protobufMessageIndexesCache.get(type)

  if (encoded) {
    return encoded
  }

  const indexes: number[] = []
  let current = type

  // Walk up through the messages the type is nested in, until the package (or the root) is reached
  while (current.parent) {
    const parent: Namespace = current.parent
    indexes.unshift(parent.nestedArray.filter(isProtobufMessageType).indexOf(current))

    if (!isProtobufMessageType(parent)) {
      break
    }

    current = parent
  }

  if (indexes.length === 1 && indexes[0] === 0) {
    encoded = protobufFirstMessageIndexes
  } else {
    const writer = Writer.create().appendVarInt(indexes.length)
    for (const index of indexes) {
      writer.appendVarInt(index)
    }

    encoded = writer.buffer
  }

  protobufMessageIndexesCache.set(type, encoded)
  return encoded
}

/*
  Checks that the message indexes at the given offset are the ones of the given type. Since the indexes of a type
  are unique within its schema, this checks both that they point to an existing message type and that it is the
  expected one. It returns the offset of the Protobuf message, or -1 when the indexes do not match.
*/
export function readProtobufMessageIndexes (data: Buffer, offset: number, type: ProtobufType): number {
  const expected = encodeProtobufMessageIndexes(type)
  const end = offset + expected.length

  if (end <= data.length && expected.equals(data.subarray(offset, end))) {
    return end
  }

  // [0] can also be written in its long form, a count of 1 followed by 0
  if (expected === protobufFirstMessageIndexes && data[offset] === 2 && data[offset + 1] === 0) {
    return offset + 2
  }

  return -1
}

/* c8 ignore next 8 */
export function defaultProtobufTypeMapper (
  _: number,
  type: BeforeHookPayloadType,
  context: ConfluentSchemaRegistryMessageToProduce | MessageToConsume
): string {
  // Confluent Schema Registry convention
  return `${context.topic!}-${type}`
}

export class ConfluentSchemaRegistry<
  Key = Buffer,
  Value = Buffer,
  HeaderKey = Buffer,
  HeaderValue = Buffer
> extends AbstractSchemaRegistry<number | undefined, Schema, Key, Value, HeaderKey, HeaderValue> {
  #url: string
  #schemas: Map<number, Schema>
  #protobufParse: typeof parse | undefined
  #protobufTypeMapper: ConfluentSchemaRegistryProtobufTypeMapper
  #protobufLegacyFallback: boolean
  #jsonValidateSend: boolean
  #jsonAjvOptions: Options
  #jsonAjv: Promise<JsonSchemaValidators> | undefined
  #jsonErrorsText: Ajv['errorsText'] | undefined
  #pendingFetches: Map<number, Promise<void>>
  #auth: ConfluentSchemaRegistryOptions['auth'] | undefined
  #headers: ConfluentSchemaRegistryOptions['headers'] | undefined
  #timeout: number
  #retries: number
  #retryDelay: number | ConfluentSchemaRegistryRetryDelayGetter
  #tls: TLSConnectionOptions | undefined
  #tlsDispatcher: UndiciDispatcher | undefined

  constructor (options: ConfluentSchemaRegistryOptions) {
    super()
    this.#url = options.url
    this.#schemas = new Map()
    this.#protobufTypeMapper = options.protobufTypeMapper ?? defaultProtobufTypeMapper
    this.#protobufLegacyFallback = options.protobufLegacyFallback ?? true
    this.#jsonValidateSend = options.jsonValidateSend ?? false
    this.#jsonAjvOptions = { allErrors: true, coerceTypes: false, strict: true, ...options.jsonAjvOptions }
    this.#auth = options.auth
    this.#headers = options.headers
    this.#timeout = options.timeout ?? defaultConfluentSchemaRegistryOptions.timeout
    this.#retries = options.retries ?? defaultConfluentSchemaRegistryOptions.retries
    this.#retryDelay = options.retryDelay ?? defaultConfluentSchemaRegistryOptions.retryDelay
    this.#tls = options.tls ?? options.ssl
    this.#pendingFetches = new Map()

    if (this.#tls && new URL(this.#url).protocol !== 'https:') {
      throw new UserError('TLS options can only be used with a HTTPS Schema Registry URL.', { url: this.#url })
    }
  }

  getSchemaId (
    message: Buffer | null | MessageToProduce<Key, Value, HeaderKey, HeaderValue>,
    type?: BeforeHookPayloadType
  ): number | undefined {
    if (message === null) {
      return undefined
    }

    if (Buffer.isBuffer(message)) {
      if (type !== 'value') {
        return undefined
      }

      // Empty values have no schema ID and are deserialized as they are
      if (message.length === 0) {
        return undefined
      }

      if (message.length < 5) {
        throw new UserError(`A value of length ${message.length} is too short to contain a schema ID.`)
      }

      return message.readInt32BE(1)
    }

    return (message.metadata as ConfluentSchemaRegistryMetadata)?.schemas?.[type!]
  }

  get (id: number): Schema | undefined {
    return this.#schemas.get(id)
  }

  async fetchSchema (id: number, callback: Callback<void>): Promise<void> {
    let fetch = this.#pendingFetches.get(id)

    if (!fetch) {
      fetch = this.#fetchSchema(id).finally(() => {
        this.#pendingFetches.delete(id)
      })
      this.#pendingFetches.set(id, fetch)
    }

    try {
      await fetch
      process.nextTick(callback)
    } catch (err) {
      process.nextTick(() => callback(err as Error))
    }
  }

  getSerializers (): Serializers<Key, Value, HeaderKey, HeaderValue> {
    return {
      key: this.#schemaSerializer.bind(this, 'key', stringSerializer),
      value: this.#schemaSerializer.bind(this, 'value', jsonSerializer),
      headerKey: this.#schemaSerializer.bind(this, 'headerKey', stringSerializer),
      headerValue: this.#schemaSerializer.bind(this, 'headerValue', jsonSerializer)
    } as Serializers<Key, Value, HeaderKey, HeaderValue>
  }

  getDeserializers (): Deserializers<Key, Value, HeaderKey, HeaderValue> {
    return {
      key: this.#schemaDeserializer.bind(this, 'key', stringDeserializer),
      value: this.#schemaDeserializer.bind(this, 'value', jsonDeserializer),
      headerKey: this.#schemaDeserializer.bind(this, 'headerKey', stringDeserializer),
      headerValue: this.#schemaDeserializer.bind(this, 'headerValue', jsonDeserializer)
    } as Deserializers<Key, Value, HeaderKey, HeaderValue>
  }

  getBeforeSerializationHook (): BeforeSerializationHook<Key, Value, HeaderKey, HeaderValue> {
    const registry = this

    return function beforeSerialization (
      _: unknown,
      type: BeforeHookPayloadType,
      message: MessageToProduce<Key, Value, HeaderKey, HeaderValue>,
      callback: Callback<void>
    ) {
      // Extract the schema ID from the message metadata
      const schemaId = registry.getSchemaId(message, type)

      // When no schema ID is found, nothing to do
      if (!schemaId) {
        callback(null)
        return
      }

      // The schema is already fetch
      if (registry.get(schemaId)) {
        callback(null)
        return
      }

      registry.fetchSchema(schemaId, callback)
    }
  }

  getBeforeDeserializationHook (): BeforeDeserializationHook {
    const registry = this

    return function beforeDeserialization (
      payload: Buffer | null,
      type: BeforeHookPayloadType,
      message: MessageToConsume,
      callback: Callback<void>
    ) {
      // Extract the schema ID from the message metadata
      const schemaId = registry.getSchemaId(payload, type)

      // When no schema ID is found, nothing to do
      if (!schemaId) {
        callback(null)
        return
      }

      /*
        Track the schema ID before fetching, so that it is exposed on the message metadata even when
        the schema cannot be fetched or the payload cannot be decoded.
      */
      trackConsumedSchemaId(message, type, schemaId)

      // The schema is already fetch
      if (registry.get(schemaId)) {
        callback(null)
        return
      }

      registry.fetchSchema(schemaId, callback)
    }
  }

  async #requestHeaders (): Promise<ConfluentSchemaRegistryHeaders | undefined> {
    let headers: ConfluentSchemaRegistryHeaders | undefined

    if (this.#headers) {
      headers = { ...(typeof this.#headers === 'function' ? await this.#headers() : this.#headers) }
    }

    // Authentication headers are applied last so that auth options always win over custom headers
    if (this.#auth) {
      headers ??= {}

      if (this.#auth.token) {
        const token = await getCredential('token', this.#auth.token)

        headers.Authorization = `Bearer ${token}`
      } else {
        const username = await getCredential('username', this.#auth.username)
        const password = await getCredential('password', this.#auth.password)

        headers.Authorization = `Basic ${Buffer.from(`${username}:${password}`).toString('base64')}`
      }
    }

    return headers
  }

  async #requestSchema (id: number): Promise<{ schemaType?: string; schema: string }> {
    const requestInit: RequestInit = {}
    const headers = await this.#requestHeaders()

    if (headers) {
      requestInit.headers = headers
    }

    if (this.#tls) {
      // Created once per registry, so that connections are pooled across schema fetches
      this.#tlsDispatcher ??= createUndiciAgent({ connect: this.#tls })
      requestInit.dispatcher = this.#tlsDispatcher
    }

    if (this.#timeout > 0) {
      requestInit.signal = AbortSignal.timeout(this.#timeout)
    }

    let response: Response
    try {
      response = await fetch(`${this.#url}/schemas/ids/${id}`, requestInit)
    } catch (error) {
      if ((error as Error).name === 'TimeoutError') {
        throw new TimeoutError(`Fetching a schema timed out after ${this.#timeout} ms.`, {
          canRetry: true,
          cause: error
        })
      }

      throw new NetworkError('Failed to fetch a schema.', { cause: error })
    }

    if (!response.ok) {
      throw new UserError(`Failed to fetch a schema: [HTTP ${response.status}]`, {
        response: await response.text(),
        canRetry: retriableSchemaRegistryStatuses.includes(response.status)
      })
    }

    return (await response.json()) as { schemaType?: string; schema: string }
  }

  async #requestSchemaWithRetries (id: number): Promise<{ schemaType?: string; schema: string }> {
    const errors: Error[] = []

    for (let attempt = 0; ; attempt++) {
      try {
        return await this.#requestSchema(id)
      } catch (error) {
        errors.push(error as Error)

        if (attempt >= this.#retries || (error as GenericError).canRetry !== true) {
          if (errors.length === 1) {
            throw errors[0]
          }

          throw new MultipleErrors(`Failed to fetch a schema after ${errors.length} attempts.`, errors)
        }

        const delay =
          typeof this.#retryDelay === 'function'
            ? this.#retryDelay(attempt + 1, this.#retries, error as Error)
            : this.#retryDelay

        if (delay > 0) {
          await sleep(delay)
        }
      }
    }
  }

  async #fetchSchema (id: number) {
    const responseBody = await this.#requestSchemaWithRetries(id)
    const { schema } = responseBody
    const schemaType = responseBody.schemaType ?? 'AVRO'

    switch (schemaType) {
      case 'AVRO': {
        // The libraries for each format are only loaded when a schema of that format is found
        const { default: avro } = await import('avsc')
        this.#schemas.set(id, { id, type: 'avro', schema: avro.Type.forSchema(JSON.parse(schema)) })
        break
      }
      case 'PROTOBUF':
        this.#protobufParse ??= this.#loadProtobuf()
        this.#schemas.set(id, { id, type: 'protobuf', schema: this.#protobufParse!(schema).root })
        break
      case 'JSON': {
        const jsonSchema = JSON.parse(schema) as AnySchema
        const validator = await this.#getJsonAjv(jsonSchema)
        this.#schemas.set(id, { id, type: 'json', schema: validator.compile(jsonSchema) })
        break
      }
    }
  }

  async #loadJsonAjv (): Promise<JsonSchemaValidators> {
    const [{ Ajv2020 }, { Ajv }, { default: AjvDraft04Module }, { default: draft06MetaSchema }] = await Promise.all([
      import('ajv/dist/2020.js'),
      import('ajv'),
      import('ajv-draft-04'),
      import('ajv/dist/refs/json-schema-draft-06.json', { with: { type: 'json' } })
    ])

    const AjvDraft04 = AjvDraft04Module as unknown as new (options: Options) => JsonSchemaValidator
    const latest = new Ajv2020(this.#jsonAjvOptions)
    const draft7 = new Ajv(this.#jsonAjvOptions)
    draft7.addMetaSchema(draft06MetaSchema)

    this.#jsonErrorsText = latest.errorsText.bind(latest)

    return { latest, draft7, draft04: new AjvDraft04(this.#jsonAjvOptions) }
  }

  async #getJsonAjv (schema: AnySchema): Promise<JsonSchemaValidator> {
    this.#jsonAjv ??= this.#loadJsonAjv()
    const validators = await this.#jsonAjv

    if (typeof schema !== 'object' || schema === null || typeof schema.$schema !== 'string') {
      return validators.latest
    }

    if (schema.$schema.includes('draft-04')) {
      return validators.draft04
    }

    if (schema.$schema.includes('draft-06') || schema.$schema.includes('draft-07')) {
      return validators.draft7
    }

    return validators.latest
  }

  #schemaSerializer (
    type: BeforeHookPayloadType,
    fallbackSerializer: Serializer<unknown> | Serializer<string>,
    data?: unknown | string,
    headers?: Map<string, string>,
    message?: ConfluentSchemaRegistryMessageToProduce
  ): Buffer | undefined {
    /* c8 ignore next 3 - Hard to test */
    if (typeof data === 'undefined') {
      return EMPTY_BUFFER
    }

    if (type === 'headerKey' || type === 'headerValue') {
      message = headers as unknown as ConfluentSchemaRegistryMessageToProduce
    }

    const schemaId = (message?.metadata as ConfluentSchemaRegistryMetadata)?.schemas?.[type]

    if (!schemaId) {
      return fallbackSerializer(data as any)
    }

    const schema = this.#schemas.get(schemaId)
    if (!schema) {
      throw new UserError(`Schema with ID ${schemaId} not found.`, { missingSchema: schemaId })
    }

    let encodedMessage: Buffer
    switch (schema.type) {
      case 'avro':
        encodedMessage = (schema.schema as Type).toBuffer(data)
        break
      case 'protobuf':
        {
          const typeName = this.#protobufTypeMapper(schemaId, type, message as ConfluentSchemaRegistryMessageToProduce)
          const Type = (schema.schema as Root).lookupType(typeName)
          encodedMessage = Buffer.concat([
            encodeProtobufMessageIndexes(Type),
            Type.encode(Type.create(data as any)).finish()
          ])
        }

        break
      case 'json':
        if (this.#jsonValidateSend) {
          const validate = schema.schema as ValidateFunction
          const valid = validate(data)
          if (!valid) {
            throw new SchemaValidationError(
              `JSON Schema validation failed before serialization: ${this.#jsonErrorsText!(validate.errors)}`,
              {
                schemaId,
                schemaType: 'json',
                phase: 'serialization',
                payloadType: type,
                type,
                data,
                headers,
                validationErrors: validate.errors
              }
            )
          }
        }

        encodedMessage = Buffer.from(JSON.stringify(data))
        break
    }

    const header = Buffer.alloc(5)
    header.writeInt32BE(schemaId, 1)

    return Buffer.concat([header, encodedMessage])
  }

  #schemaDeserializer (
    type: BeforeHookPayloadType,
    fallbackDeserializer: Deserializer<unknown> | Deserializer<string>,
    data?: Buffer,
    headers?: Map<string, string>,
    message?: MessageToConsume
  ): unknown {
    /*
      Deserializing replaces the original payload, so record its size beforehand: it is the only
      chance callers have to account for the actual ingress size of the message.
    */
    if ((type === 'key' || type === 'value') && Buffer.isBuffer(data)) {
      trackConsumedPayloadLength(message, type, data)
    }

    /* c8 ignore next 3 - Hard to test */
    if (typeof data === 'undefined' || data.length === 0) {
      return EMPTY_BUFFER
    }

    const isHeader = type === 'headerKey' || type === 'headerValue'

    if (isHeader) {
      message = headers as unknown as MessageToConsume
    }

    const schemaId = this.getSchemaId(data as Buffer, type)

    if (!schemaId) {
      return fallbackDeserializer(data as any)
    }

    /*
      Also track the schema ID here, so that it is exposed on the message metadata even when the
      deserializers are used without the before-deserialization hook of this registry.
    */
    if (!isHeader) {
      trackConsumedSchemaId(message, type, schemaId)
    }

    const schema = this.#schemas.get(schemaId)
    if (!schema) {
      throw new UserError(`Schema with ID ${schemaId} not found.`, { missingSchema: schemaId })
    }

    switch (schema.type) {
      case 'avro':
        return (schema.schema as Type).fromBuffer(data.subarray(5))
      case 'protobuf': {
        const typeName = this.#protobufTypeMapper(schemaId, type, message as MessageToConsume)
        const Type = (schema.schema as Root).lookupType(typeName)
        const offset = readProtobufMessageIndexes(data, 5, Type)

        if (!this.#protobufLegacyFallback) {
          if (offset === -1) {
            throw new UserError(`The Protobuf message indexes do not match the type ${typeName}.`, { schemaId })
          }

          return Type.decode(data.subarray(offset))
        }

        if (offset !== -1) {
          try {
            return Type.decode(data.subarray(offset))
          } catch {
            // Retry below with the legacy format
          }
        }

        // Payloads written by previous versions of this library have no message indexes after the schema ID
        return Type.decode(data.subarray(5))
      }

      case 'json': {
        const parsed = JSON.parse(data.subarray(5).toString('utf-8'))
        const validate = schema.schema as ValidateFunction
        const valid = validate(parsed)

        if (!valid) {
          throw new SchemaValidationError(
            `JSON Schema validation failed before deserialization: ${this.#jsonErrorsText!(validate.errors)}`,
            {
              schemaId,
              schemaType: 'json',
              phase: 'deserialization',
              payloadType: type,
              type,
              data: parsed,
              headers,
              validationErrors: validate.errors
            }
          )
        }

        return parsed
      }
    }
  }

  #loadProtobuf () {
    try {
      return require('protobufjs').parse
      /* c8 ignore next 5 - In tests protobufjs is always available */
    } catch (e) {
      throw new UnsupportedFormatError(
        'Cannot load protobufjs module, which is an optionalDependency. Please check your local installation.'
      )
    }
  }
}
