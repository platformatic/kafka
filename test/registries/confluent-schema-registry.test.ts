import { deepStrictEqual, match, ok, rejects, strictEqual, throws } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { readFileSync } from 'node:fs'
import { createServer, type IncomingHttpHeaders, type IncomingMessage, type ServerResponse } from 'node:http'
import { createServer as createHttpsServer, type ServerOptions as HttpsServerOptions } from 'node:https'
import { type AddressInfo } from 'node:net'
import test, { type TestContext } from 'node:test'
import type { Root } from 'protobufjs'
import { MultipleErrors, NetworkError, TimeoutError, UserError } from '../../src/errors.ts'
import {
  type DeserializationErrorContext,
  DeserializationErrorActions,
  type Message,
  MessagesStreamModes,
  noopDeserializer,
  SchemaValidationError,
  stringDeserializer,
  stringSerializer
} from '../../src/index.ts'
import {
  ConfluentSchemaRegistry,
  createUndiciAgent,
  encodeProtobufMessageIndexes,
  protobufFirstMessageIndexes
} from '../../src/registries/confluent-schema-registry.ts'
import {
  confluentSchemaRegistryAuthBasicUrl,
  confluentSchemaRegistryBearerUrl,
  confluentSchemaRegistryUrl,
  createConsumer,
  createProducer,
  createTopic
} from '../helpers.ts'

const originalEmitWarning = process.emitWarning

test.before(() => {
  process.emitWarning = ((..._args: Parameters<typeof process.emitWarning>) => {}) as typeof process.emitWarning
})

test.after(() => {
  process.emitWarning = originalEmitWarning
})

interface Datum {
  id: number
  name: string
}

function createSubject (): string {
  return `S${randomUUID().replaceAll('-', '')}`
}

async function registerSchema (url: string, subject: string, schemaType: string, schema: string) {
  const response = await fetch(`${url}/subjects/${encodeURIComponent(subject)}/versions`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/vnd.schemaregistry.v1+json' },
    body: JSON.stringify({ schemaType, schema })
  })

  if (!response.ok) {
    throw new UserError(`Failed to register schema: [HTTP ${response.status}]`, {
      cause: (await response.json()) as Error
    })
  }

  const schemaData = (await response.json()) as { id: number }
  return schemaData.id
}

test('skips null payloads before deserialization', async () => {
  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl
  })
  let fetches = 0

  registry.fetchSchema = async (_, callback) => {
    fetches++
    callback(null)
  }

  const hook = registry.getBeforeDeserializationHook()
  const message = {
    length: 0,
    attributes: 0,
    timestampDelta: 0n,
    offsetDelta: 0,
    key: null,
    value: Buffer.from('value'),
    headers: [],
    topic: 'topic',
    partition: 0
  }

  strictEqual(registry.getSchemaId(null, 'key'), undefined)

  await new Promise<void>((resolve, reject) => {
    hook(null, 'key', message, error => {
      if (error) {
        reject(error)
        return
      }

      resolve()
    })
  })

  strictEqual(fetches, 0)
})

test('supports producing and consuming messages using Confluent Schema Registry and AVRO', async t => {
  const topic = await createTopic(t, true)

  const producerRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl
  })
  const consumerRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl
  })

  // Register a schema
  const subject = createSubject()
  const schemaId = await registerSchema(
    confluentSchemaRegistryUrl,
    subject,
    'AVRO',
    JSON.stringify({
      type: 'record',
      name: subject,
      fields: [
        { name: 'id', type: 'int' },
        { name: 'name', type: 'string' }
      ]
    })
  )

  const producer = await createProducer(t, { registry: producerRegistry })
  await producer.send({
    messages: [
      {
        topic,
        key: 'key-1',
        value: { id: 1, name: 'Alice' },
        headers: { header1: 'value1' },
        metadata: { schemas: { value: schemaId } }
      },
      { topic, key: 'key-2', value: { id: 2, name: 'Bob' }, metadata: { schemas: { value: schemaId } } }
    ]
  })

  // Create a raw consumer to verify that messages are correctly encoded

  {
    const consumer = createConsumer(t, {
      deserializers: {
        key: stringDeserializer,
        value: noopDeserializer
      }
    })
    const stream = await consumer.consume({ topics: [topic], maxFetches: 1, mode: MessagesStreamModes.EARLIEST })
    const messages = []
    for await (const message of stream) {
      messages.push(message)
    }

    deepStrictEqual(messages[0].key, 'key-1')
    deepStrictEqual(messages[1].key, 'key-2')
    deepStrictEqual(messages[0].value.subarray(0, 5), Buffer.from([0, 0, 0, 0, schemaId]))
    deepStrictEqual(messages[1].value.subarray(0, 5), Buffer.from([0, 0, 0, 0, schemaId]))
  }

  // Consume using the consumer registry
  {
    const consumer = createConsumer(t, {
      registry: consumerRegistry
    })
    const stream = await consumer.consume({ topics: [topic], maxFetches: 1, mode: MessagesStreamModes.EARLIEST })
    const messages = []
    for await (const message of stream) {
      messages.push(message)
    }

    deepStrictEqual(messages[0].key, 'key-1')
    deepStrictEqual(messages[1].key, 'key-2')
    deepStrictEqual(structuredClone(messages[0].value), { id: 1, name: 'Alice' })
    deepStrictEqual(structuredClone(messages[1].value), { id: 2, name: 'Bob' })
  }
})

test('supports producing and consuming messages using Confluent Schema Registry and ProtocolBuffers', async t => {
  const topic = await createTopic(t, true)

  const producerRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl,
    protobufTypeMapper: () => 'Datum'
  })
  const consumerRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl,
    protobufTypeMapper: () => 'Datum'
  })

  // Register a schema
  const subject = createSubject()
  const schemaId = await registerSchema(
    confluentSchemaRegistryUrl,
    subject,
    'PROTOBUF',
    'syntax = "proto3"; message Datum { int32 id = 1;  string name = 2; }'
  )

  const producer = await createProducer(t, { registry: producerRegistry })
  await producer.send({
    messages: [
      { topic, key: 'key-1', value: { id: 1, name: 'Alice' }, metadata: { schemas: { value: schemaId } } },
      { topic, key: 'key-2', value: { id: 2, name: 'Bob' }, metadata: { schemas: { value: schemaId } } }
    ]
  })

  // Create a raw consumer to verify that messages are correctly encoded

  {
    const consumer = createConsumer(t, {
      deserializers: {
        key: stringDeserializer,
        value: noopDeserializer
      }
    })
    const stream = await consumer.consume({ topics: [topic], maxFetches: 1, mode: MessagesStreamModes.EARLIEST })
    const messages = []
    for await (const message of stream) {
      messages.push(message)
    }

    deepStrictEqual(messages[0].key, 'key-1')
    deepStrictEqual(messages[1].key, 'key-2')
    deepStrictEqual(messages[0].value.subarray(0, 5), Buffer.from([0, 0, 0, 0, schemaId]))
    deepStrictEqual(messages[1].value.subarray(0, 5), Buffer.from([0, 0, 0, 0, schemaId]))
  }

  // Consume using the consumer registry
  {
    const consumer = createConsumer(t, {
      registry: consumerRegistry
    })
    const stream = await consumer.consume({ topics: [topic], maxFetches: 1, mode: MessagesStreamModes.EARLIEST })
    const messages = []
    for await (const message of stream) {
      messages.push(message)
    }

    deepStrictEqual(messages[0].key, 'key-1')
    deepStrictEqual(messages[1].key, 'key-2')
    deepStrictEqual(structuredClone(messages[0].value), { id: 1, name: 'Alice' })
    deepStrictEqual(structuredClone(messages[1].value), { id: 2, name: 'Bob' })
  }
})

async function createProtobufIndexesRegistry (t: TestContext, options: { protobufLegacyFallback?: boolean } = {}) {
  const schema = `
    syntax = "proto3";
    package test.v1;
    enum Color { RED = 0; }
    message Other { string x = 1; }
    message Datum {
      int32 id = 1;
      string name = 2;
      message Inner { int32 count = 1; }
    }
  `

  const fetchMock = t.mock.method(globalThis, 'fetch', async () => {
    return new Response(JSON.stringify({ schemaType: 'PROTOBUF', schema }))
  })

  const mapper = { typeName: '' }
  const registry = new ConfluentSchemaRegistry<string, object, string, string>({
    url: confluentSchemaRegistryUrl,
    protobufTypeMapper: () => mapper.typeName,
    ...options
  })

  await new Promise<void>((resolve, reject) => {
    registry.fetchSchema(1, error => (error ? reject(error) : resolve()))
  })

  // Restore fetch right away, as the helper can be called more than once in the same test
  fetchMock.mock.restore()

  return {
    registry,
    mapper,
    serialize: registry.getSerializers().value!,
    deserialize: registry.getDeserializers().value!
  }
}

test('writes and reads the Confluent message indexes of ProtocolBuffers payloads', async t => {
  // Magic byte and schema ID, then the message indexes ([0] is a single 0 byte), then the Protobuf message
  const cases = [
    { type: 'test.v1.Other', value: { x: 'a' }, hex: '00' + '00000001' + '00' + '0a0161' },
    { type: 'test.v1.Datum', value: { id: 1, name: 'Alice' }, hex: '00' + '00000001' + '0202' + '08011205416c696365' },
    { type: 'test.v1.Datum.Inner', value: { count: 5 }, hex: '00' + '00000001' + '040200' + '0805' }
  ]

  // The indexes are always written, and read whether or not the legacy fallback is enabled
  for (const protobufLegacyFallback of [true, false]) {
    const { mapper, serialize, deserialize } = await createProtobufIndexesRegistry(t, { protobufLegacyFallback })

    for (const { type, value, hex } of cases) {
      mapper.typeName = type
      const message = { topic: 'topic', metadata: { schemas: { value: 1 } } }

      strictEqual(serialize(value, undefined, message as any)!.toString('hex'), hex)
      deepStrictEqual(structuredClone(deserialize(Buffer.from(hex, 'hex'), undefined, message as any)), value)
    }

    // [0] can also be written in its long form, a count of 1 followed by 0
    mapper.typeName = 'test.v1.Other'
    deepStrictEqual(
      structuredClone(deserialize(Buffer.from('00' + '00000001' + '0200' + '0a0161', 'hex'), undefined, {} as any)),
      { x: 'a' }
    )
  }
})

test('reads ProtocolBuffers payloads without message indexes, as written by previous versions, by default', async t => {
  const { mapper, deserialize } = await createProtobufIndexesRegistry(t)

  // Magic byte and schema ID, then directly the Protobuf message
  const cases = [
    { type: 'test.v1.Other', value: { x: 'a' }, hex: '00' + '00000001' + '0a0161' },
    { type: 'test.v1.Datum', value: { id: 42, name: 'a' }, hex: '00' + '00000001' + '082a120161' },
    { type: 'test.v1.Datum', value: { id: 1, name: 'Alice' }, hex: '00' + '00000001' + '08011205416c696365' },
    { type: 'test.v1.Datum.Inner', value: { count: 5 }, hex: '00' + '00000001' + '0805' },
    { type: 'test.v1.Datum', value: {}, hex: '00' + '00000001' }
  ]

  for (const { type, value, hex } of cases) {
    mapper.typeName = type
    deepStrictEqual(structuredClone(deserialize(Buffer.from(hex, 'hex'), undefined, {} as any)), value)
  }
})

test('retries ProtocolBuffers payloads which cannot be decoded after the message indexes with the legacy format', async t => {
  const { mapper, deserialize } = await createProtobufIndexesRegistry(t)
  mapper.typeName = 'test.v1.Other'

  /*
    The indexes match but the message is truncated. The legacy retry reads the 0 byte of the indexes as a field tag,
    which is the error thrown.
  */
  throws(
    () => deserialize(Buffer.from('00' + '00000001' + '00' + '0a0561', 'hex'), undefined, {} as any),
    /illegal tag: field number 0/
  )
})

test('rejects ProtocolBuffers payloads without message indexes when protobufLegacyFallback is false', async t => {
  const { mapper, deserialize } = await createProtobufIndexesRegistry(t, { protobufLegacyFallback: false })

  // Without the check of the indexes, the first of these payloads used to be decoded as an empty object
  const cases = [
    { type: 'test.v1.Datum', hex: '00' + '00000001' + '082a120161' },
    { type: 'test.v1.Other', hex: '00' + '00000001' + '0a0161' },
    { type: 'test.v1.Datum.Inner', hex: '00' + '00000001' + '0805' },
    { type: 'test.v1.Datum', hex: '00' + '00000001' }
  ]

  for (const { type, hex } of cases) {
    mapper.typeName = type

    throws(
      () => deserialize(Buffer.from(hex, 'hex'), undefined, {} as any),
      (error: UserError) => {
        strictEqual(error instanceof UserError, true)
        strictEqual(error.message, `The Protobuf message indexes do not match the type ${type}.`)
        return true
      }
    )
  }
})

test('caches the Confluent message indexes of ProtocolBuffers types', async t => {
  const { registry } = await createProtobufIndexesRegistry(t)
  const root = registry.get(1)!.schema as Root

  strictEqual(protobufFirstMessageIndexes.toString('hex'), '00')
  strictEqual(encodeProtobufMessageIndexes(root.lookupType('test.v1.Other')), protobufFirstMessageIndexes)

  const inner = root.lookupType('test.v1.Datum.Inner')
  const encoded = encodeProtobufMessageIndexes(inner)
  strictEqual(encoded.toString('hex'), '040200')
  strictEqual(encodeProtobufMessageIndexes(inner), encoded)
})

test('supports producing and consuming messages using Confluent Schema Registry and JSON Schema', async t => {
  const topic = await createTopic(t, true)

  const producerRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl
  })
  const consumerRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl
  })

  // Register a schema
  const subject = createSubject()
  const schemaId = await registerSchema(
    confluentSchemaRegistryUrl,
    subject,
    'JSON',
    JSON.stringify({
      type: 'object',
      properties: {
        id: { type: 'integer' },
        name: { type: 'string' }
      },
      required: ['id', 'name'],
      additionalProperties: false
    })
  )

  const producer = await createProducer(t, { registry: producerRegistry })
  await producer.send({
    messages: [
      { topic, key: 'key-1', value: { id: 1, name: 'Alice' }, metadata: { schemas: { value: schemaId } } },
      { topic, key: 'key-2', value: { id: 2, name: 'Bob' }, metadata: { schemas: { value: schemaId } } }
    ]
  })

  // Create a raw consumer to verify that messages are correctly encoded

  {
    const consumer = createConsumer(t, {
      deserializers: {
        key: stringDeserializer,
        value: noopDeserializer
      }
    })
    const stream = await consumer.consume({ topics: [topic], maxFetches: 1, mode: MessagesStreamModes.EARLIEST })
    const messages = []
    for await (const message of stream) {
      messages.push(message)
    }

    deepStrictEqual(messages[0].key, 'key-1')
    deepStrictEqual(messages[1].key, 'key-2')
    deepStrictEqual(messages[0].value.subarray(0, 5), Buffer.from([0, 0, 0, 0, schemaId]))
    deepStrictEqual(messages[1].value.subarray(0, 5), Buffer.from([0, 0, 0, 0, schemaId]))
  }

  // Consume using the consumer registry
  {
    const consumer = createConsumer(t, {
      registry: consumerRegistry
    })
    const stream = await consumer.consume({ topics: [topic], maxFetches: 1, mode: MessagesStreamModes.EARLIEST })
    const messages = []
    for await (const message of stream) {
      messages.push(message)
    }

    deepStrictEqual(messages[0].key, 'key-1')
    deepStrictEqual(messages[1].key, 'key-2')
    deepStrictEqual(structuredClone(messages[0].value), { id: 1, name: 'Alice' })
    deepStrictEqual(structuredClone(messages[1].value), { id: 2, name: 'Bob' })
  }
})

test('supports JSON Schema drafts 04, 06, 07, and 2020-12', async () => {
  const schemas = [
    {
      schema: {
        $schema: 'http://json-schema.org/draft-04/schema#',
        type: 'number',
        minimum: 2,
        exclusiveMinimum: true
      },
      valid: 3,
      invalid: 2
    },
    {
      schema: {
        $schema: 'http://json-schema.org/draft-06/schema#',
        type: 'number',
        exclusiveMinimum: 2
      },
      valid: 3,
      invalid: 2
    },
    {
      schema: {
        $schema: 'http://json-schema.org/draft-07/schema#',
        type: 'number',
        exclusiveMinimum: 2
      },
      valid: 3,
      invalid: 2
    },
    {
      schema: {
        $schema: 'https://json-schema.org/draft/2020-12/schema',
        type: 'array',
        prefixItems: [{ type: 'string' }],
        items: false,
        minItems: 1
      },
      valid: ['value'],
      invalid: ['value', 'extra']
    }
  ]
  const originalFetch = globalThis.fetch

  try {
    for (const { schema, valid, invalid } of schemas) {
      const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({ url: confluentSchemaRegistryUrl })
      ;(globalThis as { fetch: typeof fetch }).fetch = async () => {
        return new Response(JSON.stringify({ schemaType: 'JSON', schema: JSON.stringify(schema) }))
      }

      await new Promise<void>((resolve, reject) => {
        registry.fetchSchema(1, error => {
          if (error) {
            reject(error)
            return
          }

          resolve()
        })
      })

      const validate = registry.get(1)?.schema as (data: unknown) => boolean
      strictEqual(validate(valid), true)
      strictEqual(validate(invalid), false)
    }
  } finally {
    ;(globalThis as { fetch: typeof fetch }).fetch = originalFetch
  }
})

test('configures AJV registration for JSON schema versions with the same ID', async t => {
  const drafts = [
    { name: 'default', uri: undefined, idKeyword: '$id' },
    { name: 'draft-04', uri: 'http://json-schema.org/draft-04/schema#', idKeyword: 'id' },
    { name: 'draft-06', uri: 'http://json-schema.org/draft-06/schema#', idKeyword: '$id' },
    { name: 'draft-07', uri: 'http://json-schema.org/draft-07/schema#', idKeyword: '$id' },
    { name: '2020-12', uri: 'https://json-schema.org/draft/2020-12/schema', idKeyword: '$id' }
  ]

  for (const draft of drafts) {
    for (const addUsedSchema of [undefined, true, false]) {
      await t.test(`${draft.name}, addUsedSchema: ${addUsedSchema ?? 'default'}`, async t => {
        const registry = new ConfluentSchemaRegistry({
          url: confluentSchemaRegistryUrl,
          jsonAjvOptions: addUsedSchema === undefined ? undefined : { addUsedSchema }
        })
        const schemas = [1, 10].map(minimum => ({
          ...(draft.uri ? { $schema: draft.uri } : {}),
          [draft.idKeyword]: 'https://example.com/versioned.json',
          type: 'object',
          definitions: { value: { type: 'integer', minimum } },
          properties: { value: { $ref: '#/definitions/value' } },
          required: ['value']
        }))
        let fetches = 0
        t.mock.method(globalThis, 'fetch', async () => {
          return new Response(JSON.stringify({ schemaType: 'JSON', schema: JSON.stringify(schemas[fetches++]) }))
        })

        for (const id of [1, 2]) {
          const error = await new Promise<Error | undefined>(resolve => {
            registry.fetchSchema(id, error => resolve(error as Error | undefined))
          })

          if (id === 2 && addUsedSchema !== false) {
            match(error!.message, /already exists/)
            strictEqual(registry.get(2), undefined)
          } else {
            strictEqual(error, undefined)
          }
        }

        // Each Confluent ID must retain its own validation rules, including local references.
        const validateFirst = registry.get(1)!.schema as (data: unknown) => boolean
        strictEqual(validateFirst({ value: 1 }), true)
        strictEqual(validateFirst({ value: 0 }), false)

        if (addUsedSchema === false) {
          const validateSecond = registry.get(2)!.schema as (data: unknown) => boolean
          strictEqual(validateSecond({ value: 10 }), true)
          strictEqual(validateSecond({ value: 1 }), false)
          strictEqual(validateFirst({ value: 1 }), true)

          strictEqual(registry.get(1)!.schema, validateFirst)
          strictEqual(registry.get(2)!.schema, validateSecond)
        }

        strictEqual(fetches, 2)
      })
    }
  }
})

test('deduplicates concurrent fetches for the same JSON schema ID', async () => {
  const subject = createSubject()
  const schemaId = await registerSchema(
    confluentSchemaRegistryUrl,
    subject,
    'JSON',
    JSON.stringify({
      $id: 'series.json',
      type: 'object',
      properties: {
        id: { type: 'integer' }
      },
      required: ['id']
    })
  )

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl
  })

  function fetchSchema () {
    return new Promise<void>((resolve, reject) => {
      registry.fetchSchema(schemaId, err => {
        if (err) {
          reject(err)
          return
        }

        resolve()
      })
    })
  }

  await Promise.all([fetchSchema(), fetchSchema()])

  strictEqual(registry.get(schemaId)?.type, 'json')
})

test('uses strict AJV validation for JSON schemas by default', async () => {
  const subject = createSubject()
  const schemaId = await registerSchema(
    confluentSchemaRegistryUrl,
    subject,
    'JSON',
    JSON.stringify({
      type: 'object',
      properties: {
        id: { type: 'integer', 'x-extension': true }
      }
    })
  )

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl
  })

  const error = await new Promise<Error | undefined>(resolve => {
    registry.fetchSchema(schemaId, err => {
      resolve(err as Error | undefined)
    })
  })

  strictEqual(error instanceof Error, true)
  match(error!.message, /unknown keyword: "x-extension"/)
})

test('supports disabling strict AJV validation for JSON schemas', async () => {
  const subject = createSubject()
  const schemaId = await registerSchema(
    confluentSchemaRegistryUrl,
    subject,
    'JSON',
    JSON.stringify({
      type: 'object',
      properties: {
        id: { type: 'integer', 'x-extension': true }
      },
      required: ['id']
    })
  )

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl,
    jsonAjvOptions: { strict: false }
  })

  const error = await new Promise<Error | undefined>(resolve => {
    registry.fetchSchema(schemaId, err => {
      resolve(err as Error | undefined)
    })
  })

  strictEqual(error, undefined)

  const schema = registry.get(schemaId)
  strictEqual(schema?.type, 'json')

  const validate = schema!.schema as (data: unknown) => boolean
  strictEqual(validate({ id: 1 }), true)
  strictEqual(validate({}), false)
})

test('fails on JSON schema validation when producing', async t => {
  const topic = await createTopic(t, true)

  const producerRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl,
    jsonValidateSend: true
  })

  // Register a schema
  const subject = createSubject()
  const schemaId = await registerSchema(
    confluentSchemaRegistryUrl,
    subject,
    'JSON',
    JSON.stringify({
      type: 'object',
      properties: {
        id: { type: 'integer' },
        name: { type: 'string' }
      },
      required: ['id', 'name'],
      additionalProperties: false
    })
  )

  try {
    const producer = await createProducer(t, { registry: producerRegistry })
    await producer.send({
      messages: [
        {
          topic,
          key: 'key-1',
          value: { id: 1, name: 'Alice', foo: 'bar' } as Datum,
          metadata: { schemas: { value: schemaId } }
        }
      ]
    })

    throw new Error('Expected error was not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message, 'Failed to serialize a message.')
    strictEqual(error.cause instanceof SchemaValidationError, true)
    strictEqual(error.cause.phase, 'serialization')
    strictEqual(
      error.cause.message,
      'JSON Schema validation failed before serialization: data must NOT have additional properties'
    )
  }
})

test('fails on JSON schema validation when consuming', async t => {
  const topic = await createTopic(t, true)

  const consumerRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl
  })

  // Register a schema
  const subject = createSubject()
  const schemaId = await registerSchema(
    confluentSchemaRegistryUrl,
    subject,
    'JSON',
    JSON.stringify({
      type: 'object',
      properties: {
        id: { type: 'integer' },
        name: { type: 'string' }
      },
      required: ['id', 'name'],
      additionalProperties: false
    })
  )

  const producer = await createProducer(t, {
    serializers: {
      key: stringSerializer,
      value (value: object | undefined) {
        return Buffer.concat([Buffer.from([0, 0, 0, 0, schemaId]), Buffer.from(JSON.stringify(value))])
      }
    }
  })

  await producer.send({
    messages: [
      { topic, key: 'key-1', value: { id: 1, name: 'Alice', foo: 'bar' }, metadata: { schemas: { value: schemaId } } }
    ]
  })

  try {
    const consumer = createConsumer(t, {
      registry: consumerRegistry
    })
    const stream = await consumer.consume({ topics: [topic], maxFetches: 1, mode: MessagesStreamModes.EARLIEST })
    const messages = []
    for await (const message of stream) {
      messages.push(message)
    }

    throw new Error('Expected error was not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message, 'Failed to deserialize a message.')
    strictEqual(error.cause instanceof SchemaValidationError, true)
    strictEqual(error.cause.phase, 'deserialization')
    strictEqual(
      error.cause.message,
      'JSON Schema validation failed before deserialization: data must NOT have additional properties'
    )
  }
})

test('exposes malformed JSON and JSON schema validation errors to onDeserializationError', async t => {
  const topic = await createTopic(t, true)
  const consumerRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl
  })
  const subject = createSubject()
  const schemaId = await registerSchema(
    confluentSchemaRegistryUrl,
    subject,
    'JSON',
    JSON.stringify({
      type: 'object',
      properties: {
        id: { type: 'integer' },
        name: { type: 'string' }
      },
      required: ['id', 'name'],
      additionalProperties: false
    })
  )
  const schemaHeader = Buffer.alloc(5)
  schemaHeader.writeInt32BE(schemaId, 1)
  const producer = createProducer<string, string>(t, {
    serializers: {
      key: stringSerializer,
      value (value) {
        return Buffer.concat([schemaHeader, Buffer.from(value!)])
      }
    }
  })
  const firstTimestamp = BigInt(Date.now())
  const secondTimestamp = firstTimestamp + 1000n

  await producer.send({
    messages: [
      {
        topic,
        key: 'schema-invalid',
        value: JSON.stringify({ id: 1, name: 'Alice', foo: 'bar' }),
        timestamp: firstTimestamp
      },
      { topic, key: 'malformed', value: '{"id":', timestamp: secondTimestamp }
    ]
  })

  const failures: DeserializationErrorContext[] = []
  const consumer = createConsumer(t, { registry: consumerRegistry })
  const stream = await consumer.consume({
    topics: [topic],
    maxFetches: 1,
    mode: MessagesStreamModes.EARLIEST,
    onDeserializationError (context) {
      failures.push(context)
      return DeserializationErrorActions.SKIP
    }
  })

  const messages = await Array.fromAsync(stream)
  strictEqual(messages.length, 0)
  strictEqual(failures.length, 2)
  deepStrictEqual(
    failures.map(({ offset }) => offset),
    [0n, 1n]
  )
  deepStrictEqual(
    failures.map(({ payloadType }) => payloadType),
    ['value', 'value']
  )
  deepStrictEqual(
    failures.map(({ timestamp }) => timestamp),
    [firstTimestamp, secondTimestamp]
  )
  strictEqual(failures.every(failure => failure.topic === topic), true)
  strictEqual(failures.every(({ partition }) => partition === 0), true)
  strictEqual(failures.every(({ commit }) => typeof commit === 'function'), true)
  strictEqual(failures.every(({ record }) => Buffer.isBuffer(record.value)), true)
  strictEqual(failures.some(({ error }) => error instanceof SyntaxError), true)

  const validationError = failures.map(({ error }) => error).find(error => error instanceof SchemaValidationError)
  strictEqual(validationError instanceof SchemaValidationError, true)
  strictEqual(validationError?.schemaId, schemaId)
  strictEqual(validationError?.schemaType, 'json')
  strictEqual(validationError?.phase, 'deserialization')
  strictEqual(validationError?.payloadType, 'value')
  strictEqual(Array.isArray(validationError?.validationErrors), true)
})

test('fails on missing schema on the registry when producing', async t => {
  const topic = await createTopic(t, true)

  const producerRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl,
    jsonValidateSend: true
  })

  try {
    const producer = await createProducer(t, { registry: producerRegistry })
    await producer.send({
      messages: [
        {
          topic,
          key: 'key-1',
          value: { id: 1, name: 'Alice', foo: 'bar' } as Datum,
          metadata: { schemas: { value: 100 } }
        }
      ]
    })

    throw new Error('Expected error was not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message, 'Failed to fetch a schema: [HTTP 404]')
  }
})

test('fails on missing schema on the registry when consuming', async t => {
  const topic = await createTopic(t, true)

  const consumerRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl
  })

  const producer = await createProducer(t, {
    serializers: {
      key: stringSerializer,
      value (value: object | undefined) {
        return Buffer.concat([Buffer.from([0, 0, 0, 0, 100]), Buffer.from(JSON.stringify(value))])
      }
    }
  })

  await producer.send({
    messages: [
      {
        topic,
        key: 'key-1',
        value: { id: 1, name: 'Alice', foo: 'bar' } as Datum,
        metadata: { schemas: { value: 100 } }
      }
    ]
  })

  try {
    const consumer = createConsumer(t, {
      registry: consumerRegistry
    })
    const stream = await consumer.consume({ topics: [topic], maxFetches: 1, mode: MessagesStreamModes.EARLIEST })
    const messages = []
    for await (const message of stream) {
      messages.push(message)
    }

    throw new Error('Expected error was not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message, 'Failed to fetch a schema: [HTTP 404]')
  }
})

test('fails on missing schema locally when producing', async t => {
  const topic = await createTopic(t, true)

  const producerRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl,
    jsonValidateSend: true
  })

  producerRegistry.fetchSchema = async (_, cb) => {
    cb(null)
  }

  try {
    const producer = await createProducer(t, { registry: producerRegistry })
    await producer.send({
      messages: [
        {
          topic,
          key: 'key-1',
          value: { id: 1, name: 'Alice', foo: 'bar' } as Datum,
          metadata: { schemas: { value: 100 } }
        }
      ]
    })

    throw new Error('Expected error was not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message, 'Failed to serialize a message.')
    strictEqual(error.cause.message, 'Schema with ID 100 not found.')
  }
})

test('fails on missing schema locally when consuming', async t => {
  const topic = await createTopic(t, true)

  const consumerRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl
  })

  consumerRegistry.fetchSchema = async (_, cb) => {
    cb(null)
  }

  const producer = await createProducer(t, {
    serializers: {
      key: stringSerializer,
      value (value: object | undefined) {
        return Buffer.concat([Buffer.from([0, 0, 0, 0, 100]), Buffer.from(JSON.stringify(value))])
      }
    }
  })

  await producer.send({
    messages: [
      {
        topic,
        key: 'key-1',
        value: { id: 1, name: 'Alice', foo: 'bar' } as Datum,
        metadata: { schemas: { value: 100 } }
      }
    ]
  })

  try {
    const consumer = createConsumer(t, {
      registry: consumerRegistry
    })
    const stream = await consumer.consume({ topics: [topic], maxFetches: 1, mode: MessagesStreamModes.EARLIEST })
    const messages = []
    for await (const message of stream) {
      messages.push(message)
    }

    throw new Error('Expected error was not thrown')
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message, 'Failed to deserialize a message.')
    strictEqual(error.cause.message, 'Schema with ID 100 not found.')
  }
})

test('supports Auth-Basic authentication', async t => {
  const topic = await createTopic(t, true)

  const unAuthenticatedRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryAuthBasicUrl
  })
  const authenticatedRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryAuthBasicUrl,
    auth: { username: 'user', password: 'password' }
  })

  // Register a schema
  const subject = createSubject()
  const schemaId = await registerSchema(
    confluentSchemaRegistryUrl,
    subject,
    'AVRO',
    JSON.stringify({
      type: 'record',
      name: subject,
      fields: [
        { name: 'id', type: 'int' },
        { name: 'name', type: 'string' }
      ]
    })
  )

  try {
    const producer = await createProducer(t, { registry: unAuthenticatedRegistry })
    await producer.send({
      messages: [
        {
          topic,
          key: 'key-1',
          value: { id: 1, name: 'Alice' },
          headers: { header1: 'value1' },
          metadata: { schemas: { value: schemaId } }
        },
        { topic, key: 'key-2', value: { id: 2, name: 'Bob' }, metadata: { schemas: { value: schemaId } } }
      ]
    })
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message, 'Failed to fetch a schema: [HTTP 401]')
  }

  const producer = await createProducer(t, { registry: authenticatedRegistry })
  const res = await producer.send({
    messages: [
      {
        topic,
        key: 'key-1',
        value: { id: 1, name: 'Alice' },
        headers: { header1: 'value1' },
        metadata: { schemas: { value: schemaId } }
      },
      { topic, key: 'key-2', value: { id: 2, name: 'Bob' }, metadata: { schemas: { value: schemaId } } }
    ]
  })

  strictEqual(res.offsets![0].topic, topic)
})

test('treats /schemas/ids/{id} responses without schemaType as AVRO', async t => {
  const topic = await createTopic(t, true)

  const subject = createSubject()
  const schemaId = await registerSchema(
    confluentSchemaRegistryUrl,
    subject,
    'AVRO',
    JSON.stringify({
      type: 'record',
      name: subject,
      fields: [
        { name: 'id', type: 'int' },
        { name: 'name', type: 'string' }
      ]
    })
  )

  const originalFetch = fetch
  const patchedFetch: typeof fetch = async (input, init) => {
    const response = await originalFetch(input, init)
    const url = typeof input === 'string' ? input : (input as URL | Request).toString()

    if (!response.ok || !url.endsWith(`/schemas/ids/${schemaId}`)) {
      return response
    }

    const body = (await response.json()) as { schema: string; schemaType?: string }
    delete body.schemaType

    return new Response(JSON.stringify(body), {
      status: response.status,
      statusText: response.statusText,
      headers: response.headers
    })
  }

  ;(globalThis as { fetch: typeof fetch }).fetch = patchedFetch

  t.after(() => {
    ;(globalThis as { fetch: typeof fetch }).fetch = originalFetch
  })

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl
  })

  const producer = await createProducer(t, { registry })
  await producer.send({
    messages: [{ topic, key: 'key-1', value: { id: 1, name: 'Alice' }, metadata: { schemas: { value: schemaId } } }]
  })

  const consumer = createConsumer(t, { registry })
  const stream = await consumer.consume({ topics: [topic], maxFetches: 1, mode: MessagesStreamModes.EARLIEST })
  const messages = []
  for await (const message of stream) {
    messages.push(message)
  }

  deepStrictEqual(messages[0].key, 'key-1')
  deepStrictEqual(structuredClone(messages[0].value), { id: 1, name: 'Alice' })
})

test('supports Bearer token authentication', async t => {
  const topic = await createTopic(t, true)

  const unAuthenticatedRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryAuthBasicUrl
  })
  const authenticatedRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryBearerUrl,
    auth: { token: 'TOKEN' }
  })

  // Register a schema
  const subject = createSubject()
  const schemaId = await registerSchema(
    confluentSchemaRegistryUrl,
    subject,
    'AVRO',
    JSON.stringify({
      type: 'record',
      name: subject,
      fields: [
        { name: 'id', type: 'int' },
        { name: 'name', type: 'string' }
      ]
    })
  )

  try {
    const producer = await createProducer(t, { registry: unAuthenticatedRegistry })
    await producer.send({
      messages: [
        {
          topic,
          key: 'key-1',
          value: { id: 1, name: 'Alice' },
          headers: { header1: 'value1' },
          metadata: { schemas: { value: schemaId } }
        },
        { topic, key: 'key-2', value: { id: 2, name: 'Bob' }, metadata: { schemas: { value: schemaId } } }
      ]
    })
  } catch (error) {
    strictEqual(error instanceof UserError, true)
    strictEqual(error.message, 'Failed to fetch a schema: [HTTP 401]')
  }

  const producer = await createProducer(t, { registry: authenticatedRegistry })
  const res = await producer.send({
    messages: [
      {
        topic,
        key: 'key-1',
        value: { id: 1, name: 'Alice' },
        headers: { header1: 'value1' },
        metadata: { schemas: { value: schemaId } }
      },
      { topic, key: 'key-2', value: { id: 2, name: 'Bob' }, metadata: { schemas: { value: schemaId } } }
    ]
  })

  strictEqual(res.offsets![0].topic, topic)
})

const avroStringSchema = JSON.stringify({ schemaType: 'AVRO', schema: JSON.stringify({ type: 'string' }) })

function answerWithAvroStringSchema (res: ServerResponse): void {
  res.writeHead(200, { 'Content-Type': 'application/json' })
  res.end(avroStringSchema)
}

async function createFakeRegistry (
  t: TestContext,
  handler: (res: ServerResponse, attempt: number) => void = answerWithAvroStringSchema
): Promise<{ url: string; requests: IncomingHttpHeaders[]; attempts: () => number }> {
  const requests: IncomingHttpHeaders[] = []
  let attempts = 0

  const server = createServer((req, res) => {
    requests.push(req.headers)
    handler(res, ++attempts)
  })

  server.listen(0, '127.0.0.1')
  await once(server, 'listening')

  t.after(() => {
    return new Promise<void>(resolve => {
      server.closeAllConnections()
      server.close(() => resolve())
    })
  })

  return { url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, requests, attempts: () => attempts }
}

function fetchSchema (registry: ConfluentSchemaRegistry<string, Datum, string, string>, id: number): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    registry.fetchSchema(id, error => {
      if (error) {
        reject(error)
        return
      }

      resolve()
    })
  })
}

test('sends additional custom headers on schema registry requests', async t => {
  const { url, requests } = await createFakeRegistry(t)

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    headers: {
      'Confluent-Identity-Pool-Id': 'pool-123',
      'target-sr-cluster': 'lsrc-456'
    }
  })

  await fetchSchema(registry, 1)

  strictEqual(requests.length, 1)
  strictEqual(requests[0]['confluent-identity-pool-id'], 'pool-123')
  strictEqual(requests[0]['target-sr-cluster'], 'lsrc-456')
  strictEqual(requests[0].authorization, undefined)
})

test('supports a custom headers provider, invoked on each request', async t => {
  const { url, requests } = await createFakeRegistry(t)

  let invocations = 0
  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    async headers () {
      invocations++
      return { 'Confluent-Identity-Pool-Id': `pool-${invocations}` }
    }
  })

  await fetchSchema(registry, 1)
  await fetchSchema(registry, 2)

  strictEqual(invocations, 2)
  strictEqual(requests[0]['confluent-identity-pool-id'], 'pool-1')
  strictEqual(requests[1]['confluent-identity-pool-id'], 'pool-2')
})

test('merges custom headers with authentication headers', async t => {
  const { url, requests } = await createFakeRegistry(t)

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    auth: { token: 'TOKEN' },
    headers: { 'Confluent-Identity-Pool-Id': 'pool-123' }
  })

  await fetchSchema(registry, 1)

  strictEqual(requests[0].authorization, 'Bearer TOKEN')
  strictEqual(requests[0]['confluent-identity-pool-id'], 'pool-123')
})

test('gives precedence to authentication options over custom headers', async t => {
  const { url, requests } = await createFakeRegistry(t)

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    auth: { username: 'user', password: 'password' },
    headers: { Authorization: 'Bearer IGNORED' }
  })

  await fetchSchema(registry, 1)

  strictEqual(requests[0].authorization, `Basic ${Buffer.from('user:password').toString('base64')}`)
})

test('does not mutate the custom headers object', async t => {
  const { url, requests } = await createFakeRegistry(t)

  const headers = { 'Confluent-Identity-Pool-Id': 'pool-123' }
  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    auth: { token: 'TOKEN' },
    headers
  })

  await fetchSchema(registry, 1)

  strictEqual(requests[0].authorization, 'Bearer TOKEN')
  deepStrictEqual(headers, { 'Confluent-Identity-Pool-Id': 'pool-123' })
})

test('times out slow schema registry requests', async t => {
  const { url } = await createFakeRegistry(t, () => {
    // Never answer, so that the request can only end with a timeout
  })

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    timeout: 200,
    retries: 0
  })

  const error = await fetchSchema(registry, 1).catch((error: Error) => error)

  strictEqual(error instanceof TimeoutError, true)
  strictEqual((error as Error).message, 'Fetching a schema timed out after 200 ms.')
})

test('supports disabling the schema registry request timeout', async t => {
  const { url } = await createFakeRegistry(t, res => {
    setTimeout(() => {
      res.writeHead(200, { 'Content-Type': 'application/json' })
      res.end(avroStringSchema)
    }, 300).unref()
  })

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    timeout: 0
  })

  await fetchSchema(registry, 1)

  strictEqual(registry.get(1)?.type, 'avro')
})

test('retries schema registry requests which fail with a retriable status', async t => {
  const { url, attempts } = await createFakeRegistry(t, (res, attempt) => {
    if (attempt < 3) {
      res.writeHead(503)
      res.end('Service Unavailable')
      return
    }

    res.writeHead(200, { 'Content-Type': 'application/json' })
    res.end(avroStringSchema)
  })

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    retries: 3,
    retryDelay: 10
  })

  await fetchSchema(registry, 1)

  strictEqual(attempts(), 3)
  strictEqual(registry.get(1)?.type, 'avro')
})

test('retries schema registry requests which fail with a network error', async t => {
  const { url, attempts } = await createFakeRegistry(t, (res, attempt) => {
    if (attempt < 2) {
      res.destroy()
      return
    }

    res.writeHead(200, { 'Content-Type': 'application/json' })
    res.end(avroStringSchema)
  })

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    retries: 3,
    retryDelay: 10
  })

  await fetchSchema(registry, 1)

  strictEqual(attempts(), 2)
  strictEqual(registry.get(1)?.type, 'avro')
})

test('gives up after the configured amount of retries', async t => {
  const { url, attempts } = await createFakeRegistry(t, res => {
    res.writeHead(503)
    res.end('Service Unavailable')
  })

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    retries: 2,
    retryDelay: 10
  })

  const error = (await fetchSchema(registry, 1).catch((error: Error) => error)) as MultipleErrors

  strictEqual(MultipleErrors.isMultipleErrors(error), true)
  strictEqual(error.message, 'Failed to fetch a schema after 3 attempts.')
  strictEqual(error.errors.length, 3)
  strictEqual(attempts(), 3)
  strictEqual(error.errors[0].message, 'Failed to fetch a schema: [HTTP 503]')
})

test('does not retry schema registry requests which fail with a non retriable status', async t => {
  const { url, attempts } = await createFakeRegistry(t, res => {
    res.writeHead(404)
    res.end('Not Found')
  })

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    retries: 3,
    retryDelay: 10
  })

  const error = (await fetchSchema(registry, 1).catch((error: Error) => error)) as UserError

  strictEqual(error instanceof UserError, true)
  strictEqual(error.message, 'Failed to fetch a schema: [HTTP 404]')
  strictEqual(error.response, 'Not Found')
  strictEqual(attempts(), 1)
})

test('supports a retryDelay function', async t => {
  const { url, attempts } = await createFakeRegistry(t, (res, attempt) => {
    if (attempt < 3) {
      res.writeHead(429)
      res.end('Too Many Requests')
      return
    }

    res.writeHead(200, { 'Content-Type': 'application/json' })
    res.end(avroStringSchema)
  })

  const delays: [number, number, string][] = []
  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    retries: 3,
    retryDelay (attempt, retries, error) {
      delays.push([attempt, retries, error.message])
      return attempt * 5
    }
  })

  await fetchSchema(registry, 1)

  strictEqual(attempts(), 3)
  deepStrictEqual(delays, [
    [1, 3, 'Failed to fetch a schema: [HTTP 429]'],
    [2, 3, 'Failed to fetch a schema: [HTTP 429]']
  ])
})

test('reports network failures as NetworkError', async t => {
  const { url } = await createFakeRegistry(t, res => {
    res.destroy()
  })

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    retries: 0
  })

  const error = (await fetchSchema(registry, 1).catch((error: Error) => error)) as NetworkError

  strictEqual(error instanceof NetworkError, true)
  strictEqual(error.message, 'Failed to fetch a schema.')
  ok(error.cause)
})

let tlsFolder = '../../test/fixtures/schema-registry-tls/'

/* c8 ignore next 3 - Only relevant when the tests are executed from the compiled sources */
if (import.meta.url.includes('dist')) {
  tlsFolder = '../' + tlsFolder
}

function readTlsFixture (name: string): Buffer {
  return readFileSync(new URL(tlsFolder + name, import.meta.url))
}

const tlsFixtures = {
  ca: readTlsFixture('ca.pem'),
  serverCert: readTlsFixture('server.pem'),
  serverKey: readTlsFixture('server-key.pem'),
  clientCert: readTlsFixture('client.pem'),
  clientKey: readTlsFixture('client-key.pem')
}

async function createTlsRegistry (
  t: TestContext,
  options: HttpsServerOptions = {}
): Promise<{ url: string; requests: IncomingMessage[]; serverNames: (string | undefined)[] }> {
  const requests: IncomingMessage[] = []
  const serverNames: (string | undefined)[] = []

  const server = createHttpsServer(
    {
      cert: tlsFixtures.serverCert,
      key: tlsFixtures.serverKey,
      SNICallback (serverName, callback) {
        serverNames.push(serverName)
        callback(null)
      },
      ...options
    },
    (req, res) => {
      requests.push(req)
      res.writeHead(200, { 'Content-Type': 'application/json' })
      res.end(JSON.stringify({ schemaType: 'AVRO', schema: JSON.stringify({ type: 'string' }) }))
    }
  )

  server.listen(0, '127.0.0.1')
  await once(server, 'listening')

  t.after(() => {
    return new Promise<void>(resolve => {
      server.closeAllConnections()
      server.close(() => resolve())
    })
  })

  return { url: `https://127.0.0.1:${(server.address() as AddressInfo).port}`, requests, serverNames }
}

test('fetches schemas over TLS using a custom CA', async t => {
  const { url, requests } = await createTlsRegistry(t)

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    tls: { ca: tlsFixtures.ca, servername: 'localhost' }
  })

  await fetchSchema(registry, 7)

  strictEqual(registry.get(7)?.type, 'avro')
  strictEqual(requests[0].url, '/schemas/ids/7')
})

test('supports ssl as an alias for tls', async t => {
  const { url } = await createTlsRegistry(t)

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    ssl: { ca: tlsFixtures.ca, servername: 'localhost' }
  })

  await fetchSchema(registry, 1)

  strictEqual(registry.get(1)?.type, 'avro')
})

test('rejects Schema Registry certificates which are not trusted', async t => {
  const { url } = await createTlsRegistry(t)

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    tls: { servername: 'localhost' },
    retries: 0
  })

  const error = (await fetchSchema(registry, 1).catch((error: Error) => error)) as NetworkError

  // fetch reports transport failures as a TypeError carrying the original error as its cause
  strictEqual(error instanceof NetworkError, true)
  strictEqual((error.cause as Error).message, 'fetch failed')
  strictEqual(((error.cause as Error).cause as NodeJS.ErrnoException).code, 'UNABLE_TO_VERIFY_LEAF_SIGNATURE')
})

test('supports disabling Schema Registry certificate validation', async t => {
  const { url } = await createTlsRegistry(t)

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    tls: { rejectUnauthorized: false }
  })

  await fetchSchema(registry, 1)

  strictEqual(registry.get(1)?.type, 'avro')
})

test('forwards the configured servername to the Schema Registry', async t => {
  const { url, serverNames } = await createTlsRegistry(t)

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    tls: { ca: tlsFixtures.ca, servername: 'localhost' }
  })

  await fetchSchema(registry, 1)

  deepStrictEqual(serverNames, ['localhost'])
})

test('supports mutual TLS against the Schema Registry', async t => {
  const { url } = await createTlsRegistry(t, {
    ca: tlsFixtures.ca,
    requestCert: true,
    rejectUnauthorized: true
  })

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    tls: {
      ca: tlsFixtures.ca,
      cert: tlsFixtures.clientCert,
      key: tlsFixtures.clientKey,
      servername: 'localhost'
    }
  })

  await fetchSchema(registry, 1)

  strictEqual(registry.get(1)?.type, 'avro')
})

test('fails mutual TLS when no client certificate is provided', async t => {
  const { url } = await createTlsRegistry(t, {
    ca: tlsFixtures.ca,
    requestCert: true,
    rejectUnauthorized: true
  })

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    tls: { ca: tlsFixtures.ca, servername: 'localhost' },
    retries: 0
  })

  const error = await fetchSchema(registry, 1).catch((error: Error) => error)

  ok(error instanceof NetworkError)
})

test('sends authentication headers over the TLS transport', async t => {
  const { url, requests } = await createTlsRegistry(t)

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    auth: { token: 'TOKEN' },
    tls: { ca: tlsFixtures.ca, servername: 'localhost' }
  })

  await fetchSchema(registry, 1)

  strictEqual(requests[0].headers.authorization, 'Bearer TOKEN')
})

test('refuses TLS options on a non HTTPS Schema Registry URL', () => {
  throws(
    () => {
      // eslint-disable-next-line no-new
      new ConfluentSchemaRegistry<string, Datum, string, string>({
        url: confluentSchemaRegistryUrl,
        tls: { rejectUnauthorized: false }
      })
    },
    (error: UserError) => {
      strictEqual(error instanceof UserError, true)
      strictEqual(error.message, 'TLS options can only be used with a HTTPS Schema Registry URL.')
      strictEqual(error.url, confluentSchemaRegistryUrl)
      return true
    }
  )
})

test('resolves the undici Agent bundled with Node.js', () => {
  const agent = createUndiciAgent({ connect: { rejectUnauthorized: false } })

  // Guards the versioned undici.globalDispatcher.<n> symbol lookup across the supported Node versions
  strictEqual(agent.constructor.name, 'Agent')
  strictEqual(typeof (agent as { dispatch?: unknown }).dispatch, 'function')
})

test('reuses a single dispatcher across schema fetches', async t => {
  const { url } = await createTlsRegistry(t)

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url,
    tls: { ca: tlsFixtures.ca, servername: 'localhost' }
  })

  await fetchSchema(registry, 1)
  await fetchSchema(registry, 2)

  strictEqual(registry.get(1)?.type, 'avro')
  strictEqual(registry.get(2)?.type, 'avro')
})

test('exposes the schema IDs used while consuming on the message metadata', async t => {
  const topic = await createTopic(t, true)

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl
  })

  const subject = createSubject()
  const schemaId = await registerSchema(
    confluentSchemaRegistryUrl,
    subject,
    'AVRO',
    JSON.stringify({
      type: 'record',
      name: subject,
      fields: [
        { name: 'id', type: 'int' },
        { name: 'name', type: 'string' }
      ]
    })
  )

  const producer = await createProducer(t, { registry })
  await producer.send({
    messages: [
      { topic, key: 'key-1', value: { id: 1, name: 'Alice' }, metadata: { schemas: { value: schemaId } } },
      { topic, key: 'key-2', value: { id: 2, name: 'Bob' }, metadata: { schemas: { value: schemaId } } }
    ]
  })

  const consumer = createConsumer(t, { registry })
  const stream = await consumer.consume({ topics: [topic], maxFetches: 1, mode: MessagesStreamModes.EARLIEST })
  const messages = []
  for await (const message of stream) {
    messages.push(message)
  }

  deepStrictEqual(messages[0].metadata.schemas, { value: schemaId })
  deepStrictEqual(messages[1].metadata.schemas, { value: schemaId })

  // The metadata added by the registry does not replace the one added by the consumer
  strictEqual((messages[0].metadata.consumer as { groupId: string }).groupId, consumer.groupId)

  // Each message gets its own metadata object
  ok(messages[0].metadata !== messages[1].metadata)
})

test('exposes the schema IDs when the registry deserializers are used without the hook', async t => {
  const topic = await createTopic(t, true)

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl
  })

  const subject = createSubject()
  const schemaId = await registerSchema(
    confluentSchemaRegistryUrl,
    subject,
    'AVRO',
    JSON.stringify({
      type: 'record',
      name: subject,
      fields: [
        { name: 'id', type: 'int' },
        { name: 'name', type: 'string' }
      ]
    })
  )

  const producer = await createProducer(t, { registry })
  await producer.send({
    messages: [{ topic, key: 'key-1', value: { id: 1, name: 'Alice' }, metadata: { schemas: { value: schemaId } } }]
  })

  // Preload the schema, as there is no hook to fetch it before deserializing
  await new Promise<void>((resolve, reject) => {
    registry.fetchSchema(schemaId, error => (error ? reject(error) : resolve()))
  })

  const consumer = createConsumer(t, { deserializers: registry.getDeserializers() })
  const stream = await consumer.consume({ topics: [topic], maxFetches: 1, mode: MessagesStreamModes.EARLIEST })
  const messages = []
  for await (const message of stream) {
    messages.push(message)
  }

  deepStrictEqual(structuredClone(messages[0].value), { id: 1, name: 'Alice' })
  deepStrictEqual(messages[0].metadata.schemas, { value: schemaId })
})

test('exposes the original key and value byte lengths on the message metadata', async t => {
  const topic = await createTopic(t, true)

  const registry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl
  })

  const subject = createSubject()
  const schemaId = await registerSchema(
    confluentSchemaRegistryUrl,
    subject,
    'AVRO',
    JSON.stringify({
      type: 'record',
      name: subject,
      fields: [
        { name: 'id', type: 'int' },
        { name: 'name', type: 'string' }
      ]
    })
  )

  const producer = await createProducer(t, { registry })
  await producer.send({
    messages: [
      { topic, key: 'key-1', value: { id: 1, name: 'Alice' }, metadata: { schemas: { value: schemaId } } },
      { topic, key: 'key-2', value: { id: 2, name: 'Bob' }, metadata: { schemas: { value: schemaId } } }
    ]
  })

  // Consume the raw payloads to know the exact on-wire sizes
  const rawConsumer = createConsumer(t, { deserializers: { key: noopDeserializer, value: noopDeserializer } })
  const rawStream = await rawConsumer.consume({ topics: [topic], maxFetches: 1, mode: MessagesStreamModes.EARLIEST })
  const rawMessages = []
  for await (const message of rawStream) {
    rawMessages.push(message)
  }

  const consumer = createConsumer(t, { registry })
  const stream = await consumer.consume({ topics: [topic], maxFetches: 1, mode: MessagesStreamModes.EARLIEST })
  const messages = []
  for await (const message of stream) {
    messages.push(message)
  }

  deepStrictEqual(structuredClone(messages[0].value), { id: 1, name: 'Alice' })
  deepStrictEqual(messages[0].metadata.lengths, {
    key: rawMessages[0].key.length,
    value: rawMessages[0].value.length
  })
  deepStrictEqual(messages[1].metadata.lengths, {
    key: rawMessages[1].key.length,
    value: rawMessages[1].value.length
  })

  // The decoded value is smaller than the payload it came from, which is the whole point
  ok((messages[0].metadata.lengths as { value: number }).value > 5)

  // The metadata added by the registry does not replace the one added by the consumer
  strictEqual((messages[0].metadata.consumer as { groupId: string }).groupId, consumer.groupId)

  // Each message gets its own metadata object
  ok(messages[0].metadata !== messages[1].metadata)
})

test('continues consuming with the raw payload when a message cannot be decoded', async t => {
  const topic = await createTopic(t, true)
  const consumerRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl
  })
  const subject = createSubject()
  const schemaId = await registerSchema(
    confluentSchemaRegistryUrl,
    subject,
    'JSON',
    JSON.stringify({
      type: 'object',
      properties: {
        id: { type: 'integer' },
        name: { type: 'string' }
      },
      required: ['id', 'name'],
      additionalProperties: false
    })
  )

  const schemaHeader = Buffer.alloc(5)
  schemaHeader.writeInt32BE(schemaId, 1)

  const producer = createProducer<string, string>(t, {
    serializers: {
      key: stringSerializer,
      value (value) {
        return Buffer.concat([schemaHeader, Buffer.from(value!)])
      }
    }
  })

  const invalidPayload = JSON.stringify({ id: 1, name: 'Alice', foo: 'bar' })

  await producer.send({
    messages: [
      { topic, key: 'schema-invalid', value: invalidPayload },
      { topic, key: 'valid', value: JSON.stringify({ id: 2, name: 'Bob' }) }
    ]
  })

  const failures: DeserializationErrorContext[] = []
  const consumer = createConsumer(t, { registry: consumerRegistry })
  const stream = await consumer.consume({
    topics: [topic],
    maxFetches: 1,
    mode: MessagesStreamModes.EARLIEST,
    onDeserializationError (context) {
      failures.push(context)
      return DeserializationErrorActions.CONTINUE
    }
  })

  const messages = await Array.fromAsync(stream)

  // Nothing is lost and the stream is not aborted
  strictEqual(messages.length, 2)
  strictEqual(failures.length, 1)

  // The undecodable message is delivered with its original bytes
  const degraded = messages[0]
  strictEqual(degraded.key, 'schema-invalid')
  deepStrictEqual(degraded.value, Buffer.concat([schemaHeader, Buffer.from(invalidPayload)]))

  const { error, payloadType } = degraded.metadata.deserializationError as {
    error: Error
    payloadType: string
  }
  strictEqual(payloadType, 'value')
  strictEqual(error instanceof SchemaValidationError, true)

  // The messages which could be decoded are unaffected
  deepStrictEqual(structuredClone(messages[1].value), { id: 2, name: 'Bob' })
  strictEqual(messages[1].metadata.deserializationError, undefined)
})

test('continues consuming with the raw payload when the Schema Registry is unreachable', async t => {
  const topic = await createTopic(t, true)

  const producerRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl
  })

  const subject = createSubject()
  const schemaId = await registerSchema(
    confluentSchemaRegistryUrl,
    subject,
    'AVRO',
    JSON.stringify({
      type: 'record',
      name: subject,
      fields: [
        { name: 'id', type: 'int' },
        { name: 'name', type: 'string' }
      ]
    })
  )

  const producer = await createProducer(t, { registry: producerRegistry })
  await producer.send({
    messages: [
      {
        topic,
        key: 'key-1',
        value: { id: 1, name: 'Alice' },
        headers: { header1: 'value1' },
        metadata: { schemas: { value: schemaId } }
      }
    ]
  })

  // A registry which cannot be reached, simulating an outage. Retries are disabled as the failure
  // is the point of the test and each attempt would only add its backoff to the runtime.
  const consumerRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: 'http://127.0.0.1:1',
    retries: 0
  })

  const failures: DeserializationErrorContext[] = []
  const consumer = createConsumer(t, { registry: consumerRegistry })
  const stream = await consumer.consume({
    topics: [topic],
    maxFetches: 1,
    mode: MessagesStreamModes.EARLIEST,
    onDeserializationError (context) {
      failures.push(context)
      return DeserializationErrorActions.CONTINUE
    }
  })

  const messages = await Array.fromAsync(stream)

  strictEqual(messages.length, 1)
  strictEqual(failures.length, 1)
  strictEqual(failures[0].payloadType, 'value')

  // The message carries the bytes as they were received, headers included
  const rawValue = messages[0].value as unknown as Buffer
  deepStrictEqual(rawValue.subarray(0, 5), Buffer.from([0, 0, 0, 0, schemaId]))
  deepStrictEqual(messages[0].key, Buffer.from('key-1'))
  deepStrictEqual(Array.from(messages[0].headers.entries()), [[Buffer.from('header1'), Buffer.from('"value1"')]])
  ok(messages[0].metadata.deserializationError)

  // The schema ID is still readable from the Confluent wire format header
  strictEqual(consumerRegistry.getSchemaId(rawValue, 'value'), schemaId)
})

test('still destroys the stream on Schema Registry failures without an error handler', async t => {
  const topic = await createTopic(t, true)

  const producerRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: confluentSchemaRegistryUrl
  })

  const subject = createSubject()
  const schemaId = await registerSchema(
    confluentSchemaRegistryUrl,
    subject,
    'AVRO',
    JSON.stringify({
      type: 'record',
      name: subject,
      fields: [
        { name: 'id', type: 'int' },
        { name: 'name', type: 'string' }
      ]
    })
  )

  const producer = await createProducer(t, { registry: producerRegistry })
  await producer.send({
    messages: [{ topic, key: 'key-1', value: { id: 1, name: 'Alice' }, metadata: { schemas: { value: schemaId } } }]
  })

  const consumerRegistry = new ConfluentSchemaRegistry<string, Datum, string, string>({
    url: 'http://127.0.0.1:1',
    retries: 0
  })

  const consumer = createConsumer(t, { registry: consumerRegistry })
  const stream = await consumer.consume({ topics: [topic], maxFetches: 1, mode: MessagesStreamModes.EARLIEST })

  const error = await Array.fromAsync(stream).catch((error: Error) => error)
  ok(error instanceof Error)
})

// Any schema ID works, as the fake registry always answers with an Avro string schema
const avroHello = Buffer.from([0, 0, 0, 0, 1, 10, ...Buffer.from('hello')])
const avroWorld = Buffer.from([0, 0, 0, 0, 1, 10, ...Buffer.from('world')])

test('getSchemaId validates the length of the value', () => {
  const registry = new ConfluentSchemaRegistry({ url: 'http://127.0.0.1:1' })

  strictEqual(registry.getSchemaId(null, 'value'), undefined)
  strictEqual(registry.getSchemaId(Buffer.alloc(0), 'value'), undefined)

  for (let length = 1; length < 5; length++) {
    throws(() => registry.getSchemaId(Buffer.alloc(length), 'value'), {
      code: 'PLT_KFK_USER',
      message: `A value of length ${length} is too short to contain a schema ID.`
    })
    strictEqual(registry.getSchemaId(Buffer.alloc(length), 'key'), undefined)
  }

  strictEqual(registry.getSchemaId(Buffer.from([0, 0, 0, 0, 1]), 'value'), 1)

  // The first byte is not checked
  strictEqual(registry.getSchemaId(Buffer.from([1, 0, 0, 0, 1]), 'value'), 1)
})

type StringMessage = Message<string, string, string, string>

// Every way to read a stream, each committing what it has read
const streamReaders: Record<string, (stream: any, onMessage: (message: StringMessage) => void) => Promise<void>> = {
  async 'for await' (stream, onMessage) {
    for await (const message of stream) {
      onMessage(message)
      await message.commit()
    }
  },
  async 'data events' (stream, onMessage) {
    const commits: Promise<void>[] = []
    stream.on('data', (message: StringMessage) => {
      onMessage(message)
      commits.push(message.commit() as Promise<void>)
    })
    await once(stream, 'end')
    await Promise.all(commits)
  },
  async 'process()' (stream, onMessage) {
    await stream.process(onMessage)
  },
  async batches (stream, onMessage) {
    for await (const batch of stream) {
      batch.messages.forEach(onMessage)
      await batch.commit()
    }
  }
}

for (const [name, read] of Object.entries(streamReaders)) {
  test(`skips only the values which are too short to contain a schema ID - ${name}`, async t => {
    const topic = await createTopic(t, true)
    const { url } = await createFakeRegistry(t)
    const producer = createProducer(t)
    const values = [avroHello, Buffer.from([0]), Buffer.alloc(0), undefined, Buffer.from([0, 0, 0, 1]), avroWorld]
    await producer.send({ messages: values.map(value => ({ topic, value })) })

    const groupId = `test-consumer-group-${randomUUID()}`
    const registry = new ConfluentSchemaRegistry<string, string, string, string>({ url })
    const failures: DeserializationErrorContext[] = []
    const received: [bigint, unknown][] = []

    const consumer = createConsumer(t, { registry, groupId })
    const stream = await consumer.consume({
      topics: [topic],
      maxFetches: 1,
      autocommit: false,
      mode: MessagesStreamModes.EARLIEST,
      ...(name === 'batches' && { batch: 10 }),
      onDeserializationError (context) {
        failures.push(context)
        return DeserializationErrorActions.SKIP
      }
    })

    await read(stream, message => {
      received.push([message.offset, message.value])
    })

    deepStrictEqual(received, [
      [0n, 'hello'],
      [2n, Buffer.alloc(0)],
      [3n, Buffer.alloc(0)],
      [5n, 'world']
    ])
    deepStrictEqual(
      failures.map(({ offset, payloadType, error }) => [offset, payloadType, (error as UserError).code]),
      [
        [1n, 'value', 'PLT_KFK_USER'],
        [4n, 'value', 'PLT_KFK_USER']
      ]
    )

    const committed = await consumer.listCommittedOffsets({ topics: [{ topic, partitions: [0] }] })
    deepStrictEqual(committed.get(topic), [6n])
  })
}

test('destroys the stream when a value is too short to contain a schema ID and there is no error handler', async t => {
  const topic = await createTopic(t, true)
  const { url } = await createFakeRegistry(t)
  const producer = createProducer(t)
  await producer.send({ messages: [{ topic, value: Buffer.from([0]) }] })

  const consumer = createConsumer(t, { registry: new ConfluentSchemaRegistry({ url }) })
  const stream = await consumer.consume({ topics: [topic], maxFetches: 1, mode: MessagesStreamModes.EARLIEST })

  await rejects(Array.fromAsync(stream), {
    code: 'PLT_KFK_USER',
    message: 'A value of length 1 is too short to contain a schema ID.'
  })
})

test('consumes the empty value written by the registry serializers for a message without a value', async t => {
  const topic = await createTopic(t, true)
  const { url } = await createFakeRegistry(t)
  const registry = new ConfluentSchemaRegistry<string, string, string, string>({ url })
  const producer = createProducer(t, { registry })
  await producer.send({ messages: [{ topic, key: 'key' }] })

  const consumer = createConsumer(t, { registry })
  const stream = await consumer.consume({ topics: [topic], maxFetches: 1, mode: MessagesStreamModes.EARLIEST })
  const messages = await Array.fromAsync(stream)

  strictEqual(messages.length, 1)
  strictEqual(messages[0].key, 'key')
  deepStrictEqual(messages[0].value, Buffer.alloc(0))
})
