import { allowedSASLMechanisms } from '../../apis/enumerations.ts'
import { version } from '../../version.ts'
import type { BaseOptions } from './types.ts'

// Note: clientSoftwareName can only contain alphanumeric characters, hyphens and dots
export const clientSoftwareName = 'platformatic-kafka'
export const clientSoftwareVersion = version

export const idProperty = { type: 'string', pattern: '^\\S+$' }

export const topicWithPartitionAndOffsetProperties = {
  topic: idProperty,
  partition: { type: 'number', minimum: 0 },
  offset: { bigint: true }
}

export const baseOptionsSchema = {
  type: 'object',
  properties: {
    clientId: idProperty,
    clientRack: { type: 'string' },
    bootstrapBrokers: {
      oneOf: [
        { type: 'array', items: { type: 'string' } },
        {
          type: 'array',
          items: {
            type: 'object',
            properties: { host: { type: 'string' }, port: { type: 'number', minimum: 0, maximum: 65535 } }
          }
        }
      ]
    },
    timeout: { type: 'number', minimum: 0 },
    connectTimeout: { type: 'number', minimum: 0 },
    retries: { oneOf: [{ type: 'number', minimum: 0 }, { type: 'boolean' }] },
    retryDelay: { oneOf: [{ type: 'number', minimum: 0 }, { function: true }] },
    apiVersions: {
      type: 'object',
      patternProperties: {
        '^(0|[1-9][0-9]*)$': { oneOf: [{ type: 'integer', minimum: 0, maximum: 32767 }, { function: true }] }
      },
      additionalProperties: false
    },
    maxRetryErrors: { type: 'integer', minimum: 1 },
    maxInflights: { type: 'number', minimum: 0 },
    keepAlive: {
      type: 'object',
      properties: {
        initialDelay: { type: 'number', anyOf: [{ const: 0 }, { minimum: 1000 }] },
        interval: { type: 'number', anyOf: [{ const: 0 }, { minimum: 1000 }] },
        count: { type: 'integer', minimum: 1 }
      },
      additionalProperties: false
    },
    connectionsMaxIdle: { type: 'number', minimum: 0 },
    handleBackPressure: { type: 'boolean', default: false },
    tls: { type: 'object', additionalProperties: true }, // No validation as they come from Node.js
    ssl: { type: 'object', additionalProperties: true }, // Alias for tls, no validation as they come from Node.js
    tlsServerName: { oneOf: [{ type: 'boolean' }, { type: 'string' }] },
    socketFactory: { function: true },
    sasl: {
      type: 'object',
      properties: {
        mechanism: { type: 'string', enum: allowedSASLMechanisms },
        reauthFraction: { type: 'number', exclusiveMinimum: 0, maximum: 1, default: 0.8 },
        reauthLeadTime: { type: 'number', minimum: 0 },
        lazyReauthentication: { type: 'boolean' },
        username: { oneOf: [{ type: 'string' }, { function: true }] },
        password: { oneOf: [{ type: 'string' }, { function: true }] },
        token: { oneOf: [{ type: 'string' }, { function: true }] },
        oauthBearerExtensions: {
          oneOf: [{ type: 'object', patternProperties: { '.+': { type: 'string' } } }, { function: true }]
        },
        authBytesValidator: { function: true },
        authenticate: { function: true }
      },
      required: ['mechanism'],
      additionalProperties: false
    },
    context: true,
    metadataMaxAge: { type: 'number', minimum: 0 },
    knownBrokersMaxAge: { type: 'number', minimum: 0 },
    maxAbsentKnownBrokers: { type: 'number', minimum: 0 },
    autocreateTopics: { type: 'boolean' },
    strict: { type: 'boolean' },
    metrics: { type: 'object', additionalProperties: true },
    maxResponseBytes: { type: 'number', minimum: 1 }
  },
  required: ['clientId', 'bootstrapBrokers'],
  additionalProperties: true
}

export const metadataOptionsSchema = {
  type: 'object',
  properties: {
    topics: { type: 'array', items: idProperty },
    autocreateTopics: { type: 'boolean' },
    forceUpdate: { type: 'boolean' },
    metadataMaxAge: { type: 'number', minimum: 0 },
    retries: { type: 'number', minimum: 0 },
    maxRetryErrors: { type: 'integer', minimum: 1 }
  },
  additionalProperties: false
}

export const listTopicOptionsSchema = {
  type: 'object',
  properties: {
    includeInternals: { type: 'boolean', default: false },
    patterns: { type: 'array', items: { oneOf: [idProperty, { regexp: true }] } }
  },
  additionalProperties: false
}

export const defaultPort = 9092
export const defaultBaseOptions: Partial<BaseOptions> = {
  connectTimeout: 5000,
  maxInflights: 5,
  timeout: 5000,
  retries: 3,
  retryDelay: 1000,
  maxRetryErrors: 10,
  metadataMaxAge: 5000, // 5 seconds
  knownBrokersMaxAge: 3_600_000, // 1 hour
  maxAbsentKnownBrokers: 10,
  autocreateTopics: false,
  strict: false
}
