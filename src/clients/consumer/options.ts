import { allowedFetchIsolationLevels, allowedGroupProtocols, FetchIsolationLevels } from '../../apis/enumerations.ts'
import { idProperty, topicWithPartitionAndOffsetProperties } from '../base/options.ts'
import { serdeProperties } from '../serde.ts'
import { allowedMessagesStreamFallbackModes, allowedMessagesStreamModes, type ConsumerOptions } from './types.ts'

export const groupOptionsProperties = {
  groupInstanceId: { type: 'string', pattern: '^\\S+$' },
  sessionTimeout: { type: 'number', minimum: 0 },
  rebalanceTimeout: { type: 'number', minimum: 0 },
  heartbeatInterval: { type: 'number', minimum: 0 },
  heartbeatStallTimeout: { type: 'number', minimum: 0 },
  groupProtocol: { type: 'string', enum: allowedGroupProtocols },
  groupRemoteAssignor: { type: 'string' },
  protocols: {
    type: 'array',
    items: {
      type: 'object',
      properties: {
        name: idProperty,
        version: { type: 'number', minimum: 0 },
        topics: {
          type: 'array',
          items: { type: 'string' }
        },
        metadata: { oneOf: [{ type: 'string' }, { buffer: true }] }
      }
    }
  },
  protocolsMetadata: { function: true },
  partitionAssigner: { function: true },
  partitionAssignerTopicsSelector: { function: true }
}

export const groupOptionsAdditionalValidations = {
  rebalanceTimeout: {
    properties: {
      rebalanceTimeout: {
        type: 'number',
        minimum: 0,
        gteProperty: 'sessionTimeout'
      }
    }
  },
  heartbeatInterval: {
    properties: {
      heartbeatInterval: {
        type: 'number',
        minimum: 0,
        allOf: [
          {
            lteProperty: 'sessionTimeout'
          },
          {
            lteProperty: 'rebalanceTimeout'
          }
        ]
      }
    }
  }
}

export const consumeOptionsProperties = {
  autocommit: { oneOf: [{ type: 'boolean' }, { type: 'number', minimum: 100 }] },
  minBytes: { type: 'number', minimum: 0 },
  maxBytes: { type: 'number', minimum: 0 },
  maxBytesPerPartition: { type: 'number', minimum: 0 },
  maxWaitTime: { type: 'number', minimum: 0 },
  fetchErrorBackoff: { type: 'number', minimum: 0, maximum: 2_147_483_647 },
  recoverFetchErrors: { type: 'boolean' },
  isolationLevel: { type: 'number', enum: allowedFetchIsolationLevels },
  deserializers: serdeProperties,
  highWaterMark: { type: 'number', minimum: 1 },
  beforeDeserialization: { function: true },
  registry: { type: 'object' }
}

export const groupOptionsSchema = {
  type: 'object',
  properties: groupOptionsProperties,
  additionalProperties: true // This is needed as we might forward options from consume
}

export const consumeOptionsSchema = {
  type: 'object',
  properties: {
    topics: { type: 'array', items: idProperty },
    context: true,
    mode: { type: 'string', enum: allowedMessagesStreamModes },
    fallbackMode: { type: 'string', enum: allowedMessagesStreamFallbackModes },
    fallbackDuration: { type: 'integer', minimum: 0 },
    maxFetches: { type: 'number', minimum: 0, default: 0 },
    offsets: {
      type: 'array',
      items: {
        type: 'object',
        properties: topicWithPartitionAndOffsetProperties,
        required: ['topic', 'partition', 'offset'],
        additionalProperties: false
      }
    },
    onCorruptedMessage: { function: true },
    onDeserializationError: { function: true },
    ...groupOptionsProperties,
    ...consumeOptionsProperties,
    batch: { oneOf: [{ type: 'boolean' }, { type: 'integer', minimum: 1 }] },
    commitLinger: { type: 'number', minimum: 0, maximum: 2147483647 },
    keepPositionsOnRebalance: { type: 'boolean' },
    waitForPendingCommitsOnRebalance: { type: 'boolean' }
  },
  required: ['topics'],
  additionalProperties: false
}

export const consumerOptionsSchema = {
  type: 'object',
  properties: {
    groupId: idProperty,
    context: true,
    streamContext: true,
    leaveGroupTimeout: { type: 'number', minimum: 0 },
    groupLostRejoinDelay: { type: 'number', minimum: 0, maximum: 2_147_483_647 },
    checkCrcs: { type: 'boolean' },
    asyncDecompression: { oneOf: [{ type: 'boolean' }, { type: 'integer', minimum: 0 }] },
    ...groupOptionsProperties,
    ...consumeOptionsProperties,
    commitLinger: { type: 'number', minimum: 0, maximum: 2147483647 },
    keepPositionsOnRebalance: { type: 'boolean' },
    waitForPendingCommitsOnRebalance: { type: 'boolean' }
  },
  required: ['groupId'],
  additionalProperties: true
}

export const fetchOptionsSchema = {
  type: 'object',
  properties: {
    node: { type: 'number', minimum: 0 },
    topics: {
      type: 'array',
      items: {
        type: 'object',
        properties: {
          topicId: { type: 'string' },
          partitions: {
            type: 'array',
            items: {
              type: 'object',
              properties: {
                partition: { type: 'integer' },
                currentLeaderEpoch: { type: 'integer' },
                fetchOffset: { bigint: true },
                lastFetchedEpoch: { type: 'integer' },
                partitionMaxBytes: { type: 'integer' }
              },
              required: ['partition', 'currentLeaderEpoch', 'fetchOffset', 'lastFetchedEpoch', 'partitionMaxBytes']
            }
          }
        },
        required: ['topicId', 'partitions']
      }
    },
    connectionPool: { type: 'object' },
    rawRecords: { type: 'boolean' },
    ...groupOptionsProperties,
    ...consumeOptionsProperties
  },
  required: ['node', 'topics'],
  additionalProperties: false
}

export const commitOptionsSchema = {
  type: 'object',
  properties: {
    offsets: {
      type: 'array',
      items: {
        type: 'object',
        properties: {
          ...topicWithPartitionAndOffsetProperties,
          leaderEpoch: { type: 'integer' }
        },
        required: ['topic', 'partition', 'offset', 'leaderEpoch'],
        additionalProperties: false
      }
    }
  },
  required: ['offsets'],
  additionalProperties: false
}

export const listCommitsOptionsSchema = {
  type: 'object',
  properties: {
    topics: {
      type: 'array',
      items: {
        type: 'object',
        properties: {
          topic: idProperty,
          partitions: {
            type: 'array',
            items: {
              type: 'number',
              minimum: 0
            }
          }
        },
        required: ['topic', 'partitions'],
        additionalProperties: false
      }
    }
  },
  required: ['topics'],
  additionalProperties: false
}

export const listOffsetsOptionsSchema = {
  type: 'object',
  properties: {
    topics: { type: 'array', items: idProperty },
    partitions: {
      type: 'object',
      additionalProperties: {
        type: 'array',
        items: { type: 'number', minimum: 0 }
      }
    },
    isolationLevel: { type: 'number', enum: allowedFetchIsolationLevels },
    timestamp: { bigint: true }
  },
  required: ['topics'],
  additionalProperties: false
}

export const getLagOptionsSchema = {
  type: 'object',
  properties: {
    topics: { type: 'array', items: idProperty },
    partitions: {
      type: 'object',
      additionalProperties: {
        type: 'array',
        items: { type: 'number', minimum: 0 }
      }
    }
  },
  required: ['topics'],
  additionalProperties: false
}

export const groupOptionsValidationSchema = {
  ...groupOptionsSchema,
  dependentSchemas: groupOptionsAdditionalValidations
}

export const groupIdAndOptionsSchema = {
  type: 'object',
  properties: {
    groupId: idProperty,
    ...groupOptionsProperties
  },
  required: ['groupId'],
  additionalProperties: true,
  dependentSchemas: groupOptionsAdditionalValidations
}

/*
  Default per-partition fetch limit, which matches the max.partition.fetch.bytes default of the Java client.
  A larger value lets a single fetch response hold a very large amount of records, which are all decoded and
  pushed to the stream in one synchronous pass: this blocks the event loop and raises the peak memory usage.
*/
export const defaultMaxBytesPerPartition = 1_048_576 // 1 MB
export const defaultBatchSize = 100

export const defaultConsumerOptions = {
  autocommit: true,
  sessionTimeout: 60_000, // One minute
  rebalanceTimeout: 102_000, // Two minutes,
  heartbeatInterval: 3000,
  protocols: [{ name: 'roundrobin', version: 1 }],
  minBytes: 1,
  maxBytes: 1_048_576 * 50, // 50 MB
  maxWaitTime: 5_000,
  fetchErrorBackoff: 500,
  isolationLevel: FetchIsolationLevels.READ_COMMITTED,
  highWaterMark: 1024
} satisfies Partial<ConsumerOptions<Buffer, Buffer, Buffer, Buffer>>
