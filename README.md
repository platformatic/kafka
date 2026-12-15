# @platformatic/kafka

A modern, high-performance, pure TypeScript/JavaScript type safe client for Apache Kafka.

## Features

- **High Performance**: Optimised for speed.
- **Pure Modern JavaScript**: Built with the latest ECMAScript features, no native addon needed.
- **Type Safety**: Full TypeScript support with strong typing.
- **Flexible API**: You can use promises or callbacks on all APIs.
- **Streaming or Event-based Consumers**: Thanks to Node.js streams, you can choose your preferred consuming method.
- **Flexible Serialisation**: Pluggable serialisers and deserialisers.
- **Transactions**: Idempotent and transactional producers ([KIP-98](https://cwiki.apache.org/confluence/display/KAFKA/KIP-98%2B-%2BExactly%2BOnce%2BDelivery%2Band%2BTransactional%2BMessaging)).
- **Both Consumer Group Protocols**: The classic protocol and the one introduced in [KIP-848](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol).
- **Share Groups**: Records acknowledged one by one, with several members reading the same partitions ([KIP-932](https://cwiki.apache.org/confluence/display/KAFKA/KIP-932%3A+Queues+for+Kafka)).
- **Schema Registry Support (Experimental)**: Built-in Confluent Schema Registry integration with AVRO, Protobuf, and JSON Schema support. **This area does not follow semver and may change in minor/patch releases.**
- **Connection Management**: Automatic connection pooling and recovery.
- **Low Dependencies**: Minimal external dependencies.

## Supported Kafka Version

Supported Apache Kafka versions are from **1.1.0** to **4.2.0** and equivalent, edges included.

The whole test suite runs in CI against the Confluent Platform releases from **7.5.0** to **8.2.0**, which match Apache Kafka 3.5.0 to 4.2.0 (rule of thumb: Confluent Platform version = Apache Kafka version + 4.0.0).
The API compatibility tests also run against Apache Kafka 1.1.0.

## Supported KIPs

See the maintained list in [`docs/kips.md`](./docs/kips.md).

## Installation

```bash
npm install @platformatic/kafka
```

## Getting Started

### Producer

```typescript
import { Producer, stringSerializers } from '@platformatic/kafka'

// Create a producer with string serialisers
const producer = new Producer({
  clientId: 'my-producer',
  bootstrapBrokers: ['localhost:9092'],
  serializers: stringSerializers
})

// Send messages
await producer.send({
  messages: [
    {
      topic: 'events',
      key: 'user-123',
      value: JSON.stringify({ name: 'John', action: 'login' }),
      headers: { source: 'web-app' }
    }
  ]
})

// Close the producer when done
// If you created producer streams with producer.asStream(), either close them first or use producer.close(true)
await producer.close()
```

### Consumer

```typescript
import { Consumer, stringDeserializers } from '@platformatic/kafka'
import { forEach } from 'hwp'

// Create a consumer with string deserialisers
const consumer = new Consumer({
  groupId: 'my-consumer-group',
  clientId: 'my-consumer',
  bootstrapBrokers: ['localhost:9092'],
  deserializers: stringDeserializers
})

// Create a consumer stream
const stream = await consumer.consume({
  autocommit: true,
  topics: ['my-topic'],
  sessionTimeout: 10000,
  heartbeatInterval: 500
})

// Option 1: Event-based consumption
stream.on('data', message => {
  console.log(`Received: ${message.key} -> ${message.value}`)
})

// Option 2: Async iterator consumption
for await (const message of stream) {
  console.log(`Received: ${message.key} -> ${message.value}`)
  // Process message...
}

// Option 3: Concurrent processing
await forEach(
  stream,
  async message => {
    console.log(`Received: ${message.key} -> ${message.value}`)
    // Process message...
  },
  16
) // 16 is the concurrency level

// Close the stream, then the consumer, when done
// Closing the consumer while a stream is still open fails, unless you use consumer.close(true)
await stream.close()
await consumer.close()
```

### Consuming messages in batches

The [`examples/batching`](./examples/batching) example uses the [`hwp`](https://www.npmjs.com/package/hwp)
`batchIterator` operator to process messages in batches and commit offsets after each batch. The batch is emitted
when it reaches the configured size or when its timeout expires, so the final batch can contain fewer messages.

### Admin

```typescript
import { Admin } from '@platformatic/kafka'

// Create an admin client
const admin = new Admin({
  clientId: 'my-admin',
  bootstrapBrokers: ['localhost:9092']
})

// Create topics
await admin.createTopics({
  topics: ['my-topic'],
  partitions: 3,
  replicas: 1
})

// Create topics with custom assignments
await admin.createTopics({
  topics: ['my-custom-topic'],
  partitions: -1, // Use assignments instead
  replicas: -1, // Use assignments instead
  assignments: [
    { partition: 0, brokers: [1] },
    { partition: 1, brokers: [2] },
    { partition: 2, brokers: [3] }
  ]
})

// Get metadata
const metadata = await admin.metadata({ topics: ['my-topic'] })
console.log(metadata)

// Delete topics
await admin.deleteTopics({ topics: ['my-topic'] })

// Close the admin client when done
await admin.close()
```

### Schema Registry

> ⚠️ **Experimental API**
> The Confluent Schema Registry integration and the related `registry`, `beforeSerialization`, and `beforeDeserialization` hooks are experimental.
> They **do not follow semver** and may change in minor/patch releases.

The library includes built-in support for Confluent Schema Registry with AVRO, Protocol Buffers, and JSON Schema:

```typescript
import { ConfluentSchemaRegistry, Consumer, Producer } from '@platformatic/kafka'

// Create a schema registry instance
const registry = new ConfluentSchemaRegistry({
  url: 'http://localhost:8081',
  auth: {
    username: 'user',
    password: 'password'
  }
})

// Producer with schema registry
const producer = new Producer({
  clientId: 'schema-producer',
  bootstrapBrokers: ['localhost:9092'],
  registry // Automatic serialization with schemas
})

// Send messages with schema IDs
await producer.send({
  messages: [
    {
      topic: 'users',
      value: { id: 1, name: 'Alice' },
      metadata: {
        schemas: {
          value: 100 // Schema ID in the registry
        }
      }
    }
  ]
})

// Consumer with schema registry
const consumer = new Consumer({
  groupId: 'schema-consumers',
  clientId: 'schema-consumer',
  bootstrapBrokers: ['localhost:9092'],
  registry // Automatic deserialization with schemas
})

const stream = await consumer.consume({
  topics: ['users']
})

// Messages are automatically deserialized
for await (const message of stream) {
  console.log('User:', message.value) // Typed object
}
```

For more details, see the [Confluent Schema Registry documentation](./docs/confluent-schema-registry.md).

## TLS and SASL

See the relevant sections in the [Base Client](./docs/base.md) page.

For Kafka TLS endpoints that require SNI, enable TLS and SNI with `tls: {}` and `tlsServerName: true`.
See [Troubleshooting](./docs/troubleshooting.md#connection-errors-during-tls-or-authentication-setup) for connection errors, including failures in `joinGroup` or `listApis`.

## Serialisation/Deserialisation

`@platformatic/kafka` supports customisation of serialisation out of the box.

You can provide a different serialiser or deserialiser for each part of a message:

- Key
- Value
- Header Key
- Header Value

By default, it will use no-operation serialisers and deserialisers, which means that all the parts above must be `Buffer`s.

To provide a different serialiser, simply pass in the `serializers` option of the producer or the `deserializers` option of the consumer.
Both options accept an object with any of the `key`, `value`, `headerKey` and `headerValue` properties.

```typescript
import {
  Consumer,
  jsonDeserializer,
  jsonSerializer,
  ProduceAcks,
  Producer,
  stringDeserializer,
  stringSerializer
} from '@platformatic/kafka'

type Strings = string[]

const producer = new Producer({
  clientId: 'my-producer',
  bootstrapBrokers: ['localhost:9092'],
  serializers: {
    key: stringSerializer,
    value: jsonSerializer<Strings>
  }
})

const consumer = new Consumer({
  groupId: 'my-consumer-group',
  clientId: 'my-consumer',
  bootstrapBrokers: ['localhost:9092'],
  deserializers: {
    key: stringDeserializer,
    value: jsonDeserializer<Strings>
  },
  maxWaitTime: 1000,
  autocommit: 100
})

// Produce some messages
let i = 0
const timer = setTimeout(() => {
  producer.send({
    messages: [{ topic: 'temp', key: `key-${i++}`, value: ['first', 'second'] }],
    acks: ProduceAcks.LEADER
  })

  if (i < 3) {
    timer.refresh()
  }
}, 1000)

const stream = await consumer.consume({ topics: ['temp'] })

// Notice in your editor that the message below is properly typed as Message<string, Strings, ...>
for await (const message of stream) {
  console.log(message)

  if (message.key === 'key-2') {
    break
  }
}

await stream.close()
await consumer.close()
await producer.close()
```

### Avro

An example on how to use [Avro](https://avro.apache.org/) for (de)serialisation with the Schema Registry can be found in the [`examples/avro-schema-registry`](./examples/avro-schema-registry) folder.

### Error Handling

`@platformatic/kafka` defines its hierarchy of errors.
Errors inherit from `GenericError`, or from `MultipleErrors` when they group several errors, and have a `code` property starting with `PLT_KFK_`.
When an operation fails after its retries, the error of each attempt is in the `errors` property of a `MultipleErrors`.
By default, `error.findBy(property, value)` and `findErrorBy(error, property, value)` search all attempts in order.
Pass `{ latestAttempt: true }` as the last argument to search only the last attempt, including all partition errors in its `ResponseError`.
The full list of codes is exported as `errorCodes`.

```typescript
try {
  await producer.send({
    messages: [{ topic: 'my-topic', value: 'test' }]
  })
} catch (error) {
  if (error.code === 'PLT_KFK_MULTIPLE') {
    // Several errors, for instance one for each failed attempt
    for (const cause of error.errors) {
      console.error(cause.code, cause.message)
    }
  } else if (error.code === 'PLT_KFK_USER') {
    // Invalid options or arguments
  } else {
    // Handle other errors
  }
}
```

## Performance

`@platformatic/kafka` is built with performance in mind, optimising for high throughput and low latency.

Internally, it uses callbacks rather than promises on its hot paths to minimise event loop overheads.

It also uses a higher watermark for consumer streams. This improves the throughput but also impacts the memory usage.
By default, it uses a value of `1024` (while Node.js default value is `16`). This means that potentially each stream can put more than a thousand objects in memory.
If each object is 1MB, this means 1GB of RAM per stream. Tune this accordingly.

This value can be changed using the `highWaterMark` option of the `Consumer`.

## API Reference

All the APIs support an optional Node.js style `callback` argument as the last argument.

If the callback is provided, then it will be invoked; otherwise, the method will behave as an `async function` and will resolve or reject when finished.

In all the documentation below, when discussing a function accepting an optional `callback` parameter, the "return value" is considered to be either the resolved value or the result passed to the callback.

Many of the methods accept the same options as the client's constructors. The constructor's options should be considered as defaults for the respective options in the various methods.

- [Producer API](./docs/producer.md)
- [Consumer API](./docs/consumer.md)
- [Share Consumer API](./docs/share-consumer.md)
- [Admin API](./docs/admin.md)
- [Base Client](./docs/base.md)
- [Metrics](./docs/metrics.md)
- [Diagnostic and Instrumentation](./docs/diagnostic.md)
- [Troubleshooting](./docs/troubleshooting.md)
- [Other APIs and Types](./docs/other.md)
- [Kafka API Codec Changelogs](https://github.com/platformatic/kafka/blob/main/docs/internals/api-changelog/README.md)
- [Migrating from KafkaJS](./migration/README.md)

## Requirements

Node.js LTS versions:

- `22.22.0` or above
- `24.6.0` or above
- `26.0.0` or above

## Testing

Start the Kafka cluster locally, then run the tests:

```bash
docker compose up -d
pnpm test
```

See [CONTRIBUTING.md](./CONTRIBUTING.md) for how to choose the Kafka version and run the other test suites.

## License

Apache-2.0 - See [LICENSE](LICENSE) for more information.
