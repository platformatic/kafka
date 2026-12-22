# Producer

Client for producing messages to Kafka topics with support for idempotent production and transactions.

The producer inherits from the [`Base`](./base.md) client.

The complete TypeScript type of the `Producer` is determined by the `serializers` option.

The producer supports idempotent production and transactional message production. For detailed information about transactions, see the [Transactions](./transactions.md) guide.

## Constructor

Creates a new producer with type `Producer<Key, Value, HeaderKey, HeaderValue>`.

Options:

| Property                | Type                                                                                                                                | Description                                                                                                                                                                                                                                                                                                                                        |
| ----------------------- | ----------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `producerId`            | `bigint`                                                                                                                            | Producer ID.                                                                                                                                                                                                                                                                                                                                       |
| `producerEpoch`         | `number`                                                                                                                            | Producer epoch.                                                                                                                                                                                                                                                                                                                                    |
| `idempotent`            | `boolean`                                                                                                                           | Idempotency of the producer. Required for transactions.                                                                                                                                                                                                                                                                                            |
| `transactionalId`       | `string`                                                                                                                            | Transactional ID for the producer. If not specified, a random UUID is generated. Required when using transactions to ensure the same ID is used across restarts.                                                                                                                                                                                   |
| `acks`                  | `number`                                                                                                                            | Acknowledgement to wait before returning.<br/><br/>Valid values are defined in the `ProduceAcks` enumeration.                                                                                                                                                                                                                                      |
| `compression`           | `string`                                                                                                                            | Compression algorithm to use before sending messages to the broker.<br/><br/>Valid values are: `snappy`, `lz4`, `gzip`, `zstd`                                                                                                                                                                                                                     |
| `partitioner`           | `(message: MessageToProduce<Key, Value, HeaderKey, HeaderValue>, key: Buffer \| undefined, context?: PartitionerContext) => number` | Partitioner to use to assign a partition to messages that lack it.<br/><br/>It is a function that receives a message and an optional serialized key and should return the partition number.                                                                                                                                                        |
| `autocreateTopics`      | `boolean`                                                                                                                           | Whether to ask brokers to auto-create missing topics during produce requests.                                                                                                                                                                                                                                                                      |
| `repeatOnStaleMetadata` | `boolean`                                                                                                                           | Whether to retry a produce operation when the system detects outdated topic or broker information.<br/><br/>Default is `true`.                                                                                                                                                                                                                     |
| `sendTimeout`           | `number`                                                                                                                            | Time in milliseconds after which a `send()` fails with a `TimeoutError`, whatever it is waiting for: serialization, `linger`, an earlier request or a retry. It can be set per `send()`, up to `2147483647`. Default is unset: no timeout.<br/><br/>It is best-effort: a request already in flight is not cancelled, so the messages might still be produced, and sending them again might produce them twice. Once a call has timed out, its messages are neither retried nor written, unless they are produced together with the ones of calls which have not. Unlike `delivery.timeout.ms` in the Java client, it is not checked against `linger` and `requestTimeout`.<br/><br/>It does not apply within a transaction, which can only be committed or aborted once its requests have completed: setting it on `beginTransaction()` or on a `send()` of a transaction fails with a `UserError`. |
| `linger`                | `number`                                                                                                                            | Time in milliseconds to wait for other `send()` calls so that their messages are produced in the same request. Default is `0`, which disables it. See [Batching messages across calls](#batching-messages-across-calls).                                                                                                                           |
| `batchMaxBytes`         | `number`                                                                                                                            | With `linger` or `autoBatching`, how many bytes of keys, values and headers can be waiting before they are sent without waiting further. Default is `16384`.                                                                                                                                                                                                  |
| `maxBufferedMessages`   | `number` | How many messages accepted by `send()` can be waiting to be produced. A `send()` whose messages would go over it fails at once with a `BufferFullError`, so that a producer which is faster than the brokers does not grow its memory without limit. The messages are counted until their `send()` completes, which for a timed out `send()` is when its request is done. A `send()` with more messages than this always fails. Default is unset: no limit. |
| `maxBufferedBytes`      | `number` | The same as `maxBufferedMessages`, for the bytes of the keys, values and headers of the messages. Default is unset: no limit. |
| `orderedSends`          | `boolean`                                                                                                                           | Send requests to the same partition one at a time, including retries. Always enabled for idempotent sends; otherwise defaults to `false`. See [Keeping the order of concurrent calls](#keeping-the-order-of-concurrent-calls). |
| `autoBatching` | `boolean` | Whether the `send()` calls made in the same tick are produced in the same request, without waiting for any time. While a request is in flight, the same applies to the calls made in the same iteration of the event loop. Default is `true`. See [Batching the calls made in the same tick](#batching-the-calls-made-in-the-same-tick). |
| `serializers`           | `Serializers<Key, Value, HeaderKey, HeaderValue>`                                                                                   | Object that specifies which serialisers to use.<br/><br/>The object should only contain one or more of the `key`, `value`, `headerKey` and `headerValue` properties.<br/><br/>**Note:** Should not be provided when using a `registry`.                                                                                                            |
| `beforeSerialization`   | `BeforeSerializationHook<Key, Value, HeaderKey, HeaderValue>`                                                                       | Hook function called before serialization of each message component (key, value, headers).<br/><br/>**Experimental:** Does not follow semver and may change in minor/patch releases.<br/><br/>**Note:** Should not be provided when using a `registry`.                                                                                            |
| `registry`              | `AbstractSchemaRegistry<Key, Value, HeaderKey, HeaderValue>`                                                                        | Schema registry instance for automatic serialization with schema management. See the [Confluent Schema Registry](./confluent-schema-registry.md) guide for details.<br/><br/>**Experimental:** Does not follow semver and may change in minor/patch releases.<br/><br/>**Note:** When provided, do not use `serializers` or `beforeSerialization`. |

It also supports all the constructor options of `Base`.

When `idempotent` is enabled, `retries` defaults to `Number.MAX_SAFE_INTEGER` when not set, and it is raised to `Number.MAX_SAFE_INTEGER` for values less than or equal to `1` to avoid unsafe idempotent retry behavior.

The default partitioning behavior for keyed messages uses the library's own murmur2 normalization. If you need compatibility with Java/kafkajs partitioning, use `compatibilityPartitioner`:

```typescript
import { Producer, stringSerializers, compatibilityPartitioner } from '@platformatic/kafka'

const producer = new Producer({
  clientId: 'my-producer',
  bootstrapBrokers: ['localhost:9092'],
  serializers: stringSerializers,
  partitioner: compatibilityPartitioner
})
```

The `compatibilityPartitioner` implementation uses a Java-style `toPositive` step before partition normalization.

Custom partitioners receive a `PartitionerContext` with the producer's `currentMetadata` when metadata has already been loaded.

Notes: `zstd` is not available in node `v20`

## Basic Methods

### `send<Key, Value, HeaderKey, HeaderValue>(options[, callback])`

Sends one or more messages to Kafka.

When `acks` is not `ProduceAcks.NO_RESPONSE`, then the return value is an object with the property `offsets` containing a list of written topic-partition-offset triplets.

When `acks` is `ProduceAcks.NO_RESPONSE`, then the return value is an object with the property `unwritableNodes` containing a list of nodes which are currently busy and should wait for a `client:broker:drain` event before continuing.

If a send operation fails after producing some messages, the thrown error includes a `produced` property with the same shape as `ProduceResult`. Use `error.produced.offsets` to inspect successfully acknowledged messages, or `error.produced.unwritableNodes` when `acks` is `ProduceAcks.NO_RESPONSE`.

Options:

| Property   | Type                                                     | Description           |
| ---------- | -------------------------------------------------------- | --------------------- |
| `messages` | `MessageToProduce<Key, Value, HeaderKey, HeaderValue>[]` | The messages to send. |

It also accepts all options of the constructor except `serializers`.

#### Keeping the order of concurrent calls

Idempotent sends always use one in-flight request per partition. If an acknowledgement is lost, the batch retries with its original sequence before later batches can advance the broker's deduplication window. A sequence refusal at the head of the queue, or an unknown producer ID, triggers recovery: the client requests an epoch bump with its existing ID and epoch on `InitProducerId` v3 or newer, and requests a fresh ID on older versions. It uses the ID and epoch returned by the broker.

For non-idempotent sends, concurrent requests can be in flight for the same partition by default. If one retries after a disconnect or leader change, a later request can be appended first.

When the producer is created with `orderedSends: true`, the requests which write to the same partition are sent one at a time, in the order of the `send()` calls. Requests for different partitions are still sent concurrently.

```typescript
const producer = new Producer({
  clientId: 'my-producer',
  bootstrapBrokers: ['localhost:9092'],
  orderedSends: true
})
```

The calls made while a request for one of their partitions is in flight do not get a request each: they are produced together in the next one, as long as they were made with the same settings. A hundred concurrent calls which send one message each to the same partition result in two requests: one for the first call, and one for the other ninety-nine. An application which awaits each `send()` before making the next one gets one request for each call, as it does without the option.

Things to know:

- Each call still resolves with the offsets of its own messages.
- If a shared request fails, all the calls which were part of it fail with the same error, and its `produced` property covers the whole request.
- A request stops accepting other calls once 256 KiB of keys, values and headers are waiting in it, or `batchMaxBytes` when that is larger.
- A call which writes to several partitions waits for all of them, and the calls after it on any of those partitions wait for it.
- The order is only kept between calls which write to the same topics: the metadata of topics the producer has not seen yet is fetched first, and a later call for known topics does not wait for that.
- It can be combined with `linger`: what was lingering is then sent in order as well.

#### Batching messages across calls

By default the `send()` calls made in the same tick share a request, see [Batching the calls made in the same tick](#batching-the-calls-made-in-the-same-tick). Calls made at different times, for instance from different timers, are produced on their own.

When the producer is created with `linger` greater than zero, the messages of a `send()` call wait for up to that many milliseconds, and are produced in the same request as the messages of the other calls made in the meantime. They are sent before that time once `batchMaxBytes` bytes are waiting, counting the keys, values and headers of all the messages regardless of their partition.

While a request made this way is in flight, reaching `batchMaxBytes` does not send another one: the messages keep waiting, up to 256 KiB of them, and are sent when that request completes or when the `linger` time expires. A producer which is faster than the broker therefore makes larger requests, not more of them. A producer whose `batchMaxBytes` is larger than 256 KiB is not affected.

```typescript
const producer = new Producer({
  clientId: 'my-producer',
  bootstrapBrokers: ['localhost:9092'],
  serializers: stringSerializers,
  linger: 5,
  batchMaxBytes: 65536
})

// These are produced with a single request
await Promise.all(events.map(event => producer.send({ messages: [{ topic: 'events', value: event }] })))
```

This increases the throughput of applications which send many small messages concurrently, at the cost of up to `linger` milliseconds of latency for each call. An application which awaits each `send()` before making the next one only gets the additional latency.

Things to know:

- Each call still resolves with the offsets of its own messages: for each partition, the offset of the first message it sent there.
- Only calls made with the same `acks`, `compression`, `idempotent`, `autocreateTopics` and `repeatOnStaleMetadata` share a request. When a call uses different settings, what is waiting is sent first, so that messages are produced in the order they were sent.
- If the request fails, the calls with a message for a partition which was not written fail with the same error, whose `produced` property covers the whole request. The calls whose partitions were all written succeed. When no response is requested from the brokers (`acks` is `0`), all the calls fail.
- A call with a `sendTimeout` fails when its own time is up. The request goes on for the other calls which were part of it.
- Calls made within a transaction, or which specify `producerId` or `producerEpoch`, are never delayed.
- `close()` sends what is waiting before closing the producer.

#### Batching the calls made in the same tick

Unless the producer is created with `autoBatching: false`, the messages of the `send()` calls made in the same tick are produced in the same request. These are the calls made one after the other without returning to the event loop, including the ones made from promise callbacks which are already due. The request is scheduled with `process.nextTick()`, so no time is spent waiting for other calls.

While a request made this way is in flight, the calls wait for the end of the current iteration of the event loop instead, using `setImmediate()`. A busy producer therefore also merges the calls made from different I/O callbacks or timers, for instance one for each incoming HTTP request.

```typescript
const producer = new Producer({
  clientId: 'my-producer',
  bootstrapBrokers: ['localhost:9092'],
  serializers: stringSerializers
})

// These are produced with a single request
await Promise.all(events.map(event => producer.send({ messages: [{ topic: 'events', value: event }] })))
```

This reduces the number of requests of applications which call `send()` many times at once, without the additional latency of `linger`. An application which awaits each `send()` before making the next one is not slowed down.

Things to know:

- The calls share requests the same way they do with `linger`, so everything listed above applies.
- When no request is in flight, calls made from different I/O callbacks or timers are not in the same tick and do not share a request. Use `linger` to merge those as well.
- The messages are sent without waiting once `batchMaxBytes` bytes are waiting.
- When `linger` is also set, the calls wait for the `linger` time instead.
- With `autoBatching: false` and no `linger`, each `send()` call is produced on its own: a hundred concurrent calls which send one message each result in a hundred requests.

### `getSendTopicPartitions<Key, Value, HeaderKey, HeaderValue>(options)`

Synchronously returns the topic partitions that would be used for the provided messages without sending them.

The return value is a `Map<string, Set<number>>`, where each key is a topic name and each value is the set of partitions selected for that topic.

This method only computes the topic-partition mapping from the provided messages. It does not fetch broker metadata, open connections, or send messages.

This method serializes message keys and headers as needed to resolve partitions, so serializer errors are reported the same way as `send()`.

Options: accepts the same options as `send()`.

Example:

```typescript
const topicPartitions = producer.getSendTopicPartitions({
  messages: [{ topic: 'events', key: Buffer.from('user-1'), value: Buffer.from('login') }]
})

console.log(topicPartitions.get('events'))
```

### `getSendBrokers<Key, Value, HeaderKey, HeaderValue>(options[, callback])`

Returns the brokers that would receive the provided messages without sending them.

The return value is a record keyed by `topic:partition`, where each value is the broker responsible for that topic partition.

This method uses `getSendTopicPartitions()` to resolve the topic partitions before looking up their leaders.

Options: accepts the same options as `send()`.

Example:

```typescript
const brokers = await producer.getSendBrokers({
  messages: [{ topic: 'events', key: Buffer.from('user-1'), value: Buffer.from('login') }]
})

console.log(brokers['events:0'])
```

### `getSendConnections<Key, Value, HeaderKey, HeaderValue>(options[, callback])`

Prepares the broker connections needed to send the provided messages.

The return value is a record keyed by `topic:partition`, where each value is the open connection to the broker responsible for that topic partition.

Use this method to warm up the producer connections for a set of messages before calling `send()`.

Options: accepts the same options as `send()`.

Example:

```typescript
const connections = await producer.getSendConnections({
  messages: [{ topic: 'events', key: Buffer.from('user-1'), value: Buffer.from('login') }]
})

console.log(connections['events:0'])
```

### `asStream<Key, Value, HeaderKey, HeaderValue>([options])`

Creates a `ProducerStream` writable stream that batches messages and sends them through this producer.

The stream lifecycle is tracked by the producer. If one or more streams are still active, `producer.close()` will fail unless `force` is set to `true`.

### `streamsCount`

Returns the number of currently active `ProducerStream` instances created by this producer.

### `beginTransaction([options, callback])`

Begins a new transaction and returns a `Transaction` object.

The producer must be configured with `idempotent: true` to use transactions. Only one transaction can be active at a time per producer.

Options: accepts all options from the constructor except `serializers`.

The return value is a `Transaction` object. See the [Transactions](./transactions.md) guide for detailed usage.

Example:

```typescript
const producer = new Producer({
  clientId: 'my-producer',
  bootstrapBrokers: ['localhost:9092'],
  idempotent: true,
  transactionalId: 'my-transaction-id'
})

const transaction = await producer.beginTransaction()
await transaction.send({ messages: [{ topic: 'my-topic', value: 'message' }] })
await transaction.commit()
```

### `close([force][, callback])`

Closes the producer and all its connections.

If `force` is not `true`, then the method throws an error if any `ProducerStream` created from this producer is still active.

If `force` is `true`, then the method closes all active `ProducerStream` instances before closing the producer.

The return value is `void`.

## Using Producers as streams.

`producer.asStream()` returns a `ProducerStream`, a writable stream in object mode.

This is useful when:

- you already have a Node.js stream pipeline,
- you want automatic batching (`batchSize` / `batchTime`),
- you want stream backpressure to naturally regulate producers.

### Stream options

`asStream([options])` accepts:

- all `send()` produce options except `messages` (for example `acks`, `compression`, `partitioner`, `autocreateTopics`, `repeatOnStaleMetadata`),
- plus stream-specific options:
  - `batchSize` (max messages per flush),
  - `batchTime` (max wait before timed flush),
  - `reportMode` (`NONE`, `BATCH`, `MESSAGE`),
  - `highWaterMark` (writable stream high-water mark).

### Lifecycle and shutdown

The producer tracks every `ProducerStream` it creates.

You can inspect active stream count through `producer.streamsCount`.

Shutdown rules:

1. `await producer.close()` fails if one or more producer streams are still active.
2. `await producer.close(true)` force-closes active producer streams, then closes the producer.

Recommended patterns:

- Explicit close (preferred): close streams first, then producer.
- Force close: useful during shutdown paths where you cannot reliably coordinate all stream owners.

### Example: piping with `pipeline`

```typescript
import { Readable } from 'node:stream'
import { pipeline } from 'node:stream/promises'
import { Producer } from '@platformatic/kafka'

const producer = new Producer({
  clientId: 'my-producer',
  bootstrapBrokers: ['localhost:9092']
})

const sink = producer.asStream({
  batchSize: 500,
  batchTime: 25
})

await pipeline(
  Readable.from(
    [
      { topic: 'events', key: Buffer.from('k1'), value: Buffer.from('v1') },
      { topic: 'events', key: Buffer.from('k2'), value: Buffer.from('v2') }
    ],
    { objectMode: true }
  ),
  sink
)

// pipeline() ends the sink; then close producer
await producer.close()
```

### Example: manual writes + delivery reports

```typescript
import { Producer, ProducerStreamReportModes, stringSerializers } from '@platformatic/kafka'

const producer = new Producer<string, string, string, string>({
  clientId: 'my-producer',
  bootstrapBrokers: ['localhost:9092'],
  serializers: stringSerializers
})

const stream = producer.asStream({
  batchSize: 100,
  batchTime: 50,
  reportMode: ProducerStreamReportModes.BATCH
})

stream.on('delivery-report', report => {
  // In BATCH mode: { batchId, count, result }
  console.log(report)
})

stream.on('flush', info => {
  // { batchId, count, duration, result }
  console.log('flushed', info.count)
})

stream.write({ topic: 'events', key: 'user-1', value: 'login' })
stream.write({ topic: 'events', key: 'user-2', value: 'logout' })

await stream.close()
await producer.close()

// Alternative shutdown:
// await producer.close(true)
```

## Using Schema Registries

> ⚠️ **Experimental API**
> Confluent Schema Registry support and the `registry`/`beforeSerialization` integration are experimental.
> They **do not follow semver** and may change in minor/patch releases.

The producer supports automatic serialization through schema registries like [Confluent Schema Registry](./confluent-schema-registry.md). When using a schema registry, messages are automatically serialized according to their schemas and schema IDs are included in the message headers.

Example with Confluent Schema Registry:

```typescript
import { ConfluentSchemaRegistry, Producer } from '@platformatic/kafka'

// Create a schema registry instance
const registry = new ConfluentSchemaRegistry({
  url: 'http://localhost:8081',
  auth: {
    username: 'user',
    password: 'password'
  }
})

// Create a producer with the registry
const producer = new Producer({
  clientId: 'my-producer',
  bootstrapBrokers: ['localhost:9092'],
  registry // Registry handles serialization automatically
})

// Send messages with schema IDs in metadata
await producer.send({
  messages: [
    {
      topic: 'events',
      key: { id: 123 },
      value: { name: 'John', action: 'login' },
      metadata: {
        schemas: {
          key: 1, // Schema ID for key
          value: 2 // Schema ID for value
        }
      }
    }
  ]
})

await producer.close()
```

When using a schema registry:

- **Do not provide** the `serializers` option - the registry provides its own serializers
- **Do not provide** the `beforeSerialization` hook - the registry provides its own hook
- Messages are automatically serialized according to their schemas
- Schema IDs must be provided in the message metadata
- The registry fetches and caches schemas as needed
- Supports AVRO, Protocol Buffers, and JSON Schema formats

For more details, see the [Confluent Schema Registry](./confluent-schema-registry.md) documentation.

## Advanced Methods

The producer manages auxiliary operations automatically. Some of the APIs are exposed to allow for advanced uses.

### `initIdempotentProducer<Key, Value, HeaderKey, HeaderValue>(options[, callback])`

Initialises an idempotent producer. It accepts all options of the constructor except `serializers`.

The return value is an object containing the `producerId` and `producerEpoch` values returned from the broker.
