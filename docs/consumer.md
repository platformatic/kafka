# Consumer

Partition-local `UNKNOWN_SERVER_ERROR` fetch errors emit `partitionError` on the messages
stream with `topic`, `partition`, and `offset` properties. Healthy partitions continue to
deliver records. The failed partition retains its offset and is excluded from fetches for
`fetchErrorBackoff` milliseconds (default: `500`). Set this consumer or `consume()` option
to `0` to retry on the next fetch without backoff. Other errors retain their existing handling.

When metadata confirms that a subscribed topic has been deleted, each affected stream emits
`topicDeleted` with the topic name and continues fetching its other topics. This works with both
group protocols, independently of `recoverFetchErrors`. If all its topics disappear, the stream
stays open and idle. The subscription is retained so a recreated topic can be assigned again.

A messages stream represents a live subscription, not a finite read of the topics that currently
exist. Deleting a topic therefore does not signal the end of the stream, even when no subscribed
topics remain. Keeping the stream open allows consumption to resume after a topic is recreated
and its partitions are assigned again, without creating a new stream. Applications that treat
topic deletion as terminal can listen for `topicDeleted` and explicitly call `stream.close()`.
Closing the stream also stops consumption from any remaining topics on that stream.

With `recoverFetchErrors: true`, a fetch which fails with errors that can all be retried, after the client's
`retries`, does not destroy the stream either: the stream emits `fetchError` with the error, and fetches the
partitions of that request again from the same offsets after `fetchErrorBackoff`. A failed metadata refresh before
a fetch is retried the same way. Errors which cannot be retried still destroy the stream.

Client for consuming messages from Kafka topics with support for consumer groups and transactional message isolation.

The consumer inherits from the [`Base`](./base.md) client.

The complete TypeScript type of the `Consumer` is determined by the `deserializers` option.

## Events

| Name                              | Payload Type                          | Description                                                                                                                                                                                  |
| --------------------------------- | ------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `consumer:group:join`             | `ConsumerGroupJoinPayload`            | Emitted when joining a group.                                                                                                                                                                |
| `consumer:group:leave`            | `ConsumerGroupLeavePayload`           | Emitted when leaving a group.                                                                                                                                                                |
| `consumer:group:rejoin`           | (none)                                | Emitted when re-joining a group after a rebalance.                                                                                                                                           |
| `consumer:group:rebalance`        | `ConsumerGroupRebalancePayload`       | Emitted when group rebalancing occurs.                                                                                                                                                       |
| `consumer:group:autocommit:error` | `ConsumerGroupAutocommitErrorPayload` | Emitted when autocommit fails during a cooperative rebalance. The rebalance still proceeds.                                                                                                  |
| `consumer:group:commit:skipped`   | `ConsumerGroupCommitSkippedPayload`   | Emitted when the offset of a partition which is no longer assigned is not committed. The commit still resolves.                                                                              |
| `consumer:heartbeat:start`        | `ConsumerHeartbeatPayload?`           | Emitted when starting new heartbeats.                                                                                                                                                        |
| `consumer:heartbeat:cancel`       | `ConsumerHeartbeatPayload`            | Emitted if a scheduled heartbeat has been canceled.                                                                                                                                          |
| `consumer:heartbeat:end`          | `ConsumerHeartbeatPayload?`           | Emitted during successful heartbeats.                                                                                                                                                        |
| `consumer:heartbeat:error`        | `ConsumerHeartbeatErrorPayload`       | Emitted during failed heartbeats.                                                                                                                                                            |
| `consumer:heartbeat:stalled`      | `ConsumerHeartbeatStalledPayload`     | Emitted once per stall episode when no heartbeat has succeeded within `heartbeatStallTimeout`. Heartbeat handling is unchanged after the event; a successful heartbeat re-arms the tracking. A stall during a rejoin indicates slow recovery, not terminal membership loss. |
| `consumer:group:lost`             | `ConsumerGroupLostPayload`            | Emitted when classic group membership recovery fails with no further retry scheduled, including rejoins triggered by heartbeats, commits, or offset fetches, and synchronization failures. |
| `consumer:lag`                    | `Offsets`                             | Emitted during periodic lag monitoring with calculated lag data for topics and partitions.                                                                                                   |
| `consumer:lag:error`              | `Error`                               | Emitted when lag calculation fails during monitoring operations.                                                                                                                             |

The `consumer:group:commit:skipped` payload contains `groupId`, `generationId`, `topic`, `partition` and the
`offset` which was not committed. After a rebalance, the messages still buffered for a revoked partition can be
delivered and committed, but the partition now belongs to another member and the commit would overwrite its
position. The commit is skipped instead, so the new owner consumes those messages again.

The `consumer:group:lost` payload contains `groupId`, `memberId`, `generationId`, `error`, and `operation`.
The operation is `joinGroup` or `syncGroup`, identifying the step that exhausted recovery, even when a heartbeat,
commit, or offset fetch triggered the rejoin. The error preserves the underlying cause, including all attempts
when retries are exhausted. The member ID can be `null` if the broker rejected the previous membership.

After `consumer:group:lost`, the consumer does not join the group again on its own: it stays out of the group until
`joinGroup()` is called. Set the `groupLostRejoinDelay` constructor option to have it join again after that many
milliseconds, and keep trying at that interval until a join succeeds, the group is left, or the consumer is closed.
Each try makes up to `retries` attempts. Do not also call `joinGroup()` from the event when the option is set.

This event fires at most once per established membership. A successful `joinGroup()` re-arms it.
An initial join failure, a voluntary `leaveGroup()`, and shutdown do not emit it. No loss event is emitted
after `close()` starts. Existing callback and promise errors remain unchanged, and a failed heartbeat-triggered
rejoin still emits `error` outside shutdown. The consumer group protocol is unaffected: its heartbeat recovery
continues retrying rather than emitting this terminal event.

## Constructor

Creates a new consumer with type `Consumer<Key, Value, HeaderKey, HeaderValue>`.

Options:

| Property                        | Type                                                         | Default                   | Description                                                                                                                                                                                                                                                                                                                                                                                          |
| ------------------------------- | ------------------------------------------------------------ | ------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| groupId                         | `string`                                                     |                           | Consumer group ID.                                                                                                                                                                                                                                                                                                                                                                                   |
| groupInstanceId                 | `string`                                                     |                           | Consumer group instance ID.                                                                                                                                                                                                                                                                                                                                                                          |
| autocommit                      | `boolean \| number`                                          | `true`                    | Commits offsets based on fetch progress, not stream reads. `true` triggers a commit after each fetch; a number sets the commit interval in milliseconds; `false` enables manual commits. See [Autocommit and processing guarantees](#autocommit-and-processing-guarantees). |
| waitForPendingCommitsOnRebalance | `boolean` | `false` | With `autocommit: false`, wait up to `rebalanceTimeout` before releasing partitions for commits to cover the last message or batch pushed to each revoked partition's stream, including buffered items. A single cumulative commit suffices. On timeout or loss of membership, the rebalance proceeds. With the eager assigner, the wait ends two `heartbeatInterval`s before `rebalanceTimeout`, so that the consumer rejoins the group in time. |
| keepPositionsOnRebalance | `boolean` | `false` | In `committed` mode, the partitions which stay assigned through a rebalance continue from the position the stream reached, instead of going back to their committed offset, so the records already delivered but not committed yet are not delivered again. Newly assigned partitions still start from their committed offset. |
| commitLinger | `number` | `0` | With `autocommit: false`, time in milliseconds the `commit()` of a message waits for the commits of other messages, so that their offsets are committed in the same request. With `0`, a commit is sent as soon as no other commit is in flight. The commits still waiting are sent at once before a rebalance revokes partitions, when the stream is destroyed, and when the stream or the consumer is closed. |
| recoverFetchErrors | `boolean` | `false` | When a fetch, or the metadata refresh before it, fails after `retries` with errors which can all be retried, keep the stream open: it emits `fetchError` and fetches the same partitions again from the same offsets after `fetchErrorBackoff`. An error which cannot be retried still destroys the stream. |
| minBytes                        | `number`                                                     | `1`                       | Minimum amount of data the brokers should return. The value might not be respected by Kafka.                                                                                                                                                                                                                                                                                                         |
| maxBytes                        | `number`                                                     | 50MB                      | Maximum amount of data the brokers should return. The value might not be respected by Kafka.                                                                                                                                                                                                                                                                                                         |
| maxBytesPerPartition            | `number`                                                     | 1MB                       | Maximum amount of data the broker should return for each partition in a stream fetch request. If not set, it defaults to 1MB or to `maxBytes`, whichever is lower. The value might not be respected by Kafka.                                                                                                                                                                                                                      |
| maxWaitTime                     | `number`                                                     | 5 seconds                 | Maximum amount of time in milliseconds the broker will wait before sending a response to a fetch request.                                                                                                                                                                                                                                                                                            |
| isolationLevel                  | `number`                                                     | `1`                       | Kind of isolation applied to fetch requests. It can be used to only read producers-committed messages.<br/><br/> The valid values are defined in the `FetchIsolationLevels` enumeration.                                                                                                                                                                                                             |
| deserializers                   | `Deserializers<Key, Value, HeaderKey, HeaderValue>`          |                           | Object that specifies which deserialisers to use.<br/><br/>The object should only contain one or more of the `key`, `value`, `headerKey` and `headerValue` properties.<br/><br/>**Note:** Should not be provided when using a `registry`.                                                                                                                                                            |
| beforeDeserialization           | `BeforeDeserializationHook`                                  |                           | Hook function called before deserialization of each message component (key, value, headers).<br/><br/>**Experimental:** Does not follow semver and may change in minor/patch releases.<br/><br/>**Note:** Should not be provided when using a `registry`.                                                                                                                                            |
| registry                        | `AbstractSchemaRegistry<Key, Value, HeaderKey, HeaderValue>` |                           | Schema registry instance for automatic deserialization with schema management. See the [Confluent Schema Registry](./confluent-schema-registry.md) guide for details.<br/><br/>**Experimental:** Does not follow semver and may change in minor/patch releases.<br/><br/>**Note:** When provided, do not use `deserializers` or `beforeDeserialization`.                                             |
| highWaterMark                   | `number`                                                     | `1024`                    | Buffer threshold in messages before delaying fetch requests. In batch mode the threshold is `Math.ceil(highWaterMark / batchSize)` batches. An in-flight fetch can still fill the buffer beyond this threshold. |
| sessionTimeout                  | `number`                                                     | 1 minute                  | Amount of time in milliseconds to wait for a consumer to send the heartbeat before considering it down.<br/><br/> This is only relevant when Kafka creates a new group.<br/><br/> Not supported for `groupProtocol=consumer`, instead it is set with broker configuration property `group.consumer.session.timeout.ms`.                                                                              |
| rebalanceTimeout                | `number`                                                     | 2 minutes                 | Amount of time in milliseconds to wait for a consumer to confirm the rebalancing before considering it down.<br/><br/> This is only relevant when Kafka creates a new group.                                                                                                                                                                                                                         |
| heartbeatInterval               | `number`                                                     | 3 seconds                 | Interval in milliseconds between heartbeats.<br/><br/> Not supported for `groupProtocol=consumer`, instead it is set with the broker configuration property `group.consumer.heartbeat.interval`.                                                                                                                                                                                                     |
| heartbeatStallTimeout           | `number`                                                     | `rebalanceTimeout`        | Amount of time in milliseconds without a successful heartbeat before `consumer:heartbeat:stalled` is emitted once for the stall episode. A rejoin extends the stall window by `rebalanceTimeout` instead of suppressing it, and a failed rejoin restarts the window. Retrying continues after the event and a successful heartbeat re-arms the tracking.                                             |
| groupProtocol                   | `'classic' \| 'consumer'`                                    | `'classic'`               | Group protocol to use. Use `'classic'` for the original consumer group protocol and `'consumer'` for the new protocol introduced in [KIP-848](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol).<br/><br/> The `'consumer'` protocol provides server-side partition assignment and incremental rebalancing behavior.              |
| groupRemoteAssignor             | `string`                                                     | `null`                    | Server-side assignor to use for `groupProtocol=consumer`. Keep it unset to let the server select a suitable assignor for the group. Available assignors: `'uniform'` or `'range'`.                                                                                                                                                                                                                   |
| protocols                       | `GroupProtocolSubscription[]`                                | `roundrobin`, version `1` | Protocols used by this consumer group.<br/><br/> Each protocol must be an object specifying the `name`, `version` and optionally `metadata` properties. Use `{ name: 'cooperative-sticky', version: 3 }` to opt in to KIP-429 cooperative rebalancing. <br/><br/> Not supported for `groupProtocol=consumer`.                                                                                        |
| protocolsMetadata               | `GroupProtocolsMetadataCallback`                             |                           | Callback used to compute opaque protocol metadata before joining or rejoining a classic consumer group. The returned `Buffer` is sent as the subscription `user_data` for every configured protocol. Not supported for `groupProtocol=consumer`.                                                                                                                                                     |
| partitionAssigner               | `GroupPartitionsAssigner`                                    |                           | Client-side partition assignment strategy.<br/><br/> Built-in assigners are `roundRobinAssigner` and `cooperativeStickyAssigner`. Not supported for `groupProtocol=consumer`, use `groupRemoteAssignor` instead.                                                                                                                                                                                     |
| partitionAssignerTopicsSelector | `GroupPartitionsAssignerTopicsSelector`                      |                           | Selects the topic metadata required by a custom `partitionAssigner`. By default, metadata for every member's subscribed topics is required. Return `[]` to request no topic metadata for assignment. Not supported for `groupProtocol=consumer`.                                                                                                                                                     |
| streamContext                   | `unknown`                                                    |                           | Default opaque user data for `MessagesStream` instances created by this consumer. It is forwarded to stream-owned `ConnectionPool` and `Connection` instances. Kafka never reads, mutates, or interprets this value.                                                                                                                                                                                 |
| leaveGroupTimeout               | `number`                                                     | Unset                     | Maximum time in milliseconds to wait for a leave request during [`close()`](#closeforce-callback). `0` skips the request, including the temporary leave heartbeat for static members. Defaults to `requestTimeout`. |
| groupLostRejoinDelay            | `number`                                                     | `0`                       | Time in milliseconds after `consumer:group:lost` before the consumer joins the group again, then between further tries until one succeeds. `0` does not join again. Classic group protocol only. See [Events](#events). |
| checkCrcs                       | `boolean`                                                    | `false`                   | Verifies the CRC of each fetched record batch. See [Verifying fetched records](#verifying-fetched-records). |
| asyncDecompression              | `boolean \| number`                                          | `false`                   | Decompresses large gzip and zstd record batches on the libuv thread pool instead of the main thread. `true` applies it to batches of at least 16 KB compressed, a number sets that size in bytes. See [Decompressing off the main thread](#decompressing-off-the-main-thread). |

It also supports all the constructor options of `Base`.

The readonly `streamContext` getters expose the same opaque values on the consumer instance.

### Protocol metadata callback

`protocolsMetadata` lets each member attach fresh, opaque metadata to its `JoinGroup` subscription. Kafka forwards these bytes without interpreting them. The group leader can read the bytes from each member in a custom `partitionAssigner` through `member.metadata`.

The callback is invoked once per join or rebalance, before sending `JoinGroup`. The consumer refreshes metadata for its currently tracked topics before invoking it.

```typescript
type GroupProtocolsMetadataCallback = (
  protocols: GroupProtocolSubscription[],
  topics: string[],
  metadata: ClusterMetadata,
  callback: (error: Error | null, metadata?: Buffer) => void
) => Buffer | Promise<Buffer> | undefined
```

The callback can be used in three styles:

- Return a `Buffer` directly.
- Return a `Promise<Buffer>`.
- Return `undefined` and invoke the callback with a `Buffer`.

If the resolved value is not a `Buffer`, `joinGroup()` fails. Do not mix styles; if multiple paths settle, only the first result is used.

Example:

```typescript
const consumer = new Consumer({
  groupId: 'my-group',
  clientId: 'my-consumer',
  bootstrapBrokers: ['localhost:9092'],
  protocolsMetadata (_protocols, topics, metadata) {
    const userData: Record<string, number[]> = {}

    for (const topic of topics) {
      userData[topic] = metadata.topics.get(topic)!.partitions.map((_partition, partitionId) => partitionId)
    }

    return Buffer.from(JSON.stringify(userData), 'utf8')
  },
  partitionAssigner (_current, members, topics, metadata) {
    for (const member of members.values()) {
      const userData = JSON.parse(member.metadata!.toString('utf8'))
      // Use the member-provided opaque metadata while computing assignments.
    }

    // Return GroupPartitionsAssignments[].
    return []
  }
})
```

### Custom assignment topic metadata

For classic groups with a custom `partitionAssigner`, `partitionAssignerTopicsSelector(leader, members)` selects which topics the leader must describe before computing assignments. `leader` is the leader's `ExtendedGroupProtocolSubscription`; `members` is the same map of member IDs to subscriptions passed to `partitionAssigner`. Both include the members' subscribed `topics` and opaque join `metadata`.

Return an array of topic names; every selected topic must have metadata available or the join fails. The assigner's `metadata.topics` contains only the selected topics. Return `[]` to request no topic metadata for assignment and pass an empty `metadata.topics` map. The client may still fetch cluster metadata if it is not cached. For example, `partitionAssignerTopicsSelector: leader => leader.topics ?? []` requests only the leader's topics, while `partitionAssignerTopicsSelector: () => []` lets the assigner rely entirely on join metadata. Without this callback, all subscribed topics are required as before. The callback can be set in consumer options or passed to `joinGroup()`.

### Cooperative Sticky Assignment

Classic consumer groups can opt in to [KIP-429](https://cwiki.apache.org/confluence/display/KAFKA/KIP-429%3A+Kafka+Consumer+Incremental+Rebalance+Protocol) cooperative sticky assignment:

```ts
import { COOPERATIVE_STICKY_ASSIGNOR, Consumer } from '@platformatic/kafka'

const consumer = new Consumer({
  groupId: 'my-group',
  bootstrapBrokers: ['localhost:9092'],
  protocols: [{ name: COOPERATIVE_STICKY_ASSIGNOR, version: 3 }]
})
```

The cooperative sticky assignor preserves existing ownership where possible and performs partition transfers over a follow-up rebalance so partitions are revoked before another member starts consuming them. All members of the group should advertise the same assignor during the migration.

Subscription metadata includes `rackId` when using protocol version 3, but the built-in assignor does not yet use rack information for rack-aware partition placement.

## Properties

### `memberEpoch`

Read-only `number` exposing the current member epoch for `groupProtocol: 'consumer'` (KIP-848).
It starts at `0`, is updated from successful heartbeat responses, and resets to `0` when the member is fenced or rejoins.
After leaving, it is `-1`, or `-2` when a static member closes temporarily. With the classic protocol it remains `0`; use `generationId` instead.

When sending a custom `OffsetCommit` request with commit metadata, use the current `memberEpoch` as
`generationIdOrMemberEpoch`, together with `memberId`. Read these values when sending the request rather than
caching them across heartbeats or rebalances. This does not change `commit()`, which still sends `null` metadata.

## Basic Methods

### `isActive`

Returns `true` if the consumer is not closed and it is currently an active member of a consumer group.

This method will return `false` during consumer group rebalancing.

### `consume<Key, Value, HeaderKey, HeaderValue>(options[, callback])`

Creates a stream to consume messages from topics.

The return value is a stream of type `MessagesStream<Key, Value, HeaderKey, HeaderValue>`.
With `batch: true` or a numeric batch size, its fifth type parameter is
`MessagesBatch<Key, Value, HeaderKey, HeaderValue>` instead of `Message<Key, Value, HeaderKey, HeaderValue>`.
In TypeScript, a dynamic `boolean` selects the message-stream overload. Branch on the flag before calling
`consume()` to infer the correct item type in each branch.

Creating `new Consumer(...)` does not start consuming yet. Group join/rejoin and actual fetch/start happen when `consume()` is called and a stream is created.

Each `MessagesStream` maintains its own fetch connection pool. This allows multiple active streams from the same consumer to fetch in parallel without head-of-line blocking each other.

Options:

| Property                 | Type                            | Default  | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| ------------------------ | ------------------------------- | -------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `topics`                 | `string[]`                      |          | Topics to consume.                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `mode`                   | `string`                        | `LATEST` | Where to start fetching new messages.<br/><br/> The valid values are defined in the `MessagesStreamModes` enumeration (see below).                                                                                                                                                                                                                                                                                                                           |
| `fallbackMode`           | `string`                        | `LATEST` | Where to start fetching new messages when offset information is lacking for the consumer group.<br/><br/> The valid values are defined in the `MessagesStreamFallbackModes` enumeration (see below).                                                                                                                                                                                                                                                         |
| `fallbackDuration`       | `number`                        |          | With the `DURATION` fallback mode, how far back to start, in milliseconds: the stream starts from the first message whose timestamp is not older than this, or from the latest offset if there is none. It is required with the `DURATION` fallback mode and not allowed with the others. |
| `maxFetches`             | `number`                        | `0`      | Number of fetch responses to process before automatically closing the stream. `0` disables automatic closing. When specified, this also overrides the stream's `highWaterMark`, measured in batches in batch mode and messages otherwise. |
| `batch`                  | `boolean \| number`             | `false`  | `false` emits individual messages. `true` emits batches of up to 100 messages, and a positive integer sets the maximum batch size. Available only on `consume()`. With manual commits, call `batch.commit()`; `message.commit()` is a no-op on messages in a batch. |
| `offsets`                | `TopicWithPartitionAndOffset[]` |          | When manual offset mode is specified, a list of topic-partition-offset triplets.                                                                                                                                                                                                                                                                                                                                                                             |
| `onDeserializationError` | `DeserializationErrorHandler`   |          | A callback invoked if a deserialiser throws. It receives a context object containing the original thrown value, payload type, raw record, actual offset and timestamp, and commit function. Return `DeserializationErrorActions.SKIP` to continue or `DeserializationErrorActions.FAIL` to destroy the stream.                                                                                                                                               |
| `onCorruptedMessage`     | `CorruptedMessageHandler`       |          | **Deprecated:** Use `onDeserializationError` instead. A callback that will be invoked if a deserialiser throws. The original thrown value is passed unchanged as the final `error` argument and is typed as `unknown`. If the function returns `true`, then the stream will throw an error and thus it will be destroyed. Note that the stream will not wait for the `commit` function to finish so make sure you handle callbacks and promises accordingly. |
| `context`                | `unknown`                       |          | Opaque user data for the created `MessagesStream`. It is forwarded to the stream-owned `ConnectionPool` and `Connection` instances. Kafka never reads, mutates, or interprets this value. When provided, it overrides the consumer constructor `streamContext` for that stream.                                                                                                                                                                              |

It also accepts all options of the constructor except `deserializers` and `groupId`.

When a rebalance assigns partitions to a stream, it refreshes their fetch positions. If that refresh fails
after the consumer's configured retries, the stream emits `error` and is destroyed instead of silently
leaving the gained partitions without a position. This applies to both group protocols.

For `consume()`, `maxBytesPerPartition` controls the per-partition fetch limit used by the created `MessagesStream`. If omitted, it uses the consumer constructor `maxBytesPerPartition`; if that is also omitted, it uses 1MB or the effective `maxBytes` value for the `consume()` call, whichever is lower.

Larger values reduce the number of fetch round trips and can increase throughput when records are small, at the cost of higher memory usage and longer pauses of the event loop while each response is decoded.

### Autocommit and processing guarantees

With `autocommit: true` (the default), `@platformatic/kafka` commits offsets based on fetch progress. Unlike a client
that tracks records returned by `poll()`, it can commit offsets for messages that are still buffered in the stream
and have not reached the application. A numeric `autocommit` value changes when commits run, not which offsets are eligible.

If the process crashes or the stream is closed after the commit succeeds, a consumer that resumes from the group's
committed offsets skips those messages, even if they were never read or their handler did not finish. To commit only
after successful processing, disable autocommit and await the commit after your handler succeeds:

```typescript
import { MessagesStreamFallbackModes, MessagesStreamModes } from '@platformatic/kafka'

const stream = await consumer.consume({
  topics: ['events'],
  mode: MessagesStreamModes.COMMITTED,
  fallbackMode: MessagesStreamFallbackModes.EARLIEST,
  autocommit: false
})

for await (const message of stream) {
  await processMessage(message)
  await message.commit()
}
```

In [batch mode](#batch-consumption), call `batch.commit()` after the whole batch succeeds. If you process messages
concurrently, commit only through the last consecutively processed message in each partition: committing a later
offset also acknowledges earlier offsets in that partition. If the process fails before a commit succeeds, already
processed messages can be delivered again.

### Processing messages concurrently

`stream.process(handler[, options])` runs `handler` for each message of the stream, up to `concurrency` at a time, and
commits each partition through the last message below which every message is handled. It returns a promise which
resolves once the stream ends and every message read is handled and committed.

```javascript
const stream = await consumer.consume({ topics: ['events'], autocommit: false })

await stream.process(
  async message => {
    await handle(message)
  },
  { concurrency: 16, ordering: 'key' }
)
```

| Property    | Type                            | Default       | Description                                                                                                                                                                                                                                  |
| ----------- | ------------------------------- | ------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| concurrency | `number`                        | `1`           | How many messages are handled at once.                                                                                                                                                                                                       |
| ordering    | `'partition' \| 'key' \| 'none'` | `'partition'` | Which messages wait for each other. `partition`: the messages of a partition are handled one at a time. `key`: the messages of a partition with the same key are handled one at a time, and the messages without a key wait for their partition. `none`: no ordering. |

- It requires `autocommit: false`, and it cannot be used in batch mode or on a stream which is already being consumed.
- If the handler throws or rejects, no other message starts, the running ones are awaited, the messages handled are
  committed, the stream is closed and the promise rejects with the error. The messages after the last commit are
  delivered again.
- When partitions are revoked, the rebalance waits, up to `rebalanceTimeout`, until the messages already read of those
  partitions are handled and committed, as with `waitForPendingCommitsOnRebalance`. With the eager assigner, the wait
  ends two `heartbeatInterval`s earlier, so that the consumer rejoins the group in time. Handlers still running then
  are not cancelled. If the partition is assigned back, its new messages have independent ordering and commit state.
- Once a partition is revoked, outstanding `message.commit()` calls in `process()` resolve just like a commit
  attempted after revocation. Resolution in this case does not confirm that Kafka stored the offset. The consumer
  emits `consumer:group:commit:skipped` for queued offsets it discards. A request already sent may still reach
  the broker, but its result cannot acknowledge messages from a later assignment.
- So that a busy partition or key does not stop the others, it reads up to `highWaterMark` messages ahead of the
  handlers, in addition to the messages buffered by the stream. The stream delivers the partitions of a fetch in turns,
  so that the messages it buffers come from all of them rather than only from the first ones.
- With the cooperative assigner of the classic protocol, the partitions kept through a rebalance go back to their
  committed offset, so the messages read but not committed yet are handled again. `keepPositionsOnRebalance` avoids
  that.
- Each call of the handler is traced on the
  [`plt:kafka:consumer:handles`](./diagnostic.md#tracing-the-handler-of-messagesstreamprocess) diagnostic channel.

### Pausing partitions

`stream.pausePartitions(partitions)` stops fetching some partitions of the stream while the others keep flowing, for
instance while the service which a topic feeds is down. `stream.resumePartitions(partitions)` fetches them again from
where they stopped. Both take an array of `{ topic, partitions }`. Without `partitions`, every partition of the topic is
selected, including the ones assigned to the consumer later.

```js
stream.pausePartitions([{ topic: 'orders', partitions: [3] }])
stream.pausedPartitions() // [{ topic: 'orders', partitions: [3] }]

stream.resumePartitions([{ topic: 'orders', partitions: [3] }])
```

- The messages of a paused partition which the stream already buffered are still delivered. The ones which were
  fetched but not buffered yet are fetched again once the partition is resumed, and so is a partition whose fetch
  failed: its `partitionError` is only emitted if it fails again. A partition can be paused from a `data` listener:
  the messages after the current one are not delivered.
- The consumer stays in the group while partitions are paused. A partition stays paused through rebalances, until it is
  resumed. A partition which is not assigned to the consumer can be paused too, and it is not fetched once assigned.
- Pausing a paused partition, or resuming one which is not paused, does nothing.
- `stream.pausedPartitions()` returns the partitions of the current assignment which are paused.
- A topic which the stream does not consume is refused with a `UserError`.
- `stream.pause()` still pauses the whole stream. Once the stream is closed, `resumePartitions()` fetches nothing.

### Handling deserialization errors

Use `onDeserializationError` to inspect a failed deserialisation and decide whether to skip the record or fail the stream:

```typescript
import { DeserializationErrorActions, SchemaValidationError } from '@platformatic/kafka'

const stream = await consumer.consume({
  topics: ['events'],
  onDeserializationError ({ error, topic, partition, offset, payloadType }) {
    if (error instanceof SchemaValidationError) {
      console.error('Schema-invalid message', {
        topic,
        partition,
        offset,
        payloadType,
        validationErrors: error.validationErrors
      })

      return DeserializationErrorActions.SKIP
    }

    return DeserializationErrorActions.FAIL
  }
})
```

The callback is synchronous and must return one of:

| Action     | Behaviour                                                                       |
| ---------- | ------------------------------------------------------------------------------- |
| `FAIL`     | The stream is destroyed with a `UserError` whose `cause` is the original error. |
| `SKIP`     | The record is not emitted and consumption continues.                            |
| `CONTINUE` | The record is emitted in a degraded form and consumption continues.             |

With autocommit enabled, the offset of a skipped or continued record remains eligible for commit.
In batch mode, `CONTINUE` also skips the failed record instead of delivering it with a degraded payload.

With `autocommit: false`, the error handler's `commit()` commits the failed record's offset plus one.
**In batch mode, it does not wait for the pending batch to be emitted.** It can also commit earlier valid
messages in the same partition that have not been emitted yet. If the stream closes before emitting them,
those messages will not be redelivered when resuming from that committed offset.
To avoid this, return `SKIP` without calling the error handler's `commit()`, then call `batch.commit()` after
processing the batch.

`onDeserializationError` and the deprecated `onCorruptedMessage` cannot be configured together.

#### Continuing with the raw payload

`CONTINUE` trades strict schema enforcement for availability: neither the message nor the stream is
lost when a payload cannot be decoded, which is what you want when a Schema Registry is temporarily
unreachable or when a subset of the messages is undecodable.

The delivered message keeps whatever was deserialized before the failure and carries the original
bytes for the payload which failed and for the ones which were never attempted, since deserialization
proceeds through headers, key and then value. The failure itself is reported on the metadata:

```typescript
const stream = await consumer.consume({
  topics: ['events'],
  onDeserializationError () {
    return DeserializationErrorActions.CONTINUE
  }
})

for await (const message of stream) {
  const failure = message.metadata.deserializationError

  if (failure) {
    // message.value is the raw Buffer, failure.payloadType says which payload failed
    deadLetters.send({ topic: 'events-dlq', value: message.value })
    continue
  }

  handle(message.value)
}
```

Because the payload types are no longer guaranteed, always check
`message.metadata.deserializationError` before trusting `key`, `value` or `headers`.

Nothing is logged when a message is continued: at scale that would be a log storm. The error is
published on the [`plt:kafka:consumer:receives`](./diagnostic.md) diagnostic channel and exposed on
the message metadata, so applications can report it at whatever rate they choose.

`MessagesStreamModes` modes:

| Name        | Description                                                                |
| ----------- | -------------------------------------------------------------------------- |
| `LATEST`    | Consume messages received after the started streaming.                     |
| `EARLIEST`  | Consume messages from the earliest available on the broker.                |
| `COMMITTED` | Resume the consumer group from the offset after the last committed offset. |
| `MANUAL`    | Consume messages after the offsets provided in the `offsets` option.       |

`MessagesStreamFallbackModes` modes:

| Name       | Description                                                 |
| ---------- | ----------------------------------------------------------- |
| `LATEST`   | Consume messages received after the started streaming.      |
| `EARLIEST` | Consume messages from the earliest available on the broker. |
| `DURATION` | Consume messages not older than `fallbackDuration`.         |
| `FAIL`     | Throw an exception.                                         |

### Verifying fetched records

Each record batch carries a CRC32C of its content, which is computed by the producer. A broker verifies it when
the batch is produced, but not when it is fetched, so a batch which is damaged on the disk of the broker or on
the way to the consumer is delivered as it is.

With `checkCrcs: true` the consumer verifies the CRC of each batch it fetches, including the ones read with
[`fetch`](#fetchkey-value-headerkey-headervalueoptions-callback). A batch which does not match fails the request
with a `CorruptedRecordsBatchError` (code `PLT_KFK_CORRUPTED_RECORDS_BATCH`), which destroys the stream: none of
the records of the response are delivered. The error has the `firstOffset` of the batch, the `crc` it carries and
the `computedCrc` of its content.

The option is off by default. The verification reads every byte of the fetched batches once more, which uses
additional CPU time on the consumer.

### Decompressing off the main thread

By default the consumer decompresses every batch of a Fetch response on the main thread while it reads the response.
Nothing else runs in the meantime, so a large compressed response delays timers, other I/O and the handlers of the
messages already delivered.

With `asyncDecompression: true`, gzip and zstd batches of at least 16 KB compressed are decompressed on the libuv
thread pool, in parallel, and the response is delivered once all of them are done. A number instead of `true` sets
that size in bytes: below it, the trip to the thread pool costs more CPU than it saves. Smaller batches, uncompressed
batches and the other algorithms are decoded on the main thread as before. Messages are delivered in the same order.

This needs spare CPU cores, so the option is off by default. With one CPU, or a container whose CPU quota is one core
or less, the thread pool competes with the main thread for the same core and consuming gets slower: leave the option off
there. With a quota of two cores the decompression threads can use up the quota, and the whole process then waits for
the next period, so measure before enabling it. The thread pool is shared with `fs`, `dns.lookup` and `crypto` and has
4 threads unless `UV_THREADPOOL_SIZE` changes it.

### `close([force][, callback])`

Closes the consumer and all its connections.

If `force` is not `true`, then the method will throw an error if any `MessagesStream` created from this consumer is still active.

If `force` is `true`, then the method will close all `MessagesStream` created from this consumer. If closing the streams or leaving the group fails, the connections are closed anyway and the error is returned afterwards: the consumer is closed and the broker expires the membership after the session timeout.

The return value is `void`.

A dynamic member leaves the group on close so its partitions can be reassigned immediately. For a static member (`groupInstanceId` set), the broker keeps its assignment until the session timeout. With `groupProtocol: 'classic'`, the consumer stops heartbeating without sending `LeaveGroup`. With `groupProtocol: 'consumer'`, it sends a temporary leave heartbeat (member epoch `-2`) so a restarted consumer can reclaim the assignment with the same instance ID.

The `leaveGroupTimeout` constructor option bounds only the leave request, after active streams have been closed. It has no effect on classic static members. When omitted, the existing `requestTimeout` applies.

On timeout, the consumer clears its local group state and closes its connections without waiting for the broker. Setting `leaveGroupTimeout` to `0` skips the request entirely. Without the temporary leave heartbeat, a KIP-848 broker can reject a restart with the same instance ID (`UNRELEASED_INSTANCE_ID`) until the session expires. This option does not change other request timeouts or explicit `leaveGroup()` calls.

## Using Schema Registries

> ⚠️ **Experimental API**
> Confluent Schema Registry support and the `registry`/`beforeDeserialization` integration are experimental.
> They **do not follow semver** and may change in minor/patch releases.

The consumer supports automatic deserialization through schema registries like [Confluent Schema Registry](./confluent-schema-registry.md). When using a schema registry, messages are automatically deserialized according to their schemas that are fetched based on schema IDs embedded in the message.

Example with Confluent Schema Registry:

```typescript
import { ConfluentSchemaRegistry, Consumer } from '@platformatic/kafka'

// Create a schema registry instance
const registry = new ConfluentSchemaRegistry({
  url: 'http://localhost:8081',
  auth: {
    username: 'user',
    password: 'password'
  }
})

// Create a consumer with the registry
const consumer = new Consumer({
  groupId: 'my-consumer-group',
  clientId: 'my-consumer',
  bootstrapBrokers: ['localhost:9092'],
  registry // Registry handles deserialization automatically
})

// Create a consumer stream
const stream = await consumer.consume({
  topics: ['events'],
  autocommit: true
})

// Messages are automatically deserialized according to their schemas
for await (const message of stream) {
  console.log('Key:', message.key) // Deserialized key object
  console.log('Value:', message.value) // Deserialized value object
}

await consumer.close()
```

When using a schema registry:

- **Do not provide** the `deserializers` option - the registry provides its own deserializers
- **Do not provide** the `beforeDeserialization` hook - the registry provides its own hook
- Messages are automatically deserialized according to their schemas
- Schema IDs are extracted from the Confluent wire format (5-byte header)
- The registry fetches and caches schemas as needed
- JSON schemas are validated on receive (and optionally on send)
- Supports AVRO, Protocol Buffers, and JSON Schema formats
- The schema IDs used to decode each message are exposed as `message.metadata.schemas`
- The original key and value byte lengths are exposed as `message.metadata.lengths`

For more details, see the [Confluent Schema Registry](./confluent-schema-registry.md) documentation.

### Partition watermarks and lag

`message.metadata.partition` contains three `bigint` offsets from the Fetch response:
`highWatermark` (the end of replicated data), `lastStableOffset` (the end visible to
read-committed consumers), and `logStartOffset` (the earliest retained offset, or `-1n`
when the Fetch version does not report it).

To compute lag in offsets after this message, use the boundary for the stream's isolation level:

- `read_committed` (default): `message.metadata.partition.lastStableOffset - (message.offset + 1n)`
- `read_uncommitted`: `message.metadata.partition.highWatermark - (message.offset + 1n)`

This is lag at fetch time. Messages from the same partition in one Fetch response share
the snapshot, including across record batches. Treat it as read-only. `toJSON()` serializes
the three offsets as decimal strings.

### Adding custom message metadata

Deserializers and `beforeDeserialization` hooks receive the message being processed and can assign a
`metadata` object to it. Those properties are merged into the `metadata` of the message pushed to the
stream, on top of the `consumer` information the stream always adds:

```typescript
const consumer = new Consumer({
  groupId: 'my-consumer-group',
  clientId: 'my-consumer',
  bootstrapBrokers: ['localhost:9092'],
  deserializers: {
    ...stringDeserializers,
    value (data, headers, message) {
      message.metadata = { valueLength: data.length }
      return stringDeserializers.value(data)
    }
  }
})

for await (const message of stream) {
  console.log(message.metadata.valueLength)
}
```

Messages with custom metadata get their own outer metadata object. The `partition` field is
reserved for the shared Fetch snapshot.

## Batch consumption

Pass `batch` to `consume()` to process several messages with a single stream read:

```typescript
const stream = await consumer.consume({
  topics: ['events'],
  batch: 100,
  autocommit: false
})

for await (const batch of stream) {
  await processBatch(batch.messages)
  await batch.commit()
}
```

Each `MessagesBatch` has these properties:

| Property | Description |
| --- | --- |
| `topic`, `partition` | The topic and partition shared by all messages. |
| `messages` | Array of `Message` items. Their `commit()` method is a no-op, even with `autocommit: false`. |
| `firstOffset`, `lastOffset` | Bigint offsets of the first and last delivered messages. |
| `leaderEpoch` | Record batch leader epoch of the last delivered message. |
| `commit()` | With manual commits, commits the offset of the next deliverable message or the end of the partition's fetch response. This includes skipped records and control markers before that boundary. With autocommit, this method is a no-op. |
| `toJSON()` | Returns a JSON-friendly representation with offsets as strings and each message serialized using its own `toJSON()`. |

The batch size is a maximum, not a target. A batch never spans topic-partitions or fetch responses.
The last batch in a response may be shorter and is emitted without waiting for another fetch.
Empty batches are never emitted. `batch: 1` still emits batch objects, but offers no reduction in the number of stream reads.

If the stream is destroyed while processing a response, any batch that has not been pushed is discarded.
These records can be redelivered when consumption restarts from the committed offset.

### Batching across partitions or with a timeout

Use the [`hwp`](https://www.npmjs.com/package/hwp) batch operator on a per-message stream if a batch
needs to span topic-partitions or be released after a timeout:

```typescript
import { batchIterator } from 'hwp'

const stream = await consumer.consume({
  autocommit: false,
  topics: ['events']
})

try {
  for await (const batch of batchIterator(stream[Symbol.asyncIterator](), 100, 1000)) {
    await processBatch(batch)

    const offsets = new Map()
    for (const message of batch) {
      offsets.set(`${message.topic}:${message.partition}`, {
        topic: message.topic,
        partition: message.partition,
        offset: message.offset + 1n,
        leaderEpoch: message.leaderEpoch
      })
    }

    await consumer.commit({ offsets: [...offsets.values()] })
  }
} finally {
  try {
    await stream.close()
  } finally {
    await consumer.close(true)
  }
}
```

The batch is released when it reaches the maximum size or when the timeout expires. Since Kafka offsets are tracked
per topic-partition, commit the highest successfully processed offset plus one for each partition in the batch. If
processing fails before the commit, the uncommitted messages can be delivered again.

The complete runnable example is available in [`examples/batching`](../examples/batching). Run it with:

```bash
KAFKA_BROKER=localhost:9092 node examples/batching/index.ts
```

## Rack-aware fetching

When you set the [`clientRack`](./base.md) option, the consumer sends it as the Fetch request `rack_id` and honors any `preferred_read_replica` the broker returns. Subsequent fetches for that partition route to the preferred replica until the lease expires, the metadata changes, or the preferred fetch fails. This applies to both the `MessagesStream` fetch loop and direct `Consumer.fetch` calls when every requested partition resolves to the same target broker. Otherwise, the original `node` is used as a fallback.

The lease length matches the consumer's `metadataMaxAge`. Cached preferred replicas are also dropped when:

- the broker returns `preferred_read_replica = -1` is treated as "no new hint"; an existing cached value is kept until it expires
- the cached node is no longer in the partition replicas, is offline, or is missing from cluster metadata (also triggers a metadata refresh)
- the partition is no longer assigned to this consumer after a rebalance
- a fetch request fails (the cache is cleared for every partition in the failed request, mirroring the Apache Kafka Java client)

For closest-replica fetching to actually pick a same-rack follower, the cluster must support [KIP-392](https://cwiki.apache.org/confluence/display/KAFKA/KIP-392%3A+Allow+consumers+to+fetch+from+closest+replica) (Apache Kafka 2.4+) and have a replica selector configured (for example, `replica.selector.class=org.apache.kafka.common.replica.RackAwareReplicaSelector`). Without this, the broker will not advertise a preferred replica and the consumer will continue to read from partition leaders.

## Advanced Methods

The consumer manages group participation automatically. Some of the APIs are exposed to allow for advanced uses.

### `fetch<Key, Value, HeaderKey, HeaderValue>(options[, callback])`

Fetches messages directly from a specific node without allocating a stream.

The return value is the raw response from Kafka.

With `FetchIsolationLevels.READ_COMMITTED`, aborted data batches have their `records` arrays emptied, while their batch headers and control batches are retained. Advance the fetch offset using `batch.firstOffset + BigInt(batch.lastOffsetDelta) + 1n`, including for empty and control batches, so that fetching progresses even when a response contains only aborted data.

Options:

| Property       | Type                  | Default   | Description                                                                                                                                                                                                                                                                           |
| -------------- | --------------------- | --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| node           | number                |           | Node to consume data from.                                                                                                                                                                                                                                                            |
| topics         | `FetchRequestTopic[]` |           | Topic and partitions to consume.                                                                                                                                                                                                                                                      |
| minBytes       | `number`              | `1`       | Minimum amount of data the brokers should return. The value might not be respected by Kafka.                                                                                                                                                                                          |
| maxBytes       | `number`              | 50MB      | Maximum amount of data the brokers should return. The value might not be respected by Kafka. This is a key throughput and memory tuning parameter: increase it to allow larger fetch responses and reduce fetch round trips, or decrease it to cap response size and memory pressure. |
| maxWaitTime    | `number`              | 5 seconds | Maximum amount of time in milliseconds the broker will wait before sending a response to a fetch request.                                                                                                                                                                             |
| rawRecords     | `boolean`             | `false`   | Set to `true` for this fetch to return each batch with the unchanged, still-compressed `rawRecords: Buffer`, `recordsCount: number` and `records: []`, without decompressing or decoding records. |
| isolationLevel | `number`              | `1`       | Kind of isolation applied to fetch requests. It can be used to only read producers-committed messages.<br/><br/> The valid values are defined in the `FetchIsolationLevels` enumeration.                                                                                              |

Note that all the partitions must be hosted on the node otherwise the operation will fail.

`rawRecords` is only a `fetch()` option, not a consumer or `consume()` option. Raw and decoded fetches can be used on the same consumer. In raw mode, read-committed filtering does not decode control records or remove aborted payloads from `rawRecords`; callers must handle those records when decoding.

### `commit(options[, callback])`

Commits offsets for consumed messages.

If a commit requires rejoining the group, it is retried only if every requested partition is still assigned to this consumer. Otherwise, the original commit error is returned (`PLT_KFK_PROTOCOL`, or `PLT_KFK_RESPONSE` for aggregated broker errors), without resending any offsets under the new generation.

With the consumer protocol (`groupProtocol: 'consumer'`), a commit rejected with `STALE_MEMBER_EPOCH` is sent again once a heartbeat returns the current member epoch, up to `retries` times and under the same condition.

For commits managed by `MessagesStream.process()`, retries include only partitions that have remained assigned since the original request. A revoked partition stays excluded even if it is assigned back before the retry. If all requested partitions are revoked, the stream skips the retry and reports the original commit error through the `autocommit` event.

The return value is `void`.

Options:

| Property | Type                       | Description                                                                                                             |
| -------- | -------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| offsets  | `CommitOptionsPartition[]` | Offsets to commit. Each offset is an object containing the `topic`, `partition`, `offset` and `leaderEpoch` properties. |

### `listOffsets(options[, callback])`

Lists available offsets for topics.

If the topics list is empty, then it will fetch the offsets of all topics currently consumed by the consumer.

The return value is a map where keys are in the form `$topic:$partition` and values are arrays of offsets (where the position represents the partition).

Options:

| Property       | Type                       | Description                                                                                                                                                                                                                                            |
| -------------- | -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| topics         | `string[]`                 | Topics to check.                                                                                                                                                                                                                                       |
| partition      | `Record<string, number[]>` | Partitions to get for each topic. By default it fetches all the partitions of the topic.                                                                                                                                                               |
| timestamp      | `bigint`                   | Timestamp of the offsets to retrieve.<br/><br/> If it is `-1`, it will return the last available offset; if it is `-2`, it will return the first available offset.<br/><br/> These special values are also defined in the `ListOffsetTimestamps` enum. |
| isolationLevel | `number`                   | Kind of isolation applied to fetch requests. It can be used to only read producers-committed messages.<br/><br/> The valid values are defined in the `FetchIsolationLevels` enumeration.                                                               |

### `listCommittedOffsets(options[, callback])`

Lists offsets committed by the consumer group.

The return value is a map where keys are in the form `$topic:$partition` and values are arrays of offsets (where the position represents the partition).

Options:

| Property | Type       | Description      |
| -------- | ---------- | ---------------- |
| topics   | `string[]` | Topics to check. |

### `getLag(options[, callback])`

Calculates the consumer lag for specified topics.

If the topics list is empty, then it will calculate the lag of all topics currently consumed by the consumer.

The return value is a map where keys are topic names and values are arrays of lag values (where the position represents the partition). A value of `-1n` indicates that the consumer is not assigned to that partition.

If a partition is filtered out via the `partitions` option, then a `-2n` will be returned for that partition.

Options:

| Property   | Type                       | Description                                                                              |
| ---------- | -------------------------- | ---------------------------------------------------------------------------------------- |
| topics     | `string[]`                 | Topics to check lag for.                                                                 |
| partitions | `Record<string, number[]>` | Partitions to get for each topic. By default it fetches all the partitions of the topic. |

### `startLagMonitoring(options, interval)`

Initiates periodic consumer lag monitoring at the specified `interval` in milliseconds.

Consumer lag data is automatically emitted through `consumer:lag` events at each monitoring cycle.

Monitoring continues until explicitly stopped with `stopLagMonitoring` or automatically terminates when the consumer closes.

The `options` parameter accepts the same configuration as `getLag`.

### `stopLagMonitoring()`

Terminates the periodic consumer lag monitoring that was previously activated with `startLagMonitoring`.

### `findGroupCoordinator([callback])`

Finds the coordinator for the consumer group.

The return value is the number of the node acting as a coordinator for the group.

### `joinGroup(options[, callback])`

Joins (and creates if necessary) a consumer group.

It returns the group member ID for this consumer.

This method is no-op for `groupProtocol=consumer`.

Options:

| Property                        | Type                                    | Default                   | Description                                                                                                                                                                                                                                            |
| ------------------------------- | --------------------------------------- | ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| sessionTimeout                  | `number`                                | 1 minute                  | Amount of time in milliseconds to wait for a consumer to send the heartbeat before considering it down.<br/><br/> This is only relevant when Kafka creates a new group.                                                                                |
| rebalanceTimeout                | `number`                                | 2 minutes                 | Amount of time in milliseconds to wait for a consumer to confirm the rebalancing before considering it down.<br/><br/> This is only relevant when Kafka creates a new group.                                                                           |
| heartbeatInterval               | `number`                                | 3 seconds                 | Interval in milliseconds between heartbeats.                                                                                                                                                                                                           |
| heartbeatStallTimeout           | `number`                                | `rebalanceTimeout`        | Amount of time in milliseconds without a successful heartbeat before `consumer:heartbeat:stalled` is emitted once for the stall episode.                                                                                                               |
| protocols                       | `GroupProtocolSubscription[]`           | `roundrobin`, version `1` | Protocols used by this consumer group.<br/><br/> Each protocol must be an object specifying the `name`, `version` and optionally `metadata` properties. Use `{ name: 'cooperative-sticky', version: 3 }` to opt in to KIP-429 cooperative rebalancing. |
| protocolsMetadata               | `GroupProtocolsMetadataCallback`        |                           | Callback used to compute opaque protocol metadata before joining or rejoining a classic consumer group. See [Protocol metadata callback](#protocol-metadata-callback).                                                                                 |
| partitionAssigner               | `GroupPartitionsAssigner`               |                           | Client-side partition assignment strategy for classic groups.                                                                                                                                                                                          |
| partitionAssignerTopicsSelector | `GroupPartitionsAssignerTopicsSelector` |                           | Selects required topic metadata for a custom assigner. See [Custom assignment topic metadata](#custom-assignment-topic-metadata).                                                                                                                      |

### `leaveGroup([force])`

Leaves a consumer group.

If `force` is not `true`, then the method will throw an error if any `MessagesStream` created from this consumer is still active.

The return value is `void`.

This method is no-op for `groupProtocol=consumer`.

## FAQs

### My consumer is not receiving any message when the application restarts

If you use a fixed consumer group ID (or one that is persisted between restarts), you might encounter a rebalance issue if the application is closed without properly shutting down the consumer or issuing a leaveGroup request.

This commonly happens during development (for example, when you terminate the process with Ctrl+C or use a file watcher), or if the application crashes in production.

When the application exits without leaving the group, Kafka still considers the consumer as potentially alive. Upon restarting with the same group ID but a different member ID, Kafka triggers a group rebalance. Since the previous member did not formally leave, Kafka waits for the full session timeout (1 minute by default) to determine whether the old member is still active.

Only after this timeout expires and the member is considered dead will Kafka complete the rebalance and assign partitions to the new instance. During this period, the restarted consumer cannot consume any messages, even if it is the only member in the group.

If you encounter this issue, there are two ways to easily avoid it:

1. If don't really use consumer groups, just use a random consumer group (like [crypto.randomUUID](https://nodejs.org/dist/latest/docs/api/crypto.html#cryptorandomuuidoptions)) as your group ID.
2. If you use consumer groups, manually call `joinGroup`, rather than relying on `consume` to handle it automatically.

### How do blocking operations impact consuming of messages?

Kafka requires consumers to regularly report their status using a dedicated heartbeat API. If a consumer fails to send heartbeats within the configured session timeout, Kafka considers it dead. When this happens, the consumer must rejoin the group, during which time it cannot consume messages. Moreover, all other group members must also rejoin due to the triggered rebalance, resulting in a temporary halt in message consumption across the group.

We've identified three common scenarios that can lead to missed heartbeats while consuming messages:

- Long fetch durations – If the consumer fetches messages with a maxWaitTime that exceeds the sessionTimeout, heartbeats may not be processed—even if they are sent—because the fetch API is blocking. @platformatic/kafka solves this by using separate fetch connections per `MessagesStream`, ensuring that other APIs (such as heartbeats) remain unaffected and allowing parallel fetches across streams.

- Complex asynchronous message processing – When user code performs long or delayed async tasks while handling messages, it may block the driver from sending timely heartbeats. If the client does not decouple fetching from processing, heartbeats can be lost. Solutions like KafkaJS require users to manually send heartbeats during processing, which is error-prone. In contrast, @platformatic/kafka fully decouples message fetching from processing to prevent this issue entirely.

- CPU-intensive operations – In Node.js, blocking the event loop with heavy computations prevents any I/O operations, including heartbeats. If such operations are unavoidable, the recommended solution is to offload them to a separate thread using Node.js Worker Threads.

### How do I handle reconnections when the connections fail or the brokers crash?

By default, `@platformatic/kafka` retries an operation three times with a waiting time of 250 milliseconds (these are the default of the `retries` and `retryDelay` options). This is to ensure that connection error are properly reported to the user. If the operation fails, the `error` event is emitted on the stream. After that, the stream is no longer usable, but the consumer still is (thanks to the internal decoupled architecture) and therefore you just have to invoke `consume` again to obtain a new stream and start processing messages again.

If you instead want it to handle reconnections automatically, you just have to change the values of `retries` to a higher value or `true` to set it to "infinite retries". Also, increase `retryDelay` to at least a second to avoid opening too many TCP connections in short period of time if the broker is down.

`retries` applies to every operation of the client. To keep only the stream going, set `recoverFetchErrors: true`: a fetch which runs out of retries is tried again after `fetchErrorBackoff`, and each failure is reported with the `fetchError` event of the stream.

You can change those values in the `Consumer` constructor (and, similarly, to any other `@platformatic/kafka` client).

### Why does my server rejects my request even if SASL authentication succeeded?

Some Kafka servers (such as those using JWT tokens) may return a successful exit code (0) even when invalid credentials are provided, storing authentication information only in auth bytes rather than the exit code.

In such cases, you can provide the `sasl.authBytesValidator` option to validate authentication information from the auth bytes response rather than relying on the exit code alone.

For JWT tokens we already provide `saslOAuthBearer.jwtValidateAuthenticationBytes`.
