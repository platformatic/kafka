# Admin

Client for administrative operations like creating/deleting topics and managing consumer groups.

The admin inherits from the [`Base`](./base.md) client.

## Constructor

Creates a new admin.

It supports all the constructor options of `Base`.

## Methods

### `listTopics([options[, callback]])`

List all topics available on the cluster.

The return value is a list of available topics.

Options:

| Property           | Type      | Description                                                    |
| ------------------ | --------- | -------------------------------------------------------------- |
| `includeInternals` | `boolean` | Whether to include internal Kafka topics in the returned list. |

### `createTopics(options[, callback])`

Creates one or more topics.

The return value is a list of created topics, each containing `id`, `name`, `partitions`, `replicas` and `configuration` properties.

Options:

| Property      | Type                                     | Description                                                                                                                                                                                                                          |
| ------------- | ---------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `topics`      | `(string \| CreateTopicsTopicOptions)[]` | Topics to create.<br/><br/> A plain string uses the top-level `partitions`, `replicas` and `assignments` as defaults. An object with a `topic` property overrides `partitions`, `replicas` and/or `assignments` for that topic only. |
| `partitions`  | `number`                                 | Default number of partitions for each topic.                                                                                                                                                                                         |
| `replicas`    | `number`                                 | Default number of replicas for each topic.                                                                                                                                                                                           |
| `assignments` | `BrokerAssignment[]`                     | Default assignments of partitions.<br/><br/> Each assignment is an object with `partition` and `brokers` properties.                                                                                                                 |
| `configs`     | `CreateTopicsRequestTopicConfig[]`       | Topic configurations.<br/><br/> Each configuration is an object with `name` and `value` properties.                                                                                                                                  |

### `deleteTopics(options[, callback])`

Deletes one or more topics.

The return value is `void`.

Options:

| Property | Type       | Description       |
| -------- | ---------- | ----------------- |
| `topics` | `string[]` | Topics to delete. |

### `createPartitions(options[, callback])`

Creates additional partitions for existing topics.

The return value is `void`.

Options:

| Property       | Type                             | Description                                                                                            |
| -------------- | -------------------------------- | ------------------------------------------------------------------------------------------------------ |
| `topics`       | `CreatePartitionsRequestTopic[]` | Topics to create partitions for with information about partition count and assignments for each topic. |
| `validateOnly` | `boolean`                        | Whether to only validate the request without applying changes. Defaults to `false`.                    |

### `listGroups(options[, callback])`

Lists consumer groups.

The return value is a list of groups, each containing the `id`, `state`, `groupType` and `protocolType` properties.

> [!IMPORTANT]
> The `state` values reported by `listGroups` and `describeGroups` are the values Kafka puts on the
> wire, which are written in Pascal case: `PreparingRebalance`, `CompletingRebalance`, `Stable`,
> `Dead`, `Empty`, plus `Unknown`, `Assigning`, `Reconciling` and `NotReady`. They are listed in the
> `ConsumerGroupStates` enumeration.
>
> Earlier releases upper cased these values, which produced `PREPARINGREBALANCE` and
> `COMPLETINGREBALANCE` — values that matched neither the enumeration nor anything Kafka defines.
> Code comparing against `'STABLE'`, `'DEAD'` or `'EMPTY'` needs to be updated to `'Stable'`,
> `'Dead'` and `'Empty'`.

Options:

| Property | Type                   | Description                                                                                                     |
| -------- | ---------------------- | --------------------------------------------------------------------------------------------------------------- |
| states   | `ConsumerGroupState[]` | States of the groups to return.<br/><br/>The valid values are defined in the `ConsumerGroupStates` enumeration. The constant names of Kafka's Java `ConsumerGroupState` enumeration, listed in `KafkaConsumerGroupStates`, are also accepted and translated. |
| types    | `string[]`             | Types of the groups to return.<br/><br/>Default is `['consumer']`.                                              |

Share groups are listed with `types: ['share']`.

### `describeGroups(options[, callback])`

Gets detailed information about consumer groups.

The return value is a map where keys are group names and values are the detailed group information.

Every member retains its identity even if its consumer protocol payloads are malformed. Subscription metadata and
assignments are decoded independently: valid fields remain available, while failed fields are undefined and have an
optional `metadataError` or `assignmentError` with code `PLT_KFK_UNSUPPORTED_FORMAT`. The group's `error` contains the
first decoding error, and processing continues for all members and groups.

Empty subscription metadata leaves `metadata` undefined without an error. An empty consumer assignment produces an
empty `assignments` map, including when subscription metadata is empty. Non-consumer protocol payloads are not decoded.

Options:

| Property                      | Type       | Description                                                                                 |
| ----------------------------- | ---------- | ------------------------------------------------------------------------------------------- |
| groups                        | `string[]` | Groups to describe.                                                                         |
| `includeAuthorizedOperations` | `boolean`  | Whether to include authorisation information in the response.<br/><br/> Default is `false`. |

### `describeShareGroups(options[, callback])`

Gets detailed information about share groups ([KIP-932](https://cwiki.apache.org/confluence/display/KAFKA/KIP-932%3A+Queues+for+Kafka)), which need Apache Kafka 4.2 or later.

The return value is a map where keys are group names and values contain the `id`, `state`, `groupEpoch`, `assignmentEpoch`, `assignor`, `members` and `authorizedOperations` properties. Each member has its `id`, `rackId`, `memberEpoch`, `clientId`, `clientHost`, `subscribedTopics` and `assignments`, a map where keys are topic names and values contain the `topic` and its `partitions`.

If one of the groups does not exist or is not a share group, the operation fails. The `ResponseError` of the broker still has the description of the other groups in its `response`.

Options:

| Property                      | Type       | Description                                                                                 |
| ----------------------------- | ---------- | ------------------------------------------------------------------------------------------- |
| groups                        | `string[]` | Groups to describe.                                                                         |
| `includeAuthorizedOperations` | `boolean`  | Whether to include authorisation information in the response.<br/><br/> Default is `false`. |

### `deleteGroups(options[, callback])`

Deletes one or more consumer groups. It deletes share groups too.

The return value is `void`.

Options:

| Property | Type       | Description       |
| -------- | ---------- | ----------------- |
| groups   | `string[]` | Groups to delete. |

### `removeMembersFromConsumerGroup(options[, callback])`

Removes members from a consumer group.

The return value is `void`.

Options:

| Property | Type                                  | Description                                                                                                                                                               |
| -------- | ------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| groupId  | `string`                              | The consumer group ID.                                                                                                                                                    |
| members  | `(string \| MemberRemoval)[] \| null` | Array of member IDs to remove (as strings), or an array of `MemberRemoval` objects with `memberId` and optional `reason`, or `null` to remove all members from the group. |

### `describeClientQuotas(options[, callback])`

Gets detailed information about client quotas.

The return value is an object specifying quotas for the requested user/client combination.

Options:

| Property   | Type                                     | Description                                                                                             |
| ---------- | ---------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| components | `DescribeClientQuotasRequestComponent[]` | Array of components specifying the entity types and match criteria for which to describe client quotas. |
| strict     | `boolean`                                | Whether to use strict matching for components. Defaults to `false`.                                     |

### `alterClientQuotas(options[, callback])`

Alters client quotas for specified entities.

The return value is a list of entities for which quotas have been changed.

Options:

| Property     | Type                              | Description                                                                         |
| ------------ | --------------------------------- | ----------------------------------------------------------------------------------- |
| entries      | `AlterClientQuotasRequestEntry[]` | Array of entries specifying the entities and quotas to change.                      |
| validateOnly | `boolean`                         | Whether to only validate the request without applying changes. Defaults to `false`. |

### `createAcls(options[, callback])`

Creates Access Control List (ACL) entries to define permissions for Kafka resources.

The return value is `void`.

Options:

| Property  | Type    | Description                     |
| --------- | ------- | ------------------------------- |
| creations | `Acl[]` | Array of ACL entries to create. |

### `describeAcls(options[, callback])`

Describes existing Access Control List (ACL) entries that match the specified filter criteria.

The return value is an array of resources with their associated ACL entries.

Options:

| Property | Type        | Description                               |
| -------- | ----------- | ----------------------------------------- |
| filter   | `AclFilter` | Filter criteria for matching ACL entries. |

The filter contains the same properties as ACL entries, but `resourceName`, `principal`, and `host` can be `null` to match any value.

### `deleteAcls(options[, callback])`

Deletes Access Control List (ACL) entries that match the specified filter criteria.

The return value is an array of deleted ACL entries.

Options:

| Property | Type          | Description                                         |
| -------- | ------------- | --------------------------------------------------- |
| filters  | `AclFilter[]` | Array of filter criteria for ACL entries to delete. |

### `describeLogDirs(options[, callback])`

Describes log directories for specified topics across all brokers.

The return value is an array of broker log directory descriptions, each containing information one broker's log directories.

Options:

| Property | Type                            | Description                                                                      |
| -------- | ------------------------------- | -------------------------------------------------------------------------------- |
| topics   | `DescribeLogDirsRequestTopic[]` | Array of topics specifying the topics and partitions for which to describe logs. |

### `listConsumerGroupOffsets(options[, callback])`

Lists committed offsets for consumer groups.

The return value is an array of groups with information about committed offsets per partition per topic.

Options:

| Property      | Type                        | Description                                                                 |
| ------------- | --------------------------- | --------------------------------------------------------------------------- |
| groups        | `OffsetFetchRequestGroup[]` | Array of groups specifying the groups and topics for which to list offsets. |
| requireStable | `boolean`                   | Whether to require stable offsets.                                          |

### `alterConsumerGroupOffsets(options[, callback])`

Alters committed offsets for a consumer group. Note, that the consumer group must be empty to succeed.

The return value is `void`.

Options:

| Property | Type                               | Description                                                  |
| -------- | ---------------------------------- | ------------------------------------------------------------ |
| groupId  | `string`                           | The consumer group ID for which to alter offsets.            |
| topics   | `AlterConsumerGroupOffsetsTopic[]` | Array of topics with partitions and their new offset values. |

### `deleteConsumerGroupOffsets(options[, callback])`

Deletes committed offsets for specific topics of a consumer group.

The return value is an array of topic partitions indicating which offsets were deleted.

Options:

| Property | Type                                             | Description                                                 |
| -------- | ------------------------------------------------ | ----------------------------------------------------------- |
| groupId  | `string`                                         | The consumer group ID from which to delete offsets.         |
| topics   | `{ name: string, partitionIndexes: number[] }[]` | Array of topics and partitions for which to delete offsets. |

### `listShareGroupOffsets(options[, callback])`

Lists the start offsets of share groups. Every record before the start offset of a partition has been acknowledged or archived. It needs Apache Kafka 4.1 or later.

The return value is an array of groups, with their topics and, for each partition, its `partitionIndex`, `startOffset`, `leaderEpoch` and `lag`. The start offset is `-1` for a partition without one. The lag is `-1` when the broker does not know it, which is always the case before Apache Kafka 4.2. A group without offsets, including one which does not exist, has no topics.

Options:

| Property | Type                                                                                                 | Description                                                             |
| -------- | ---------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------- |
| groups   | `(string \| { groupId: string, topics?: { name: string, partitionIndexes: number[] }[] \| null })[]` | Groups to list. Without topics, all the topics of the group are listed. |

### `alterShareGroupOffsets(options[, callback])`

Sets the start offsets of a share group, which then delivers the records from there. The group must have no members, and it is created when it does not exist. It needs Apache Kafka 4.1 or later.

The return value is `void`.

Options:

| Property | Type                               | Description                                                  |
| -------- | ---------------------------------- | ------------------------------------------------------------ |
| groupId  | `string`                           | The share group ID for which to alter offsets.               |
| topics   | `AlterConsumerGroupOffsetsTopic[]` | Array of topics with partitions and their new start offsets. |

### `deleteShareGroupOffsets(options[, callback])`

Deletes the start offsets of a share group for whole topics. The group must have no members. It needs Apache Kafka 4.1 or later.

The return value is `void`.

Options:

| Property | Type       | Description                                      |
| -------- | ---------- | ------------------------------------------------ |
| groupId  | `string`   | The share group ID from which to delete offsets. |
| topics   | `string[]` | Topics for which to delete offsets.              |

### `deleteRecords(options[, callback])`

Deletes records up to (but not including) the provided offset for each topic partition.

The return value is an array of topics with per-partition low watermarks after deletion (`{ partition, lowWatermark }`).

Options:

| Property | Type                                                                      | Description                                                           |
| -------- | ------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| topics   | `{ name: string, partitions: { partition: number, offset: bigint }[] }[]` | Array of topics and partition offset targets to delete records up to. |

### `describeConfigs(options[, callback])`

Describes configuration parameters for specified resources.

The return value is an array of resource configurations, each containing the resource type, name, and configuration entries.

Options:

| Property             | Type                               | Description                                                                                |
| -------------------- | ---------------------------------- | ------------------------------------------------------------------------------------------ |
| resources            | `DescribeConfigsRequestResource[]` | Array of resources specifying the resource type, name, and configuration keys to describe. |
| includeSynonyms      | `boolean`                          | Whether to include configuration synonyms in the response. Defaults to `false`.            |
| includeDocumentation | `boolean`                          | Whether to include configuration documentation in the response. Defaults to `false`.       |

### `alterConfigs(options[, callback])`

Alters configuration parameters for specified resources.

The return value is `void`.

Options:

| Property     | Type                            | Description                                                                          |
| ------------ | ------------------------------- | ------------------------------------------------------------------------------------ |
| resources    | `AlterConfigsRequestResource[]` | Array of resources specifying the resource type, name, and configurations to change. |
| validateOnly | `boolean`                       | Whether to only validate the request without applying changes. Defaults to `false`.  |

### `incrementalAlterConfigs(options[, callback])`

Incrementally alters configuration parameters for specified resources using specific operations (Set, delete, append, subract).

The return value is `void`.

Options:

| Property     | Type                                       | Description                                                                            |
| ------------ | ------------------------------------------ | -------------------------------------------------------------------------------------- |
| resources    | `IncrementalAlterConfigsRequestResource[]` | Array of resources specifying the resource type, name, and incremental configurations. |
| validateOnly | `boolean`                                  | Whether to only validate the request without applying changes. Defaults to `false`.    |

### `listOffsets(options[, callback])`

Lists offsets for specified topic partitions.

The return value is an array of topics, each containing partition offset information including the offset, timestamp, partition index, and leader epoch.

Options:

| Property       | Type                            | Description                                                                                                                                                                     |
| -------------- | ------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| topics         | `TopicOffsetRequest[]`          | Array of topics with their partitions to query offsets for. Each topic has `name` and `partitions` (array of `{ partitionIndex, timestamp }`).                                  |
| isolationLevel | `FetchIsolationLevel` \| `null` | Isolation level for reading offsets. Valid values are `FetchIsolationLevels.READ_UNCOMMITTED` (0) or `FetchIsolationLevels.READ_COMMITTED` (1). Defaults to `READ_UNCOMMITTED`. |

### `close([callback])`

Closes the admin and all its connections.

The return value is `void`.
