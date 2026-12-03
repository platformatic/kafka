# Supported APIs

The version ranges below are implemented message codec versions, not supported broker-version ranges. Broker compatibility is limited to [Apache Kafka 3.5.0 through 4.2.0](../../README.md#supported-kafka-version).

## Producer API

| Name               | ID  | Version |
| ------------------ | --- | ------- |
| Metadata           | 3   | 0-12    |
| ApiVersions        | 18  | 0-4     |
| Produce            | 0   | 3-11    |
| FindCoordinator    | 10  | 0-6     |
| InitProducerId     | 22  | 0-5     |
| AddPartitionsToTxn | 24  | 0-5     |
| AddOffsetsToTxn    | 25  | 0-4     |
| EndTxn             | 26  | 0-4     |
| TxnOffsetCommit    | 28  | 0-4     |

> Produce v0-v2 use the legacy MessageSet format. This client supports Record Batches, which were introduced by Produce v3, so v3 is the minimum supported Produce version.

## Consumer API

| Name                   | ID  | Version |
| ---------------------- | --- | ------- |
| Fetch                  | 1   | 4-17    |
| ListOffsets            | 2   | 0-9     |
| OffsetCommit           | 8   | 0-9     |
| OffsetFetch            | 9   | 0-9     |
| OffsetForLeaderEpoch   | 23  | 0-4     |
| JoinGroup              | 11  | 0-9     |
| Heartbeat              | 12  | 0-4     |
| LeaveGroup             | 13  | 0-5     |
| SyncGroup              | 14  | 0-5     |
| ConsumerGroupHeartbeat | 68  | 0-1     |
| ShareGroupHeartbeat    | 76  | 1       |
| ShareFetch             | 78  | 1-2     |
| ShareAcknowledge       | 79  | 1-2     |

> Fetch v0-v3 use the legacy MessageSet format. This client supports Record Batches, which were introduced by Fetch v4, so v4 is the minimum supported Fetch version.

## Admin API

| Name                         | ID  | Version |
| ---------------------------- | --- | ------- |
| DescribeGroups               | 15  | 0-5     |
| ListGroups                   | 16  | 0-5     |
| CreateTopics                 | 19  | 0-7     |
| DeleteTopics                 | 20  | 0-6     |
| DeleteRecords                | 21  | 0-2     |
| DescribeAcls                 | 29  | 0-3     |
| CreateAcls                   | 30  | 0-3     |
| DeleteAcls                   | 31  | 0-3     |
| DescribeConfigs              | 32  | 0-4     |
| AlterConfigs                 | 33  | 0-2     |
| AlterReplicaLogDirs          | 34  | 0-2     |
| DescribeLogDirs              | 35  | 0-4     |
| CreatePartitions             | 37  | 0-3     |
| CreateDelegationToken        | 38  | 0-3     |
| RenewDelegationToken         | 39  | 0-2     |
| ExpireDelegationToken        | 40  | 0-2     |
| DescribeDelegationToken      | 41  | 0-3     |
| DeleteGroups                 | 42  | 0-2     |
| IncrementalAlterConfigs      | 44  | 0-1     |
| AlterPartitionReassignments  | 45  | 0-1     |
| ListPartitionReassignments   | 46  | 0       |
| OffsetDelete                 | 47  | 0       |
| DescribeClientQuotas         | 48  | 0-1     |
| AlterClientQuotas            | 49  | 0-1     |
| DescribeUserScramCredentials | 50  | 0       |
| AlterUserScramCredentials    | 51  | 0       |
| DescribeQuorum               | 55  | 0-2     |
| AlterPartition               | 56  | 0-3     |
| UpdateFeatures               | 57  | 0-1     |
| Envelope                     | 58  | 0       |
| DescribeCluster              | 60  | 0-1     |
| DescribeProducers            | 61  | 0       |
| UnregisterBroker             | 64  | 0       |
| DescribeTransactions         | 65  | 0       |
| ListTransactions             | 66  | 0-2     |
| ConsumerGroupDescribe        | 69  | 0       |
| DescribeTopicPartitions      | 75  | 0       |
| ShareGroupDescribe           | 77  | 1       |
| DescribeShareGroupOffsets    | 90  | 0-1     |
| AlterShareGroupOffsets       | 91  | 0       |
| DeleteShareGroupOffsets      | 92  | 0       |

## Miscellaneous

| Section   | Name                       | ID  | Version |
| --------- | -------------------------- | --- | ------- |
| Telemetry | GetTelemetrySubscriptions  | 71  | 0       |
| Telemetry | PushTelemetry              | 72  | 0       |
| Telemetry | ListClientMetricsResources | 74  | 0       |
| SASL      | SaslHandshake              | 17  | 0-1     |
| SASL      | SaslAuthenticate           | 36  | 0-2     |

> The standalone SaslHandshake codec supports v0-v1, but connections use v1 only: v0 signals the pre-1.0 flow, where SASL tokens are written raw on the wire rather than wrapped in SaslAuthenticate requests, which is intentionally unsupported.
>
> SaslAuthenticate is negotiated per connection across v0-v2, so SASL works from Apache Kafka 1.1.0 onwards.

# Integration coverage

Every codec above is covered by a protocol test, which parses bytes the test itself wrote. The
`test/integration/*.compat-test.ts` suites additionally exercise them against a real broker by
pinning the negotiated version (`pinApiVersions` in `test/helpers/api-versions.ts`), because the
client otherwise always selects the newest version a broker advertises and the legacy codecs are
never sent or parsed.

Two groups are not covered that way, deliberately:

| Codecs                                 | Why                                                                                                                                                          |
| -------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `AlterPartition` v0-v3                 | Broker to controller API. No client sends it, nothing in this package uses it, and Kafka 4.x does not advertise it to clients, so it cannot be driven at all. |
| Delegation token v0 (APIs 38-41)       | Covered by the Apache Kafka 1.1.0 stack only: every later broker advertises a minimum of v1.                                                                  |

Delegation tokens v1 and above need a broker secret key, which `docker-compose.yml` cannot set
unconditionally: KRaft only gained delegation token support in Apache Kafka 3.6 (KIP-900), and on
3.5 a broker configured with one refuses to start. Enable them explicitly where they are supported:

```
docker compose -f docker-compose.yml -f docker-compose.delegation-tokens.yml up -d --wait
```

The delegation token sweeps skip themselves, with a diagnostic, on brokers without the feature.

Versions below a broker's advertised floor are skipped with a diagnostic rather than silently
passing. The floors moved in Kafka 4.0 (KIP-896), so the oldest and newest brokers in the matrix
cover different ends of the range: `Fetch` starts at v0 on Confluent 7.5.0 and at v4 on 8.2.0.

`docker-compose.legacy.yml` provides Apache Kafka 1.1.0, the oldest broker this package claims to
support, and CI runs the sweeps against it. It is pre-KRaft, so it brings its own ZooKeeper:

```
docker compose -f docker-compose.legacy.yml up -d --wait
npm run test:compat
```

The whole suite runs there, including SASL and the delegation tokens which depend on it. That broker
is also the only one which accepts delegation token v0, since every later one advertises a minimum
of v1.

Two behaviours differ enough on that broker to be worth knowing when writing sweeps:

- `createTopics` must be given an explicit partition count and replication factor. Omitting them
  makes the client send -1, meaning "use the broker default", which is KIP-464 and only understood
  from Apache Kafka 2.4. Older brokers answer `INVALID_PARTITIONS` or `INVALID_REPLICATION_FACTOR`.
- `OffsetCommit` and `OffsetFetch` v0 read and write offsets in ZooKeeper while v1 and above use the
  group coordinator, so the two cannot be mixed on a broker old enough to still accept v0.

Nothing between Apache Kafka 1.1.0 and 3.5.0 is exercised. Kafka 2.4 (flexible versions, KIP-482)
and 2.8 (topic IDs, KIP-516) are the next most valuable additions, being where the wire format
changes shape.

# Unsupported APIs

This is a non-exhaustive list of broker-only APIs outside this client's scope. Other Apache Kafka APIs may be unsupported or not exposed by the public client API.

## Broker API (Out of Scope)

| Name                 | ID  |
| -------------------- | --- |
| LeaderAndIsr         | 4   |
| StopReplica          | 5   |
| UpdateMetadata       | 6   |
| ControlledShutdown   | 7   |
| WriteTxnMarkers      | 27  |
| ElectLeaders         | 43  |
| AllocateProducerIds  | 67  |
| AddRaftVoter         | 80  |
| RemoveRaftVoter      | 81  |
