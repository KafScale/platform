<!--
Copyright 2025 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
This project is supported and financed by Scalytics, Inc. (www.scalytics.io).

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Kafka Protocol Support

Kafscale implements a focused subset of the Kafka protocol. Versions below reflect what the broker advertises in ApiVersions today.

## Topic identity

Following [KIP-516](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/127406437/KIP-516%2BTopic%2BIdentifiers), new topics receive a random version 4 UUID, persisted atomically with the topic
metadata in etcd. The ID survives broker restarts, metadata refresh, partition
expansion and operator reconciliation. Deleting and recreating the same topic
name assigns a new ID; Metadata and Fetch requests using its old ID receive
`UNKNOWN_TOPIC_ID`.

The operator preserves stored IDs and tracks the Kubernetes topic resource UID
in the same snapshot. A replacement resource with a different UID receives a new
topic ID. Concurrent creators retain the ID from the winning snapshot write.
Existing topics retain their stored IDs after upgrade. Older snapshots without
an explicit ID retain the legacy name-derived ID; new creations never use that
fallback. In standalone memory mode, IDs last for the lifetime of that store;
restart persistence requires etcd.

## Supported

| API Key | Name | Version | Notes |
|---------|------|---------|-------|
| 0 | Produce | 0-9 | Core produce path |
| 1 | Fetch | 4-13 | Both isolation levels for nontransactional records; request-wide MaxWait and MinBytes |
| 2 | ListOffsets | 0-4 | Required for consumers |
| 3 | Metadata | 0-12 | Topic/broker discovery |
| 8 | OffsetCommit | 1-3 | Consumer group tracking |
| 9 | OffsetFetch | 1-5 | Consumer group tracking |
| 10 | FindCoordinator | 0-3 | Group coordinator lookup |
| 11 | JoinGroup | 0-4 | Consumer group membership |
| 12 | Heartbeat | 0-4 | Consumer liveness |
| 13 | LeaveGroup | 0-4 | Graceful consumer shutdown |
| 14 | SyncGroup | 0-4 | Partition assignment |
| 15 | DescribeGroups | 0-5 | Ops visibility |
| 16 | ListGroups | 0-5 | Ops visibility (wide range for older admin clients) |
| 18 | ApiVersions | 0-4 | Client capability negotiation |
| 19 | CreateTopics | 0-7 | Topic management; default counts v4+, resolved settings v5+, topic IDs v7 |
| 20 | DeleteTopics | 0-2 | Topic management |
| 22 | InitProducerId | 0-4 | Nontransactional idempotent producers; fresh ID, epoch 0 |
| 23 | OffsetForLeaderEpoch | 3 | Safe consumer recovery |
| 29 | DescribeAcls | 0-3 | Read-only view of broker ACLs, see [Listing ACLs with Kafka tools](security.md#listing-acls-with-kafka-tools) |
| 32 | DescribeConfigs | 4 | Read topic/broker config |
| 33 | AlterConfigs | 1 | Runtime config changes (whitelist) |
| 37 | CreatePartitions | 0-3 | Scale partitions |
| 42 | DeleteGroups | 0-2 | Consumer group cleanup |
| 44 | IncrementalAlterConfigs | 0-1 | Topic config changes, see [Changing topic configs](#changing-topic-configs) |

### Produce and Fetch responses

Produce responses return `LogAppendTime` `-1`, as Kafka does for CreateTime
topics, so clients keep the producer timestamps. From v5 they also return the
log start offset of the partition: the first offset of the oldest segment the
broker has loaded, which is the offset an earliest `ListOffsets` lookup
returns, or `0` for a partition without segments. Fetch returns the same log
start offset, and `-1` for a partition that returned an error. Segments that S3
lifecycle rules expire after the broker loaded the partition still count until
the partition is loaded again.

When the Kubernetes proxy cannot get an answer from the broker for a Produce,
it builds the error response itself, in the layout of the request version. A
broker the proxy cannot reach, before anything was sent, gives
`NOT_LEADER_OR_FOLLOWER` (6), so clients refresh metadata and retry. Any other
failure once a connection to the broker was open gives `REQUEST_TIMED_OUT` (7),
because the records may already be stored. That covers a broker that drops the
connection after the request was sent, a failed write to a pooled connection,
and a response that cannot be parsed or has the wrong correlation ID. Clients
retry, and idempotent producers have the retry deduplicated. A proxy that is not
ready yet answers every Produce with `REQUEST_TIMED_OUT` as well. All of these
carry base offset, log append time and log start offset `-1` and no leader hint.

Fetch errors the proxy builds, when it is not ready or cannot get an answer from
a broker, always use `NOT_LEADER_OR_FOLLOWER` and never `REQUEST_TIMED_OUT`: the
Java consumer throws an `IllegalStateException` from `poll()` when a fetch
partition carries code 7, while it, librdkafka and franz-go all refresh metadata
and retry on code 6. The same holds for the broker when its metadata store is
unavailable, the wait for new offsets is cancelled, or a storage request fails
while S3 health is degraded. Degraded health alone does not reject Produce or
Fetch. While S3 is unavailable the broker uses `KAFKA_STORAGE_ERROR` (56) on Fetch,
which those clients also retry. Broker and proxy Fetch errors encode empty,
non-null record sets, avoiding librdkafka's `invalid MessageSetSize -1` failure.
Proxy-built partitions carry high watermark and offsets `-1` and no leader,
diverging epoch, snapshot or preferred replica hint.

### Creating topics with the Apache Kafka CLI

KafScale supports CreateTopics v0 through v7 on brokers and proxies. With v4+
clients, omitted counts (`-1`) resolve to `KAFSCALE_AUTO_CREATE_PARTITIONS`
(default 1; nonpositive values fall back to 1) and replication factor 1.
Explicit creation uses these defaults even when automatic topic creation is
disabled. S3 provides durability; metadata reports one broker replica per
partition.

```bash
kafka-topics.sh --bootstrap-server 127.0.0.1:9093 --create --topic orders
```

Explicit counts continue to work, including with legacy v0-v3 clients:

```bash
kafka-topics.sh --bootstrap-server 127.0.0.1:9093 --create --topic orders \
  --partitions 3 --replication-factor 1
```

Responses include resolved partition counts, replication factor, and from v5
the same topic configs and sources that `DescribeConfigs` returns for the new
topic, plus the created topic ID in v7. `validateOnly`
resolves and validates defaults without creating a topic or allocating an ID.
A denied config read permission uses the separate topic config error field; a
successful creation remains successful.

Topic configs at creation:

- Stored: `retention.ms`, `retention.bytes` and `segment.bytes`, with the same
  validation as `AlterConfigs`. CreateTopics and `AlterConfigs` both require
  `segment.bytes` to be between 14 and 2147483647, as in Kafka. Topic metadata
  and overrides commit together.
- Accepted and ignored: `cleanup.policy=delete`, `compression.type=producer`,
  `message.timestamp.type=CreateTime` and `min.insync.replicas` set to an
  integer of at least 1. They match what KafScale already does, so they are
  not stored. The response lists their fixed values. `AlterConfigs` still
  rejects them; `IncrementalAlterConfigs` accepts them the same way.
- Rejected with `INVALID_CONFIG`: `cleanup.policy` with `compact`, including
  `compact,delete`, because KafScale has no log compaction;
  `message.timestamp.type=LogAppendTime`; `compression.type` other than
  `producer`, because brokers store batches as the producer compressed them;
  any other config; invalid values;
  a config set twice. Manual replica assignments return
  `INVALID_REPLICA_ASSIGNMENT`.

Kafka Streams repartition topics are created with `cleanup.policy=delete`,
`segment.bytes=52428800`, `retention.ms=-1` and
`message.timestamp.type=CreateTime`, so Streams can create them. Streams then
purges them with `DeleteRecords`, which KafScale does not support. Streams logs
the failed purge and keeps running. Repartition data stays until the topic is
deleted or an S3 lifecycle rule expires it. Streams changelog topics, the Kafka
Connect config, offset and status topics and the Schema Registry `_schemas`
topic are created with `cleanup.policy=compact`. Those creates still fail, so
stateful Streams applications, Kafka Connect and Schema Registry cannot create
their internal topics on KafScale.

The replication factor may be from 1 up to the number of registered brokers,
or -1 for the default from v4. KafScale keeps one copy of each partition in S3,
so it stores and reports a replication factor of 1. A larger replication
factor, or any create when no broker is registered, returns
`INVALID_REPLICATION_FACTOR` with the same message for real and `validateOnly`
requests. Every occurrence of a duplicated topic name returns `INVALID_REQUEST`
without creating that topic.

A positive request timeout bounds metadata operations and returns
`REQUEST_TIMED_OUT` when it expires. As in Kafka, zero or a negative value
creates the topic without a request deadline.

Proxies intersect CreateTopics support with every available broker during
ApiVersions negotiation. Mixed v2/v7 broker deployments therefore advertise v2
until all backends support newer versions. The first ApiVersions request after
the proxy starts waits for the first probe, up to 5 seconds. Concurrent first
requests share that probe. The proxy caches the result for
`KAFSCALE_PROXY_BACKEND_CACHE_TTL_SEC` (default 60 seconds) and refreshes it in
the background, so later ApiVersions requests do not wait. If any broker cannot
be probed, the proxy keeps the last version it read and retries after
`KAFSCALE_PROXY_BACKEND_BACKOFF_MS`. With no successful probe yet, or after five
cache periods without one, it advertises CreateTopics v0 to v2, which every
KafScale broker supports. A broker that does not list CreateTopics at all
removes CreateTopics from the response.

A broker with a fresh metadata store starts with no topics. Application topics,
including `orders`, must be explicitly created or auto-created through a permitted
Kafka request. Existing persisted topics are loaded on restart.

Metadata v4 and later respect `AllowAutoTopicCreation`: an unknown topic returns
`UNKNOWN_TOPIC_OR_PARTITION` without creating it when the flag is false. Creation
requires both the flag and `KAFSCALE_AUTO_CREATE_TOPICS=true`. Metadata v0 to v3
have no client flag and use the broker setting.

`ListOffsets` does not auto-create topics, regardless of the broker's auto-create
setting. Earliest and latest lookups return `UNKNOWN_TOPIC_OR_PARTITION` for
missing topics or partitions. Deadline/cancellation errors return
`REQUEST_TIMED_OUT`. An earliest lookup that cannot load the partition from S3
returns `KAFKA_STORAGE_ERROR` on every version, as Kafka does. Other failures
return `UNKNOWN_SERVER_ERROR`. Failed lookups
emit warning logs with topic, partition, requested timestamp, error code, and cause.

Timestamp lookups (`ListOffsets` timestamp >= 0) return the earliest offset
whose record timestamp is at least the requested time, with the actual record
timestamp. No match returns offset and timestamp `-1` (an empty offset array in
v0). Lookups use the same visibility boundary as Fetch: with the default
`KAFSCALE_PRODUCE_SYNC_FLUSH=true`, an unflushed acks=0 tail is excluded. When
sync flush is disabled, read-uncommitted lookups and latest offsets include the
buffered tail; read-committed requests remain bounded by durable offsets.
Earliest (`-2`) and latest (`-1`) responses use timestamp `-1`. Other negative
timestamp selectors return `INVALID_REQUEST`.

Buffered records are flushed to S3 after `KAFSCALE_FLUSH_INTERVAL_MS` (default
500) even when no later write arrives, so an acks=0 tail becomes readable within
one interval. When a flush fails, the retry waits twice as long each time, up to
30 seconds. A value of zero or less for `KAFSCALE_FLUSH_INTERVAL_MS` is replaced
by the default and logged as a warning, because without the interval a buffered
tail would never be flushed. Before a partition is handed to another broker, the broker flushes its buffered
tail while it still holds the lease. A failed flush is retried up to 3 times with
a growing delay, and all attempts together must finish within 10 seconds. If
every attempt fails or the time runs out, the broker logs an error, adds one to
`kafscale_broker_handover_flush_failures_total`, and releases the partition. A
handover that is still running when shutdown starts is cancelled. It does not
release the partition, so the broker keeps the lease and the log, the shutdown
flush writes the buffered records under that lease, and releasing the leases
comes last. The rebalance loop stops handing over partitions.

On a graceful shutdown the broker stops accepting connections, waits up to 5
seconds for requests that are already running, flushes all buffered partitions in
parallel (8 at a time), and then releases its leases. The flush has
`KAFSCALE_SHUTDOWN_FLUSH_TIMEOUT_SECONDS` (default 20) to finish, and one error
line reports how many partitions failed. The flush stops waiting for a partition
that is still busy when the budget ends and counts it as failed, so the broker
always moves on to releasing its leases within the budget. The operator sets
`terminationGracePeriodSeconds` on the broker StatefulSet to 60 by default, so
Kubernetes does not kill the pod mid-flush, and passes the grace period minus 30
seconds to brokers as the flush budget. Change it with the chart value
`operator.brokerTerminationGracePeriodSeconds` or the operator variable
`KAFSCALE_OPERATOR_BROKER_TERMINATION_GRACE_SECONDS`. A crash or kill before the
flush loses the buffered records. Produce requests that start after the shutdown
begins are answered with `NOT_LEADER_OR_FOLLOWER` without taking a new partition lease. A produce request that was
already running and takes longer than the 5 second wait can still buffer a record
after that partition was flushed, and with `KAFSCALE_PRODUCE_SYNC_FLUSH=false` that
record can be lost on release.

A sparse time index is persisted in each S3 `.index` object. Its cumulative
maxima are computed from record timestamps, including compressed records.
Producer-supplied timestamp-type flags and maxima are normalized to CreateTime
using the timestamps encoded in the records.
`KAFSCALE_TIME_INDEX_INTERVAL_BATCHES` controls density (default 128; nonpositive
values use that default). A lookup skips older segments, finds a candidate
window, and scans that window with one range GET. Buffered records are scanned
locally. New segments persist verified batch timestamp maxima and protect the
verification flag with a header checksum. Restore rebuilds the sparse index
from these headers during its existing segment validation pass, without
another index GET or record decompression. Legacy segments rebuild timestamp
maxima from records. Recovery never rewrites immutable objects. Interval
changes affect newly written index objects; existing objects retain their
original density. In-memory indexes use the current interval when rebuilt on
restore. Legacy offset-index readers ignore the optional time-index trailer.
See the
[storage format](../kafscale-spec.md#index-file-format).

`DescribeConfigs` for a topic returns these keys. With `IncludeSynonyms`, each
key lists a topic override first, when there is one, then its default. With
`IncludeDocumentation`, each key carries the note shown here.

| Key | Value | Read-only | Notes |
|-----|-------|-----------|-------|
| `cleanup.policy` | `delete` | Yes | No log compaction. Brokers do not expire segments; S3 lifecycle rules do. |
| `compression.type` | `producer` | Yes | Batches are stored as the producer compressed them. CreateTopics accepts only `producer`. The SQL and Iceberg processors decode gzip, snappy, lz4 and zstd batches. |
| `message.timestamp.type` | `CreateTime` | Yes | Producer timestamps are kept. |
| `min.insync.replicas` | `1` | Yes | One copy of each partition in S3. |
| `retention.bytes` | stored value, default `-1` | No | Stored only. Brokers do not delete records by size. |
| `retention.ms` | stored value, default `-1` | No | Stored only. Brokers do not delete records by age. |
| `segment.bytes` | stored value, default `kafscale.segment.bytes` | No | Stored only. Brokers cut segments at `kafscale.segment.bytes` or `kafscale.flush.interval.ms`. |

Read-only keys report `DEFAULT_CONFIG`. The stored keys report
`DYNAMIC_TOPIC_CONFIG` when the topic has an override and `DEFAULT_CONFIG`
otherwise. `AlterConfigs` accepts only the three stored keys. Keys that KafScale
does not have, such as `max.message.bytes`, are not returned, so
`kafka-configs.sh --describe --entity-type topics --entity-name <topic> --all`
lists exactly these seven. Expire data with S3 lifecycle rules on the topic
prefix; setting `retention.ms` or `retention.bytes` does not delete anything.

`DescribeConfigs` broker resources require a valid ID matching the receiving
broker; mismatched or malformed IDs return `INVALID_REQUEST` without configs.
An empty broker name returns the dynamic cluster defaults, currently an empty
successful result. The proxy routes named broker resources by real broker ID,
including node 0, without falling back to another broker. Unknown IDs return
`INVALID_REQUEST`; an unavailable target returns `REQUEST_TIMED_OUT`. Topic and
default resources are forwarded together. Advertised listeners in proxy responses
use the proxy's advertised host and port.

### Changing topic configs

`IncrementalAlterConfigs` v0 and v1 change topic configs, so
`kafka-configs.sh --alter` works with `--add-config` and `--delete-config`:

```bash
kafka-configs.sh --bootstrap-server 127.0.0.1:9093 --alter \
  --entity-type topics --entity-name orders --add-config retention.ms=604800000
kafka-configs.sh --bootstrap-server 127.0.0.1:9093 --alter \
  --entity-type topics --entity-name orders --delete-config retention.ms
```

Changes are stored in etcd, so `DescribeConfigs` on every broker shows them.
The rules follow the seven keys above and the CreateTopics rules:

- `retention.ms`, `retention.bytes` and `segment.bytes`: `SET` uses the same
  validation as `AlterConfigs`. `DELETE` removes the override, so the key
  reports its default again. `APPEND` and `SUBTRACT` return `INVALID_CONFIG`,
  because these keys are not lists.
- `cleanup.policy`, `compression.type`, `message.timestamp.type` and
  `min.insync.replicas`: `SET` accepts the values CreateTopics accepts and
  changes nothing. Other values return `INVALID_CONFIG`, as in CreateTopics.
  `DELETE` changes nothing. `APPEND` to `cleanup.policy` follows the `SET`
  rules. `SUBTRACT` of `delete` from `cleanup.policy` returns `INVALID_CONFIG`,
  because KafScale has no log compaction, and subtracting any other value
  changes nothing. `APPEND` and `SUBTRACT` on the other three keys return
  `INVALID_CONFIG`.
- Any other key returns `INVALID_CONFIG`.

`INVALID_CONFIG` errors for topic configs name the key, for example
`invalid value for topic config "retention.ms"`. A config with a null value
returns `INVALID_REQUEST` with `null value not supported for: <keys>`, as in
Kafka, unless the operation is `DELETE`. `AlterConfigs` returns the same
errors, and rejects a null value for any operation, because it has no
`DELETE`. Errors without extra detail leave the error message empty.

Each topic is changed as a whole: one invalid config leaves every config of
that topic unchanged, and the other topics in the request still apply. A config
named twice for one topic, a resource listed twice, and an empty topic name
return `INVALID_REQUEST`. An unknown topic returns
`UNKNOWN_TOPIC_OR_PARTITION`, and an unavailable metadata store returns
`REQUEST_TIMED_OUT`. `validateOnly` checks every config without writing, and a
change that leaves the stored values as they were is not written.

Each change is applied to the latest stored config in an etcd transaction that
fails when the topic metadata changed after it was read, and is then retried
against the new config. The check covers the whole metadata snapshot, so a
create or delete of any topic also counts as a conflict. Two alters of the same
topic, through the same broker or different brokers, both keep their changes.
The broker waits a short random time, up to 10 ms times the attempt number,
before each retry. A change that conflicts 5 times in a row returns
`REQUEST_TIMED_OUT` with the message
`topic metadata changed concurrently 5 times; retry the request`. A topic that
is deleted and created again during the change returns `REQUEST_TIMED_OUT`
with `topic was deleted and created again during the change; retry the request`.
`AlterConfigs` works the same way.

Broker configs are read-only. In `IncrementalAlterConfigs` and `AlterConfigs`,
which `kafka-configs.sh` from Kafka 3.x uses for brokers, a broker resource
returns `INVALID_CONFIG` with a message that names the KafscaleCluster field
behind each key, for example `spec.s3.bucket` for `kafscale.s3.bucket`. A
broker logger resource returns `INVALID_CONFIG` and points to
`KAFSCALE_LOG_LEVEL` in the operator environment. Other resource types return
`INVALID_REQUEST`. The request needs the admin ACL, like `AlterConfigs`. A denied request returns `TOPIC_AUTHORIZATION_FAILED` for
topics and `CLUSTER_AUTHORIZATION_FAILED` for other resources.

The proxy forwards the request to any broker, and returns `REQUEST_TIMED_OUT`
for every resource when no broker is ready. The proxy advertises the API
without asking the brokers, so upgrade every broker before you use it through
a proxy. Older brokers do not support it.

## Explicitly Unsupported

| API Key | Name | Reason |
|---------|------|--------|
| 4 | LeaderAndIsr | Internal Kafka protocol |
| 5 | StopReplica | No replication (S3 durability) |
| 6 | UpdateMetadata | Internal Kafka protocol |
| 7 | ControlledShutdown | Kubernetes handles lifecycle |
| 21 | DeleteRecords | S3 lifecycle handles retention |
| 24 | AddPartitionsToTxn | Transactions not supported |
| 25 | AddOffsetsToTxn | Transactions not supported |
| 26 | EndTxn | Transactions not supported |
| 27 | WriteTxnMarkers | Transactions not supported |
| 28 | TxnOffsetCommit | Transactions not supported |
| 30-31 | CreateAcls/DeleteAcls | ACLs are set with `KAFSCALE_ACL_JSON` or `KAFSCALE_ACL_FILE` |
| 46 | ListPartitionReassignments | No manual reassignment |
| 47 | OffsetDelete | S3 lifecycle handles cleanup |
| 48-49 | DescribeClientQuotas/AlterClientQuotas | Quotas deferred |
| 50-56 | KRaft APIs | Using etcd |
| 57 | UpdateFeatures | Feature flags deferred |
| 65-67 | Transaction APIs | Transactions not supported |

## Idempotent producers

Brokers and the Kubernetes proxy advertise `InitProducerId` v0-v4. Leave
`transactional.id` unset: every initialization allocates a fresh cluster-unique
producer ID from a linearizable etcd counter and returns epoch 0. In-memory
metadata mode allocates IDs only for that process lifetime; production durability
requires etcd. Producer epochs and sequences travel in the Kafka batch headers.

With `acks=all`, a partition append checks producer epoch and batch sequences
under the same lock that assigns offsets. The last five batch ranges per producer
and partition are retained for retries, matching the clients' usual maximum of
five in-flight requests. A duplicate returns its original offsets without adding
records. Sequence gaps and retries outside that window return
`OUT_OF_ORDER_SEQUENCE_NUMBER` (45); an older epoch returns
`INVALID_PRODUCER_EPOCH` (47). A higher epoch must start at sequence 0, and
sequences wrap after 2147483647. An unknown producer must also start at sequence 0.
Invalid producer metadata returns `INVALID_REQUEST` (42); idempotent requests
with other acknowledgement modes return `INVALID_REQUIRED_ACKS` (21).

New idempotent batches always flush to S3 before success, including with
`KAFSCALE_PRODUCE_SYNC_FLUSH=false`. Deduplication state is rebuilt from validated
immutable segment bytes on restart or partition handoff, so a crash between S3
upload and etcd offset publication cannot lose the durable sequence history.
Uncertain uploads fence the log until recovery. No independent sequence update
can get ahead of the records or fall behind an acknowledged write.

A multi-batch partition request must be entirely new or a retry of a contiguous
range still in the five-batch window. Mixed duplicate/new sets, noncontiguous
retry sets, and sets mixing idempotent and non-idempotent batches are rejected
before append (`OUT_OF_ORDER_SEQUENCE_NUMBER` or `INVALID_REQUEST`). Retention
bounds recoverable history; after all history for a producer is removed, a
nonzero sequence is rejected and the client must establish a new session.
Application resends under a new producer ID are new writes. This is retry
deduplication within a producer session, not cross-session exactly-once delivery.

Unsupported APIs are omitted from `ApiVersions`, rather than advertised with
negative version ranges. Known transaction requests receive schema-correct
`UNSUPPORTED_VERSION` (35) responses, including an error for each requested
partition or transaction where the schema has no top-level error. This covers
`InitProducerId` with a transactional ID, transaction coordinator lookup,
`AddPartitionsToTxn`, `AddOffsetsToTxn`, `EndTxn`, `WriteTxnMarkers`,
`TxnOffsetCommit`, `DescribeTransactions`, `ListTransactions`, and the internal
`AllocateProducerIds` API. Transactional/control batches and transactional Produce
are rejected without appending or changing consumer offsets. Produce with `acks=0` has no response, including on rejection.
Full transactions and commit markers remain unsupported.
`Fetch` and `ListOffsets` accept both isolation levels: with transactional writes rejected,
there are no open transactions and the stable end equals the durable high
watermark. This preserves librdkafka/kcat watermark queries for either consumer isolation mode.
For `read_committed` Fetch, the last stable offset is the durable published S3
high watermark, the aborted-transaction list is empty, and returned batches stay
strictly below that boundary. With buffered ordinary writes enabled,
`read_uncommitted` may also see the volatile tail; `read_committed` waits for its
flush and offset publication. Restore rejects legacy transactional/control
batches rather than treating unverified transaction history as committed.

Upgrade every broker and proxy before using idempotent producers. An older proxy
can hide the capability, and an older partition owner cannot deduplicate retries.
Downgrading after idempotent writes removes this guarantee. Back up the producer-ID
counter with the etcd data and retain matching S3 data; resetting the counter while
keeping old logs can reuse producer IDs.

## Authentication

| Mechanism | Status |
|-----------|--------|
| mTLS at the proxy | Supported. URI SAN mapped to a principal, enforced by broker ACLs. See [Kafka proxy authentication](kafka-authentication.md) |
| ACL authorization | Supported. Per-topic, group and admin rules |
| SASL (PLAIN, SCRAM, OAUTHBEARER) | Not supported |

Kafscale rejects SASL handshake/auth requests as unsupported
API keys and closes the connection (no SASL-specific error payload is returned).

Fetch v4 is advertised for librdkafka MsgVer2 negotiation. Produce accepts magic-2 record batches; legacy magic-0/1 MessageSets return `UNSUPPORTED_VERSION` (35), and truncated record batches return `CORRUPT_MESSAGE` (2). Batch timestamp metadata is normalized to CreateTime from record timestamps, including producer batches carrying the LogAppendTime flag. Broker-side LogAppendTime policy is not currently configurable.

Classic consumer-group APIs also advertise their older supported versions for librdkafka feature detection: FindCoordinator v0-v3, JoinGroup/SyncGroup/Heartbeat/LeaveGroup v0-v4, OffsetCommit v1-v3, and OffsetFetch v1-v5.
