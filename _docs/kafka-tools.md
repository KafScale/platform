---
layout: doc
title: "How to work with Kafka tools and KafScale"
description: "Use the Apache Kafka CLI, kcat, Kpow and other Kafka tools with KafScale. How tools see a proxied cluster, which admin APIs work, and a tested guide per tool."
permalink: /kafka-tools/
nav_title: Overview
nav_order: 1
nav_group: Kafka tools
schema:
  "@type": CollectionPage
  name: "How to work with Kafka tools and KafScale"
  about: "Kafka client and admin tools with KafScale"
  hasPart:
    - {"@type": TechArticle, name: "How to work with the Kafka CLI and KafScale", url: "https://kafscale.io/kafka-tools/kafka-cli/"}
    - {"@type": TechArticle, name: "How to work with kcat and KafScale", url: "https://kafscale.io/kafka-tools/kcat/"}
    - {"@type": TechArticle, name: "How to work with Kpow and KafScale", url: "https://kafscale.io/kafka-tools/kpow/"}
---

# How to work with Kafka tools and KafScale

KafScale speaks the Kafka wire protocol. The tools you already use to create topics, produce and consume records, and check consumer lag work against it without plugins. Point them at the KafScale proxy, the same address your applications use.

This section has one tested guide per tool, and a note on what tools see when they talk to a proxied KafScale cluster.

<div class="grid">
  <div class="card">
    <h3>Kafka CLI</h3>
    <p>The shell scripts that ship with Apache Kafka: <code>kafka-topics</code>, <code>kafka-console-producer</code>, <code>kafka-consumer-groups</code> and friends. The default toolbox for most Kafka operators.</p>
    <p><a href="/kafka-tools/kafka-cli/">How to work with the Kafka CLI and KafScale</a></p>
  </div>
  <div class="card">
    <h3>kcat</h3>
    <p>A small command line producer, consumer and metadata browser built on librdkafka. Good for scripts, quick checks and piping data in and out of topics.</p>
    <p><a href="/kafka-tools/kcat/">How to work with kcat and KafScale</a></p>
  </div>
  <div class="card">
    <h3>Kpow</h3>
    <p>A Kafka web UI from Factor House. The free Community Edition runs as one container and shows topics, messages, consumer groups and lag.</p>
    <p><a href="/kafka-tools/kpow/">How to work with Kpow and KafScale</a></p>
  </div>
  <div class="card">
    <h3>Bento</h3>
    <p>An MIT-licensed stream processor with Kafka inputs and outputs. Use it to move and transform data between KafScale and other systems.</p>
    <p><a href="/bento/">Bento with KafScale</a></p>
  </div>
  <div class="card">
    <h3>kaf-mirror</h3>
    <p>Kafka-to-Kafka replication. Use it to copy topics from another Kafka cluster into KafScale and cut over.</p>
    <p><a href="/migrate-from-warpstream/">Migrate with kaf-mirror</a></p>
  </div>
  <div class="card">
    <h3>Cloudflare R2</h3>
    <p>Not a client tool, but the cheapest place to keep the data: S3-compatible storage with 10 GB free each month and no egress fees.</p>
    <p><a href="/howto/cloudflare-r2/">How to run KafScale on Cloudflare R2</a></p>
  </div>
</div>

## Tool compatibility

Tested against KafScale v2.1.0 through the proxy.

| Tool | Tested version | Produce and consume | Topics | Consumer groups | Configs | Guide |
| --- | --- | --- | --- | --- | --- | --- |
| Apache Kafka CLI | 4.3.1 | Yes | Create, delete, add partitions | List, describe, reset, delete | Read only | [Kafka CLI](/kafka-tools/kafka-cli/) |
| kcat | 1.7.1 | Yes, with keys and headers | Metadata | Consume as a group | No | [kcat](/kafka-tools/kcat/) |
| Kpow Community Edition | 97.1 | Browse recent records, produce | List, partitions, config view | List, offsets, lag | Read only | [Kpow](/kafka-tools/kpow/) |

Bento and kaf-mirror have their own guides, linked in the cards above.

## How tools see a KafScale cluster

KafScale brokers are stateless and keep data in S3. Clients connect to the KafScale proxy, which hides the brokers behind one address. That changes a few things tools display:

- **One broker.** Metadata through the proxy lists a single broker, node 0, at the proxy address. Every partition shows leader 0. The real brokers sit behind the proxy and can scale up and down without clients noticing.
- **Replication factor 1.** Every partition reports one replica and an in-sync replica set of `[0]`. S3 provides durability, so KafScale does not copy data between brokers. Tools that warn about a replication factor below 3 are reporting this design, not a fault.
- **No local disks.** Disk usage and log directory views stay empty or show 0 B. Data lives in object storage.
- **Topic creation defaults.** S3 provides durability, so the replication factor is 1. On v2.1.0, CreateTopics only goes up to v2, so you must pass `--partitions` and `--replication-factor 1`. In the next release, CreateTopics v0 to v7 is supported, and v4 and later clients can omit both counts. The defaults are `KAFSCALE_AUTO_CREATE_PARTITIONS` (1 if unset or not positive) and replication factor 1. Those defaults apply to explicit creates even when automatic topic creation is off.

This is what `kafka-topics.sh --describe` shows for a 3 partition topic on a cluster with 2 brokers:

```text
Topic: orders	TopicId: 8ohuRWVUS1StPHQr4njCpg	PartitionCount: 3	ReplicationFactor: 1	Configs:
	Topic: orders	Partition: 0	Leader: 0	Replicas: 0	Isr: 0	Elr: N/A	LastKnownElr: N/A
	Topic: orders	Partition: 1	Leader: 0	Replicas: 0	Isr: 0	Elr: N/A	LastKnownElr: N/A
	Topic: orders	Partition: 2	Leader: 0	Replicas: 0	Isr: 0	Elr: N/A	LastKnownElr: N/A
```

## Supported admin APIs

The proxy and the brokers advertise the same set. Run `kafka-broker-api-versions.sh --bootstrap-server <proxy>` to see it on your cluster.

| API | Versions | What tools use it for |
| --- | --- | --- |
| Produce, Fetch | 0-9, 4-13 | Write and read records |
| ListOffsets | 0-4 | Earliest and latest offsets. Timestamp lookups are correct on main and in the next release |
| Metadata | 0-12 | Brokers, topics, partitions |
| OffsetCommit, OffsetFetch | 1-3, 1-5 | Consumer group offsets |
| FindCoordinator, JoinGroup, SyncGroup, Heartbeat, LeaveGroup | 0-3, 0-4 | Consumer groups |
| DescribeGroups, ListGroups, DeleteGroups | 0-5, 0-5, 0-2 | Group views and cleanup |
| CreateTopics, DeleteTopics, CreatePartitions | 0-2, 0-2, 0-3 | Topic management. CreateTopics v0 to v7 is in the next release |
| InitProducerId | 0-4 | Idempotent producers (not transactions) |
| DescribeConfigs | 4 | Read topic and broker configs |
| AlterConfigs | 1 | Change a small set of configs (legacy API) |
| OffsetForLeaderEpoch | 3 | Consumer recovery |

Not supported, so tools hide the feature or show an error:

| API | Effect in tools | Status |
| --- | --- | --- |
| IncrementalAlterConfigs | Config edits from current Kafka CLIs and UIs fail | Planned: [#456](https://github.com/KafScale/platform/issues/456) |
| DescribeAcls, CreateAcls, DeleteAcls | ACL views are empty. KafScale has [its own ACLs](/security/) | Read-only DescribeAcls planned: [#457](https://github.com/KafScale/platform/issues/457) |
| DescribeConfigs, full topic config | Only `retention.ms`, `retention.bytes` and `segment.bytes` are returned | Planned: [#459](https://github.com/KafScale/platform/issues/459) |
| DescribeLogDirs | Disk and log dir views are empty | Data is in S3 |
| DeleteRecords, OffsetDelete | Truncate topic and delete group offsets fail | Not supported. S3 lifecycle handles retention |
| Quotas, reassignments, leader election | Views are empty | Not applicable or not planned |
| Transactions, DescribeProducers | Transaction views are empty | [Transactions are not supported](/protocol/) |
| SASL | SASL logins fail | Use [mTLS at the proxy](/kafka-authentication/) |

## Needs the next release

These are not in v2.1.0. The first two are already on main. CreateTopics v0 to v7 is in the next release.

| Change | What happens on v2.1.0 | Status |
| --- | --- | --- |
| ListOffsets by timestamp | Returns the latest offset. Tools that browse by time, or reset a group to a date, get wrong results | Fixed on main ([#454](https://github.com/KafScale/platform/issues/454)). Ships in the next release |
| DescribeConfigs by broker ID | Through the proxy, can return the config of another broker | Fixed on main ([#455](https://github.com/KafScale/platform/issues/455)). Ships in the next release |
| CreateTopics v0 to v7 | Creating a topic without `--partitions` or `--replication-factor` fails | In the next release ([#458](https://github.com/KafScale/platform/issues/458)). v4 and later clients can omit both counts. Defaults: `KAFSCALE_AUTO_CREATE_PARTITIONS` (1 if unset or not positive) and replication factor 1. v5 and later responses return the resolved counts and configs |

Topic configs cannot be set at creation: `--config retention.ms=...` is rejected with `INVALID_CONFIG`. After the topic exists, set `retention.ms`, `retention.bytes` and `segment.bytes` with AlterConfigs. Current Kafka CLIs and UIs only call IncrementalAlterConfigs, which is not supported yet ([#456](https://github.com/KafScale/platform/issues/456)), so `kafka-configs.sh --alter` still fails.

## Connecting securely

KafScale authenticates Kafka clients with TLS 1.3 and client certificates (mTLS) at the proxy. SASL is not supported. Each guide shows the client settings for mTLS, kept in a file only you can read. See [mTLS authentication](/kafka-authentication/) for the cluster side.
