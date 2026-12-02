---
layout: doc
title: "How to work with Kafka tools and KafScale"
description: "Use the Apache Kafka CLI, kcat, Kpow and other Kafka tools with KafScale v2.2.0. Copy-paste steps, how tools see a proxied cluster, and which admin APIs work."
permalink: /kafka-tools/
nav_title: Overview
nav_order: 110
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

KafScale speaks the Kafka wire protocol. The tools you already use to create topics, produce and consume records and check consumer lag work against it. You don't need a plugin. Point them at the KafScale proxy. That's the same address your applications use.

Each tool has its own guide with commands you can copy and paste. This page covers what every tool sees when it talks to a proxied KafScale cluster.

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

Checked against KafScale v2.2.0 through the proxy.

| Tool | Tested version | Produce and consume | Topics | Consumer groups | Configs | Guide |
| --- | --- | --- | --- | --- | --- | --- |
| Apache Kafka CLI | 4.3.1 | Yes | Create, delete, add partitions | List, describe, reset, delete | Read and change | [Kafka CLI](/kafka-tools/kafka-cli/) |
| kcat | 1.7.1 | Yes, with keys and headers | Metadata | Consume as a group | No | [kcat](/kafka-tools/kcat/) |
| Kpow Community Edition | 97.1 | Browse recent records, produce | List, partitions, config view and edit | List, offsets, lag | Read and change | [Kpow](/kafka-tools/kpow/) |

Bento and kaf-mirror have their own guides, linked in the cards above.

## Try it yourself

You need a KafScale v2.2.0 cluster with the proxy on, and the Apache Kafka CLI. Set the proxy address:

```bash
export BOOTSTRAP=kafka.example.com:9092
```

Create a topic. You don't have to pass counts:

```bash
kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --topic orders
```

```text
Created topic orders.
```

Produce three keyed records and read them back:

```bash
printf 'a:1\nb:2\nc:3\n' | kafka-console-producer.sh --bootstrap-server "$BOOTSTRAP" \
  --topic orders --reader-property parse.key=true --reader-property key.separator=:
kafka-console-consumer.sh --bootstrap-server "$BOOTSTRAP" --topic orders \
  --from-beginning --max-messages 3 --formatter-property print.key=true
```

Check what the proxy shows:

```bash
kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --describe --topic orders
```

You see one broker, node 0, and one replica. The next section explains why.

## How tools see a KafScale cluster

KafScale brokers are stateless and keep data in S3. Clients connect to the KafScale proxy. It hides the brokers behind one address. That changes a few things tools show:

- **One broker.** Metadata through the proxy lists a single broker, node 0, at the proxy address. Every partition shows leader 0. The real brokers sit behind the proxy. They can scale up and down and clients never notice.
- **Replication factor 1.** Every partition reports one replica and an in-sync replica set of `[0]`. S3 provides durability, so KafScale doesn't copy data between brokers. If a tool warns about a replication factor below 3, it is reporting the design. It is not a fault.
- **No local disks.** Disk usage and log directory views stay empty or show 0 B. The data lives in object storage.
- **Topic creation defaults.** Leave out the partition count and the replication factor and KafScale picks them. The partition count comes from `KAFSCALE_AUTO_CREATE_PARTITIONS` (1 if unset or not positive). The replication factor is 1. This works even when automatic topic creation is off.

This is what `kafka-topics.sh --describe` shows for a 4 partition topic on a cluster with 2 brokers:

```text
Topic: orders	TopicId: yk5ucW1hSq-T8fYwvVyjUA	PartitionCount: 4	ReplicationFactor: 1	Configs:
	Topic: orders	Partition: 0	Leader: 0	Replicas: 0	Isr: 0	Elr: N/A	LastKnownElr: N/A
	Topic: orders	Partition: 1	Leader: 0	Replicas: 0	Isr: 0	Elr: N/A	LastKnownElr: N/A
	Topic: orders	Partition: 2	Leader: 0	Replicas: 0	Isr: 0	Elr: N/A	LastKnownElr: N/A
	Topic: orders	Partition: 3	Leader: 0	Replicas: 0	Isr: 0	Elr: N/A	LastKnownElr: N/A
```

## Supported admin APIs

The proxy and the brokers advertise the same set. To see it on your cluster, run `kafka-broker-api-versions.sh --bootstrap-server <proxy>`.

| API | Versions | What tools use it for |
| --- | --- | --- |
| Produce, Fetch | 0-9, 4-13 | Write and read records |
| ListOffsets | 0-4 | Earliest and latest offsets, and the first offset at a timestamp |
| Metadata | 0-12 | Brokers, topics, partitions |
| OffsetCommit, OffsetFetch | 1-3, 1-5 | Consumer group offsets |
| FindCoordinator, JoinGroup, SyncGroup, Heartbeat, LeaveGroup | 0-3, 0-4 | Consumer groups |
| DescribeGroups, ListGroups, DeleteGroups | 0-5, 0-5, 0-2 | Group views and cleanup |
| CreateTopics, DeleteTopics, CreatePartitions | 0-7, 0-2, 0-3 | Topic management |
| InitProducerId | 0-4 | Idempotent producers (not transactions) |
| DescribeConfigs | 4 | Read topic and broker configs |
| AlterConfigs, IncrementalAlterConfigs | 1, 0-1 | Change topic configs |
| DescribeAcls | 0-3 | Read-only view of the broker ACLs |
| OffsetForLeaderEpoch | 3 | Consumer recovery |

Topics have seven configs: `cleanup.policy`, `compression.type`, `message.timestamp.type`, `min.insync.replicas`, `retention.ms`, `retention.bytes` and `segment.bytes`. You can change `retention.ms`, `retention.bytes` and `segment.bytes`. The other four are fixed. Setting `retention.ms` stores the value. It doesn't delete anything. Use S3 lifecycle rules on the topic prefix to expire data.

Not supported, so tools hide the feature or show an error:

| API or feature | Effect in tools | Status |
| --- | --- | --- |
| CreateAcls, DeleteAcls | You can't edit ACLs from a tool | Change ACLs in `KAFSCALE_ACL_JSON` or `KAFSCALE_ACL_FILE`. See [Security](/security/#listing-acls-with-kafka-tools) |
| DescribeLogDirs | Disk and log dir views are empty | Data is in S3 |
| DeleteRecords, OffsetDelete | Truncate topic and delete group offsets fail | S3 lifecycle handles retention |
| Topics with `cleanup.policy=compact` | Kafka Streams changelog topics, Kafka Connect internal topics and the Schema Registry `_schemas` topic can't be created | KafScale has no log compaction |
| Quotas, reassignments, leader election | Views are empty | Not applicable or not planned |
| Transactions, DescribeProducers | Transaction views are empty | [Transactions are not supported](/protocol/) |
| SASL | SASL logins fail | Use [mTLS at the proxy](/kafka-authentication/) |

## Connecting securely

KafScale authenticates Kafka clients with TLS 1.3 and client certificates (mTLS) at the proxy. SASL is not supported. Each guide shows the client settings for mTLS, kept in a file only you can read. See [mTLS authentication](/kafka-authentication/) for the cluster side.
