---
layout: doc
title: "How to work with the Kafka CLI and KafScale"
description: "Use kafka-topics, kafka-console-producer, kafka-console-consumer, kafka-consumer-groups, kafka-configs and kafka-get-offsets with KafScale, over plaintext or mTLS."
permalink: /kafka-tools/kafka-cli/
nav_title: Kafka CLI
nav_order: 2
nav_group: Kafka tools
schema:
  "@type": TechArticle
  headline: "How to work with the Kafka CLI and KafScale"
  about: "Apache Kafka command line tools"
  proficiencyLevel: Beginner
---

# How to work with the Kafka CLI and KafScale

## The Kafka CLI

Apache Kafka ships a set of shell scripts in its `bin/` directory: `kafka-topics.sh`, `kafka-console-producer.sh`, `kafka-console-consumer.sh`, `kafka-consumer-groups.sh`, `kafka-configs.sh`, `kafka-get-offsets.sh` and more. They use the same Java client as Kafka applications, and most Kafka operators reach for them first. You get them from the [Apache Kafka download](https://kafka.apache.org/downloads) or the `apache/kafka` container image.

## Before you start

- A KafScale cluster with the proxy enabled. Clients connect to the proxy at `proxy.advertisedHost` and `proxy.advertisedPort` from your Helm values.
- The Apache Kafka CLI. This guide was tested with Apache Kafka 4.3.1 against KafScale v2.1.0 with 2 brokers and 2 proxy replicas.

Set the proxy address once:

```bash
export BOOTSTRAP=kafka.example.com:9092
```

The examples call the scripts by name. In the container image, they live in `/opt/kafka/bin/`.

## Topics

Create a topic. On v2.1.0, pass an explicit partition count and a replication factor of 1, because S3 provides durability:

```bash
kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --topic orders \
  --partitions 3 --replication-factor 1
```

```text
Created topic orders.
```

Without `--partitions` or `--replication-factor`, Apache Kafka 3 and later clients fail on v2.1.0 with `Creating topics with default partitions/replication factor are only supported in CreateTopicRequest version 4+`.

In the next release, CreateTopics v0 to v7 is supported, so this is enough:

```bash
kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --topic orders
```

The partition count comes from `KAFSCALE_AUTO_CREATE_PARTITIONS` (1 if unset or not positive). The replication factor is 1. Those defaults apply even when automatic topic creation is off. You can still pass `--partitions` and `--replication-factor` explicitly, including from older clients that speak CreateTopics v0 to v3. v5 and later responses return the resolved counts and configs.

Do not pass `--config` at create time. That request is rejected with `INVALID_CONFIG`. After the topic exists, set `retention.ms`, `retention.bytes` or `segment.bytes` with AlterConfigs:

```bash
kafka-configs.sh --bootstrap-server "$BOOTSTRAP" --alter \
  --entity-type topics --entity-name orders \
  --add-config retention.ms=604800000
```

Current Kafka CLIs, including 4.3.1, send IncrementalAlterConfigs for `--alter`, which KafScale does not implement yet ([#456](https://github.com/KafScale/platform/issues/456)). The command fails until that ships. AlterConfigs v1 already accepts those three keys.

List, describe, add partitions and delete:

```bash
kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list
kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --describe --topic orders
kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --alter --topic orders --partitions 4
kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --delete --topic orders
```

`--describe` shows one broker, node 0, as leader and only replica for every partition. That is the proxy view of the cluster. See [how tools see a KafScale cluster](/kafka-tools/#how-tools-see-a-kafscale-cluster).

```text
Topic: orders	TopicId: 8ohuRWVUS1StPHQr4njCpg	PartitionCount: 4	ReplicationFactor: 1	Configs:
	Topic: orders	Partition: 0	Leader: 0	Replicas: 0	Isr: 0	Elr: N/A	LastKnownElr: N/A
	Topic: orders	Partition: 1	Leader: 0	Replicas: 0	Isr: 0	Elr: N/A	LastKnownElr: N/A
	Topic: orders	Partition: 2	Leader: 0	Replicas: 0	Isr: 0	Elr: N/A	LastKnownElr: N/A
	Topic: orders	Partition: 3	Leader: 0	Replicas: 0	Isr: 0	Elr: N/A	LastKnownElr: N/A
```

## Produce and consume

Produce keyed records, one `key:value` per line:

```bash
printf 'a:1\nb:2\nc:3\n' | kafka-console-producer.sh --bootstrap-server "$BOOTSTRAP" \
  --topic orders --reader-property parse.key=true --reader-property key.separator=:
```

Consume them as a group, with keys and partitions:

```bash
kafka-console-consumer.sh --bootstrap-server "$BOOTSTRAP" --topic orders \
  --group orders-reader --from-beginning --max-messages 3 \
  --formatter-property print.key=true --formatter-property print.partition=true
```

```text
Partition:2	b	2
Partition:1	a	1
Partition:1	c	3
Processed a total of 3 messages
```

Kafka CLI versions before 4.0 use `--property` instead of `--reader-property` and `--formatter-property`.

The default Java producer uses idempotence. KafScale supports it since v2.1.0. Transactions are not supported.

## Consumer groups

```bash
kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --list
kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --describe --group orders-reader
```

```text
Consumer group 'orders-reader' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
orders-reader   orders          0          0               0               0               -               -               -
orders-reader   orders          1          2               2               0               -               -               -
orders-reader   orders          2          3               3               0               -               -               -
```

Reset offsets. Check with `--dry-run` first, then run with `--execute`. The group must have no active members:

```bash
kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --group orders-reader \
  --topic orders --reset-offsets --to-earliest --dry-run
kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --group orders-reader \
  --topic orders --reset-offsets --to-earliest --execute
```

`--to-earliest`, `--to-latest` and `--to-offset` work. On v2.1.0, do not use `--to-datetime` or `--by-duration`: they move the group to the end of the log and skip unread records. That is fixed on main and ships in the next release ([#454](https://github.com/KafScale/platform/issues/454)).

Delete a group:

```bash
kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --delete --group orders-reader
```

## Offsets

```bash
kafka-get-offsets.sh --bootstrap-server "$BOOTSTRAP" --topic orders
kafka-get-offsets.sh --bootstrap-server "$BOOTSTRAP" --topic orders --time earliest
```

```text
orders:0:0
orders:1:2
orders:2:3
```

The output is `topic:partition:offset`. Latest and earliest are correct. On v2.1.0 a timestamp passed to `--time` returns the latest offset. On main, and in the next release, it returns the earliest offset whose record timestamp is at least the requested time, or no match if nothing qualifies ([#454](https://github.com/KafScale/platform/issues/454)).

## Configs

Read topic configs with `--all`. Without it, the tool lists only dynamic overrides and prints an empty list:

```bash
kafka-configs.sh --bootstrap-server "$BOOTSTRAP" --describe \
  --entity-type topics --entity-name orders --all
```

```text
All configs for topic orders are:
  retention.bytes=-1 sensitive=false synonyms={}
  retention.ms=-1 sensitive=false synonyms={}
  segment.bytes=4194304 sensitive=false synonyms={}
```

`kafka-configs.sh --alter` fails with `The INCREMENTAL_ALTER_CONFIGS API is not supported by the cluster`. Current Kafka CLIs only use that API to change configs. Support is planned in [#456](https://github.com/KafScale/platform/issues/456).

On v2.1.0, describing broker configs through the proxy can return the config of a different broker. That is fixed on main and ships in the next release ([#455](https://github.com/KafScale/platform/issues/455)). The proxy routes by the real broker ID, including node 0, and advertised listeners in the response use the proxy address.

## Connect with mTLS

When the proxy has [mTLS enabled](/kafka-authentication/), every tool needs the CA certificate and a client certificate. SASL is not supported.

Put the client certificate and its private key into one PEM file, and the settings into a properties file. Keep both readable only by you, and never pass key material or passwords on the command line:

```bash
umask 077
cat client.crt client.key > client.pem
cat > client.properties <<'PROPS'
security.protocol=SSL
ssl.truststore.type=PEM
ssl.truststore.location=/path/to/ca.crt
ssl.keystore.type=PEM
ssl.keystore.location=/path/to/client.pem
PROPS
chmod 600 client.pem client.properties
```

The key in `client.pem` must be an unencrypted PKCS#8 key (`BEGIN PRIVATE KEY`). If your key is encrypted, add `ssl.key.password` to the properties file with an editor. Keep hostname verification on: the proxy certificate must name the host in `BOOTSTRAP`.

Pass the file with `--command-config` to every tool, including the console producer and consumer:

```bash
kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --command-config client.properties --list
printf 'one\ntwo\n' | kafka-console-producer.sh --bootstrap-server "$BOOTSTRAP" \
  --command-config client.properties --topic secure-events
kafka-console-consumer.sh --bootstrap-server "$BOOTSTRAP" --command-config client.properties \
  --topic secure-events --from-beginning --max-messages 2
kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --command-config client.properties --list
```

Kafka CLI versions before 4.0 use `--producer.config` and `--consumer.config` for the console tools.

## Check what the cluster supports

```bash
kafka-broker-api-versions.sh --bootstrap-server "$BOOTSTRAP"
```

APIs marked `UNSUPPORTED` are not implemented. The [overview](/kafka-tools/#supported-admin-apis) explains what each gap means for tools.
