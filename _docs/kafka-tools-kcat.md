---
layout: doc
title: "How to work with kcat and KafScale"
description: "Produce, consume and list metadata on KafScale with kcat (formerly kafkacat). Keys, headers, consumer groups, output formats and mTLS with a config file."
permalink: /kafka-tools/kcat/
nav_title: kcat
nav_order: 3
nav_group: Kafka tools
schema:
  "@type": TechArticle
  headline: "How to work with kcat and KafScale"
  about: "kcat, the librdkafka command line producer and consumer"
  proficiencyLevel: Beginner
---

# How to work with kcat and KafScale

## kcat

[kcat](https://github.com/edenhill/kcat) (formerly kafkacat) is a small command line Kafka producer, consumer and metadata browser built on librdkafka. It starts fast, needs no JVM and reads from stdin or writes to stdout, so it fits shell scripts, CI checks and quick debugging. See the [kcat install notes](https://github.com/edenhill/kcat#install), or run the `edenhill/kcat` container image.

## Before you start

- A KafScale cluster with the proxy enabled. Clients connect to the proxy at `proxy.advertisedHost` and `proxy.advertisedPort` from your Helm values.
- kcat 1.7 or later. This guide was tested with kcat 1.7.1 (librdkafka 2.8.0) against KafScale v2.1.0 with 2 brokers and 2 proxy replicas.

```bash
export BOOTSTRAP=kafka.example.com:9092
```

kcat does not create topics. Create them first, for example with the [Kafka CLI](/kafka-tools/kafka-cli/#topics).

## Metadata

```bash
kcat -b "$BOOTSTRAP" -L -t orders
```

```text
Metadata for orders (from broker 0: kafka.example.com:9092/0):
 1 brokers:
  broker 0 at kafka.example.com:9092 (controller)
 1 topics:
  topic "orders" with 4 partitions:
    partition 0, leader 0, replicas: 0, isrs: 0
    partition 1, leader 0, replicas: 0, isrs: 0
    partition 2, leader 0, replicas: 0, isrs: 0
    partition 3, leader 0, replicas: 0, isrs: 0
```

The cluster shows as one broker, node 0, at the proxy address, with one replica per partition. That is expected. See [how tools see a KafScale cluster](/kafka-tools/#how-tools-see-a-kafscale-cluster). Add `-J` for JSON output.

## Produce

Keyed records, one `key:value` per line, to partition 0:

```bash
printf 'k1:hello\nk2:world\n' | kcat -P -b "$BOOTSTRAP" -t orders -K: -p 0
```

One record with a key and a header:

```bash
echo 'v-with-header' | kcat -P -b "$BOOTSTRAP" -t orders -p 0 -k k3 -H source=kcat
```

Leave out `-p` to let the partitioner pick by key. Idempotent producing works since v2.1.0: add `-X enable.idempotence=true`.

## Consume

Read everything and exit at the end, with partition, offset, key, value and headers:

```bash
kcat -C -b "$BOOTSTRAP" -t orders -o beginning -e -f 'p%p o%o k=%k v=%s h=%h\n'
```

```text
p0 o0 k=k1 v=hello h=
p0 o1 k=k2 v=world h=
p0 o2 k=k3 v=v-with-header h=source=kcat
```

The last two records of partition 0:

```bash
kcat -C -b "$BOOTSTRAP" -t orders -p 0 -o -2 -e -q
```

Consume as a consumer group, with offsets committed to KafScale:

```bash
kcat -b "$BOOTSTRAP" -G orders-kcat orders -o beginning -e -q -f '%k=%s\n'
```

Check the group afterwards with [`kafka-consumer-groups.sh --describe`](/kafka-tools/kafka-cli/#consumer-groups).

On v2.1.0, offset lookups by timestamp return the latest offset instead of the first offset at that time. `-Q -t topic:partition:timestamp` prints the end offset, and `-o s@<timestamp>` starts at the end and reads nothing. That is fixed on main and ships in the next release ([#454](https://github.com/KafScale/platform/issues/454)): the lookup returns the earliest matching offset, or none if nothing matches.

## Connect with mTLS

When the proxy has [mTLS enabled](/kafka-authentication/), give kcat the CA and a client certificate in a config file. SASL is not supported. Keep the file and the key readable only by you, and do not pass key passwords with `-X` on the command line:

```bash
umask 077
cat > kcat.conf <<'CONF'
bootstrap.servers=kafka.example.com:9092
security.protocol=ssl
ssl.ca.location=/path/to/ca.crt
ssl.certificate.location=/path/to/client.crt
ssl.key.location=/path/to/client.key
CONF
chmod 600 kcat.conf
```

If the key is encrypted, add `ssl.key.password` to the file with an editor. Then use `-F` instead of `-b`:

```bash
kcat -F kcat.conf -L -t secure-events
echo 'from-kcat' | kcat -F kcat.conf -P -t secure-events -k k9
kcat -F kcat.conf -C -t secure-events -o beginning -e -q -f '%p %o %k %s\n'
```

Without a client certificate signed by a CA the proxy trusts, the connection fails with `Failed to acquire metadata: Local: Broker transport failure`.
