---
layout: doc
title: "How to work with Kpow and KafScale"
description: "Run the free Kpow Community Edition Kafka UI against KafScale. Docker setup with an env file, mTLS, what works, what does not yet, and why Kpow shows one broker."
permalink: /kafka-tools/kpow/
nav_title: Kpow
nav_order: 4
nav_group: Kafka tools
schema:
  "@type": TechArticle
  headline: "How to work with Kpow and KafScale"
  about: "Kpow Community Edition, a Kafka web UI by Factor House"
  proficiencyLevel: Beginner
---

# How to work with Kpow and KafScale

## Kpow

[Kpow](https://factorhouse.io/products/kpow/community-edition/) is a web UI for Apache Kafka made by Factor House. Teams use it to look at topics and messages, watch consumer lag and manage consumer groups without writing scripts. The free Community Edition runs as one Docker container, covers up to 3 clusters and 10 users, and needs a free license key from the Factor House site.

Tested with Kpow Community Edition 97.1 against KafScale v2.1.0 with 2 brokers and 2 proxy replicas.

## Before you start

- A free Kpow Community license. The license email contains `LICENSE_ID`, `LICENSEE`, `LICENSE_EXPIRY`, `LICENSE_CODE` and `LICENSE_SIGNATURE`.
- A KafScale cluster with the proxy enabled. Point Kpow at the proxy, like any other external client. Brokers advertise cluster-internal addresses.
- Docker and about 2 GB of memory for the container.

## Run Kpow with an env file

Keep the license out of your shell history and process list. Put the settings in a file only you can read, and pass it with `--env-file`. Do not use `-e` for the license values.

```bash
umask 077
cat > kpow.env <<'ENV'
LICENSE_ID=
LICENSEE=
LICENSE_EXPIRY=
LICENSE_CODE=
LICENSE_SIGNATURE=
ENVIRONMENT_NAME=KafScale
BOOTSTRAP=kafka.example.com:9092
JAVA_TOOL_OPTIONS=-Xms512m -Xmx1200m
ALLOW_TOPIC_CREATE=true
ALLOW_TOPIC_DELETE=true
ALLOW_TOPIC_INSPECT=true
ALLOW_TOPIC_PRODUCE=true
ALLOW_GROUP_EDIT=true
ALLOW_GROUP_DELETE=true
ENV
chmod 600 kpow.env
```

Fill in the license values with an editor, then start Kpow:

```bash
docker run -d --name kpow -p 3000:3000 -m 2g --env-file ./kpow.env factorhouse/kpow-ce:latest
```

Open http://localhost:3000.

For Kubernetes, put the same keys in a Secret and load it into the Kpow container with `envFrom` and `secretRef`.

<!-- SCREENSHOT: Kpow cluster overview connected to KafScale (1 broker, topics, partitions, messages, consumer groups) -->
*Screenshot coming soon: the Kpow cluster overview on KafScale.*

## Connect with mTLS

When the proxy has [mTLS enabled](/kafka-authentication/), mount the CA and a client certificate into the container and add the Kafka TLS settings to `kpow.env`. SASL is not supported.

Put the client certificate and its unencrypted PKCS#8 key in one PEM file:

```bash
umask 077
mkdir -p kpow-certs
cp ca.crt kpow-certs/ca.crt
cat client.crt client.key > kpow-certs/client.pem
```

The Kpow image runs as user 1001, so that user must be able to read the files. For example, `sudo chown -R 1001:1001 kpow-certs`.

Add to `kpow.env`:

```text
SECURITY_PROTOCOL=SSL
SSL_TRUSTSTORE_TYPE=PEM
SSL_TRUSTSTORE_LOCATION=/certs/ca.crt
SSL_KEYSTORE_TYPE=PEM
SSL_KEYSTORE_LOCATION=/certs/client.pem
```

Start Kpow with the directory mounted read-only:

```bash
docker run -d --name kpow -p 3000:3000 -m 2g --env-file ./kpow.env \
  -v "$PWD/kpow-certs:/certs:ro" factorhouse/kpow-ce:latest
```

The certificate maps to a KafScale principal through `principals.json`, and broker ACLs decide what Kpow may do. We tested with a principal that has `admin`, `produce`, `fetch` and group rights on everything. A narrower read-only principal was not tested.

## What works

Checked in the Kpow UI:

- Cluster overview: topics, partitions, message counts, consumer groups, write and read rates.
- Topics: list, partitions, offsets and topic configuration.
- Data inspect: browse recent records with key and value deserializers.
- Produce records from Kpow.
- Consumer groups: list, state, per-partition offsets and lag.

Topic create and delete, adding partitions, resetting group offsets to earliest or to an offset, and deleting a group use Kafka admin APIs that KafScale supports. We checked those calls with the [Kafka CLI](/kafka-tools/kafka-cli/). When you create a topic in Kpow on v2.1.0, enter the partition count and a replication factor of 1. In the next release you can leave both blank: KafScale uses `KAFSCALE_AUTO_CREATE_PARTITIONS` (1 if unset or not positive) and replication factor 1. Do not set topic configs on the create form; that is rejected with `INVALID_CONFIG`. Set `retention.ms`, `retention.bytes` or `segment.bytes` afterwards with AlterConfigs. Current UIs call IncrementalAlterConfigs, which is still planned in [#456](https://github.com/KafScale/platform/issues/456).

<!-- SCREENSHOT: Kpow data inspect showing recent records from a KafScale topic -->
*Screenshot coming soon: browsing recent records in Kpow.*

<!-- SCREENSHOT: Kpow consumer group view with per-partition lag -->
*Screenshot coming soon: consumer group lag in Kpow.*

## Needs the next release

These are not in v2.1.0. The first three are already fixed on main. Topic create defaults are in the next release.

| Kpow feature | What happens on v2.1.0 | Status |
| --- | --- | --- |
| Data inspect by time ("From earliest", "Last hour", "From timestamp", "From datetime") | No records found | Fixed on main ([#454](https://github.com/KafScale/platform/issues/454)). Ships in the next release |
| Reset group offsets to a date and time | The group moves to the end of the log | Fixed on main ([#454](https://github.com/KafScale/platform/issues/454)). Ships in the next release |
| Broker configuration | Can show the config of a different broker | Fixed on main ([#455](https://github.com/KafScale/platform/issues/455)). Ships in the next release |
| Create a topic without entering partition count or replication factor | The create fails | In the next release ([#458](https://github.com/KafScale/platform/issues/458)). Defaults: `KAFSCALE_AUTO_CREATE_PARTITIONS` (1 if unset or not positive) and replication factor 1. Topic configs entered at create time are rejected with `INVALID_CONFIG` |

Use "Recent" in data inspect on v2.1.0. This page will get screenshots of time-based browsing once images are built from main.

<!-- SCREENSHOT: Kpow data inspect "Last hour" on a release with #454 fixed -->

## Not supported yet

| Kpow feature | Why | Tracking |
| --- | --- | --- |
| Edit topic or broker configuration | Kpow uses IncrementalAlterConfigs, which KafScale does not implement yet | [#456](https://github.com/KafScale/platform/issues/456) |
| ACL view | Kafka ACL APIs are not implemented. KafScale has [its own ACLs](/security/) | [#457](https://github.com/KafScale/platform/issues/457) |
| Topic configuration beyond `retention.ms`, `retention.bytes` and `segment.bytes` | Not returned by DescribeConfigs | [#459](https://github.com/KafScale/platform/issues/459) |
| Disk usage, log directories | DescribeLogDirs is not implemented. Data lives in S3 | |
| Truncate topic, delete group offsets | DeleteRecords and OffsetDelete are not supported | [Protocol](/protocol/) |
| Quotas, reassignments, leader election, transactions | Not supported or not applicable | [Protocol](/protocol/) |

Kpow checks which APIs the cluster supports and hides or empties these views. It does not log errors for them.

## What looks different

- **One broker.** The proxy presents the cluster as a single node, 0. Per-broker views and partition placement do not show the real brokers behind the proxy.
- **Replication signals.** Kpow's "Below minimum replication factor" signal fires for every partition. KafScale reports a replication factor of 1 because S3 provides durability. You can ignore the signal.
- **Disk shows 0 B.** There are no broker disks.

See [how tools see a KafScale cluster](/kafka-tools/#how-tools-see-a-kafscale-cluster) for the background.

## Kpow REST API

Factor House lists a REST API for Community Edition. With `API_ENABLED=true`, it did not start in Kpow 97.1 during our test. Automate with the [KafScale Ops API](/ops-api/) or the Kafka CLI instead.
