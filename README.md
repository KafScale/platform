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

# KafScale

**Kafka-compatible streaming that keeps your log in S3. Stateless brokers, standard Kafka clients, Apache 2.0.**

[![CI](https://github.com/KafScale/platform/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/KafScale/platform/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/KafScale/platform/v2.svg)](https://pkg.go.dev/github.com/KafScale/platform/v2)
[![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/KafScale/platform/gh-pages/badges/coverage.json)](https://github.com/KafScale/platform/actions/workflows/ci.yml)
[![CodeQL](https://img.shields.io/badge/codeql-enabled-2ea44f?logo=github)](https://github.com/KafScale/platform/security/code-scanning)
[![OpenSSF Scorecard](https://api.securityscorecards.dev/projects/github.com/KafScale/platform/badge)](https://securityscorecards.dev/viewer/?uri=github.com/KafScale/platform)
[![Release](https://img.shields.io/github/v/release/KafScale/platform?include_prereleases&sort=semver)](https://github.com/KafScale/platform/releases)
[![GHCR Broker](https://img.shields.io/badge/ghcr.io-kafscale--broker-blue)](https://github.com/KafScale/platform/pkgs/container/kafscale-broker)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

KafScale is a Kafka-protocol compatible streaming platform built around a simple premise:  
**durable logs belong in object storage, not in stateful brokers**.

Traditional Kafka couples durability, replication, and compute into long-lived broker processes.  
This made sense in a disk-centric world. It becomes an operational and economic liability once object storage is available.

KafScale separates concerns cleanly. Brokers are stateless and ephemeral. Durability lives in S3.  
The Kafka protocol remains intact.

KafScale is open source under the Apache 2.0 license and implemented in Go.  
(KafScale is not a registered trademark.)

[![Terminal demo: an admin installs KafScale on kind with Helm, creates a 3 broker cluster backed by MinIO, adds the orders topic, and produces and consumes through the brokers and the Kafka proxy](docs/media/videos/admin/admin.gif)](https://kafscale.io/demos/)

[See all demos](https://kafscale.io/demos/)

---

For upgrades, see the [upgrade and compatibility guide](docs/upgrade-compatibility.md).

## Try it locally

You need Docker Compose v2.20+ and a native [kcat](https://github.com/edenhill/kcat#install)
client. No Go toolchain or Kubernetes cluster is required.

```bash
git clone https://github.com/KafScale/platform.git
cd platform/deploy/docker-compose
docker compose up -d --wait
printf 'hello from KafScale\n' | kcat -P -b 127.0.0.1:9093 -t quickstart
kcat -C -b 127.0.0.1:9093 -t quickstart -o beginning -c 1 -e
```

Open the console at [http://127.0.0.1:3080/ui/](http://127.0.0.1:3080/ui/), user
`kafscaleadmin`, password `kafscale`. The first start builds the local MinIO test
fixture inside Docker and can take several minutes. Default images are `v2.2.0`. `v2.1.0` is the first release with idempotent producer support (#28).

[Local guide](docs/local-quickstart.md) · [Connect your S3](docs/s3-connection.md) ·
[Install the CLI](docs/cli-install.md) · [Kubernetes and Helm](docs/quickstart.md)

Install the native CLI with Homebrew:

```bash
brew tap kafscale/platform https://github.com/KafScale/platform
brew update
brew install kafscale/platform/kafscale-cli
```

`brew update` refreshes an existing tap so newly added formulae are available.
The fully qualified install command selects this tap and trusts only this formula.
Archives and source builds are in the [CLI install guide](docs/cli-install.md).

## Why KafScale Exists

Most Kafka deployments are not event-driven transaction engines.  
They are durable pipes: producers write, consumers read, teams rely on replay when something breaks.

Despite this, traditional Kafka clusters still require:
- Stateful brokers with local disks
- Replica rebalancing and leader movement
- Overprovisioning for peak load
- Continuous operational intervention

These costs are structural, not accidental.

Object storage changes the failure model, the scaling model, and the economics of durable logs.  
Once durability is externalized, broker state stops being an asset and becomes a liability.

KafScale targets this common case by:
- Keeping brokers stateless
- Writing immutable segments directly to S3
- Preserving compatibility with existing Kafka clients and tooling

KafScale is used in production environments, but there are no warranties or guarantees.

- Why: [Kafka on object storage, an open source option you can self-host](https://www.novatechflow.com/2025/12/kafka-on-object-storage-was-inevitable.html)

---

## Kafka Brokers Are a Legacy Artifact

Kafka brokers were designed in a world where durable storage meant local disks and failure meant replacing machines. In that model, brokers had to own both compute and data. Replication, leader election, and rebalancing were necessary to protect durability.

Cloud object storage changes this entirely.

Object storage already provides durability, availability, and cost efficiency at a level that broker-local disks cannot match. Once log segments live in object storage, brokers no longer need to be long-lived, stateful processes. They become protocol endpoints and transient compute.

Stateful brokers introduce complexity without adding resilience:
- Local disks require replication and rebalancing.
- Leader movement causes operational churn.
- Overprovisioning is needed to survive failure and peak load.
- Recovery time is tied to broker state, not data availability.

Stateless brokers backed by immutable object storage invert this model:
- Data durability is external and stable.
- Brokers can scale, restart, or disappear without data movement.
- Failure becomes a scheduling event, not an operational incident.

KafScale is built on the assumption that broker state is a historical constraint, not a requirement. The Kafka protocol remains valuable. The broker-centric storage model does not.

---

## Design Scope

In scope:
- Kafka wire protocol for core produce, fetch, and consumer group APIs
- Nontransactional idempotent producers with durable retry deduplication
- Immutable S3-backed segment storage
- Stateless broker pods
- etcd-backed metadata, offsets, and consumer group state
- Kubernetes-native operation via the operator

Explicit non-goals:
- Exactly-once semantics and transactions
- Compacted topics
- Kafka internal replication protocols
- Embedded stream processing inside the broker

Stream processing is expected to run in external compute engines such as Apache Flink (https://flink.apache.org) or Apache Wayang (https://wayang.apache.org).

---

## Architecture at a Glance

- Brokers handle Kafka protocol traffic and buffer segments in memory.
- S3 stores immutable log segments and index files (source of truth).
- etcd stores metadata, offsets, and consumer group state.

For the technical specification and data formats, see `kafscale-spec.md`.

A detailed architecture overview and design rationale are available here:
https://www.novatechflow.com/p/kafscale.html

## Back up your Kafka to S3 in 10 minutes

KafScale speaks the Kafka protocol and writes immutable segments to S3. Point
[kaf-mirror](https://github.com/scalytics/kaf-mirror) at your existing cluster
and KafScale as the target, and you get a separate, replayable copy of your
topics in object storage. This walkthrough runs everything locally.

Prerequisites: Go, Docker (for the local MinIO bucket), `make`, and a reachable
source Kafka cluster.

**1. Start KafScale with a local S3 bucket (MinIO)**

```bash
git clone https://github.com/KafScale/platform.git && cd platform
make demo
```

This starts MinIO, a broker on `127.0.0.1:39092` and the console on
`http://127.0.0.1:48080/ui/` (user `kafscaleadmin`, password `kafscale`).
Segments land in the MinIO bucket `kafscale`. Topic auto-creation is on unless you set `KAFSCALE_AUTO_CREATE_TOPICS` first.

**2. Build and start kaf-mirror**

In a second terminal:

```bash
git clone https://github.com/scalytics/kaf-mirror.git && cd kaf-mirror
mkdir -p bin
go build -o bin/kaf-mirror ./cmd/kaf-mirror
go build -o bin/mirror-cli ./cmd/mirror-cli
./bin/kaf-mirror
```

KafScale supports nontransactional idempotent producers through both the broker
and Kubernetes proxy. Leave transactions disabled. See [producer guarantees](docs/protocol.md#idempotent-producers).
On first start kaf-mirror creates `admin@localhost` and prints a random password to its log (`logs/kaf-mirror.log`).

**3. Add both clusters and start a job**

```bash
./bin/mirror-cli login admin@localhost --password <password-from-log>
./bin/mirror-cli clusters add   # your source cluster
./bin/mirror-cli clusters add   # target: brokers 127.0.0.1:39092
./bin/mirror-cli jobs add       # pick source, target and topics
./bin/mirror-cli jobs start
./bin/mirror-cli jobs status full
```

`clusters add` and `jobs add` are interactive. Once the job runs, read the copy
back with any Kafka consumer against `127.0.0.1:39092`, and look at the
segments in the MinIO bucket.

For a real deployment, install KafScale with the Helm chart and a real S3
bucket (see `docs/quickstart.md`), and give the backup its own bucket,
credentials and keys so production credentials cannot reach it.

## Use Cases

- **Backup, not just replication.** Replication copies deletes, bad writes and
  compromised-credential damage to the standby. A copy on S3 with separate
  credentials (and S3 Object Lock, if you enable it on the bucket) survives
  them. See [Kafka backup vs replication](https://www.scalytics.io/kafka-backup-vs-replication).
- **DORA and NIS2 evidence.** Regulated teams need backups kept apart from
  production and restore tests they can show. See the
  [Kafka DORA and NIS2 checklist](https://www.scalytics.io/kafka-dora-nis2-checklist).
- **Long retention and replay.** Keep months of history at object storage
  prices and replay it with standard Kafka consumers, without load on the
  production cluster.

More on the backup pattern: [KafShield, Kafka backup and disaster recovery on S3](https://www.scalytics.io/kafshield).

## Examples

Go code imports `github.com/KafScale/platform/v2`; fetch it with `go get github.com/KafScale/platform/v2@v2.2.0`.

The examples and the written developer guide live in [KafScale/onboarding-tutorials](https://github.com/KafScale/onboarding-tutorials).

- [Developer guide](https://github.com/KafScale/onboarding-tutorials/tree/main/tutorial/101_kafscale-dev-guide)
- [Spring Boot app demo (E20)](https://github.com/KafScale/onboarding-tutorials/tree/main/tutorial/E20_spring-boot-kafscale-demo)
- [Flink demo (E30)](https://github.com/KafScale/onboarding-tutorials/tree/main/tutorial/E30_flink-kafscale-demo)
- [Spark demo (E40)](https://github.com/KafScale/onboarding-tutorials/tree/main/tutorial/E40_spark-kafscale-demo)

## Storage-native processors

- [Iceberg processor](addons/processors/iceberg-processor/user-guide.md#try-it-on-kind): write KFS records to Apache Iceberg tables and read them back with DuckDB.
- [KAFSQL](addons/processors/sql-processor/user-guide.md#try-it-on-kind): query KFS records directly with a Postgres client.

## Related projects

These open source projects come from the same team and work with KafScale:

- [KafClaw](https://github.com/KafClaw/KafClaw): agent runtime in Go that connects AI agents through Kafka topics. Its workshop setup runs on a KafScale broker and the KafScale LFS proxy.
- [KafGraph](https://github.com/scalytics/KafGraph): shared knowledge graph for agents. It runs as a KafScale processor and reads KafClaw group topics.
- [kafSIEM](https://github.com/scalytics/kafSIEM): entity graph over Kafka agent traffic and OSINT feeds. It can consume from KafScale.
- [kaf-mirror](https://github.com/scalytics/kaf-mirror): Kafka-to-Kafka replication, used for migrations into KafScale.
- [kshark-core](https://github.com/scalytics/kshark-core): Kafka connectivity diagnostics, and an example of how agents can use our tools to debug Kafka clusters.
- [infinimesh](https://infinimesh.org/): self-hosted IoT device platform. Its [Kafka addon](https://github.com/infinimesh/addons/blob/main/kafka/README.md) streams device data to KafScale.

The full list is at [scalytics.io/open-source](https://www.scalytics.io/open-source).

## Need it managed or supported?

KafScale is the open-source base of [Lascaris](https://www.scalytics.io/lascaris).
Scalytics can run it for you in your own cloud, or support your team running it
on-prem or air-gapped.

## Community

- License: Apache 2.0 (`LICENSE`)
- Contributing: `CONTRIBUTING.md`
- Code of Conduct: `CODE_OF_CONDUCT.md`
- Security: `SECURITY.md`
