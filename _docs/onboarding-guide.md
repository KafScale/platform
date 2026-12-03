---
layout: doc
title: "KafScale Onboarding Guide: Clients to Stream Processing"
description: Progressive tutorial from basic Kafka clients to stream processing with KafScale.
permalink: /onboarding-guide/
nav_title: Onboarding guide
nav_order: 60
nav_group: Get started
---

<!--
Copyright 2025-2026 Alexander Alten (novatechflow), KafScale (novatechflow.com).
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

# Onboarding Guide

A progressive tutorial collection that takes you from basic Kafka client operations to full stream-processing pipelines on KafScale.

**Where the code lives:** all examples and the written developer guide are in [github.com/KafScale/onboarding-tutorials](https://github.com/KafScale/onboarding-tutorials). Clone it next to the platform checkout.

```bash
git clone https://github.com/KafScale/onboarding-tutorials.git
```

## Who this is for

- Developers new to KafScale who already know the basics of Apache Kafka
- Teams evaluating KafScale as a drop-in Kafka replacement
- Anyone wanting hands-on experience with KafScale's stateless-broker architecture

## Prerequisites

- Docker 20.10+ with Docker Compose v2.20+
- JDK 17+ and Maven 3.6+
- [kcat](https://github.com/edenhill/kcat#install), make, curl, lsof and git
- Node.js 18+ for E50 only
- Apache Spark 3.5.x for E40 only
- kubectl, kind and helm only for the Kubernetes chapter
- Basic understanding of Kafka concepts (topics, producers, consumers, consumer groups)

## Start KafScale

Start with the [local quickstart](/local-quickstart/). It runs the whole platform in Docker Compose, and the proxy listens on `127.0.0.1:9093`.

```bash
git clone https://github.com/KafScale/platform.git
(cd platform/deploy/docker-compose && docker compose up -d --wait)
```

The bootstrap server for every example is `127.0.0.1:9093`. Use `127.0.0.1` rather than `localhost`, because on hosts where `localhost` resolves to `::1` first, clients try an address that nothing listens on. Product images default to the published `v2.2.0` tag.

## Learning path

Work through the examples in order. Each builds on concepts from the previous one.

| Example | Framework | What you learn | Skill level | Time |
|---------|-----------|----------------|-------------|------|
| **E10** | Pure Java | Produce/consume basics, KafScale-specific config | Beginner | 15 min |
| **E20** | Spring Boot | REST API integration, profiles, Docker deployment | Beginner | 20 min |
| **E30** | Apache Flink | Stateful streaming, 3 deployment modes | Intermediate | 30 min |
| **E40** | Apache Spark | Structured streaming, DataFrame API, checkpoints | Intermediate | 30 min |
| **E50** | JavaScript/Node.js | Web UI, agent integration, KafkaJS client | Intermediate | 20 min |

Total time: ~2 hours for the full path, or ~35 minutes for the minimal path (E10 + E20).

---

## E10: Java Kafka Client

**Directory:** [`tutorial/E10_java-kafka-client-demo/`](https://github.com/KafScale/onboarding-tutorials/tree/main/tutorial/E10_java-kafka-client-demo)

The starting point. Uses the standard `kafka-clients` library to list topics, create a topic, produce 25 messages, and consume 5 messages.

**Key KafScale configuration:**
- The sample defaults to `acks=all` and nontransactional idempotence (`--idempotence=true`). From v2.1.0 that is supported. Leave `transactional.id` unset. Transactions remain unsupported.
- Bootstrap server: `127.0.0.1:9093` (the Compose quickstart proxy)

```bash
cd onboarding-tutorials/tutorial/E10_java-kafka-client-demo
mvn clean package exec:java
```

Or pass explicit flags:

```bash
mvn clean package exec:java -Dexec.args="--bootstrap=127.0.0.1:9093 --topic=demo-topic-1 --produce-count=10 --consume-count=10 --acks=all --idempotence=true"
```

---

## E20: Spring Boot

**Directory:** [`tutorial/E20_spring-boot-kafscale-demo/`](https://github.com/KafScale/onboarding-tutorials/tree/main/tutorial/E20_spring-boot-kafscale-demo)

A REST API that produces and consumes orders through KafScale, with a Bootstrap 5 web UI on port 8093.

**REST endpoints:**

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/api/orders` | Create and send an order to Kafka |
| `GET` | `/api/orders` | List consumed orders (in-memory) |
| `GET` | `/api/orders/cluster-info` | View cluster metadata and topics |
| `POST` | `/api/orders/test-connection` | Test Kafka connectivity |
| `GET` | `/actuator/prometheus` | Prometheus metrics |

**Deployment profiles:** see [Common configuration](#common-configuration) below.

```bash
cd onboarding-tutorials/tutorial/E20_spring-boot-kafscale-demo
mvn clean package
java -jar target/spring-boot-kafscale-demo-1.0.0.jar
# Or with Docker, joined to the Compose network:
docker build -t kafscale-spring-demo:dev .
docker run --rm -p 8093:8093 --network docker-compose_kafscale \
  -e SPRING_KAFKA_BOOTSTRAP_SERVERS=broker:9092 \
  -e SPRING_KAFKA_ADMIN_PROPERTIES_BOOTSTRAP_SERVERS=broker:9092 \
  kafscale-spring-demo:dev
```

The proxy advertises `127.0.0.1:9093`, which a container cannot reach, so the container uses the broker service on the Compose network. The network is named `<compose project>_kafscale`.

---

## E30: Apache Flink

**Directory:** [`tutorial/E30_flink-kafscale-demo/`](https://github.com/KafScale/onboarding-tutorials/tree/main/tutorial/E30_flink-kafscale-demo)

A Flink streaming job that performs word counts across message headers, keys, and values separately, tracking statistics for missing fields.

**Three deployment modes:**

1. **Standalone Java**: runs locally with embedded Flink mini-cluster (Web UI at `localhost:8091`)
2. **Docker standalone cluster**: Flink JobManager + TaskManager containers on the Compose network (Web UI at `localhost:8081`)
3. **Kubernetes cluster**: deploy with the manifests in `deploy/demo` (see [chapter 07 step 3](https://github.com/KafScale/onboarding-tutorials/blob/main/tutorial/101_kafscale-dev-guide/07-flink-wordcount-demo.md) or the [E30 README](https://github.com/KafScale/onboarding-tutorials/tree/main/tutorial/E30_flink-kafscale-demo))

```bash
cd onboarding-tutorials/tutorial/E30_flink-kafscale-demo
# Standalone:
make run-jar-standalone
# Docker:
make up
make submit-local
```

---

## E40: Apache Spark

**Directory:** [`tutorial/E40_spark-kafscale-demo/`](https://github.com/KafScale/onboarding-tutorials/tree/main/tutorial/E40_spark-kafscale-demo)

Structured streaming with micro-batch execution. Groups word counts by field type (header, key, value) using the DataFrame API.

**Checkpointing:**
- Default location: `/tmp/kafscale-spark-checkpoints`
- Supports durable storage (NFS, S3) for production
- `failOnDataLoss` flag controls behavior on offset conflicts

```bash
cd onboarding-tutorials/tutorial/E40_spark-kafscale-demo
make run-jar-standalone
```

`make run-jar-standalone` builds the jar and runs it with `spark-submit`, so set `SPARK_HOME` or put `spark-submit` on your `PATH`.

---

## E50: JavaScript / Node.js

**Directory:** [`tutorial/E50_JS-kafscale-demo/`](https://github.com/KafScale/onboarding-tutorials/tree/main/tutorial/E50_JS-kafscale-demo)

A Node.js application using KafkaJS with an interactive Kanban board UI (drag-and-drop task management) and real-time WebSocket monitoring.

**Agent architecture:** queue-driven with Kafka topics for orchestration. Requests flow through `agent_requests` to the agent service, and responses return on `agent_responses`.

```bash
cd onboarding-tutorials/tutorial/E50_JS-kafscale-demo
make install
make setup
make run-agent   # terminal 1
npm start        # terminal 2, or make run-web
# Open http://localhost:3000
```

---

## Common configuration

The Spring Boot examples use deployment profiles. E10 is a plain Java client and takes `--bootstrap=` (or `KAFSCALE_BOOTSTRAP_SERVERS`) instead.

| Profile | Bootstrap server | Use case |
|---------|-----------------|----------|
| `default` | `127.0.0.1:9093` | Local development against the Compose quickstart |
| `cluster` | `kafscale-broker:9092` | The E20 in-cluster profile (the `application.yml` default) |
| `local-lb` | `localhost:59092` | Remote cluster through a load balancer you provide. It is not part of the Compose path |

Activate a Spring profile with `--spring.profiles.active=cluster` or the `SPRING_PROFILES_ACTIVE` environment variable.

Broker pods of a cluster created with the operator advertise per-pod names, for example `demo-broker-0.demo-broker-headless.kafscale.svc.cluster.local:9092` for the quickstart `demo` cluster in namespace `kafscale`. These resolve only inside the cluster, so run clients as Pods there. `kubectl port-forward` to the broker cannot work. The `demo-broker.kafscale.svc.cluster.local:9092` Service name works as the bootstrap address from inside the cluster.

Environment variables common across examples:

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFSCALE_BOOTSTRAP_SERVERS` | `127.0.0.1:9093` | KafScale bootstrap address (E10, E30, E40) |
| `KAFSCALE_TOPIC` | *(varies by example)* | Target topic name |

---

## Developer guide

The [`101_kafscale-dev-guide/`](https://github.com/KafScale/onboarding-tutorials/tree/main/tutorial/101_kafscale-dev-guide) contains an 8-chapter written guide covering:

1. **Introduction**: what KafScale is, architecture overview, limitations
2. **Quick Start**: run the Docker Compose stack and E10
3. **Spring Boot Configuration**: configure your application for KafScale
4. **Running Your Application**: E20 against the Compose stack, and how to run it in Kubernetes
5. **Troubleshooting**: common issues and fixes
6. **Next Steps**: production deployment guidance
7. **Flink Word Count Demo**: stream processing with Flink (E30)
8. **Spark Word Count Demo**: stream processing with Spark (E40)

Core path (chapters 1 to 6): ~45 to 60 minutes. Each stream processing chapter adds 20 to 30 minutes.

## Next steps

- [Local quickstart](/local-quickstart/): the Docker Compose stack used throughout this guide
- [Quickstart](/quickstart/): install the KafScale operator with Helm and create your first topic
- [User Guide](/user-guide/): full reference for operating KafScale
- [Architecture](/architecture/): how stateless brokers and S3 storage work together
