---
layout: doc
title: "KafScale Documentation: Stateless Kafka on S3"
description: Guides, reference, and architecture docs for KafScale.
permalink: /docs/
nav_title: Overview
nav_order: 10
nav_group: Get started
---

# Docs

Everything you need to run, operate, and extend KafScale.

KafScale keeps brokers stateless and moves processing into add-on services, so you can scale processors independently and keep broker fleets lean. See the [Iceberg Processor](/processors/iceberg/) for a concrete example.

## Get started

- [Try KafScale locally](/local-quickstart/)
- [Quickstart on Kubernetes](/quickstart/)
- [Connect your S3](/s3-connection/)
- [Install the CLI](/cli-install/)
- [Onboarding guide](/onboarding-guide/): E10–E50 progressive tutorial

## Use it

- [User guide](/user-guide/)
- Kafka tools: [Overview](/kafka-tools/), [Kafka CLI](/kafka-tools/kafka-cli/), [kcat](/kafka-tools/kcat/), [Kpow](/kafka-tools/kpow/)
- [Schema Registry](/schema-registry/)
- <span id="processors"></span>Processors: [SQL](/processors/sql/), [Iceberg](/processors/iceberg/)
- Large files: [LFS proxy](/lfs-proxy/), [Helm](/lfs-helm/), [SDKs](/lfs-sdks/), [Demos](/lfs-demos/)

## Run it

- [Operations](/operations/)
- [Security](/security/)
- [mTLS authentication](/kafka-authentication/)
- [Is KafScale quantum resistant?](/quantum-resistant/)
- [Latency and batching](/latency/)
- [Metrics](/metrics/)
- [Grafana](/grafana/)
- [S3 health](/s3-health/)
- [MCP](/ops-mcp/)

## How-to

- [Cloudflare R2](/howto/cloudflare-r2/): 10 GB of storage free each month and no egress fees
- [Quantum-ready encryption](/howto/quantum-ready-encryption/): hybrid post-quantum TLS on the proxy, step by step
- [Migrate from WarpStream](/migrate-from-warpstream/)
- [Bento](/bento/)

## Reference

- [Protocol](/protocol/)
- [Ops API](/ops-api/)
- [Storage format](/storage-format/)
- [Storage layer](/storage/)
- [Benchmarks](/benchmarks/)

## Releases

- [Release notes](/releases/)
- [Upgrade guide](/upgrade/)
- [v2.3.1](/releases/v2.3.1/)
- [v2.3.0](/releases/v2.3.0/)
- [v2.2.0](/releases/v2.2.0/)
- [v2.1.0](/releases/v2.1.0/)
- [v2.0.1](/releases/v2.0.1/)

## Project

- [Philosophy](/overview/)
- [Roadmap](/roadmap/)
- [FAQ](/faq/)
- [Development](/development/)
- [Contributing](/contributing/)

Also on the site: [Architecture](/architecture/), a [comparison](/comparison/) with other platforms, the [rationale](/rationale/), and [supported storage](/supported/).
