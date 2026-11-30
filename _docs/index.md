---
layout: doc
title: "KafScale Documentation: Stateless Kafka on S3"
description: Guides, reference, and architecture docs for KafScale.
permalink: /docs/
nav_title: Overview
nav_order: 1
---

# Docs

Everything you need to run, operate, and extend KafScale.

KafScale keeps brokers stateless and moves processing into add-on services, so you can scale processors independently and keep broker fleets lean. See the [Iceberg Processor](/processors/iceberg/) for a concrete example.

## Get started

- [Project overview](/overview/)
- [Try it locally](/local-quickstart/)
- [Install the CLI](/cli-install/)
- [Quickstart](/quickstart/)
- [User guide](/user-guide/)
- [v2.1.0 release notes](/releases/v2.1.0/)
- [Onboarding Guide](/onboarding-guide/): E10–E50 progressive tutorial
- [Architecture](/architecture/)

## Configure and operate

- [Environment variable index](/operations/#environment-variable-index)
- [MCP](/ops-mcp/)
- [Operations](/operations/)
- [Schema registry](/schema-registry/)
- [Security](/security/)

## How-to

- [How to run KafScale on Cloudflare R2](/howto/cloudflare-r2/): 10 GB of storage free each month and no egress fees

## Kafka tools

- [How to work with Kafka tools and KafScale](/kafka-tools/): what tools see and which admin APIs work
- [Kafka CLI](/kafka-tools/kafka-cli/)
- [kcat](/kafka-tools/kcat/)
- [Kpow](/kafka-tools/kpow/)
- [Bento](/bento/)

## Reference

- [Protocol](/protocol/)
- [Ops API](/ops-api/)
- [Metrics](/metrics/)
- [Grafana](/grafana/)
- [Latency and batching](/latency/)
- [Benchmarks](/benchmarks/)
- [Installing with Helm](/operations/#installing-with-helm)
- [Storage format](/storage-format/)
- [Storage layer](/storage/)
- [S3 health](/s3-health/)
- [Upgrade guide](/upgrade-compatibility/)
- [Release notes](/releases/)

## Large File Support (LFS)

- [LFS Proxy](/lfs-proxy/): claim-check proxy for large binary payloads via S3 and Kafka
- [LFS Helm Deployment](/lfs-helm/): Kubernetes deployment and configuration
- [LFS Client SDKs](/lfs-sdks/): Java, Python, JS, and browser SDKs
- [LFS Demos](/lfs-demos/): runnable demos from local IDoc processing to full Kubernetes pipelines

## Processors

- [Iceberg Processor](/processors/iceberg/)
- [SQL Processor (KAFSQL)](/processors/sql/)

## Project

- [Roadmap](/roadmap/)
- [FAQ](/faq/)
- [Comparison](/comparison/)
- [Rationale](/rationale/)
- [Supported storage](/supported/)
- [Development](/development/)
- [Contributing](/contributing/)
