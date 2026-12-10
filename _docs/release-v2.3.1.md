---
layout: doc
title: "KafScale Release v2.3.1"
description: "Release notes for KafScale v2.3.1: S3 health fixes, fetch error fix for kcat, TLS downgrade docs, and the plain upgrade from v2.3.0."
permalink: /releases/v2.3.1/
nav_title: v2.3.1
nav_order: 605
nav_group: Releases

---

<!--
Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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

# v2.3.1

v2.3.1 is a patch release. The main Helm chart is version `2.3.1`. The processor charts are `0.3.3`. All charts default to application images tagged `v2.3.1`.

This is what changed since [v2.3.0](/releases/v2.3.0/).

## Fixes

- Fetch error partitions now return empty record batches instead of null, in the broker and the proxy. kcat and other librdkafka clients no longer fail with `invalid MessageSetSize -1` ([#611](https://github.com/KafScale/platform/pull/611), closes [#608](https://github.com/KafScale/platform/issues/608)).
- A degraded object store no longer rejects Produce and Fetch. For example, normal Cloudflare R2 latency can be above the 500 ms warn threshold. Requests are blocked only while storage is unavailable. S3 health state changes are logged at WARN: transitions into unavailable always log, and other transitions are logged at most once every 5 seconds. The S3 health thresholds are configurable in the chart under `operator.s3Health` ([#611](https://github.com/KafScale/platform/pull/611), closes [#609](https://github.com/KafScale/platform/issues/609)).
- The broker S3 client no longer sends `Expect: 100-continue`, so an interim response cannot skew the request latency that S3 health measures ([#611](https://github.com/KafScale/platform/pull/611)).
- Brokers now stay ready when S3 is unavailable, and clients get retriable errors (KAFKA_STORAGE_ERROR, or a retriable Metadata answer from the proxy) instead of losing every connection. LFS and sql-processor uploads also stop sending `Expect: 100-continue` ([#620](https://github.com/KafScale/platform/pull/620), closes [#618](https://github.com/KafScale/platform/issues/618) and [#619](https://github.com/KafScale/platform/issues/619)).

## Docs

- The upgrade guide and the quantum resistance guide document how a cluster administrator lowers a retained strict proxy TLS policy to `hybrid-cnsa` after the guard is turned off ([#612](https://github.com/KafScale/platform/pull/612), closes [#610](https://github.com/KafScale/platform/issues/610)).

## Upgrade

A plain `helm upgrade` from v2.3.0 is enough. The S3 storage layout does not change.

[Full changelog](https://github.com/KafScale/platform/compare/v2.3.0...v2.3.1)
