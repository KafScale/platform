---
layout: doc
title: "KafScale Release v1.4.0"
description: "Release notes for KafScale v1.4.0."
permalink: /releases/v1.4.0/
nav_title: v1.4.0
nav_order: 656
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

# v1.4.0

Release date: 2026-01-06

## Highlights

- Added the Kafka proxy deployment and demo wiring.
- Rolled out broker StatefulSets with a smoother publish flow.
- Expanded Kafka API compatibility (Create/DeleteTopics v0-2, ListOffsets v0-4).
- Hardened platform ops: etcd restore isolation/recovery, operator snapshot e2e stability, and expanded metrics/Helm wiring.
- Added the stateless Iceberg table processor and templates.
- Introduced KafScale processors for ephemeral compute in streaming pipelines.
- Added a benchmark suite.

## Known limitations

- TLS/SASL authentication is planned for v1.5+ (see roadmap).

## Bug fixes

- #47: Iceberg demo stability fixes and output improvements.
- #44: etcd auto-restore race can overwrite data; fixed restore isolation/recovery.
- #43: consume error on unstable etcd.
- #42: HPA broker scale-out advertised metadata fixes.
- #36: Apache Flink source failure fixes plus ListOffsets v0-4 support.

## Security fixes

- No known runtime vulnerabilities were fixed in this release.
