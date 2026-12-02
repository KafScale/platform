---
layout: doc
title: "KafScale Release v1.0.0"
description: "Release notes for KafScale v1.0.0."
permalink: /releases/v1.0.0/
nav_title: v1.0.0
nav_order: 660
nav_group: Releases
---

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

# v1.0.0

Release date: 2025-12-20

## Highlights

- First stable release of Kafscale.
- Kafka protocol compatibility for core produce/fetch, consumer groups, and admin ops.
- Stateless brokers with S3-backed durability and etcd-backed metadata/offsets.
- Operator-based Kubernetes deployment with console UI and Prometheus metrics.

## Known limitations

- TLS/SASL authentication is planned for v1.5+ (see roadmap).
- No Kafka transactions, KRaft APIs, or embedded stream processing.

## Security fixes

- No known runtime vulnerabilities were fixed in this release.
