---
layout: doc
title: "KafScale Release v1.3.0"
description: "Release notes for KafScale v1.3.0."
permalink: /releases/v1.3.0/
nav_title: v1.3.0
nav_order: 657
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

# v1.3.0

Release date: 2025-12-28

## Highlights

- Fixed advertised broker metadata and added external access e2e coverage.
- Improved Kafka client compatibility (including Java producer) with expanded e2e tests.
- Streamlined Kafka CLI setup by skipping kind image load.

## Known limitations

- TLS/SASL authentication is planned for v1.5+ (see roadmap).
- No Kafka transactions, KRaft APIs, or embedded stream processing.

## Security fixes

- No known runtime vulnerabilities were fixed in this release.
