---
layout: doc
title: "KafScale Release v1.5.0"
description: "Release notes for KafScale v1.5.0."
permalink: /releases/v1.5.0/
nav_title: v1.5.0
nav_order: 654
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

# v1.5.0

Release date: 2026-01-29

## Highlights

- Promoted auth/ACL v1.5 capabilities with wiring and coverage updates.
- Hardened proxy protocol parsing and per-group authorization behavior.
- Refined processor packaging and build alignment for the 1.5 release series.

## Bug fixes

- Fixed per-group authorization checks and proxy protocol parsing edge cases.
- Hardened proxy protocol handling to reduce malformed input exposure.
- Tidied the Iceberg processor module metadata.

## Maintenance

- Bumped controller-runtime and GitHub Actions tooling (checkout, CodeQL).
- Updated SQL processor build image baseline to Go 1.24.
- Bumped Helm chart versions for core and processor charts to align with v1.5.0.

## Security fixes

- No known runtime vulnerabilities were fixed in this release.
