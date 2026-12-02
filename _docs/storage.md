---
layout: doc
title: "KafScale Storage Layer: Segments, Buffers, and S3"
description: "Storage package plan for immutable segments in S3."
permalink: /storage/
nav_title: Storage layer
nav_order: 530
nav_group: Reference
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

# Storage

This page was a storage-layer plan and is no longer the design reference.

For the current write path, read path, and cache, see [Architecture](/architecture/).
For produce flush policy (sync flush versus background flush), see [Produce flush policy](/operations/#produce-flush-policy-cost-vs-durability).
