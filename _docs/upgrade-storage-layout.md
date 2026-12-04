---
layout: doc
title: "KafScale S3 Storage Layout Promise"
description: "From KafScale 2.3, the S3 storage layout is stable except when a serious issue forces a change."
permalink: /upgrade/storage-layout/
nav_title: "Storage layout"
nav_order: 611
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

# S3 storage layout promise

**From KafScale 2.3, the S3 storage layout is stable.** From v2.3.0 (to be tagged), KafScale does not change the S3 layout of a running cluster, except when a serious issue forces a change. If that ever happens, the release ships a clear migration and calls it out in that release's upgrade notes.

Back to the [upgrade guide](/upgrade/).

## What the promise covers

The promise covers the keys that KafScale writes and reads itself. In the cluster bucket (`spec.s3.bucket`) they are:

| Data | Key layout | Notes |
| --- | --- | --- |
| Segments and indexes | `<namespace>/<topic>/<partition>/segment-<offset>.kfs` and `segment-<offset>.index` | `<offset>` is the base offset, zero padded to 20 digits. `<namespace>` is the `KafscaleCluster` namespace on an operator cluster. |
| Recreated topics | `<namespace>/<topic>@<generation>/<partition>/...` | A topic deleted and created again gets a new generation. Generation 0 keeps the bare topic name, so topics from 1.x and 2.x keep their keys. |
| LFS objects | `<namespace>/@lfs/<topic>/<yyyy>/<mm>/<dd>/obj-<uuid>` | The topic part is `<topic>@<generation>` for a recreated topic. The proxy still reads the 1.x prefix `<namespace>/<topic>/lfs/`. |
| Schema registry objects | `<namespace>/@schemas/sha256/...`, `<namespace>/@schemas/ids/...` and `<namespace>/@schemas/probe/` | Schema metadata itself lives in etcd. |
| etcd snapshots | `_kafscale/etcd-snapshots/<namespace>/<cluster>/<timestamp>.db` and `.sha256` | `operator.etcdSnapshot.prefix` sets the base prefix. The operator always appends `<namespace>/<cluster>`. The `_kafscale/` prefix is reserved. |
| Snapshot access probes | `<prefix>/<namespace>/<cluster>/health/` in the snapshot bucket | The default prefix is `_kafscale/etcd-snapshots`. These keys already sit under the reserved `_kafscale/` prefix. Probe objects are temporary. |
| Startup probes | `__health/` | `KAFSCALE_S3_PROBE_PREFIX` (Helm `operator.s3Probe.prefix`) moves it. Probe objects are temporary. |

The 1.x LFS prefix is read for old objects only. New writes never use it.

The promise does not cover Iceberg tables. The Iceberg processor writes table data and metadata under the warehouse you configure, and those locations follow that warehouse setting. They are not part of the KafScale segment layout.

## What an exception must include

If a serious issue, for example a durability or security problem, forces a layout change, the release must come with all of the following:

- A written reason: what would break if the layout stayed as it is.
- A migration that existing objects can follow. KafScale prefers reading both the old and the new keys (dual-read). If that is not possible, the release documents a copy procedure with the exact commands.
- Upgrade notes for that release that say which prefixes change, what to run before the upgrade, how to verify the result, and when the old path is no longer read.
- No silent cutover. A change of the layout is never applied without the notes.

## Do not rename a running cluster's bucket or prefix

Do not change `spec.s3.bucket`, or move the data of a running cluster to another bucket or prefix by yourself. KafScale does not rewrite existing objects when these settings change, so the cluster would no longer find its segments.

To move data, create a new cluster and copy or restore the data, or follow a documented recovery procedure.

## History before 2.3

These are the layout changes in earlier releases. Each one is already covered by the hop guides.

| Release | Change | How it was handled |
| --- | --- | --- |
| v2.0.x | New LFS writes go to `<namespace>/@lfs/<topic>/`. | Dual-read. The proxy still reads the 1.x prefix. Old objects are not copied. See [1.x to 2.0.1](/upgrade/v1-to-v2.0.1/). |
| v2.0.x | A topic deleted and created again uses `<topic>@<generation>`. | Existing topics keep their keys. See [1.x to 2.0.1](/upgrade/v1-to-v2.0.1/#topic-names). |
| v2.0.x | Schema registry objects under `<namespace>/@schemas/`. | New objects only, nothing to migrate. |
| v2.2.0 | etcd snapshots move from the bucket `kafscale-etcd-<namespace>-<cluster>` to `_kafscale/etcd-snapshots/<namespace>/<cluster>/` in the cluster bucket. | Copy the old snapshots before the upgrade. A temporary read fallback exists in 2.2 and 2.3 and is removed in 2.4. See [2.1 to 2.2](/upgrade/v2.1.0-to-v2.2.0/). |

The segment and index keys have not changed since 1.0.
