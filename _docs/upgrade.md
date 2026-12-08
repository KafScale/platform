---
layout: doc
title: "KafScale Upgrade Guide"
description: "Upgrade KafScale one release at a time. S3 storage layout is stable from 2.3."
permalink: /upgrade/
nav_title: "Upgrade guide"
nav_order: 610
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

# KafScale upgrade guide

Upgrade one release at a time, in order. Each page tells you what changes, what to do before you start, the commands, how to verify, and whether you can go back.

**S3 storage layout is stable from KafScale 2.3.** From v2.3.0, KafScale does not change the S3 layout of a running cluster, except when a serious issue forces a change. Then the release ships a clear migration and calls it out in its upgrade notes. Read the [storage layout promise](/upgrade/storage-layout/).

**2.2.0 to 2.3.0: a plain upgrade is the migration, security is a separate opt-in.** v2.3.0 does not enable security automatically. Step 1 is the plain `helm upgrade`, which makes the cluster 2.3.0 with its data, offsets and storage layout. Step 2 is optional and one way: enable the quantum guard, whose hook Job upgrades the KafScale CRDs and enforces the proxy TLS policy. Until you do that, or apply the CRDs by hand, the operator reports `KafscaleClusterCRDCurrent=False` on every cluster, which is expected. See [2.2 to 2.3](/upgrade/v2.2.0-to-v2.3.0/).

## Choose your hop

| You are on | You are going to | Guide | S3 layout change | Can you go back? |
| --- | --- | --- | --- | --- |
| v1.6.3 | v2.0.1 | [1.x to 2.0.1](/upgrade/v1-to-v2.0.1/)[^v200] | No for segments. New LFS prefix, dual-read. | No |
| v2.0.1 | v2.1.0 | [2.0.1 to 2.1.0](/upgrade/v2.0.1-to-v2.1.0/) | No | Not supported |
| v2.1.0 | v2.2.0 | [2.1 to 2.2](/upgrade/v2.1.0-to-v2.2.0/) | etcd snapshots only | Not supported |
| v2.2.0 | v2.3.0 | [2.2 to 2.3](/upgrade/v2.2.0-to-v2.3.0/) | No | Not supported. The optional guard step is one way. |

## Before every hop

- Use Helm 3.14 or later.
- Run the commands from a checkout of the release you are upgrading to.
- Upgrade the chart with `--reset-then-reuse-values`. It keeps your values and takes the chart defaults for new keys.
- Helm does not upgrade the `crds/` directory. Apply the CRDs when the hop page says so.
- If you set image tags yourself, change them to the new version.
- Take an etcd snapshot, and check that the data bucket is the one you expect. Do not rename a running cluster's bucket or prefix.

## More

- [Storage layout promise](/upgrade/storage-layout/)
- [Compatibility reference](/upgrade/compatibility-reference/): compatibility boundaries, Go types and API, LFS checksum behavior
- [Release notes](/releases/)
- [v2.3.0 release notes](/releases/v2.3.0/)
- [Post-quantum proxy TLS and the guard](/kafka-authentication/#post-quantum-key-exchange)

[^v200]: v2.0.0 was tagged first but cannot be fetched as a Go module. Use v2.0.1.
