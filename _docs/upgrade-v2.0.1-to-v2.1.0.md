---
layout: doc
title: "Upgrading from KafScale 2.0.1 to 2.1.0"
description: "Upgrade from v2.0.1 to v2.1.0, including idempotent producers and topic IDs."
permalink: /upgrade/v2.0.1-to-v2.1.0/
nav_title: "2.0.1 to 2.1.0"
nav_order: 613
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

# Upgrading from v2.0.1 to v2.1.0

This guide moves a v2.0.1 cluster to v2.1.0. Back to the [upgrade guide](/upgrade/). Release notes: [v2.1.0](/releases/v2.1.0/).

**S3 layout: no change.** Existing topic IDs and S3 keys are kept. See the [storage layout promise](/upgrade/storage-layout/).

## What changes

v2.1.0 adds nontransactional idempotent producers, committed reads, new IDs for recreated topics, native `kafscale-cli` release archives, and a local Compose quick start.

- **Wire and clients:** brokers and proxies accept `InitProducerId`, so idempotent producers work. Every broker and every proxy must be on v2.1.0 first.
- **Topic IDs:** deleting a topic and creating one with the same name assigns a new topic ID.
- **CRDs and Helm values:** no CRD change, and no required Helm value change.
- **Go module:** `go get github.com/KafScale/platform/v2@v2.1.0`.

### Idempotent producers

Upgrade every broker and every proxy to v2.1.0 before you enable idempotence
(`enable.idempotence=true`, or any default Java producer). A mixed cluster
rejects `InitProducerId`. Transactions remain unsupported. See
[protocol guarantees and limits](/protocol/#idempotent-producers).

### Topic IDs

Deleting a topic and creating one with the same name now assigns a new topic
ID. Clients that cached the old ID receive `UNKNOWN_TOPIC_ID` and must refresh
metadata. Existing topics keep their IDs across the upgrade, partition
expansion, restarts and operator reconciliation.

### Go module

Fetch the current module with:

```sh
go get github.com/KafScale/platform/v2@v2.1.0
```

v2.0.1 remains the first `/v2` release you can fetch; see [Go types](/upgrade/compatibility-reference/#go-types).

## Before you start

- Be on v2.0.1. If you are on 1.x, follow [1.x to 2.0.1](/upgrade/v1-to-v2.0.1/) first.
- Install Helm 3.14 or later.
- Run the upgrade from a checkout of the release: `git clone https://github.com/KafScale/platform.git`, then `git checkout v2.1.0`.
- If you set image tags yourself, for example `operator.image.tag` or `console.image.tag`, change them to `v2.1.0`. Otherwise the tags follow the chart.
- Keep idempotence off in your producers until every broker and proxy runs v2.1.0. Java producers enable it by default, so check the producers that talk to the cluster during the rollout.

## Steps

1. Upgrade the chart. The CRDs do not change in this hop.

```sh
helm upgrade --install kafscale deploy/helm/kafscale --namespace kafscale --reset-then-reuse-values
```

2. Wait until the brokers and proxies have rolled. Each restarted broker releases its leases on shutdown and the other brokers take them over.

```sh
kubectl -n kafscale get pods --watch
```

3. When every broker and every proxy runs v2.1.0, enable idempotent producers where you want them.

## Verify

```sh
kubectl -n kafscale get pods
kubectl get kafscaleclusters.v1.kafscale.io --all-namespaces
```

- Every pod is Ready.
- Every broker and proxy pod runs a v2.1.0 image. Check with `kubectl -n kafscale get pods -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.spec.containers[*].image}{"\n"}{end}'`.
- A producer with `enable.idempotence=true` can produce through the proxy.

## Can you go back?

**KafScale does not offer a supported rollback to v2.0.1.** The upgrade rewrites no S3 objects. Topic IDs are stored in the cluster metadata and producer IDs are allocated through etcd, and clients may have cached both. If you must roll back, do it before you enable idempotent producers and before any topic is deleted and created again.
