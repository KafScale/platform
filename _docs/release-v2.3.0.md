---
layout: doc
title: "KafScale Release v2.3.0"
description: "Release notes for KafScale v2.3.0: post-quantum proxy TLS and the guard, downgrade protection, fixes for the guard and etcd, and the v2.2.0 to v2.3.0 upgrade."
permalink: /releases/v2.3.0/
nav_title: v2.3.0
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

Released 2026-12-08 (Europe/Malta). Tag `v2.3.0` on `main` at `6356d93`. The main Helm chart is version `2.3.0`. The processor charts are `0.3.2`. All charts default to application images tagged `v2.3.0`.

This is what changed since [v2.2.0](/releases/v2.2.0/).

## What's new

### Post-quantum proxy TLS and the guard

The proxy now logs and counts the key exchange of every TLS handshake on its Kafka and LFS HTTPS listeners, and warns about weak cryptography with the client address. Counters on the proxy health port are `kafscale_proxy_tls_handshakes_total`, `kafscale_proxy_tls_weak_total` and `kafscale_proxy_tls_rejected_total`.

The optional operator guard (`operator.proxyTLSFloorGuard.enabled`, off by default) protects the proxy TLS policy with ValidatingAdmissionPolicies and a stored `ClusterProxyTLSFloor`. Enabling it is a one-way move. It needs Kubernetes 1.30 or later. The proxy gets two profiles:

- `hybrid-cnsa` is the observation stage. The proxy prefers SecP384r1MLKEM1024, accepts every client and logs a warning with the client address.
- `pq-strict` accepts only pure ML-KEM-1024 on TLS 1.3. Only with the guard on does it reject clients. With the guard off, every profile and `requirePQ` only logs.

The Kafka listener refuses TLS 1.2 in every mode and lists those clients with the reason `old_tls`. Accepted weak sessions are logged at most 64 times per reason per minute.

The console shows the guard in a "Quantum guard" card in Cluster Health, with six states, and in a read-only Guard tab with the recent weak and rejected clients: IP, certificate subject, listener, reason, offered groups, count and proxy.

### Downgrade protection

With the guard on, only a cluster administrator may lower the proxy TLS policy of a KafscaleCluster, set `allowDowngrade`, or enable `spec.lfsProxy.allowSharedNamespace`. Turning the guard setting off keeps the admission policies and TLS floors of an operator-managed proxy, and lowering a retained strict policy still needs the administrator step.

### Dedicated proxy namespace

With the guard on, the operator proxy can run in its own namespace, annotated by an administrator with `kafscale.io/proxy-for`. The operator checks that the proxy namespace and the cluster namespace are isolated and reports the result in the conditions `ProxyNamespaceIsolated` and `BrokerNamespaceIsolated`.

## Fixes

- The LFS HTTPS listener presents its server certificate again ([#597](https://github.com/KafScale/platform/pull/597), closes [#591](https://github.com/KafScale/platform/issues/591)).
- TLS 1.2 clients are shown in the weak and rejected client list with the reason `old_tls` ([#597](https://github.com/KafScale/platform/pull/597), closes [#594](https://github.com/KafScale/platform/issues/594)).
- The Guard tab no longer runs into its 10 second deadline on the RBAC check. It reads the RBAC rules in batches and shows "Namespace isolation check timed out" or "Namespace isolation check unavailable" when the check fails ([#600](https://github.com/KafScale/platform/pull/600), closes [#592](https://github.com/KafScale/platform/issues/592)).
- An upgrade with `rbac.create=false` no longer leaves the proxy on the old version without a word. The cluster reports `GuardClientAccessReady=False` with a clear message and the proxy keeps reconciling ([#599](https://github.com/KafScale/platform/pull/599), closes [#593](https://github.com/KafScale/platform/issues/593)).
- Turning the guard off no longer blocks the proxy rollout, for an existing strict cluster, a new strict cluster or a cluster raised from `hybrid-cnsa` to `pq-strict`. The console card text for the guard-off state is corrected ([#601](https://github.com/KafScale/platform/pull/601), closes [#596](https://github.com/KafScale/platform/issues/596)).
- Fresh etcd members finish their first start in about 1 second instead of about 45 seconds ([#601](https://github.com/KafScale/platform/pull/601), closes [#598](https://github.com/KafScale/platform/issues/598)).
- Brokers flush buffered records, including an acks=0 tail, before a handover and on shutdown ([#508](https://github.com/KafScale/platform/pull/508)).
- SQL processor `WHERE` filters and topic name quoting, and the Iceberg processor handling of missing required columns ([#508](https://github.com/KafScale/platform/pull/508)).

## Upgrade

The upgrade from v2.2.0 has two stages. Stage A is a plain `helm upgrade` with the guard off and makes the cluster v2.3.0 with its data, offsets and storage layout. Stage B is optional and one way: enable the guard. The S3 storage layout does not change. Read the [upgrade guide for 2.2.0 to 2.3.0](/upgrade/v2.2.0-to-v2.3.0/) before you start.

[Full changelog](https://github.com/KafScale/platform/compare/v2.2.0...v2.3.0)
