---
layout: doc
title: "Upgrading from KafScale 2.2.0 to 2.3.0"
description: "Upgrade from v2.2.0 to v2.3.0, including the optional one-way proxy TLS floor guard."
permalink: /upgrade/v2.2.0-to-v2.3.0/
nav_title: "2.2 to 2.3"
nav_order: 615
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

# Upgrading from v2.2.0 to v2.3.0

This guide moves a v2.2.0 cluster to v2.3.0. v2.3.0 is to be tagged, so the commands below name the tag you will check out once it exists. Back to the [upgrade guide](/upgrade/).

**S3 layout: no change.** v2.3.0 does not move segments, LFS objects, schemas or snapshots. The [storage layout promise](/upgrade/storage-layout/) starts with this release.

The upgrade has two stages:

| Stage | What it does | Required |
| --- | --- | --- |
| A. Software hop | Upgrade the CRDs and the chart with the guard off. | Yes |
| B. Enable the guard | Enable quantum resistant proxy key exchange. | No, and it is a one-way move |

## What changes

Stage A:

- **Broker shutdown:** brokers flush buffered records, including an acks=0 tail, on `KAFSCALE_FLUSH_INTERVAL_MS` and before a handover, then release their leases on shutdown. The operator sets the broker termination grace period to 60 seconds (`operator.brokerTerminationGracePeriodSeconds`). The upgrade restarts brokers once, one at a time. See [Produce and Fetch responses](/protocol/#produce-and-fetch-responses).
- **CRD:** the `KafscaleCluster` CRD gains `spec.proxy.tls.pq` and `spec.lfsProxy.namespace`. Helm does not upgrade the `crds/` directory, so you apply it. Without it the API server drops these fields.
- **Chart defaults:** the chart installs no admission policy, no floor and no hook Job. The operator ClusterRole gains access to `clusterproxytlsfloors`, which is harmless while the guard is off.
- **Go 1.27 for source builds:** building from source needs Go 1.27 or later. The proxy uses the ML-KEM-1024 key exchange and ML-DSA certificate support that Go 1.27 added to `crypto/tls` and `crypto/x509`. Release images are already built.
- **SQL processor:** `WHERE` filters and topic name quoting change. See the [SQL processor user guide](https://github.com/KafScale/platform/blob/main/addons/processors/sql-processor/user-guide.md){:target="_blank" rel="noopener noreferrer"}.
  - `WHERE` is joined with `AND` on `_partition`, `_offset`, `_ts` and `_key`. Joins do not accept `WHERE` filters.
  - `_ts` accepts epoch milliseconds or a quoted timestamp such as `'2026-01-01 10:00:00'`, `'2026-01-01T10:00:00Z'` or `'2026-01-01'`. Use `LAST <duration>` for a window relative to now. A bare number is milliseconds, so epoch seconds match nothing. A timestamp without a zone is UTC. A date without a time is 00:00:00.000 UTC, so `_ts <= '2026-01-01'` leaves out the rest of that day. `BETWEEN` includes both ends. `<` and `>` are exact to the millisecond.
  - `_key = '<text>'` compares the record key. Double a single quote to write one inside the text.
  - Topic names that contain a hyphen or keep their case must be double quoted, for example `FROM "Orders"` or `FROM "c-zstd"`. Unquoted names are lowercased, so `FROM Orders` looks for `orders` and fails with `unknown topic` when only `Orders` exists. Qualified columns and aliases follow the same rule.
  - A query on a topic that has no current data and is not known to the metadata fails with `unknown topic`. Old segments of a deleted topic do not count. A known topic without data returns zero rows. The metadata is a cached snapshot, so a topic created in the last few seconds can report `unknown topic` until the snapshot refreshes.
- **Iceberg processor:** a record with no usable value for a `required: true` column is skipped and counted as `missing_required`. Only topics named in `mappings` are listed. A verified segment footer is remembered while the segment stays in the listing. See the [Iceberg processor user guide](https://github.com/KafScale/platform/blob/main/addons/processors/iceberg-processor/user-guide.md){:target="_blank" rel="noopener noreferrer"}.
- **etcd snapshot fallback:** the fallback to the old snapshot bucket from the 2.2 upgrade is still in v2.3.0. v2.4 removes it. If you skipped the snapshot copy in the [2.1 to 2.2 guide](/upgrade/v2.1.0-to-v2.2.0/#before-you-start), do it now.

Stage B (optional):

- **Admission policies and floors:** ValidatingAdmissionPolicies and bindings are installed. They are cluster wide and use `failurePolicy: Fail`. A cluster scoped `ClusterProxyTLSFloor` records the proxy TLS policy so it cannot be lowered silently.
- **Hook Job:** a Helm hook Job installs the floor CRD. It runs before and after install and upgrade.
- **Proxy:** the proxy refuses clients that do not negotiate the required key exchange. The proxy pods restart when the policy is applied.
- **Cluster wide `externalIPs` denial:** while a floor is active, `spec.externalIPs` is denied on every Service unless an administrator labels the Namespace `kafscale.io/allow-external-ips: "true"`.
- **Operator restart:** the operator restarts because the guard sets `KAFSCALE_PROXY_TLS_GUARD=true` on it.
- **Finalizer:** clusters with the LFS proxy enabled get the finalizer `kafscale.io/proxy-cleanup`.
- **Cluster namespace:** while a floor is active, a user who is not the operator, a member of `system:masters`, or a subject listed in `proxy.guard.trustedSubjects` or `proxy.guard.trustedControllers` cannot write a NetworkPolicy that selects the brokers, run a Pod that uses the identity Secret, change the broker StatefulSet, or exec, attach or port-forward into a broker Pod. The StatefulSet and ReplicaSet controllers may still create the broker and in-namespace proxy Pods. With a dedicated proxy namespace the operator also checks the cluster namespace and holds `Ready` at False with the condition `BrokerNamespaceIsolated` and the reason `BrokerNamespaceNotIsolated` until other users lose those rights and the right to read Secrets there. See [Admission policies](../kafka-authentication.md#admission-policies).
- **Proxy pod spec:** the operator writes the whole proxy pod spec, so anything added by hand, such as an init container, is removed on the next reconcile.

## Before you start

- Be on v2.2.0. If you are on an older release, follow the earlier hop guides first.
- Install Helm 3.14 or later.
- Run the upgrade from a checkout of the release: `git clone https://github.com/KafScale/platform.git`, then `git checkout v2.3.0`.
- If you set image tags yourself, for example `operator.image.tag` or `console.image.tag`, change them to `v2.3.0`. Otherwise the tags follow the chart.
- If you want a different broker shutdown grace period, set `operator.brokerTerminationGracePeriodSeconds` before the upgrade.
- Do not enable the guard in the same upgrade. Finish Stage A first.

## Steps

### Stage A: software hop (guard off)

1. Apply the CRDs and wait for them.

```sh
kubectl apply --server-side --force-conflicts --field-manager=kafscale-crd-upgrade -f deploy/helm/kafscale/crds/
kubectl wait --for=condition=Established crd/kafscaleclusters.kafscale.io crd/kafscaletopics.kafscale.io
```

2. Upgrade the chart with the default guard setting.

```sh
helm upgrade --install kafscale deploy/helm/kafscale --namespace kafscale --reset-then-reuse-values
```

3. Wait for the operator and the brokers to roll.

```sh
kubectl -n kafscale get pods --watch
```

### Stage B: enable the guard (optional, one way)

**Stage B moves the cluster to 2.3.0 with quantum resistant proxy key exchange, and it cannot be undone.** KafScale does not offer a way back to 2.2 after this step. Turning `operator.proxyTLSFloorGuard.enabled` off later does not roll anything back. The cluster stays on 2.3.0 and the extra security stays in place. Nothing else changes.

Here "quantum resistant" means the key exchange of the Kafka listener and the LFS HTTPS listener. Certificates and signatures stay classical unless you install ML-DSA certificates. See [Post-quantum key exchange](/kafka-authentication/#post-quantum-key-exchange) for the profiles and their limits.

Check these first:

- Kubernetes 1.30 or later, because the chart installs ValidatingAdmissionPolicies.
- `spec.security.tlsSecretRef` is set on the cluster, because the policy needs proxy TLS.
- The operator runs with its own service account. The chart does this by default (`serviceAccount.create=true`).
- Every client that connects through the proxy can negotiate the profile you choose. `hybrid-cnsa` uses SecP384r1MLKEM1024, which Go 1.26 and later clients offer by default. `pq-strict` uses ML-KEM-1024 only, and clients must offer it explicitly.
- A proxy in a dedicated namespace needs the administrator annotation `kafscale.io/proxy-for` on that Namespace. See [Dedicated proxy namespace](/kafka-authentication/#dedicated-proxy-namespace).
- Services that already set `spec.externalIPs` are listed by the operator and the hook Job. Remove the field or label the Namespace `kafscale.io/allow-external-ips: "true"`.
- With a dedicated proxy namespace, only administrators, the operator and the Kubernetes controllers should write Pods, workloads, Services or NetworkPolicies in the cluster namespace, or read its Secrets. Otherwise the cluster stays not ready with `BrokerNamespaceNotIsolated`.

1. Check for weak certs and clients before you enable. The proxy already logs these on every start and on accepted sessions, including with the guard off. The messages and metric names below are the exact strings the proxy writes. See [Logs and metrics](/kafka-authentication/#logs-and-metrics).

On the operator-managed proxy, the health port is 9094 by default (`spec.lfsProxy.health.port`). The standalone Helm proxy uses `proxy.health.port`, also 9094 by default.

```sh
kubectl -n NAMESPACE logs deploy/CLUSTER-lfs-proxy --tail=200 | grep -E "proxy TLS key exchange policy|weak proxy TLS cryptography|proxy TLS handshake"
kubectl -n NAMESPACE port-forward deploy/CLUSTER-lfs-proxy 9094:9094
# then: curl -s localhost:9094/metrics | grep kafscale_proxy_tls
```

At every proxy start you should see:

```
msg="proxy TLS key exchange policy" profile=hybrid-cnsa require_pq=true groups=[SecP384r1MLKEM1024]
```

The attributes are `profile`, `require_pq` and `groups`. If the profile is `pq-strict`, there is also:

```
msg="TLS profile pq-strict: AES-256 is not enforced because Go fixes the TLS 1.3 cipher suites, so AES-128 may be negotiated" profile=pq-strict
```

If a profile is set and the server leaf key is not ML-DSA, once per certificate:

```
msg="weak proxy TLS cryptography" reason=classical_cert detail="the leaf certificate key is not ML-DSA" listener=kafka role=server ...
msg="TLS profile hybrid-cnsa is set but the certificate is classical, so the server identity is not quantum resistant" listener=kafka ...
```

Accepted sessions log one line per minute per listener and reason. When lines were dropped, the next line includes `suppressed` set to the number dropped:

```
msg="proxy TLS handshake" listener=kafka negotiated_group=X25519 pq=false ...
msg="weak proxy TLS cryptography" listener=kafka reason=classical_kex detail="the key exchange group is not an ML-KEM hybrid or ML-KEM" negotiated_group=X25519
msg="weak proxy TLS cryptography" listener=kafka reason=old_tls detail="the connection uses a TLS version below 1.3"
msg="weak proxy TLS cryptography" listener=kafka reason=weak_suite detail="the cipher suite is not AES-256"
```

`classical_cert` on a client (peer) certificate is counted on every handshake; the log is rate limited. An ML-DSA leaf with a classical issuer also logs `proxy TLS certificate issuer signature is classical` with `detail=classical_issuer_signature`. That is not a `kafscale_proxy_tls_weak_total` reason.

| Metric | Labels | What to look for |
| --- | --- | --- |
| `kafscale_proxy_tls_handshakes_total` | `group` | Classical groups such as `X25519`. |
| `kafscale_proxy_tls_weak_total` | `reason` | `classical_kex` means a client would be rejected once `requirePQ` or a profile is set. `classical_cert` is expected while certificates are classical. `old_tls` and `weak_suite` are described in [Logs and metrics](/kafka-authentication/#logs-and-metrics). |
| `kafscale_proxy_tls_rejected_total` | `reason` | After you enable, `classical_fallback` and `profile_mismatch`. |

Do not enable Stage B while `kafscale_proxy_tls_weak_total{reason="classical_kex"}` is still climbing, unless those clients are meant to be cut off. Fix or upgrade those clients, or install ML-DSA certificates, before you continue.

2. Enable the guard. The hook Job waits up to 2 minutes for proxy Service addresses, so keep `--timeout` above 2m (the Helm default is 5m).

```sh
helm upgrade kafscale deploy/helm/kafscale --namespace kafscale --reset-then-reuse-values --set operator.proxyTLSFloorGuard.enabled=true
```

3. Set the policy on each cluster. Replace `CLUSTER` and `NAMESPACE`.

```sh
kubectl -n NAMESPACE patch kafscalecluster CLUSTER --type merge -p '{"spec":{"proxy":{"tls":{"pq":{"requirePQ":true,"profile":"hybrid-cnsa"}}}}}'
```

For the standalone Helm proxy, set `proxy.tls.pq.requirePQ=true` and `proxy.tls.pq.profile=hybrid-cnsa` in the Helm upgrade instead.

## Verify

After Stage A:

```sh
kubectl -n kafscale get pods
kubectl get kafscaleclusters.v1.kafscale.io --all-namespaces
```

- The operator and every broker pod is Ready and runs a v2.3.0 image.
- Produce and fetch work through your usual client.

After Stage B, with release `kafscale` in namespace `kafscale`:

```sh
kubectl get clusterproxytlsfloors -l kafscale.io/operator-release=kafscale.kafscale
kubectl get validatingadmissionpolicybindings -l app.kubernetes.io/instance=kafscale
kubectl -n NAMESPACE get deployment CLUSTER-lfs-proxy -o jsonpath='{.spec.template.spec.containers[?(@.name=="lfs-proxy")].env[?(@.name=="KAFSCALE_PROXY_TLS_PROFILE")].value}'
kubectl -n NAMESPACE get kafscalecluster CLUSTER -o jsonpath='{.status.conditions[?(@.type=="ProxyTLSPolicyDowngradeBlocked")].status}'
```

- A floor exists for each cluster and the policy bindings are listed.
- The proxy Deployment shows your profile.
- The `ProxyTLSPolicyDowngradeBlocked` condition is `False`.
- The proxy logs `proxy TLS key exchange policy` with the profile you set.
- A client that offers only a classical key exchange is rejected. The proxy logs `proxy TLS handshake rejected by the post-quantum policy` with `reason=classical_fallback` (no ML-KEM group was offered) or `reason=profile_mismatch` (ML-KEM was offered, but not the profile's group). `kafscale_proxy_tls_rejected_total` counts those reasons. The log line carries `remote_addr`, and there is no separate `client authentication failed` line. The client sees the TLS alert `handshake_failure`. With `requirePQ` and no profile the proxy offers every ML-KEM group, so X25519MLKEM768 clients keep working.
- The `BrokerNamespaceIsolated` condition is `True` when the proxy runs in a dedicated namespace.

## Can you go back?

- **Stage A:** KafScale does not offer a supported rollback to v2.2.0 once the cluster runs v2.3.0. The upgrade rewrites no S3 objects.
- **Stage B:** no. The move is one way. Turning the guard flag off keeps the policies, the floors and the TLS requirement in place, and the cluster stays on v2.3.0 with the extra security. This is the intended result, not a failed rollback.

## Appendix: removing the guard objects (support only)

This is not a way to turn the guard off and it is not a rollback to 2.2. Use it only when KafScale support asks for it, for example before you remove a release for good. The cluster stays on v2.3.0.

Replace `RELEASE` with the Helm release name, `NAMESPACE` with the release namespace, and `CLUSTER` with each cluster. The order matters. A running operator recreates a floor while the cluster spec still enforces a policy.

1. Lower the policy in the spec of each cluster, with `allowDowngrade` set in the same change:

```sh
kubectl -n NAMESPACE patch kafscalecluster CLUSTER --type merge -p '{"spec":{"proxy":{"tls":{"pq":{"allowDowngrade":true,"requirePQ":false,"profile":""}}}}}'
```

   Wait until the floor shows no profile, then set `allowDowngrade` back to false:

```sh
kubectl get clusterproxytlsfloors -l kafscale.io/operator-release=NAMESPACE.RELEASE -o custom-columns=NAME:.metadata.name,PROFILE:.spec.profile,REQUIRE:.spec.requirePQ
kubectl -n NAMESPACE patch kafscalecluster CLUSTER --type merge -p '{"spec":{"proxy":{"tls":{"pq":{"allowDowngrade":false}}}}}'
```

2. Turn the guard flag off:

```sh
helm upgrade RELEASE deploy/helm/kafscale --namespace NAMESPACE --reset-then-reuse-values --set operator.proxyTLSFloorGuard.enabled=false
```

3. Delete the bindings first, then the policies, selected by the release label. This needs the right to change `admissionregistration.k8s.io` objects.

```sh
kubectl delete validatingadmissionpolicybinding -l app.kubernetes.io/instance=RELEASE
kubectl delete validatingadmissionpolicy -l app.kubernetes.io/instance=RELEASE
```

4. Delete the floors of this release only. The label value is `<release namespace>.<release name>`.

```sh
kubectl delete clusterproxytlsfloors -l app=kafscale-proxy-tls-floor,kafscale.io/operator-release=NAMESPACE.RELEASE
```

### Standalone Helm proxy

The four `-broker-` admission policies do not apply to a standalone Helm proxy, because that path has no broker namespace. For a standalone Helm proxy the lowering step is different, and the floors use different labels. Lower the TLS requirement first, as in [Turning the policy off](/kafka-authentication/#turning-the-policy-off). Then, if you are removing the release, run `helm uninstall`. Then delete the bindings, the policies and the floors of this release only:

```sh
kubectl delete validatingadmissionpolicybinding -l app.kubernetes.io/instance=RELEASE
kubectl delete validatingadmissionpolicy -l app.kubernetes.io/instance=RELEASE
kubectl delete clusterproxytlsfloors -l app.kubernetes.io/instance=RELEASE,app.kubernetes.io/component=proxy-tls-floor
```

Do not use the operator-release selector for these floors. They do not carry `kafscale.io/operator-release`.

### Notes

- Do not select floors by `app=kafscale-proxy-tls-floor` alone. That also deletes the floors of other releases.
- Do not edit `spec.namespace` of a floor. It cannot be changed.
- The finalizer `kafscale.io/proxy-cleanup` stays on `KafscaleCluster` objects. If you remove the operator before you delete the clusters, `kubectl delete kafscalecluster` waits for that finalizer. Remove only that finalizer. Leave any other finalizers in place. Do not set `finalizers` to null.

```sh
kubectl -n NAMESPACE get kafscalecluster CLUSTER -o json \
  | jq 'del(.metadata.finalizers[] | select(. == "kafscale.io/proxy-cleanup"))' \
  | kubectl replace -f -
```

Then delete the proxy Deployment and Services left in a dedicated proxy namespace by hand.
