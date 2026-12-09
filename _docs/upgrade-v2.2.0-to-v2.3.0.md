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

This guide moves a v2.2.0 cluster to v2.3.0. Back to the [upgrade guide](/upgrade/).

**v2.3.0 does not enable security automatically.**

- Step 1 is the plain `helm upgrade`. It makes the cluster 2.3.0. Data, offsets and the storage layout carry over. The guard stays off and nothing new is enforced.
- Step 2 is optional: enable the quantum guard (Stage B). Its hook Job upgrades the KafScale CRDs, and the proxy TLS policy is enforced. This step is one way.
- After step 1 the operator reports the condition `KafscaleClusterCRDCurrent=False` with a Warning Event and a log line on every cluster. That is expected. It stays until you enable the guard or apply the CRDs by hand.

**S3 layout: no change.** v2.3.0 does not move segments, LFS objects, schemas or snapshots. The [storage layout promise](/upgrade/storage-layout/) starts with this release.

The upgrade has two stages:

| Stage | What it does | Required |
| --- | --- | --- |
| A. Software hop | A plain `helm upgrade` with the guard off. This makes the cluster 2.3.0. | Yes |
| B. Enable the guard | Enable quantum resistant proxy key exchange. | No, and it is a one-way move |

## What changes

Stage A:

- **Broker shutdown:** brokers flush buffered records, including an acks=0 tail, on `KAFSCALE_FLUSH_INTERVAL_MS` and before a handover, then release their leases on shutdown. The operator sets the broker termination grace period to 60 seconds (`operator.brokerTerminationGracePeriodSeconds`). The upgrade restarts brokers once, one at a time. See [Produce and Fetch responses](/protocol/#produce-and-fetch-responses).
- **CRD:** the `KafscaleCluster` CRD gains `spec.proxy.tls.pq` and `spec.lfsProxy.namespace`. Helm does not upgrade the `crds/` directory, so after Stage A the cluster still serves the 2.2.0 schema and the API server drops these fields. Nothing uses them while the guard is off. The guard hook in Stage B applies the new CRDs. To set the fields without the guard, apply the CRDs by hand (Stage A step 3).
- **Operator CRD condition:** the operator compares the served `KafscaleCluster` CRD with the schema it was built with and sets the condition `KafscaleClusterCRDCurrent` on every cluster. With the 2.2.0 CRD it is False with the reason `KafscaleClusterCRDOutdated` and names the missing fields, and the operator emits a Warning Event and logs an INFO line prefixed with `WARNING:`, also at start. This is expected after Stage A. `Ready` does not change. The operator ClusterRole gains `get` on the `kafscaleclusters.kafscale.io` CRD.
- **Chart defaults:** the chart installs no admission policy, no floor and no hook Job. The operator ClusterRole gains access to `clusterproxytlsfloors`, which is harmless while the guard is off.
- **Go 1.27 for source builds:** building from source needs Go 1.27 or later. The proxy uses the ML-KEM-1024 key exchange and ML-DSA certificate support that Go 1.27 added to `crypto/tls` and `crypto/x509`. Release images are already built.
- **SQL processor:** `WHERE` filters and topic name quoting change. See the [SQL processor user guide](https://github.com/KafScale/platform/blob/v2.3.0/addons/processors/sql-processor/user-guide.md).
  - `WHERE` is joined with `AND` on `_partition`, `_offset`, `_ts` and `_key`. Joins do not accept `WHERE` filters.
  - `_ts` accepts epoch milliseconds or a quoted timestamp such as `'2026-01-01 10:00:00'`, `'2026-01-01T10:00:00Z'` or `'2026-01-01'`. Use `LAST <duration>` for a window relative to now. A bare number is milliseconds, so epoch seconds match nothing. A timestamp without a zone is UTC. A date without a time is 00:00:00.000 UTC, so `_ts <= '2026-01-01'` leaves out the rest of that day. `BETWEEN` includes both ends. `<` and `>` are exact to the millisecond.
  - `_key = '<text>'` compares the record key. Double a single quote to write one inside the text.
  - Topic names that contain a hyphen or keep their case must be double quoted, for example `FROM "Orders"` or `FROM "c-zstd"`. Unquoted names are lowercased, so `FROM Orders` looks for `orders` and fails with `unknown topic` when only `Orders` exists. Qualified columns and aliases follow the same rule.
  - A query on a topic that has no current data and is not known to the metadata fails with `unknown topic`. Old segments of a deleted topic do not count. A known topic without data returns zero rows. The metadata is a cached snapshot, so a topic created in the last few seconds can report `unknown topic` until the snapshot refreshes.
- **Iceberg processor:** a record with no usable value for a `required: true` column is skipped and counted as `missing_required`. Only topics named in `mappings` are listed. A verified segment footer is remembered while the segment stays in the listing. See the [Iceberg processor user guide](https://github.com/KafScale/platform/blob/v2.3.0/addons/processors/iceberg-processor/user-guide.md).
- **etcd snapshot fallback:** the fallback to the old snapshot bucket from the 2.2 upgrade is still in v2.3.0. v2.4 removes it. If you skipped the snapshot copy in the [2.1 to 2.2 guide](/upgrade/v2.1.0-to-v2.2.0/#before-you-start), do it now.

Stage B (optional):

- **Admission policies and floors:** ValidatingAdmissionPolicies and bindings are installed. They are cluster wide and use `failurePolicy: Fail`. A cluster scoped `ClusterProxyTLSFloor` records the proxy TLS policy so it cannot be lowered silently.
- **Hook Job:** a Helm hook Job installs the floor CRD and upgrades the KafscaleCluster and KafscaleTopic CRDs of this release with server-side apply (field manager `kafscale-crd-upgrade`), then waits until they are established. It keeps a served CRD that is newer than the chart. It may only get and patch those two CRDs by name. It runs before and after install and upgrade.
- **Proxy:** the proxy refuses clients that do not negotiate the required key exchange. The proxy pods restart when the policy is applied.
- **Cluster wide `externalIPs` denial:** while a floor is active, `spec.externalIPs` is denied on every Service unless an administrator labels the Namespace `kafscale.io/allow-external-ips: "true"`.
- **Operator restart:** the operator restarts because the guard sets `KAFSCALE_PROXY_TLS_GUARD=true` on it.
- **Finalizer:** clusters with the LFS proxy enabled get the finalizer `kafscale.io/proxy-cleanup`.
- **Cluster namespace:** while a floor is active, a user who is not the operator, a cluster admin (a member of `system:masters`, or a user bound to `cluster-admin` cluster wide such as the kubeadm group `kubeadm:cluster-admins`), or a subject listed in `proxy.guard.trustedSubjects` or `proxy.guard.trustedControllers` cannot write a NetworkPolicy that selects the brokers, run a Pod that uses the identity Secret, change the broker StatefulSet, or exec, attach or port-forward into a broker Pod. The StatefulSet and ReplicaSet controllers may still create the broker and in-namespace proxy Pods. With a dedicated proxy namespace the operator also checks the cluster namespace and holds `Ready` at False with the condition `BrokerNamespaceIsolated` and the reason `BrokerNamespaceNotIsolated` until other users lose those rights and the right to read Secrets there. After a subject that could read the forwarding key loses access, the condition stays False with the reason `ForwardingKeyRotationRequired` until you rotate the key. See [Admission policies](/kafka-authentication/#admission-policies).
- **Proxy pod spec:** the operator writes the whole proxy pod spec, so anything added by hand, such as an init container, is removed on the next reconcile.
- **Proxy namespace:** a v2.2.0 cluster runs the operator proxy in the cluster namespace. With the guard on, the operator does not apply a policy to a proxy that shares a namespace with brokers. Stage B therefore enables the guard first, so its hook Job upgrades the CRDs, then moves the proxy to a dedicated namespace, and only then sets the policy. The proxy address changes.

## Before you start

- Be on v2.2.0. If you are on an older release, follow the earlier hop guides first.
- Install Helm 3.14 or later.
- Run the upgrade from a checkout of the release: `git clone https://github.com/KafScale/platform.git`, then `git checkout v2.3.0`.
- If you set image tags yourself, for example `operator.image.tag` or `console.image.tag`, change them to `v2.3.0`. Otherwise the tags follow the chart.
- If you want a different broker shutdown grace period, set `operator.brokerTerminationGracePeriodSeconds` before the upgrade.
- Do not enable the guard in the same upgrade. Finish Stage A first.

## Steps

### Stage A: software hop (guard off)

With `rbac.create=true` (the default), this Helm upgrade automatically updates the operator and console RBAC and creates the console's two Guard roles. No separate RBAC migration is needed. The operator reads Guard accounts and bindings directly from the API, so it does not need watch permission for them.

If you use `rbac.create=false`, have the administrator apply the v2.3.0 RBAC before or together with Stage A. Helm leaves administrator-managed RBAC unchanged. Match your release name, namespace and existing values when rendering the chart with `rbac.create=true` to review the rules in `templates/clusterrole.yaml`, `templates/clusterrolebinding.yaml` and `templates/console-rbac.yaml`:

- The operator needs `get` on the `kafscaleclusters.kafscale.io` CRD and access to `clusterproxytlsfloors` as defined in the current operator ClusterRole.
- The operator needs `get` on the named managed proxy Pod `validatingadmissionpolicies` resource in `admissionregistration.k8s.io`, including while the guard setting is off. Use the exact name from `KAFSCALE_OPERATOR_PROXY_POD_POLICY` in the rendered operator Deployment and the `resourceNames` restriction in the current ClusterRole. A denied read stops reconciliation for affected strict clusters.
- With the console enabled, the operator needs `get`/`list` on ServiceAccounts, RoleBindings and ClusterRoleBindings. To let it provision Guard access, also grant `create`/`update`/`delete` on those objects and `bind` on the two named console roles. Alternatively, pre-provision matching objects as described in [Guard client visibility](/kafka-authentication/#recent-weak-and-rejected-clients).
- Update the console metadata reader permissions and create its `<console>-proxy-reader` and `<console>-token-review` ClusterRoles from the current chart.
- Before enabling the guard, also grant the operator `get`/`list` on Roles and ClusterRoles for namespace isolation checks. These reads go directly to the API and need no watch permission. Denied reads report `ProxyCheckFailed` and hold the proxy policy back until isolation can be verified.

Missing Guard access permissions set `GuardClientAccessReady=False` and leave client visibility unavailable, while proxy rollouts and security updates continue. The operator retries provisioning on subsequent reconciliations after the administrator grants access. Missing CRD-read permission is logged separately; grant it to obtain the CRD status condition.

1. Upgrade the chart with the default guard setting. This is the whole migration to 2.3.0.

```sh
helm upgrade --install kafscale deploy/helm/kafscale --namespace kafscale --reset-then-reuse-values
```

2. Wait for the operator and the brokers to roll.

```sh
kubectl -n kafscale get pods --watch
```

3. Optional: apply the CRDs by hand. Skip this if you go on to Stage B, or if you do not need the new fields. Until the CRDs are current, `KafscaleClusterCRDCurrent` is False on every cluster, which is expected.

```sh
kubectl apply --server-side --force-conflicts --field-manager=kafscale-crd-upgrade -f deploy/helm/kafscale/crds/
kubectl wait --for=condition=Established crd/kafscaleclusters.kafscale.io crd/kafscaletopics.kafscale.io
```

The operator rechecks every minute. Each cluster then prints `True`:

```sh
kubectl get kafscaleclusters -A -o jsonpath='{range .items[*]}{.metadata.namespace}/{.metadata.name}: {.status.conditions[?(@.type=="KafscaleClusterCRDCurrent")].status}{"\n"}{end}'
```

### Stage B: enable the guard (optional, one way)

**Stage B enables the guard on the 2.3.0 cluster. Start by observing clients; only guard on with `pq-strict` rejects weak key exchanges.** KafScale does not offer a way back to 2.2 after this step. Turning `operator.proxyTLSFloorGuard.enabled` off later does not roll anything back. The cluster stays on 2.3.0. For operator-managed proxies, the admission policies, stored floors and TLS requirements remain. Managed proxies keep strict rejection while a retained floor requires it, including image and certificate updates or Deployment recreation. The console reports verified rejection as "TLS policy retained" while the setting is off; it does not claim that forwarding-key protection was verified in that state.

The standalone proxy Deployment rendered directly by Helm follows `operator.proxyTLSFloorGuard.enabled`; turning its guard setting off removes its strict guard rule and runtime rejection. The retained enforcement described above applies to operator-managed proxies.

Here "quantum resistant" means the key exchange of the Kafka listener and the LFS HTTPS listener. Certificates and signatures stay classical unless you install ML-DSA certificates. See [Post-quantum key exchange](/kafka-authentication/#post-quantum-key-exchange) for the profiles and their limits.

Check these first:

- Kubernetes 1.30 or later, because the chart installs ValidatingAdmissionPolicies.
- `spec.security.tlsSecretRef` is set on the cluster, because the policy needs proxy TLS.
- The operator runs with its own service account. The chart does this by default (`serviceAccount.create=true`).
- Before switching to `pq-strict`, every client that connects through the proxy must negotiate it. `hybrid-cnsa` accepts weak clients and logs their addresses while you prepare. `hybrid-cnsa` uses SecP384r1MLKEM1024, which Go 1.26 and later clients offer by default. `pq-strict` uses ML-KEM-1024 only, and clients must offer it explicitly.
- The operator proxy must run in a dedicated namespace that holds no brokers. Step 3 moves it. See [Dedicated proxy namespace](/kafka-authentication/#dedicated-proxy-namespace).
- The proxy TLS certificate must be valid for the new proxy address, for example `CLUSTER-lfs-proxy.CLUSTER-proxy.svc`, or for the `spec.lfsProxy.advertisedHost` your clients use.
- Services that already set `spec.externalIPs` are listed by the operator and the hook Job. Remove the field or label the Namespace `kafscale.io/allow-external-ips: "true"`.
- With a dedicated proxy namespace, only administrators, the operator and the Kubernetes controllers should write Pods, workloads, Services or NetworkPolicies in the cluster namespace, read or delete its Secrets, or delete the cluster or write its status. Otherwise the cluster stays not ready with `BrokerNamespaceNotIsolated`. This is new in 2.3.0 with the guard on: a custom role that can only delete Secrets or KafscaleClusters, only write KafscaleCluster status, or only update, patch or delete the Namespace or its status or finalize subresources, now counts as a risk. In the proxy namespace it makes the guard hook fail, and in the cluster namespace it holds `Ready` at False. Only a cluster admin can set or change `kafscale.io/proxy-for` on a Namespace or delete the operator namespace, so a GitOps service account that sets or changes that annotation must be a cluster admin; re-applying it unchanged is allowed. The built-in `edit` and `admin` roles were already reported, because they can read Secrets and create Pods. With the guard on, only a cluster admin may lower `spec.proxy.tls.pq` (`pq-strict` to `hybrid-cnsa` to no profile, `requirePQ` true to false, or removing it), set `allowDowngrade` to true, or delete a cluster whose `allowDowngrade` is true, so a GitOps service account that does this must be a cluster admin. While `allowDowngrade` is true, only a cluster admin may change anything else in the spec, so a GitOps prune or apply of such a cluster by anyone else fails. Before you enable the guard, list the clusters with `allowDowngrade` true and set it back to false, as shown after this paragraph. See [Who may lower the policy](/kafka-authentication/#who-may-lower-the-policy). With the guard never turned on, none of this applies. Turning the guard off later does not remove the admission policies and their bindings, because the chart keeps them, so these rules stay in force until a cluster admin deletes them. If a user who could read Secrets there loses access later, rotate the forwarding key. The operator keeps `BrokerNamespaceIsolated` at False with the reason `ForwardingKeyRotationRequired` until the key is replaced by one that was never exposed, because that user may have kept a copy. Deleting the Secret or putting an old key back does not clear it. See [Isolation checks](/kafka-authentication/#isolation-checks).

```sh
kubectl get kafscaleclusters -A -o jsonpath='{range .items[?(@.spec.proxy.tls.pq.allowDowngrade==true)]}{.metadata.namespace}/{.metadata.name}{"\n"}{end}'
kubectl -n NAMESPACE patch kafscalecluster CLUSTER --type merge -p '{"spec":{"proxy":{"tls":{"pq":{"allowDowngrade":false}}}}}'
```

1. Check for weak certs and clients before you enable. The proxy already logs these on every start and on accepted sessions, including with the guard off. The messages and metric names below are the exact strings the proxy writes. See [Logs and metrics](/kafka-authentication/#logs-and-metrics).

On the operator-managed proxy, the health port is 9094 by default (`spec.lfsProxy.health.port`). The standalone Helm proxy uses `proxy.health.port`, also 9094 by default.

```sh
kubectl -n NAMESPACE logs deploy/CLUSTER-lfs-proxy --tail=200 | grep -E "proxy TLS key exchange policy|weak proxy TLS cryptography|proxy TLS handshake"
kubectl -n NAMESPACE port-forward deploy/CLUSTER-lfs-proxy 9094:9094
# then: curl -s localhost:9094/metrics | grep kafscale_proxy_tls
```

At every proxy start you should see:

```
msg="proxy TLS key exchange policy" profile=hybrid-cnsa require_pq=true rejecting=false groups=[SecP384r1MLKEM1024]
```

The attributes are `profile`, `require_pq`, `rejecting` and `groups`. If the profile is `pq-strict`, there is also:

```
msg="TLS profile pq-strict: AES-256 is not enforced because Go fixes the TLS 1.3 cipher suites, so AES-128 may be negotiated" profile=pq-strict
```

If a profile is set and the server leaf key is not ML-DSA, once per certificate:

```
msg="weak proxy TLS cryptography" reason=classical_cert detail="the leaf certificate key is not ML-DSA" listener=kafka role=server ...
msg="TLS profile hybrid-cnsa is set but the certificate is classical, so the server identity is not quantum resistant" listener=kafka ...
```

Accepted weak sessions log WARNs with `remote_addr`, limited per client IP/listener/reason and to 64 per reason per minute across source addresses. The next allowed log reports suppressed lines. When lines were dropped, the next line includes `suppressed` set to the number dropped:

```
msg="proxy TLS handshake" listener=kafka negotiated_group=X25519 pq=false ...
msg="weak proxy TLS cryptography" listener=kafka reason=classical_kex detail="the key exchange group is not an ML-KEM hybrid or ML-KEM" negotiated_group=X25519
msg="weak proxy TLS cryptography" listener=lfs_http reason=old_tls detail="the connection uses a TLS version below 1.3"
msg="weak proxy TLS cryptography" listener=kafka reason=weak_suite detail="the cipher suite is not AES-256"
```

`classical_cert` on a client (peer) certificate is counted on every handshake; the log is rate limited. An ML-DSA leaf with a classical issuer also logs `proxy TLS certificate issuer signature is classical` with `detail=classical_issuer_signature`. That is not a `kafscale_proxy_tls_weak_total` reason.

| Metric | Labels | What to look for |
| --- | --- | --- |
| `kafscale_proxy_tls_handshakes_total` | `group` | Classical groups such as `X25519`. |
| `kafscale_proxy_tls_weak_total` | `reason` | `not_strict_ready` means the client did not offer both TLS 1.3 and ML-KEM-1024 and would be rejected by guard-on `pq-strict`, even if it currently negotiates a hybrid group. `classical_kex` is an additional cryptographic observation. `classical_cert` is expected while certificates are classical. `old_tls` and `weak_suite` are described in [Logs and metrics](/kafka-authentication/#logs-and-metrics). |
| `kafscale_proxy_tls_rejected_total` | `reason` | `old_tls` in every mode when the listener requires TLS 1.3. With guard-on `pq-strict`, also `classical_fallback` and `profile_mismatch`. |

Kafka requires TLS 1.3 even with the guard off. TLS 1.2 clients appear in the weak and rejected client list with `rejected=true` and `reason=old_tls`, and log `proxy TLS handshake rejected by the listener TLS version requirement`. They increment the rejected counter, rather than the accepted weak-session counter. Exercise these clients during observation too.

Do not switch to `pq-strict` while `kafscale_proxy_tls_weak_total{reason="not_strict_ready"}` is still climbing, unless those clients are meant to be cut off. Fix or upgrade those clients, or install ML-DSA certificates, before you continue.

2. Enable the guard. Before the chart is applied, the hook Job installs the floor CRD and upgrades the KafscaleCluster and KafscaleTopic CRDs. With a Helm floor the hook also waits up to 2 minutes for proxy Service addresses. Keep `--timeout` above 2m (the Helm default is 5m).

```sh
helm upgrade kafscale deploy/helm/kafscale --namespace kafscale --reset-then-reuse-values --set operator.proxyTLSFloorGuard.enabled=true
```

   No policy is set yet, so the proxy keeps running in the cluster namespace and nothing is refused.

   The hook Job does not run with `helm upgrade --no-hooks`, `helm template`, or a GitOps tool that only renders the chart. Do not enable the guard that way. If you must render the chart without hooks, apply the CRDs by hand before this step:

```sh
kubectl apply --server-side --force-conflicts --field-manager=kafscale-crd-upgrade -f deploy/helm/kafscale/crds/
kubectl wait --for=condition=Established crd/kafscaleclusters.kafscale.io crd/kafscaletopics.kafscale.io
```

   The floor CRD comes only from the hook Job. A guard upgrade with `--no-hooks` installs admission policies that refer to a kind the cluster does not serve, so they check nothing. The next `helm upgrade` then stops with an error that lists the commands to delete those policies. Delete them and run `helm upgrade` again with hooks.

3. Move the operator proxy to a dedicated namespace. This step is required for every cluster whose proxy runs in the cluster namespace, which is every v2.2.0 cluster. A policy set before the move is held back: `ProxyNamespaceIsolated` and `Ready` stay False and the proxy keeps running without the policy. Replace `CLUSTER`, `NAMESPACE` and the Secret names with your own. The commands use `CLUSTER-proxy` as the new namespace.

   The move sets `spec.lfsProxy.namespace`. The hook Job in step 2 made the CRDs current, so the API server keeps the field. Check that `KafscaleClusterCRDCurrent` is True first (see [Verify](#verify)).

   Create the namespace and copy every Secret the proxy uses: `spec.security.tlsSecretRef`, `identitySecretRef` and `aclSecretRef`, `spec.s3.credentialsSecretRef`, and `spec.lfsProxy.http.apiKeySecretRef`. Skip the ones you do not set.

```sh
kubectl create namespace CLUSTER-proxy
for secret in TLS_SECRET IDENTITY_SECRET ACL_SECRET S3_SECRET LFS_API_KEY_SECRET; do
  kubectl -n NAMESPACE get secret "$secret" -o json \
    | jq 'del(.metadata.namespace, .metadata.uid, .metadata.resourceVersion, .metadata.creationTimestamp, .metadata.ownerReferences, .metadata.managedFields)' \
    | kubectl -n CLUSTER-proxy apply -f -
done
```

   Annotate the namespace, then point the cluster at it. Annotate first. The operator removes the old proxy as soon as the spec names the new namespace, and it writes nothing into a namespace without the annotation. Expect a short proxy outage while the new proxy starts.

```sh
kubectl annotate namespace CLUSTER-proxy kafscale.io/proxy-for=NAMESPACE/CLUSTER
kubectl -n NAMESPACE patch kafscalecluster CLUSTER --type merge -p '{"spec":{"lfsProxy":{"namespace":"CLUSTER-proxy"}}}'
kubectl -n CLUSTER-proxy rollout status deployment/CLUSTER-lfs-proxy
```

   Point the clients at the new proxy Service, `CLUSTER-lfs-proxy.CLUSTER-proxy.svc` inside the cluster, or at the new NodePort or load balancer address. The old Deployment and Services in `NAMESPACE` are removed by the operator.

   For NodePort, the replacement Service may receive new Kafka and HTTP NodePorts. Updating only the bootstrap address is insufficient: Kafka metadata still uses `spec.lfsProxy.advertisedHost` and `spec.lfsProxy.advertisedPort`. Read the new ports, update the advertised Kafka address, and then change client bootstrap addresses. Replace `NEW_KAFKA_NODEPORT` with the Kafka port shown below and `PUBLIC_HOST` with the client-reachable host:

```sh
kubectl -n CLUSTER-proxy get service CLUSTER-lfs-proxy -o jsonpath='{range .spec.ports[*]}{.name}{": "}{.nodePort}{"\n"}{end}'
kubectl -n NAMESPACE patch kafscalecluster CLUSTER --type merge -p '{"spec":{"lfsProxy":{"advertisedHost":"PUBLIC_HOST","advertisedPort":NEW_KAFKA_NODEPORT}}}'
```

   Use the new HTTP NodePort separately for LFS HTTP clients; it is not the Kafka advertised port. If you explicitly pin NodePorts, plan for the move: the same NodePort cannot belong to both old and new Services at once. Verify the replacement Service's allocated ports and the Kafka metadata address before resuming clients.

   If you cannot move the proxy, a cluster administrator must set `spec.lfsProxy.allowSharedNamespace: true` instead while the guard is on. That accepts the risk that other workloads in the cluster namespace can reach the proxy and its Secrets, and the operator logs an INFO line prefixed with `WARNING:`.

4. Set `hybrid-cnsa` on each cluster to observe clients. This accepts weak clients and logs WARNs with their addresses; `requirePQ` alone also only logs. Replace `CLUSTER` and `NAMESPACE`.

```sh
kubectl -n NAMESPACE patch kafscalecluster CLUSTER --type merge -p '{"spec":{"proxy":{"tls":{"pq":{"requirePQ":true,"profile":"hybrid-cnsa"}}}}}'
```

Setting a profile or `requirePQ` also makes the operator enable TLS on the LFS HTTP listener automatically, using `spec.security.tlsSecretRef`. If the LFS HTTP API is enabled, update every HTTP client from `http://` to `https://` and configure it to trust the CA that signed the proxy server certificate. Keep the existing API key. Use the new HTTP Service address or NodePort from step 3, and ensure the server certificate covers that hostname. A plain HTTP request now receives `400 Client sent an HTTP request to an HTTPS server`.

Verify an existing blob over HTTPS and check its checksum before returning traffic to the upgraded cluster. Do not disable certificate verification to work around a missing CA or hostname mismatch.

For the standalone Helm proxy, set `proxy.tls.pq.requirePQ=true` and `proxy.tls.pq.profile=hybrid-cnsa` in the Helm upgrade instead.

5. Open the console Guard tab and review **Recent weak and rejected TLS clients** during the pre-check. Check each proxy replica and resolve unavailable replicas. Use the strict-readiness filter and resolve every `not_strict_ready` client, including hybrid-only Go clients. A client offering ML-KEM-1024 is ready even if observation mode negotiates a hybrid group. Confirm the per-replica runtime modes. Entries include IP, subject, listener, reason, groups, count and first/last seen; they expire after two hours and reset on restart. Zero entries is not proof that offline clients are compatible. Exercise every client before proceeding.

   Once clients offer ML-KEM-1024, switch to rejection:

```sh
kubectl -n NAMESPACE patch kafscalecluster CLUSTER --type merge -p '{"spec":{"proxy":{"tls":{"pq":{"profile":"pq-strict"}}}}}'
```

   For the standalone proxy set `proxy.tls.pq.profile=pq-strict` with the guard enabled. The Guard tab and Cluster Health card identify logging versus rejection. Leaving `pq-strict` is an admin-only downgrade. Classical certificates and non AES-256 suites continue to WARN even in strict mode.

## Verify

After Stage A:

```sh
kubectl -n kafscale get pods
kubectl get kafscaleclusters.v1.kafscale.io --all-namespaces
```

- The operator and every broker pod is Ready and runs a v2.3.0 image.
- Produce and fetch work through your usual client.
- `KafscaleClusterCRDCurrent` is False on every cluster, with the reason `KafscaleClusterCRDOutdated`, unless you applied the CRDs in Stage A step 3. That is expected until Stage B.

During Stage B, print the conditions of each cluster after every step:

```sh
kubectl -n NAMESPACE get kafscalecluster CLUSTER -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.reason}: {.message}{"\n"}{end}'
```

- After step 2 (guard on): `KafscaleClusterCRDCurrent` is `True`. `ProxyTLSPolicyDowngradeBlocked` is `False` with the reason `ProxyTLSPolicyApplied` and the message `profile "" require_pq=false`, because no policy is set yet. If a policy was already set before the move, the reason is `ProxyTLSPolicyHeldBack` instead, `ProxyNamespaceIsolated` is `False`, and the message names the failed namespace check. That is expected until step 3.
- After step 3 (move): the reason is `ProxyTLSPolicyApplied`. The proxy runs in `CLUSTER-proxy`, and no floor for `NAMESPACE.NAMESPACE.CLUSTER` is left.
- After step 4 (policy): the reason is `ProxyTLSPolicyApplied` and the message names your profile and `require_pq=true`.

After Stage B, with release `kafscale` in namespace `kafscale`:

```sh
kubectl get clusterproxytlsfloors -l kafscale.io/operator-release=kafscale.kafscale
kubectl get validatingadmissionpolicybindings -l app.kubernetes.io/instance=kafscale
kubectl -n CLUSTER-proxy get deployment CLUSTER-lfs-proxy -o jsonpath='{.spec.template.spec.containers[?(@.name=="lfs-proxy")].env[?(@.name=="KAFSCALE_PROXY_TLS_PROFILE")].value}'
kubectl -n NAMESPACE get kafscalecluster CLUSTER -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.reason}{"\n"}{end}'
```

- A floor exists for each cluster, named `CLUSTER-proxy.NAMESPACE.CLUSTER`, with your profile. No floor for `NAMESPACE.NAMESPACE.CLUSTER` is left. The policy bindings are listed.
- The proxy Deployment in `CLUSTER-proxy` shows your profile.
- `Ready` is `True`, `ProxyNamespaceIsolated` is `True` and `BrokerNamespaceIsolated` is `True`.
- `BrokerNamespaceIsolated` with the reason `ForwardingKeyRotationRequired` means a subject that could read the forwarding key has lost access, and the current key was readable then or is missing. The reason `ForwardingKeyMismatch` means the two copies of the key differ, or, after an exposure, the copy in `CLUSTER-proxy` is missing or empty. Rotate the key in the cluster namespace and in `CLUSTER-proxy` as described in [Isolation checks](/kafka-authentication/#isolation-checks). The condition turns `True` within a minute after both copies hold the same new key.
- `ProxyTLSPolicyDowngradeBlocked` is `False` with the reason `ProxyTLSPolicyApplied`. The reason `ProxyTLSPolicyHeldBack` means the operator did not apply the policy, and its message names the namespace check that failed.
- The proxy logs `proxy TLS key exchange policy` with the profile you set.
- A client that offers only a classical key exchange is rejected. The proxy logs `proxy TLS handshake rejected by the post-quantum policy` with `reason=classical_fallback` (no ML-KEM group was offered) or `reason=profile_mismatch` (ML-KEM was offered, but not the profile's group). `kafscale_proxy_tls_rejected_total` counts those reasons. The log line carries `remote_addr`, and there is no separate `client authentication failed` line. The client sees the TLS alert `handshake_failure`. With `requirePQ` and no profile the proxy offers every ML-KEM group, so X25519MLKEM768 clients keep working.

## Can you go back?

- **Stage A:** KafScale does not offer a supported rollback to v2.2.0 once the cluster runs v2.3.0. The upgrade rewrites no S3 objects.
- **Stage B:** no. The move is one way. For operator-managed proxies, turning the guard flag off keeps the policies, the floors and the TLS requirement in place, and the cluster stays on v2.3.0. Managed proxies retain the enforcement required by a strict floor and can still roll out. This is the intended result, not a failed rollback.

## Lower a retained strict policy after guard off

For operator-managed proxies, turning the guard off after `pq-strict` retains
the strict TLS floor and its rejection behavior. As a cluster administrator,
explicitly lower that floor to `hybrid-cnsa` to accept classical TLS 1.3 clients again. This keeps the admission
policies and floors installed.

The Kafka listener requires TLS 1.3 in every mode. Only the LFS HTTPS endpoint
accepts TLS 1.2 before strict enforcement; lowering the retained strict floor
restores that behavior. It never enables TLS 1.2 on Kafka.

Replace `NAMESPACE`, `CLUSTER` and `PROXY_NAMESPACE` with your cluster's namespace,
name and proxy namespace. Use `spec.lfsProxy.namespace` when set, or the cluster's
own namespace when it is unset. First inspect the spec and the
`ProxyTLSPolicyDowngradeBlocked` condition: approval applies every pending change,
including a held image or namespace change. Resolve any isolation or forwarding
key rotation warning before proceeding.

```sh
kubectl -n NAMESPACE get kafscalecluster CLUSTER -o yaml
```

Arm fresh consent by setting `allowDowngrade` to false and waiting for the
operator to observe it. This is safe when it is already false:

```sh
kubectl -n NAMESPACE patch kafscalecluster CLUSTER --type merge \
  -p '{"spec":{"proxy":{"tls":{"pq":{"allowDowngrade":false}}}}}'
generation=$(kubectl -n NAMESPACE get kafscalecluster CLUSTER -o jsonpath='{.metadata.generation}')
kubectl -n NAMESPACE wait kafscalecluster CLUSTER \
  --for=jsonpath='{.status.conditions[?(@.type=="ProxyTLSPolicyDowngradeBlocked")].observedGeneration}'="$generation" \
  --timeout=180s
```

Patch the profile and consent together, preserving the existing `requirePQ`
setting. A separate consent-only patch can be consumed before the policy change
arrives:

```sh
kubectl -n NAMESPACE patch kafscalecluster CLUSTER --type merge \
  -p '{"spec":{"proxy":{"tls":{"pq":{"profile":"hybrid-cnsa","allowDowngrade":true}}}}}'
generation=$(kubectl -n NAMESPACE get kafscalecluster CLUSTER -o jsonpath='{.metadata.generation}')
kubectl -n NAMESPACE wait kafscalecluster CLUSTER \
  --for=jsonpath='{.status.conditions[?(@.type=="ProxyTLSPolicyDowngradeBlocked")].observedGeneration}'="$generation" \
  --timeout=180s
kubectl -n NAMESPACE wait kafscalecluster CLUSTER \
  --for=jsonpath='{.status.conditions[?(@.type=="ProxyTLSPolicyDowngradeBlocked")].reason}'=ProxyTLSAllowDowngradeLeftOn \
  --timeout=180s
kubectl -n PROXY_NAMESPACE rollout status deployment/CLUSTER-lfs-proxy --timeout=180s
```

`ProxyTLSAllowDowngradeLeftOn` is the reason of the
`ProxyTLSPolicyDowngradeBlocked=False` condition. Check that its
`observedGeneration` matches the cluster's `metadata.generation`, and that the
rolled Deployment uses `hybrid-cnsa`, before clearing consent. If a wait fails,
inspect the condition and operator logs before continuing.

```sh
kubectl -n NAMESPACE get kafscalecluster CLUSTER -o yaml
kubectl -n NAMESPACE patch kafscalecluster CLUSTER --type merge \
  -p '{"spec":{"proxy":{"tls":{"pq":{"allowDowngrade":false}}}}}'
```

After the rollout, a classical `X25519` client can connect to Kafka using TLS 1.3,
and TLS 1.2 can connect to LFS HTTPS. Kafka continues to refuse TLS 1.2. Verify with
your configured client certificates and trusted CA.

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
