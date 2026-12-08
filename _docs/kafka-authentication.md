---
layout: doc
title: "KafScale mTLS: Kafka Client Authentication at the Proxy"
description: Set up TLS 1.3 and mTLS for Kafka clients at the KafScale proxy. URI SAN principal mapping, broker ACLs, Secrets, Helm and CRD fields, rotation and limits.
permalink: /kafka-authentication/
nav_title: mTLS authentication
nav_order: 320
nav_group: Run it
---

<!--
Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
Licensed under the Apache License, Version 2.0 (the "License").
-->

# Kafka proxy authentication

KafScale can authenticate Kafka clients with mTLS at the Kafka entry proxy.
Each client certificate maps to a principal, and broker ACLs enforce that principal for topic, group and admin operations.
The trust boundary is the proxy: traffic from the proxy to brokers is plaintext inside the cluster, protected by an HMAC identity proof and NetworkPolicies.

```text
Kafka client
    |  TLS 1.3, client certificate (mTLS)
    v
KafScale proxy  -- maps the certificate URI SAN to a principal
    |  plaintext TCP inside the cluster
    |  + per-connection challenge and HMAC principal proof
    v
Brokers  -- enforce ACLs on the forwarded principal
    |
    +--> etcd (inside the cluster)    S3 (data)
```

## How it works

- Clients use TLS passthrough at the load balancer and connect to the proxy.
- The proxy terminates TLS 1.3 and verifies the client certificate.
- It maps a URI SAN on the certificate to a principal through `principals.json`.
- It forwards requests to brokers over plaintext TCP with that principal bound to the connection.
- Brokers check the proof, then enforce ACLs on the principal.
- `client.id` remains a diagnostic value. It has no effect on authorization.

## What you need

| Item | What it is |
| --- | --- |
| Server certificate and key | For the proxy's advertised DNS name, with server authentication usage. The key must match the certificate |
| Client CA | The CAs that issue client certificates. The file can contain a bundle |
| Client certificates | One per client, with client authentication usage and a URI SAN |
| `principals.json` | Maps each URI SAN to a principal |
| Forwarding key | At least 32 cryptographically random raw bytes, shared only by proxies and brokers |
| ACL configuration | Your existing KafScale `acl.json` |

Use your Kubernetes certificate issuer or existing PKI.
Never commit certificates, private keys or identity keys.

### Principal mapping

`principals.json` maps URI SANs to service principals explicitly:

```json
{
  "spiffe://example.org/services/analytics": "analytics-service",
  "spiffe://example.org/services/ingestion": "ingestion-service"
}
```

Rules:

- No CN, subject DN, address or `client.id` fallback is used.
- Certificates with no mapped URI are rejected.
- Certificates whose URIs map to different principals are rejected.
- Principals must be 1 to 256 UTF-8 bytes, without whitespace or control characters.
- `__kafscale_proxy_probe` and `__kafscale_lfs_service` are reserved. Client certificate mappings cannot use either.

## Setup step by step

### 1. Upgrade the CRDs (existing installations)

Helm does not upgrade schemas stored under the chart's `crds/` directory. With `operator.proxyTLSFloorGuard.enabled=true` the hook Job applies them. Otherwise apply them yourself. Until they are current the operator sets `KafscaleClusterCRDCurrent=False` on every cluster, with a Warning Event and a log line.
Before you set new fields without the guard (for example `spec.security`, `spec.proxy.tls.pq` or `spec.lfsProxy.namespace`), apply the CRDs, or enable the guard, whose hook applies them:

```sh
kubectl apply --server-side --force-conflicts --field-manager=kafscale-crd-upgrade -f deploy/helm/kafscale/crds/
kubectl wait --for=condition=Established crd/kafscaleclusters.kafscale.io
kubectl explain kafscalecluster.spec.security --api-version=kafscale.io/v1
```

Then:

- Upgrade the Helm release.
- Apply the cluster manifest with `kubectl apply --validate=strict -f cluster.yaml`.
- Reapply manifests submitted before the schema update. Kubernetes may have pruned `spec.security`.
- Do not assume authentication is on because the Helm upgrade succeeded. Check the stored cluster spec and the projected security files in both workloads.

### 2. Create the Secrets

Create three Secrets in the KafscaleCluster namespace:

| Secret | Required keys | Purpose |
| --- | --- | --- |
| `kafka-proxy-tls` | `tls.crt`, `tls.key`, `ca.crt`, `principals.json` | Server certificate chain and key, trusted client CAs, URI SAN mapping |
| `kafka-proxy-identity` | `key` | Forwarding key shared by proxies and brokers |
| `kafka-acl` | `acl.json` | Existing KafScale ACL configuration |

Generate the forwarding key with `openssl rand -out identity-key 32`.
Create the Secret from that file.
Remove the local file after you store the key securely.

### 3a. Operator-managed proxy: `spec.security`

```yaml
spec:
  security:
    tlsSecretRef: kafka-proxy-tls          # certificates and principals.json
    identitySecretRef: kafka-proxy-identity # forwarding key
    aclSecretRef: kafka-acl                 # acl.json
    maxHandshakes: 64                       # handshake limits, see below
    maxHandshakesPerIP: 8
    handshakeTimeoutMs: 1000
    handshakeQueueMs: 100
  lfsProxy:
    enabled: true
    advertisedHost: kafka.example.org
    http:
      enabled: false
```

### 3b. Standalone Helm proxy: `proxy.security`

```yaml
proxy:
  enabled: true
  advertisedHost: kafka.example.org
  security:
    tlsSecretRef: kafka-proxy-tls
    identitySecretRef: kafka-proxy-identity
    aclSecretRef: kafka-acl  # Required if enabling the LFS module
```

Also set `identitySecretRef` and `aclSecretRef` on the KafscaleCluster.
Then let the Helm proxy through the operator's broker NetworkPolicy:

```yaml
spec:
  security:
    identitySecretRef: kafka-proxy-identity
    aclSecretRef: kafka-acl
    proxyPodSelector:                          # use your Helm release instance label
      app.kubernetes.io/component: proxy
      app.kubernetes.io/instance: kafscale
```

### 4. Configure clients

- Set `security.protocol=SSL`.
- Configure the CA truststore and the client keystore.
- Keep hostname verification enabled.

## What the operator sets up

### NetworkPolicy

- Peers are limited to the same namespace.
- Kafka port 9092 is allowed only from the managed proxy or the configured proxy selector.
- Metrics port 9093 is allowed.
- Other broker ingress is denied.

Limits:

- Your CNI must enforce NetworkPolicies.
- Kubernetes policies are additive. An existing broad allow policy can reopen access.
- Restrict permission to create pods, change labels, read Secrets and modify NetworkPolicies.

### ACLs on brokers

- When authentication is enabled, the operator overrides inherited ACL settings.
- ACLs are enabled and fail closed, loaded from the configured Secret.
- Brokers reject connections that do not prove possession of the forwarding key.
- Direct legacy Kafka clients cannot use this listener.
- Intentional direct access needs a separate deployment with its own explicit authentication and network controls.

### Secret watches

- The operator watches Secret metadata and queues only clusters that reference the changed ACL Secret.
- Secret values are read directly from the API when needed. They are never stored in its informer cache.
- Cached Secret metadata excludes annotations, labels and managed fields, including last-applied Secret contents.

## Settings reference

| Environment variable | Component | Helm value / CRD field | Default | Meaning |
| --- | --- | --- | --- | --- |
| `KAFSCALE_PROXY_TLS_CERT_FILE` | Proxy | `tls.crt` in `tlsSecretRef` | none | Server certificate chain |
| `KAFSCALE_PROXY_TLS_KEY_FILE` | Proxy | `tls.key` in `tlsSecretRef` | none | Server private key |
| `KAFSCALE_PROXY_TLS_CLIENT_CA_FILE` | Proxy | `ca.crt` in `tlsSecretRef` | none | Client CA bundle |
| `KAFSCALE_PROXY_TLS_PRINCIPALS_FILE` | Proxy | `principals.json` in `tlsSecretRef` | none | JSON URI SAN mapping |
| `KAFSCALE_PROXY_IDENTITY_KEY_FILE` | Proxy and brokers | `key` in `identitySecretRef` | none | Shared forwarding key file |
| `KAFSCALE_PROXY_TLS_MAX_HANDSHAKES` | Proxy | `maxHandshakes` | 64 | Concurrent TLS handshake slots, 1 to 60000 |
| `KAFSCALE_PROXY_TLS_MAX_HANDSHAKES_PER_IP` | Proxy | `maxHandshakesPerIP` | 8 | Pending connections per source IP, 1 to 60000 |
| `KAFSCALE_PROXY_TLS_HANDSHAKE_TIMEOUT_MS` | Proxy | `handshakeTimeoutMs` | 1000 | Total handshake deadline in ms, 1 to 60000. In Helm, 0 or an empty value uses the default. |
| `KAFSCALE_PROXY_TLS_HANDSHAKE_QUEUE_MS` | Proxy | `handshakeQueueMs` | 100 | Wait for a handshake slot in ms, 1 to 60000 |
| `KAFSCALE_PROXY_TLS_REQUIRE_PQ` | Proxy | `proxy.tls.pq.requirePQ` / `spec.proxy.tls.pq.requirePQ` | false | See [Post-quantum key exchange](#post-quantum-key-exchange) |
| `KAFSCALE_PROXY_TLS_PROFILE` | Proxy | `proxy.tls.pq.profile` / `spec.proxy.tls.pq.profile` | empty | See [Post-quantum key exchange](#post-quantum-key-exchange) |

Helm values live under `proxy.security`. CRD fields live under `spec.security`.

How the settings combine:

- A server certificate and key alone enable server TLS.
- mTLS needs the client CA and principal mapping files, plus the forwarding key.
- Invalid or incomplete configuration fails startup.
- TLS 1.3 is required.

## Post-quantum key exchange

Since Go 1.24, the proxy's TLS listeners use the hybrid post-quantum key exchange X25519MLKEM768 by default with every client that offers it.
Clients that do not offer it fall back to a classical group such as X25519.
This covers the Kafka listener and the LFS HTTPS listener.
`requirePQ` and the profiles apply only to those two listeners.

What this does not cover:

- Only the key exchange is post-quantum. Certificates and signatures stay classical (RSA, ECDSA or Ed25519) unless you install an ML-DSA certificate, so the server identity is not quantum resistant.
- Do not describe a KafScale deployment as quantum resistant on the strength of these settings.
- Proxy-to-broker traffic stays plaintext inside the cluster, as described in [Trust boundary](#trust-boundary-and-what-is-not-covered).
- The settings do not apply to SQL processor pgwire or kafsql-proxy TLS, the LFS backend TLS client, the console, the broker, etcd, the S3 clients or the iceberg processor. Those endpoints keep the Go default, which already prefers hybrid X25519MLKEM768, but `requirePQ` and the profiles do not apply to them.

For the rollout sequence, see [Quantum resistance at the proxy](https://github.com/KafScale/platform/blob/main/docs/quantum-resistance.md).

### Settings

| Environment variable | Helm value | CRD field | Default | Meaning |
| --- | --- | --- | --- | --- |
| `KAFSCALE_PROXY_TLS_REQUIRE_PQ` | `proxy.tls.pq.requirePQ` | `spec.proxy.tls.pq.requirePQ` | false | Record the requested PQ policy; alone this does not reject clients |
| `KAFSCALE_PROXY_TLS_PROFILE` | `proxy.tls.pq.profile` | `spec.proxy.tls.pq.profile` | empty | Key exchange profile, see the table below |
| none | `proxy.tls.pq.allowDowngrade` | `spec.proxy.tls.pq.allowDowngrade` | false | Allow one change to a weaker setting. With the operator guard on, only a cluster admin may set it on a KafscaleCluster, see [Who may lower the policy](#who-may-lower-the-policy) |

| Profile | Key exchange | TLS version | Notes |
| --- | --- | --- | --- |
| empty (default) | Go defaults; with `requirePQ`, prefer ML-KEM groups and retain classical fallback | Listener default | Logging only, including with `requirePQ: true`. |
| `hybrid-cnsa` | Prefer SecP384r1MLKEM1024, retain fallback | Listener default | Observation stage: accept weak clients and WARN with their address. |
| `pq-strict` with guard on | ML-KEM-1024 only, no classical part | 1.3 only | Follows the key exchange of draft-becker-cnsa2-tls-profile-06. Clients must offer `MLKEM1024` explicitly, for example Go 1.27 with `CurvePreferences: []tls.CurveID{tls.MLKEM1024}`. |

Limits of `pq-strict`:

- AES-256 is not enforced. Go fixes the TLS 1.3 cipher suites and picks TLS_AES_128_GCM_SHA256 when the client offers it, so AES-128 may be negotiated. The proxy logs a WARN about this at startup and counts every such session as `weak_suite`. It does not reject them.
- CNSA 2.0 requires AES-256, so the name `cnsa2` is reserved until Go can enforce AES-256.
- CNSA 2.0 also requires ML-DSA-87 certificates. Issuing and installing them is the admin's job, through the same `tlsSecretRef` Secret. Check that every client can verify ML-DSA certificates before you switch.

How the settings combine:

- Only `KAFSCALE_PROXY_TLS_GUARD=true` together with `pq-strict` rejects a client for key exchange policy. With the guard off, all profiles retain fallback and log weak clients. Ordinary certificate authentication and the listener's TLS minimum still apply.
- With guard on and `pq-strict`, the proxy requires TLS 1.3 and ML-KEM-1024. Classical certificates and non AES-256 suites still WARN; they are not rejected by this policy.
- Enable the guard, set `hybrid-cnsa` to observe, fix weak clients, then switch to `pq-strict` to reject. Moving away from `pq-strict` is an admin-only downgrade while guard admission policies are installed.
- Building the proxy needs Go 1.27, which added ML-KEM-1024 to `crypto/tls`. Release images use Go 1.27.4.

### Logs and metrics

The proxy health port serves these counters on `/metrics` when the Kafka listener or the LFS HTTPS listener uses TLS.

| Metric | Labels | Meaning |
| --- | --- | --- |
| `kafscale_proxy_tls_handshakes_total` | `group` | Handshakes by negotiated key exchange group, counted when the group is negotiated and before the client Finished message is read |
| `kafscale_proxy_tls_weak_total` | `reason` | Accepted sessions or certificates with weaker cryptography |
| `kafscale_proxy_tls_rejected_total` | `reason` | Handshakes rejected by the listener TLS version requirement in every mode, or by guard-on `pq-strict` key exchange requirements |

`kafscale_proxy_tls_weak_total` reasons. Each one also logs a WARN:

- `not_strict_ready`: the ClientHello did not offer both TLS 1.3 and ML-KEM-1024. These clients would be rejected by guard-on `pq-strict`, including hybrid-only clients that successfully negotiate SecP384r1MLKEM1024 today. This checks offered capabilities, not the negotiated group.
- `classical_kex`: the group is not an ML-KEM hybrid or ML-KEM. With guard on and `pq-strict` this is rejected instead.
- `classical_cert`: the leaf certificate key is not ML-DSA. Server certificates are logged and counted once per certificate. Client certificates are counted on every handshake and the log is rate limited.
- `old_tls`: the session uses TLS 1.2. The LFS HTTPS listener allows TLS 1.2 while logging only; Kafka mTLS already requires TLS 1.3.
- `weak_suite`: the cipher suite is not AES-256, with or without a profile. Go clients often negotiate TLS_AES_128_GCM_SHA256, so `hybrid-cnsa` also counts this reason.

`kafscale_proxy_tls_rejected_total` reasons are `old_tls` (the client does not offer TLS 1.3 and the listener requires it), `classical_fallback` (no ML-KEM group was offered or negotiated) and `profile_mismatch` (the client offered ML-KEM groups, but not the one the profile requires). Kafka rejects TLS 1.2 in every mode, including guard off and observe mode, and lists those clients as rejected with `reason=old_tls`. LFS HTTPS accepts and observes TLS 1.2 unless its configured minimum requires TLS 1.3, as with guard-on `pq-strict`. Accepted TLS 1.2 sessions count toward the weak counter; refused sessions count toward the rejected counter.

A rejected handshake logs one WARN, `proxy TLS handshake rejected by the post-quantum policy` for key exchange or `proxy TLS handshake rejected by the listener TLS version requirement` for `old_tls`, with `listener`, `reason`, `remote_addr`, `client_groups`, `profile` and `require_pq`. The Kafka listener does not log `client authentication failed` for it, and the LFS HTTPS listener drops the matching `http: TLS handshake error` line. Other LFS HTTP server errors are logged as `lfs http connection error` with `reason` (`tls_handshake` or `other`) and, for a handshake error, the parsed `remote_addr`. The raw error text is never logged.

Each handshake also logs `negotiated_group` and `pq=true` or `pq=false` at info level.

Handshake, rejection, `classical_kex`, `old_tls`, `weak_suite` and client `classical_cert` logs are rate limited to one line per minute for each listener and reason or group, with a `suppressed` count. Server `classical_cert` logs are deduplicated per certificate, not rate limited.

At startup, a profile with a server certificate whose leaf key is not ML-DSA logs a WARN that the certificate is classical.

### Fail closed

The proxy refuses to start when:

- `KAFSCALE_PROXY_TLS_PROFILE` or `KAFSCALE_PROXY_TLS_REQUIRE_PQ` has an unknown value.
- Either one is set, but not every enabled listener uses TLS. The Kafka listener must have a TLS certificate. If the LFS HTTP listener is enabled, it must have TLS as well.
- A startup self test cannot complete a handshake that meets the policy, for example `GODEBUG=tlsmlkem=0` with `requirePQ` set.

For an operator-managed proxy, setting a profile or `requirePQ` automatically enables TLS on an enabled LFS HTTP listener using `spec.security.tlsSecretRef`. Existing LFS HTTP clients must switch from `http://` to `https://` and trust the CA that signed that server certificate; the existing API key is still required. For a standalone proxy, configure HTTP TLS explicitly. See [Stage B](/upgrade/v2.2.0-to-v2.3.0/#stage-b-enable-the-guard-optional-one-way) for the address and NodePort changes during a move.

### Operator-managed proxy

Set the policy on the cluster. It needs `spec.security.tlsSecretRef`.

#### Example

```yaml
spec:
  proxy:
    tls:
      pq:
        requirePQ: true
        profile: hybrid-cnsa
```

#### How the operator applies the policy

- The operator renders the proxy environment from `spec.proxy.tls.pq` on every reconcile. A `kubectl edit` of the Deployment environment is put back on the next reconcile, and recreated pods use the operator-owned template.
- The last applied policy is stored on the Deployment as the `kafscale.io/proxy-tls-policy` annotation. While a policy is enforced, or the guard is on, it is also stored in a cluster scoped `ClusterProxyTLSFloor` object (`kafscale.io/v1`) named `<proxy namespace>.<cluster namespace>.<cluster>` (labels `app=kafscale-proxy-tls-floor`, `cluster`, `kafscale.io/cluster-namespace` and `kafscale.io/operator-release`) that the cluster resource does not own. `spec.namespace` holds the proxy namespace, and the floor also holds the profile, `requirePQ`, the LFS proxy image, the container ports, the Service names, the Service type, the protected Secret names, the Service annotations and the protected Service addresses. Deleting and recreating the KafscaleCluster does not drop that floor.
- The guard is off by default. Without `operator.proxyTLSFloorGuard.enabled=true` the chart installs no policy, no floor and no hook Job, and the operator starts no extra check. A plain `helm upgrade` or operator upgrade from 2.2.0 with default values behaves as before. A `spec.proxy.tls.pq` policy without the guard works from the spec and the Deployment annotation and never fails on a missing CRD, but the floor that survives deleting and recreating the cluster resource exists only when the CRD is installed, which the guard does. See [Upgrading to 2.3.0](#upgrading-to-230).
#### Enabling the guard

- Enabling the guard is a one-way move to 2.3.0 with quantum resistant proxy key exchange. Only the key exchange of the Kafka listener and the LFS HTTPS listener is post-quantum. Certificates and signatures stay classical unless you install ML-DSA certificates. Turning the flag off later leaves the cluster on 2.3.0 with the extra security in place, and KafScale does not offer a rollback to 2.2 after it. See [Upgrading from v2.2.0 to v2.3.0](/upgrade/v2.2.0-to-v2.3.0/).
- Enabling the guard (`operator.proxyTLSFloorGuard.enabled=true`, Kubernetes 1.30 or later) sets `KAFSCALE_PROXY_TLS_GUARD=true` on the operator. The operator then needs the `ClusterProxyTLSFloor` CRD. The chart installs and upgrades that CRD with a Helm hook Job (pre-install, pre-upgrade, post-install and post-upgrade), which runs `kafscale-operator proxy-tls-floor` with a ClusterRole that can only get, create and update `customresourcedefinitions` and `clusterproxytlsfloors` and get named floors. Nothing has to be applied by hand.
#### Admission policies

- The Helm chart installs ValidatingAdmissionPolicies for the operator proxy when the guard is on. They are cluster wide and have `failurePolicy: Fail`. The floor is their parameter, selected by the label `app=kafscale-proxy-tls-floor`, and `spec.namespace` must match the namespace of the object. The Pod and Deployment policies are narrowed with `resourceNames` or an `objectSelector`, and the Service policies match the Service names, because Kubernetes evaluates `parameterNotFoundAction: Deny` before match conditions. The policies that cannot be narrowed (`-eps`, `-net`, `-sec`, `-exec`, the operator `-svc` and `-sts`, and the four `-broker-` policies) allow when the floor is missing. A missing floor therefore denies only writes to the proxy objects of that cluster, never other workloads in the namespace, and never the brokers, the broker StatefulSet or its scale.
  - Only the operator service account may create, update or delete an operator floor, and the name must be `<namespace>.<name>` with the namespace in `spec.namespace`. `spec.namespace` is immutable.
  - Lowering, deleting and any change of `spec.image`, `spec.ports`, `spec.services`, `spec.serviceType`, `spec.namespace`, the labels or the annotations is denied unless the floor already carries `kafscale.io/pq-allow-downgrade: "true"` before the request. A request that only adds the annotation does not unlock anything: a delete is admitted only after the floor was lowered to no policy under the annotation, so adding the annotation and deleting does not let a weaker floor be created again. A delete is also admitted while its namespace is being deleted. With `spec.proxy.tls.pq.allowDowngrade` the operator annotates the floor itself, changes the floor and clears the annotation in one update, and logs and emits an Event. On the operator set the Service allow annotations also require the operator service account, so a user who can edit Services cannot use the window.
  - While the floor is active, `spec.ports` must be set. The operator always writes it.
  - A Pod policy covers Pods with the proxy labels that run a container named `lfs-proxy`, on create and update: only the proxy container, no init containers or sidecars, the profile and `requirePQ` not weaker than the floor, the proxy image equal to `spec.image`, no `command` or `args`, and only the mounts the operator renders. A Deployment policy requires the proxy pod template labels, so a Deployment cannot drop them to escape the Pod policy. The operator also writes the whole proxy pod spec on every reconcile, so an init container, volume, toleration, service account or host setting added by hand is removed. Pod template annotations are kept, so `kubectl rollout restart` still works.
  - An ephemeral container policy denies `kubectl debug` (`pods/ephemeralcontainers`) on those Pods while the floor is active. There is no annotation that allows it. It is admitted again after the floor was lowered.
  - A Service policy guards the proxy Service and its metrics Service by name: the selector, target ports, type, `externalName`, `externalIPs`, cloud load balancer TLS annotations and owner references. Selector and port changes, and deleting the Service, need the annotation on the Service and the floor, except that a delete is admitted while the namespace is terminating and for the generic garbage collector. The `status` of the Service can only be written by the Kubernetes service and cloud controllers, plus `proxy.guard.trustedControllers`. A separate policy denies any Service in the proxy namespace that sets `externalIPs`, and any other Service that selects the proxy pods. EndpointSlices and Endpoints of the proxy Service can only be written by the Kubernetes endpoint controllers. These last two policies allow the request when the floor is missing, because they cannot be narrowed.
  - The cluster namespace is guarded too, so a user with the `edit` role there cannot reach the brokers or the forwarding key. The floor names its cluster, the cluster namespace and the identity Secret in the annotations `kafscale.io/cluster`, `kafscale.io/cluster-namespace` and `kafscale.io/identity-secret`. In these four policies a cluster admin is a member of `system:masters`, or a user whom RBAC allows every verb on every resource in every API group cluster wide, such as a ClusterRoleBinding to `cluster-admin`. That covers the kubeadm admin in `kubeadm:cluster-admins` and the cluster admin mappings of managed Kubernetes services, so they can still restart, exec into and repair the brokers. A Role with `*` in one namespace, or a ClusterRole that grants less than everything, does not make a user a cluster admin. While the floor is active, in the cluster namespace:
    - `-broker-np` denies creating, changing or deleting a NetworkPolicy that selects the broker pods (`app=kafscale-broker` and `cluster=<name>`, including an empty selector and match expressions), unless the writer is the operator service account, a cluster admin, or a subject listed in `proxy.guard.trustedSubjects` or `proxy.guard.trustedControllers`. A tenant therefore cannot widen or remove the operator's `<cluster>-broker-kafka` policy. Deleting such a NetworkPolicy is still admitted for the generic garbage collector, and for any user while the namespace is being deleted.
    - `-broker-pod` denies a Pod that uses the identity Secret as a volume, a projected volume, an env `secretKeyRef` or `envFrom`, in any container, init container or ephemeral container. The same admin and trusted writers are admitted. It also admits a Pod that the StatefulSet controller (`system:serviceaccount:kube-system:statefulset-controller`) creates for `<cluster>-broker`, a proxy Pod that the ReplicaSet controller (`system:serviceaccount:kube-system:replicaset-controller`) creates for `<cluster>-lfs-proxy` when the proxy shares the namespace, and updates by those two controllers. Other kube-system service accounts are not exempt. Any other workload kind (Deployment, Job, CronJob, DaemonSet or another StatefulSet) is admitted, but its Pods are refused. Ephemeral containers on the broker Pods are refused.
    - `-broker-sts` denies creating or changing the StatefulSet `<cluster>-broker`, unless the writer is the operator service account, a cluster admin, or a subject listed in `proxy.guard.trustedSubjects` or `proxy.guard.trustedControllers`. Scaling through the `/scale` subresource stays open.
    - `-broker-exec` denies exec, attach and port-forward into the broker Pods, unless the writer is a cluster admin or a subject listed in `proxy.guard.trustedSubjects` or `proxy.guard.trustedControllers`. The operator service account is not exempt.
  - If the operator disables LFS or metrics, it sets the two allow annotations on the Service and the floor itself when `spec.proxy.tls.pq.allowDowngrade` is true, deletes the Service and releases the annotations. Without `allowDowngrade` the delete is denied and the reconcile error names the setting to use.
#### Proxy image changes

- `spec.lfsProxy.image` other than the operator built-in image or an image listed in `operator.proxyTLSFloorGuard.allowedProxyImages` is a downgrade. It needs `spec.proxy.tls.pq.allowDowngrade: true`, emits the Events `ProxyImageDowngradeBlocked` or `ProxyImageDowngrade`, and the operator keeps the image of the floor until it is allowed.
#### Who may lower the policy

- The strength order is `pq-strict`, then `hybrid-cnsa`, then no profile. `requirePQ: true` is stronger than `false`. Lowering means a move down that order, `requirePQ` from true to false, or removing `spec.proxy.tls.pq`. Any change away from `pq-strict` is lowering.
- With the guard on, only a cluster admin may lower the policy of a KafscaleCluster. A cluster admin is a member of `system:masters`, or a user whom RBAC allows every verb on every resource in every API group cluster wide, the same as in the policies above. `proxy.guard.trustedSubjects` do not count here. The policy `<release namespace>-<release>-operator-pq-downgrade` denies anyone else:
  - creating a KafscaleCluster with `spec.proxy.tls.pq.allowDowngrade: true`,
  - setting `allowDowngrade` to true on an existing cluster,
  - lowering `spec.proxy.tls.pq` as described above, even when `allowDowngrade` is already true,
  - any other change to `spec` while the stored `allowDowngrade` is true, for example `spec.lfsProxy.image`, `spec.lfsProxy.enabled`, `spec.lfsProxy.namespace` or the metrics settings. The only change open to others is setting `allowDowngrade` back to false, alone,
  - deleting a KafscaleCluster whose `allowDowngrade` is true, because that also removes its floors. This includes a cascading delete by the garbage collector when the owner of such a cluster is deleted: the collector is not a cluster admin, so the cluster stays until an admin clears `allowDowngrade` or deletes it. A delete while the namespace is being deleted is still admitted, so a user who may delete the Namespace of such a cluster can remove its floors that way. Do not give tenants delete on their Namespace if that matters.
- With the guard on, the same cluster-admin check also protects `spec.lfsProxy.allowSharedNamespace`: non-admins cannot create a cluster with it true or change it from false or unset to true. Operator service accounts and `proxy.guard.trustedSubjects` receive no exemption. Non-admins may keep an existing true setting unchanged or clear it, subject to the other admission rules; enabling it again requires an admin. This applies before a TLS policy or proxy is enabled and to both served API versions. The guard-off behavior is unchanged.
- This covers `kubectl edit`, `kubectl patch` (merge, JSON and strategic), `kubectl apply` and server-side apply, and both API versions, because they all reach the API server as the same create or update. Unchanged writes, raising the policy and setting `allowDowngrade` back to false stay open to anyone who may write the cluster. Disabling LFS or metrics, moving the proxy namespace and an image the floor does not allow need `allowDowngrade`, so they are cluster admin tasks too. A GitOps prune or apply of such a cluster by a service account that is not a cluster admin fails while `allowDowngrade` is true.
- The operator also checks who could have written a downgrade. With the guard on, it applies a weaker spec, an image the floor does not allow, a removed Service or a removed floor under `allowDowngrade` only when both hold:
  - it has seen `allowDowngrade` false since the guard was enabled and since the last change it allowed. It records this on its own floor (the floor named for the current proxy namespace) with `kafscale.io/pq-downgrade-armed: "true"`, and only when that floor also carries `kafscale.io/operator-release` for this operator. Only the operator service account can write such a floor. Floors without that label are not covered by the operator-only admission policy, and the operator ignores their armed flag, their policy and their image. If the own floor is missing during a namespace move, the operator carries consent from the cluster’s previous release-labelled floor. Without a release label, or when no such floor exists, the cluster is not armed. With the admission policy only a cluster admin can then set `allowDowngrade` to true, so a spec written before the guard, before the policy was installed or on Kubernetes without the policy is not applied until an admin sets `allowDowngrade` false and then true again,
  - with a dedicated proxy namespace, `BrokerNamespaceIsolated` is `True`. While it is not, the floor is also disarmed, so a downgrade written while someone else could write the cluster stays held after the access is removed, after a key rotation and after a restart.
- Otherwise the operator keeps the applied policy, image, Services and floors, and sets `ProxyTLSPolicyDowngradeBlocked` to `True` with a message that lists the fields that differ from what is applied (`spec.proxy.tls.pq.profile`, `spec.proxy.tls.pq.requirePQ` and `spec.lfsProxy.image`). The message never names Secrets. This applies to cluster admins too: while `BrokerNamespaceIsolated` is not `True`, an admin cannot lower the policy either. Setting `allowDowngrade` to true applies every held change in the spec, including changes someone else wrote while it was false (for example the image). Before you toggle, read that condition. To apply a held downgrade, remove the access, rotate the forwarding key if `ForwardingKeyRotationRequired` asks for it, check the spec against the message, set `allowDowngrade` to false, wait until the message of `ProxyTLSPolicyDowngradeBlocked` changes, and set it to true again in the same API update as the intended change. Set `allowDowngrade: true` and all intended policy, image, namespace or Service changes together in one patch or apply. A separate approval-only update can reconcile and consume consent before the change arrives. Each later downgrade needs the same toggle. Deleting the cluster is the exception: an admitted delete removes its floors without the toggle, unless `BrokerNamespaceIsolated` is set and not `True`.
- With the guard on, every trusted reconcile with `allowDowngrade` true records `kafscale.io/pq-downgrade-pending: "true"` and stays armed until the Deployment, old-floor cleanup and all Service steps succeed, or the LFS Deployment and Services have all been removed. Any successful reconcile consumes this one approval, even if the policy and image stay the same. A failed write or operator restart retries the change without another toggle. A distrust finding clears pending consent; observing `allowDowngrade` false clears it and re-arms the floor.
- While `allowDowngrade` stays true after the policy is applied, `ProxyTLSPolicyDowngradeBlocked` is `False` with the reason `ProxyTLSAllowDowngradeLeftOn`, and the console shows it in amber. Set `allowDowngrade` back to false.
- After a downgrade to no policy, the operator keeps checking the cluster namespace while the key history of the cluster has an entry, so `ForwardingKeyRotationRequired` does not disappear with the policy.
- A default under `spec.proxy` in the served KafscaleCluster CRD would change stored clusters without any write. The operator treats such a CRD as outdated: `ProxyNamespaceIsolated` is `False` with the reason `KafscaleClusterCRDOutdated`, and the applied policy is kept until the CRDs of this release are applied again.

#### Admin-level limits

- Admin-level limits remain. The policies do not stop a cluster administrator who deletes a policy or its binding, edits the `ValidatingAdmissionPolicy` objects, or runs an API server with the `ValidatingAdmissionPolicy` admission plugin disabled. `helm template` renders the policies only when the capability or Kubernetes 1.30 or later is passed. Restrict who may change `admissionregistration.k8s.io` objects. Ingress and Gateway API objects can route to the proxy Service from outside the proxy TLS listener, so restrict who may create them in front of the proxy, and deny `externalIPs` cluster wide with the `DenyServiceExternalIPs` admission plugin or a policy of your own.
- The floor is not trusted for the image. Setting `spec.image` is part of the protected fields, so changing it needs the annotation, and the operator only accepts its built-in or allowlisted image.
#### Known limits

- Known limits: one operator release per cluster resource, because a policy of another cluster whose floor is missing cannot be told apart from this one; an operator floor of a deleted cluster stays until the operator service account or an administrator who first removes the policies deletes it.

#### Dedicated proxy namespace

With the guard on, the proxy namespace is the security boundary, because Kubernetes admission cannot tell a trusted writer of Pods, Services or EndpointSlices from another one in a namespace that other workloads share.

##### Opting a namespace in

- A cluster administrator opts a namespace in. Annotate the Namespace with `kafscale.io/proxy-for: <cluster namespace>/<cluster>`, then set `spec.lfsProxy.namespace` (operator) or `proxy.namespace` (Helm). With the guard on, an admission policy lets only a cluster admin set, change or remove `kafscale.io/proxy-for`, also through the `namespaces/status` and `namespaces/finalize` subresources, so a user of a cluster cannot point the proxy at a namespace they chose. A GitOps service account that sets or changes the annotation must therefore be a cluster admin; re-applying a Namespace with the annotation unchanged is allowed. Kubernetes lets a Role in a namespace grant writes to that Namespace object itself, so update, patch or delete rights on `namespaces`, and update or patch rights on `namespaces/status` or `namespaces/finalize`, held in the proxy, cluster or operator namespace count as a risk in the isolation checks. Without the annotation the operator sets `ProxyNamespaceIsolated` to False with the reason `ProxyNamespaceNotAllowed`, emits an Event and writes nothing, so no Secret is mounted there.
- The operator creates the proxy Deployment, Services and NetworkPolicy in that namespace, labelled `kafscale.io/cluster` and `kafscale.io/cluster-namespace` and not owned by the cluster resource (an owner reference cannot cross namespaces). It adopts an existing object only when it carries those labels of this cluster, and refuses any other object. Create the TLS, identity, ACL and S3 Secrets the proxy mounts in the proxy namespace. The `-sec` policy keeps other Pods from mounting them. Secrets are protected only for a dedicated proxy namespace, never in a namespace that holds brokers. The operator knows its brokers. The hook Job lists the live KafscaleClusters (read only) and the namespaces of `proxy.etcdEndpoints`, and writes no Secret names when the proxy namespace holds a cluster, so broker Pods are never blocked. It reports that namespace as a broker namespace and fails unless `proxy.guard.allowSharedNamespace` is set.
##### Isolation checks

- One function, `NamespaceRisks`, decides whether a namespace is isolated. The operator, the hook Job and the operator start-up check all call it. It reports a broker namespace, a non-admin subject that can write Pods, Services, Endpoints, EndpointSlices, workloads or `pods/exec`, attach or ephemeral containers, that can impersonate users, groups, service accounts, UIDs or user extras, that can bind or escalate Roles or ClusterRoles, that can read or delete Secrets, that can delete KafscaleClusters or write their status, that can update, patch or delete the Namespace or update its status or finalize subresources, that can reach the kubelet through `nodes/proxy`, that can write admission policies, their bindings or webhook configurations, that can approve certificate signing requests or use a signer to approve them, that can write `ClusterProxyTLSFloor` objects, or that holds any rule with the verb `*`, a Pod with the proxy labels that is not managed by the proxy Deployment, a Service that selects the proxy Pods and an EndpointSlice that is not managed by the endpoint controllers. The trusted set is exact: the Kubernetes control plane users (`system:kube-controller-manager`, `system:kube-scheduler`, `system:kube-proxy` and the API server kubelet client `kube-apiserver-kubelet-client`, which kubeadm binds to `system:kubelet-api-admin`), `system:masters`, service accounts in `kube-system`, the operator service account, the service account of the floor hook Job and `proxy.guard.trustedSubjects` (`KAFSCALE_PROXY_TRUSTED_SUBJECTS`). A ClusterRoleBinding to `cluster-admin`, or to a ClusterRole with a rule that grants every verb on every resource in every API group, counts as an admin binding, the same as in the broker policies. `system:authenticated`, `system:unauthenticated` and the service account groups are never trusted, and a wildcard rule counts. A finding sets the reason `ProxyNamespaceNotIsolated`, holds `Ready` at False and creates nothing. A stray Pod or Service is reported, never deleted.
- When the proxy runs in a dedicated namespace, the operator runs the same check on the cluster namespace and sets the condition `BrokerNamespaceIsolated`. It also reports a NetworkPolicy that selects the broker pods and is not the operator's own, and a Pod that references the identity Secret and is not a broker Pod. Write access to NetworkPolicies, to KafscaleClusters and to their status, and delete access to KafscaleClusters and Secrets count as a risk there. A read of the identity Secret cannot be denied by admission, so a subject or service account that can read Secrets in the cluster namespace is reported and must be removed by an administrator. When the proxy shares the cluster namespace, the `ProxyNamespaceIsolated` check already covers it.
- The condition has these states. In every state except `True`, the operator holds `Ready` at False with the same reason, logs an INFO line prefixed with `WARNING:` and emits an Event.
  - `BrokerNamespaceNotIsolated`: a subject or Pod that could read or use the forwarding key exists now.
  - `ForwardingKeyRotationRequired`: such a subject or Pod existed and is gone, but it may have kept a copy of the key. The condition stays False until the identity Secret in the cluster namespace holds a key that was never exposed.
  - `ForwardingKeyMismatch`: the identity Secret in the proxy namespace holds a different key than the one in the cluster namespace. After an exposure, a missing copy or an empty `key` entry in the proxy namespace counts as a mismatch too. Write the same key to both.
  - `ForwardingKeyHistoryFull`: more than 32 exposed keys were recorded for this cluster. Rotate the key, then reset the history of the cluster.
  - `ForwardingKeyHistoryDamaged`: the history of this cluster is missing or damaged, so the operator cannot tell whether the current key was exposed. Rotate the key, then reset the history of the cluster.
  - `BrokerNetworkPolicyNotOwned`: only a NetworkPolicy that selects the broker pods and is not the operator's own was found. This does not involve the key, so it needs no rotation.
  - `True`, with the reason `BrokerNamespaceIsolated`: no finding, and no rotation is pending.
- How the operator remembers exposed keys:
  - On every check that reports `BrokerNamespaceNotIsolated`, the operator takes a fingerprint of the `key` entry of the identity Secret in the cluster namespace. On every check where `ProxyNamespaceIsolated` has the reason `ProxyNamespaceNotIsolated`, it takes a fingerprint of the `key` entry of the copy in the proxy namespace. A missing Secret or an empty `key` entry is not recorded. The key in the cluster namespace is recorded also while the proxy namespace is not opted in. The operator reads and compares the copy in the proxy namespace only when that namespace carries `kafscale.io/proxy-for` for this cluster.
  - The fingerprint is an HMAC, with a random key that only the operator holds, over the SHA-256 digest of the key. Each cluster has its own history Secret in the operator namespace, named `kafscale-key-history-` followed by a hash of the cluster namespace and name. Its annotation `kafscale.io/cluster` names the cluster; a history whose annotation names another cluster counts as damaged. The Secret `kafscale-key-history` in the operator namespace lists every cluster that has a history. Nothing is stored in the cluster status, so a user who can write the status cannot clear it.
  - Only a key that is not in the history clears the condition. Changing labels, annotations or other entries of the Secret does not. Deleting the Secret does not; the condition stays False and says that the Secret has no key. Putting back any exposed key, also an older one after a valid rotation, sets the condition to False again.
  - When the operator cannot save a fingerprint, for example because of a conflict, it tries again on every check and never sets the condition to `True` until the fingerprint is saved. Until then it keeps a SHA-256 digest of each exposed key in memory, at most 32 per cluster. A 33rd key replaces them with a full marker, which is saved as a full history once saving works again. When a read fails after an exposure was seen, the operator records the current keys on the next check. A history holds up to 32 fingerprints. After that the operator replaces the list with a marker, and the condition stays `ForwardingKeyHistoryFull`. Older fingerprints are never dropped on their own.
  - The history stays when the cluster is deleted and created again under the same name, when the proxy moves to the shared namespace and back, and when the guard is turned off and on.
  - With the guard on, an admission policy lets only the operator service account and cluster admins write or delete the Secrets `kafscale-key-history*` in the operator namespace. While the operator namespace is being deleted, anyone allowed to delete Secrets there, such as the namespace controller, may delete them, so deleting the namespace after an uninstall does not hang. Still, give only administrators rights in the operator namespace.
  - If the history Secret of a listed cluster is missing, or its `hmac-key` entry is missing or damaged, the operator does not start a new history. The condition stays `ForwardingKeyHistoryDamaged`. If more than 32 keys were exposed while the history was damaged, the condition is `ForwardingKeyHistoryFull` after the reset, and a second rotation and reset are needed.
  - To reset the history of one cluster, a cluster admin first rotates the key, then deletes the cluster's history Secret and removes the cluster's entry from `kafscale-key-history`. Deleting `kafscale-key-history` alone forgets nothing, because the operator lists the clusters again. Deleting `kafscale-key-history` and every `kafscale-key-history-*` Secret forgets the history of every cluster, and so does deleting the operator namespace. With the guard on, an admission policy lets only a cluster admin delete the operator namespace.
- To rotate the forwarding key after a subject lost access:
  1. Remove the subject's access and every workload, ConfigMap and Secret it created in the cluster namespace and the proxy namespace. The operator only detects Pods that reference the identity Secret. It cannot see a copy of the key in another object.
  2. Create a new key and write it to the identity Secret in the cluster namespace and to the copy in the proxy namespace. Use the same Secret name in both, as in [Setup step by step](#2-create-the-secrets).

     ```sh
     openssl rand -out identity-key 32
     kubectl -n NAMESPACE create secret generic IDENTITY_SECRET --from-file=key=identity-key --dry-run=client -o yaml | kubectl -n NAMESPACE apply -f -
     kubectl -n CLUSTER-proxy create secret generic IDENTITY_SECRET --from-file=key=identity-key --dry-run=client -o yaml | kubectl -n CLUSTER-proxy apply -f -
     rm identity-key
     ```

  3. Brokers and proxies read the key for each new connection, and Kubernetes updates the mounted Secret volumes within about a minute. Until both sides have the new key, new backend connections are rejected and existing ones continue. See [Forwarding key changes](#rotation-and-reload).
  4. The operator checks again within a minute. It sets `BrokerNamespaceIsolated` to `True` once both copies hold the same new key. Check it with `kubectl -n NAMESPACE get kafscalecluster CLUSTER -o jsonpath='{.status.conditions[?(@.type=="BrokerNamespaceIsolated")]}'`.
  If the subject still had access while you rotated, the new key is recorded too, and you need another rotation after you remove access.
- The rotation check runs only with a dedicated proxy namespace. With the proxy in the cluster namespace, `ProxyNamespaceIsolated` covers that namespace and the history is kept, but no rotation is required until the proxy moves to a dedicated namespace again.
- The opt-out is explicit and logged: `spec.lfsProxy.allowSharedNamespace: true` (Helm `proxy.guard.allowSharedNamespace=true`) sets the reason `ProxyNamespaceSharedAccepted`, and the operator logs an INFO line prefixed with `WARNING:` with the risks. While the namespace check holds the proxy back, the condition `ProxyTLSPolicyDowngradeBlocked` is False with the reason `ProxyTLSPolicyHeldBack` and names the requested policy and the failed check, so it never reads as applied.
- Operator namespace: keep the operator in its own namespace and do not give workloads rights there, because the operator service account writes the floors. With the guard on, the hook Job runs the same check on the release namespace and fails unless `operator.proxyTLSFloorGuard.allowSharedOperatorNamespace=true`, and the operator logs an INFO line prefixed with `WARNING:` at start.
##### Guard overview in the console

- The operations console shows the guard in a "Quantum guard" card in Cluster Health and in a read-only "Guard overview" tab. Neither changes anything. The console reads KafscaleCluster conditions and merges recent weak-client lists from verified proxy replicas. Its cluster-wide role reads KafscaleClusters and ClusterRole/ClusterRoleBinding metadata. Namespaced RoleBindings allow Pod listing, Deployment/ReplicaSet reads and Role/RoleBinding metadata reads only in proxy namespaces; it has no `pods/proxy` permission and never reads Secrets or key material. The chart binds the reader role in the standalone proxy namespace, and the operator binds it in each managed proxy namespace and removes the binding when the proxy moves or is deleted.
- Each cluster in the Guard tab shows its configured proxy namespace and explicitly labels sharing with the cluster namespace. The shared-namespace exception is highlighted from `spec.lfsProxy.allowSharedNamespace`, even when the last operator condition still reports an isolated namespace or the guard is off. This makes an accepted exception visible before the next reconcile.
- The card has one of six states. The worst cluster decides it when there are several.
  - Guard setting off (grey): the guard setting is off; retained admission policies and TLS floors may still apply. This is not an error. See [Upgrading from v2.2.0 to v2.3.0](/upgrade/v2.2.0-to-v2.3.0/#stage-b-enable-the-guard-optional-one-way).
  - TLS policy retained (blue): the guard setting is off, but verified replicas still reject weak key exchanges. Forwarding-key protection is not verified. A cluster with Guard off takes priority over this state in the overview.
  - On, no policy (blue): the guard is on and the proxy is observing clients rather than rejecting them. This includes `hybrid-cnsa`, `requirePQ` alone, and no policy. This is the normal middle step of Stage B. A cluster whose proxy is not enabled also shows this, because no policy is in force. The Guard view reports the configured policy; investigate held-back or downgrade-blocked conditions before relying on it.
  - Protected (green): operator checks pass for the current generation and every discovered replica reports that its running process rejects weak key exchanges. A mixed rollout or an unavailable replica shows amber; the desired CRD profile alone cannot make the card green.
  - Degraded (amber): nothing is exposed, but the policy is not fully in force. For example `ProxyTLSPolicyHeldBack`, `ProxyTLSAllowDowngradeLeftOn`, `KafscaleClusterCRDOutdated`, a condition that is `Unknown` (this includes a key fingerprint the operator has not saved yet), `BrokerNetworkPolicyNotOwned` (that policy may open direct access to the broker pods), or "checks pending" when a condition is `True` but its `observedGeneration` is older than the cluster's `metadata.generation`.
  - At risk (red): `BrokerNamespaceNotIsolated`, `ProxyNamespaceNotIsolated`, `ForwardingKeyRotationRequired`, `ForwardingKeyMismatch`, `ForwardingKeyHistoryFull` or `ForwardingKeyHistoryDamaged`.
- Red beats amber, and amber beats blue. Under the headline the card shows the first failing reason in plain words, how long the state has lasted (from the `lastTransitionTime` of that condition), and a "How to fix" link. The tab lists every check of every cluster, with the operator message (cut to 512 characters) for each check that is not `True`. With the guard on and no KafscaleCluster, the card reads "No cluster found" in grey.
- The console learns that the guard is on from `KAFSCALE_PROXY_TLS_GUARD`, which the chart sets from `operator.proxyTLSFloorGuard.enabled`, and does not infer the runtime mode from old status conditions. The console caches the cluster list and client snapshots for 5 seconds. Runtime mode comes from each proxy process, not the desired profile. Outside Kubernetes the console cannot read the clusters, and the card shows "Status unavailable".

##### Retained TLS enforcement

Turning the chart guard setting off does not remove existing admission policies or TLS floors. A managed proxy keeps strict rejection when its retained floor requires it, so subsequent image, certificate and resource updates can roll out. A new observation-only managed floor does not turn on rejection merely because the floor CRD is installed. Older strict floors without recorded observation state are treated as enforced for compatibility with retained admission policies. An administrator must lower a retained strict floor through the existing downgrade process, even with the guard setting off: let the operator observe `spec.proxy.tls.pq.allowDowngrade: false`, then approve the weaker profile with `allowDowngrade: true`. Approval is consumed after the downgrade; an unarmed edit remains blocked. Retained admission policies deny a tenant setting approval or lowering the profile.

With the guard setting off, verified rejecting replicas appear as "TLS policy retained" rather than "Protected" or "Not quantum protected". Mixed or unavailable replicas require attention. The console does not claim forwarding-key protection in this state.

The chart sets `KAFSCALE_OPERATOR_PROXY_POD_POLICY` to the managed proxy Pod admission policy name. The operator reads that policy directly so a new strict cluster can start while the policy is retained; its first Pod enforces strict rejection even though the guard setting is off. When `rbac.create=false`, grant the operator `get` on that named `validatingadmissionpolicies` resource in `admissionregistration.k8s.io`; a denied read stops reconciliation.

##### Moving the proxy

- Moving the proxy to another namespace, or refusing the new one, removes the old Deployment and Services. Once the proxy runs in the new namespace, the operator also removes the old floor when it enforces nothing, or when the floor of the new namespace holds at least the same policy. The new floor starts with the strongest policy of the old floors, so after a move the old floor is removed without `allowDowngrade`. An old floor that is stronger than the new one stays until `spec.proxy.tls.pq.allowDowngrade` is set. The operator does that itself with a finalizer, `kafscale.io/proxy-cleanup`, which it sets when the proxy runs outside the cluster namespace or the guard is on. Old namespaces are found through the cluster labels and the floors, so there is no status field. A stuck finalizer is visible on the cluster resource and an administrator can remove it.
- The operator waits for the schema: at start it checks that the served KafscaleCluster CRD has `spec.lfsProxy.namespace`, and it holds a dedicated proxy namespace with the reason `KafscaleClusterCRDOutdated` until it has. With the operator guard the hook Job applies the KafscaleCluster and KafscaleTopic CRDs of this release with server-side apply. It keeps a served CRD that is newer, judged by its fields, its served versions and the annotation `kafscale.io/crd-schema`.
- Broker scaling is never blocked by the guard. Scaling the broker StatefulSet through `/scale`, the proxy `/scale` subresource, and EndpointSlice changes of the brokers are admitted with the floor active, with the floor missing, and with the proxy in another namespace. The envtest suite covers each case.
##### External IPs

- `spec.externalIPs` can intercept the proxy address (CVE-2020-8554) and is part of the default `edit` role, so it is denied on every Service in every namespace while a floor is active, unless an administrator labels the Namespace `kafscale.io/allow-external-ips: "true"`. Only administrators write a Namespace. The rule holds from the first request, so it does not wait for an address to be recorded. The protected addresses on the floor (`spec.protectedIPs`, the cluster IPs and load balancer IPs of the proxy Services) are a second layer: an `externalIP` equal to one is denied even in a labelled namespace, and so is a load balancer status write of one by anyone but the Kubernetes controllers. A Service that already had `externalIPs` when the guard was enabled is not rewritten, but the operator (on every reconcile, with the condition `ProxyNamespaceIsolated` False and the reason `ExternalIPsPresent`, holding the cluster not ready) and the hook Job (which fails) list it. Remove the field or label its namespace. Updates that add no new address to such a Service are still admitted, so controllers keep working. The operator requeues every few seconds until a `LoadBalancer` proxy Service has its address in `protectedIPs`. The Helm hook Job also runs after install and upgrade (`post-install,post-upgrade`) and waits up to two minutes for the ClusterIP and the load balancer address before it writes them. Ingress and Gateway API objects can also route to the proxy Service, so restrict who may create them. Enabling the `DenyServiceExternalIPs` admission plugin remains the cluster wide defence.
- Other controllers that must write EndpointSlices or load balancer status of a proxy Service are added with `proxy.guard.trustedControllers`.

#### Disabling the guard, LFS or metrics, and uninstalling

- Disable LFS or its metrics Service while the guard is on: set `spec.proxy.tls.pq.allowDowngrade: true` in the same update that disables LFS or metrics, wait for the removal to succeed, and unset it afterwards. For metrics-only removal, include `spec.lfsProxy.metrics.enabled: false` in that same update. The operator then annotates its own Services and floor, deletes the Service and releases the annotations. There is nothing to annotate by hand.

```sh
kubectl patch kafscalecluster CLUSTER --type merge -p '{"spec":{"proxy":{"tls":{"pq":{"allowDowngrade":true}}},"lfsProxy":{"enabled":false}}}'
# Wait for the proxy Deployment and Services to be removed before clearing approval.
kubectl patch kafscalecluster CLUSTER --type merge -p '{"spec":{"proxy":{"tls":{"pq":{"allowDowngrade":false}}}}}'
```

- Delete the cluster resource while the guard is on. The finalizer lets the operator remove the Deployment and Services of a dedicated proxy namespace itself. The floor is kept, so a later cluster of the same name cannot start weaker, unless `allowDowngrade` is set, in which case the operator lowers and removes it. Without `allowDowngrade` an administrator removes an orphaned floor after deleting the policy bindings.

```sh
kubectl delete kafscalecluster CLUSTER
```

- Turn the guard flag off. This is not an undo. The policies, bindings and floors stay, so the cluster stays on 2.3.0 with the extra security in place, and nothing else changes. Enabling the guard is a one-way move, see [Upgrading from v2.2.0 to v2.3.0](/upgrade/v2.2.0-to-v2.3.0/). KafScale support may ask you to remove the guard objects. The steps are in the [support appendix](/upgrade/v2.2.0-to-v2.3.0/#appendix-removing-the-guard-objects-support-only).

```sh
helm upgrade RELEASE CHART --namespace NAMESPACE --reset-then-reuse-values --set operator.proxyTLSFloorGuard.enabled=false
```

### Standalone Helm proxy

Set `proxy.tls.pq.requirePQ` and `proxy.tls.pq.profile`. They need `proxy.security.tlsSecretRef`.
This path covers the Kafka listener and the LFS HTTPS listener, the same as the operator-managed proxy.

#### Requirements

- A policy requires Kubernetes 1.30 or later, because the chart installs ValidatingAdmissionPolicies. On a cluster that does not serve that API, `helm install` and `helm upgrade` fail when a pq policy is set. For `helm template`, pass a Kubernetes version of 1.30 or later, or `--api-versions admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy`. With no policy set, nothing in this section is rendered.
#### Floor and hook Job

- A policy installs a `ClusterProxyTLSFloor` CRD and one cluster scoped floor named `<proxy namespace>.<release>` through a Helm hook Job that runs before and after install and upgrade. The Job runs the operator image with `proxy-tls-floor`, a ServiceAccount and a ClusterRole that can only get, create and update the CRD and the floors, and it waits until the CRD is served before it writes the floor. Nothing has to be applied by hand. Helm cannot create a custom resource whose CRD is in the same release, which is why a Job writes both. The floor holds the profile, `requirePQ`, the proxy image, ports, Service names and Service type, and `spec.namespace`. The policies take it as their parameter with `parameterNotFoundAction: Deny` and are narrowed by `resourceNames` and `objectSelector`, so a missing floor never blocks unrelated workloads. A CRD parameter kind is not affected by [kubernetes/kubernetes#130887](https://github.com/kubernetes/kubernetes/issues/130887).
#### Isolation and namespace

- The proxy stays in the release namespace unless you set `proxy.namespace` to a namespace the administrator annotated with `kafscale.io/proxy-for` (see Dedicated proxy namespace). With a policy set, the hook Job runs the same isolation check as the operator against the live API and fails `helm install` and `helm upgrade` with the list of risks. `proxy.guard.allowSharedNamespace=true` accepts that risk, logged. `proxy.guard.trustedSubjects` adds exact subjects to the trusted set, `proxy.guard.trustedControllers` adds controllers that may write EndpointSlices and load balancer status, and `proxy.guard.allowedImages` lists proxy images that are not a downgrade. The check does not run under `helm template`.
#### What the policies reject

- The Deployment policy applies to the Deployment named by the chart and requires the release's pod template labels. While the floor is active it rejects, on create and update: a proxy profile or `requirePQ` weaker than the floor or than the previous object, a profile or `requirePQ` variable defined twice, a proxy image that differs from `spec.image` of the floor, any `command` or `args` on the proxy container, any init container, any container other than `proxy`, and a volume mount outside the paths the chart renders. Pod, ephemeral container, Service, EndpointSlice and Endpoints policies work as in the operator list above. The four `-broker-` admission policies do not apply to a standalone Helm proxy, because that path has no broker namespace and no KafscaleCluster for the operator to reconcile.
#### Allowing a downgrade

- A weaker policy, or a command, args, init container, extra container or extra mount, needs the annotation `kafscale.io/pq-allow-downgrade: "true"` on the Deployment and on the floor. Set `proxy.tls.pq.allowDowngrade=true` for one `helm upgrade`. The hook Job annotates the floor, lowers it and the Deployment gets its annotation from the chart. Run a second `helm upgrade` without `allowDowngrade`, which clears the annotation again.
- The chart image, which includes every chart version bump, and the images in `proxy.guard.allowedImages` are not a downgrade, so a normal `helm upgrade` needs no annotation. Any other proxy image is a protected change and needs `proxy.tls.pq.allowDowngrade=true` for one upgrade.
- A policy on the floor allows only the operator service account of an operator floor. A Helm floor may be written by the hook Job service account, a cluster admin (a member of `system:masters`, or a user whom RBAC allows every verb on every resource cluster wide, such as the kubeadm group `kubeadm:cluster-admins`) and `proxy.guard.trustedSubjects`. Helm floors are protected by the same rule set: lowering, deleting and changing the protected fields need the annotation first, a delete is admitted only after the floor was lowered to no policy, and the delete is also admitted while its namespace is being deleted.
#### Turning the policy off

This is a consented downgrade of the TLS requirement, not a removal of the guard and not a rollback of the 2.3 posture. The ValidatingAdmissionPolicies, the bindings and the floor stay. A later upgrade can raise the floor again only because you used `allowDowngrade`.

To lower the TLS requirement, upgrade once with `proxy.tls.pq.allowDowngrade=true` and no profile. The Job annotates and empties the floor and the Deployment loses the pq environment. Then run a normal `helm upgrade` without `allowDowngrade`, which clears the annotation. The policies and the floor stay.

If you need to delete the objects, that is a support procedure. See the [support appendix](/upgrade/v2.2.0-to-v2.3.0/#appendix-removing-the-guard-objects-support-only).

#### Uninstall

- Uninstall leaves the policies, bindings and floor in place, so a later install cannot silently lower the floor. That is the intended 2.3 posture, not an incomplete uninstall.
- The floor is not a Helm object: the hook Job creates it, and `helm uninstall` does not delete it.
- The proxy Service cannot be deleted while the floor is active unless the Service and the floor both carry `kafscale.io/pq-allow-downgrade=true`.
- To uninstall and keep a strict floor, annotate the floor and the Service with that key, then run `helm uninstall`, then remove the annotation from the floor so a later install cannot lower it.
- To uninstall after lowering the TLS requirement, run `helm upgrade` once with `proxy.tls.pq.allowDowngrade=true` and no profile, then `helm uninstall`. The Job lowers the floor under the annotation and the chart annotates the proxy Service. Then delete the bindings, the policies and the floor of this release only. These labels are the ones the chart and the hook Job write (`app.kubernetes.io/instance` and `app.kubernetes.io/component=proxy-tls-floor`). Do not use the operator-release selector.

```sh
kubectl delete validatingadmissionpolicybinding -l app.kubernetes.io/instance=RELEASE
kubectl delete validatingadmissionpolicy -l app.kubernetes.io/instance=RELEASE
kubectl delete clusterproxytlsfloors -l app.kubernetes.io/instance=RELEASE,app.kubernetes.io/component=proxy-tls-floor
```

The same commands are in the [support appendix](/upgrade/v2.2.0-to-v2.3.0/#standalone-helm-proxy).

### Upgrading to 2.3.0

v2.3.0 does not enable security automatically. A plain `helm upgrade` of a 2.2.0 install with default values makes the cluster 2.3.0, does not enable the guard and cannot fail on it. Enabling the guard is a separate, one-way step. Its hook Job upgrades the KafScale CRDs. Until then, or until you apply the CRDs by hand, the operator reports `KafscaleClusterCRDCurrent=False` on every cluster, which is expected. See [Upgrading from v2.2.0 to v2.3.0](/upgrade/v2.2.0-to-v2.3.0/).

#### Upgrade with default values

- The chart renders no floor CRD, Job, policy or floor. The operator ClusterRole gains read access to `clusterproxytlsfloors` and the other floor kinds, and `get` on the `kafscaleclusters.kafscale.io` CRD, which is harmless. Brokers scale as before, and the proxy stays in its current namespace.
- Helm does not upgrade the `crds/` directory, so the cluster keeps serving the 2.2.0 KafscaleCluster schema and the API server drops `spec.proxy.tls.pq` and `spec.lfsProxy.namespace`. The operator compares the served CRD with the schema it was built with and sets the condition `KafscaleClusterCRDCurrent` on every cluster. It is False with the reason `KafscaleClusterCRDOutdated`, names the missing fields and the `kubectl apply` command, and the operator emits a Warning Event and logs an INFO line prefixed with `WARNING:`, also at start. `Ready` does not change. While it is False or Unknown the operator rechecks every minute, so it turns True without a change to the cluster once the CRDs are current.
#### Opting in

- Opt in with `operator.proxyTLSFloorGuard.enabled=true` (operator) or a `proxy.tls.pq` policy (Helm). The `ClusterProxyTLSFloor` CRD is applied by the hook Job (pre and post install and upgrade) and by nothing you run. With the operator guard the hook Job also applies the KafscaleCluster and KafscaleTopic CRDs of this release with server-side apply and the field manager `kafscale-crd-upgrade`, waits until they are established, and keeps a served CRD that is newer. If a served CRD has extra fields or versions and also lacks fields this release needs, the hook Job fails with the names of both and does not change the CRD. Remove the extras or add the missing fields, then run `helm upgrade` again. For those two CRDs it may only get and patch them by name. The `serviceAccount` check, the dedicated namespace check and the `spec.ports` requirement apply only then. On a 2.2.0 cluster, enable the guard first so the hook Job upgrades the CRDs, then move the proxy to a dedicated namespace, then set the policy. See Stage B of [Upgrading from v2.2.0 to v2.3.0](/upgrade/v2.2.0-to-v2.3.0/).
- The guard needs the hook Job. A guard upgrade with `helm upgrade --no-hooks` installs admission policies that refer to the `ClusterProxyTLSFloor` kind before the cluster serves it, so they check nothing. The next `helm upgrade` stops with an error that lists the commands to delete those policies. Delete them, then run `helm upgrade` again with hooks.
#### Hook Job

- The hook Job runs as `pre-install`, `pre-upgrade`, `post-install` and `post-upgrade` hooks and is idempotent. The pre hooks write the floor before the proxy exists, and the post hooks record the Service addresses after it exists. With a policy set and a `LoadBalancer` Service on a cluster with no load balancer controller, a post hook waits up to 2m for an address that never arrives, then logs an INFO line prefixed with `WARNING:` and succeeds, so set `helm --timeout` above 2m (the Helm default is 5m). It never lowers a floor and never replaces a newer CRD.
#### Shared or dedicated namespace

- When the hook Job finds that the proxy namespace is also a broker namespace (a live KafscaleCluster or a `proxy.etcdEndpoints` namespace is the proxy namespace), it reports the broker namespace risk and fails. Secret names that overlap do not matter for this check. Set `proxy.guard.allowSharedNamespace=true` to accept it. The Job then logs an INFO line prefixed with `WARNING:` and writes no Secret names to the floor, so the Secret protection no longer applies in that namespace. If the floor already names Secrets, because the cluster was created after the install, broker Pods that mount those Secrets stay denied until the next `helm upgrade` runs the Job and clears the names.
- Opt in to a dedicated proxy namespace by annotating the Namespace and setting `spec.lfsProxy.namespace` or `proxy.namespace`. Helm does not upgrade the `crds/` directory, so with the operator guard on the hook Job applies the KafscaleCluster CRD of this release. Without the guard, apply it first, otherwise the API server prunes `spec.lfsProxy.namespace` and `spec.lfsProxy.allowSharedNamespace`: `kubectl apply --server-side --force-conflicts --field-manager=kafscale-crd-upgrade -f deploy/helm/kafscale/crds/`. Changing the namespace of a proxy removes the old objects, the operator does that itself.

## Rotation and reload

What is reloaded:

- Certificates, client CAs, mappings and the forwarding key are read for each new connection.
- Mount whole Secret volumes without `subPath`, so Kubernetes can update the projected files.
- TLS session tickets are disabled, so reconnects revalidate certificates and mappings.

What happens during a rotation:

- An invalid rotation rejects new connections.
- Existing connections keep their original identity and trust decision until they disconnect.
- To revoke an active client, close its existing connections.

Forwarding key changes:

- Coordinate changes between proxies and brokers.
- A temporary mismatch rejects new backend connections. Existing authenticated connections continue.
- A metadata request that hits a stale pooled backend connection retries once, on a fresh connection with the same principal.
- New connection failures and Kafka response errors are not retried.

ACL changes:

- ACLs load at startup.
- Operator-managed brokers and proxies roll automatically when the referenced ACL Secret changes. The operator updates a checksum annotation on both pod templates when `acl.json` changes.
- Standalone Helm proxy: run `helm upgrade` after you change the external ACL Secret. Helm recomputes its checksum annotation from the live Secret.
- A Secret update alone does not rerender a Helm-managed Deployment.

## Handshake limits

| Limit | Default | Setting |
| --- | --- | --- |
| Total handshake deadline, started before admission | 1000 ms | `handshakeTimeoutMs` |
| Pending connections per observed source IP | 8 | `maxHandshakesPerIP` |
| Concurrent cryptographic handshake slots | 64 | `maxHandshakes` |
| Wait for a slot after the ClientHello | 100 ms | `handshakeQueueMs` |

How admission works:

- The proxy reads the first ClientHello record before it takes a cryptographic slot. Idle sockets do not use slots.
- The total handshake budget includes the queue wait.
- Connections that exceed a deadline or limit are rejected.

Tuning:

- Raise the deadline for high-latency clients.
- If a load balancer hides client IPs, configure source IP preservation or size the per-IP limit for the shared address.
- At startup, the proxy warns that source-rewriting load balancers make clients share the per-IP quota.
- PROXY protocol is not supported.

Limits of these controls:

- Peers that send a ClientHello and then stall can hold all slots until the handshake deadline.
- These controls bound handshake work. You still need edge connection rate limiting against distributed attacks.

## Internal identity protocol

The handshake between proxy and broker, before any Kafka frames:

1. The broker sends eight ASCII bytes `KSAUTH01` and a fresh 32-byte random challenge.
2. The proxy replies with a two-byte big-endian principal length, the principal, and HMAC-SHA-256 of the full broker challenge (magic bytes included) followed by the principal.
3. The broker validates the length, principal and MAC with the Go standard library.
4. The broker replies with byte `1`, then accepts Kafka frames.

Properties:

- The shared key never crosses the network.
- A proof from one connection cannot be replayed against another challenge.
- This listener has no fallback to unauthenticated framing.

### Connections and metadata

- Each backend connection has one principal.
- Pools are scoped to one frontend connection, including partition routing, retries and reconnects.
- Authenticated metadata requests pass broker ACL checks before the proxy rewrites broker addresses. They reuse the frontend connection's backend pool.
- Named denials clear topic IDs and internal-topic flags.
- Unauthorized ID lookups return the same unknown-ID response as absent IDs, without revealing the name.
- Listing metadata omits unauthorized topics. Explicit requests return an authorization error.
- Unauthorized metadata requests cannot auto-create topics.
- Metadata v4 and later auto-create topics only when both the broker setting and the client's `AllowAutoTopicCreation` flag allow it. Earlier versions have no client flag and use the broker setting. The produce ACL is checked before creation.

## Trust boundary and what is not covered

- The identity handshake authenticates the proxy's identity assertion.
- It does not encrypt or authenticate the Kafka frames that follow.
- It does not authenticate the broker to the proxy.
- Proxy-to-broker traffic is plaintext. The internal network must prevent interception and modification. Use a service mesh or CNI encryption where that is not acceptable.
- NetworkPolicy enforcement depends on your CNI.
- A compromised proxy or a leaked forwarding key can assert any principal. Isolate workloads and restrict Secret access.
- etcd is not part of this change. It runs inside the cluster.
- SASL, SASL/SCRAM and delegation tokens are not covered.

### External TLS termination

- External TLS termination remains supported for legacy deployments.
- External gateway mTLS alone gives admission, without per-client broker identity.
- No gateway identity-forwarding integration is provided.
- For per-client ACLs, use TLS passthrough to the native proxy listener.

## Other endpoints

| Endpoint | Auth | Setting |
| --- | --- | --- |
| Kafka produce and fetch through the proxy | Client certificate identity | `spec.security` / `proxy.security` |
| LFS HTTP API | Its own API key, broker principal `__kafscale_lfs_service` | `KAFSCALE_LFS_PROXY_HTTP_API_KEY` |

### LFS HTTP API

Identity:

- The LFS HTTP API does not inherit a Kafka client's certificate identity.
- It acts as `__kafscale_lfs_service`. Grant that principal only the permissions it needs.
- In authenticated mode, startup rejects an enabled LFS HTTP listener without an API key.
- Secure the HTTP endpoint on its own, and set `KAFSCALE_LFS_PROXY_HTTP_API_KEY` before you expose it.

Authorization and writes:

- Permission is checked before a direct upload or multipart operation writes to S3.
- HTTP success requires a matching Kafka Produce response with no partition error.
- Authorization failures return HTTP 403. Other broker or malformed-response failures return HTTP 502.

Revoked permission during a multipart upload:

- A denied part or completion request aborts the S3 upload and removes its session.
- Cleanup uses a bounded context, independent of request cancellation.
- A failed abort keeps the session for a retry until it expires or the proxy restarts.
- An explicit abort returns HTTP 502 if cleanup fails.
- Expiry does not abort S3 uploads. Configure a bucket lifecycle rule for incomplete multipart uploads, as described in [operations](/operations/#lfs-proxy).
- Objects created before a later Kafka failure are recorded as orphans.

### LFS module on the Kafka path

- Kafka produce and fetch requests keep their certificate identity.
- The LFS module loads the same ACL configuration as brokers.
- It checks produce permission before it uploads records to S3.
- Denied topics pass through unchanged, so the broker rejects them.

## Troubleshooting

| Symptom | Where to look |
| --- | --- |
| Proxy does not start | Invalid or incomplete TLS configuration fails startup. Check that the certificate, key, client CA, mapping and forwarding key are all present |
| Client handshake rejected | Authentication failure logs include the socket remote address and the error reason. Check the URI SAN mapping and the client CA |
| New connections fail after a rotation | An invalid rotation rejects new connections. A forwarding key mismatch between proxies and brokers rejects new backend connections |
| Many clients rejected behind one load balancer | They share the per-IP quota. Preserve source IPs or raise `maxHandshakesPerIP` |
| ACL change not applied on a Helm proxy | Run `helm upgrade` after changing the external ACL Secret |
| `spec.security` missing after upgrade | Apply the CRDs, then reapply the cluster manifest |

Metrics on the proxy health endpoint `/metrics`:

- Connection count.
- Authentication failure count, with bounded reason labels.
- Handshake duration.

Metrics have no principal or certificate labels.
Broker authorization denial metrics stay on the broker metrics endpoint.

## Validation and benchmarks

### Tests

- `make test-auth-coverage` runs the authentication, proxy, broker and operator suites with the race detector.
- It requires 100% statement coverage in the authentication and identity implementation files, the existing ACL engine and the connection identity context.
- The general repository coverage gate is separate.
- Coverage does not prove a security design is correct. The suites also test certificate rejection and rotation, identity replay and forgery, ACL impersonation, concurrent client isolation and Kubernetes reconciliation.

### Running the benchmarks

- Run `go test ./pkg/authn -run '^$' -bench . -benchmem` to measure fresh TLS, mTLS and internal identity handshakes.
- They use in-memory connections.
- TLS benchmarks include reads of the certificate, trust and mapping files. The identity benchmark uses an already-loaded key.
- They do not predict Kubernetes network latency or production capacity.
- For a deployment benchmark, compare sustained traffic using persistent clients with controlled reconnect bursts. Record proxy CPU, handshake latency, failures and broker CPU from the same workload and hardware.

### Measured local costs

One run on an Apple M1 with Go 1.27.2, using `-benchtime=500ms -benchmem`:

| Operation | Measured result |
| --- | --- |
| Internal identity handshake, key already loaded | 6.93 microseconds/op |
| Read and validate the identity key file | 14.7 microseconds/op |
| Fresh server TLS handshake | 0.471 milliseconds/op |
| Fresh mTLS handshake | 2.027 milliseconds/op |
| Concurrent mTLS reconnects, eight workers | 0.247 milliseconds/op aggregate, about 4,055 handshakes/second |
| Established mTLS connection, 64 KiB records with echo | 58.5 microseconds/op; 1,119.6 MB/second payload rate |

How to read these numbers:

- TLS figures include loading and parsing the server certificate, client CAs and principal mapping.
- Files are reloaded on each new connection, so trust and key changes take effect without a stale cache.
- There is no certificate parsing per Kafka data request.
- The identity key is read once per new backend connection. Pooled metadata requests reuse that connection and its principal.
- The reconnect result is aggregate throughput, not individual request latency.
- These in-memory microbenchmarks do not measure Kafka or Kubernetes throughput, network RTT, p99 latency, broker CPU or a production capacity limit.

### Recent weak and rejected clients

The Guard tab's read-only list shows client IP, certificate subject when available, listener, reason, offered groups, accepted/rejected action, count, first/last seen and the proxy that saw the client. A reason filter defaults to strict readiness and rejections; choose All reasons to see classical certificates, non AES-256 suites and other observations that do not by themselves block strict mode. Source ports are not retained. Offered-group summaries are limited to 128 groups and 2,048 bytes; strict-readiness detection uses the complete ClientHello. Each proxy keeps at most 1,024 entries keyed by IP/listener/reason, expires entries after two hours without a sighting and prioritizes strict-readiness and rejected rows. Other observations occupy at most 256 entries and are evicted first; if all 1,024 entries are priority rows, the oldest priority row is evicted. A source-address flood can still exhaust the bounded priority list. Restarting a proxy clears its list. IPs are personal data; the list is not persisted or used in Prometheus labels. NAT and load balancers may hide the original client IP.

Each console collection checks a proxy namespace once, lists role rules in batches and shares cluster-wide RBAC reads across its proxy targets. Those RBAC snapshots are discarded after the collection; a later refresh reads current permissions again. Batched RBAC requests can use the remaining 10-second collection budget, while proxy discovery requests and individual proxy health reads retain their 2-second limit. A timeout is shown as "Namespace isolation check timed out", and other read failures as "Namespace isolation check unavailable", separately from an unverified namespace. Neither failure permits sending the Guard token to the affected proxy. The health card reports the same check failure instead of claiming a verified runtime mode.

`GET /ui/api/guard/clients` uses the same console session protection as `/ui/api/guard`: 401 without login, 503 when console authentication is disabled, and 405 for methods other than GET after login. It returns each proxy's entries separately and reports unavailable replicas, rather than treating them as having no weak clients. The proxy's `/tls/clients` endpoint requires a bearer token with audience `kafscale-guard`. It checks the token with Kubernetes TokenReview and accepts only the configured console service account; missing/invalid tokens get 401, another service account gets 403, and unavailable authentication gets 503. Successful checks are cached for at most 30 seconds and never past token expiry; denied tokens are not cached. Unrecognized tokens have an eight-review limit per source address and a 64-review global limit per minute. The last accepted, unexpired token has a separate four-review budget per minute and one reserved review slot, alongside three general slots. This protects refreshes from junk-token traffic; the first authentication and token rotation still use the general budget. Source addresses can be shared by NAT. Cache eviction removes the oldest entry. The proxy's dedicated service account can create TokenReviews but cannot read Secrets. The console mounts a separate projected token for this audience; it never sends its Kubernetes API token to a proxy. The console must reach replica health ports, and proxies must reach the Kubernetes API for TokenReview; otherwise runtime status is unavailable. Health reads use HTTP, so anyone able to observe this traffic can capture and replay the audience token until it expires (the projection requests a 10-minute lifetime). Restrict access to replica health ports and protect this traffic with the cluster network or an encrypted network overlay. The proxy mounts a Kubernetes API service account token to perform cluster-wide TokenReview creation. A compromised proxy can use that permission as a token-validity oracle; disabling automatic token mounting also disables this view.

Discovery starts from each enabled KafscaleCluster's proxy namespace and expected Deployment, plus the explicitly configured standalone release. Managed proxies are queried only when their namespace differs from the cluster namespace and `allowSharedNamespace` is false. Both managed and standalone collection run the operator's RBAC isolation checks against uncached Kubernetes API reads before discovering replicas and sending a bearer token. This checks current RoleBindings, ClusterRoleBindings and their referenced rules on every collection; neither the last operator condition nor chart values/a previous hook run establish isolation. Unsafe RBAC marks the namespace as unverified. Unreadable RBAC is reported as an unavailable or timed-out isolation check. Both cases send no token. Standalone configuration must identify the cluster namespace with `KAFSCALE_GUARD_CLUSTER_NAMESPACE` and may not opt into a shared namespace. The operator identity and explicit trusted subjects come from `KAFSCALE_GUARD_OPERATOR_USER` and `KAFSCALE_GUARD_TRUSTED_SUBJECTS`, using the same trust rules as the operator. Dedicated namespaces can provide telemetry with the guard off or without an active TLS floor. It verifies the Deployment identity, ReplicaSet controller UID, Pod controller UID and container/volume template before querying a Pod. Unrelated namespaces and Pods with matching labels but unrelated controller references are ignored. A Pod owned by an expected ReplicaSet that fails template verification remains listed as unavailable, receives no bearer token and prevents the overview from reporting Protected, even if another replica reports strict rejection. Lists are paginated rather than truncated at 100 Pods. Up to four replicas are read concurrently, each with its own two-second timeout and a ten-second collection deadline. Concurrent browser requests share the collection, and results including discovery/token-read failures are cached for five seconds. Cancelling one browser request does not cancel the shared collection. The list shows each replica's actual rejecting/logging mode even when it has no client entries; an old or unavailable endpoint is reported as unavailable, not as a zero-weak-client result.

### Guard client access and custom RBAC

With `console.enabled=true` and `rbac.create=true`, the chart creates two roles in addition to the console's cluster/cluster-RBAC metadata reader: `<console>-proxy-reader` (namespaced Pod listing, Deployment get, ReplicaSet get/list and Role/RoleBinding get/list) and `<console>-token-review` (cluster-wide TokenReview create). For a standalone proxy the chart creates `<proxy-guard>` and its TokenReview ClusterRoleBinding, plus a reader RoleBinding in the proxy namespace. The proxy Deployment selects that account only when the chart creates it.

For managed proxies, the operator provisions a `<cluster>-lfs-proxy-guard` ServiceAccount and `<account>-reader` RoleBinding in each proxy namespace, plus a `<namespace>.<account>` ClusterRoleBinding for TokenReview (long account names are shortened). The console subject and the two role names come from `KAFSCALE_GUARD_CONSOLE_USER`, `KAFSCALE_GUARD_READER_ROLE` and `KAFSCALE_GUARD_REVIEW_ROLE`. Objects are labelled `app=kafscale-guard-access`, `kafscale.io/cluster` and `kafscale.io/cluster-namespace` and are removed when the proxy moves or is deleted.

The operator therefore receives cluster-wide `get`, `list`, `create`, `update` and `delete` on ServiceAccounts, RoleBindings and ClusterRoleBindings. Its `bind` permission is limited to the two named roles. Cleanup selects its labelled objects in code, but Kubernetes RBAC does not restrict those write/delete permissions by label: a compromised operator could modify or delete unrelated accounts and bindings anywhere in the cluster. The standalone chart provisions its own access directly and does not rely on the operator for it.

With `rbac.create=false`, an administrator must grant the console cluster-wide `get`/`list` on KafscaleClusters, ClusterRoles and ClusterRoleBindings, create the two roles, bind the reader role to the console only in isolated proxy namespaces, and bind TokenReview creation to the proxy account. For managed proxies, either grant the operator the provisioning permissions above or pre-provision all three objects with the names, labels and subjects above (and the KafscaleCluster owner reference when in its namespace). Existing matching objects need no update, but the operator still needs `get`/`list` on those accounts and bindings to verify them and check for stale access. For a standalone proxy, the chart leaves the Deployment on the default account; provision the TokenReview binding for that account in its dedicated namespace or select a dedicated account through your deployment customization. Avoid granting that permission to a default account shared by other workloads. Without these permissions, client visibility remains unavailable.

The operator reads Guard ServiceAccounts, RoleBindings and ClusterRoleBindings directly from the API, without informer watches. Namespace isolation checks also read Roles and ClusterRoles directly; administrators managing RBAC must grant `get`/`list` on those types before enabling the guard. Denied isolation reads report `ProxyCheckFailed` and hold the proxy policy back. An object created concurrently is read into a fresh object and checked for cluster ownership before provisioning can succeed. For isolation checks, the operator loads ClusterRoleBindings once, then checks a fresh metadata inventory and fetches only new or changed bindings. Deletions are removed from the next inventory; failed reads fail the check rather than reuse an old isolation result. Roles and ClusterRoles are read afresh for each check.

Provisioning and cleanup errors set `GuardClientAccessReady=False` with the current observed generation and are logged. They do not block proxy rollouts or security updates. A new managed proxy uses the guard account after provisioning succeeds and otherwise starts on the default account. An existing proxy keeps its owned guard account through transient provisioning/read/cleanup errors, so failure and recovery do not roll the replicas. An account confirmed missing or foreign is not selected. Its telemetry endpoint remains unavailable unless the selected account has TokenReview permission. The Guard tab displays the failing condition, reason, error message and a link to this setup, including when the quantum guard is off. Administrators must remove orphaned guard accounts/bindings if cleanup is denied. Fixing access allows the next reconciliation to restore visibility.
