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

Helm does not upgrade schemas stored under the chart's `crds/` directory.
Apply the CRDs before you install the new operator or add `spec.security`:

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

### Settings

| Environment variable | Helm value | CRD field | Default | Meaning |
| --- | --- | --- | --- | --- |
| `KAFSCALE_PROXY_TLS_REQUIRE_PQ` | `proxy.tls.pq.requirePQ` | `spec.proxy.tls.pq.requirePQ` | false | Reject handshakes that do not negotiate an ML-KEM group |
| `KAFSCALE_PROXY_TLS_PROFILE` | `proxy.tls.pq.profile` | `spec.proxy.tls.pq.profile` | empty | Key exchange profile, see the table below |
| none | `proxy.tls.pq.allowDowngrade` | `spec.proxy.tls.pq.allowDowngrade` | false | Allow one change to a weaker setting |

| Profile | Key exchange | TLS version | Notes |
| --- | --- | --- | --- |
| empty (default) | Go default list, X25519MLKEM768 first | Listener default | The proxy never sets `CurvePreferences`. Classical clients still connect unless `requirePQ` is true. |
| `hybrid-cnsa` | SecP384r1MLKEM1024 only | 1.3 only | CNSA 2.0 style: a hybrid of P-384 and ML-KEM-1024. Go 1.26 and later clients offer it by default. |
| `pq-strict` | ML-KEM-1024 only, no classical part | 1.3 only | Follows the key exchange of draft-becker-cnsa2-tls-profile-06. Clients must offer `MLKEM1024` explicitly, for example Go 1.27 with `CurvePreferences: []tls.CurveID{tls.MLKEM1024}`. |

Limits of `pq-strict`:

- AES-256 is not enforced. Go fixes the TLS 1.3 cipher suites and picks TLS_AES_128_GCM_SHA256 when the client offers it, so AES-128 may be negotiated. The proxy logs a WARN about this at startup and counts every such session as `weak_suite`. It does not reject them.
- CNSA 2.0 requires AES-256, so the name `cnsa2` is reserved until Go can enforce AES-256.
- CNSA 2.0 also requires ML-DSA-87 certificates. Issuing and installing them is the admin's job, through the same `tlsSecretRef` Secret. Check that every client can verify ML-DSA certificates before you switch.

How the settings combine:

- With `requirePQ` true or any profile set, a client that offers no accepted group is rejected during the handshake.
- A profile also sets TLS 1.3 as the minimum on both listeners.
- Building the proxy needs Go 1.27, which added ML-KEM-1024 to `crypto/tls`. Release images use Go 1.27.4.

### Logs and metrics

The proxy health port serves these counters on `/metrics` when the Kafka listener or the LFS HTTPS listener uses TLS.

| Metric | Labels | Meaning |
| --- | --- | --- |
| `kafscale_proxy_tls_handshakes_total` | `group` | Handshakes by negotiated key exchange group, counted when the group is negotiated and before the client Finished message is read |
| `kafscale_proxy_tls_weak_total` | `reason` | Accepted sessions or certificates with weaker cryptography |
| `kafscale_proxy_tls_rejected_total` | `reason` | Handshakes rejected by `requirePQ` or a profile |

`kafscale_proxy_tls_weak_total` reasons. Each one also logs a WARN:

- `classical_kex`: the group is not an ML-KEM hybrid or ML-KEM. With `requirePQ` or a profile this is rejected instead.
- `classical_cert`: the leaf certificate key is not ML-DSA. Server certificates are logged and counted once per certificate. Client certificates are counted on every handshake and the log is rate limited.
- `old_tls`: the session uses TLS 1.2. Only the LFS HTTPS listener allows TLS 1.2, and only when neither `requirePQ` nor a profile is set.
- `weak_suite`: a profile is set (`hybrid-cnsa` or `pq-strict`) and the cipher suite is not AES-256. Go clients often negotiate TLS_AES_128_GCM_SHA256, so `hybrid-cnsa` also counts this reason.

`kafscale_proxy_tls_rejected_total` reasons are `classical_fallback` (no ML-KEM group was offered or negotiated) and `profile_mismatch` (the client offered ML-KEM groups, but not the one the profile requires).

Each handshake also logs `negotiated_group` and `pq=true` or `pq=false` at info level.
Handshake, rejection, `classical_kex`, `old_tls`, `weak_suite` and client `classical_cert` logs are rate limited to one line per minute for each listener and reason or group, with a `suppressed` count. Server `classical_cert` logs are deduplicated per certificate, not rate limited.
At startup, a profile with a server certificate whose leaf key is not ML-DSA logs a WARN that the certificate is classical.

### Fail closed

The proxy refuses to start when:

- `KAFSCALE_PROXY_TLS_PROFILE` or `KAFSCALE_PROXY_TLS_REQUIRE_PQ` has an unknown value.
- Either one is set, but not every enabled listener uses TLS. The Kafka listener must have a TLS certificate. If the LFS HTTP listener is enabled, it must have TLS as well.
- A startup self test cannot complete a handshake that meets the policy, for example `GODEBUG=tlsmlkem=0` with `requirePQ` set.

### Operator-managed proxy

Set the policy on the cluster. It needs `spec.security.tlsSecretRef`.

```yaml
spec:
  proxy:
    tls:
      pq:
        requirePQ: true
        profile: hybrid-cnsa
```

- The operator renders the proxy environment from `spec.proxy.tls.pq` on every reconcile. A `kubectl edit` of the Deployment environment is put back on the next reconcile, and recreated pods use the operator-owned template.
- The last applied policy is stored on the Deployment as the `kafscale.io/proxy-tls-policy` annotation, and in a `ClusterProxyTLSFloor` object (`kafscale.io/v1`) named `kafscale-<cluster>-proxy-tls-floor` (label `app=kafscale-proxy-tls-floor`) that the cluster resource does not own. It holds the profile, `requirePQ`, the LFS proxy image and the container ports. Deleting and recreating the KafscaleCluster does not drop that floor. Names longer than 63 characters are shortened with a hash suffix. The operator creates the floor only while a policy is enforced, and it needs the `ClusterProxyTLSFloor` CRD, so apply `deploy/helm/kafscale/crds/clusterproxytlsfloors.yaml` first. The operator ClusterRole grants `clusterproxytlsfloors`.
- On Kubernetes 1.30 or later, the Helm chart installs ValidatingAdmissionPolicies for the operator proxy (`operator.proxyTLSFloorGuard.enabled`, default true). They are cluster wide, have `failurePolicy: Fail`, and take the floor of the cluster as their parameter, selected by the label `app=kafscale-proxy-tls-floor` in the object's namespace. A proxy without a floor is not matched.
  - The floor policy denies unlabelling, lowering and deleting a floor. Lowering and deleting follow the same two-step rule as the Helm floor: the floor must already carry `kafscale.io/pq-allow-downgrade: "true"` before the update that lowers it or the delete. An update that sets the annotation and lowers in one request is denied. A delete is also admitted while its namespace is being deleted. No service account is trusted. With `allowDowngrade` the operator itself annotates the floor, lowers it in a second update and clears the annotation on its next apply, so only `spec.proxy.tls.pq.allowDowngrade`, which logs and emits an Event, lowers the floor in normal operation. Anyone else needs to annotate the floor first, which is a floor writer right.
  - A Pod policy applies to Pods with the labels `app=kafscale-lfs-proxy` and `cluster=<name>` that have a container named `lfs-proxy`, on create and update. While the floor is active it applies the same checks as the Deployment policy: only the proxy container, no init containers or sidecars, the profile and `requirePQ` not weaker than the floor, the proxy image equal to `spec.image` of the floor, no `command` or `args`, and only the mounts the operator renders plus the service account token mount. Bare Pods and sidecars are covered, and pods created by the operator's ReplicaSet pass. A weaker pod needs the annotation on the floor only, because a ReplicaSet pod cannot carry a per-pod annotation.
  - An ephemeral container policy denies the `pods/ephemeralcontainers` update (`kubectl debug`) on those Pods while the floor is active, unless the Pod and the floor both carry the annotation.
  - A Service policy guards `<cluster>-lfs-proxy` and `<cluster>-lfs-proxy-metrics`. The selector must stay the proxy pod labels and every target port must be one of the ports in `spec.ports` of the floor. Selector and port changes, and deleting the Service, are denied unless the Service and the floor both carry the annotation. Any other Service that selects the proxy pod labels, or takes one of those names, is denied on create. Deleting a Service is admitted while its namespace is being deleted and for the generic garbage collector, which removes the Services of a deleted cluster resource.
  - If the operator disables LFS, it deletes the LFS Service, which needs the annotation on the Service and the floor. Without it the delete is denied and the operator reports the error on reconcile.
- A pq policy moves the LFS HTTP listener to HTTPS, because the operator sets the LFS TLS environment only while it applies the policy. Point LFS clients at `https://` and give them the proxy CA. If the policy is blocked, the operator keeps the TLS settings of the last applied policy.
- If the Deployment environment does not match the annotation (a hand edit), the operator restores it and then emits a `ProxyTLSPolicyRestored` Event, after the update succeeds. That Event is a Warning when the edit was weaker than the applied policy, and Normal otherwise.
- The API server rejects a downgrade of an existing object, from `pq-strict` to `hybrid-cnsa` to empty, or `requirePQ` from true to false, unless `allowDowngrade` is true in the same update. Removing `spec.proxy.tls.pq` counts as a downgrade. A pq policy also requires `spec.security.tlsSecretRef`.
- The operator itself also refuses a weaker spec, including on create after a delete, unless `allowDowngrade` is true. It keeps the current environment and the floor, sets the `ProxyTLSPolicyDowngradeBlocked` status condition, and emits a Warning Event with that reason.
- When a weaker spec is applied with `allowDowngrade` set, the operator updates the environment, the annotation and the floor, then emits a Warning Event with reason `ProxyTLSDowngrade` after the update succeeds.
- Set `allowDowngrade` back to false right after the change, so the next downgrade needs a deliberate step again.
- Apply the updated CRD before you set these fields. Helm does not upgrade schemas from `crds/`. The operator also needs `create` on `events.k8s.io` events, which the chart's ClusterRole grants.

```bash
kubectl patch kafscalecluster CLUSTER --type merge -p '{"spec":{"proxy":{"tls":{"pq":{"profile":"hybrid-cnsa","allowDowngrade":true}}}}}'
kubectl patch kafscalecluster CLUSTER --type merge -p '{"spec":{"proxy":{"tls":{"pq":{"allowDowngrade":false}}}}}'
```

### Standalone Helm proxy

Set `proxy.tls.pq.requirePQ` and `proxy.tls.pq.profile`. They need `proxy.security.tlsSecretRef`.
This path covers the Kafka listener and the LFS HTTPS listener, the same as the operator-managed proxy.

- A policy requires Kubernetes 1.30 or later, because the chart installs ValidatingAdmissionPolicies. On a cluster that does not serve that API, `helm install` and `helm upgrade` fail when a pq policy is set. For `helm template`, pass a Kubernetes version of 1.30 or later, or `--api-versions admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy`.
- The chart ships a small CRD, `ClusterProxyTLSFloor` (`kafscale.io/v1`, in `crds/`), and one floor object named `<release>-proxy-tls-floor` in the release namespace (`helm.sh/resource-policy: keep`). The name depends only on the release, so `fullnameOverride` and `nameOverride` cannot move it. It holds the profile, `requirePQ`, the proxy image and the proxy ports (`spec.ports`). The Deployment policy takes that object as its parameter with `parameterNotFoundAction: Deny`, so the floor is looked up on every admission and a missing floor denies the request. A CRD parameter kind is not affected by [kubernetes/kubernetes#130887](https://github.com/kubernetes/kubernetes/issues/130887), which breaks built-in parameter kinds such as ConfigMap and is fixed by [kubernetes/kubernetes#141015](https://github.com/kubernetes/kubernetes/pull/141015) in Kubernetes 1.38.
- Helm does not upgrade CRDs from `crds/`. Apply `deploy/helm/kafscale/crds/clusterproxytlsfloors.yaml` before you upgrade an existing install (the CRD gained `spec.ports`), and before `helm template` or a GitOps render. `helm upgrade` with a policy fails with that instruction when the CRD is missing, and the floor lookup is skipped when the CRD is not served.
- The Deployment policy applies to the Deployment named by the chart, to any Deployment in the namespace that carries the release's `app.kubernetes.io/instance` and `app.kubernetes.io/component=proxy` labels, and to any Deployment whose pod template carries those two labels, which are the labels the proxy Service selects. A rename through `fullnameOverride` or `nameOverride`, a missing metadata label, or a different Deployment name therefore does not skip it. While the floor is active it rejects, on create and update: a proxy profile or `requirePQ` weaker than the floor or than the previous object, a profile or `requirePQ` variable defined twice, a proxy image that differs from `spec.image` of the floor, any `command` or `args` on the proxy container, any init container, any container other than `proxy`, and a volume mount on the proxy container outside the four paths the chart renders (`/etc/kafscale/security/acl`, `/etc/kafscale/security/tls`, `/etc/kafscale/security/identity` and `/tmp`). A shell wrapper in `command`, or an init container that copies another binary over `/usr/local/bin`, could clear the policy, so the chart renders neither.
- A weaker policy, or a command, args, init container, extra container or extra mount, needs both the annotation `kafscale.io/pq-allow-downgrade: "true"` on the Deployment and the same annotation on the `ClusterProxyTLSFloor`. A downgrade therefore takes two steps. First a floor writer annotates the floor: `kubectl -n NS annotate clusterproxytlsfloor RELEASE-proxy-tls-floor kafscale.io/pq-allow-downgrade=true`. Then run `helm upgrade` with `proxy.tls.pq.allowDowngrade=true`, which renders the annotation on both objects. Helm applies the Deployment before the floor, so the floor annotation has to exist first. Run a second `helm upgrade` without `allowDowngrade`, which removes the annotation from both objects through its three-way merge. If you skip that upgrade, remove the annotation with `kubectl annotate clusterproxytlsfloor RELEASE-proxy-tls-floor kafscale.io/pq-allow-downgrade-`. Namespace editors cannot write `ClusterProxyTLSFloor` objects unless you grant `kafscale.io` resources to them, and the `edit` and `admin` roles do not include them.
- Upgrading KafScale with a policy, which includes every chart version bump because the image tag defaults to the chart `appVersion`, does not need `allowDowngrade`. Helm applies the Deployment before the floor, so a floor writer first sets the new image on the floor: `kubectl -n NS patch clusterproxytlsfloor RELEASE-proxy-tls-floor --type merge -p '{"spec":{"image":"ghcr.io/kafscale/kafscale-proxy:NEW"}}'`. Then run a normal `helm upgrade` without `allowDowngrade`, which keeps every other check on, and renders the same image into the floor. Rolling back to an older image works the same way: patch the floor to the older image first. If you run `helm upgrade` before the patch, it fails early and prints the exact patch command, because the lookup guard compares the live floor image with the rendered one. Without a lookup, for example with `helm template` piped to `kubectl apply`, the API server denies the Deployment update with "the proxy image must equal the image in the ClusterProxyTLSFloor".
- A second policy guards the floor object: creating another floor for the same release, an UPDATE that lowers it, and any DELETE, are denied unless the object carries `kafscale.io/pq-allow-downgrade: "true"`. A DELETE is also admitted while its namespace is being deleted (`namespaceObject.metadata.deletionTimestamp` is set), so deleting a namespace that holds a floor completes. Only an administrator can delete a namespace, and the Deployment goes with it. A floor that is missing denies every Deployment write in the release namespace.
- This covers `kubectl edit`, `kubectl set env`, `kubectl set image`, a command or args override, delete plus recreate, a lower-values `helm upgrade`, a renamed release object, `helm rollback`, `helm template` piped to `kubectl apply`, and GitOps tools. `helm upgrade` also has a lookup guard that reads the live proxy Deployments of the release and the live floor, and fails earlier with a clear message, including when a floor of the release exists under another name.
- `helm rollback` to a revision that was rendered with `allowDowngrade=true` applies that annotation and that downgrade again. Rolling back is a deliberate Helm step, and it still needs the floor annotation from the first step.
- To turn the policy off, annotate the floor, then upgrade once with `proxy.tls.pq.allowDowngrade=true` and no profile. The floor becomes empty and the Deployment loses the pq environment. A normal `helm upgrade` after that works, and a later upgrade with a profile raises the floor again.
- Uninstall leaves the policies, their bindings and the floor in place, so a later install cannot silently lower the floor. A reinstall with the same release name adopts them, and a reinstall with a weaker profile fails.
- The floor and the policies are cluster state that outlives the release. If the floor is deleted, for example with the annotation, while the bindings stay, every Deployment write in the namespace is denied, and a later install fails before it changes anything with the message that the binding exists but the floor does not. To recover, a floor writer recreates the floor object `RELEASE-proxy-tls-floor` in that namespace with the profile, `requirePQ` and image the proxy is meant to run, which the floor policy admits on create, or restores it from a backup, and then runs `helm upgrade`.
- Set `allowDowngrade` back to false in your values after a downgrade.
- The same floor guards the other ways to run an unguarded proxy in the release namespace, all with `parameterNotFoundAction: Deny`:
  - A Pod policy applies to Pods with the release's `app.kubernetes.io/instance` and `app.kubernetes.io/component=proxy` labels on create and update. It applies the Deployment checks to the pod spec: only the `proxy` container, no init containers or sidecars, profile and `requirePQ` not weaker than the floor, the image equal to `spec.image`, no `command` or `args`, and only the chart's four mount paths plus the service account token mount. Bare Pods and sidecars are denied, and ReplicaSet pods of the Deployment pass. A weaker pod needs the annotation on the floor only. On update, a pod whose profile, `requirePQ` and image did not change keeps passing, so metadata updates still work.
  - An ephemeral container policy denies `kubectl debug` (`pods/ephemeralcontainers`) on those Pods unless the Pod and the floor both carry the annotation.
  - A Service policy guards the proxy Service. The selector must stay the proxy labels and every target port must be one of the proxy ports in `spec.ports` of the floor. Selector and port changes and deleting the Service are denied unless the Service and the floor both carry the annotation. Another Service that selects the proxy labels, or takes the proxy Service name, is denied on create. The Service delete is admitted while its namespace is being deleted.
  - `helm uninstall` therefore needs the same two-step allow before it can delete the proxy Service. The policies, bindings and floor stay, as before.
- `spec.image` of the floor is trusted. A floor writer can point it at an older proxy image, and any Deployment editor can then set that image, so a floor writer can allow any image. That is an administrator-level right, like the annotation.
- Admin-level limits remain. The policies do not stop a cluster administrator who deletes a policy or its binding, edits the `ValidatingAdmissionPolicy` objects, or runs an API server with the `ValidatingAdmissionPolicy` admission plugin disabled. `helm template` renders the policies only when the capability or Kubernetes 1.30 or later is passed, and the default capabilities of `helm template` do not include the API. Restrict who may change `admissionregistration.k8s.io` objects.
- The operator policies are installed by the chart when `operator.proxyTLSFloorGuard.enabled` is true, the default, and the cluster is 1.30 or later. With the guard disabled, or on an older cluster, nothing protects the operator floors and the chart does not fail.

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
- Expiry does not abort S3 uploads. Configure a bucket lifecycle rule for incomplete multipart uploads, as described in [operations](operations.md#lfs-proxy).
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
