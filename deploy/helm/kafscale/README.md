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

# KafScale Helm Chart

Helm chart for deploying KafScale components including the operator, console,
Kafka proxy, and MCP server. LFS is configured on the `KafscaleCluster` CRD
(`spec.lfsProxy`) and deployed by the operator.

## Prerequisites

- Kubernetes 1.26+
- Helm 3.14+
- (Optional) Prometheus Operator for ServiceMonitor resources

## Installation

For a first install, follow the [Quickstart](../../../docs/quickstart.md). Production values, image tags, and `useLatest` are in [Installing with Helm](../../../docs/operations.md#installing-with-helm). Both use namespace `kafscale`.

### Install from local chart

```bash
helm upgrade --install kafscale ./deploy/helm/kafscale \
  --namespace kafscale --create-namespace
```

## Components

| Component | Description | Default |
|-----------|-------------|---------|
| **Operator** | KafScale cluster operator | Enabled |
| **Console** | Web-based management UI | Enabled |
| **Proxy** | Kafka protocol proxy (recommended external entrypoint) | Disabled |
| **MCP** | Model Context Protocol server | Disabled |
| **Schema Registry** | Confluent compatible schema registry backed by etcd ([docs](../../../docs/schema-registry.md)) | Disabled |

## Quick Start Examples

### Minimal Installation

Use the local-chart command above, or the [Quickstart](../../../docs/quickstart.md) for the full first-install path, including the S3 secret and `KafscaleCluster`.

### With Kafka Proxy (external access)

Operator-managed etcd and broker Services are named from the
`KafscaleCluster`: `<cluster>-etcd-client.<namespace>.svc.cluster.local:2379`
and `<cluster>-broker.<namespace>.svc.cluster.local:9092` (metrics on port
9093). The quickstart cluster `demo` in namespace `kafscale` uses
`demo-etcd-client` and `demo-broker`. See
[Service names](../../../docs/operations.md#service-names).

```bash
helm upgrade --install kafscale ./deploy/helm/kafscale \
  --set proxy.enabled=true \
  --set proxy.replicaCount=2 \
  --set proxy.service.type=LoadBalancer \
  --set proxy.advertisedHost=kafka.example.com \
  --set 'proxy.etcdEndpoints[0]=http://demo-etcd-client.kafscale.svc.cluster.local:2379'
```

### LFS

Enable LFS with `spec.lfsProxy` on the `KafscaleCluster`. See
[LFS on KafscaleCluster](#lfs-on-kafscalecluster).

## Values Files

| File | Description |
|------|-------------|
| `values.yaml` | Default values (production-ready defaults) |

## Configuration

See [values.yaml](values.yaml) for the full list of configurable parameters.

### Key Sections

| Section | Description |
|---------|-------------|
| `operator.*` | KafScale operator settings |
| `operator.etcdSnapshot.*` | Managed etcd snapshot target. Empty `bucket`, `prefix` and `endpoint` use each cluster's `spec.s3.bucket`, `_kafscale/etcd-snapshots` and `spec.s3.endpoint`; the operator appends `<namespace>/<cluster>` to the prefix. `createBucket` creates a missing snapshot bucket. `protectBucket` applies the public access block and, for a separate snapshot bucket only, enables bucket versioning. It continues when the provider answers `NotImplemented` (Cloudflare R2). `schedule` sets the CronJob schedule, `0 * * * *` when empty. Credentials always come from `spec.s3.credentialsSecretRef`. See [Snapshot storage](../../../docs/operations.md#snapshot-storage) |
| `operator.s3Health.windowSeconds` | Broker S3 health sampling window in seconds, default `60`. Sets `KAFSCALE_S3_HEALTH_WINDOW_SEC` on the operator and its broker pods. |
| `operator.s3Health.latencyWarnMs` | Degraded request latency threshold in milliseconds, default `500`. Sets `KAFSCALE_S3_LATENCY_WARN_MS`; degraded health allows requests. |
| `operator.s3Health.latencyCritMs` | Unavailable request latency threshold in milliseconds, default `3000`. Sets `KAFSCALE_S3_LATENCY_CRIT_MS`; unavailable health blocks Produce and Fetch. |
| `operator.s3Health.errorRateWarn` | Degraded error fraction, default `0.2`. Sets `KAFSCALE_S3_ERROR_RATE_WARN`. |
| `operator.s3Health.errorRateCrit` | Unavailable error fraction, default `0.6`. Sets `KAFSCALE_S3_ERROR_RATE_CRIT`. Durations must be positive, rates finite and in `(0, 1]`, and warn below critical. Invalid settings warn at broker startup and fall back to defaults. See [S3 health and backpressure](../../../docs/operations.md#s3-health-and-backpressure). |
| `operator.s3Probe.prefix` | Prefix for the broker startup S3 probe, `__health/` when empty. Sets `KAFSCALE_S3_PROBE_PREFIX` on the operator, which passes it to brokers. |
| `operator.s3Probe.skipDelete` | Keeps broker startup probes and operator snapshot access probes instead of deleting them, for buckets with Object Lock or a policy that denies deletes. Sets `KAFSCALE_S3_PROBE_SKIP_DELETE`. |
| `operator.brokerTerminationGracePeriodSeconds` | Grace period the operator sets on the broker StatefulSet, 60 by default. Values of 30 or less use the default. Brokers get the grace period minus 30 seconds as the budget for flushing buffered records on shutdown. Sets `KAFSCALE_OPERATOR_BROKER_TERMINATION_GRACE_SECONDS`. |
| `console.*` | Console UI settings. `console.auth.existingSecret` names a Secret with `username` and `password` keys for `KAFSCALE_UI_USERNAME` and `KAFSCALE_UI_PASSWORD`. Inline `console.auth.username` and `console.auth.password` are the fallback when `existingSecret` is empty. `console.etcd.existingSecret` names a Secret with `ETCD_USERNAME` and `ETCD_PASSWORD` keys |
| `console.lfs.s3.credentialsSecret` | Secret with `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and optional `AWS_SESSION_TOKEN` (or the `KAFSCALE_S3_*` names) for the console LFS reader. Loaded with `envFrom`, mounted at `/etc/kafscale/lfs-s3-credentials` and read again every minute through `KAFSCALE_CONSOLE_LFS_S3_CREDENTIALS_DIR`, so rotated keys are used without a restart. The pod carries a `kafscale.io/s3-credentials-checksum` annotation, so `helm upgrade` after a Secret change rolls it. |
| `console.lfs.s3.accessKey`, `console.lfs.s3.secretKey` | Deprecated. Plain-text keys in values. Use `console.lfs.s3.credentialsSecret`. Ignored when it is set; the install notes print a warning while they are used. |
| `proxy.*` | Kafka proxy settings (external entrypoint) |
| `mcp.*` | MCP server settings |
| `schemaRegistry.*` | Schema registry settings. Needs `schemaRegistry.etcdEndpoints`. No authentication, ClusterIP Service only. A PodDisruptionBudget with `maxUnavailable: 1` is created when `replicas` is above 1 and `podDisruptionBudget.enabled` is true. `s3.pathStyle` takes `true` or `false`, as a boolean or a string, and empty uses path style addressing when `s3.endpoint` is set. Any other value fails the render |
| `schemaRegistry.s3.credentialsSecret` | Secret with `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and optional `AWS_SESSION_TOKEN` (or the `KAFSCALE_S3_*` names). Loaded with `envFrom`, mounted at `/etc/kafscale/s3-credentials` and read again every minute through `KAFSCALE_S3_CREDENTIALS_DIR`, so rotated keys are used without a restart. The pod carries a `kafscale.io/s3-credentials-checksum` annotation, so `helm upgrade` after a Secret change rolls it. See [S3 credentials secret](../../../docs/operations.md#s3-credentials-secret). |
| `<component>.podSecurityContext` | Pod-level PSA `restricted` defaults (UID/GID `10001`, `runAsNonRoot`, `seccompProfile`) |
| `<component>.containerSecurityContext` | Container hardening (`readOnlyRootFilesystem`, dropped capabilities) |
| `proxy.affinity` | Pod affinity override; when empty the chart applies soft hostname anti-affinity |

### Console auth

Set `console.auth.existingSecret` to a Secret that has `username` and
`password` keys. The chart maps those to `KAFSCALE_UI_USERNAME` and
`KAFSCALE_UI_PASSWORD`. When `existingSecret` is empty, set
`console.auth.username` and `console.auth.password` instead.

```bash
printf 'Console password: '
read -rs CONSOLE_PASSWORD
echo
printf '%s' "$CONSOLE_PASSWORD" | kubectl create secret generic kafscale-console-auth \
  --from-literal=username=kafscaleadmin --from-file=password=/dev/stdin
unset CONSOLE_PASSWORD

helm upgrade --install kafscale ./deploy/helm/kafscale \
  --set console.auth.existingSecret=kafscale-console-auth
```

Keep the other `--set` flags your install already uses, because an upgrade with only this flag resets them.

### Proxy Service

The proxy is the single Kafka entrypoint, so its Service is the one clients connect to.

| Key | Description | Default |
|-----|-------------|---------|
| `proxy.service.type` | Service type (`ClusterIP`, `NodePort`, `LoadBalancer`) | `LoadBalancer` |
| `proxy.service.port` | Service port for the Kafka listener | `9092` |
| `proxy.service.nodePort` | Pin the node port for the Kafka listener. Only rendered when `type == NodePort`; leave empty to let Kubernetes auto-assign | `""` |

When `type` is `NodePort` and `nodePort` is empty, Kubernetes assigns a random
node port, so a fixed host-to-node-port mapping (for example a kind
`hostPort: 9092 -> containerPort: 30092` mapping) never reaches the proxy. Set
`proxy.service.nodePort` to a value in the valid NodePort range `30000-32767`
to pin it. A value outside that range renders fine but is rejected by the API
server at apply time.

```yaml
proxy:
  enabled: true
  service:
    type: NodePort
    nodePort: 30092
```

## LFS on KafscaleCluster

Large File Support (LFS) uses the claim-check pattern: blobs land in S3 and Kafka
carries a pointer. The operator deploys an LFS proxy Deployment when you enable
`spec.lfsProxy` on your `KafscaleCluster` (not through Helm `lfsProxy.*` values;
that chart surface was removed in v1.6).

```
┌─────────┐     ┌───────────┐     ┌─────────┐
│ Client  │────▶│ LFS Proxy │────▶│   S3    │
│ (SDK)   │     │           │     │ (blob)  │
└─────────┘     └─────┬─────┘     └─────────┘
                      │
                      ▼
                ┌───────────┐
                │   Kafka   │
                │ (pointer) │
                └───────────┘
```

Example (`KafscaleCluster` fragment):

```yaml
spec:
  lfsProxy:
    enabled: true
    http:
      enabled: true
      port: 8080
    s3:
      bucket: my-lfs-bucket
      region: us-east-1
      credentialsSecretRef: s3-credentials
```

`bucket` and `region` are required. Do not use the blocklisted default bucket
name `kafscale-lfs`.

### HTTP API Specification (OpenAPI/Swagger)

| Resource | Location |
|----------|----------|
| **OpenAPI Spec** | [`api/lfs-proxy/openapi.yaml`](../../../api/lfs-proxy/openapi.yaml) |
| **Proxy spec (embedded)** | [`cmd/proxy/openapi.yaml`](../../../cmd/proxy/openapi.yaml) |

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/lfs/produce` | POST | Upload blob to S3, produce pointer to Kafka |
| `/lfs/download` | POST | Get presigned URL or stream blob from S3 |
| `/readyz` | GET | Readiness probe |
| `/livez` | GET | Liveness probe |

For local development without Kubernetes, see
[`deploy/docker-compose/README.md`](../../docker-compose/README.md).

## Security

### Credentials Best Practices

1. **Use Kubernetes secrets** for S3 credentials on the `KafscaleCluster`.

```bash
umask 077
cat > s3.env <<'EOF'
AWS_ACCESS_KEY_ID=YOUR_ACCESS_KEY_ID
AWS_SECRET_ACCESS_KEY=YOUR_SECRET_ACCESS_KEY
AWS_SESSION_TOKEN=YOUR_SESSION_TOKEN
EOF
chmod 600 s3.env
```

Edit `s3.env` with your values. Remove the `AWS_SESSION_TOKEN` line if you do not use temporary credentials. Then:

```bash
kubectl create secret generic s3-creds --from-env-file=s3.env
rm -f s3.env
```

```yaml
spec:
  lfsProxy:
    s3:
      credentialsSecretRef: s3-creds
```

2. **Enable HTTP API key** via `spec.lfsProxy.http.apiKeySecretRef`.

3. **Restrict external Kafka access** with `proxy.service.loadBalancerSourceRanges`
   or cloud LB annotations.

## Uninstall

```bash
helm uninstall kafscale --namespace kafscale
```

## Documentation

- [Quickstart](../../../docs/quickstart.md): first install
- [Operations Guide](../../../docs/operations.md): external access, proxy, TLS
- [Docker Compose (local LFS)](../../docker-compose/README.md)
- [OpenAPI spec](../../../api/lfs-proxy/openapi.yaml)

## Kafka client authentication

The proxy supports optional TLS 1.3 and mTLS. Configure existing TLS and identity
Secrets through `proxy.security.tlsSecretRef` and `identitySecretRef`. An enabled
LFS module also needs `proxy.security.aclSecretRef`, matching the brokers' ACL
Secret. Admission defaults are 64 concurrent TLS handshakes, eight pending
connections per source IP, a 1,000 ms total deadline, and a 100 ms queue wait.
Override them with `proxy.security.maxHandshakes`, `maxHandshakesPerIP`,
`handshakeTimeoutMs`, and `handshakeQueueMs`. Set `handshakeTimeoutMs` to an integer
from 1 through 60000; 0, null or an empty value uses the 1000 ms default. Helm
rejects other values before deployment.

Post-quantum key exchange for the proxy Kafka listener and the LFS HTTPS
listener is set with `proxy.tls.pq.requirePQ`, `proxy.tls.pq.profile` and
`proxy.tls.pq.allowDowngrade`, which need `proxy.security.tlsSecretRef`. The
guard is opt in and off by default, so a plain upgrade of an existing install
with default values renders no policy, floor or hook Job and behaves as before.
A standalone Helm proxy policy needs Kubernetes 1.30 or later, because the
chart installs ValidatingAdmissionPolicies and a cluster scoped
`ClusterProxyTLSFloor` named `<proxy namespace>.<release>`. A hook Job that runs before and after
install and upgrade installs the CRD, writes the floor and records the Service addresses, so there is nothing
to apply by hand. A downgrade is one `helm upgrade` with
`proxy.tls.pq.allowDowngrade=true` followed by one without it. The chart
image, including a chart version bump, and `proxy.guard.allowedImages` are not a
downgrade. The hook Job also checks that the proxy namespace is isolated, and
`proxy.guard.trustedSubjects`, `proxy.guard.trustedControllers` and
`proxy.guard.allowSharedNamespace` tune that check. While a floor is active,
`spec.externalIPs` is denied on every Service unless an administrator labels the
Namespace `kafscale.io/allow-external-ips=true`, and the Job fails on Services
that already set it. The post-install and post-upgrade hook Job waits up to 2m (`--wait-addresses`) for the proxy Service addresses. A `LoadBalancer` Service on a cluster with no load balancer controller never gets one, so the Job waits the full 2m, logs a warning and succeeds. Set `helm --timeout` well above 2m (the Helm default is 5m) so a short timeout does not fail the release, or use a `ClusterIP` or `NodePort` Service. The chart guards
the operator proxy the same way with `operator.proxyTLSFloorGuard.enabled`, and
`proxy.namespace` or `spec.lfsProxy.namespace` moves the proxy into a dedicated
namespace that the administrator annotated with `kafscale.io/proxy-for`, which the guard requires unless `allowSharedNamespace` is set. See
[Post-quantum key exchange](../../../docs/kafka-authentication.md#post-quantum-key-exchange)
for the profiles, the limits, the exact `helm uninstall` and disable commands and
[Upgrading to 2.3.0](../../../docs/kafka-authentication.md#upgrading-to-230).

For existing installations, apply the CRDs explicitly before configuring
`spec.security`; Helm does not upgrade schemas from `crds/`. Operator-managed
workloads roll when the ACL Secret changes. For the standalone Helm proxy, run
`helm upgrade` after changing its external ACL Secret so the pod checksum updates.
See [Kafka proxy authentication](../../../docs/kafka-authentication.md) for the
upgrade commands, Secret keys, certificate mapping, and rotation behavior.
