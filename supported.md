---
layout: doc
title: "KafScale Supported Storage: S3-Compatible Backends"
description: Supported storage backends, Kubernetes versions, and requirements for KafScale.
permalink: /supported/
---

<!--
Copyright 2025-2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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

# Storage Backend Compatibility

KafScale uses S3-compatible object storage as its source of truth. While designed for AWS S3, it works with any storage backend that implements the S3 API.

The Kubernetes examples below use `apiVersion: kafscale.io/v1`. `kafscale.io/v1alpha1`
is still accepted but deprecated; see
[CRD API version v1](/upgrade-compatibility/#crd-api-version-v1).

## Compatibility Matrix

| Provider | Compatibility | Notes |
|----------|--------------|-------|
| AWS S3 | ✅ Native | Full support, including IRSA |
| DigitalOcean Spaces | ✅ Native | Drop-in replacement |
| Cloudflare R2 | ✅ Native | Zero egress fees. Tested with v2.2.0, see [How to run KafScale on Cloudflare R2](/howto/cloudflare-r2/) |
| Backblaze B2 | ❌ Not supported | No conditional writes (`If-None-Match: *`), see below |
| Wasabi | ✅ Native | Flat pricing model |
| Linode Object Storage | ✅ Native | S3-compatible |
| Vultr Object Storage | ✅ Native | S3-compatible |
| MinIO | ✅ Native | Self-hosted, any infrastructure |
| Google Cloud Storage | ❌ Not supported | XML API supports `If-None-Match` only on reads, see below |
| Oracle Cloud | ⚠️ Interop | S3 Compatibility API |
| IBM Cloud Object Storage | ⚠️ Interop | S3-compatible API |
| Azure Blob Storage | ❌ Not supported | Not S3-compatible; MinIO has no gateway mode |

**Legend:**
- ✅ Native: Standard S3 SDK works with endpoint change
- ⚠️ Interop: Works via compatibility layer, minor config differences
- ❌ Not supported: does not work with KafScale

## Conditional writes

Brokers upload every segment with `PutObject` and `If-None-Match: *`. This is
what stops a broker that lost its partition lease from overwriting segments that
the new owner already wrote. The schema registry uses the same condition for its
id records.

The backend must reject a create-only write to an existing key with `412
Precondition Failed`.

- AWS S3 and MinIO support it and are tested.
- Cloudflare R2 supports it and was tested with v2.2.0: the second create-only
  write gets `412 Precondition Failed`. Ceph RGW is reported to support it but
  was not tested here.
- Backblaze B2 does not support conditional writes. The Google Cloud Storage XML
  API supports `If-None-Match` only on reads.
- For other providers, check their documentation before upgrading. A backend
  that ignores the header turns off this protection without an error. A backend
  that rejects the header makes every produce fail.

The broker and schema registry check this at startup and refuse to start when
the condition is not honored. The broker writes the same unique probe key twice
and requires the second write to return `412 Precondition Failed`. Probe objects
use the `__health/` prefix and are deleted after each attempt; allow
`s3:DeleteObject` on this prefix to avoid leaving probe objects behind.
With Object Lock or a bucket policy that denies deletes, set
`operator.s3Probe.skipDelete` (`KAFSCALE_S3_PROBE_SKIP_DELETE=true`) to keep the
probes, or `operator.s3Probe.prefix` (`KAFSCALE_S3_PROBE_PREFIX`) to move them to
a prefix the policy allows. Errors caused by `ObjectLockedByBucketPolicy` are
reported as `object locked by bucket policy`. With skipDelete or Object Lock
the probe objects stay. Add a lifecycle rule that expires objects under
`<operator.etcdSnapshot.prefix>/<namespace>/<cluster>/health/` in the snapshot
bucket (default prefix `_kafscale/etcd-snapshots`) and under the broker probe
prefix (default `__health/`) in the data bucket after one day.

---

## AWS S3

Native support. No `endpoint` configuration needed.

### KafscaleCluster

```yaml
apiVersion: kafscale.io/v1
kind: KafscaleCluster
metadata:
  name: production
  namespace: kafscale
spec:
  brokers:
    replicas: 3
  s3:
    bucket: kafscale-production
    region: us-east-1
    credentialsSecretRef: kafscale-s3
  etcd:
    endpoints: []
```

### Credentials Secret

```bash
umask 077
cat > aws.env <<'EOF'
AWS_ACCESS_KEY_ID=YOUR_ACCESS_KEY_ID
AWS_SECRET_ACCESS_KEY=YOUR_SECRET_ACCESS_KEY
AWS_SESSION_TOKEN=YOUR_SESSION_TOKEN
EOF
chmod 600 aws.env
```

Edit `aws.env` with your values. Remove the `AWS_SESSION_TOKEN` line if you do not use temporary credentials. Then create the Secret and delete the file:

```bash
kubectl -n kafscale create secret generic kafscale-s3 --from-env-file=aws.env
rm -f aws.env
```

### IAM Role (EKS with IRSA)

For production on EKS, use IAM Roles for Service Accounts instead of static credentials:

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: kafscale-broker
  namespace: kafscale
  annotations:
    eks.amazonaws.com/role-arn: arn:aws:iam::123456789012:role/kafscale-s3-role
```

Required IAM permissions:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:ListBucket"
      ],
      "Resource": [
        "arn:aws:s3:::kafscale-production",
        "arn:aws:s3:::kafscale-production/*"
      ]
    }
  ]
}
```

---

## DigitalOcean Spaces

Drop-in S3 replacement. Change endpoint and region.

### KafscaleCluster

```yaml
apiVersion: kafscale.io/v1
kind: KafscaleCluster
metadata:
  name: production
  namespace: kafscale
spec:
  brokers:
    replicas: 3
  s3:
    bucket: kafscale-production
    region: nyc3
    endpoint: https://nyc3.digitaloceanspaces.com
    credentialsSecretRef: kafscale-s3
  etcd:
    endpoints: []
```

### Credentials Secret

Generate Spaces access keys in the DigitalOcean console under API → Spaces Keys.

```bash
umask 077
cat > spaces.env <<'EOF'
AWS_ACCESS_KEY_ID=YOUR_ACCESS_KEY_ID
AWS_SECRET_ACCESS_KEY=YOUR_SECRET_ACCESS_KEY
AWS_SESSION_TOKEN=YOUR_SESSION_TOKEN
EOF
chmod 600 spaces.env
```

Edit `spaces.env` with your values. Remove the `AWS_SESSION_TOKEN` line if you do not use temporary credentials. Then create the Secret and delete the file:

```bash
kubectl -n kafscale create secret generic kafscale-s3 --from-env-file=spaces.env
rm -f spaces.env
```

**Available regions:** `nyc3`, `sfo3`, `ams3`, `sgp1`, `fra1`

---

## Cloudflare R2

S3-compatible with zero egress fees. Ideal for high-read workloads. The step by
step guide, with etcd snapshots, free tier limits and test results, is
[How to run KafScale on Cloudflare R2](/howto/cloudflare-r2/).

### KafscaleCluster

```yaml
apiVersion: kafscale.io/v1
kind: KafscaleCluster
metadata:
  name: production
  namespace: kafscale
spec:
  brokers:
    replicas: 3
  s3:
    bucket: kafscale-production
    region: auto
    endpoint: https://<ACCOUNT_ID>.r2.cloudflarestorage.com
    credentialsSecretRef: kafscale-s3
  etcd:
    endpoints: []
```

### Credentials Secret

Generate R2 API tokens in Cloudflare dashboard under R2 → Manage R2 API Tokens.

```bash
umask 077
cat > r2.env <<'EOF'
AWS_ACCESS_KEY_ID=YOUR_ACCESS_KEY_ID
AWS_SECRET_ACCESS_KEY=YOUR_SECRET_ACCESS_KEY
AWS_SESSION_TOKEN=YOUR_SESSION_TOKEN
EOF
chmod 600 r2.env
```

Edit `r2.env` with your values. Remove the `AWS_SESSION_TOKEN` line if you do not use temporary credentials. Then create the Secret and delete the file:

```bash
kubectl -n kafscale create secret generic kafscale-s3 --from-env-file=r2.env
rm -f r2.env
```

**Note:** Replace `<ACCOUNT_ID>` with your Cloudflare account ID.

### Etcd snapshots on R2

Operator-managed etcd snapshots go to the same R2 bucket, endpoint and token
under `_kafscale/etcd-snapshots/<namespace>/<cluster>/`, so R2 needs no extra
operator settings. R2 answers `NotImplemented` to bucket versioning and to the
public access block, so `operator.etcdSnapshot.protectBucket` has no effect on
R2. The snapshot Job logs that and still uploads. R2 does not support SSE-KMS,
so leave `spec.s3.kmsKeyArn` empty. The brokers, the LFS proxy and the snapshot Job all use it. See
[Etcd snapshot bucket protection](#etcd-snapshot-bucket-protection).

---

## Backblaze B2

> **Not supported in this release.** It does not honor `If-None-Match: *` on `PutObject`, which brokers need for segment uploads. See [Conditional writes](#conditional-writes). The configuration below is kept for reference.

Cost-effective S3-compatible storage.

### KafscaleCluster

```yaml
apiVersion: kafscale.io/v1
kind: KafscaleCluster
metadata:
  name: production
  namespace: kafscale
spec:
  brokers:
    replicas: 3
  s3:
    bucket: kafscale-production
    region: us-west-004
    endpoint: https://s3.us-west-004.backblazeb2.com
    credentialsSecretRef: kafscale-s3
  etcd:
    endpoints: []
```

### Credentials Secret

Create application keys in B2 console with read/write access to your bucket.

```bash
umask 077
cat > b2.env <<'EOF'
AWS_ACCESS_KEY_ID=YOUR_ACCESS_KEY_ID
AWS_SECRET_ACCESS_KEY=YOUR_SECRET_ACCESS_KEY
AWS_SESSION_TOKEN=YOUR_SESSION_TOKEN
EOF
chmod 600 b2.env
```

Edit `b2.env` with your values. Remove the `AWS_SESSION_TOKEN` line if you do not use temporary credentials. Then create the Secret and delete the file:

```bash
kubectl -n kafscale create secret generic kafscale-s3 --from-env-file=b2.env
rm -f b2.env
```

**Endpoint format:** `https://s3.<region>.backblazeb2.com`

---

## Wasabi

Hot cloud storage with flat pricing and no egress fees.

### KafscaleCluster

```yaml
apiVersion: kafscale.io/v1
kind: KafscaleCluster
metadata:
  name: production
  namespace: kafscale
spec:
  brokers:
    replicas: 3
  s3:
    bucket: kafscale-production
    region: us-east-1
    endpoint: https://s3.us-east-1.wasabisys.com
    credentialsSecretRef: kafscale-s3
  etcd:
    endpoints: []
```

### Credentials Secret

```bash
umask 077
cat > wasabi.env <<'EOF'
AWS_ACCESS_KEY_ID=YOUR_ACCESS_KEY_ID
AWS_SECRET_ACCESS_KEY=YOUR_SECRET_ACCESS_KEY
AWS_SESSION_TOKEN=YOUR_SESSION_TOKEN
EOF
chmod 600 wasabi.env
```

Edit `wasabi.env` with your values. Remove the `AWS_SESSION_TOKEN` line if you do not use temporary credentials. Then create the Secret and delete the file:

```bash
kubectl -n kafscale create secret generic kafscale-s3 --from-env-file=wasabi.env
rm -f wasabi.env
```

**Available regions:** `us-east-1`, `us-east-2`, `us-west-1`, `eu-central-1`, `eu-west-1`, `ap-northeast-1`, `ap-northeast-2`

---

## Google Cloud Storage

> **Not supported in this release.** It does not honor `If-None-Match: *` on `PutObject`, which brokers need for segment uploads. See [Conditional writes](#conditional-writes). The configuration below is kept for reference.

GCS provides S3 interoperability via its XML API. Requires HMAC keys.

### Setup

1. Enable interoperability in GCS console: Storage → Settings → Interoperability
2. Create HMAC keys for a service account

### KafscaleCluster

```yaml
apiVersion: kafscale.io/v1
kind: KafscaleCluster
metadata:
  name: production
  namespace: kafscale
spec:
  brokers:
    replicas: 3
  s3:
    bucket: kafscale-production
    region: auto
    endpoint: https://storage.googleapis.com
    credentialsSecretRef: kafscale-s3
  etcd:
    endpoints: []
```

### Credentials Secret

Use HMAC keys (not JSON service account keys):

```bash
umask 077
cat > gcs.env <<'EOF'
AWS_ACCESS_KEY_ID=YOUR_ACCESS_KEY_ID
AWS_SECRET_ACCESS_KEY=YOUR_SECRET_ACCESS_KEY
AWS_SESSION_TOKEN=YOUR_SESSION_TOKEN
EOF
chmod 600 gcs.env
```

Edit `gcs.env` with your values. Remove the `AWS_SESSION_TOKEN` line if you do not use temporary credentials. Then create the Secret and delete the file:

```bash
kubectl -n kafscale create secret generic kafscale-s3 --from-env-file=gcs.env
rm -f gcs.env
```

### Limitations

- Some S3 features may behave differently (e.g., versioning, lifecycle policies)
- Path-style URLs required (GCS doesn't support virtual-hosted style for interop)
- Multipart upload semantics may vary slightly

---

## Azure Blob Storage

Azure Blob Storage is **not** S3-compatible, and KafScale has no supported Azure path.

MinIO no longer has a gateway mode: `minio gateway` is not a subcommand in the MinIO build from `test/e2e/minio.Dockerfile`. Use one of the S3-compatible providers above.

---

## MinIO (Self-Hosted)

Run your own S3-compatible storage on any infrastructure: on-prem, edge, or any cloud.

### Docker Compose (Development)

`deploy/docker-compose/docker-compose.yaml` builds MinIO from `test/e2e/minio.Dockerfile` as `kafscale-minio:local`:

```bash
cd deploy/docker-compose
docker compose up -d --build
```

MinIO runs on port 9000 with default credentials `minioadmin:minioadmin`.

### KafscaleCluster (Kubernetes)

```yaml
apiVersion: kafscale.io/v1
kind: KafscaleCluster
metadata:
  name: demo
  namespace: kafscale
spec:
  brokers:
    replicas: 3
  s3:
    bucket: kafscale-data
    endpoint: http://minio.minio-system.svc:9000
    credentialsSecretRef: kafscale-s3
  etcd:
    endpoints: []
```

### Production MinIO

For production, deploy MinIO in distributed mode with erasure coding. The chart at `https://charts.min.io/` (latest version 5.4.0) still installs, but its default MinIO and `mc` images on quay.io are no longer publicly pullable. Push MinIO and `mc` images to a registry you control and point the chart at them:

```bash
helm repo add minio https://charts.min.io/
helm install minio minio/minio \
  --namespace minio-system --create-namespace \
  --set image.repository=<registry>/minio \
  --set image.tag=<minio-tag> \
  --set mcImage.repository=<registry>/mc \
  --set mcImage.tag=<mc-tag> \
  --set mode=distributed \
  --set replicas=4 \
  --set persistence.size=100Gi
```

---

## Common Considerations

### Path Style vs Virtual Hosted Style

Some S3-compatible backends only support path-style URLs. If you encounter bucket resolution issues, ensure your SDK is configured for path-style access.

### TLS/SSL

For production, always use HTTPS endpoints. Self-signed certificates may require additional CA configuration in the broker pods.

### Regional Latency

Place your storage in the same region as your Kubernetes cluster. KafScale's ~500ms latency target assumes low-latency storage access.

### Bucket Lifecycle

KafScale manages segment files in `.kfs` format. Configure bucket lifecycle policies carefully. Avoid auto-deletion rules that could remove active segments.

### Etcd Snapshots

The operator stores managed etcd snapshots in the cluster bucket under
`_kafscale/etcd-snapshots/<namespace>/<cluster>/` with the cluster endpoint and
credentials. A separate bucket is optional. Lifecycle rules that cover the
whole bucket also apply to snapshots. See
[Snapshot storage](/operations/#snapshot-storage).

### Etcd Snapshot Bucket Protection

`operator.etcdSnapshot.protectBucket` (`KAFSCALE_OPERATOR_ETCD_SNAPSHOT_PROTECT_BUCKET=1`)
asks the provider to apply the public access block before each snapshot
upload. It also enables bucket versioning, but only for a separate snapshot
bucket. With the default shared bucket, versioning stays off so deleted
segments do not pile up as billed noncurrent versions.

| Provider | Bucket versioning | Public access block |
|----------|-------------------|---------------------|
| AWS S3 | Supported | Supported |
| MinIO | Supported | Not checked |
| Cloudflare R2 | `NotImplemented` | `NotImplemented` |
| Other providers | Not checked | Not checked |

A `NotImplemented` answer to bucket versioning is logged and the snapshot is
still uploaded. Any other versioning error fails the snapshot Job. Errors from
the public access block are always logged and skipped.

### Testing Your Backend

Before deploying KafScale, verify S3 compatibility:

```bash
# Using AWS CLI with custom endpoint
aws s3 ls --endpoint-url https://your-endpoint.com

# Create test bucket
aws s3 mb s3://kafscale-test --endpoint-url https://your-endpoint.com

# Upload test object
echo "test" | aws s3 cp - s3://kafscale-test/test.txt --endpoint-url https://your-endpoint.com

# Verify
aws s3 ls s3://kafscale-test/ --endpoint-url https://your-endpoint.com
```

---

## Tested Configurations

| Backend | Version Tested | Status |
|---------|---------------|--------|
| AWS S3 | - | ✅ Production |
| MinIO | 2024-01-xx | ✅ Production |
| DigitalOcean Spaces | - | ✅ Tested |
| Cloudflare R2 | - | ✅ Tested |

*Other backends listed should work but may not be continuously tested. Community reports welcome.*
