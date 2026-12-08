---
layout: doc
title: "Upgrading from KafScale 2.1.0 to 2.2.0"
description: "Upgrade from v2.1.0 to v2.2.0, including the etcd snapshot location change."
permalink: /upgrade/v2.1.0-to-v2.2.0/
nav_title: "2.1 to 2.2"
nav_order: 614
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

# Upgrading from v2.1.0 to v2.2.0

This guide moves a v2.1.0 cluster to v2.2.0. Back to the [upgrade guide](/upgrade/). Release notes: [v2.2.0](/releases/v2.2.0/), which has more detail on every item below.

**S3 layout: one change, for etcd snapshots only.** Managed etcd snapshots move into the cluster bucket under `_kafscale/etcd-snapshots/<namespace>/<cluster>/`. Segment, index, LFS and schema keys do not change. See the [storage layout promise](/upgrade/storage-layout/).

## What changes

- **etcd snapshots:** new location, new prefix rules. The etcd pods restart.
- **S3 behavior:** missing buckets are no longer created on write, `protectBucket` versioning rules change, index objects are create-only.
- **SSE-KMS:** `spec.s3.kmsKeyArn` now applies to every write. Remove it first on providers without SSE-KMS, such as Cloudflare R2.
- **Wire:** Produce and Fetch responses carry new fields, and `IncrementalAlterConfigs` is supported.
- **Charts:** schema registry, console and Iceberg processor chart changes roll those pods once. SQL processor metrics, TLS and query behavior change.
- **CRDs:** no CRD change in this hop.

### Etcd snapshot location

- Managed etcd snapshots move to the cluster bucket (`spec.s3.bucket`) under
  `_kafscale/etcd-snapshots/<namespace>/<cluster>/`. Earlier releases used a
  separate `kafscale-etcd-<namespace>-<cluster>` bucket. The change restarts
  the etcd pods. Copy the old snapshots to the new prefix before upgrading,
  and take a manual snapshot right after. In v2.2.0 and v2.3.0, when
  `operator.etcdSnapshot.bucket` is not set, the etcd restore also falls back
  to the old default location when the new prefix has no snapshot, using only
  snapshots from the last 7 days. v2.4 removes this fallback, so copy the
  snapshots now. This matters for in-memory etcd. If you set
  the snapshot bucket before, copy the snapshots by hand. See
  [Upgrading from separate snapshot buckets](/operations/#upgrading-from-separate-snapshot-buckets).

### Snapshot prefix

- `KAFSCALE_OPERATOR_ETCD_SNAPSHOT_PREFIX` (`operator.etcdSnapshot.prefix`) is
  now a base prefix. The operator appends `<namespace>/<cluster>`.

### protectBucket and versioning

- `protectBucket` no longer turns on versioning when the snapshot bucket has
  the same name as `spec.s3.bucket`. It still applies the public access block. Versioning is
  enabled only for a separate snapshot bucket.

### Missing S3 buckets

- S3 segment and index writes and segment listings no longer create a missing
  bucket. They fail with `bucket <name> does not exist`. Broker startup still
  creates the bucket, and the operator creates the snapshot bucket only with
  `KAFSCALE_OPERATOR_ETCD_SNAPSHOT_CREATE_BUCKET=1`. `kafscale-cli` commands
  that list segments now fail on a missing bucket instead of reporting no
  segments.

### SSE-KMS (`spec.s3.kmsKeyArn`)

- `spec.s3.kmsKeyArn` now applies to every S3 write. Earlier releases ignored
  it for these writes.
  - Snapshots are uploaded with SSE-KMS using that key.
  - The operator passes it to the brokers as `KAFSCALE_S3_KMS_ARN`, so new
    segments and indexes are written with SSE-KMS using that key.
  - The operator passes it to the LFS proxy as
    `KAFSCALE_LFS_PROXY_S3_KMS_ARN`, so LFS uploads use the same key.
  - The upgrade restarts the brokers and LFS proxies of those clusters.
  - The credentials need `kms:GenerateDataKey` and `kms:Decrypt` on the key.
    Objects written before the upgrade keep their old encryption and stay
    readable.
  - The console LFS credentials (`KAFSCALE_CONSOLE_LFS_S3_ACCESS_KEY` and
    `KAFSCALE_CONSOLE_LFS_S3_SECRET_KEY`) sign presigned LFS download links.
    When `spec.s3.kmsKeyArn` is set, these credentials need `kms:Decrypt` on
    the key. The same applies to the credentials of consumers that read LFS
    objects from S3 with the Node, Python or Java SDK resolver.
  - Cloudflare R2 and other S3 providers without SSE-KMS reject these writes.
    If such a cluster has `spec.s3.kmsKeyArn` set, remove it before
    upgrading, or broker writes, LFS uploads and snapshots fail.

### Produce and Fetch responses

- Produce responses now return `LogAppendTime` `-1` and, from v5, the real log
  start offset of the partition. Fetch returns the same log start offset. See
  [Produce and Fetch responses](/protocol/#produce-and-fetch-responses).

### IncrementalAlterConfigs

- Brokers and proxies support `IncrementalAlterConfigs` for topic configs.
  Upgrade every broker before you run `kafka-configs.sh --alter` through a
  proxy, because the proxy advertises the API and an older broker does not
  support it. See [Changing topic configs](/protocol/#changing-topic-configs).

### Index objects

- Index objects are written with `If-None-Match: *`, like segments. A write
  that finds an index with other bytes fails and fences the partition log
  instead of overwriting it. A retry that finds the same bytes succeeds.
  Custom `storage.S3Client` implementations must make `UploadIndex` a create-only
  write: return `storage.ErrPreconditionFailed` when the key holds other bytes,
  and nil when it holds the same bytes.
  S3 errors with the code `ObjectLockedByBucketPolicy` are now reported as
  `object locked by bucket policy`.

### Object Lock and S3 probes

- Buckets with Object Lock or a policy that denies deletes can set
  `operator.s3Probe.skipDelete` (`KAFSCALE_S3_PROBE_SKIP_DELETE`) and
  `operator.s3Probe.prefix` (`KAFSCALE_S3_PROBE_PREFIX`). The operator snapshot
  access probe now writes a new `access-probe-<random>.txt` key on every check,
  without a write condition. With skipDelete or Object Lock the probe objects
  stay. Add a lifecycle rule that expires objects under
  `<operator.etcdSnapshot.prefix>/<namespace>/<cluster>/health/` in the snapshot
  bucket (default prefix `_kafscale/etcd-snapshots`) and under the broker probe
  prefix (default `__health/`) in the data bucket after one day.

### Schema registry credentials

- The schema registry chart now loads the whole
  `schemaRegistry.s3.credentialsSecret` with `envFrom`, mounts it, and reads
  rotated keys without a restart. Every key in that Secret becomes an env var
  of the registry, so keep only S3 credentials in it. `AWS_SESSION_TOKEN` now
  reaches the registry. The pod template gains a
  `kafscale.io/s3-credentials-checksum` annotation, so the upgrade rolls the
  registry once.

### Console LFS credentials

- `console.lfs.s3.accessKey` and `console.lfs.s3.secretKey` are deprecated.
  Use `console.lfs.s3.credentialsSecret`. The console chart loads the whole
  `console.lfs.s3.credentialsSecret` with `envFrom`, so keep only S3 credentials in
  it. The console pod template gains a `kafscale.io/s3-credentials-checksum`
  annotation, so the upgrade rolls the console once when the Secret is set.

### Iceberg processor

- The Iceberg processor chart default for `config.schema.registry.base_url` is
  now empty. Releases that relied on the example URL must set it. The pod
  template gains `checksum/config` and, with referenced Secrets,
  `checksum/secrets`, so the upgrade rolls the processor once.

### SQL processor TLS and authentication

- The SQL processor answers an `SSLRequest` with `N`, or upgrades to TLS when
  `server.tls` is set, and can require a password. With
  `KAFSQL_METADATA_DISCOVERY=s3` it no longer lists generation folders such as
  `orders@1` as topics. A rotated TLS Secret needs `kubectl rollout restart`.
  The proxy connects to the executor in plain text unless you set
  `proxy.upstreamTLS.enabled` (`KAFSQL_PROXY_UPSTREAM_TLS`) with
  `proxy.upstreamTLS.caSecret` (`KAFSQL_PROXY_UPSTREAM_CA_FILE`); with it the
  proxy checks the executor certificate and never falls back to plain text.
  Without it, an executor with both `tls.existingSecret` and a password refuses
  the proxy with `FATAL 28000`. The chart upstream address is
  `<fullname>-executor`, so the executor certificate needs a DNS SAN for that
  short Service name. The cluster FQDN alone is not enough. Also add
  `<fullname>-executor.<namespace>.svc.cluster.local` if clients use
  `sslmode=verify-full` with the FQDN, or if you override
  `KAFSQL_PROXY_UPSTREAMS` to that host; the proxy checks the host of the
  address it dials. See the SQL processor user guide.

### SQL processor metrics

- The SQL processor duration histograms now record seconds and end in
  `_seconds`: `kafsql_s3_request_duration_ms` is now
  `kafsql_s3_request_duration_seconds`, `kafsql_query_duration_ms` is now
  `kafsql_query_duration_seconds`, and `kafsql_query_queue_wait_ms` is now
  `kafsql_query_queue_wait_seconds`. The old histograms recorded milliseconds
  in buckets meant for seconds, so almost every value landed in `+Inf`. Update
  dashboards and alerts to the new names, and divide millisecond thresholds by
  1000. The query histogram has buckets up to 300 seconds.

### SQL processor segment reads

- The SQL processor reads up to `query.read_concurrency` segments of a query at
  a time (default 8, `KAFSQL_QUERY_READ_CONCURRENCY`), starting with one and
  doubling. All queries share a read-ahead limit, `query.max_parallel_reads`
  (default 32, `KAFSQL_QUERY_MAX_PARALLEL_READS`). It also keeps downloaded
  segments in a cache of `segment_cache.max_bytes` (default 256 MiB,
  `KAFSQL_SEGMENT_CACHE_MAX_BYTES`). Memory for decoded segments is at most
  `(query.max_concurrent + query.max_parallel_reads) x decoded segment size`,
  plus the cache. Set a pod memory limit that covers this, or set
  `segment_cache.max_bytes` to a negative value to turn the cache off. A cold
  scan of very many segments is faster with a higher `read_concurrency`. A query
  checks the footer of each new segment in the bytes it downloads anyway, so a
  cold scan makes one object GET per segment instead of two. A segment without a
  footer is skipped as before, but a query now downloads it in full once before
  skipping it, and on every query when the listing is not cached (TTL 0, or the
  topic is larger than `discovery_cache.max_entries`). Errors while downloading
  a new segment, such as 403, 503 or a Glacier restore, now fail the query.
  Before, the 4 byte footer read treated those errors like a missing footer and
  left the segment out with no error. Without etcd, a footer read error while
  choosing the current generation also fails the query, instead of falling back
  to an older generation, if no complete segment was found in the newer one.
  See Segment Reads in the SQL processor user guide.

## Before you start

- Be on v2.1.0.
- Install Helm 3.14 or later.
- Run the upgrade from a checkout of the release: `git clone https://github.com/KafScale/platform.git`, then `git checkout v2.2.0`.
- If you set image tags yourself, for example `operator.image.tag` or `console.image.tag`, change them to `v2.2.0`. Otherwise the tags follow the chart.
- **Copy the etcd snapshots first.** Take a snapshot on v2.1.0 and copy it to the new location. Load your S3 keys from a file only you can read. Do not put them on the command line. Add `--endpoint-url` for R2 or another non-AWS endpoint, and add `--sse aws:kms --sse-kms-key-id <key>` when `spec.s3.kmsKeyArn` is set.

```sh
namespace='<namespace>'
cluster='<cluster>'
data_bucket='<spec.s3.bucket>'
kubectl -n "$namespace" create job --from=cronjob/"$cluster"-etcd-snapshot snapshot-before-220
kubectl -n "$namespace" wait --for=condition=complete --timeout=5m job/snapshot-before-220
aws s3 cp --recursive \
  --exclude '*' --include '*.db' --include '*.db.sha256' --exclude '*/*' \
  "s3://kafscale-etcd-$namespace-$cluster/etcd-snapshots/" \
  "s3://$data_bucket/_kafscale/etcd-snapshots/$namespace/$cluster/"
```

  If you set a custom snapshot bucket or prefix before, use `s3://<old bucket>/<old prefix>/` as the source. If you set `operator.etcdSnapshot.bucket` or `operator.etcdSnapshot.prefix` now, change the destination to `s3://<bucket>/<prefix>/<namespace>/<cluster>/`. There is no restore fallback when `operator.etcdSnapshot.bucket` is set. See [Upgrading from separate snapshot buckets](/operations/#upgrading-from-separate-snapshot-buckets).

- **KMS on R2 or another provider without SSE-KMS:** remove `spec.s3.kmsKeyArn` before the upgrade, or broker writes, LFS uploads and snapshots fail.
- **Object Lock or a policy that denies deletes:** set `operator.s3Probe.skipDelete: true` before the brokers start on v2.2.0, and add the lifecycle rule described under [Object Lock and S3 probes](#object-lock-and-s3-probes).
- **Iceberg processor:** set `config.schema.registry.base_url` if you relied on the old example URL.
- **Console LFS credentials:** move them to `console.lfs.s3.credentialsSecret`.
- Read the remaining items in the [v2.2.0 upgrade notes](/releases/v2.2.0/#upgrading-from-v210-to-v220), for example custom `S3Client` implementations and SQL processor TLS and metrics.

## Steps

The CRDs do not change in this hop, so there is no CRD step.

1. Upgrade the chart.

```sh
helm upgrade --install kafscale deploy/helm/kafscale --namespace kafscale --reset-then-reuse-values
```

2. Wait for the etcd pods, brokers and LFS proxies to roll.

```sh
kubectl -n kafscale get pods --watch
```

3. Take a snapshot on v2.2.0 and check that the new prefix holds a `.db` and a `.sha256` object.

```sh
namespace='<namespace>'
cluster='<cluster>'
data_bucket='<spec.s3.bucket>'
kubectl -n "$namespace" create job --from=cronjob/"$cluster"-etcd-snapshot snapshot-after-220
kubectl -n "$namespace" wait --for=condition=complete --timeout=5m job/snapshot-after-220
aws s3 ls "s3://$data_bucket/_kafscale/etcd-snapshots/$namespace/$cluster/"
```

## Verify

```sh
kubectl -n kafscale get pods
kubectl get kafscaleclusters.v1.kafscale.io --all-namespaces
```

- Every pod is Ready.
- The listing in step 3 shows a `.db` and a `.sha256` object under `_kafscale/etcd-snapshots/<namespace>/<cluster>/`.
- The `EtcdSnapshotAccess` condition on the cluster is `True`: `kubectl -n NAMESPACE get kafscalecluster CLUSTER -o jsonpath='{.status.conditions[?(@.type=="EtcdSnapshotAccess")].status}'`.
- Produce and fetch work through your usual client.
- Dashboards and alerts on the renamed SQL processor metrics are updated, if you run the SQL processor.

## Can you go back?

**KafScale does not offer a supported rollback to v2.1.0.** A v2.1.0 operator writes and restores snapshots at the old location, so it does not use the snapshots taken after this upgrade. Copy the snapshots first, then plan to stay on v2.2.0 or move on to [v2.3.0](/upgrade/v2.2.0-to-v2.3.0/).
