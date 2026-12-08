---
layout: doc
title: "Upgrading from KafScale 1.x to 2.0.1"
description: "Upgrade from v1.6.3 to v2.0.1: CRDs, Helm values, Go module path and LFS dual-read."
permalink: /upgrade/v1-to-v2.0.1/
nav_title: "1.x to 2.0.1"
nav_order: 612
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

# Upgrading from v1.6.3 to v2.0.1

This guide moves a v1.6.3 cluster to v2.0.1.[^v200]

It covers a v1.6.3 cluster, the last 1.x release. Back to the [upgrade guide](/upgrade/). Release notes: [v2.0.1](/releases/v2.0.1/). The 2.0 changes are listed in the [v2.0 release notes](/releases/v2.0.0/).

**S3 layout: segment and index keys do not change.** New LFS writes use a new prefix and recreated topics use a generation prefix. Existing objects stay where they are. See the [storage layout promise](/upgrade/storage-layout/).

## What changes

- **CRDs:** `KafscaleCluster` and `KafscaleTopic` move to `apiVersion: kafscale.io/v1`. `v1alpha1` is still served but deprecated.
- **Helm:** Helm does not upgrade the `crds/` directory, so you apply the CRDs yourself. `--reuse-values` fails from 1.x. Use `--reset-then-reuse-values` (Helm 3.14 or later) or a values file.
- **Go module:** the module path becomes `github.com/KafScale/platform/v2`. v2.0.1 is the first release you can fetch. See the [Go API and module notes](/upgrade/compatibility-reference/#go-types).
- **S3 layout:** new LFS objects are written under `<namespace>/@lfs/<topic>/`. The proxy still reads the old `<namespace>/<topic>/lfs/` prefix.
- **Runtime:** consumer group offset retention, proxy behavior while etcd is down, create-only segment writes and LFS produce routing change. Details follow.
- **Console metrics:** the chart adds a headless operator metrics Service. If you set `console.metrics.operatorMetricsURL`, see the [v2.0.0 release notes](/releases/v2.0.0/#behavior-changes).

### Consumer groups and offset retention

- Empty groups written by older brokers receive a full retention period from first discovery. Apply the updated KafscaleCluster CRD before setting `spec.config.offsetsRetentionMinutes`; omit it for the seven-day default or set it to `0` to disable automatic expiry.
- During a rolling upgrade, deleting a group through an older broker removes its metadata but leaves its offsets. Upgraded brokers discover those offsets and list the group again as `Empty`. After all brokers are upgraded, delete the inactive group again to remove its retained offsets.
- Members recorded by older brokers without heartbeat timestamps receive one local session timeout to reconnect after coordinator takeover. They are not expired immediately during a rolling upgrade.
- On coordinator takeover, recovered heartbeat times receive a five-second expiry margin for clock skew. Locally received heartbeats return to the configured session timeout.

### Topic names

- Topics that already exist with names outside the allowed characters, such as names with `@` or `/`, keep loading and accept Produce and Fetch as before. Only new creates are rejected. A topic named `<name>@<N>` shares an S3 prefix with generation N of `<name>`, so do not delete and re-create `<name>` while it exists. Move its data to a topic with a valid name and delete it first.

### Schema registry rollback

- Rolling back to a build from between #277 and #282 can register a new version and id for some Avro schemas, because those builds do not match the hashes that #282 stores. The schemas that differ are Avro schemas with the `5e-324` and `1e-323` double defaults, registered with and without `normalize=true`, and a schema with an empty nested namespace registered with `normalize=true`.

### Proxy behavior when etcd is down

- The proxy no longer keeps serving through an etcd outage without a time limit. Earlier builds kept using the last broker list with no limit.
  - Within `KAFSCALE_PROXY_BACKEND_CACHE_TTL_SEC` (default `60`) of the last successful etcd read, the Kafka listener keeps using its last metadata. Produces still wait, because brokers do not ack while etcd is down.
  - Past the TTL the proxy reports NotReady, answers Kafka requests with `REQUEST_TIMED_OUT` (Fetch partitions get `NOT_LEADER_OR_FOLLOWER`, because the Java consumer throws on 7 there; an all-topics Metadata request gets an empty reply), closes the client connection, and still answers ApiVersions.
  - The LFS HTTP API returns 503 `metadata_unavailable` as soon as etcd cannot be read, even within the TTL.
  - The proxy serves again within a few seconds after etcd answers. etcd clients use a one-second maximum gRPC reconnect backoff, and each connection attempt is given at least five seconds, so recovery is no longer delayed by the default two-minute backoff. The limit does not apply when `KAFSCALE_PROXY_BACKENDS` lists static brokers.
  - Full details: [Proxy behavior when etcd is down](/operations/#proxy-behavior-when-etcd-is-down).

### Conditional segment writes

- Brokers now upload segments with `PutObject` and `If-None-Match: *` (#324, #327).
  - A broker that lost its partition lease can no longer overwrite segments written by the new owner.
  - The S3 backend must honor the condition. AWS S3 and MinIO do. Backblaze B2 and the Google Cloud Storage XML API do not.
  - Brokers check this at startup and refuse to start if a second write to the same probe key does not return `412 Precondition Failed` (#336). A backend that rejects the first conditional write with `501` or the error code `NotImplemented` fails startup at once with `backend rejects If-None-Match: *`. A first write that fails with the error code `InvalidArgument` or `InvalidRequest` fails startup at once with `backend rejected the conditional PutObject (If-None-Match: *)`. Allow `s3:DeleteObject` on `__health/` for probe cleanup, or set `KAFSCALE_S3_PROBE_SKIP_DELETE=true` (Helm `operator.s3Probe.skipDelete`) to keep the probes. `KAFSCALE_S3_PROBE_PREFIX` (Helm `operator.s3Probe.prefix`) moves them. See [Conditional writes](/supported/#conditional-writes).
  - Code that implements `storage.S3Client` itself must make `UploadSegment` fail with `storage.ErrPreconditionFailed` when the key already exists.

### LFS produce routing

- With brokers found in etcd, the LFS HTTP API now sends `/lfs/produce` and multipart completion to the broker that owns the partition.
  - A broker that does not lead the partition used to make these requests fail with HTTP 502 and leave the uploaded object in S3 as an orphan.
  - The proxy now tries the current owner, and when no broker accepts the produce the request gets 503 `backend_unavailable` and the object is deleted.
  - This also applies to static backends (`spec.lfsProxy.backends`): the produce goes to the owner from the etcd routes when it is known, and the listed brokers are used when it is not known or cannot be dialed. A non-owner answer gives 503 with the object deleted instead of 502 with an orphan, after the owner or another listed broker was tried.
  - With only one address, for example a broker Service, and no reachable owner, there is no other broker to try.
  - Clients that treat 502 from these endpoints as final should also retry on 503 (#318).

### LFS proxy S3 credential keys

These changes landed in v2.0.x and still apply when you upgrade onto that line or later.

#### Accepted key pairs

Before this release, an operator managed LFS proxy (`spec.lfsProxy`) read only the `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` keys of the `spec.s3.credentialsSecretRef` secret.

- A secret with only the `KAFSCALE_S3_ACCESS_KEY` and `KAFSCALE_S3_SECRET_KEY` keys, the format the brokers and snapshot jobs use, kept the LFS proxy pods in `CreateContainerConfigError`. The proxy now accepts either pair.
- No migration is needed: secrets with the `AWS_` keys work as before and keep priority when both pairs are present.
- A secret that has neither pair, or does not exist, no longer blocks the pod; the proxy then uses the default AWS credential chain if one is available.
- The operator flags such a secret, and one it cannot read, with the `S3Credentials` condition set to `False` and a warning in its log.
- When the secret holds only part of a pair, the condition message names the keys found, because the etcd snapshot jobs can fail on such a secret instead of falling back.
- The proxy logs which credential source it uses at startup, so check both the condition and that log if LFS uploads fail with S3 access errors after the upgrade.

#### Session tokens

- The LFS proxy forwards `AWS_SESSION_TOKEN` alongside the AWS key pair.
- When both pairs are present, it uses the AWS pair and its token; the KafScale fallback retains its own token.
- A permanent AWS pair does not inherit a KafScale token.
- The startup credential log includes `session_token=true/false` for static keys, without exposing the token.
- The flag is omitted for default-chain credentials, which may resolve later through a provider.

#### Workload rollout and snapshot checks

When `spec.s3.credentialsSecretRef` is set, the broker and LFS proxy pods roll once after the upgrade, because their pod templates gain the `kafscale.io/s3-credentials-checksum` annotation, and roll again whenever a credential key in the secret changes.

- This also happens while the managed etcd snapshot check fails, for example with a 403 on the snapshot bucket: `Ready` then stays `False` with `SnapshotAccessFailed`, but the broker and LFS proxy workloads are still applied, with every spec change (for example image, replicas and resources), not only credential changes.
- The cluster metadata in etcd is still published to match, so a scale-down does not leave removed brokers as partition leaders.
- Earlier releases held back all broker and LFS proxy workload updates while the check failed.
- If you relied on a failed snapshot check to freeze broker updates, that no longer happens.
- Only a new cluster waits for that check before its brokers and LFS proxy are created.

#### Whitespace in secret values

S3 key values in the secret that are empty or only whitespace now count as unset everywhere, and other values are trimmed before use.

- Before, the operator condition, the operator snapshot check and the LFS proxy static keys trimmed them, but the brokers, the LFS proxy fallback keys and the AWS CLI in the etcd snapshot containers used the raw values, so a blank `KAFSCALE_S3_ACCESS_KEY` or `KAFSCALE_S3_SECRET_KEY` next to a valid `AWS_*` pair gave the snapshot containers an empty or blank key, and a padded value failed to sign.
- The snapshot containers now select the pair in their script instead of through `secretKeyRef` environment variables: the `KAFSCALE_S3_ACCESS_KEY` and `KAFSCALE_S3_SECRET_KEY` pair when both keys are set, otherwise the `AWS_*` pair with `AWS_SESSION_TOKEN`.
- Secrets with valid keys keep working with the same pair and token as before.
- A secret with the `AWS_*` pair and blank `KAFSCALE_S3_ACCESS_KEY` and `KAFSCALE_S3_SECRET_KEY` keys now reports `S3Credentials` as `True` with `SecretKeysFound`.
- This changes the managed etcd pod template, which the earlier change in this release already does, so an upgrade from the last release still restarts the managed etcd pods once.

Whitespace here means space, tab, newline, carriage return, vertical tab and
form feed, in the Go code and in the snapshot container scripts alike. Unicode
spaces such as U+00A0 are kept as part of the value. In the last release the
operator snapshot check, the operator checks of the `spec.s3` endpoint fields
and `spec.s3.credentialsSecretRef`, and the LFS proxy S3 key, region and
endpoint settings also trimmed Unicode spaces. They now keep them, so a value
padded with U+00A0 is used as written, as the etcd snapshot containers already
did. Remove such characters from the secret or the settings before upgrading.

### CRD API version v1

`KafscaleCluster` and `KafscaleTopic` now use `apiVersion: kafscale.io/v1`.
The v1 schema is identical to v1alpha1, so no conversion webhook is needed
(conversion strategy `None`).

- Both versions are served. v1 is the storage version.
- v1alpha1 is deprecated. Requests that use it still work, and the API server
  returns a warning such as `Warning: kafscale.io/v1alpha1 KafscaleCluster is deprecated; use kafscale.io/v1 KafscaleCluster. v1alpha1 will be removed in a future release.`
- v1alpha1 will be removed in a future release. No removal date or version is
  set.
- The operator uses v1. The console, MCP server and CLI do not read the CRDs.
- Existing v1alpha1 objects keep working. You can read every object as either
  version: `kubectl get kafscaleclusters.v1.kafscale.io` or
  `kubectl get kafscaleclusters.v1alpha1.kafscale.io`.
- An object stored as v1alpha1 is rewritten as v1 the next time it is written,
  for example by `kubectl apply` or an operator status update.

## Before you start

- Install Helm 3.14 or later. Do not upgrade with `--reuse-values`, see the steps below.
- Run the upgrade from a checkout of the release you are upgrading to: `git clone https://github.com/KafScale/platform.git`, then `git checkout v2.0.1`.
- Take an etcd snapshot, and back up the data bucket if you need a copy. In a 1.x cluster a snapshot Job can be started from the snapshot CronJob:

```sh
namespace='<namespace>'
cluster='<cluster>'
kubectl -n "$namespace" create job --from=cronjob/"$cluster"-etcd-snapshot snapshot-before-20
kubectl -n "$namespace" wait --for=condition=complete --timeout=5m job/snapshot-before-20
```

- If you set image tags yourself, for example `operator.image.tag`, change them to `v2.0.1`. Otherwise the tags follow the chart.
- If you set `console.metrics.operatorMetricsURL` to a load balanced operator Service, plan to replace it with `console.metrics.operatorMetricsDiscoveryURL`. See the [v2.0.0 release notes](/releases/v2.0.0/#behavior-changes).
- The S3 backend must support conditional writes (`If-None-Match: *`). AWS S3 and MinIO do. See [Supported storage](/supported/#conditional-writes).

## Steps

Run these from the checkout of v2.0.1. In short: apply the CRDs, upgrade the chart, update your manifests to `kafscale.io/v1`, and optionally rewrite the stored objects.

Helm does not upgrade CRDs from `crds/`, so apply them first, then upgrade the
chart:

```sh
kubectl apply --server-side --force-conflicts --field-manager=kafscale-crd-upgrade -f deploy/helm/kafscale/crds/
kubectl wait --for=condition=Established crd/kafscaleclusters.kafscale.io crd/kafscaletopics.kafscale.io
helm upgrade --install kafscale deploy/helm/kafscale --namespace kafscale --reset-then-reuse-values
```

`--reset-then-reuse-values` needs Helm 3.14 or later. It keeps the values you
set at install and takes the chart defaults for keys that are new in 2.0, such
as `schemaRegistry`.

Do not use `--reuse-values` for this upgrade. It reuses only the 1.x values,
and the upgrade fails with `nil pointer evaluating interface {}.enabled`.

With Helm older than 3.14, save your values and pass them with `-f`:

```sh
umask 077
helm get values kafscale --namespace kafscale -o yaml > kafscale-values.yaml
helm upgrade --install kafscale deploy/helm/kafscale --namespace kafscale -f kafscale-values.yaml
```

The saved file can hold credentials you set as values. Delete it after the
upgrade.

`--force-conflicts` is required when Helm installed the CRDs, which is the
default. Without it the apply fails with `conflict with "helm": .spec.versions`.

Then change `apiVersion: kafscale.io/v1alpha1` to `apiVersion: kafscale.io/v1`
in your manifests, Helm values and GitOps sources. Nothing else in the manifest
changes.

### Optional: rewrite stored objects

To move every stored object to v1 now instead of on its next write, replace
each object with its current content, then record that only v1 is stored:

```sh
kubectl get kafscaleclusters.kafscale.io --all-namespaces -o json | kubectl replace -f -
kubectl get kafscaletopics.kafscale.io --all-namespaces -o json | kubectl replace -f -
kubectl patch crd kafscaleclusters.kafscale.io --subresource=status --type=merge -p '{"status":{"storedVersions":["v1"]}}'
kubectl patch crd kafscaletopics.kafscale.io --subresource=status --type=merge -p '{"status":{"storedVersions":["v1"]}}'
```

Run the two `kubectl patch` commands only after both `kubectl replace` commands
succeed. A `kubectl replace` that fails with a conflict means the operator
updated the object at the same time; run it again. The future release that
removes v1alpha1 requires this step first.

Go users also change their imports. See [Go types](/upgrade/compatibility-reference/#go-types).

## Verify

```sh
kubectl get crd kafscaleclusters.kafscale.io kafscaletopics.kafscale.io
kubectl get kafscaleclusters.v1.kafscale.io --all-namespaces
kubectl -n kafscale get pods
```

- Both CRDs exist and your clusters are listed as `kafscale.io/v1`.
- The operator, broker, proxy and etcd pods are Ready.
- A produce and a fetch work through your usual client. The [quick start](/quickstart/) shows a test.
- Old LFS objects still resolve. New LFS objects appear under `<namespace>/@lfs/`.

## Can you go back?

**No. A rollback to 1.x is not supported.**

Rolling the operator back to a release that only knows v1alpha1 keeps working
while the new CRDs are installed, because v1alpha1 is still served. Once objects
are stored as v1, the old v1alpha1-only CRDs from 1.x cannot be reapplied. This
happens within seconds of the CRD apply, before the chart upgrade, because the
running 1.x operator updates object status. The
API server refuses to remove v1 from the CRD while `status.storedVersions` lists
it. A chart rollback must keep the 2.0 CRDs.

[^v200]: v2.0.0 was tagged first. It cannot be fetched as a Go module, because its `go.mod` has no `/v2` suffix. v2.0.1 fixes that and is otherwise a small release, so use v2.0.1.
