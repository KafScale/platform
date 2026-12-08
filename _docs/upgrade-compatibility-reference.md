---
layout: doc
title: "KafScale Upgrade Compatibility Reference"
description: "Compatibility boundaries, Go types and API, and LFS checksum behavior."
permalink: /upgrade/compatibility-reference/
nav_title: "Compatibility reference"
nav_order: 616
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

# Compatibility reference

Reference material that applies to every 2.x hop in the [upgrade guide](/upgrade/): the compatibility boundaries, Go types and the Go API, and LFS checksum behavior.

## Compatibility boundaries

| Surface | Scope and limits |
| --- | --- |
| Go source | The module path is `github.com/KafScale/platform/v2`. Compare exported root-module symbols against published v1.6.3 after rewriting that checkout onto `/v2`, including interface implementations and comparable types. Unkeyed struct literals are not covered; see [Use keyed struct literals](#use-keyed-struct-literals). This does not compare nested processor modules, binary ABI or all runtime semantics. |
| Kafka wire | Brokers and proxies advertise the API versions they implement. Focused classic consumer-group, Produce/Fetch and native client tests cover those paths; they do not establish every Kafka API or every client/version. Legacy MessageSets are rejected; magic-2 batches are required. |
| Schema Registry REST | The built-in service implements the subset documented in [Schema Registry](/schema-registry/), with Avro, Protobuf and JSON Schema. Its compatibility modes describe schema evolution, separately from Go or Kafka compatibility. The reported matrix used Confluent 8.4.0 Java serializers, confluent-kafka-python 2.16.1 and franz-go `pkg/sr` 1.8.0. It is not a claim of full Confluent product parity. |
| Kubernetes CRDs | `kafscale.io/v1` is the served and stored version. `kafscale.io/v1alpha1` is still served but deprecated; see [CRD API version v1](/upgrade/v1-to-v2.0.1/#crd-api-version-v1). Apply the updated CRD before using new fields. Schema validation and Helm rendering checks do not prove a rolling upgrade on every Kubernetes/operator version. |
| Persisted data | Existing offset/group metadata and LFS envelopes remain readable in the covered tests. Topic recreation introduces generation-specific S3 prefixes; registry hash/descriptor aliases preserve covered schema IDs. Back up etcd and S3 together. Forward readability does not imply that an older binary can interpret new data on rollback. |

## Go types

Import `github.com/KafScale/platform/v2/api/v1` in new code:

```go
import kafscalev1 "github.com/KafScale/platform/v2/api/v1"
```

The module path is `github.com/KafScale/platform/v2`. v2.0.1 is the first
release that Go modules can fetch:

```sh
go get github.com/KafScale/platform/v2@v2.0.1
```

Change every import of `github.com/KafScale/platform/...` to
`github.com/KafScale/platform/v2/...` in the same change.
`go get github.com/KafScale/platform@v2.0.0` fails because that tag's `go.mod`
has no `/v2` suffix. The v2.0.0 tag also cannot be fetched as
`github.com/KafScale/platform/v2@v2.0.0`. Later 2.x releases use this path.
v1.6.3 stays
`github.com/KafScale/platform`. Do not tag v1.7.0 on a commit whose module
path is `/v2`.

The Iceberg processor module is
`github.com/KafScale/platform/v2/addons/processors/iceberg-processor`. It
requires `github.com/KafScale/platform/v2` and replaces that module with the
repository root.

Standalone image builds require an explicit
`--build-arg PLATFORM_VERSION=<published /v2 version>`. The build validates
that published artifact, drops the local replace, and updates the required
version. There is no default published version. `v2.0.0` is invalid; use
`v2.0.1` or later. Missing or unavailable versions fail with an actionable
error.

`USE_LOCAL_PLATFORM=1` keeps the replace and builds from the checkout without
requiring `PLATFORM_VERSION`. From the repository root:

```sh
docker build -f addons/processors/iceberg-processor/Dockerfile \
  --build-arg USE_LOCAL_PLATFORM=1 \
  --build-arg MODULE_DIR=addons/processors/iceberg-processor \
  -t iceberg-processor:dev .
```

The skeleton processor module is
`github.com/KafScale/platform/v2/addons/processors/skeleton`. The SQL processor
module is `github.com/kafscale/platform/v2/addons/processors/sql-processor`.

The `api/v1` types are aliases of the `api/v1alpha1` types, so they are the
same Go types and code written against
`github.com/KafScale/platform/v2/api/v1alpha1` keeps compiling.
`api/v1alpha1` is deprecated and will be removed together with the v1alpha1
CRD version.

The packages differ only in the version they register. `kafscalev1.AddToScheme`
maps the types to `kafscale.io/v1`, and `v1alpha1.AddToScheme` maps them to
`kafscale.io/v1alpha1`. Add only one of them to a scheme. With both, each type
maps to two kinds and controller-runtime clients return an error instead of
picking one.

## Go API migration

Published source remains supported. `CoordinatorConfig` retains its exact single
field and comparability, so existing code continues to compile:

```go
cfg := broker.CoordinatorConfig{CleanupInterval: time.Second}
configs := map[broker.CoordinatorConfig]string{cfg: "legacy"}
_ = configs
coordinator := broker.NewGroupCoordinator(store, brokerInfo, &cfg)
defer coordinator.Stop()
```

For retention settings and coordination callbacks, use the new API:

```go
options := broker.CoordinatorOptions{
    CleanupInterval: time.Second,
    OffsetsRetention: 7 * 24 * time.Hour,
    OwnsGroup: leases.Owns,
    AcquireGroup: leases.Acquire,
    ReleaseGroup: leases.Release,
    GroupDeleted: leases.Release,
}
coordinator := broker.NewGroupCoordinatorWithOptions(store, brokerInfo, &options)
defer coordinator.Stop()
```

Code built from intermediate main revisions that put callbacks or retention
settings on `CoordinatorConfig` must move them to `CoordinatorOptions` and use
`NewGroupCoordinatorWithOptions`. `CoordinatorOptions` contains functions and is
not comparable. Keep comparable configuration keys in the legacy type or a
separate application-owned value type.

External implementations of the v1.6.3 `metadata.Store` do not need new methods.
For example, an existing `var _ metadata.Store = (*CustomStore)(nil)` remains
valid. All-group listing is still available:

```go
allOffsets, err := store.ListConsumerOffsets(ctx)
```

For a group-specific read, replace application-side filtering with:

```go
offsets, err := metadata.ListGroupConsumerOffsets(ctx, store, groupID)
```

The helper selects the optional `metadata.GroupConsumerOffsetLister` interface
when implemented. Otherwise it calls the original `ListConsumerOffsets`, filters
by exact group ID, preserves offset metadata and propagates errors/cancellation.
The fallback scans all groups, so unrelated backend read failures can affect it.
Implement the optional method to get efficient group-scoped reads; the built-in
in-memory and etcd stores implement it. Existing concrete-store methods remain
available. Other atomic group/offset extensions remain optional too; custom
stores must implement those capabilities to gain the corresponding fencing
semantics. Source compatibility alone does not supply atomicity.

### Use keyed struct literals

These exported structs gained fields since v1.6.3. Unkeyed (positional)
literals of them written against v1.6.3 no longer compile. Keyed literals
compile against both versions.

| Struct | Added fields |
| --- | --- |
| `metadata.ConsumerOffset` | `Metadata` |
| `metadata.EtcdStoreConfig` | `StorageNamespace` |
| `v1.ClusterConfigSpec`, `v1alpha1.ClusterConfigSpec` | `OffsetsRetentionMinutes` (first field), `ResponseWriteTimeoutMs` |
| `v1.KafscaleClusterSpec`, `v1alpha1.KafscaleClusterSpec` | `Security` (first field) |

```go
offset := metadata.ConsumerOffset{Group: "orders", Topic: "events", Partition: 0, Offset: 42}
```

`broker.Server` gained `WriteTimeout`, and the generated `pkg/gen/metadata`
types `ConsumerGroup` and `GroupMember` gained fields. These structs have
unexported fields, so code outside their packages could not use unkeyed
literals of them against v1.6.3 either. The v1.6.3 unkeyed `CoordinatorConfig`
literal still compiles.

### Deprecation policy

`CoordinatorConfig` and `NewGroupCoordinator` are deprecated in favor of the
options API, but remain supported in this release. Deprecated exported APIs
must have a supported replacement and migration guidance alongside them.
Removal requires an announced future breaking release. No removal version is
scheduled. `Store.ListConsumerOffsets` retains its all-group purpose and is not
deprecated.

## LFS checksum behavior

The Node, browser, Python and Java SDK resolvers validate the SHA-256 of the
downloaded object by default. The envelope `checksum_alg` field selects the
expected value:

| `checksum_alg` | Expected SHA-256 |
| --- | --- |
| missing or `sha256` | `checksum`, or `sha256` when `checksum` is empty |
| `md5`, `crc32` or `none` | `sha256` |
| any other value | Resolution fails with an unsupported checksum algorithm error. |

The proxy writes the SHA-256 of the stored object to `sha256` for every
algorithm, and every SDK envelope decoder rejects an envelope whose `sha256` is
missing or empty before it reads the object.

A mismatch rejects resolution before a record is returned. Objects whose
SHA-256 matches the expected value return their exact bytes. With `none`, the
SDKs still validate SHA-256. The Go resolver in `pkg/lfs` validates `checksum`
with the named algorithm and skips validation for `none`.

Disabling validation returns the downloaded bytes, including corrupt bytes:
`validateChecksum: false` in the Node and browser SDKs, `validate_checksum=False`
in Python, and `validateChecksum` set to `false` in the Java `LfsResolver`
constructor. Plain records pass through, and the envelope payload size limit
still applies. See [issue #297](https://github.com/KafScale/platform/issues/297){:target="_blank" rel="noopener noreferrer"}.
