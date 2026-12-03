<!--
Copyright 2025, 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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

# KAFSQL User Guide

[![Terminal demo: KAFSQL on kind answers psql with SHOW TOPICS, TAIL 5 and count(*) over 200 records produced to demo-topic-2, with no ksqlDB cluster](../../../docs/media/videos/sql/sql.gif)](../../../docs/media/videos/sql/sql.mp4)

This guide targets operators and platform engineers deploying KAFSQL. It
explains configuration, runtime behavior, and operational guidance. For
implementation details, see `developer.md`.

## What It Does

- Reads completed KFS segments directly from S3.
- Exposes the Postgres wire protocol for JDBC/BI compatibility.
- Supports ad-hoc SQL with Kafka-native extensions (LAST/TAIL/SCAN FULL).
- Provides bounded two-topic joins for S3-native enrichment queries.

## Feature Highlights

- Stateless executors and S3-native reads (no Kafka broker dependency).
- Kafka semantics exposed as SQL columns.
- Query governance and cost visibility.
- Optional proxy for external access and ACL enforcement.

## What It Does Not Do

- Continuous streaming queries or materialized views.
- Full SQL feature parity or multi-join chains.
- Writes or updates.

## Prerequisites

- Access to the S3 bucket containing KFS segments.
- Optional: etcd endpoints for topic metadata (or rely on S3 discovery).
- Optional: schema definitions in YAML for typed columns.
- Optional: proxy deployment for external access.

## Segment Layout

```
s3://{bucket}/{namespace}/{topic}/{partition}/segment-{base_offset}.kfs
s3://{bucket}/{namespace}/{topic}/{partition}/segment-{base_offset}.index
```

KFS segment formats are defined in `kafscale-spec.md`.

Record batches are read the way a Kafka consumer reads them: uncompressed,
gzip, snappy (including the xerial framing of the Java client), lz4 and zstd
batches all decode, so producers can use any `compression.type`. A batch may
not inflate to more than 256 MiB, and all batches of one segment together may
not inflate to more than `query.max_decompressed_bytes` (default 1 GiB,
`KAFSQL_QUERY_MAX_DECOMPRESSED_BYTES`). A batch or segment that goes over is
treated as undecodable, so a small hostile segment cannot exhaust memory. A batch that cannot be decoded
(corrupt data, an unknown codec or a batch over the size limit) fails the query
with the segment key and batch offset in the error, adds one to
`kafsql_decode_errors_total`, and logs the topic, partition, segment and reason
once per segment.

## Configuration Overview

KAFSQL reads a YAML config file mounted into the container, or only
`KAFSQL_*` environment variables.

- `-config <path>` loads that file. A path that does not exist is an error.
- Without `-config`, `sql-processor`, `kafsql-proxy` and `kafsql-backfill` load
  `config/config.yaml` when it exists. When it does not, they start from the
  defaults and the `KAFSQL_*` environment variables, so `-config /dev/null` is
  not needed.
- Environment variables override the file in both cases.

Required fields:
- `s3.bucket` (or `KAFSQL_S3_BUCKET`)

Common fields:
```yaml
s3:
  bucket: kafscale-data
  namespace: production
  endpoint: ""
  region: us-east-1
  path_style: false

metadata:
  discovery: etcd
  etcd:
    endpoints:
      - http://etcd.kafscale.svc.cluster.local:2379
  snapshot:
    key: /kafscale/metadata/snapshot
    ttl_seconds: 60

server:
  listen: ":5432"
  max_connections: 100
  metrics_listen: ":9090"
  tls:
    cert_file: ""
    key_file: ""
  auth:
    username: ""
    password: ""

discovery_cache:
  ttl_seconds: 60
  max_entries: 10000
  verified_max_entries: 100000
  check_concurrency: 16

segment_cache:
  max_bytes: 268435456
  max_segment_bytes: 33554432

query:
  default_limit: 1000
  require_time_bound: true
  max_unbounded_scan: 1000
  max_scan_bytes: 10737418240
  max_decompressed_bytes: 1073741824
  max_scan_segments: 10000
  max_rows: 100000
  timeout_seconds: 30
  max_concurrent: 20
  queue_size: 50
  queue_timeout_seconds: 10
  read_concurrency: 8
  max_parallel_reads: 32

result_cache:
  ttl_seconds: 30
  max_entries: 100
  max_rows: 10000

discovery_manifest:
  enabled: false
  key: manifest.json
  ttl_seconds: 60
  build_max_segments: 0
  build_max_bytes: 0
  build_lease_ttl_seconds: 120

time_index:
  enabled: false
  key_suffix: .kfst
  build_max_segments: 0
  build_max_bytes: 0
  build_lease_ttl_seconds: 120

proxy:
  listen: ":5432"
  upstreams:
    - kafsql.kafka.svc.cluster.local:5432
  max_connections: 200
  cache_ttl_seconds: 10
  cache_max_entries: 1000
  acl:
    allow: []
    deny: []
```

For MinIO or any non-AWS S3 endpoint:
```yaml
s3:
  bucket: kafscale-snapshots
  namespace: kafscale-demo
  endpoint: http://minio.kafscale-demo.svc.cluster.local:9000
  region: us-east-1
  path_style: true
```

## Query Model

Implicit columns:
- `_topic`, `_partition`, `_offset`, `_ts`
- `_key`, `_value`, `_headers`, `_segment`

Extensions:
- `TAIL <n>`: read last N records.
- `LAST <duration>`: time-bounded scan.
- `SCAN FULL`: explicit unbounded scan.

System introspection:
- `SHOW TOPICS;`
- `SHOW PARTITIONS FROM <topic>;`
- `DESCRIBE <topic>;`
- `EXPLAIN SELECT ...;`

Supported SQL subset:
- `SELECT` with projections and aliases.
- `WHERE` on `_partition`, `_offset`, `_ts`, `_key`, joined with `AND`:
  - `_partition = <n>`.
  - `_offset` and `_ts` with `=`, `<`, `<=`, `>`, `>=`, and `_ts BETWEEN <a> AND <b>`.
  - `_ts` values are epoch milliseconds or a quoted timestamp such as `'2026-01-01 10:00:00'`, `'2026-01-01T10:00:00Z'` or `'2026-01-01'`. Use `LAST <duration>` for a window relative to now.
  - A bare number is epoch milliseconds, so epoch seconds match nothing.
  - A timestamp without a zone is read as UTC.
  - A date without a time means 00:00:00.000 UTC, so `_ts <= '2026-01-01'` leaves out the rest of that day.
  - `BETWEEN` includes both ends. `<` and `>` are exact to the millisecond.
  - `_key = '<text>'` compares the record key with the quoted text. Double a single quote to write one inside the text.
  - Joins do not accept `WHERE` filters.
- Topic names that contain a hyphen or keep their case can be quoted with double quotes, for example `FROM "c-zstd"`. Unquoted names are lowercased, so a topic with capital letters must be quoted: `FROM Orders` looks for `orders` and fails with `unknown topic` when only `Orders` exists. Write `FROM "Orders"`. Qualified columns and aliases follow the same rule.
- A query on a topic that has no current data and is not known to the metadata fails with `unknown topic`. Old segments of a deleted topic do not count. A known topic without data returns zero rows. The metadata is a cached snapshot, so a topic created in the last few seconds can report `unknown topic` until the snapshot refreshes.
- `ORDER BY _ts` (ASC/DESC).
- Aggregates: `COUNT`, `MIN`, `MAX`, `SUM`, `AVG`.
- `GROUP BY` on explicit columns.
- JSON helpers in SELECT: `json_value`, `json_query`, `json_exists`.

Join constraints (v0.6):
- Two topics only.
- Key equality or JSON field equality.
- Requires `WITHIN <duration>` and `LAST <duration>`.
- Left or inner joins only.

Join output naming:
- Right-side implicit columns are prefixed with `_right_` unless aliased.

## Query Governance

Queries without time bounds are rejected by default. Use:
- `LAST <duration>`
- `TAIL <n>`
- `SCAN FULL` with an explicit LIMIT

Guardrails:
- `query.max_scan_bytes` and `query.max_scan_segments` cap scan size.
- `query.max_decompressed_bytes` caps the decompressed size of one segment
  (default 1 GiB). Each batch is also capped at 256 MiB.
- `query.max_rows` caps returned rows.
- `query.timeout_seconds` cancels slow queries.
- `query.max_concurrent` + queue settings cap concurrent work.
- `query.read_concurrency` caps how many segments one query downloads and
  decodes at a time (default 8), and `query.max_parallel_reads` caps the
  read-ahead of all queries together (default 32). See Segment Reads.

EXPLAIN provides best-effort estimates using segment sizes and any available
manifest/time index metadata.

## Schema-on-Read Columns

If you define schemas per topic, KAFSQL exposes typed columns alongside the
implicit Kafka columns. Example:

```yaml
metadata:
  topics:
    - name: orders
      partitions: [0, 1]
      schema:
        columns:
          - name: order_id
            type: string
            path: $.order_id
          - name: amount
            type: double
            path: $.amount
```

## Result Caching

Result caching is enabled when `result_cache.*` is set and applies to SELECT
queries with explicit time bounds. Cache is skipped for:
- `TAIL`
- `SCAN FULL`
- unbounded queries without time windows

Each cache entry stores rows and schema metadata up to `result_cache.max_rows`.

## Example Queries

```
SELECT * FROM orders TAIL 100;

SELECT * FROM orders LAST 15m;

SELECT _partition, count(*), max(_ts) AS latest
FROM orders LAST 5m
GROUP BY _partition;

SELECT o._key, o._value, p._value
FROM orders o
JOIN payments p ON o._key = p._key
WITHIN 10m
LAST 1h;

EXPLAIN SELECT * FROM orders LAST 24h;
```

## Topic Discovery

`metadata.discovery` (`KAFSQL_METADATA_DISCOVERY`) picks where topic names and
partitions come from: `static` (the `metadata.topics` list), `etcd`, `s3`, or
`auto` (etcd when `metadata.etcd.endpoints` is set, S3 otherwise).

With `s3`, KAFSQL lists the folders under `s3.namespace`. When a topic is
deleted and created again, the broker writes the new topic to a generation
folder such as `orders@1`, and the old data stays in `orders` until it is
pruned. Discovery shows each topic once, under its own name:

- Folders named `<topic>@<number>` are generations of `<topic>`, not topics.
  `orders@1` never shows up in `SHOW TOPICS` and cannot be queried by that name.
- When `metadata.etcd.endpoints` is set, the generation comes from etcd. A
  topic whose current generation has no folder, because it was deleted and not
  created again, is hidden.
- Without etcd, the highest generation that has at least one complete segment
  is used. A newer generation whose segments are all still missing a footer is
  skipped. If a footer read of that generation fails, and no complete segment
  is found, the query fails rather than falling back to an older generation.
  KAFSQL cannot see a delete in S3, because the broker records deletes only in
  etcd. A deleted topic that was not created again stays visible until its data
  is removed with `kafscale-cli prune`, or until you set
  `metadata.etcd.endpoints`.

With `metadata.etcd.endpoints` set, discovery needs etcd. While etcd is
unreachable, `SHOW TOPICS` and queries fail with the etcd error.

## Segment Listing

To find the segments of a query, KAFSQL lists only the topics the query reads:
the `<namespace>/<topic>/` folder in S3 and the generation folders
`<namespace>/<topic>@<number>/`. A join lists both topics. Other topics in the
bucket, including topics whose name starts with the same text such as
`orders-eu` next to `orders`, are not listed and do not slow a query down. A
query only forgets remembered segments of the topics it lists.

A segment is used once its `.kfs` and `.index` objects exist and the `.kfs`
ends with the footer magic. A query that reads segments does not make a separate
footer read for them: it downloads each segment anyway, so it checks the footer
in the downloaded bytes and remembers the result. A segment whose downloaded
bytes lack the footer is skipped, without an error, as if it had not been
listed. It is dropped from the cached listing, not remembered as checked, and
checked again the next time its topic is listed after the cache expires. When
the listing is not cached (`discovery_cache.ttl_seconds` is 0, or the topic has
more segments than `discovery_cache.max_entries`), every query downloads that
segment in full again. An error while downloading a new segment, such as 403,
503 or a Glacier restore, fails the query. Before, the 4 byte footer read
treated those errors like a missing footer and left the segment out with no
error. Segments a query does not read, for example because the time range or
offsets rule them out, are not downloaded and so are not checked by that query.

Listings that do not download segments, such as `EXPLAIN`, still read the last
4 bytes of each segment they have not checked yet, up to
`discovery_cache.check_concurrency` reads at a time (default 16,
`KAFSQL_DISCOVERY_CACHE_CHECK_CONCURRENCY`). A complete segment never changes,
so KAFSQL remembers the segments it has checked, keyed by object key, size and
last modified time, and does not check them again. With the time index on, the
time index footer of the segment is kept with it, and so is the fact that a
segment has no readable time index (the `.kfst` object is missing or its footer
is invalid); other read errors are retried on the next listing. A `.kfst`
object added after a segment was checked is used once the segment drops out of
the memory, its size or last modified time changes, or the executor restarts.
Until then the segment is read without time pruning, which only costs speed. The
memory holds up to `discovery_cache.verified_max_entries` segments (default
100000, `KAFSQL_DISCOVERY_CACHE_VERIFIED_MAX_ENTRIES`), dropping the least
recently used ones first. A negative value turns it off. A segment that no
longer shows up in a listing of its topic is dropped from the memory, and a
segment whose size or last modified time changed is checked again. Segments
without a footer are not remembered as checked.

The listing of each topic is then cached for `discovery_cache.ttl_seconds`
(default 60, `KAFSQL_DISCOVERY_CACHE_TTL_SECONDS`), so new segments show up in
queries within that time. Topics are cached separately, and together they hold
at most `discovery_cache.max_entries` segments (default 10000,
`KAFSQL_DISCOVERY_CACHE_MAX_ENTRIES`). That limit also caps the number of
remembered topics, including topics with no segments. Expired topic entries are
dropped on the next listing, not only when the segment cap is exceeded. A topic
with more segments than `max_entries` is not cached; its listing still skips
the footer checks of segments it has seen.

## Segment Reads

A query downloads and decodes up to `query.read_concurrency` segments at a time
(default 8, `KAFSQL_QUERY_READ_CONCURRENCY`). It starts with one segment and
doubles the number it reads ahead as segments are consumed, up to that limit,
so a query with a small `LIMIT` that the first segment satisfies reads one
segment, not a full window. Rows still come back in segment order, so `LIMIT`,
`TAIL` and `ORDER BY` give the same results as reading one segment after the
other. A query that fails, hits its `LIMIT`, times out or is canceled stops the
reads it has started and starts no new ones.

All queries of an executor share one read-ahead limit,
`query.max_parallel_reads` (default 32, `KAFSQL_QUERY_MAX_PARALLEL_READS`). A
read-ahead takes a slot only when one is free at that moment and is skipped
otherwise. The segment a query needs next is always read without a slot, so a
query never waits on other queries and keeps making progress when all slots
are taken. A slot is given back when its segment is consumed or the query
stops.

Each segment is still checked against `query.max_decompressed_bytes` (default
1 GiB) and each batch against 256 MiB. Decoded segments therefore bound the
executor memory like this:

```
(query.max_concurrent + query.max_parallel_reads) x decoded segment size
```

plus the segment cache. A typical 4 MiB segment decodes to roughly 10 MiB, so
the defaults (20 and 32) need about 520 MiB for decoded segments in normal
use, and up to 52 GiB if every segment decodes to the full 1 GiB budget. Lower
`max_parallel_reads` or `max_decompressed_bytes` if segments are large and
memory is tight. To read faster, raise `read_concurrency` for the topics you
scan most. A cold scan reads each segment once, with one object GET and no
separate footer read. In a test with a fake S3 that answers every call after
65 ms, a cold `SELECT count(*)` over 2000 segments made 2000 object GETs and
took 16.6 s at the default of 8 and 8.4 s at 16. That is the number of
segments times the latency divided by the read concurrency, plus a short ramp
up. Real storage adds its own latency and transfer time, so measure your own
setup. Before this change the same scan made 4000 GETs (a footer read and a
download per segment) and took 24.8 s at the default of 8.

Downloaded segments are kept in memory for later queries. The segment cache
holds at most `segment_cache.max_bytes` of segment data (default 256 MiB,
`KAFSQL_SEGMENT_CACHE_MAX_BYTES`) and drops the least recently used segments
first. A segment larger than `segment_cache.max_segment_bytes` (default 32 MiB,
`KAFSQL_SEGMENT_CACHE_MAX_SEGMENT_BYTES`) is not cached. A negative
`max_bytes` turns the cache off. The cache is shared by all queries of one
executor and counts toward its memory, so size the pod for it. Its limit counts
the bytes it holds, not spare buffer capacity.

A cached segment is used only while the listing shows the same object key,
size, last modified time and ETag. A segment that was rewritten is downloaded
again, and a segment that no longer shows up in a listing of its topic is
dropped from the cache. A download that does not match the listing, or a
segment that cannot be decoded, is not cached.
`kafsql_segment_cache_hits_total`, `kafsql_segment_cache_misses_total` and
`kafsql_segment_cache_bytes` show how well the cache works.

## Connections, TLS and Passwords

The executor and the proxy speak the Postgres wire protocol.

- **TLS off (default):** both answer an `SSLRequest` with `N`, so clients with
  the default `sslmode=prefer` fall back to a plain connection. `sslmode=require`
  fails.
- **TLS on:** set `server.tls.cert_file` and `server.tls.key_file`
  (`KAFSQL_SERVER_TLS_CERT_FILE`, `KAFSQL_SERVER_TLS_KEY_FILE`) for the executor,
  or `proxy.tls.cert_file` and `proxy.tls.key_file` (`KAFSQL_PROXY_TLS_CERT_FILE`,
  `KAFSQL_PROXY_TLS_KEY_FILE`) for the proxy. Both files are PEM. Setting only
  one of them is an error. They answer an `SSLRequest` with `S` and switch to
  TLS 1.2 or newer. Clients that do not ask for TLS still connect in plain text,
  but when a password is also set, such a client is refused with
  `FATAL 28000` before it sends the password. Connect with `sslmode=require`.
  The proxy does the same for the password request it relays. The files are
  read at startup, so a rotated TLS Secret needs `kubectl rollout restart`.
- **Password:** set `server.auth.password` (`KAFSQL_SERVER_AUTH_PASSWORD`), and
  optionally `server.auth.username` (`KAFSQL_SERVER_AUTH_USERNAME`). The
  executor then asks every client for a password (cleartext password message),
  and with a user name set, the client user must match too. A wrong login gets
  `FATAL 28P01 password authentication failed` and is counted in
  `kafsql_auth_failures_total`. A user name without a password is an error.
  Without a password any user name is accepted.
- The proxy passes the password request from the executor through to the client
  and the answer back, so the login is checked by the executor.
- A client has 30 seconds to finish the startup, the TLS handshake and the
  password exchange. After that the connection is closed.
- With `server.auth.password` set and no `server.tls`, the executor logs
  `server.auth.password is set without server.tls; passwords are sent in plain text`
  at startup. The proxy logs a similar line once, the first time it relays a
  password request without `proxy.tls`.

To encrypt the hop from the proxy to the executor, set
`KAFSQL_PROXY_UPSTREAM_TLS=true` and `KAFSQL_PROXY_UPSTREAM_CA_FILE` to a PEM
file with the CA that signed the executor certificate. In the chart, set
`proxy.upstreamTLS.enabled` and `proxy.upstreamTLS.caSecret`. The proxy then
sends an `SSLRequest` to the executor. On `S` it runs a TLS 1.2 or newer
handshake and checks the executor certificate against that CA file and against
the host name of the upstream address. Any other answer, including `N`, or a
failed check, closes the client connection and logs the error in the proxy. The
proxy never falls back to plain text. The executor must serve TLS, so set
`tls.existingSecret` too; the chart refuses to render without it. The chart
upstream address is `<fullname>-executor`, so the executor certificate needs
a DNS SAN for that short Service name. The cluster FQDN alone is not enough.
Also add `<fullname>-executor.<namespace>.svc.cluster.local` if clients use
`sslmode=verify-full` with the FQDN, or if you override
`KAFSQL_PROXY_UPSTREAMS` to that host; the proxy checks the host of the
address it dials. The proxy reads the CA file at startup and fails to start when
it is missing or holds no certificate, so a rotated CA Secret needs
`kubectl rollout restart` of the proxy, like the executor TLS Secret.

Without upstream TLS the proxy connects to the executor in plain text, so the
password travels in plain text between them. Keep that hop inside the cluster
and use `proxy.networkPolicy` to limit it. In that setup the executor must not
serve TLS together with a password, because an executor that has both refuses
the plain connection with `FATAL 28000` and every login through the proxy
fails. Leave `tls.existingSecret` empty and use `proxy.tls.existingSecret` for
clients, or turn on upstream TLS.

The password is sent as is, so turn on TLS on the hop that crosses an untrusted
network. Keep the password in a Secret loaded with `envFromSecret` as
`KAFSQL_SERVER_AUTH_PASSWORD`, never in the config file, `env` or `--set`.

## Client Compatibility

- Simple query protocol is supported by all drivers.
- Extended protocol is supported by the executor, but the proxy only accepts
  simple query messages.
- `pg_catalog` and `information_schema` are populated for BI tools.

## Proxy Access (Optional)

The proxy is used for external access:
- TLS, with its own certificate (`proxy.tls.existingSecret` in the chart) or
  through an ingress or mesh.
- Passwords checked by the executor, plus topic ACL enforcement.
- Query auditing.

Deploy proxy only when you need external access. In-cluster use can skip it.

With `proxy.enabled: true` the chart points the proxy at the executors through
the ClusterIP Service `<fullname>-executor` (it sets `KAFSQL_PROXY_UPSTREAMS`;
an entry with the same name in `proxy.env` overrides it). It also adds the
NetworkPolicy `<fullname>-executor`, which lets only the proxy pods reach the
executor Postgres port. Every other ingress to the executor pods is denied,
metrics included, unless you add rules in `proxy.networkPolicy.extraIngress`.
The policy only takes effect when your CNI enforces NetworkPolicy.

Proxy ACLs are applied before any S3 access. If the proxy cannot authorize a
query, it returns an error without forwarding.

## External Metadata (Phase 4)

To reduce S3 list storms and improve time pruning, KAFSQL can use:
- Partition manifests (`manifest.json`).
- Time index sidecars (`.kfst`) for min/max ts and offsets.

Use the backfill tool to generate or refresh these:
```
./kafsql-backfill -config /config/config.yaml -mode all
./kafsql-backfill -config /config/config.yaml -mode manifest
./kafsql-backfill -config /config/config.yaml -mode time-index -interval 5m
```

The executor only reads the manifest and time index; it never builds them.
The `build_*` keys under `discovery_manifest` and `time_index` are read only
by `kafsql-backfill` when it writes them:

- `build_max_segments` / `build_max_bytes`: caps on the build; `0` means no cap.
- `build_lease_ttl_seconds`: how long the build lease is held (default `120`).

They can also be set with `KAFSQL_MANIFEST_BUILD_MAX_SEGMENTS`,
`KAFSQL_MANIFEST_BUILD_MAX_BYTES`, `KAFSQL_MANIFEST_BUILD_LEASE_TTL_SECONDS`,
`KAFSQL_TIME_INDEX_BUILD_MAX_SEGMENTS`, `KAFSQL_TIME_INDEX_BUILD_MAX_BYTES`
and `KAFSQL_TIME_INDEX_BUILD_LEASE_TTL_SECONDS`.

## Metrics

Prometheus metrics are exposed on `server.metrics_listen` (default `:9090`):
- Query totals, rows and bytes, and `kafsql_query_duration_seconds`.
- S3 request counts and `kafsql_s3_request_duration_seconds` by operation.
- Queue depth and rejection counters, and `kafsql_query_queue_wait_seconds`.
- Segment cache hits, misses and bytes (see Segment Reads).
- `kafsql_decode_errors_total`: segments that could not be decoded.

## Logs and Audit

Executor logs include query duration, rows, segments, bytes, and a trimmed query.
Proxy audit logs include allow/deny decisions, topics, and client IP.

## Helm Deployment

The chart lives in `addons/processors/sql-processor/deploy/helm/sql-processor`.
By default it runs `ghcr.io/kafscale/kafscale-sql-processor` with the chart's
`appVersion` as the tag. It does not expose the executor by default, see
Exposing the Executor below.
The chart mounts `config/config.yaml` from the chart as the config file. Override
single settings with `KAFSQL_*` environment variables in `env` (for example
`KAFSQL_S3_BUCKET`, `KAFSQL_S3_ENDPOINT`, `KAFSQL_METADATA_ETCD_ENDPOINTS`), or
supply a whole file with `config.existingConfigMap`.

Helm values:

| Key | Default | What it does |
| --- | --- | --- |
| `image.repository` | `ghcr.io/kafscale/kafscale-sql-processor` | Executor and proxy image. |
| `image.tag` | `""` | Image tag. Empty uses the chart `appVersion`. |
| `image.pullPolicy` | `IfNotPresent` | Image pull policy. |
| `nameOverride` | `""` | Replaces the chart name in resource names and labels. |
| `fullnameOverride` | `""` | Replaces the full resource name (default `<release>-sql-processor`). |
| `replicaCount` | `1` | Executor replicas. |
| `serviceAccount.create` | `true` | Create a ServiceAccount. |
| `serviceAccount.name` | `""` | ServiceAccount name. Empty uses the full name. |
| `serviceAccount.annotations` | `{}` | ServiceAccount annotations, for example an IAM role. |
| `rbac.create` | `false` | Create a Role and RoleBinding. |
| `rbac.rules` | `[]` | Rules for that Role. |
| `env` | `[]` | Executor env vars, for example `KAFSQL_*` overrides. |
| `envFromSecret` | `""` | Secret loaded into the executor with `envFrom`, for example `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `KAFSQL_SERVER_AUTH_PASSWORD`. |
| `tls.existingSecret` | `""` | `kubernetes.io/tls` Secret with `tls.crt` and `tls.key`. Mounted read-only at `/etc/kafsql/tls` in the executor, which then serves TLS. Without `proxy.upstreamTLS.enabled` the proxy connects in plain text, and an executor with both TLS and a password refuses that connection with `FATAL 28000`, so leave this empty when you use the proxy with a password and no upstream TLS. |
| `resources` | `{}` | Executor resources. |
| `service.enabled` | `false` | Create the direct executor Service `<fullname>` for Postgres clients. Rendering fails if `proxy.enabled` is also `true`. |
| `service.type` | `ClusterIP` | Executor Service type. |
| `service.port` | `5432` | Port of the direct executor Service, and of `<fullname>-executor` when the proxy is on. |
| `service.targetPort` | `5432` | Executor container port. Keep it equal to the port in `server.listen`. |
| `service.annotations` | `{}` | Executor Service annotations. |
| `proxy.enabled` | `false` | Deploy the KAFSQL proxy and its Service. |
| `proxy.replicaCount` | `2` | Proxy replicas. |
| `proxy.service.type` | `LoadBalancer` | Proxy Service type. |
| `proxy.service.port` | `5432` | Proxy Service and target port. Keep it equal to the port in `proxy.listen`. |
| `proxy.networkPolicy.enabled` | `true` | With the proxy on, add a NetworkPolicy that lets only proxy pods reach the executor Postgres port. |
| `proxy.networkPolicy.extraIngress` | `[]` | Extra NetworkPolicy ingress rules for the executor pods, for example metrics scraping. |
| `proxy.env` | `[]` | Proxy env vars. |
| `proxy.envFromSecret` | `""` | Secret loaded into the proxy with `envFrom`. |
| `proxy.tls.existingSecret` | `""` | `kubernetes.io/tls` Secret with `tls.crt` and `tls.key`. Mounted read-only at `/etc/kafsql/tls` in the proxy, which then serves TLS. |
| `proxy.upstreamTLS.enabled` | `false` | Make the proxy connect to the executor with TLS and check its certificate. Sets `KAFSQL_PROXY_UPSTREAM_TLS`. Needs `tls.existingSecret` and `proxy.upstreamTLS.caSecret.name`. |
| `proxy.upstreamTLS.caSecret.name` | `""` | Secret with the CA that signed the executor certificate. Required when `proxy.upstreamTLS.enabled` is true. Only the key below is mounted, read-only, at `/etc/kafsql/upstream-ca` in the proxy. |
| `proxy.upstreamTLS.caSecret.key` | `ca.crt` | Key in that Secret that holds the PEM CA. Sets `KAFSQL_PROXY_UPSTREAM_CA_FILE` to `/etc/kafsql/upstream-ca/<key>`. |
| `proxy.resources` | `{}` | Proxy resources. |
| `config.existingConfigMap` | `""` | Use your own ConfigMap with a `config.yaml` key instead of the chart file. |
| `config.path` | `/config/config.yaml` | Config path passed to `-config`. |

For TLS, create the Secrets from your PEM files, for example
`kubectl -n kafscale create secret tls kafsql-tls --cert=tls.crt --key=tls.key`,
and set `tls.existingSecret` or `proxy.tls.existingSecret` to their names.
The executor certificate must include a DNS SAN for `<fullname>-executor` when
`proxy.upstreamTLS.enabled` is true. Create the CA Secret with
`kubectl -n kafscale create secret generic kafsql-executor-ca --from-file=ca.crt=ca.crt`
and set `proxy.upstreamTLS.caSecret.name` to its name.

Keep S3 keys in a Kubernetes Secret and point `envFromSecret` at it.
The Secret needs `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. Do not pass
keys with `--set`. Read them without echo and create the Secret from a
mode-600 file:

```bash
read -rs -p "S3 access key ID: " S3_KEY_ID; echo
read -rs -p "S3 secret access key: " S3_SECRET; echo
( umask 077; printf 'AWS_ACCESS_KEY_ID=%s\nAWS_SECRET_ACCESS_KEY=%s\n' "$S3_KEY_ID" "$S3_SECRET" > sql-s3.env )
unset S3_KEY_ID S3_SECRET
kubectl -n kafscale create secret generic sql-s3-credentials --from-env-file=sql-s3.env
rm -f sql-s3.env
```

Then install with your values file, named `my-kafsql-values.yaml` here, that sets
`envFromSecret: sql-s3-credentials`, `service.enabled: true` for direct access
without the proxy, and your settings:

```bash
helm upgrade --install kafsql addons/processors/sql-processor/deploy/helm/sql-processor \
  --namespace kafscale \
  -f my-kafsql-values.yaml
kubectl -n kafscale rollout status deployment/kafsql-sql-processor
```

Clients in the cluster connect to `kafsql-sql-processor.kafscale.svc:5432`.

### Exposing the Executor

By default the executor accepts any user name without a password, has no TLS
and applies no topic ACLs. See Connections, TLS and Passwords to turn on a
password and TLS. The proxy enforces the ACLs and writes the audit log. So the chart creates no
Service for the executor unless you ask:

- Direct access, no proxy: set `service.enabled: true`. Any workload that can
  reach the Service can query every topic. Use it for trusted in-cluster
  clients and local demos.
- Through the proxy: set `proxy.enabled: true` and leave `service.enabled`
  off. Clients use the proxy Service, and the executor is reachable only
  through `<fullname>-executor`, limited to proxy pods by a NetworkPolicy.

Setting both stops rendering with this error, because the direct Service would
let clients skip the proxy ACLs and audit log:

```text
service.enabled and proxy.enabled cannot both be true: the direct executor Service bypasses the proxy ACLs and audit log. Use the proxy Service, or turn the proxy off.
```

Executor pods carry `app.kubernetes.io/component: executor` and proxy pods
`app.kubernetes.io/component: proxy`. Each Service selects only its own
component.
`addons/processors/sql-processor/deploy/kind/values-kind.yaml` is a full
working example for the kind walkthrough below.

## Local Run

Build and run the binary from the repo root against your own S3 bucket. `config/config.yaml` is a
template: set `s3.bucket`, `s3.namespace`, `s3.endpoint` and the etcd
endpoints for your environment first, and export `AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY` (for example with `read -rs`).

```bash
cd addons/processors/sql-processor
make build
./bin/sql-processor -config config/config.yaml
```

Connect with:

```bash
psql "host=localhost port=5432 user=kafsql dbname=kfs sslmode=disable"
```

## Try It on kind

This walkthrough runs KAFSQL on a local kind cluster, produces records, and
queries them with `psql`. Run every command from the repo root.

You need Docker, kind, kubectl, Helm and `psql`.

`make demo-platform-bootstrap` deletes every kind cluster on the host before
it creates `kafscale-demo`. The first run builds the platform images locally.
Kind then pulls `ghcr.io/kafscale/kafscale-sql-processor` (tagged with the
chart `appVersion`) and `edenhill/kcat:1.7.1` from public registries. On a
host where the kind nodes cannot reach those registries, load the images once
the cluster from step 1 exists:

```bash
for image in \
  "ghcr.io/kafscale/kafscale-sql-processor:$(sed -n 's/^appVersion: "\(.*\)"/\1/p' addons/processors/sql-processor/deploy/helm/sql-processor/Chart.yaml)" \
  edenhill/kcat:1.7.1; do
  docker pull "$image" && scripts/kind-load-image.sh "$image" kafscale-demo
done
```

If you already ran the Iceberg processor walkthrough, the platform is up and
you can skip step 1.

### 1. Start the platform

```bash
make demo-platform-bootstrap
kind export kubeconfig --name kafscale-demo
kubectl -n kafscale-demo get kafscalecluster,kafscaletopic
```

On hosts where kube-proxy cannot use iptables, start it with the nftables
kube-proxy instead:

```bash
KAFSCALE_KIND_KUBE_PROXY_MODE=nftables make demo-platform-bootstrap
kind export kubeconfig --name kafscale-demo
```

This gives you namespace `kafscale-demo` with MinIO, operator-managed etcd,
the KafscaleCluster `kafscale` with two brokers, and topic `demo-topic-2` with
two partitions. Brokers write segments to bucket `kafscale-snapshots`.

### 2. Create the S3 credentials Secret

KAFSQL reads the MinIO keys from a Secret. This copies them from the platform
Secret through a mode-600 file, so no key appears on the command line:

```bash
(
  umask 077
  printf 'AWS_ACCESS_KEY_ID=%s\nAWS_SECRET_ACCESS_KEY=%s\n' \
    "$(kubectl -n kafscale-demo get secret kafscale-s3-credentials -o jsonpath='{.data.KAFSCALE_S3_ACCESS_KEY}' | base64 -d)" \
    "$(kubectl -n kafscale-demo get secret kafscale-s3-credentials -o jsonpath='{.data.KAFSCALE_S3_SECRET_KEY}' | base64 -d)" \
    > sql-s3.env
)
kubectl -n kafscale-demo create secret generic sql-s3-credentials \
  --from-env-file=sql-s3.env --dry-run=client -o yaml | kubectl apply -f -
rm -f sql-s3.env
```

### 3. Install KAFSQL

```bash
helm upgrade --install kafsql addons/processors/sql-processor/deploy/helm/sql-processor \
  --namespace kafscale-demo \
  -f addons/processors/sql-processor/deploy/kind/values-kind.yaml
kubectl -n kafscale-demo rollout status deployment/kafsql --timeout=300s
kubectl -n kafscale-demo get deployment,service kafsql
```

`values-kind.yaml` points KAFSQL at MinIO and the cluster etcd with
`KAFSQL_*` environment variables and loads the Secret with `envFromSecret`.
`values-kind.yaml` also sets `service.enabled: true`, so the chart Service
`kafsql` exposes the executor Postgres port 5432 directly. That is fine for a
local demo; see Exposing the Executor before you do the same elsewhere.

### 4. Produce 200 records

```bash
seq 1 200 | awk '{printf "{\"order_id\":%d,\"status\":\"new\"}\n", $1}' | \
  kubectl -n kafscale-demo run kcat-produce --rm -i --restart=Never --image=edenhill/kcat:1.7.1 -- \
  -b kafscale-broker:9092 -t demo-topic-2 -P
```

KAFSQL reads completed segments from S3. Wait until the brokers have flushed
them:

```bash
for i in $(seq 1 60); do
  kubectl -n kafscale-demo exec deploy/minio -- sh -c 'ls /data/kafscale-snapshots/kafscale-demo/demo-topic-2/*/ 2>/dev/null' | grep -q '\.kfs' && break
  sleep 5
done
kubectl -n kafscale-demo exec deploy/minio -- sh -c 'ls /data/kafscale-snapshots/kafscale-demo/demo-topic-2/*/'
```

### 5. Query with psql

Forward the Service to local port 15432, so a local Postgres on 5432 does not
get in the way:

```bash
kubectl -n kafscale-demo port-forward svc/kafsql 15432:5432 >/tmp/kafsql-port-forward.log 2>&1 &
sleep 3
```

KAFSQL accepts any user name and does not use TLS on this port:

```bash
psql "host=localhost port=15432 user=kafsql dbname=kfs sslmode=disable" -c "SHOW TOPICS;"
psql "host=localhost port=15432 user=kafsql dbname=kfs sslmode=disable" -c "SELECT _partition, _offset, _ts, json_value(_value, '$.order_id') AS order_id, json_value(_value, '$.status') AS status FROM demo-topic-2 TAIL 5;"
psql "host=localhost port=15432 user=kafsql dbname=kfs sslmode=disable" -c "SELECT count(*) FROM demo-topic-2 LAST 1h;"
```

The count matches the 200 records you produced. For an interactive session,
run `psql "host=localhost port=15432 user=kafsql dbname=kfs sslmode=disable"`
and try the queries in Example Queries.

### 6. Clean up

Stop the port-forward and remove KAFSQL. The last command deletes the whole
kind cluster.

```bash
pkill -f 'kubectl -n kafscale-demo port-forward svc/kafsql' || true
helm -n kafscale-demo uninstall kafsql
kubectl -n kafscale-demo delete secret sql-s3-credentials
kind delete cluster --name kafscale-demo
```

## One-Command Demo

`make kafsql-demo` runs a scripted end-to-end check. From the repo root:

```bash
make kafsql-demo
```

It runs `make demo-platform-bootstrap` with one broker, then creates its own
namespace `kafsql-demo` with a KafscaleCluster `kafsql` and topic
`kafsql-demo-topic`. It produces 200 records, installs the chart, and runs
`psql` checks from a pod: `SHOW TOPICS`, `TAIL 5`, `count(*)` and the max
offset. On success it uninstalls the release and deletes the demo topic and
KafscaleCluster. The kind cluster stays up. To keep the demo objects too:

```bash
KAFSQL_DEMO_CLEANUP=0 make kafsql-demo
kind export kubeconfig --name kafscale-demo
```

On hosts where kube-proxy cannot use iptables, add
`KAFSCALE_KIND_KUBE_PROXY_MODE=nftables` in front of the same command.

The demo runs two managed etcd clusters on one kind node: three members for
the platform and one for `kafsql`. Each in-memory member requests 4 GiB, so
the node needs more than 16 GiB of allocatable memory. On smaller hosts, run the
platform with a single etcd member:

```bash
KAFSCALE_DEMO_ETCD_REPLICAS=1 KAFSQL_DEMO_CLEANUP=0 make kafsql-demo
```

Variables (set them in front of `make`):

| Variable | Default | What it does |
| --- | --- | --- |
| `KAFSQL_DEMO_CLEANUP` | `1` | `1` removes the release, producer job, topic and KafscaleCluster after a successful run. `0` keeps them. |
| `KAFSQL_DEMO_NAMESPACE` | `kafsql-demo` | Namespace for the demo cluster and KAFSQL. |
| `KAFSQL_DEMO_CLUSTER` | `kafsql` | KafscaleCluster the script creates. |
| `KAFSQL_DEMO_TOPIC` | `kafsql-demo-topic` | Topic to create and produce to. |
| `KAFSQL_DEMO_RECORDS` | `200` | Records to produce. The `count(*)` check expects this number. |
| `KAFSQL_DEMO_TIMEOUT_SEC` | `120` | Producer timeout in seconds. |
| `KAFSQL_DEMO_CREATE_BUCKET` | `1` | `1` creates the bucket with the AWS CLI. The pod reads the keys from the Secret. |
| `KAFSQL_DEMO_JOB_WAIT_TIMEOUT` | `180s` | How long to wait for the producer job. |
| `KAFSQL_DEMO_ETCD_WAIT_ATTEMPTS`, `KAFSQL_DEMO_ETCD_WAIT_SLEEP_SEC` | `80`, `3` | Retries and delay while waiting for an etcd leader. |
| `KAFSQL_PROCESSOR_RELEASE` | `kafsql-processor-dev` | Helm release name, also used as the Service name. |
| `SQL_PROCESSOR_IMAGE` | `ghcr.io/kafscale/kafscale-sql-processor:dev` | KAFSQL image, built by `make docker-build`. |
| `E2E_CLIENT_IMAGE` | `ghcr.io/kafscale/kafscale-e2e-client:dev` | Producer image. |
| `MINIO_BUCKET` | `kafscale` | Bucket for the demo cluster segments. |
| `MINIO_REGION` | `us-east-1` | S3 region. |
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` | Makefile demo defaults | MinIO keys. The script writes them to a mode-600 file and creates Secret `kafsql-s3-credentials` from it. |
| `KAFSCALE_DEMO_ETCD_REPLICAS` | `3` | Managed etcd members for the platform cluster. |
| `KUBECONFIG` | generated by Makefile | Initial kubeconfig. The script replaces it with a fresh temporary one from kind. |
| `TMPDIR` | `/tmp` | Directory scanned for temporary `kafscale-kind-kubeconfig.*` files to remove. |
| `KAFSCALE_DEMO_NAMESPACE` | `kafscale-demo` | Namespace of the platform operator and MinIO. |
| `KAFSCALE_KIND_CLUSTER` | `kafscale-demo` | kind cluster name. |
| `KAFSCALE_KIND_KUBE_PROXY_MODE` | empty | `nftables` creates the kind cluster with the nftables kube-proxy. |
