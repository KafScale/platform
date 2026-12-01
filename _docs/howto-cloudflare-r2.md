---
layout: doc
title: "How to run KafScale on Cloudflare R2"
description: "Run diskless Kafka on Cloudflare R2: 10 GB of storage free each month and no egress fees. Bucket, token, Secret, Helm values, etcd snapshots, what was tested with KafScale v2.1.0, and the free tier limits."
permalink: /howto/cloudflare-r2/
nav_title: Cloudflare R2
nav_order: 1
nav_group: How-to
schema:
  "@type": HowTo
  name: "How to run KafScale on Cloudflare R2"
  about: "Cloudflare R2 as the object storage for KafScale, a Kafka-compatible streaming platform"
  totalTime: PT20M
  step:
    - {"@type": HowToStep, name: "Create an R2 bucket and an API token"}
    - {"@type": HowToStep, name: "Store the R2 keys in a Kubernetes Secret"}
    - {"@type": HowToStep, name: "Install KafScale with Helm and point the cluster at R2"}
    - {"@type": HowToStep, name: "Keep etcd snapshots in the same bucket"}
    - {"@type": HowToStep, name: "Produce, consume and check the bucket"}
---

# How to run KafScale on Cloudflare R2

Run Kafka yourself and keep the data on Cloudflare R2. R2's free tier gives you **10 GB-month of storage every month**, and R2 charges **nothing for egress** for any storage class (source: [Cloudflare R2 pricing](https://developers.cloudflare.com/r2/pricing/)). KafScale brokers are stateless and keep every record in object storage, so R2 is the whole storage bill. Consumers in another cloud, region or office read segments from R2 without transfer fees.

## Stream your backend data straight to the apps you run on Cloudflare

KafScale can feed the apps you already run on Cloudflare. The records live in R2, and a small consumer you run is the link: it reads a topic and writes an index, the latest state or embeddings to [R2](https://developers.cloudflare.com/r2/), [Workers KV](https://developers.cloudflare.com/kv/) or [Vectorize](https://developers.cloudflare.com/vectorize/). A [Worker](https://developers.cloudflare.com/workers/) or a [Pages](https://developers.cloudflare.com/pages/) app then serves that data at the edge. Workers cannot speak the Kafka protocol directly, so they cannot consume from the KafScale proxy themselves.

### Web3 indexing

Chain events, for example XRPL transactions or EVM logs, are produced into a KafScale topic. A small consumer builds an index or the latest state and writes it to R2 or Workers KV. A dApp front end on Workers or Pages reads that index at the edge. If you change the index shape, replay the topic from R2 and rebuild it. Those reads have no egress cost (source: [Cloudflare R2 pricing](https://developers.cloudflare.com/r2/pricing/)).

1. Your chain indexer, or another process you run, produces events into a KafScale topic. The records stay in R2.
2. A consumer you run reads the topic and writes an index or the latest state to R2 or Workers KV.
3. A dApp on Workers or Pages serves that index at the edge.
4. To rebuild, replay the topic from R2. There is no egress fee for those reads.

### AI and RAG

Documents, tickets or events stream through KafScale. A consumer you run chunks the records, embeds them with [Workers AI](https://developers.cloudflare.com/workers-ai/) and stores the vectors in [Vectorize](https://developers.cloudflare.com/vectorize/get-started/embeddings/). A Worker then serves search or chat over that data (see Cloudflare's [RAG tutorial](https://developers.cloudflare.com/workers-ai/guides/tutorials/build-a-retrieval-augmented-generation-ai/)). The full history stays in R2, so when you change embedding models you can re-embed from the topic without paying egress (source: [Cloudflare R2 pricing](https://developers.cloudflare.com/r2/pricing/)).

1. Documents, tickets or events are produced into a KafScale topic and stored in R2.
2. A consumer you run chunks each record, embeds it with Workers AI and writes the vectors to Vectorize.
3. A Worker serves search or chat over the index.
4. When you change models, replay the topic from R2 and re-embed.

## Cloudflare R2

[Cloudflare R2](https://developers.cloudflare.com/r2/) is S3-compatible object storage. KafScale talks to it with the same AWS SDK it uses for Amazon S3, so you don't need a plugin or a separate driver. You set the R2 endpoint, region `auto` and an API token.

Why it fits KafScale:

- **No egress fees.** Kafka is read-heavy: every consumer group reads every record. On R2 those reads cost Class B operations, not bandwidth.
- **Conditional writes.** Brokers write every segment with `If-None-Match: *`, so a broker that lost its partition lease can't overwrite the new owner's data. R2 returns `412 Precondition Failed` exactly like S3. KafScale checks this at startup, and the check passed on R2.
- **Small clusters cost nothing.** A dev or demo cluster fits in the free tier if you watch the write count. See [Free tier and write count](#free-tier-and-write-count).

## Before you start

- A Cloudflare account with R2 turned on. R2 asks for a payment method even for the free tier.
- A Kubernetes cluster with Helm 3, and `kubectl` access.
- KafScale v2.1.0 or later. This guide was tested with v2.1.0, 2 brokers, 2 proxy replicas and operator-managed etcd on kind.

## 1. Create an R2 bucket and an API token

1. In the Cloudflare dashboard, open **R2 Object Storage** and select **Create bucket**. Pick a name, for example `kafscale-data`. Leave the storage class on **Standard**: the free tier does not apply to Infrequent Access.
2. Open **Manage API tokens** in R2 and create a token with **Object Read & Write**. Scope it to that one bucket. See [R2 API tokens](https://developers.cloudflare.com/r2/api/tokens/).
3. Note the **Access Key ID**, the **Secret Access Key** and the S3 endpoint `https://<ACCOUNT_ID>.r2.cloudflarestorage.com`. Cloudflare shows the secret only once.

KafScale only needs object access to this bucket. Brokers check that the bucket exists at startup and never need to create it.

## 2. Store the R2 keys in a Kubernetes Secret

Put the keys in a file that only you can read, then create the Secret from it. This keeps them out of your shell history and out of Helm values.

```bash
kubectl create namespace kafscale

umask 077
cat > r2.env <<'ENV'
AWS_ACCESS_KEY_ID=<access key id>
AWS_SECRET_ACCESS_KEY=<secret access key>
ENV

kubectl -n kafscale create secret generic kafscale-s3 --from-env-file=r2.env
rm r2.env
```

Brokers, the LFS proxy and the etcd snapshot jobs load this Secret as environment variables.

## 3. Install KafScale with Helm and point the cluster at R2

Install the operator and the proxy with a values file:

```yaml
# values-r2.yaml
operator:
  etcdEndpoints: [""]      # let the operator run etcd for you
  etcdReplicas: 3
proxy:
  enabled: true
  replicaCount: 2
  etcdEndpoints:
    - http://kafscale-etcd-client.kafscale.svc.cluster.local:2379
  advertisedHost: kafka.example.com
  advertisedPort: 9092
```

```bash
git clone --branch v2.1.0 --depth 1 https://github.com/KafScale/platform.git kafscale
helm upgrade --install kafscale kafscale/deploy/helm/kafscale \
  -n kafscale -f values-r2.yaml
```

Then create the cluster. The R2 part is the `s3` block:

```yaml
# cluster-r2.yaml
apiVersion: kafscale.io/v1
kind: KafscaleCluster
metadata:
  name: kafscale
  namespace: kafscale
spec:
  brokers:
    replicas: 2
  s3:
    bucket: kafscale-data
    region: auto
    endpoint: https://<ACCOUNT_ID>.r2.cloudflarestorage.com
    credentialsSecretRef: kafscale-s3
  etcd:
    endpoints: []
```

```bash
kubectl apply -f cluster-r2.yaml
kubectl -n kafscale get kafscalecluster kafscale \
  -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.reason}{"\n"}{end}'
```

`S3Credentials=True` and `Ready=True` mean the brokers started. A broker only starts listening after its conditional write check against R2 succeeds.

### Settings R2 needs

| Setting | Value for R2 | Notes |
| --- | --- | --- |
| `spec.s3.endpoint` | `https://<ACCOUNT_ID>.r2.cloudflarestorage.com` | For an EU jurisdiction bucket, use the EU endpoint Cloudflare shows for the bucket. |
| `spec.s3.region` | `auto` | R2 ignores the region, but the AWS SDK needs one. |
| Path-style addressing | On | The operator sets `KAFSCALE_S3_PATH_STYLE=true` whenever `endpoint` is set. Nothing to configure. |
| `spec.s3.bucket` | Your bucket | Must exist. |
| `spec.s3.credentialsSecretRef` | `kafscale-s3` | Keys `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. |
| AWS SDK checksums | Default | R2 accepts the SDK's default CRC32 checksums. See [Checksums](#checksums). |

Running the broker outside Kubernetes uses the same values as environment variables: `KAFSCALE_S3_ENDPOINT`, `KAFSCALE_S3_REGION=auto`, `KAFSCALE_S3_BUCKET` and `KAFSCALE_S3_PATH_STYLE=true`.

## 4. Keep etcd snapshots in the same bucket

With operator-managed etcd, the operator backs up etcd every hour. By default it writes to a separate bucket called `kafscale-etcd-<namespace>-<cluster>`. A token scoped to one bucket can't write there, and a token that can create buckets makes the operator create that second bucket by itself.

To keep snapshots in your R2 bucket under a prefix, set two variables on the operator:

```bash
kubectl -n kafscale set env deploy/kafscale-operator \
  KAFSCALE_OPERATOR_ETCD_SNAPSHOT_BUCKET=kafscale-data \
  KAFSCALE_OPERATOR_ETCD_SNAPSHOT_PREFIX=etcd-snapshots
```

The snapshot jobs reuse `spec.s3.endpoint` and the `kafscale-s3` Secret. The operator restarts the etcd pods once to apply the change. The chart has no values for these variables yet, and a later `helm upgrade` can drop them, so check the operator Deployment after each upgrade. [#464](https://github.com/KafScale/platform/issues/464) tracks a default that uses the data bucket, plus chart values.

Don't set `KAFSCALE_OPERATOR_ETCD_SNAPSHOT_PROTECT_BUCKET=1` on R2. It turns on bucket versioning, which R2 doesn't implement, and the snapshot job then stops before uploading ([#465](https://github.com/KafScale/platform/issues/465)).

Run a snapshot once to check:

```bash
kubectl -n kafscale create job snap-check --from=cronjob/kafscale-etcd-snapshot
kubectl -n kafscale logs job/snap-check --all-containers | tail -3
```

## 5. Produce, consume and check the bucket

```bash
export BOOTSTRAP=kafka.example.com:9092
kafka-topics.sh --bootstrap-server $BOOTSTRAP --create --topic orders --partitions 4 --replication-factor 1
printf 'k1:hello\nk2:r2\n' | kcat -b $BOOTSTRAP -P -t orders -K: -X acks=all
kcat -b $BOOTSTRAP -C -t orders -o beginning -e -f '%k:%s\n'
```

The create command above is what was tested with v2.1.0. In the next release you can omit `--partitions` and `--replication-factor`. The defaults are `KAFSCALE_AUTO_CREATE_PARTITIONS` (1 if unset or not positive) and replication factor 1.

The segments show up in R2 under `<namespace>/<topic>/<partition>/`:

```bash
aws s3 ls s3://kafscale-data/kafscale/orders/ --recursive \
  --endpoint-url https://<ACCOUNT_ID>.r2.cloudflarestorage.com
```

For other tools, see [How to work with Kafka tools and KafScale](/kafka-tools/).

## Credentials and immutable data

### Which token each part needs

R2 has four token permissions ([R2 API tokens](https://developers.cloudflare.com/r2/api/tokens/)):

| Permission | Allows |
| --- | --- |
| Admin Read & Write | Create and delete buckets, edit bucket settings including lock rules, read and write objects and the data catalog |
| Admin Read only | Read bucket settings, objects and the data catalog |
| Object Read & Write | Read, write, list, overwrite and delete objects in the buckets you pick |
| Object Read only | Read and list objects in the buckets you pick |

No long-lived token can write without also being able to overwrite and delete. To make data immutable, use [bucket locks](#make-topic-data-immutable-with-bucket-locks).

- **Brokers, the LFS proxy and the etcd snapshot jobs:** Object Read & Write, scoped to the KafScale bucket, as in step 1.
- **Iceberg processor writing to R2 Data Catalog (now Basin Catalog):** Admin Read & Write. Cloudflare's [catalog guide](https://developers.cloudflare.com/basin-catalog/manage-catalogs/#authenticate-your-iceberg-engine) needs it to create tables and commit.
- **Readers such as DuckDB or a dashboard:** read-only catalog access plus object read on the bucket. That's Admin Read only in the dashboard, or Workers R2 Data Catalog Read with Workers R2 Storage Bucket Item Read when you create the token through the API.

Anyone holding an Admin Read & Write token can remove a lock rule. Never give one to brokers or readers, and give the Iceberg processor its own token. Keep every token in a Kubernetes Secret created from a file, as in step 2, and never put one on a command line or in `helm --set`.

### Stricter: temporary credentials without delete

R2 can derive [temporary credentials](https://developers.cloudflare.com/r2/api/s3/temporary-credentials/) from a parent token. When you sign them yourself, you can pass an `actions` list and leave out `DeleteObject` and `DeleteObjects`. Brokers need `GetObject`, `HeadObject`, `ListObjectsV2` and `PutObject`. Add the multipart actions if you run the LFS proxy.

Put the three values in the Secret from step 2 as `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN`. If you use the `KAFSCALE_S3_ACCESS_KEY` and `KAFSCALE_S3_SECRET_KEY` pair instead, the session token goes in `KAFSCALE_S3_SESSION_TOKEN`. The credentials expire, so a job has to sign new ones and update the Secret before they do. That job holds the parent token, so run it apart from the KafScale pods. When the Secret changes, the operator rolls the brokers and the LFS proxy onto the new values.

Before you rely on it:

- These credentials can still overwrite objects. Use them together with bucket locks.
- Brokers log a warning when they can't remove their startup probe object from `__health/`, and the LFS proxy can't clean up failed uploads. `kafscale-cli prune` needs other credentials.
- Brokers call `HeadBucket` at startup, and that isn't in Cloudflare's actions list. This setup wasn't part of the test run below, so restart a broker once to check it.

### Make topic data immutable with bucket locks

[R2 bucket locks](https://developers.cloudflare.com/r2/buckets/bucket-locks/) block overwrite and delete for objects under a prefix, for a set time or forever. New objects can still be written. A blocked request gets `409 ObjectLockedByBucketPolicy`, even when it also carries `If-None-Match`.

This fits how KafScale writes. Brokers never delete segments, retention runs through lifecycle rules (see [Retention and cleanup](#retention-and-cleanup)), every segment is written with `If-None-Match: *`, and its index is written once right after it.

1. Lock each topic you want immutable. Segments live under `<namespace>/<topic>/`, which is `kafscale/orders` in this guide:

   ```bash
   npx wrangler r2 bucket lock add kafscale-data lock-orders kafscale/orders --retention-days 30
   ```

   The prefix is a plain string match. It also covers `kafscale/orders@1/`, where a recreated `orders` topic writes, and any topic whose name starts with `orders`, such as `orders-dlq`.

2. Lock only the timestamped etcd snapshot files. They're named by UTC time, like `20261201140000.db`. With the setup in step 4, lock `etcd-snapshots/2`. From the next release the default location is `_kafscale/etcd-snapshots/<namespace>/<cluster>/`, so lock `_kafscale/etcd-snapshots/<namespace>/<cluster>/2`.

3. Add an [object lifecycle rule](https://developers.cloudflare.com/r2/buckets/object-lifecycles/) on each locked prefix that expires objects no earlier than the lock does. A lock beats a lifecycle rule, so nothing goes before the lock ends. Add a 1 day expiry on `__health/` for startup probe objects a broker couldn't remove.

While a lock holds, `kafscale-cli prune` fails on that prefix.

Don't lock these:

| Prefix | Why |
| --- | --- |
| The whole bucket, or `__health/` | Each broker writes a probe object twice at startup and expects `412` on the second write. A lock answers `409`, so the broker exits and keeps restarting. |
| All of `kafscale/` | It also covers the schema registry (`kafscale/@schemas/`) and large file storage (`kafscale/@lfs/`), which replace and delete objects. |
| The snapshot `health/` path | The operator's snapshot access check writes there. |
| `__r2_data_catalog/` | Catalog compaction rewrites and removes files there. |

## What was tested

KafScale v2.1.0 on kind (`kubeProxyMode: nftables`), 2 brokers, 2 proxy replicas, operator-managed etcd, one R2 bucket on the free tier. Tested on 2026-11-30.

| Check | Result |
| --- | --- |
| Broker startup conditional write check (`If-None-Match: *` twice, second write must get 412) | Passed on R2 |
| `If-Match` index replace with a wrong and a right ETag | 412, then success |
| Keyed records with kcat (idempotent, `acks=all`) and the Kafka console producer, 2 topics, partitions on both brokers | 2,200 records, SHA-256 of the sorted key and value lines matched after the round trip |
| Range reads (fetch from the middle of a segment) | Work |
| Delete one broker pod, then both | Partitions restored from R2. Offsets and checksums unchanged. Producing after the restart works |
| Consumer group commits, broker restarts, resume | Group resumed at the committed offsets. No duplicates or gaps |
| etcd snapshot to R2 and restore after deleting the etcd pod | Topics and group offsets restored from the snapshot in R2 |
| Topic delete and `kafscale-cli prune --force` | 144 segment and index objects removed from R2 |
| Broker S3 errors in the logs | None |

## Checksums

Current AWS SDKs add a CRC32 checksum to every upload by default (`aws-chunked` encoding with an `x-amz-checksum-crc32` trailer) and ask for checksums on downloads. Some S3-compatible stores reject that. R2 accepts it: the conditional puts, plain puts, gets and range gets all worked with the SDK defaults, so you don't need to change anything.

If a proxy or gateway in front of R2 rejects the checksum headers, the AWS SDK reads two environment variables. Add them to the same Secret so brokers pick them up:

```text
AWS_REQUEST_CHECKSUM_CALCULATION=when_required
AWS_RESPONSE_CHECKSUM_VALIDATION=when_required
```

## Latency

With the default `KAFSCALE_PRODUCE_SYNC_FLUSH=true`, a produce with `acks=1` or `acks=all` returns after its data is in R2. Latency then depends on how far the brokers are from the bucket. In the test, the cluster ran outside the bucket's region:

- One record with `acks=all`: about 290 to 420 ms (6 runs).
- `kafka-producer-perf-test` at 10 records per second, 200 byte records, 2 partitions, `acks=all`: p50 1,760 ms, p99 2,093 ms. Each partition flushes one request at a time, so separate small requests queue behind each other.

Run the brokers close to the bucket's location, and batch on the producer (`linger.ms`, `batch.size`) so one flush carries many records. See [Latency and batching](/latency/).

## Known limits

### Free tier and write count

From the [R2 pricing page](https://developers.cloudflare.com/r2/pricing/), the free tier each month is:

| | Free per month |
| --- | --- |
| Storage (Standard) | 10 GB-month |
| Class A operations | 1 million requests |
| Class B operations | 10 million requests |
| Egress | Free |

Above that, Standard storage costs $0.015 per GB-month, Class A $4.50 per million and Class B $0.36 per million. `DeleteObject` is free.

Class A includes `PutObject` and `ListObjects`, and a `PutObject` that gets `412 Precondition Failed` still counts. For KafScale that means:

- Every flush writes a segment and an index object, so 2 Class A operations per partition per flush.
- With sync flush, a producer that sends one request per second to one partition makes about 2 × 86,400 × 30 = 5.2 million writes a month. That's well over the free 1 million.
- Batch on the producer, or use fewer, busier partitions. `KAFSCALE_PRODUCE_SYNC_FLUSH=false` with a longer `KAFSCALE_FLUSH_INTERVAL_MS` cuts writes further, but records acknowledged since the last flush are lost if a broker stops. See the produce flush policy in [Operations](/operations/).
- Partition restore after a broker restart lists objects, which is Class A on R2.
- The operator's snapshot access check writes a small health object on each reconcile and doesn't remove it ([#463](https://github.com/KafScale/platform/issues/463)). Clear `etcd-snapshots/health/` from time to time until that's fixed.

### Retention and cleanup

- KafScale doesn't delete segments when `retention.ms` passes. Age-based cleanup is a bucket rule, the same as on S3. R2 has [object lifecycle rules](https://developers.cloudflare.com/r2/buckets/object-lifecycles/). Scope them to topic prefixes and don't let them remove segments that consumers still need.
- Deleting a topic keeps its data. `kafscale-cli prune` removes it, and works on R2 as tested above.

### Not available on R2

- Bucket versioning and public access block settings return `NotImplemented`. Leave `KAFSCALE_OPERATOR_ETCD_SNAPSHOT_PROTECT_BUCKET` off ([#465](https://github.com/KafScale/platform/issues/465)).
- KMS server-side encryption (`KAFSCALE_S3_KMS_ARN`) is an AWS feature. R2 encrypts objects at rest itself, so leave the setting empty.

## Related

- [Supported storage](/supported/): every S3-compatible backend and what it needs
- [Connect your S3](/s3-connection/)
- [Operations](/operations/): flush policy, etcd snapshots, `kafscale-cli prune`
- [How to work with Kafka tools and KafScale](/kafka-tools/)
