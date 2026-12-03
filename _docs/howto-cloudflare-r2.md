---
layout: doc
title: "How to run KafScale on Cloudflare R2"
description: "Run diskless Kafka on Cloudflare R2: 10 GB of storage free each month and no egress fees. Bucket, token, Secret, Helm values, etcd snapshots, Iceberg tables in R2 Data Catalog, SQL over HTTP from a Cloudflare Worker and Container, what was tested for KafScale v2.2.0, and the free tier limits."
permalink: /howto/cloudflare-r2/
nav_title: Cloudflare R2
nav_order: 400
nav_group: How-to
schema:
  "@type": HowTo
  name: "How to run KafScale on Cloudflare R2"
  about: "Cloudflare R2 as the object storage for KafScale, a Kafka-compatible streaming platform"
  totalTime: PT40M
  step:
    - {"@type": HowToStep, name: "Create an R2 bucket and an API token"}
    - {"@type": HowToStep, name: "Store the R2 keys in a Kubernetes Secret"}
    - {"@type": HowToStep, name: "Install KafScale with Helm and point the cluster at R2"}
    - {"@type": HowToStep, name: "Keep etcd snapshots in the same bucket"}
    - {"@type": HowToStep, name: "Produce, consume and check the bucket"}
    - {"@type": HowToStep, name: "Write topics to Iceberg tables in R2 Data Catalog"}
    - {"@type": HowToStep, name: "Query topics over HTTP from a Cloudflare Worker"}
---

# How to run KafScale on Cloudflare R2

Run Kafka yourself and keep the data on Cloudflare R2. R2's free tier gives you **10 GB-month of storage every month**, and R2 charges **nothing for egress** for any storage class (source: [Cloudflare R2 pricing](https://developers.cloudflare.com/r2/pricing/)). KafScale brokers are stateless and keep every record in object storage, so R2 is the whole storage bill. Consumers in another cloud, region or office read segments from R2 without transfer fees.

## Video

Build a planet scale data lake with KafScale on Cloudflare.

{% include youtube.html id="L26q8q1wZL8" title="Build a planet scale data lake with KafScale on Cloudflare" %}

## Stream your backend data straight to the apps you run on Cloudflare

KafScale can feed the apps you already run on Cloudflare. The records live in R2, and a small consumer you run is the link: it reads a topic and writes an index, the latest state or embeddings to [R2](https://developers.cloudflare.com/r2/), [Workers KV](https://developers.cloudflare.com/kv/) or [Vectorize](https://developers.cloudflare.com/vectorize/). A [Worker](https://developers.cloudflare.com/workers/) or a [Pages](https://developers.cloudflare.com/pages/) app then serves that data at the edge. Workers cannot speak the Kafka protocol directly, so they cannot consume from the KafScale proxy themselves. They can query the same records in R2: [step 7](#7-query-topics-over-http-from-a-cloudflare-worker) runs the SQL processor as a Cloudflare Container and returns counts over HTTP.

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
- KafScale v2.2.0 or later.

Every step below is copy and paste. Replace `<ACCOUNT_ID>`, the bucket name and the keys with your own. Keys always go in files and Secrets, never on a command line.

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

Install the operator and the proxy. Save this as `values-r2.yaml`. An empty `etcdEndpoints` lets the operator run etcd for you:

```yaml
operator:
  etcdEndpoints: [""]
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
git clone --branch v2.2.0 --depth 1 https://github.com/KafScale/platform.git kafscale
helm upgrade --install kafscale kafscale/deploy/helm/kafscale \
  -n kafscale -f values-r2.yaml
```

The chart's `appVersion` is `v2.2.0`, so the operator, brokers and proxies run the `ghcr.io/kafscale/kafscale-*:v2.2.0` images. The Iceberg processor chart in step 6 uses the same tag.

Then create the cluster. Save this as `cluster-r2.yaml`. The R2 part is the `s3` block:

```yaml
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

```text
S3Credentials=True SecretKeysFound
EtcdSnapshotAccess=True SnapshotAccessOK
EtcdSnapshot=False SnapshotNeverSucceeded
EtcdMaintenance=True MaintenanceScheduled
EtcdAvailable=True EtcdReady
Ready=True Ready
```

`S3Credentials=True` and `Ready=True` mean the brokers started. `EtcdSnapshot` turns `True` after the first snapshot, see step 4. A broker only starts listening after its conditional write check against R2 succeeds.

### Settings R2 needs

The cluster YAML in step 3 already has these fields. This is the R2 set in one place:

```yaml
spec:
  s3:
    # For an EU jurisdiction bucket, use the EU endpoint Cloudflare shows for the bucket.
    endpoint: https://<ACCOUNT_ID>.r2.cloudflarestorage.com
    region: auto          # R2 ignores the region, but the AWS SDK needs one.
    bucket: <your-bucket> # Must exist.
    credentialsSecretRef: kafscale-s3
    # Secret keys: AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY
    # Path-style addressing is on. The operator sets KAFSCALE_S3_PATH_STYLE=true
    # whenever endpoint is set. Nothing to configure.
```

AWS SDK checksums stay at the default. R2 accepts the SDK's default CRC32 checksums. See [Checksums](#checksums).

Running the broker outside Kubernetes uses the same values as environment variables: `KAFSCALE_S3_ENDPOINT`, `KAFSCALE_S3_REGION=auto`, `KAFSCALE_S3_BUCKET` and `KAFSCALE_S3_PATH_STYLE=true`.

## 4. Keep etcd snapshots in the same bucket

With operator-managed etcd, the operator backs up etcd every hour. By default the snapshots go to the cluster's own bucket, `spec.s3.bucket`, under `_kafscale/etcd-snapshots/<namespace>/<cluster>/`. The snapshot jobs reuse `spec.s3.endpoint` and the `kafscale-s3` Secret, so the bucket-scoped token from step 1 is all they need. For the cluster above, that's `_kafscale/etcd-snapshots/kafscale/kafscale/` in `kafscale-data`.

Only change this if you want the snapshots somewhere else. The chart has values for it:

```yaml
operator:
  etcdSnapshot:
    prefix: backups/etcd
```

- `prefix` is a base prefix. The operator always adds `<namespace>/<cluster>`, so the example writes to `backups/etcd/kafscale/kafscale/`.
- `bucket` sets a separate snapshot bucket. The token then needs access to that bucket too. Leave `createBucket` off unless the token is allowed to create buckets.
- `protectBucket` has no effect on R2. R2 doesn't implement bucket versioning or the public access block, so the snapshot job logs that and continues.

Run a snapshot once to check:

```bash
kubectl -n kafscale create job snap-check --from=cronjob/kafscale-etcd-snapshot
kubectl -n kafscale logs job/snap-check --all-containers | tail -3
aws s3 ls s3://kafscale-data/_kafscale/etcd-snapshots/kafscale/kafscale/ \
  --endpoint-url https://<ACCOUNT_ID>.r2.cloudflarestorage.com
```

The job log ends with the two uploads, and the listing shows the snapshot and its checksum:

```text
upload: ../snapshots/etcd-snapshot.db to s3://kafscale-data/_kafscale/etcd-snapshots/kafscale/kafscale/20261202200810.db
upload: ../snapshots/etcd-snapshot.db.sha256 to s3://kafscale-data/_kafscale/etcd-snapshots/kafscale/kafscale/20261202200810.db.sha256
```

```text
2026-12-02 21:08:11         94 20261202200810.db.sha256
2026-12-02 21:08:11      24608 20261202200810.db
```

After that, the cluster reports `EtcdSnapshot=True SnapshotHealthy`.

The `aws` commands in this guide read your R2 keys from a profile or from the `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` environment variables. Set `AWS_DEFAULT_REGION=auto` too. Load them from a file only you can read. Don't type them on the command line.

## 5. Produce, consume and check the bucket

Create the topic and produce six JSON orders, one `key:value` per line. Step 6 turns them into an Iceberg table, so every value is a JSON object with the mapped columns:

```bash
export BOOTSTRAP=kafka.example.com:9092
kafka-topics.sh --bootstrap-server $BOOTSTRAP --create --topic orders --partitions 4 --replication-factor 1
cat > orders.jsonl <<'EOF'
1:{"order_id":1,"status":"paid","amount":19.99,"region":"eu"}
2:{"order_id":2,"status":"paid","amount":5.50,"region":"us"}
3:{"order_id":3,"status":"shipped","amount":42.00,"region":"eu"}
4:{"order_id":4,"status":"paid","amount":12.25,"region":"apac"}
5:{"order_id":5,"status":"cancelled","amount":7.00,"region":"us"}
6:{"order_id":6,"status":"shipped","amount":30.10,"region":"eu"}
EOF
kcat -b $BOOTSTRAP -P -t orders -K: -X acks=all < orders.jsonl
kcat -b $BOOTSTRAP -C -t orders -o beginning -e -q -f '%k:%s\n'
```

```text
4:{"order_id":4,"status":"paid","amount":12.25,"region":"apac"}
6:{"order_id":6,"status":"shipped","amount":30.10,"region":"eu"}
2:{"order_id":2,"status":"paid","amount":5.50,"region":"us"}
5:{"order_id":5,"status":"cancelled","amount":7.00,"region":"us"}
1:{"order_id":1,"status":"paid","amount":19.99,"region":"eu"}
3:{"order_id":3,"status":"shipped","amount":42.00,"region":"eu"}
```

The consumer reads partition by partition, so the order differs from the file.

`--partitions` and `--replication-factor` are optional. Without them the topic gets `KAFSCALE_AUTO_CREATE_PARTITIONS` partitions (1 if unset or not positive) and replication factor 1.

The segments show up in R2 under `<namespace>/<topic>/<partition>/`:

```bash
aws s3 ls s3://kafscale-data/kafscale/orders/ --recursive \
  --endpoint-url https://<ACCOUNT_ID>.r2.cloudflarestorage.com
```

```text
2026-12-02 21:16:10         68 kafscale/orders/0/segment-00000000000000000000.index
2026-12-02 21:16:10        250 kafscale/orders/0/segment-00000000000000000000.kfs
2026-12-02 21:16:11         68 kafscale/orders/1/segment-00000000000000000000.index
2026-12-02 21:16:11        176 kafscale/orders/1/segment-00000000000000000000.kfs
2026-12-02 21:16:11         68 kafscale/orders/2/segment-00000000000000000000.index
2026-12-02 21:16:11        181 kafscale/orders/2/segment-00000000000000000000.kfs
2026-12-02 21:16:10         68 kafscale/orders/3/segment-00000000000000000000.index
2026-12-02 21:16:09        248 kafscale/orders/3/segment-00000000000000000000.kfs
```

Each flush writes one `.kfs` segment and its `.index`.

For other tools, see [How to work with Kafka tools and KafScale](/kafka-tools/).

## 6. Write topics to Iceberg tables in R2 Data Catalog

The KafScale Iceberg processor reads segments from the bucket and writes Iceberg tables into [R2 Data Catalog](https://developers.cloudflare.com/basin-catalog/) (now called Basin Catalog), the Iceberg REST catalog built into the bucket. DuckDB, Spark, Trino or any other Iceberg engine can then query the tables.

1. Turn on the catalog for the bucket and note the **Warehouse** and **Catalog URI** it prints:

   ```bash
   npx wrangler basin catalog enable kafscale-data
   ```

   The warehouse is `<ACCOUNT_ID>_kafscale-data` and the URI is `https://catalog.cloudflarestorage.com/<ACCOUNT_ID>/kafscale-data`.

2. Create an R2 API token with **Admin Read & Write** for the processor only, and note its **Token value**. Store it in its own Secret:

   ```bash
   umask 077
   read -rs -p "Catalog token: " TOKEN; echo
   printf '%s' "$TOKEN" > r2-catalog-token
   unset TOKEN
   kubectl -n kafscale create secret generic r2-catalog --from-file=token=r2-catalog-token
   rm r2-catalog-token
   ```

3. Install the processor with a values file, `iceberg-r2.yaml`:

   ```yaml
   replicaCount: 2
   s3:
     credentialsSecretRef: kafscale-s3
   catalogToken:
     secretName: r2-catalog
     secretKey: token
   config:
     s3:
       bucket: kafscale-data
       namespace: kafscale
       endpoint: https://<ACCOUNT_ID>.r2.cloudflarestorage.com
       region: auto
     iceberg:
       catalog:
         type: rest
         uri: https://catalog.cloudflarestorage.com/<ACCOUNT_ID>/kafscale-data
         manages_locations: true
       warehouse: <ACCOUNT_ID>_kafscale-data
     etcd:
       endpoints:
         - http://kafscale-etcd-client.kafscale.svc.cluster.local:2379
     mappings:
       - topic: orders
         table: kafscale.orders
         mode: append
         create_table_if_missing: true
         schema:
           columns:
             - {name: order_id, type: long, required: true}
             - {name: status, type: string}
             - {name: amount, type: double}
             - {name: region, type: string}
   ```

   ```bash
   helm upgrade --install iceberg-processor \
     kafscale/addons/processors/iceberg-processor/deploy/helm/iceberg-processor \
     -n kafscale -f iceberg-r2.yaml
   ```

What the R2 settings do:

- `iceberg.catalog.manages_locations: true` is required on R2. The processor then creates tables without a location and never sets `write.data.path` or `write.metadata.path`. R2 picks the location under `__r2_data_catalog/` and rejects both settings otherwise.
- `iceberg.warehouse` is the warehouse name, not an S3 path.
- `catalogToken.secretName` and `catalogToken.secretKey` load the token into `KAFSCALE_ICEBERG_CATALOG_TOKEN`, which wins over `iceberg.catalog.token`. Leave `iceberg.catalog.token` empty so the token stays out of the ConfigMap.
- `s3.credentialsSecretRef` gives the processor the bucket keys from step 2 to read segments. For the table files, the catalog hands out S3 credentials with each table, so the processor needs no other keys.
- `schema.registry.base_url` is empty by default. This guide lists the `columns`, so it needs no schema registry. A mapping without `columns` needs one.
- Topics without a mapping are skipped with one log line.
- Replicas share the partitions through leases. When two replicas commit to the same table at once, R2 answers with HTTP 409. The processor reloads the table and retries up to 5 times, then retries the batch from the committed offset on the next poll. Every row carries a `record_id` of `<topic>:<partition>:<offset>`.
- The chart restarts the pods when you change `config` or rotate a Secret it uses.
- Don't put a lifecycle or lock rule on `__r2_data_catalog/`. The catalog manages those files.

Query the table with DuckDB and a read-only token (Admin Read only) in `R2_CATALOG_TOKEN`:

```sql
INSTALL iceberg; LOAD iceberg;
CREATE SECRET r2 (TYPE iceberg, TOKEN getenv('R2_CATALOG_TOKEN'));
ATTACH '<ACCOUNT_ID>_kafscale-data' AS lake (TYPE iceberg, URI 'https://catalog.cloudflarestorage.com/<ACCOUNT_ID>/kafscale-data', SECRET r2);
SELECT status, count(*) AS orders, round(sum(amount), 2) AS total FROM lake.kafscale.orders GROUP BY ALL;
```

```text
┌───────────┬────────┬────────┐
│  status   │ orders │ total  │
│  varchar  │ int64  │ double │
├───────────┼────────┼────────┤
│ paid      │      3 │  37.74 │
│ cancelled │      1 │    7.0 │
│ shipped   │      2 │   72.1 │
└───────────┴────────┴────────┘
```

Keep values that are not JSON, or that miss a `required` column, out of a mapped topic. Such a record is still written, with empty columns, and a required `long` column shows `0` (see [issue #492](https://github.com/KafScale/platform/issues/492)).

DuckDB needs no S3 keys. It reads the table files with the credentials the catalog hands out.

## 7. Query topics over HTTP from a Cloudflare Worker

A Worker cannot speak the Kafka protocol, but it can run the [KafScale SQL processor](/processors/sql/) as a [Cloudflare Container](https://developers.cloudflare.com/containers/) and query the same R2 bucket over HTTP. The container lists topics with S3 discovery, so it does not need etcd or a path to the brokers.

Cloudflare Containers need the [Workers Paid](https://developers.cloudflare.com/workers/platform/pricing/) plan, which is $5 per month.

You need Node.js and Docker. Sign in to Wrangler with `npx wrangler login`, or load a Cloudflare API token with Workers and Containers edit from a file only you can read:

```bash
set -a; . ./cf.env; set +a
```

Use the R2 access key from step 1. Object Read only is enough, because this path only reads the bucket. Recreate the key file if you removed it in step 2, and add the endpoint:

```bash
umask 077
cat > r2.env <<'ENV'
AWS_ACCESS_KEY_ID=<access key id>
AWS_SECRET_ACCESS_KEY=<secret access key>
R2_ENDPOINT=https://<ACCOUNT_ID>.r2.cloudflarestorage.com
ENV
```

Fill in the values with an editor. Do not put them on a command line.

### 7.1 Start from the Containers template

```bash
npm create cloudflare@latest -- kafscale-demo-sql --template=cloudflare/templates/containers-template
cd kafscale-demo-sql
```

Delete `container_src/` and `Dockerfile`. You do not build a container from this template. You push the KafScale SQL processor image instead.

### 7.2 Build the SQL processor image and push it

In the `kafscale` checkout from step 3:

```bash
cd addons/processors/sql-processor
docker build --platform linux/amd64 -t kafscale-demo-sql:v2.2.0 .
```

Then, from the Worker project, push that image to the Cloudflare registry. `<ACCOUNT_ID>` is the host part of your R2 endpoint:

```bash
export CLOUDFLARE_ACCOUNT_ID=<ACCOUNT_ID>
npx wrangler containers push kafscale-demo-sql:v2.2.0
```

The push prints a digest. Pin that digest in the next step. A v2.2.0 QA run printed this (the local tag on that run was a commit id, not `v2.2.0`):

```text
mainb5324d2: digest: sha256:0bd0bf527f61dd8c1d54f9c6840fa96d74f2aff676918c971d40470108633a28 size: 856
Pushed image: registry.cloudflare.com/<ACCOUNT_ID>/kafscale-demo-sql:mainb5324d2
```

### 7.3 Point the Worker at the image

Replace `wrangler.jsonc` with this, using your account id, the digest from the push, and your bucket name:

```jsonc
{
  "$schema": "node_modules/wrangler/config-schema.json",
  "name": "kafscale-demo-sql",
  "main": "src/index.ts",
  "compatibility_date": "2025-10-08",
  "compatibility_flags": ["nodejs_compat"],
  "observability": { "enabled": true },
  "vars": {
    "KAFSQL_S3_BUCKET": "kafscale-data",
    "KAFSQL_S3_NAMESPACE": "kafscale"
  },
  "containers": [
    {
      "class_name": "KafsqlContainer",
      "scheduling_policy": "durable_object",
      "images": {
        "base": { "image": "registry.cloudflare.com/<ACCOUNT_ID>/kafscale-demo-sql@sha256:<DIGEST>" }
      }
    }
  ],
  "durable_objects": {
    "bindings": [{ "class_name": "KafsqlContainer", "name": "KAFSQL" }]
  },
  "exports": {
    "KafsqlContainer": { "type": "durable-object", "storage": "sqlite" }
  }
}
```

### 7.4 Replace the Worker source

Replace `src/index.ts` with the file below. On the first request it starts a `standard-1` container with `KAFSQL_METADATA_DISCOVERY=s3` and password auth, waits until metrics on port 9090 are up, then runs fixed SQL over the Postgres protocol on port 5432 and returns JSON. The routes accept only valid topic names. They do not run SQL from the URL.

The container is started with:

```ts
container.start({
  image: container.images.base,
  instance: "standard-1",
  enableInternet: true,
  env: {
    KAFSQL_S3_BUCKET: this.env.KAFSQL_S3_BUCKET,
    KAFSQL_S3_NAMESPACE: this.env.KAFSQL_S3_NAMESPACE,
    KAFSQL_S3_ENDPOINT: this.env.R2_ENDPOINT,
    KAFSQL_S3_REGION: "auto",
    KAFSQL_S3_PATH_STYLE: "true",
    KAFSQL_METADATA_DISCOVERY: "s3",
    KAFSQL_SERVER_AUTH_USERNAME: "kafsql",
    KAFSQL_SERVER_AUTH_PASSWORD: this.env.KAFSQL_PASSWORD,
    KAFSQL_DISCOVERY_CACHE_TTL_SECONDS: "2",
    KAFSQL_RESULT_CACHE_TTL_SECONDS: "1",
    AWS_ACCESS_KEY_ID: this.env.AWS_ACCESS_KEY_ID,
    AWS_SECRET_ACCESS_KEY: this.env.AWS_SECRET_ACCESS_KEY,
  },
});
```

`enableInternet` is on so the container can reach R2. The SQL processor reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the environment, and it listens on `:5432` with metrics on `:9090` by default.

Full `src/index.ts`:

```ts
import { DurableObject } from "cloudflare:workers";
import { Hono } from "hono";

const PG_PORT = 5432;
const METRICS_PORT = 9090;
const INACTIVITY_TIMEOUT_MS = 10 * 60 * 1000;
const TOPIC_RE = /^[A-Za-z0-9._-]{1,249}$/;

type Rows = { columns: string[]; rows: (string | null)[][] };

class PgError extends Error {}

function decodeBytea(v: string | null): string | null {
	if (!v || !v.startsWith("\\x")) return v;
	const hex = v.slice(2);
	const bytes = new Uint8Array(hex.length / 2);
	for (let i = 0; i < bytes.length; i++) bytes[i] = parseInt(hex.substr(i * 2, 2), 16);
	return new TextDecoder().decode(bytes);
}

class PgConn {
	private reader: ReadableStreamDefaultReader<Uint8Array>;
	private writer: WritableStreamDefaultWriter<Uint8Array>;
	private buf = new Uint8Array(0);
	private enc = new TextEncoder();
	private dec = new TextDecoder();

	constructor(private socket: Socket) {
		this.reader = socket.readable.getReader();
		this.writer = socket.writable.getWriter();
	}

	private async fill(n: number): Promise<void> {
		while (this.buf.length < n) {
			const { value, done } = await this.reader.read();
			if (done) throw new PgError("connection closed by server");
			const next = new Uint8Array(this.buf.length + value.length);
			next.set(this.buf);
			next.set(value, this.buf.length);
			this.buf = next;
		}
	}

	private async readMessage(): Promise<{ type: string; body: Uint8Array }> {
		await this.fill(5);
		const type = String.fromCharCode(this.buf[0]);
		const len = new DataView(this.buf.buffer, this.buf.byteOffset + 1, 4).getInt32(0);
		await this.fill(1 + len);
		const body = this.buf.slice(5, 1 + len);
		this.buf = this.buf.slice(1 + len);
		return { type, body };
	}

	private frame(type: string | null, payload: Uint8Array): Uint8Array {
		const head = type ? 5 : 4;
		const out = new Uint8Array(head + payload.length);
		const dv = new DataView(out.buffer);
		if (type) out[0] = type.charCodeAt(0);
		dv.setInt32(type ? 1 : 0, 4 + payload.length);
		out.set(payload, head);
		return out;
	}

	private cstr(s: string): Uint8Array {
		const b = this.enc.encode(s);
		const out = new Uint8Array(b.length + 1);
		out.set(b);
		return out;
	}

	private errorText(body: Uint8Array): string {
		let i = 0;
		const fields: Record<string, string> = {};
		while (i < body.length && body[i] !== 0) {
			const code = String.fromCharCode(body[i]);
			let j = i + 1;
			while (body[j] !== 0) j++;
			fields[code] = this.dec.decode(body.slice(i + 1, j));
			i = j + 1;
		}
		return `${fields["S"] ?? "ERROR"} ${fields["C"] ?? ""} ${fields["M"] ?? ""}`.trim();
	}

	async startup(user: string, password: string): Promise<void> {
		const params = [...this.cstr("user"), ...this.cstr(user), ...this.cstr("database"), ...this.cstr("kfs"), 0];
		const payload = new Uint8Array(4 + params.length);
		new DataView(payload.buffer).setInt32(0, 196608);
		payload.set(params, 4);
		await this.writer.write(this.frame(null, payload));
		for (;;) {
			const m = await this.readMessage();
			if (m.type === "R") {
				const code = new DataView(m.body.buffer, m.body.byteOffset, 4).getInt32(0);
				if (code === 3) await this.writer.write(this.frame("p", this.cstr(password)));
				else if (code !== 0) throw new PgError(`unsupported auth method ${code}`);
			} else if (m.type === "E") {
				throw new PgError(this.errorText(m.body));
			} else if (m.type === "Z") {
				return;
			}
		}
	}

	async query(sql: string): Promise<Rows> {
		await this.writer.write(this.frame("Q", this.cstr(sql)));
		const result: Rows = { columns: [], rows: [] };
		let err: string | null = null;
		for (;;) {
			const m = await this.readMessage();
			const dv = new DataView(m.body.buffer, m.body.byteOffset, m.body.length);
			if (m.type === "T") {
				const n = dv.getInt16(0);
				let p = 2;
				result.columns = [];
				for (let i = 0; i < n; i++) {
					let e = p;
					while (m.body[e] !== 0) e++;
					result.columns.push(this.dec.decode(m.body.slice(p, e)));
					p = e + 1 + 18;
				}
			} else if (m.type === "D") {
				const n = dv.getInt16(0);
				let p = 2;
				const row: (string | null)[] = [];
				for (let i = 0; i < n; i++) {
					const len = dv.getInt32(p);
					p += 4;
					if (len < 0) row.push(null);
					else {
						row.push(this.dec.decode(m.body.slice(p, p + len)));
						p += len;
					}
				}
				result.rows.push(row);
			} else if (m.type === "E") {
				err = this.errorText(m.body);
			} else if (m.type === "Z") {
				if (err) throw new PgError(err);
				return result;
			}
		}
	}

	async close(): Promise<void> {
		try {
			await this.writer.write(this.frame("X", new Uint8Array(0)));
		} catch {}
		try {
			await this.socket.close();
		} catch {}
	}
}

export class KafsqlContainer extends DurableObject<Env> {
	private starting: Promise<void> | undefined;

	constructor(ctx: DurableObjectState, env: Env) {
		super(ctx, env);
		const container = ctx.container;
		if (container?.running) {
			void ctx.blockConcurrencyWhile(() => container.setInactivityTimeout(INACTIVITY_TIMEOUT_MS));
		}
	}

	private async ensureStarted(): Promise<void> {
		const container = this.ctx.container!;
		if (!container.running) {
			container.start({
				image: container.images.base,
				instance: "standard-1",
				enableInternet: true,
				env: {
					KAFSQL_S3_BUCKET: this.env.KAFSQL_S3_BUCKET,
					KAFSQL_S3_NAMESPACE: this.env.KAFSQL_S3_NAMESPACE,
					KAFSQL_S3_ENDPOINT: this.env.R2_ENDPOINT,
					KAFSQL_S3_REGION: "auto",
					KAFSQL_S3_PATH_STYLE: "true",
					KAFSQL_METADATA_DISCOVERY: "s3",
					KAFSQL_SERVER_AUTH_USERNAME: "kafsql",
					KAFSQL_SERVER_AUTH_PASSWORD: this.env.KAFSQL_PASSWORD,
					KAFSQL_DISCOVERY_CACHE_TTL_SECONDS: "2",
					KAFSQL_RESULT_CACHE_TTL_SECONDS: "1",
					AWS_ACCESS_KEY_ID: this.env.AWS_ACCESS_KEY_ID,
					AWS_SECRET_ACCESS_KEY: this.env.AWS_SECRET_ACCESS_KEY,
				},
			});
			this.ctx.waitUntil(container.monitor().catch((e: unknown) => console.error("container exited", e)));
		}
		await container.setInactivityTimeout(INACTIVITY_TIMEOUT_MS);
		const metrics = container.getTcpPort(METRICS_PORT);
		for (let attempt = 0; attempt < 150; attempt++) {
			try {
				const r = await metrics.fetch("http://container/metrics", { signal: AbortSignal.timeout(1000) });
				await r.body?.cancel();
				if (r.ok) return;
			} catch {}
			await scheduler.wait(200);
		}
		throw new Error("KAFSQL did not become ready");
	}

	private async withConn<T>(fn: (c: PgConn) => Promise<T>): Promise<T> {
		this.starting ??= this.ensureStarted().finally(() => {
			this.starting = undefined;
		});
		await this.starting;
		const socket = this.ctx.container!.getTcpPort(PG_PORT).connect(`container:${PG_PORT}`);
		await socket.opened;
		const conn = new PgConn(socket);
		try {
			await conn.startup("kafsql", this.env.KAFSQL_PASSWORD);
			return await fn(conn);
		} finally {
			await conn.close();
		}
	}

	async counts(window: string): Promise<Record<string, unknown>> {
		const started = Date.now();
		return this.withConn(async (c) => {
			const topics = (await c.query("SHOW TOPICS;")).rows.map((r) => r[0] as string).filter((t) => TOPIC_RE.test(t));
			const counts: Record<string, number> = {};
			let total = 0;
			for (const t of topics.sort()) {
				const r = await c.query(`SELECT count(*) FROM ${t} LAST ${window};`);
				const n = Number(r.rows[0]?.[0] ?? 0);
				counts[t] = n;
				total += n;
			}
			return { source: "KAFSQL on Cloudflare Containers, reading R2", window, topics: counts, total, query_ms: Date.now() - started, at: new Date().toISOString() };
		});
	}

	async count(topic: string, window: string): Promise<Record<string, unknown>> {
		const started = Date.now();
		return this.withConn(async (c) => {
			const r = await c.query(`SELECT count(*) FROM ${topic} LAST ${window};`);
			return { topic, window, count: Number(r.rows[0]?.[0] ?? 0), query_ms: Date.now() - started, at: new Date().toISOString() };
		});
	}

	async partitions(topic: string, window: string): Promise<Record<string, unknown>> {
		return this.withConn(async (c) => {
			const r = await c.query(`SELECT _partition, count(*) AS records, max(_offset) AS max_offset FROM ${topic} LAST ${window} GROUP BY _partition;`);
			return { topic, window, columns: r.columns, rows: r.rows };
		});
	}

	async tail(topic: string, n: number): Promise<Record<string, unknown>> {
		return this.withConn(async (c) => {
			const r = await c.query(`SELECT _partition, _offset, _ts, _key, _value FROM ${topic} TAIL ${n};`);
			return { topic, columns: r.columns, rows: r.rows.map((row) => row.map(decodeBytea)) };
		});
	}
}

const app = new Hono<{ Bindings: Env }>();
const sql = (env: Env) => env.KAFSQL.getByName("kafsql");
const windowOf = (w: string | undefined) => (w && /^[0-9]{1,4}[smhd]$/.test(w) ? w : "24h");

app.get("/", (c) =>
	c.text(
		"KafScale demo: SQL over R2 from a Cloudflare Container\n" +
			"GET /counts            record count per topic\n" +
			"GET /count/:topic      record count for one topic\n" +
			"GET /partitions/:topic count and max offset per partition\n" +
			"GET /tail/:topic       last 5 records\n",
	),
);

app.get("/counts", async (c) => c.json(await sql(c.env).counts(windowOf(c.req.query("window")))));

app.get("/count/:topic", async (c) => {
	const topic = c.req.param("topic");
	if (!TOPIC_RE.test(topic)) return c.json({ error: "invalid topic name" }, 400);
	return c.json(await sql(c.env).count(topic, windowOf(c.req.query("window"))));
});

app.get("/partitions/:topic", async (c) => {
	const topic = c.req.param("topic");
	if (!TOPIC_RE.test(topic)) return c.json({ error: "invalid topic name" }, 400);
	return c.json(await sql(c.env).partitions(topic, windowOf(c.req.query("window"))));
});

app.get("/tail/:topic", async (c) => {
	const topic = c.req.param("topic");
	if (!TOPIC_RE.test(topic)) return c.json({ error: "invalid topic name" }, 400);
	return c.json(await sql(c.env).tail(topic, 5));
});

app.onError((error, c) => {
	console.error("request failed:", error);
	return c.json({ error: error instanceof PgError ? error.message : "query failed, check the Worker logs" }, 502);
});

export default app;
```

### 7.5 Deploy with a secrets file

The secrets file holds the R2 keys, the R2 endpoint and a generated SQL password. It is built from `r2.env`, so nothing is typed on the command line:

```bash
( set -a; . ./r2.env; set +a; umask 077
  python3 -c 'import json,os,secrets; json.dump({"R2_ENDPOINT":os.environ["R2_ENDPOINT"],"AWS_ACCESS_KEY_ID":os.environ["AWS_ACCESS_KEY_ID"],"AWS_SECRET_ACCESS_KEY":os.environ["AWS_SECRET_ACCESS_KEY"],"KAFSQL_PASSWORD":secrets.token_hex(16)},open("worker-secrets.json","w"))' )
npx wrangler deploy --secrets-file worker-secrets.json
rm worker-secrets.json
```

```text
├ Preparing base for Cloudflare Containers
│   registry.cloudflare.com/<ACCOUNT_ID>/kafscale-demo-sql@sha256:0bd0bf527f61dd8c1d54f9c6840fa96d74f2aff676918c971d40470108633a28
│
├ base is ready to run
│   registry.cloudflare.com/<ACCOUNT_ID>/kafscale-demo-sql@sha256:0bd0bf527f61dd8c1d54f9c6840fa96d74f2aff676918c971d40470108633a28
│
Total Upload: 87.52 KiB / gzip: 21.74 KiB
Durable Object exports reconciliation:
  Created: KafsqlContainer
Worker Startup Time: 3 ms
Your Worker has access to the following bindings:
Binding                                             Resource
env.KAFSQL (KafsqlContainer)                        Durable Object
env.KAFSQL_S3_BUCKET ("kafscale-r2-test")           Environment Variable
env.KAFSQL_S3_NAMESPACE ("kafscale")                Environment Variable
env.R2_ENDPOINT ("(hidden)")                        Environment Variable
env.AWS_ACCESS_KEY_ID ("(hidden)")                  Environment Variable
env.AWS_SECRET_ACCESS_KEY ("(hidden)")              Environment Variable
env.KAFSQL_PASSWORD ("(hidden)")                    Environment Variable
The following containers are available:
- KafsqlContainer (durable_object)
Uploaded kafscale-demo-sql (14.64 sec)
Deployed kafscale-demo-sql triggers (0.82 sec)
  https://kafscale-demo-sql.<your-subdomain>.workers.dev
Current Version ID: 7cac4e6e-850c-400f-bae1-549250392490
```

The QA run used bucket `kafscale-r2-test`. Your deploy will show the bucket name you set in `wrangler.jsonc`.

### 7.6 Query the topics over HTTP

The first request after a deploy starts the container and takes a few seconds. On v2.2.0, counting a 3000-record topic through the Worker took about 5.6 s. Smaller topics, after the first query, took about 0.5 to 1.2 s.

Use the Worker URL from the deploy output. The six-record `orders` topic from step 5 will return a count of 6. The output below is from the 3000-record v2.2.0 run.

```bash
export WORKER_URL=https://kafscale-demo-sql.<your-subdomain>.workers.dev
curl -s "$WORKER_URL/"
```

```text
KafScale demo: SQL over R2 from a Cloudflare Container
GET /counts            record count per topic
GET /count/:topic      record count for one topic
GET /partitions/:topic count and max offset per partition
GET /tail/:topic       last 5 records
```

```bash
curl -s "$WORKER_URL/count/orders"
```

A 3000-record topic on that run, for example `kcatkill`, looked like this:

```json
{"topic":"kcatkill","window":"24h","count":3000,"query_ms":5617,"at":"2026-12-02T13:01:09.301Z"}
```

A smaller topic on the same run:

```json
{"topic":"smoke","window":"24h","count":1000,"query_ms":490,"at":"2026-12-02T13:01:15.649Z"}
```

```bash
curl -s "$WORKER_URL/counts"
curl -s "$WORKER_URL/partitions/orders"
curl -s "$WORKER_URL/tail/orders"
```

From the same 3000-record run, partitions and one tailed row for `liveorders`:

```bash
curl -s "$WORKER_URL/partitions/liveorders" | jq -c .rows
```

```text
[["0","757","756"],["1","762","761"],["2","751","750"],["3","730","729"]]
```

```bash
curl -s "$WORKER_URL/tail/liveorders" | jq -c '.rows[0]'
```

```text
["3","725","2026-12-02 08:40:09.823","o2982","{\"order_id\":2982,\"status\":\"new\",\"amount\":603.50,\"region\":\"eu\"}"]
```

### 7.7 Tear down the demo Worker

Delete only the demo Worker `kafscale-demo-sql`, its container application and its registry image. Do not delete other Workers in the account.

```bash
npx wrangler delete kafscale-demo-sql
npx wrangler containers images delete kafscale-demo-sql:v2.2.0
```

On the QA run, `wrangler delete` stopped on an unrelated permission check, and `wrangler containers delete` did not accept the id from `wrangler containers list`. These API calls did work. The token goes in a header file, so it never appears on the command line. Only delete a container application whose name starts with `kafscale-demo-sql`:

```bash
( set -a; . ./cf.env; set +a; umask 077; printf 'Authorization: Bearer %s\n' "$CLOUDFLARE_API_TOKEN" > cf.hdr )
API=https://api.cloudflare.com/client/v4/accounts/<ACCOUNT_ID>
curl -s -X DELETE -H @cf.hdr "$API/workers/scripts/kafscale-demo-sql?force=true"
curl -s -H @cf.hdr "$API/containers/applications" | jq -c '[.result[] | {id, name}]'
curl -s -X DELETE -H @cf.hdr "$API/containers/applications/<CONTAINER_APP_ID>"
npx wrangler containers images delete kafscale-demo-sql:v2.2.0
rm cf.hdr
```

```text
[{"id":"<CONTAINER_APP_ID>","name":"kafscale-demo-sql-kafsqlcontainer"}]
{"success":true,"errors":[]}
```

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
- **Iceberg processor writing to R2 Data Catalog (now Basin Catalog):** its own Admin Read & Write token in its own Secret, as in [step 6](#6-write-topics-to-iceberg-tables-in-r2-data-catalog). Cloudflare's [catalog guide](https://developers.cloudflare.com/basin-catalog/manage-catalogs/#authenticate-your-iceberg-engine) needs it to create tables and commit. The catalog hands out S3 credentials for the table files based on this token, so treat it like a key to the whole bucket. Brokers and readers never get it.
- **Readers such as DuckDB or a dashboard:** read-only catalog access plus object read on the bucket. That's Admin Read only in the dashboard, or Workers R2 Data Catalog Read with Workers R2 Storage Bucket Item Read when you create the token through the API.
- **SQL processor in a Cloudflare Worker (step 7):** Object Read only on the bucket is enough. You can use the token from step 1, or a tighter Object Read only token. Put the keys and the R2 endpoint in a Wrangler secrets file, never on the command line.

Anyone holding an Admin Read & Write token can remove a lock rule. Never give one to brokers or readers, and give the Iceberg processor its own token. Keep every token in a Kubernetes Secret created from a file, as in step 2, or in a Wrangler secrets file, as in step 7, and never put one on a command line or in `helm --set`.

### Stricter: temporary credentials without delete

R2 can derive [temporary credentials](https://developers.cloudflare.com/r2/api/s3/temporary-credentials/) from a parent token. When you sign them yourself, you can pass an `actions` list and leave out `DeleteObject` and `DeleteObjects`. Brokers need `GetObject`, `HeadObject`, `ListObjectsV2` and `PutObject`. Add the multipart actions if you run the LFS proxy.

Put the three values in the Secret from step 2 as `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN`, the same names AWS and MinIO use. The credentials expire, so a job has to sign new ones and update the Secret before they do. That job holds the parent token, so run it apart from the KafScale pods. When the Secret changes, the operator rolls the brokers and the LFS proxy onto the new values.

Before you rely on it:

- These credentials can still overwrite objects. Use them together with bucket locks.
- Brokers log a warning when they can't remove their startup probe object from `__health/`, and the LFS proxy can't clean up failed uploads. `kafscale-cli prune` needs other credentials.
- The schema registry and the console from the Helm chart read `AWS_SESSION_TOKEN` from their Secret, so they can use temporary credentials. The schema registry reads the keys again every minute, so it needs no restart when you rotate them.
- Brokers call `HeadBucket` at startup, and that isn't in Cloudflare's actions list. This setup wasn't part of the test run below, so restart a broker once to check it.

### Make topic data immutable with bucket locks

[R2 bucket locks](https://developers.cloudflare.com/r2/buckets/bucket-locks/) block overwrite and delete for objects under a prefix, for a set time or forever. New objects can still be written. A blocked request gets `409 ObjectLockedByBucketPolicy`, even when it also carries `If-None-Match`.

This fits how KafScale writes. Brokers never delete segments, retention runs through lifecycle rules (see [Retention and cleanup](#retention-and-cleanup)), every segment is written with `If-None-Match: *`, and its index is written once right after it.

1. Lock each topic you want immutable. Segments live under `<namespace>/<topic>/`, which is `kafscale/orders` in this guide:

   ```bash
   npx wrangler r2 bucket lock add kafscale-data lock-orders kafscale/orders --retention-days 30
   ```

   The prefix is a plain string match. It also covers `kafscale/orders@1/`, where a recreated `orders` topic writes, and any topic whose name starts with `orders`, such as `orders-dlq`.

2. Lock only the timestamped etcd snapshot files. They're named by UTC time, like `20261201140000.db`, so lock `_kafscale/etcd-snapshots/<namespace>/<cluster>/2`.

3. Add an [object lifecycle rule](https://developers.cloudflare.com/r2/buckets/object-lifecycles/) on each locked prefix that expires objects no earlier than the lock does. A lock beats a lifecycle rule, so nothing goes before the lock ends. Add a 1 day expiry on `__health/` and on `_kafscale/etcd-snapshots/<namespace>/<cluster>/health/` for probe objects that couldn't be removed. If a bucket policy denies deletes, set `operator.s3Probe.skipDelete` to `true` and the operator skips the delete.

While a lock holds, `kafscale-cli prune` fails on that prefix.

Don't lock these:

| Prefix | Why |
| --- | --- |
| The whole bucket, or `__health/` | Each broker writes a probe object twice at startup and expects `412` on the second write. A lock answers `409`, so the broker exits and keeps restarting. |
| All of `kafscale/` | It also covers the schema registry (`kafscale/@schemas/`) and large file storage (`kafscale/@lfs/`), which replace and delete objects. |
| `_kafscale/etcd-snapshots/<namespace>/<cluster>/health/` | The operator's snapshot access check writes there. |
| `__r2_data_catalog/` | Catalog compaction rewrites and removes files there. |

## What was tested

Steps 2 to 7 above, with their output, were run on 2026-12-02 with the released v2.2.0 images and the Helm chart from the `v2.2.0` tag: kind (`kubeProxyMode: nftables`), 2 brokers, 2 proxy replicas, 3 operator-managed etcd pods, one R2 bucket, Apache Kafka CLI 4.3.1, kcat 1.7.1, DuckDB 2.0.1, and the SQL processor running as a Cloudflare Container behind a Worker. The bucket was emptied afterwards.

The release QA runs for v2.2.0 on main (commits `40c3533` and `5a1f3da`), on 2026-12-01: images and Helm charts built from main, kind (`kubeProxyMode: nftables`), 2 brokers, 2 proxy replicas, operator-managed etcd, one R2 bucket.

| Check | Result |
| --- | --- |
| Broker startup conditional write check (`If-None-Match: *` twice, second write must get 412) | Passed on R2, both brokers started |
| 1,000 keyed records with the Kafka console producer (`acks=all`), read back with kcat, partitions on both brokers | SHA-256 of the sorted key and value lines matched after the round trip |
| `LogStartOffset` in Produce and Fetch responses | Matches the earliest offset |
| Topic config changes with `kafka-configs.sh`, including 100 rounds of concurrent changes from clients on both brokers | No failed or lost updates |
| etcd snapshot to `_kafscale/etcd-snapshots/kafscale/kafscale/` with `protectBucket: true` | Uploaded. Versioning stayed off and the public access block was skipped |
| Snapshot access probe | Written and removed, no health objects left behind |
| Restore after deleting the etcd pod | Group offsets, topic configs and data checksums unchanged |
| Cluster pointed at a missing bucket | Operator reports `NoSuchBucket`, no broker starts, no bucket is created |
| Topic delete and recreate | The new topic writes under `cli-events@1/`, no key collisions |
| Broker errors in the logs | None |
| Iceberg processor, 3 replicas, `manages_locations: true`, 12,000 records on 4 partitions and 1,000 on 2 partitions | 12,000 and 1,000 rows in R2 Data Catalog. No lost or duplicated record IDs, and the order amounts add up to the input. Queried with DuckDB |
| 3 replicas committing to one table at once | R2 answered with 409 conflicts. 15 commits went through on a retry and 9 batches were retried on the next poll |
| Table files read with the catalog's credentials | DuckDB read every row with only the catalog token, no S3 keys |
| SQL processor as a Cloudflare Container behind a Worker, `KAFSQL_METADATA_DISCOVERY=s3`, password auth | 3000-record topics counted 3000 through the Worker, about 5.6 s per count. Smaller topics took about 0.5 to 1.2 s after the first query. The first request after a deploy starts the container and takes a few seconds |


## Checksums

Current AWS SDKs add a CRC32 checksum to every upload by default (`aws-chunked` encoding with an `x-amz-checksum-crc32` trailer) and ask for checksums on downloads. Some S3-compatible stores reject that. R2 accepts it: the conditional puts, plain puts, gets and range gets all worked with the SDK defaults, so you don't need to change anything.

If a proxy or gateway in front of R2 rejects the checksum headers, the AWS SDK reads two environment variables. Add them to the same Secret so brokers pick them up:

```text
AWS_REQUEST_CHECKSUM_CALCULATION=when_required
AWS_RESPONSE_CHECKSUM_VALIDATION=when_required
```

## Latency

With the default `KAFSCALE_PRODUCE_SYNC_FLUSH=true`, a produce with `acks=1` or `acks=all` returns after its data is in R2. Latency then depends on how far the brokers are from the bucket. In a test on 2026-11-30, the cluster ran outside the bucket's region:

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

### Retention and cleanup

- KafScale doesn't delete segments when `retention.ms` passes. Age-based cleanup is a bucket rule, the same as on S3. R2 has [object lifecycle rules](https://developers.cloudflare.com/r2/buckets/object-lifecycles/). Scope them to topic prefixes and don't let them remove segments that consumers still need.
- Deleting a topic keeps its data. `kafscale-cli prune` removes it.

### Not available on R2

- Bucket versioning and public access block settings return `NotImplemented`. The snapshot job skips them, so `operator.etcdSnapshot.protectBucket` has no effect on R2.
- KMS server-side encryption is an AWS feature. R2 encrypts objects at rest itself, so leave `spec.s3.kmsKeyArn` unset.

## Related

- [Supported storage](/supported/): every S3-compatible backend and what it needs
- [Connect your S3](/s3-connection/)
- [Operations](/operations/): flush policy, etcd snapshots, `kafscale-cli prune`
- [How to work with Kafka tools and KafScale](/kafka-tools/)
- [KafScale SQL processor](/processors/sql/)
