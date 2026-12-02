---
layout: doc
title: "KafScale Schema Registry: Built-in Registry and Migration"
description: "Run the built-in Confluent-compatible schema registry, move schemas into it and configure compatibility."
permalink: /schema-registry/
nav_title: Schema Registry
nav_order: 150
nav_group: Use it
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

# Schema Registry

KafScale brokers store record values as bytes and do not read schemas. Clients that use the Confluent wire format (a zero byte, a four byte schema id, then the encoded value) need a schema registry to turn ids into schemas. There are two ways to provide one.

## Option 1: use an existing registry

Any registry that speaks the Confluent Schema Registry REST API works with KafScale, because the brokers never contact it. Point the serializer and deserializer at the registry URL as usual:

- Confluent Schema Registry (self managed)
- Confluent Cloud Schema Registry
- Karapace
- Apicurio Registry, through its Confluent compatible API

Data that is mirrored or copied from another Kafka cluster into KafScale keeps the schema ids in its frames. Consumers can read it as long as they use the registry that assigned those ids, or a registry that holds the same ids (see [Moving schemas into the built in registry](#moving-schemas-into-the-built-in-registry)).

Confluent Schema Registry and Karapace keep their own state in a Kafka topic (`_schemas`). Confluent Schema Registry 8.4.0 writes that topic with an idempotent producer that has no transactional id. KafScale now supports this nontransactional `InitProducerId` startup path. This alone does not establish full registry compatibility: registry modes requiring transactions or log compaction remain unsupported. An external Kafka cluster for registry storage remains an option.

## Option 2: run the built in registry

`kafscale-schema-registry` is a separate process that serves the Confluent Schema Registry REST API and keeps its state in the same etcd cluster as the brokers. It does not change broker or proxy behaviour. Every instance is stateless, so you can run several replicas behind one Service.

### What it supports

- Schema types: Avro, JSON Schema and Protobuf. `GET /schemas/types` returns `["AVRO", "JSON", "PROTOBUF"]`. A schema without `schemaType` is Avro.
- Protobuf schemas are `.proto` text in proto2 or proto3 syntax.
  - Imports are resolved through references, where the reference `name` is the import path, and the well known types under `google/protobuf/` are always available.
  - Compatibility follows the Confluent Schema Registry 8.4.0 Protobuf rules for all seven levels, including changes inside referenced schemas.
  - Two schemas that differ only in comments and whitespace get the same id.
  - With `normalize=true`, they also match when they differ in the order of imports, fields, enum values or options, in proto2 `syntax`, or in written versus fully qualified type names, as in Confluent.
  - `GET /schemas/ids/{id}?format=serialized` and `GET /subjects/{subject}/versions/{version}?format=serialized` return a Protobuf schema as a base64 `FileDescriptorProto`, which confluent-kafka-python requests when it decodes.
  - Register and lookup also accept a schema given as a base64 `FileDescriptorProto`, which confluent-kafka-python sends.
  - It is stored as `.proto` text, as in Confluent.
  - Text and base64 registrations with the same references reuse the same id across subjects.
  - Existing ids, stored text and S3 id markers are preserved.
- JSON Schema uses `schemaType: "JSON"`, with draft 7 as the default.
  - References use the URI in `$ref` as their `name` and resolve only from registered subjects and versions; the registry never fetches URLs or files.
  - Local references and recursive schemas are supported.
  - Compatibility follows the Confluent 8.4.0 structural rules, including open and closed content models, defaults, numeric and string constraints, arrays and combined schemas.
  - These rules differ from a general proof that every old JSON instance satisfies a new schema.
  - Object key order is preserved by default; `normalize=true` sorts object keys while preserving array order and numeric scale.
  - The existing CLI import command preserves JSON Schema ids, versions and references.
- Compatibility levels: `NONE`, `BACKWARD` (the default), `BACKWARD_TRANSITIVE`, `FORWARD`, `FORWARD_TRANSITIVE`, `FULL` and `FULL_TRANSITIVE`, as in Confluent Schema Registry 8.4.0.
  - `BACKWARD` means the new schema can read data written with the old one, `FORWARD` means the old schema can read data written with the new one, and `FULL` means both.
  - The plain levels check against the latest live version of the subject, the `_TRANSITIVE` levels against every live version. Soft deleted versions are not checked.
  - `PUT /config` accepts the level in any case and returns it in upper case. Other values are rejected with 42203.
- Modes: `READWRITE` (the default), `READONLY` and `IMPORT`.
- Schema references, resolved by subject and version, nested up to 32 levels.
- Soft and hard deletes of subjects and versions.

Endpoints:

| Method | Path | Query parameters |
|--------|------|------------------|
| GET | `/schemas/types` | |
| GET | `/schemas/ids/{id}` | `format` |
| GET | `/schemas/guids/{guid}` | |
| GET | `/schemas/ids/{id}/schema` | |
| GET | `/schemas/ids/{id}/versions` | `deleted` |
| GET | `/schemas/ids/{id}/subjects` | `deleted` |
| GET | `/schemas` | `subjectPrefix`, `deleted`, `latestOnly`, `offset`, `limit` |
| GET | `/contexts` | |
| GET | `/subjects` | `deleted` |
| GET | `/subjects/{subject}/versions` | `deleted` |
| GET | `/subjects/{subject}/versions/{version}` | `deleted`, `format` |
| GET | `/subjects/{subject}/versions/{version}/schema` | |
| GET | `/subjects/{subject}/versions/{version}/referencedby` | |
| POST | `/subjects/{subject}/versions` | `normalize` |
| POST | `/subjects/{subject}` | `deleted`, `normalize` |
| DELETE | `/subjects/{subject}` | `permanent` |
| DELETE | `/subjects/{subject}/versions/{version}` | `permanent` |
| GET, PUT | `/config`, `/config/{subject}` | `defaultToGlobal` on GET |
| DELETE | `/config`, `/config/{subject}` | |
| GET, PUT | `/mode`, `/mode/{subject}` | `defaultToGlobal` on GET, `force` on PUT |
| DELETE | `/mode/{subject}` | |
| POST | `/compatibility/subjects/{subject}/versions`, `/compatibility/subjects/{subject}/versions/{version}` | `verbose` |
| GET | `/healthz`, `/readyz`, `/metrics` | |

`{version}` accepts a number or `latest`.

- Register, lookup, `GET /schemas/ids/{id}` and `GET /subjects/{subject}/versions/{version}` responses carry a `guid`, computed like Confluent Schema Registry 8.4.0: the MD5 of the stored schema text followed by the name, subject and version (four byte big endian) of each reference, written as a UUID.
- Clients that put the schema guid in the `__value_schema_id` or `__key_schema_id` record header, such as the `header_schema_id_serializer` in confluent-kafka-python and the Java `HeaderSchemaIdSerializer`, resolve it with `GET /schemas/guids/{guid}`.
- It returns `guid`, `schemaType`, `references`, `schema` and `deleted`, which is true when only soft deleted versions use the schema. An unknown guid returns 40403.
- Schema text above 1 MiB is rejected with 42209, and a request body above 2 MiB with 400. `/contexts` always returns `["."]`.
- `POST /compatibility/subjects/{subject}/versions` without a version checks the schema the way a register would under the subject's level.
- With a version or `latest`, it checks against that one version only, in the direction the level sets.
- Compatibility against a subject that does not exist returns `is_compatible: true` for `latest` or no version, and 40402 for a numbered version.
- `DELETE /config/{subject}` and `DELETE /mode/{subject}` return 40401 when the subject has no setting.
- `DELETE /config` returns the previous global level and resets it to `BACKWARD`.
- Errors use the Confluent body `{"error_code": ..., "message": ...}` and these codes:
  - 40401 subject not found, 40402 version not found, 40403 schema not found, 40404 subject soft deleted, 40405 subject not soft deleted, 40406 version soft deleted, 40407 version not soft deleted, 40408 subject compatibility not set, 40409 subject mode not set.
  - 40901 incompatible schema (HTTP 409), 400 malformed request body.
  - 42201 invalid schema, 42202 invalid version, 42203 invalid compatibility level, 42204 invalid mode, 42205 operation not permitted, 42206 reference exists, 42209 schema too large.
  - 50001 store error, 50002 operation timed out.

### Ids and versions

Schema ids are global, unique and increase with every new schema. Ids can have gaps.

- The registry stores each schema in the form Confluent Schema Registry stores it: the Avro schema printed by the Java Avro library, with whitespace removed, names written relative to the enclosing namespace, and default values and properties kept.
- Registering a schema whose stored form, type and references already exist anywhere in the registry returns the existing id.
- Under one subject, a schema that differs from an existing version only in the order of properties or aliases returns that version, the highest one if several match.
- Doubles in default values are printed as Java's `Double.toString` prints them, for example `1.0E-5` and `4.9E-324`.
- With `normalize=true`, properties and aliases are sorted, `error` is stored as `record`, and an empty `namespace` counts as no namespace, so the type takes the enclosing namespace, before the id is chosen.
- A schema whose normalized form is not a valid schema is rejected with 42201.

A new version number is one above the highest version the subject has, live or soft deleted. A version removed with a hard delete is no longer counted, so its number can be given again. Registering a schema that only exists as a soft deleted version of the subject creates a new version and removes the soft deleted one.

Every write is one etcd transaction that compares the revisions of the keys it read, so concurrent requests on any number of replicas cannot give one id to two schemas, give one version to two ids, or lose a version. When a transaction loses a race it retries after a short random wait. When the request timeout runs out first, the request fails with 50002 and nothing is written.

### Deletes

A soft delete hides a version or a subject. A hard delete (`permanent=true`) needs a soft delete first and then removes the version or subject. Deleting a version or subject that another schema references fails with 42206.

A hard delete keeps the schema itself: `GET /schemas/ids/{id}` still returns it, and its id is never given to another schema. Registering the same schema again returns the same id. Nothing removes schemas that no subject uses, and nothing removes their S3 objects.

### Moving schemas into the built in registry

To keep the ids that existing data carries, import the schemas with their ids before any client registers new ones. `kafscale-cli schema import` does this from any registry with the Confluent REST API, including Apicurio Registry's Confluent compatible API. Install a [native CLI release archive](/cli-install/), or build from source with `go build -o bin/kafscale-cli ./cmd/kafscale-cli` from the repository root, as described in [operations.md](/operations/#installing-kafscale-cli):

```bash
printf 'Source registry credentials (user:password or bearer:<token>): '
read -rs KAFSCALE_SCHEMA_IMPORT_AUTH
echo
export KAFSCALE_SCHEMA_IMPORT_AUTH
printf 'Target registry credentials (user:password or bearer:<token>): '
read -rs KAFSCALE_SCHEMA_REGISTRY_AUTH
echo
export KAFSCALE_SCHEMA_REGISTRY_AUTH

kafscale-cli schema import --from https://source-registry:8081 --to http://kafscale-schema-registry:8081

unset KAFSCALE_SCHEMA_IMPORT_AUTH KAFSCALE_SCHEMA_REGISTRY_AUTH
```

Optional flags are `--subjects '<regex>'`, `--dry-run` and `--force`. `--auth` and `--to-auth` values are visible to other local users in the process list, so prefer the env vars. Every environment variable `schema import` reads is listed in [kafscale-cli](/operations/#kafscale-cli).

It reads `/subjects?deleted=true` and every version of each subject, including soft deleted ones, and imports them in ascending id order, with every referenced subject version before the schemas that reference it.

- A referenced subject version that `--subjects` does not match is imported too, but its config and mode are not copied.
- Before the first write it switches the target to `IMPORT` mode, which needs `--force` when the target already holds schemas.
- Each version keeps its id and version number.
- Versions that are soft deleted in the source are soft deleted in the target. Apicurio Registry does not return the versions of a subject whose versions are all soft deleted, so the import skips them with a warning and counts them as skipped in the summary. Their ids are not imported.
- Afterwards it copies the global compatibility level and the compatibility level and mode of each subject that has its own. A source that returns HTTP 404 with error code 0 for `GET /mode/{subject}` is treated as having no subject mode, and the import continues. Compatibility levels are still copied. The import first reads the level of a subject that cannot exist. A 40408 answer means the source honors `defaultToGlobal=false`, and every subject level is copied. Otherwise, when every subject returns a level, as Apicurio does, subject levels equal to the source global level are not copied, including an explicit one.
- The global mode of the target stays `IMPORT`.
- `--auth` and `--to-auth` can also be set with `KAFSCALE_SCHEMA_IMPORT_AUTH` and `KAFSCALE_SCHEMA_REGISTRY_AUTH`, and `--to` with `KAFSCALE_SCHEMA_REGISTRY_URL`.

The import can be run again at any time, for example to copy schemas registered in the source since the last run or after a run stopped halfway.

- A version is skipped when the target already holds it with the same id and the same schema, or when it is soft deleted in the source and the source does not return it. When the stored text differs, the import posts the source schema to `POST /subjects/{subject}` on the target and treats a matching id as the same schema, so formatting and namespace-qualified names that the target normalizes do not count as a conflict. If that id already exists under another subject, the import looks it up under the first subject listed by `GET /schemas/ids/{id}/versions`.
- When the target holds that subject version with a different id or schema, or holds the id with a different schema, the import reports both schemas as a conflict, imports the rest, prints the counts of imported, skipped and soft deleted versions, changed settings and conflicts, and exits with an error.
- Two source versions that carry the same id with different schemas are reported as a conflict too, also with `--dry-run`.
- Any other error, for example a 422 from the target, stops the run.
- The CLI then still prints the counts and, when the target is in `IMPORT` mode, says so; run the same command again to resume.
- KafScale has only the default schema context.
- Source subjects in another Confluent context, named `:.<context>:<subject>`, are not imported: the CLI names each one, counts them as skipped contexts and exits with an error, also with `--dry-run`.
- A subject named `:.:<subject>` is in the default context and is imported under that name.
- A subject whose mode in the target is not `IMPORT` is switched to `IMPORT` while its new versions are imported and set back afterwards.
- `--dry-run` prints what would change and writes nothing.

**After an Apicurio import, check compatibility before enabling writes.** Import copies the source's global compatibility level, including `NONE`, which disables compatibility checks. The import intentionally preserves source settings; it does not choose a new policy for you. A subject level that the import copied, including `NONE`, stays in force after you change the global default. From Apicurio, a subject level equal to the source global level is not copied (see above), so a subject set to `NONE` while the Apicurio global level is `NONE` follows the new global default. Inspect and update those subject overrides through `/config/{subject}` too.

After the last import run, set your intended compatibility policy before switching to `READWRITE`. For the quickstart release, forward the registry Service in a second terminal:

```bash
kubectl -n kafscale port-forward svc/kafscale-schema-registry 8081:8081
```

Then restore the default `BACKWARD` policy (or use your intended policy), verify it, and enable writes:

```bash
registry_url=http://127.0.0.1:8081
curl -fsS -X PUT "$registry_url/config" -H 'Content-Type: application/json' \
  --data '{"compatibility":"BACKWARD"}'
curl -fsS "$registry_url/config"
curl -fsS -X PUT "$registry_url/mode" -H 'Content-Type: application/json' \
  --data '{"mode":"READWRITE"}'
```

Use your release's Service name and namespace for the port-forward. Point clients at the registry after these checks. Hard deleted versions are not in the source anymore and are not copied.

Without the CLI, the same steps by hand:

1. `PUT /mode` with `{"mode": "IMPORT"}`, or `PUT /mode/{subject}` for one subject. This is refused with 42205 while the registry, or that subject, already holds schemas, unless `force=true` is set.
2. For every subject version in the source registry, `POST /subjects/{subject}/versions` with `{"schema": ..., "schemaType": ..., "references": ..., "id": ..., "version": ...}`. The id must be free or already hold the same schema, and the version must be free or already hold the same id, otherwise the request fails with 42205. Compatibility is not checked in `IMPORT` mode.
3. Review the target compatibility settings, including global and subject-level `NONE` values. Set the intended global level with `PUT /config` and subject overrides with `PUT /config/{subject}`.
4. `PUT /mode` with `{"mode": "READWRITE"}`. New schemas get ids above the highest imported id.

In `READONLY` and `IMPORT` mode, registering a schema that the subject already holds without an id returns its existing id and version, as in Confluent Schema Registry. A new schema without an id is refused with 42205.

### Storage

All state lives in etcd under `/kafscale/schemas/`.

- Schema text larger than `KAFSCALE_SCHEMA_REGISTRY_INLINE_LIMIT_BYTES` (64 KiB by default) is written to S3 at `<namespace>/@schemas/sha256/<sha256 of the text>`, and etcd keeps only the key. Without `KAFSCALE_S3_BUCKET`, such schemas are rejected with 42201.
- The object key is the hash of the text, so retries and identical schemas write the same object once per request.
- When a write uploads the text and then fails in etcd, the object stays in S3 without an etcd key pointing to it. Such objects are not removed today.
- To find them, list `<namespace>/@schemas/sha256/` and compare it with the `s3Key` values under `/kafscale/schemas/ids/`.

Each instance caches schemas by id, up to 32 MiB of schema text, and drops entries when the cache is full. It drops the whole cache when etcd reports a lower revision, a different cluster id, a lower raft term or a lower id counter than it has seen.

With `KAFSCALE_S3_BUCKET` set, every id the registry gives out is also recorded in S3 as `<namespace>/@schemas/ids/<id, 20 digits>` holding the hash of the schema.

- The registry writes it after the request has passed validation, the compatibility check and the version checks, right before the etcd write, so a rejected register or import records nothing.
- The registry writes this object with `PutObject` and `If-None-Match: *`, so only one writer can create it.
- When the write returns 412 PreconditionFailed, the id is taken and the registry tries a higher id.
- When it returns 409 ConditionalRequestConflict, another write to the same key was in progress and this write did not happen; the registry retries the same id up to 3 times and then tries a higher id. The registry never removes these objects.
- It changes one only when an import with an explicit id takes over an object that records a different schema while etcd has no schema with that id, as described below, and then only with `If-Match` on the object's ETag.
- Registrations without an id never change them, so an etcd restored from an older backup does not make a registration hand out an id that existing data already carries, and two instances that both see the same free id never record it for two schemas.
- When S3 cannot be written, registering a new schema fails with 50001 and nothing is written to etcd.
- Without `KAFSCALE_S3_BUCKET` the registry has only etcd, and after a restore it gives out again the ids issued after the backup was taken.
- Each pod caches schemas by id and must drop that cache when etcd is restored from a snapshot. Each pod watches the registry keys in etcd.
- A restore with `etcdutl snapshot restore --bump-revision <n> --mark-compacted` marks every revision up to the new one as compacted, so the watch fails with a compacted error, and the pod clears its cache, reads the id counter again and starts a new watch.
- This works while the pod is idle and keeps running, without a restart.
- The KafScale operator restores with `--bump-revision 1000000000 --mark-compacted`, so restores it runs are handled automatically.
- For a manual restore, use the same two flags, with a bump larger than the number of writes since the snapshot was taken.
- Otherwise restart every registry pod after the restore.
- Without the flags a pod catches the restore only when etcd answers with a different cluster id, or with a lower revision or raft term than the pod saw before the request started.
- A restore with the same cluster token and peer URLs keeps the cluster id.
- The revision goes back to the one in the snapshot, but once other pods write, it climbs past what an idle pod saw.
- The raft term starts again at 1, so it is only lower when the old term was higher.
- A pod that misses the restore keeps serving the schemas it had cached.
- With S3 configured, registrations never give out an id twice, so those cached schemas are still right unless an import took over an id as described below.
- Without S3, an id given out again after the restore can be served from the cache with the schema it had before the restore.

At startup, with `KAFSCALE_S3_BUCKET` set, the registry writes the key `<namespace>/@schemas/probe/<random>` twice with `If-None-Match: *`, then reads it back, writes it with `If-Match` and a wrong ETag, writes it with `If-Match` and its ETag, and deletes it.

- If the second `If-None-Match` write or the wrong `If-Match` write does not fail with 412, the read returns no ETag, the matching write fails, or S3 cannot be reached, the registry exits with an error instead of serving, because a backend that ignores the conditions would let two instances record the same id for different schemas.
- The registry needs `s3:PutObject`, `s3:GetObject` and `s3:DeleteObject` on `<namespace>/@schemas/`.
- `DeleteObject` is used only to remove the probe key.
- When that delete fails, the registry logs a warning that names the key and keeps running, and the probe key stays in the bucket.

Backends:

- AWS S3 and MinIO support the condition. MinIO was checked with the image built from `test/e2e/minio.Dockerfile`.
- Cloudflare R2 documents atomic `If-None-Match: *` on `PutObject`. Ceph RGW is reported to support it. Neither was tested here.
- Backblaze B2 does not support conditional writes, and the Google Cloud Storage XML API supports `If-None-Match` only on reads. The registry does not start against them with `KAFSCALE_S3_BUCKET` set.
- For any other provider in [supported.md](https://github.com/KafScale/platform/blob/main/docs/supported.md), the startup check decides.

A write can claim an id in S3 and then fail in etcd, for example when another instance registered first.

- That id stays recorded in S3 without a schema in etcd. New registrations skip it.
- When the etcd write fails because another write changed the state it read, the registry retries with the id it already recorded as long as no schema in etcd has that id and the id counter has not passed it.
- Within one instance, registrations of new schemas run one at a time, so concurrent registrations on one instance leave no such ids.
- A registration first checks without waiting whether the schema is already the latest version of the subject, and if it is, it returns that id and version, so these registrations and lookups are not held up by a slow write.
- A registration that waits for another write on the same instance and reaches its deadline fails with 50002.
- This limits new schemas to the rate one instance can write them one after another.
- With MinIO and a 3 node etcd on one machine, 1000 new schemas were registered at 180 per second with 1 writer, 250 with 16 and 261 with 64 writers.
- Registrations that race on different instances can leave one for each lost race, because ids stay increasing and a later id may already be given out.
- An import with an explicit id that S3 records for the same schema is accepted.
- An import with an explicit id that S3 records for a different schema is accepted when etcd has no schema with that id.
- The registry first reads the S3 object with its ETag.
- It then makes sure the id counter in etcd is at least that id, raising it in an etcd transaction that also checks that no schema has the id.
- After that, a register that recorded the id in S3 and has not written etcd yet can no longer write it, because its etcd write requires the counter it read, so it picks a new id.
- The registry then replaces the object with `PutObject` and `If-Match: <ETag>`.
- Only the import that then writes etcd logs that it reclaimed the object, with the object key, which contains the id.
- When another write changed the object in between, the replace fails with 412 and the import is refused with 42205.
- When two imports of the same id with different schemas run at once, etcd accepts only one.
- The one that wrote etcd rewrites the S3 object with its own hash if another import replaced it before then.
- An import that replaced the object and then finds that etcd holds a different schema for the id rewrites the object to the hash etcd holds, with `If-Match`, before it returns 42205.
- If a registry pod stops between replacing the object and that rewrite, or its request fails before it, the object keeps the losing schema's hash.
- The id stays blocked for registrations, and an import of the schema etcd holds for that id is still accepted, but the object no longer names that schema.
- No clock is used, so clock skew between pods and S3 does not matter.
- An id that data carries but etcd lost in a restore looks the same to S3, so before importing an id over an old object, check that no topic data uses that id with the schema whose hash the S3 object holds.
- To resolve a refused import by hand, check that no topic data uses that id with the schema whose hash the S3 object holds, for example in the source registry or in backups taken before the restore.
- If none does, delete the object named in the message and retry the import.
- If data does use it, import the schema under a different id.

### Differences from Confluent Schema Registry

Checked against Confluent Schema Registry 8.4.0:

- Responses have no `ts` field.
- `POST /subjects/{subject}/versions` with an empty body `{}` returns 42201. Confluent returns 42201 for a new subject and the latest version for an existing subject.
- The size limit for schema text is 1 MiB. Confluent limits the size of the stored record, which is slightly above 1 MiB of schema text.
- Error messages use different wording. An incompatible schema gets the same four details as in Confluent, the reason, `{oldSchemaVersion: n}`, `{oldSchema: '...'}` and `{validateFields: 'false', compatibility: '<level>'}`, but the reason is a plain sentence where Confluent returns an `errorType`, a `description` and `additionalInfo`.
- Protobuf schemas are stored and returned as submitted. Confluent stores them in its own formatted text, so a Protobuf schema registered directly in both registries gets a different `guid`. Schemas imported from Confluent keep Confluent's text and `guid`.
- JSON Schema compatibility comparisons have a two-second work limit and bounded regular expression evaluation. Comparisons that exceed either limit fail compatibility. Numeric exponents outside -10000 to 10000 are rejected. The parity corpus excludes one comparison for which Confluent 8.4.0 returns HTTP 500 (`exclusiveMaximum: 11` to `exclusiveMaximum: 10` without `maximum`); KafScale reports it as incompatible.
- A proto3 enum whose first value is not zero is rejected with 42201. Confluent accepts it.
- A hard delete keeps the id. Confluent forgets an id once no subject uses it and gives the schema a new id when it is registered again.
- When one schema is stored under several ids by import, registering it in a new subject returns the first id. Confluent returns the latest.
- Named types defined inside referenced schemas are always known to the referencing schema.

For Go code that embeds the registry: `schemaregistry.Error` has an unexported field for error details, so `Error` values cannot be compared with `==`. Compare the `Code` field or use `errors.As`.

### Security

The registry has no authentication or authorization. Anyone who can reach its port can register and delete schemas. The Helm chart exposes it only through a ClusterIP Service. Restrict access with NetworkPolicy, and do not expose it outside the cluster.

### Running it

Environment variables are listed in [operations.md](/operations/#schema-registry). With Helm:

```yaml
schemaRegistry:
  enabled: true
  replicas: 2
  etcdEndpoints:
    # Operator-managed etcd for a KafscaleCluster named demo in namespace kafscale.
    # The Service is <cluster>-etcd-client.<namespace>.svc.cluster.local:2379.
    - http://demo-etcd-client.kafscale.svc.cluster.local:2379
  s3:
    bucket: kafscale-demo
    region: us-east-1
    endpoint: http://minio.kafscale.svc.cluster.local:9000  # set for MinIO or any non-AWS endpoint
    credentialsSecret: kafscale-s3  # Secret with AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and optional AWS_SESSION_TOKEN
    namespace: kafscale  # set it to the KafscaleCluster namespace (the chart default is default)
```

Use the full `<cluster>-etcd-client.<namespace>.svc.cluster.local:2379` name
for operator-managed etcd. See [Service names](/operations/#service-names).
The chart defaults `schemaRegistry.s3.namespace` to `default`. Set it to the
cluster namespace, as [operations.md](/operations/#schema-registry) warns.
`schemaRegistry.s3.endpoint` and `schemaRegistry.s3.credentialsSecret` are
required for MinIO and other S3-compatible stores.

The chart runs the image `ghcr.io/kafscale/kafscale-schema-registry` with the chart `appVersion` tag unless `schemaRegistry.image.tag` is set. Readiness (`/readyz`) checks that etcd answers. Metrics on `/metrics`:

- `kafscale_schema_registry_requests_total{route,code}`
- `kafscale_schema_registry_txn_conflicts_total`

Client settings, using the in cluster Service `<fullname>-schema-registry` on port 8081, where `<fullname>` is the chart full name:

- Java: `schema.registry.url=http://<fullname>-schema-registry:8081`
- confluent-kafka-python: `SchemaRegistryClient({"url": "http://<fullname>-schema-registry:8081"})`
- franz-go: `sr.NewClient(sr.URLs("http://<fullname>-schema-registry:8081"))`

The chart loads the whole Secret named by `schemaRegistry.s3.credentialsSecret` into the registry with `envFrom`, so `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN` all reach it and temporary credentials work. It also mounts the Secret read-only at `/etc/kafscale/s3-credentials` and sets `KAFSCALE_S3_CREDENTIALS_DIR`. The registry reads the keys from those files every minute, so rotated keys are used without a restart once the kubelet has updated the mounted files, which can take up to about three minutes. Until the files are updated and read, the registry keeps using the old keys. When a reload fails, for example while the files are being swapped, it keeps the last good keys and logs one line without the key values. The pod template carries a `kafscale.io/s3-credentials-checksum` annotation over the Secret data, read with Helm `lookup`, so a `helm upgrade` after the Secret changed rolls the registry; `helm template` renders `unavailable`. Pointing `schemaRegistry.s3.credentialsSecret` at a different Secret also rolls it. Once the old keys are revoked, deleted or expire before the registry has read the new ones, every request that has to read or write S3 fails with HTTP 500 and error code 50001, as described in [S3 credentials secret](/operations/#s3-credentials-secret).

Rotate in this order. The order matters. Update the keys in the Secret, wait about three minutes or restart the registry and check the rollout, and only then revoke the old keys. If the Secret holds an `AWS_SESSION_TOKEN` that belongs to the old keys, update or remove it as well:

Set the namespace and Secret name to your release's values. Keep the keys out of argv and preserve other Secret data with this merge patch:

```bash
(
  set -euo pipefail
  umask 077
  credentials_dir=$(mktemp -d)
  trap 'rm -rf "$credentials_dir"' EXIT
  printf 'AWS access key ID: '
  IFS= read -r AWS_ACCESS_KEY_ID
  printf 'AWS secret access key: '
  IFS= read -rs AWS_SECRET_ACCESS_KEY
  printf '\n'
  : "${AWS_ACCESS_KEY_ID:?Access key ID must not be empty}"
  : "${AWS_SECRET_ACCESS_KEY:?Secret key must not be empty}"
  printf '%s' "$AWS_ACCESS_KEY_ID" > "$credentials_dir/AWS_ACCESS_KEY_ID"
  printf '%s' "$AWS_SECRET_ACCESS_KEY" > "$credentials_dir/AWS_SECRET_ACCESS_KEY"
  unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY
  namespace='<namespace>'
  secret_name='kafscale-s3' # Set this to schemaRegistry.s3.credentialsSecret.
  jq -n \
    --rawfile access "$credentials_dir/AWS_ACCESS_KEY_ID" \
    --rawfile secret "$credentials_dir/AWS_SECRET_ACCESS_KEY" \
    '{data:{AWS_ACCESS_KEY_ID:($access|@base64),AWS_SECRET_ACCESS_KEY:($secret|@base64)}}' | \
    kubectl -n "$namespace" patch secret "$secret_name" --type=merge --patch-file=/dev/stdin
)
```

Then wait, or restart and check the registry to switch at once:


```bash
DEPLOY=$(kubectl get deployment -n '<namespace>' -l 'app.kubernetes.io/instance=<release>,app.kubernetes.io/component=schema-registry' -o name)
kubectl rollout restart "$DEPLOY" -n '<namespace>'
kubectl rollout status "$DEPLOY" -n '<namespace>'
```

`<namespace>` is the namespace of the Helm release and `<release>` is the release name.

### Shutdown

Kubernetes marks a pod as terminating in the Service EndpointSlices as soon as its deletion starts, independent of the readiness probe, so new connections stop once kube-proxy on every node and any load balancer have caught up. Until then traffic can still reach the pod. On SIGTERM or SIGINT the registry shuts down in three steps, so that a rollout restart does not drop requests as long as that catch-up finishes within the drain period:

1. `/readyz` returns 503 at once. This is for anything else that polls readiness, and for the case where every endpoint of the Service is terminating, when proxies may still route to endpoints that are terminating but serving until the readiness probe fails.
2. The registry keeps serving every request, `/readyz` excepted, for the drain period, `KAFSCALE_SCHEMA_REGISTRY_SHUTDOWN_DRAIN` (default `5s`), while kube-proxy and load balancers catch up.
3. It stops accepting connections and waits up to `KAFSCALE_SCHEMA_REGISTRY_SHUTDOWN_TIMEOUT` (default `10s`) for in-flight requests. Requests still running then are cut off and the registry exits with an error.

Chart values:

```yaml
schemaRegistry:
  shutdownDrain: ""                  # sets KAFSCALE_SCHEMA_REGISTRY_SHUTDOWN_DRAIN, empty keeps 5s, 0 or 0s turns it off
  shutdownTimeout: ""                # sets KAFSCALE_SCHEMA_REGISTRY_SHUTDOWN_TIMEOUT, empty keeps 10s
  preStopSleepSeconds: 0             # a preStop hook that sleeps before SIGTERM, 0 adds no hook
  terminationGracePeriodSeconds: 30  # null leaves it out of the pod spec
```

The drain period already keeps the pod serving while kube-proxy and load balancers catch up, so the chart adds no preStop hook by default. Set `preStopSleepSeconds` to delay SIGTERM as well, for example with `shutdownDrain: 0s`. Kubernetes kills the pod when `terminationGracePeriodSeconds` runs out, and that time includes the preStop hook. Keep `preStopSleepSeconds` plus the drain period plus the shutdown timeout below it. The defaults use 15 of the 30 seconds. Any value that is set, `0` included, is passed to the registry, so a value it does not accept, such as `5` without a unit or a shutdown timeout of `0`, stops it at startup with an error.
