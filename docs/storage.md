<!--
  Project:      dfe-archiver
  File:         docs/storage.md
  Purpose:      Where a record lands: its destination, compression and store
  Language:     Markdown

  License:      BUSL-1.1
  Copyright:    (c) 2026 HYPERI PTY LIMITED
-->

# Where records land

Each record is routed to a destination directory, compressed into that destination's open file, and written to a store. The pipeline, buffers and rolling are in [internals.md](internals.md).

## Routing

`routing.mode: expression`, the default, files each record under its topic and then the value of each field in `routing.expression_fields`, in dot notation for a nested field. `routing.mode: topic` files it under the topic alone and parses nothing. Unset, the fields are `_org_id` on `kafka`, where each source has a separate topic, and `_source` then `_org_id` on `grpc`.

```yaml
routing:
  mode: expression
  expression_fields:
    - _org_id
    - _source
```

With those fields, `{"_org_id": "acme", "_source": "cisco_ios.log", "data": {}}` on topic `events` lands under `events/acme/cisco_ios.log`. A field `tags.category` reads `{"tags": {"category": "security"}}` and the record lands under `events/security`.

Each combination of values gets a file of its own, so pick fields with few distinct values, because every file costs disk, memory and a store request however small it is.

On `grpc` the topic is the push's routing key, and dfe-receiver sends none, so there is no topic folder. With the default fields `{"_source": "cisco_ios.log", "_org_id": "acme"}` lands under `cisco_ios.log/acme`. Under `mode: topic` a record with no key lands under `routing.default_segment`.

A number keeps its text as written, so `1.50` stays `1.50`. A field the record lacks, or holds as null, blank, an object or an array, takes `routing.default_segment`, which is `default`, the id dfe-receiver gives the default org. So does a value past 255 bytes once encoded, or one that would take the whole key past the 1,024 bytes an object store accepts, or the 4,095 of a local path. `_org_id`'s room is kept from the values ahead of it. Each is counted in `routing_fallback_total{field}` and warned at most once a minute.

A record that is not a JSON object, or is malformed before its last routing field, goes under its topic, or `routing.default_segment` when it has none, counted in `routing_errors_total`. A topic too long by the same limits counts as none, and is counted in `routing_topic_fallback_total`.

Every segment, the topic and each value, is encoded before it becomes part of a path, so a value never names another directory. Letters, digits, `-`, `_` and `.` pass through. Every other byte is written `=XX` in upper-case hex, `=` itself included, so `a/b` becomes `a=2Fb` and two values never share a name. The empty value is written `=`, and `.` and `..` become `=2E` and `=2E=2E`. Every backend rejects an absolute path, or one with a `.` or `..` segment, for good.

Expression routing checks a record's nesting before it reads it. A record nested past scalo's maximum parse depth of 64 is never read. It goes to the DLQ as it arrived, under its topic with the reason `payload nesting exceeds the maximum parse depth of 64`, and its offset is released `Rejected`. With the DLQ off, as on `grpc`, or when no DLQ backend can hold it, the record is dropped and counted in `messages_dropped_total{reason}`. With the intake spool on and no DLQ, it is archived under its topic instead, or under `routing.default_segment` when it was pushed with none, and `routing_errors_total` counts it ([delivery](delivery.md)).

## Compression

Each flush appends one complete frame, framed stream or gzip member, so a file of many flushes is one concatenated stream the codec's standard tools read whole.

| `compression.codec` | Extension | Format |
|---|---|---|
| `zstd` (default) | `.zst` | zstd frames |
| `lz4` | `.lz4` | LZ4 frames, as the `lz4` tool reads them |
| `snappy` | `.sz` | the Snappy framing format (`application/x-snappy-framed`) |
| `gzip` | `.gz` | gzip members |
| `none` | - | the lines as written |

`compression.level` is unset for the codec's default (3 for zstd, 6 for gzip). It takes 1 through 22 for zstd and 1 through 9 for gzip. Startup rejects a level outside the range or beside `lz4`, `snappy` or `none`. `codec: none` writes uncompressed files.

A `compression` block must name `codec`, so a block with `level` alone fails the load. With no block and no config file named, `DFE_ARCHIVER_COMPRESSION__LEVEL` needs `DFE_ARCHIVER_COMPRESSION__CODEC` beside it, and the flat `DFE_ARCHIVER_COMPRESSION_CODEC` won't do. The block takes no other key, so a `compression.enabled` fails the load.

## Storage backends

`file:///path`, or a bare path, writes under that directory, which should be a mounted volume, never the root filesystem. Closing a file syncs it, and every directory above it up to the destination, before its offsets are released, so a node crash after the commit can't lose it. A directory the archiver creates has its entry synced into the nearest parent that existed before.

`s3://`, `minio://`, `gs://` (or `gcs://`) and `az://` (or `azure://`) go through the `object_store` crate. A file is staged under `buffer.spool_dir/uploads` and uploaded whole from there once it closes. One that fits a part goes in a single PUT, and a larger one as a multipart upload. Parts are `archive.multipart_chunk_size`, 8 MiB by default and at least 5 MiB, S3's smallest part. Four are in flight per upload and `buffer.writer_parallelism` uploads run at once, so upload memory stays near 64 MiB by default whatever the file size. A failed attempt aborts its multipart upload, and an abort that fails leaves its parts until the bucket's lifecycle rule for incomplete uploads removes them.

A store's block (`archive.s3`, `archive.minio`, `archive.gcs`, `archive.azure`) that names no bucket or container takes the destination URL's. A bucket or container set in the block wins over the URL's. The S3, GCS and Azure clients start from their SDK's environment and the block's keys apply over it (an empty key leaves the environment's value alone). MinIO reads its block alone.

## Credentials

Each store takes the first credential it finds:

- S3: `archive.s3.access_key_id` and `secret_access_key`, or `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN`. Then web identity (`AWS_ROLE_ARN` with `AWS_WEB_IDENTITY_TOKEN_FILE`, which EKS IRSA injects), ECS container credentials, EKS Pod Identity, and EC2 instance metadata.
- MinIO: the `archive.minio` block alone, which names `endpoint`, `access_key`, `secret_key`, `bucket` and `use_ssl`, all five.
- GCS: `archive.gcs.service_account_key` (the key's JSON) or `archive.gcs.credentials_path`, never both, because the client rejects the pair. Then `GOOGLE_APPLICATION_CREDENTIALS`, gcloud's application-default credentials file, and GCE instance metadata.
- Azure: a bearer token (`AZURE_STORAGE_TOKEN`), then `archive.azure.account_key` or `AZURE_STORAGE_ACCOUNT_KEY`, workload identity, a client secret, `archive.azure.sas_token`, the Azure CLI when `AZURE_USE_AZURE_CLI` is set, and managed identity. `archive.azure.account_name` names the account and, when set, replaces the account name in the environment.

CI tests GCS listing and deletion on an emulator but no upload, which needs a live bucket ([testing.md](testing.md)).

An S3 endpoint over plain `http://` needs `archive.s3.allow_http: true`, and without it the client rejects every request. With `APP_ENV=production`, an endpoint off loopback that isn't `https://` (`archive.s3.endpoint`, `AWS_ENDPOINT` or `AWS_ENDPOINT_URL_S3`, MinIO with `use_ssl: false`, `archive.azure.endpoint` or `AZURE_STORAGE_ENDPOINT`) fails startup unless `archive.allow_insecure_transport: true`, and so does `archive.azure.use_emulator` with no endpoint, whatever address the emulator has. `archive.tls` is scalo's client TLS section and reaches every store client, so `archive.tls.ca_paths` adds a private CA to the OS roots. A client that permits plain HTTP warns at startup, and one told to skip certificate checks (`AWS_ALLOW_INVALID_CERTIFICATES` and its Google and Azure twins) doesn't start in production. Keys from a Secret go in as environment variables ([configuration.md](configuration.md#environment-variables)).

## Store TLS

`archive.tls.profile` is `cnsa2` (default), `cnsa2-strict` or `public-web`, and `cnsa2` accepts only ECDSA P-384 and ML-DSA-87 signatures. The public clouds serve public CA chains on RSA or P-256, so on `cnsa2` a client on a cloud's own endpoint takes an exception with `signatures: public_pki` when `archive.tls.exception` names none:

| Store | Exception | Applies to |
|---|---|---|
| S3 | `aws-s3` | no endpoint, or a host under `amazonaws.com` |
| GCS | `gcs` | every client |
| Azure | `azure-blob` | no endpoint or one under `core.windows.net`, no emulator |

MinIO and any other endpoint run `archive.tls` as written. An `archive.tls.exception` replaces the default on every store. `public-web` needs none and `cnsa2-strict` takes none. scalo logs the exception in use when the client is built at startup. The exception's keys are scalo's: [TLS exceptions](https://github.com/hyperi-io/scalo-rs/blob/main/docs/tls-exceptions.md).
