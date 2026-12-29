<!--
  Project:      dfe-archiver
  File:         docs/configuration.md
  Purpose:      Reference for the config cascade and every environment variable the archiver reads
  Language:     Markdown

  License:      BUSL-1.1
  Copyright:    (c) 2026 HYPERI PTY LIMITED
-->

# Configuration reference

The archiver's sections and scalo's runtime sections read the same config files and `DFE_ARCHIVER_<SECTION>__<KEY>` variables. The archiver's sections also take flat `DFE_ARCHIVER_*` names, which beat both. Every key of the archiver's sections, with its type and default, is in [config-schema.yaml](config-schema.yaml), generated from `Config`.

## The archiver's sections

`transport`, `kafka`, `grpc`, `archive`, `buffer`, `routing`, `compression` and `dlq` resolve in this order, highest first:

1. The flat `DFE_ARCHIVER_*` variables below. An empty value reads as unset.
2. `DFE_ARCHIVER_<SECTION>__<KEY>`, so `DFE_ARCHIVER_GRPC__LISTEN` sets `grpc.listen`. A list takes brackets, as in `DFE_ARCHIVER_KAFKA__BROKERS=[a:9092,b:9092]`, and a plain string there fails the load.
3. The config file: `--config`, else `DFE_ARCHIVER_CONFIG`. With neither, the archiver reads the files listed under [scalo's sections](#scalos-sections).
4. The defaults.

With no config file named, `.env` in the working directory fills in each variable the environment doesn't set. Its values rank as items 1 and 2 do, so a flat name in `.env` beats a nested name in the environment.

An unprefixed `KAFKA_BROKERS` or `ARCHIVER_DESTINATION` reaches nothing, with no warning. The file is read as written, so `${VAR}` in it stays a literal string.

The running pipeline reads its config once, at startup. The reloader watches the config file and SIGHUP, and a change to any of these sections but `kafka.batch_size` logs that it needs a restart. An idle archiver is the exception: the change that gives it a destination starts the pipeline ([internals.md](internals.md#idle-until-configured)).

## scalo's sections

`version_check`, `metrics`, `logger`, `otel_tracing`, `health`, `shutdown`, `self_regulation`, `scaling` and `memory` belong to scalo's runtime, which reads them from scalo's cascade, highest first:

1. The CLI flags.
2. `DFE_ARCHIVER_<SECTION>__<KEY>`, so `DFE_ARCHIVER_SCALING__ENABLED` sets `scaling.enabled`. The flat `DFE_ARCHIVER_MEMORY_*` names below set the memory guard.
3. With a config file named, that file and no other. With none, `settings.<env>.yaml`, then `settings.yaml`, then `defaults.yaml`, each looked for in the working directory, `config/` and `/config/`. `<env>` is `APP_ENV`, `ENVIRONMENT` or `ENV`, and `development` when none is set.
4. The defaults.

scalo resolves the config file (`--config`, else `DFE_ARCHIVER_CONFIG`) before it sets this cascade up, so the one file feeds both the archiver's sections and scalo's, however it was given.

`shutdown.drain_deadline_secs` bounds the [drain](delivery.md#shutdown-and-restart), counted from the first SIGTERM or SIGINT. Unset, it is the pod's termination grace less 10 s. `0` sets no deadline.

## What the runtime sends out

The runtime pushes metrics and traces over OTLP to `OTEL_EXPORTER_OTLP_ENDPOINT`, `http://localhost:4317` when unset. `metrics.otel.enabled: false` stops the metrics and `otel_tracing.enabled: false` the traces.

The version check sends the product, version, OS, architecture and instance id to releases.hyperi.io. `version_check.enabled: false` stops it, and `version_check.send_instance_id: false` leaves the id out.

## Environment variables

A boolean variable takes `true`, `1`, `yes`, `false`, `0` or `no`, and anything else warns and is ignored. Each `*_ALLOW_INSECURE_TRANSPORT` name permits plaintext off loopback in production. `DFE_ARCHIVER_DLQ_MODE` takes `fan_out`, `file_only`, `kafka_only` or `cascade`, and any other value warns and takes `cascade`.

<details>
<summary>The archiver's environment variables, what each sets and its default</summary>

| Variable | Sets | Default |
|---|---|---|
| `DFE_ARCHIVER_TRANSPORT` | `transport`: `kafka` or `grpc` | `kafka` |
| `DFE_ARCHIVER_GRPC_LISTEN` | `grpc.listen`, the Push listener's address | `0.0.0.0:6000` |
| `DFE_ARCHIVER_GRPC_ALLOW_INSECURE_TRANSPORT` | `grpc.allow_insecure_transport` | `false` |
| `DFE_ARCHIVER_KAFKA_BROKERS` | `kafka.brokers`, comma-separated | `localhost:9092` |
| `DFE_ARCHIVER_KAFKA_GROUP_ID` | `kafka.group_id` | `dfe-archiver` |
| `DFE_ARCHIVER_KAFKA_TOPICS` | `kafka.topics`, comma-separated. Empty discovers, and a pattern or a `dfe_*_bookmarks` name is rejected | empty |
| `DFE_ARCHIVER_KAFKA_TOPIC_INCLUDE` | `kafka.topic_include`, regexes a discovered topic must match | empty |
| `DFE_ARCHIVER_KAFKA_TOPIC_EXCLUDE` | `kafka.topic_exclude`, regexes that drop a discovered topic | scalo's list: Kafka's internal and `_dlq` topics. `^dfe_.*_bookmarks$` is always added |
| `DFE_ARCHIVER_KAFKA_TOPIC_REFRESH_SECS` | `kafka.topic_refresh_secs` | `60` |
| `DFE_ARCHIVER_KAFKA_SECURITY_PROTOCOL` | `kafka.security_protocol` | `PLAINTEXT` |
| `DFE_ARCHIVER_KAFKA_SASL_MECHANISM` | `kafka.sasl_mechanism` | unset, or `PLAIN` when a user and password are set |
| `DFE_ARCHIVER_KAFKA_SASL_USER` | `kafka.sasl_username` | - |
| `DFE_ARCHIVER_KAFKA_SASL_PASSWORD` | `kafka.sasl_password` | - |
| `DFE_ARCHIVER_KAFKA_TLS_CA_PATHS` | `kafka.tls.ca_paths` with `trust: bundle`, comma-separated | - |
| `DFE_ARCHIVER_KAFKA_ALLOW_INSECURE_TRANSPORT` | `kafka.allow_insecure_transport` | `false` |
| `DFE_ARCHIVER_DLQ_ENABLED` | `dlq.enabled`. Always off on `grpc` | `true` |
| `DFE_ARCHIVER_DLQ_MODE` | `dlq.mode` | `cascade` |
| `DFE_ARCHIVER_DLQ_TOPIC` | `dlq.kafka.common_topic`, one topic for every entry | `dfe_archiver_dlq` |
| `DFE_ARCHIVER_DESTINATION` | `archive.destination` | unset, so the archiver idles |
| `DFE_ARCHIVER_PATH_TEMPLATE` | `archive.path_template` | `{year}/{month}/{day}/{hour}` |
| `DFE_ARCHIVER_COMPRESSION_CODEC` | `compression.codec`, any case. An unknown one stops startup | `zstd` |
| `DFE_ARCHIVER_FLUSH_BYTES` | `buffer.flush_bytes` | `1048576` |
| `DFE_ARCHIVER_FLUSH_INTERVAL_SECS` | `buffer.flush_age_secs` | `60` |
| `DFE_ARCHIVER_MULTIPART_CHUNK_SIZE` | `archive.multipart_chunk_size` | `8388608` |
| `DFE_ARCHIVER_SPOOL_DIR` | `buffer.spool_dir` | `/var/spool/dfe/archiver` |
| `DFE_ARCHIVER_S3_BUCKET` | `archive.s3.bucket` | the destination URL's |
| `DFE_ARCHIVER_S3_REGION` | `archive.s3.region` | `AWS_REGION`, `AWS_DEFAULT_REGION`, else `us-east-1` |
| `DFE_ARCHIVER_S3_ACCESS_KEY_ID` | `archive.s3.access_key_id` | the AWS credential chain |
| `DFE_ARCHIVER_S3_SECRET_ACCESS_KEY` | `archive.s3.secret_access_key` | the AWS credential chain |
| `DFE_ARCHIVER_S3_ENDPOINT` | `archive.s3.endpoint` | AWS |
| `DFE_ARCHIVER_S3_ALLOW_HTTP` | `archive.s3.allow_http` | `false` |
| `DFE_ARCHIVER_ARCHIVE_ALLOW_INSECURE_TRANSPORT` | `archive.allow_insecure_transport` | `false` |

</details>

The store SDKs read the `AWS_*`, `GOOGLE_*` and `AZURE_*` variables ([storage.md](storage.md#storage-backends)).

## scalo runtime variables

For the metrics listener `--metrics-addr` wins over `METRICS_ADDR`, and both win over `DFE_ARCHIVER_METRICS__ADDRESS` and `metrics.address`. The memory gate reads the memory guard only with `DFE_ARCHIVER_SCALING__RUNTIME_FEED=true`, and does nothing otherwise.

| Variable | Sets | Default |
|---|---|---|
| `DFE_ARCHIVER_CONFIG` | the archiver's config file, when `--config` names none | - |
| `DFE_ARCHIVER_MEMORY_LIMIT_BYTES` | the memory guard's limit. `0` reads it from the cgroup | `0` |
| `DFE_ARCHIVER_MEMORY_PRESSURE_THRESHOLD` | share of the limit at which the guard reports pressure | `0.8` |
| `DFE_ARCHIVER_MEMORY_CGROUP_HEADROOM` | share of the cgroup limit the guard takes as its limit | `0.85` |
| `DFE_ARCHIVER_SELF_REGULATION__ENABLED` | `false` stops intake pausing under pressure | `true` |
| `DFE_ARCHIVER_SCALING__ENABLED` | `false` holds `scaling_pressure` at 0 | `true` |
| `DFE_ARCHIVER_SCALING__MEMORY_GATE_THRESHOLD` | share of the limit at which pressure reads 100 | `0.8` |
| `DFE_ARCHIVER_VERSION_CHECK__ENABLED` | `false` stops the version check against releases.hyperi.io | `true` |
| `DFE_ARCHIVER_METRICS__ADDRESS` | the metrics listener's address | `0.0.0.0:9090` |
| `LOG_LEVEL`, `--log-level` | log level. `-v` is `debug`, `-q` is `error` | `info` |
| `LOG_FORMAT`, `--log-format` | `json`, `text` or `auto` | `auto` |
| `TOKIO_WORKER_THREADS` | Tokio worker threads, never fewer than 2 | the CPUs available |
