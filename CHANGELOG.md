# Changelog

Rendered by CI and committed back at the end of a release -- do not edit by
hand. Release notes also appear on the GitHub Releases page, one per tag.

## [1.7.56](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.55...v1.7.56) (2026-12-22)

### What's Changed
* fix(routing): read fields with grippo json::Paths by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/211
* fix: rebuild on scalo 2.14.54 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/212
* fix: rebuild on scalo 2.14.55 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/213
* fix(deps): use grippo's JSON paths through scalo by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/214
* fix(docs): split storage out of internals.md by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/215
* fix(deps): let scalo choose rdkafka's linking feature by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/216
* fix: rebuild on scalo 2.14.64 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/218
* fix(ci): grant id-token write for release signing by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/220
* fix: read the config file through scalo's cascade by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/222
* fix: serve the gRPC Push listener over TLS by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/219
* fix: lock a test container's low port before Docker binds it by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/221
* fix(deps): move to scalo 2.14.68 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/223
* fix(archiver): release held files with tokens from recv by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/225
* fix(security): move serde_json to 1.0.157 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/226
* fix(tls): take object store client TLS from scalo by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/227
* fix(grpc): add allow_insecure_transport opt-in by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/228
* fix(bench): skip compression ratios with --list by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/229
* fix(tls): move to scalo 2.14.73 and cnsa2 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/230
* fix(deps): move to scalo 2.14.74 and grippo 0.4.0 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/231
* fix(deps): move serde to 1.0.230 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/232
* fix: read routing fields through grippo's thread scratch by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/233
* fix(docs): drop the dead CONTRIBUTING link by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/234
* fix(buffer): drop the unread HotBuffer last_access field by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/235
* perf(buffer): skip LRU reorder for the last key by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/236
* perf(io): keep the transport's payload buffer by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/237
* fix(security): refuse a staged manifest whose block sizes wrap by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/238
* fix(security): cap routed values and decompressed block size by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/239
* test(fuzz): add archiver fuzz targets and a seed smoke test by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/240
* fix(deps): update redpandadata/redpanda Docker tag to v26.2.8 by @renovate[bot] in https://github.com/hyperi-io/dfe-archiver/pull/241
* fix: move to scalo 2.14.81 and grippo 0.5.0 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/244
* fix(deps): move to grippo 0.5.1 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/245
* fix(deps): move to grippo 0.5.4 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/246
* fix: log the records of a closed archive file by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/247
* fix: drop dead code and unused archiver features by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/248
* fix: load config through scalo's load_typed by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/249
* fix(docs): refresh diagrams to the house style by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/251
* test(bench): add the instr bench on bench-harness by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/252
* fix: move to scalo 2.14.83 and grippo 0.5.7 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/253
* fix(deps): move to scalo 2.14.84 and grippo 0.5.10 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/254

## [1.7.55](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.54...v1.7.55) (2026-12-01)

### What's Changed
* fix(docs): set the house diagram frontmatter by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/208
* fix: rebuild on scalo 2.14.48 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/209
* fix: rebuild on scalo 2.14.52 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/210

## [1.7.54](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.53...v1.7.54) (2026-11-28)

### What's Changed
* fix(deps): replace chrono with jiff and std by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/195
* fix(pgo): use the configured shutdown grace by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/199
* fix(pgo): drop the script's profraw check by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/200
* fix(deps): update redpandadata/redpanda Docker tag to v26.2.7 by @renovate[bot] in https://github.com/hyperi-io/dfe-archiver/pull/196
* fix(deps): update rust-dependencies by @renovate[bot] in https://github.com/hyperi-io/dfe-archiver/pull/197
* fix(deps): update Rust crate aws-sdk-s3 to >=1.159.0, <2 by @renovate[bot] in https://github.com/hyperi-io/dfe-archiver/pull/198
* fix: rebuild on scalo 2.14.34 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/201
* fix: rebuild on scalo 2.14.36 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/202
* fix: rebuild on scalo 2.14.37 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/203
* fix: rebuild on scalo 2.14.38 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/204
* fix: rebuild on scalo 2.14.39 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/205
* fix(tls): move the Kafka CA to scalo's tls section by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/206
* fix: bound the drain and narrow store refusals by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/207

## [1.7.53](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.52...v1.7.53) (2026-11-23)

### What's Changed
* fix(ci): default main releases to candidates by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/192
* fix: rebuild on scalo 2.14.33 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/193
* fix(deps): url 2.5.9 for RUSTSEC-2026-0592 by @catinspace-au in https://github.com/hyperi-io/dfe-archiver/pull/194

## [1.7.52](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.51...v1.7.52) (2026-11-19)

### Bug Fixes

* **archiver:** rebuild on scalo 2.14.32 ([ecee9ef](https://github.com/hyperi-io/dfe-archiver/commit/ecee9ef70e4eb7cb3bb003358465f1d92578e72b))
* **build:** inherit the workspace description in the binary crate ([#180](https://github.com/hyperi-io/dfe-archiver/issues/180)) ([d669b96](https://github.com/hyperi-io/dfe-archiver/commit/d669b964c0eb1ecbdcab291cfe192474fef6f586))
* **config:** load archiver config and keep cloud env settings ([#182](https://github.com/hyperi-io/dfe-archiver/issues/182)) ([3f8f9f7](https://github.com/hyperi-io/dfe-archiver/commit/3f8f9f727c52d5e5e7f364d29c617bad27914a32))
* **deps:** update redpandadata/console Docker tag to v3.14.0 ([ac1a0d0](https://github.com/hyperi-io/dfe-archiver/commit/ac1a0d0a4040030ad787d2db59009c73ee9e6ba1))
* **deps:** update rust-dependencies ([94b14cc](https://github.com/hyperi-io/dfe-archiver/commit/94b14cca7610bcb5b27ff208a28b2748f7c40cc8))
* **manifest:** give the workspace a description ([#179](https://github.com/hyperi-io/dfe-archiver/issues/179)) ([3cab449](https://github.com/hyperi-io/dfe-archiver/commit/3cab4490f3401ce5e671b3ad183c898f276533a5))
* **security:** bump libz-sys to 1.1.33 ([ded0adf](https://github.com/hyperi-io/dfe-archiver/commit/ded0adfcf9bfa11e5cfdaed07f2d91af2cbabe0e))

## [1.7.51](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.50...v1.7.51) (2026-11-15)

### Bug Fixes

* **deps:** take rustix 1.1.6 and drop the crypto-bigint ignore ([9fe0246](https://github.com/hyperi-io/dfe-archiver/commit/9fe0246ea357902518beaff2a67df7fa5b303120))
* **scalo:** rebuild on 2.14.30 ([#178](https://github.com/hyperi-io/dfe-archiver/issues/178)) ([dd7ab78](https://github.com/hyperi-io/dfe-archiver/commit/dd7ab78fdd0b062fa3e092a50f9cad1ac8cee69d))

## [1.7.50](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.49...v1.7.50) (2026-11-11)

### Bug Fixes

* **buffer:** take the spool caps from config or the volume limit ([10bcb8f](https://github.com/hyperi-io/dfe-archiver/commit/10bcb8fdfde863954e787ac180bf9bebdc280d7c))

## [1.7.49](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.48...v1.7.49) (2026-11-10)

### Bug Fixes

* **archiver:** rebuild on scalo 2.14.29 ([8e67c45](https://github.com/hyperi-io/dfe-archiver/commit/8e67c458e3088e7675ab79146c333c2fc8686880))

## [1.7.48](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.47...v1.7.48) (2026-11-10)

### Bug Fixes

* **archiver:** rebuild on scalo 2.14.28 ([#168](https://github.com/hyperi-io/dfe-archiver/issues/168)) ([3104741](https://github.com/hyperi-io/dfe-archiver/commit/3104741bbf7f01cf64454d40ef49841b23bd345f))
* **ci:** drop Namespace runners, add test-tier ([3423911](https://github.com/hyperi-io/dfe-archiver/commit/3423911971432399669ca5f486ec67ca86b3adea))

## [1.7.47](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.46...v1.7.47) (2026-11-09)

### Bug Fixes

* **deps:** update Rust crate aws-sdk-s3 to >=1.157.0, <2 ([#165](https://github.com/hyperi-io/dfe-archiver/issues/165)) ([febd240](https://github.com/hyperi-io/dfe-archiver/commit/febd240eeb2ab246023d5b195f0090f37352305e))
* **scalo:** rebuild on scalo 2.14.27 ([cb26f10](https://github.com/hyperi-io/dfe-archiver/commit/cb26f10ba653eb7706c9afdf090bb24d10b28292))

## [1.7.46](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.45...v1.7.46) (2026-11-03)

### Bug Fixes

* **archiver:** drop the legacy env-name shim ([651d999](https://github.com/hyperi-io/dfe-archiver/commit/651d9998a52708cddf5355922219c8fa20a97ee6)), closes [#950](https://github.com/hyperi-io/dfe-archiver/issues/950) [#1056](https://github.com/hyperi-io/dfe-archiver/issues/1056) [#342](https://github.com/hyperi-io/dfe-archiver/issues/342)
* **deps:** update pulldown-cmark to 0.13.6 ([2f1e75a](https://github.com/hyperi-io/dfe-archiver/commit/2f1e75a56f49b92cd87ae542753eec95de85331c))
* rebuild on scalo 2.14.26 ([5098327](https://github.com/hyperi-io/dfe-archiver/commit/5098327d9668a4ea84b9cc4453e307245749941e))

## [1.7.45](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.44...v1.7.45) (2026-11-02)

### Bug Fixes

* **image:** restore curl for wait-for-engine ([6394241](https://github.com/hyperi-io/dfe-archiver/commit/639424186e2f39312a2c0214340e5a63c0490c90))

## [1.7.44](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.43...v1.7.44) (2026-11-02)

### Bug Fixes

* read env under DFE_ARCHIVER_, keep old names ([ab03710](https://github.com/hyperi-io/dfe-archiver/commit/ab037100146e53ceff0bb9ee5802b8796b8a7679))

## [1.7.43](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.42...v1.7.43) (2026-11-02)

### Bug Fixes

* **archiver:** fix data loss ([#157](https://github.com/hyperi-io/dfe-archiver/issues/157)) ([cdea363](https://github.com/hyperi-io/dfe-archiver/commit/cdea36391d55d5b6e3d4669a432068f3f49de0c8))

## [1.7.42](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.41...v1.7.42) (2026-10-31)

### Bug Fixes

* name the store's error, keep the URL bucket, start with a staged backlog ([#152](https://github.com/hyperi-io/dfe-archiver/issues/152)) ([b654533](https://github.com/hyperi-io/dfe-archiver/commit/b6545334e9e97b7c9fe9b90b93ecd307a8541198))
* rebuild on scalo 2.14.23 and run Quality on ARC ([0d7f0d7](https://github.com/hyperi-io/dfe-archiver/commit/0d7f0d7313000413f6e709c5dfe4d1f6b215b69c))
* take libz-sys 1.1.31 for RUSTSEC-2026-0418 ([#150](https://github.com/hyperi-io/dfe-archiver/issues/150)) ([14ac54d](https://github.com/hyperi-io/dfe-archiver/commit/14ac54d4ccb5f6463aa6c957b0a4283007449cbe))

## [1.7.41](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.40...v1.7.41) (2026-10-29)

### Bug Fixes

* 2.2.2 round on scalo 2.14.22 ([#149](https://github.com/hyperi-io/dfe-archiver/issues/149)) ([e94e3a6](https://github.com/hyperi-io/dfe-archiver/commit/e94e3a67c091cd77f67a0ce5ca091f55e37bcfe8))
* bring the clippy config to the baseline ([#148](https://github.com/hyperi-io/dfe-archiver/issues/148)) ([46dc57f](https://github.com/hyperi-io/dfe-archiver/commit/46dc57ffdd7b897bfea2a3210cdcabbd0fabdb02))

## [1.7.40](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.39...v1.7.40) (2026-10-28)

### Bug Fixes

* declare the repo classification as product ([#144](https://github.com/hyperi-io/dfe-archiver/issues/144)) ([df0f028](https://github.com/hyperi-io/dfe-archiver/commit/df0f0288a7e1a7fc6bca1de3e207e8915b950fcc))
* **deps:** update aws sdk and s3-compatible servers ([#136](https://github.com/hyperi-io/dfe-archiver/issues/136)) ([1569914](https://github.com/hyperi-io/dfe-archiver/commit/15699145c52b95edd139ba43761986dc9deafe62))
* **deps:** update fsouza/fake-gcs-server Docker tag to v1.56.1 ([#139](https://github.com/hyperi-io/dfe-archiver/issues/139)) ([2ba487b](https://github.com/hyperi-io/dfe-archiver/commit/2ba487b4db9fcdaebc7867b2c5b77d5dee69eaa5))
* **deps:** update mcr.microsoft.com/azure-storage/azurite Docker tag to v3.37.0 ([#141](https://github.com/hyperi-io/dfe-archiver/issues/141)) ([8b4d8bb](https://github.com/hyperi-io/dfe-archiver/commit/8b4d8bb80254404c4a897883185c09c727a02327))
* **deps:** update redpandadata/console Docker tag to v3.13.1 ([#135](https://github.com/hyperi-io/dfe-archiver/issues/135)) ([076462d](https://github.com/hyperi-io/dfe-archiver/commit/076462dc0fc3afe95e79542a7a4d5096a921f194))
* **deps:** update redpandadata/redpanda Docker tag to v26.2.6 ([#137](https://github.com/hyperi-io/dfe-archiver/issues/137)) ([74cf039](https://github.com/hyperi-io/dfe-archiver/commit/74cf039b697c08697e9afc1edf0833b0c018dd0a))
* **deps:** update Rust crate aws-sdk-s3 to >=1.155.0, <2 ([#142](https://github.com/hyperi-io/dfe-archiver/issues/142)) ([28d943c](https://github.com/hyperi-io/dfe-archiver/commit/28d943c25f562d9d6af8ed85b396db96d201fd27))
* **deps:** update Rust crate testcontainers to >=0.28.0, <0.29 ([#140](https://github.com/hyperi-io/dfe-archiver/issues/140)) ([3cad7a0](https://github.com/hyperi-io/dfe-archiver/commit/3cad7a0e4364764aac46783231828eb26c6c538f))
* **deps:** update rust-dependencies ([#138](https://github.com/hyperi-io/dfe-archiver/issues/138)) ([124b7a5](https://github.com/hyperi-io/dfe-archiver/commit/124b7a518532c0a784b348bfda98aef62cb0dd07))
* **deps:** update rust-dependencies ([#143](https://github.com/hyperi-io/dfe-archiver/issues/143)) ([5e175a0](https://github.com/hyperi-io/dfe-archiver/commit/5e175a0d5ea0d2fbdfaca614177db6d8f8ef93bc))
* rebuild on scalo 2.14.21 ([#146](https://github.com/hyperi-io/dfe-archiver/issues/146)) ([e706b03](https://github.com/hyperi-io/dfe-archiver/commit/e706b0336fb120a1009b4beb4d93402bc102fa21))

## [1.7.39](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.38...v1.7.39) (2026-10-24)

### Bug Fixes

* take scalo 2.14.20 and ctutils 0.4.5 ([#134](https://github.com/hyperi-io/dfe-archiver/issues/134)) ([b36c4be](https://github.com/hyperi-io/dfe-archiver/commit/b36c4bed2e8e0f4fb3979ab7f60a3d22b08664cf))

## [1.7.38](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.37...v1.7.38) (2026-10-21)

### Bug Fixes

* key the archive path on _org_id, default org on a blank one ([#132](https://github.com/hyperi-io/dfe-archiver/issues/132)) ([f198c80](https://github.com/hyperi-io/dfe-archiver/commit/f198c80d093bb21f982a0523f221d24d92d63bbb))

## [1.7.37](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.36...v1.7.37) (2026-10-20)

### Bug Fixes

* default grpc.listen to 0.0.0.0:6000 ([64c77bf](https://github.com/hyperi-io/dfe-archiver/commit/64c77bf0330101defc5064171100f3dd5788e5c5))
* discover every topic when topic_include is unset ([939914f](https://github.com/hyperi-io/dfe-archiver/commit/939914ff5e79a972a6a40002cc6681dc24870b45))
* rebuild on scalo 2.14.18 ([#131](https://github.com/hyperi-io/dfe-archiver/issues/131)) ([c89967a](https://github.com/hyperi-io/dfe-archiver/commit/c89967a1251b12cd2eab25639ee63e9384d75a0c))

## [1.7.36](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.35...v1.7.36) (2026-10-17)

### Bug Fixes

* rebuild on scalo 2.14.17 ([15a881d](https://github.com/hyperi-io/dfe-archiver/commit/15a881db5ef566ace745ec8bc6d53df540cf8792))
* route gRPC records by _source ([#127](https://github.com/hyperi-io/dfe-archiver/issues/127)) ([66e5812](https://github.com/hyperi-io/dfe-archiver/commit/66e581231650a1e5232ac30c554c5083e2f4609a)), closes [#126](https://github.com/hyperi-io/dfe-archiver/issues/126)

## [1.7.35](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.34...v1.7.35) (2026-10-15)

### Bug Fixes

* rebuild on scalo 2.14.15 and rustls 0.23.46 ([1d53af7](https://github.com/hyperi-io/dfe-archiver/commit/1d53af79bd55183ee634ffd6fe3091ffffefc1b7))

## [1.7.34](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.33...v1.7.34) (2026-10-14)

### Bug Fixes

* pull test images before the e2e tests run ([#121](https://github.com/hyperi-io/dfe-archiver/issues/121)) ([5aed1d8](https://github.com/hyperi-io/dfe-archiver/commit/5aed1d87a834c57d681b54e793bc13506b46f9c7))
* rebuild on scalo 2.14.13 and parse YAML through it ([#124](https://github.com/hyperi-io/dfe-archiver/issues/124)) ([b6d5fd1](https://github.com/hyperi-io/dfe-archiver/commit/b6d5fd1e3e8a866f95f40b16d1dea2364bb6e795))

## [1.7.33](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.32...v1.7.33) (2026-10-13)

### Bug Fixes

* read kafka.librdkafka_overrides ([#120](https://github.com/hyperi-io/dfe-archiver/issues/120)) ([3d02e30](https://github.com/hyperi-io/dfe-archiver/commit/3d02e304c9f37f0d47947f0472861c94d1334758)), closes [#118](https://github.com/hyperi-io/dfe-archiver/issues/118)

## [1.7.32](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.31...v1.7.32) (2026-10-12)

### Bug Fixes

* rebuild on scalo 2.14.9 ([e2df894](https://github.com/hyperi-io/dfe-archiver/commit/e2df8944b9641e640bdcc367a9a2994dd9f680d6))

## [1.7.31](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.30...v1.7.31) (2026-10-11)

### Bug Fixes

* move to scalo 2.14.6, drop emit-helm ([afdd5c2](https://github.com/hyperi-io/dfe-archiver/commit/afdd5c22d2471cc9ae161cf417066fcfecb593f1))

## [1.7.30](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.29...v1.7.30) (2026-10-10)

### Bug Fixes

* set the OCI title on the archiver deployment contract ([#115](https://github.com/hyperi-io/dfe-archiver/issues/115)) ([33a0981](https://github.com/hyperi-io/dfe-archiver/commit/33a098184bf29460a58421f10180679f52918c4e))

## [1.7.29](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.28...v1.7.29) (2026-10-09)

### Bug Fixes

* emit deployment contract v4 ([#113](https://github.com/hyperi-io/dfe-archiver/issues/113)) ([ef55b76](https://github.com/hyperi-io/dfe-archiver/commit/ef55b76a5393a70d6ce7a22cc468631243a6aa57))
* read only the working directory's .env ([#114](https://github.com/hyperi-io/dfe-archiver/issues/114)) ([fc83947](https://github.com/hyperi-io/dfe-archiver/commit/fc839477f6abd4e4ed82eb5b8cd1daff767e5f4a))

## [1.7.28](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.27...v1.7.28) (2026-10-06)

### Bug Fixes

* clear clippy 1.99 lints ([#111](https://github.com/hyperi-io/dfe-archiver/issues/111)) ([e5d0bbb](https://github.com/hyperi-io/dfe-archiver/commit/e5d0bbbcccbbb60a1a9fec001e66c34fc2f203bc))
* correct roll interval, spool dir and scalo doc claims ([#110](https://github.com/hyperi-io/dfe-archiver/issues/110)) ([11e26aa](https://github.com/hyperi-io/dfe-archiver/commit/11e26aa39eb85d0245e6e48dba0aedf6423d3391))
* honour the version-check opt-out in the config file ([#107](https://github.com/hyperi-io/dfe-archiver/issues/107)) ([33143c3](https://github.com/hyperi-io/dfe-archiver/commit/33143c357f0a3d4ba527f9e305d88812076354e7))
* **io:** drop the second stats-only consumer ([#106](https://github.com/hyperi-io/dfe-archiver/issues/106)) ([d13279f](https://github.com/hyperi-io/dfe-archiver/commit/d13279f71be0ddebc77e8a70e0f4dc912df28bc7))
* move to scalo 2.14.1 and turn PGO and BOLT on for GA ([#112](https://github.com/hyperi-io/dfe-archiver/issues/112)) ([8ad716e](https://github.com/hyperi-io/dfe-archiver/commit/8ad716eddd0592bfdfed78684b7ea1178f4c9c31))
* non-root pgo workload, 300 s direct-path roll ([#109](https://github.com/hyperi-io/dfe-archiver/issues/109)) ([245c3f3](https://github.com/hyperi-io/dfe-archiver/commit/245c3f3e3eaa5ebc0829cb0475bc77ad47d4cfd4)), closes [#103](https://github.com/hyperi-io/dfe-archiver/issues/103) [#79](https://github.com/hyperi-io/dfe-archiver/issues/79) [#99](https://github.com/hyperi-io/dfe-archiver/issues/99)
* **test:** run the Kafka test broker on the JVM image ([#108](https://github.com/hyperi-io/dfe-archiver/issues/108)) ([c5738b6](https://github.com/hyperi-io/dfe-archiver/commit/c5738b6674ea04c67f8809e6440e0ba6fe7bf141))

## [1.7.27](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.26...v1.7.27) (2026-09-27)

### Bug Fixes

* rebuild on scalo 2.13.1 ([ea60192](https://github.com/hyperi-io/dfe-archiver/commit/ea60192859f67a8de6ca7d468806b68f2594f3f4))
* stop naming our dev cluster in test docs ([#101](https://github.com/hyperi-io/dfe-archiver/issues/101)) ([def59d8](https://github.com/hyperi-io/dfe-archiver/commit/def59d82cafe3eb4ced1b9cbdaf82d13d60f6ddc))
* **test:** retry committed offsets until the group coordinator is ready ([#104](https://github.com/hyperi-io/dfe-archiver/issues/104)) ([d897793](https://github.com/hyperi-io/dfe-archiver/commit/d897793a2931e27f38b0bc605f9c2a1d43aba882))

## [1.7.26](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.25...v1.7.26) (2026-09-27)

### Bug Fixes

* **archiver:** hold Kafka offsets until the archive file is durable ([#98](https://github.com/hyperi-io/dfe-archiver/issues/98)) ([e8fd4f7](https://github.com/hyperi-io/dfe-archiver/commit/e8fd4f7314090e45e93dd1df998cfa0a5e393808))
* **metrics:** count records and bytes written once ([#97](https://github.com/hyperi-io/dfe-archiver/issues/97)) ([6d77b54](https://github.com/hyperi-io/dfe-archiver/commit/6d77b54ce826a62fb4e3a8b1de4e7e82314a738f))

## [1.7.25](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.24...v1.7.25) (2026-09-24)

### Bug Fixes

* **archiver:** hold the offset floor across per-org buffers ([#95](https://github.com/hyperi-io/dfe-archiver/issues/95)) ([799cf8a](https://github.com/hyperi-io/dfe-archiver/commit/799cf8acbbc4fc940dc1795b4e381146293b2ec2)), closes [#82](https://github.com/hyperi-io/dfe-archiver/issues/82) [#83](https://github.com/hyperi-io/dfe-archiver/issues/83)
* rebuild on scalo 2.12.9 ([e5190b0](https://github.com/hyperi-io/dfe-archiver/commit/e5190b0c0c43a88d705d95dfc1a42f71f8a9114c))

## [1.7.24](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.23...v1.7.24) (2026-09-24)

### Bug Fixes

* rebuild on scalo 2.12.7 ([5a9617c](https://github.com/hyperi-io/dfe-archiver/commit/5a9617c66160acbd1329ea255a2e97fc48c81ca8))

## [1.7.23](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.22...v1.7.23) (2026-09-24)

### Bug Fixes

* **ci:** skip PGO and BOLT for the rc.14 workstream ([#92](https://github.com/hyperi-io/dfe-archiver/issues/92)) ([b4bfa15](https://github.com/hyperi-io/dfe-archiver/commit/b4bfa159e3ff4abfed4d22baa81ee61ebaf8a980))
* **deps:** move rustls off RUSTSEC-2026-0285 and chacha20 off a yank ([#91](https://github.com/hyperi-io/dfe-archiver/issues/91)) ([72648db](https://github.com/hyperi-io/dfe-archiver/commit/72648db1c5aae744eabdf127e89a883d30d9665b))
* **deps:** move to scalo 2.12.3 for the KEDA Kafka trigger ([#80](https://github.com/hyperi-io/dfe-archiver/issues/80)) ([185f12e](https://github.com/hyperi-io/dfe-archiver/commit/185f12e8983c388886517605f5596e2483a41b1c))
* **docs:** move the architecture doc under docs/ and add the README Context section ([#86](https://github.com/hyperi-io/dfe-archiver/issues/86)) ([804d6d4](https://github.com/hyperi-io/dfe-archiver/commit/804d6d4172b27ce187d68c1e843689c3cc6cbf18))
* **docs:** name scalo, not rustlib ([#90](https://github.com/hyperi-io/dfe-archiver/issues/90)) ([459d942](https://github.com/hyperi-io/dfe-archiver/commit/459d942b74679a76396e1fbe5068925f690bf79f))
* give the archiver spool a config key with an absolute default ([9f8fbb8](https://github.com/hyperi-io/dfe-archiver/commit/9f8fbb817f43317e850aee096cbe3f013f20c556)), closes [hyperi-io/scalo-rs#107](https://github.com/hyperi-io/scalo-rs/issues/107) [#29](https://github.com/hyperi-io/dfe-archiver/issues/29) [scalo-rs#59](https://github.com/hyperi-io/scalo-rs/issues/59) [#93](https://github.com/hyperi-io/dfe-archiver/issues/93) [hyperi-ci#134](https://github.com/hyperi-io/hyperi-ci/issues/134)
* keep a tokio worker for the probe surface and record the transport menu ([44e660e](https://github.com/hyperi-io/dfe-archiver/commit/44e660e000f82f405eae4456e29e87e5646c1e15)), closes [scalo-rs#10](https://github.com/hyperi-io/scalo-rs/issues/10) [#56](https://github.com/hyperi-io/dfe-archiver/issues/56)
* rebuild on scalo 2.12.6 with release consent ([d9cb3a2](https://github.com/hyperi-io/dfe-archiver/commit/d9cb3a246a62adce4046d8357c4202f52dbd5a07))
* reject unknown path placeholders, count routing fallbacks and roll on the timer ([d2f27a6](https://github.com/hyperi-io/dfe-archiver/commit/d2f27a65e8a007c5b67a7c6ab1db879a13a8e83a)), closes [#48](https://github.com/hyperi-io/dfe-archiver/issues/48) [#59](https://github.com/hyperi-io/dfe-archiver/issues/59) [#53](https://github.com/hyperi-io/dfe-archiver/issues/53) [#25](https://github.com/hyperi-io/dfe-archiver/issues/25)
* report the release version, the files created and the reloads that need a restart ([e22abf5](https://github.com/hyperi-io/dfe-archiver/commit/e22abf5cd770937d78dc028958ddcfce8e48f1bd)), closes [#65](https://github.com/hyperi-io/dfe-archiver/issues/65) [#49](https://github.com/hyperi-io/dfe-archiver/issues/49) [#64](https://github.com/hyperi-io/dfe-archiver/issues/64) [#68](https://github.com/hyperi-io/dfe-archiver/issues/68) [#69](https://github.com/hyperi-io/dfe-archiver/issues/69) [#70](https://github.com/hyperi-io/dfe-archiver/issues/70)

## [1.7.22](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.21...v1.7.22) (2026-09-12)

### Bug Fixes

* rebuild on scalo 2.12.2 ([5dadc69](https://github.com/hyperi-io/dfe-archiver/commit/5dadc69e59eade49b5f73a5c82ceed81776c5a9d))

## [1.7.21](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.20...v1.7.21) (2026-09-10)

### Bug Fixes

* **config:** make the deployment's env vars reach the settings they name ([8365f44](https://github.com/hyperi-io/dfe-archiver/commit/8365f44ea09fd8bd9666068aa9f5128e3ae4923d))
* **health:** prove the archive sink answers before claiming healthy ([63b4023](https://github.com/hyperi-io/dfe-archiver/commit/63b4023f3de776b26fda180ca7a91e8085be34d0))

## [1.7.20](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.19...v1.7.20) (2026-09-09)

### Bug Fixes

* the archiver idles until configured and receives on direct ([732f1be](https://github.com/hyperi-io/dfe-archiver/commit/732f1be878021a85ea4ceab30d94dde08c5786ac))

## [1.7.19](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.18...v1.7.19) (2026-08-28)

### Bug Fixes

* clear local quality gate findings ([6d21091](https://github.com/hyperi-io/dfe-archiver/commit/6d210912ed37cf44576acecac1927d31ffe67618))
* default to split on expression with org_id (instead of topic) ([3d04ac4](https://github.com/hyperi-io/dfe-archiver/commit/3d04ac47cf8662af15cfb6b7309dc38a8fa12962))
* version check on by default via the releases endpoint ([bce6932](https://github.com/hyperi-io/dfe-archiver/commit/bce6932d5eeceb8bd9d10108490c73fa5ea7a382))

## [1.7.18](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.17...v1.7.18) (2026-08-27)

### Bug Fixes

* never overwrite an existing archive file ([8ff3bb8](https://github.com/hyperi-io/dfe-archiver/commit/8ff3bb8f1a9ac1632a6de1951041d0ed7c8592b0))
* reset archive file sequence per hour ([caa7a36](https://github.com/hyperi-io/dfe-archiver/commit/caa7a36fa6d881de1db8926a8993485906480049))
* scalo 2.10.14 + startup version check ([b974c3d](https://github.com/hyperi-io/dfe-archiver/commit/b974c3d67d067f5b80b0166e9792acf4e25ed181))

## [1.7.17](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.16...v1.7.17) (2026-08-23)

### Bug Fixes

* **ci:** pin LOG_FORMAT=json for the PGO workload ([3d885ce](https://github.com/hyperi-io/dfe-archiver/commit/3d885ce960b9a79a471e62903f9d6ce3ace5af42))
* **deps:** adopt scalo 2.10.13 ([#51](https://github.com/hyperi-io/dfe-archiver/issues/51)) ([6c6dd35](https://github.com/hyperi-io/dfe-archiver/commit/6c6dd35120a25a0c79b80b740096aebb105d5276))

## [1.7.16](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.15...v1.7.16) (2026-08-18)

## [1.7.15](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.14...v1.7.15) (2026-08-18)

## [1.7.14](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.13...v1.7.14) (2026-08-18)

## [1.7.13](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.12...v1.7.13) (2026-08-17)

## [1.7.12](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.11...v1.7.12) (2026-08-04)

## [1.7.11](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.10...v1.7.11) (2026-08-03)

## [1.7.3](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.2...v1.7.3) (2026-05-28)


### Bug Fixes

* adopt v2.7.1 DLQ API (Dlq::spawn + queue-admission send semantics) ([2dd55ee](https://github.com/hyperi-io/dfe-archiver/commit/2dd55ee4bdfb354af4e27296001ba8451349cb72))
* **ci:** correct stale Kafka references in PGO workload header (now Redpanda) ([646eb0b](https://github.com/hyperi-io/dfe-archiver/commit/646eb0b09f0f60bb8924735a292127dbd27ca681))
* **ci:** detect archiver readiness from log line, not unreliable /readyz probe ([36a6d9f](https://github.com/hyperi-io/dfe-archiver/commit/36a6d9f90bc0438376b287bda44dcc08c33fd758))
* **ci:** pre-create Redpanda topic for PGO workload (no auto-create on consumer subscribe) ([afab57b](https://github.com/hyperi-io/dfe-archiver/commit/afab57b126be86cf3057a81db669cc4ba13eda43))
* **ci:** use Redpanda (dev-container, 512M) for PGO workload broker; Kafka JVM OOMs 4GB runners ([546a0e6](https://github.com/hyperi-io/dfe-archiver/commit/546a0e66136a4e381b4586f8606ab13788b383c1))
* **deps:** adopt rustlib v2.8.0 — final call sites ([c0c340b](https://github.com/hyperi-io/dfe-archiver/commit/c0c340b3c9018d0676c023549806b04f2a99fb8a))
* **deps:** adopt rustlib v2.8.0 — remaining call sites ([962fb05](https://github.com/hyperi-io/dfe-archiver/commit/962fb05c62c9cc81fe867dfe75b67ff456b39bab))
* **deps:** adopt rustlib v2.8.0 — typed metric label enums + generate_*() extra arg ([aad32d4](https://github.com/hyperi-io/dfe-archiver/commit/aad32d4695025faebab812c394b2ced51fafb434))
* **deps:** bump hyperi-rustlib to >=2.7.1 ([8af5489](https://github.com/hyperi-io/dfe-archiver/commit/8af548937a227040856be303a66e5fbd35de7c30))
* **deps:** bump hyperi-rustlib to >=2.8.0 ([9bbd234](https://github.com/hyperi-io/dfe-archiver/commit/9bbd2343b727e8c66d603390a457327a81a5ea52))
* **release:** force patch bump v1.7.3 ([cb37d69](https://github.com/hyperi-io/dfe-archiver/commit/cb37d69c3fdf5e83283f56751102a5137833060a))
* **release:** force patch bump v1.7.4 ([5101868](https://github.com/hyperi-io/dfe-archiver/commit/5101868435d8cc63bcee5e1ca28db45b0c71c77f))

## [1.7.2](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.1...v1.7.2) (2026-05-07)


### Bug Fixes

* **release:** force patch bump v1.7.2 ([0a468f6](https://github.com/hyperi-io/dfe-archiver/commit/0a468f6d97452677436f493daf37de79f33a9912))
* **release:** retrigger publish under hyperi-ci v2.1.5 ([7db3e85](https://github.com/hyperi-io/dfe-archiver/commit/7db3e856050f7dacdd5f6639885f04694c3c8add))

## [1.7.1](https://github.com/hyperi-io/dfe-archiver/compare/v1.7.0...v1.7.1) (2026-05-02)


### Bug Fixes

* **ci:** pgo-workload — disable DLQ file backend (unwriteable in runner) ([4524490](https://github.com/hyperi-io/dfe-archiver/commit/45244901342aaa0ddc51f67697e913d7fa8bd97c))
* **deployment:** wire DfeApp::deployment_contract trait hook + bump rustlib to >=2.7.0 ([5716880](https://github.com/hyperi-io/dfe-archiver/commit/57168801b16233581f432a788429f64ab1b06b85))
* **deps:** track rustlib 2.6.1 (cli→cli-service, worker→worker-pool) ([1864bde](https://github.com/hyperi-io/dfe-archiver/commit/1864bde75f21d65dbeb701554dc527f5720fa291))

# [1.7.0](https://github.com/hyperi-io/dfe-archiver/compare/v1.6.5...v1.7.0) (2026-04-29)


### Bug Fixes

* **ci:** unblock hyperi-ci check — gitleaks/cargo-deny allowlists, infra status ([f3bf82a](https://github.com/hyperi-io/dfe-archiver/commit/f3bf82ad69191a0f5b59eb12bf4d839841349675))
* code review batch — bound writers, drop Mutex, preserve error chain ([87c6254](https://github.com/hyperi-io/dfe-archiver/commit/87c6254cf1b52d7d3674fa6dd76665568e598237)), closes [hi#cardinality](https://github.com/hi/issues/cardinality) [hi#cardinality](https://github.com/hi/issues/cardinality)


### Features

* **ci:** wire hyperi-ci Tier 2 PGO + BOLT release optimisation ([9c9e5c0](https://github.com/hyperi-io/dfe-archiver/commit/9c9e5c0675312fcb353a6482c6a08c5ef93e1254))

## [1.6.5](https://github.com/hyperi-io/dfe-archiver/compare/v1.6.4...v1.6.5) (2026-04-16)


### Bug Fixes

* add ARCHIVER_S3_ALLOW_HTTP env var support ([7c3f831](https://github.com/hyperi-io/dfe-archiver/commit/7c3f8310ecd985d73153d7ed5effa30f5d8fc12b))
* add tests for S3 allow_http default and serde round-trip ([0f88087](https://github.com/hyperi-io/dfe-archiver/commit/0f8808765009c5c1d98e7b07f8e00d0afdef62a1))
* address security and robustness issues from code review ([e96b03a](https://github.com/hyperi-io/dfe-archiver/commit/e96b03ad795b2d99c17c97028bdd4fa68a5afe03))
* ensure e2e tests stop docker containers they started ([1fc7e2c](https://github.com/hyperi-io/dfe-archiver/commit/1fc7e2ce4240975c3072c77e71a111853c6a6ed0))
* load .env in e2e tests so they use host-configured credentials ([a615298](https://github.com/hyperi-io/dfe-archiver/commit/a6152980dd9b55391f5c635c35287a5962a2d3ab))
* redact deleted AWS access key in TODO.md (gitleaks) ([347b821](https://github.com/hyperi-io/dfe-archiver/commit/347b82156d3454757bac3311c9817ed564ae261f))

## [1.6.4](https://github.com/hyperi-io/dfe-archiver/compare/v1.6.3...v1.6.4) (2026-04-09)


### Bug Fixes

* consume staged batches by value, eliminate offset clones ([554dd5d](https://github.com/hyperi-io/dfe-archiver/commit/554dd5d1f647fb7fe4b0f62ad9376c0b43592235))
* direct-append hot buffer eliminates serialisation phase ([36b6c76](https://github.com/hyperi-io/dfe-archiver/commit/36b6c7613ae56e2f6ec906d8f957111573b92562))
* remove double Prometheus recorder installation on startup ([130c6cd](https://github.com/hyperi-io/dfe-archiver/commit/130c6cd07a250ad0fe6c64c02f39f26e9f3c0cab)), closes [#16](https://github.com/hyperi-io/dfe-archiver/issues/16)
* replace LRU VecDeque linear scan with IndexMap hash lookup ([fa00f6f](https://github.com/hyperi-io/dfe-archiver/commit/fa00f6feff3a771c5aa8c37e4bf6f11b7ed4c2e1))
* slim KafkaOffset to newtype around KafkaToken ([e197e19](https://github.com/hyperi-io/dfe-archiver/commit/e197e19da4d7744389752ceeb12df324bda074d3))
* suppress cast_possible_wrap clippy lint in test assertion ([1523bfe](https://github.com/hyperi-io/dfe-archiver/commit/1523bfec3cacd97b740f5c6c99663d9b728d8e6a))
* zero-copy kafka recv, move-based commit ([9ea19ca](https://github.com/hyperi-io/dfe-archiver/commit/9ea19ca49e76dd42cbee4a18bfb65a8a062cc7a7))


### Performance Improvements

* offload compression to spawn_blocking ([8df77cc](https://github.com/hyperi-io/dfe-archiver/commit/8df77cc40dbcdf0ec2760fe0e12f6bcd727a8b37))
* parallel message routing via rayon par_iter ([6e63357](https://github.com/hyperi-io/dfe-archiver/commit/6e63357170dfd21b29b17511f0da160f7d6cfdb3))

## [1.6.3](https://github.com/hyperi-io/dfe-archiver/compare/v1.6.2...v1.6.3) (2026-04-08)


### Bug Fixes

* remove double Prometheus recorder installation on startup ([e4b9a53](https://github.com/hyperi-io/dfe-archiver/commit/e4b9a5379c981a0bb2959c4d5be037e9ad9aa197))
* Remove unused imports (ci fix) ([6ea0c24](https://github.com/hyperi-io/dfe-archiver/commit/6ea0c24dd5658e66ac32bfae79e46adb29ed13b7))

## [1.6.2](https://github.com/hyperi-io/dfe-archiver/compare/v1.6.1...v1.6.2) (2026-04-03)


### Bug Fixes

* concurrent batch writes, parallel routing, SOC2 audit logging ([12bc9de](https://github.com/hyperi-io/dfe-archiver/commit/12bc9de4cd59710db7d29b5eea42a561a99c6b03))

## [1.6.1](https://github.com/hyperi-io/dfe-archiver/compare/v1.6.0...v1.6.1) (2026-04-02)


### Bug Fixes

* add comprehensive debug/trace logging across all pipeline stages ([44d1749](https://github.com/hyperi-io/dfe-archiver/commit/44d17495c05e0029dd97b8f29a89b6aa6cddacf9))
* add independent flush timer + fix {topic} path template ([4b87a4c](https://github.com/hyperi-io/dfe-archiver/commit/4b87a4c41d860a50e6fa7623afda34cfa23ba319))
* bump hyperi-rustlib to >=2.4.3 ([5c40044](https://github.com/hyperi-io/dfe-archiver/commit/5c4004470e7616436b24504bfbd6d00d4af148e8))
* per-destination writer locks — concurrent writes to different destinations ([f18a6df](https://github.com/hyperi-io/dfe-archiver/commit/f18a6df10029a70a60653cb0739c8c632ed92cc3))
* remove tracked target symlink — breaks CI runners ([059720e](https://github.com/hyperi-io/dfe-archiver/commit/059720e5dc7f4b939523057c7ea86def8ceb93b2))
* resolve rustlib v2.4.3 compile errors — MemoryGuardConfig import, DeploymentContract fields ([a77cc2c](https://github.com/hyperi-io/dfe-archiver/commit/a77cc2c3b0a1c593ea7f7f9db8689ce5dd55506a))
* separate route+buffer from write phase for future parallel compression ([3007549](https://github.com/hyperi-io/dfe-archiver/commit/3007549f9c820a8fc457fc4328953295d2a1a565))
* update DfeMetrics::register() to pass &MetricsManager for manifest ([af3cd11](https://github.com/hyperi-io/dfe-archiver/commit/af3cd11213ea18dd2a551355ca1478049f33198b))
* update to rustlib v2.x ServiceRuntime + releaserc breaking rule ([f65b724](https://github.com/hyperi-io/dfe-archiver/commit/f65b724ce7c8d519ce4a5312321f489dcd302b20)), closes [hyperi-ci#14](https://github.com/hyperi-ci/issues/14)

# [1.6.0](https://github.com/hyperi-io/dfe-archiver/compare/v1.5.3...v1.6.0) (2026-03-29)


### Bug Fixes

* wire compression, roll, close, and sink metrics into pipeline ([fb52298](https://github.com/hyperi-io/dfe-archiver/commit/fb52298353efa8111554afb46a1024649d82df37))


### Features

* add DLQ support via rustlib dlq module ([091abe4](https://github.com/hyperi-io/dfe-archiver/commit/091abe41098e66325dfcda03e2777682f5ffaa58))

## [1.5.3](https://github.com/hyperi-io/dfe-archiver/compare/v1.5.2...v1.5.3) (2026-03-27)


### Bug Fixes


# [1.3.0-dev.10](https://github.com/hyperi-io/dfe-archiver/compare/v1.3.0-dev.9...v1.3.0-dev.10) (2026-03-25)


### Bug Fixes

* add SensitiveString, config registry, bump rustlib 1.19.6 ([74e8abc](https://github.com/hyperi-io/dfe-archiver/commit/74e8abcaa2974041073095fa80d3fdfe10daae16))
* restructure tests to match HyperI testing standard ([6b94663](https://github.com/hyperi-io/dfe-archiver/commit/6b94663ffd1e75a33159bb636550c0b448641843))

# [1.3.0-dev.9](https://github.com/hyperi-io/dfe-archiver/compare/v1.3.0-dev.8...v1.3.0-dev.9) (2026-03-22)


### Bug Fixes

* inline Renovate config (preset resolution broken) ([3b6fedc](https://github.com/hyperi-io/dfe-archiver/commit/3b6fedccc9155802e752d336a34bb8a12dad6868))

# [1.3.0-dev.8](https://github.com/hyperi-io/dfe-archiver/compare/v1.3.0-dev.7...v1.3.0-dev.8) (2026-03-21)


### Bug Fixes

* update deps to resolve 3 security advisories ([fd6cf95](https://github.com/hyperi-io/dfe-archiver/commit/fd6cf9565d103303ee1f2fdfa39738cf01387f23))

# [1.3.0-dev.7](https://github.com/hyperi-io/dfe-archiver/compare/v1.3.0-dev.6...v1.3.0-dev.7) (2026-03-20)


### Features

* adopt DFE metrics standard with rustlib metric groups ([c9d5bc8](https://github.com/hyperi-io/dfe-archiver/commit/c9d5bc85b96baa568bc2c10a27401a1c8b952c7c))

# [1.3.0-dev.6](https://github.com/hyperi-io/dfe-archiver/compare/v1.3.0-dev.5...v1.3.0-dev.6) (2026-03-20)


### Bug Fixes

* bump hyperi-rustlib to >=1.16.7 ([aa56762](https://github.com/hyperi-io/dfe-archiver/commit/aa5676242da242e385cba8656dda8293cf5d177c))
* consolidate MetricsManager, wire readiness, add test infra ([b48e0c1](https://github.com/hyperi-io/dfe-archiver/commit/b48e0c166f4fb89eccb1afe808db2005558b3455))
* trigger CI on PRs to release branch ([19fa5ed](https://github.com/hyperi-io/dfe-archiver/commit/19fa5edb59f78c750f8ed2be504db4f8415da99e))

# [1.3.0-dev.5](https://github.com/hyperi-io/dfe-archiver/compare/v1.3.0-dev.4...v1.3.0-dev.5) (2026-03-20)


### Features

* add cgroup-aware MemoryGuard backpressure ([344a55f](https://github.com/hyperi-io/dfe-archiver/commit/344a55ff1e9bfbfea8cf35232dd5bf2712756de9))

# [1.3.0-dev.4](https://github.com/hyperi-io/dfe-archiver/compare/v1.3.0-dev.3...v1.3.0-dev.4) (2026-03-19)


### Bug Fixes

* trigger release build for GA ([1a3cfb8](https://github.com/hyperi-io/dfe-archiver/commit/1a3cfb80a5d75cbd0f0b155ccdb6442be9d6bf18))

# [1.3.0-dev.3](https://github.com/hyperi-io/dfe-archiver/compare/v1.3.0-dev.2...v1.3.0-dev.3) (2026-03-19)


### Features

* rustlib v1.16.3 observability remediation ([d84909b](https://github.com/hyperi-io/dfe-archiver/commit/d84909b8dfc6489bf13c424e976eb6ea70dd53f5))

# [1.3.0-dev.2](https://github.com/hyperi-io/dfe-archiver/compare/v1.3.0-dev.1...v1.3.0-dev.2) (2026-03-19)


### Bug Fixes

* address code review findings from Rust standards audit ([46ed024](https://github.com/hyperi-io/dfe-archiver/commit/46ed0243583e2db04f1edfa000b13bc23e188e4f))


### Features

* add config hot-reload via rustlib SharedConfig + ConfigReloader ([4b6c3e5](https://github.com/hyperi-io/dfe-archiver/commit/4b6c3e5241d7116d94f9c5f3b8bd5fb0d933ef98))

# [1.3.0-dev.1](https://github.com/hyperi-io/dfe-archiver/compare/v1.2.6-dev.3...v1.3.0-dev.1) (2026-03-18)


### Features

* add KEDA scaling metrics, DeploymentContract, and DfeApp CLI ([2ab1245](https://github.com/hyperi-io/dfe-archiver/commit/2ab1245b264ab7aef9e1272b076f9f2ae70b037b))

## [1.2.6-dev.3](https://github.com/hyperi-io/dfe-archiver/compare/v1.2.6-dev.2...v1.2.6-dev.3) (2026-03-16)


### Bug Fixes

* remove cmake-build rdkafka, add tooling config, create Dockerfile ([3498dd3](https://github.com/hyperi-io/dfe-archiver/commit/3498dd33ff809b418ed831661b524424572b5b1b))

## [1.2.6-dev.2](https://github.com/hyperi-io/dfe-archiver/compare/v1.2.6-dev.1...v1.2.6-dev.2) (2026-03-16)


### Bug Fixes

* use crates.io for hyperi-rustlib, remove transport-zenoh ([f542230](https://github.com/hyperi-io/dfe-archiver/commit/f542230c5d43f540885835ff2f11363b0ed7301e))

## [1.2.6-dev.1](https://github.com/hyperi-io/dfe-archiver/compare/v1.2.5...v1.2.6-dev.1) (2026-03-16)


### Bug Fixes

* migrate to 3-crate workspace (core, io, archiver) [skip ci] ([6079398](https://github.com/hyperi-io/dfe-archiver/commit/6079398e38f09d8caabdf94c18e78108db37b37a))
* migrate to hyperi-ci and fix clippy quality debt ([0aba816](https://github.com/hyperi-io/dfe-archiver/commit/0aba816f55db53afb625f9a128eae3175d5349cc))
* migrate to hyperi-ci from legacy ci submodule ([a6b16c3](https://github.com/hyperi-io/dfe-archiver/commit/a6b16c310ec627e460f7fd3d818d8fc85161cf2a))
* update bytes 1.11.1 (RUSTSEC-2026-0007), time 0.3.47 (RUSTSEC-2026-0009) [skip ci] ([fea31cb](https://github.com/hyperi-io/dfe-archiver/commit/fea31cb44bda84421368a213eda0ef7150a250d2))

## [1.2.5](https://github.com/hyperi-io/dfe-archiver/compare/v1.2.4...v1.2.5) (2026-03-06)


### Bug Fixes

* exclude ai, ci, docs dirs from cargo publish package [skip ci] ([e0ba986](https://github.com/hyperi-io/dfe-archiver/commit/e0ba986899e7d95a8d9cb095761af5ccf84270b2))

## [1.2.4](https://github.com/hyperi-io/dfe-archiver/compare/v1.2.3...v1.2.4) (2026-02-24)


### Bug Fixes

* comment out empty gitleaks allowlist for 8.30.0 compat ([24548b2](https://github.com/hyperi-io/dfe-archiver/commit/24548b24ca5438543efe9a18cf736172b4594158))

## [1.2.3](https://github.com/hyperi-io/dfe-archiver/compare/v1.2.2...v1.2.3) (2026-02-19)


### Bug Fixes

* add transport-zenoh support via hyperi-rustlib ([d691b30](https://github.com/hyperi-io/dfe-archiver/commit/d691b30fd41436cf3f73e0d41983b5f94ced46bc))

## [1.2.2](https://github.com/hyperi-io/dfe-archiver/compare/v1.2.1...v1.2.2) (2026-02-19)


### Bug Fixes

* add binary app build CI with cross-compilation for x86_64 and aarch64 ([245f2a4](https://github.com/hyperi-io/dfe-archiver/commit/245f2a45cae5e5b4f4b5a4fab474beeca357f4c1))
* add file sequence counter for rolling and list_prefix for storage backends ([b063f05](https://github.com/hyperi-io/dfe-archiver/commit/b063f05ebd4625161267b1ba61fca02e4bf649b0))

## [1.2.1](https://github.com/hyperi-io/dfe-archiver/compare/v1.2.0...v1.2.1) (2026-02-17)


### Bug Fixes

* use from_env() for cloud storage builders to resolve credentials from environment ([c0b2716](https://github.com/hyperi-io/dfe-archiver/commit/c0b27168374c323f4e6d52cbba8ef913f93baa35))

# [1.2.0](https://github.com/hyperi-io/dfe-archiver/compare/v1.1.5...v1.2.0) (2026-02-17)


### Features

* replace S3Backend with ObjectStoreBackend for streaming multipart uploads ([57b97a8](https://github.com/hyperi-io/dfe-archiver/commit/57b97a88f3f1e76bcb13aa0bf7490b7d5abff95c))

## [1.1.5](https://github.com/hyperi-io/dfe-archiver/compare/v1.1.4...v1.1.5) (2026-02-17)


### Bug Fixes

* complete Phase 1 with at-least-once delivery fix and test restructuring ([489510e](https://github.com/hyperi-io/dfe-archiver/commit/489510e859839cd9e3aae0d72695f000314dab6b))

## [1.1.4](https://github.com/hyperi-io/dfe-archiver/compare/v1.1.3...v1.1.4) (2026-02-17)


### Bug Fixes

* **ci:** use default runner for release workflow ([9d6072f](https://github.com/hyperi-io/dfe-archiver/commit/9d6072fcdf7a163c85f0587d8de99d57ae9be2c8))

## [1.1.3](https://github.com/hyperi-io/dfe-archiver/compare/v1.1.2...v1.1.3) (2026-02-17)


### Bug Fixes

* add typos config and fix spelling for CI quality checks ([c1ddb36](https://github.com/hyperi-io/dfe-archiver/commit/c1ddb363a174f7deec5bbb2ff095b9c5121d2a60))

## [1.1.2](https://github.com/hyperi-io/dfe-archiver/compare/v1.1.1...v1.1.2) (2026-02-17)


### Bug Fixes

* update benchmarks for hyperi-rustlib API changes ([09c10eb](https://github.com/hyperi-io/dfe-archiver/commit/09c10eb04e457bfa898cabd11655ce8f16fac2a3))

## [1.1.1](https://github.com/hypersec-io/dfe-archiver/compare/v1.1.0...v1.1.1) (2026-02-03)


### Bug Fixes

* **ci:** allow clippy warnings in release workflow for now ([0bdd57a](https://github.com/hypersec-io/dfe-archiver/commit/0bdd57af2e3d65cef59312eee3112be5835b0621))

# [1.1.0](https://github.com/hypersec-io/dfe-archiver/compare/v1.0.8...v1.1.0) (2026-02-03)


### Features

* **ci:** configure feature matrix testing with nextest ([dca88b6](https://github.com/hypersec-io/dfe-archiver/commit/dca88b62878f81bdabc881c532a9fc998e5fe316))

## [1.0.8](https://github.com/hypersec-io/dfe-archiver/compare/v1.0.7...v1.0.8) (2026-02-03)


### Bug Fixes

* **ci:** add --allow-dirty flag to cargo publish ([ed003ac](https://github.com/hypersec-io/dfe-archiver/commit/ed003ac43c97cff6c92ac5d7895e8134e5dc6855))

## [1.0.7](https://github.com/hypersec-io/dfe-archiver/compare/v1.0.6...v1.0.7) (2026-02-03)


### Bug Fixes

* use hypersec registry for hs-rustlib dependency ([9acd087](https://github.com/hypersec-io/dfe-archiver/commit/9acd087bcc1a0a8871f7100b63388e643cb5fb1b))

## [1.0.6](https://github.com/hypersec-io/dfe-archiver/compare/v1.0.5...v1.0.6) (2026-02-03)


### Bug Fixes

* handle mutually exclusive allocator features with --all-features ([d3c9659](https://github.com/hypersec-io/dfe-archiver/commit/d3c96592d93ae2b06c65640c6cb1658abf120524))

## [1.0.5](https://github.com/hypersec-io/dfe-archiver/compare/v1.0.4...v1.0.5) (2026-02-03)


### Bug Fixes

* restore allocator dependency versions (final fix with updated CI) ([9e565b7](https://github.com/hypersec-io/dfe-archiver/commit/9e565b7f260d085155c5d469bdbaa5d7ee9792f9))

## [1.0.4](https://github.com/hypersec-io/dfe-archiver/compare/v1.0.3...v1.0.4) (2026-02-03)


### Bug Fixes

* update ci submodule with Cargo.toml version fix ([853580f](https://github.com/hypersec-io/dfe-archiver/commit/853580f911d4a97aa6ed7d89c0b5b11b65f4bda7))

## [1.0.3](https://github.com/hypersec-io/dfe-archiver/compare/v1.0.2...v1.0.3) (2026-02-03)


### Bug Fixes

* restore allocator dependency versions corrupted by semantic-release ([ab668d6](https://github.com/hypersec-io/dfe-archiver/commit/ab668d6c06a8a4a4a88f8c68ad0caa21ceb4b005))

## [1.0.2](https://github.com/hypersec-io/dfe-archiver/compare/v1.0.1...v1.0.2) (2026-02-03)


### Bug Fixes

* **ci:** add GitHub App token authentication to release workflow ([2a8b250](https://github.com/hypersec-io/dfe-archiver/commit/2a8b25075ac432c78996357f1d9ee14d170c8d80))

## [1.0.1](https://github.com/hypersec-io/dfe-archiver/compare/v1.0.0...v1.0.1) (2026-02-03)


### Bug Fixes

* clean up unused imports and fix allocator dependency versions ([3efa3c7](https://github.com/hypersec-io/dfe-archiver/commit/3efa3c759706714a2b54fa949feb82d1b48be070))

# 1.0.0 (2026-02-03)


### Features

* initial implementation of DFE Archiver ([fea4117](https://github.com/hypersec-io/dfe-archiver/commit/fea4117c9443ec91838c95087d7b30bafd9af730)), closes [Hi#volume](https://github.com/Hi/issues/volume)
