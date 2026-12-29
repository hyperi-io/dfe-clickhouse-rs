# Changelog

Rendered by CI and committed back at the end of a release -- do not edit by
hand. Release notes also appear on the GitHub Releases page, one per tag.

## [0.1.17](https://github.com/hyperi-io/dfe-clickhouse-rs/compare/v0.1.16...v0.1.17) (2026-12-29)

### Bug Fixes

* **tcp:** fail an insert whose block send was dropped ([001a590](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/001a590cf773b1d791192eb062374d1cfe019b3d))

## [0.1.16](https://github.com/hyperi-io/dfe-clickhouse-rs/compare/v0.1.15...v0.1.16) (2026-12-29)

### Bug Fixes

* **tcp:** don't reuse a connection whose INSERT failed ([60233e2](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/60233e2be5da40be760b0b827f365185b2253cda))

## [0.1.15](https://github.com/hyperi-io/dfe-clickhouse-rs/compare/v0.1.14...v0.1.15) (2026-12-28)

### Bug Fixes

* **docs:** say on crates.io what the crate does ([8fd46e1](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/8fd46e134f39d10f1e0010f32d641b5120c48c6b))

## [0.1.14](https://github.com/hyperi-io/dfe-clickhouse-rs/compare/v0.1.13...v0.1.14) (2026-12-26)

### Bug Fixes

* answer commands left queued at connection shutdown ([6d48cfd](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/6d48cfdbaa089a4ceb16f2c96828839895315299))
* keep good rows when a dynamic insert fails ([3f8848b](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/3f8848b8125c950e09577ed31b9bc5b89cfd656c))

## [0.1.13](https://github.com/hyperi-io/dfe-clickhouse-rs/compare/v0.1.12...v0.1.13) (2026-12-24)

### Bug Fixes

* **deps:** update testcontainers to 0.29 ([8f4dfd8](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/8f4dfd820d484c8cd16cda6cac757051a9369f34))
* **dynamic:** return comments, server codes and quoting to callers ([27b94df](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/27b94df4798021d0d3d6c48f4c8fb659fdd51df9)), closes [#57](https://github.com/hyperi-io/dfe-clickhouse-rs/issues/57)
* **http:** read Array and Map columns whole over HTTP ([2218d4c](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/2218d4c040d8585d14003da0094935cea471200e))
* **tls:** load the trust store off the async runtime ([b456ba5](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/b456ba525019a79be2969b5ad665a17e94bd1031)), closes [#41](https://github.com/hyperi-io/dfe-clickhouse-rs/issues/41)

### API changes

* **dynamic:** `DynamicError::EncodingError` and `DynamicError::SchemaMismatch` have a `code` field. Add `code: None` where you build one, and `..` to a pattern that names every field
* **tcp:** `tcp::pool::build_pool` takes a `tls::TlsConfigSource` in place of `TcpTls`. Write `TlsConfigSource::default()` for `TcpTls::NotConfigured` and `TlsConfigSource::Explicit(config)` for `TcpTls::Resolved(config)`
* **tcp:** `TcpConnectionManager::kind` is a `ConnectKindConfig`. Match `ConnectKindConfig::Plain` and `ConnectKindConfig::Tls { server_name }` there. Drop any arm for `TcpTls::ConfiguredButFailed` or `ConnectKind::TlsFailClosed`, because a trust that can't be read fails the connection with `Error::Connect`

## [0.1.12](https://github.com/hyperi-io/dfe-clickhouse-rs/compare/v0.1.11...v0.1.12) (2026-12-20)

### Bug Fixes

* **ci:** grant id-token write for release signing ([853b569](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/853b569ddad3446486331840462bcb8ae77e437c))
* **ci:** pin Python 3.15 in the commit-msg hook's uvx fallback ([7ff1d76](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/7ff1d76015dd818d31dc014ac45c16c7295a5470))
* **deps:** accept the chrono unmaintained advisory ([5f01b97](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/5f01b97baf37ae208810bd41b66abbc28e1441d4))
* **deps:** update Rust to v1.100.1 ([b2a21b2](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/b2a21b2046f69e6b8174f75587b03e784ceeeb3b))
* **deps:** update rust-dependencies ([96ef63d](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/96ef63d29ce2659dd6abb47b5936b9ae11c72426))
* **deps:** update rustls ([e006b8b](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/e006b8b36277a473ed265fcc71d75fd7c8d56582))
* **docs:** set the house diagram frontmatter ([99a646f](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/99a646f6d20987d949df3be6c21cfccc29beae15))
* remove duplicated and dead internals ([52119b3](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/52119b3bdfb91f5b42303bc73938bb6092482bf5)), closes [#57](https://github.com/hyperi-io/dfe-clickhouse-rs/issues/57)
* **tcp:** read each Tuple element's serialisation kind ([#47](https://github.com/hyperi-io/dfe-clickhouse-rs/issues/47)) ([1f74c19](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/1f74c19ccc6649e1678be37de41484a071af0eea))

## [0.1.11](https://github.com/hyperi-io/dfe-clickhouse-rs/compare/v0.1.10...v0.1.11) (2026-11-11)

### Bug Fixes

* **deps:** ignore the astral-tokio-tar unmaintained advisory ([32d0ea2](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/32d0ea20fa3812f549fe6895a6aae68115af019c))
* **dynamic:** keep date-like JSON strings as String on HTTP inserts ([b01635a](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/b01635af2742cbfedb7e446ccada9dc3d517e2d1))

## [0.1.10](https://github.com/hyperi-io/dfe-clickhouse-rs/compare/v0.1.9...v0.1.10) (2026-11-02)

### Bug Fixes

* **insert:** reject column type changes with cached schemas ([#42](https://github.com/hyperi-io/dfe-clickhouse-rs/issues/42)) ([b8462c9](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/b8462c9d80ee552d247ed516e2f17b98f3ee9e1d))

## [0.1.9](https://github.com/hyperi-io/dfe-clickhouse-rs/compare/v0.1.8...v0.1.9) (2026-11-01)

### Bug Fixes

* bring the loader's dynamic-insert fixes into the crate ([#40](https://github.com/hyperi-io/dfe-clickhouse-rs/issues/40)) ([3bdd6c2](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/3bdd6c22d0d7ae8aec5a7a82e145ffba983d54ea))

## [0.1.8](https://github.com/hyperi-io/dfe-clickhouse-rs/compare/v0.1.7...v0.1.8) (2026-11-01)

### Bug Fixes

* manual remediation of LLM auto fixes -- keep defaults and nullable strings right on insert ([#39](https://github.com/hyperi-io/dfe-clickhouse-rs/issues/39)) ([4ebd47b](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/4ebd47b95a4e1906fac83ce22f7a90c406f5ec45))

## [0.1.7](https://github.com/hyperi-io/dfe-clickhouse-rs/compare/v0.1.6...v0.1.7) (2026-11-01)

### Bug Fixes

* report the error from the address that answered ([#37](https://github.com/hyperi-io/dfe-clickhouse-rs/issues/37)) ([18558be](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/18558be0787cdbe886e11c5bdf36b55c7e681ff6))

## [0.1.6](https://github.com/hyperi-io/dfe-clickhouse-rs/compare/v0.1.5...v0.1.6) (2026-11-01)

### Bug Fixes

* manual remediation of LLM auto fixes -- parse parameterised JSON columns ([#35](https://github.com/hyperi-io/dfe-clickhouse-rs/issues/35)) ([c8c3f2b](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/c8c3f2b83a0552b2d99aed702f945e76bcc9fe01))

## [0.1.5](https://github.com/hyperi-io/dfe-clickhouse-rs/compare/v0.1.4...v0.1.5) (2026-10-31)

### Bug Fixes

* close the pool, timeout and error-classification holes in the client ([#29](https://github.com/hyperi-io/dfe-clickhouse-rs/issues/29)) ([6c65c34](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/6c65c34f3048bf4cea7889128cdcf07e1f43eb6f))

## [0.1.4](https://github.com/hyperi-io/dfe-clickhouse-rs/compare/v0.1.3...v0.1.4) (2026-10-29)

### Bug Fixes

* **deps:** update Rust to v1.99.1 ([#27](https://github.com/hyperi-io/dfe-clickhouse-rs/issues/27)) ([3f6e2cf](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/3f6e2cfc13aec3522181e0864c501fc4f612310d))
* rename the crate to dfe-clickhouse ([#28](https://github.com/hyperi-io/dfe-clickhouse-rs/issues/28)) ([04b68a9](https://github.com/hyperi-io/dfe-clickhouse-rs/commit/04b68a99ad5df61dba9b3100a60b9d0d81e5229f))

## [0.1.3](https://github.com/hyperi-io/clickhouse-dfe/compare/v0.1.2...v0.1.3) (2026-10-25)

### Bug Fixes

* allow unused_async_trait_impl on ensure_active without tcp ([#24](https://github.com/hyperi-io/clickhouse-dfe/issues/24)) ([36aa13e](https://github.com/hyperi-io/clickhouse-dfe/commit/36aa13e2e7cbf32ac9a58cd4e24df1b2e1b52aae))
* **deps:** take tokio 1.54.1 and webpki-roots 1.0.11 ([#26](https://github.com/hyperi-io/clickhouse-dfe/issues/26)) ([3e3ee9c](https://github.com/hyperi-io/clickhouse-dfe/commit/3e3ee9c455ab47622f660973ee3081a2f734a166))
* **deps:** update Rust crate rustls to >=0.23.46, <0.24 ([#22](https://github.com/hyperi-io/clickhouse-dfe/issues/22)) ([dca99d8](https://github.com/hyperi-io/clickhouse-dfe/commit/dca99d8b8f4e834683114732c4252b495cf54ba6))
* **deps:** update Rust to v1.99.0 ([#23](https://github.com/hyperi-io/clickhouse-dfe/issues/23)) ([29935de](https://github.com/hyperi-io/clickhouse-dfe/commit/29935de5c4c821fc2c1a2cafb3bf408926842b3a))
* move -D warnings to per-target rustflags ([#21](https://github.com/hyperi-io/clickhouse-dfe/issues/21)) ([8e3cf0e](https://github.com/hyperi-io/clickhouse-dfe/commit/8e3cf0e8574cbcb6aea9ffa3653b9a8a6caffa66)), closes [#20](https://github.com/hyperi-io/clickhouse-dfe/issues/20)
