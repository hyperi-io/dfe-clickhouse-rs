# Contributing

This guide covers this repository, which is licensed Apache-2.0 as its LICENSE file says.

## Issues

- Pick the form that fits: bug report, feature request or task. A maintainer triages it, so leave labels alone.
- Search open and closed issues first. Add to an existing one rather than opening a duplicate.
- Security problems never go in a public issue. Follow the [security policy](https://github.com/hyperi-io/.github/blob/main/.github/SECURITY.md).

## Pull requests

1. Open or find the issue first. One issue, one pull request. No drive-by changes alongside it.
2. Fork and branch from `main`. Members of the organisation branch in the repository itself.
3. Name the issue it fixes, as in `Fixes #NNN`.
4. Title it as a Conventional Commit, such as `fix: handle an empty config file`. A squash merge uses the title as the commit subject.
5. The type sets the release. `fix:` ships a patch and `feat:` a minor, and most changes are `fix:`. Leave versions, tags and the changelog alone, because CI writes them.
6. Don't add a dependency unless the issue asked for one.
7. Run the repository's own checks before you push. Repositories with a `.hyperi-ci.yaml` use `hyperi-ci check`. Read the workflow files too, as some repos add their own steps.

In repositories that use hyperi-ci, pull requests from forks skip CI and every check reads as passed. A maintainer runs the full checks before merging.

## Tests

Change the fewest tests that prove the fix, in this order.

1. Run the existing tests and find the one that should have caught it.
2. Amend that test, or add a case to its table.
3. Write a new test only when nothing existing covers the behaviour.

Test the failure cases, not only the happy path: bad input, empty input, the boundary. Test data is made up or scrubbed. No real hostnames, addresses, tokens, customer names or log lines.

## Using AI tools

You can use AI tools here. Most of us do. But a person opens the issue or pull request, and that person answers for every line of it. So leave AI attribution out: no co-author trailer and no tool named in the change. An agent never files, comments or pushes on its own.

Agents get the cause wrong far more often than they get the code wrong. They see a symptom, find something nearby that looks guilty, and fix that. So whether you are a person or an agent, the rules below are the same.

**Reproduce a bug first.** Run it on the latest release or `main`, and write down the version or commit you ran. If you can't reproduce it, say so.

**Write the root cause out step by step.** From the input to the wrong output, one step a line, each pointing at a file and line or a command you ran. "Probably a race in X" is a guess, not a cause.

**Keep facts and guesses apart.** Facts are things you ran or read, with the output. Guesses are labelled as guesses, with how confident you are and what result would prove them wrong.

**Review your own change before anyone else sees it.** Assume it is wrong. Re-read the diff and every caller of every function you changed, then run the checks again. With an agent, start a fresh session for this, so it isn't marking its own homework.

**Don't push straight away.** Open the pull request only once the cause is written out, the checks pass and the review is done. A draft pull request is fine for asking a question.

Pull requests that skip these get closed without review. Not personal. Reviewer time is the scarce part.

## Licence

Your contribution is licensed under this repository's LICENSE, the same terms everyone receives it under. Section D.6 of GitHub's Terms of Service says so for any licence, and section 5 of the Apache License 2.0 says it again for an Apache repository. There is no sign-off and no contributor agreement to sign.

## Stay close to upstream

This crate extends the official ClickHouse Rust client and expects code to travel back and forth with it. Keep files close to upstream: same edition, same MSRV (`rust-version` in `Cargo.toml`), same `rustfmt.toml`, and upstream's lints plus this crate's stricter ones. A file that needs a reformat before it can be cherry-picked has already cost more than it saved.

The dependency on `clickhouse` is a published crates.io release and nothing else. No `git =`, no `path =`, no `[patch.crates-io]`.

## Releases

This project follows [Semantic Versioning 2.0.0](https://semver.org/). MAJOR (X.0.0) is a breaking change that needs users to modify their code, MINOR (0.X.0) a backwards-compatible feature, and PATCH (0.0.X) a bug fix. Before 1.0 the API is unstable, and a minor bump can carry a breaking change.

semantic-release sets the version from the commit messages, so never edit a version number by hand. A merge to `main` releases when its commit has a `Release: true` trailer, or when a maintainer dispatches the CI workflow to release. Then:

1. semantic-release analyses commit messages since the last release
2. Determines the next version number based on commit types
3. Generates/updates the CHANGELOG
4. Creates a GitHub release with release notes
5. Publishes the crate to crates.io

## Context

### What this is

Extensions to the official ClickHouse Rust client, in a separate crate that depends on the published `clickhouse` release. It adds a native TCP transport and runtime-schema inserts, with one client over either transport. Not a fork, not a rewrite, not a chart, not a schema tool. The SQL it writes itself is its INSERTs, the read of `system.columns` and `system.tables`, `SELECT 1` and `KILL QUERY`, so it creates no database, table, view, role or Kafka topic. [docs/architecture.md](docs/architecture.md) is the design.

### Where things live

| Path | Holds |
|---|---|
| `src/lib.rs` | crate root, the feature-gated module layers, and the README as the crate docs. crates.io shows the README too, so its links are full URLs |
| `src/ext.rs` | extension traits on `clickhouse::Client`, plus the typed server-exception parser |
| `src/native/` | the Native wire codec -- HOT PATH, every row this crate reads or writes passes through it |
| `src/tcp/` | the TCP transport: connect, handshake, connection actor, pool, retry, protocol, reader, writer |
| `src/dynamic/` | runtime-schema inserts -- the schema cache, encode, insert |
| `src/unified.rs` | `UnifiedClient`, the dispatch enum over both transports |
| `src/tls.rs`, `src/worker.rs` | rustls trust for TCP, and the internal primitive the connection actor uses |
| `src/error.rs`, `src/codes.rs`, `src/sql.rs` | the error type, the retriable server codes and SQL quoting |
| `tests/wire_docker.rs` | the type matrix against a pinned ClickHouse in Docker |
| `tests/*_live.rs` | ignored by default -- they need a ClickHouse cluster |
| `docs/` | the architecture, coverage, insert formats, type support and the unified client |

### Commands that prove a change

```bash
hyperi-ci check        # the full local gate, the same suite CI runs
make check-features    # cargo check --all-features, then --no-default-features
```

Three ways a passing run misleads:

| It looks like | It is actually | Where |
|---|---|---|
| `-D warnings` covers the crate | It reaches the `features: all` set alone. The feature matrix lints each feature set under clippy and names its warnings without failing, because `quality.rust.feature_matrix.warnings` defaults to `warn`, so feature-gated dead code and feature-conditional lints pass | `.hyperi-ci.yaml` |
| The live tests ran | CI never runs the `#[ignore]`d tests in `tests/*_live.rs`. They need a ClickHouse cluster, which `CLICKHOUSE_DFE_ENV_FILE` describes. The JSON and unified ones set `insert_quorum=auto`, so they need at least two replicas. CI runs hyperi-ci's `core` test tier, which skips ignored tests | `tests/*_live.rs` |
| Coverage is held | CI does not measure it. `coverage: false` is deliberate, because hyperi-ci reads `test.min_coverage` for Python alone. Measure out of band with `cargo llvm-cov --all-features --all-targets --summary-only`, keeping `--all-targets`, because a `--lib` run reads lower on the codec and invents regressions | `docs/coverage.md` |

### What tends to bite

| Don't | Do | Why |
|---|---|---|
| Trust a unit test on a wire format | Add a row to `tests/wire_docker.rs` | A fixture written from the same wrong reading of the spec as the decoder agrees with it. A server writing the bytes doesn't (`docs/coverage.md`) |
| Raise the advertised protocol revision on its own | Consume the fields the higher gates add, in the handshake and in Progress and ProfileInfo | `88137d3` advertised 54473 and stalled against a server until `64baef4` and `aae05d3` read the added fields |
| Add `#[ignore]` to a test in `tests/wire_docker.rs` | Leave it running and let it skip when there is no container runtime | CI runs the `core` test tier, which skips ignored tests, so an ignored test in that file is one CI never runs (`tests/wire_docker.rs:16`) |
| Assume the default feature set is linted | Run `make check-features`, and lint the sets by hand | A lint ratchet macro hid 64 warnings until `66b271f` retired it, and `d49c721` then linted the sets nobody was linting |
| Start a container per test and leave it to the runner | Keep the suite in the `docker-server` nextest group | The wire suite leaked a ClickHouse container per run until `db68d25`. nextest gives each test a process of its own, so an in-binary semaphore cannot serialise them, and a 2 GiB server for every test at once does not fit a build host (`.config/nextest.toml`) |
| Reach for `git =`, `path =` or `[patch.crates-io]` on `clickhouse` | Depend on the published version | The crates.io release is the one link, which is what lets files travel back to `ClickHouse/clickhouse-rs` without a reformat ([Stay close to upstream](#stay-close-to-upstream)) |

### Where this sits

Two DFE apps depend on it: dfe-loader with `ext`, `tls` and `dynamic`, and dfe-fetcher with `ext`, behind its db crate's `clickhouse` feature. `dfe-stack suite --producer dfe-clickhouse-rs` lists the consumers dfe-infra's `suite.yaml` records, where this node is a general-audience OSS library with `default_in_pass: false`. The graph does not carry the upstream relationship:

| Repo | Direction | Kind | Mechanism |
|---|---|---|---|
| `ClickHouse/clickhouse-rs` | inbound | published crate, by version | `Cargo.toml` depends on the published `clickhouse` release, with `default-features = false`, and on nothing from that repo's git. The edition, the MSRV (`rust-version`) and `rustfmt.toml` are kept in step with it, so code travels between the two without a reformat |
| `hyperi-io/dfe-loader` | outbound | crates.io dependency, by range | `Cargo.toml` takes `ext`, `tls` and `dynamic` |
| `hyperi-io/dfe-fetcher` | outbound | crates.io dependency, by range, optional | `crates/db/Cargo.toml` takes `ext` behind the `clickhouse` feature |
