# Architecture: why the crate is built this way

The cross-layer map. Per-layer reasoning lives in code comments at the point of use, and the sibling pages cover coverage, insert formats, type support and the unified client -- this page is the argument for the whole and the invariants that span more than one module.

```mermaid
flowchart LR
    accTitle: L3 Components -- dfe-clickhouse
    accDescr: The unified client and the dynamic insert use the upstream HTTP client, and the TCP transport with its Native codec. The TCP transport reads and writes through the codec. The HTTP client and the TCP transport talk to the ClickHouse server.

    subgraph entry["Entry points"]
        unified[["UnifiedClient"]]
        dynamic[["Dynamic insert"]]
    end

    subgraph native["Native protocol"]
        tcp["TCP transport"]
        codec["Native codec"]
        tcp --> codec
    end

    http["clickhouse::Client"]
    server["ClickHouse server"]

    entry --> native
    entry --> http
    native --> server
    http --> server

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
    classDef ext fill:#EEF0F2,stroke:#6B7280,stroke-width:1px,stroke-dasharray:4 3,color:#1F2937
    classDef group fill:none,stroke:#64748B,stroke-width:1px,stroke-dasharray:2 4
    class http,server ext
    class entry,native group
```

*Figure 1. L3 Components -- dfe-clickhouse. clickhouse::Client and ClickHouse server are external.* Up: top of dfe-clickhouse-rs. Down: [L4 Detail -- Reads over both transports](unified-client.md), [L4 Detail -- Dynamic insert formats](insert-formats.md).

## How data flows

1. A read goes out through `UnifiedClient` over the transport it was built with. The server answers either one in Native blocks, and the codec decodes them into columns.
2. An insert takes `Map` rows and the table's cached column types. The dynamic insert writes each row as RowBinary. HTTP sends those bytes, and TCP sends them once the codec has turned them into Native blocks.

The `ext` traits add methods to `clickhouse::Client`, and `tls` gives the TCP transport its rustls trust.

## Components

Where each box in Figure 1 lives and the feature that builds it:

| Component | Where | Feature |
|---|---|---|
| `UnifiedClient` | `src/unified.rs` | `unified` |
| Dynamic insert | `src/dynamic/` | `dynamic` |
| TCP transport | `src/tcp/` | `tcp` |
| `clickhouse::Client` | the upstream crate | -- |
| Native codec | `src/native/` | always built |
| ClickHouse server | external | -- |

## External dependencies

- A ClickHouse server, over its HTTP port or its native port.
- The published `clickhouse` crate, pinned to one exact release. `src/sql.rs` calls upstream's escaper, which upstream may change in any release.
- `tokio`, which every client in the crate runs on.

`Cargo.toml` lists the rest.

## Why a separate crate, not a fork

We met three gaps in the official client in deployments.

1. It speaks HTTP and nothing else. Plenty of ClickHouse deployments expose port
   9000 and no HTTP interface at all, so those are unreachable.
2. Its Native reader rejects `JSON`, `Variant` and `Dynamic` by type name, and its RowBinary reader has no route for `Dynamic`.
3. Its inserts take typed Rust values: a derived row struct, or a Native block built column by column. A loader taking arbitrary JSON rows off a topic has the values but not their column types.

Closing them in a fork means carrying a merge against an actively developed client forever.

The crate depends on the published `clickhouse` release and adds layers beside it. It patches and copies no upstream source, and `Cargo.toml` has no `git =`, `path =` or `[patch.crates-io]`.

`ClickHouse/clickhouse-rs` can cherry-pick a file from here without a reformat, because the edition, the MSRV and `rustfmt.toml` match and the lints are upstream's plus stricter ones. The same goal puts design rationale in comments at the point of use rather than in this directory, so a cherry-picked file takes its reasoning with it.

## The layers

Three modules are always built: `src/native/` (the Native wire codec), `src/error.rs` (`Error` and the server codes worth retrying) and `src/sql.rs` (`identifier` and `string`, which quote names and values for SQL text). Every other layer is a Cargo feature. `ext` adds no dependency beyond upstream's, and `tcp` is opt-in because it does.

Each feature, its module and what it owns:

- `ext` (default), `src/ext.rs`: `ping`, `kill_query`, `with_query_id`, `with_session_id`, `with_role`, and `ServerException::parse` for a typed error with the server's error code.
- `lz4` (default), no module: forwards upstream's block compression for HTTP. TCP negotiates `None`.
- `zstd`, no module: forwards upstream's zstd compression for HTTP.
- `tcp`, `src/tcp/` and `src/worker.rs`: connect, handshake, connection actor, pool, retry, protocol, query, reader, writer.
- `tls`, `src/tls.rs`: rustls trust for the TCP transport.
- `dynamic`, `src/dynamic/`: the schema cache read from `system.columns` and `system.tables`, the per-type encoder, `DynamicInsert`.
- `unified`, `src/unified.rs`: `UnifiedClient`, `Columns`, `Transport`.

Adding to the default set later is non-breaking. Removing from it is not.

## One codec and one client over both transports

`src/native/` is the middle of everything, and it is the reason the crate hangs
together rather than being two clients in one package.

A read over TCP decodes Native blocks, the one format the native protocol offers. A read over HTTP sends `client_protocol_version`, so the server writes the revision of the Native format the TCP handshake negotiates, then decodes the answer with THIS crate's codec rather than upstream's reader. So a `JSON` column reads identically over either transport, and `Variant` and `Dynamic` take the same route -- one document of text per row.

Inserts are binary on both sides for the same reason: RowBinaryWithNamesAndTypes over HTTP, Native columnar over TCP, sharing the encoder. There is no JSONEachRow path anywhere, and over native TCP the choice doesn't exist, because the protocol accepts Native and nothing else. Encoding client-side does conversions the server's JSONEachRow parser doesn't, which [insert-formats](insert-formats.md#where-the-encoder-and-jsoneachrow-differ) lists.

`src/native/` and `src/tcp/pool.rs` are marked HOT PATH in their module docs and held to a higher coverage target than the rest, because every row this crate reads or writes goes through the first and every TCP operation acquires from the second.

A dispatch enum, not a trait, puts one client over both. `UnifiedClient` is a thin enum over `clickhouse::Client` and `TcpClient`. Both
backends stay untouched, and three client types coexist on purpose: the upstream
client for HTTP-only work such as `JSONEachRow`, `TcpClient` for direct native
access, and `UnifiedClient` as the entry point that dispatches at runtime.

It dispatches the common subset. HTTP-only methods stay reachable through `as_http() -> Option<&clickhouse::Client>`, and native-only ones through `as_tcp()`, so a caller asks for an arm by name and gets a clear `None` from the other instead of a confusing runtime error. Another transport is a variant plus a dispatch arm in each method, and nothing in the codec knows which transport brought its bytes.

## Test tiers

Three test tiers test different things, and two of them run in CI.

- The unit tests, `tests/smoke.rs` and `tests/tcp_public_surface.rs` need no server. The unit tests use loopback sockets and temporary files, and the other two run offline. CI runs them all. They show the branches, the public surface, and that the public types are `Send` and `Sync`.
- `tests/wire_docker.rs` starts one pinned server per test, or uses the server `DFE_CH_WIRE_NATIVE_PORT` names. CI runs it. With neither a container runtime nor that variable it fails under `$CI` and skips with a message elsewhere. In the type matrix the server builds every value, so a failure there is this crate's decoder. The other tests cover dynamic inserts, retry classification, deduplication tokens and TLS.
- `tests/json_tcp_live.rs`, `tests/tcp_params_live.rs` and `tests/unified_live.rs` need a ClickHouse cluster, configured through `CLICKHOUSE_DFE_ENV_FILE`. CI doesn't run them, because every one is `#[ignore]`. They show cluster behaviour: `ON CLUSTER` DDL, Distributed reads, replica sync and transport parity.

The tiers are not interchangeable. A unit test can run a decoder with fixtures that share its misreading of the spec, and it takes a server writing the bytes to catch that ([coverage](coverage.md#what-the-numbers-do-not-tell-you)).

## Design considerations

Six invariants span more than one module:

1. The wire format moves between server versions, so the Docker image tag is
   pinned and never `latest`.
2. Raising the advertised protocol revision is never a one-line change. Each
   revision gate adds fields that must be consumed -- in the handshake, and in
   the Progress and ProfileInfo packets -- or the connection stalls against a
   server.
3. No `unsafe`. `unsafe_code = "forbid"`, and `unwrap_used` and `expect_used`
   are deny for the crate. The test files allow them at file scope because
   helpers sit outside `#[test]`, where clippy's in-test exemption doesn't
   reach.
4. Nothing trusts a length off the wire. Wire-declared allocations are
   bounded in both the codec and the transport.
5. Every feature layer is optional, so a change that compiles with the default
   set alone is a broken change. `make check-features` checks both ends of the matrix.
6. A coverage number going up is not evidence that a format is right. A
   hot-path change wants the unit test for the branch AND a matrix row in the
   Docker suite if it touches the wire.
