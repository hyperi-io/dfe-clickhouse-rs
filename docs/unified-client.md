# Unified client: one entry point over two transports

Why this design exists, for anyone weighing it for upstream. The code is in `src/unified.rs`. This page is the argument, not the API reference.

`clickhouse::Client` speaks HTTP and nothing else. A native-TCP client is a
separate type with no shared interface, so a consumer that picks its transport
from config -- some deployments expose port 9000 and no HTTP at all -- has to
branch at every call site or wrap both itself.

## A dispatch enum

Both backends stay untouched. `UnifiedClient` is a thin dispatch enum over
them:

```rust
#[non_exhaustive]
pub enum UnifiedClient {
    Http(clickhouse::Client),
    Tcp(TcpClient),
}
```

Three client types coexist, and that is deliberate:

- `clickhouse::Client` for HTTP-specific work such as `JSONEachRow`, which the
  native protocol can't accept.
- `TcpClient` for direct native access.
- `UnifiedClient` as the entry point that dispatches at runtime.

It dispatches the common subset: `execute`, `ping`, `fetch_columns` and `dynamic_insert`. `transport()` says which arm it is. HTTP-only methods stay reachable through `as_http() -> Option<&clickhouse::Client>`, so a caller that needs `insert_formatted_with` asks for the HTTP arm by name and gets a clear `None` on native rather than a confusing runtime error. `as_tcp()` does the same for the native arm.

The enum is the extension point. Another variant needs a dispatch arm in each method, and `#[non_exhaustive]` means no consumer's `match` breaks when one lands. Nothing in the codec knows which transport carried its bytes.

## Reads and inserts over both transports

Each arm sends the query its way, and the answer comes back as Native blocks that one codec decodes.

```mermaid
flowchart LR
    accTitle: L4 Detail -- Reads over both transports
    accDescr: UnifiedClient sends a query through the upstream HTTP client or the TCP transport. The ClickHouse server answers both with Native blocks, which the Native codec decodes into Columns.

    unified["UnifiedClient"]
    http["clickhouse::Client"]
    tcp["TCP transport"]
    server["ClickHouse server"]
    codec["Native codec"]
    columns["Columns"]

    unified -->|HTTP query| http
    unified -->|native query| tcp
    http --> server
    tcp --> server
    server --> codec
    codec --> columns

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
    classDef core fill:#DCEBF7,stroke:#0072B2,stroke-width:2px,color:#0B2A3F
    classDef ext fill:#EEF0F2,stroke:#6B7280,stroke-width:1px,stroke-dasharray:4 3,color:#1F2937
    class unified core
    class http,server ext
```

*Figure 1. L4 Detail -- Reads over both transports. clickhouse::Client and ClickHouse server are external.* Up: [L3 Components -- dfe-clickhouse](architecture.md).

`fetch_columns` returns column-wise `Columns` on either arm. The HTTP path sends `client_protocol_version`, so the server writes the revision of the Native format the TCP handshake negotiates, and decodes it with this crate's Native codec rather than upstream's reader, which rejects `JSON`, `Variant` and `Dynamic`. One codec serves both transports, which is why a `JSON` column reads the same over each.

`dynamic_insert` resolves the schema through whichever transport is configured and returns a `DynamicInsert` bound to it. The TCP arm resolves the schema eagerly, because `DynamicInsert::tcp` needs it up front. The HTTP arm leaves it to the first write. Encoding is RowBinaryWithNamesAndTypes for HTTP and Native columnar for TCP, sharing the encoder.

A caller that holds a `clickhouse::Client` or a `TcpClient` opens the insert directly. `DynamicInsert::http` takes a `DynamicSchemaCache` and reads the schema on the first write. `DynamicInsert::tcp` takes the schema, which `fetch_dynamic_schema_tcp` reads under an optional bound, and `with_schema_cache` names the cache a mismatch should drop it from. `fetch_dynamic_schema` is the same read over HTTP, for a caller that wants the schema itself. The schema carries the table's `COMMENT` and each column's. `DynamicSchemaCache::expiring_within(headroom)` lists the tables to read again before their TTL ends.

`Error::server_code` and `DynamicError::server_code` return the server's exception code on either transport, for a caller with its own retry rules. `Error::is_retriable_code` documents the codes this crate retries and the ones it leaves out. A connection that never opens (an unreachable server, a rejected login, an unreadable CA file, a certificate refusal), a connection that breaks part-way, a proxy's own error page and a missing grant all fail an insert retriable, never as a bad row: `DynamicError::SchemaFetch` where the schema was being read (`DynamicError::EmptySchema` where the user holds no grant on the table), `DynamicError::Transport` after that. Test `is_retriable()` rather than the variant.

`sql::identifier` and `sql::string` quote names and values for SQL that takes no parameter. Send that SQL through `UnifiedClient::execute` or `clickhouse::Client::query_raw`. `clickhouse::Client::query` turns `??` into `?` even inside quotes, so the statement would name another table.

`with_timeouts(InsertTimeouts::new(send, end))` bounds opening the INSERT, each send and the server's final answer, and over HTTP the schema read the insert makes. Over TCP `end` replaces the client's read timeout on the last write, and the wait for that answer is 30 s where `end` is `None`. A step past a bound you set fails retriable, and `DynamicError::is_timed_out` says so. The server may have stored the rows before its answer was lost, so a retry is at-least-once. `with_schema_refresh(SchemaRefresh::AtExpiry)` keeps a cached schema through a mismatch until its TTL, for a caller that refreshes it itself. `schema()` hands back the shared schema the rows were encoded against. Keep that `Arc` before `end()`, which consumes the insert, and compare it with a fresh read (`DynamicSchema::same_columns`) once a rejection comes back.

`shape_for_type` applies the encoder's rules for a `JSON` value, a `Point`, a lone value bound for an `Array`, and zoned or over-precise date-time text to one value bound for a JSONEachRow body, for the column types `needs_shaping` names. It leaves numbers as they are, so a numeric epoch and an integer too wide for its column can store differently in the two formats, as [insert-formats](insert-formats.md#where-the-encoder-and-jsoneachrow-differ) shows.
