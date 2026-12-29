# Unified client: one entry point over two transports

`UnifiedClient` runs `execute`, `ping` and `fetch_columns` over HTTP or native TCP. The `dynamic` feature adds `dynamic_insert`. The transport can come from your config. Typed rows stay on `clickhouse::Client`. `UnifiedClient` takes no bound parameters. Bind them with `clickhouse::Client::query` over HTTP or `TcpClient::query(..).param(..)` over TCP. The code is in `src/unified.rs`.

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

`fetch_columns` returns column-wise `Columns` on either arm. For a query `WITH TOTALS` or with `extremes`, `Columns::get` leaves those rows out over TCP. Over HTTP it returns them among the results, because the format doesn't mark them. The HTTP path sends `client_protocol_version` to get the revision of the Native format the TCP handshake negotiates. It decodes with this crate's Native codec because upstream's reader rejects `JSON`, `Variant` and `Dynamic`. One codec serves both transports, which is why a `JSON` column reads the same over each.

`dynamic_insert` resolves the schema through whichever transport is configured and returns a `DynamicInsert` bound to it. The first write reads the schema, or takes it from the cache, so opening an insert touches no server. Encoding is RowBinaryWithNamesAndTypes for HTTP and Native columnar for TCP, sharing the encoder.

## Opening an insert directly

A caller that holds a `clickhouse::Client` or a `TcpClient` opens the insert without the enum:

- `DynamicInsert::http` takes a `DynamicSchemaCache` and reads the schema on the first write. `fetch_dynamic_schema` is the same read, for a caller that wants the schema itself.
- `DynamicInsert::tcp` takes the schema, which `fetch_dynamic_schema_tcp` reads under an optional bound. `with_schema_cache` names the cache a mismatch should drop it from.

The schema has the table's `COMMENT` and each column's.

`shape_for_type` applies the encoder's rules to one value bound for a JSONEachRow body, for the column types `needs_shaping` names: a `JSON` value, a `Point`, a lone value bound for an `Array` and zoned or over-precise date-time text. It leaves numbers as they are, so a numeric epoch and an integer too wide for its column can store differently in the two formats, as [insert-formats](insert-formats.md#where-the-encoder-and-jsoneachrow-differ) shows.

## Connecting

`TcpClient::new` (`tcp` feature) uses no TLS. `TcpClient::new_tls` (`tls` feature) uses TLS and trusts the system's roots and the webpki bundle.

```rust,ignore
let client = TcpClient::new_tls("ch1.example.com:9440", "ch.example.com")
    .with_addrs(["ch1.example.com:9440", "ch2.example.com:9440"])
    .with_user("app")
    .with_password(password)
    .with_database("events")
    .with_pool_size(8);
```

The second argument of `new_tls` is the name every server's certificate has to hold. Where it is the first address's own host, each server is held to its own host name instead. `with_addrs` replaces the address `new_tls` took, so list that one again. Each new connection starts at the next address in the list and tries the others until one answers. The first address isn't preferred.

The pool opens connections as operations need them, 8 at most by default (`with_pool_size`). A caller waits 30 s by default for a free one (`with_pool_acquire_timeout`). A stream you open on a connection from `pool()` stops counting once you drop the pooled object, so keep the object until the stream ends, or many such streams can pass the server's connection limit.

Nothing is retried until `with_retry` sets a `RetryPolicy`. The client then replays an `execute_query` call marked `idempotent`. It retries `fetch_blocks` and `fetch_columns` only while the statement hasn't left the client. It never replays an insert or `UnifiedClient::execute`.

## When an insert fails

With `clickhouse::Client` alone, in the default build, turn its error into this crate's:

```rust,ignore
if let Err(e) = insert.end().await {
    let again = dfe_clickhouse::Error::from(e).is_retriable();
}
```

A retry can store rows twice, because the server may have them already after a timeout or a broken connection. Retry only where a duplicate is harmless or the table [deduplicates](insert-formats.md#defaulted-columns-split-a-batch-into-inserts).

For a `dynamic_insert`, test `DynamicError::is_retriable()`, not the variant:

```rust,ignore
match insert.end().await {
    Ok(rows) => println!("stored {rows} rows"),
    // Some of the batch may be stored on either arm, by an INSERT before the
    // one that failed or by blocks of that one.
    Err(e) if e.is_retriable() => retry(batch, e),
    Err(e) => dead_letter(batch, e),
}
```

What each variant means, over either transport:

| Variant | Cause | Retriable |
|---|---|---|
| `SchemaFetch` | The schema read failed | yes |
| `EmptySchema` | No such table, or no grant on it | yes |
| `SchemaMismatch` | The table is gone or no longer matches the cached schema | yes |
| `Transport` | The connection, the login or the server failed, not the rows | yes |
| `UnsupportedType` | The encoder can't write the column's type | no |
| `EncodingError` | The encoder or the server rejected the rows | no |

`Transport` covers a connection that never opens or breaks part-way, a timeout, a proxy's error page, a rejected login, a missing grant, and a server that can't take rows, such as a full disk or a memory limit. A connection can fail to open on an unreachable server, an unreadable CA file or a rejected certificate. After a `Transport` failure the server may have stored the rows, so a retry is at-least-once ([deduplication](insert-formats.md#defaulted-columns-split-a-batch-into-inserts)).

`Error::server_code` and `DynamicError::server_code` return the server's exception code on either transport. The crate never retries an insert, so the caller does, with the whole batch.

`Error::is_retriable_code` holds the rule: a code is retriable only where no value in a row can raise it. A dead letter keeps its rows, but a batch retried for ever stops its table, so a code a value can raise, or one this crate doesn't know, reads as `EncodingError`.

The exception is a server short of time, memory or disk (159, 173, 241, 243 and 74 to 76). Every batch raises those while it lasts, but one row can too: a very large one, or one that a view hands to `file()` or an executable function. So cap the attempts or split the batch.

Some retriable codes wait for someone to act: a rejected login, a missing grant, a full disk (243) or a dropped table (60). Back off between attempts, and alert.

Two codes mean two things, and the message tells them apart. 117 (`INCORRECT_DATA`) is `SchemaMismatch` where the table no longer has a type the insert declared, and `EncodingError` where a `JSON` column rejects a document. 252 (`TOO_MANY_PARTS`) is `Transport`, except for one INSERT over the partition limit, which fails until its rows are split.

An insert that has lost rows is finished. Each later call on it, `end()` included, returns the first failure again with its class and code.

## Timeouts

`with_timeouts(InsertTimeouts::new(send, end))` bounds each step on the client side. A step past its bound fails retriable, and `DynamicError::is_timed_out` says so.

- `send` bounds the schema read, opening the INSERT and each send.
- `end` bounds the server's final answer. Over TCP it covers the last write as well. Where it is `None`, that write has the client's read timeout and the answer has 30 s.

A step past its bound says only that the client stopped waiting. The server may still store the rows.

## Refreshing a cached schema

A schema mismatch drops the cached schema, so the next insert reads the table again. A caller that refreshes the cache itself sets `with_schema_refresh(SchemaRefresh::AtExpiry)`, which keeps the schema until its TTL. `DynamicSchemaCache::expiring_within(headroom)` lists the tables whose schema has expired or will within `headroom`.

`schema()` returns the shared schema the rows were encoded against. Keep that `Arc` before `end()`, which consumes the insert. After a rejection, compare it with a fresh read (`DynamicSchema::same_columns`) to tell a changed table from bad rows.

## Names and values in SQL text

`sql::identifier` and `sql::string` quote names and values for SQL that takes no parameter. Send that SQL through `UnifiedClient::execute`, `TcpClient::query` or `clickhouse::Client::query_raw`. `clickhouse::Client::query` reads its text as a template, even inside quotes: a `?` in a name becomes an argument to bind, and `??` becomes `?`, which names another table.
