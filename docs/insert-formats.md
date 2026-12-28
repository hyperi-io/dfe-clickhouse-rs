# Insert formats: binary by default, JSONEachRow never

Every insert path in this crate puts binary on the wire. The code is in `src/dynamic/insert.rs` and `src/native/encode.rs`.

JSONEachRow is easier to produce, but it hands the server work the client has done. For every row the server parses JSON text, infers types and validates structure, to arrive at a layout the client knew before it sent anything.

ClickHouse's [format benchmark](https://clickhouse.com/blog/clickhouse-input-format-matchup-which-is-fastest-most-efficient) put server CPU per LZ4-compressed insert at 17% for JSONEachRow against 5.5% for Native, about three times the cost. Altinity's [parse-only test](https://kb.altinity.com/altinity-kb-schema-design/ingestion-performance-and-formats/), 100 million rows into a `Null` table, took 30.2 s of user CPU for JSONEachRow, 4.2 s for RowBinary and 1.9 s for Native.

## What this crate sends

Only `clickhouse::Client::insert` goes through upstream's own encoder:

| Path | Format | Transport |
|---|---|---|
| `UnifiedClient::dynamic_insert` -> HTTP | RowBinaryWithNamesAndTypes, or RowBinaryWithDefaults for a row that supplies no column | HTTP |
| `UnifiedClient::dynamic_insert` -> TCP | Native, columnar | native TCP |
| `TcpClient::insert_native` | Native, columnar | native TCP |
| `clickhouse::Client::insert::<T>` | RowBinaryWithNamesAndTypes, or RowBinary with validation off | HTTP (upstream, unchanged) |

The [type support](type-support.md) page lists the column types a dynamic insert rejects.

There is no JSONEachRow path. `DynamicInsert` takes the same `Map<String, Value>` rows a JSON encoder would, and the server parses no row text beyond the documents bound for `JSON` columns. Over native TCP the choice doesn't exist: the protocol accepts Native format and nothing else.

`DynamicInsert` writes each row as RowBinary for HTTP or into a Native block for TCP, against the column types the schema cache holds.

```mermaid
flowchart LR
    accTitle: L4 Detail -- Dynamic insert formats
    accDescr: Map rows and the cached column types go into the dynamic insert. It sends RowBinary through the upstream HTTP client or Native blocks through the TCP transport, and both reach the ClickHouse server.

    rows["Map rows"]
    schema[("Schema cache")]
    dynamic["Dynamic insert"]
    http["clickhouse::Client"]
    tcp["TCP transport"]
    server["ClickHouse server"]

    rows -->|rows| dynamic
    schema -->|column types| dynamic
    dynamic -->|RowBinary| http
    dynamic -->|Native| tcp
    http --> server
    tcp --> server

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
    classDef core fill:#DCEBF7,stroke:#0072B2,stroke-width:2px,color:#0B2A3F
    classDef store fill:#DDF3EC,stroke:#00785A,stroke-width:1px,color:#0B3327
    classDef ext fill:#EEF0F2,stroke:#6B7280,stroke-width:1px,stroke-dasharray:4 3,color:#1F2937
    class dynamic core
    class schema store
    class http,server ext
```

*Figure 1. L4 Detail -- Dynamic insert formats. clickhouse::Client and ClickHouse server are external.* Up: [L3 Components -- dfe-clickhouse](architecture.md).

The schema cache fills from `system.columns`, with the table's comment from `system.tables`. Neither needs a grant of its own: ClickHouse shows a user the tables it holds any privilege on, so `INSERT` on the table covers the read, and a table the user can't see reads as `DynamicError::EmptySchema`.

Each open INSERT sends once its buffer holds 1 MiB of rows, and over TCP at `TcpClient::DEFAULT_INSERT_BLOCK_ROWS` (1,000,000) rows if that comes first, so a large batch never sits whole in memory. A batch under 1 MiB stays buffered until `end()`, and each of the four open INSERTs has a separate buffer.

Both formats check the cached schema against the table. The HTTP header declares each column's type, the insert sets `input_format_with_types_use_header=1` so no client default or user profile can turn that check off, and the server rejects a changed type with code 117 (`INCORRECT_DATA`). Over TCP the server answers the INSERT with its column types, and the insert rejects a difference before sending a row. Both rejections are `DynamicError::SchemaMismatch`. Under the default `SchemaRefresh::OnMismatch` that drops the cached schema, and a TCP insert opened directly drops it from the cache `with_schema_cache` names.

Without either check a stale schema's bytes are read as the new type: "abc" sent as a String lands in a UInt32 column as 1667391747, and 300 sent as a UInt64 lands in a UInt8 column as 44.

## Defaulted columns split a batch into INSERTs

Neither format has a per-row default. An INSERT names the required columns and the defaulted ones its rows supply, the server fills the rest from their DEFAULT expressions, and rows that supply a different set go to another INSERT. Up to four of those stay open at once, and a fifth set commits one of them first.

Over HTTP that is the oldest. A TCP connection carries one INSERT at a time, so over TCP one of the four has the connection and the others hold their rows in memory. The one with the connection is committed when a fifth set arrives, or when another has a full block to send. With none connected, a fifth set commits the oldest.

A batch given up on half way can therefore be partly stored, over either transport. Dropping the insert can't take back an INSERT that a later row committed, or blocks the server wrote from one still open.

So an error late in a batch can follow rows the server has committed. The INSERT that failed may be stored as well: after a `DynamicError::Transport` from a write or from `end()` the server may have committed it without its answer reaching the client. Once a send or a commit fails, every later call on that insert returns the same error, so it never reports rows the server didn't take. Retry the whole batch where duplicates are harmless. Where they aren't, the table has to deduplicate inserts (a `ReplicatedMergeTree`, or a `MergeTree` with `non_replicated_deduplication_window` set) and the retry has to keep to the conditions below.

Where the client sets `insert_deduplication_token`, each INSERT gets that token plus the defaulted columns its rows supply and a count of the earlier INSERTs with that set. The INSERTs of one batch then do not suppress each other, and a retry of the same rows in the same order, over the same transport, lands once while the table still holds the token. That takes a table that deduplicates inserts, and a retry inside its deduplication window. HTTP and TCP can group a batch with more than one set of defaulted columns into INSERTs differently, so a retry over the other transport can store rows twice, or have rows suppressed that were never stored.

A row that supplies no column at all, on a table where every column has a default, goes over HTTP as `RowBinaryWithDefaults` with every column flagged, so no value crosses the wire. Over TCP such a row is rejected with `DynamicError::EncodingError`.

## Where the encoder and JSONEachRow differ

The server parses JSONEachRow against the table's types, so it maps a string to an `Enum8` label itself. The encoder in `src/dynamic/encode.rs` differs from the server's default settings in four ways:

- An epoch number is read by its magnitude as seconds, milliseconds, microseconds or nanoseconds. The server takes it as ticks at the column's precision: `1700000000123` lands in a `DateTime64(6)` as 1970-01-20.
- Date-time text with a zone (`2024-01-02T03:04:05Z`, or an offset) is converted to UTC. The server rejects it with code 27.
- An integer is taken as an IPv4 address. The server rejects it with code 27.
- An integer is checked against its column's width, where the server wraps it: 300 lands in a `UInt8` as 44.

## What a row may leave out

Nothing in a row is an error for being missing or extra:

- A key the table has no column for is dropped.
- A column the row doesn't have takes its `DEFAULT`, or its type's zero where it has none and isn't `Nullable`.
- An explicit `null` counts as a value, so a column that isn't `Nullable` stores its type's zero and not its `DEFAULT`.
- A column added to the table is unknown until the cached schema expires, and its key is dropped until then.

## Native against HTTP RowBinary

Run on 2026-12-27 against ClickHouse 26.12.8.12. The same rows go through `UnifiedClient::dynamic_insert` three ways: HTTP RowBinary with LZ4, HTTP RowBinary uncompressed, and native TCP. Native TCP has no compressed option, because this crate negotiates no block codec on the native protocol.

At 100k rows native finished in 21% less time and used 22% less server CPU. It cost 48% more client CPU than uncompressed HTTP, because the client builds the columns, and 4 to 19% more than HTTP with LZ4. Uncompressed, both sent about 32 MB per 100k rows, and HTTP with LZ4 sent 6.3 MB.

Client and server shared one machine, so the time leaves out the network. On a real link the 5 times more bytes count against native. The official client's typed inserts weren't measured.

The setup:

- Server: `clickhouse/clickhouse-server:26.12.8.12` in Docker, default settings, on an AWS i8g.8xlarge (32 arm64 cores) with a load average of about 5.
- Client: `examples/insert_bench.rs`, release build, on the same machine over loopback.
- Table: the `CREATE` in that file. `DateTime64(3, 'UTC')`, `LowCardinality(String)`, `String`, `UInt16`, `UInt64`, `Int32`, `Nullable(String)`, `Map(LowCardinality(String), String)`, `Array(String)` and `JSON(max_dynamic_paths=2048)`, on `MergeTree`. Rows are a web-access event, about 320 bytes each uncompressed.

The method:

- Each cell is one warm-up batch, discarded, then 7 counted batches. The table shows the median. The whole run was done twice, and both passes are shown so the spread is visible.
- `async_insert=0`, so each insert's `system.query_log` row has its parse and write cost.
- Client CPU is every thread's run time from `/proc/self/task/*/schedstat`, taken across the insert. Row generation is outside it.
- Server CPU is `UserTimeMicroseconds` plus `SystemTimeMicroseconds` from the insert's `QueryFinish` row. `OSCPUVirtualTimeMicroseconds` matched that sum in every median, so it has no column.
- Bytes are `NetworkReceiveBytes` from the same row.

```text
cargo run --release --features full --example insert_bench
```

Per batch, pass 1 / pass 2:

| Path | Rows | Client CPU ms | Server CPU ms |
|---|---|---|---|
| HTTP RowBinary, LZ4 | 10k | 12.6 / 13.5 | 32.4 / 32.5 |
| HTTP RowBinary, uncompressed | 10k | 9.9 / 10.1 | 32.1 / 32.1 |
| Native TCP | 10k | 14.6 / 14.5 | 26.2 / 25.8 |
| HTTP RowBinary, LZ4 | 100k | 112.0 / 128.2 | 301.3 / 300.9 |
| HTTP RowBinary, uncompressed | 100k | 89.5 / 90.1 | 302.8 / 302.8 |
| Native TCP | 100k | 133.1 / 133.5 | 235.9 / 234.9 |

Bytes and elapsed time for the same batches:

| Path | Rows | Bytes received | Elapsed ms |
|---|---|---|---|
| HTTP RowBinary, LZ4 | 10k | 435,156 | 36.8 / 37.0 |
| HTTP RowBinary, uncompressed | 10k | 3,203,525 / 3,181,431 | 35.3 / 35.3 |
| Native TCP | 10k | 3,191,171 / 3,191,159 | 31.6 / 31.3 |
| HTTP RowBinary, LZ4 | 100k | 6,414,859 / 6,220,744 | 306.3 / 305.3 |
| HTTP RowBinary, uncompressed | 100k | 32,600,175 | 306.2 / 306.1 |
| Native TCP | 100k | 32,111,718 / 32,111,730 | 241.2 / 240.0 |

Every run stayed within 10% of its cell's median elapsed time.
