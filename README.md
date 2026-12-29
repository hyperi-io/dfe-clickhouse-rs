# dfe-clickhouse

Adds a native TCP client beside the official ClickHouse Rust crate. Inserts JSON rows as binary, with no struct for each table.

<!-- BADGES:START -->
[![Build Status](https://github.com/hyperi-io/dfe-clickhouse-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/hyperi-io/dfe-clickhouse-rs/actions)
[![Crates.io](https://img.shields.io/crates/v/dfe-clickhouse?logo=rust)](https://crates.io/crates/dfe-clickhouse)
[![Licence](https://img.shields.io/github/license/hyperi-io/dfe-clickhouse-rs)](https://github.com/hyperi-io/dfe-clickhouse-rs/blob/main/LICENSE)
[![docs.rs](https://img.shields.io/docsrs/dfe-clickhouse?logo=rust)](https://docs.rs/dfe-clickhouse)
<!-- BADGES:END -->

It sits beside the [`clickhouse`](https://crates.io/crates/clickhouse) crate and changes nothing in it, so the code you have keeps working.

## What it does

The last two work in the default build. The rest are [features](#features) you turn on.

- Speaks the native protocol on port 9000, with a [connection pool, other servers to try and TLS](https://github.com/hyperi-io/dfe-clickhouse-rs/blob/main/docs/unified-client.md#connecting).
- Inserts [JSON rows](https://github.com/hyperi-io/dfe-clickhouse-rs/blob/main/docs/insert-formats.md) with no Rust struct for each table. The column types come from the table. A [few types](https://github.com/hyperi-io/dfe-clickhouse-rs/blob/main/docs/type-support.md) aren't supported.
- Gives you [one client](https://github.com/hyperi-io/dfe-clickhouse-rs/blob/main/docs/unified-client.md) for queries and JSON inserts, over HTTP or native by config. Typed rows stay on `clickhouse::Client`.
- Reads [`JSON`, `Variant` and `Dynamic` columns](https://github.com/hyperi-io/dfe-clickhouse-rs/blob/main/docs/type-support.md#semi-structured) as text. Some `Variant` and `Dynamic` values need a cast.
- Tells you [whether a failed insert is worth sending again](https://github.com/hyperi-io/dfe-clickhouse-rs/blob/main/docs/unified-client.md#when-an-insert-fails), from the server's own error code.
- Adds `ping` and `kill_query` to the [`clickhouse::Client`](https://docs.rs/dfe-clickhouse/latest/dfe_clickhouse/ext/index.html) you already use and reads the server's code out of its errors.

## Quick start

```sh
cargo add dfe-clickhouse --features unified,dynamic
cargo add serde_json
cargo add tokio --features macros,rt-multi-thread
```

This program needs ClickHouse 25.3 or later on `localhost:9000`, or wherever `CLICKHOUSE_ADDR` names. It logs in as `default` with no password (add `.with_password(..)` for one) and replaces any table called `quickstart_events`.

```rust,ignore
use std::time::Duration;

use dfe_clickhouse::dynamic::DynamicSchemaCache;
use dfe_clickhouse::{TcpClient, UnifiedClient};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server = std::env::var("CLICKHOUSE_ADDR").unwrap_or_else(|_| "localhost:9000".into());
    let client = UnifiedClient::Tcp(TcpClient::new(server));
    client
        .execute(
            "CREATE OR REPLACE TABLE quickstart_events
             (id UInt64, at DateTime('UTC'), tags Array(String), doc JSON)
             ENGINE = MergeTree ORDER BY id",
        )
        .await?;

    // The column types come from the table, so there is no struct to write.
    let schemas = DynamicSchemaCache::new(Duration::from_secs(300));
    let mut insert = client
        .dynamic_insert("default", "quickstart_events", schemas)
        .await?;
    for line in [
        r#"{"id": 1, "at": "2026-01-01T09:00:00Z", "tags": ["web"], "doc": {"user": {"name": "kim"}}}"#,
        r#"{"id": 2, "at": 1767258060, "tags": [], "doc": {"state": "open"}}"#,
    ] {
        let row: serde_json::Map<String, serde_json::Value> = serde_json::from_str(line)?;
        insert.write_map(&row).await?;
    }
    println!("inserted {} rows", insert.end().await?);

    let rows = client
        .fetch_columns(
            "SELECT concat(id, ' ', at, ' ', doc::String) AS line FROM quickstart_events ORDER BY id",
        )
        .await?;
    for line in rows.get::<String>("line")? {
        println!("{line}");
    }
    Ok(())
}
```

```text
inserted 2 rows
1 2026-01-01 09:00:00 {"user":{"name":"kim"}}
2 2026-01-01 09:01:00 {"state":"open"}
```

To send the same rows over HTTP, add `clickhouse` at the version [this crate's `Cargo.toml`](https://github.com/hyperi-io/dfe-clickhouse-rs/blob/main/Cargo.toml) names and make the client with `UnifiedClient::Http(clickhouse::Client::default().with_url("http://localhost:8123"))`.

No server handy? This starts a throwaway one:

```sh
docker run --rm -p 127.0.0.1:9000:9000 -p 127.0.0.1:8123:8123 -e CLICKHOUSE_SKIP_USER_SETUP=1 clickhouse/clickhouse-server
```

## Native or HTTP

On one machine native loaded 100,000 rows in about a fifth less time and server CPU than HTTP but used more client CPU. It doesn't [compress](https://github.com/hyperi-io/dfe-clickhouse-rs/issues/33) and sends about 5 times the bytes of HTTP with LZ4. Pick HTTP for a slow or metered link. See the [figures and how we ran them](https://github.com/hyperi-io/dfe-clickhouse-rs/blob/main/docs/insert-formats.md#native-against-http-rowbinary).

## Features

| Feature | What it adds |
|---|---|
| `ext` | The additions to `clickhouse::Client` (on by default) |
| `lz4` | LZ4 over HTTP (on by default) |
| `zstd` | Zstd over HTTP |
| `tcp` | The native client |
| `tls` | TLS for the native client (implies `tcp`) |
| `dynamic` | Inserts without a struct |
| `unified` | One client for both transports (implies `tcp`) |
| `full` | All of the above |

The two defaults add no dependency to the ones `clickhouse` brings.

## Docs and help

See the [API reference](https://docs.rs/dfe-clickhouse) and the [design docs](https://github.com/hyperi-io/dfe-clickhouse-rs/blob/main/docs/README.md).

Ask a question or report a bug in the [issues](https://github.com/hyperi-io/dfe-clickhouse-rs/issues). To build and test the crate, read [CONTRIBUTING](https://github.com/hyperi-io/dfe-clickhouse-rs/blob/main/CONTRIBUTING.md).

Licensed under [Apache-2.0](https://github.com/hyperi-io/dfe-clickhouse-rs/blob/main/LICENSE). Third-party attributions are in [NOTICE](https://github.com/hyperi-io/dfe-clickhouse-rs/blob/main/NOTICE).
