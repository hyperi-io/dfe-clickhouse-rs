// Project:   dfe-clickhouse
// File:      examples/quickstart.rs
// Purpose:   The README's first example, as a program to run
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Insert JSON rows into a table and read them back, over the native protocol.
//!
//! ```text
//! cargo run --features unified,dynamic --example quickstart
//! ```
//!
//! It needs a server on `localhost:9000`, or wherever `CLICKHOUSE_ADDR` names,
//! and replaces the table `quickstart_events` in the `default` database.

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
