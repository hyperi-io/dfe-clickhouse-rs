// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 HYPERI PTY LIMITED

// Project:   dfe-clickhouse
// File:      src/dynamic/schema.rs
// Purpose:   system.columns schema fetch + TTL cache for dynamic inserts
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Schema reflection for dynamic inserts.
//!
//! Fetches column definitions from `system.columns` and the table's comment from
//! `system.tables`, over HTTP or the native protocol, and caches them with a TTL. Each column's parsed type (carried on
//! [`ColumnDef`]) drives the runtime RowBinary encoding in [`super::encode`].

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

// tokio's Instant: `tokio::time::pause()` cannot drive `std`'s, and outside a
// runtime this one falls through to the std clock anyway.
use tokio::time::Instant;

use clickhouse::Client;

#[cfg(feature = "tcp")]
use crate::tcp::TcpClient;

use super::encode::ColumnDef;
use super::error::DynamicError;

/// Resolved schema for a single table -- an ordered list of columns plus a
/// name index for O(1) lookup during encoding.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct DynamicSchema {
    /// Fully qualified table name (database.table).
    pub table: String,
    /// Columns in declaration (position) order.
    pub columns: Vec<ColumnDef>,
    /// The table's `COMMENT`, empty when it has none.
    pub comment: String,
    column_index: HashMap<String, usize>,
}

impl DynamicSchema {
    /// Build a schema from an ordered column list.
    #[must_use]
    pub fn from_columns(table: impl Into<String>, columns: Vec<ColumnDef>) -> Self {
        let column_index = columns
            .iter()
            .enumerate()
            .map(|(i, c)| (c.name.clone(), i))
            .collect();
        Self {
            table: table.into(),
            columns,
            comment: String::new(),
            column_index,
        }
    }

    /// The same schema carrying the table's `comment`.
    #[must_use]
    pub fn with_comment(mut self, comment: impl Into<String>) -> Self {
        self.comment = comment.into();
        self
    }

    /// Look up a column by name.
    #[must_use]
    pub fn column(&self, name: &str) -> Option<&ColumnDef> {
        self.column_index.get(name).map(|&i| &self.columns[i])
    }

    /// Columns that must appear in the INSERT (no server-side default).
    pub fn required_columns(&self) -> impl Iterator<Item = &ColumnDef> {
        self.columns.iter().filter(|c| !c.has_default)
    }

    /// Columns that may be omitted because the server supplies a default.
    pub fn optional_columns(&self) -> impl Iterator<Item = &ColumnDef> {
        self.columns.iter().filter(|c| c.has_default)
    }

    /// Number of columns.
    #[must_use]
    pub fn len(&self) -> usize {
        self.columns.len()
    }

    /// Whether the schema has no columns.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    /// Whether any column holds JSON at any depth (`Nullable(JSON)`,
    /// `Array(JSON)`, a `Map` of JSON).
    ///
    /// When true, RowBinary inserts must set
    /// `input_format_binary_read_json_as_string=1`, because the encoder writes
    /// JSON values as length-prefixed strings rather than the structured
    /// path-value binary ClickHouse expects by default.
    #[must_use]
    pub fn has_json_columns(&self) -> bool {
        self.columns.iter().any(|c| c.ty.contains_json())
    }

    /// Whether `other` has the same columns in the same order, each with the
    /// same type and default kind. A caller holding the schema rows were
    /// encoded against compares it with a fresh read to tell a rejection of
    /// the rows from drift in the table. Comments are not compared.
    #[must_use]
    pub fn same_columns(&self, other: &DynamicSchema) -> bool {
        self.columns.len() == other.columns.len()
            && self.columns.iter().zip(&other.columns).all(|(a, b)| {
                a.name == b.name && a.ty.raw == b.ty.raw && a.default_kind == b.default_kind
            })
    }
}

/// One row of the `system.columns` projection we query. Every row repeats the
/// table's comment.
#[derive(clickhouse::Row, serde::Deserialize)]
struct SysColumn {
    name: String,
    col_type: String,
    default_kind: String,
    comment: String,
    table_comment: String,
}

/// The `system.columns` projection a schema is read from, on either transport.
/// A scalar subquery is Nullable, so `ifNull` keeps `table_comment` a String,
/// and a comment can hold any bytes, so `toValidUTF8` keeps both readable.
///
/// `{database:String}` and `{table:String}` are server-side parameters: HTTP
/// sends them as `param_*` request parameters and TCP in the Query packet's
/// parameters section, so no value is ever part of the SQL text.
const SYSTEM_COLUMNS_SQL: &str = "SELECT name, type AS col_type, default_kind, \
     toValidUTF8(comment) AS comment, \
     ifNull((SELECT toValidUTF8(comment) FROM system.tables \
     WHERE database = {database:String} AND name = {table:String}), '') AS table_comment \
     FROM system.columns \
     WHERE database = {database:String} AND table = {table:String} \
     ORDER BY position";

/// `value` as the Field dump a TCP query parameter carries.
///
/// The server restores the dump to a string and then reads that string a second
/// time as escaped text, where a backslash starts an escape and a raw tab or
/// newline ends the value. So the value is escaped for the text reader first,
/// then quoted for the dump.
#[cfg(feature = "tcp")]
fn tcp_param(value: &str) -> String {
    let mut text = String::with_capacity(value.len());
    for c in value.chars() {
        match c {
            '\\' => text.push_str(r"\\"),
            '\t' => text.push_str(r"\t"),
            '\n' => text.push_str(r"\n"),
            '\r' => text.push_str(r"\r"),
            '\0' => text.push_str(r"\0"),
            c => text.push(c),
        }
    }
    crate::sql::string(&text)
}

/// Rows to schema, whichever transport read them; empty means no such table.
fn schema_from_system_columns(
    full_table: String,
    mut rows: Vec<SysColumn>,
) -> Result<Arc<DynamicSchema>, DynamicError> {
    let Some(first) = rows.first_mut() else {
        return Err(DynamicError::EmptySchema { table: full_table });
    };
    let comment = std::mem::take(&mut first.table_comment);
    let columns = rows
        .into_iter()
        .map(|r| {
            ColumnDef::with_default_kind(r.name, r.col_type, r.default_kind).with_comment(r.comment)
        })
        .collect();
    let schema = DynamicSchema::from_columns(full_table, columns).with_comment(comment);
    Ok(Arc::new(schema))
}

/// Fetch a table's schema over HTTP, failing with
/// [`crate::Error::TimedOut`] once `bound` passes.
///
/// Columns come back in declaration order. Shared rather than owned, so the
/// caller can hand the same schema to the cache and to an insert.
///
/// # Errors
///
/// [`DynamicError::SchemaFetch`] if the query fails or runs past `bound`, or
/// [`DynamicError::EmptySchema`] if the table has no columns (or does not
/// exist).
pub async fn fetch_dynamic_schema(
    client: &Client,
    database: &str,
    table: &str,
    bound: Option<Duration>,
) -> Result<Arc<DynamicSchema>, DynamicError> {
    let full_table = format!("{database}.{table}");
    let read = async {
        Ok(client
            .query_raw(SYSTEM_COLUMNS_SQL)
            .param("database", database)
            .param("table", table)
            .fetch_all::<SysColumn>()
            .await?)
    };
    let rows = within(bound, read)
        .await
        .map_err(|source| fetch_failed(&full_table, source))?;
    schema_from_system_columns(full_table, rows)
}

/// Fetch a table's schema over the native protocol,
/// failing with [`crate::Error::TimedOut`] once `bound` passes.
///
/// # Errors
///
/// As [`fetch_dynamic_schema`].
#[cfg(feature = "tcp")]
#[cfg_attr(docsrs, doc(cfg(feature = "tcp")))]
pub async fn fetch_dynamic_schema_tcp(
    client: &TcpClient,
    database: &str,
    table: &str,
    bound: Option<Duration>,
) -> Result<Arc<DynamicSchema>, DynamicError> {
    let full_table = format!("{database}.{table}");
    let read = async {
        let blocks = client
            .query(SYSTEM_COLUMNS_SQL)
            .param("database", tcp_param(database))
            .param("table", tcp_param(table))
            .fetch_blocks()
            .await?;
        let mut rows = Vec::new();
        for block in &blocks {
            let names = block.column_as::<String>("name")?;
            let types = block.column_as::<String>("col_type")?;
            let kinds = block.column_as::<String>("default_kind")?;
            let comments = block.column_as::<String>("comment")?;
            let table_comments = block.column_as::<String>("table_comment")?;
            rows.extend(
                names
                    .into_iter()
                    .zip(types)
                    .zip(kinds)
                    .zip(comments)
                    .zip(table_comments)
                    .map(
                        |((((name, col_type), default_kind), comment), table_comment)| SysColumn {
                            name,
                            col_type,
                            default_kind,
                            comment,
                            table_comment,
                        },
                    ),
            );
        }
        Ok(rows)
    };
    let rows = within(bound, read)
        .await
        .map_err(|source| fetch_failed(&full_table, source))?;
    schema_from_system_columns(full_table, rows)
}

/// Run `read`, failing it with [`crate::Error::TimedOut`] once `bound` passes.
///
/// Dropping a TCP step mid-way is safe: an unsettled insert session poisons
/// its connection on drop, so nothing reuses a half-written INSERT.
pub(crate) async fn within<T>(
    bound: Option<Duration>,
    read: impl Future<Output = crate::Result<T>>,
) -> crate::Result<T> {
    match bound {
        Some(bound) => tokio::time::timeout(bound, read)
            .await
            .unwrap_or(Err(crate::Error::TimedOut)),
        None => read.await,
    }
}

fn fetch_failed(full_table: &str, source: crate::Error) -> DynamicError {
    DynamicError::SchemaFetch {
        table: full_table.to_string(),
        source: Box::new(source),
    }
}

/// The most tables a [`DynamicSchemaCache`] holds. Past it the oldest entry
/// makes room, so a caller writing to ever-new table names stays bounded.
pub const MAX_CACHED_TABLES: usize = 10_000;

/// TTL-based schema cache, safe to share across insert tasks via `Arc`.
///
/// A `std::sync::RwLock` and not an async one: a lookup is one hash probe per
/// batch and a write is rare, so the guard is never held across an await.
#[non_exhaustive]
pub struct DynamicSchemaCache {
    inner: RwLock<HashMap<String, CacheEntry>>,
    ttl: Duration,
}

struct CacheEntry {
    schema: Arc<DynamicSchema>,
    fetched_at: Instant,
}

impl DynamicSchemaCache {
    /// Number of tables held, fresh or not yet dropped.
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.read().map_or(0, |g| g.len())
    }

    /// Whether the cache holds no tables.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// How long a fetched schema is served before it is fetched again.
    #[must_use]
    pub fn ttl(&self) -> Duration {
        self.ttl
    }

    /// Create a cache with the given freshness window, wrapped in `Arc`.
    #[must_use]
    pub fn new(ttl: Duration) -> Arc<Self> {
        Arc::new(Self {
            inner: RwLock::new(HashMap::new()),
            ttl,
        })
    }

    /// Return the cached schema if present and still fresh.
    ///
    /// Shared, not cloned: a schema carries a `ParsedType` tree per column and
    /// a consumer opens a fresh insert per flush per table.
    #[must_use]
    pub fn get(&self, table: &str) -> Option<Arc<DynamicSchema>> {
        let guard = self.inner.read().ok()?;
        guard.get(table).and_then(|e| {
            if e.fetched_at.elapsed() < self.ttl {
                Some(Arc::clone(&e.schema))
            } else {
                None
            }
        })
    }

    /// Tables whose schema expires within `headroom`, for a caller that reads
    /// them again before [`Self::get`] misses. One already expired is listed
    /// until the next [`Self::insert`] drops it.
    #[must_use]
    pub fn expiring_within(&self, headroom: Duration) -> Vec<String> {
        self.inner.read().map_or_else(
            |_| Vec::new(),
            |guard| {
                guard
                    .iter()
                    .filter(|(_, e)| e.fetched_at.elapsed().saturating_add(headroom) >= self.ttl)
                    .map(|(table, _)| table.clone())
                    .collect()
            },
        )
    }

    /// Insert or refresh a table's schema. Expired entries are dropped here,
    /// and the oldest entry makes room once [`MAX_CACHED_TABLES`] are held.
    pub fn insert(&self, table: &str, schema: Arc<DynamicSchema>) {
        if let Ok(mut guard) = self.inner.write() {
            guard.retain(|_, e| e.fetched_at.elapsed() < self.ttl);
            if guard.len() >= MAX_CACHED_TABLES
                && !guard.contains_key(table)
                && let Some(oldest) = guard
                    .iter()
                    .min_by_key(|(_, e)| e.fetched_at)
                    .map(|(name, _)| name.clone())
            {
                guard.remove(&oldest);
            }
            guard.insert(
                table.to_string(),
                CacheEntry {
                    schema,
                    fetched_at: Instant::now(),
                },
            );
        }
    }

    /// Drop a single table, forcing a re-fetch on next access (used by the
    /// schema-mismatch recovery path).
    pub fn invalidate(&self, table: &str) {
        if let Ok(mut guard) = self.inner.write() {
            guard.remove(table);
        }
    }

    /// Drop all cached schemas.
    pub fn invalidate_all(&self) {
        if let Ok(mut guard) = self.inner.write() {
            guard.clear();
        }
    }
}

impl std::fmt::Debug for DynamicSchemaCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.inner.read().map_or(0, |g| g.len());
        f.debug_struct("DynamicSchemaCache")
            .field("ttl", &self.ttl)
            .field("entries", &count)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(name: &str, type_str: &str, default_kind: &str) -> ColumnDef {
        ColumnDef::with_default_kind(name, type_str, default_kind)
    }

    fn shared(table: &str, columns: Vec<ColumnDef>) -> Arc<DynamicSchema> {
        Arc::new(DynamicSchema::from_columns(table, columns))
    }

    #[test]
    fn schema_basic_lookup_and_required() {
        let schema = DynamicSchema::from_columns(
            "db.test",
            vec![
                col("id", "UInt64", ""),
                col("name", "String", ""),
                col("created_at", "DateTime64(3)", "DEFAULT"),
            ],
        );
        assert_eq!(schema.len(), 3);
        assert!(!schema.is_empty());
        assert!(schema.column("id").is_some());
        assert!(schema.column("missing").is_none());
        assert_eq!(schema.required_columns().count(), 2);
        assert_eq!(schema.optional_columns().count(), 1);
    }

    #[test]
    fn has_default_tracks_default_kind() {
        assert!(col("ts", "DateTime64(3)", "DEFAULT").has_default);
        assert!(col("mv", "String", "MATERIALIZED").has_default);
        assert!(!col("id", "UInt64", "").has_default);
    }

    #[test]
    fn detects_json_at_any_depth() {
        for (ty, json) in [
            ("String", false),
            ("Array(String)", false),
            ("Map(String, Array(UInt8))", false),
            ("JSON", true),
            ("JSON(max_dynamic_paths=2048)", true),
            ("Nullable(JSON)", true),
            ("Array(JSON)", true),
            ("Map(LowCardinality(String), JSON)", true),
            ("Array(Map(String, Array(JSON)))", true),
        ] {
            let schema = DynamicSchema::from_columns(
                "db.t",
                vec![col("id", "UInt64", ""), col("c", ty, "")],
            );
            assert_eq!(schema.has_json_columns(), json, "{ty}");
        }
    }

    #[test]
    fn cache_insert_get_invalidate() {
        let cache = DynamicSchemaCache::new(Duration::from_secs(300));
        assert!(cache.get("db.t").is_none());
        cache.insert("db.t", shared("db.t", vec![col("id", "UInt64", "")]));
        assert!(cache.get("db.t").is_some());
        cache.invalidate("db.t");
        assert!(cache.get("db.t").is_none());
    }

    /// Two readers get the same allocation, not two deep copies of the tree.
    #[test]
    fn cache_hands_out_a_shared_schema() {
        let cache = DynamicSchemaCache::new(Duration::from_secs(300));
        cache.insert("db.t", shared("db.t", vec![col("id", "UInt64", "")]));
        let first = cache.get("db.t").expect("just inserted");
        let second = cache.get("db.t").expect("still cached");
        assert!(Arc::ptr_eq(&first, &second));
    }

    #[tokio::test(start_paused = true)]
    async fn cache_respects_ttl() {
        let ttl = Duration::from_secs(300);
        let cache = DynamicSchemaCache::new(ttl);
        cache.insert("db.t", shared("db.t", vec![col("id", "UInt64", "")]));

        // Every wait is driven explicitly; nothing here sleeps for real.
        tokio::time::advance(
            ttl.checked_sub(Duration::from_secs(1))
                .expect("ttl exceeds 1s"),
        )
        .await;
        assert!(cache.get("db.t").is_some(), "still inside the TTL");
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(cache.get("db.t").is_none(), "past the TTL");
    }

    /// Each table is listed from `headroom` before its expiry, and one read
    /// again is not.
    #[tokio::test(start_paused = true)]
    async fn expiring_within_lists_the_tables_close_to_their_ttl() {
        let headroom = Duration::from_secs(30);
        let cache = DynamicSchemaCache::new(Duration::from_secs(300));
        assert_eq!(cache.expiring_within(Duration::MAX), [""; 0]);

        let insert = |t: &str| cache.insert(t, shared(t, vec![col("id", "UInt64", "")]));
        insert("db.old");
        tokio::time::advance(Duration::from_secs(269)).await;
        insert("db.new");
        assert_eq!(cache.expiring_within(headroom), [""; 0], "31 s left");

        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(cache.expiring_within(headroom), ["db.old"]);
        tokio::time::advance(Duration::from_secs(60)).await;
        assert_eq!(cache.expiring_within(headroom), ["db.old"], "expired");
        assert_eq!(cache.expiring_within(Duration::MAX).len(), 2);

        insert("db.old");
        assert_eq!(cache.expiring_within(headroom), [""; 0], "read again");
    }

    /// An expired entry is gone once anything is written, so a caller seeing
    /// ever-new table names does not keep every schema it ever read, and the
    /// cache holds at most its capacity, oldest out first.
    #[tokio::test(start_paused = true)]
    async fn the_cache_drops_expired_entries_and_holds_its_capacity() {
        let cache = DynamicSchemaCache::new(Duration::from_secs(1));
        cache.insert("db.old", shared("db.old", vec![col("id", "UInt64", "")]));
        tokio::time::advance(Duration::from_secs(2)).await;
        cache.insert("db.new", shared("db.new", vec![col("id", "UInt64", "")]));
        assert_eq!(cache.len(), 1, "the expired entry went on the next write");

        let cache = DynamicSchemaCache::new(Duration::from_secs(300));
        for i in 0..=MAX_CACHED_TABLES {
            cache.insert(
                &format!("db.t{i}"),
                shared("db.t", vec![col("id", "UInt64", "")]),
            );
            tokio::time::advance(Duration::from_millis(1)).await;
        }
        assert_eq!(cache.len(), MAX_CACHED_TABLES);
        assert!(cache.get("db.t0").is_none(), "the oldest entry made room");
        assert!(cache.get(&format!("db.t{MAX_CACHED_TABLES}")).is_some());
    }

    #[test]
    fn cache_invalidate_all() {
        let cache = DynamicSchemaCache::new(Duration::from_secs(300));
        cache.insert("db.t1", shared("db.t1", vec![col("id", "UInt64", "")]));
        cache.insert("db.t2", shared("db.t2", vec![col("id", "UInt64", "")]));
        assert!(cache.get("db.t1").is_some());
        assert!(cache.get("db.t2").is_some());
        cache.invalidate_all();
        assert!(cache.get("db.t1").is_none());
        assert!(cache.get("db.t2").is_none());
    }

    #[test]
    fn an_empty_projection_is_an_empty_schema_error() {
        let err = schema_from_system_columns("db.gone".to_string(), Vec::new())
            .expect_err("no columns means no such table");
        assert!(matches!(err, DynamicError::EmptySchema { .. }), "{err:?}");
    }

    /// The dump is a single-quoted literal whose body is the value escaped for
    /// the server's text reader (backslash, tab, newline, CR, NUL) and then
    /// for the quoting (backslash, quote, backquote).
    #[cfg(feature = "tcp")]
    #[test]
    fn tcp_param_escapes_for_the_text_reader_then_the_quoting() {
        for (value, dump) in [
            ("db", "'db'"),
            ("", "''"),
            ("t'; DROP TABLE users; --", r"'t\'; DROP TABLE users; --'"),
            (r"t\", r"'t\\\\'"),
            (r"it's\a", r"'it\'s\\\\a'"),
            ("a\tb\nc\rd\0e", r"'a\\tb\\nc\\rd\\0e'"),
            ("a`b", r"'a\`b'"),
        ] {
            assert_eq!(tcp_param(value), dump, "{value:?}");
        }
    }

    /// A column added, dropped, retyped, re-defaulted or moved is a different
    /// schema. The table name is not part of the comparison.
    #[test]
    fn same_columns_compares_name_type_default_and_order() {
        let base = || vec![col("id", "UInt64", ""), col("_uuid", "UUID", "DEFAULT")];
        let schema = DynamicSchema::from_columns("db.t", base());
        assert!(schema.same_columns(&DynamicSchema::from_columns("db.other", base())));
        for changed in [
            vec![col("id", "UInt64", "")],
            vec![col("id", "UInt32", ""), col("_uuid", "UUID", "DEFAULT")],
            vec![col("id", "UInt64", ""), col("_uuid", "UUID", "")],
            vec![col("_uuid", "UUID", "DEFAULT"), col("id", "UInt64", "")],
            vec![
                col("id", "UInt64", ""),
                col("_uuid", "UUID", "DEFAULT"),
                col("x", "UInt8", ""),
            ],
        ] {
            let other = DynamicSchema::from_columns("db.t", changed);
            assert!(!schema.same_columns(&other), "{:?}", other.columns);
        }
        assert_eq!(
            DynamicSchemaCache::new(Duration::from_secs(7)).ttl(),
            Duration::from_secs(7)
        );
    }

    /// A server that accepts the connection and never answers: the bound ends
    /// the read with a timed-out schema fetch, which is retriable.
    #[tokio::test]
    async fn a_bounded_schema_read_times_out_against_a_silent_server() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let held = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(30)).await;
            drop(sock);
        });
        let client = Client::default().with_url(format!("http://{addr}"));
        let err = fetch_dynamic_schema(&client, "db", "t", Some(Duration::from_millis(200)))
            .await
            .expect_err("the server never answers");
        assert!(err.is_timed_out(), "{err:?}");
        assert!(err.is_retriable());
        held.abort();
    }
}
