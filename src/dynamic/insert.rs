// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 HYPERI PTY LIMITED

// Project:   dfe-clickhouse
// File:      src/dynamic/insert.rs
// Purpose:   DynamicInsert adapter over the clickhouse-rs RowBinary/Native sinks
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Single-table dynamic insert with schema-mismatch recovery.
//!
//! [`DynamicInsert`] encodes each `Map<String, Value>` against a
//! [`DynamicSchema`] and ships the rows through one of two sinks:
//!
//! - HTTP -- `Client::insert_formatted_with(... FORMAT RowBinaryWithNamesAndTypes)`,
//!   written row-wise. The header declares each column's cached type, and the
//!   server refuses the INSERT when the table's type differs. The schema is
//!   read on the first write and cached.
//! - TCP (`tcp` feature) -- `TcpClient::insert_native(... FORMAT Native)`, with
//!   [`DynamicRow::encode_into`] rows transposed into columnar blocks by
//!   [`crate::native::encode_columns`]. The schema block the server answers the
//!   INSERT with is checked against the cached types before any row is sent.
//!   The schema is supplied by the caller, which
//!   [`crate::unified::UnifiedClient::dynamic_insert`] reads over the same TCP
//!   connection before opening the insert.
//!
//! Both sinks send once 1 MiB is buffered, so memory holds one chunk of the
//! batch, never the whole of it.
//!
//! Neither format carries a per-row default, so an INSERT names only the
//! defaulted columns its rows supply, and the server fills the rest. Rows that
//! supply a different set go to an INSERT of their own. HTTP keeps up to four
//! of those open at once, so a batch is one INSERT per set its rows carry. TCP
//! keeps one, so a row with a new set commits the rows before it.
//! A client `insert_deduplication_token` is split the same way, one token per
//! INSERT, so the INSERTs of one batch do not suppress each other.
//!
//! On a schema-mismatch error the cached schema is invalidated so the next
//! insert re-fetches, unless [`SchemaRefresh::AtExpiry`] says to keep it until
//! its TTL. [`InsertTimeouts`] bounds each step on the client side.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use serde_json::{Map, Value};

use clickhouse::Client;
use clickhouse::insert_formatted::InsertFormatted;

use super::encode::{ColumnDef, DynamicRow, enc_err};
use super::error::DynamicError;
#[cfg(feature = "tcp")]
use super::schema::within;
use super::schema::{DynamicSchema, DynamicSchemaCache, fetch_dynamic_schema};

use crate::native::io::ClickHouseBytesWrite;
#[cfg(feature = "tcp")]
use crate::native::{ColumnSchema, encode_columns};
use crate::sql;
#[cfg(feature = "tcp")]
use crate::tcp::connection_actor::MAX_INSERT_BLOCK_BYTES;
#[cfg(feature = "tcp")]
use crate::tcp::{TcpClient, TcpInsertSession};

/// The server setting that makes a RowBinary reader take a length-prefixed
/// string as a JSON value, which is how the dynamic encoder writes JSON
/// columns on the wire.
const JSON_AS_STRING_SETTING: &str = "input_format_binary_read_json_as_string";

/// Server settings, set on every HTTP insert into JSON columns, that keep a
/// date-like string at a JSON path a String. The server default stores it as
/// `Date` or `DateTime`, which mixes types at a path that also carries strings.
/// A Native insert's String-to-JSON cast ignores them.
const NO_DATE_INFERENCE: [(&str, &str); 2] = [
    ("input_format_try_infer_dates", "0"),
    ("input_format_try_infer_datetimes", "0"),
];

/// The server setting that checks each header type against the table's.
/// Set on every HTTP insert, so a client default or a user profile cannot turn
/// the check off and let a stale type's bytes be read as the table's.
const TYPES_FROM_HEADER_SETTING: &str = "input_format_with_types_use_header";

/// The server setting that reads header types as binary encodings, where the
/// header carries them as type names. Set off on every HTTP insert.
const BINARY_TYPES_SETTING: &str = "input_format_binary_decode_types_in_binary_format";

/// The server setting that makes a `RowBinaryWithDefaults` reader fill a
/// flagged column with its DEFAULT expression. Off, it writes the type's zero.
/// Set on an HTTP insert of rows that supply no column at all.
const DEFAULTS_FOR_OMITTED_SETTING: &str = "input_format_defaults_for_omitted_fields";

/// The setting a caller sets to make a retried batch land once.
const DEDUP_TOKEN_SETTING: &str = "insert_deduplication_token";

/// HTTP INSERTs held open at once, one per set of defaulted columns the rows
/// supply. A row with a further set commits the oldest first.
const MAX_OPEN_HTTP_INSERTS: usize = 4;

/// Send the buffered rows once they reach this many encoded bytes: an HTTP
/// chunk, or a TCP block if the row cap has not come first. A row cap alone
/// lets a wide row buffer a gigabyte before the first send.
const FLUSH_BYTES: usize = 1 << 20;

/// Client-side bounds on one dynamic insert. `None` leaves a step unbounded
/// here, under whatever bound the client itself carries.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct InsertTimeouts {
    /// Bound on the schema read, on opening the INSERT, and on handing over
    /// each chunk or block.
    pub send: Option<Duration>,
    /// Bound on the server's answer once every row is sent. Over TCP it
    /// replaces the client's read timeout there, and `None` is 30 s.
    pub end: Option<Duration>,
}

impl InsertTimeouts {
    /// Bounds on sending and on the server's final answer.
    #[must_use]
    pub const fn new(send: Option<Duration>, end: Option<Duration>) -> Self {
        Self { send, end }
    }
}

/// What a schema-mismatch rejection does to the cached schema.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum SchemaRefresh {
    /// Drop it, so the next insert reads the table again.
    #[default]
    OnMismatch,
    /// Keep it until the cache's TTL expires.
    AtExpiry,
}

/// The client rows are written through, and where the schema comes from.
enum Backend {
    Http {
        client: Client,
        cache: Arc<DynamicSchemaCache>,
    },
    #[cfg(feature = "tcp")]
    Tcp {
        client: TcpClient,
        /// The cache the caller read the schema from, if any, so a mismatch
        /// drops the entry there.
        cache: Option<Arc<DynamicSchemaCache>>,
    },
}

/// The sink carrying one INSERT.
enum OpenSink {
    Http {
        insert: InsertFormatted,
        /// RowBinary rows held for the next chunk, behind the
        /// `RowBinaryWithNamesAndTypes` header in the first one.
        chunk: Vec<u8>,
    },
    /// Rows that supply no column, sent as `RowBinaryWithDefaults` with every
    /// column flagged, so no value bytes cross the wire.
    HttpDefaults {
        insert: InsertFormatted,
        /// One flag byte per column per row, held for the next chunk.
        chunk: Vec<u8>,
    },
    #[cfg(feature = "tcp")]
    Tcp {
        session: TcpInsertSession,
        /// Native block headers for the insert columns, parsed once.
        native: Vec<ColumnSchema>,
        /// RowBinary rows held for the next Native block.
        block: RowBlock,
        /// Bound on handing over each block.
        bound: Option<Duration>,
    },
}

impl OpenSink {
    /// Hand over the rows held for the next chunk or block.
    async fn send(&mut self, full_table: &str) -> Result<(), DynamicError> {
        match self {
            Self::Http { insert, chunk } | Self::HttpDefaults { insert, chunk } => {
                send_chunk(insert, chunk, full_table).await
            }
            #[cfg(feature = "tcp")]
            Self::Tcp {
                session,
                native,
                block,
                bound,
            } => send_block(session, native, block, full_table, *bound).await,
        }
    }

    /// Drop the INSERT uncommitted.
    fn abandon(self) {
        match self {
            Self::Http { insert, .. } | Self::HttpDefaults { insert, .. } => drop(insert),
            #[cfg(feature = "tcp")]
            Self::Tcp { session, .. } => session.abort(),
        }
    }
}

/// Rows buffered for the next Native block, with the row buffers recycled
/// between blocks.
///
/// [`crate::native::encode_columns`] transposes from `&[Vec<u8>]`, so each row
/// stays its own `Vec`; `spare` hands the emptied ones back on the next block
/// so a steady-state insert allocates once, not once per row.
#[cfg(feature = "tcp")]
#[derive(Default)]
struct RowBlock {
    rows: Vec<Vec<u8>>,
    spare: Vec<Vec<u8>>,
    bytes: usize,
}

#[cfg(feature = "tcp")]
impl RowBlock {
    fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Encode one row into a recycled buffer. A row that fails to encode
    /// returns its buffer to the pool and leaves the block unchanged.
    fn push(&mut self, row: &DynamicRow<'_>) -> Result<(), DynamicError> {
        let mut buf = self.spare.pop().unwrap_or_default();
        buf.clear();
        if let Err(e) = row.encode_into(&mut buf) {
            self.spare.push(buf);
            return Err(e);
        }
        self.bytes += buf.len();
        self.rows.push(buf);
        Ok(())
    }

    /// Whether the block has hit either flush trigger.
    fn is_full(&self, row_cap: u64) -> bool {
        self.bytes >= FLUSH_BYTES || self.rows.len() as u64 >= row_cap
    }

    /// Take the rows for a send, keeping their buffers for the next block.
    fn recycle(&mut self) {
        self.spare.append(&mut self.rows);
        self.bytes = 0;
    }
}

/// An open INSERT: which defaulted columns its rows supply, the columns it
/// names, and the sink carrying it.
struct Active {
    /// [`default_shape`] of the rows it takes.
    shape: Vec<bool>,
    columns: Vec<ColumnDef>,
    sink: OpenSink,
}

/// Dynamic insert for a single table.
///
/// Encodes runtime-shaped `Map<String, Value>` rows to ClickHouse using a
/// schema fetched from the server. The rows are binary on the wire, so the
/// server parses no JSON outside a `JSON` column.
///
/// Rows that supply different sets of defaulted columns go out as separate
/// INSERTs. Over HTTP up to four stay open until [`end`][Self::end], and a
/// row with a further set commits the oldest first. Over TCP a row with
/// another set commits the rows before it. So rows can be stored before `end`
/// is called: a batch that fails or is given up on half way may be partly
/// stored, and sending it again can store those rows twice.
#[must_use = "a DynamicInsert must be finished with `.end().await` to commit the rows"]
#[non_exhaustive]
pub struct DynamicInsert {
    backend: Backend,
    database: String,
    table: String,
    schema: Option<Arc<DynamicSchema>>,
    /// Open INSERTs, oldest first.
    active: Vec<Active>,
    /// [`default_shape`] of every INSERT opened so far, in order.
    opened: Vec<Vec<bool>>,
    rows_written: u64,
    /// Set while counted rows are on their way to the server, and left set by
    /// a failure or a dropped future: they may be lost, so no later call may
    /// report the batch stored.
    lost_rows: Option<LostRows>,
    timeouts: InsertTimeouts,
    refresh: SchemaRefresh,
}

/// How an insert came to lose rows it had counted.
enum LostRows {
    /// A send or a commit has not returned. Seen by a later call, its future
    /// was dropped.
    InFlight,
    /// A send or a commit failed with this.
    Failed(DynamicError),
}

impl DynamicInsert {
    /// Insert over HTTP. The schema is fetched on the first write and cached in
    /// `schema_cache`.
    pub fn http(
        client: Client,
        database: &str,
        table: &str,
        schema_cache: Arc<DynamicSchemaCache>,
    ) -> Self {
        let backend = Backend::Http {
            client,
            cache: schema_cache,
        };
        Self::new(backend, database, table, None)
    }

    /// Insert over the native protocol against a caller-supplied schema.
    /// Nothing is fetched or cached here -- the caller resolved the schema
    /// before opening the insert.
    #[cfg(feature = "tcp")]
    pub fn tcp(client: TcpClient, database: &str, table: &str, schema: Arc<DynamicSchema>) -> Self {
        let backend = Backend::Tcp {
            client,
            cache: None,
        };
        Self::new(backend, database, table, Some(schema))
    }

    fn new(
        backend: Backend,
        database: &str,
        table: &str,
        schema: Option<Arc<DynamicSchema>>,
    ) -> Self {
        Self {
            backend,
            database: database.to_string(),
            table: table.to_string(),
            schema,
            active: Vec::new(),
            opened: Vec::new(),
            rows_written: 0,
            lost_rows: None,
            timeouts: InsertTimeouts::default(),
            refresh: SchemaRefresh::default(),
        }
    }

    /// Name the cache a TCP insert's schema was read from, so a mismatch drops
    /// it there and the next insert reads the table again. HTTP inserts
    /// already hold their cache.
    #[cfg(feature = "tcp")]
    pub fn with_schema_cache(mut self, schema_cache: Arc<DynamicSchemaCache>) -> Self {
        if let Backend::Tcp { cache, .. } = &mut self.backend {
            *cache = Some(schema_cache);
        }
        self
    }

    /// Bound each step on the client side (default: unbounded here).
    pub fn with_timeouts(mut self, timeouts: InsertTimeouts) -> Self {
        self.timeouts = timeouts;
        self
    }

    /// Say what a schema-mismatch rejection does to the cached schema
    /// (default [`SchemaRefresh::OnMismatch`]).
    pub fn with_schema_refresh(mut self, refresh: SchemaRefresh) -> Self {
        self.refresh = refresh;
        self
    }

    fn full_table(&self) -> String {
        full_name(&self.database, &self.table)
    }

    /// Load the schema (from cache, else the server) if not already held.
    async fn ensure_schema(&mut self) -> Result<(), DynamicError> {
        if self.schema.is_some() {
            return Ok(());
        }
        let full = self.full_table();
        let schema = match &self.backend {
            Backend::Http { client, cache } => {
                if let Some(cached) = cache.get(&full) {
                    cached
                } else {
                    // Boxed: the read runs once per cache miss, and inline its
                    // future would size every `write_map` future to match.
                    let fetched = Box::pin(fetch_dynamic_schema(
                        client,
                        &self.database,
                        &self.table,
                        self.timeouts.send,
                    ))
                    .await?;
                    cache.insert(&full, Arc::clone(&fetched));
                    fetched
                }
            }
            #[cfg(feature = "tcp")]
            Backend::Tcp { .. } => return Ok(()),
        };
        self.schema = Some(schema);
        Ok(())
    }

    /// Open an INSERT for rows shaped like `row` and push it as the newest:
    /// every required column, plus the defaulted ones `row` supplies.
    ///
    /// `raw_names` are column names supplied via raw passthrough (e.g. `_json`)
    /// that must be in the INSERT even if absent from the row map.
    // The only await is opening the TCP session; the HTTP sink opens
    // synchronously. Callers await this either way, so the signature is fixed.
    #[cfg_attr(
        not(feature = "tcp"),
        allow(clippy::unused_async, clippy::unused_async_trait_impl)
    )]
    async fn open(
        &mut self,
        row: &Map<String, Value>,
        raw_names: &[&str],
    ) -> Result<(), DynamicError> {
        let schema = self
            .schema
            .as_ref()
            .ok_or_else(|| enc_err("", "schema not available after fetch"))?;

        let shape: Vec<bool> = default_shape(row, raw_names, schema).collect();
        let selected = select_columns(row, raw_names, schema);
        // A row that supplies no column names none, and an INSERT must name one.
        let defaults_only = selected.is_empty();
        let columns = if defaults_only {
            schema
                .columns
                .iter()
                .filter(|c| insertable(c))
                .cloned()
                .collect()
        } else {
            selected
        };
        if columns.is_empty() {
            return Err(enc_err("", "no columns to insert for this row"));
        }
        let json_columns = schema.has_json_columns();
        let set: Vec<String> = schema
            .columns
            .iter()
            .filter(|c| c.has_default && insertable(c))
            .zip(&shape)
            .filter(|(_, supplied)| **supplied)
            .map(|(c, _)| sql::identifier(&c.name))
            .collect();
        let earlier = self.opened.iter().filter(|s| **s == shape).count();

        let target = format!(
            "{}.{}",
            sql::identifier(&self.database),
            sql::identifier(&self.table)
        );
        let cols_sql = columns
            .iter()
            .map(|c| sql::identifier(&c.name))
            .collect::<Vec<_>>()
            .join(", ");

        let sink = match &self.backend {
            Backend::Http { client, .. } => {
                let format = if defaults_only {
                    "RowBinaryWithDefaults"
                } else {
                    "RowBinaryWithNamesAndTypes"
                };
                let sql = format!("INSERT INTO {target} ({cols_sql}) FORMAT {format}");
                let mut client = client.clone();
                if let Some(token) = client.get_setting(DEDUP_TOKEN_SETTING) {
                    let token = split_token(token, &set, earlier);
                    client = client.with_setting(DEDUP_TOKEN_SETTING, token);
                }
                if json_columns {
                    client = client.with_setting(JSON_AS_STRING_SETTING, "1");
                    for (name, value) in NO_DATE_INFERENCE {
                        client = client.with_setting(name, value);
                    }
                }
                if defaults_only {
                    let insert = client
                        .with_setting(DEFAULTS_FOR_OMITTED_SETTING, "1")
                        .insert_formatted_with(sql)
                        .with_timeouts(self.timeouts.send, self.timeouts.end);
                    OpenSink::HttpDefaults {
                        insert,
                        chunk: Vec::new(),
                    }
                } else {
                    let insert = client
                        .with_setting(TYPES_FROM_HEADER_SETTING, "1")
                        .with_setting(BINARY_TYPES_SETTING, "0")
                        .insert_formatted_with(sql)
                        .with_timeouts(self.timeouts.send, self.timeouts.end);
                    OpenSink::Http {
                        insert,
                        chunk: names_and_types_header(&columns),
                    }
                }
            }
            #[cfg(feature = "tcp")]
            Backend::Tcp { client, .. } => {
                let full = self.full_table();
                if defaults_only {
                    return Err(enc_err("", "no columns to insert for this row"));
                }
                let sql = format!("INSERT INTO {target} ({cols_sql}) FORMAT Native");
                let headers: Vec<(String, String)> = columns
                    .iter()
                    .map(|c| (c.name.clone(), c.ty.raw.clone()))
                    .collect();
                let native = ColumnSchema::from_headers(&headers).map_err(|e| unencodable(&e))?;
                let token = client
                    .setting(DEDUP_TOKEN_SETTING)
                    .map(|token| split_token(token, &set, earlier));
                let opening = async {
                    // No row has been sent, so whatever stops the connection
                    // is not about the rows.
                    let conn = client.acquire().await.map_err(|e| transport(&full, e))?;
                    // Empty query id: the server allocates one.
                    client
                        .insert_native_on(conn, "", &sql, DEDUP_TOKEN_SETTING, token.as_deref())
                        .await
                };
                let session = within(self.timeouts.send, opening)
                    .await
                    .map_err(|e| classify_error(&full, e))?;
                if let Err(e) = check_server_types(&full, &columns, &session.server_columns) {
                    session.abort();
                    return Err(e);
                }
                OpenSink::Tcp {
                    session,
                    native,
                    block: RowBlock::default(),
                    bound: self.timeouts.send,
                }
            }
        };

        self.opened.push(shape.clone());
        self.active.push(Active {
            shape,
            columns,
            sink,
        });
        Ok(())
    }

    /// Most INSERTs this insert holds open at once.
    fn max_open(&self) -> usize {
        match self.backend {
            Backend::Http { .. } => MAX_OPEN_HTTP_INSERTS,
            #[cfg(feature = "tcp")]
            Backend::Tcp { .. } => 1,
        }
    }

    /// Encode and buffer a row for insert. Fetches the schema and opens the
    /// sink on the first call.
    ///
    /// # Errors
    ///
    /// Returns [`DynamicError`] on schema fetch failure, an unsupported column
    /// type, an encoding failure, or a transport error.
    ///
    /// A row the encoder refuses leaves the insert as it was. A chunk or an
    /// INSERT that fails takes rows already counted with it, so every later
    /// call, [`end`][Self::end] included, fails with the same error. After a
    /// write whose future is dropped while it sends or commits, every later
    /// call fails with [`DynamicError::Transport`], and the rows may be stored.
    pub async fn write_map(&mut self, row: &Map<String, Value>) -> Result<(), DynamicError> {
        self.write(row, &[], None).await
    }

    /// Like [`write_map`][Self::write_map], but `raw` names one column written
    /// from pre-encoded bytes (e.g. the original payload for `_json`), skipping
    /// a re-serialise. The column is included in the INSERT even when the row
    /// map does not carry it.
    ///
    /// # Errors
    ///
    /// As [`write_map`][Self::write_map].
    pub async fn write_map_with_raw(
        &mut self,
        row: &Map<String, Value>,
        passthrough: (&str, &[u8]),
    ) -> Result<(), DynamicError> {
        self.write(row, &[passthrough.0], Some(passthrough)).await
    }

    async fn write(
        &mut self,
        row: &Map<String, Value>,
        raw_names: &[&str],
        passthrough: Option<(&str, &[u8])>,
    ) -> Result<(), DynamicError> {
        self.intact()?;
        let outcome = self.write_row(row, raw_names, passthrough).await;
        self.after(outcome)
    }

    /// Fail once rows this insert counted may be lost.
    fn intact(&self) -> Result<(), DynamicError> {
        match &self.lost_rows {
            None => Ok(()),
            Some(LostRows::Failed(e)) => Err(e.again()),
            Some(LostRows::InFlight) => {
                let why = "a write was dropped before the server answered, its rows may be stored";
                Err(transport(
                    &self.full_table(),
                    crate::Error::Transient(why.into()),
                ))
            }
        }
    }

    async fn write_row(
        &mut self,
        row: &Map<String, Value>,
        raw_names: &[&str],
        passthrough: Option<(&str, &[u8])>,
    ) -> Result<(), DynamicError> {
        self.ensure_schema().await?;
        let open = self.schema.as_ref().and_then(|schema| {
            self.active.iter().position(|a| {
                a.shape
                    .iter()
                    .copied()
                    .eq(default_shape(row, raw_names, schema))
            })
        });
        let index = if let Some(index) = open {
            index
        } else {
            // Boxed: both run once per INSERT, and inline they would size
            // every row's `write_map` future to match.
            if self.active.len() >= self.max_open() {
                let oldest = self.active.remove(0);
                self.lost_rows = Some(LostRows::InFlight);
                Box::pin(self.commit_one(oldest)).await?;
                self.lost_rows = None;
            }
            Box::pin(self.open(row, raw_names)).await?;
            self.active.len() - 1
        };

        let Self {
            database,
            table,
            active,
            lost_rows,
            ..
        } = self;
        let Some(Active { columns, sink, .. }) = active.get_mut(index) else {
            return Err(enc_err("", "insert sink not initialised"));
        };

        let dynamic_row = match passthrough {
            Some((json_col, raw_bytes)) => DynamicRow::with_raw(row, columns, raw_bytes, json_col),
            None => DynamicRow::new(row, columns),
        };

        let full = match sink {
            OpenSink::HttpDefaults { chunk, .. } => {
                chunk.resize(chunk.len() + columns.len(), 1);
                chunk.len() >= FLUSH_BYTES
            }
            OpenSink::Http { chunk, .. } => {
                let start = chunk.len();
                if let Err(e) = dynamic_row.encode_into(chunk) {
                    chunk.truncate(start);
                    return Err(e);
                }
                chunk.len() >= FLUSH_BYTES
            }
            #[cfg(feature = "tcp")]
            OpenSink::Tcp { block, .. } => {
                block.push(&dynamic_row)?;
                block.is_full(TcpClient::DEFAULT_INSERT_BLOCK_ROWS)
            }
        };
        if full {
            *lost_rows = Some(LostRows::InFlight);
            sink.send(&full_name(database, table)).await?;
            *lost_rows = None;
        }
        self.rows_written += 1;
        Ok(())
    }

    /// Flush and finalise the INSERTs, returning the number of rows written.
    ///
    /// On a schema-mismatch error the cached schema is invalidated so the next
    /// insert re-fetches it.
    ///
    /// # Errors
    ///
    /// Returns [`DynamicError`] if the server rejects the insert, or the error
    /// of an earlier write that lost rows. After a retriable one the rows may
    /// be stored, so a retry can store them twice, and the same goes for
    /// dropping this future before it ends.
    pub async fn end(mut self) -> Result<u64, DynamicError> {
        self.intact()?;
        let outcome = self.commit().await;
        self.after(outcome)?;
        Ok(self.rows_written)
    }

    /// Commit every open INSERT, oldest first. The first failure drops the
    /// rest uncommitted.
    async fn commit(&mut self) -> Result<(), DynamicError> {
        for active in std::mem::take(&mut self.active) {
            self.commit_one(active).await?;
        }
        Ok(())
    }

    /// Send what `active` holds and commit it.
    async fn commit_one(&self, mut active: Active) -> Result<(), DynamicError> {
        let full = self.full_table();
        if let Err(e) = active.sink.send(&full).await {
            active.sink.abandon();
            return Err(e);
        }
        let ended = match active.sink {
            OpenSink::Http { insert, .. } | OpenSink::HttpDefaults { insert, .. } => {
                insert.end().await.map_err(crate::Error::from)
            }
            // The connection holds the one timer: a second here could drop the
            // wait while the connection still reads the answer.
            #[cfg(feature = "tcp")]
            OpenSink::Tcp { session, .. } => session.finish_within(self.timeouts.end).await,
        };
        ended.map_err(|e| classify_error(&full, e))
    }

    /// Pass `outcome` through. A failure that lost rows is kept for later calls
    /// and drops the open INSERTs, and one that is schema drift drops the cached
    /// schema.
    fn after(&mut self, outcome: Result<(), DynamicError>) -> Result<(), DynamicError> {
        if let (Some(lost), Err(e)) = (&mut self.lost_rows, &outcome) {
            *lost = LostRows::Failed(e.again());
            for active in self.active.drain(..) {
                active.sink.abandon();
            }
        }
        if self.refresh == SchemaRefresh::OnMismatch
            && let Err(DynamicError::SchemaMismatch { .. }) = &outcome
        {
            self.invalidate_schema();
        }
        outcome
    }

    /// Invalidate the cached schema, forcing a re-fetch on the next insert.
    /// Over TCP this insert keeps the schema it was opened with, and drops the
    /// entry in the cache [`Self::with_schema_cache`] named, if one.
    pub fn invalidate_schema(&mut self) {
        let full = self.full_table();
        match &self.backend {
            Backend::Http { cache, .. } => {
                cache.invalidate(&full);
                self.schema = None;
            }
            #[cfg(feature = "tcp")]
            Backend::Tcp { cache, .. } => {
                if let Some(cache) = cache {
                    cache.invalidate(&full);
                }
            }
        }
    }

    /// Number of rows written so far.
    #[must_use]
    pub fn rows_written(&self) -> u64 {
        self.rows_written
    }

    /// The resolved schema the rows are encoded against, if it has been
    /// loaded. Shared, so a caller can keep it past [`Self::end`] and compare
    /// it with the table as it stands after a rejection.
    #[must_use]
    pub fn schema(&self) -> Option<&Arc<DynamicSchema>> {
        self.schema.as_ref()
    }
}

/// `database.table`, as errors and the schema cache name it.
fn full_name(database: &str, table: &str) -> String {
    format!("{database}.{table}")
}

/// Send the buffered RowBinary rows as one HTTP chunk. A rejection the server
/// has already sent arrives here as the server's own error.
async fn send_chunk(
    insert: &mut InsertFormatted,
    chunk: &mut Vec<u8>,
    full_table: &str,
) -> Result<(), DynamicError> {
    if chunk.is_empty() {
        return Ok(());
    }
    insert
        .send(Bytes::from(std::mem::take(chunk)))
        .await
        .map_err(|e| classify_error(full_table, e))
}

/// Transpose the buffered RowBinary rows into one Native block and send it,
/// within `bound`.
#[cfg(feature = "tcp")]
async fn send_block(
    session: &TcpInsertSession,
    native: &[ColumnSchema],
    block: &mut RowBlock,
    full_table: &str,
    bound: Option<Duration>,
) -> Result<(), DynamicError> {
    if block.is_empty() {
        return Ok(());
    }
    let bytes = encode_columns(&block.rows, native, session.server_revision)
        .map_err(|e| unencodable(&e))?;
    check_block_size(bytes.len())?;
    let rows = block.rows.len() as u64;
    block.recycle();
    within(bound, session.send_block(bytes, native.len() as u64, rows))
        .await
        .map_err(|e| classify_error(full_table, e))
}

/// Refuse a block past the connection's cap. A block is sent at 1 MiB of rows,
/// so only a row that is itself near the cap makes one.
#[cfg(feature = "tcp")]
fn check_block_size(bytes: usize) -> Result<(), DynamicError> {
    if bytes > MAX_INSERT_BLOCK_BYTES {
        let why = format!("a block of {bytes} bytes is over the {MAX_INSERT_BLOCK_BYTES} byte cap");
        return Err(enc_err("", &why));
    }
    Ok(())
}

/// Whether an INSERT may name `column`. The server computes `MATERIALIZED`
/// and `ALIAS` columns itself and refuses a value for either.
fn insertable(column: &ColumnDef) -> bool {
    !matches!(column.default_kind.as_str(), "MATERIALIZED" | "ALIAS")
}

/// Choose the columns to include in an INSERT: every insertable column present
/// in the row, every raw-passthrough column, and every required column (no
/// server-side default). Columns that have a default and are not supplied are
/// omitted so the server fills them (e.g. `_uuid`, `_timestamp_load`).
fn select_columns(
    row: &Map<String, Value>,
    raw_names: &[&str],
    schema: &DynamicSchema,
) -> Vec<ColumnDef> {
    schema
        .columns
        .iter()
        .filter(|c| insertable(c) && (supplies(row, raw_names, c) || !c.has_default))
        .cloned()
        .collect()
}

/// For each insertable defaulted column of the schema, in order, whether `row`
/// supplies it. Rows with equal shapes share an INSERT's column list.
fn default_shape<'a>(
    row: &'a Map<String, Value>,
    raw_names: &'a [&str],
    schema: &'a DynamicSchema,
) -> impl Iterator<Item = bool> + 'a {
    schema
        .columns
        .iter()
        .filter(|c| c.has_default && insertable(c))
        .map(move |c| supplies(row, raw_names, c))
}

/// Whether the row map or a raw passthrough carries `column`.
fn supplies(row: &Map<String, Value>, raw_names: &[&str], column: &ColumnDef) -> bool {
    row.contains_key(&column.name) || raw_names.contains(&column.name.as_str())
}

/// The dedup token for one INSERT of a split batch: the caller's token, the
/// defaulted columns the INSERT's rows supply, and how many INSERTs of that set
/// came before it. A retry of the same batch derives the same tokens.
fn split_token(token: &str, set: &[String], earlier: usize) -> String {
    let set = set.join(",");
    if earlier > 0 {
        format!("{token}:[{set}]#{earlier}")
    } else {
        format!("{token}:[{set}]")
    }
}

/// The `RowBinaryWithNamesAndTypes` header: the column count, every name, then
/// every type as the cached schema has it.
fn names_and_types_header(columns: &[ColumnDef]) -> Vec<u8> {
    let mut header = Vec::new();
    header.put_var_uint(columns.len() as u64);
    for column in columns {
        header.put_string(column.name.as_bytes());
    }
    for column in columns {
        header.put_string(column.ty.raw.as_bytes());
    }
    header
}

/// Refuse a TCP INSERT whose schema block types a column differently from the
/// cached schema. The server would cast each block to its own type, and a
/// narrowing cast wraps rather than fails.
#[cfg(feature = "tcp")]
fn check_server_types(
    full_table: &str,
    columns: &[ColumnDef],
    server: &[(String, String)],
) -> Result<(), DynamicError> {
    for (i, (name, server_type)) in server.iter().enumerate() {
        let cached = match columns.get(i) {
            Some(column) if column.name == *name => Some(column),
            _ => columns.iter().find(|c| c.name == *name),
        };
        if let Some(column) = cached
            && column.ty.raw != *server_type
        {
            return Err(DynamicError::SchemaMismatch {
                table: full_table.to_string(),
                message: format!(
                    "column '{name}' is {server_type} in the table, {} in the cached schema",
                    column.ty.raw
                ),
                code: None,
            });
        }
    }
    Ok(())
}

/// What a server rejection of an INSERT is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// The rows: the same ones are rejected every time.
    Rows,
    /// The table, which is not what the cached schema says it is.
    Schema,
    /// The login or its grants.
    Access,
    /// The server, or something only its operator can change.
    Server,
}

/// Who a server's exception code says is at fault, by the names in the
/// upstream `ErrorCodes.cpp`.
///
/// [`Fault::Rows`] gets a batch dead-lettered, so it lists the codes only a
/// value can cause, and a code not listed is the server's. A code raised for
/// both a table and a value is [`Fault::Schema`], and comparing the schemas
/// tells the two apart.
#[rustfmt::skip]
const FAULTS: &[(i32, Fault)] = &[
    (469, Fault::Rows), // VIOLATED_CONSTRAINT
    (395, Fault::Rows), // FUNCTION_THROW_IF_VALUE_IS_NON_ZERO: a view that checks its rows
    (349, Fault::Rows), // CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN
    (321, Fault::Rows), // VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE
    (691, Fault::Rows), // UNKNOWN_ELEMENT_OF_ENUM
    (19, Fault::Rows),  // SIZE_OF_FIXED_STRING_DOESNT_MATCH
    (407, Fault::Rows), // DECIMAL_OVERFLOW
    (69, Fault::Rows),  // ARGUMENT_OUT_OF_BOUND
    (190, Fault::Rows), // SIZES_OF_ARRAYS_DONT_MATCH: between the columns of one Nested
    (128, Fault::Rows), // TOO_LARGE_ARRAY_SIZE
    (131, Fault::Rows), // TOO_LARGE_STRING_SIZE

    // Text the server could not parse. The insert is binary and its types are
    // checked before any row, so the text is a value a view or a DEFAULT reads.
    (6, Fault::Rows),   // CANNOT_PARSE_TEXT
    (25, Fault::Rows),  // CANNOT_PARSE_ESCAPE_SEQUENCE
    (26, Fault::Rows),  // CANNOT_PARSE_QUOTED_STRING
    (27, Fault::Rows),  // CANNOT_PARSE_INPUT_ASSERTION_FAILED
    (38, Fault::Rows),  // CANNOT_PARSE_DATE
    (41, Fault::Rows),  // CANNOT_PARSE_DATETIME
    (72, Fault::Rows),  // CANNOT_PARSE_NUMBER
    (130, Fault::Rows), // CANNOT_READ_ARRAY_FROM_TEXT
    (376, Fault::Rows), // CANNOT_PARSE_UUID
    (441, Fault::Rows), // CANNOT_PARSE_DOMAIN_VALUE_FROM_STRING
    (467, Fault::Rows), // CANNOT_PARSE_BOOL
    (563, Fault::Rows), // CANNOT_READ_MAP_FROM_TEXT
    (621, Fault::Rows), // CANNOT_NORMALIZE_STRING
    (632, Fault::Rows), // UNEXPECTED_DATA_AFTER_PARSED_VALUE
    (675, Fault::Rows), // CANNOT_PARSE_IPV4
    (676, Fault::Rows), // CANNOT_PARSE_IPV6
    (760, Fault::Rows), // UNICODE_ERROR

    (60, Fault::Schema),  // UNKNOWN_TABLE: dropped or renamed since the schema was cached
    (81, Fault::Schema),  // UNKNOWN_DATABASE
    (218, Fault::Schema), // TABLE_IS_DROPPED
    (7, Fault::Schema),   // INCORRECT_NUMBER_OF_COLUMNS
    (8, Fault::Schema),   // THERE_IS_NO_COLUMN
    (10, Fault::Schema),  // NOT_FOUND_COLUMN_IN_BLOCK
    (16, Fault::Schema),  // NO_SUCH_COLUMN_IN_TABLE
    (20, Fault::Schema),  // NUMBER_OF_COLUMNS_DOESNT_MATCH
    (44, Fault::Schema),  // ILLEGAL_COLUMN
    (47, Fault::Schema),  // UNKNOWN_IDENTIFIER
    (122, Fault::Schema), // INCOMPATIBLE_COLUMNS
    (53, Fault::Schema),  // TYPE_MISMATCH
    (70, Fault::Schema),  // CANNOT_CONVERT_TYPE: also a value a view's cast can't hold
    (117, Fault::Schema), // INCORRECT_DATA: a changed type, or a document JSON refuses

    (192, Fault::Access), // UNKNOWN_USER
    (193, Fault::Access), // WRONG_PASSWORD
    (194, Fault::Access), // REQUIRED_PASSWORD
    (195, Fault::Access), // IP_ADDRESS_NOT_ALLOWED
    (291, Fault::Access), // DATABASE_ACCESS_DENIED
    (497, Fault::Access), // ACCESS_DENIED
    (516, Fault::Access), // AUTHENTICATION_FAILED
    (673, Fault::Access), // RESOURCE_ACCESS_DENIED
    (720, Fault::Access), // USER_EXPIRED
    (763, Fault::Access), // SESSION_REFUSED
    (767, Fault::Access), // REQUIRED_SECOND_FACTOR
    // The login's profile refuses the INSERT, or a setting the insert needs.
    (164, Fault::Access), // READONLY
    (392, Fault::Access), // QUERY_IS_PROHIBITED
    (452, Fault::Access), // SETTING_CONSTRAINT_VIOLATION
    (472, Fault::Access), // READONLY_SETTING

    // Every code `Error::is_retriable_code` lists is the server's too.
    (74, Fault::Server),   // CANNOT_READ_FROM_FILE_DESCRIPTOR
    (75, Fault::Server),   // CANNOT_WRITE_TO_FILE_DESCRIPTOR
    (76, Fault::Server),   // CANNOT_OPEN_FILE
    (204, Fault::Server),  // CANNOT_FSYNC
    (214, Fault::Server),  // CANNOT_STATVFS
    (243, Fault::Server),  // NOT_ENOUGH_SPACE
    (425, Fault::Server),  // SYSTEM_ERROR: an OS resource such as open files
    (499, Fault::Server),  // S3_ERROR
    (500, Fault::Server),  // AZURE_BLOB_STORAGE_ERROR
    (231, Fault::Server),  // TOO_MANY_UNEXPECTED_DATA_PARTS
    (246, Fault::Server),  // CORRUPTED_DATA: a stored part, not the insert
    (415, Fault::Server),  // ALL_REPLICAS_LOST
    (571, Fault::Server),  // DATABASE_REPLICATION_FAILED
    (394, Fault::Server),  // QUERY_WAS_CANCELLED: the insert is still wanted
    (735, Fault::Server),  // QUERY_WAS_CANCELLED_BY_CLIENT
    (677, Fault::Server),  // THREAD_WAS_CANCELED
    (216, Fault::Server),  // QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING
    (373, Fault::Server),  // SESSION_IS_LOCKED
    (115, Fault::Server),  // UNKNOWN_SETTING: the server is older than the setting
    (33, Fault::Server),   // CANNOT_READ_ALL_DATA: a body cut short on the way
    (40, Fault::Server),   // CHECKSUM_DOESNT_MATCH: a body damaged on the way
    (271, Fault::Server),  // CANNOT_DECOMPRESS: a body damaged on the way
    // Raised for too many causes to blame a value.
    (36, Fault::Server),   // BAD_ARGUMENTS
    (48, Fault::Server),   // NOT_IMPLEMENTED
    (49, Fault::Server),   // LOGICAL_ERROR
    (1000, Fault::Server), // POCO_EXCEPTION
    (1001, Fault::Server), // STD_EXCEPTION
    (1002, Fault::Server), // UNKNOWN_EXCEPTION
];

/// Who `code` says is at fault, the server where [`FAULTS`] does not list it.
fn fault(code: i32) -> Fault {
    FAULTS
        .iter()
        .find(|(listed, _)| *listed == code)
        .map_or(Fault::Server, |(_, fault)| *fault)
}

/// Whether a failure without a code is the connection's: a timeout, a failed
/// connect, a connection the server dropped or a poisoned handle. Rows are
/// encoded in memory, so an I/O error of any kind came from the socket.
fn is_transport_failure(e: &crate::Error) -> bool {
    e.is_retriable() || matches!(e, crate::Error::Other(source) if source.is::<std::io::Error>())
}

fn transport(full_table: &str, source: crate::Error) -> DynamicError {
    DynamicError::Transport {
        table: full_table.to_string(),
        source: Box::new(source),
    }
}

/// Rows or column types this crate can't put in a Native block, which no retry
/// changes.
#[cfg(feature = "tcp")]
fn unencodable(e: &crate::Error) -> DynamicError {
    enc_err("", &e.to_string())
}

/// Classify a sink error as a rejection of the rows, as schema drift (the
/// cached schema is stale), or as a transport failure, which is everything
/// else. One that is a [`DynamicError`] already keeps its class.
///
/// The code is read structurally wherever the error carries one, typed over TCP
/// or the `Code: N` head of an HTTP body, and [`fault`] sorts it. ClickHouse
/// heads every rejection with its code, so a failure without one came from the
/// connection, a proxy or this client. It never blames the rows, and its text
/// is read only for drift.
fn classify_error(full_table: &str, e: impl Into<crate::Error>) -> DynamicError {
    let err = match e.into() {
        crate::Error::Dynamic(classified) => return classified,
        err => err,
    };
    let code = err.server_code();
    let fault = match code {
        Some(code) => fault(code),
        None if !is_transport_failure(&err) && says_drift(&err.to_string()) => Fault::Schema,
        None => Fault::Server,
    };
    match fault {
        Fault::Rows => DynamicError::EncodingError {
            column: String::new(),
            message: err.to_string(),
            code,
        },
        Fault::Schema => DynamicError::SchemaMismatch {
            table: full_table.to_string(),
            message: err.to_string(),
            code,
        },
        Fault::Access | Fault::Server => transport(full_table, err),
    }
}

/// Whether the text of a failure without a code names schema drift.
fn says_drift(text: &str) -> bool {
    [
        "UNKNOWN_IDENTIFIER",
        "NO_SUCH_COLUMN",
        "THERE_IS_NO_COLUMN",
        "TYPE_MISMATCH",
        "ILLEGAL_COLUMN",
        "CANNOT_PARSE",
        "cannot parse",
        "INCORRECT_DATA",
        "incorrect data",
    ]
    .iter()
    .any(|sign| text.contains(sign))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn schema() -> DynamicSchema {
        DynamicSchema::from_columns(
            "db.t",
            vec![
                ColumnDef::with_default_kind("id", "UInt64", ""),
                ColumnDef::with_default_kind("name", "String", ""),
                ColumnDef::with_default_kind("_uuid", "UUID", "DEFAULT"),
                ColumnDef::with_default_kind("_json", "JSON", ""),
            ],
        )
    }

    /// A row carrying a value for a column the server computes itself does not
    /// put that column in the INSERT, and its shape ignores the column.
    #[test]
    fn select_columns_skip_only_computed_columns() {
        let mut s = schema();
        s.columns
            .push(ColumnDef::with_default_kind("m", "UInt8", "MATERIALIZED"));
        s.columns
            .push(ColumnDef::with_default_kind("a", "UInt8", "ALIAS"));
        s.columns
            .push(ColumnDef::with_default_kind("e", "UInt8", "EPHEMERAL"));
        let row =
            json!({ "id": 1, "name": "a", "_uuid": "u", "_json": {}, "m": 1, "a": 1, "e": 1 });
        let obj = row.as_object().unwrap().clone();
        let names: Vec<String> = select_columns(&obj, &[], &s)
            .into_iter()
            .map(|c| c.name)
            .collect();
        assert_eq!(names, ["id", "name", "_uuid", "_json", "e"]);
        let shape: Vec<bool> = default_shape(&obj, &[], &s).collect();
        assert_eq!(shape, [true, true], "_uuid and e only");
    }

    /// Each INSERT of a split batch gets its own token, and the same set at the
    /// same position gets the same one on a retry.
    #[test]
    fn a_split_batch_derives_one_token_per_insert() {
        let set =
            |names: &[&str]| -> Vec<String> { names.iter().map(|n| sql::identifier(n)).collect() };
        let cases = [
            (set(&[]), 0, "t:[]"),
            (set(&["d"]), 0, "t:[`d`]"),
            (set(&["d", "e"]), 0, "t:[`d`,`e`]"),
            (set(&[]), 1, "t:[]#1"),
            (set(&["a,b"]), 0, "t:[`a,b`]"),
        ];
        let tokens: Vec<String> = cases
            .iter()
            .map(|(names, earlier, want)| {
                let got = split_token("t", names, *earlier);
                assert_eq!(got, *want);
                assert_eq!(
                    got,
                    split_token("t", names, *earlier),
                    "a retry derives it again"
                );
                got
            })
            .collect();
        let mut distinct = tokens.clone();
        distinct.sort();
        distinct.dedup();
        assert_eq!(distinct.len(), tokens.len(), "{tokens:?}");
    }

    /// The header names the columns, then types them as the cached schema
    /// does, so the server can refuse a type the table no longer has.
    #[test]
    fn the_header_carries_every_name_then_every_cached_type() {
        let columns = [ColumnDef::new("n", "UInt32"), ColumnDef::new("v", "String")];
        assert_eq!(
            names_and_types_header(&columns),
            b"\x02\x01n\x01v\x06UInt32\x06String"
        );
    }

    /// A schema block that types any insert column differently is drift,
    /// whatever order it lists the columns in. A column the cache does not
    /// name, or an empty block, is left to the server.
    #[cfg(feature = "tcp")]
    #[test]
    fn a_schema_block_with_another_type_is_drift() {
        let columns = [ColumnDef::new("n", "UInt32"), ColumnDef::new("v", "UInt64")];
        let block = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
            pairs
                .iter()
                .map(|(n, t)| ((*n).to_string(), (*t).to_string()))
                .collect()
        };
        let cases: [(&str, Vec<(String, String)>, bool); 6] = [
            ("same", block(&[("n", "UInt32"), ("v", "UInt64")]), true),
            (
                "reordered",
                block(&[("v", "UInt64"), ("n", "UInt32")]),
                true,
            ),
            ("empty", Vec::new(), true),
            ("unknown column", block(&[("x", "UInt8")]), true),
            ("narrowed", block(&[("n", "UInt32"), ("v", "UInt8")]), false),
            (
                "reordered and changed",
                block(&[("v", "String"), ("n", "UInt32")]),
                false,
            ),
        ];
        for (case, server, ok) in cases {
            let outcome = check_server_types("db.t", &columns, &server);
            assert_eq!(outcome.is_ok(), ok, "{case}: {outcome:?}");
            if let Err(e) = outcome {
                assert!(
                    matches!(e, DynamicError::SchemaMismatch { .. }),
                    "{case}: {e:?}"
                );
                assert!(e.is_retriable(), "{case}");
            }
        }
    }

    #[test]
    fn select_columns_includes_present_and_required_omits_absent_default() {
        let s = schema();
        let row = json!({ "id": 1, "name": "a" });
        let obj = row.as_object().unwrap().clone();
        let cols = select_columns(&obj, &[], &s);
        let names: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
        // id, name present; _json required (no default); _uuid omitted (default, absent)
        assert_eq!(names, vec!["id", "name", "_json"]);
    }

    #[test]
    fn select_columns_includes_raw_passthrough_column() {
        let s = schema();
        let row = json!({ "id": 1 });
        let obj = row.as_object().unwrap().clone();
        let cols = select_columns(&obj, &["_json"], &s);
        assert!(cols.iter().any(|c| c.name == "_json"));
    }

    /// The code decides where the server sent one, so a reworded message does
    /// not change the classification.
    #[test]
    fn classify_reads_the_error_code_not_the_message() {
        let drift = clickhouse::error::Error::BadResponse(
            "Code: 47. DB::Exception: Missing columns: 'nope' (UNKNOWN_IDENTIFIER) \
             (version 26.2.4.23)"
                .into(),
        );
        assert!(
            matches!(
                classify_error("db.t", drift),
                DynamicError::SchemaMismatch { code: Some(47), .. }
            ),
            "code 47 is schema drift"
        );

        // 469 = VIOLATED_CONSTRAINT: a real rejection of the rows, but not
        // schema drift, so the cached schema must not be thrown away over it.
        let not_drift = clickhouse::error::Error::BadResponse(
            "Code: 469. DB::Exception: Constraint violated (VIOLATED_CONSTRAINT)".into(),
        );
        assert!(matches!(
            classify_error("db.t", not_drift),
            DynamicError::EncodingError {
                code: Some(469),
                ..
            }
        ));

        // A typed variant carries the code without any text to parse.
        assert!(matches!(
            classify_error(
                "db.t",
                crate::Error::ServerException {
                    code: 117,
                    name: None,
                    message: "incorrect data".into(),
                    stack_trace: None,
                }
            ),
            DynamicError::SchemaMismatch { .. }
        ));

        // `Code: N` is upstream's stand-in for a body it could not read.
        assert!(matches!(
            classify_error(
                "db.t",
                clickhouse::error::Error::BadResponse("Code: 117".into())
            ),
            DynamicError::SchemaMismatch { .. }
        ));
    }

    /// A body carrying no code at all still classifies off its text.
    #[test]
    fn classify_falls_back_to_the_message_without_a_code() {
        let e = clickhouse::error::Error::Custom("incorrect data".into());
        assert!(matches!(
            classify_error("db.t", e),
            DynamicError::SchemaMismatch { .. }
        ));

        // Text that names nothing is not evidence against the rows.
        let e = clickhouse::error::Error::Custom("network reset".into());
        assert!(matches!(
            classify_error("db.t", e),
            DynamicError::Transport { .. }
        ));
    }

    /// Each code sits in the table once, and one that `is_retriable_code` lists
    /// never blames the rows or the schema.
    #[test]
    fn the_fault_table_agrees_with_the_retriable_codes() {
        for (i, (code, fault)) in FAULTS.iter().enumerate() {
            assert!(
                FAULTS[..i].iter().all(|(earlier, _)| earlier != code),
                "{code} is listed twice"
            );
            assert!(
                !crate::Error::is_retriable_code(*code),
                "{code} is {fault:?} here and retriable on any call"
            );
        }
    }

    /// A rejection is classed by who its code says is at fault, on either
    /// transport, and a code this crate does not know never blames the rows.
    #[test]
    fn classify_sorts_a_rejection_by_who_is_at_fault() {
        let class = |e: &DynamicError| match e {
            DynamicError::EncodingError { .. } => "rows",
            DynamicError::SchemaMismatch { .. } => "schema",
            DynamicError::Transport { .. } => "server",
            _ => "other",
        };
        for (code, want) in [
            (469, "rows"),
            (6, "rows"),
            (60, "schema"),
            (117, "schema"),
            (164, "server"),
            (516, "server"),
            (241, "server"),
            (243, "server"),
            (425, "server"),
            (36, "server"),
            (12_345, "server"),
        ] {
            let typed = crate::Error::ServerException {
                code,
                name: None,
                message: "rejected".into(),
                stack_trace: None,
            };
            let body = crate::Error::BadResponse(format!("Code: {code}. DB::Exception: rejected"));
            for err in [typed, body] {
                let e = classify_error("db.t", err);
                assert_eq!(class(&e), want, "{code}: {e:?}");
                assert_eq!(e.is_retriable(), want != "rows", "{code}: {e:?}");
                assert_eq!(e.server_code(), Some(code), "{e:?}");
            }
        }
    }

    /// The connection takes a block of exactly the cap, and a larger one is
    /// the row's fault before it is sent.
    #[cfg(feature = "tcp")]
    #[test]
    fn a_block_over_the_cap_is_a_bad_row() {
        assert!(check_block_size(MAX_INSERT_BLOCK_BYTES).is_ok());
        let e = check_block_size(MAX_INSERT_BLOCK_BYTES + 1).unwrap_err();
        assert!(!e.is_retriable(), "{e:?}");
    }

    /// A failure that says nothing about the rows must stay retriable, or the
    /// caller dead-letters a good batch on a timeout. A rejection of the rows
    /// itself must not, or it retries forever.
    #[test]
    fn classify_keeps_transport_failures_retriable_and_row_failures_terminal() {
        use std::io::{Error as Io, ErrorKind};

        let io = |kind| crate::Error::from(Io::new(kind, "io"));
        let server = |code| crate::Error::ServerException {
            code,
            name: None,
            message: "rejected".into(),
            stack_trace: None,
        };
        let transport: Vec<(&str, crate::Error)> = vec![
            ("timeout", crate::Error::TimedOut),
            ("connect", crate::Error::Connect("refused".into())),
            ("transient", crate::Error::Transient("poisoned".into())),
            ("network", crate::Error::Network("down".into())),
            ("broken pipe", io(ErrorKind::BrokenPipe)),
            ("eof", io(ErrorKind::UnexpectedEof)),
            ("reset", io(ErrorKind::ConnectionReset)),
            ("aborted", io(ErrorKind::ConnectionAborted)),
            ("corrupt tls record", io(ErrorKind::InvalidData)),
            ("blocked socket", io(ErrorKind::PermissionDenied)),
            ("memory limit", server(241)),
            ("too many parts", server(252)),
            ("rejected login", server(516)),
            ("missing grant", server(497)),
            ("no text to go on", crate::Error::Custom("bad row".into())),
            ("no access to the database", server(291)),
            (
                "missing grant over http",
                crate::Error::BadResponse(
                    "Code: 497. DB::Exception: loader: Not enough privileges. (ACCESS_DENIED)"
                        .into(),
                ),
            ),
            (
                "rejected login over http",
                crate::Error::BadResponse(
                    "Code: 516. DB::Exception: loader: Authentication failed. \
                     (AUTHENTICATION_FAILED)"
                        .into(),
                ),
            ),
            (
                "too many parts over http",
                crate::Error::BadResponse(
                    "Code: 252. DB::Exception: Too many parts. (TOO_MANY_PARTS)".into(),
                ),
            ),
            (
                "unknown insert status over http",
                crate::Error::BadResponse("Code: 319".into()),
            ),
            (
                "a proxy's status alone",
                crate::Error::BadResponse("502 Bad Gateway".into()),
            ),
            (
                "a proxy's page",
                crate::Error::BadResponse(
                    "<html><head><title>504 Gateway Time-out</title></head></html>".into(),
                ),
            ),
        ];
        for (what, err) in transport {
            let classified = classify_error("db.t", err);
            assert!(
                matches!(classified, DynamicError::Transport { .. }),
                "{what}: {classified:?}"
            );
            assert!(classified.is_retriable(), "{what}");
            assert!(crate::Error::from(classified).is_retriable(), "{what}");
        }

        let terminal: Vec<(&str, crate::Error)> = vec![
            ("constraint", server(469)),
            (
                "a value a view can't parse",
                crate::Error::BadResponse("Code: 6. DB::Exception: Cannot parse string".into()),
            ),
        ];
        for (what, err) in terminal {
            let classified = classify_error("db.t", err);
            assert!(
                matches!(classified, DynamicError::EncodingError { .. }),
                "{what}: {classified:?}"
            );
            assert!(!classified.is_retriable(), "{what}");
        }
    }

    /// Rows lost in a rejected chunk, or in one whose write the caller dropped
    /// half-way, fail the insert from there on. Every later call returns the
    /// rejection again, or says a dropped write's rows may be stored.
    #[tokio::test]
    async fn an_http_insert_that_lost_rows_never_ends_well() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        const WIDE: usize = 64 * 1024;

        let mut wrong = Vec::new();
        for rejected in [true, false] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let (resume, resumed) = tokio::sync::oneshot::channel::<()>();
            let taken = Arc::new(AtomicUsize::new(0));
            let counted = Arc::clone(&taken);
            let server = tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut read = vec![0; 4096];
                assert!(sock.read(&mut read).await.unwrap() > 0);
                if rejected {
                    let body =
                        "Code: 469. DB::Exception: Constraint violated. (VIOLATED_CONSTRAINT)";
                    let answer = format!(
                        "HTTP/1.1 500 Internal Server Error\r\nConnection: close\r\n\
                         Content-Length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    sock.write_all(answer.as_bytes()).await.unwrap();
                    sock.shutdown().await.unwrap();
                    let _ = tokio::io::copy(&mut sock, &mut tokio::io::sink()).await;
                    return;
                }
                // Takes nothing until the write is dropped, then every byte.
                resumed.await.unwrap();
                while !read.ends_with(b"0\r\n\r\n") {
                    read.clear();
                    if sock.read_buf(&mut read).await.unwrap() == 0 {
                        return;
                    }
                    let rows = read.iter().map(|b| usize::from(*b == b'x')).sum();
                    counted.fetch_add(rows, Ordering::Relaxed);
                }
                sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                    .await
                    .unwrap();
            });

            let cache = DynamicSchemaCache::new(Duration::from_secs(300));
            let columns = vec![ColumnDef::new("s", "String")];
            cache.insert(
                "db.t",
                Arc::new(DynamicSchema::from_columns("db.t", columns)),
            );
            let client = Client::default().with_url(url);
            let mut insert = DynamicInsert::http(client, "db", "t", cache);
            let wide = json!({ "s": "x".repeat(WIDE) });
            let wide = wide.as_object().unwrap();

            let mut lost = None;
            for _ in 0..4096 {
                let write = insert.write_map(wide);
                match tokio::time::timeout(Duration::from_millis(250), write).await {
                    Ok(Ok(())) => tokio::task::yield_now().await,
                    failed_or_dropped => {
                        lost = Some(failed_or_dropped);
                        break;
                    }
                }
            }
            match lost.expect("a write fails or stalls") {
                Ok(outcome) => {
                    let e = outcome.expect_err("only an error ends the loop");
                    assert!(rejected && e.server_code() == Some(469), "{e:?}");
                }
                Err(_) => assert!(!rejected, "the rejection reaches a write"),
            }
            let _ = resume.send(());
            let next = insert.write_map(wide).await;
            let ended = tokio::time::timeout(Duration::from_secs(10), insert.end()).await;
            server.abort();

            let right = |e: &DynamicError| {
                if rejected {
                    matches!(e, DynamicError::EncodingError { .. })
                        && e.server_code() == Some(469)
                        && !e.is_retriable()
                } else {
                    e.is_retriable() && e.to_string().contains("may be stored")
                }
            };
            if !next.as_ref().is_err_and(right) || !matches!(&ended, Ok(Err(e)) if right(e)) {
                wrong.push(format!(
                    "rejected {rejected}: next {next:?}, end {ended:?}, the server took {} rows",
                    taken.load(Ordering::Relaxed) / WIDE
                ));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// Whole inserts over TCP against a scripted server.
    #[cfg(feature = "tcp")]
    mod over_tcp {
        use std::time::Duration;

        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::{TcpListener, TcpStream};

        use super::*;
        use crate::tcp::mock::{
            read_to_empty_block, refuse_one_handshake, serve_one_handshake, write_end_of_stream,
            write_exception, write_schema_block,
        };

        fn rows() -> (Arc<DynamicSchema>, Map<String, Value>) {
            let schema = Arc::new(DynamicSchema::from_columns(
                "db.t",
                vec![
                    ColumnDef::new("n", "UInt64"),
                    ColumnDef::new("_json", "String"),
                ],
            ));
            let row = json!({ "n": 1 }).as_object().unwrap().clone();
            (schema, row)
        }

        /// A DynamicInsert against a mock that answers the handshake and then
        /// runs `script`, with a read timeout short enough to hit.
        async fn insert_against<F, Fut>(
            script: F,
        ) -> (DynamicInsert, tokio::task::JoinHandle<TcpStream>)
        where
            F: FnOnce(TcpStream) -> Fut + Send + 'static,
            Fut: std::future::Future<Output = TcpStream> + Send + 'static,
        {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let server = tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                serve_one_handshake(&mut sock).await;
                script(sock).await
            });
            let client = TcpClient::new(addr).with_read_timeout(Some(Duration::from_millis(250)));
            let (schema, _) = rows();
            (DynamicInsert::tcp(client, "db", "t", schema), server)
        }

        /// Opening the INSERT times out waiting for the schema block, through
        /// both entry points that open it.
        #[tokio::test]
        async fn a_timeout_opening_the_insert_is_retriable() {
            let (_, row) = rows();
            for with_raw in [false, true] {
                let (mut insert, server) = insert_against(|sock| async move {
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    sock
                })
                .await;
                let err = if with_raw {
                    insert.write_map_with_raw(&row, ("_json", b"{}")).await
                } else {
                    insert.write_map(&row).await
                }
                .expect_err("the server never answers the INSERT");
                assert!(
                    matches!(&err, DynamicError::Transport { source, .. }
                        if matches!(**source, crate::Error::TimedOut)),
                    "with_raw={with_raw}: {err:?}"
                );
                assert!(err.is_retriable());
                server.abort();
            }
        }

        /// A connection that never opens says nothing about the rows, whatever
        /// stopped it, so the batch stays retriable with the cause as its
        /// source.
        #[tokio::test]
        async fn a_connection_that_never_opens_is_retriable() {
            let refusing = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let login = TcpClient::new(refusing.local_addr().unwrap().to_string());
            let mut servers = vec![tokio::spawn(async move {
                let (mut sock, _) = refusing.accept().await.unwrap();
                refuse_one_handshake(&mut sock, 516, "loader: Authentication failed").await;
            })];
            let mut cases = vec![("rejected login", login, "Authentication failed")];
            #[cfg(feature = "tls")]
            {
                let plain = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = plain.local_addr().unwrap().to_string();
                servers.push(tokio::spawn(async move {
                    // The second connection is the one held to a bad name.
                    for _ in 0..2 {
                        let (mut sock, _) = plain.accept().await.unwrap();
                        sock.write_all(b"HTTP/1.0 400 Bad Request\r\n\r\n")
                            .await
                            .unwrap();
                        // Held until the client hangs up, so it reads the answer.
                        let _ = sock.read_to_end(&mut Vec::new()).await;
                    }
                }));
                cases.push(("not TLS", TcpClient::new_tls(&*addr, "localhost"), ""));
                // Neither an I/O error nor retriable as the pool returns it.
                let bad_name = TcpClient::new_tls(addr, "not a name");
                cases.push(("bad server name", bad_name, "not a name"));
                let trust = crate::tls::TlsTrust {
                    extra_roots: vec!["/no/such/ca.pem".into()],
                    exclusive: true,
                    ..crate::tls::TlsTrust::default()
                };
                let no_ca = TcpClient::new_tls("127.0.0.1:9", "localhost").with_tls_trust(trust);
                cases.push(("missing CA file", no_ca, "/no/such/ca.pem"));
            }

            let (schema, row) = rows();
            let mut wrong = Vec::new();
            for (what, client, cause) in cases.drain(..) {
                let mut insert = DynamicInsert::tcp(client, "db", "t", Arc::clone(&schema));
                let err = insert.write_map(&row).await.expect_err(what);
                if !(matches!(err, DynamicError::Transport { .. })
                    && err.is_retriable()
                    && err.to_string().contains(cause))
                {
                    wrong.push(format!("{what}: {err:?}"));
                }
            }
            for server in servers.drain(..) {
                server.abort();
            }
            assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        }

        /// A column type the Native codec can't write fails the same way on every
        /// retry, so it is terminal, and nothing is dialled for it.
        #[tokio::test]
        async fn a_type_the_codec_lacks_is_terminal() {
            let columns = vec![ColumnDef::new("v", "AggregateFunction(sum, UInt64)")];
            let schema = Arc::new(DynamicSchema::from_columns("db.t", columns));
            let mut insert = DynamicInsert::tcp(TcpClient::new("127.0.0.1:9"), "db", "t", schema);
            let row = json!({ "v": 1 });
            let err = insert.write_map(row.as_object().unwrap()).await;
            let err = err.expect_err("the type has no encoding");
            assert!(matches!(err, DynamicError::EncodingError { .. }), "{err:?}");
            assert!(!err.is_retriable());
        }

        /// The server opens the INSERT and then closes, or answers with bytes
        /// that are no packet: the commit fails in transit, not because of the
        /// rows.
        #[tokio::test]
        async fn a_connection_dropped_before_commit_is_retriable() {
            let (_, row) = rows();
            let mut wrong = Vec::new();
            for hangs_up in [true, false] {
                let (mut insert, server) = insert_against(move |mut sock| async move {
                    let mut buf = [0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    write_schema_block(&mut sock, &[("n", "UInt64"), ("_json", "String")]).await;
                    if hangs_up {
                        sock.shutdown().await.unwrap();
                    } else {
                        read_to_empty_block(&mut sock).await;
                        sock.write_all(&[0x7f]).await.unwrap();
                    }
                    sock
                })
                .await;
                insert.write_map(&row).await.expect("the row buffers");

                let err = insert.end().await.expect_err("no commit was answered");
                if !(matches!(err, DynamicError::Transport { .. })
                    && err.is_retriable()
                    && err.to_string().contains("may be stored"))
                {
                    wrong.push(format!("hangs up {hangs_up}: {err:?}"));
                }
                let _sock = server.await.unwrap();
            }
            assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        }

        /// How a TCP insert loses rows before its end.
        #[derive(Debug, Clone, Copy, PartialEq)]
        enum Lost {
            /// The server refuses, with this code, the INSERT a row with a new
            /// set of defaulted columns commits.
            Refused(i32),
            /// The server never takes a block, past the `send` bound.
            Stalled,
            /// The caller drops the write that commits the earlier INSERT.
            DroppedCommit,
            /// The caller drops the write that sends a block.
            DroppedBlock,
        }

        /// Rows lost before the end fail later writes and the end at once, as
        /// the failure that lost them.
        #[tokio::test]
        async fn an_insert_that_lost_rows_never_ends_well() {
            let short = Duration::from_millis(250);
            let mut wrong = Vec::new();
            for case in [
                Lost::Refused(252),
                Lost::Refused(469),
                Lost::Refused(60),
                Lost::Stalled,
                Lost::DroppedCommit,
                Lost::DroppedBlock,
            ] {
                let commits = matches!(case, Lost::Refused(_) | Lost::DroppedCommit);
                let dropped = matches!(case, Lost::DroppedCommit | Lost::DroppedBlock);
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap().to_string();
                let server = tokio::spawn(async move {
                    let (mut sock, _) = listener.accept().await.unwrap();
                    serve_one_handshake(&mut sock).await;
                    read_to_empty_block(&mut sock).await;
                    write_schema_block(&mut sock, &[("s", "String")]).await;
                    if commits {
                        read_to_empty_block(&mut sock).await;
                    }
                    if let Lost::Refused(code) = case {
                        write_exception(&mut sock, code, "refused").await;
                    }
                    std::future::pending::<()>().await;
                });
                let columns = vec![
                    ColumnDef::new("s", "String"),
                    ColumnDef::with_default_kind("d", "String", "DEFAULT"),
                ];
                let schema = Arc::new(DynamicSchema::from_columns("db.t", columns));
                let client = TcpClient::new(addr).with_read_timeout(None);
                let bound = (!dropped).then_some(short);
                let mut insert = DynamicInsert::tcp(client, "db", "t", schema)
                    .with_timeouts(InsertTimeouts::new(bound, bound));
                let wide = json!({ "s": "x".repeat(256 * 1024) });
                let wide = wide.as_object().unwrap();
                let other = json!({ "s": "x", "d": "given" });
                let other = other.as_object().unwrap();

                // The caller's wait runs out only where the insert has no bound.
                let patience = if dropped {
                    short
                } else {
                    Duration::from_secs(5)
                };
                let right = |e: &DynamicError| match case {
                    Lost::Refused(code) => {
                        e.server_code() == Some(code) && e.is_retriable() == (code != 469)
                    }
                    Lost::Stalled => e.is_timed_out() && e.is_retriable(),
                    Lost::DroppedCommit | Lost::DroppedBlock => {
                        e.is_retriable() && e.to_string().contains("may be stored")
                    }
                };
                let mut lost = Ok(Ok(()));
                for i in 0..4096 {
                    let row = if commits && i > 0 { other } else { wide };
                    lost = tokio::time::timeout(patience, insert.write_map(row)).await;
                    if !matches!(lost, Ok(Ok(()))) {
                        break;
                    }
                }
                match lost {
                    Ok(outcome) => {
                        let e = outcome.expect_err("the rows are lost");
                        assert!(!dropped, "{case:?}: {e:?}");
                        assert!(right(&e), "{case:?}: {e:?}");
                    }
                    Err(_) => assert!(dropped, "{case:?}: the insert's own bound holds"),
                }

                let counted = insert.rows_written();
                let next = tokio::time::timeout(Duration::from_secs(5), insert.write_map(other));
                let next = next.await;
                let ended = tokio::time::timeout(Duration::from_secs(5), insert.end()).await;
                if !matches!(&next, Ok(Err(e)) if right(e))
                    || !matches!(&ended, Ok(Err(e)) if right(e))
                {
                    wrong.push(format!(
                        "{case:?}: {counted} counted, next {next:?}, end {ended:?}"
                    ));
                }
                server.abort();
            }
            assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        }

        /// Dropping `end` takes the insert with it and leaves its outcome
        /// unknown, so its connection goes too: the next insert on the client
        /// opens a new one and commits.
        #[tokio::test]
        async fn the_insert_after_a_dropped_end_gets_a_new_connection() {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let server = tokio::spawn(async move {
                let mut held = Vec::new();
                for answers in [false, true] {
                    let (mut sock, _) = listener.accept().await.unwrap();
                    serve_one_handshake(&mut sock).await;
                    read_to_empty_block(&mut sock).await;
                    write_schema_block(&mut sock, &[("n", "UInt64"), ("_json", "String")]).await;
                    read_to_empty_block(&mut sock).await;
                    if answers {
                        write_end_of_stream(&mut sock).await;
                    }
                    held.push(sock);
                }
                std::future::pending::<()>().await;
            });
            let (schema, row) = rows();
            let client = TcpClient::new(addr);
            // Built before the clones, which share only a pool that exists.
            client.pool();
            let open = || DynamicInsert::tcp(client.clone(), "db", "t", Arc::clone(&schema));

            let mut insert = open();
            insert.write_map(&row).await.expect("the row buffers");
            let dropped = tokio::time::timeout(Duration::from_millis(250), insert.end()).await;
            assert!(dropped.is_err(), "nothing answers the commit: {dropped:?}");

            let mut insert = open();
            let stored = async {
                insert.write_map(&row).await?;
                insert.end().await
            };
            let stored = tokio::time::timeout(Duration::from_secs(5), stored).await;
            assert!(matches!(stored, Ok(Ok(1))), "{stored:?}");
            server.abort();
        }

        /// `end` bounds the server's final answer, or 30 s without one, and an
        /// answer inside the bound commits. A lost answer says nothing about
        /// the rows, and its connection is never handed out again.
        #[tokio::test]
        async fn the_end_bound_decides_how_long_a_commit_waits() {
            const FALLBACK: u64 = 30;
            let mut wrong = Vec::new();
            for (end, answer_at) in [
                (None, None),
                (Some(10), None),
                (Some(45), None),
                (Some(45), Some(40)),
            ] {
                let listener = Arc::new(TcpListener::bind("127.0.0.1:0").await.unwrap());
                let addr = listener.local_addr().unwrap().to_string();
                let accepting = Arc::clone(&listener);
                let (taken, rows_taken) = tokio::sync::oneshot::channel();
                let server = tokio::spawn(async move {
                    let (mut sock, _) = accepting.accept().await.unwrap();
                    serve_one_handshake(&mut sock).await;
                    read_to_empty_block(&mut sock).await;
                    write_schema_block(&mut sock, &[("n", "UInt64"), ("_json", "String")]).await;
                    read_to_empty_block(&mut sock).await;
                    let answer = answer_at.map(|s| tokio::time::sleep(Duration::from_secs(s)));
                    taken.send(()).unwrap();
                    match answer {
                        Some(due) => due.await,
                        None => std::future::pending().await,
                    }
                    write_end_of_stream(&mut sock).await;
                    sock
                });
                let (schema, row) = rows();
                let client = TcpClient::new(addr).with_read_timeout(None);
                // Built before the clone, which shares only a pool that exists.
                client.pool();
                let mut insert = DynamicInsert::tcp(client.clone(), "db", "t", schema)
                    .with_timeouts(InsertTimeouts::new(None, end.map(Duration::from_secs)));
                insert.write_map(&row).await.expect("the row buffers");
                let commit = tokio::spawn(insert.end());
                rows_taken.await.unwrap();

                // Stepped by hand while a timer decides the outcome, and real
                // again once the answer is on the socket.
                tokio::time::pause();
                let began = tokio::time::Instant::now();
                while !commit.is_finished() && !server.is_finished() {
                    assert!(began.elapsed() < Duration::from_secs(120), "no bound");
                    tokio::time::advance(Duration::from_secs(1)).await;
                    for _ in 0..20 {
                        tokio::task::yield_now().await;
                    }
                }
                let waited = began.elapsed().as_secs();
                tokio::time::resume();
                let outcome = commit.await.unwrap();

                let due = answer_at.or(end).unwrap_or(FALLBACK);
                let ended = match &outcome {
                    Ok(stored) => answer_at.is_some() && *stored == 1,
                    // The caller's bound is `TimedOut`, the fallback says why.
                    Err(e @ DynamicError::Transport { .. }) => {
                        answer_at.is_none()
                            && e.is_retriable()
                            && e.is_timed_out() == end.is_some()
                            && e.to_string().contains("may be stored") == end.is_none()
                    }
                    Err(_) => false,
                };
                let reused = tokio::select! {
                    _ = listener.accept() => false,
                    _ = client.acquire() => true,
                };
                // tokio rounds a deadline up to a millisecond, a step late here,
                // and the timer started before the clock was paused.
                let on_time = (due - 5..=due + 1).contains(&waited);
                if !ended || !on_time || reused != outcome.is_ok() {
                    wrong.push(format!(
                        "end {end:?}, answer {answer_at:?}: {waited} s, reused {reused}, {outcome:?}"
                    ));
                }
                server.abort();
            }
            assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        }

        /// The insert's own bounds end each step against a server that opens
        /// the INSERT and then goes quiet, with no read timeout on the client:
        /// `send` on opening it, `end` on the server's final answer.
        #[tokio::test]
        async fn the_insert_timeouts_bound_a_server_that_goes_quiet() {
            let (_, row) = rows();
            for open_answers in [false, true] {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap().to_string();
                let server = tokio::spawn(async move {
                    let (mut sock, _) = listener.accept().await.unwrap();
                    serve_one_handshake(&mut sock).await;
                    if open_answers {
                        let mut buf = [0u8; 4096];
                        let _ = sock.read(&mut buf).await;
                        write_schema_block(&mut sock, &[("n", "UInt64"), ("_json", "String")])
                            .await;
                    }
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    sock
                });
                let (schema, _) = rows();
                let bound = Some(Duration::from_millis(250));
                let mut insert = DynamicInsert::tcp(TcpClient::new(addr), "db", "t", schema)
                    .with_timeouts(InsertTimeouts::new(bound, bound));
                let err = match insert.write_map(&row).await {
                    Err(e) => e,
                    Ok(()) => insert.end().await.expect_err("the server never commits"),
                };
                assert!(err.is_timed_out(), "open answers {open_answers}: {err:?}");
                assert!(err.is_retriable());
                server.abort();
            }
        }
    }

    /// A TCP insert opened from a cached schema drops that cache entry on a
    /// mismatch, so the retry reads the table again rather than the stale
    /// schema until its TTL.
    #[cfg(feature = "unified")]
    #[tokio::test]
    async fn a_tcp_mismatch_drops_the_cached_schema_it_opened_from() {
        let cache = DynamicSchemaCache::new(std::time::Duration::from_secs(300));
        cache.insert("db.t", Arc::new(schema()));
        // A cache hit, so nothing is read from this address.
        let client = crate::unified::UnifiedClient::Tcp(TcpClient::new("127.0.0.1:9"));
        let mut insert = client
            .dynamic_insert("db", "t", Arc::clone(&cache))
            .await
            .expect("opens from the cache");
        let mismatch = Err(DynamicError::SchemaMismatch {
            table: "db.t".into(),
            message: "drift".into(),
            code: None,
        });
        assert!(insert.after(mismatch).is_err());
        assert!(
            cache.get("db.t").is_none(),
            "the stale schema is still cached"
        );
    }

    /// A schema mismatch drops the cached schema by default, and keeps it with
    /// [`SchemaRefresh::AtExpiry`].
    #[test]
    fn a_mismatch_refreshes_the_cache_only_when_asked_to() {
        for (refresh, kept) in [
            (SchemaRefresh::OnMismatch, false),
            (SchemaRefresh::AtExpiry, true),
        ] {
            let cache = DynamicSchemaCache::new(std::time::Duration::from_secs(300));
            cache.insert("db.t", Arc::new(schema()));
            let mut insert = DynamicInsert::http(Client::default(), "db", "t", Arc::clone(&cache))
                .with_schema_refresh(refresh);
            let mismatch = Err(DynamicError::SchemaMismatch {
                table: "db.t".into(),
                message: "drift".into(),
                code: None,
            });
            assert!(insert.after(mismatch).is_err());
            assert_eq!(cache.get("db.t").is_some(), kept, "{refresh:?}");
        }
    }

    /// Every type the encoder writes has to parse as a Native block header,
    /// or the TCP sink cannot declare the column.
    #[cfg(feature = "tcp")]
    #[test]
    fn native_headers_cover_every_encoder_type() {
        let ok = [
            ("a", "UInt64"),
            ("b", "Nullable(String)"),
            ("c", "LowCardinality(Nullable(String))"),
            ("d", "Array(Int64)"),
            ("e", "Map(String, UInt32)"),
            ("f", "DateTime64(3, 'UTC')"),
            ("g", "Decimal(18, 2)"),
            ("h", "Enum8('a' = 1)"),
            ("i", "FixedString(16)"),
            ("j", "IPv6"),
            ("k", "JSON"),
        ];
        for (name, ty) in ok {
            let headers = vec![(name.to_string(), ty.to_string())];
            assert!(
                ColumnSchema::from_headers(&headers).is_ok(),
                "{ty} must parse as a Native column header"
            );
        }

        // The encoder already writes JSON as a length-prefixed string, so the
        // block declares the column as String and the server casts it back.
        let json = vec![("data".to_string(), "JSON".to_string())];
        let native = ColumnSchema::from_headers(&json).unwrap();
        let block = encode_columns(&[vec![2u8, b'{', b'}']], &native, 0).unwrap();
        assert_eq!(block.as_slice(), b"\x04data\x06String\x02{}");
    }

    /// Bytes, not just rows: a wide row must not buffer to the row cap first.
    #[cfg(feature = "tcp")]
    #[test]
    fn a_block_flushes_on_bytes_long_before_the_row_cap() {
        let columns = [ColumnDef::new("s", "String")];
        let wide = "x".repeat(64 * 1024);
        let row = json!({ "s": wide }).as_object().unwrap().clone();

        let mut block = RowBlock::default();
        let mut pushed = 0u64;
        while !block.is_full(TcpClient::DEFAULT_INSERT_BLOCK_ROWS) {
            block
                .push(&DynamicRow::new(&row, &columns))
                .expect("a String column always encodes");
            pushed += 1;
            assert!(pushed < 1_000, "the byte trigger never fired");
        }
        assert!(block.bytes >= FLUSH_BYTES);
        assert!(pushed < TcpClient::DEFAULT_INSERT_BLOCK_ROWS);
    }

    /// The recycled buffers come back empty, so a second block does not
    /// inherit the first block's bytes.
    #[cfg(feature = "tcp")]
    #[test]
    fn recycling_a_block_reuses_the_buffers_and_resets_the_byte_count() {
        let columns = [ColumnDef::new("s", "String")];
        let row = json!({"s": "abc"}).as_object().unwrap().clone();

        let mut block = RowBlock::default();
        for _ in 0..4 {
            block.push(&DynamicRow::new(&row, &columns)).unwrap();
        }
        assert_eq!(block.rows.len(), 4);
        assert_eq!(block.bytes, 4 * 4);

        block.recycle();
        assert!(block.is_empty());
        assert_eq!(block.bytes, 0);
        assert_eq!(block.spare.len(), 4);

        block.push(&DynamicRow::new(&row, &columns)).unwrap();
        assert_eq!(block.rows.len(), 1);
        assert_eq!(block.rows[0], vec![3, b'a', b'b', b'c']);
        assert_eq!(block.bytes, 4);
    }

    /// A row the encoder rejects must not leave a half-written row behind.
    #[cfg(feature = "tcp")]
    #[test]
    fn a_rejected_row_leaves_the_block_unchanged() {
        let columns = [ColumnDef::new("a", "UInt8"), ColumnDef::new("b", "UInt8")];
        let good = json!({"a": 1, "b": 2}).as_object().unwrap().clone();
        let bad = json!({"a": 1, "b": 300}).as_object().unwrap().clone();

        let mut block = RowBlock::default();
        block.push(&DynamicRow::new(&good, &columns)).unwrap();
        assert!(block.push(&DynamicRow::new(&bad, &columns)).is_err());

        assert_eq!(block.rows.len(), 1);
        assert_eq!(block.bytes, 2);
        assert_eq!(block.rows[0], vec![1, 2]);
    }
}
