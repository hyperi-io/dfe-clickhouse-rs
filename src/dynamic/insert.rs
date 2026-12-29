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
//!   The caller supplies the schema, or a cache for the first write to read it
//!   into.
//!
//! Both sinks send once 1 MiB is buffered, so memory holds one chunk of the
//! batch, never the whole of it.
//!
//! Neither format carries a per-row default, so an INSERT names only the
//! defaulted columns its rows supply, and the server fills the rest. Rows that
//! supply a different set go to an INSERT of their own. Up to four of those are
//! open at once, so a batch is one INSERT per set its rows carry. A connection
//! carries one INSERT at a time, so over TCP the other three hold their rows in
//! memory.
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
use super::schema::{DynamicSchema, DynamicSchemaCache, fetch_dynamic_schema};
#[cfg(feature = "tcp")]
use super::schema::{fetch_dynamic_schema_tcp, within};

#[cfg(feature = "tcp")]
use crate::native::encode::NativeBound;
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

/// INSERTs held open at once, one per set of defaulted columns the rows supply.
/// A row with a further set commits one of them first.
const MAX_OPEN_INSERTS: usize = 4;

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
    /// Bound on the server's answer once every row is sent. Over TCP it bounds
    /// the write that ends the rows too, and `None` is the client's read
    /// timeout for that write and 30 s for the answer.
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
        /// The cache the schema comes from, if any, so a mismatch drops the
        /// entry there.
        cache: Option<Arc<DynamicSchemaCache>>,
        /// The caller named the schema, so a mismatch leaves it in place.
        supplied: bool,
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
        /// `None` until a block is sent, past the first INSERT.
        session: Option<TcpInsertSession>,
        opening: Box<TcpOpening>,
        /// Native block headers for the insert columns, parsed once.
        native: Vec<ColumnSchema>,
        /// What the rows can grow to in a Native block.
        size: NativeBound,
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
                opening,
                native,
                size,
                block,
                bound,
            } => {
                if block.is_empty() {
                    return Ok(());
                }
                let session = match session {
                    Some(session) => session,
                    // Boxed: it runs once per INSERT.
                    None => session.insert(Box::pin(opening.connect(full_table, *bound)).await?),
                };
                send_rows(session, native, *size, block, full_table, *bound).await
            }
        }
    }

    /// Whether this INSERT has the one TCP connection an insert uses at a time.
    fn is_connected(&self) -> bool {
        match self {
            Self::Http { .. } | Self::HttpDefaults { .. } => false,
            #[cfg(feature = "tcp")]
            Self::Tcp { session, .. } => session.is_some(),
        }
    }

    /// Drop the INSERT uncommitted.
    fn abandon(self) {
        match self {
            Self::Http { insert, .. } | Self::HttpDefaults { insert, .. } => drop(insert),
            #[cfg(feature = "tcp")]
            Self::Tcp { session, .. } => {
                if let Some(session) = session {
                    session.abort();
                }
            }
        }
    }
}

/// What opens a TCP INSERT.
#[cfg(feature = "tcp")]
struct TcpOpening {
    client: TcpClient,
    sql: String,
    token: Option<String>,
    /// Name and cached type of each insert column.
    headers: Vec<(String, String)>,
}

#[cfg(feature = "tcp")]
impl TcpOpening {
    /// Open the INSERT within `bound`, and check the server's column types
    /// against the cached ones.
    async fn connect(
        &self,
        full_table: &str,
        bound: Option<Duration>,
    ) -> Result<TcpInsertSession, DynamicError> {
        let opening = async {
            // No row has been sent, so whatever stops the connection is not
            // about the rows.
            let conn = self
                .client
                .acquire()
                .await
                .map_err(|e| transport(full_table, e))?;
            let token = self.token.as_deref();
            // Empty query id: the server allocates one.
            self.client
                .insert_native_on(conn, "", &self.sql, DEDUP_TOKEN_SETTING, token)
                .await
        };
        let session = within(bound, opening)
            .await
            .map_err(|e| classify_error(full_table, e))?;
        if let Err(e) = check_server_types(full_table, &self.headers, &session.server_columns) {
            session.abort();
            return Err(e);
        }
        Ok(session)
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

    /// Encode one row into a recycled buffer. A row that fails to encode, or
    /// that no block could carry, returns its buffer to the pool and leaves the
    /// block unchanged.
    fn push(
        &mut self,
        row: &DynamicRow<'_>,
        native: &[ColumnSchema],
        size: NativeBound,
    ) -> Result<(), DynamicError> {
        let mut buf = self.spare.pop().unwrap_or_default();
        buf.clear();
        let encoded = row.encode_into(&mut buf);
        let fits = encoded.and_then(|()| {
            let row = std::slice::from_ref(&buf);
            check_row_size(row, native, size, MAX_INSERT_BLOCK_BYTES)
        });
        if let Err(e) = fits {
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
/// INSERTs. Up to four stay open until [`end`][Self::end], and a row with a
/// further set commits one of them first. Over TCP one of the four has the
/// connection, and is committed when another has a block to send. So rows can
/// be stored before `end` is called: a batch that fails or is given up on half
/// way may be partly stored, and sending it again can store those rows twice.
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
            supplied: true,
        };
        Self::new(backend, database, table, Some(schema))
    }

    /// Insert over the native protocol, with the schema read on the first write
    /// and kept in `schema_cache`.
    #[cfg(all(feature = "tcp", feature = "unified"))]
    pub(crate) fn tcp_cached(
        client: TcpClient,
        database: &str,
        table: &str,
        schema_cache: Arc<DynamicSchemaCache>,
    ) -> Self {
        let backend = Backend::Tcp {
            client,
            cache: Some(schema_cache),
            supplied: false,
        };
        Self::new(backend, database, table, None)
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
        let cache = match &self.backend {
            Backend::Http { cache, .. } => Some(cache),
            #[cfg(feature = "tcp")]
            Backend::Tcp { cache, .. } => cache.as_ref(),
        };
        let schema = if let Some(cached) = cache.and_then(|cache| cache.get(&full)) {
            cached
        } else {
            let (database, table, bound) = (&self.database, &self.table, self.timeouts.send);
            // Boxed: the read runs once per cache miss, and inline its future
            // would size every `write_map` future to match.
            let fetched = match &self.backend {
                Backend::Http { client, .. } => {
                    Box::pin(fetch_dynamic_schema(client, database, table, bound)).await?
                }
                #[cfg(feature = "tcp")]
                Backend::Tcp { client, .. } => {
                    Box::pin(fetch_dynamic_schema_tcp(client, database, table, bound)).await?
                }
            };
            if let Some(cache) = cache {
                cache.insert(&full, Arc::clone(&fetched));
            }
            fetched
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
                if defaults_only {
                    return Err(enc_err("", "no columns to insert for this row"));
                }
                let headers: Vec<(String, String)> = columns
                    .iter()
                    .map(|c| (c.name.clone(), c.ty.raw.clone()))
                    .collect();
                let native = ColumnSchema::from_headers(&headers).map_err(|e| unencodable(&e))?;
                // Built before the clone, which shares only a pool that exists.
                client.pool();
                let opening = Box::new(TcpOpening {
                    client: client.clone(),
                    sql: format!("INSERT INTO {target} ({cols_sql}) FORMAT Native"),
                    token: client
                        .setting(DEDUP_TOKEN_SETTING)
                        .map(|token| split_token(token, &set, earlier)),
                    headers,
                });
                let bound = self.timeouts.send;
                // The first is opened with its first row, so a server that takes
                // no rows fails the first write. A later one waits for a block,
                // because the INSERT with the connection is the next to go.
                let session = if self.opened.is_empty() {
                    Some(opening.connect(&self.full_table(), bound).await?)
                } else {
                    None
                };
                OpenSink::Tcp {
                    session,
                    opening,
                    size: NativeBound::of(&native),
                    native,
                    block: RowBlock::default(),
                    bound,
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
            if self.active.len() >= MAX_OPEN_INSERTS {
                let first = self.connected().unwrap_or(0);
                let active = self.active.remove(first);
                self.lost_rows = Some(LostRows::InFlight);
                Box::pin(self.commit_one(active)).await?;
                self.lost_rows = None;
            }
            Box::pin(self.open(row, raw_names)).await?;
            self.active.len() - 1
        };

        let Some(Active { columns, sink, .. }) = self.active.get_mut(index) else {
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
            OpenSink::Tcp {
                block,
                native,
                size,
                ..
            } => {
                block.push(&dynamic_row, native, *size)?;
                block.is_full(TcpClient::DEFAULT_INSERT_BLOCK_ROWS)
            }
        };
        if full {
            self.lost_rows = Some(LostRows::InFlight);
            self.send(index).await?;
            self.lost_rows = None;
        }
        self.rows_written += 1;
        Ok(())
    }

    /// Hand over what the INSERT at `index` holds, committing first the one
    /// that has the connection it needs.
    async fn send(&mut self, mut index: usize) -> Result<(), DynamicError> {
        if let Some(first) = self.connected()
            && first != index
        {
            let active = self.active.remove(first);
            Box::pin(self.commit_one(active)).await?;
            index -= usize::from(first < index);
        }
        let full = self.full_table();
        match self.active.get_mut(index) {
            Some(active) => active.sink.send(&full).await,
            None => Ok(()),
        }
    }

    /// The INSERT that has the TCP connection, if one does.
    fn connected(&self) -> Option<usize> {
        self.active.iter().position(|a| a.sink.is_connected())
    }

    /// Flush and finalise the INSERTs, returning the number of rows written.
    ///
    /// On a schema-mismatch error the cached schema is invalidated so the next
    /// insert re-fetches it.
    ///
    /// # Errors
    ///
    /// Returns [`DynamicError`] if the server rejects the insert, or the error
    /// of an earlier write that lost rows. After any of them some of the rows
    /// may be stored, by an INSERT that went before or by the one that failed.
    /// Sending them again can store those twice, and the same goes for dropping
    /// this future before it ends.
    pub async fn end(mut self) -> Result<u64, DynamicError> {
        self.intact()?;
        let outcome = self.commit().await;
        self.after(outcome)?;
        Ok(self.rows_written)
    }

    /// Commit every open INSERT, the one that has the TCP connection first, then
    /// oldest first. The first failure drops the rest uncommitted.
    async fn commit(&mut self) -> Result<(), DynamicError> {
        let mut open = std::mem::take(&mut self.active);
        open.sort_by_key(|a| !a.sink.is_connected());
        for active in open {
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
            OpenSink::Tcp { session, .. } => match session {
                Some(session) => session.finish_within(self.timeouts.end).await,
                None => Ok(()),
            },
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

    /// Invalidate the cached schema, so the next write or insert reads the table
    /// again. An insert opened with a schema of the caller's keeps it, and drops
    /// the entry in the cache [`Self::with_schema_cache`] named, if one.
    pub fn invalidate_schema(&mut self) {
        let full = self.full_table();
        let (cache, supplied) = match &self.backend {
            Backend::Http { cache, .. } => (Some(cache), false),
            #[cfg(feature = "tcp")]
            Backend::Tcp {
                cache, supplied, ..
            } => (cache.as_ref(), *supplied),
        };
        if let Some(cache) = cache {
            cache.invalidate(&full);
        }
        if !supplied {
            self.schema = None;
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

/// Transpose the buffered RowBinary rows into Native blocks and send them, each
/// within `bound`. It is one block unless the rows could grow past the
/// connection's cap.
#[cfg(feature = "tcp")]
async fn send_rows(
    session: &TcpInsertSession,
    native: &[ColumnSchema],
    size: NativeBound,
    block: &mut RowBlock,
    full_table: &str,
    bound: Option<Duration>,
) -> Result<(), DynamicError> {
    let mut rest = block.rows.as_slice();
    while !rest.is_empty() {
        let (rows, later) = rest.split_at(rows_that_fit(rest, size, MAX_INSERT_BLOCK_BYTES));
        rest = later;
        let bytes =
            encode_columns(rows, native, session.server_revision).map_err(|e| unencodable(&e))?;
        let sending = session.send_block(bytes, native.len() as u64, rows.len() as u64);
        within(bound, sending)
            .await
            .map_err(|e| classify_error(full_table, e))?;
    }
    block.recycle();
    Ok(())
}

/// How many of `rows` one block of `cap` bytes is sure to hold, and at least
/// one, which [`check_row_size`] has let through.
#[cfg(feature = "tcp")]
fn rows_that_fit(rows: &[Vec<u8>], size: NativeBound, cap: usize) -> usize {
    let mut bytes = 0;
    let fit = rows.iter().take_while(|row| {
        bytes += row.len();
        size.bytes(bytes) <= cap
    });
    fit.count().max(1)
}

/// Refuse a row that no block of `cap` bytes can carry. It is encoded to find
/// out only where it could grow that far.
#[cfg(feature = "tcp")]
fn check_row_size(
    row: &[Vec<u8>],
    native: &[ColumnSchema],
    size: NativeBound,
    cap: usize,
) -> Result<(), DynamicError> {
    if size.bytes(row.iter().map(Vec::len).sum()) <= cap {
        return Ok(());
    }
    // The newest revision, whose blocks are the largest.
    let bytes = encode_columns(row, native, u64::MAX)
        .map_err(|e| unencodable(&e))?
        .len();
    if bytes > cap {
        let why = format!("a row of {bytes} bytes is over the {cap} byte cap");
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
    cached: &[(String, String)],
    server: &[(String, String)],
) -> Result<(), DynamicError> {
    for (i, (name, server_type)) in server.iter().enumerate() {
        let column = match cached.get(i) {
            Some(column) if column.0 == *name => Some(column),
            _ => cached.iter().find(|c| c.0 == *name),
        };
        if let Some((_, cached_type)) = column
            && cached_type != server_type
        {
            return Err(DynamicError::SchemaMismatch {
                table: full_table.to_string(),
                message: format!(
                    "column '{name}' is {server_type} in the table, {cached_type} in the cached schema"
                ),
                code: None,
            });
        }
    }
    Ok(())
}

/// The server exception codes that say the table, or a view on it, is not what
/// the insert was built for, and that no value in a row can raise. 10
/// (`NOT_FOUND_COLUMN_IN_BLOCK`) is not one: a JSON value read as a named
/// `Tuple` raises it.
const STALE_SCHEMA: [i32; 10] = [
    7,   // INCORRECT_NUMBER_OF_COLUMNS
    8,   // THERE_IS_NO_COLUMN
    16,  // NO_SUCH_COLUMN_IN_TABLE
    20,  // NUMBER_OF_COLUMNS_DOESNT_MATCH
    44,  // ILLEGAL_COLUMN
    47,  // UNKNOWN_IDENTIFIER
    60,  // UNKNOWN_TABLE: dropped or renamed since the schema was cached
    81,  // UNKNOWN_DATABASE
    122, // INCOMPATIBLE_COLUMNS
    218, // TABLE_IS_DROPPED
];

/// Whether a rejection says the cached schema is stale. 117 (`INCORRECT_DATA`)
/// is a type in the RowBinary header the table no longer has, or a document
/// JSON refuses, and the start of its message tells the two apart.
fn is_stale_schema(code: i32, text: &str) -> bool {
    const INCORRECT_DATA: i32 = 117;
    let header_type = || {
        let message = text.split_once("Exception: ").map_or(text, |(_, m)| m);
        message.starts_with("Type of '")
    };
    STALE_SCHEMA.contains(&code) || (code == INCORRECT_DATA && header_type())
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

/// Classify a sink error as schema drift (the cached schema is stale), as a
/// transport failure, or as a rejection of the rows. One that is a
/// [`DynamicError`] already keeps its class.
///
/// ClickHouse heads every rejection with its code, so a failure without one
/// came from the connection, a proxy or this client, and says nothing about the
/// rows. A code blames the rows unless [`crate::Error::is_retriable`] rules
/// them out, so one this crate doesn't know gets a batch dead-lettered, which
/// keeps its rows.
fn classify_error(full_table: &str, e: impl Into<crate::Error>) -> DynamicError {
    let err = match e.into() {
        crate::Error::Dynamic(classified) => return classified,
        err => err,
    };
    let Some(code) = err.server_code() else {
        return transport(full_table, err);
    };
    let text = match &err {
        crate::Error::ServerException { message, .. } => message.clone(),
        other => other.to_string(),
    };
    if is_stale_schema(code, &text) {
        DynamicError::SchemaMismatch {
            table: full_table.to_string(),
            message: err.to_string(),
            code: Some(code),
        }
    } else if err.is_retriable() {
        transport(full_table, err)
    } else {
        DynamicError::EncodingError {
            column: String::new(),
            message: err.to_string(),
            code: Some(code),
        }
    }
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
        let block = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
            pairs
                .iter()
                .map(|(n, t)| ((*n).to_string(), (*t).to_string()))
                .collect()
        };
        let cached = block(&[("n", "UInt32"), ("v", "UInt64")]);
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
            let outcome = check_server_types("db.t", &cached, &server);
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

    /// A rejection is classed by its code, on either transport. Only one no
    /// value can raise keeps the batch for another attempt, and a code this
    /// crate does not know is not known to be one.
    #[test]
    fn classify_sorts_a_rejection_by_who_is_at_fault() {
        let class = |e: &DynamicError| match e {
            DynamicError::EncodingError { .. } => "rows",
            DynamicError::SchemaMismatch { .. } => "schema",
            DynamicError::Transport { .. } => "server",
            _ => "other",
        };
        let header = "Type of 'n' must be UInt32, not UInt64";
        let partitions = "Too many partitions for single INSERT block (more than 100)";
        for (code, message, want) in [
            (469, "Constraint violated", "rows"),
            (6, "Cannot parse string", "rows"),
            (10, "Tuple doesn't have element with name 'x'", "rows"),
            (70, "Cannot convert", "rows"),
            (160, "Estimated query execution time is too long", "rows"),
            (117, "Cannot parse JSON object", "rows"),
            (117, "Bad value: Type of 'n' must be UInt32", "rows"),
            (252, partitions, "rows"),
            (36, "Bad arguments", "rows"),
            (12_345, "Never seen", "rows"),
            (117, header, "schema"),
            (47, "Missing columns: 'nope'", "schema"),
            (60, "Table does not exist", "schema"),
            (81, "Database does not exist", "schema"),
            (7, "Incorrect number of columns", "schema"),
            (20, "Number of columns doesn't match", "schema"),
            (122, "Block structure mismatch", "schema"),
            (218, "Table is dropped", "schema"),
            (252, "Too many parts", "server"),
            (75, "Cannot write to file", "server"),
            (164, "Cannot execute in readonly mode", "server"),
            (241, "Memory limit exceeded", "server"),
            (243, "Cannot reserve", "server"),
            (497, "Not enough privileges", "server"),
            (516, "Authentication failed", "server"),
        ] {
            let typed = crate::Error::ServerException {
                code,
                name: None,
                message: message.into(),
                stack_trace: None,
            };
            let body =
                crate::Error::BadResponse(format!("Code: {code}. DB::Exception: {message}. (X)"));
            for err in [typed, body] {
                let e = classify_error("db.t", err);
                assert_eq!(class(&e), want, "{code}: {e:?}");
                assert_eq!(e.is_retriable(), want != "rows", "{code}: {e:?}");
                assert_eq!(e.server_code(), Some(code), "{e:?}");
            }
        }
        // `Code: N` is upstream's stand-in for a body it could not read.
        for (code, want) in [(117, "rows"), (60, "schema"), (319, "server")] {
            let e = classify_error("db.t", crate::Error::BadResponse(format!("Code: {code}")));
            assert_eq!(class(&e), want, "{code}: {e:?}");
        }
    }

    /// A row is refused only where no block carries it, before it is counted, and
    /// the cap is on its Native form: a NULL is one byte in RowBinary.
    #[cfg(feature = "tcp")]
    #[test]
    fn a_row_is_refused_only_where_no_block_carries_it() {
        let cap = 64 * 1024;
        let check = |ty: &str, row: Vec<u8>| {
            let native = native_of(&[("v", ty)]);
            check_row_size(&[row], &native, NativeBound::of(&native), cap)
        };
        let string = |bytes: usize| {
            let mut row = Vec::new();
            row.put_string("x".repeat(bytes).as_bytes());
            row
        };
        let nulls = |count: u8| [vec![count], vec![1; count.into()]].concat();
        // Two lengths, two names, the flag and the text's own length.
        let header = 1 + 1 + 1 + 6 + 1 + 3;
        for (ty, row, fits) in [
            ("String", string(100), true),
            ("String", string(cap - header), true),
            ("String", string(cap - header + 1), false),
            ("Array(Nullable(FixedString(1000)))", nulls(60), true),
            ("Array(Nullable(FixedString(1000)))", nulls(70), false),
        ] {
            let outcome = check(ty, row);
            assert_eq!(outcome.is_ok(), fits, "{ty}: {outcome:?}");
            if let Err(e) = outcome {
                assert!(matches!(e, DynamicError::EncodingError { .. }), "{e:?}");
            }
        }
    }

    /// Rows that could grow past the cap together go out in more than one block,
    /// and no block they make is over it.
    #[cfg(feature = "tcp")]
    #[test]
    fn rows_are_split_before_a_block_passes_the_cap() {
        let cap = 64 * 1024;
        let native = native_of(&[("n", "UInt64"), ("v", "Nullable(FixedString(1000))")]);
        let size = NativeBound::of(&native);
        // Nine bytes each here, and over a thousand in a block.
        let rows = vec![vec![0, 0, 0, 0, 0, 0, 0, 0, 1]; 500];
        let mut rest = rows.as_slice();
        let mut blocks = 0;
        while !rest.is_empty() {
            let (now, later) = rest.split_at(rows_that_fit(rest, size, cap));
            assert!(encode_columns(now, &native, u64::MAX).unwrap().len() <= cap);
            rest = later;
            blocks += 1;
        }
        assert!(blocks > 1);

        // One the bound can't vouch for goes alone.
        let wide = vec![vec![0; 1009]; 3];
        assert_eq!(rows_that_fit(&wide, size, cap), 1);
        // And an ordinary flush is one block.
        let native = native_of(&[("s", "LowCardinality(Nullable(String))")]);
        let rows = vec![vec![0, 1, b'x']; FLUSH_BYTES / 3 + 1];
        let fit = rows_that_fit(&rows, NativeBound::of(&native), MAX_INSERT_BLOCK_BYTES);
        assert_eq!(fit, rows.len());
    }

    /// The bound a block is sized by holds for every type the encoder writes,
    /// for one row and for many, and for a dictionary with no value twice.
    #[cfg(feature = "tcp")]
    #[test]
    fn no_block_outgrows_its_bound() {
        for (ty, value, ..) in stored_forms() {
            let columns = [ColumnDef::new("v", ty)];
            let native = native_of(&[("v", ty)]);
            let size = NativeBound::of(&native);
            for row in [json!({ "v": value }), json!({})] {
                let row = DynamicRow::new(row.as_object().unwrap(), &columns);
                let row = row.encode().unwrap();
                for count in [1, 300] {
                    let rows = vec![row.clone(); count];
                    let block = encode_columns(&rows, &native, u64::MAX).unwrap().len();
                    let bound = size.bytes(count * row.len());
                    assert!(block <= bound, "{ty} x {count}: {block} over {bound}");
                }
            }
        }

        let native = native_of(&[("v", "LowCardinality(String)")]);
        let rows: Vec<Vec<u8>> = (0..70_000)
            .map(|n: u32| {
                let mut row = Vec::new();
                row.put_string(n.to_string().as_bytes());
                row
            })
            .collect();
        let block = encode_columns(&rows, &native, u64::MAX).unwrap().len();
        let bound = NativeBound::of(&native).bytes(rows.iter().map(Vec::len).sum());
        assert!(block <= bound, "{block} over {bound}");
    }

    /// A failure without a server code says nothing about the rows, whatever its
    /// text, so the batch stays retriable.
    #[test]
    fn a_failure_without_a_code_is_the_transports() {
        use std::io::{Error as Io, ErrorKind};

        let io = |kind| crate::Error::from(Io::new(kind, "io"));
        for (what, err) in [
            ("timeout", crate::Error::TimedOut),
            ("connect", crate::Error::Connect("refused".into())),
            ("transient", crate::Error::Transient("poisoned".into())),
            ("network", crate::Error::Network("down".into())),
            ("broken pipe", io(ErrorKind::BrokenPipe)),
            ("corrupt tls record", io(ErrorKind::InvalidData)),
            ("blocked socket", io(ErrorKind::PermissionDenied)),
            (
                "upstream text",
                crate::Error::Custom("incorrect data".into()),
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
        ] {
            let classified = classify_error("db.t", err);
            assert!(
                matches!(classified, DynamicError::Transport { .. }),
                "{what}: {classified:?}"
            );
            assert!(crate::Error::from(classified).is_retriable(), "{what}");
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
                let patience = Duration::from_millis(if rejected { 30_000 } else { 250 });
                match tokio::time::timeout(patience, write).await {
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
            /// The server refuses, with this code, the INSERT that rows with a
            /// new set of defaulted columns commit.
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
                // As wide, so a few of them need the connection.
                let other = json!({ "s": "x".repeat(256 * 1024), "d": "given" });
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

    /// A schema mismatch over TCP drops the cache entry, so the retry reads the
    /// table again rather than the stale schema until its TTL. A retry on the
    /// same insert does too, unless the caller named the schema.
    #[cfg(feature = "unified")]
    #[tokio::test]
    async fn a_tcp_mismatch_drops_the_cached_schema() {
        let cached = Arc::new(schema());
        // Nothing listens here, and a cache hit reads nothing.
        let client = TcpClient::new("127.0.0.1:9");
        for named in [false, true] {
            let cache = DynamicSchemaCache::new(std::time::Duration::from_secs(300));
            cache.insert("db.t", Arc::clone(&cached));
            let mut insert = if named {
                DynamicInsert::tcp(client.clone(), "db", "t", Arc::clone(&cached))
                    .with_schema_cache(Arc::clone(&cache))
            } else {
                crate::unified::UnifiedClient::Tcp(client.clone())
                    .dynamic_insert("db", "t", Arc::clone(&cache))
                    .await
                    .expect("nothing is read")
            };
            let row = json!({ "id": 1 });
            let unsent = insert.write_map(row.as_object().unwrap()).await;
            assert!(unsent.is_err(), "nothing listens");
            assert!(insert.schema().is_some(), "taken from the cache");

            let mismatch = Err(DynamicError::SchemaMismatch {
                table: "db.t".into(),
                message: "drift".into(),
                code: None,
            });
            assert!(insert.after(mismatch).is_err());
            assert!(cache.get("db.t").is_none(), "the stale one is still cached");
            assert_eq!(insert.schema().is_some(), named);
        }
    }

    /// The Native format cannot ask the server for every column's default.
    #[cfg(feature = "tcp")]
    #[tokio::test]
    async fn a_tcp_insert_refuses_a_row_that_supplies_no_column() {
        let columns = vec![ColumnDef::with_default_kind("a", "UInt32", "DEFAULT")];
        let schema = Arc::new(DynamicSchema::from_columns("db.t", columns));
        // Nothing listens here, so only the refusal gives an encoding error.
        let mut insert = DynamicInsert::tcp(TcpClient::new("127.0.0.1:9"), "db", "t", schema);
        let refused = insert.write_map(&Map::new()).await;
        assert!(
            matches!(refused, Err(DynamicError::EncodingError { .. })),
            "{refused:?}"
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

    /// `(type, value, stored, stored default)`, one row a type the encoder
    /// writes, with a decimal at both edges of each backing width.
    #[cfg(feature = "tcp")]
    #[rustfmt::skip]
    fn stored_forms() -> Vec<(&'static str, Value, &'static str, &'static str)> {
        vec![
            ("String", json!("abc"), "String([[97, 98, 99]])", "String([[]])"),
            ("Nullable(String)", json!("abc"), "Nullable { mask: [0], child: String([[97, 98, 99]]) }", "Nullable { mask: [1], child: String([[]]) }"),
            ("LowCardinality(String)", json!("abc"), "LowCardinality { dict: String([[97, 98, 99]]), indices: UInt8([0]), is_nullable_inner: false }", "LowCardinality { dict: String([[]]), indices: UInt8([0]), is_nullable_inner: false }"),
            ("LowCardinality(Nullable(String))", json!("abc"), "LowCardinality { dict: String([[], [97, 98, 99]]), indices: UInt8([1]), is_nullable_inner: true }", "LowCardinality { dict: String([[]]), indices: UInt8([0]), is_nullable_inner: true }"),
            ("FixedString(5)", json!("abc"), "FixedString { width: 5, bytes: [97, 98, 99, 0, 0] }", "FixedString { width: 5, bytes: [0, 0, 0, 0, 0] }"),
            ("Bool", json!(true), "UInt8([1])", "UInt8([0])"),
            ("UInt8", json!(1), "UInt8([1])", "UInt8([0])"),
            ("UInt16", json!(1), "UInt16([1])", "UInt16([0])"),
            ("UInt32", json!(1), "UInt32([1])", "UInt32([0])"),
            ("UInt64", json!(1), "UInt64([1])", "UInt64([0])"),
            ("UInt128", json!(1), "UInt128([1])", "UInt128([0])"),
            ("UInt256", json!(1), "UInt256([[1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]])", "UInt256([[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]])"),
            ("Int8", json!(-1), "Int8([-1])", "Int8([0])"),
            ("Int16", json!(-1), "Int16([-1])", "Int16([0])"),
            ("Int32", json!(-1), "Int32([-1])", "Int32([0])"),
            ("Int64", json!(-1), "Int64([-1])", "Int64([0])"),
            ("Nullable(Int64)", json!(-1), "Nullable { mask: [0], child: Int64([-1]) }", "Nullable { mask: [1], child: Int64([0]) }"),
            ("Int128", json!(-1), "Int128([-1])", "Int128([0])"),
            ("Int256", json!(-1), "Int256([[255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255]])", "Int256([[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]])"),
            ("Float32", json!(1.5), "Float32([1.5])", "Float32([0.0])"),
            ("Float64", json!(1.5), "Float64([1.5])", "Float64([0.0])"),
            ("Date", json!("2026-11-01"), "Date([20758])", "Date([0])"),
            ("Date32", json!("2026-11-01"), "Date32([20758])", "Date32([0])"),
            ("DateTime", json!("2026-11-01T08:00:00Z"), "DateTime([1793520000])", "DateTime([0])"),
            ("DateTime('UTC')", json!("2026-11-01T08:00:00Z"), "DateTime([1793520000])", "DateTime([0])"),
            ("DateTime64(3, 'UTC')", json!("2026-11-01T08:00:00.123Z"), r#"DateTime64 { precision: 3, timezone: Some("UTC"), values: [1793520000123] }"#, r#"DateTime64 { precision: 3, timezone: Some("UTC"), values: [0] }"#),
            ("Decimal(1, 0)", json!(1), "Decimal32 { precision: 1, scale: 0, values: [1] }", "Decimal32 { precision: 1, scale: 0, values: [0] }"),
            ("Decimal(9, 2)", json!("1.25"), "Decimal32 { precision: 9, scale: 2, values: [125] }", "Decimal32 { precision: 9, scale: 2, values: [0] }"),
            ("Decimal(10, 2)", json!("1.25"), "Decimal64 { precision: 10, scale: 2, values: [125] }", "Decimal64 { precision: 10, scale: 2, values: [0] }"),
            ("Decimal(18, 2)", json!("1.25"), "Decimal64 { precision: 18, scale: 2, values: [125] }", "Decimal64 { precision: 18, scale: 2, values: [0] }"),
            ("Decimal(19, 2)", json!("1.25"), "Decimal128 { precision: 19, scale: 2, values: [125] }", "Decimal128 { precision: 19, scale: 2, values: [0] }"),
            ("Decimal(38, 2)", json!("1.25"), "Decimal128 { precision: 38, scale: 2, values: [125] }", "Decimal128 { precision: 38, scale: 2, values: [0] }"),
            ("Decimal(39, 2)", json!("1.25"), "Decimal256 { precision: 39, scale: 2, values: [[125, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]] }", "Decimal256 { precision: 39, scale: 2, values: [[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]] }"),
            ("Decimal(76, 2)", json!("1.25"), "Decimal256 { precision: 76, scale: 2, values: [[125, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]] }", "Decimal256 { precision: 76, scale: 2, values: [[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]] }"),
            ("UUID", json!("6f1c2e8a-0000-4000-8000-000000000001"), "Uuid([[0, 64, 0, 0, 138, 46, 28, 111, 1, 0, 0, 0, 0, 0, 0, 128]])", "Uuid([[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]])"),
            ("IPv4", json!("192.0.2.1"), "Ipv4([3221225985])", "Ipv4([0])"),
            ("IPv6", json!("2001:db8::1"), "Ipv6([[32, 1, 13, 184, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]])", "Ipv6([[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]])"),
            ("Enum8('a' = 1)", json!("a"), "Int8([1])", "Int8([1])"),
            ("Enum16('a' = 1000)", json!("a"), "Int16([1000])", "Int16([1000])"),
            ("Point", json!([1.5,2.5]), "Tuple([Float64([1.5]), Float64([2.5])])", "Tuple([Float64([0.0]), Float64([0.0])])"),
            ("Ring", json!([[1.5,2.5]]), "Array { offsets: [1], child: Tuple([Float64([1.5]), Float64([2.5])]) }", "Array { offsets: [0], child: Tuple([Float64([]), Float64([])]) }"),
            ("LineString", json!([[1.5,2.5]]), "Array { offsets: [1], child: Tuple([Float64([1.5]), Float64([2.5])]) }", "Array { offsets: [0], child: Tuple([Float64([]), Float64([])]) }"),
            ("Polygon", json!([[[1.5,2.5]]]), "Array { offsets: [1], child: Array { offsets: [1], child: Tuple([Float64([1.5]), Float64([2.5])]) } }", "Array { offsets: [0], child: Array { offsets: [], child: Tuple([Float64([]), Float64([])]) } }"),
            ("MultiLineString", json!([[[1.5,2.5]]]), "Array { offsets: [1], child: Array { offsets: [1], child: Tuple([Float64([1.5]), Float64([2.5])]) } }", "Array { offsets: [0], child: Array { offsets: [], child: Tuple([Float64([]), Float64([])]) } }"),
            ("MultiPolygon", json!([[[[1.5,2.5]]]]), "Array { offsets: [1], child: Array { offsets: [1], child: Array { offsets: [1], child: Tuple([Float64([1.5]), Float64([2.5])]) } } }", "Array { offsets: [0], child: Array { offsets: [], child: Array { offsets: [], child: Tuple([Float64([]), Float64([])]) } } }"),
            ("JSON", json!({"a":1}), "String([[123, 34, 97, 34, 58, 49, 125]])", "String([[123, 125]])"),
            ("Array(Int64)", json!([1,2]), "Array { offsets: [2], child: Int64([1, 2]) }", "Array { offsets: [0], child: Int64([]) }"),
            ("Array(Nullable(String))", json!(["a",null]), "Array { offsets: [2], child: Nullable { mask: [0, 1], child: String([[97], []]) } }", "Array { offsets: [0], child: Nullable { mask: [], child: String([]) } }"),
            ("Map(String, UInt32)", json!({"a":1}), "Map { offsets: [1], keys: String([[97]]), values: UInt32([1]) }", "Map { offsets: [0], keys: String([]), values: UInt32([]) }"),
            ("Map(LowCardinality(String), Array(UInt8))", json!({"a":[1,2]}), "Map { offsets: [1], keys: LowCardinality { dict: String([[97]]), indices: UInt8([0]), is_nullable_inner: false }, values: Array { offsets: [2], child: UInt8([1, 2]) } }", "Map { offsets: [0], keys: LowCardinality { dict: String([]), indices: UInt8([]), is_nullable_inner: false }, values: Array { offsets: [], child: UInt8([]) } }"),
        ]
    }

    /// The codec reads back what the encoder wrote for every type, given a value
    /// and left out of the row.
    #[cfg(feature = "tcp")]
    #[tokio::test]
    async fn the_native_codec_reads_every_type_the_encoder_writes() {
        let mut wrong = Vec::new();
        for (ty, value, stored, default) in stored_forms() {
            let columns = [ColumnDef::new("v", ty)];
            let native = native_of(&[("v", ty)]);
            for (row, want) in [(json!({ "v": value }), stored), (json!({}), default)] {
                let bytes = DynamicRow::new(row.as_object().unwrap(), &columns).encode();
                let block = encode_columns(&[bytes.unwrap()], &native, 0).unwrap();
                let mut block = std::io::Cursor::new(block);
                let got = crate::native::decode::decode_block(&mut block, 1, 1, 0).await;
                let got = got.map(|b| format!("{:?}", b.column("v").unwrap()));
                if !got.as_ref().is_ok_and(|got| got == want) {
                    wrong.push(format!("{ty}: {row}: {got:?}, wanted {want}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));

        // The encoder already writes JSON as a length-prefixed string, so the
        // block declares the column as String and the server casts it back.
        let json = vec![("data".to_string(), "JSON".to_string())];
        let native = ColumnSchema::from_headers(&json).unwrap();
        let block = encode_columns(&[vec![2u8, b'{', b'}']], &native, 0).unwrap();
        assert_eq!(block.as_slice(), b"\x04data\x06String\x02{}");
    }

    /// Native headers for `(name, type)` pairs.
    #[cfg(feature = "tcp")]
    fn native_of(columns: &[(&str, &str)]) -> Vec<ColumnSchema> {
        let headers: Vec<(String, String)> = columns
            .iter()
            .map(|(n, t)| ((*n).to_string(), (*t).to_string()))
            .collect();
        ColumnSchema::from_headers(&headers).unwrap()
    }

    /// Bytes, not just rows: a wide row must not buffer to the row cap first.
    #[cfg(feature = "tcp")]
    #[test]
    fn a_block_flushes_on_bytes_long_before_the_row_cap() {
        let columns = [ColumnDef::new("s", "String")];
        let native = native_of(&[("s", "String")]);
        let size = NativeBound::of(&native);
        let wide = "x".repeat(64 * 1024);
        let row = json!({ "s": wide }).as_object().unwrap().clone();

        let mut block = RowBlock::default();
        let mut pushed = 0u64;
        while !block.is_full(TcpClient::DEFAULT_INSERT_BLOCK_ROWS) {
            block
                .push(&DynamicRow::new(&row, &columns), &native, size)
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
        let native = native_of(&[("s", "String")]);
        let size = NativeBound::of(&native);
        let row = json!({"s": "abc"}).as_object().unwrap().clone();

        let mut block = RowBlock::default();
        for _ in 0..4 {
            block
                .push(&DynamicRow::new(&row, &columns), &native, size)
                .unwrap();
        }
        assert_eq!(block.rows.len(), 4);
        assert_eq!(block.bytes, 4 * 4);

        block.recycle();
        assert!(block.is_empty());
        assert_eq!(block.bytes, 0);
        assert_eq!(block.spare.len(), 4);

        block
            .push(&DynamicRow::new(&row, &columns), &native, size)
            .unwrap();
        assert_eq!(block.rows.len(), 1);
        assert_eq!(block.rows[0], vec![3, b'a', b'b', b'c']);
        assert_eq!(block.bytes, 4);
    }

    /// A row the encoder rejects must not leave a half-written row behind.
    #[cfg(feature = "tcp")]
    #[test]
    fn a_rejected_row_leaves_the_block_unchanged() {
        let columns = [ColumnDef::new("a", "UInt8"), ColumnDef::new("b", "UInt8")];
        let native = native_of(&[("a", "UInt8"), ("b", "UInt8")]);
        let size = NativeBound::of(&native);
        let good = json!({"a": 1, "b": 2}).as_object().unwrap().clone();
        let bad = json!({"a": 1, "b": 300}).as_object().unwrap().clone();

        let mut block = RowBlock::default();
        block
            .push(&DynamicRow::new(&good, &columns), &native, size)
            .unwrap();
        assert!(
            block
                .push(&DynamicRow::new(&bad, &columns), &native, size)
                .is_err()
        );

        assert_eq!(block.rows.len(), 1);
        assert_eq!(block.bytes, 2);
        assert_eq!(block.rows[0], vec![1, 2]);
    }
}
