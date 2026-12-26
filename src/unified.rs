// Project:   dfe-clickhouse
// File:      src/unified.rs
// Purpose:   One client dispatching over HTTP and TCP transports
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One client over both transports. Reads land in [`Columns`] whichever
//! transport answered.
//!
//! Both arms decode with this crate's own Native codec, so a type reads the
//! same way on either -- `JSON`, `Variant` and `Dynamic` included, which
//! upstream's Native reader rejects on the declared type name. The HTTP arm
//! gets there by asking the server for the same wire shape the TCP handshake
//! negotiates; see [`UnifiedClient::fetch_columns`].

use std::pin::Pin;
use std::task::{Context, Poll, ready};

use clickhouse::Client;
use tokio::io::{AsyncBufRead, AsyncRead, ReadBuf};

use crate::error::Result;
use crate::native::decode::{decode_block, read_block_info_after};
use crate::native::io::ClickHouseRead;
use crate::native::{BlockKind, DecodedBlock, FromColumn};
use crate::tcp::TcpClient;
use crate::tcp::protocol::DBMS_TCP_PROTOCOL_VERSION;

/// Sent on the HTTP arm to match the [`TcpClient`] default.
const JSON_AS_STRING: &str = "output_format_native_write_json_as_string";

/// URL parameter, not a setting: `HTTPHandler.cpp:318-321` reads it off the
/// query string and calls `setClientProtocolVersion`, which is what makes
/// `NativeWriter` emit block info, the per-column custom-serialization flag
/// and the V2 JSON/Dynamic serialisation (`NativeWriter.cpp:81-90,:100,:125`).
/// Left unset the server writes revision 0 -- a different wire shape from the
/// one the TCP transport negotiates, and one this decoder does not read.
const CLIENT_PROTOCOL_VERSION: &str = "client_protocol_version";

/// Which wire protocol a [`UnifiedClient`] answers on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Transport {
    /// Upstream's HTTP client.
    Http,
    /// This crate's native TCP client.
    Tcp,
}

/// A ClickHouse client over either transport, cloned as cheaply as the inner
/// client. Configure that inner client with its own builder.
#[derive(Clone)]
#[non_exhaustive]
pub enum UnifiedClient {
    /// Speaks HTTP through upstream's client.
    Http(Client),
    /// Speaks the native protocol through this crate's pooled TCP client.
    Tcp(TcpClient),
}

impl UnifiedClient {
    /// Which transport this client answers on.
    #[must_use]
    pub fn transport(&self) -> Transport {
        match self {
            Self::Http(_) => Transport::Http,
            Self::Tcp(_) => Transport::Tcp,
        }
    }

    /// The inner HTTP client, for the operations only HTTP has -- notably
    /// `insert_formatted_with`, since the native protocol accepts no format
    /// but Native. `None` on the TCP arm.
    #[must_use]
    pub fn as_http(&self) -> Option<&Client> {
        match self {
            Self::Http(client) => Some(client),
            Self::Tcp(_) => None,
        }
    }

    /// The inner TCP client, for the operations only the native protocol has.
    /// `None` on the HTTP arm.
    #[must_use]
    pub fn as_tcp(&self) -> Option<&TcpClient> {
        match self {
            Self::Tcp(client) => Some(client),
            Self::Http(_) => None,
        }
    }

    /// Run a statement that returns no rows. `sql` goes over the wire verbatim
    /// -- no `?` binding, no `?fields`.
    ///
    /// # Errors
    ///
    /// Whatever the transport returns: a connection failure, or the server's
    /// own rejection of the statement.
    pub async fn execute(&self, sql: &str) -> Result<()> {
        match self {
            Self::Http(client) => Ok(client.query_raw(sql).execute().await?),
            Self::Tcp(client) => client.query(sql).execute().await,
        }
    }

    /// Round-trip the server.
    ///
    /// # Errors
    ///
    /// A transport failure, or a credential the server rejects.
    pub async fn ping(&self) -> Result<()> {
        match self {
            // HTTP has no ping frame.
            Self::Http(client) => Ok(client.query_raw("SELECT 1").execute().await?),
            Self::Tcp(client) => client.ping().await,
        }
    }

    /// Run `sql` -- verbatim, as for [`Self::execute`] -- and collect the whole
    /// result set column-wise.
    ///
    /// # Errors
    ///
    /// A server rejection, or a column the block decoder does not carry.
    pub async fn fetch_columns(&self, sql: &str) -> Result<Columns> {
        let blocks = match self {
            Self::Http(client) => {
                let cursor = client
                    .query_raw(sql)
                    .with_setting(JSON_AS_STRING, "1")
                    .with_setting(
                        CLIENT_PROTOCOL_VERSION,
                        DBMS_TCP_PROTOCOL_VERSION.to_string(),
                    )
                    .fetch_bytes("Native")?;
                decode_native_stream(HttpBody(cursor)).await?
            }
            Self::Tcp(client) => client.query(sql).fetch_blocks().await?,
        };
        Ok(Columns { blocks })
    }

    /// Open a dynamic insert. The first write takes the schema from `cache`, else
    /// reads `system.columns` within
    /// [`InsertTimeouts::send`][crate::dynamic::InsertTimeouts::send].
    ///
    /// # Errors
    ///
    /// None. Nothing is read or connected before the first write.
    #[cfg(feature = "dynamic")]
    #[cfg_attr(docsrs, doc(cfg(feature = "dynamic")))]
    // Every caller awaits it.
    #[allow(clippy::unused_async, clippy::unused_async_trait_impl)]
    pub async fn dynamic_insert(
        &self,
        database: &str,
        table: &str,
        cache: std::sync::Arc<crate::dynamic::DynamicSchemaCache>,
    ) -> Result<crate::dynamic::DynamicInsert> {
        use crate::dynamic::DynamicInsert;

        Ok(match self {
            Self::Http(client) => DynamicInsert::http(client.clone(), database, table, cache),
            Self::Tcp(client) => {
                // Built before the clone, which shares only a pool that exists.
                client.pool();
                DynamicInsert::tcp_cached(client.clone(), database, table, cache)
            }
        })
    }
}

/// A whole result set, column-oriented. Blocks are held as the server sent
/// them and flattened on read.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Columns {
    blocks: Vec<DecodedBlock>,
}

impl Columns {
    /// Every value of column `name`, in server order, across every result
    /// block. `WITH TOTALS` and `extremes` rows are left out, and stay in
    /// [`Self::blocks`] under their [`BlockKind`].
    ///
    /// Over HTTP the Native format frames those rows as ordinary blocks, so
    /// only the TCP arm can leave them out.
    ///
    /// # Errors
    ///
    /// [`crate::Error::SchemaMismatch`] if a block that declares columns does
    /// not declare `name`, or if the column does not read as `T`.
    pub fn get<T: FromColumn>(&self, name: &str) -> Result<Vec<T>> {
        let mut values = Vec::with_capacity(self.rows());
        for block in self.result_blocks() {
            values.extend(block.column_as::<T>(name)?);
        }
        Ok(values)
    }

    /// Result rows across every block; schema-only and empty blocks count
    /// nothing, and neither do totals or extremes.
    ///
    /// A block's declared count is saturated into `usize`, which only bites on
    /// a 32-bit target that could not have held the block anyway.
    #[must_use]
    pub fn rows(&self) -> usize {
        self.result_blocks()
            .map(|b| usize::try_from(b.num_rows).unwrap_or(usize::MAX))
            .sum()
    }

    fn result_blocks(&self) -> impl Iterator<Item = &DecodedBlock> {
        self.blocks.iter().filter(|b| b.kind == BlockKind::Data)
    }

    /// Whether the result set carries no rows.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rows() == 0
    }

    /// The blocks as the server sent them.
    ///
    /// [`Self::get`] flattens these, which is what most callers want. Reach
    /// for the blocks when the split itself matters -- a column type
    /// [`FromColumn`] has no route for, or per-block accounting.
    #[must_use]
    pub fn blocks(&self) -> &[DecodedBlock] {
        &self.blocks
    }
}

/// An HTTP body read through its buffered side alone.
///
/// Upstream's `BytesCursor::poll_read` can fill part of the buffer and then
/// return `Pending`, and tokio's integer reads drop what it filled. Its
/// `poll_fill_buf` has no such case.
struct HttpBody<B>(B);

impl<B: AsyncBufRead + Unpin> AsyncRead for HttpBody<B> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let ready = ready!(Pin::new(&mut self.0).poll_fill_buf(cx))?;
        let len = ready.len().min(buf.remaining());
        buf.put_slice(&ready[..len]);
        Pin::new(&mut self.0).consume(len);
        Poll::Ready(Ok(()))
    }
}

/// Decode a `FORMAT Native` body: block info, the column and row counts, then
/// the block, repeated until the stream ends.
///
/// The same [`decode_block`] the TCP transport uses, at the same revision, so
/// a type that reads on one transport reads on the other. There is no
/// terminator in the format -- the body simply stops -- so the end is a read
/// that returns no bytes where the next block's first byte would be.
async fn decode_native_stream<R: ClickHouseRead>(mut r: R) -> Result<Vec<DecodedBlock>> {
    use crate::native::io::read_var_uint_or_eof;

    let mut blocks = Vec::new();
    loop {
        // The block info's first field id doubles as the end probe: the
        // server writes the info section for every block at a non-zero
        // client revision, which is what this reader asks for.
        let Some(field1) = read_var_uint_or_eof(&mut r).await? else {
            return Ok(blocks);
        };
        read_block_info_after(&mut r, field1).await?;

        let num_columns = r.read_var_uint().await?;
        let num_rows = r.read_var_uint().await?;
        blocks.push(decode_block(&mut r, num_columns, num_rows, DBMS_TCP_PROTOCOL_VERSION).await?);
    }
}

#[cfg(test)]
mod tests {
    use clickhouse::test::{Mock, handlers};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::task::JoinHandle;

    use super::*;
    use crate::native::DecodedColumn;
    use crate::native::io::{ClickHouseBytesWrite, ClickHouseRead, ClickHouseWrite};
    use crate::tcp::mock::{serve_one_handshake, write_schema_block, write_string_payload_block};
    use crate::tcp::protocol::ServerPacketId;

    const NAMES: [&str; 3] = ["id", "tag", "doc"];
    const TYPES: [&str; 3] = ["UInt64", "String", "JSON"];

    /// Answer the handshake, then run `script` on the pool's one connection.
    async fn scripted<F, Fut>(script: F) -> (UnifiedClient, JoinHandle<TcpStream>)
    where
        F: FnOnce(TcpStream) -> Fut + Send + 'static,
        Fut: Future<Output = TcpStream> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            serve_one_handshake(&mut sock).await;
            script(sock).await
        });
        (UnifiedClient::Tcp(TcpClient::new(addr)), server)
    }

    async fn serve_two_string_columns(mut sock: TcpStream) -> TcpStream {
        write_schema_block(&mut sock, &[("name", "String"), ("col_type", "String")]).await;
        write_string_payload_block(&mut sock, &[("name", &NAMES), ("col_type", &TYPES)]).await;
        end_of_stream(&mut sock).await;
        sock
    }

    /// Same, plus the zero-column block a real server appends to every result.
    async fn serve_two_string_columns_then_empty(mut sock: TcpStream) -> TcpStream {
        write_schema_block(&mut sock, &[("name", "String"), ("col_type", "String")]).await;
        write_string_payload_block(&mut sock, &[("name", &NAMES), ("col_type", &TYPES)]).await;
        write_schema_block(&mut sock, &[]).await;
        end_of_stream(&mut sock).await;
        sock
    }

    async fn end_of_stream(sock: &mut TcpStream) {
        sock.write_var_uint(ServerPacketId::EndOfStream as u64)
            .await
            .unwrap();
        sock.flush().await.unwrap();
    }

    /// The body a server writes for `FORMAT Native` once the request carries
    /// `client_protocol_version`: block info, the counts, then each column
    /// with its custom-serialization flag. Byte-for-byte what the TCP Data
    /// packet carries after its header, which is the point of the adapter.
    fn native_body() -> Vec<u8> {
        let mut out = Vec::new();
        // Block info: is_overflows, bucket_num, terminator.
        out.put_var_uint(1);
        out.push(0);
        out.put_var_uint(2);
        out.extend_from_slice(&(-1i32).to_le_bytes());
        out.put_var_uint(0);

        out.put_var_uint(2);
        out.put_var_uint(NAMES.len() as u64);
        for (name, values) in [("name", NAMES), ("col_type", TYPES)] {
            out.put_string(name);
            out.put_string("String");
            out.push(0);
            for value in values {
                out.put_string(value);
            }
        }
        out
    }

    /// One RowBinary `u8` per row is one byte, so the body is these bytes.
    fn serve_native_body(mock: &Mock) {
        mock.add(handlers::provide::<u8>(native_body()));
    }

    #[test]
    fn transport_names_the_variant() {
        assert_eq!(
            UnifiedClient::Http(Client::default()).transport(),
            Transport::Http
        );
        assert_eq!(
            UnifiedClient::Tcp(TcpClient::new("127.0.0.1:9000")).transport(),
            Transport::Tcp
        );
    }

    #[tokio::test]
    async fn tcp_execute_runs_a_statement() {
        let (client, server) = scripted(|mut sock: TcpStream| async move {
            end_of_stream(&mut sock).await;
            sock
        })
        .await;

        client
            .execute("CREATE TABLE t (a UInt8) ENGINE = Memory")
            .await
            .expect("the server answered EndOfStream");

        let _sock = server.await.unwrap();
    }

    #[tokio::test]
    async fn tcp_ping_round_trips() {
        let (client, server) = scripted(|mut sock: TcpStream| async move {
            let _ping_packet_id = sock.read_var_uint().await.unwrap();
            sock.write_var_uint(ServerPacketId::Pong as u64)
                .await
                .unwrap();
            sock.flush().await.unwrap();
            sock
        })
        .await;

        client.ping().await.expect("the server answered Pong");

        let _sock = server.await.unwrap();
    }

    #[tokio::test]
    async fn tcp_fetch_columns_reads_by_name() {
        let (client, server) = scripted(serve_two_string_columns).await;

        let columns = client.fetch_columns("SELECT name, col_type").await.unwrap();

        assert_eq!(columns.rows(), 3);
        assert!(!columns.is_empty());
        assert_eq!(columns.get::<String>("name").unwrap(), NAMES);
        assert_eq!(columns.get::<String>("col_type").unwrap(), TYPES);

        let _sock = server.await.unwrap();
    }

    #[tokio::test]
    async fn http_execute_sends_the_sql_verbatim() {
        let mock = Mock::new();
        let recorded = mock.add(handlers::record_ddl());
        let client = UnifiedClient::Http(Client::default().with_url(mock.url()));

        client.execute("SELECT position('a?b', '?')").await.unwrap();

        assert_eq!(recorded.query().await, "SELECT position('a?b', '?')");
    }

    #[tokio::test]
    async fn http_ping_sends_select_1() {
        let mock = Mock::new();
        let recorded = mock.add(handlers::record_ddl());
        let client = UnifiedClient::Http(Client::default().with_url(mock.url()));

        client.ping().await.unwrap();

        assert_eq!(recorded.query().await, "SELECT 1");
    }

    /// The point of the adapter: one Native payload, two transports, one answer.
    #[tokio::test]
    async fn both_transports_read_the_same_payload_identically() {
        let mock = Mock::new();
        serve_native_body(&mock);
        let http = UnifiedClient::Http(Client::default().with_url(mock.url()));
        let (tcp, server) = scripted(serve_two_string_columns).await;

        let over_http = http.fetch_columns("SELECT name, col_type").await.unwrap();
        let over_tcp = tcp.fetch_columns("SELECT name, col_type").await.unwrap();

        assert_eq!(over_http.rows(), over_tcp.rows());
        assert_eq!(
            over_http.get::<String>("name").unwrap(),
            over_tcp.get::<String>("name").unwrap()
        );
        assert_eq!(
            over_http.get::<Vec<u8>>("col_type").unwrap(),
            over_tcp.get::<Vec<u8>>("col_type").unwrap()
        );

        let _sock = server.await.unwrap();
    }

    /// `rows` one-element arrays, so each 8-byte offset is one more than the last.
    fn array_body(rows: u8) -> Vec<u8> {
        let mut out = Vec::new();
        out.put_var_uint(1);
        out.push(0);
        out.put_var_uint(2);
        out.extend_from_slice(&(-1i32).to_le_bytes());
        out.put_var_uint(0);

        out.put_var_uint(1);
        out.put_var_uint(u64::from(rows));
        out.put_string("a");
        out.put_string("Array(UInt8)");
        out.push(0);
        for end in 1..=u64::from(rows) {
            out.extend_from_slice(&end.to_le_bytes());
        }
        out.extend(0..rows);
        out
    }

    /// Answer one request with `body` in 13-byte chunks a pause apart, so most
    /// chunks end inside an 8-byte offset with nothing behind them.
    async fn serve_in_chunks(body: Vec<u8>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            sock.set_nodelay(true).unwrap();
            let mut request = [0; 4096];
            let _ = sock.read(&mut request).await.unwrap();
            sock.write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
                .await
                .unwrap();
            for chunk in body.chunks(13) {
                let mut framed = format!("{:x}\r\n", chunk.len()).into_bytes();
                framed.extend_from_slice(chunk);
                framed.extend_from_slice(b"\r\n");
                sock.write_all(&framed).await.unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            sock.write_all(b"0\r\n\r\n").await.unwrap();
            // Closed with request bytes unread it would reset the connection.
            let _ = sock.read_to_end(&mut Vec::new()).await;
        });
        url
    }

    #[tokio::test]
    async fn an_array_split_across_http_chunks_reads_whole() {
        const ROWS: u8 = 100;
        let url = serve_in_chunks(array_body(ROWS)).await;
        let http = UnifiedClient::Http(Client::default().with_url(url));

        let columns = http.fetch_columns("SELECT a").await.unwrap();

        let [block] = columns.blocks() else {
            panic!("one block, got {}", columns.blocks().len());
        };
        let Some(DecodedColumn::Array { offsets, child }) = block.column("a") else {
            panic!("an Array column, got {:?}", block.column("a"));
        };
        assert_eq!(*offsets, (1..=u64::from(ROWS)).collect::<Vec<_>>());
        let DecodedColumn::UInt8(values) = &**child else {
            panic!("UInt8 elements, got {child:?}");
        };
        assert_eq!(*values, (0..ROWS).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn an_undeclared_column_is_an_error_on_both_transports() {
        let mock = Mock::new();
        serve_native_body(&mock);
        let http = UnifiedClient::Http(Client::default().with_url(mock.url()));
        let (tcp, server) = scripted(serve_two_string_columns).await;

        let over_http = http.fetch_columns("SELECT name, col_type").await.unwrap();
        let over_tcp = tcp.fetch_columns("SELECT name, col_type").await.unwrap();

        assert!(over_http.get::<String>("missing").is_err());
        assert!(over_tcp.get::<String>("missing").is_err());
        assert!(over_http.get::<u64>("name").is_err());
        assert!(over_tcp.get::<u64>("name").is_err());

        let _sock = server.await.unwrap();
    }

    #[tokio::test]
    async fn a_trailing_empty_block_reads_as_no_values() {
        let (client, server) = scripted(serve_two_string_columns_then_empty).await;

        let columns = client.fetch_columns("SELECT name, col_type").await.unwrap();

        assert_eq!(columns.rows(), 3);
        assert_eq!(columns.get::<String>("name").unwrap(), NAMES);

        let _sock = server.await.unwrap();
    }

    /// The server splits a result set into blocks of its own choosing, so a
    /// read has to concatenate them in the order they arrived.
    #[tokio::test]
    async fn get_flattens_values_across_blocks_in_server_order() {
        let (client, server) = scripted(|mut sock: TcpStream| async move {
            write_schema_block(&mut sock, &[("name", "String")]).await;
            write_string_payload_block(&mut sock, &[("name", &["a", "b"])]).await;
            write_string_payload_block(&mut sock, &[("name", &["c"])]).await;
            write_string_payload_block(&mut sock, &[("name", &["d", "e"])]).await;
            end_of_stream(&mut sock).await;
            sock
        })
        .await;

        let columns = client.fetch_columns("SELECT name").await.unwrap();

        assert_eq!(columns.rows(), 5);
        assert_eq!(
            columns.get::<String>("name").unwrap(),
            ["a", "b", "c", "d", "e"]
        );

        let _sock = server.await.unwrap();
    }

    /// A server rejection over HTTP reaches the caller with its code, from
    /// whichever call it answers.
    #[tokio::test]
    async fn every_http_call_surfaces_a_server_rejection() {
        let mock = Mock::new();
        let client = UnifiedClient::Http(Client::default().with_url(mock.url()));

        // SYNTAX_ERROR, then TOO_MANY_SIMULTANEOUS_QUERIES.
        for (code, retriable) in [(62, false), (202, true)] {
            for call in ["ping", "execute", "fetch_columns"] {
                mock.add(handlers::exception(code));
                let outcome = match call {
                    "ping" => client.ping().await,
                    "execute" => client.execute("SYSTEM FLUSH LOGS").await,
                    _ => client.fetch_columns("SELECT 1").await.map(drop),
                };
                let err = outcome.expect_err(call);
                assert_eq!(err.server_code(), Some(i32::from(code)), "{call}: {err:?}");
                assert_eq!(err.is_retriable(), retriable, "{call}: {err:?}");
            }
        }
    }

    /// The transport-specific escape hatches: each arm hands back its own
    /// client and nothing else.
    #[test]
    fn as_http_and_as_tcp_expose_only_their_own_arm() {
        let http = UnifiedClient::Http(Client::default());
        assert!(http.as_http().is_some());
        assert!(http.as_tcp().is_none());

        let tcp = UnifiedClient::Tcp(TcpClient::new("127.0.0.1:9000"));
        assert!(tcp.as_tcp().is_some());
        assert!(tcp.as_http().is_none());
    }

    #[cfg(feature = "dynamic")]
    async fn serve_system_columns(mut sock: TcpStream) -> TcpStream {
        let header = [
            ("name", "String"),
            ("col_type", "String"),
            ("default_kind", "String"),
            ("comment", "String"),
            ("table_comment", "String"),
        ];
        write_schema_block(&mut sock, &header).await;
        write_string_payload_block(
            &mut sock,
            &[
                ("name", &["id", "tag"]),
                ("col_type", &["UInt64", "String"]),
                ("default_kind", &["", "DEFAULT"]),
                ("comment", &["", "the tag"]),
                ("table_comment", &["events", "events"]),
            ],
        )
        .await;
        end_of_stream(&mut sock).await;
        sock
    }

    /// The first write reads the schema over the insert's own transport and
    /// caches it, comments included.
    #[cfg(feature = "dynamic")]
    #[tokio::test]
    async fn a_tcp_insert_reads_its_schema_on_the_first_write() {
        use std::time::Duration;

        use crate::tcp::mock::read_to_empty_block;

        let (client, server) = scripted(|mut sock| async move {
            read_to_empty_block(&mut sock).await;
            let mut sock = serve_system_columns(sock).await;
            read_to_empty_block(&mut sock).await;
            write_schema_block(&mut sock, &[("id", "UInt64")]).await;
            sock
        })
        .await;
        let cache = crate::dynamic::DynamicSchemaCache::new(Duration::from_secs(300));

        let mut insert = client
            .dynamic_insert("dfe", "events", cache.clone())
            .await
            .expect("nothing is read yet");
        assert!(insert.schema().is_none() && cache.get("dfe.events").is_none());

        let row = serde_json::json!({ "id": 1 });
        insert
            .write_map(row.as_object().unwrap())
            .await
            .expect("the mock serves the schema, then the INSERT");
        let schema = insert.schema().expect("read by the write");
        assert_eq!(schema.table, "dfe.events");
        assert_eq!(schema.len(), 2);
        assert_eq!(schema.optional_columns().count(), 1);
        assert_eq!(schema.comment, "events");
        assert_eq!(schema.column("tag").expect("served").comment, "the tag");
        assert!(cache.get("dfe.events").is_some());

        let _sock = server.await.unwrap();
    }

    /// `InsertTimeouts::send` bounds the schema read over TCP, against a server
    /// that never answers it.
    #[cfg(feature = "dynamic")]
    #[tokio::test]
    async fn the_send_bound_covers_a_tcp_schema_read() {
        use std::time::Duration;

        use crate::dynamic::{DynamicError, DynamicSchemaCache, InsertTimeouts};

        let (client, server) = scripted(|sock| async move { sock }).await;
        let cache = DynamicSchemaCache::new(Duration::from_secs(300));
        let bound = Some(Duration::from_millis(250));
        let mut insert = client
            .dynamic_insert("dfe", "events", cache)
            .await
            .unwrap()
            .with_timeouts(InsertTimeouts::new(bound, None));
        let row = serde_json::json!({ "id": 1 });
        let write = insert.write_map(row.as_object().unwrap());
        let err = tokio::time::timeout(Duration::from_secs(30), write)
            .await
            .expect("the bound ends it")
            .expect_err("nothing answers");
        assert!(
            matches!(err, DynamicError::SchemaFetch { .. }) && err.is_timed_out(),
            "{err:?}"
        );
        server.abort();
    }
}
