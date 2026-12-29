//! TCP-side dispatch helpers: acquire a connection from the pool,
//! run a query / streaming SELECT / INSERT session, and poison the
//! handle on failure so the pool's recycle path drops the broken
//! connection.
//!
//! These are the glue between the public [`crate::tcp::TcpClient`]
//! surface and the connection-actor primitives. Cancel-on-drop,
//! full-duplex Exception detection and Cancel-plus-drain on
//! receiver-drop all live inside [`crate::tcp::connection_actor`]; this
//! module only routes pooled handles into it.

use std::sync::Arc;
use std::time::Duration;

use deadpool::managed::Object;

use crate::error::{Error, Result};
use crate::tcp::connection_actor::ConnectionHandle;
use crate::tcp::cursor::TcpRawCursor;
use crate::tcp::pool::{NativePool, TcpConnectionManager};
use crate::tcp::retry::{RetryPolicy, map_pool_error, run_with_retry};

/// Default rows per Native block on the TCP insert path. Matches
/// ClickHouse server's `max_insert_block_size` default; keeps the
/// merge pipeline's batching cadence aligned and avoids the tiny-
/// block merge churn that smaller batches would trigger.
pub const DEFAULT_TCP_INSERT_BLOCK_ROWS: u64 = 1_000_000;

/// Acquire a connection and run a query that does not stream rows
/// (DDL, `SET`, `INSERT ... VALUES`, etc.). Poisons the handle on
/// error so the pool's recycle path drops it on return.
///
/// `query_id` is forwarded into `ClientInfo.initial_query_id` so the
/// server's `system.query_log.initial_query_id` matches what the
/// caller uses for tracing and for `KILL QUERY WHERE query_id = ?`.
///
/// # Retry safety
///
/// `ExecuteQuery` covers arbitrary statements, many of which are NOT
/// safe to replay (a non-idempotent `INSERT ... VALUES`, a mutation).
/// Auto-retry is therefore OPT-IN: it is enabled only when the caller
/// asserts idempotency. When `idempotent` is `false` this runs a single
/// acquire pass regardless of `retry` -- endpoint failover still happens
/// inside the pool manager's `create`, but no statement is replayed.
///
/// # Errors
///
/// A pool-acquire failure, [`Error::ServerException`] if the server
/// rejected the statement, or a transport error.
pub async fn execute_query_via_pool(
    pool: &Arc<NativePool>,
    query_id: &str,
    query: &str,
    settings: &[(String, String)],
    params: &[(String, String)],
    retry: Option<RetryPolicy>,
    idempotent: bool,
) -> Result<()> {
    // Only the idempotent path consults `retry`; a non-idempotent
    // statement gets exactly one pass (no replay) by passing `None`.
    let effective = if idempotent { retry } else { None };
    run_with_retry(pool, effective, |conn| async move {
        let result = conn
            .execute_query(
                query_id.to_string(),
                query.to_string(),
                settings.to_vec(),
                params.to_vec(),
            )
            .await;
        if let Err(ref e) = result {
            poison_unless_server_rejected(&conn, e);
        }
        result
    })
    .await
}

/// Acquire a connection and stream a statement's rows.
///
/// Returns a [`TcpRawCursor`] that yields decoded blocks until the
/// server emits `EndOfStream`. The cursor holds the pool's
/// `Object<TcpConnectionManager>` for its whole life: releasing the slot
/// at dispatch time would let the next `pool.get()` hand out a connection
/// that is still streaming. Dropping the cursor drops both the receiver
/// -- which trips the actor's `results.closed()` watch and triggers
/// protocol Cancel + drain -- and the slot, which recycles the
/// connection.
///
/// # Retry safety
///
/// `query` can write, as an `INSERT ... SELECT` does, so `retry` covers only
/// what fails before any of it leaves the client: taking a connection, and a
/// connection found closed. A failure while it is being sent surfaces, because
/// the server may have run the statement, and so does any later one from
/// `next_block()`.
///
/// # Errors
///
/// A pool-acquire failure, or any error from issuing the query. After one from
/// sending it the statement may have run.
pub async fn execute_stream_via_pool(
    pool: &Arc<NativePool>,
    query_id: &str,
    query: &str,
    settings: &[(String, String)],
    params: &[(String, String)],
    retry: Option<RetryPolicy>,
) -> Result<TcpRawCursor> {
    // `op` is `Fn` (re-run per attempt), so clone the owned inputs
    // inside the closure rather than moving them out once.
    run_with_retry(pool, retry, |conn| {
        let query_id = query_id.to_string();
        let query = query.to_string();
        let settings = settings.to_vec();
        let params = params.to_vec();
        async move {
            match conn
                .execute_stream_cursor(query_id, query, settings, params)
                .await
            {
                Ok(mut cursor) => {
                    cursor.hold_pool_slot(conn);
                    Ok(Ok(cursor))
                }
                // The connection refused the command without writing it.
                Err(e @ Error::Transient(_)) => Err(e),
                Err(e) => {
                    poison_unless_server_rejected(&conn, &e);
                    Ok(Err(e))
                }
            }
        }
    })
    .await?
}

/// Poison `conn` unless the server merely rejected the statement.
///
/// A rejected query, or an INSERT rejected before its schema block, leaves
/// the socket usable. A failed finish is not one of these: the actor poisons
/// on it.
fn poison_unless_server_rejected(conn: &ConnectionHandle, e: &Error) {
    if !matches!(e, Error::ServerException { .. }) {
        conn.poison();
    }
}

/// Pool-acquired INSERT session.
///
/// Holds the pooled [`deadpool::managed::Object`] for the whole session
/// so the actor keeps the socket exclusive across
/// `BeginInsert` -> N x `SendInsertBlock` -> `FinishInsert`. A session
/// dropped without [`Self::finish`] or [`Self::abort`] leaves the actor in
/// `InsertActive`, so [`Drop`] poisons the connection: the pool's recycle
/// path then refuses it and opens a fresh one, and the leak costs one
/// connection instead of wedging the slot for every later borrower.
#[non_exhaustive]
pub struct TcpInsertSession {
    handle: Object<TcpConnectionManager>,
    /// Set by [`Self::finish`] and [`Self::abort`]; while it is false the
    /// actor is still mid-INSERT and [`Drop`] must poison the connection.
    settled: bool,
    /// Column metadata the server echoed in its schema block.
    /// Forwarded so callers can reconcile against their declared schema
    /// if needed.
    pub server_columns: Vec<(String, String)>,
    /// Negotiated server protocol revision from the handshake. The Native
    /// encoder uses THIS (not a hardcoded constant) so the per-column
    /// custom_serialization flag presence matches what the server expects
    /// for its revision -- a server below the custom-serialization revision
    /// must NOT receive the flag.
    pub server_revision: u64,
}

impl TcpInsertSession {
    /// Send one Native block. `column_bytes` is the pre-encoded
    /// payload from [`crate::native::encode_columns`]; the actor is
    /// purely a transport.
    ///
    /// Dropping the returned future before it answers, as a timeout around it
    /// does, makes [`Self::finish`] fail, because this block may be missing.
    ///
    /// # Errors
    ///
    /// [`Error::Custom`] if the block is over the 512 MiB cap, which sends
    /// nothing and leaves the session open for a smaller one,
    /// [`Error::ServerException`] if the server rejected an earlier block
    /// (full-duplex detection), [`Error::TimedOut`] past the read timeout, or
    /// an I/O error. After the last two the rows sent so far may be stored,
    /// this block's included.
    pub async fn send_block(
        &self,
        column_bytes: Vec<u8>,
        num_columns: u64,
        num_rows: u64,
    ) -> Result<()> {
        // The connection poisons itself where the failure broke it.
        self.handle
            .send_insert_block(column_bytes, num_columns, num_rows)
            .await
    }

    /// Terminate the INSERT session and drain response packets to
    /// EndOfStream. The connection goes back to the pool when the server
    /// took the rows, and closes on any error or when the future is dropped.
    ///
    /// # Errors
    ///
    /// [`Error::ServerException`] if the server rejected the INSERT on
    /// commit, [`Error::TimedOut`] if it did not take the end of the rows
    /// within the read timeout, or an I/O error, which a server that has not
    /// answered 30 s later is too.
    ///
    /// After any error but a server exception the outcome is unknown: the
    /// server may have stored every row and its answer never arrived. Under
    /// the codes 319 and 416 the server doesn't know either. Such an
    /// error can be [retriable][Error::is_retriable], and sending the rows
    /// again can store them twice. Where that matters, set
    /// `insert_deduplication_token` on a table that deduplicates inserts.
    pub async fn finish(self) -> Result<()> {
        self.finish_within(None).await
    }

    /// [`Self::finish`] with `limit` on the whole of it, past which it fails
    /// with [`Error::TimedOut`].
    pub(crate) async fn finish_within(mut self, limit: Option<Duration>) -> Result<()> {
        let result = self.handle.finish_insert_within(limit).await;
        // The actor is out of the INSERT whatever the outcome, and has
        // poisoned the connection itself on a failure.
        self.settled = true;
        result
    }

    /// Poison the connection and drop the session. The pool's recycle
    /// path will refuse the handle and `Manager::create` opens a new
    /// one for the next caller.
    pub fn abort(mut self) {
        self.handle.poison();
        self.settled = true;
    }
}

impl Drop for TcpInsertSession {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        // Nothing else leaves `InsertActive`, so the poison refuses the
        // connection without waiting on `settle`.
        self.handle.poison();
        tracing::warn!(
            target: "clickhouse::tcp",
            "insert session dropped without finish() or abort(); the connection was poisoned"
        );
    }
}

/// Acquire a connection and open an INSERT session against `table`
/// using the supplied SQL.
///
/// `sql` is the full INSERT statement, typically
/// `"INSERT INTO <table> (...) FORMAT Native"`. The actor sends the
/// Query packet, drains protocol chatter until the server's schema
/// block, and replies with the `(name, type_name)` column pairs the
/// schema block carried.
///
/// # Errors
///
/// A pool-acquire failure, [`Error::ServerException`] if the server
/// rejected the INSERT before its schema block, or an I/O error.
pub async fn insert_native_via_pool(
    pool: &Arc<NativePool>,
    query_id: &str,
    sql: &str,
    settings: &[(String, String)],
) -> Result<TcpInsertSession> {
    let conn = pool.get().await.map_err(map_pool_error)?;
    open_insert(conn, query_id, sql, settings.to_vec()).await
}

/// [`insert_native_via_pool`] on a connection the caller holds.
pub(crate) async fn open_insert(
    conn: Object<TcpConnectionManager>,
    query_id: &str,
    sql: &str,
    settings: Vec<(String, String)>,
) -> Result<TcpInsertSession> {
    let server_columns = match conn
        .begin_insert(query_id.to_string(), sql.to_string(), settings, Vec::new())
        .await
    {
        Ok(cols) => cols,
        Err(e) => {
            poison_unless_server_rejected(&conn, &e);
            return Err(e);
        }
    };
    // Capture the negotiated revision before `conn` is moved into the
    // session, so the encoder can match the server's framing exactly.
    let server_revision = conn.server_hello().revision;
    Ok(TcpInsertSession {
        handle: conn,
        settled: false,
        server_columns,
        server_revision,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    use crate::native::io::{ClickHouseRead, ClickHouseWrite};
    use crate::tcp::handshake::HandshakeConfig;
    use crate::tcp::mock::{
        read_to_empty_block, serve_one_handshake, write_exception, write_schema_block,
        write_uint64_payload_block,
    };
    use crate::tcp::pool::{ConnectKindConfig, PoolConfig, build_pool};
    use crate::tcp::protocol::{ClientPacketId, ServerPacketId};
    use crate::tcp::retry::is_retriable_transport;

    /// Build a one-connection pool against `addr`.
    fn pool_of(addr: String, max_size: usize) -> Arc<NativePool> {
        pool_with(
            addr,
            PoolConfig {
                max_size,
                ..PoolConfig::default()
            },
        )
    }

    fn pool_with(addr: String, config: PoolConfig) -> Arc<NativePool> {
        Arc::new(
            build_pool(
                vec![addr],
                ConnectKindConfig::Plain,
                HandshakeConfig::default(),
                config,
                #[cfg(feature = "tls")]
                crate::tls::TlsConfigSource::default(),
            )
            .expect("test pool builds"),
        )
    }

    /// A rejected statement leaves the socket in a known-good state, so
    /// poisoning on it would throw away a healthy connection per failed
    /// query and force a reconnect the server never asked for.
    #[tokio::test]
    async fn execute_query_server_exception_does_not_poison_the_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            serve_one_handshake(&mut sock).await;
            write_exception(&mut sock, 60, "no such table").await;
            // Returned open, so the connection stays usable.
            sock
        });

        let pool = pool_of(addr, 1);
        let err = execute_query_via_pool(&pool, "q", "SELECT 1", &[], &[], None, false)
            .await
            .expect_err("the server rejected the statement");
        assert!(matches!(err, Error::ServerException { code: 60, .. }));

        // The slot was returned, and recycle kept it: a second acquire
        // finds the same live connection rather than opening another.
        let conn = pool.get().await.expect("acquire after a rejection");
        assert!(
            conn.is_alive(),
            "a server rejection must not poison the connection"
        );

        drop(conn);
        let _sock = server.await.unwrap();
    }

    /// `map_pool_error` must not stringify a backend failure: the retry
    /// classifier reads the typed variant, and a refused connect that
    /// arrives as `Custom` would be treated as terminal.
    #[tokio::test]
    async fn insert_native_pool_error_stays_typed() {
        let (_held, refusing) = crate::tcp::mock::refusing();
        let refusing = refusing.to_string();

        let pool = pool_of(refusing, 1);
        // let-else, not `expect_err`: `TcpInsertSession` is not `Debug`.
        let Err(err) = insert_native_via_pool(&pool, "q", "INSERT INTO t FORMAT Native", &[]).await
        else {
            panic!("every endpoint refuses; the insert must not open")
        };
        assert!(
            !matches!(err, Error::Custom(_)),
            "a backend failure must stay typed, got {err:?}"
        );
        assert!(
            is_retriable_transport(&err),
            "a refused connect must classify as retriable, got {err:?}"
        );
    }

    /// A statement its caller left unfinished must not reach the next borrower,
    /// however it was left: the pool connects again.
    #[tokio::test]
    async fn an_unfinished_statement_s_connection_is_not_handed_out() {
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum Left {
            SessionDropped,
            SessionAborted,
            FinishRefused,
            HandleDroppedMidInsert,
            /// The server never answers its Cancel.
            StatementDropped,
        }
        let sql = "INSERT INTO t FORMAT Native";
        for left in [
            Left::SessionDropped,
            Left::SessionAborted,
            Left::FinishRefused,
            Left::HandleDroppedMidInsert,
            Left::StatementDropped,
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let server = tokio::spawn(async move {
                let (mut first, _) = listener.accept().await.unwrap();
                serve_one_handshake(&mut first).await;
                if left != Left::StatementDropped {
                    write_schema_block(&mut first, &[("n", "UInt64")]).await;
                }
                if left == Left::FinishRefused {
                    // The refusal answers the end of the rows, not the Query.
                    read_to_empty_block(&mut first).await;
                    read_to_empty_block(&mut first).await;
                    write_exception(&mut first, 469, "constraint violated").await;
                }

                let (mut fresh, _) = listener.accept().await.unwrap();
                serve_one_handshake(&mut fresh).await;
                assert_eq!(
                    fresh.read_var_uint().await.unwrap(),
                    ClientPacketId::Ping as u64
                );
                fresh
                    .write_var_uint(ServerPacketId::Pong as u64)
                    .await
                    .unwrap();
                fresh.flush().await.unwrap();
                (first, fresh)
            });
            let pool = pool_with(
                addr,
                PoolConfig {
                    max_size: 1,
                    recycle_timeout: Some(Duration::from_millis(200)),
                    ..PoolConfig::default()
                },
            );

            let conn = pool.get().await.expect("the first connection");
            match left {
                Left::HandleDroppedMidInsert => {
                    conn.begin_insert("q".into(), sql.into(), Vec::new(), Vec::new())
                        .await
                        .expect("the INSERT opens");
                    drop(conn);
                }
                Left::StatementDropped => {
                    let select = "INSERT INTO t SELECT sleep(3)".to_string();
                    tokio::select! {
                        biased;
                        done = conn.execute_query("q".into(), select, Vec::new(), Vec::new()) => {
                            panic!("no answer was sent: {done:?}")
                        }
                        () = std::future::ready(()) => {}
                    }
                    drop(conn);
                }
                _ => {
                    let session = open_insert(conn, "q", sql, Vec::new())
                        .await
                        .expect("the insert session opens");
                    match left {
                        Left::SessionAborted => session.abort(),
                        Left::FinishRefused => {
                            // `settle` refuses it too, so ask the handle itself.
                            let spent = ConnectionHandle::clone(&session.handle);
                            session.finish().await.expect_err("a refused INSERT");
                            assert!(!spent.is_alive(), "a refused finish poisons");
                        }
                        _ => drop(session),
                    }
                }
            }

            let next = async {
                let conn = pool.get().await.expect("a second connection");
                conn.ping().await
            };
            tokio::time::timeout(Duration::from_secs(10), next)
                .await
                .unwrap_or_else(|_| panic!("{left:?}: the next borrower hangs"))
                .unwrap_or_else(|e| panic!("{left:?}: {e}"));
            let _socks = server.await.unwrap();
        }
    }

    /// Dropping the pooled object a cursor came from doesn't cut its stream,
    /// and the next borrower gets a connection of its own.
    #[tokio::test]
    async fn a_stream_outlives_the_pooled_object_that_started_it() {
        const SHORT: Duration = Duration::from_millis(50);
        // The last connection is over age, which closes one with no cursor.
        for (recycle_timeout, max_lifetime) in [
            (Some(SHORT), None),
            (None, None),
            (Some(SHORT), Some(Duration::ZERO)),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let (go_on, wait) = tokio::sync::oneshot::channel();
            let server = tokio::spawn(async move {
                let (mut streaming, _) = listener.accept().await.unwrap();
                serve_one_handshake(&mut streaming).await;
                write_schema_block(&mut streaming, &[("n", "UInt64")]).await;
                let (mut fresh, _) = listener.accept().await.unwrap();
                serve_one_handshake(&mut fresh).await;

                wait.await.unwrap();
                write_uint64_payload_block(&mut streaming, &[1, 2, 3]).await;
                streaming
                    .write_var_uint(ServerPacketId::EndOfStream as u64)
                    .await
                    .unwrap();
                streaming.flush().await.unwrap();
                // Closed by the client once the stream is over.
                let mut rest = Vec::new();
                tokio::io::AsyncReadExt::read_to_end(&mut streaming, &mut rest)
                    .await
                    .unwrap();
                fresh
            });
            let pool = pool_with(
                addr,
                PoolConfig {
                    max_size: 1,
                    recycle_timeout,
                    max_lifetime,
                    ..PoolConfig::default()
                },
            );

            let conn = pool.get().await.expect("the first connection");
            let mut cursor = conn
                .execute_stream_cursor("q".into(), "SELECT n".into(), Vec::new(), Vec::new())
                .await
                .expect("the stream opens");
            drop(conn);
            let next = tokio::time::timeout(Duration::from_secs(10), pool.get())
                .await
                .expect("the next borrower doesn't wait for the stream")
                .expect("a second connection");
            assert!(next.is_alive());
            tokio::time::sleep(SHORT * 2).await;
            go_on.send(()).unwrap();

            let mut rows = 0;
            while let Some(block) = cursor.next_block().await.expect("the stream runs on") {
                rows += block.num_rows;
            }
            assert_eq!(rows, 3);
            tokio::time::timeout(Duration::from_secs(10), server)
                .await
                .expect("the finished stream's connection closes")
                .unwrap();
        }
    }

    /// A pooled connection the server closed while it sat idle is only
    /// discovered by the reader. If that does not poison the handle, the next
    /// acquire hands out a dead socket and the caller's first command fails.
    #[tokio::test]
    async fn a_connection_the_server_closed_while_idle_is_not_handed_out() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            let (mut first, _) = listener.accept().await.unwrap();
            serve_one_handshake(&mut first).await;
            drop(first);

            let (mut fresh, _) = listener.accept().await.unwrap();
            serve_one_handshake(&mut fresh).await;
            assert_eq!(
                fresh.read_var_uint().await.unwrap(),
                ClientPacketId::Ping as u64
            );
            fresh
                .write_var_uint(ServerPacketId::Pong as u64)
                .await
                .unwrap();
            fresh.flush().await.unwrap();
            fresh
        });

        let pool = pool_of(addr, 1);
        let idle = pool.get().await.expect("first connection");
        tokio::time::timeout(Duration::from_secs(2), async {
            while idle.is_alive() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the reader must poison a connection the server closed");
        drop(idle);

        let conn = pool.get().await.expect("acquire after the server closed");
        conn.ping()
            .await
            .expect("the pool must reconnect rather than reuse the closed socket");

        drop(conn);
        let _sock = server.await.unwrap();
    }

    /// A streamed statement can write, so once some of it has left the client a
    /// failure surfaces instead of sending it a second time. One that fails
    /// before that is tried again.
    #[tokio::test]
    async fn a_stream_is_sent_once_and_replayed_only_unsent() {
        let policy = RetryPolicy {
            max_attempts: 3,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(1),
        };
        // (case, statement bytes, connections dropped before their handshake,
        // connections the client opens, opens)
        for (case, bytes, dropped, opened, opens) in [
            ("cut off part-way", 64 << 20, 0, 1, false),
            ("never sent", 16, 1, 2, true),
        ] {
            let listener = Arc::new(TcpListener::bind("127.0.0.1:0").await.unwrap());
            let addr = listener.local_addr().unwrap().to_string();
            let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let count = Arc::clone(&accepted);
            let server = tokio::spawn(async move {
                let mut held = Vec::new();
                loop {
                    let (mut sock, _) = listener.accept().await.unwrap();
                    if count.fetch_add(1, std::sync::atomic::Ordering::SeqCst) >= dropped {
                        serve_one_handshake(&mut sock).await;
                        // Reads no more, so a long statement stops part-way.
                        held.push(sock);
                    }
                }
            });
            let pool = pool_with(
                addr,
                PoolConfig {
                    max_size: 1,
                    read_timeout: Some(Duration::from_millis(500)),
                    ..PoolConfig::default()
                },
            );
            let sql = "x".repeat(bytes);
            let outcome = execute_stream_via_pool(&pool, "q", &sql, &[], &[], Some(policy)).await;
            assert_eq!(outcome.is_ok(), opens, "{case}: {:?}", outcome.err());
            assert_eq!(
                accepted.load(std::sync::atomic::Ordering::SeqCst),
                opened,
                "{case}"
            );
            server.abort();
        }
    }

    /// Releasing the slot at dispatch time would let the next `get()`
    /// hand out a connection that is still streaming, and the two
    /// callers would interleave on one socket.
    #[tokio::test]
    async fn streaming_select_holds_its_pool_slot_until_the_cursor_drops() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            serve_one_handshake(&mut sock).await;
            write_schema_block(&mut sock, &[("n", "UInt64")]).await;
            write_uint64_payload_block(&mut sock, &[1, 2, 3]).await;
            sock.write_var_uint(ServerPacketId::EndOfStream as u64)
                .await
                .unwrap();
            sock.flush().await.unwrap();
            sock
        });

        let pool = pool_of(addr, 1);
        let cursor = execute_stream_via_pool(&pool, "q", "SELECT number AS n", &[], &[], None)
            .await
            .expect("stream opens");

        // The only slot is taken while the cursor lives.
        let no_wait = deadpool::managed::Timeouts::wait_millis(0);
        assert!(
            pool.timeout_get(&no_wait).await.is_err(),
            "the cursor must hold its pool slot for its whole life"
        );

        drop(cursor);

        // Dropping it returns the slot.
        let freed = pool.timeout_get(&no_wait).await;
        assert!(freed.is_ok(), "the slot must free once the cursor drops");

        let _sock = server.await.unwrap();
    }
}
