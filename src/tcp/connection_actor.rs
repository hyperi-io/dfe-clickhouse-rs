//! Background-task socket-state owner for ClickHouse TCP connections.
//!
//! Built on the generic `crate::worker::CommandWorker` primitive. The
//! actor owns the writer half of a [`MaybeTlsStream`]; an independent
//! reader sub-task owns the read half and forwards every decoded server
//! packet through a bounded mpsc channel, so the read loop keeps running
//! while a write command is in flight.
//!
//! # Why an actor instead of borrowed I/O
//!
//! Holding `&mut Connection` across the two halves for the duration of a
//! query is structurally cancellation-unsafe: any `tokio::select!`,
//! `tokio::time::timeout` or caller disconnect that drops the future
//! mid-`read_packet()` leaves the socket in an unknown state, and the
//! only recovery is tearing the connection down. Owning the I/O inside a
//! long-lived task means a dropped caller future never disturbs the
//! wire; the actor observes the reply channel closing and reacts at
//! protocol level (Cancel packet, bounded drain, return to pool).
//!
//! It also gives:
//!
//! 1. Protocol-level Cancel during an in-flight query -- the writer is
//!    free to send it because no caller holds it.
//! 2. Full-duplex Exception detection during INSERT -- the reader
//!    sub-task surfaces a server-side rejection before the next block
//!    goes on the wire.
//!
//! # Internal layout
//!
//! ```text
//!     callers                  ConnectionActor
//!   (ConnectionHandle           (CommandWorker)            reader_task
//!    .ping().await)                                       (independent)
//!         |                          |                          |
//!         v                          |                          |
//!   WorkerHandle<Cmd>                |                          |
//!         |                          |                          |
//!         v                          |                          |
//!     mpsc::channel ----------> handle(Cmd) ----------> writer half ----> socket
//!                                    ^                                    |
//!                                    |                                    |
//!                                pkt_rx <---------- pkt_tx <-- read_packet
//! ```
//!
//! # Reader-half ownership
//!
//! `crate::tcp::connect::split_buffered` splits the stream before the
//! actor is spawned, so the actor owns the writer half and only that,
//! and the reader task owns the read half and only that. The halves
//! `tokio::io::split` returns are `Send + 'static` whenever the stream
//! is, which is what `tokio::spawn` needs for the reader sub-task.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::io::{AsyncWriteExt, BufReader, BufWriter, ReadHalf, WriteHalf};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Sleep;

use crate::error::{Error, Result};
use crate::tcp::client_info::ClientInfo;
use crate::tcp::connect;
use crate::tcp::protocol::{DBMS_TCP_PROTOCOL_VERSION, ServerHello};
use crate::tcp::reader::{self, ServerPacket};
use crate::tcp::transport::MaybeTlsStream;
use crate::tcp::writer::{self, CLIENT_NAME, CLIENT_VERSION_MAJOR_STR, CLIENT_VERSION_MINOR_STR};
use crate::worker::{self, CommandWorker, SendError, WorkerControl, WorkerHandle};

/// Bounded internal channel between the reader sub-task and the actor's
/// command loop. The reader decodes inline, so a queued packet is a whole
/// materialised block: at ClickHouse's 65,409-row default block size a
/// 20-column `UInt64` result is ~10 MB per slot, and this cap is what
/// bounds per-connection memory. Four slots keep the reader a step ahead
/// of the actor; falling behind blocks it, which propagates kernel TCP
/// backpressure to the server.
const PACKET_CHANNEL_CAPACITY: usize = 4;

/// Interval the reusable idle timer parks at when no `read_timeout` is
/// configured. The timer is re-armed on every packet wait, so this only
/// costs a wakeup on a command that has been waiting this long, and the
/// wait resumes rather than failing.
const IDLE_TIMER_PARK: Duration = Duration::from_secs(3600);

/// Capacity of the actor's command mpsc. 16 covers the "one in-flight
/// plus a few queued" pattern that pooled connections see; high
/// fan-in callers (an inserter feeding hundreds of blocks/sec) should
/// be served by a different connection entirely.
const DEFAULT_CMD_CHANNEL: usize = 16;

/// Capacity of the per-stream mpsc that
/// [`ConnectionHandle::execute_stream_cursor`] allocates between the
/// actor and the [`crate::tcp::cursor::TcpRawCursor`]. Every slot is a
/// decoded block, so it is bounded for the same reason
/// [`PACKET_CHANNEL_CAPACITY`] is; four keeps the cursor supplied
/// without doubling the buffered block count.
const STREAM_CHANNEL_CAPACITY: usize = 4;

/// Upper bound on how long the actor waits for EndOfStream after sending a
/// Cancel, and after the last block of an INSERT whose caller set no bound of
/// its own. A server that never answers must not hold the actor task, and
/// thereby its pool slot, indefinitely.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

/// Upper bound on the wait for the server's reason after an INSERT write broke.
/// Any exception was on the wire before the server closed its end.
const LAST_WORD_TIMEOUT: Duration = Duration::from_secs(1);

/// Upper bound on flushing and closing the write half at shutdown. Past it the
/// actor drops the socket unflushed, since the peer is not reading.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// Cap on a single INSERT block's pre-encoded payload. One oversized
/// block stalls the actor for the length of its socket write and blocks
/// every other command on that connection, so blocks past this cap are
/// rejected rather than transmitted. The server's `max_insert_block_size`
/// default of 1M rows sits far below this ceiling at any sane row width.
pub(crate) const MAX_INSERT_BLOCK_BYTES: usize = 512 * 1024 * 1024;

/// Runtime state of the actor. `Idle` post-handshake, between commands,
/// and after an INSERT that left its connection usable; `InsertActive`
/// between a successful `BeginInsert` and its matching `FinishInsert`.
///
/// A runtime enum rather than type-state: the actor is a single
/// sequential task driving a wire protocol, and out-of-state commands
/// reply with an error instead of panicking so the caller can recover.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ActorState {
    Idle,
    InsertActive,
    /// The connection broke under an INSERT, which every later command of that
    /// INSERT reports.
    InsertCutOff,
}

/// Commands the [`ConnectionActor`] accepts.
///
/// Each variant embeds its own reply channel -- `oneshot` for single
/// replies, `mpsc` for streams -- so the actor never has to track
/// caller identity.
pub(crate) enum ConnectionCmd {
    /// Send a Ping; reply with `Ok(())` when Pong arrives, `Err` on
    /// I/O failure or a server Exception in place of Pong.
    Ping { reply: oneshot::Sender<Result<()>> },
    /// Run a query that does not produce client-visible rows (DDL,
    /// `SET`, INSERT-with-no-data, etc.). The actor writes the Query
    /// packet, an empty-block terminator, then drains response packets
    /// until EndOfStream (`Ok`) or a server Exception (`Err`). Receiver
    /// drop mid-flight triggers a protocol-level Cancel followed by a
    /// bounded drain so the connection stays reusable.
    ExecuteQuery {
        query_id: String,
        query: String,
        extra_settings: Vec<(String, String)>,
        params: Vec<(String, String)>,
        reply: oneshot::Sender<Result<()>>,
    },
    /// Begin an INSERT session. The actor writes the Query packet
    /// (typically `INSERT INTO ... FORMAT Native`), drains protocol
    /// chatter until the server's schema-block Data packet arrives,
    /// transitions to [`ActorState::InsertActive`], and replies with
    /// the `(name, type_name)` column pairs the schema block carried.
    /// An empty vec means the schema block carried no column metadata.
    BeginInsert {
        query_id: String,
        query: String,
        extra_settings: Vec<(String, String)>,
        params: Vec<(String, String)>,
        reply: oneshot::Sender<Result<Vec<(String, String)>>>,
    },
    /// Send a single Native-format data block during an in-flight
    /// INSERT. The actor drains already-queued server packets first, so
    /// a rejection of an earlier block aborts the INSERT before any more
    /// bytes go on the wire.
    SendInsertBlock {
        column_bytes: Vec<u8>,
        num_columns: u64,
        num_rows: u64,
        reply: oneshot::Sender<Result<()>>,
    },
    /// Terminate an INSERT session. The actor writes the empty-block
    /// sentinel and drains response packets to EndOfStream (or surfaces
    /// an Exception that arrives in between). Success returns it to
    /// [`ActorState::Idle`]; any failure poisons the connection. `limit`
    /// bounds the whole of it.
    FinishInsert {
        limit: Option<Duration>,
        reply: oneshot::Sender<Result<()>>,
    },
    /// Run a streaming SELECT, forwarding each server packet through
    /// `results`. `issued` answers once the query is on the wire, or with
    /// the error that kept it off. Receiver drop triggers a protocol Cancel
    /// plus a bounded drain; a mid-stream Exception is forwarded as `Err`.
    /// Decoding happens inside the reader sub-task, so this command is
    /// purely a forwarding pipeline.
    ExecuteStream {
        query_id: String,
        query: String,
        extra_settings: Vec<(String, String)>,
        params: Vec<(String, String)>,
        issued: oneshot::Sender<Result<()>>,
        results: mpsc::Sender<Result<ServerPacket>>,
    },
    /// Answered once everything queued ahead of it has run: `true` between
    /// statements, `false` inside an INSERT or on a poisoned connection.
    Settle { reply: oneshot::Sender<bool> },
}

/// Signals the actor to shut down unless disarmed.
struct CloseOnDrop<'a>(Option<&'a SharedControl>);

impl CloseOnDrop<'_> {
    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for CloseOnDrop<'_> {
    fn drop(&mut self) {
        // A held lock means `close` is already shutting the actor down.
        if let Some(Ok(mut control)) = self.0.map(tokio::sync::Mutex::try_lock) {
            control.take();
        }
    }
}

type SharedControl = tokio::sync::Mutex<Option<WorkerControl<ConnectionCmd>>>;

/// Cheap-clone send-side handle to a [`ConnectionActor`]. Every field is
/// reference-counted, so cloning is `O(1)`.
///
/// The actor task lives exactly as long as the last clone: the shared
/// `WorkerControl` drops with it and signals graceful shutdown, which
/// closes the writer half and aborts the reader sub-task.
/// [`Self::close`] takes that shutdown explicitly and waits for the
/// task, so a panic inside it surfaces.
///
/// A clone of a pooled handle must not outlive the pooled object, except
/// inside a cursor: the pool can close the connection under it.
#[derive(Clone)]
#[non_exhaustive]
pub struct ConnectionHandle {
    inner: WorkerHandle<ConnectionCmd>,
    server_hello: Arc<ServerHello>,
    poisoned: Arc<AtomicBool>,
    /// Set when a block send or finish is dropped unanswered, after which no
    /// finish may succeed and the connection is spent.
    abandoned: Arc<AtomicBool>,
    /// One receiver for each cursor still reading from the connection.
    cursors: Arc<watch::Sender<()>>,
    /// Owns the actor task. Shared so every clone counts toward the
    /// task's lifetime; `Option` so [`ConnectionHandle::close`] can take
    /// the control out and consume-await it from behind the `Arc`.
    control: Arc<SharedControl>,
}

impl ConnectionHandle {
    /// Shut the actor down and wait for its task to finish.
    ///
    /// Dropping the last clone signals the same shutdown but returns
    /// immediately; this waits, so the socket and the reader sub-task are
    /// provably gone when the call returns. Idempotent -- the second call
    /// finds the control already taken and returns `Ok(())`.
    ///
    /// # Errors
    ///
    /// [`Error::Custom`] wrapping the `JoinError` if the actor task
    /// panicked.
    pub async fn close(self) -> Result<()> {
        let control = self.control.lock().await.take();
        match control {
            Some(control) => control.shutdown().await.map_err(|e| {
                Error::Custom(format!(
                    "tcp: connection actor task did not exit cleanly: {e}"
                ))
            }),
            None => Ok(()),
        }
    }

    /// True until the connection is poisoned or closed through any clone,
    /// which the pool consults on `recycle`. Neither is ever undone.
    #[must_use]
    pub fn is_alive(&self) -> bool {
        !self.poisoned.load(Ordering::Acquire)
            && !self.abandoned.load(Ordering::Acquire)
            && !self.inner.is_closed()
    }

    /// True while a cursor is reading from this connection.
    pub(crate) fn has_open_cursor(&self) -> bool {
        self.cursors.receiver_count() > 0
    }

    /// Wait for the actor to finish what it was given, a dropped caller's
    /// Cancel and drain included, and say whether a new statement can start.
    pub(crate) async fn settle(&self) -> bool {
        let (reply, rx) = oneshot::channel();
        // A recycle that times out drops this wait, and a clone would keep the socket open.
        let abandoned = CloseOnDrop(Some(&self.control));
        let sent = self.inner.send(ConnectionCmd::Settle { reply }).await;
        let settled = sent.is_ok() && rx.await == Ok(true);
        abandoned.disarm();
        settled
    }

    /// Mark the connection as broken. Idempotent and lock-free.
    pub(crate) fn poison(&self) {
        self.poisoned.store(true, Ordering::Release);
    }

    /// Negotiated server hello info (immutable after handshake).
    pub(crate) fn server_hello(&self) -> &ServerHello {
        &self.server_hello
    }

    /// Send a Ping and await Pong. Packets that interleave are drained
    /// inside the actor.
    ///
    /// # Errors
    ///
    /// [`Error::Transient`] if the connection closed before the ping was
    /// sent, any writer or reader error otherwise. An I/O failure poisons
    /// the connection.
    pub async fn ping(&self) -> Result<()> {
        let (reply, rx) = oneshot::channel();
        self.inner
            .send(ConnectionCmd::Ping { reply })
            .await
            .map_err(not_sent)?;
        rx.await
            .map_err(|_| cut_off("tcp: connection actor dropped ping reply"))?
    }

    /// Run a query that streams no rows back (DDL, `SET`,
    /// INSERT-without-data, `KILL QUERY`). Returns on EndOfStream, on an
    /// Exception, or -- if the caller's future is dropped mid-flight --
    /// once the actor has sent Cancel and drained.
    ///
    /// Dropping the returned future closes the reply channel, and the actor
    /// sends Cancel and drains. A drain that fails poisons the connection.
    ///
    /// # Errors
    ///
    /// [`Error::Transient`] if the connection closed before the query was
    /// sent, [`Error::ServerException`] if the server returned one in place
    /// of EndOfStream, [`Error::TimedOut`] past the read timeout, or an I/O
    /// error, which a close under the query is too. After the last two the
    /// statement may have run.
    pub async fn execute_query(
        &self,
        query_id: String,
        query: String,
        extra_settings: Vec<(String, String)>,
        params: Vec<(String, String)>,
    ) -> Result<()> {
        let (reply, rx) = oneshot::channel();
        self.inner
            .send(ConnectionCmd::ExecuteQuery {
                query_id,
                query,
                extra_settings,
                params,
                reply,
            })
            .await
            .map_err(not_sent)?;
        rx.await
            .map_err(|_| cut_off("tcp: connection actor dropped execute_query reply"))?
    }

    /// Begin an INSERT session and return the `(name, type_name)` pairs
    /// the server echoed in its schema block.
    ///
    /// `query` is the full SQL, typically
    /// `INSERT INTO <table> FORMAT Native`. [`Self::send_insert_block`]
    /// then writes blocks and [`Self::finish_insert`] ends the session.
    ///
    /// # Errors
    ///
    /// [`Error::Transient`] if the connection closed before the INSERT was
    /// sent, [`Error::Custom`] if the actor is already in an INSERT,
    /// [`Error::ServerException`] if the server rejected the INSERT before its
    /// schema block, or an I/O error.
    pub async fn begin_insert(
        &self,
        query_id: String,
        query: String,
        extra_settings: Vec<(String, String)>,
        params: Vec<(String, String)>,
    ) -> Result<Vec<(String, String)>> {
        let (reply, rx) = oneshot::channel();
        // Dropping this future after the command is queued leaves the actor
        // to finish opening an INSERT nobody will complete, and the handle
        // goes back to the pool before the actor notices.
        let abandoned = PoisonOnDrop::arm(&self.poisoned);
        self.inner
            .send(ConnectionCmd::BeginInsert {
                query_id,
                query,
                extra_settings,
                params,
                reply,
            })
            .await
            .map_err(not_sent)?;
        let outcome = rx
            .await
            .map_err(|_| cut_off("tcp: connection actor dropped begin_insert reply"))?;
        abandoned.disarm();
        outcome
    }

    /// Send one Native-format block during an in-flight INSERT.
    ///
    /// `column_bytes` is the pre-encoded payload from
    /// [`crate::native::encode_columns`]; the actor never re-encodes. It
    /// drains queued server packets first, so a rejection of an earlier
    /// block aborts the INSERT before more bytes go on the wire.
    ///
    /// Dropping the returned future before it answers ends the INSERT: its
    /// finish then fails, because this block may be missing.
    ///
    /// # Errors
    ///
    /// [`Error::Custom`] if no INSERT is active or the block is over the size
    /// cap, [`Error::ServerException`] from full-duplex detection of an earlier
    /// block's rejection, [`Error::TimedOut`] past the read timeout, or an I/O
    /// error, which a closed connection is too. After the last two the blocks
    /// sent so far may be stored, this one included.
    pub async fn send_insert_block(
        &self,
        column_bytes: Vec<u8>,
        num_columns: u64,
        num_rows: u64,
    ) -> Result<()> {
        let (reply, rx) = oneshot::channel();
        let unanswered = PoisonOnDrop::arm(&self.abandoned);
        self.inner
            .send(ConnectionCmd::SendInsertBlock {
                column_bytes,
                num_columns,
                num_rows,
                reply,
            })
            .await
            .map_err(cut_off_by_close)?;
        let sent = rx.await;
        unanswered.disarm();
        sent.map_err(|_| {
            may_be_stored(cut_off(
                "tcp: connection actor dropped send_insert_block reply",
            ))
        })?
    }

    /// Run a streaming SELECT and forward server packets through
    /// `results` in wire order: the schema block
    /// ([`ServerPacket::Data`] with `num_rows == 0`), zero or more
    /// payload blocks, then [`ServerPacket::EndOfStream`], which the
    /// cursor uses as its "no more rows" sentinel.
    ///
    /// Dropping the receiver triggers a protocol Cancel plus a bounded
    /// drain inside the actor, leaving the connection reusable.
    ///
    /// Returns once the query is issued, so a failure to put it on the
    /// wire is this call's error, inside a caller's retry, rather than the
    /// first frame of a cursor already handed back.
    ///
    /// # Errors
    ///
    /// [`Error::Transient`] if the connection closed first, or whatever kept
    /// the query off the wire (a write failure or timeout, a poisoned
    /// connection, an INSERT in progress). Every later error reaches the
    /// caller through `results`.
    pub(crate) async fn execute_stream(
        &self,
        query_id: String,
        query: String,
        extra_settings: Vec<(String, String)>,
        params: Vec<(String, String)>,
        results: mpsc::Sender<Result<ServerPacket>>,
    ) -> Result<()> {
        let (issued, rx) = oneshot::channel();
        self.inner
            .send(ConnectionCmd::ExecuteStream {
                query_id,
                query,
                extra_settings,
                params,
                issued,
                results,
            })
            .await
            .map_err(not_sent)?;
        rx.await
            .map_err(|_| cut_off("tcp: connection actor dropped the stream"))?
    }

    /// Open a streaming SELECT and hand back a
    /// [`crate::tcp::cursor::TcpRawCursor`] that yields decoded
    /// blocks until `EndOfStream`.
    ///
    /// The cursor keeps the connection open until it is dropped or read to its
    /// end. A pooled object returned before then is replaced, so the pool can
    /// have more than `max_size` connections open.
    ///
    /// # Errors
    ///
    /// [`Error::Transient`] if the connection closed first, or whatever kept
    /// the query off the wire (a write failure or timeout, a poisoned
    /// connection, an INSERT in progress): the query is issued before the
    /// cursor is returned. Errors after that reach the caller via
    /// `TcpRawCursor::next_block()`.
    pub async fn execute_stream_cursor(
        &self,
        query_id: String,
        query: String,
        extra_settings: Vec<(String, String)>,
        params: Vec<(String, String)>,
    ) -> Result<crate::tcp::cursor::TcpRawCursor> {
        let (tx, rx) = mpsc::channel(STREAM_CHANNEL_CAPACITY);
        // Marked before the send, so no recycle cuts a stream still opening.
        let open = self.cursors.subscribe();
        self.execute_stream(query_id, query, extra_settings, params, tx)
            .await?;
        let mut cursor = crate::tcp::cursor::TcpRawCursor::from_receiver(rx);
        cursor.hold_connection(self.clone(), open);
        Ok(cursor)
    }

    /// Terminate an in-flight INSERT session: write the empty Data block
    /// the server takes as end-of-input and drain to EndOfStream. The
    /// connection can be reused only after `Ok`.
    ///
    /// # Errors
    ///
    /// [`Error::Custom`] if no INSERT is active, [`Error::ServerException`] if
    /// the server rejected the INSERT on commit, [`Error::TimedOut`] if it did
    /// not take the end of the rows within the read timeout, or an I/O error,
    /// which a closed connection and a server that has not answered 30 s later
    /// are too.
    ///
    /// After the last two, or a server exception with code 319 or 416, the
    /// outcome is unknown: the INSERT may be stored, so sending its rows again
    /// can store them twice.
    pub async fn finish_insert(&self) -> Result<()> {
        self.finish_insert_within(None).await
    }

    /// [`Self::finish_insert`] with `limit` on the whole of it in place of the
    /// read timeout and the 30 s, past which it fails with [`Error::TimedOut`]
    /// and poisons the connection. Dropping the future poisons it too, because
    /// nobody then hears whether the server took the rows.
    pub(crate) async fn finish_insert_within(&self, limit: Option<Duration>) -> Result<()> {
        let (reply, rx) = oneshot::channel();
        // Armed before the send, which waits while the command channel is full.
        let unanswered = PoisonOnDrop::arm(&self.abandoned);
        self.inner
            .send(ConnectionCmd::FinishInsert { limit, reply })
            .await
            .map_err(cut_off_by_close)?;
        let finished = rx.await;
        unanswered.disarm();
        finished.map_err(|_| {
            may_be_stored(cut_off("tcp: connection actor dropped finish_insert reply"))
        })?
    }
}

/// Raises a connection's flag when dropped while armed, so a cancelled caller
/// future leaves a mark behind.
struct PoisonOnDrop<'a>(Option<&'a AtomicBool>);

impl<'a> PoisonOnDrop<'a> {
    fn arm(flag: &'a AtomicBool) -> Self {
        Self(Some(flag))
    }

    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for PoisonOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(flag) = self.0 {
            flag.store(true, Ordering::Release);
        }
    }
}

/// Internal message carried over the reader -> actor mpsc; splitting
/// `Packet` from `Error` keeps every consumer off `Result` matching.
enum ReaderMessage {
    Packet(ServerPacket),
    Error(Error),
}

/// Tunables threaded into the actor at spawn time. Kept as a small
/// struct (rather than positional `spawn` args) so future per-connection
/// dials can be added without churning every `spawn` call site.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct ActorConfig {
    /// Per-operation I/O deadline. When `Some(d)`, a query, stream or
    /// begin-insert read that goes `d` without receiving ANY packet, or an
    /// INSERT block or finish write that takes longer than `d`, is treated
    /// as a stalled server: the connection is poisoned and the caller sees
    /// [`Error::TimedOut`]. The read timer resets on every packet, so it
    /// bounds the gap BETWEEN packets, not the whole query. A dynamic insert's
    /// own `end` bound replaces it on the finish write. `None` leaves I/O
    /// bounded only by caller-side cancellation.
    pub read_timeout: Option<Duration>,
    /// Quota key echoed into every Query packet's `ClientInfo`, so the
    /// server attributes the query to the same quota the handshake
    /// addendum named.
    pub quota_key: String,
}

/// Background task that owns the writer half and the receive end of
/// the reader -> actor channel. Implements the crate's `CommandWorker`
/// trait, whose generic runner handles the lifecycle plumbing (command
/// loop, refusal on shutdown, panic surfacing).
pub struct ConnectionActor {
    writer: BufWriter<WriteHalf<MaybeTlsStream>>,
    pkt_rx: mpsc::Receiver<ReaderMessage>,
    /// Aborted in `Drop`. Dropping a `JoinHandle` does NOT cancel the
    /// task, and the reader parks in `read_packet` until the server's own
    /// receive timeout, so without the abort every recycled connection
    /// leaks a task, an FD and a socket.
    reader_task: JoinHandle<()>,
    server_hello: Arc<ServerHello>,
    poisoned: Arc<AtomicBool>,
    abandoned: Arc<AtomicBool>,
    /// Idle or InsertActive. Gates which commands are accepted in
    /// `CommandWorker::handle` -- see [`ActorState`] rustdoc.
    state: ActorState,
    /// Per-operation I/O deadline; see [`ActorConfig::read_timeout`].
    read_timeout: Option<Duration>,
    /// Quota key echoed into every Query packet's `ClientInfo`.
    quota_key: String,
    /// One timer for the life of the connection, re-armed per packet
    /// wait. A fresh `tokio::time::sleep` per loop iteration allocates a
    /// timer entry per packet on a streaming SELECT.
    idle_sleep: Pin<Box<Sleep>>,
}

/// One outcome of waiting for the next server packet.
enum PacketWait {
    /// The idle timer fired.
    Idle,
    /// The reader sub-task delivered a message, or closed (`None`).
    Message(Option<ReaderMessage>),
}

/// One outcome of a drain-loop wait that also watches its caller.
enum QueryEvent {
    /// The caller dropped its receiver.
    CallerGone,
    /// The idle timer fired.
    Idle,
    /// The reader sub-task delivered a message, or closed (`None`).
    Message(Option<ReaderMessage>),
}

impl ConnectionActor {
    /// Spawn an actor over a freshly handshaken stream, returning the
    /// cheap-clone handle that owns its task.
    ///
    /// `crate::tcp::connect::split_buffered` splits the stream: the read
    /// half goes to the reader sub-task, the write half to the actor. On
    /// shutdown the actor closes the write half and its `Drop` aborts
    /// the reader task, which releases the socket.
    #[must_use]
    pub fn spawn(stream: MaybeTlsStream, server_hello: ServerHello) -> ConnectionHandle {
        Self::spawn_with_config(stream, server_hello, ActorConfig::default())
    }

    /// Spawn an actor with explicit [`ActorConfig`] tunables; the pool's
    /// `Manager::create` uses this form to thread its dials through.
    #[must_use]
    pub fn spawn_with_config(
        stream: MaybeTlsStream,
        server_hello: ServerHello,
        config: ActorConfig,
    ) -> ConnectionHandle {
        let (reader_half, writer_half) = connect::split_buffered(stream);

        let server_hello = Arc::new(server_hello);
        let poisoned = Arc::new(AtomicBool::new(false));
        let abandoned = Arc::new(AtomicBool::new(false));

        // Reader sub-task: owns the read half, feeds packets through
        // the bounded mpsc until the socket closes or the actor's
        // receiver drops.
        let revision = server_hello.revision;
        let (pkt_tx, pkt_rx) = mpsc::channel(PACKET_CHANNEL_CAPACITY);
        let reader_task = tokio::spawn(reader_loop(
            reader_half,
            pkt_tx,
            revision,
            Arc::clone(&poisoned),
        ));

        let actor = ConnectionActor {
            writer: writer_half,
            pkt_rx,
            reader_task,
            server_hello: Arc::clone(&server_hello),
            poisoned: Arc::clone(&poisoned),
            abandoned: Arc::clone(&abandoned),
            state: ActorState::Idle,
            read_timeout: config.read_timeout,
            quota_key: config.quota_key,
            idle_sleep: Box::pin(tokio::time::sleep(IDLE_TIMER_PARK)),
        };

        let control = worker::spawn(actor, DEFAULT_CMD_CHANNEL);
        let inner = control.handle();
        // The last handle drop signals shutdown, which closes the socket.
        ConnectionHandle {
            inner,
            server_hello,
            poisoned,
            abandoned,
            cursors: Arc::new(watch::Sender::new(())),
            control: Arc::new(tokio::sync::Mutex::new(Some(control))),
        }
    }

    /// Re-arm the idle timer for the next packet wait. With no
    /// `read_timeout` configured it parks at [`IDLE_TIMER_PARK`], and the
    /// wait resumes rather than failing when that elapses.
    fn arm_idle(&mut self) {
        let gap = self.read_timeout.unwrap_or(IDLE_TIMER_PARK);
        self.idle_sleep
            .as_mut()
            .reset(tokio::time::Instant::now() + gap);
    }

    /// Wait for the next reader message under the idle timer.
    async fn next_packet(&mut self) -> PacketWait {
        self.arm_idle();
        let Self {
            idle_sleep, pkt_rx, ..
        } = self;
        tokio::select! {
            biased;
            () = idle_sleep.as_mut() => PacketWait::Idle,
            msg = pkt_rx.recv() => PacketWait::Message(msg),
        }
    }

    /// Poison and return [`Error::TimedOut`] when the fired idle timer is
    /// a real deadline; `None` means it was only the park interval.
    fn idle_timed_out(&self) -> Option<Error> {
        self.read_timeout?;
        self.poisoned.store(true, Ordering::Release);
        Some(Error::TimedOut)
    }

    /// `ClientInfo` for one client-originated query. `query_id` is echoed
    /// into `initial_query_id` so `system.query_log.initial_query_id`
    /// matches the id the caller traces and `KILL QUERY` matches on.
    fn client_info_for(&self, query_id: &str) -> ClientInfo {
        let mut info = ClientInfo::for_initial_query(
            CLIENT_NAME,
            CLIENT_VERSION_MAJOR_STR.parse().unwrap_or(0),
            CLIENT_VERSION_MINOR_STR.parse().unwrap_or(0),
            DBMS_TCP_PROTOCOL_VERSION,
            &self.quota_key,
        );
        info.initial_query_id.push_str(query_id);
        info
    }

    /// Write the Query packet and the empty-block terminator that ends
    /// the pre-query phase, together under the I/O deadline. Either failing
    /// leaves the wire half-written, so every caller poisons on `Err`.
    async fn issue_query(
        &mut self,
        query_id: &str,
        query: &str,
        extra_settings: &[(String, String)],
        params: &[(String, String)],
    ) -> Result<()> {
        let client_info = self.client_info_for(query_id);
        let revision = self.server_hello.revision;
        let writer = &mut self.writer;
        let write = async {
            writer::send_query(
                writer,
                revision,
                query_id,
                query,
                extra_settings,
                params,
                &client_info,
            )
            .await?;
            writer::send_empty_block(writer, revision).await
        };
        bounded_io(self.read_timeout, write).await
    }

    /// Send a Ping and wait for the Pong. Stray Progress / Log /
    /// ProfileEvents packets that interleave between Ping and Pong
    /// are logged at trace level and discarded; a server Exception
    /// surfaces as `Error::ServerException`. Reader sub-task exit or
    /// any I/O error poisons the connection.
    async fn do_ping(&mut self) -> Result<()> {
        bounded_io(self.read_timeout, writer::send_ping(&mut self.writer))
            .await
            .inspect_err(|_| {
                self.poisoned.store(true, Ordering::Release);
            })?;
        loop {
            let msg = match self.next_packet().await {
                PacketWait::Idle => match self.idle_timed_out() {
                    Some(e) => return Err(e),
                    None => continue,
                },
                PacketWait::Message(msg) => msg,
            };
            match msg {
                Some(ReaderMessage::Packet(ServerPacket::Pong)) => return Ok(()),
                Some(ReaderMessage::Packet(ServerPacket::Exception(exc))) => {
                    // Server-side rejection. Not an I/O failure -- the
                    // socket is still usable -- but the caller needs
                    // to see the error.
                    return Err(exc.into_error());
                }
                Some(ReaderMessage::Packet(other)) => {
                    tracing::trace!(
                        target: "clickhouse::tcp",
                        ?other,
                        "ignoring interleaved packet during ping"
                    );
                }
                Some(ReaderMessage::Error(e)) => {
                    self.poisoned.store(true, Ordering::Release);
                    return Err(e);
                }
                None => {
                    // Reader sub-task exited without sending an Error
                    // (e.g. its sender dropped). Treat as a torn-down
                    // socket; poison and surface.
                    self.poisoned.store(true, Ordering::Release);
                    return Err(cut_off("tcp: reader sub-task exited mid-ping"));
                }
            }
        }
    }

    /// Write a Query packet (followed by an empty-block terminator)
    /// and drain server response packets until EndOfStream or an
    /// Exception. Watches the reply channel via `reply.closed()` so a
    /// caller-side cancellation triggers a protocol-level Cancel and a
    /// bounded drain instead of tearing the socket down.
    async fn do_execute_query(
        &mut self,
        query_id: String,
        query: String,
        extra_settings: Vec<(String, String)>,
        params: Vec<(String, String)>,
        mut reply: oneshot::Sender<Result<()>>,
    ) {
        if let Err(e) = self
            .issue_query(&query_id, &query, &extra_settings, &params)
            .await
        {
            self.poisoned.store(true, Ordering::Release);
            let _ = reply.send(Err(e));
            return;
        }

        // Drain response packets. `biased;` orders the cancel branch
        // first so a reply-drop racing against an in-flight packet
        // always wins -- we never want to deliver a successful Ok to
        // a caller that has already moved on.
        loop {
            self.arm_idle();
            let event = {
                let Self {
                    idle_sleep, pkt_rx, ..
                } = &mut *self;
                tokio::select! {
                    biased;
                    () = reply.closed() => QueryEvent::CallerGone,
                    () = idle_sleep.as_mut() => QueryEvent::Idle,
                    msg = pkt_rx.recv() => QueryEvent::Message(msg),
                }
            };

            match event {
                QueryEvent::CallerGone => {
                    self.cancel_and_drain("caller dropped the reply").await;
                    return;
                }
                QueryEvent::Idle => {
                    // The timer resets per packet, so reaching here means
                    // a stalled backend rather than a slow-but-
                    // progressing one.
                    if let Some(e) = self.idle_timed_out() {
                        let _ = reply.send(Err(e));
                        return;
                    }
                }
                QueryEvent::Message(Some(ReaderMessage::Packet(ServerPacket::EndOfStream))) => {
                    let _ = reply.send(Ok(()));
                    return;
                }
                QueryEvent::Message(Some(ReaderMessage::Packet(ServerPacket::Exception(exc)))) => {
                    // An Exception is terminal and leaves the connection
                    // reusable: the server sends EndOfStream only on the
                    // success path, so a drain here would stall to
                    // DRAIN_TIMEOUT and poison a healthy connection.
                    let _ = reply.send(Err(exc.into_error()));
                    return;
                }
                // Progress / Log / ProfileInfo / ProfileEvents and the
                // rest carry nothing an execute_query caller wants.
                QueryEvent::Message(Some(ReaderMessage::Packet(_))) => {}
                QueryEvent::Message(Some(ReaderMessage::Error(e))) => {
                    self.poisoned.store(true, Ordering::Release);
                    let _ = reply.send(Err(e));
                    return;
                }
                QueryEvent::Message(None) => {
                    self.poisoned.store(true, Ordering::Release);
                    let _ = reply.send(Err(cut_off("tcp: reader sub-task exited mid-query")));
                    return;
                }
            }
        }
    }

    /// Send a protocol Cancel and drain to EndOfStream so the next
    /// caller starts on a clean stream pointer. `reason` names the
    /// trigger in the warning a failure logs.
    ///
    /// The Cancel write is bounded too, by the I/O deadline or else by
    /// [`DRAIN_TIMEOUT`], so a peer that stopped reading cannot hold the
    /// actor before the drain's own bound starts.
    async fn cancel_and_drain(&mut self, reason: &str) {
        let limit = self.read_timeout.unwrap_or(DRAIN_TIMEOUT);
        if let Err(e) = bounded_io(Some(limit), writer::send_cancel(&mut self.writer)).await {
            self.poisoned.store(true, Ordering::Release);
            tracing::warn!(
                target: "clickhouse::tcp",
                error = %e,
                reason,
                "failed to send Cancel"
            );
            return;
        }
        if let Err(e) = self.drain_to_end_of_stream().await {
            // drain_to_end_of_stream poisons on its own failure modes.
            tracing::warn!(
                target: "clickhouse::tcp",
                error = %e,
                reason,
                "drain after Cancel did not reach EndOfStream"
            );
        }
    }

    /// Open an INSERT session and return the `(name, type_name)` pairs
    /// the server's schema block carried.
    ///
    /// The state transition lives in the `handle()` arm, so an `Err`
    /// return leaves the actor in `Idle` and the connection usable for
    /// further commands.
    async fn do_begin_insert(
        &mut self,
        query_id: String,
        query: String,
        extra_settings: Vec<(String, String)>,
        params: Vec<(String, String)>,
    ) -> Result<Vec<(String, String)>> {
        // The empty trailing block signals end-of-prequery and prompts
        // the server to answer with its schema block.
        if let Err(e) = self
            .issue_query(&query_id, &query, &extra_settings, &params)
            .await
        {
            self.poisoned.store(true, Ordering::Release);
            return Err(e);
        }

        // Drain until the schema block (Data with num_rows == 0) or
        // an Exception. Progress / Log / TableColumns are normal
        // pre-schema chatter -- discard.
        loop {
            let msg = match self.next_packet().await {
                PacketWait::Idle => match self.idle_timed_out() {
                    Some(e) => return Err(e),
                    None => continue,
                },
                PacketWait::Message(msg) => msg,
            };
            match msg {
                Some(ReaderMessage::Packet(ServerPacket::Data { columns, .. })) => {
                    // `read_packet` routes num_rows > 0 through the
                    // DataBlock variant, so a Data packet here is the
                    // schema block.
                    return Ok(columns);
                }
                Some(ReaderMessage::Packet(ServerPacket::DataBlock(block))) => {
                    // A payload block before the schema block is a
                    // protocol violation -- INSERT clients always see
                    // schema first. Poison and surface so the caller
                    // doesn't sit in a broken INSERT.
                    self.poisoned.store(true, Ordering::Release);
                    return Err(Error::BadResponse(format!(
                        "tcp: server sent payload Data block (num_rows={}) \
                         before INSERT schema block",
                        block.num_rows
                    )));
                }
                Some(ReaderMessage::Packet(ServerPacket::Exception(exc))) => {
                    return Err(exc.into_error());
                }
                Some(ReaderMessage::Packet(ServerPacket::EndOfStream)) => {
                    // The server finished without asking for data, which
                    // means it feeds itself (`INSERT ... SELECT`);
                    // `begin_insert` is for client-fed INSERT only.
                    return Err(Error::BadResponse(
                        "tcp: server returned EndOfStream before INSERT schema block \
                         (was this INSERT ... SELECT?)"
                            .into(),
                    ));
                }
                Some(ReaderMessage::Packet(_)) => {}
                Some(ReaderMessage::Error(e)) => {
                    self.poisoned.store(true, Ordering::Release);
                    return Err(e);
                }
                None => {
                    self.poisoned.store(true, Ordering::Release);
                    return Err(cut_off("tcp: reader sub-task exited mid begin_insert"));
                }
            }
        }
    }

    /// Send one Native block during an in-flight INSERT, draining
    /// already-queued server packets first: a constraint-violating row
    /// in block N surfaces on block N+1's send.
    ///
    /// An exception or an I/O failure ends the session and poisons the
    /// connection. A successful write keeps the session in `InsertActive`.
    async fn do_send_insert_block(
        &mut self,
        column_bytes: Vec<u8>,
        num_columns: u64,
        num_rows: u64,
        reply: oneshot::Sender<Result<()>>,
    ) {
        // Nothing has hit the wire, so the session stays in
        // InsertActive and the caller can re-send a smaller block.
        if column_bytes.len() > MAX_INSERT_BLOCK_BYTES {
            let _ = reply.send(Err(Error::Custom(format!(
                "tcp: INSERT block of {} bytes exceeds the {MAX_INSERT_BLOCK_BYTES} byte cap; \
                 split the batch into smaller blocks",
                column_bytes.len()
            ))));
            return;
        }

        let sent = match self.take_queued() {
            Ok(()) => {
                let write = writer::send_data_block(
                    &mut self.writer,
                    self.server_hello.revision,
                    "",
                    &column_bytes,
                    num_columns,
                    num_rows,
                );
                match bounded_io(self.read_timeout, write).await {
                    Ok(()) => Ok(()),
                    Err(e) => Err(self.said_or(e).await),
                }
            }
            Err(e) => Err(e),
        };
        if sent.is_err() {
            self.state = ActorState::InsertCutOff;
        }
        let _ = reply.send(sent.map_err(may_be_stored));
    }

    /// Read what the server has already sent about the open INSERT, without
    /// waiting for more. An `Err` ends the INSERT with its rows unterminated,
    /// so it poisons the connection: the server would read the next command as
    /// more rows.
    fn take_queued(&mut self) -> Result<()> {
        loop {
            let ended = match self.pkt_rx.try_recv() {
                Ok(ReaderMessage::Packet(ServerPacket::Exception(exc))) => exc.into_error(),
                // Progress / Log -- keep draining.
                Ok(ReaderMessage::Packet(_)) => continue,
                Err(mpsc::error::TryRecvError::Empty) => return Ok(()),
                Ok(ReaderMessage::Error(e)) => e,
                // The reader sub-task is gone, so nothing will ever observe
                // the server's answer.
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    cut_off("tcp: reader sub-task exited mid-INSERT")
                }
            };
            self.poisoned.store(true, Ordering::Release);
            return Err(ended);
        }
    }

    /// Why an INSERT write ended with `failed`: the server's own exception
    /// where one was on its way, else `failed`. A write that timed out has a
    /// peer that may never answer, so only a broken one waits, for
    /// [`LAST_WORD_TIMEOUT`] at most.
    async fn said_or(&mut self, failed: Error) -> Error {
        self.poisoned.store(true, Ordering::Release);
        let answer = if matches!(failed, Error::TimedOut) {
            self.take_queued()
        } else {
            let limit = self
                .read_timeout
                .map_or(LAST_WORD_TIMEOUT, |t| t.min(LAST_WORD_TIMEOUT));
            tokio::time::timeout(limit, self.read_to_end_of_stream())
                .await
                .unwrap_or(Ok(()))
        };
        match answer {
            Err(said @ Error::ServerException { .. }) => said,
            _ => failed,
        }
    }

    /// Terminate an INSERT session: write the empty-block sentinel and
    /// drain response packets to EndOfStream (or surface an Exception).
    /// `limit` bounds the two together. Without one the write has the read
    /// timeout and the drain [`DRAIN_TIMEOUT`]. Any failure poisons the
    /// connection, a server exception included, because the server may close
    /// the socket after refusing an INSERT's rows.
    async fn do_finish_insert(&mut self, limit: Option<Duration>) -> Result<()> {
        let outcome = if let Some(limit) = limit {
            let finish = async {
                self.end_rows(None).await?;
                self.read_to_end_of_stream().await
            };
            bounded_io(Some(limit), finish).await
        } else {
            match self.end_rows(self.read_timeout).await {
                Ok(()) => self.drain_to_end_of_stream().await,
                Err(e) => Err(e),
            }
        };
        if outcome.is_err() {
            self.poisoned.store(true, Ordering::Release);
        }
        outcome.map_err(may_be_stored)
    }

    /// Write the empty block that ends an INSERT's rows, within `bound`.
    async fn end_rows(&mut self, bound: Option<Duration>) -> Result<()> {
        self.take_queued()?;
        let write = writer::send_empty_block(&mut self.writer, self.server_hello.revision);
        match bounded_io(bound, write).await {
            Ok(()) => Ok(()),
            Err(e) => Err(self.said_or(e).await),
        }
    }

    /// Streaming SELECT body: forward every packet the reader sub-task
    /// emits into `results` in wire order, so the cursor can stitch the
    /// blocks back together. `Pong`, `Log` and `ProfileEvents` are
    /// dropped here.
    ///
    /// Cancellation works the same way as
    /// [`Self::do_execute_query`]: `results.closed()` wins the
    /// `tokio::select!` with `biased;` and triggers a protocol Cancel
    /// plus a bounded drain.
    async fn do_execute_stream(
        &mut self,
        query_id: String,
        query: String,
        extra_settings: Vec<(String, String)>,
        params: Vec<(String, String)>,
        issued: oneshot::Sender<Result<()>>,
        results: mpsc::Sender<Result<ServerPacket>>,
    ) {
        if let Err(e) = self
            .issue_query(&query_id, &query, &extra_settings, &params)
            .await
        {
            self.poisoned.store(true, Ordering::Release);
            let _ = issued.send(Err(e));
            return;
        }
        // A caller that gave up before the query went out still gets the
        // Cancel and drain below, through `results.closed()`.
        let _ = issued.send(Ok(()));

        loop {
            self.arm_idle();
            let event = {
                let Self {
                    idle_sleep, pkt_rx, ..
                } = &mut *self;
                tokio::select! {
                    biased;
                    () = results.closed() => QueryEvent::CallerGone,
                    () = idle_sleep.as_mut() => QueryEvent::Idle,
                    msg = pkt_rx.recv() => QueryEvent::Message(msg),
                }
            };

            match event {
                QueryEvent::CallerGone => {
                    self.cancel_and_drain("stream receiver dropped").await;
                    return;
                }
                QueryEvent::Idle => {
                    if let Some(e) = self.idle_timed_out() {
                        let _ = results.send(Err(e)).await;
                        return;
                    }
                }
                QueryEvent::Message(Some(ReaderMessage::Packet(ServerPacket::EndOfStream))) => {
                    // The cursor's "no more rows" sentinel; the stream is
                    // complete whether or not the send lands.
                    let _ = results.send(Ok(ServerPacket::EndOfStream)).await;
                    return;
                }
                QueryEvent::Message(Some(ReaderMessage::Packet(ServerPacket::Exception(exc)))) => {
                    // Terminal, and no EndOfStream follows, so draining
                    // here would stall to DRAIN_TIMEOUT and poison a
                    // healthy connection.
                    let _ = results.send(Err(exc.into_error())).await;
                    return;
                }
                // Protocol chatter with no cursor relevance; the reader
                // has already consumed the block bytes behind the marker.
                QueryEvent::Message(Some(ReaderMessage::Packet(
                    ServerPacket::Pong | ServerPacket::Log | ServerPacket::ProfileEvents,
                ))) => {}
                QueryEvent::Message(Some(ReaderMessage::Packet(pkt))) => {
                    if results.send(Ok(pkt)).await.is_err() {
                        // The receiver went away between the select and
                        // this send.
                        self.cancel_and_drain("stream receiver dropped mid-send")
                            .await;
                        return;
                    }
                }
                QueryEvent::Message(Some(ReaderMessage::Error(e))) => {
                    self.poisoned.store(true, Ordering::Release);
                    let _ = results.send(Err(e)).await;
                    return;
                }
                QueryEvent::Message(None) => {
                    self.poisoned.store(true, Ordering::Release);
                    let _ = results
                        .send(Err(cut_off("tcp: reader sub-task exited mid-stream")))
                        .await;
                    return;
                }
            }
        }
    }

    /// Drain response packets until EndOfStream, bounded by
    /// [`DRAIN_TIMEOUT`]. Used after sending Cancel (post caller-drop) so the
    /// next caller starts on a clean stream pointer.
    ///
    /// On timeout the connection is poisoned, so the pool's `recycle`
    /// refuses it on the `is_alive()` check.
    async fn drain_to_end_of_stream(&mut self) -> Result<()> {
        let drain = self.read_to_end_of_stream();
        let Ok(drained) = tokio::time::timeout(DRAIN_TIMEOUT, drain).await else {
            self.poisoned.store(true, Ordering::Release);
            return Err(drain_expired());
        };
        drained
    }

    /// Discard response packets until EndOfStream or an Exception, with no
    /// bound of its own.
    async fn read_to_end_of_stream(&mut self) -> Result<()> {
        loop {
            match self.pkt_rx.recv().await {
                Some(ReaderMessage::Packet(ServerPacket::EndOfStream)) => return Ok(()),
                Some(ReaderMessage::Packet(ServerPacket::Exception(exc))) => {
                    return Err(exc.into_error());
                }
                Some(ReaderMessage::Packet(_)) => {}
                Some(ReaderMessage::Error(e)) => {
                    self.poisoned.store(true, Ordering::Release);
                    return Err(e);
                }
                None => {
                    self.poisoned.store(true, Ordering::Release);
                    return Err(cut_off("tcp: reader sub-task exited mid-drain"));
                }
            }
        }
    }
}

impl CommandWorker for ConnectionActor {
    type Command = ConnectionCmd;

    fn name() -> &'static str {
        "clickhouse.tcp-connection"
    }

    fn refuse(cmd: Self::Command) {
        refuse_unsent(cmd, CLOSED);
    }

    async fn handle(&mut self, cmd: Self::Command) {
        // A command queued behind the one that poisoned the stream must not reach it.
        // An open INSERT still drains first, so a rejection buffered ahead of a close surfaces,
        // unless a call was abandoned: finishing would commit without its rows.
        let abandoned = self.abandoned.load(Ordering::Acquire);
        let continues_insert = !abandoned
            && self.state != ActorState::InsertCutOff
            && matches!(
                cmd,
                ConnectionCmd::SendInsertBlock { .. } | ConnectionCmd::FinishInsert { .. }
            );
        if (abandoned || self.poisoned.load(Ordering::Acquire)) && !continues_insert {
            let why = if abandoned {
                "tcp: an INSERT call was abandoned, so its rows may not be stored"
            } else {
                "tcp: connection is poisoned; command not sent"
            };
            refuse_unsent(cmd, why);
            return;
        }

        // State gate: Ping / ExecuteQuery / BeginInsert / ExecuteStream
        // only in `Idle`, SendInsertBlock / FinishInsert only in
        // `InsertActive`. An out-of-state command replies with an error
        // and leaves the actor alive so the caller can recover.
        match (self.state, cmd) {
            (state, ConnectionCmd::Settle { reply }) => {
                let _ = reply.send(state == ActorState::Idle);
            }
            (
                ActorState::InsertActive,
                ConnectionCmd::Ping { reply } | ConnectionCmd::ExecuteQuery { reply, .. },
            ) => {
                let _ = reply.send(Err(Error::Custom("tcp: actor busy in INSERT".into())));
            }
            (ActorState::InsertActive, ConnectionCmd::BeginInsert { reply, .. }) => {
                let _ = reply.send(Err(Error::Custom("tcp: actor already in INSERT".into())));
            }
            (ActorState::InsertActive, ConnectionCmd::ExecuteStream { issued, .. }) => {
                // The misuse is the open call's error; the caller can
                // finish_insert and retry.
                let _ = issued.send(Err(Error::Custom("tcp: actor busy in INSERT".into())));
            }
            // Only a poisoned connection is in this state, so nothing gets here.
            (ActorState::InsertCutOff, cmd) => {
                refuse_unsent(cmd, "tcp: connection is poisoned; command not sent");
            }
            (
                ActorState::Idle,
                ConnectionCmd::SendInsertBlock { reply, .. }
                | ConnectionCmd::FinishInsert { reply, .. },
            ) => {
                let _ = reply.send(Err(Error::Custom("tcp: no INSERT session active".into())));
            }
            (ActorState::Idle, ConnectionCmd::Ping { reply }) => {
                let result = self.do_ping().await;
                if reply.send(result).is_err() {
                    // The socket is in a known state, so this is only
                    // worth a warn.
                    tracing::warn!(
                        target: "clickhouse::tcp",
                        "ping reply dropped by caller before send"
                    );
                }
            }
            (
                ActorState::Idle,
                ConnectionCmd::ExecuteQuery {
                    query_id,
                    query,
                    extra_settings,
                    params,
                    reply,
                },
            ) => {
                // do_execute_query owns the reply Sender for the full
                // duration so it can watch `reply.closed()` and react
                // to caller-side cancellation at protocol level.
                self.do_execute_query(query_id, query, extra_settings, params, reply)
                    .await;
            }
            (
                ActorState::Idle,
                ConnectionCmd::BeginInsert {
                    query_id,
                    query,
                    extra_settings,
                    params,
                    reply,
                },
            ) => {
                let result = self
                    .do_begin_insert(query_id, query, extra_settings, params)
                    .await;
                if result.is_ok() {
                    self.state = ActorState::InsertActive;
                }
                if reply.send(result).is_err() {
                    tracing::warn!(
                        target: "clickhouse::tcp",
                        "begin_insert reply dropped by caller before send"
                    );
                }
            }
            (
                ActorState::InsertActive,
                ConnectionCmd::SendInsertBlock {
                    column_bytes,
                    num_columns,
                    num_rows,
                    reply,
                },
            ) => {
                self.do_send_insert_block(column_bytes, num_columns, num_rows, reply)
                    .await;
            }
            (ActorState::InsertActive, ConnectionCmd::FinishInsert { limit, reply }) => {
                let result = self.do_finish_insert(limit).await;
                // Idle even if the server has since hung up: these rows are stored.
                self.state = match result {
                    Ok(()) => ActorState::Idle,
                    Err(_) => ActorState::InsertCutOff,
                };
                if reply.send(result).is_err() {
                    tracing::warn!(
                        target: "clickhouse::tcp",
                        "finish_insert reply dropped by caller before send"
                    );
                }
            }
            (
                ActorState::Idle,
                ConnectionCmd::ExecuteStream {
                    query_id,
                    query,
                    extra_settings,
                    params,
                    issued,
                    results,
                },
            ) => {
                // do_execute_stream owns `results` for the full command
                // lifetime so it can watch `results.closed()` and react
                // to receiver-drop at protocol level.
                self.do_execute_stream(query_id, query, extra_settings, params, issued, results)
                    .await;
            }
        }
    }

    /// Close the write half so the server sees FIN. `WriteHalf` has no
    /// `Drop` of its own, so nothing else ends the session from our side.
    /// Bounded because the close flushes buffered bytes first, and a peer that
    /// stopped reading would hold this task and its fd for the kernel's
    /// retransmission window.
    async fn on_shutdown(&mut self) {
        match tokio::time::timeout(SHUTDOWN_TIMEOUT, self.writer.shutdown()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::debug!(
                target: "clickhouse::tcp",
                error = %e,
                "closing the writer half on shutdown failed"
            ),
            Err(_) => tracing::debug!(
                target: "clickhouse::tcp",
                "closing the writer half on shutdown timed out"
            ),
        }
    }
}

impl Drop for ConnectionActor {
    fn drop(&mut self) {
        // The reader owns the read half; aborting it is what releases the
        // socket, because it is parked in `read_packet` and will not
        // observe the closed writer for the server's whole idle timeout.
        self.reader_task.abort();
        tracing::debug!(
            target: "clickhouse::tcp",
            poisoned = self.poisoned.load(Ordering::Acquire),
            "connection actor dropped"
        );
    }
}

/// Run one socket write under the connection's I/O deadline. A write that
/// outlasts it leaves a partial frame behind, so every caller poisons on `Err`.
async fn bounded_io<F>(limit: Option<Duration>, io: F) -> Result<()>
where
    F: std::future::Future<Output = Result<()>>,
{
    match limit {
        Some(limit) => tokio::time::timeout(limit, io)
            .await
            .unwrap_or(Err(Error::TimedOut)),
        None => io.await,
    }
}

/// Why a command given to a closed connection failed.
const CLOSED: &str = "tcp: connection is closed; command not sent";

/// A command that starts work never reached the actor.
fn not_sent(_: SendError) -> Error {
    Error::Transient(CLOSED.into())
}

/// A command inside an INSERT never reached the actor.
fn cut_off_by_close(_: SendError) -> Error {
    may_be_stored(cut_off(CLOSED))
}

/// The connection ended under a command the server may have run. An I/O error,
/// as when the server hangs up: `is_retriable_transport` knows it for a
/// connection fault, and [`Error::is_retriable`] doesn't promise a safe resend.
pub(crate) fn cut_off(why: &'static str) -> Error {
    std::io::Error::new(std::io::ErrorKind::ConnectionAborted, why).into()
}

/// No EndOfStream arrived within [`DRAIN_TIMEOUT`].
fn drain_expired() -> Error {
    std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        format!("tcp: drain to EndOfStream exceeded {DRAIN_TIMEOUT:?}"),
    )
    .into()
}

/// The connection failed under an INSERT, with the fault as its source.
#[derive(Debug, thiserror::Error)]
#[error("{0}; the INSERT was cut off and what it sent may be stored")]
struct CutOff(#[source] Box<dyn std::error::Error + Send + Sync>);

/// Say of the fault that ended an INSERT that its rows may be stored. It is an
/// I/O error whatever it was, because an answer that doesn't decode says no
/// more about the rows than a lost one. A server exception is the server's own
/// answer, and [`Error::TimedOut`] carries no text.
fn may_be_stored(e: Error) -> Error {
    let source = match e {
        Error::ServerException { .. } | Error::TimedOut => return e,
        Error::Other(source) => source,
        other => Box::new(other),
    };
    let kind = source
        .downcast_ref::<std::io::Error>()
        .map_or(std::io::ErrorKind::InvalidData, std::io::Error::kind);
    std::io::Error::new(kind, CutOff(source)).into()
}

/// Answer a command without touching the socket. [`Error::Transient`] because
/// a fresh connection may succeed where this one cannot, except inside an
/// INSERT: the server may have stored its earlier blocks, so a resend could
/// store them twice.
fn refuse_unsent(cmd: ConnectionCmd, why: &'static str) {
    let refusal = || Error::Transient(why.into());
    match cmd {
        ConnectionCmd::Ping { reply } | ConnectionCmd::ExecuteQuery { reply, .. } => {
            let _ = reply.send(Err(refusal()));
        }
        ConnectionCmd::SendInsertBlock { reply, .. }
        | ConnectionCmd::FinishInsert { reply, .. } => {
            let _ = reply.send(Err(may_be_stored(cut_off(why))));
        }
        ConnectionCmd::BeginInsert { reply, .. } => {
            let _ = reply.send(Err(refusal()));
        }
        ConnectionCmd::ExecuteStream { issued, .. } => {
            let _ = issued.send(Err(refusal()));
        }
        ConnectionCmd::Settle { reply } => {
            let _ = reply.send(false);
        }
    }
}

/// Reader sub-task body: own the read half, forward packets one at a
/// time, and on I/O or decode failure poison the handle, send one `Error`
/// and exit. Poisoning here rather than when the actor reads the `Error` is
/// what lets the pool refuse a connection the server closed while it sat
/// idle, since no command is running to consume the message. A closed
/// receiver means the actor has already torn the connection down.
async fn reader_loop(
    mut r: BufReader<ReadHalf<MaybeTlsStream>>,
    tx: mpsc::Sender<ReaderMessage>,
    server_revision: u64,
    poisoned: Arc<AtomicBool>,
) {
    loop {
        match reader::read_packet(&mut r, server_revision).await {
            Ok(pkt) => {
                if tx.send(ReaderMessage::Packet(pkt)).await.is_err() {
                    // Actor dropped the receiver. Exit silently;
                    // nothing else can usefully observe the socket.
                    return;
                }
            }
            Err(e) => {
                poisoned.store(true, Ordering::Release);
                // No command may be waiting to report it.
                tracing::debug!(target: "clickhouse::tcp", error = %e, "connection closed");
                let _ = tx.send(ReaderMessage::Error(e)).await;
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::native::io::ClickHouseWrite;
    use crate::tcp::mock::{write_exception, write_schema_block, write_uint64_payload_block};
    use crate::tcp::protocol::{ClientPacketId, DBMS_TCP_PROTOCOL_VERSION, ServerPacketId};
    use crate::tcp::retry::is_retriable_transport;
    use tokio::io::AsyncWriteExt;
    use tokio::net::{TcpListener, TcpStream};

    /// Pair an actor over a loopback `TcpStream` with the server side of
    /// the same connection, so the wire format can be scripted directly.
    /// A real loopback rather than `tokio::io::duplex` because
    /// `MaybeTlsStream::Plain` wraps a concrete `TcpStream`.
    async fn paired() -> (ConnectionHandle, TcpStream) {
        paired_at_revision(DBMS_TCP_PROTOCOL_VERSION).await
    }

    /// [`paired`] against a server that reports `revision` in its Hello.
    async fn paired_at_revision(revision: u64) -> (ConnectionHandle, TcpStream) {
        let (handle, server, _client) = paired_by(revision, ActorConfig::default()).await;
        (handle, server)
    }

    /// Like [`paired`] but threads an explicit [`ActorConfig`] (e.g. a
    /// `read_timeout`) into the spawned actor.
    async fn paired_with_config(config: ActorConfig) -> (ConnectionHandle, TcpStream) {
        let (handle, server, _client) = paired_by(DBMS_TCP_PROTOCOL_VERSION, config).await;
        (handle, server)
    }

    /// The actor's handle, the server side, and a second descriptor on the
    /// client's socket.
    async fn paired_by(
        revision: u64,
        config: ActorConfig,
    ) -> (ConnectionHandle, TcpStream, socket2::Socket) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let connect_fut = TcpStream::connect(addr);
        let accept_fut = async { listener.accept().await.unwrap().0 };
        let (client, server) = tokio::join!(connect_fut, accept_fut);
        let client = client.unwrap();
        let _ = client.set_nodelay(true);
        let _ = server.set_nodelay(true);
        let second = socket2::SockRef::from(&client).try_clone().unwrap();

        let hello = ServerHello {
            server_name: "mock".to_string(),
            version: (1, 0, 0),
            revision,
            timezone: None,
            display_name: None,
        };
        let stream = MaybeTlsStream::Plain(client);
        let handle = ConnectionActor::spawn_with_config(stream, hello, config);
        (handle, server, second)
    }

    /// Open an INSERT on `handle` against `server`.
    async fn open_insert(handle: &ConnectionHandle, server: &mut TcpStream) {
        let opener = handle.clone();
        let begin = tokio::spawn(async move {
            let sql = "INSERT INTO t FORMAT Native".into();
            opener
                .begin_insert("q".into(), sql, Vec::new(), Vec::new())
                .await
        });
        read_to_end_of_rows(server).await;
        write_schema_block(server, &[("n", "UInt64")]).await;
        begin.await.unwrap().expect("the INSERT opens");
    }

    /// The empty block that ends an INSERT's rows, and follows every Query.
    async fn end_of_rows() -> Vec<u8> {
        let mut block = Vec::new();
        writer::send_empty_block(&mut block, DBMS_TCP_PROTOCOL_VERSION)
            .await
            .unwrap();
        block
    }

    /// What the client sends up to and including the next empty block.
    async fn read_to_end_of_rows(server: &mut TcpStream) -> Vec<u8> {
        let end = end_of_rows().await;
        let mut sent = Vec::new();
        while !sent.ends_with(&end) {
            sent.extend(drain_client_bytes(server).await);
        }
        sent
    }

    /// Wait until the client's reader has taken all the server wrote. On the
    /// test's one thread it has then queued the packet too.
    async fn taken_by_the_reader(client: &socket2::Socket) {
        let mut byte = [std::mem::MaybeUninit::uninit()];
        let taken = async {
            while client.peek(&mut byte).is_ok_and(|unread| unread > 0) {
                tokio::task::yield_now().await;
            }
        };
        tokio::time::timeout(Duration::from_secs(10), taken)
            .await
            .expect("the reader takes what the server wrote");
    }

    /// Read one byte from the server side.
    async fn read_byte(server: &mut TcpStream) -> u8 {
        let mut buf = [0u8; 1];
        tokio::io::AsyncReadExt::read_exact(server, &mut buf)
            .await
            .unwrap();
        buf[0]
    }

    #[tokio::test]
    async fn ping_happy_path() {
        let (handle, mut server) = paired().await;

        // Server side: read the Ping varint, reply with Pong.
        let server_task = tokio::spawn(async move {
            let id = read_byte(&mut server).await;
            assert_eq!(u64::from(id), ClientPacketId::Ping as u64);
            server
                .write_var_uint(ServerPacketId::Pong as u64)
                .await
                .unwrap();
            server.flush().await.unwrap();
            // Hold the connection open so the read half stays usable;
            // dropping `server` here would close the socket and
            // poison the actor on the next read.
            server
        });

        handle.ping().await.expect("ping should succeed");
        assert!(handle.is_alive());

        // Release the server side; reader sub-task will exit on the
        // resulting socket close, but the test has already passed.
        let _server = server_task.await.unwrap();
    }

    #[tokio::test]
    async fn ping_during_reader_disconnect() {
        let (handle, server) = paired().await;

        // Drop the server side immediately. The reader sub-task will
        // observe EOF on its next read; the ping should surface as
        // an error and the handle should be poisoned.
        drop(server);

        let result = handle.ping().await;
        assert!(result.is_err(), "ping should fail after server hangup");
        assert!(
            !handle.is_alive(),
            "handle should be poisoned after reader-task exit"
        );
    }

    /// `WriteHalf` has no `Drop`, and the reader parks in `read_packet`
    /// until the server's own receive timeout, so without the explicit
    /// close and abort every recycled connection leaks a task, an FD and
    /// a socket.
    #[tokio::test]
    async fn dropping_the_last_handle_closes_the_socket_and_exits_the_reader() {
        use tokio::io::AsyncReadExt;
        let (handle, mut server) = paired().await;
        drop(handle);

        // A closed client side reads as EOF, not as a stall.
        let mut buf = [0u8; 64];
        let n = tokio::time::timeout(Duration::from_secs(2), server.read(&mut buf))
            .await
            .expect("the socket must close promptly, not wait on a server timeout")
            .expect("read after client close");
        assert_eq!(n, 0, "expected EOF on the server side, got {n} bytes");
    }

    /// `close` is the awaited form of the same shutdown, so callers that
    /// need the socket provably gone (the pool refusing a connection)
    /// have something to wait on.
    #[tokio::test]
    async fn close_waits_for_the_actor_and_is_idempotent() {
        use tokio::io::AsyncReadExt;
        let (handle, mut server) = paired().await;
        let second = handle.clone();

        handle.close().await.expect("close should succeed");

        let mut buf = [0u8; 64];
        let n = tokio::time::timeout(Duration::from_secs(2), server.read(&mut buf))
            .await
            .expect("close must have shut the socket down")
            .expect("read after close");
        assert_eq!(n, 0);

        // The control is already taken, so a second close is a no-op.
        second.close().await.expect("second close should be Ok");
    }

    #[tokio::test]
    async fn closing_answers_a_queued_command_as_not_sent() {
        use tokio::io::AsyncReadExt;
        let (handle, mut server) = paired().await;
        let running = handle.clone();
        let query = tokio::spawn(async move {
            running
                .execute_query("q".into(), "SELECT 1".into(), Vec::new(), Vec::new())
                .await
        });
        let mut buf = [0u8; 4096];
        assert!(server.read(&mut buf).await.expect("the Query packet") > 0);
        let kept = handle.clone();
        let mut ping = std::pin::pin!(kept.ping());
        std::future::poll_fn(|cx| {
            assert!(ping.as_mut().poll(cx).is_pending(), "the ping is queued");
            std::task::Poll::Ready(())
        })
        .await;

        handle.close().await.expect("close should succeed");

        let refused = ping.await.expect_err("the ping never ran");
        assert!(matches!(refused, Error::Transient(_)), "{refused:?}");
        let interrupted = query.await.unwrap().expect_err("the query was cut off");
        assert!(
            !interrupted.is_retriable(),
            "the server may have run it: {interrupted:?}"
        );
        assert!(is_retriable_transport(&interrupted), "{interrupted:?}");
        assert!(!kept.is_alive(), "a closed connection must not be reused");
    }

    /// The same split for a command given to a connection that has closed: one
    /// that starts work was not sent, and one inside an INSERT cut it off.
    #[tokio::test]
    async fn a_command_after_close_says_what_was_not_sent() {
        let (handle, _server) = paired().await;
        let kept = handle.clone();
        handle.close().await.expect("close should succeed");

        let text = String::new;
        for (what, unsent) in [
            ("ping", kept.ping().await),
            (
                "query",
                kept.execute_query(text(), text(), Vec::new(), Vec::new())
                    .await,
            ),
            (
                "insert",
                kept.begin_insert(text(), text(), Vec::new(), Vec::new())
                    .await
                    .map(drop),
            ),
            (
                "stream",
                kept.execute_stream_cursor(text(), text(), Vec::new(), Vec::new())
                    .await
                    .map(drop),
            ),
        ] {
            assert!(
                matches!(unsent, Err(Error::Transient(_))),
                "{what}: {unsent:?}"
            );
        }
        for (what, cut_off) in [
            ("block", kept.send_insert_block(Vec::new(), 1, 1).await),
            ("finish", kept.finish_insert().await),
        ] {
            let e = cut_off.expect_err(what);
            assert!(!e.is_retriable(), "{what}: {e:?}");
            assert!(is_retriable_transport(&e), "{what}: {e:?}");
            assert!(e.to_string().contains("may be stored"), "{what}: {e}");
        }
    }

    /// A connection that broke inside an INSERT is what every later command of
    /// that INSERT reports, not a session the caller never opened.
    #[tokio::test]
    async fn an_insert_on_a_broken_connection_keeps_blaming_the_connection() {
        use tokio::io::AsyncReadExt;
        let (handle, mut server) = paired().await;
        let server_task = tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            assert!(server.read(&mut buf).await.expect("the Query packet") > 0);
            write_schema_block(&mut server, &[("n", "UInt64")]).await;
        });
        handle
            .begin_insert(String::new(), "INSERT".into(), Vec::new(), Vec::new())
            .await
            .expect("the INSERT opens");
        server_task.await.expect("the server hangs up");

        for attempt in ["the commit", "the commit asked again"] {
            let e = handle.finish_insert().await.expect_err(attempt);
            assert!(is_retriable_transport(&e), "{attempt}: {e:?}");
            assert!(e.to_string().contains("may be stored"), "{attempt}: {e}");
        }
    }

    /// An INSERT command on a broken connection that has no INSERT is misuse,
    /// and says nothing about stored rows.
    #[tokio::test]
    async fn an_insert_never_opened_is_not_blamed_on_the_connection() {
        let (handle, _server) = paired().await;
        handle.poison();
        for e in [
            handle.finish_insert().await,
            handle.send_insert_block(Vec::new(), 1, 1).await,
        ] {
            let e = e.expect_err("no INSERT is open");
            assert!(
                matches!(&e, Error::Custom(why) if why.contains("no INSERT")),
                "{e:?}"
            );
        }
    }

    #[test]
    fn only_a_command_that_starts_work_is_refused_as_retriable() {
        let refused = |build: fn(oneshot::Sender<Result<()>>) -> ConnectionCmd| {
            let (reply, mut rx) = oneshot::channel();
            refuse_unsent(build(reply), "tcp: connection is closed; command not sent");
            rx.try_recv().expect("answered").expect_err("refused")
        };
        let ping = refused(|reply| ConnectionCmd::Ping { reply });
        let query = refused(|reply| ConnectionCmd::ExecuteQuery {
            query_id: String::new(),
            query: String::new(),
            extra_settings: Vec::new(),
            params: Vec::new(),
            reply,
        });
        let block = refused(|reply| ConnectionCmd::SendInsertBlock {
            column_bytes: Vec::new(),
            num_columns: 1,
            num_rows: 1,
            reply,
        });
        let finish = refused(|reply| ConnectionCmd::FinishInsert { limit: None, reply });
        let stream = refused(|issued| ConnectionCmd::ExecuteStream {
            query_id: String::new(),
            query: String::new(),
            extra_settings: Vec::new(),
            params: Vec::new(),
            issued,
            results: mpsc::channel(1).0,
        });
        let (reply, mut rx) = oneshot::channel();
        refuse_unsent(
            ConnectionCmd::BeginInsert {
                query_id: String::new(),
                query: String::new(),
                extra_settings: Vec::new(),
                params: Vec::new(),
                reply,
            },
            "tcp: connection is closed; command not sent",
        );
        let begin = rx.try_recv().expect("answered").expect_err("refused");

        assert!(stream.is_retriable(), "{stream:?}");
        assert!(begin.is_retriable(), "{begin:?}");
        assert!(ping.is_retriable(), "{ping:?}");
        assert!(query.is_retriable(), "{query:?}");
        for cut_off in [block, finish] {
            assert!(!cut_off.is_retriable(), "{cut_off:?}");
            assert!(is_retriable_transport(&cut_off), "{cut_off:?}");
            assert!(cut_off.to_string().contains("may be stored"), "{cut_off}");
        }
    }

    /// A server that ignores Cancel must not hold the actor, and thereby
    /// its pool slot, past [`DRAIN_TIMEOUT`]. The connection is poisoned
    /// so the pool refuses it rather than handing on a stream pointer
    /// parked mid-result.
    ///
    /// Every wait here is driven explicitly -- a real socket read, or
    /// [`tokio::time::advance`]. Nothing may wait on a timer firing by
    /// itself: auto-advance is skipped whenever the driver was woken
    /// (tokio `runtime/time/mod.rs`, `park_thread_timeout`), and the
    /// reader sub-task's registered socket read makes that routine under
    /// load, so a `tokio::time::timeout` here hangs instead of firing.
    #[tokio::test(start_paused = true)]
    async fn drain_timeout_poisons_when_cancel_is_ignored() {
        use tokio::io::AsyncReadExt;
        let (handle, mut server) = paired().await;

        let cancel_handle = handle.clone();
        let exec = tokio::spawn(async move {
            cancel_handle
                .execute_query(
                    "q_drain".into(),
                    "SELECT sleep(9)".into(),
                    Vec::new(),
                    Vec::new(),
                )
                .await
        });

        // The Query packet reaching the server proves the actor is past
        // `issue_query` and sitting in its drain loop.
        let mut buf = [0u8; 4096];
        let n = server.read(&mut buf).await.expect("the Query packet");
        assert!(n > 0, "the actor must have issued the query");

        // Aborting drops the reply receiver, which is the caller-gone
        // path: Cancel, then the bounded drain. The server stays silent,
        // so the drain can only end on its own timeout.
        exec.abort();

        for _ in 0..10 {
            if !handle.is_alive() {
                break;
            }
            tokio::time::advance(DRAIN_TIMEOUT).await;
            tokio::task::yield_now().await;
        }
        assert!(
            !handle.is_alive(),
            "a drain that never reaches EndOfStream must poison the connection"
        );

        drop(server);
    }

    /// A server that stops reading fills the socket buffers and parks the
    /// write for the kernel's whole retransmission window. `read_timeout` is
    /// the per-operation I/O deadline, so it must bound the write too, and
    /// the half-written frame means the connection cannot be reused.
    #[tokio::test]
    async fn a_block_write_that_outlasts_read_timeout_times_out_and_poisons() {
        use tokio::io::AsyncReadExt;
        let (handle, mut server) = paired_with_config(ActorConfig {
            read_timeout: Some(Duration::from_millis(300)),
            ..ActorConfig::default()
        })
        .await;

        let opener = handle.clone();
        let begin = tokio::spawn(async move {
            opener
                .begin_insert(
                    "q_stall".into(),
                    "INSERT INTO t FORMAT Native".into(),
                    Vec::new(),
                    Vec::new(),
                )
                .await
        });
        let mut buf = [0u8; 4096];
        let n = server.read(&mut buf).await.expect("the Query packet");
        assert!(n > 0);
        write_schema_block(&mut server, &[("n", "UInt64")]).await;
        begin.await.unwrap().expect("the INSERT opens");

        // Far past any loopback socket buffer, and the server never reads.
        let block = vec![0u8; 64 * 1024 * 1024];
        let err = tokio::time::timeout(
            Duration::from_secs(10),
            handle.send_insert_block(block, 1, 1),
        )
        .await
        .expect("the write must stop at read_timeout, not wait on the peer")
        .expect_err("a stalled write is an error");
        assert!(matches!(err, Error::TimedOut), "got {err:?}");
        assert!(
            !handle.is_alive(),
            "a half-written frame poisons the connection"
        );
        drop(server);
    }

    /// The Query packet and its terminator are writes like any other: a peer
    /// that stops reading must not park the actor past `read_timeout`.
    #[tokio::test]
    async fn a_query_write_that_outlasts_read_timeout_times_out_and_poisons() {
        let (handle, server) = paired_with_config(ActorConfig {
            read_timeout: Some(Duration::from_millis(300)),
            ..ActorConfig::default()
        })
        .await;

        // Far past any loopback socket buffer, and the server never reads.
        let query = format!("SELECT '{}'", "x".repeat(64 * 1024 * 1024));
        let err = tokio::time::timeout(
            Duration::from_secs(10),
            handle.execute_query("q_stall".into(), query, Vec::new(), Vec::new()),
        )
        .await
        .expect("the write must stop at read_timeout, not wait on the peer")
        .expect_err("a stalled write is an error");
        assert!(matches!(err, Error::TimedOut), "got {err:?}");
        assert!(
            !handle.is_alive(),
            "a half-written query poisons the connection"
        );
        drop(server);
    }

    /// Shutdown flushes whatever a timed-out write left in the buffer. A peer
    /// that never reads would hold that flush, the actor task and the fd for
    /// the kernel's retransmission window unless the close is bounded.
    #[tokio::test]
    async fn closing_a_connection_whose_peer_stopped_reading_is_bounded() {
        use tokio::io::AsyncReadExt;
        let (handle, mut server) = paired_with_config(ActorConfig {
            read_timeout: Some(Duration::from_millis(200)),
            ..ActorConfig::default()
        })
        .await;

        let opener = handle.clone();
        let begin = tokio::spawn(async move {
            opener
                .begin_insert(
                    "q_close".into(),
                    "INSERT INTO t FORMAT Native".into(),
                    Vec::new(),
                    Vec::new(),
                )
                .await
        });
        let mut buf = [0u8; 4096];
        let n = server.read(&mut buf).await.expect("the Query packet");
        assert!(n > 0);
        write_schema_block(&mut server, &[("n", "UInt64")]).await;
        begin.await.unwrap().expect("the INSERT opens");

        // Blocks under the 64 KiB write buffer flush quickly until the kernel
        // buffers fill. The block that hits the wall times out with its bytes
        // still in the buffer, which is what shutdown then has to flush.
        let mut sent = 0;
        let err = loop {
            match handle.send_insert_block(vec![0u8; 32 * 1024], 1, 1).await {
                Ok(()) => sent += 1,
                Err(e) => break e,
            }
            assert!(sent < 10_000, "the kernel buffers never filled");
        };
        assert!(matches!(err, Error::TimedOut), "got {err:?}");

        let started = tokio::time::Instant::now();
        tokio::time::timeout(SHUTDOWN_TIMEOUT * 2, handle.close())
            .await
            .expect("close must give up on a peer that is not reading")
            .expect("the actor exits cleanly");
        assert!(
            started.elapsed() >= SHUTDOWN_TIMEOUT,
            "the flush had nowhere to go, so close waited out its bound: {:?}",
            started.elapsed()
        );

        // The socket is released: draining what was sent ends in EOF or reset.
        let mut sink = Vec::new();
        let _ = tokio::time::timeout(Duration::from_secs(5), server.read_to_end(&mut sink))
            .await
            .expect("the server must see the connection end");
    }

    /// A server that rejects an INSERT and then goes away poisons the
    /// connection through the reader, but the rejection is already queued. The
    /// caller must see it, not a cut-off a retry loop would replay, and a reset
    /// must not hide it behind the write that failed.
    #[tokio::test]
    async fn an_insert_rejection_queued_before_a_close_still_reaches_the_caller() {
        let mut wrong = Vec::new();
        // (finish or send, reset or half-close, the reader has seen the close)
        for (finish, reset, seen) in [
            (false, false, true),
            (true, false, true),
            (false, true, true),
            (true, true, true),
            (false, true, false),
            (true, true, false),
        ] {
            let (handle, mut server) = paired().await;
            open_insert(&handle, &mut server).await;
            write_exception(&mut server, 469, "constraint violated").await;
            if reset {
                socket2::SockRef::from(&server)
                    .set_linger(Some(Duration::ZERO))
                    .unwrap();
                drop(server);
            } else {
                server.shutdown().await.unwrap();
            }
            if seen {
                tokio::time::timeout(Duration::from_secs(2), async {
                    while handle.is_alive() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("the reader poisons the connection on the close");
            }

            let outcome = if finish {
                handle.finish_insert().await
            } else {
                handle.send_insert_block(Vec::new(), 1, 0).await
            };
            let err = outcome.expect_err("the buffered rejection must surface");
            if !matches!(err, Error::ServerException { code: 469, .. }) || err.is_retriable() {
                wrong.push(format!(
                    "finish {finish}, reset {reset}, seen {seen}: {err:?}"
                ));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// The fault under a cut-off INSERT stays its source, so a caller can still
    /// read the OS code or the TLS alert, and its kind is kept.
    #[test]
    fn a_cut_off_insert_keeps_the_fault_as_its_source() {
        use std::error::Error as _;

        let reset = std::io::Error::from_raw_os_error(104);
        let kind = reset.kind();
        let undecodable = Error::BadResponse("tcp: unknown server packet id 127".into());
        for (fault, kind, code) in [
            (Error::from(reset), kind, Some(104)),
            (undecodable, std::io::ErrorKind::InvalidData, None),
        ] {
            let text = fault.to_string();
            let Error::Other(cut) = may_be_stored(fault) else {
                panic!("{text}: an I/O error, whatever the fault")
            };
            let cut = cut.downcast::<std::io::Error>().expect("an I/O error");
            assert_eq!(cut.kind(), kind, "{text}");
            assert!(cut.to_string().starts_with(&text), "{cut}");
            let source = cut.source().expect("the fault is the source");
            assert_eq!(source.to_string(), text);
            let io = source.downcast_ref::<std::io::Error>();
            assert_eq!(io.and_then(std::io::Error::raw_os_error), code, "{text}");
        }
    }

    /// `(caller's bound, read timeout, seconds waited)` for the end of an INSERT
    /// whose last write the server never takes: the caller's bound covers all
    /// of it, and the read timeout bounds the write where the caller gave none.
    #[tokio::test]
    async fn the_callers_bound_beats_the_read_timeout_at_the_end_of_an_insert() {
        use std::io::Write as _;

        let mut wrong = Vec::new();
        for (limit, read_timeout, due) in [
            (Some(45), Some(5), 45),
            (Some(45), None, 45),
            (None, Some(60), 60),
        ] {
            let config = ActorConfig {
                read_timeout: read_timeout.map(Duration::from_secs),
                ..ActorConfig::default()
            };
            let (handle, mut server, mut client) =
                paired_by(DBMS_TCP_PROTOCOL_VERSION, config).await;
            open_insert(&handle, &mut server).await;
            // A fixed size, which the kernel doesn't grow once it is full.
            client.set_send_buffer_size(16 * 1024).unwrap();
            // Until the kernel takes no more, once it has passed on what it can.
            let zeros = vec![0; 65536];
            let mut quiet = 0;
            while quiet < 3 {
                quiet += 1;
                while client.write(&zeros).is_ok_and(|n| n > 0) {
                    quiet = 0;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }

            // Nothing is left on the socket, so only the timers move the clock.
            tokio::time::pause();
            let began = tokio::time::Instant::now();
            let ended = tokio::time::timeout(
                Duration::from_secs(600),
                handle.finish_insert_within(limit.map(Duration::from_secs)),
            )
            .await;
            let waited = began.elapsed().as_secs();
            tokio::time::resume();
            if !matches!(ended, Ok(Err(Error::TimedOut))) || waited != due || handle.is_alive() {
                wrong.push(format!(
                    "limit {limit:?}, read timeout {read_timeout:?}: {waited} s, {ended:?}"
                ));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// A poisoned connection may still hold the previous answer on the wire,
    /// so a command queued behind the poisoning one must be refused unsent.
    #[tokio::test]
    async fn a_command_on_a_poisoned_connection_is_refused_without_a_write() {
        use tokio::io::AsyncReadExt;
        let (handle, mut server) = paired().await;
        handle.poison();

        let err = tokio::time::timeout(Duration::from_secs(2), handle.ping())
            .await
            .expect("a poisoned connection must answer, not wait on the server")
            .expect_err("the ping must be refused");
        assert!(
            err.is_retriable(),
            "a fresh connection may succeed: {err:?}"
        );

        drop(handle);
        let mut rest = Vec::new();
        server.read_to_end(&mut rest).await.unwrap();
        assert!(rest.is_empty(), "nothing may reach the wire: {rest:?}");
    }

    /// A caller that drops `begin_insert` after the Query packet went out
    /// cannot be told the INSERT opened, so the actor lands in `InsertActive`
    /// with nobody to finish it. The handle goes back to the pool at once, so
    /// it must already be poisoned or the next borrower gets "actor busy".
    #[tokio::test]
    async fn dropping_begin_insert_in_flight_poisons_the_connection() {
        use tokio::io::AsyncReadExt;
        let (handle, mut server) = paired().await;

        let opener = handle.clone();
        let begin = tokio::spawn(async move {
            opener
                .begin_insert(
                    "q_cancel".into(),
                    "INSERT INTO t FORMAT Native".into(),
                    Vec::new(),
                    Vec::new(),
                )
                .await
        });

        // The Query packet reaching the server proves the command is in flight.
        let mut buf = [0u8; 4096];
        let n = server.read(&mut buf).await.expect("the Query packet");
        assert!(n > 0, "the actor must have issued the query");

        begin.abort();
        let _ = begin.await;

        assert!(
            !handle.is_alive(),
            "a begin_insert the caller abandoned must poison the connection"
        );
    }

    /// The pool hands the same connection to the next caller, so a
    /// cursor dropped mid-stream has to leave the socket on a clean
    /// packet boundary.
    #[tokio::test]
    async fn dropping_the_cursor_cancels_and_leaves_the_connection_reusable() {
        let (handle, mut server) = paired().await;

        let server_task = tokio::spawn(async move {
            use tokio::io::AsyncReadExt;
            let _drained = drain_client_bytes(&mut server).await;
            write_schema_block(&mut server, &[("n", "UInt64")]).await;
            write_uint64_payload_block(&mut server, &[1, 2, 3]).await;

            // Wait for the Cancel the cursor drop triggers, then answer
            // EndOfStream so the actor's drain completes.
            let mut chunk = [0u8; 4096];
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            let mut saw_cancel = false;
            while tokio::time::Instant::now() < deadline {
                let left = deadline.saturating_duration_since(tokio::time::Instant::now());
                match tokio::time::timeout(left, server.read(&mut chunk)).await {
                    Ok(Ok(0)) => break,
                    Ok(Ok(n)) => {
                        if chunk[..n].contains(&(ClientPacketId::Cancel as u8)) {
                            saw_cancel = true;
                            break;
                        }
                    }
                    _ => break,
                }
            }
            assert!(saw_cancel, "dropping the cursor must send Cancel");
            server
                .write_var_uint(ServerPacketId::EndOfStream as u64)
                .await
                .unwrap();
            server.flush().await.unwrap();

            // Then serve the follow-up Ping.
            let id = read_byte(&mut server).await;
            assert_eq!(u64::from(id), ClientPacketId::Ping as u64);
            server
                .write_var_uint(ServerPacketId::Pong as u64)
                .await
                .unwrap();
            server.flush().await.unwrap();
            server
        });

        let mut cursor = handle
            .execute_stream_cursor(
                "rs_drop".into(),
                "SELECT number AS n FROM numbers(3)".into(),
                Vec::new(),
                Vec::new(),
            )
            .await
            .expect("execute_stream_cursor should succeed");
        // Take the schema block only, then abandon the stream.
        let schema = cursor.next_block().await.unwrap().expect("schema block");
        assert_eq!(schema.num_rows, 0);
        drop(cursor);

        handle
            .ping()
            .await
            .expect("the connection must be reusable after a cursor drop");
        assert!(handle.is_alive());

        let _server = server_task.await.unwrap();
    }

    /// One oversized block would hold the actor for its whole socket
    /// write, so it is rejected before any byte goes on the wire and the
    /// session stays open for a smaller one.
    #[tokio::test]
    async fn send_insert_block_rejects_oversized_block_and_stays_in_insert() {
        let (handle, mut server) = paired().await;

        let server_task = tokio::spawn(async move {
            let _drained = drain_client_bytes(&mut server).await;
            write_schema_block(&mut server, &[("n", "UInt64")]).await;
            server
        });

        handle
            .begin_insert(
                "q_big".into(),
                "INSERT INTO t FORMAT Native".into(),
                Vec::new(),
                Vec::new(),
            )
            .await
            .expect("begin_insert should succeed");

        let err = handle
            .send_insert_block(vec![0u8; MAX_INSERT_BLOCK_BYTES + 1], 1, 1)
            .await
            .expect_err("an oversized block must be refused");
        match err {
            Error::Custom(msg) => assert!(msg.contains("exceeds the"), "got {msg}"),
            other => panic!("expected Custom, got {other:?}"),
        }

        // Still in InsertActive: a normal block is accepted.
        handle
            .send_insert_block(Vec::new(), 1, 0)
            .await
            .expect("the session must survive a refused block");
        assert!(handle.is_alive());

        let _server = server_task.await.unwrap();
    }

    /// A SELECT issued during an INSERT is caller misuse; the cursor
    /// must surface it rather than hang, and the actor must survive.
    #[tokio::test]
    async fn execute_stream_during_insert_fails_before_a_cursor_is_returned() {
        let (handle, mut server) = paired().await;

        let server_task = tokio::spawn(async move {
            let _drained = drain_client_bytes(&mut server).await;
            write_schema_block(&mut server, &[("n", "UInt64")]).await;
            server
        });

        handle
            .begin_insert(
                "q_busy_stream".into(),
                "INSERT INTO t FORMAT Native".into(),
                Vec::new(),
                Vec::new(),
            )
            .await
            .expect("begin_insert should succeed");

        // The cursor is handed back only once the query is issued, so the
        // misuse is the call's own error and a retry policy can act on it.
        let mut opening = std::pin::pin!(handle.execute_stream_cursor(
            "rs_busy".into(),
            "SELECT 1".into(),
            Vec::new(),
            Vec::new()
        ));
        tokio::select! {
            biased;
            _ = &mut opening => panic!("the actor has not run yet"),
            () = std::future::ready(()) => {}
        }
        assert!(handle.has_open_cursor(), "an opening stream holds on");
        let Err(err) = opening.await else {
            panic!("a SELECT during an INSERT must fail before a cursor is returned");
        };
        assert!(!handle.has_open_cursor(), "a refused stream lets go");
        match err {
            Error::Custom(msg) => assert!(msg.contains("busy in INSERT"), "got {msg}"),
            other => panic!("expected Custom, got {other:?}"),
        }
        assert!(handle.is_alive(), "misuse must not poison the connection");

        let _server = server_task.await.unwrap();
    }

    /// An INSERT refused before its schema block has sent no rows, so the
    /// actor stays in Idle and the connection stays poolable.
    #[tokio::test]
    async fn begin_insert_exception_leaves_actor_idle_and_alive() {
        let (handle, mut server) = paired().await;

        let server_task = tokio::spawn(async move {
            let _drained = drain_client_bytes(&mut server).await;
            write_exception(&mut server, 60, "no such table").await;
            // Then answer the Ping that proves the actor is Idle.
            let id = read_byte(&mut server).await;
            assert_eq!(u64::from(id), ClientPacketId::Ping as u64);
            server
                .write_var_uint(ServerPacketId::Pong as u64)
                .await
                .unwrap();
            server.flush().await.unwrap();
            server
        });

        let err = handle
            .begin_insert(
                "q_reject".into(),
                "INSERT INTO nope FORMAT Native".into(),
                Vec::new(),
                Vec::new(),
            )
            .await
            .expect_err("the server rejected the INSERT");
        match err {
            Error::ServerException { code, .. } => assert_eq!(code, 60),
            other => panic!("expected ServerException, got {other:?}"),
        }

        assert!(handle.is_alive(), "a rejection must not poison");
        handle
            .ping()
            .await
            .expect("the actor must be back in Idle after a rejected INSERT");

        let _server = server_task.await.unwrap();
    }

    #[tokio::test]
    async fn double_drop_safety() {
        let (handle, mut server) = paired().await;

        let clone = handle.clone();
        let ping_fut = tokio::spawn(async move { clone.ping().await });

        // Read the Ping byte to confirm the actor sent it, and reply only
        // once the other handle is gone.
        let (dropped, saw_drop) = oneshot::channel();
        let server_task = tokio::spawn(async move {
            let _ = read_byte(&mut server).await;
            saw_drop.await.unwrap();
            server
                .write_var_uint(ServerPacketId::Pong as u64)
                .await
                .unwrap();
            server.flush().await.unwrap();
            server
        });

        // Drop the original handle while the ping is in flight; the
        // worker stays alive because the spawned ping-future still
        // holds its own clone.
        drop(handle);
        dropped.send(()).unwrap();

        let ping_result = ping_fut.await.unwrap();
        assert!(
            ping_result.is_ok(),
            "ping should still succeed: {ping_result:?}"
        );

        let _server = server_task.await.unwrap();
    }

    // -----------------------------------------------------------------
    // ExecuteQuery
    // -----------------------------------------------------------------

    /// What the client has written, waiting for the first of it.
    async fn drain_client_bytes(server: &mut TcpStream) -> Vec<u8> {
        use tokio::io::AsyncReadExt;
        let mut chunk = [0u8; 4096];
        let first = tokio::time::timeout(Duration::from_secs(10), server.read(&mut chunk));
        let n = first.await.expect("the client writes").expect("a read");
        assert_ne!(n, 0, "the client closed the connection");
        let mut sent = chunk[..n].to_vec();
        while let Ok(n @ 1..) = server.try_read(&mut chunk) {
            sent.extend_from_slice(&chunk[..n]);
        }
        sent
    }

    #[tokio::test]
    async fn execute_query_happy_path() {
        let (handle, mut server) = paired().await;

        // Server side: swallow whatever the client writes, then send
        // EndOfStream so do_execute_query returns Ok.
        let server_task = tokio::spawn(async move {
            let _drained = drain_client_bytes(&mut server).await;
            server
                .write_var_uint(ServerPacketId::EndOfStream as u64)
                .await
                .unwrap();
            server.flush().await.unwrap();
            server
        });

        let result = handle
            .execute_query("q1".into(), "SELECT 1".into(), Vec::new(), Vec::new())
            .await;
        assert!(result.is_ok(), "execute_query should succeed: {result:?}");
        assert!(handle.is_alive());

        let _server = server_task.await.unwrap();
    }

    /// `ClientInfo` names the revision this client advertised in its Hello,
    /// as the cpp client does, not a higher one the server reports.
    #[tokio::test]
    async fn client_info_carries_the_advertised_revision_not_the_servers() {
        use crate::native::io::ClickHouseRead;
        use tokio::io::AsyncReadExt;

        let (handle, mut server) = paired_at_revision(DBMS_TCP_PROTOCOL_VERSION + 4).await;

        let server_task = tokio::spawn(async move {
            assert_eq!(
                server.read_var_uint().await.unwrap(),
                ClientPacketId::Query as u64
            );
            assert_eq!(server.read_utf8_string().await.unwrap(), "q1");
            // `ClientInfo` in wire order, up to the revision.
            let _query_kind = read_byte(&mut server).await;
            for field in ["initial_user", "initial_query_id", "initial_address"] {
                server.read_utf8_string().await.expect(field);
            }
            let _initial_query_start_time = server.read_i64_le().await.unwrap();
            let _iface_type = read_byte(&mut server).await;
            for field in ["os_user", "client_hostname", "client_name"] {
                server.read_utf8_string().await.expect(field);
            }
            let _major = server.read_var_uint().await.unwrap();
            let _minor = server.read_var_uint().await.unwrap();
            let client_revision = server.read_var_uint().await.unwrap();
            server
                .write_var_uint(ServerPacketId::EndOfStream as u64)
                .await
                .unwrap();
            server.flush().await.unwrap();
            (server, client_revision)
        });

        handle
            .execute_query("q1".into(), "SELECT 1".into(), Vec::new(), Vec::new())
            .await
            .expect("the query runs to EndOfStream");
        let (_server, client_revision) = server_task.await.unwrap();
        assert_eq!(client_revision, DBMS_TCP_PROTOCOL_VERSION);
    }

    #[tokio::test]
    async fn execute_query_surfaces_server_exception() {
        let (handle, mut server) = paired().await;

        // Server side: drain client bytes, then write a query Exception
        // and NOTHING after it. A real server does not send EndOfStream
        // after a query Exception (it is terminal), so the actor must
        // surface the error promptly WITHOUT draining. If it drained, it
        // would block until DRAIN_TIMEOUT and then poison the
        // connection -- which the is_alive assertion below would catch.
        let server_task = tokio::spawn(async move {
            let _drained = drain_client_bytes(&mut server).await;
            write_exception(&mut server, 60, "table not found").await;
            server
        });

        let err = handle
            .execute_query(
                "q2".into(),
                "SELECT * FROM nope".into(),
                Vec::new(),
                Vec::new(),
            )
            .await
            .expect_err("expected server Exception to surface");
        match err {
            Error::ServerException { code, .. } => assert_eq!(code, 60),
            other => panic!("expected ServerException, got {other:?}"),
        }
        // A query Exception is terminal and non-fatal: the connection
        // stays alive and reusable (NOT poisoned, NOT drained).
        assert!(
            handle.is_alive(),
            "connection should remain alive after a server Exception"
        );

        let _server = server_task.await.unwrap();
    }

    #[tokio::test]
    async fn execute_query_cancel_on_reply_drop() {
        let (handle, mut server) = paired().await;

        // Answers the Cancel, once it has seen the query and then the Cancel.
        let (queried, saw_query) = oneshot::channel();
        let server_task = tokio::spawn(async move {
            read_to_end_of_rows(&mut server).await;
            queried.send(()).unwrap();
            assert_eq!(
                drain_client_bytes(&mut server).await,
                [ClientPacketId::Cancel as u8]
            );
            server
                .write_var_uint(ServerPacketId::EndOfStream as u64)
                .await
                .unwrap();
            server.flush().await.unwrap();
            server
        });

        // Dropping the future drops the oneshot receiver, the cancel path.
        let exec = handle.execute_query(
            "qcancel".into(),
            "SELECT sleep(10)".into(),
            Vec::new(),
            Vec::new(),
        );
        tokio::select! {
            done = exec => panic!("no answer was sent: {done:?}"),
            seen = saw_query => seen.unwrap(),
        }
        let mut server = server_task.await.unwrap();

        // The actor must still be alive (not poisoned) and the
        // connection still usable -- prove it by reusing the same
        // handle for a ping.
        assert!(
            handle.is_alive(),
            "handle should remain alive after a successful cancel-and-drain"
        );

        // Drive a ping over the same connection. The server-side task
        // now answers Pong; the actor must see it cleanly.
        let ping_server_task = tokio::spawn(async move {
            let id = read_byte(&mut server).await;
            assert_eq!(u64::from(id), ClientPacketId::Ping as u64);
            server
                .write_var_uint(ServerPacketId::Pong as u64)
                .await
                .unwrap();
            server.flush().await.unwrap();
            server
        });
        handle
            .ping()
            .await
            .expect("connection should be reusable after cancel");
        let _server = ping_server_task.await.unwrap();
    }

    // -----------------------------------------------------------------
    // INSERT lifecycle (BeginInsert / SendInsertBlock / FinishInsert)
    // -----------------------------------------------------------------

    #[tokio::test]
    async fn insert_state_machine_rejects_ping_when_busy() {
        let (handle, mut server) = paired().await;

        // Server side: drain the BeginInsert Query bytes, send the
        // schema block, then hold the connection open so the actor
        // sits in InsertActive while we issue the ping.
        let server_task = tokio::spawn(async move {
            let _drained = drain_client_bytes(&mut server).await;
            write_schema_block(&mut server, &[("n", "UInt64")]).await;
            server
        });

        // Drive BeginInsert; the call returns once the schema block
        // arrives.
        let headers = handle
            .begin_insert(
                "q_busy".into(),
                "INSERT INTO t FORMAT Native".into(),
                Vec::new(),
                Vec::new(),
            )
            .await
            .expect("begin_insert should succeed against scripted server");
        assert_eq!(headers, vec![("n".to_string(), "UInt64".to_string())]);

        // Ping while busy -- must reject without exiting InsertActive.
        let err = handle
            .ping()
            .await
            .expect_err("ping during InsertActive must error");
        match err {
            Error::Custom(msg) => assert!(
                msg.contains("busy"),
                "expected 'busy' in ping error, got {msg}"
            ),
            other => panic!("expected Custom busy error, got {other:?}"),
        }
        assert!(handle.is_alive());

        let _server = server_task.await.unwrap();
    }

    #[tokio::test]
    async fn send_insert_block_without_begin_errs() {
        let (handle, _server) = paired().await;

        let err = handle
            .send_insert_block(Vec::new(), 0, 0)
            .await
            .expect_err("send_insert_block in Idle must error");
        match err {
            Error::Custom(msg) => assert!(
                msg.contains("no INSERT session"),
                "expected 'no INSERT session' in error, got {msg}"
            ),
            other => panic!("expected Custom error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn finish_insert_returns_to_idle() {
        let (handle, mut server) = paired().await;

        // Server side: drain BeginInsert bytes, send schema block.
        // Then drain SendInsertBlock + FinishInsert bytes, send
        // EndOfStream so do_finish_insert returns Ok. Finally
        // answer the post-finish Ping with Pong.
        let server_task = tokio::spawn(async move {
            read_to_end_of_rows(&mut server).await;
            write_schema_block(&mut server, &[("n", "UInt64")]).await;
            // The block, then the end of the rows.
            read_to_end_of_rows(&mut server).await;
            server
                .write_var_uint(ServerPacketId::EndOfStream as u64)
                .await
                .unwrap();
            server.flush().await.unwrap();
            // Now serve the Ping that follows: read the Ping varint
            // and reply Pong.
            let id = read_byte(&mut server).await;
            assert_eq!(u64::from(id), ClientPacketId::Ping as u64);
            server
                .write_var_uint(ServerPacketId::Pong as u64)
                .await
                .unwrap();
            server.flush().await.unwrap();
            server
        });

        let headers = handle
            .begin_insert(
                "q_finish".into(),
                "INSERT INTO t FORMAT Native".into(),
                Vec::new(),
                Vec::new(),
            )
            .await
            .expect("begin_insert should succeed");
        assert_eq!(headers.len(), 1);

        // Send one (empty) block -- the actor is a transport here,
        // it does not validate the payload.
        handle
            .send_insert_block(Vec::new(), 1, 0)
            .await
            .expect("send_insert_block should succeed");

        handle
            .finish_insert()
            .await
            .expect("finish_insert should return Ok on EndOfStream");

        // Prove the actor returned to Idle: a Ping must now succeed.
        handle
            .ping()
            .await
            .expect("connection should be reusable after finish_insert");
        assert!(handle.is_alive());

        let _server = server_task.await.unwrap();
    }

    #[tokio::test]
    async fn full_duplex_exception_aborts_send() {
        let (handle, mut server) = paired().await;

        open_insert(&handle, &mut server).await;
        write_exception(&mut server, 241, "MEMORY_LIMIT_EXCEEDED").await;

        // Blocks go out until the reader has queued the Exception.
        let send = async {
            loop {
                if let Err(e) = handle.send_insert_block(Vec::new(), 1, 0).await {
                    break e;
                }
                tokio::task::yield_now().await;
            }
        };
        let err = tokio::time::timeout(Duration::from_secs(30), send)
            .await
            .expect("send_insert_block must surface the queued Exception");
        match err {
            Error::ServerException { code, .. } => assert_eq!(code, 241),
            other => panic!("expected ServerException(241), got {other:?}"),
        }

        assert!(
            !handle.is_alive(),
            "the rows have no terminator, so the pool must not reuse the connection"
        );
    }

    /// The server may close the socket after refusing an INSERT's rows, so the
    /// connection is poisoned whether the refusal is queued before the rows end
    /// or answers their terminator, with a limit on the finish or without.
    #[tokio::test]
    async fn a_refused_insert_poisons_its_connection() {
        for (queued_first, limit) in [
            (true, None),
            (false, None),
            (true, Some(Duration::from_secs(5))),
            (false, Some(Duration::from_secs(5))),
        ] {
            let (handle, mut server, client) =
                paired_by(DBMS_TCP_PROTOCOL_VERSION, ActorConfig::default()).await;
            open_insert(&handle, &mut server).await;
            let err = if queued_first {
                write_exception(&mut server, 469, "constraint violated").await;
                taken_by_the_reader(&client).await;
                handle.finish_insert_within(limit).await
            } else {
                let finishing = handle.clone();
                let finish =
                    tokio::spawn(async move { finishing.finish_insert_within(limit).await });
                assert_eq!(read_to_end_of_rows(&mut server).await, end_of_rows().await);
                write_exception(&mut server, 469, "constraint violated").await;
                finish.await.unwrap()
            }
            .expect_err("the INSERT failed");
            assert!(
                matches!(err, Error::ServerException { code: 469, .. }),
                "{err:?}"
            );
            assert!(!handle.is_alive(), "queued {queued_first}, {limit:?}");

            // A refusal already queued ends the INSERT without ending its rows.
            if queued_first {
                handle.close().await.unwrap();
                let mut sent = Vec::new();
                tokio::io::AsyncReadExt::read_to_end(&mut server, &mut sent)
                    .await
                    .unwrap();
                assert_eq!(sent, [] as [u8; 0], "{limit:?}");
            }
        }
    }

    /// A block send or finish the caller gave up on leaves the rows unaccounted
    /// for, so no later finish succeeds and nothing more goes on the wire.
    #[tokio::test]
    async fn an_abandoned_insert_call_fails_the_finish_after_it() {
        #[derive(Clone, Copy, Debug)]
        enum Call {
            Block,
            Finish,
        }
        /// How far the call got before its caller dropped it.
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum Reached {
            FullChannel,
            Queue,
            Wire,
        }

        for call in [Call::Block, Call::Finish] {
            for reached in [Reached::FullChannel, Reached::Queue, Reached::Wire] {
                let case = format!("{call:?}, {reached:?}");
                let (handle, mut server) = paired().await;
                open_insert(&handle, &mut server).await;
                // Nothing yields here, so the actor takes none of these and the
                // command channel stays full.
                if reached == Reached::FullChannel {
                    for _ in 0..DEFAULT_CMD_CHANNEL {
                        let (reply, _) = oneshot::channel();
                        let filler = ConnectionCmd::Ping { reply };
                        handle.inner.send(filler).await.expect("room");
                    }
                }
                let mut given_up = Box::pin(async {
                    match call {
                        Call::Block => handle.send_insert_block(Vec::new(), 1, 0).await,
                        Call::Finish => handle.finish_insert().await,
                    }
                });
                tokio::select! {
                    biased;
                    done = &mut given_up => panic!("{case}: not waiting: {done:?}"),
                    () = std::future::ready(()) => {}
                }
                if reached == Reached::Wire {
                    assert_ne!(drain_client_bytes(&mut server).await, [] as [u8; 0]);
                    if matches!(call, Call::Finish) {
                        server
                            .write_var_uint(ServerPacketId::EndOfStream as u64)
                            .await
                            .unwrap();
                        server.flush().await.unwrap();
                    }
                }
                drop(given_up);
                assert!(!handle.is_alive(), "{case}");

                let err = handle
                    .finish_insert_within(Some(Duration::from_secs(5)))
                    .await
                    .expect_err(&case);
                assert!(
                    err.to_string().contains("may not be stored"),
                    "{case}: {err}"
                );
                assert!(!err.is_retriable(), "{case}: {err}");

                handle.close().await.unwrap();
                let mut sent = Vec::new();
                tokio::io::AsyncReadExt::read_to_end(&mut server, &mut sent)
                    .await
                    .unwrap();
                assert_eq!(sent, [] as [u8; 0], "{case}");
            }
        }
    }

    /// The rows are stored, so a repeated finish doesn't say they may be lost,
    /// even where the server hung up straight after its answer.
    #[tokio::test]
    async fn a_finish_after_a_commit_finds_no_insert() {
        let (handle, mut server) = paired().await;
        open_insert(&handle, &mut server).await;
        let finishing = handle.clone();
        let finish = tokio::spawn(async move { finishing.finish_insert().await });
        read_to_end_of_rows(&mut server).await;
        server
            .write_all(&[ServerPacketId::EndOfStream as u8])
            .await
            .unwrap();
        drop(server);
        finish.await.unwrap().expect("the INSERT is stored");
        while handle.is_alive() {
            tokio::task::yield_now().await;
        }

        let err = handle.finish_insert().await.expect_err("nothing to end");
        let said = err.to_string();
        assert!(said.contains("no INSERT session active"), "{said}");
    }

    /// A write that breaks waits a moment for the server's reason, and no
    /// longer, while the read half stays open and silent.
    #[tokio::test]
    async fn a_broken_write_does_not_wait_out_the_drain() {
        for (read_timeout, due) in [(Some(Duration::from_millis(200)), 200), (None, 1_000)] {
            let config = ActorConfig {
                read_timeout,
                ..ActorConfig::default()
            };
            let (handle, mut server, client) = paired_by(DBMS_TCP_PROTOCOL_VERSION, config).await;
            open_insert(&handle, &mut server).await;
            client.shutdown(std::net::Shutdown::Write).unwrap();

            // Nothing more is on the socket, so only the timers move the clock.
            tokio::time::pause();
            let began = tokio::time::Instant::now();
            let err = handle
                .send_insert_block(Vec::new(), 1, 0)
                .await
                .expect_err("the write half is shut");
            let waited = began.elapsed().as_millis();
            tokio::time::resume();
            assert!(!matches!(err, Error::TimedOut), "{err:?}");
            assert!((due..=due + 1).contains(&waited), "{waited} ms, not {due}");
        }
    }

    // -----------------------------------------------------------------
    // ExecuteStream (streaming SELECT)
    // -----------------------------------------------------------------

    #[tokio::test]
    async fn execute_stream_yields_schema_then_payload_then_eos() {
        let (handle, mut server) = paired().await;

        let server_task = tokio::spawn(async move {
            let _drained = drain_client_bytes(&mut server).await;
            // Schema block (num_rows = 0) then a payload with three
            // values then EndOfStream.
            write_schema_block(&mut server, &[("n", "UInt64")]).await;
            write_uint64_payload_block(&mut server, &[10, 20, 30]).await;
            server
                .write_var_uint(ServerPacketId::EndOfStream as u64)
                .await
                .unwrap();
            server.flush().await.unwrap();
            server
        });

        let mut cursor = handle
            .execute_stream_cursor(
                "rs_stream_unit".into(),
                "SELECT number AS n FROM numbers(3)".into(),
                Vec::new(),
                Vec::new(),
            )
            .await
            .expect("execute_stream_cursor should succeed");

        // First block: schema (num_rows = 0, schema vec non-empty).
        let schema_block = cursor
            .next_block()
            .await
            .expect("schema block decode")
            .expect("schema block");
        assert_eq!(schema_block.num_rows, 0);
        assert_eq!(
            schema_block.schema,
            vec![("n".to_string(), "UInt64".to_string())]
        );

        // Second block: payload (num_rows = 3, UInt64 column).
        let payload = cursor
            .next_block()
            .await
            .expect("payload decode")
            .expect("payload block");
        assert_eq!(payload.num_rows, 3);
        match &payload.columns[0] {
            crate::native::DecodedColumn::UInt64(values) => {
                assert_eq!(values, &vec![10u64, 20, 30]);
            }
            other => panic!("expected UInt64, got {other:?}"),
        }

        // Terminal EndOfStream surfaces as Ok(None); cursor remains
        // safe to poll past completion.
        assert!(cursor.next_block().await.unwrap().is_none());
        assert!(cursor.next_block().await.unwrap().is_none());
        assert!(handle.is_alive());

        let _server = server_task.await.unwrap();
    }

    #[tokio::test]
    async fn execute_stream_surfaces_server_exception() {
        let (handle, mut server) = paired().await;

        // Server side: drain Query bytes, then a single Exception (no
        // EndOfStream after it -- the realistic terminal shape).
        let server_task = tokio::spawn(async move {
            let _drained = drain_client_bytes(&mut server).await;
            // Need not send a schema block first -- the server can
            // reject the query before any data flows.
            write_exception(&mut server, 60, "table not found").await;
            server
        });

        let mut cursor = handle
            .execute_stream_cursor(
                "rs_stream_err".into(),
                "SELECT * FROM doesnt_exist".into(),
                Vec::new(),
                Vec::new(),
            )
            .await
            .expect("execute_stream_cursor should succeed");

        let err = cursor
            .next_block()
            .await
            .expect_err("server Exception must surface");
        match err {
            Error::ServerException { code, .. } => assert_eq!(code, 60),
            other => panic!("expected ServerException, got {other:?}"),
        }
        // Subsequent polls return Ok(None) -- cursor is terminal after
        // surfacing the error.
        assert!(cursor.next_block().await.unwrap().is_none());

        // Connection still usable after a server-side rejection.
        assert!(handle.is_alive());
        let _server = server_task.await.unwrap();
    }

    #[tokio::test]
    async fn execute_query_read_timeout_poisons() {
        // Server drains the Query bytes then goes silent -- it never
        // sends EndOfStream. With a short read_timeout the actor must
        // surface a retriable TimedOut (not hang) and poison the
        // connection so the pool drops it.
        let (handle, mut server) = paired_with_config(ActorConfig {
            read_timeout: Some(Duration::from_millis(80)),
            ..ActorConfig::default()
        })
        .await;

        let server_task = tokio::spawn(async move {
            let _drained = drain_client_bytes(&mut server).await;
            // Hold the socket open but stay silent -- a stalled backend.
            server
        });

        let err = handle
            .execute_query(
                "rq_timeout".into(),
                "SELECT sleep(9)".into(),
                Vec::new(),
                Vec::new(),
            )
            .await
            .expect_err("a silent server must surface TimedOut, not hang");
        assert!(matches!(err, Error::TimedOut), "got {err:?}");
        assert!(err.is_retriable(), "TimedOut must be retriable");
        assert!(!handle.is_alive(), "timed-out connection must be poisoned");

        let _server = server_task.await.unwrap();
    }

    #[tokio::test]
    async fn execute_stream_read_timeout_poisons() {
        // Server sends the schema block then stalls before any payload.
        // The cursor's first post-schema poll must surface TimedOut and
        // poison the connection -- not block until the caller gives up.
        let config = ActorConfig {
            read_timeout: Some(Duration::from_millis(80)),
            ..ActorConfig::default()
        };
        let (handle, mut server, client) = paired_by(DBMS_TCP_PROTOCOL_VERSION, config).await;
        // Queued before the query goes out, so no wait for it can time out.
        write_schema_block(&mut server, &[("n", "UInt64")]).await;
        taken_by_the_reader(&client).await;

        let mut cursor = handle
            .execute_stream_cursor(
                "rs_timeout".into(),
                "SELECT number AS n FROM numbers(9)".into(),
                Vec::new(),
                Vec::new(),
            )
            .await
            .expect("execute_stream_cursor should succeed");

        // Schema block arrives first.
        let schema = cursor.next_block().await.unwrap().expect("schema block");
        assert_eq!(schema.num_rows, 0);

        // Next poll waits on a silent server -> TimedOut, not a hang.
        let err = cursor
            .next_block()
            .await
            .expect_err("silent server mid-stream must surface TimedOut");
        assert!(matches!(err, Error::TimedOut), "got {err:?}");
        assert!(!handle.is_alive(), "timed-out connection must be poisoned");

        drop(server);
    }

    #[tokio::test]
    async fn execute_stream_aligns_rows_across_multiple_blocks() {
        // Two payload blocks of different widths back-to-back then EOS.
        // The cursor must yield each block's rows in order, with no
        // cross-boundary misalignment.
        let (handle, mut server) = paired().await;

        let server_task = tokio::spawn(async move {
            let _drained = drain_client_bytes(&mut server).await;
            write_schema_block(&mut server, &[("n", "UInt64")]).await;
            write_uint64_payload_block(&mut server, &[10, 20, 30]).await;
            write_uint64_payload_block(&mut server, &[40, 50]).await;
            server
                .write_var_uint(ServerPacketId::EndOfStream as u64)
                .await
                .unwrap();
            server.flush().await.unwrap();
            server
        });

        let mut cursor = handle
            .execute_stream_cursor(
                "rs_multiblock".into(),
                "SELECT number AS n FROM numbers(5)".into(),
                Vec::new(),
                Vec::new(),
            )
            .await
            .expect("execute_stream_cursor should succeed");

        // Schema, then block 1 (3 rows), then block 2 (2 rows), then EOS.
        let schema = cursor.next_block().await.unwrap().expect("schema block");
        assert_eq!(schema.num_rows, 0);

        let b1 = cursor.next_block().await.unwrap().expect("first payload");
        assert_eq!(b1.num_rows, 3);
        match &b1.columns[0] {
            crate::native::DecodedColumn::UInt64(v) => assert_eq!(v, &vec![10u64, 20, 30]),
            other => panic!("expected UInt64, got {other:?}"),
        }

        let b2 = cursor.next_block().await.unwrap().expect("second payload");
        assert_eq!(b2.num_rows, 2);
        match &b2.columns[0] {
            crate::native::DecodedColumn::UInt64(v) => assert_eq!(v, &vec![40u64, 50]),
            other => panic!("expected UInt64, got {other:?}"),
        }

        assert!(cursor.next_block().await.unwrap().is_none());
        assert!(handle.is_alive());

        let _server = server_task.await.unwrap();
    }
}
