// Project:   dfe-clickhouse
// File:      src/tcp/mock.rs
// Purpose:   Server-side wire script shared by the TCP unit tests
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Server halves of the native protocol, scripted over a loopback
//! `TcpStream`. Test-only -- no ClickHouse server is involved.

use std::net::SocketAddr;

use tokio::io::AsyncWriteExt;
use tokio::net::{TcpSocket, TcpStream};

use crate::native::io::{ClickHouseRead, ClickHouseWrite};
use crate::tcp::protocol::{ClientPacketId, DBMS_TCP_PROTOCOL_VERSION, ServerPacketId};
use crate::tcp::writer::CLIENT_NAME;

/// An address that refuses every connection while its socket is held. It is
/// bound, so no other test can take the port, and never listens.
pub(crate) fn refusing() -> (TcpSocket, SocketAddr) {
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = socket.local_addr().unwrap();
    (socket, addr)
}

/// Consume the client Hello (8 fields).
///
/// The three transport-invariant fields are asserted here rather than
/// discarded: a real server that read a shifted Hello would fail the
/// connection, and a mock that replies regardless cannot. Database, user
/// and password vary per caller, so they are only read for framing.
async fn read_client_hello(sock: &mut TcpStream) {
    assert_eq!(
        sock.read_var_uint().await.unwrap(),
        ClientPacketId::Hello as u64,
        "client must open with a Hello packet"
    );
    assert_eq!(sock.read_utf8_string().await.unwrap(), CLIENT_NAME);
    let _major = sock.read_var_uint().await.unwrap();
    let _minor = sock.read_var_uint().await.unwrap();
    assert_eq!(
        sock.read_var_uint().await.unwrap(),
        DBMS_TCP_PROTOCOL_VERSION,
        "client must advertise the revision this crate is built against"
    );
    let _database = sock.read_utf8_string().await.unwrap();
    let _user = sock.read_utf8_string().await.unwrap();
    let _password = sock.read_utf8_string().await.unwrap();
}

/// Answer the client Hello with an Exception, as a server refusing the login
/// does.
#[cfg(feature = "dynamic")]
pub(crate) async fn refuse_one_handshake(sock: &mut TcpStream, code: i32, message: &str) {
    read_client_hello(sock).await;
    write_exception(sock, code, message).await;
}

/// A Data packet with no table name, default block info, and no columns or
/// rows, as the protocol spells it.
#[cfg(feature = "dynamic")]
const EMPTY_BLOCK: [u8; 12] = [2, 0, 1, 0, 2, 0xff, 0xff, 0xff, 0xff, 0, 0, 0];

/// Read up to and including the empty block that ends a Query packet, or the
/// rows of an INSERT. The client must send nothing after it unprompted.
#[cfg(feature = "dynamic")]
pub(crate) async fn read_to_empty_block(sock: &mut TcpStream) {
    use tokio::io::AsyncReadExt;
    let mut read = Vec::new();
    while !read.ends_with(&EMPTY_BLOCK) {
        assert!(
            sock.read_buf(&mut read).await.unwrap() > 0,
            "the client hung up"
        );
    }
}

/// Tell the client its query is done.
#[cfg(feature = "dynamic")]
pub(crate) async fn write_end_of_stream(sock: &mut TcpStream) {
    sock.write_var_uint(ServerPacketId::EndOfStream as u64)
        .await
        .unwrap();
    sock.flush().await.unwrap();
}

/// Write an Exception packet with no nested cause. A server sends no
/// EndOfStream after one.
pub(crate) async fn write_exception(sock: &mut TcpStream, code: i32, message: &str) {
    sock.write_var_uint(ServerPacketId::Exception as u64)
        .await
        .unwrap();
    sock.write_i32_le(code).await.unwrap();
    sock.write_string(b"DB::Exception").await.unwrap();
    sock.write_string(message.as_bytes()).await.unwrap();
    sock.write_string(b"").await.unwrap();
    AsyncWriteExt::write_u8(sock, 0).await.unwrap();
    sock.flush().await.unwrap();
}

/// Consume the client Hello, emit a ServerHello, consume the addendum quota
/// key -- the smallest server [`crate::tcp::connect::open_handshaken`]
/// accepts. The advertised revision is above the timezone, display-name,
/// version-patch and addendum gates, so all four of those fields are on the
/// wire.
pub(crate) async fn serve_one_handshake(sock: &mut TcpStream) {
    read_client_hello(sock).await;

    let _ = sock.write_var_uint(ServerPacketId::Hello as u64).await;
    let _ = sock.write_string("mock-ch".as_bytes()).await;
    let _ = sock.write_var_uint(25).await;
    let _ = sock.write_var_uint(4).await;
    let _ = sock.write_var_uint(DBMS_TCP_PROTOCOL_VERSION).await;
    // Field order is the server's in `TCPHandler::sendHello`, which is not the
    // order of the gates: the parallel-replicas version precedes the timezone.
    let _ = sock.write_var_uint(0).await;
    let _ = sock.write_string("Etc/UTC".as_bytes()).await;
    let _ = sock.write_string("mock".as_bytes()).await;
    let _ = sock.write_var_uint(7).await;
    // Chunked capabilities, then an empty password-complexity list, then the
    // interserver nonce every client now receives.
    let _ = sock.write_string(b"notchunked").await;
    let _ = sock.write_string(b"notchunked").await;
    let _ = sock.write_var_uint(0).await;
    let _ = AsyncWriteExt::write_all(sock, &[0u8; 8]).await;
    let _ = sock.flush().await;

    // Addendum: quota key, the client's chunked answer, its parallel-replicas
    // version.
    let _ = sock.read_utf8_string().await;
    let _ = sock.read_utf8_string().await;
    let _ = sock.read_utf8_string().await;
    let _ = sock.read_var_uint().await;
}

/// Write a Data packet with `num_rows = 0` and the supplied
/// `(name, type_name)` pairs as the schema body -- the header block a
/// server emits before any rows, and the schema echo an INSERT gets back.
pub(crate) async fn write_schema_block(server: &mut TcpStream, columns: &[(&str, &str)]) {
    write_data_header(server, columns.len() as u64, 0).await;
    for (name, ty) in columns {
        server.write_string(name.as_bytes()).await.unwrap();
        server.write_string(ty.as_bytes()).await.unwrap();
        // Custom-serialization flag; the reader expects it above the gate.
        AsyncWriteExt::write_u8(server, 0).await.unwrap();
    }
    server.flush().await.unwrap();
}

/// Write a Data packet carrying one `UInt64` column named `n`.
pub(crate) async fn write_uint64_payload_block(server: &mut TcpStream, values: &[u64]) {
    write_data_header(server, 1, values.len() as u64).await;
    server.write_string(b"n").await.unwrap();
    server.write_string(b"UInt64").await.unwrap();
    AsyncWriteExt::write_u8(server, 0).await.unwrap();
    for v in values {
        server.write_u64_le(*v).await.unwrap();
    }
    server.flush().await.unwrap();
}

/// One `String` column per pair; every column supplies the same row count.
// Only `unified`'s tests drive this, and `tcp` alone is a shipped feature set.
#[cfg(feature = "unified")]
pub(crate) async fn write_string_payload_block(
    server: &mut TcpStream,
    columns: &[(&str, &[&str])],
) {
    let rows = columns.first().map_or(0, |(_, values)| values.len());
    write_data_header(server, columns.len() as u64, rows as u64).await;
    for (name, values) in columns {
        server.write_string(name.as_bytes()).await.unwrap();
        server.write_string(b"String").await.unwrap();
        AsyncWriteExt::write_u8(server, 0).await.unwrap();
        for value in *values {
            server.write_string(value.as_bytes()).await.unwrap();
        }
    }
    server.flush().await.unwrap();
}

/// Packet id, table name, block-info field pairs and the
/// `(num_columns, num_rows)` varuint pair that open every Data packet.
async fn write_data_header(server: &mut TcpStream, num_columns: u64, num_rows: u64) {
    server
        .write_var_uint(ServerPacketId::Data as u64)
        .await
        .unwrap();
    server.write_string(b"").await.unwrap();
    server.write_var_uint(1).await.unwrap();
    AsyncWriteExt::write_u8(server, 0).await.unwrap();
    server.write_var_uint(2).await.unwrap();
    server.write_i32_le(-1).await.unwrap();
    server.write_var_uint(0).await.unwrap();
    server.write_var_uint(num_columns).await.unwrap();
    server.write_var_uint(num_rows).await.unwrap();
}
