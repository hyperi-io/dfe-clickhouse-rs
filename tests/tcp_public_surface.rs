// Project:   dfe-clickhouse
// File:      tests/tcp_public_surface.rs
// Purpose:   Drive the public TCP surface offline -- builder plus handle bounds
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Public TCP surface, exercised offline -- nothing here opens a socket.

#![cfg(feature = "tcp")]

use std::time::Duration;

use dfe_clickhouse::TcpClient;
use dfe_clickhouse::tcp::{ConnectionHandle, RetryPolicy, TcpInsertSession, TcpRawCursor};

/// Every builder knob has to be readable back before a connection exists.
#[test]
fn tcp_client_builds_and_configures_offline() {
    let client = TcpClient::new("127.0.0.1:9000")
        .with_addrs(["127.0.0.1:9000", "127.0.0.1:9001"])
        .with_database("dfe")
        .with_user("default")
        .with_password("secret")
        .with_setting("max_execution_time", "30")
        .with_roles(["reader"])
        .with_retry(RetryPolicy::default())
        .with_pool_size(4)
        .with_pool_acquire_timeout(Some(Duration::from_secs(5)))
        .with_read_timeout(Some(Duration::from_secs(60)));

    assert_eq!(client.pool().status().max_size, 4);
    assert!(client.retry().is_some());

    let settings = client.insert_settings();
    assert_eq!(settings[0], ("database".to_string(), "dfe".to_string()));
    assert!(settings.contains(&("max_execution_time".to_string(), "30".to_string())));
    assert!(settings.contains(&("role".to_string(), "reader".to_string())));
}

/// JSON columns are unreadable over Native unless the server stringifies
/// them, so only an explicit opt-out drops the flag.
#[test]
fn json_as_string_is_on_by_default_and_can_be_turned_off() {
    let flag = (
        "output_format_native_write_json_as_string".to_string(),
        "1".to_string(),
    );

    let client = TcpClient::new("127.0.0.1:9000");
    assert!(client.insert_settings().contains(&flag));

    let raw = client.with_json_as_string(false);
    assert!(!raw.insert_settings().contains(&flag));
}

/// The thread bounds are part of the public contract, not an implementation
/// detail.
#[test]
fn handles_carry_the_thread_bounds_callers_rely_on() {
    fn sent<T: Send>() {}
    fn shared<T: Send + Sync>() {}
    fn cloned<T: Send + Sync + Clone>() {}
    cloned::<TcpClient>();
    shared::<ConnectionHandle>();
    sent::<TcpRawCursor>();
    sent::<TcpInsertSession>();
}
