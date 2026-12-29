// Project:   dfe-clickhouse
// File:      tests/wire_docker.rs
// Purpose:   Native wire round trip against a pinned ClickHouse in Docker
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Type-matrix proof against a real server, not a mock.
//!
//! One container per test, pinned to a fixed server version and stopped
//! before the test returns. The server builds every value, so a
//! failure here is this crate's decoder rather than its encoder; the encoder
//! is covered separately, and by one test that uses the server as its oracle.
//!
//! None of these is `#[ignore]`d. CI runs `hyperi-ci`'s core test tier, which
//! skips ignored tests, so an ignored test here is one CI never runs.
//! Without a container runtime they fail under `$CI` and skip with a message
//! anywhere else.
//!
//! ```text
//! cargo test --all-features --test wire_docker
//! ```
//!
//! A server already running takes the place of the per-test container: set
//! `DFE_CH_WIRE_NATIVE_PORT`, `DFE_CH_WIRE_HTTP_PORT`,
//! `DFE_CH_WIRE_SECURE_PORT`, `DFE_CH_WIRE_TLS_CA` (the PEM of a CA that
//! signed its certificate, valid for `localhost` alone), and
//! `DFE_CH_WIRE_HOST` when it is not `127.0.0.1`. [`TLS_CONFIG`] is the
//! server-side TLS such a server needs.

#![cfg(all(feature = "tcp", feature = "unified", feature = "dynamic"))]
// Helpers sit outside #[test], so clippy's in-test exemption misses them.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::Path;
use std::time::Duration;

use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, CopyTargetOptions, GenericImage, ImageExt};
use tokio::sync::Semaphore;

use clickhouse::Client;
use dfe_clickhouse::native::DecodedBlock;
use dfe_clickhouse::{Columns, TcpClient, UnifiedClient};

/// Pinned, never `latest`: the wire format moves between server versions.
const IMAGE_TAG: &str = "26.3.21.7";

/// A release that closes the socket after refusing an INSERT's rows, which
/// [`IMAGE_TAG`] does not.
const CLOSING_IMAGE_TAG: &str = "26.8.66.20";

/// The release line of [`CLOSING_IMAGE_TAG`].
const CLOSING_LINE: &str = "26.8.";

/// Enough for the matrix, far below what an unbounded server would take.
const CONTAINER_MEMORY_BYTES: i64 = 2 * 1024 * 1024 * 1024;

/// One server at a time. `cargo test` runs a binary's tests as threads in one
/// process, so this bounds them; `nextest` forks a process per test, where
/// `.config/nextest.toml`'s test-group does the same job instead.
static ONE_SERVER: Semaphore = Semaphore::const_new(1);

/// Whether `testcontainers` finds a runtime: `DOCKER_HOST`, or one of the
/// sockets it looks for. Podman's is not one of them, so a Podman host sets
/// `DOCKER_HOST`.
fn docker_endpoint_exists() -> bool {
    let under = |var: &str, sockets: &[&str]| {
        std::env::var_os(var)
            .is_some_and(|dir| sockets.iter().any(|s| Path::new(&dir).join(s).exists()))
    };
    std::env::var_os("DOCKER_HOST").is_some()
        || Path::new("/var/run/docker.sock").exists()
        || under(
            "XDG_RUNTIME_DIR",
            &[".docker/run/docker.sock", "docker.sock"],
        )
        || under(
            "HOME",
            &[".docker/run/docker.sock", ".docker/desktop/docker.sock"],
        )
}

/// Gate every test on a server the environment names or a container runtime:
/// with neither it fails under `$CI`, so the suite cannot go missing there,
/// and skips with a message anywhere else.
macro_rules! require_docker {
    () => {
        if std::env::var_os("DFE_CH_WIRE_NATIVE_PORT").is_none() && !docker_endpoint_exists() {
            assert!(
                std::env::var_os("CI").is_none(),
                "CI runs the wire suite: no Docker endpoint (DOCKER_HOST unset, no socket)"
            );
            eprintln!("skipped: no Docker endpoint -- start dockerd or set DOCKER_HOST");
            return;
        }
    };
}

struct Server {
    /// `None` for a server the environment names, which the run does not own.
    container: Option<ContainerAsync<GenericImage>>,
    host: String,
    native_port: u16,
    http_port: u16,
    /// Native protocol over TLS, the certificate valid for `localhost` only.
    #[cfg_attr(not(feature = "tls"), allow(dead_code))]
    secure_port: u16,
    /// PEM of the CA that signed the server's certificate.
    #[cfg_attr(not(feature = "tls"), allow(dead_code))]
    tls_ca: Vec<u8>,
}

/// Server-side TLS, read from `config.d/`, with the certificate and key in
/// `/etc/clickhouse-server/certs/`.
const TLS_CONFIG: &str = "<clickhouse>
    <https_port>8443</https_port>
    <tcp_port_secure>9440</tcp_port_secure>
    <openSSL>
        <server>
            <certificateFile>/etc/clickhouse-server/certs/server.pem</certificateFile>
            <privateKeyFile>/etc/clickhouse-server/certs/server.key</privateKeyFile>
            <verificationMode>none</verificationMode>
            <loadDefaultCAFile>false</loadDefaultCAFile>
            <disableProtocols>sslv2,sslv3,tlsv1,tlsv1_1</disableProtocols>
        </server>
    </openSSL>
</clickhouse>
";

/// A CA minted for one run and a certificate it signed for `localhost` alone,
/// as `(ca, certificate, key)` PEM.
fn mint_tls() -> (String, String, String) {
    use rcgen::{
        BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer,
        KeyPair, KeyUsagePurpose,
    };

    let ca_key = KeyPair::generate().unwrap();
    let mut ca = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.key_usages = vec![KeyUsagePurpose::KeyCertSign];
    ca.distinguished_name
        .push(DnType::CommonName, "dfe-clickhouse wire test CA");
    let ca_pem = ca.self_signed(&ca_key).unwrap().pem();

    let key = KeyPair::generate().unwrap();
    let mut leaf = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    leaf.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let cert = leaf.signed_by(&key, &Issuer::new(ca, ca_key)).unwrap();
    (ca_pem, cert.pem(), key.serialize_pem())
}

/// A port from the environment, or `None` when it is unset.
fn env_port(key: &str) -> Option<u16> {
    let raw = std::env::var(key).ok()?;
    Some(
        raw.parse()
            .unwrap_or_else(|_| panic!("{key}={raw:?} is not a port")),
    )
}

/// Start a server for ONE test, ready to answer on every port.
///
/// Owned by the test and stopped when it returns. A `static` shared across
/// the binary is never dropped at process exit, and `testcontainers`'
/// `watchdog` does not cover a normal exit, so it would leave the server
/// running.
async fn server() -> Server {
    if let Some(native_port) = env_port("DFE_CH_WIRE_NATIVE_PORT") {
        let server = Server {
            container: None,
            host: std::env::var("DFE_CH_WIRE_HOST").unwrap_or_else(|_| "127.0.0.1".into()),
            native_port,
            http_port: env_port("DFE_CH_WIRE_HTTP_PORT").expect("DFE_CH_WIRE_HTTP_PORT is set"),
            secure_port: env_port("DFE_CH_WIRE_SECURE_PORT")
                .expect("DFE_CH_WIRE_SECURE_PORT is set"),
            tls_ca: std::fs::read(
                std::env::var("DFE_CH_WIRE_TLS_CA").expect("DFE_CH_WIRE_TLS_CA is set"),
            )
            .expect("DFE_CH_WIRE_TLS_CA names a readable PEM file"),
        };
        await_ready(&server).await;
        return server;
    }
    start_server(IMAGE_TAG).await
}

/// Start a server on the image `tag`, whatever server the environment names.
async fn start_server(tag: &str) -> Server {
    // No log wait: the image writes one line to stdout and its trace to a
    // file, so no message on that stream marks readiness. Readiness is the
    // ping loop below; testcontainers' own `http_wait` would cost a reqwest
    // dependency for one poll.
    let (ca, cert, key) = mint_tls();
    let readable = |path: &str| CopyTargetOptions::new(path).with_mode(0o644);
    let container = GenericImage::new("clickhouse/clickhouse-server", tag)
        .with_exposed_port(9000.tcp())
        .with_exposed_port(8123.tcp())
        .with_exposed_port(9440.tcp())
        .with_wait_for(WaitFor::Nothing)
        .with_env_var("CLICKHOUSE_SKIP_USER_SETUP", "1")
        .with_copy_to(
            readable("/etc/clickhouse-server/config.d/tls.xml"),
            TLS_CONFIG.as_bytes().to_vec(),
        )
        .with_copy_to(
            readable("/etc/clickhouse-server/certs/server.pem"),
            cert.into_bytes(),
        )
        .with_copy_to(
            readable("/etc/clickhouse-server/certs/server.key"),
            key.into_bytes(),
        )
        .with_host_config_modifier(|host| host.memory = Some(CONTAINER_MEMORY_BYTES))
        .with_startup_timeout(Duration::from_secs(120))
        .start()
        .await
        .expect("the pinned ClickHouse image starts");
    let native_port = container.get_host_port_ipv4(9000).await.unwrap();
    let http_port = container.get_host_port_ipv4(8123).await.unwrap();
    let secure_port = container.get_host_port_ipv4(9440).await.unwrap();
    // Not always this host: `DOCKER_HOST` can name another.
    let host = container.get_host().await.unwrap().to_string();
    let server = Server {
        container: Some(container),
        host,
        native_port,
        http_port,
        secure_port,
        tls_ca: ca.into_bytes(),
    };
    await_ready(&server).await;
    server
}

impl Server {
    fn tcp(&self) -> UnifiedClient {
        UnifiedClient::Tcp(TcpClient::new(format!(
            "{}:{}",
            self.host, self.native_port
        )))
    }

    fn http(&self) -> UnifiedClient {
        UnifiedClient::Http(
            Client::default().with_url(format!("http://{}:{}", self.host, self.http_port)),
        )
    }

    /// [`Self::http`] with a codec, which upstream's `test-util` feature turns
    /// off.
    #[cfg(any(feature = "lz4", feature = "zstd"))]
    fn http_with(&self, codec: clickhouse::Compression) -> UnifiedClient {
        UnifiedClient::Http(
            Client::default()
                .with_url(format!("http://{}:{}", self.host, self.http_port))
                .with_compression(codec),
        )
    }

    /// Stop the container, if this run started one. `Drop` also stops it, but
    /// an explicit call keeps the teardown on the test's own timeline rather
    /// than a background task.
    async fn stop(self) {
        if let Some(container) = self.container {
            let _ = container.rm().await;
        }
    }
}

/// Poll until the server answers on both ports, so a test never races the
/// startup it did not wait for.
async fn await_ready(server: &Server) {
    let (http, tcp) = (server.http(), server.tcp());

    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut last = String::from("never attempted");
    while tokio::time::Instant::now() < deadline {
        match (http.ping().await, tcp.ping().await) {
            (Ok(()), Ok(())) => return,
            (Err(e), _) | (_, Err(e)) => last = e.to_string(),
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("the server never answered on both ports; last error: {last}");
}

/// One matrix row: a column type and the SQL that produces its values. The
/// server builds the values, so nothing here depends on this crate's encoder.
struct Case {
    ch_type: &'static str,
    /// SQL expressions, one per row, each already of `ch_type`.
    values: &'static [&'static str],
    /// Set when the codec is known not to read this shape yet, naming the
    /// reason. The case is then asserted to FAIL, so fixing the codec fails
    /// this test until the marker is removed -- a marker cannot rot into a
    /// silently skipped type.
    known_broken: Option<&'static str>,
}

/// Shorthand for a case that must round-trip.
const fn case(ch_type: &'static str, values: &'static [&'static str]) -> Case {
    Case {
        ch_type,
        values,
        known_broken: None,
    }
}

const CASES: &[Case] = &[
    case("UInt8", &["0", "255"]),
    case("UInt16", &["0", "65535"]),
    case("UInt32", &["0", "4294967295"]),
    case("UInt64", &["0", "18446744073709551615"]),
    case("UInt128", &["0", "340282366920938463463374607431768211455"]),
    case("UInt256", &["0", "12345678901234567890"]),
    case("Int8", &["-128", "127"]),
    case("Int16", &["-32768", "32767"]),
    case("Int32", &["-2147483648", "2147483647"]),
    case("Int64", &["-9223372036854775808", "9223372036854775807"]),
    case("Int128", &["-170141183460469231731687303715884105728", "0"]),
    case("Int256", &["-1", "1"]),
    case("Float32", &["-1.5", "3.25"]),
    case("Float64", &["-1.5", "3.25"]),
    case("BFloat16", &["1.5", "-2"]),
    case("Bool", &["true", "false"]),
    case("Decimal(9, 2)", &["'-1234567.89'", "'0.01'"]),
    case("Decimal(18, 4)", &["'-1.0001'", "'12345678901.2345'"]),
    case("Decimal(38, 10)", &["'-1.0000000001'", "'0'"]),
    case("Decimal(76, 20)", &["'-1.00000000000000000001'", "'0'"]),
    case("Date", &["'1970-01-01'", "'2149-06-06'"]),
    case("Date32", &["'1900-01-01'", "'2299-12-31'"]),
    case(
        "DateTime",
        &["'1970-01-01 00:00:00'", "'2106-02-07 06:28:15'"],
    ),
    case(
        "DateTime('Australia/Sydney')",
        &["'2026-09-02 08:00:00'", "'1970-01-01 10:00:00'"],
    ),
    case(
        "DateTime64(3, 'UTC')",
        &["'2026-09-02 08:00:00.123'", "'1970-01-01 00:00:00.000'"],
    ),
    case("DateTime64(9)", &["'2026-09-02 08:00:00.123456789'"]),
    case(
        "UUID",
        &["'00000000-0000-0000-0000-000000000000'", "generateUUIDv4()"],
    ),
    case("IPv4", &["'127.0.0.1'", "'255.255.255.255'"]),
    case("IPv6", &["'::1'", "'2001:db8::1'"]),
    case("Enum8('a' = 1, 'b' = -2)", &["'a'", "'b'"]),
    case("Enum16('a' = 1, 'b' = -300)", &["'a'", "'b'"]),
    // Unicode and an embedded NUL: ClickHouse Strings are bytes, not UTF-8.
    case("String", &["''", "'ünïcode'", "concat('a', char(0), 'b')"]),
    case("FixedString(4)", &["'ab'", "'abcd'"]),
    case("Nullable(UInt64)", &["NULL", "7"]),
    case("Nullable(String)", &["NULL", "'x'"]),
    case(
        "Nullable(DateTime64(3))",
        &["NULL", "'2026-09-02 08:00:00.500'"],
    ),
    case("LowCardinality(String)", &["'a'", "'b'", "'a'"]),
    case("LowCardinality(Nullable(String))", &["NULL", "'a'", "'a'"]),
    case("Array(Int32)", &["[]", "[-1, 0, 1]"]),
    case("Array(Nullable(UInt8))", &["[NULL, 1]", "[]"]),
    case("Array(Array(String))", &["[]", "[['a'], [], ['b', 'c']]"]),
    case("Array(LowCardinality(String))", &["[]", "['a', 'b', 'a']"]),
    case("Map(String, Int64)", &["map()", "map('a', 1, 'b', -2)"]),
    case("Map(String, Array(String))", &["map('a', ['x', 'y'])"]),
    case(
        "Map(String, LowCardinality(Nullable(String)))",
        &["map('a', NULL, 'b', 'v')"],
    ),
    case("Tuple(UInt8, String, Array(Int32))", &["(1, 'a', [1, 2])"]),
    case(
        "Array(Tuple(String, Map(String, UInt8)))",
        &["[('a', map('k', 1))]", "[]"],
    ),
    case("Point", &["(1.5, -2.5)"]),
    case("Ring", &["[(1, 2), (3, 4)]", "[]"]),
    case("LineString", &["[(1, 2), (3, 4)]"]),
    case("Polygon", &["[[(1, 2), (3, 4), (5, 6)]]", "[]"]),
    case("MultiLineString", &["[[(1, 2)], [(3, 4)]]"]),
    case("MultiPolygon", &["[[[(1, 2), (3, 4)]]]", "[]"]),
    case("SimpleAggregateFunction(sum, UInt64)", &["1", "2"]),
    case("JSON", &[r#"'{"a":1,"b":{"c":"x"}}'"#, "'{}'"]),
    case("JSON", &[r#"'{"arr":[1,2,3]}'"#]),
    case(
        "Variant(UInt64, String)",
        &["'text'::String", "42::UInt64", "NULL"],
    ),
    case("Dynamic", &["'text'", "42::UInt64", "NULL"]),
    // Prefix-bearing types nested one level down. A Tuple writes no data of
    // its own before its fields, so its child's prefix lands first either
    // way and these pass; an Array's offsets come first, which is what
    // pushes the child's prefix out of place.
    case("Tuple(LowCardinality(String), UInt8)", &["('a', 1)"]),
    case("Array(JSON)", &[r#"['{"a":1}']"#, "[]"]),
    case("Array(Dynamic)", &["['x', 42::UInt64]", "[]"]),
    case("Array(Variant(UInt64, String))", &["['x'::String]", "[]"]),
];

/// The decoded shape, rendered. `DecodedColumn` is not `PartialEq`, and the
/// rendering compares the variant and its values together, which is the whole
/// claim. Every matrix case is a handful of rows, so the server sends one
/// block on either transport; a split would make the renderings differ for a
/// reason that is not a defect, so it is asserted rather than assumed.
fn rendered(columns: &Columns, name: &str) -> Result<String, String> {
    let blocks: Vec<&DecodedBlock> = columns.blocks().iter().filter(|b| b.num_rows > 0).collect();
    match blocks.as_slice() {
        [block] => match block.column(name) {
            Some(column) => Ok(format!("{column:?}")),
            None => Err(format!("block declares no column '{name}'")),
        },
        other => Err(format!("expected one payload block, got {}", other.len())),
    }
}

/// Every type in the matrix must decode to the same thing over TCP and over
/// HTTP. Both go through this crate's Native codec, so a divergence is a
/// transport-specific bug in the framing around it.
#[tokio::test]
async fn every_type_decodes_identically_on_both_transports() {
    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let (tcp, http) = (server.tcp(), server.http());
    tcp.execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();

    let mut failures = Vec::new();
    for (i, case) in CASES.iter().enumerate() {
        let outcome = run_case(&tcp, &http, case, i).await;
        match (outcome, case.known_broken) {
            // Behaved as declared: round-tripped, or failed and marked.
            (Ok(()), None) | (Err(_), Some(_)) => {}
            (Err(e), None) => failures.push(format!("{}: {e}", case.ch_type)),
            (Ok(()), Some(reason)) => failures.push(format!(
                "{} now round-trips -- drop its known_broken marker ({reason})",
                case.ch_type
            )),
        }
    }

    // Long enough that the offsets span many HTTP body chunks, and the last
    // several 1 MiB LZ4 frames.
    let over_http = [
        ("http", http),
        #[cfg(feature = "lz4")]
        (
            "http with LZ4",
            server.http_with(clickhouse::Compression::Lz4),
        ),
        #[cfg(feature = "zstd")]
        (
            "http with zstd",
            server.http_with(clickhouse::Compression::zstd()),
        ),
    ];
    for sql in [
        "SELECT [(number, '')] AS c FROM numbers(10000)",
        "SELECT range(number % 3) AS c FROM numbers(20000)",
        "SELECT map(number, number % 7) AS c FROM numbers(20000)",
        "SELECT hex(sipHash128(number)) AS c FROM numbers(65000)",
    ] {
        for (name, http) in &over_http {
            if let Err(e) = same_on_both(&tcp, http, sql).await {
                failures.push(format!("{sql} over {name}: {e}"));
            }
        }
    }

    // Stop before asserting: a panic would skip the teardown.
    server.stop().await;
    assert!(
        failures.is_empty(),
        "{} cases failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// A window on each of two renderings from just before they first differ, or
/// `None` when they are equal.
fn first_difference(left: &str, right: &str) -> Option<(String, String)> {
    let same = left
        .bytes()
        .zip(right.bytes())
        .take_while(|(l, r)| l == r)
        .count();
    if same == left.len() && same == right.len() {
        return None;
    }
    let window = |text: &str| -> String {
        let from = same.saturating_sub(40);
        let to = text.len().min(from + 120);
        String::from_utf8_lossy(&text.as_bytes()[from..to]).into_owned()
    };
    Some((window(left), window(right)))
}

/// Read column `c` of `sql` on both transports and compare the two.
async fn same_on_both(tcp: &UnifiedClient, http: &UnifiedClient, sql: &str) -> Result<(), String> {
    let over_tcp = tcp
        .fetch_columns(sql)
        .await
        .map_err(|e| format!("tcp SELECT failed: {e}"))?;
    let over_http = http
        .fetch_columns(sql)
        .await
        .map_err(|e| format!("http SELECT failed: {e}"))?;

    match first_difference(&rendered(&over_tcp, "c")?, &rendered(&over_http, "c")?) {
        None => Ok(()),
        Some((t, h)) => Err(format!("tcp {t:?} != http {h:?}")),
    }
}

/// Create, fill and read one case on both transports.
async fn run_case(
    tcp: &UnifiedClient,
    http: &UnifiedClient,
    case: &Case,
    index: usize,
) -> Result<(), String> {
    let table = format!("wire.t{index}");
    let create = format!(
        "CREATE OR REPLACE TABLE {table} (c {}) ENGINE = MergeTree ORDER BY tuple()",
        case.ch_type
    );
    tcp.execute(&create)
        .await
        .map_err(|e| format!("CREATE rejected: {e}"))?;

    let rows: Vec<String> = case.values.iter().map(|v| format!("({v})")).collect();
    let insert = format!("INSERT INTO {table} VALUES {}", rows.join(", "));
    tcp.execute(&insert)
        .await
        .map_err(|e| format!("INSERT rejected: {e}"))?;

    same_on_both(tcp, http, &format!("SELECT c FROM {table}")).await
}

/// Columns whose wire representation this test pins, as
/// `(name, ClickHouse type, row 0, row 1)`.
///
/// Left out deliberately: `UUID`, whose 16 bytes have a byte order worth
/// pinning against the server source rather than against a value guessed here,
/// and the composites, which have no flat Rust shape to compare.
const VALUE_COLUMNS: &[(&str, &str, &str, &str)] = &[
    ("u8", "UInt8", "0", "255"),
    ("u64", "UInt64", "0", "18446744073709551615"),
    (
        "u128",
        "UInt128",
        "0",
        "340282366920938463463374607431768211455",
    ),
    ("i8", "Int8", "-128", "127"),
    (
        "i64",
        "Int64",
        "-9223372036854775808",
        "9223372036854775807",
    ),
    (
        "i128",
        "Int128",
        "-170141183460469231731687303715884105728",
        "0",
    ),
    ("f64", "Float64", "-1.5", "3.25"),
    ("bf16", "BFloat16", "1.5", "-2"),
    ("b", "Bool", "true", "false"),
    ("s", "String", "''", "concat('a', char(0), 'b')"),
    ("d", "Date", "'1970-01-01'", "'2149-06-06'"),
    (
        "dt",
        "DateTime('UTC')",
        "'1970-01-01 00:00:00'",
        "'2106-02-07 06:28:15'",
    ),
    (
        "dt64",
        "DateTime64(3, 'UTC')",
        "'1970-01-01 00:00:00.000'",
        "'1970-01-01 00:00:01.500'",
    ),
    ("dec32", "Decimal(9, 2)", "'-1234567.89'", "'0.01'"),
    ("dec64", "Decimal(18, 4)", "'-1.0001'", "'12345678901.2345'"),
    ("u256", "UInt256", "0", "1"),
    ("ip4", "IPv4", "'0.0.0.0'", "'127.0.0.1'"),
    ("ip6", "IPv6", "'::'", "'::1'"),
    ("e8", "Enum8('a' = 1, 'b' = -2)", "'a'", "'b'"),
];

/// The matrix asserts the two transports agree, and both sides run this
/// crate's decoder, so it cannot catch a value misread the same way twice.
///
/// These expectations come from the SQL literal and `ClickHouse`'s own
/// representation of it instead: days since the epoch, unscaled decimal
/// integers, network-order address bytes.
#[tokio::test]
async fn decoded_values_match_what_the_literals_asked_for() {
    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let client = server.tcp();
    client
        .execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();

    let columns: Vec<String> = VALUE_COLUMNS
        .iter()
        .map(|(name, ty, ..)| format!("{name} {ty}"))
        .collect();
    let first: Vec<&str> = VALUE_COLUMNS.iter().map(|(.., a, _)| *a).collect();
    let second: Vec<&str> = VALUE_COLUMNS.iter().map(|(.., b)| *b).collect();
    client
        .execute(&format!(
            "CREATE OR REPLACE TABLE wire.values_ (ord UInt8, {}) \
             ENGINE = MergeTree ORDER BY ord",
            columns.join(", ")
        ))
        .await
        .unwrap();
    client
        .execute(&format!(
            "INSERT INTO wire.values_ VALUES (0, {}), (1, {})",
            first.join(", "),
            second.join(", ")
        ))
        .await
        .unwrap();

    let got = client
        .fetch_columns("SELECT * FROM wire.values_ ORDER BY ord")
        .await;
    server.stop().await;
    let got = got.expect("the pinned-value row pair reads back");

    assert_eq!(got.get::<u8>("u8").unwrap(), [0, 255]);
    assert_eq!(got.get::<u64>("u64").unwrap(), [0, u64::MAX]);
    assert_eq!(got.get::<u128>("u128").unwrap(), [0, u128::MAX]);
    assert_eq!(got.get::<i8>("i8").unwrap(), [i8::MIN, i8::MAX]);
    assert_eq!(got.get::<i64>("i64").unwrap(), [i64::MIN, i64::MAX]);
    assert_eq!(got.get::<i128>("i128").unwrap(), [i128::MIN, 0]);
    assert_eq!(got.get::<f64>("f64").unwrap(), [-1.5, 3.25]);
    // BFloat16 is the top half of an f32, widened exactly.
    assert_eq!(got.get::<f32>("bf16").unwrap(), [1.5, -2.0]);
    assert_eq!(got.get::<bool>("b").unwrap(), [true, false]);
    // A ClickHouse String is bytes, so the NUL survives and UTF-8 is not
    // assumed.
    assert_eq!(
        got.get::<Vec<u8>>("s").unwrap(),
        [b"".to_vec(), b"a\0b".to_vec()]
    );
    // Date is days since the epoch on a UInt16 backing; 2149-06-06 is the last
    // representable day.
    assert_eq!(got.get::<u16>("d").unwrap(), [0, u16::MAX]);
    assert_eq!(got.get::<u32>("dt").unwrap(), [0, u32::MAX]);
    // DateTime64(3) counts milliseconds.
    assert_eq!(got.get::<i64>("dt64").unwrap(), [0, 1_500]);
    // A Decimal reads as its unscaled backing integer: -1234567.89 at scale 2.
    assert_eq!(got.get::<i32>("dec32").unwrap(), [-123_456_789, 1]);
    assert_eq!(
        got.get::<i64>("dec64").unwrap(),
        [-10_001, 123_456_789_012_345]
    );
    // 256-bit values come back as raw little-endian bytes, so 1 is a low byte.
    let u256 = got.get::<[u8; 32]>("u256").unwrap();
    assert_eq!(u256[0], [0u8; 32]);
    let mut one = [0u8; 32];
    one[0] = 1;
    assert_eq!(u256[1], one);
    // IPv4 is a UInt32: 127.0.0.1 is 0x7F000001.
    assert_eq!(got.get::<u32>("ip4").unwrap(), [0, 0x7F00_0001]);
    // IPv6 is 16 bytes in network order, so ::1 sets only the last.
    let ip6 = got.get::<[u8; 16]>("ip6").unwrap();
    assert_eq!(ip6[0], [0u8; 16]);
    let mut loopback = [0u8; 16];
    loopback[15] = 1;
    assert_eq!(ip6[1], loopback);
    // An Enum8 reads as its signed ordinal, not its name.
    assert_eq!(got.get::<i8>("e8").unwrap(), [1, -2]);
}

/// The encoder faces the same prefix ordering as the decoder. Rather than
/// assert which way round it is, write the same row twice -- once by the
/// server from SQL, once through this crate's encoder -- and require the two
/// tables to read back identically.
#[tokio::test]
async fn a_nested_low_cardinality_insert_matches_the_server_s_own() {
    use std::sync::Arc;

    use serde_json::{Map, json};

    use dfe_clickhouse::dynamic::{ColumnDef, DynamicInsert, DynamicSchema};

    const TYPE: &str = "Array(LowCardinality(String))";
    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let client = server.tcp();
    client
        .execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();

    for table in ["wire.lc_by_server", "wire.lc_by_encoder"] {
        client
            .execute(&format!(
                "CREATE OR REPLACE TABLE {table} (c {TYPE}) \
                 ENGINE = MergeTree ORDER BY tuple()"
            ))
            .await
            .unwrap();
    }
    client
        .execute("INSERT INTO wire.lc_by_server VALUES (['a', 'b', 'a'])")
        .await
        .unwrap();

    let schema = Arc::new(DynamicSchema::from_columns(
        "wire.lc_by_encoder",
        vec![ColumnDef::new("c", TYPE)],
    ));
    let mut insert = DynamicInsert::tcp(
        client.as_tcp().expect("the tcp arm").clone(),
        "wire",
        "lc_by_encoder",
        schema,
    );
    let mut row = Map::new();
    row.insert("c".to_string(), json!(["a", "b", "a"]));
    insert.write_map(&row).await.expect("the row encodes");
    insert.end().await.expect("the insert commits");

    let by_server = client
        .fetch_columns("SELECT c FROM wire.lc_by_server")
        .await
        .expect("read back what the server wrote");
    let by_encoder = client
        .fetch_columns("SELECT c FROM wire.lc_by_encoder")
        .await
        .expect("read back what this crate wrote");

    let (by_encoder, by_server) = (
        rendered(&by_encoder, "c").unwrap(),
        rendered(&by_server, "c").unwrap(),
    );
    server.stop().await;
    assert_eq!(
        by_encoder, by_server,
        "this crate's encoder must lay out {TYPE} the way the server does"
    );
}

/// A root-level JSON array is unwritable as-is, which is why the dynamic
/// encoder wraps one. Both halves are proved here rather than assumed: the
/// server's refusal, and the wrapped document reading back.
#[tokio::test]
async fn a_root_json_array_is_rejected_raw_and_round_trips_wrapped() {
    use std::sync::Arc;

    use serde_json::{Map, json};

    use dfe_clickhouse::dynamic::{
        ColumnDef, DynamicInsert, DynamicSchema, JSON_ARRAY_WRAPPER_KEY,
    };

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let client = server.tcp();
    client
        .execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();
    client
        .execute("CREATE OR REPLACE TABLE wire.tags (t JSON) ENGINE = MergeTree ORDER BY tuple()")
        .await
        .unwrap();

    let unwrapped = client
        .execute(r#"INSERT INTO wire.tags VALUES (CAST('["a","b"]', 'JSON'))"#)
        .await;

    let schema = Arc::new(DynamicSchema::from_columns(
        "wire.tags",
        vec![ColumnDef::new("t", "JSON")],
    ));
    let mut insert = DynamicInsert::tcp(
        client.as_tcp().expect("the tcp arm").clone(),
        "wire",
        "tags",
        schema,
    );
    let mut row = Map::new();
    row.insert("t".to_string(), json!(["a", "b"]));
    insert.write_map(&row).await.expect("the row encodes");
    insert.end().await.expect("the insert commits");

    let read = client.fetch_columns("SELECT t FROM wire.tags").await;
    server.stop().await;

    let err = unwrapped.expect_err("a root array is not a JSON document the column accepts");
    assert!(
        format!("{err}").contains("117"),
        "the server must refuse it as code 117, got: {err}"
    );
    assert_eq!(
        read.expect("the wrapped document reads back")
            .get::<String>("t")
            .unwrap(),
        [format!(r#"{{"{JSON_ARRAY_WRAPPER_KEY}":["a","b"]}}"#)]
    );
}

/// Document shapes a real ingest sends at a `JSON` column, as
/// `(name, the document)`.
///
/// The type matrix covers `ClickHouse` types; these cover the payloads. Each
/// one is written twice -- once by the server from the same SQL literal, once
/// through this crate's encoder -- and the two must read back identically, so
/// the oracle is the server rather than this crate's reading of itself.
const JSON_DOCUMENTS: &[(&str, &str)] = &[
    ("empty object", r"{}"),
    (
        "ecs-shaped event",
        r#"{"@timestamp":"2026-09-02T08:00:00Z","host":{"name":"h1"},"tags":["beats","filebeat"]}"#,
    ),
    // A dotted KEY and real nesting reach the same path in ClickHouse's JSON
    // type, so both must survive a round trip without collapsing into one.
    ("dotted key", r#"{"a.b":1}"#),
    ("nested object", r#"{"a":{"b":1}}"#),
    ("null inside", r#"{"a":null,"b":1}"#),
    ("empty string value", r#"{"a":""}"#),
    ("unicode and emoji", r#"{"ünïcode":"héllo","emoji":"🎯"}"#),
    (
        "escapes",
        r#"{"quote":"he said \"hi\"","back\\slash":"c:\\tmp","newline":"a\nb","tab":"a\tb"}"#,
    ),
    // The widest integers a JSON column holds; past this the server refuses
    // the document outright, which the test below pins.
    (
        "integer bounds",
        r#"{"i":-9223372036854775808,"u":18446744073709551615}"#,
    ),
    ("float forms", r#"{"e":1.5e300,"neg":-0.0,"small":1e-300}"#),
    ("array of objects", r#"{"items":[{"id":1},{"id":2}]}"#),
    ("nested arrays", r#"{"m":[[1,2],[3]]}"#),
    ("deep nesting", r#"{"a":{"b":{"c":{"d":{"e":{"f":1}}}}}}"#),
];

/// Every shape a real ingest sends at a `JSON` column must survive this
/// crate's encoder and come back as what the server itself stored.
#[tokio::test]
async fn json_documents_round_trip_as_the_server_stores_them() {
    use std::sync::Arc;

    use serde_json::{Map, Value};

    use dfe_clickhouse::dynamic::{ColumnDef, DynamicInsert, DynamicSchema};

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let client = server.tcp();
    client
        .execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();

    let mut failures = Vec::new();
    for (i, (name, document)) in JSON_DOCUMENTS.iter().enumerate() {
        let table = format!("wire.doc{i}");
        client
            .execute(&format!(
                "CREATE OR REPLACE TABLE {table} (d JSON) ENGINE = MergeTree ORDER BY tuple()"
            ))
            .await
            .unwrap();

        // The server's own copy, from the literal.
        let quoted = document.replace('\\', r"\\").replace('\'', r"\'");
        if let Err(e) = client
            .execute(&format!(
                "INSERT INTO {table} VALUES (CAST('{quoted}', 'JSON'))"
            ))
            .await
        {
            failures.push(format!("{name}: the server rejected its own literal: {e}"));
            continue;
        }

        // This crate's copy, through the dynamic encoder.
        let schema = Arc::new(DynamicSchema::from_columns(
            &table,
            vec![ColumnDef::new("d", "JSON")],
        ));
        let mut insert = DynamicInsert::tcp(
            client.as_tcp().expect("the tcp arm").clone(),
            "wire",
            &format!("doc{i}"),
            schema,
        );
        let parsed: Value = serde_json::from_str(document).expect("the case is valid JSON");
        let mut row = Map::new();
        row.insert("d".to_string(), parsed);
        if let Err(e) = insert.write_map(&row).await {
            failures.push(format!("{name}: encode failed: {e}"));
            continue;
        }
        if let Err(e) = insert.end().await {
            failures.push(format!("{name}: insert failed: {e}"));
            continue;
        }

        match client
            .fetch_columns(&format!("SELECT d FROM {table} ORDER BY toString(d)"))
            .await
        {
            Ok(read) => {
                let docs = read
                    .get::<String>("d")
                    .expect("a JSON column reads as text");
                match docs.as_slice() {
                    [by_encoder, by_server] if by_encoder == by_server => {}
                    [a, b] => failures.push(format!("{name}: encoder {a} != server {b}")),
                    other => failures.push(format!("{name}: expected 2 rows, got {}", other.len())),
                }
            }
            Err(e) => failures.push(format!("{name}: read failed: {e}")),
        }
    }

    server.stop().await;
    assert!(
        failures.is_empty(),
        "{} document(s) failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// An integer too wide for any `ClickHouse` integer type is stored as a
/// `Float64`, losing precision, and nothing reports it.
///
/// The two routes disagree, which is what makes this worth pinning.
/// `CAST('<doc>', 'JSON')` refuses the document with code 117. The insert path
/// accepts it -- a `JSON` column is declared `String` on the wire and the
/// server converts on the way in -- and the conversion silently rounds to
/// about 17 significant digits. A pipeline sending large integers gets neither
/// the value nor an error.
#[tokio::test]
async fn an_oversized_json_number_is_stored_as_a_lossy_float() {
    use std::sync::Arc;

    use serde_json::{Map, Value};

    use dfe_clickhouse::dynamic::{ColumnDef, DynamicInsert, DynamicSchema};

    const HUGE: &str = r#"{"huge":123456789012345678901234567890}"#;

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let client = server.tcp();
    client
        .execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();
    client
        .execute("CREATE OR REPLACE TABLE wire.huge (d JSON) ENGINE = MergeTree ORDER BY tuple()")
        .await
        .unwrap();

    let by_server = client
        .execute(&format!(
            "INSERT INTO wire.huge VALUES (CAST('{HUGE}', 'JSON'))"
        ))
        .await;

    let schema = Arc::new(DynamicSchema::from_columns(
        "wire.huge",
        vec![ColumnDef::new("d", "JSON")],
    ));
    let mut insert = DynamicInsert::tcp(
        client.as_tcp().expect("the tcp arm").clone(),
        "wire",
        "huge",
        schema,
    );
    let parsed: Value = serde_json::from_str(HUGE).expect("the literal is valid JSON");
    let mut row = Map::new();
    row.insert("d".to_string(), parsed);
    // The encoder writes the text unchanged; the server decides.
    insert.write_map(&row).await.expect("the row encodes");
    insert.end().await.expect("the insert commits");

    let read = client.fetch_columns("SELECT d FROM wire.huge").await;
    server.stop().await;

    let server_err = by_server.expect_err("a CAST refuses the oversized literal");
    assert!(
        format!("{server_err}").contains("117"),
        "expected code 117, got: {server_err}"
    );
    // 1.2345678901234568e29 against the 1.2345678901234567890123456789e29 that
    // went in: the tail is gone and no error was raised.
    assert_eq!(
        read.expect("the inserted document reads back")
            .get::<String>("d")
            .unwrap(),
        [r#"{"huge":1.2345678901234568e29}"#]
    );
}

/// A path whose type changes between rows is the shape a mixed ingest
/// produces, and the one a static schema cannot hold.
#[tokio::test]
async fn a_json_path_that_changes_type_between_rows_reads_back() {
    use std::sync::Arc;

    use serde_json::{Map, json};

    use dfe_clickhouse::dynamic::{ColumnDef, DynamicInsert, DynamicSchema};

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let client = server.tcp();
    client
        .execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();
    client
        .execute("CREATE OR REPLACE TABLE wire.mixed (d JSON) ENGINE = MergeTree ORDER BY tuple()")
        .await
        .unwrap();

    let schema = Arc::new(DynamicSchema::from_columns(
        "wire.mixed",
        vec![ColumnDef::new("d", "JSON")],
    ));
    let mut insert = DynamicInsert::tcp(
        client.as_tcp().expect("the tcp arm").clone(),
        "wire",
        "mixed",
        schema,
    );
    for value in [json!({"a": 1}), json!({"a": "x"}), json!({"a": [1, 2]})] {
        let mut row = Map::new();
        row.insert("d".to_string(), value);
        insert.write_map(&row).await.expect("the row encodes");
    }
    insert.end().await.expect("the insert commits");

    let read = client
        .fetch_columns("SELECT d FROM wire.mixed ORDER BY toString(d)")
        .await;
    server.stop().await;

    let mut docs = read
        .expect("the mixed-type column reads back")
        .get::<String>("d")
        .unwrap();
    docs.sort();
    assert_eq!(docs, [r#"{"a":"x"}"#, r#"{"a":1}"#, r#"{"a":[1,2]}"#]);
}

/// A date-like string in a JSON document is stored as String over HTTP. The
/// server's default inference stores it as `Date` or `DateTime`, so a path that
/// also carries other strings mixes types and string comparisons on it fail.
///
/// The Native insert still infers: its String-to-JSON cast ignores the query's
/// inference settings, so the TCP row is pinned as `Date` until that changes.
#[tokio::test]
async fn a_date_like_json_string_stays_a_string() {
    use dfe_clickhouse::dynamic::DynamicSchemaCache;
    use serde_json::{Map, json};

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let (tcp, http) = (server.tcp(), server.http());
    tcp.execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();
    tcp.execute(
        "CREATE OR REPLACE TABLE wire.dates (n UInt32, d JSON) ENGINE = MergeTree ORDER BY n",
    )
    .await
    .unwrap();

    for (n, client) in [(0_u32, &http), (1, &tcp)] {
        let cache = DynamicSchemaCache::new(Duration::from_secs(60));
        let mut insert = client.dynamic_insert("wire", "dates", cache).await.unwrap();
        let mut row = Map::new();
        row.insert("n".to_string(), json!(n));
        row.insert(
            "d".to_string(),
            json!({"day": "2024-01-15", "at": "2024-01-15 10:00:00"}),
        );
        insert.write_map(&row).await.expect("the row encodes");
        insert.end().await.expect("the insert commits");
    }

    let read = tcp
        .fetch_columns(
            "SELECT CAST(dynamicType(d.day) AS String) AS day, \
             CAST(dynamicType(d.at) AS String) AS at FROM wire.dates ORDER BY n",
        )
        .await;
    server.stop().await;

    let read = read.expect("the path types read back");
    // One row per transport: HTTP first, then TCP.
    assert_eq!(read.get::<String>("day").unwrap(), ["String", "Date"]);
    assert_eq!(read.get::<String>("at").unwrap(), ["String", "DateTime"]);
}

/// A `JSON` column reads with or without the string flag,
/// `output_format_native_write_json_as_string`. At revision 54473
/// (`ProtocolDefines.h:109`) the server sends Object `V2`, which this decoder
/// reads. It has no reader for `V1` (`SerializationObject.h:37`), which a
/// server sends below that revision.
#[tokio::test]
async fn json_reads_with_or_without_the_string_flag() {
    const SQL: &str = r#"SELECT CAST('{"a":1}', 'JSON') AS doc"#;

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let with_flag = server.tcp().fetch_columns(SQL).await;
    let without = TcpClient::new(format!("{}:{}", server.host, server.native_port))
        .with_json_as_string(false)
        .query(SQL)
        .fetch_blocks()
        .await;
    server.stop().await;

    assert_eq!(
        with_flag
            .expect("the default reads JSON")
            .get::<String>("doc")
            .unwrap(),
        [r#"{"a":1}"#]
    );
    // The raw path returns blocks; the payload block is the one with rows.
    let blocks = without.expect("V2 serialisation reads without the flag");
    let payload: Vec<String> = blocks
        .iter()
        .filter(|b| b.num_rows > 0)
        .flat_map(|b| b.column_as::<String>("doc").expect("doc reads as text"))
        .collect();
    assert_eq!(payload, [r#"{"a":1}"#]);
}

/// A column whose values the server moved out of their typed storage: a JSON
/// path past `max_dynamic_paths` (shared data), a JSON or `Dynamic` type past
/// its type limit (`SharedVariant`).
struct Spill {
    ty: &'static str,
    /// SQL literals, one per row.
    values: &'static [&'static str],
    /// The client setting the plain read uses.
    json_as_string: bool,
    /// What the caller is told to do instead.
    remedy: &'static str,
    /// A SELECT expression that reads every value, and what it returns.
    whole: &'static str,
    want: &'static [&'static str],
}

const SPILLS: &[Spill] = &[
    Spill {
        ty: "JSON(max_dynamic_paths=0)",
        values: &[r#"'{"a":1,"b":"x"}'"#],
        json_as_string: false,
        remedy: "with_json_as_string(true)",
        whole: "d",
        want: &[r#"{"a":1,"b":"x"}"#],
    },
    Spill {
        ty: "JSON(max_dynamic_paths=2)",
        values: &[r#"'{"a":1,"b":2,"c":3,"d":4}'"#],
        json_as_string: false,
        remedy: "with_json_as_string(true)",
        whole: "d",
        want: &[r#"{"a":1,"b":2,"c":3,"d":4}"#],
    },
    Spill {
        ty: "JSON(max_dynamic_types=1)",
        values: &[r#"'{"a":1}'"#, r#"'{"a":"x"}'"#, r#"'{"a":[1,2]}'"#],
        json_as_string: false,
        remedy: "with_json_as_string(true)",
        whole: "d",
        want: &[r#"{"a":1}"#, r#"{"a":"x"}"#, r#"{"a":[1,2]}"#],
    },
    // No client setting applies to Dynamic, so even the default read refuses.
    Spill {
        ty: "Dynamic(max_types=1)",
        values: &["42::UInt64", "'x'", "[1, 2]::Array(UInt8)"],
        json_as_string: true,
        remedy: "AS String)",
        whole: "CAST(d AS String) AS d",
        want: &["42", "x", "[1,2]"],
    },
];

/// A spilled value must fail the read loudly, naming the column and the way
/// to read it, and that way must read every value.
#[tokio::test]
async fn spilled_values_are_refused_never_dropped() {
    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let client = server.tcp();
    client
        .execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();

    let mut failures = Vec::new();
    for (i, spill) in SPILLS.iter().enumerate() {
        let (ty, table) = (spill.ty, format!("wire.spill{i}"));
        client
            .execute(&format!(
                "CREATE OR REPLACE TABLE {table} (n UInt8, d {ty}) ENGINE = MergeTree ORDER BY n"
            ))
            .await
            .unwrap();
        let rows: Vec<String> = (0..)
            .zip(spill.values)
            .map(|(n, v)| format!("({n}, {v})"))
            .collect();
        client
            .execute(&format!("INSERT INTO {table} VALUES {}", rows.join(", ")))
            .await
            .unwrap();

        let whole = format!("SELECT {} FROM {table} ORDER BY n", spill.whole);
        match client
            .fetch_columns(&whole)
            .await
            .and_then(|c| c.get::<String>("d"))
        {
            Ok(got) if got == spill.want => {}
            other => failures.push(format!("{ty}: {} read {other:?}", spill.whole)),
        }
        let raw = TcpClient::new(format!("{}:{}", server.host, server.native_port))
            .with_json_as_string(spill.json_as_string)
            .query(&format!("SELECT d FROM {table} ORDER BY n"))
            .fetch_blocks()
            .await;
        match raw {
            Err(e)
                if e.to_string().contains("column 'd'") && e.to_string().contains(spill.remedy) => {
            }
            other => failures.push(format!(
                "{ty}: expected an error naming column 'd' and {}, got {:?}",
                spill.remedy,
                other.map(|b| b
                    .iter()
                    .filter(|b| b.num_rows > 0)
                    .flat_map(|b| b.column_as::<String>("d").unwrap_or_default())
                    .collect::<Vec<_>>())
            )),
        }
        // HTTP reads through the same decoder, always with the string flag on.
        if spill.json_as_string {
            match server
                .http()
                .fetch_columns(&format!("SELECT d FROM {table} ORDER BY n"))
                .await
            {
                Err(e)
                    if e.to_string().contains("column 'd'")
                        && e.to_string().contains(spill.remedy) => {}
                other => failures.push(format!(
                    "{ty}: over HTTP, expected an error naming column 'd', got {:?}",
                    other.and_then(|c| c.get::<String>("d"))
                )),
            }
        }
    }

    server.stop().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Documents for a plain `JSON` column, as `(name, rows, INSERT settings,
/// refused)`: one row per value type the server can hold in a path, scalar,
/// in an array and in a nested object, then the nesting shapes. A row that is
/// not refused must read back from the path-based serialisation byte for byte
/// as the server prints it.
const PATH_JSON: &[(&str, &[&str], &str, bool)] = &[
    ("Bool true", &[r#"{"v":true}"#], "", false),
    ("Bool false", &[r#"{"v":false}"#], "", false),
    ("Int64 min", &[r#"{"v":-9223372036854775808}"#], "", false),
    ("Int64 max", &[r#"{"v":9223372036854775807}"#], "", false),
    ("UInt64 max", &[r#"{"v":18446744073709551615}"#], "", false),
    (
        "Float64 fractional",
        &[r#"{"v":1.5,"w":0.1,"x":-0.25}"#],
        "",
        false,
    ),
    (
        "Float64 large",
        &[r#"{"v":1e300,"w":1.2345678901234568e29}"#],
        "",
        false,
    ),
    (
        "Float64 small",
        &[r#"{"v":1e-300,"w":0.000001}"#],
        "",
        false,
    ),
    (
        "Float64 whole",
        &[r#"{"v":100000000000000000000.0}"#],
        "",
        false,
    ),
    (
        "String escapes",
        &[r#"{"v":"q\"b\\s/n\nt\tc\u0001"}"#],
        "",
        false,
    ),
    ("String unicode", &[r#"{"v":"ünïcode 🎯"}"#], "", false),
    (
        "String control and separators",
        &[r#"{"v":"\b\f\r\u001f\u007f\u2028\u2029"}"#],
        "",
        false,
    ),
    // The edges of the plain-decimal range the server prints in.
    (
        "Float64 notation edges",
        &[r#"{"a":0.000001,"b":0.0000001,"c":123456789012345680000.0,"d":1e21,"e":-0.0}"#],
        "",
        false,
    ),
    // The server infers dates from strings and prints them in its time zone.
    ("Date", &[r#"{"v":"2026-11-01"}"#], "", true),
    (
        "DateTime64",
        &[r#"{"v":"2026-11-01 08:00:00.123456789"}"#],
        "",
        true,
    ),
    ("null", &[r#"{"v":null,"w":1}"#], "", false),
    ("array of Bool", &[r#"{"v":[true,false]}"#], "", false),
    (
        "array of Int64",
        &[r#"{"v":[-9223372036854775808,9223372036854775807]}"#],
        "",
        false,
    ),
    (
        "array of UInt64",
        &[r#"{"v":[18446744073709551615]}"#],
        "",
        false,
    ),
    ("array of Float64", &[r#"{"v":[1.5,1e300,0.1]}"#], "", false),
    ("array of String", &[r#"{"v":["a\"b","ü"]}"#], "", false),
    ("array of Date", &[r#"{"v":["2026-11-01"]}"#], "", true),
    ("array with null", &[r#"{"v":[1,null]}"#], "", false),
    ("array of arrays", &[r#"{"v":[[1,2],[3]]}"#], "", false),
    (
        "object of each scalar",
        &[
            r#"{"o":{"b":true,"f":0.1,"i":-9223372036854775808,"s":"x\ny","u":18446744073709551615}}"#,
        ],
        "",
        false,
    ),
    (
        "object holding a Date",
        &[r#"{"o":{"d":"2026-11-01"}}"#],
        "",
        true,
    ),
    ("one level", &[r#"{"a":{"b":1}}"#], "", false),
    (
        "mixed depths in one row",
        &[r#"{"a":{"b":{"c":1},"d":"x"},"e":2}"#],
        "",
        false,
    ),
    // An array of objects is `Array(JSON)`, whose own prefix the path-based
    // reader does not walk.
    (
        "array of objects",
        &[r#"{"items":[{"id":1},{"id":2,"tag":{"k":"v"}}]}"#],
        "",
        true,
    ),
    // `b-` sorts ahead of `b.x` as a full path, behind `b` as a key.
    (
        "sibling order",
        &[r#"{"a":{"b":{"x":1},"b-":2}}"#],
        "",
        false,
    ),
    (
        "a scalar and an object at one path in different rows",
        &[r#"{"a":1}"#, r#"{"a":{"b":2}}"#],
        "",
        false,
    ),
    // One row holding a value at `a` and at `a.b` has no faithful nesting.
    (
        "a scalar and an object at one path in one row",
        &[r#"{"a":1,"a.b":2}"#],
        "",
        true,
    ),
    // An escaped dot belongs to the key, which the path alone cannot show.
    (
        "a key holding a dot",
        &[r#"{"a.b":1}"#],
        " SETTINGS json_type_escape_dots_in_keys = 1",
        true,
    ),
];

/// The setting that makes the server send the flattened JSON serialisation
/// rather than V2.
const FLATTENED: &str = "output_format_native_use_flattened_dynamic_and_json_serialization";

/// The path-based read, in both serialisation versions, must print each
/// document exactly as the server does, and refuse the ones it cannot.
#[tokio::test]
async fn path_based_json_reads_byte_for_byte_like_the_server() {
    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let client = server.tcp();
    let raw = TcpClient::new(format!("{}:{}", server.host, server.native_port))
        .with_json_as_string(false);
    let readers = [
        ("V2", raw.clone()),
        ("flattened", raw.with_setting(FLATTENED, "1")),
    ];
    client
        .execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();

    let mut failures = Vec::new();
    for (i, (name, docs, settings, refused)) in PATH_JSON.iter().enumerate() {
        let table = format!("wire.path{i}");
        client
            .execute(&format!(
                "CREATE OR REPLACE TABLE {table} (n UInt8, d JSON) ENGINE = MergeTree ORDER BY n"
            ))
            .await
            .unwrap();
        let rows: Vec<String> = (0..)
            .zip(docs.iter())
            .map(|(n, doc)| {
                let quoted = doc.replace('\\', r"\\").replace('\'', r"\'");
                format!("({n}, '{quoted}')")
            })
            .collect();
        if let Err(e) = client
            .execute(&format!(
                "INSERT INTO {table}{settings} VALUES {}",
                rows.join(", ")
            ))
            .await
        {
            failures.push(format!("{name}: the server refused the insert: {e}"));
            continue;
        }

        let sql = format!("SELECT d FROM {table} ORDER BY n");
        let printed = client
            .fetch_columns(&sql)
            .await
            .and_then(|c| c.get::<String>("d"));
        for (version, reader) in &readers {
            let rebuilt = reader.query(&sql).fetch_blocks().await.map(|blocks| {
                blocks
                    .iter()
                    .filter(|b| b.num_rows > 0)
                    .flat_map(|b| b.column_as::<String>("d").unwrap_or_default())
                    .collect::<Vec<_>>()
            });
            match (refused, &printed, rebuilt) {
                (false, Ok(p), Ok(r)) if *p == r => {}
                (true, Ok(_), Err(e))
                    if e.to_string().contains("column 'd'")
                        && e.to_string().contains("with_json_as_string(true)") => {}
                (_, p, r) => failures.push(format!(
                    "{name} ({version}): server printed {p:?}, path read {r:?}"
                )),
            }
        }
    }

    server.stop().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Standalone `Dynamic` and `Variant` values, as `(column type, SQL value,
/// refused)`. A value that is not refused must read back as the server's own
/// `toJSONString` of it.
const DYNAMIC_VALUES: &[(&str, &str, bool)] = &[
    ("Dynamic", "true::Bool", false),
    ("Dynamic", "'q/x\"y'::String", false),
    ("Dynamic", "-9223372036854775808::Int64", false),
    ("Dynamic", "0.1::Float32", false),
    ("Dynamic", "1e-7::Float32", false),
    ("Dynamic", "3.4e38::Float32", false),
    ("Dynamic", "'2026-11-01'::Date", true),
    (
        "Dynamic",
        "'2026-11-01 08:00:00.123456789'::DateTime64(9)",
        true,
    ),
    ("Variant(Bool, String)", "true::Bool", false),
    ("Variant(Bool, String)", "'q/x\"y'::String", false),
    (
        "Variant(Int64, String)",
        "-9223372036854775808::Int64",
        false,
    ),
    ("Variant(Float32, String)", "0.1::Float32", false),
    ("Variant(Float32, String)", "1e-7::Float32", false),
    ("Variant(Float32, String)", "3.4e38::Float32", false),
    ("Variant(Date, String)", "'2026-11-01'::Date", true),
    (
        "Variant(DateTime64(9), String)",
        "'2026-11-01 08:00:00.123456789'::DateTime64(9)",
        true,
    ),
];

/// A `Dynamic` or `Variant` value must print as the server prints it, or be
/// refused by name with the cast that reads it, on both Dynamic serialisations.
#[tokio::test]
async fn dynamic_and_variant_values_print_like_the_server_or_refuse() {
    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let client = server.tcp();
    let readers = [
        ("V2", client.clone()),
        (
            "flattened",
            UnifiedClient::Tcp(
                TcpClient::new(format!("{}:{}", server.host, server.native_port))
                    .with_setting(FLATTENED, "1"),
            ),
        ),
    ];
    client
        .execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();

    let mut failures = Vec::new();
    for (i, (ty, value, refused)) in DYNAMIC_VALUES.iter().enumerate() {
        let table = format!("wire.dynval{i}");
        client
            .execute(&format!(
                "CREATE OR REPLACE TABLE {table} (d {ty}) ENGINE = MergeTree ORDER BY tuple()"
            ))
            .await
            .unwrap();
        client
            .execute(&format!("INSERT INTO {table} VALUES ({value})"))
            .await
            .unwrap();
        let printed = client
            .fetch_columns(&format!(
                "SELECT assumeNotNull(toJSONString(d)) AS d FROM {table}"
            ))
            .await
            .and_then(|c| c.get::<String>("d"));
        for (version, reader) in &readers {
            let read = reader
                .fetch_columns(&format!("SELECT d FROM {table}"))
                .await
                .and_then(|c| c.get::<String>("d"));
            match (refused, &printed, read) {
                (false, Ok(p), Ok(r)) if *p == r => {}
                (true, Ok(_), Err(e))
                    if e.to_string().contains("column 'd'")
                        && e.to_string().contains("AS String)") => {}
                (_, p, r) => failures.push(format!(
                    "{ty} {value} ({version}): server printed {p:?}, read {r:?}"
                )),
            }
        }
    }

    server.stop().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Server types the decoder has no representation for, as `(column type, the
/// value inserted, the server's spelling of the value's type)`.
///
/// Every SQL route into a JSON path infers its type from text, so a JSON path
/// of an unparsed type is pinned by `a_json_path_of_an_unparsed_type_is_unsupported`
/// in `src/native/columns.rs` instead.
const UNREPRESENTABLE: &[(&str, &str, &str)] = &[
    (
        "Dynamic",
        "CAST(tuple(1), 'Tuple(x UInt8)')",
        "Tuple(x UInt8)",
    ),
    ("Dynamic", "toIntervalSecond(5)", "IntervalSecond"),
];

/// A value of a type the decoder cannot represent is an unsupported value,
/// never a malformed response: the error is `Unsupported` and names the column
/// and the server's spelling of the type, on both serialisations.
#[tokio::test]
async fn an_unrepresentable_type_is_unsupported_not_a_bad_response() {
    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let client = server.tcp();
    let raw = TcpClient::new(format!("{}:{}", server.host, server.native_port))
        .with_json_as_string(false);
    let readers = [
        ("V2", raw.clone()),
        ("flattened", raw.with_setting(FLATTENED, "1")),
    ];
    client
        .execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();

    let mut failures = Vec::new();
    for (i, (ty, value, spelling)) in UNREPRESENTABLE.iter().enumerate() {
        let table = format!("wire.unrep{i}");
        client
            .execute(&format!(
                "CREATE OR REPLACE TABLE {table} (d {ty}) ENGINE = MergeTree ORDER BY tuple()"
            ))
            .await
            .unwrap();
        if let Err(e) = client
            .execute(&format!("INSERT INTO {table} SELECT {value}"))
            .await
        {
            failures.push(format!("{ty}: the server refused the insert: {e}"));
            continue;
        }
        for (version, reader) in &readers {
            match reader
                .query(&format!("SELECT d FROM {table}"))
                .fetch_blocks()
                .await
            {
                Err(dfe_clickhouse::Error::Unsupported(m))
                    if m.contains("column 'd'") && m.contains(spelling) => {}
                other => failures.push(format!(
                    "{ty} holding {spelling} ({version}): {:?}",
                    other.map(|b| b.len())
                )),
            }
        }
    }

    server.stop().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// A JSON column with a typed path inserts through the dynamic path on both
/// transports and reads back in string mode on both. The path-based read
/// would have to decode the typed sub-column, so it refuses.
#[tokio::test]
async fn typed_path_json_round_trips_in_string_mode() {
    const DOC: &str = r#"{"a":{"b":7},"x":"y"}"#;

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let (tcp, http) = (server.tcp(), server.http());
    tcp.execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();
    tcp.execute(
        "CREATE OR REPLACE TABLE wire.typed (n UInt32, d JSON(`a.b` UInt32)) \
         ENGINE = MergeTree ORDER BY n",
    )
    .await
    .unwrap();

    let mut failures = Vec::new();
    for (n, client) in [(0u32, &http), (1, &tcp)] {
        let cache = dfe_clickhouse::dynamic::DynamicSchemaCache::new(Duration::from_secs(60));
        let outcome = async {
            let mut insert = client.dynamic_insert("wire", "typed", cache).await?;
            let mut row = serde_json::Map::new();
            row.insert("n".to_string(), n.into());
            row.insert("d".to_string(), serde_json::from_str(DOC).unwrap());
            insert.write_map(&row).await?;
            insert.end().await?;
            Ok::<_, dfe_clickhouse::Error>(())
        }
        .await;
        if let Err(e) = outcome {
            failures.push(format!("{:?} insert: {e}", client.transport()));
        }
    }
    for client in [&tcp, &http] {
        match client
            .fetch_columns("SELECT d FROM wire.typed ORDER BY n")
            .await
            .and_then(|c| c.get::<String>("d"))
        {
            Ok(docs) if docs == [DOC, DOC] => {}
            other => failures.push(format!("{:?} read {other:?}", client.transport())),
        }
    }
    let raw = TcpClient::new(format!("{}:{}", server.host, server.native_port))
        .with_json_as_string(false)
        .query("SELECT d FROM wire.typed")
        .fetch_blocks()
        .await;
    match raw {
        Err(e) if e.to_string().contains("column 'd'") && e.to_string().contains("typed") => {}
        other => failures.push(format!("path-based read: {:?}", other.map(|b| b.len()))),
    }

    server.stop().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// One sparse-matrix row: a column of 10,000 rows that is `default` except at
/// row 5,000, which is `value`.
struct SparseCase {
    ch_type: &'static str,
    value: &'static str,
    default: &'static str,
    /// Extra `MergeTree` settings for the sparse table.
    settings: &'static str,
    /// `system.parts_columns` serialisations of the column's subcolumns, or of
    /// the column itself where it has none, after the merge.
    stored: &'static [&'static str],
    /// `None` reads the same as the dense copy. `Some(text)` is an error
    /// containing `text`, never a timeout.
    refused: Option<&'static str>,
}

const fn sparse(
    ch_type: &'static str,
    value: &'static str,
    default: &'static str,
    stored: &'static [&'static str],
) -> SparseCase {
    SparseCase {
        ch_type,
        value,
        default,
        settings: "",
        stored,
        refused: None,
    }
}

const SPARSE_CASES: &[SparseCase] = &[
    sparse("UInt64", "42", "0", &["Sparse"]),
    sparse(
        "Tuple(UInt64, String)",
        "(42, 'x')",
        "(0, '')",
        &["Sparse", "Sparse", "Sparse"],
    ),
    // The Nullable element stays dense: the default nullable serialisation
    // has no sparse form.
    sparse(
        "Tuple(Nullable(UInt64), String)",
        "(42, 'x')",
        "(if(number % 2 = 0, NULL, 0), '')",
        &["Default", "Default", "Sparse", "Sparse"],
    ),
    SparseCase {
        settings: ", nullable_serialization_version = 'allow_sparse'",
        ..sparse(
            "Tuple(Nullable(UInt64), String)",
            "(42, 'x')",
            // A NULL built per row, so the value under it is 0 in the dense
            // copy too rather than whatever the constant-NULL branch leaves.
            "(nullIf(number * 0, 0), '')",
            &["Sparse", "Sparse", "Sparse"],
        )
    },
    sparse(
        "Tuple(UInt64, Tuple(UInt64, String))",
        "(42, (7, 'x'))",
        "(0, (0, ''))",
        &["Sparse", "Sparse", "Sparse", "Sparse"],
    ),
    // The wrapper is transparent on the wire, kind stacks included.
    SparseCase {
        settings: ", nullable_serialization_version = 'allow_sparse'",
        ..sparse(
            "SimpleAggregateFunction(any, Tuple(Nullable(UInt64), String))",
            "(42, 'x')",
            "(nullIf(number * 0, 0), '')",
            &["Sparse", "Sparse", "Sparse"],
        )
    },
    sparse(
        "Array(Tuple(UInt64, String))",
        "[(42, 'x')]",
        "[(0, '')]",
        &["Default", "Default", "Default", "Default"],
    ),
    SparseCase {
        refused: Some("unknown column type"),
        ..sparse(
            "Tuple(a UInt64, b String)",
            "(42, 'x')",
            "(0, '')",
            &["Sparse", "Sparse", "Sparse"],
        )
    },
];

/// A `MergeTree` column that is almost all defaults, merged into one part, is
/// stored sparse, and a `Tuple` stores each element sparse on its own. Real
/// tables look like this: the server's default ratio is 0.9375.
///
/// The oracle is the same rows stored dense and read over the same transport,
/// so the only difference between the two reads is the serialisation.
#[tokio::test]
async fn sparse_columns_read_the_same_as_dense_ones() {
    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    // Short enough that a decoder waiting on bytes the server never sends
    // fails this test rather than stalling it.
    let tcp = UnifiedClient::Tcp(
        TcpClient::new(format!("{}:{}", server.host, server.native_port))
            .with_read_timeout(Some(Duration::from_secs(20))),
    );
    tcp.execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();

    let mut failures = Vec::new();
    for (i, case) in SPARSE_CASES.iter().enumerate() {
        if let Err(e) = run_sparse_case(&tcp, case, i).await {
            failures.push(format!("{}{}: {e}", case.ch_type, case.settings));
        }
    }

    server.stop().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Store one case sparse and dense, merge both, and read both back.
async fn run_sparse_case(
    tcp: &UnifiedClient,
    case: &SparseCase,
    index: usize,
) -> Result<(), String> {
    let (sparse, dense) = (format!("sparse{index}"), format!("dense{index}"));
    for (table, ratio, settings) in [(&sparse, "0.9", case.settings), (&dense, "1", "")] {
        for sql in [
            format!(
                "CREATE OR REPLACE TABLE wire.{table} (n UInt64, c {}) \
                 ENGINE = MergeTree ORDER BY n \
                 SETTINGS ratio_of_defaults_for_sparse_serialization = {ratio}{settings}",
                case.ch_type
            ),
            format!(
                "INSERT INTO wire.{table} \
                 SELECT number, if(number = 5000, {}, {}) FROM numbers(10000)",
                case.value, case.default
            ),
            format!("OPTIMIZE TABLE wire.{table} FINAL"),
        ] {
            tcp.execute(&sql)
                .await
                .map_err(|e| format!("{sql} rejected: {e}"))?;
        }
    }

    let stored = tcp
        .fetch_columns(&format!(
            "SELECT arrayStringConcat(if(empty(subcolumns.serializations), \
             [serialization_kind], subcolumns.serializations), ',') AS s \
             FROM system.parts_columns \
             WHERE active AND database = 'wire' AND table = '{sparse}' AND column = 'c'"
        ))
        .await
        .map_err(|e| format!("parts_columns read failed: {e}"))?
        .get::<String>("s")
        .map_err(|e| format!("parts_columns shape: {e}"))?;
    if stored != [case.stored.join(",")] {
        return Err(format!("stored {stored:?}, expected {:?}", case.stored));
    }

    // One thread keeps the single part's rows in one block, in order.
    let read = |table: &str| format!("SELECT c FROM wire.{table} SETTINGS max_threads = 1");
    match (tcp.fetch_columns(&read(&sparse)).await, case.refused) {
        (Err(e), Some(want)) if e.to_string().contains(want) => Ok(()),
        (Err(e), _) => Err(format!("sparse SELECT failed: {e}")),
        (Ok(_), Some(want)) => Err(format!("read it -- expected an error with {want:?}")),
        (Ok(over_sparse), None) => {
            let over_dense = tcp
                .fetch_columns(&read(&dense))
                .await
                .map_err(|e| format!("dense SELECT failed: {e}"))?;
            match first_difference(&rendered(&over_sparse, "c")?, &rendered(&over_dense, "c")?) {
                None => Ok(()),
                Some((s, d)) => Err(format!("sparse {s:?} != dense {d:?}")),
            }
        }
    }
}

/// A result set the server splits into several blocks must read back whole
/// and in order, on both transports.
#[tokio::test]
async fn a_multi_block_result_reads_back_whole_and_in_order() {
    const SQL: &str = "SELECT number AS n FROM system.numbers LIMIT 200000";

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let over_tcp = server.tcp().fetch_columns(SQL).await.unwrap();
    let over_http = server.http().fetch_columns(SQL).await.unwrap();
    let ns = over_tcp.get::<u64>("n").unwrap();
    let http_ns = over_http.get::<u64>("n").unwrap();
    server.stop().await;

    assert_eq!(ns.len(), 200_000, "every row must arrive");
    assert_eq!(ns[0], 0);
    assert_eq!(ns[199_999], 199_999);
    assert_eq!(http_ns, ns, "transports disagree");
}

/// `WITH TOTALS` and `extremes = 1` add rows that are not results. Over TCP
/// they arrive in their own packets, and the rows a caller reads are the
/// result rows alone, with the totals and extremes blocks still reachable.
#[tokio::test]
async fn totals_and_extremes_are_not_result_rows() {
    use dfe_clickhouse::native::BlockKind;

    const SQL: &str = "SELECT number % 2 AS k, count() AS c FROM numbers(10) \
                       GROUP BY k WITH TOTALS ORDER BY k SETTINGS extremes = 1";

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let read = server.tcp().fetch_columns(SQL).await;
    server.stop().await;
    let read = read.unwrap();

    assert_eq!(read.get::<u64>("c").unwrap(), [5, 5]);
    assert_eq!(read.rows(), 2);
    let kinds: Vec<BlockKind> = read
        .blocks()
        .iter()
        .filter(|b| b.num_rows > 0)
        .map(|b| b.kind)
        .collect();
    assert!(kinds.contains(&BlockKind::Totals), "{kinds:?}");
    assert!(kinds.contains(&BlockKind::Extremes), "{kinds:?}");
    let totals = read
        .blocks()
        .iter()
        .find(|b| b.kind == BlockKind::Totals)
        .unwrap();
    assert_eq!(totals.column_as::<u64>("c").unwrap(), [10]);
}

/// An exception raised part-way through a result set must surface as an
/// error, not as a short read that looks like success.
#[tokio::test]
async fn a_mid_stream_exception_surfaces_rather_than_truncating() {
    const SQL: &str = "SELECT throwIf(number = 50000) FROM system.numbers LIMIT 100000";

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let err = server
        .tcp()
        .fetch_columns(SQL)
        .await
        .expect_err("the server throws part-way through");
    server.stop().await;
    assert!(
        format!("{err}").contains("Value passed to 'throwIf'"),
        "the server's own message must reach the caller: {err}"
    );
}

/// The connection is reusable after a failed query: the actor drains and
/// returns to idle rather than staying poisoned.
#[tokio::test]
async fn a_failed_query_leaves_the_connection_usable() {
    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let client = server.tcp();
    let before = client_port(&client).await.unwrap();
    let missing = client.fetch_columns("SELECT * FROM no_such_table").await;
    let after = client_port(&client).await.unwrap();
    server.stop().await;
    let code = missing.err().and_then(|e| e.server_code());
    assert_eq!(code, Some(60));
    assert!(before.len() == 1 && before[0] > 0, "{before:?}");
    assert_eq!(after, before, "the pool reconnected");
}

/// One column type DFE schemas declare, as the `CREATE TABLE` spells it.
struct DfeType {
    ch_type: &'static str,
    /// `(the JSON value a row carries, what toString reads back)`.
    rows: &'static [(&'static str, &'static str)],
    /// The dynamic insert must refuse the type on both transports.
    refused: bool,
}

const fn reads(ch_type: &'static str, rows: &'static [(&'static str, &'static str)]) -> DfeType {
    DfeType {
        ch_type,
        rows,
        refused: false,
    }
}

/// `rows` carry the values written, and nothing is read back.
const fn refused(ch_type: &'static str, rows: &'static [(&'static str, &'static str)]) -> DfeType {
    DfeType {
        ch_type,
        rows,
        refused: true,
    }
}

/// Every type the DFE schemas emit, drawn from dfe-schemas' type registry and
/// column overrides, plus the two shapes the insert has no encoding for.
const DFE_TYPES: &[DfeType] = &[
    reads("String", &[(r#""x""#, "x"), (r#""""#, "")]),
    reads("Nullable(String)", &[("null", "NULL"), (r#""x""#, "x")]),
    reads("LowCardinality(String)", &[(r#""lc""#, "lc")]),
    // An empty string shares its bytes with the NULL slot's placeholder.
    reads(
        "LowCardinality(Nullable(String))",
        &[("null", "NULL"), (r#""lc""#, "lc"), (r#""""#, "")],
    ),
    reads("Int32", &[("-2147483648", "-2147483648")]),
    reads("Int64", &[("-9223372036854775808", "-9223372036854775808")]),
    reads("Nullable(Int64)", &[("null", "NULL"), ("7", "7")]),
    reads("UInt8", &[("255", "255")]),
    reads("UInt32", &[("4294967295", "4294967295")]),
    reads(
        "UInt64",
        &[("18446744073709551615", "18446744073709551615")],
    ),
    reads("Float64", &[("1.5", "1.5")]),
    reads("Nullable(Float64)", &[("null", "NULL"), ("-0.25", "-0.25")]),
    reads("Bool", &[("true", "true"), ("false", "false")]),
    reads("Date", &[(r#""2026-11-01""#, "2026-11-01")]),
    reads(
        "Nullable(Date)",
        &[("null", "NULL"), (r#""2026-11-01""#, "2026-11-01")],
    ),
    reads(
        "DateTime",
        &[(r#""2026-11-01T08:00:00Z""#, "2026-11-01 08:00:00")],
    ),
    reads(
        "DateTime('UTC')",
        &[(r#""2026-11-01T08:00:00Z""#, "2026-11-01 08:00:00")],
    ),
    reads(
        "DateTime64(3)",
        &[(r#""2026-11-01T08:00:00.123Z""#, "2026-11-01 08:00:00.123")],
    ),
    reads(
        "DateTime64(3, 'UTC')",
        &[(r#""2026-11-01T08:00:00.123Z""#, "2026-11-01 08:00:00.123")],
    ),
    reads(
        "Nullable(DateTime64(3, 'UTC'))",
        &[
            ("null", "NULL"),
            (r#""2026-11-01T08:00:00.5Z""#, "2026-11-01 08:00:00.500"),
        ],
    ),
    reads(
        "DateTime64(6, 'UTC')",
        &[(
            r#""2026-11-01T08:00:00.123456Z""#,
            "2026-11-01 08:00:00.123456",
        )],
    ),
    reads(
        "DateTime64(9)",
        &[(
            r#""2026-11-01T08:00:00.123456789Z""#,
            "2026-11-01 08:00:00.123456789",
        )],
    ),
    reads("IPv6", &[(r#""2001:db8::1""#, "2001:db8::1")]),
    reads("Nullable(IPv6)", &[("null", "NULL"), (r#""::1""#, "::1")]),
    reads(
        "UUID",
        &[(
            r#""6f1c2e8a-0000-4000-8000-000000000001""#,
            "6f1c2e8a-0000-4000-8000-000000000001",
        )],
    ),
    reads(
        "Nullable(UUID)",
        &[
            ("null", "NULL"),
            (
                r#""6f1c2e8a-0000-4000-8000-000000000002""#,
                "6f1c2e8a-0000-4000-8000-000000000002",
            ),
        ],
    ),
    reads(
        "JSON",
        &[(r#"{"a":1,"b":{"c":"x"}}"#, r#"{"a":1,"b":{"c":"x"}}"#)],
    ),
    reads(
        "JSON(max_dynamic_paths=2048)",
        &[(r#"{"a":1,"b":{"c":"x"}}"#, r#"{"a":1,"b":{"c":"x"}}"#)],
    ),
    reads(
        "JSON(max_dynamic_types=8, max_dynamic_paths=16, SKIP a.b, SKIP REGEXP 'x.*')",
        &[(
            r#"{"a":{"b":1,"c":2},"xy":3,"k":"v"}"#,
            r#"{"a":{"c":2},"k":"v"}"#,
        )],
    ),
    reads(
        "Nullable(JSON)",
        &[("null", "NULL"), (r#"{"a":1}"#, r#"{"a":1}"#)],
    ),
    reads("Point", &[("[1.5, -2.5]", "(1.5,-2.5)")]),
    reads(
        "Point",
        &[(r#"{"lat": -33.86, "lon": 151.21}"#, "(151.21,-33.86)")],
    ),
    reads("Enum8('a' = 1, 'b' = 2)", &[(r#""b""#, "b")]),
    reads(
        "Map(LowCardinality(String), String)",
        &[(r#"{"k":"v"}"#, "{'k':'v'}"), ("{}", "{}")],
    ),
    reads(
        "Array(String)",
        &[(r#"["a","b"]"#, "['a','b']"), ("[]", "[]")],
    ),
    reads("Array(IPv6)", &[(r#"["::1"]"#, "['::1']")]),
    reads("Array(Int64)", &[("[-1, 2]", "[-1,2]")]),
    reads("Array(Float64)", &[("[1.5]", "[1.5]")]),
    reads("Array(Float32)", &[("[0.5]", "[0.5]")]),
    reads(
        "Array(UInt64)",
        &[("[18446744073709551615]", "[18446744073709551615]")],
    ),
    reads(
        "Array(DateTime)",
        &[(r#"["2026-11-01T08:00:00Z"]"#, "['2026-11-01 08:00:00']")],
    ),
    reads(
        "Array(DateTime64(9))",
        &[(
            r#"["2026-11-01T08:00:00.000000001Z"]"#,
            "['2026-11-01 08:00:00.000000001']",
        )],
    ),
    reads(
        "Array(LowCardinality(String))",
        &[(r#"["a","a"]"#, "['a','a']")],
    ),
    reads(
        "Array(Map(LowCardinality(String), String))",
        &[(r#"[{"k":"v"}]"#, "[{'k':'v'}]")],
    ),
    reads("Array(JSON)", &[(r#"[{"a":1}]"#, r#"['{"a":1}']"#)]),
    reads(
        "Map(String, JSON)",
        &[(r#"{"k":{"a":1}}"#, r#"{'k':'{"a":1}'}"#)],
    ),
    reads(
        "JSON(`a.b` UInt32)",
        &[(r#"{"a":{"b":1},"c":"x"}"#, r#"{"a":{"b":1},"c":"x"}"#)],
    ),
    // An aggregate state has no value form a row could carry.
    refused("AggregateFunction(sum, UInt64)", &[("1", "")]),
];

/// Write each row of `case` through the dynamic insert on `client`, numbering
/// rows from `first`.
async fn dynamic_write(
    client: &UnifiedClient,
    table: &str,
    case: &DfeType,
    first: u32,
) -> Result<(), String> {
    use std::sync::Arc;

    use dfe_clickhouse::dynamic::DynamicSchemaCache;
    use serde_json::{Map, Value};

    let cache: Arc<DynamicSchemaCache> = DynamicSchemaCache::new(Duration::from_secs(60));
    let mut insert = client
        .dynamic_insert("wire", table, cache)
        .await
        .map_err(|e| e.to_string())?;
    for (n, (value, _)) in (first..).zip(case.rows) {
        let mut row = Map::new();
        row.insert("n".to_string(), Value::from(n));
        row.insert(
            "c".to_string(),
            serde_json::from_str(value).expect("the case value is valid JSON"),
        );
        insert.write_map(&row).await.map_err(|e| e.to_string())?;
    }
    insert.end().await.map(drop).map_err(|e| e.to_string())
}

/// Run one table row: write it over HTTP then TCP, and read both copies back
/// over both transports.
async fn dfe_type_round_trip(
    tcp: &UnifiedClient,
    http: &UnifiedClient,
    case: &DfeType,
    index: usize,
) -> Result<(), String> {
    let table = format!("dfe{index}");
    tcp.execute(&format!(
        "CREATE OR REPLACE TABLE wire.{table} (n UInt32, c {}) ENGINE = MergeTree ORDER BY n",
        case.ch_type
    ))
    .await
    .map_err(|e| format!("CREATE rejected: {e}"))?;

    let width = u32::try_from(case.rows.len()).unwrap();
    let written = [
        ("http", dynamic_write(http, &table, case, 0).await),
        ("tcp", dynamic_write(tcp, &table, case, width).await),
    ];
    if case.refused {
        return match written
            .iter()
            .find(|(_, r)| !r.as_ref().is_err_and(|e| e.contains("unsupported")))
        {
            None => Ok(()),
            Some((name, outcome)) => Err(format!(
                "{name} should refuse as unsupported, got {outcome:?}"
            )),
        };
    }
    for (name, outcome) in &written {
        outcome
            .as_ref()
            .map_err(|e| format!("{name} insert failed: {e}"))?;
    }

    let want: Vec<&str> = case.rows.iter().chain(case.rows).map(|(_, s)| *s).collect();
    let sql = format!(
        "SELECT CAST(ifNull(toString(c), 'NULL') AS String) AS s FROM wire.{table} ORDER BY n"
    );
    for (name, client) in [("tcp", tcp), ("http", http)] {
        let got = client
            .fetch_columns(&sql)
            .await
            .and_then(|c| c.get::<String>("s"))
            .map_err(|e| format!("{name} SELECT failed: {e}"))?;
        if got != want {
            return Err(format!("{name} read {got:?}, wanted {want:?}"));
        }
    }
    Ok(())
}

/// Every DFE column type must insert through the dynamic path on both
/// transports, with the schema each reads from `system.columns`, and read back
/// as the value that went in.
#[tokio::test]
async fn every_dfe_type_round_trips_through_the_dynamic_insert() {
    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let (tcp, http) = (server.tcp(), server.http());
    tcp.execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();

    let mut failures = Vec::new();
    for (i, case) in DFE_TYPES.iter().enumerate() {
        if let Err(e) = dfe_type_round_trip(&tcp, &http, case, i).await {
            failures.push(format!("{}: {e}", case.ch_type));
        }
    }

    server.stop().await;
    assert!(
        failures.is_empty(),
        "{} of {} types failed:\n{}",
        failures.len(),
        DFE_TYPES.len(),
        failures.join("\n")
    );
}

/// One coercion the dynamic insert owes a source value: the column, the rows
/// as JSON text, how to read the column back as text, and what must land.
struct Coercion {
    name: &'static str,
    /// Column definitions after `n UInt32`.
    columns: &'static str,
    /// One JSON object per row, `n` added on write.
    rows: &'static [&'static str],
    /// A String expression over the table, read in `n` order.
    read: &'static str,
    /// `None`: every row must be refused as a bad value, never retried.
    lands: Option<&'static [&'static str]>,
}

const fn lands(
    name: &'static str,
    columns: &'static str,
    rows: &'static [&'static str],
    read: &'static str,
    want: &'static [&'static str],
) -> Coercion {
    Coercion {
        name,
        columns,
        rows,
        read,
        lands: Some(want),
    }
}

const fn refuses(
    name: &'static str,
    columns: &'static str,
    row: &'static [&'static str],
) -> Coercion {
    Coercion {
        name,
        columns,
        rows: row,
        read: "''",
        lands: None,
    }
}

const COERCIONS: &[Coercion] = &[
    lands(
        "a defaulted column the first row omits",
        "a UInt32 DEFAULT 7, b String DEFAULT 'd'",
        &[r"{}", r#"{"a": 5, "b": "x"}"#],
        "concat(toString(a), '/', b)",
        &["7/d", "5/x"],
    ),
    lands(
        "an explicit null beside an omitted value, on a column with a DEFAULT",
        "a String DEFAULT 'd'",
        &[r#"{"a": null}"#, r"{}"],
        "a",
        &["", "d"],
    ),
    lands(
        "a key the table lacks",
        "a UInt32",
        &[r#"{"a": 1, "absent": "x"}"#],
        "toString(a)",
        &["1"],
    ),
    lands(
        "an Enum8 without a value, beside the server's default",
        "v Enum8('b' = 5, 'a' = -3)",
        &[r"{}", r#"{"v": null}"#],
        "concat(toString(v), '/', toString(defaultValueOfTypeName(toTypeName(v))))",
        &["a/a", "a/a"],
    ),
    lands(
        "an Enum16 without a value, beside the server's default",
        "v Enum16('x' = 300, 'y' = 200)",
        &[r"{}", r#"{"v": null}"#],
        "concat(toString(v), '/', toString(defaultValueOfTypeName(toTypeName(v))))",
        &["y/y", "y/y"],
    ),
    refuses(
        "a Decimal past its precision",
        "v Decimal(5, 2)",
        &[r#"{"v": "1000.00"}"#],
    ),
    refuses(
        "UUID text with a stray letter",
        "v UUID",
        &[r#"{"v": "12345678-1234-5678-1234-567812345678x"}"#],
    ),
    refuses("UInt8 past its width", "v UInt8", &[r#"{"v": 256}"#]),
    refuses("Int8 past its width", "v Int8", &[r#"{"v": 200}"#]),
    refuses("a negative UInt32", "v UInt32", &[r#"{"v": -1}"#]),
    refuses("UInt64 from 1e30", "v UInt64", &[r#"{"v": 1e30}"#]),
    lands(
        "Decimal text past 2^53",
        "v Decimal(38, 0)",
        &[r#"{"v": "9007199254740993"}"#],
        "toString(v)",
        &["9007199254740993"],
    ),
    lands(
        "Decimal number past 2^53",
        "v Decimal(38, 0)",
        &[r#"{"v": 9007199254740993}"#],
        "toString(v)",
        &["9007199254740993"],
    ),
    lands(
        "Decimal(38, 10) with 29 digits",
        "v Decimal(38, 10)",
        &[r#"{"v": "1234567890123456789.0123456789"}"#],
        "toString(v)",
        &["1234567890123456789.0123456789"],
    ),
    lands(
        "Decimal exponent text, exact",
        "v Decimal(38, 0)",
        &[r#"{"v": "1.2345678901234567891e19"}"#],
        "toString(v)",
        &["12345678901234567891"],
    ),
    lands(
        "Decimal negative exponent text",
        "v Decimal(18, 4)",
        &[r#"{"v": "-1.2345e-2"}"#],
        "toString(v)",
        &["-0.0123"],
    ),
    refuses(
        "Decimal(9, 2) past Int32",
        "v Decimal(9, 2)",
        &[r#"{"v": "99999999.99"}"#],
    ),
    lands(
        "DateTime64 at +10:00",
        "v DateTime64(3, 'UTC')",
        &[r#"{"v": "2026-09-26T20:00:00+10:00"}"#],
        "toString(v)",
        &["2026-09-26 10:00:00.000"],
    ),
    lands(
        "DateTime64 at -05:30 with a fraction",
        "v DateTime64(3, 'UTC')",
        &[r#"{"v": "2026-09-26T04:30:00.250-05:30"}"#],
        "toString(v)",
        &["2026-09-26 10:00:00.250"],
    ),
    lands(
        "DateTime64(6) from epoch milliseconds",
        "v DateTime64(6, 'UTC')",
        &[r#"{"v": 1790416800123}"#],
        "toString(v)",
        &["2026-09-26 10:00:00.123000"],
    ),
    lands(
        "DateTime64(3) from epoch seconds",
        "v DateTime64(3, 'UTC')",
        &[r#"{"v": 1790416800}"#],
        "toString(v)",
        &["2026-09-26 10:00:00.000"],
    ),
    lands(
        "DateTime64(9) from epoch microseconds as text",
        "v DateTime64(9, 'UTC')",
        &[r#"{"v": "1790416800123456"}"#],
        "toString(v)",
        &["2026-09-26 10:00:00.123456000"],
    ),
    lands(
        "DateTime64(3) from epoch milliseconds, unchanged",
        "v DateTime64(3, 'UTC')",
        &[r#"{"v": 1790416800123}"#],
        "toString(v)",
        &["2026-09-26 10:00:00.123"],
    ),
    lands(
        "DateTime at +10:00",
        "v DateTime('UTC')",
        &[r#"{"v": "2026-09-26T20:00:00+10:00"}"#],
        "toString(v)",
        &["2026-09-26 10:00:00"],
    ),
    lands(
        "IPv6 from IPv4 text",
        "v IPv6",
        &[r#"{"v": "10.0.0.1"}"#],
        "toString(v)",
        &["::ffff:10.0.0.1"],
    ),
    lands(
        "JSON root array",
        "v JSON",
        &[r#"{"v": ["a", "b"]}"#],
        "toString(v)",
        &[r#"{"list":["a","b"]}"#],
    ),
    lands(
        "JSON root array as text",
        "v JSON",
        &[r#"{"v": "[\"a\"]"}"#],
        "toString(v)",
        &[r#"{"list":["a"]}"#],
    ),
    lands(
        "JSON object as text",
        "v JSON",
        &[r#"{"v": "{\"a\": 1}"}"#],
        "toString(v)",
        &[r#"{"a":1}"#],
    ),
    lands(
        "JSON scalar",
        "v JSON",
        &[r#"{"v": 42}"#],
        "toString(v)",
        &[r#"{"value":42}"#],
    ),
    lands(
        "JSON text that is not JSON",
        "v JSON",
        &[r#"{"v": "not json"}"#],
        "toString(v)",
        &[r#"{"value":"not json"}"#],
    ),
    lands(
        "Point as 'lat,lon'",
        "v Point",
        &[r#"{"v": "41.12,-71.34"}"#],
        "toString(v)",
        &["(-71.34,41.12)"],
    ),
    lands(
        "Point as WKT",
        "v Point",
        &[r#"{"v": "POINT (-71.34 41.12)"}"#],
        "toString(v)",
        &["(-71.34,41.12)"],
    ),
    lands(
        "Point as GeoJSON",
        "v Point",
        &[r#"{"v": {"type": "Point", "coordinates": [-71.34, 41.12]}}"#],
        "toString(v)",
        &["(-71.34,41.12)"],
    ),
    refuses(
        "Point at latitude 100",
        "v Point",
        &[r#"{"v": {"lat": 100, "lon": 0}}"#],
    ),
    refuses("Point at longitude 200", "v Point", &[r#"{"v": [200, 0]}"#]),
    lands(
        "Ring",
        "v Ring",
        &[r#"{"v": [[1, 2], [3, 4]]}"#],
        "toString(v)",
        &["[(1,2),(3,4)]"],
    ),
    lands(
        "LineString",
        "v LineString",
        &[r#"{"v": [[1, 2], [3, 4]]}"#],
        "toString(v)",
        &["[(1,2),(3,4)]"],
    ),
    lands(
        "Polygon",
        "v Polygon",
        &[r#"{"v": [[[1, 2], [3, 4], [5, 6]]]}"#],
        "toString(v)",
        &["[[(1,2),(3,4),(5,6)]]"],
    ),
    lands(
        "MultiPolygon",
        "v MultiPolygon",
        &[r#"{"v": [[[[1, 2], [3, 4]]]]}"#],
        "toString(v)",
        &["[[[(1,2),(3,4)]]]"],
    ),
    lands(
        "Array given one value",
        "v Array(String)",
        &[r#"{"v": "one"}"#],
        "toString(v)",
        &["['one']"],
    ),
    lands(
        "Array(UInt32) given one value",
        "v Array(UInt32)",
        &[r#"{"v": 5}"#],
        "toString(v)",
        &["[5]"],
    ),
    lands(
        "Array(Point) given one point",
        "v Array(Point)",
        &[r#"{"v": [1.5, 2.5]}"#],
        "toString(v)",
        &["[(1.5,2.5)]"],
    ),
    refuses(
        "Enum8 given an undeclared number",
        "v Enum8('a' = 1, 'b' = 2)",
        &[r#"{"v": 5}"#],
    ),
    refuses(
        "Enum8 given an undeclared numeric string",
        "v Enum8('a' = 1, 'b' = 2)",
        &[r#"{"v": "3"}"#],
    ),
    lands(
        "Nullable Enum8 by name",
        "v Nullable(Enum8('on' = 1, 'off' = 2))",
        &[r#"{"v": "off"}"#],
        "ifNull(toString(v), 'NULL')",
        &["off"],
    ),
    lands(
        "SimpleAggregateFunction(sum, UInt64)",
        "v SimpleAggregateFunction(sum, UInt64)",
        &[r#"{"v": 5}"#],
        "toString(v)",
        &["5"],
    ),
    lands(
        "SimpleAggregateFunction over an Array",
        "v SimpleAggregateFunction(groupArrayArray, Array(String))",
        &[r#"{"v": ["a", "b"]}"#],
        "toString(v)",
        &["['a','b']"],
    ),
    lands(
        "Enum16 by number",
        "v Enum16('x' = 1000, 'y' = 2000)",
        &[r#"{"v": 2000}"#],
        "toString(v)",
        &["y"],
    ),
];

/// Insert one coercion case on `client`, then read it back on `reader`.
async fn coercion_outcome(
    client: &UnifiedClient,
    reader: &UnifiedClient,
    case: &Coercion,
    table: &str,
) -> Result<Vec<String>, dfe_clickhouse::dynamic::DynamicError> {
    use dfe_clickhouse::dynamic::DynamicSchemaCache;
    use serde_json::{Map, Value};

    let cache = DynamicSchemaCache::new(Duration::from_secs(60));
    let mut insert = match client.dynamic_insert("wire", table, cache).await {
        Ok(insert) => insert,
        Err(dfe_clickhouse::Error::Dynamic(e)) => return Err(e),
        Err(e) => panic!("{}: opening the insert failed: {e}", case.name),
    };
    for (n, row) in (0u32..).zip(case.rows) {
        let mut row: Map<String, Value> = serde_json::from_str(row).expect("case rows are JSON");
        row.insert("n".to_string(), Value::from(n));
        insert.write_map(&row).await?;
    }
    insert.end().await?;
    let sql = format!(
        "SELECT CAST({} AS String) AS s FROM wire.{table} ORDER BY n",
        case.read
    );
    Ok(reader
        .fetch_columns(&sql)
        .await
        .and_then(|c| c.get::<String>("s"))
        .unwrap_or_else(|e| panic!("{}: reading back failed: {e}", case.name)))
}

/// Every coercion lands as the value the source meant, or is refused as a bad
/// value, on both transports. A refusal must not be retriable: a caller
/// retrying a row the encoder will never accept holds it for good.
#[tokio::test]
async fn every_coercion_lands_or_is_refused_on_both_transports() {
    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let (tcp, http) = (server.tcp(), server.http());
    tcp.execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();

    let mut wrong = Vec::new();
    for (i, case) in COERCIONS.iter().enumerate() {
        for (name, client) in [("http", &http), ("tcp", &tcp)] {
            let table = format!("coerce_{name}_{i}");
            tcp.execute(&format!(
                "CREATE OR REPLACE TABLE wire.{table} (n UInt32, {}) ENGINE = MergeTree ORDER BY n",
                case.columns
            ))
            .await
            .unwrap();
            let outcome = coercion_outcome(client, &tcp, case, &table).await;
            let right = match (&case.lands, &outcome) {
                (None, Err(e)) => !e.is_retriable(),
                (Some(want), Ok(got)) => got.iter().map(String::as_str).eq(want.iter().copied()),
                _ => false,
            };
            if !right {
                wrong.push(format!("WRONG {} over {name}: {outcome:?}", case.name));
            }
        }
    }

    server.stop().await;
    assert!(
        wrong.is_empty(),
        "{} of {} cases WRONG:\n{}",
        wrong.len(),
        COERCIONS.len() * 2,
        wrong.join("\n")
    );
}

/// Write `rows` of `(n, d)` through the dynamic insert, leaving `d` out of the
/// row map where it is `None`.
async fn write_n_d(
    client: &UnifiedClient,
    table: &str,
    rows: &[Option<&str>],
) -> Result<u64, dfe_clickhouse::Error> {
    use dfe_clickhouse::dynamic::DynamicSchemaCache;
    use serde_json::{Map, Value};

    let cache = DynamicSchemaCache::new(Duration::from_secs(60));
    let mut insert = client.dynamic_insert("wire", table, cache).await?;
    for (n, d) in (0u32..).zip(rows) {
        let mut row = Map::new();
        row.insert("n".to_string(), Value::from(n));
        if let Some(d) = d {
            row.insert("d".to_string(), Value::from(*d));
        }
        insert.write_map(&row).await?;
    }
    Ok(insert.end().await?)
}

/// A defaulted column takes the row's value where the row carries one and the
/// server's default where it does not, whichever shape the first row has. The
/// batch is one INSERT per set of defaulted columns its rows carry, not one per
/// change of set, so three alternating rows are two INSERTs.
#[tokio::test]
async fn a_defaulted_column_is_kept_or_defaulted_row_by_row() {
    const ORDERS: [&[Option<&str>]; 2] = [
        &[None, Some("given"), None],
        &[Some("given"), None, Some("again")],
    ];

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let tcp = server.tcp();
    tcp.execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();

    // A client default that makes a reader fill a field the input omits with
    // the type's zero rather than its DEFAULT expression.
    let http_defaults_off = UnifiedClient::Http(
        Client::default()
            .with_url(format!("http://{}:{}", server.host, server.http_port))
            .with_setting("input_format_defaults_for_omitted_fields", "0"),
    );

    let over_http = [
        ("http", server.http()),
        ("httpoff", http_defaults_off),
        #[cfg(feature = "lz4")]
        ("httplz4", server.http_with(clickhouse::Compression::Lz4)),
    ];

    // An environment-named server's log still holds the last run's INSERTs.
    let began = server_now(&tcp).await;
    let clients: Vec<_> = over_http
        .into_iter()
        .chain([("tcp", tcp.clone())])
        .collect();

    let mut failures = Vec::new();
    for (name, client) in &clients {
        for (i, rows) in ORDERS.iter().enumerate() {
            let table = format!("defaults_{name}_{i}");
            tcp.execute(&format!(
                "CREATE OR REPLACE TABLE wire.{table} \
                 (n UInt32, d String DEFAULT 'dflt') ENGINE = MergeTree ORDER BY n"
            ))
            .await
            .unwrap();
            match write_n_d(client, &table, rows).await {
                Ok(3) => {}
                other => failures.push(format!("{name} {rows:?} insert: {other:?}")),
            }
            let want: Vec<&str> = rows.iter().map(|d| d.unwrap_or("dflt")).collect();
            let got = tcp
                .fetch_columns(&format!("SELECT d FROM wire.{table} ORDER BY n"))
                .await
                .and_then(|c| c.get::<String>("d"));
            if !got.as_ref().is_ok_and(|got| *got == want) {
                failures.push(format!("{name} {rows:?} read {got:?}, wanted {want:?}"));
            }
        }
    }

    tcp.execute("SYSTEM FLUSH LOGS").await.unwrap();
    for (name, i) in clients
        .iter()
        .flat_map(|(name, _)| (0..ORDERS.len()).map(move |i| (*name, i)))
    {
        let inserts = tcp
            .fetch_columns(&format!(
                "SELECT count() AS c FROM system.query_log WHERE type = 'QueryFinish' \
                 AND query_start_time_microseconds >= fromUnixTimestamp64Micro({began}) \
                 AND query LIKE 'INSERT INTO `wire`.`defaults_{name}_{i}`%'"
            ))
            .await
            .and_then(|c| c.get::<u64>("c"));
        if !inserts.as_ref().is_ok_and(|c| *c == [2]) {
            failures.push(format!(
                "{name} order {i}: INSERT count {inserts:?}, wanted 2"
            ));
        }
    }

    server.stop().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// An HTTP dynamic insert sends its rows as it goes: the server is running the
/// INSERT while rows are still being written, so the batch is never held whole.
#[tokio::test]
async fn an_http_dynamic_insert_streams_before_it_ends() {
    use dfe_clickhouse::dynamic::DynamicSchemaCache;
    use serde_json::{Map, Value};

    const ROWS: u32 = 64;
    const RUNNING: &str = "SELECT count() AS c FROM system.processes \
                           WHERE query LIKE 'INSERT INTO `wire`.`streamed`%'";

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let (tcp, http) = (server.tcp(), server.http());
    tcp.execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();
    tcp.execute(
        "CREATE OR REPLACE TABLE wire.streamed (n UInt32, s String) \
         ENGINE = MergeTree ORDER BY n",
    )
    .await
    .unwrap();

    // 64 rows of 64 KiB: 4 MiB, several flushes past any sane buffer.
    let wide = "x".repeat(64 * 1024);
    let cache = DynamicSchemaCache::new(Duration::from_secs(60));
    let mut insert = http
        .dynamic_insert("wire", "streamed", cache)
        .await
        .unwrap();
    for n in 0..ROWS {
        let mut row = Map::new();
        row.insert("n".to_string(), Value::from(n));
        row.insert("s".to_string(), Value::from(wide.as_str()));
        insert.write_map(&row).await.unwrap();
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut running = 0;
    while running == 0 && tokio::time::Instant::now() < deadline {
        running = tcp
            .fetch_columns(RUNNING)
            .await
            .and_then(|c| c.get::<u64>("c"))
            .unwrap()[0];
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let written = insert.end().await;
    let stored = tcp
        .fetch_columns("SELECT count() AS c FROM wire.streamed")
        .await
        .and_then(|c| c.get::<u64>("c"));
    server.stop().await;

    assert!(
        running > 0,
        "no INSERT reached the server before end(): the whole batch sat in memory"
    );
    assert_eq!(written.unwrap(), u64::from(ROWS));
    assert_eq!(stored.unwrap(), [u64::from(ROWS)]);
}

/// A schema read hands the server the table name as a parameter, so a name
/// `sql::identifier` had to escape finds its own table over HTTP and TCP, and
/// a name that is no table reads as an empty schema, not a server error. The
/// comments come back as written, empty where there is none, and a byte that is
/// not UTF-8 is replaced rather than failing the read.
#[tokio::test]
async fn a_schema_read_finds_a_table_whose_name_has_awkward_characters() {
    use dfe_clickhouse::dynamic::{DynamicError, fetch_dynamic_schema, fetch_dynamic_schema_tcp};
    use dfe_clickhouse::sql;

    const TABLE_COMMENT: &str = "the table's `comment`\twith a \\ in it";
    const COLUMN_COMMENT: &str = "@renamed('from\\to')\n";

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let (tcp, http) = (server.tcp(), server.http());
    tcp.execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();
    let (http_client, tcp_client) = (http.as_http().unwrap(), tcp.as_tcp().unwrap());

    let on_column = format!("COMMENT {}", sql::string(COLUMN_COMMENT));
    let on_table = format!("COMMENT {}", sql::string(TABLE_COMMENT));
    // (table, column's COMMENT clause, table's, comments read back)
    let commented = |name| {
        (
            name,
            &*on_column,
            &*on_table,
            (COLUMN_COMMENT, TABLE_COMMENT),
        )
    };
    let tables = [
        commented(r"it's\a"),
        commented("back`tick"),
        commented("tab\there"),
        commented("line\nbreak"),
        commented("cr\rhere"),
        ("bare", "", "", ("", "")),
        (
            "latin_1",
            r"COMMENT 'caf\xE9'",
            r"COMMENT '\xFFt'",
            ("caf\u{fffd}", "\u{fffd}t"),
        ),
    ];

    let mut failures = Vec::new();
    for (name, on_column, on_table, (column, table)) in tables {
        tcp.execute(&format!(
            "CREATE OR REPLACE TABLE wire.{} (n UInt32, s String {on_column}) \
             ENGINE = MergeTree ORDER BY n {on_table}",
            sql::identifier(name),
        ))
        .await
        .unwrap();
        let over_http = fetch_dynamic_schema(http_client, "wire", name, None).await;
        let over_tcp = fetch_dynamic_schema_tcp(tcp_client, "wire", name, None).await;
        match (over_http, over_tcp) {
            (Ok(h), Ok(t)) if h.len() == 2 && h.same_columns(&t) => {
                for schema in [h, t] {
                    let of = |column| schema.column(column).map(|c| c.comment.as_str());
                    if (schema.comment.as_str(), of("n"), of("s"))
                        != (table, Some(""), Some(column))
                    {
                        failures.push(format!("{name:?}: wrong comments: {schema:?}"));
                    }
                }
            }
            other => failures.push(format!("{name:?}: {other:?}")),
        }
    }

    let missing = (
        fetch_dynamic_schema(http_client, "wire", "it's no table", None).await,
        fetch_dynamic_schema_tcp(tcp_client, "wire", "it's no table", None).await,
    );
    server.stop().await;

    assert!(failures.is_empty(), "{}", failures.join("\n"));
    for read in [missing.0, missing.1] {
        assert!(
            matches!(read, Err(DynamicError::EmptySchema { .. })),
            "{read:?}"
        );
    }
}

/// A transient server rejection stays retriable on both transports. A table
/// capped at one part answers its second insert with code 252, `TOO_MANY_PARTS`.
#[tokio::test]
async fn a_transient_server_rejection_is_retriable_on_both_transports() {
    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let (tcp, http) = (server.tcp(), server.http());
    tcp.execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();

    let mut failures = Vec::new();
    for (name, client) in [("http", &http), ("tcp", &tcp)] {
        let table = format!("one_part_{name}");
        tcp.execute(&format!(
            "CREATE OR REPLACE TABLE wire.{table} (n UInt32, d String) \
             ENGINE = MergeTree ORDER BY n \
             SETTINGS parts_to_delay_insert = 1, parts_to_throw_insert = 1"
        ))
        .await
        .unwrap();
        if let Err(e) = write_n_d(client, &table, &[Some("first")]).await {
            failures.push(format!("{name} first insert: {e}"));
            continue;
        }
        match write_n_d(client, &table, &[Some("second")]).await {
            Err(e) if e.is_retriable() && e.server_code() == Some(252) => {}
            other => failures.push(format!("{name} second insert: {other:?}")),
        }
    }

    server.stop().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// A server rejection is classed by who is at fault, on both transports: rows
/// a constraint or a view refuses are bad, a dropped table is a stale schema,
/// and a full disk or a read-only login says nothing about the rows.
#[tokio::test]
async fn a_server_rejection_is_classed_by_who_is_at_fault() {
    use dfe_clickhouse::dynamic::{DynamicError, DynamicSchemaCache};
    use serde_json::json;

    /// The class the rejection takes.
    #[derive(Debug, Clone, Copy)]
    enum Class {
        Rows,
        Schema,
        Server,
    }
    // (case, code, class, table settings and columns, SQL run once the schema
    // is cached). `{t}` is the table.
    let cases = [
        (
            "constraint",
            469,
            Class::Rows,
            "(n UInt32, v String, CONSTRAINT c CHECK v != 'bad') ENGINE = MergeTree ORDER BY n",
            "SELECT 1",
        ),
        (
            "view_throws",
            395,
            Class::Rows,
            "(n UInt32, v String) ENGINE = MergeTree ORDER BY n",
            "CREATE MATERIALIZED VIEW wire.{t}_mv ENGINE = Null AS \
             SELECT throwIf(v = 'bad') AS x FROM wire.{t}",
        ),
        (
            "view_parses",
            6,
            Class::Rows,
            "(n UInt32, v String) ENGINE = MergeTree ORDER BY n",
            "CREATE MATERIALIZED VIEW wire.{t}_mv ENGINE = Null AS \
             SELECT toUInt32(v) AS x FROM wire.{t}",
        ),
        (
            "dropped",
            60,
            Class::Schema,
            "(n UInt32, v String) ENGINE = MergeTree ORDER BY n",
            "DROP TABLE wire.{t} SYNC",
        ),
        (
            "full_disk",
            243,
            Class::Server,
            "(n UInt32, v String) ENGINE = MergeTree ORDER BY n",
            "ALTER TABLE wire.{t} MODIFY SETTING \
             min_free_disk_bytes_to_perform_insert = 1000000000000000000",
        ),
        (
            "read_only",
            164,
            Class::Server,
            "(n UInt32, v String) ENGINE = MergeTree ORDER BY n",
            "SELECT 1",
        ),
    ];

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let (tcp, http) = (server.tcp(), server.http());
    let read_only = [
        UnifiedClient::Http(
            Client::default()
                .with_url(format!("http://{}:{}", server.host, server.http_port))
                .with_setting("readonly", "1"),
        ),
        UnifiedClient::Tcp(
            TcpClient::new(format!("{}:{}", server.host, server.native_port))
                .with_setting("readonly", "1"),
        ),
    ];
    tcp.execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();

    let mut failures = Vec::new();
    for ((name, client), read_only) in [("http", &http), ("tcp", &tcp)].into_iter().zip(&read_only)
    {
        for (case, code, class, table_sql, then) in &cases {
            let table = format!("fault_{name}_{case}");
            tcp.execute(&format!("CREATE OR REPLACE TABLE wire.{table} {table_sql}"))
                .await
                .unwrap();
            let cache = DynamicSchemaCache::new(Duration::from_secs(300));
            if let Err(e) = write_n_v(client, &table, &cache, 0, json!("1")).await {
                failures.push(format!("{name} {case}: priming insert: {e}"));
                continue;
            }
            tcp.execute(&then.replace("{t}", &table)).await.unwrap();

            let client = if *case == "read_only" {
                read_only
            } else {
                client
            };
            let outcome = write_n_v(client, &table, &cache, 1, json!("bad")).await;
            let right = outcome.as_ref().is_err_and(|e| {
                let classed = match class {
                    Class::Rows => matches!(e, DynamicError::EncodingError { .. }),
                    Class::Schema => matches!(e, DynamicError::SchemaMismatch { .. }),
                    Class::Server => matches!(e, DynamicError::Transport { .. }),
                };
                classed && e.server_code() == Some(*code)
            });
            if !right {
                failures.push(format!(
                    "{name} {case}: wanted {class:?} {code}: {outcome:?}"
                ));
            }
        }
    }

    server.stop().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Both transports send a batch as the same INSERTs: rows that alternate between
/// two late sets of defaulted columns are not one INSERT each. The second batch
/// fills a block of a set that has no connection, which TCP hands over.
#[tokio::test]
async fn both_transports_group_a_batch_the_same_way() {
    use dfe_clickhouse::dynamic::DynamicSchemaCache;
    use serde_json::{Map, Value};

    const WIDE: usize = 600 * 1024;
    // Which of three defaulted columns each row supplies, as bits, and how wide
    // its value is.
    let batches: [(&str, &[(u8, usize)], Option<u64>); 2] = [
        (
            "late_sets",
            &[
                (0, 1),
                (1, 1),
                (2, 1),
                (3, 1),
                (4, 1),
                (5, 1),
                (4, 1),
                (5, 1),
                (4, 1),
                (0, 1),
            ],
            Some(7),
        ),
        (
            "full_block",
            &[
                (1, 1),
                (2, WIDE),
                (1, 1),
                (2, WIDE),
                (1, 1),
                (2, 1),
                (4, WIDE),
                (4, WIDE),
                (1, 1),
            ],
            None,
        ),
    ];

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let (tcp, http) = (server.tcp(), server.http());
    tcp.execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();

    // An environment-named server's log still holds the last run's INSERTs.
    let began = server_now(&tcp).await;
    let mut failures = Vec::new();
    for (case, rows, inserts) in batches {
        for (name, client) in [("http", &http), ("tcp", &tcp)] {
            let table = format!("grouped_{case}_{name}");
            tcp.execute(&format!(
                "CREATE OR REPLACE TABLE wire.{table} (n UInt32, a String DEFAULT 'd', \
                 b String DEFAULT 'd', c String DEFAULT 'd') ENGINE = MergeTree ORDER BY n"
            ))
            .await
            .unwrap();
            let cache = DynamicSchemaCache::new(Duration::from_secs(300));
            let mut insert = client.dynamic_insert("wire", &table, cache).await.unwrap();
            for (n, (set, width)) in (0u32..).zip(rows) {
                let mut row = Map::from_iter([("n".to_string(), Value::from(n))]);
                for (bit, column) in ["a", "b", "c"].into_iter().enumerate() {
                    if set >> bit & 1 == 1 {
                        row.insert(column.to_string(), Value::from("x".repeat(*width)));
                    }
                }
                insert.write_map(&row).await.unwrap();
            }
            let ended = insert.end().await;
            if !matches!(ended, Ok(n) if n == rows.len() as u64) {
                failures.push(format!("{case} over {name}: {ended:?}"));
            }

            let stored = tcp
                .fetch_columns(&format!(
                    "SELECT concat(if(a = 'd', 'd', toString(length(a))), ' ', \
                     if(b = 'd', 'd', toString(length(b))), ' ', \
                     if(c = 'd', 'd', toString(length(c)))) AS s FROM wire.{table} ORDER BY n"
                ))
                .await
                .and_then(|c| c.get::<String>("s"));
            let want: Vec<String> = rows
                .iter()
                .map(|(set, width)| {
                    [0, 1, 2]
                        .map(|bit| match set >> bit & 1 {
                            1 => width.to_string(),
                            _ => "d".to_string(),
                        })
                        .join(" ")
                })
                .collect();
            if !stored.as_ref().is_ok_and(|stored| *stored == want) {
                failures.push(format!(
                    "{case} over {name}: stored {stored:?}, not {want:?}"
                ));
            }

            tcp.execute("SYSTEM FLUSH LOGS").await.unwrap();
            let count = tcp
                .fetch_columns(&format!(
                    "SELECT uniqExact(query_id) AS c FROM system.query_log \
                     WHERE type = 'QueryFinish' AND query_kind = 'Insert' \
                     AND query_start_time_microseconds >= fromUnixTimestamp64Micro({began}) \
                     AND has(tables, 'wire.{table}')"
                ))
                .await
                .and_then(|c| c.get::<u64>("c"));
            if inserts.is_some_and(|want| !matches!(count.as_deref(), Ok([n]) if *n == want)) {
                failures.push(format!(
                    "{case} over {name}: {count:?} INSERTs, not {inserts:?}"
                ));
            }
        }
    }
    server.stop().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The next query on the pool works after a server rejected an INSERT part-way,
/// before the client ended its rows.
#[tokio::test]
async fn a_rejected_insert_leaves_nothing_for_the_next_query_to_trip_on() {
    use dfe_clickhouse::dynamic::DynamicSchemaCache;
    use serde_json::json;

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let tcp = server.tcp();
    for ddl in [
        "CREATE DATABASE IF NOT EXISTS wire",
        "CREATE OR REPLACE TABLE wire.rejected (v String, CONSTRAINT c CHECK v = '') \
         ENGINE = MergeTree ORDER BY v",
    ] {
        tcp.execute(ddl).await.unwrap();
    }

    // Checks each block as it arrives, where the default is to gather a million
    // rows first.
    let eager = UnifiedClient::Tcp(
        TcpClient::new(format!("{}:{}", server.host, server.native_port))
            .with_setting("min_insert_block_size_rows", "1")
            .with_setting("min_insert_block_size_bytes", "1"),
    );
    let cache = DynamicSchemaCache::new(Duration::from_secs(300));
    let mut insert = eager
        .dynamic_insert("wire", "rejected", cache)
        .await
        .unwrap();
    let wide = json!({ "v": "x".repeat(2 << 20) });
    // A write reports the rejection, so the rows have no end yet.
    let mut rejected = Ok(());
    for _ in 0..600 {
        rejected = insert.write_map(wide.as_object().unwrap()).await;
        if rejected.is_err() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    drop(insert);

    let mut answers = Vec::new();
    for _ in 0..4 {
        let answer = eager
            .fetch_columns("SELECT count() AS c FROM wire.rejected")
            .await;
        answers.push(answer.and_then(|c| c.get::<u64>("c")));
    }
    server.stop().await;
    assert!(
        rejected
            .as_ref()
            .is_err_and(|e| e.server_code() == Some(469)),
        "{rejected:?}"
    );
    for answer in answers {
        assert!(matches!(answer.as_deref(), Ok([0])), "{answer:?}");
    }
}

/// The server's clock, in microseconds.
async fn server_now(client: &UnifiedClient) -> i64 {
    client
        .fetch_columns("SELECT toUnixTimestamp64Micro(now64(6)) AS t")
        .await
        .and_then(|c| c.get::<i64>("t"))
        .unwrap()[0]
}

/// The client's port, which tells the connections of `client` apart.
async fn client_port(client: &UnifiedClient) -> Result<Vec<u16>, dfe_clickhouse::Error> {
    let own = "SELECT port FROM system.processes WHERE query_id = queryID()";
    client.fetch_columns(own).await?.get::<u16>("port")
}

/// The server the environment names if it is of the closing release's line,
/// else a container, or `None` where there is no runtime to start one.
async fn closing_server() -> Option<Server> {
    if env_port("DFE_CH_WIRE_NATIVE_PORT").is_some() {
        let named = server().await;
        let version = named.tcp().fetch_columns("SELECT version() AS v").await;
        let version = version.and_then(|c| c.get::<String>("v")).unwrap();
        if version[0].starts_with(CLOSING_LINE) {
            return Some(named);
        }
    }
    if !docker_endpoint_exists() {
        assert!(
            std::env::var_os("CI").is_none(),
            "CI runs the wire suite: no Docker endpoint and no named server of that line"
        );
        eprintln!("skipped: no Docker endpoint -- start dockerd or set DOCKER_HOST");
        return None;
    }
    Some(start_server(CLOSING_IMAGE_TAG).await)
}

/// The pool never hands a refused INSERT's connection, which the server is
/// closing, to the next query.
#[tokio::test]
async fn a_refused_insert_s_connection_is_not_handed_out_again() {
    use dfe_clickhouse::dynamic::DynamicSchemaCache;
    use serde_json::json;

    const ROUNDS: usize = 20;

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let Some(server) = closing_server().await else {
        return;
    };
    let tcp = UnifiedClient::Tcp(
        TcpClient::new(format!("{}:{}", server.host, server.native_port)).with_pool_size(1),
    );
    for ddl in [
        "CREATE DATABASE IF NOT EXISTS wire",
        "CREATE OR REPLACE TABLE wire.refused (j JSON) ENGINE = MergeTree ORDER BY tuple()",
    ] {
        tcp.execute(ddl).await.unwrap();
    }

    // One path named twice, which the server refuses while it reads the block.
    let row = json!({ "j": { "a.b": 1, "a": { "b": 2 } } });
    let cache = DynamicSchemaCache::new(Duration::from_secs(300));
    let mut failed = Vec::new();
    for round in 0..ROUNDS {
        let refused = async {
            let mut insert = tcp
                .dynamic_insert("wire", "refused", std::sync::Arc::clone(&cache))
                .await?;
            insert.write_map(row.as_object().unwrap()).await?;
            Ok::<_, dfe_clickhouse::Error>(insert.end().await?)
        }
        .await;
        let next = tcp
            .fetch_columns("SELECT count() AS c FROM wire.refused")
            .await
            .and_then(|c| c.get::<u64>("c"));
        if !matches!(&refused, Err(e) if e.server_code() == Some(117) && !e.is_retriable()) {
            failed.push(format!("round {round}: insert: {refused:?}"));
        }
        if !matches!(next.as_deref(), Ok([0])) {
            failed.push(format!("round {round}: select: {next:?}"));
        }
        // Values in the query text leave the server nothing more to read, so it
        // keeps the connection and so does the pool.
        let before = client_port(&tcp).await;
        let inline = tcp
            .execute(r#"INSERT INTO wire.refused VALUES ('{"a.b": 1, "a": {"b": 2}}')"#)
            .await;
        if inline
            .as_ref()
            .err()
            .and_then(dfe_clickhouse::Error::server_code)
            != Some(117)
        {
            failed.push(format!("round {round}: inline insert: {inline:?}"));
        }
        let after = client_port(&tcp).await;
        if !matches!((&before, &after), (Ok(b), Ok(a)) if a == b && b.len() == 1) {
            failed.push(format!(
                "round {round}: connection {before:?}, then {after:?}"
            ));
        }
    }

    server.stop().await;
    assert!(
        failed.is_empty(),
        "{} checks failed in {ROUNDS} rounds, first: {:?}",
        failed.len(),
        &failed[..failed.len().min(5)]
    );
}

/// Write one `(n, v)` row through a dynamic insert that takes its schema from
/// `cache`.
async fn write_n_v(
    client: &UnifiedClient,
    table: &str,
    cache: &std::sync::Arc<dfe_clickhouse::dynamic::DynamicSchemaCache>,
    n: u32,
    v: serde_json::Value,
) -> Result<u64, dfe_clickhouse::dynamic::DynamicError> {
    use serde_json::{Map, Value};

    let mut insert = match client
        .dynamic_insert("wire", table, std::sync::Arc::clone(cache))
        .await
    {
        Ok(insert) => insert,
        Err(dfe_clickhouse::Error::Dynamic(e)) => return Err(e),
        Err(e) => panic!("{table}: opening the insert failed: {e}"),
    };
    let mut row = Map::new();
    row.insert("n".to_string(), Value::from(n));
    row.insert("v".to_string(), v);
    insert.write_map(&row).await?;
    insert.end().await
}

/// A column whose type changed under a cached schema is refused as schema
/// drift, never stored, on both transports. The refusal drops the cached
/// schema, and the re-read schema then refuses the value as a bad row.
#[tokio::test]
async fn a_changed_column_type_is_refused_as_drift_never_stored() {
    use dfe_clickhouse::dynamic::{DynamicError, DynamicSchemaCache};
    use serde_json::json;

    // (case, cached type, new type, value): "abc" is a String whose bytes
    // also read as a UInt32, and 300 is a UInt64 a cast to UInt8 wraps to 44.
    let cases = [
        ("reread", "String", "UInt32", json!("abc")),
        ("narrowed", "UInt64", "UInt8", json!(300)),
    ];

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let (tcp, http) = (server.tcp(), server.http());
    tcp.execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();

    let mut failures = Vec::new();
    for (name, client) in [("http", &http), ("tcp", &tcp)] {
        for (case, cached, changed, value) in &cases {
            let table = format!("drift_{name}_{case}");
            let ddl = |ty: &str| {
                format!(
                    "CREATE OR REPLACE TABLE wire.{table} (n UInt32, v {ty}) \
                     ENGINE = MergeTree ORDER BY n"
                )
            };
            let cache = DynamicSchemaCache::new(Duration::from_secs(300));
            tcp.execute(&ddl(cached)).await.unwrap();
            let fill = if *cached == "String" {
                json!("x")
            } else {
                json!(1)
            };
            if let Err(e) = write_n_v(client, &table, &cache, 0, fill).await {
                failures.push(format!("{name} {case}: priming insert: {e}"));
                continue;
            }
            tcp.execute(&ddl(changed)).await.unwrap();

            match write_n_v(client, &table, &cache, 1, value.clone()).await {
                // Over TCP the client refuses it before the server can.
                Err(e @ DynamicError::SchemaMismatch { .. })
                    if e.is_retriable() && e.server_code() == (name == "http").then_some(117) => {}
                other => failures.push(format!("{name} {case}: stale insert: {other:?}")),
            }
            if cache.get(&format!("wire.{table}")).is_some() {
                failures.push(format!("{name} {case}: the stale schema is still cached"));
            }
            match write_n_v(client, &table, &cache, 2, value.clone()).await {
                Err(e @ DynamicError::EncodingError { .. }) => {
                    assert!(!e.is_retriable(), "{name} {case}: {e}");
                }
                other => failures.push(format!("{name} {case}: re-read insert: {other:?}")),
            }
            let stored = tcp
                .fetch_columns(&format!(
                    "SELECT CAST(v AS String) AS s FROM wire.{table} ORDER BY n"
                ))
                .await
                .and_then(|c| c.get::<String>("s"));
            if !stored.as_ref().is_ok_and(Vec::is_empty) {
                failures.push(format!("{name} {case}: stored {stored:?}, wanted nothing"));
            }
        }
    }

    server.stop().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// A dedup token set on the client covers each INSERT a batch splits into on
/// its own: rows carrying two sets of defaulted columns land whole, and a retry
/// of the same batch lands nothing new.
#[tokio::test]
async fn a_dedup_token_covers_each_split_insert_on_its_own() {
    const TOKEN: &str = "insert_deduplication_token";
    const ROWS: [Option<&str>; 3] = [None, Some("given"), None];

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let tcp = server.tcp();
    tcp.execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();
    let http_token = UnifiedClient::Http(
        Client::default()
            .with_url(format!("http://{}:{}", server.host, server.http_port))
            .with_setting(TOKEN, "batch-1"),
    );
    let tcp_token = UnifiedClient::Tcp(
        TcpClient::new(format!("{}:{}", server.host, server.native_port))
            .with_setting(TOKEN, "batch-1"),
    );

    let want: Vec<&str> = ROWS.iter().map(|d| d.unwrap_or("dflt")).collect();
    let mut failures = Vec::new();
    for (name, client) in [("http", &http_token), ("tcp", &tcp_token)] {
        let table = format!("dedup_{name}");
        tcp.execute(&format!(
            "CREATE OR REPLACE TABLE wire.{table} (n UInt32, d String DEFAULT 'dflt') \
             ENGINE = MergeTree ORDER BY n SETTINGS non_replicated_deduplication_window = 100"
        ))
        .await
        .unwrap();
        for attempt in ["first", "retry"] {
            match write_n_d(client, &table, &ROWS).await {
                Ok(3) => {}
                other => failures.push(format!("{name} {attempt} insert: {other:?}")),
            }
            let got = tcp
                .fetch_columns(&format!("SELECT d FROM wire.{table} ORDER BY n"))
                .await
                .and_then(|c| c.get::<String>("d"));
            if !got.as_ref().is_ok_and(|got| *got == want) {
                failures.push(format!("{name} {attempt}: read {got:?}, wanted {want:?}"));
            }
        }
    }

    server.stop().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Rows that supply no column of a table whose every column has a default
/// land as the defaults over HTTP, alone, several at once, or beside a row
/// that does supply one.
#[tokio::test]
async fn rows_of_only_defaults_land_as_the_defaults_over_http() {
    use dfe_clickhouse::dynamic::DynamicSchemaCache;
    use serde_json::{Map, Value, json};

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    let (tcp, http) = (server.tcp(), server.http());
    tcp.execute("CREATE DATABASE IF NOT EXISTS wire")
        .await
        .unwrap();

    let cases: [(&str, Vec<Value>, Vec<&str>); 3] = [
        ("one", vec![json!({})], vec!["7 dflt"]),
        ("several", vec![json!({}); 3], vec!["7 dflt"; 3]),
        (
            "mixed",
            vec![json!({}), json!({"d": "x"}), json!({})],
            vec!["7 dflt", "7 dflt", "7 x"],
        ),
    ];
    let mut failures = Vec::new();
    for (case, rows, want) in &cases {
        let table = format!("all_defaults_{case}");
        tcp.execute(&format!(
            "CREATE OR REPLACE TABLE wire.{table} (a UInt32 DEFAULT 7, d String DEFAULT 'dflt') \
             ENGINE = MergeTree ORDER BY tuple()"
        ))
        .await
        .unwrap();
        let cache = DynamicSchemaCache::new(Duration::from_secs(60));
        let mut insert = http.dynamic_insert("wire", &table, cache).await.unwrap();
        let mut written = Ok(());
        for row in rows {
            let row: Map<String, Value> = row.as_object().unwrap().clone();
            written = written.and(insert.write_map(&row).await);
        }
        let ended = match written {
            Ok(()) => insert.end().await,
            Err(e) => Err(e),
        };
        if !matches!(ended, Ok(n) if n == rows.len() as u64) {
            failures.push(format!("{case}: insert {ended:?}"));
        }
        let got = tcp
            .fetch_columns(&format!(
                "SELECT concat(toString(a), ' ', d) AS s FROM wire.{table} ORDER BY s"
            ))
            .await
            .and_then(|c| c.get::<String>("s"));
        if !got.as_ref().is_ok_and(|got| got == want) {
            failures.push(format!("{case}: read {got:?}, wanted {want:?}"));
        }
    }

    server.stop().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The README shows `examples/quickstart.rs` and its output, and both hold.
#[tokio::test]
async fn the_quickstart_is_the_readme_s_and_prints_what_it_shows() {
    let readme = include_str!("../README.md");
    let fenced = |open: &str| {
        let (_, rest) = readme.split_once(open).expect("the README has the block");
        rest.split_once("```\n").expect("the block closes").0
    };
    let source = include_str!("../examples/quickstart.rs");
    let program = &source[source.find("\nuse ").expect("the example imports") + 1..];
    assert_eq!(fenced("```rust,ignore\n"), program);
    let (_, added) = readme
        .split_once("cargo add dfe-clickhouse --features ")
        .expect("the README adds the crate");
    let features = added.split_whitespace().next().expect("it names features");

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    // Through cargo, which alone knows where it puts an example.
    let run = tokio::process::Command::new(env!("CARGO"))
        .args([
            "run",
            "--quiet",
            "--features",
            features,
            "--example",
            "quickstart",
        ])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .env(
            "CLICKHOUSE_ADDR",
            format!("{}:{}", server.host, server.native_port),
        )
        .output()
        .await
        .expect("cargo runs");
    server.stop().await;

    assert!(
        run.status.success(),
        "{}",
        String::from_utf8_lossy(&run.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&run.stdout), fenced("```text\n"));
}

/// A failover list must verify each endpoint against its own host. The
/// certificate is valid for `localhost` alone, and `127.0.0.1` stands in for
/// a second host that the certificate does not name. Both have to reach the
/// server, so the test can't run against one on another host.
#[cfg(feature = "tls")]
#[tokio::test]
async fn tls_failover_verifies_each_endpoint_against_its_own_host() {
    use dfe_clickhouse::tls::TlsTrust;

    require_docker!();
    let _one = ONE_SERVER.acquire().await.unwrap();
    let server = server().await;
    if !matches!(&*server.host, "localhost" | "127.0.0.1" | "::1") {
        let host = server.host.clone();
        server.stop().await;
        assert!(
            std::env::var_os("CI").is_none(),
            "CI runs the TLS failover test: the server is on {host}, not this host"
        );
        eprintln!("skipped: the server is on {host}, not this host");
        return;
    }
    let secure = server.secure_port;
    let down = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let ca = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(ca.path(), &server.tls_ca).unwrap();
    let client = |addr: String, name: &str| {
        let mut trust = TlsTrust::default();
        trust.extra_roots = vec![ca.path().to_path_buf()];
        trust.exclusive = true;
        TcpClient::new_tls(addr, name)
            .with_tls_trust(trust)
            .with_pool_create_timeout(Some(Duration::from_secs(10)))
    };

    let first_down = client(format!("127.0.0.1:{down}"), "127.0.0.1")
        .with_addrs([format!("127.0.0.1:{down}"), format!("localhost:{secure}")])
        .ping()
        .await;
    let by_address = client(format!("127.0.0.1:{secure}"), "127.0.0.1")
        .ping()
        .await;
    let overridden = client(format!("127.0.0.1:{secure}"), "localhost")
        .ping()
        .await;
    let wrong_override = client(format!("localhost:{secure}"), "wrong.example")
        .ping()
        .await;
    server.stop().await;

    first_down.expect("the second endpoint verifies against its own name");
    overridden.expect("an explicit name holds for an endpoint given by address");
    for (what, refused) in [
        ("a name the certificate does not carry", by_address),
        ("an explicit name that is wrong", wrong_override),
    ] {
        let e = refused.expect_err(what).to_string();
        assert!(e.to_lowercase().contains("certificate"), "{what}: {e}");
    }
}
