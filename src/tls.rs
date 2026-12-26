// Project:   dfe-clickhouse
// File:      src/tls.rs
// Purpose:   Trust description to a rustls ClientConfig for the TCP transport
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! TLS trust configuration for the TCP transport.
//!
//! This module turns a trust description (OS native roots, the compiled
//! webpki bundle, and/or explicit PEM CA files) into a single rustls
//! [`ClientConfig`] that the TCP connector consumes, and that a
//! caller-built HTTP connector can share. Mirrors clickhouse-go: a
//! server cert is verified against one pool; CA files are loaded
//! `AppendCertsFromPEM`-style (best-effort, all certs in the file,
//! error only if none parse).
//!
//! Resolution fails closed: an empty trust store is an error rather than a
//! config that falls back to broad trust.
//!
//! [`ClientConfig`]: rustls::ClientConfig

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use rustls::RootCertStore;
use rustls_pki_types::CertificateDer;
use rustls_pki_types::pem::PemObject;
use tokio::sync::{Mutex, OnceCell};
use tokio::task::JoinHandle;

use crate::error::{Error, Result};

/// Declarative trust description, resolved to a [`rustls::ClientConfig`]
/// by the first connection.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct TlsTrust {
    /// Load OS native roots (rustls-native-certs).
    pub native_roots: bool,
    /// Include the compiled-in Mozilla bundle (webpki-roots).
    pub webpki_roots: bool,
    /// Explicit root CA PEM files (each may bundle many certs).
    pub extra_roots: Vec<PathBuf>,
    /// Explicit intermediate CA PEM files (added as anchors too).
    pub extra_intermediates: Vec<PathBuf>,
    /// When true, ignore native + webpki; trust ONLY the explicit files.
    pub exclusive: bool,
}

impl TlsTrust {
    /// Whether this names no source of trust at all, which no later read of
    /// the files changes.
    fn names_no_source(&self) -> bool {
        self.extra_roots.is_empty()
            && self.extra_intermediates.is_empty()
            && (self.exclusive || !(self.native_roots || self.webpki_roots))
    }
}

impl Default for TlsTrust {
    fn default() -> Self {
        // Native + webpki both on: internal-CA clusters work (OS store
        // carries the org CA) and public-CA servers still verify.
        Self {
            native_roots: true,
            webpki_roots: true,
            extra_roots: Vec::new(),
            extra_intermediates: Vec::new(),
            exclusive: false,
        }
    }
}

/// What [`crate::TcpClient`] carries: either a caller-built config (Go's
/// `Options.TLS` analog) or a declarative trust we resolve ourselves.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum TlsConfigSource {
    /// A config the caller built; used as-is, nothing here inspects it.
    Explicit(Arc<rustls::ClientConfig>),
    /// A trust description, resolved to a config by the first connection. It
    /// takes rustls' default protocol versions and cipher suites, so a stricter
    /// profile such as CNSA 2.0 needs an [`Explicit`][Self::Explicit] config.
    Trust(TlsTrust),
}

impl Default for TlsConfigSource {
    fn default() -> Self {
        Self::Trust(TlsTrust::default())
    }
}

/// A [`TlsConfigSource`] resolved once and shared by a pool's connections.
#[derive(Debug, Default)]
pub(crate) struct SharedTls {
    source: TlsConfigSource,
    resolved: OnceCell<Arc<rustls::ClientConfig>>,
    /// The load in flight. A blocking read cannot be cancelled, so a caller
    /// that gives up leaves it here for the next one, and a stalled disk holds
    /// one thread rather than one per attempt.
    loading: Mutex<Option<JoinHandle<Result<Arc<rustls::ClientConfig>>>>>,
}

impl SharedTls {
    pub(crate) fn new(source: TlsConfigSource) -> Self {
        let ready = match &source {
            TlsConfigSource::Explicit(config) => Some(Arc::clone(config)),
            TlsConfigSource::Trust(_) => None,
        };
        Self {
            source,
            resolved: OnceCell::new_with(ready),
            loading: Mutex::default(),
        }
    }

    /// The resolved config, waiting at most `bound` for it. The read runs on
    /// the blocking pool, and a failed one is not kept, so the next connection
    /// reads the files again.
    ///
    /// # Errors
    ///
    /// [`Error::Connect`], because no connection can open without the trust and
    /// one opened later may. [`Error::Custom`] for a trust that names no source,
    /// which fails the same way every time.
    pub(crate) async fn config(
        &self,
        bound: Option<Duration>,
    ) -> Result<Arc<rustls::ClientConfig>> {
        // Nothing to read, so no bound can stand in for the answer.
        if matches!(&self.source, TlsConfigSource::Trust(trust) if trust.names_no_source()) {
            return build_client_config(&self.source);
        }
        let load = self.resolved.get_or_try_init(|| self.load());
        let resolved = match bound {
            Some(bound) => tokio::time::timeout(bound, load).await.unwrap_or_else(|_| {
                Err(Error::Connect(format!(
                    "tls: the trust store did not load within {bound:?}"
                )))
            }),
            None => load.await,
        };
        resolved.cloned()
    }

    async fn load(&self) -> Result<Arc<rustls::ClientConfig>> {
        // Held across the wait, so there is only ever one load.
        let mut loading = self.loading.lock().await;
        // A failure nobody waited for says how the files were then, not now.
        let left_over = loading.as_ref().is_some_and(JoinHandle::is_finished);
        let outcome = self.join(&mut loading).await;
        if left_over && outcome.is_err() {
            return self.join(&mut loading).await;
        }
        outcome
    }

    /// Wait for the load in `loading`, starting it if there is none.
    async fn join(
        &self,
        loading: &mut Option<JoinHandle<Result<Arc<rustls::ClientConfig>>>>,
    ) -> Result<Arc<rustls::ClientConfig>> {
        let load = loading.get_or_insert_with(|| {
            let source = self.source.clone();
            tokio::task::spawn_blocking(move || build_client_config(&source))
        });
        let outcome = load.await;
        *loading = None;
        match outcome {
            Ok(Err(Error::Custom(why))) => Err(Error::Connect(why)),
            Ok(outcome) => outcome,
            Err(e) => Err(Error::Connect(format!("tls: loading the trust store: {e}"))),
        }
    }
}

/// `AppendCertsFromPEM` analog: read `path`, best-effort parse every PEM
/// certificate block, add all valid certs to `store`. Junk / non-cert
/// blocks are skipped. Errors only if the file cannot be read or yields
/// ZERO usable certs (the Go `!successful` branch).
fn add_pem_file_certs(store: &mut RootCertStore, path: &Path) -> Result<()> {
    let mut certs: Vec<CertificateDer<'static>> = Vec::new();
    let iter = CertificateDer::pem_file_iter(path)
        .map_err(|e| Error::Custom(format!("tls: cannot read CA file {}: {e}", path.display())))?;
    // Lenient per-block: skip an unparseable block rather than fail the
    // whole file (AppendCertsFromPEM parity).
    for cert in iter.flatten() {
        certs.push(cert);
    }
    let (added, _ignored) = store.add_parsable_certificates(certs);
    if added == 0 {
        return Err(Error::Custom(format!(
            "tls: no usable certificates in CA file {}",
            path.display()
        )));
    }
    Ok(())
}

/// Assemble the trust anchor set per the [`TlsTrust`] rules.
fn build_root_store(trust: &TlsTrust) -> Result<RootCertStore> {
    let mut store = RootCertStore::empty();

    if !trust.exclusive {
        if trust.native_roots {
            // Best-effort: an OS store that yields nothing is not fatal here,
            // because the empty-store check below is the fail-closed gate.
            let result = rustls_native_certs::load_native_certs();
            for error in &result.errors {
                tracing::warn!(target: "clickhouse::tls", %error, "reading the OS trust store");
            }
            let _ = store.add_parsable_certificates(result.certs);
        }
        if trust.webpki_roots {
            store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        }
    } else if trust.extra_roots.is_empty() && trust.extra_intermediates.is_empty() {
        return Err(Error::Custom(
            "tls: exclusive trust requested but no explicit CA files were supplied".into(),
        ));
    }

    for path in &trust.extra_roots {
        add_pem_file_certs(&mut store, path)?;
    }
    for path in &trust.extra_intermediates {
        add_pem_file_certs(&mut store, path)?;
    }

    if store.is_empty() {
        return Err(Error::Custom(
            "tls: resulting trust store is empty (no roots loaded)".into(),
        ));
    }
    Ok(store)
}

/// Build a [`rustls::ClientConfig`] from an already-assembled root store.
fn build_config_with_roots(roots: RootCertStore) -> Result<Arc<rustls::ClientConfig>> {
    // Name the provider explicitly so the build does not depend on
    // process-default provider installation order. The `tls` feature
    // enables aws-lc-rs and nothing else.
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| Error::Custom(format!("tls: rustls config: {e}")))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(cfg))
}

/// Resolve a [`TlsConfigSource`] into a ready [`rustls::ClientConfig`].
///
/// A [`TlsConfigSource::Trust`] reads certificate files, so async code calls
/// this inside `spawn_blocking`.
///
/// # Errors
///
/// [`Error::Custom`] if a CA file cannot be read or yields no usable
/// certificate, if exclusive trust is requested with no files, or if the
/// assembled store ends up empty.
pub fn build_client_config(src: &TlsConfigSource) -> Result<Arc<rustls::ClientConfig>> {
    match src {
        TlsConfigSource::Explicit(cfg) => Ok(cfg.clone()),
        TlsConfigSource::Trust(trust) => {
            let roots = build_root_store(trust)?;
            build_config_with_roots(roots)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::Poll;

    // A syntactically valid self-signed cert (parses as a cert; never
    // verified here -- these tests check store assembly, not chains, so
    // expiry is irrelevant). Generated once for the suite.
    const TEST_CA_PEM: &str = include_str!("testdata/test_ca.pem");

    /// The `TempDir` must outlive the path, so it is returned with it: two
    /// suite runs on one host get separate directories and neither leaks.
    fn write_tmp(name: &str, body: &str) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join(name);
        std::fs::write(&p, body).unwrap();
        (dir, p)
    }

    /// A trust with nothing to load is the caller's mistake, so no retry loop
    /// backs off on it. A file that is missing now may be there later.
    #[test]
    fn a_trust_that_names_no_source_is_not_retriable() {
        let nothing = |exclusive| TlsTrust {
            native_roots: exclusive,
            webpki_roots: exclusive,
            exclusive,
            ..TlsTrust::default()
        };
        let missing = TlsTrust {
            extra_roots: vec!["/no/such/ca.pem".into()],
            ..nothing(true)
        };
        // Its one blocking thread is busy until `held` is dropped, so a read on it
        // outlasts the bound.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let (held, busy) = std::sync::mpsc::channel::<()>();
        runtime.spawn_blocking(move || busy.recv());
        let load = |trust: &TlsTrust, bound| {
            let shared = SharedTls::new(TlsConfigSource::Trust(trust.clone()));
            let loaded = runtime.block_on(shared.config(bound));
            loaded.expect_err("nothing loads").is_retriable()
        };
        let bound = Some(Duration::from_millis(1));
        for trust in [nothing(true), nothing(false)] {
            assert!(!load(&trust, bound), "{trust:?}");
        }
        assert!(load(&missing, bound), "past the bound");
        drop(held);
        assert!(load(&missing, None), "missing");
    }

    #[test]
    fn add_pem_file_adds_all_certs_in_bundle() {
        let bundle = format!("{TEST_CA_PEM}\n{TEST_CA_PEM}");
        let (_dir, path) = write_tmp("bundle.pem", &bundle);
        let mut store = RootCertStore::empty();
        add_pem_file_certs(&mut store, &path).unwrap();
        assert_eq!(store.len(), 2, "both concatenated certs must be added");
    }

    #[test]
    fn add_pem_file_is_lenient_skips_junk() {
        let mixed = format!(
            "-----BEGIN CERTIFICATE-----\nbm90YWNlcnQ=\n-----END CERTIFICATE-----\n{TEST_CA_PEM}"
        );
        let (_dir, path) = write_tmp("mixed.pem", &mixed);
        let mut store = RootCertStore::empty();
        add_pem_file_certs(&mut store, &path).unwrap();
        assert_eq!(store.len(), 1, "valid cert added, junk block skipped");
    }

    #[test]
    fn add_pem_file_errors_on_zero_certs() {
        let (_dir, path) = write_tmp("empty.pem", "not a pem at all\n");
        let mut store = RootCertStore::empty();
        let err = add_pem_file_certs(&mut store, &path).expect_err("zero-cert file must error");
        assert!(format!("{err}").contains("no usable certificates"));
    }

    #[test]
    fn add_pem_file_errors_on_missing_path() {
        let mut store = RootCertStore::empty();
        let err = add_pem_file_certs(&mut store, Path::new("/no/such/ca.pem"))
            .expect_err("missing file must error");
        assert!(format!("{err}").contains("cannot read CA file"));
    }

    #[test]
    fn build_root_store_augment_includes_extra() {
        let (_dir, path) = write_tmp("root.pem", TEST_CA_PEM);
        let trust = TlsTrust {
            native_roots: false, // keep test hermetic (no OS dependency)
            webpki_roots: true,
            extra_roots: vec![path],
            extra_intermediates: Vec::new(),
            exclusive: false,
        };
        let store = build_root_store(&trust).unwrap();
        // webpki bundle is large; +1 for our cert. Just assert non-empty
        // and larger than webpki alone is hard to pin, so assert it added.
        assert!(store.len() > 1);
    }

    #[test]
    fn build_root_store_exclusive_only_extra() {
        let (_dir, path) = write_tmp("only.pem", TEST_CA_PEM);
        let trust = TlsTrust {
            native_roots: true,
            webpki_roots: true,
            extra_roots: vec![path],
            extra_intermediates: Vec::new(),
            exclusive: true,
        };
        let store = build_root_store(&trust).unwrap();
        assert_eq!(store.len(), 1, "exclusive trusts only the supplied CA");
    }

    #[test]
    fn build_root_store_exclusive_no_files_errors() {
        let trust = TlsTrust {
            native_roots: true,
            webpki_roots: true,
            extra_roots: Vec::new(),
            extra_intermediates: Vec::new(),
            exclusive: true,
        };
        let err = build_root_store(&trust).expect_err("exclusive with no files must error");
        assert!(format!("{err}").contains("no explicit CA files"));
    }

    /// Fail closed: a trust that resolves to nothing is an error, never a
    /// config that quietly trusts whatever the platform defaults to.
    #[test]
    fn a_trust_that_resolves_to_no_roots_errors() {
        let trust = TlsTrust {
            native_roots: false,
            webpki_roots: false,
            extra_roots: Vec::new(),
            extra_intermediates: Vec::new(),
            exclusive: false,
        };
        let err = build_client_config(&TlsConfigSource::Trust(trust))
            .expect_err("an empty trust store must error");
        assert!(format!("{err}").contains("trust store is empty"), "{err}");
    }

    /// A load that failed after its caller left says how the file was then, so
    /// the next caller reads it again, and one that succeeds is kept.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_failure_nobody_waited_for_is_read_again() {
        let dir = tempfile::tempdir().unwrap();
        let ca = dir.path().join("ca.pem");
        // A FIFO's read ends only once something has written to it.
        let made = std::process::Command::new("mkfifo").arg(&ca).status();
        assert!(made.unwrap().success(), "mkfifo");
        let (answer, answered) = std::sync::mpsc::channel();
        let fifo = ca.clone();
        let writer = std::thread::spawn(move || {
            // Bounded, so a caller with no bound fails the test rather than
            // hanging it.
            let _ = answered.recv_timeout(Duration::from_secs(10));
            std::fs::write(fifo, "not a pem\n")
        });
        let tls = SharedTls::new(TlsConfigSource::Trust(TlsTrust {
            extra_roots: vec![ca.clone()],
            exclusive: true,
            ..TlsTrust::default()
        }));

        let err = tls
            .config(Some(Duration::from_millis(50)))
            .await
            .expect_err("nothing has been written");
        assert!(err.to_string().contains("did not load within"), "{err}");
        answer.send(()).unwrap();
        writer.join().unwrap().unwrap();
        let finished = async {
            while !tls
                .loading
                .lock()
                .await
                .as_ref()
                .is_some_and(JoinHandle::is_finished)
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(10), finished)
            .await
            .expect("the abandoned load finishes");

        std::fs::remove_file(&ca).unwrap();
        std::fs::write(&ca, TEST_CA_PEM).unwrap();
        let read = tls.config(None).await.expect("the file is good by now");

        std::fs::remove_file(&ca).unwrap();
        let kept = tls.config(None).await.expect("a loaded trust is kept");
        assert!(Arc::ptr_eq(&read, &kept));
    }

    /// A caller-built config is handed back as-is, not rebuilt from our rules,
    /// and with nothing to load it is there without a wait.
    #[tokio::test]
    async fn explicit_config_passes_through_unchanged() {
        let (_dir, path) = write_tmp("explicit.pem", TEST_CA_PEM);
        let mut roots = RootCertStore::empty();
        add_pem_file_certs(&mut roots, &path).unwrap();
        let built = build_config_with_roots(roots).unwrap();

        let source = TlsConfigSource::Explicit(built.clone());
        let out = build_client_config(&source).unwrap();
        let shared = SharedTls::new(source);
        let mut config = std::pin::pin!(shared.config(None));
        let polled = std::future::poll_fn(|cx| Poll::Ready(config.as_mut().poll(cx))).await;

        assert!(Arc::ptr_eq(&built, &out));
        let Poll::Ready(Ok(shared)) = polled else {
            panic!("a config with nothing to load is ready at once, got {polled:?}")
        };
        assert!(Arc::ptr_eq(&built, &shared));
    }
}
