// Project:   dfe-clickhouse
// File:      src/error.rs
// Purpose:   Crate error enum, upstream mapping and retry classification
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Contains [`Error`] and corresponding [`Result`].

use serde::{de, ser};
use std::{error::Error as StdError, fmt, io, result, str::Utf8Error};

/// A result with a specified [`Error`] type.
pub type Result<T, E = Error> = result::Result<T, E>;

type BoxedError = Box<dyn StdError + Send + Sync>;

/// Represents all possible errors.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
#[allow(missing_docs)]
pub enum Error {
    #[error("invalid params: {0}")]
    InvalidParams(#[source] BoxedError),
    #[error("network error: {0}")]
    Network(#[source] BoxedError),
    #[error("compression error: {0}")]
    Compression(#[source] BoxedError),
    #[error("decompression error: {0}")]
    Decompression(#[source] BoxedError),
    #[error("no rows returned by a query that expected to return at least one row")]
    RowNotFound,
    #[error("sequences must have a known size ahead of time")]
    SequenceMustHaveLength,
    #[error("`deserialize_any` is not supported")]
    DeserializeAnyNotSupported,
    #[error("not enough data, probably a row type mismatches a database schema")]
    NotEnoughData,
    #[error("string is not valid utf8")]
    InvalidUtf8Encoding(#[from] Utf8Error),
    #[error("tag for enum is not valid")]
    InvalidTagEncoding(usize),
    #[error("max number of types in the Variant data type is 255, got {0}")]
    VariantDiscriminatorIsOutOfBound(usize),
    #[error("a custom error message from serde: {0}")]
    Custom(String),
    /// Structured server-side exception parsed from the response.
    /// Preferred over [`Error::BadResponse`] when the server returned
    /// a recognisable `Code: NNN. DB::Exception: ...` body. Callers
    /// can match on `code` for typed handling and use
    /// [`Error::is_retriable`] for conservative retry classification.
    #[error("server error code {code}: {message}")]
    ServerException {
        /// `X-ClickHouse-Exception-Code` from the response header.
        /// Signed `int` on the wire (cpp-client + server source);
        /// codes are small positives in practice.
        code: i32,
        /// Exception name extracted from `(UPPERCASE_NAME)` near
        /// the end of the message. `None` when the parser couldn't
        /// recognise it (older CH versions, custom error paths).
        name: Option<String>,
        /// Cleaned message body, stripped of the `Code: N.`,
        /// `DB::Exception:` prefix, exception-name parens, and
        /// `(version ...)` suffix.
        message: String,
        /// Server-side stack trace if `Stack trace:` was present in
        /// the body.
        stack_trace: Option<String>,
    },
    #[error("bad response: {0}")]
    BadResponse(String),
    /// A transport-level failure that a fresh attempt may not hit --
    /// a pool-acquire timeout, a closed pool, a hook failure. Typed so
    /// retry classification does not have to match on message text.
    #[error("transient transport failure: {0}")]
    Transient(String),
    /// A connection could not be opened: an unresolvable host, a host
    /// that resolved to no addresses, an empty endpoint list, a TLS trust that
    /// could not be read. Typed for the same reason as [`Error::Transient`].
    #[error("connect failed: {0}")]
    Connect(String),
    #[error("timeout expired")]
    TimedOut,
    #[error("error while parsing columns header from the response: {0}")]
    InvalidColumnsHeader(#[source] BoxedError),
    #[error("schema mismatch: {0}")]
    SchemaMismatch(String),
    /// A well-formed value this crate cannot decode or print as the server
    /// does. The same query fails the same way, so it is not retriable.
    #[error("unsupported: {0}")]
    Unsupported(String),
    /// A dynamic-insert failure, kept typed so a caller can tell a stale
    /// schema (re-fetch and retry) from a permanent rejection.
    #[cfg(feature = "dynamic")]
    #[cfg_attr(docsrs, doc(cfg(feature = "dynamic")))]
    #[error(transparent)]
    Dynamic(#[from] crate::dynamic::DynamicError),
    #[error("{0}")]
    Other(BoxedError),
}

// Variant-by-variant where the name matches, `Other` otherwise.
// Upstream's enum is `#[non_exhaustive]`, so a variant added there later
// lands in `Other` until this mapping is extended.
impl From<clickhouse::error::Error> for Error {
    fn from(error: clickhouse::error::Error) -> Self {
        use clickhouse::error::Error as Up;
        match error {
            Up::InvalidParams(e) => Self::InvalidParams(e),
            Up::Network(e) => Self::Network(e),
            Up::Compression(e) => Self::Compression(e),
            Up::Decompression(e) => Self::Decompression(e),
            Up::RowNotFound => Self::RowNotFound,
            Up::SequenceMustHaveLength => Self::SequenceMustHaveLength,
            Up::DeserializeAnyNotSupported => Self::DeserializeAnyNotSupported,
            Up::NotEnoughData => Self::NotEnoughData,
            Up::InvalidUtf8Encoding(e) => Self::InvalidUtf8Encoding(e),
            Up::InvalidTagEncoding(n) => Self::InvalidTagEncoding(n),
            Up::VariantDiscriminatorIsOutOfBound(n) => Self::VariantDiscriminatorIsOutOfBound(n),
            Up::Custom(s) => Self::Custom(s),
            Up::BadResponse(s) => Self::BadResponse(s),
            Up::TimedOut => Self::TimedOut,
            Up::InvalidColumnsHeader(e) => Self::InvalidColumnsHeader(e),
            Up::SchemaMismatch(s) => Self::SchemaMismatch(s),
            Up::Unsupported(s) => Self::Unsupported(s),
            other => Self::Other(Box::new(other)),
        }
    }
}

impl ser::Error for Error {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self::Custom(msg.to_string())
    }
}

impl de::Error for Error {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self::Custom(msg.to_string())
    }
}

impl From<Error> for io::Error {
    fn from(error: Error) -> Self {
        io::Error::other(error)
    }
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        // Unwraps an `Error` this crate or upstream boxed on the way out, so a
        // round trip through `io::Error` keeps the variant.
        match error.downcast::<Self>() {
            Ok(inner) => inner,
            Err(other) => match other.downcast::<clickhouse::error::Error>() {
                Ok(upstream) => upstream.into(),
                Err(foreign) => Self::Other(foreign.into()),
            },
        }
    }
}

impl Error {
    /// Conservative retriability classification.
    ///
    /// Returns `true` for errors that *might* succeed on retry --
    /// transport-level (`Network`, `TimedOut`, `Transient`, `Connect`),
    /// a known set of transient server-side codes, whether the code arrived
    /// typed over TCP or as the `Code: N` head of an HTTP [`Error::BadResponse`],
    /// and the dynamic-insert failures that clear once the schema is re-read.
    ///
    /// A retry can repeat a write that landed. A timeout or a broken connection
    /// loses the server's answer, and the codes 319 and 416 say the server
    /// doesn't know either. Where a second copy matters, insert with
    /// `insert_deduplication_token` into a table that deduplicates.
    ///
    /// Returns `false` for everything else, including unknown server codes:
    /// a caller wanting a more aggressive retry should match on the variant.
    /// The code table is [`is_retriable_code`][Self::is_retriable_code].
    #[must_use]
    pub fn is_retriable(&self) -> bool {
        match self {
            // `Transient` and `Connect` are only ever built for a
            // condition a fresh attempt may not hit, so they classify
            // here rather than on their message text.
            Self::Network(_) | Self::TimedOut | Self::Transient(_) | Self::Connect(_) => true,
            Self::ServerException { code, .. } => Self::is_retriable_code(*code),
            Self::BadResponse(body) => bad_response_code(body).is_some_and(Self::is_retriable_code),
            // A stale, missing or unreadable schema is fixed by re-reading it;
            // an unsupported type or a bad value is not.
            #[cfg(feature = "dynamic")]
            Self::Dynamic(e) => e.is_retriable(),
            _ => false,
        }
    }

    /// The server's exception code, whether it arrived typed over TCP, as the
    /// `Code: N` head of an HTTP [`Error::BadResponse`] or inside a dynamic
    /// insert failure. `None` when the server sent none.
    #[must_use]
    pub fn server_code(&self) -> Option<i32> {
        match self {
            Self::ServerException { code, .. } => Some(*code),
            Self::BadResponse(body) => bad_response_code(body),
            #[cfg(feature = "dynamic")]
            Self::Dynamic(e) => e.server_code(),
            _ => None,
        }
    }

    /// ClickHouse error codes considered transient for retry. See
    /// `src/Common/ErrorCodes.cpp` upstream for the canonical list.
    /// Conservative -- false negatives are expected, false positives
    /// should be rare. Each entry names its upstream macro.
    ///
    /// Three kinds are left out for a caller to add. A cancelled query (394,
    /// 735) was stopped on purpose. A full or failing disk, an OS fault, a lost
    /// replica set and a failed replicated DDL (204, 243, 415, 425, 571) need
    /// someone to act. `S3_ERROR`, `AZURE_BLOB_STORAGE_ERROR` and
    /// `POCO_EXCEPTION` (499, 500, 1000) also cover permanent failures such as
    /// a rejected credential.
    #[must_use]
    pub fn is_retriable_code(code: i32) -> bool {
        matches!(
            code,
            // CANNOT_READ_FROM_SOCKET, CANNOT_WRITE_TO_SOCKET
            95 | 96 |
            // TIMEOUT_EXCEEDED
            159 |
            // TOO_SLOW (merge queue lag; usually transient)
            160 |
            // CANNOT_ALLOCATE_MEMORY
            173 |
            // DNS_ERROR
            198 |
            // QUOTA_EXCEEDED (the quota interval resets)
            201 |
            // TOO_MANY_SIMULTANEOUS_QUERIES
            202 |
            // NO_FREE_CONNECTION
            203 |
            // SOCKET_TIMEOUT
            209 |
            // NETWORK_ERROR
            210 |
            // NO_ZOOKEEPER (the Keeper session is being re-opened)
            225 |
            // ABORTED (operator KILL or shutdown -- replayable on
            // another node)
            236 |
            // MEMORY_LIMIT_EXCEEDED (often transient under brief
            // memory pressure)
            241 |
            // TABLE_IS_READ_ONLY (a replica without its Keeper session)
            242 |
            // UNEXPECTED_ZOOKEEPER_ERROR
            244 |
            // TOO_MANY_PARTS (transient under heavy ingest)
            252 |
            // NO_ACTIVE_REPLICAS
            254 |
            // ALL_CONNECTION_TRIES_FAILED
            279 |
            // TOO_FEW_LIVE_REPLICAS, UNSATISFIED_QUORUM_FOR_PREVIOUS_WRITE,
            // REPLICA_IS_NOT_IN_QUORUM (a quorum short of a replica)
            285 | 286 | 289 |
            // LIMIT_EXCEEDED (transient quota)
            290 |
            // UNKNOWN_STATUS_OF_INSERT (the "did my INSERT land?"
            // ambiguity code -- documented mitigation is retry with
            // an insert_deduplication_token, which the
            // batch_isolation token variant ships)
            319 |
            // RECEIVED_ERROR_TOO_MANY_REQUESTS (server proxied a 429
            // from a downstream resource -- S3, Kafka, HTTP storage)
            364 |
            // ALL_REPLICAS_ARE_STALE
            369 |
            // PART_IS_TEMPORARILY_LOCKED (mutate/merge contention)
            384 |
            // REPLICA_STATUS_CHANGED (the replica lost its Keeper session
            // mid-insert)
            416 |
            // CANNOT_SCHEDULE_TASK (task scheduler full)
            439 |
            // DEADLOCK_AVOIDED (server-side avoidance; succeeds on retry)
            473 |
            // NOT_A_LEADER
            529 |
            // DISTRIBUTED_TOO_MANY_PENDING_BYTES
            574 |
            // UNKNOWN_STATUS_OF_TRANSACTION (transaction analogue of
            // UNKNOWN_STATUS_OF_INSERT -- same "did it land?" ambiguity)
            659 |
            // USER_SESSION_LIMIT_EXCEEDED
            700 |
            // TABLE_IS_BEING_RESTARTED
            733 |
            // PART_IS_LOCKED
            738 |
            // SERVER_OVERLOADED
            745 |
            // TCP_CONNECTION_LIMIT_REACHED, HTTP_CONNECTION_LIMIT_REACHED
            749 | 762 |
            // TOO_MANY_UNAVAILABLE_SHARDS (transient cluster condition)
            904 |
            // KEEPER_EXCEPTION (replicated-metadata hiccup)
            999
        )
    }
}

/// The server code heading a `Code: N` body, the form upstream gives every HTTP
/// rejection, whether or not a `. DB::Exception: ...` message follows it.
fn bad_response_code(body: &str) -> Option<i32> {
    let rest = body.trim_start().strip_prefix("Code: ")?;
    let end = rest
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(rest.len());
    rest[..end].parse().ok()
}

#[cfg(test)]
mod tests {
    use crate::error::Error;
    use std::io;

    #[test]
    fn roundtrip_io_error() {
        let orig = Error::NotEnoughData;

        // Error -> io::Error
        let orig_str = orig.to_string();
        let io = io::Error::from(orig);
        assert_eq!(io.kind(), io::ErrorKind::Other);
        assert_eq!(io.to_string(), orig_str);

        // io::Error -> Error
        let orig = Error::from(io);
        assert!(matches!(orig, Error::NotEnoughData));

        // Upstream boxes its own error the same way in a response body.
        let upstream = clickhouse::error::Error::BadResponse("Code: 202".into());
        let unboxed = Error::from(io::Error::from(upstream));
        assert!(matches!(unboxed, Error::BadResponse(_)), "{unboxed:?}");
        assert_eq!(unboxed.server_code(), Some(202));
        assert!(unboxed.is_retriable());
    }

    #[test]
    fn error_traits() {
        fn assert_traits<T: std::error::Error + Send + Sync>() {}

        assert_traits::<Error>();
    }

    /// The same code classifies the same way however it arrived: typed over
    /// TCP, as a full HTTP exception body, or as upstream's bare `Code: N`.
    #[test]
    fn is_retriable_classifies_known_transient_codes() {
        let forms = |code: i32| {
            [
                Error::ServerException {
                    code,
                    name: None,
                    message: String::new(),
                    stack_trace: None,
                },
                Error::BadResponse(format!(
                    "Code: {code}. DB::Exception: rejected. (SOME_NAME) (version 26.3.21.7)"
                )),
                Error::BadResponse(format!("Code: {code}")),
            ]
        };

        // The whole retriable table.
        for &code in &[
            95i32, 96, 159, 160, 173, 198, 201, 202, 203, 209, 210, 225, 236, 241, 242, 244, 252,
            254, 279, 285, 286, 289, 290, 319, 364, 369, 384, 416, 439, 473, 529, 574, 659, 700,
            733, 738, 745, 749, 762, 904, 999,
        ] {
            for e in forms(code) {
                assert!(e.is_retriable(), "{e:?} should be retriable");
                assert_eq!(e.server_code(), Some(code), "{e:?}");
            }
        }

        // Auth, schema and parse rejections, then the codes the table's docs
        // name as left out.
        for &code in &[
            36i32, 60, 117, 192, 195, 469, 204, 243, 394, 415, 425, 499, 500, 571, 735, 1000,
        ] {
            for e in forms(code) {
                assert!(!e.is_retriable(), "{e:?} should NOT be retriable");
                assert_eq!(e.server_code(), Some(code), "{e:?}");
            }
        }

        // A body that carries no code, or only looks like one, stays terminal.
        for body in ["", "502 Bad Gateway", "Code: x", "Code: -1", "code: 241"] {
            let e = Error::BadResponse(body.into());
            assert!(!e.is_retriable(), "{body:?}");
            assert_eq!(e.server_code(), None, "{body:?}");
        }
    }

    /// The code survives the dynamic-insert wrapper, from the variant that
    /// keeps it and from the source of the two that hold one.
    #[cfg(feature = "dynamic")]
    #[test]
    fn a_dynamic_failure_keeps_the_servers_code() {
        use crate::dynamic::DynamicError;

        let source = || Box::new(Error::BadResponse("Code: 60. DB::Exception: gone".into()));
        for (failure, code) in [
            (
                DynamicError::SchemaMismatch {
                    table: "db.t".into(),
                    message: "drift".into(),
                    code: Some(16),
                },
                Some(16),
            ),
            (
                DynamicError::EncodingError {
                    column: String::new(),
                    message: "constraint".into(),
                    code: Some(469),
                },
                Some(469),
            ),
            (
                DynamicError::SchemaFetch {
                    table: "db.t".into(),
                    source: source(),
                },
                Some(60),
            ),
            (
                DynamicError::Transport {
                    table: "db.t".into(),
                    source: source(),
                },
                Some(60),
            ),
            (
                DynamicError::EmptySchema {
                    table: "db.t".into(),
                },
                None,
            ),
        ] {
            assert_eq!(failure.server_code(), code, "{failure:?}");
            assert_eq!(Error::from(failure).server_code(), code);
        }
        assert_eq!(Error::TimedOut.server_code(), None);
    }

    #[test]
    fn is_retriable_for_transport_errors() {
        assert!(Error::TimedOut.is_retriable());
        assert!(Error::Transient("pool acquire timed out".into()).is_retriable());
        assert!(Error::Connect("no address for host".into()).is_retriable());
        // A foreign `io::Error` lands in `Other`, which stays terminal.
        let foreign: Error = io::Error::new(io::ErrorKind::ConnectionReset, "reset").into();
        assert!(!foreign.is_retriable());
    }

    #[test]
    fn is_retriable_code_defaults_unknown_to_not_retriable() {
        // A ClickHouse release can ship codes this table has never seen; until
        // it is extended, a caller sees them as terminal rather than looping.
        for &code in &[0i32, 1, 12345, 99999, i32::MAX] {
            assert!(
                !Error::is_retriable_code(code),
                "unknown code {code} should default to NOT retriable"
            );
        }
    }

    /// The consumer branches on this to decide between re-reading the schema
    /// and dead-lettering the batch, so the split has to hold.
    #[cfg(feature = "dynamic")]
    #[test]
    fn dynamic_schema_failures_are_retriable_but_bad_data_is_not() {
        use crate::dynamic::DynamicError;

        let retriable = [
            DynamicError::EmptySchema {
                table: "db.t".into(),
            },
            DynamicError::SchemaMismatch {
                table: "db.t".into(),
                message: "drift".into(),
                code: None,
            },
            DynamicError::SchemaFetch {
                table: "db.t".into(),
                source: Box::new(Error::TimedOut),
            },
            DynamicError::Transport {
                table: "db.t".into(),
                source: Box::new(Error::TimedOut),
            },
        ];
        for e in retriable {
            assert!(Error::from(e).is_retriable());
        }

        let terminal = [
            DynamicError::UnsupportedType {
                column: "c".into(),
                type_str: "Point".into(),
            },
            DynamicError::EncodingError {
                column: "c".into(),
                message: "UInt8 value out of range".into(),
                code: None,
            },
        ];
        for e in terminal {
            assert!(!Error::from(e).is_retriable());
        }
    }

    /// `#[error(transparent)]`, so the wrapper adds no prefix and `source()`
    /// reaches the original query failure.
    #[cfg(feature = "dynamic")]
    #[test]
    fn dynamic_errors_pass_through_display_and_source() {
        use std::error::Error as _;

        let err = Error::from(crate::dynamic::DynamicError::SchemaFetch {
            table: "db.t".into(),
            source: Box::new(Error::TimedOut),
        });
        assert_eq!(
            err.to_string(),
            "failed to fetch schema for 'db.t': timeout expired"
        );
        // `transparent` forwards `source()`, so the query failure is reachable.
        let source = err.source().expect("the query failure is the source");
        assert_eq!(source.to_string(), "timeout expired");
    }
}
