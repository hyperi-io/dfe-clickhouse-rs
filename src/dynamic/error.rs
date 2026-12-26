// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 HYPERI PTY LIMITED

// Project:   dfe-clickhouse
// File:      src/dynamic/error.rs
// Purpose:   DynamicError for schema-driven inserts
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Error types for dynamic (schema-driven) inserts.

use crate::Error;

/// Errors specific to dynamic schema-driven inserts.
///
/// `#[non_exhaustive]`: a caller matching on this must carry a `_` arm. The
/// variants stay constructible so a consumer can build one in its own tests.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum DynamicError {
    /// The encoder can't write the column's type.
    #[error("unsupported type '{type_str}' for column '{column}'")]
    UnsupportedType {
        /// Column the type was declared on.
        column: String,
        /// The type string as `system.columns` reported it.
        type_str: String,
    },
    /// The value has no encoding for the column's type, or the server rejected
    /// the insert with a code a value can raise or this crate doesn't know. Not
    /// retriable, because a dead letter keeps the row, where a retry that never
    /// lands stops the table.
    #[error("encoding error for column '{column}': {message}")]
    EncodingError {
        /// Column the value belonged to; empty for a whole-row failure.
        column: String,
        /// What the encoder could not do, or the server's rejection text.
        message: String,
        /// The server's exception code. `None` when the encoder refused the
        /// value.
        code: Option<i32>,
    },
    /// The table is gone or no longer matches the cached schema. Retriable once
    /// the cached schema is invalidated.
    #[error("schema mismatch for table '{table}': {message}")]
    SchemaMismatch {
        /// Fully qualified `database.table`.
        table: String,
        /// The server's rejection text.
        message: String,
        /// The server's exception code. `None` when this crate found the
        /// mismatch.
        code: Option<i32>,
    },
    /// Schema fetch failed. Retriable: a cold cache after a restart hits this
    /// on a transport blip.
    #[error("failed to fetch schema for '{table}': {source}")]
    SchemaFetch {
        /// Fully qualified `database.table`.
        table: String,
        /// The query failure on either transport, kept typed so a caller can
        /// classify it, and boxed because [`crate::Error`] holds a
        /// [`DynamicError`].
        #[source]
        source: Box<crate::Error>,
    },
    /// Table has no columns (or does not exist). Retriable against a cluster
    /// that is still replicating the DDL.
    #[error("table '{table}' has no columns or does not exist")]
    EmptySchema {
        /// Fully qualified `database.table`.
        table: String,
    },
    /// The insert failed in transit (a timeout, a connection that broke or
    /// closed), its connection never opened (an unreachable server, a rejected
    /// login, an unreadable CA file, a certificate refusal), the login lacks a
    /// grant, or the server failed with a code in the
    /// [`is_retriable_code`][crate::Error::is_retriable_code] table: a full disk,
    /// a memory limit, too many parts. The rows are not at fault, so the batch
    /// is retriable. Rows already sent may be stored.
    #[error("transport failure inserting into '{table}': {source}")]
    Transport {
        /// Fully qualified `database.table`.
        table: String,
        /// The underlying failure, boxed because [`crate::Error`] holds a
        /// [`DynamicError`].
        #[source]
        source: Box<crate::Error>,
    },
}

impl DynamicError {
    /// Whether the same rows may land on a fresh attempt: the failure was the
    /// connection's, the login's or the server's, or a stale, missing or
    /// unreadable schema that a re-read fixes. An unsupported type and a
    /// rejected value are not. Some need someone to act first, such as a full
    /// disk or a missing grant.
    #[must_use]
    pub fn is_retriable(&self) -> bool {
        matches!(
            self,
            Self::Transport { .. }
                | Self::SchemaFetch { .. }
                | Self::SchemaMismatch { .. }
                | Self::EmptySchema { .. }
        )
    }

    /// The server's exception code, or `None` when the server sent none.
    #[must_use]
    pub fn server_code(&self) -> Option<i32> {
        match self {
            Self::EncodingError { code, .. } | Self::SchemaMismatch { code, .. } => *code,
            Self::SchemaFetch { source, .. } | Self::Transport { source, .. } => {
                source.server_code()
            }
            Self::UnsupportedType { .. } | Self::EmptySchema { .. } => None,
        }
    }

    /// Whether the schema read or the insert ran past its client-side bound,
    /// for a caller that widens the bound on the next attempt.
    #[must_use]
    pub fn is_timed_out(&self) -> bool {
        matches!(
            self,
            Self::SchemaFetch { source, .. } | Self::Transport { source, .. }
                if matches!(**source, crate::Error::TimedOut)
        )
    }

    /// The same failure again, for a call made after it: its class, server code
    /// and text. A source that can't be cloned is rebuilt from its text, and
    /// keeps the variant and any OS error code.
    pub(super) fn again(&self) -> Self {
        match self {
            Self::UnsupportedType { column, type_str } => Self::UnsupportedType {
                column: column.clone(),
                type_str: type_str.clone(),
            },
            Self::EncodingError {
                column,
                message,
                code,
            } => Self::EncodingError {
                column: column.clone(),
                message: message.clone(),
                code: *code,
            },
            Self::SchemaMismatch {
                table,
                message,
                code,
            } => Self::SchemaMismatch {
                table: table.clone(),
                message: message.clone(),
                code: *code,
            },
            Self::EmptySchema { table } => Self::EmptySchema {
                table: table.clone(),
            },
            Self::SchemaFetch { table, source } => Self::SchemaFetch {
                table: table.clone(),
                source: Box::new(restate(source)),
            },
            Self::Transport { table, source } => Self::Transport {
                table: table.clone(),
                source: Box::new(restate(source)),
            },
        }
    }
}

fn restate(source: &Error) -> Error {
    match source {
        Error::ServerException {
            code,
            name,
            message,
            stack_trace,
        } => Error::ServerException {
            code: *code,
            name: name.clone(),
            message: message.clone(),
            stack_trace: stack_trace.clone(),
        },
        Error::BadResponse(body) => Error::BadResponse(body.clone()),
        Error::Transient(why) => Error::Transient(why.clone()),
        Error::Connect(why) => Error::Connect(why.clone()),
        Error::TimedOut => Error::TimedOut,
        Error::Custom(why) => Error::Custom(why.clone()),
        Error::SchemaMismatch(why) => Error::SchemaMismatch(why.clone()),
        Error::Unsupported(why) => Error::Unsupported(why.clone()),
        Error::NotEnoughData => Error::NotEnoughData,
        Error::InvalidParams(e) => Error::InvalidParams(e.to_string().into()),
        Error::Network(e) => Error::Network(e.to_string().into()),
        Error::Compression(e) => Error::Compression(e.to_string().into()),
        Error::Decompression(e) => Error::Decompression(e.to_string().into()),
        Error::Other(e) => match e.downcast_ref::<std::io::Error>() {
            Some(io) => Error::Other(restate_io(io).into()),
            None => Error::Other(e.to_string().into()),
        },
        other => Error::Other(other.to_string().into()),
    }
}

fn restate_io(io: &std::io::Error) -> std::io::Error {
    match io.raw_os_error() {
        Some(code) => std::io::Error::from_raw_os_error(code),
        None => std::io::Error::new(io.kind(), io.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The error a later call returns reads, classifies and matches as the
    /// first one did.
    #[test]
    fn a_failure_returned_again_is_the_same_failure() {
        let boxed = || "why".into();
        for source in [
            Error::Custom("why".into()),
            Error::InvalidParams(boxed()),
            Error::Compression(boxed()),
            Error::Decompression(boxed()),
            Error::Network(boxed()),
            Error::NotEnoughData,
            Error::SchemaMismatch("why".into()),
            Error::Unsupported("why".into()),
            Error::Connect("why".into()),
            Error::TimedOut,
            Error::BadResponse("Code: 241. DB::Exception: why".into()),
            std::io::Error::from_raw_os_error(104).into(),
            std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "why").into(),
        ] {
            let first = DynamicError::Transport {
                table: "db.t".into(),
                source: Box::new(source),
            };
            let again = first.again();
            assert_eq!(again.to_string(), first.to_string());
            let sources = [&first, &again].map(|e| match e {
                DynamicError::Transport { source, .. } => source,
                other => panic!("{other:?}"),
            });
            assert_eq!(
                std::mem::discriminant(&**sources[0]),
                std::mem::discriminant(&**sources[1]),
                "{first:?}"
            );
            let [first, again] = sources.map(|e| match &**e {
                Error::Other(e) => e
                    .downcast_ref::<std::io::Error>()
                    .map(|io| (io.kind(), io.raw_os_error())),
                _ => None,
            });
            assert_eq!(first, again);
        }
    }
}
