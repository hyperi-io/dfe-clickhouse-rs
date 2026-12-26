// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 HYPERI PTY LIMITED

// Project:   dfe-clickhouse
// File:      src/sql.rs
// Purpose:   Identifier and string quoting for SQL text
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Quoting for the names and values a caller puts in SQL text.
//!
//! Upstream's escaper does the work, so a name is quoted the same way here and
//! in `clickhouse::Client`. Upstream keeps it outside its version promises, so
//! `Cargo.toml` pins the exact upstream release.
//!
//! The output is for SQL sent as it stands, through `UnifiedClient::execute`,
//! `TcpClient::query` or [`clickhouse::Client::query_raw`].
//! [`clickhouse::Client::query`] reads its text as a template, quotes included:
//! it turns `??` into `?`, which names another table, and takes a lone `?` as an
//! argument to bind.

/// `name` as a backquoted identifier.
///
/// ```
/// use dfe_clickhouse::sql;
///
/// let table = "it's";
/// assert_eq!(format!("DROP TABLE {}", sql::identifier(table)), r"DROP TABLE `it\'s`");
/// ```
#[must_use]
pub fn identifier(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 2);
    // `_priv` is the only public route to upstream's escaper, and writing to a
    // `String` never fails.
    let _ = clickhouse::_priv::sql_escape_identifier(name, &mut out);
    out
}

/// `value` as a single-quoted string literal.
///
/// Use it where the statement takes no server-side parameter
/// (`{name:String}`), such as a `COMMENT` or a DDL setting.
#[must_use]
pub fn string(value: &str) -> String {
    // Upstream escapes both kinds of literal the same way, and exports one.
    let quoted = identifier(value);
    format!("'{}'", &quoted[1..quoted.len() - 1])
}

#[cfg(test)]
mod tests {
    use super::{identifier, string};

    #[test]
    fn both_quotings_escape_every_character_that_ends_or_escapes_a_literal() {
        for (text, body) in [
            ("", ""),
            ("plain", "plain"),
            ("we`ird", r"we\`ird"),
            ("it's", r"it\'s"),
            (r"a\", r"a\\"),
            ("a\tb\nc", "a\\\tb\\\nc"),
            ("caf\u{e9}", "caf\u{e9}"),
        ] {
            assert_eq!(identifier(text), format!("`{body}`"), "{text:?}");
            assert_eq!(string(text), format!("'{body}'"), "{text:?}");
        }
    }
}
