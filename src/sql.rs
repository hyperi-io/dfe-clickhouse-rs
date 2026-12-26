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
//! A name or a value is quoted the way `clickhouse::Client` quotes one it binds.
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
    quoted(name, '`')
}

/// `value` as a single-quoted string literal.
///
/// Use it where the statement takes no server-side parameter
/// (`{name:String}`), such as a `COMMENT` or a DDL setting.
#[must_use]
pub fn string(value: &str) -> String {
    quoted(value, '\'')
}

/// `text` between two `quote`s, with a backslash before each character that
/// would end the literal, start an escape or, raw, end a tab-separated field.
fn quoted(text: &str, quote: char) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push(quote);
    for c in text.chars() {
        if matches!(c, '\\' | '\'' | '`' | '\t' | '\n') {
            out.push('\\');
        }
        out.push(c);
    }
    out.push(quote);
    out
}

#[cfg(test)]
mod tests {
    use super::{identifier, string};

    /// Quoted like the upstream client quotes a bound argument, whose text
    /// `sql_display` shows.
    #[test]
    fn both_quotings_match_the_upstream_client() {
        use clickhouse::{Client, sql::Identifier};

        for (text, body) in [
            ("", ""),
            ("plain", "plain"),
            ("we`ird", r"we\`ird"),
            ("it's", r"it\'s"),
            (r"a\", r"a\\"),
            (r"\'`", r"\\\'\`"),
            ("a\tb\nc", "a\\\tb\\\nc"),
            ("a\rb\0c", "a\rb\0c"),
            ("caf\u{e9}", "caf\u{e9}"),
        ] {
            assert_eq!(identifier(text), format!("`{body}`"), "{text:?}");
            assert_eq!(string(text), format!("'{body}'"), "{text:?}");
            let upstream = Client::default()
                .query("? ?")
                .bind(Identifier(text))
                .bind(text)
                .sql_display()
                .to_string();
            assert_eq!(format!("{} {}", identifier(text), string(text)), upstream);
        }
    }
}
