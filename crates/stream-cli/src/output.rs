//! Readable output: tables, times, and text from other people made safe for a terminal; and
//! writing to stdout and stderr.
//!
//! Everything this command prints goes through [`out`], [`out_line`] and [`err_line`], never
//! `println!` or `eprintln!` (the crate denies them): those panic when the stream is closed
//! (`silicon-stream listen ROOM 2>&1 | head -1`), and a closed stdout or stderr must never
//! change what the command does or its exit code.

use std::fmt::Display;
use std::io::Write as _;
use std::sync::OnceLock;

use time::{OffsetDateTime, UtcOffset};

/// Writes `text` to stdout and flushes; a closed or broken stdout is ignored.
pub fn out(text: impl Display) {
    let mut out = std::io::stdout().lock();
    let _ = write!(out, "{text}");
    let _ = out.flush();
}

/// Writes `text` and a newline to stdout; a closed or broken stdout is ignored.
pub fn out_line(text: impl Display) {
    out(format_args!("{text}\n"));
}

/// What a failed write of streamed output to stdout means: a closed stdout (`| head -1`) ends
/// the command quietly; anything else (a full disk behind `> file`) is an error, because
/// output was lost.
pub fn stdout_failed(e: &std::io::Error) -> crate::error::CliResult<()> {
    if e.kind() == std::io::ErrorKind::BrokenPipe {
        return Ok(());
    }
    Err(crate::error::CliError::file(format!(
        "Can't write to stdout: {e}."
    )))
}

/// Writes `text` and a newline to stderr; a closed or broken stderr is ignored.
pub fn err_line(text: impl Display) {
    let _ = writeln!(std::io::stderr().lock(), "{text}");
}

/// A warning on stderr, shown even with `-q`: `warning: …`, or with `--json` a JSON line
/// `{"warning": …}`.
pub fn warn(json: bool, text: &str) {
    if json {
        err_line(serde_json::json!({ "warning": text }));
    } else {
        err_line(format_args!("warning: {}", safe_text(text)));
    }
}

static LOCAL: OnceLock<UtcOffset> = OnceLock::new();

/// Reads the local UTC offset. Call once at start, before any thread is spawned (the `time`
/// crate refuses to read it once a process has threads); UTC when it can't be read.
pub fn init_local_offset() {
    let _ = LOCAL.set(UtcOffset::current_local_offset().unwrap_or(UtcOffset::UTC));
}

fn local(t: OffsetDateTime) -> OffsetDateTime {
    // A date at the edge of the calendar (a server can send any) has no local form: shown as it is.
    t.checked_to_offset(LOCAL.get().copied().unwrap_or(UtcOffset::UTC))
        .unwrap_or(t)
}

/// `2026-10-31 21:28` in local time.
pub fn date_time(t: OffsetDateTime) -> String {
    let t = local(t);
    format!(
        "{:04}-{:02}-{:02} {:02}:{:02}",
        t.year(),
        u8::from(t.month()),
        t.day(),
        t.hour(),
        t.minute()
    )
}

/// `21:28:05` in local time.
pub fn clock(t: OffsetDateTime) -> String {
    let t = local(t);
    format!("{:02}:{:02}:{:02}", t.hour(), t.minute(), t.second())
}

/// Text someone else sent, safe to print: control characters (escape sequences, carriage
/// returns…) are shown escaped, except newlines and tabs.
pub fn safe_text(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        if c.is_control() && c != '\n' && c != '\t' {
            out.extend(c.escape_default());
        } else {
            out.push(c);
        }
    }
    out
}

/// Columns padded to their widest cell, two spaces apart; the last column is not padded.
pub fn table(header: &[&str], rows: &[Vec<String>]) -> String {
    let mut widths: Vec<usize> = header.iter().map(|h| h.chars().count()).collect();
    for row in rows {
        for (i, cell) in row.iter().enumerate() {
            if let Some(w) = widths.get_mut(i) {
                *w = (*w).max(cell.chars().count());
            }
        }
    }
    let mut out = String::new();
    let mut line = |cells: &mut dyn Iterator<Item = &str>| {
        let mut text = String::new();
        for (i, cell) in cells.enumerate() {
            if i > 0 {
                text.push_str("  ");
            }
            text.push_str(cell);
            let width = widths.get(i).copied().unwrap_or(0);
            text.extend(std::iter::repeat_n(
                ' ',
                width.saturating_sub(cell.chars().count()),
            ));
        }
        out.push_str(text.trim_end());
        out.push('\n');
    };
    line(&mut header.iter().copied());
    for row in rows {
        line(&mut row.iter().map(String::as_str));
    }
    out
}

/// `1 frame` / `3 frames`.
pub fn plural(n: u64, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tables_line_up() {
        let t = table(
            &["ID", "NAME"],
            &[
                vec!["1".into(), "chat".into()],
                vec!["1234".into(), "é".into()],
            ],
        );
        assert_eq!(t, "ID    NAME\n1     chat\n1234  é\n");
    }

    #[test]
    fn other_peoples_text_cannot_drive_the_terminal() {
        assert_eq!(
            safe_text("hi\x1b[31mred\r\n\tok"),
            "hi\\u{1b}[31mred\\r\n\tok"
        );
        assert_eq!(safe_text("héllo 👋"), "héllo 👋");
    }

    #[test]
    fn times_and_counts() {
        let t = time::macros::datetime!(2026-10-31 21:28:05 UTC);
        assert_eq!(date_time(t).len(), 16);
        assert_eq!(clock(t).len(), 8);
        assert_eq!(plural(1, "frame", "frames"), "1 frame");
        assert_eq!(plural(2, "frame", "frames"), "2 frames");
    }
}
