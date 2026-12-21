//! Writing a table out: `write_rows_to_fd` (spec/config-cli.md §3.1).

use std::io::{self, Write};

use serde_json::{Map, Value};

use crate::pyfmt::py_json_dumps;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Format {
    Csv,
    Tsv,
    Json,
    Raw,
    Markdown,
    Html,
}

impl Format {
    /// Any unknown name writes CSV, as Python does.
    pub fn from_name(s: &str) -> Format {
        match s {
            "tsv" => Format::Tsv,
            "json" => Format::Json,
            "raw" => Format::Raw,
            "markdown" => Format::Markdown,
            "html" => Format::Html,
            _ => Format::Csv,
        }
    }

    /// `:w path` picks the format from the extension.
    pub fn from_path(path: &str) -> Format {
        let ext = std::path::Path::new(path)
            .extension()
            .map(|e| e.to_string_lossy().to_lowercase())
            .unwrap_or_default();
        match ext.as_str() {
            "json" | "jsonl" => Format::Json,
            "tsv" => Format::Tsv,
            "txt" | "log" => Format::Raw,
            "md" | "markdown" => Format::Markdown,
            "html" => Format::Html,
            _ => Format::Csv,
        }
    }
}

/// One row as Python's `csv.writer` writes it (QUOTE_MINIMAL, `\r\n`).
pub fn csv_line(cells: &[impl AsRef<str>], sep: char, out: &mut String) {
    // A row of one empty field is written as "" so it reads back as a row.
    if cells.len() == 1 && cells[0].as_ref().is_empty() {
        out.push_str("\"\"\r\n");
        return;
    }
    for (i, c) in cells.iter().enumerate() {
        let c = c.as_ref();
        if i > 0 {
            out.push(sep);
        }
        // (a cell is short: its bytes are looked at one by one)
        let quoted = match u8::try_from(sep) {
            Ok(s) => c.bytes().any(|b| b == s || matches!(b, b'"' | b'\r' | b'\n')),
            Err(_) => c.contains([sep, '"', '\r', '\n']),
        };
        if quoted {
            out.push('"');
            out.push_str(&c.replace('"', "\"\""));
            out.push('"');
        } else {
            out.push_str(c);
        }
    }
    out.push_str("\r\n");
}

/// What comes before the rows (no format but Markdown needs the rows to
/// write it).
pub fn head(headers: &[String], fmt: Format, out: &mut String) {
    match fmt {
        Format::Csv => csv_line(headers, ',', out),
        Format::Tsv => csv_line(headers, '\t', out),
        Format::Html => {
            out.push_str("<table>\n<thead>\n<tr>");
            for h in headers {
                out.push_str(&format!("<th>{h}</th>"));
            }
            out.push_str("</tr>\n</thead>\n<tbody>\n");
        }
        Format::Json | Format::Raw | Format::Markdown => {}
    }
}

/// One row.  A Markdown row is as wide as the widest, so [`render`] writes
/// those.
pub fn row(headers: &[String], cells: &[impl AsRef<str>], fmt: Format, out: &mut String) {
    match fmt {
        Format::Csv => csv_line(cells, ',', out),
        Format::Tsv => csv_line(cells, '\t', out),
        Format::Json => {
            let mut m = Map::new();
            for (h, c) in headers.iter().zip(cells) {
                m.insert(h.clone(), Value::String(c.as_ref().to_string()));
            }
            out.push_str(&py_json_dumps(&Value::Object(m)));
            out.push('\n');
        }
        Format::Raw => {
            for (i, c) in cells.iter().enumerate() {
                if i > 0 {
                    out.push('\t');
                }
                out.push_str(c.as_ref());
            }
            out.push('\n');
        }
        Format::Html => {
            out.push_str("<tr>");
            for c in cells {
                out.push_str("<td>");
                out.push_str(c.as_ref());
                out.push_str("</td>");
            }
            out.push_str("</tr>\n");
        }
        Format::Markdown => {}
    }
}

/// What comes after the rows.
pub fn foot(fmt: Format, out: &mut String) {
    if fmt == Format::Html {
        out.push_str("</tbody>\n</table>\n");
    }
}

pub fn render(headers: &[String], rows: &[Vec<String>], fmt: Format) -> String {
    let mut out = String::new();
    match fmt {
        Format::Markdown => {
            let mut w: Vec<usize> = headers.iter().map(|h| h.chars().count()).collect();
            for r in rows {
                for (i, c) in r.iter().enumerate() {
                    if i < w.len() {
                        w[i] = w[i].max(c.chars().count());
                    }
                }
            }
            let line = |cells: &[String], out: &mut String| {
                let parts: Vec<String> = cells
                    .iter()
                    .zip(&w)
                    .map(|(c, &n)| format!("{c}{}", " ".repeat(n.saturating_sub(c.chars().count()))))
                    .collect();
                out.push_str(&format!("| {} |\n", parts.join(" | ")));
            };
            line(headers, &mut out);
            let dashes: Vec<String> = w.iter().map(|&n| "-".repeat(n)).collect();
            out.push_str(&format!("| {} |\n", dashes.join(" | ")));
            for r in rows {
                line(r, &mut out);
            }
        }
        _ => {
            head(headers, fmt, &mut out);
            for r in rows {
                row(headers, r, fmt, &mut out);
            }
            foot(fmt, &mut out);
        }
    }
    out
}

pub fn write(w: &mut impl Write, headers: &[String], rows: &[Vec<String>], fmt: Format) -> io::Result<()> {
    w.write_all(render(headers, rows, fmt).as_bytes())?;
    w.flush()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats() {
        let h = vec!["a".to_string(), "b".to_string()];
        let rows = vec![vec!["1,2".to_string(), "x\"y".to_string()], vec!["é".into(), "".into()]];
        assert_eq!(render(&h, &rows, Format::Csv), "a,b\r\n\"1,2\",\"x\"\"y\"\r\né,\r\n");
        assert_eq!(
            render(&h, &rows, Format::Json),
            "{\"a\": \"1,2\", \"b\": \"x\\\"y\"}\n{\"a\": \"\\u00e9\", \"b\": \"\"}\n"
        );
        assert_eq!(
            render(&h, &rows, Format::Markdown),
            "| a   | b   |\n| --- | --- |\n| 1,2 | x\"y |\n| é   |     |\n"
        );
        let one = vec!["a".to_string()];
        assert_eq!(render(&one, &[vec![String::new()]], Format::Csv), "a\r\n\"\"\r\n");
    }
}
