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
        if c.contains([sep, '"', '\r', '\n']) {
            out.push('"');
            out.push_str(&c.replace('"', "\"\""));
            out.push('"');
        } else {
            out.push_str(c);
        }
    }
    out.push_str("\r\n");
}

pub fn render(headers: &[String], rows: &[Vec<String>], fmt: Format) -> String {
    let mut out = String::new();
    match fmt {
        Format::Csv | Format::Tsv => {
            let sep = if fmt == Format::Csv { ',' } else { '\t' };
            csv_line(headers, sep, &mut out);
            for r in rows {
                csv_line(r, sep, &mut out);
            }
        }
        Format::Json => {
            for r in rows {
                let mut m = Map::new();
                for (h, c) in headers.iter().zip(r) {
                    m.insert(h.clone(), Value::String(c.clone()));
                }
                out.push_str(&py_json_dumps(&Value::Object(m)));
                out.push('\n');
            }
        }
        Format::Raw => {
            for r in rows {
                out.push_str(&r.join("\t"));
                out.push('\n');
            }
        }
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
        Format::Html => {
            out.push_str("<table>\n<thead>\n<tr>");
            for h in headers {
                out.push_str(&format!("<th>{h}</th>"));
            }
            out.push_str("</tr>\n</thead>\n<tbody>\n");
            for r in rows {
                out.push_str("<tr>");
                for c in r {
                    out.push_str(&format!("<td>{c}</td>"));
                }
                out.push_str("</tr>\n");
            }
            out.push_str("</tbody>\n</table>\n");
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
