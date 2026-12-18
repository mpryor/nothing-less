//! `json.dumps` as Python writes it, with the options nless uses:
//! `ensure_ascii`, `indent` and `separators`.

use serde_json::Value;

#[derive(Clone, Copy, Debug)]
pub struct Opts {
    pub ensure_ascii: bool,
    pub indent: Option<usize>,
    /// (item separator, key separator)
    pub seps: (&'static str, &'static str),
}

/// `json.dumps(v)`: ASCII, `", "` and `": "`.
pub const DEFAULT: Opts = Opts { ensure_ascii: true, indent: None, seps: (", ", ": ") };
/// `json.dumps(v, ensure_ascii=False, separators=(",", ":"))`.
pub const COMPACT: Opts = Opts { ensure_ascii: false, indent: None, seps: (",", ":") };

/// `json.dumps(v, indent=n, ensure_ascii=False)`.
pub fn indented(n: usize) -> Opts {
    Opts { ensure_ascii: false, indent: Some(n), seps: (",", ": ") }
}

pub fn dumps(v: &Value, o: Opts) -> String {
    let mut out = String::new();
    dump(v, o, 0, &mut out);
    out
}

fn newline(o: Opts, depth: usize, out: &mut String) {
    if let Some(n) = o.indent {
        out.push('\n');
        for _ in 0..n * depth {
            out.push(' ');
        }
    }
}

fn dump(v: &Value, o: Opts, depth: usize, out: &mut String) {
    match v {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => {
            let s = crate::pyfmt::py_json_number(&n.to_string());
            match s.as_str() {
                "inf" => out.push_str("Infinity"),
                "-inf" => out.push_str("-Infinity"),
                "nan" => out.push_str("NaN"),
                _ => out.push_str(&s),
            }
        }
        Value::String(s) => dump_str(s, o.ensure_ascii, out),
        Value::Array(a) => {
            if a.is_empty() {
                out.push_str("[]");
                return;
            }
            out.push('[');
            for (i, x) in a.iter().enumerate() {
                if i > 0 {
                    out.push_str(o.seps.0);
                }
                newline(o, depth + 1, out);
                dump(x, o, depth + 1, out);
            }
            newline(o, depth, out);
            out.push(']');
        }
        Value::Object(m) => {
            if m.is_empty() {
                out.push_str("{}");
                return;
            }
            out.push('{');
            for (i, (k, x)) in m.iter().enumerate() {
                if i > 0 {
                    out.push_str(o.seps.0);
                }
                newline(o, depth + 1, out);
                dump_str(k, o.ensure_ascii, out);
                out.push_str(o.seps.1);
                dump(x, o, depth + 1, out);
            }
            newline(o, depth, out);
            out.push('}');
        }
    }
}

pub fn dump_str(s: &str, ascii: bool, out: &mut String) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 || (ascii && (c as u32) > 0x7e) => {
                let mut buf = [0u16; 2];
                for unit in c.encode_utf16(&mut buf) {
                    out.push_str(&format!("\\u{unit:04x}"));
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dumps_as_python() {
        let v: Value = serde_json::from_str(r#"{"a":[1,2.50,"é",null,true],"b":{},"c":[]}"#).unwrap();
        assert_eq!(dumps(&v, DEFAULT), r#"{"a": [1, 2.5, "\u00e9", null, true], "b": {}, "c": []}"#);
        assert_eq!(dumps(&v, COMPACT), r#"{"a":[1,2.5,"é",null,true],"b":{},"c":[]}"#);
        assert_eq!(
            dumps(&v, indented(2)),
            "{\n  \"a\": [\n    1,\n    2.5,\n    \"é\",\n    null,\n    true\n  ],\n  \"b\": {},\n  \"c\": []\n}"
        );
    }
}

/// serde_json's error in the words of Python's `json` module where they
/// are easy to match: `Expecting value: line 1 column 1 (char 0)`.
pub fn error_text(e: &serde_json::Error, text: &str) -> String {
    let msg = e.to_string();
    let what = msg.split(" at line ").next().unwrap_or(&msg);
    let chars: Vec<char> = text.chars().collect();
    // serde's (line, column) as a char index; column 0 is the newline that ends the previous line
    let (line, col) = (e.line().max(1), e.column());
    let before: usize = text.split_inclusive('\n').take(line - 1).map(|l| l.chars().count()).sum();
    let mut idx = if col == 0 { before.saturating_sub(1) } else { before + col - 1 };
    idx = idx.min(chars.len());
    if what.starts_with("EOF while parsing") {
        // Python skips trailing whitespace and reports at the end of the text
        // what the last token wanted next
        let toks: Vec<char> = chars.iter().copied().filter(|c| !c.is_whitespace()).collect();
        let last = toks.last().copied();
        // innermost open container, skipping strings
        let mut stack = vec![];
        let mut in_str = false;
        let mut esc = false;
        for &c in &chars {
            if in_str {
                match (esc, c) {
                    (true, _) => esc = false,
                    (false, '\\') => esc = true,
                    (false, '"') => in_str = false,
                    _ => {}
                }
                continue;
            }
            match c {
                '"' => in_str = true,
                '{' | '[' => stack.push(c),
                '}' | ']' => {
                    stack.pop();
                }
                _ => {}
            }
        }
        let in_object = stack.last() == Some(&'{');
        let after_key = last == Some('"') && {
            // the string just closed: is it a key (after `{` or `,` in an object)?
            let end = toks.len() - 1;
            let open = toks[..end].iter().rposition(|&c| c == '"');
            open.is_some_and(|o| o > 0 && matches!(toks[o - 1], '{' | ','))
        };
        let w = match last {
            Some('{') => "Expecting property name enclosed in double quotes",
            Some(',') if in_object => "Expecting property name enclosed in double quotes",
            Some('[' | ':' | ',') | None => "Expecting value",
            _ if in_object && after_key => "Expecting ':' delimiter",
            _ => "Expecting ',' delimiter",
        };
        let idx = chars.len();
        let line = chars.iter().filter(|&&c| c == '\n').count() + 1;
        let start = chars.iter().rposition(|&c| c == '\n').map_or(0, |p| p + 1);
        return format!("{w}: line {line} column {} (char {idx})", idx - start + 1);
    }
    let what = match what {
        "expected value" | "expected ident" => {
            // Python points at the start of the bad token
            while idx > 0 && chars[idx - 1].is_alphanumeric() {
                idx -= 1;
            }
            "Expecting value".to_string()
        }
        "trailing characters" => "Extra data".to_string(),
        "key must be a string" => "Expecting property name enclosed in double quotes".to_string(),
        "trailing comma" => {
            let close = if chars.get(idx) == Some(&']') { "array" } else { "object" };
            while idx > 0 && chars[idx] != ',' {
                idx -= 1;
            }
            format!("Illegal trailing comma before end of {close}")
        }
        "invalid escape" => {
            idx = idx.saturating_sub(1);
            "Invalid \\escape".to_string()
        }
        w if w.starts_with("control character") => "Invalid control character at".to_string(),
        "expected `,` or `}`" | "expected `,` or `]`" => {
            "Expecting ',' delimiter".to_string()
        }
        "expected `:`" => "Expecting ':' delimiter".to_string(),
        o => o.to_string(),
    };
    let line = chars[..idx].iter().filter(|&&c| c == '\n').count() + 1;
    let start = chars[..idx].iter().rposition(|&c| c == '\n').map_or(0, |p| p + 1);
    format!("{what}: line {line} column {} (char {idx})", idx - start + 1)
}
