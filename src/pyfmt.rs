//! Python-compatible text helpers.
//!
//! nless (Python) defines what a cell is by Python's own string functions:
//! `str.strip()`, `str.split()`, `csv.reader`, `str(value)` and
//! `json.dumps`.  A port must produce byte-identical cells, or a value
//! becomes two groups, a row moves in a sort, or a count changes.  Each
//! helper here mirrors one of those functions, edge cases included.

use serde_json::Value;

/// `str.isspace()` for one character.  Python counts the ASCII
/// information separators U+001C..U+001F as whitespace; Rust does not.
#[inline]
pub fn is_py_space(c: char) -> bool {
    c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c)
}

/// `str.strip()` with no arguments.
#[inline]
pub fn py_strip(s: &str) -> &str {
    // ASCII fast path: most cells have nothing to strip.
    let b = s.as_bytes();
    if let (Some(&f), Some(&l)) = (b.first(), b.last())
        && f > b' '
        && f < 0x80
        && l > b' '
        && l < 0x80
    {
        return s;
    }
    s.trim_matches(is_py_space)
}

/// `str.rstrip(chars)` for a set of characters.
pub fn py_rstrip_chars<'a>(s: &'a str, chars: &[char]) -> &'a str {
    s.trim_end_matches(|c| chars.contains(&c))
}

/// `str.split()` with no separator: runs of whitespace, no empty fields.
/// With `maxsplit`, at most that many splits; the remainder keeps its
/// internal whitespace but loses leading whitespace (as Python does).
pub fn py_split_ws(s: &str, maxsplit: Option<usize>) -> Vec<&str> {
    let mut out = Vec::new();
    let mut rest = s.trim_start_matches(is_py_space);
    loop {
        if rest.is_empty() {
            break;
        }
        if let Some(m) = maxsplit
            && out.len() == m
        {
            // Python strips trailing whitespace from the remainder too
            out.push(rest.trim_end_matches(is_py_space));
            break;
        }
        match rest.find(is_py_space) {
            Some(i) => {
                out.push(&rest[..i]);
                rest = rest[i..].trim_start_matches(is_py_space);
            }
            None => {
                out.push(rest);
                break;
            }
        }
    }
    out
}

/// `str.expandtabs()` with the default tab size of 8.
pub fn py_expandtabs(s: &str) -> String {
    if !s.contains('\t') {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len() + 8);
    let mut col = 0usize;
    for c in s.chars() {
        match c {
            '\t' => {
                let n = 8 - (col % 8);
                out.extend(std::iter::repeat_n(' ', n));
                col += n;
            }
            '\n' | '\r' => {
                out.push(c);
                col = 0;
            }
            _ => {
                out.push(c);
                col += 1;
            }
        }
    }
    out
}

/// One row as `next(csv.reader([line]))` reads it with the default
/// (excel) dialect: `,` separated, `"` quoted, `""` an escaped quote,
/// not strict.  A quote only opens a quoted field at the start of a
/// field; characters after a closing quote join the field; a quote left
/// open runs to the end of the line.  An empty line is no row at all.
pub fn py_csv_row(line: &str) -> Vec<String> {
    py_csv_row_cow(line).into_iter().map(|c| c.into_owned()).collect()
}

/// `py_csv_row` without copies: a field that is one run of the line
/// (unquoted, or quoted with no `""` and nothing after the closing quote)
/// borrows it.
pub fn py_csv_row_cow(line: &str) -> Vec<std::borrow::Cow<'_, str>> {
    use std::borrow::Cow;
    #[derive(PartialEq)]
    enum St {
        StartField,
        InField,
        InQuoted,
        QuoteInQuoted,
    }
    struct Field<'a> {
        line: &'a str,
        span: Option<(usize, usize)>,
        owned: Option<String>,
    }
    impl<'a> Field<'a> {
        fn add(&mut self, a: usize, b: usize) {
            if let Some(o) = &mut self.owned {
                o.push_str(&self.line[a..b]);
                return;
            }
            match self.span {
                None => self.span = Some((a, b)),
                Some((s, e)) if e == a => self.span = Some((s, b)),
                Some((s, e)) => {
                    let mut o = String::with_capacity(e - s + b - a + 8);
                    o.push_str(&self.line[s..e]);
                    o.push_str(&self.line[a..b]);
                    self.owned = Some(o);
                }
            }
        }
        fn take(&mut self) -> Cow<'a, str> {
            let f = match (self.owned.take(), self.span) {
                (Some(o), _) => Cow::Owned(o),
                (None, Some((s, e))) => Cow::Borrowed(&self.line[s..e]),
                (None, None) => Cow::Borrowed(""),
            };
            self.span = None;
            f
        }
    }
    let mut out = Vec::new();
    if line.is_empty() {
        return out;
    }
    let mut f = Field { line, span: None, owned: None };
    let mut st = St::StartField;
    let b = line.as_bytes();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        // a run of ordinary bytes at once (",", '"' are ASCII, so UTF-8
        // sequences never split)
        if c != b',' && c != b'"' && st != St::QuoteInQuoted && st != St::StartField {
            // SIMD scans (memchr) to the next byte that matters
            let j = if st == St::InQuoted {
                // commas are text inside quotes
                memchr::memchr(b'"', &b[i..]).map_or(b.len(), |k| i + k)
            } else {
                memchr::memchr2(b',', b'"', &b[i..]).map_or(b.len(), |k| i + k)
            };
            f.add(i, j);
            i = j;
            continue;
        }
        match st {
            St::StartField => match c {
                b'"' => st = St::InQuoted,
                b',' => out.push(f.take()),
                _ => {
                    // the run scanner takes it whole (it may be multi-byte)
                    st = St::InField;
                    continue;
                }
            },
            St::InField => {
                // only ',' or '"' reach here
                if c == b',' {
                    out.push(f.take());
                    st = St::StartField;
                } else {
                    f.add(i, i + 1);
                }
            }
            St::InQuoted => {
                if c == b'"' {
                    st = St::QuoteInQuoted;
                } else {
                    f.add(i, i + 1);
                }
            }
            St::QuoteInQuoted => match c {
                b'"' => {
                    f.add(i, i + 1);
                    st = St::InQuoted;
                }
                b',' => {
                    out.push(f.take());
                    st = St::StartField;
                }
                _ => {
                    st = St::InField;
                    continue;
                }
            },
        }
        i += 1;
    }
    out.push(f.take());
    out
}

/// `repr(float)` / `str(float)`: the shortest digits that round-trip,
/// positional for exponents in [-4, 16), else `d.ddde+XX`.
pub fn py_float(x: f64) -> String {
    if x.is_nan() {
        return "nan".into();
    }
    if x.is_infinite() {
        return if x > 0.0 { "inf" } else { "-inf" }.into();
    }
    if x == 0.0 {
        return if x.is_sign_negative() { "-0.0" } else { "0.0" }.into();
    }
    // `{:e}` gives the shortest round-trip digits: "1.2345e17", "-5e-5"
    let sci = format!("{x:e}");
    let (mant, exp) = sci.split_once('e').unwrap();
    let exp: i32 = exp.parse().unwrap();
    let neg = mant.starts_with('-');
    let digits: String = mant.chars().filter(|c| c.is_ascii_digit()).collect();
    let sign = if neg { "-" } else { "" };
    if (-4..16).contains(&exp) {
        let point = exp + 1; // digits before the decimal point
        let s = if point <= 0 {
            format!("0.{}{}", "0".repeat((-point) as usize), digits)
        } else if point as usize >= digits.len() {
            format!(
                "{}{}.0",
                digits,
                "0".repeat(point as usize - digits.len())
            )
        } else {
            format!("{}.{}", &digits[..point as usize], &digits[point as usize..])
        };
        format!("{sign}{s}")
    } else {
        let m = if digits.len() > 1 {
            format!("{}.{}", &digits[..1], &digits[1..])
        } else {
            digits.clone()
        };
        let es = if exp < 0 { '-' } else { '+' };
        format!("{sign}{m}e{es}{:02}", exp.abs())
    }
}

/// A JSON number as Python's `json.loads` gives it back through `str()`:
/// an int when the text has no fraction or exponent, else a float.
pub fn py_json_number(text: &str) -> String {
    if text.contains(['.', 'e', 'E']) {
        match text.parse::<f64>() {
            Ok(x) => py_float(x),
            Err(_) => text.to_string(),
        }
    } else {
        // int(): drop a sign on zero; JSON forbids leading zeros already
        let t = text.trim_start_matches('-');
        if t.bytes().all(|b| b == b'0') {
            "0".into()
        } else {
            text.to_string()
        }
    }
}

/// `str(v)` for a value `json.loads` produced, as split_line renders a
/// JSON cell: nested objects and arrays go through `json.dumps`.
pub fn py_json_cell(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        Value::Number(n) => py_json_number(&n.to_string()),
        Value::String(s) => s.clone(),
        Value::Array(_) | Value::Object(_) => py_json_dumps(v),
    }
}

/// `json.dumps(v)` with Python's defaults: `", "` and `": "` separators,
/// ASCII only (`\uXXXX`, surrogate pairs above the BMP).
pub fn py_json_dumps(v: &Value) -> String {
    let mut out = String::new();
    dump(v, &mut out);
    out
}

fn dump(v: &Value, out: &mut String) {
    match v {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => {
            let s = py_json_number(&n.to_string());
            // json.dumps writes inf as Infinity
            match s.as_str() {
                "inf" => out.push_str("Infinity"),
                "-inf" => out.push_str("-Infinity"),
                "nan" => out.push_str("NaN"),
                _ => out.push_str(&s),
            }
        }
        Value::String(s) => dump_str(s, out),
        Value::Array(a) => {
            out.push('[');
            for (i, x) in a.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                dump(x, out);
            }
            out.push(']');
        }
        Value::Object(o) => {
            out.push('{');
            for (i, (k, x)) in o.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                dump_str(k, out);
                out.push_str(": ");
                dump(x, out);
            }
            out.push('}');
        }
    }
}

fn dump_str(s: &str, out: &mut String) {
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
            c if (c as u32) < 0x20 || (c as u32) > 0x7e => {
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


/// `json.loads`: serde_json, plus Python's NaN, Infinity and -Infinity
/// (read as the strings Python's `str()` gives them: nan, inf, -inf).
pub fn json_loads(text: &str) -> serde_json::Result<serde_json::Value> {
    match serde_json::from_str(text) {
        Err(e) if text.contains("NaN") || text.contains("Infinity") => {
            let fixed = py_json_constants(text);
            serde_json::from_str(&fixed).map_err(|_| e)
        }
        r => r,
    }
}

fn py_json_constants(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 8);
    let (mut in_str, mut esc) = (false, false);
    let mut rest = text;
    while let Some(c) = rest.chars().next() {
        if in_str {
            if esc {
                esc = false;
            } else if c == '\\' {
                esc = true;
            } else if c == '"' {
                in_str = false;
            }
        } else if c == '"' {
            in_str = true;
        } else {
            let prev_ok = !out.chars().last().is_some_and(|p| p.is_alphanumeric() || p == '_');
            let mut hit = None;
            if prev_ok {
                for (tok, rep) in [("-Infinity", "\"-inf\""), ("Infinity", "\"inf\""), ("NaN", "\"nan\"")] {
                    if rest.starts_with(tok) && !rest[tok.len()..].starts_with(|n: char| n.is_alphanumeric() || n == '_') {
                        hit = Some((tok.len(), rep));
                        break;
                    }
                }
            }
            if let Some((n, rep)) = hit {
                out.push_str(rep);
                rest = &rest[n..];
                continue;
            }
        }
        out.push(c);
        rest = &rest[c.len_utf8()..];
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn floats_print_as_python() {
        assert_eq!(py_float(1e16), "1e+16");
        assert_eq!(py_float(1e15), "1000000000000000.0");
        assert_eq!(py_float(1.5e-5), "1.5e-05");
        assert_eq!(py_float(0.0001), "0.0001");
        assert_eq!(py_float(-0.0), "-0.0");
        assert_eq!(py_float(123456789012345678.0), "1.2345678901234568e+17");
        assert_eq!(py_float(2.5), "2.5");
        assert_eq!(py_float(1000.0), "1000.0");
    }

    #[test]
    fn csv_rows_read_as_python() {
        assert_eq!(py_csv_row("\"abc"), ["abc"]);
        assert_eq!(py_csv_row("a,\"b\"c,d"), ["a", "bc", "d"]);
        assert_eq!(py_csv_row("a\"b,c"), ["a\"b", "c"]);
        assert_eq!(py_csv_row("\"a\"\"b\",x"), ["a\"b", "x"]);
        assert_eq!(py_csv_row(","), ["", ""]);
        assert!(py_csv_row("").is_empty());
        assert_eq!(py_csv_row(" \"a\" ,b"), [" \"a\" ", "b"]);
        assert_eq!(py_csv_row("\"a,b"), ["a,b"]);
    }

    #[test]
    fn json_dumps_as_python() {
        let v: Value = serde_json::from_str(r#"{"a":[1,2.50,"é",null,true]}"#).unwrap();
        assert_eq!(py_json_dumps(&v), r#"{"a": [1, 2.5, "\u00e9", null, true]}"#);
        assert_eq!(json_loads(r#"{"x": NaN, "y": -Infinity, "s": "NaN"}"#).unwrap()["y"], Value::String("-inf".into()));
        let n: Value = serde_json::from_str("1E3").unwrap();
        assert_eq!(py_json_cell(&n), "1000.0");
        let z: Value = serde_json::from_str("-0").unwrap();
        assert_eq!(py_json_cell(&z), "0");
    }

    #[test]
    fn split_ws_as_python() {
        assert_eq!(py_split_ws("  a  b c ", None), ["a", "b", "c"]);
        assert_eq!(py_split_ws("a  b   c d ", Some(2)), ["a", "b", "c d"]);
        assert_eq!(py_split_ws("a\u{1c}b", None), ["a", "b"]);
    }
}

#[cfg(test)]
mod csv_diff {
    /// NLESS_CSV_CASES=file.json cargo test csv_matches_python -- --ignored
    #[test]
    #[ignore]
    fn csv_matches_python() {
        let path = std::env::var("NLESS_CSV_CASES").unwrap();
        let cases: Vec<(String, Vec<String>)> =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        for (line, want) in &cases {
            assert_eq!(&super::py_csv_row(line), want, "line {line:?}");
        }
        println!("{} lines match", cases.len());
    }
}

/// `repr(s)` for a str: single quotes unless only double quotes avoid
/// escaping, `\\`, `\n`, `\r`, `\t` and non-printable characters escaped.
pub fn py_repr(s: &str) -> String {
    let q = if s.contains('\'') && !s.contains('"') { '"' } else { '\'' };
    let mut out = String::with_capacity(s.len() + 2);
    out.push(q);
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c == q => {
                out.push('\\');
                out.push(c);
            }
            c if (c as u32) < 0x20 || c as u32 == 0x7f => out.push_str(&format!("\\x{:02x}", c as u32)),
            c if !py_printable(c) => {
                let n = c as u32;
                if n <= 0xff {
                    out.push_str(&format!("\\x{n:02x}"));
                } else if n <= 0xffff {
                    out.push_str(&format!("\\u{n:04x}"));
                } else {
                    out.push_str(&format!("\\U{n:08x}"));
                }
            }
            c => out.push(c),
        }
    }
    out.push(q);
    out
}

/// `str.isprintable` for one character, close enough: control, format,
/// separator (other than space) and unassigned surrogate characters are not.
fn py_printable(c: char) -> bool {
    let n = c as u32;
    !(n < 0x20
        || (0x7f..=0xa0).contains(&n)
        || n == 0xad
        || (0x2000..=0x200f).contains(&n)
        || (0x2028..=0x202f).contains(&n)
        || (0x205f..=0x206f).contains(&n)
        || n == 0x3000
        || n == 0xfeff
        || (0xfff9..=0xfffb).contains(&n)
        || (0xe000..=0xf8ff).contains(&n))
}

/// Python's OSError text: `[Errno 13] Permission denied: 'path'`.
pub fn os_error(e: &std::io::Error, path: &str) -> String {
    match e.raw_os_error() {
        Some(n) => {
            let msg = e.to_string();
            let msg = msg.split(" (os error").next().unwrap_or(&msg).to_string();
            format!("[Errno {n}] {msg}: {}", py_repr(path))
        }
        None => e.to_string(),
    }
}
