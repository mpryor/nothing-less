//! A line that is one JSON object, read straight into cells.
//!
//! The general way parses the line into a tree: a map, a `String` for each
//! key and each value, then a `String` for each cell.  Most values are
//! shown just as they are written, so here the line is walked once and a
//! cell is the piece of the line the value stands in.  The values that are
//! shown otherwise are made as before: a string with an escape in it, a
//! number Python would write differently, `true`, `false` and `null`, and
//! an object or a list inside the object.
//!
//! Whatever is not plainly right is left to the general way, which says
//! what is wrong with it: text that is not JSON, a key written with an
//! escape, a key that comes twice.

/// A value of the object.
pub enum Cell<'a> {
    /// A piece of the line, shown as it is.
    Text(&'a str),
    /// Not a piece of the line.
    Made(String),
    /// `True`, `False` or `None`.
    Word(&'static str),
}

/// What stands before a value: the text from the end of the value before
/// (or the start of the line) to the value, and the key in it.
#[derive(Clone, Copy)]
struct Lead {
    from: usize,
    to: usize,
    key: (usize, usize),
}

/// What stood before each value of the last line read, as places in the
/// text.  Lines of one source are written alike, so the next line most
/// often has the same text there: `, "name": ` is then passed over in one
/// comparison, and the line has no key twice if the last one had none.
#[derive(Default)]
pub struct Keys {
    last: Vec<Lead>,
    now: Vec<Lead>,
    /// The keys of the objects open inside a value, while it is written out.
    seen: Vec<(usize, usize)>,
    /// A value being written out.
    made: String,
}

#[inline]
fn space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | b'\r')
}

/// Read the object on the line `text[from..to]`, giving each value to
/// `cell`.  How many there were, or None when the line is left to the
/// general way (some values may have been given by then).
#[inline]
pub fn read<'a>(text: &'a str, from: usize, to: usize, keys: &mut Keys, mut cell: impl FnMut(Cell<'a>)) -> Option<usize> {
    let b = &text.as_bytes()[..to];
    let mut p = from;
    macro_rules! skip {
        () => {
            while p < to && space(b[p]) {
                p += 1;
            }
        };
    }
    keys.now.clear();
    // whether every key so far stands as it did on the last line
    let mut same = true;
    loop {
        let (i, lead) = (keys.now.len(), p);
        match keys.last.get(i) {
            Some(l) if alike(b, p, l.from, l.to) => {
                p += l.to - l.from;
                keys.now.push(Lead { from: lead, to: p, key: (lead + l.key.0 - l.from, lead + l.key.1 - l.from) });
            }
            _ => {
                skip!();
                if p >= to {
                    return None;
                }
                if i == 0 {
                    if b[p] != b'{' {
                        return None;
                    }
                    p += 1;
                    skip!();
                    if p < to && b[p] == b'}' {
                        p += 1;
                        break;
                    }
                } else {
                    match b[p] {
                        b'}' => {
                            p += 1;
                            break;
                        }
                        b',' => {
                            p += 1;
                            skip!();
                        }
                        _ => return None,
                    }
                }
                same = false;
                if p >= to || b[p] != b'"' {
                    return None;
                }
                let key = p + 1;
                p = plain_string(b, key)?;
                let key = (key, p);
                p += 1;
                skip!();
                if p >= to || b[p] != b':' {
                    return None;
                }
                p += 1;
                skip!();
                keys.now.push(Lead { from: lead, to: p, key });
            }
        }
        skip!();
        if p >= to {
            return None;
        }
        {
            // the value
            match b[p] {
                b'"' => {
                    let start = p + 1;
                    let mut e = string_stop(b, start);
                    if e >= to || b[e] < 0x20 {
                        return None;
                    }
                    if b[e] == b'"' {
                        cell(Cell::Text(&text[start..e]));
                    } else {
                        // an escape: to the closing quote, and read as JSON reads it
                        while e < to && b[e] != b'"' {
                            e += if b[e] == b'\\' { 2 } else { 1 };
                        }
                        if e >= to {
                            return None;
                        }
                        keys.made.clear();
                        match unescaped(text, b, start, &mut keys.made) {
                            Some(_) => cell(Cell::Made(keys.made.clone())),
                            // `\u`: as JSON reads it
                            None => cell(Cell::Made(serde_json::from_str::<String>(&text[p..=e]).ok()?)),
                        }
                    }
                    p = e + 1;
                }
                b'-' | b'0'..=b'9' => {
                    let start = p;
                    let (end, whole) = number(b, p)?;
                    p = end;
                    let t = &text[start..end];
                    if whole {
                        // int(): no sign on a zero
                        cell(Cell::Text(if t == "-0" { &t[1..] } else { t }));
                    } else if as_python_writes(t.as_bytes()) {
                        cell(Cell::Text(t));
                    } else {
                        cell(Cell::Made(crate::pyfmt::py_json_number(t)));
                    }
                }
                b't' if b[p..].starts_with(b"true") => {
                    p += 4;
                    cell(Cell::Word("True"));
                }
                b'f' if b[p..].starts_with(b"false") => {
                    p += 5;
                    cell(Cell::Word("False"));
                }
                b'n' if b[p..].starts_with(b"null") => {
                    p += 4;
                    cell(Cell::Word("None"));
                }
                b'{' | b'[' => {
                    keys.made.clear();
                    keys.seen.clear();
                    match rewritten(text, b, p, &mut keys.made, &mut keys.seen, 1) {
                        Some(end) => {
                            cell(Cell::Made(keys.made.clone()));
                            p = end;
                        }
                        None => {
                            let end = inner_end(b, p)?;
                            let v: serde_json::Value = crate::pyfmt::json_loads(&text[p..end]).ok()?;
                            cell(Cell::Made(crate::pyfmt::py_json_dumps(&v)));
                            p = end;
                        }
                    }
                }
                _ => return None,
            }
        }
    }
    skip!();
    if p != to {
        return None;
    }
    // a key that comes twice gives one value, the later: not done here
    let key = |l: &Lead| &b[l.key.0..l.key.1];
    if !same && !(keys.now.len() == keys.last.len() && keys.now.iter().zip(&keys.last).all(|(n, l)| key(n) == key(l))) {
        for (i, k) in keys.now.iter().enumerate() {
            if keys.now[..i].iter().any(|o| key(o) == key(k)) {
                // not remembered as the last: `last` is still a line that was right
                return None;
            }
        }
    }
    std::mem::swap(&mut keys.now, &mut keys.last);
    Some(keys.last.len())
}

/// Whether `b[p..]` starts with `b[from..to]`.  The text before a value is
/// a dozen bytes or so: compared here, eight at a time, it costs less than
/// the call to compare it.
#[inline]
fn alike(b: &[u8], p: usize, from: usize, to: usize) -> bool {
    let n = to - from;
    if p + n > b.len() {
        return false;
    }
    let (x, y) = (&b[from..to], &b[p..p + n]);
    let word = |t: &[u8], i: usize| u64::from_ne_bytes(t[i..i + 8].try_into().unwrap());
    if n < 8 {
        return x == y;
    }
    let mut i = 0;
    while i + 8 < n {
        if word(x, i) != word(y, i) {
            return false;
        }
        i += 8;
    }
    // the last eight, some of them compared before
    word(x, n - 8) == word(y, n - 8)
}

/// The closing quote of a string that starts at `p`, when the string has
/// no escape and nothing a string may not have.
#[inline]
fn plain_string(b: &[u8], p: usize) -> Option<usize> {
    let e = string_stop(b, p);
    (e < b.len() && b[e] == b'"').then_some(e)
}

/// The first place from `e` on with a quote, a backslash or a byte that a
/// string may not have, eight bytes at a time; the end of `b` if none.
#[inline]
fn string_stop(b: &[u8], mut e: usize) -> usize {
    const ONES: u64 = 0x0101_0101_0101_0101;
    const TOPS: u64 = 0x8080_8080_8080_8080;
    while e + 8 <= b.len() {
        let w = u64::from_le_bytes(b[e..e + 8].try_into().unwrap());
        // a byte of `q` is zero where the quote is, of `s` where the backslash is
        let (q, s) = (w ^ (ONES * b'"' as u64), w ^ (ONES * b'\\' as u64));
        // the top bit of each byte that is zero, or under 0x20: a borrow can
        // set it wrongly only above a byte where it is set rightly
        let hit = (q.wrapping_sub(ONES) & !q | s.wrapping_sub(ONES) & !s | w.wrapping_sub(ONES * 0x20) & !w) & TOPS;
        if hit != 0 {
            return e + (hit.trailing_zeros() / 8) as usize;
        }
        e += 8;
    }
    while e < b.len() && b[e] != b'"' && b[e] != b'\\' && b[e] >= 0x20 {
        e += 1;
    }
    e
}

/// The end of the number that starts at `p`, and whether it is a whole
/// number as written (no point, no exponent).
#[inline]
fn number(b: &[u8], mut p: usize) -> Option<(usize, bool)> {
    let digits = |p: &mut usize| {
        let s = *p;
        while *p < b.len() && b[*p].is_ascii_digit() {
            *p += 1;
        }
        *p - s
    };
    if b[p] == b'-' {
        p += 1;
    }
    if p < b.len() && b[p] == b'0' {
        // a number does not start with a zero, unless it is one
        p += 1;
    } else if digits(&mut p) == 0 {
        return None;
    }
    let mut whole = true;
    if p < b.len() && b[p] == b'.' {
        p += 1;
        whole = false;
        if digits(&mut p) == 0 {
            return None;
        }
    }
    if p < b.len() && (b[p] == b'e' || b[p] == b'E') {
        p += 1;
        whole = false;
        if p < b.len() && (b[p] == b'+' || b[p] == b'-') {
            p += 1;
        }
        if digits(&mut p) == 0 {
            return None;
        }
    }
    Some((p, whole))
}

/// Whether Python writes this number, which has a point or an exponent,
/// just as it is written here.  It does when it is digits, a point and
/// digits, of fifteen digits at most (so that the nearest float has no
/// shorter name), with no zero at the end to drop, and not so small that
/// Python would use an exponent.
#[inline]
fn as_python_writes(t: &[u8]) -> bool {
    let t = t.strip_prefix(b"-").unwrap_or(t);
    let Some(point) = t.iter().position(|&c| c == b'.') else { return false };
    let (int, frac) = (&t[..point], &t[point + 1..]);
    if t.len() > 16 || !frac.iter().all(u8::is_ascii_digit) {
        return false;
    }
    if frac == b"0" {
        return true;
    }
    // 0.0001 is the smallest that Python writes without an exponent
    frac.last() != Some(&b'0') && (int != b"0" || frac.iter().take_while(|&&c| c == b'0').count() < 4)
}

/// The string whose text starts at `s`, after its quote, with its escapes
/// read, added to `out`.  One past its closing quote; None for `\u` and
/// for what a string may not have.
fn unescaped(text: &str, b: &[u8], mut s: usize, out: &mut String) -> Option<usize> {
    loop {
        let e = string_stop(b, s);
        out.push_str(&text[s..e]);
        match *b.get(e)? {
            b'"' => return Some(e + 1),
            b'\\' => out.push(match *b.get(e + 1)? {
                b'"' => '"',
                b'\\' => '\\',
                b'/' => '/',
                b'n' => '\n',
                b'r' => '\r',
                b't' => '\t',
                b'b' => '\u{8}',
                b'f' => '\u{c}',
                _ => return None,
            }),
            _ => return None,
        }
        s = e + 2;
    }
}

/// The same string as Python's `json.dumps` writes it, quotes and all:
/// its escapes as they are (but `\/`, which is `/`), and `\uXXXX` for what
/// is not ASCII.
fn requoted(text: &str, b: &[u8], mut s: usize, out: &mut String) -> Option<usize> {
    out.push('"');
    loop {
        let e = string_stop(b, s);
        let piece = &text[s..e];
        if piece.bytes().all(|c| c < 0x7f) {
            out.push_str(piece);
        } else {
            for c in piece.chars() {
                if (c as u32) < 0x7f {
                    out.push(c);
                    continue;
                }
                let mut units = [0u16; 2];
                for unit in c.encode_utf16(&mut units) {
                    const HEX: &[u8; 16] = b"0123456789abcdef";
                    out.push_str("\\u");
                    for shift in [12, 8, 4, 0] {
                        out.push(HEX[(*unit >> shift) as usize & 15] as char);
                    }
                }
            }
        }
        match *b.get(e)? {
            b'"' => {
                out.push('"');
                return Some(e + 1);
            }
            b'\\' => match *b.get(e + 1)? {
                b'/' => out.push('/'),
                c @ (b'"' | b'\\' | b'n' | b'r' | b't' | b'b' | b'f') => {
                    out.push('\\');
                    out.push(c as char);
                }
                _ => return None,
            },
            _ => return None,
        }
        s = e + 2;
    }
}

/// The object or list that starts at `p`, added to `out` as Python's
/// `json.dumps` writes it: `, ` and `: ` between the parts, numbers as
/// Python writes them.  One past its end; None when it is left to the
/// general way, as is a key with an escape, a key that comes twice in an
/// object, `\u` in a string, and anything that is not JSON.
fn rewritten(text: &str, b: &[u8], mut p: usize, out: &mut String, seen: &mut Vec<(usize, usize)>, depth: usize) -> Option<usize> {
    macro_rules! skip {
        () => {
            while p < b.len() && space(b[p]) {
                p += 1;
            }
        };
    }
    // deeper than this and the general way may refuse the line
    if depth > 64 {
        return None;
    }
    let object = b[p] == b'{';
    let close = if object { b'}' } else { b']' };
    out.push(b[p] as char);
    p += 1;
    skip!();
    if b.get(p) == Some(&close) {
        out.push(close as char);
        return Some(p + 1);
    }
    let base = seen.len();
    loop {
        if object {
            if b.get(p) != Some(&b'"') {
                return None;
            }
            let key = p + 1;
            let end = plain_string(b, key)?;
            if seen[base..].iter().any(|k| b[k.0..k.1] == b[key..end]) {
                return None;
            }
            seen.push((key, end));
            requoted(text, b, key, out)?;
            out.push_str(": ");
            p = end + 1;
            skip!();
            if b.get(p) != Some(&b':') {
                return None;
            }
            p += 1;
            skip!();
        }
        match *b.get(p)? {
            b'"' => p = requoted(text, b, p + 1, out)?,
            b'-' | b'0'..=b'9' => {
                let (end, whole) = number(b, p)?;
                let t = &text[p..end];
                if whole {
                    out.push_str(if t == "-0" { "0" } else { t });
                } else if as_python_writes(t.as_bytes()) {
                    out.push_str(t);
                } else {
                    match crate::pyfmt::py_json_number(t).as_str() {
                        "inf" => out.push_str("Infinity"),
                        "-inf" => out.push_str("-Infinity"),
                        "nan" => out.push_str("NaN"),
                        n => out.push_str(n),
                    }
                }
                p = end;
            }
            b't' if b[p..].starts_with(b"true") => {
                out.push_str("true");
                p += 4;
            }
            b'f' if b[p..].starts_with(b"false") => {
                out.push_str("false");
                p += 5;
            }
            b'n' if b[p..].starts_with(b"null") => {
                out.push_str("null");
                p += 4;
            }
            b'{' | b'[' => p = rewritten(text, b, p, out, seen, depth + 1)?,
            _ => return None,
        }
        skip!();
        match *b.get(p)? {
            b',' => {
                out.push_str(", ");
                p += 1;
                skip!();
            }
            c if c == close => {
                out.push(c as char);
                seen.truncate(base);
                return Some(p + 1);
            }
            _ => return None,
        }
    }
}

/// One past the end of the object or list that starts at `p`.
fn inner_end(b: &[u8], mut p: usize) -> Option<usize> {
    let mut depth = 0usize;
    while p < b.len() {
        match b[p] {
            b'{' | b'[' => {
                depth += 1;
                // deeper than this and the general way may refuse the line
                if depth > 64 {
                    return None;
                }
            }
            b'}' | b']' => {
                depth -= 1;
                if depth == 0 {
                    return Some(p + 1);
                }
            }
            b'"' => {
                p += 1;
                while p < b.len() && b[p] != b'"' {
                    p += if b[p] == b'\\' { 2 } else { 1 };
                }
            }
            _ => {}
        }
        p += 1;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::delimiter::{Delimiter, Splitter};

    fn cells(line: &str) -> Option<Vec<String>> {
        let mut out = vec![];
        let n = read(line, 0, line.len(), &mut Keys::default(), |c| {
            out.push(match c {
                Cell::Text(t) => crate::delimiter::clean_cell(t.into()).into_owned(),
                Cell::Made(s) => crate::delimiter::clean_cell(s.into()).into_owned(),
                Cell::Word(w) => w.to_string(),
            })
        })?;
        assert_eq!(n, out.len());
        Some(out)
    }

    #[test]
    fn values_as_they_are_shown() {
        let line = r#" {"a": "x, y", "b": true, "c": 2, "d": null, "e": -0, "f": 1.50, "g": 1.5, "h": "q\"\t", "i": [1,{"k":false}], "j": " pad "} "#;
        assert_eq!(cells(line).unwrap(), ["x, y", "True", "2", "None", "0", "1.5", "1.5", "q\"", r#"[1, {"k": false}]"#, "pad"]);
        assert_eq!(cells("{}").unwrap(), [""; 0]);
        assert_eq!(cells(r#"{"a":1e3,"b":0.00001,"c":"é"}"#).unwrap(), ["1000.0", "1e-05", "é"]);
        // what is inside is written as Python's json.dumps writes it
        let line = r#"{"a": {"k":"é\/\n","n":[1.50,-0,1e999,{}],"t":true}, "b": [ ], "c": "x\\y\/z", "d": "\u00e9"}"#;
        assert_eq!(cells(line).unwrap(), [r#"{"k": "\u00e9/\n", "n": [1.5, 0, Infinity, {}], "t": true}"#, "[]", r"x\y/z", "é"]);
    }

    #[test]
    fn what_is_left_to_the_general_way() {
        for line in [
            "", "[1, 2]", "3", r#"{"a": "#, r#"{"a": 1,}"#, r#"{"a": 01}"#, r#"{"a": 1} x"#, r#"{"a": 1, "a": 2}"#, r#"{"\u0061": 1}"#, r#"{"a": NaN}"#,
            r#"{"a": "b\x"}"#, "{\"a\": \"b\tc\"}", r#"{"a": tru}"#, r#"{a: 1}"#, r#"{"a": [1, 2}"#, r#"{"a": 1.}"#, r#"{"a": -}"#,
        ] {
            assert!(cells(line).is_none(), "{line}");
        }
    }

    /// The keys of the line before are no reason to pass a key that comes twice.
    #[test]
    fn a_key_twice_after_a_good_line() {
        let text = r#"{"a": 1, "b": 2}{"a": 1, "a": 2}{"b": 1, "a": 2}{"a": 1, "b": 2}"#;
        let mut keys = Keys::default();
        let mut n = |from, to| read(text, from, to, &mut keys, |_| {});
        assert_eq!([n(0, 16), n(16, 32), n(32, 48), n(48, 64)], [Some(2), None, Some(2), Some(2)]);
    }

    /// Lines put together at random from the pieces of JSON: each is read
    /// as the general way reads it, or left to it.
    #[test]
    fn the_same_cells_as_the_general_way() {
        let mut seed = 11u64;
        let mut roll = |n: usize| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((seed >> 33) as usize) % n
        };
        let values = [
            "1", "-0", "0", "12.5", "1.50", "0.1", "0.0001", "0.00001", "-3.25", "1e5", "1E-2", "123456789012345678901234567890", "1234567.890123456",
            "100.0", "9007199254740993.0", "0.30000000000000004", "1.0", "true", "false", "null", "\"\"", "\"text\"", "\" two words \"", "\"a\\nb\"", "\"\\u00e9\"",
            "\"é\"", "\"tab\\there\"", "[]", "{}", "[1, \"a\", null]", "{\"k\": [1.0, 2]}", "{\"k\":\"v\",\"k\":2}", "NaN", "-Infinity", "01", "1.", "tru", "\"open",
            "[1,", "'a'", "", "\"a\tb\"", "1 2", "\"\\ud83d\\ude00\"", "\"\\ud83d\"", "2.5e-7", "-1.0e+3", "0.5", "-0.0", "0e0", "17.25", "1e99999", "-1e-99999", "0.05", "0.000123",
        ];
        let keys = ["a", "b", "c", "id", "name", "a b", "", "é"];
        let general = Splitter::new(Delimiter::Json);
        // an object or a list inside, of the same pieces and of itself
        fn inner(roll: &mut dyn FnMut(usize) -> usize, values: &[&str], depth: usize) -> String {
            let pad = |roll: &mut dyn FnMut(usize) -> usize| ["", "", " ", "\t "][roll(4)];
            let strings = ["\"k\"", "\"a\"", "\"é\"", "\"q\\\"\\\\\\/\\n\\b\\f\\r\\t\"", "\"\\u00e9\"", "\"\u{7f}\u{1f600}\"", "\"\"", "\"a\\x\""];
            let object = roll(2) == 0;
            let mut out = String::from(if object { "{" } else { "[" });
            let n = roll(4);
            for i in 0..n {
                out.push_str(pad(roll));
                if object {
                    let key = if roll(10) == 0 { strings[roll(strings.len())].to_string() } else { format!("\"k{i}\"") };
                    out.push_str(&format!("{key}{}:{}", pad(roll), pad(roll)));
                }
                match roll(6) {
                    0 if depth < 4 => out.push_str(&inner(roll, values, depth + 1)),
                    1 => out.push_str(strings[roll(strings.len())]),
                    _ => out.push_str(values[roll(values.len())]),
                }
                out.push_str(pad(roll));
                if i + 1 < n || roll(30) == 0 {
                    out.push(',');
                }
            }
            out.push_str(if roll(40) == 0 { "" } else if object { "}" } else { "]" });
            out
        }
        let (mut read_here, mut left) = (0, 0);
        for _ in 0..60_000 {
            let n = roll(6);
            // most lines are written alike, as a source writes them
            let alike = roll(4) > 0;
            let pad = |roll: &mut dyn FnMut(usize) -> usize| if alike { "" } else { ["", "", " ", "  ", "\t"][roll(5)] };
            let mut line = format!("{}{{", pad(&mut roll));
            for i in 0..n {
                let key = if roll(12) == 0 { keys[roll(keys.len())].to_string() } else { keys[i].to_string() };
                let value = if roll(5) == 0 { inner(&mut roll, &values, 1) } else { values[roll(values.len())].to_string() };
                line.push_str(&format!("{}\"{key}\"{}:{}{value}{}", pad(&mut roll), pad(&mut roll), pad(&mut roll), pad(&mut roll)));
                if i + 1 < n || roll(40) == 0 {
                    line.push(',');
                }
            }
            line.push_str(["}", "}", "}", "} ", "", "}}", "} x"][roll(7)]);
            match cells(&line) {
                Some(here) => {
                    let want: Vec<String> = general.split(&line).unwrap_or_else(|| panic!("{line}")).into_iter().map(|c| c.into_owned()).collect();
                    assert_eq!(here, want, "{line}");
                    read_here += 1;
                }
                None => left += 1,
            }
        }
        assert!(read_here > 12_000 && left > 6000, "{read_here} read, {left} left");
    }

    /// A number with a point is given as written only when Python writes
    /// it so.
    #[test]
    fn numbers_as_python_writes_them() {
        let mut seed = 5u64;
        let mut roll = |n: u64| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) % n
        };
        let mut as_written = 0;
        for _ in 0..200_000 {
            let (digits, places) = (roll(9) as u32, roll(9) as usize);
            let int = roll(10u64.pow(digits + 1));
            let frac = roll(10u64.pow(places as u32 + 1));
            let t = format!("{}{int}.{frac:0places$}", if roll(4) == 0 { "-" } else { "" }, places = places + 1);
            if as_python_writes(t.as_bytes()) {
                assert_eq!(crate::pyfmt::py_json_number(&t), t);
                as_written += 1;
            }
        }
        assert!(as_written > 100_000, "{as_written}");
        for (t, as_it_is) in [("1e5", false), ("12345678901234.56", false), ("0.00012", true), ("0.000012", false), ("1.10", false), ("0.0", true), ("0.05", true)] {
            assert_eq!(as_python_writes(t.as_bytes()), as_it_is, "{t}");
            assert!(!as_it_is || crate::pyfmt::py_json_number(t) == t, "{t}");
        }
    }
}
