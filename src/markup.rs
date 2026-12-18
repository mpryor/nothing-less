//! Rich console markup (`[bold #ff0000 on blue]text[/]`) to ratatui spans,
//! and Python's `str.format` for the status-bar template.

use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};

/// A Rich colour name or `#rrggbb` / `rgb(r,g,b)` / `color(n)`.
pub fn parse_color(s: &str) -> Option<Color> {
    let s = s.trim().to_ascii_lowercase();
    if let Some(h) = s.strip_prefix('#') {
        if h.len() == 6 {
            let v = u32::from_str_radix(h, 16).ok()?;
            return Some(Color::Rgb((v >> 16) as u8, (v >> 8) as u8, v as u8));
        }
        if h.len() == 3 {
            let d: Vec<u8> = h.chars().filter_map(|c| c.to_digit(16)).map(|d| (d * 17) as u8).collect();
            return (d.len() == 3).then(|| Color::Rgb(d[0], d[1], d[2]));
        }
        return None;
    }
    if let Some(r) = s.strip_prefix("rgb(").and_then(|r| r.strip_suffix(')')) {
        let p: Vec<u8> = r.split(',').filter_map(|x| x.trim().parse().ok()).collect();
        return (p.len() == 3).then(|| Color::Rgb(p[0], p[1], p[2]));
    }
    if let Some(n) = s.strip_prefix("color(").and_then(|r| r.strip_suffix(')')) {
        return n.trim().parse().ok().map(Color::Indexed);
    }
    Some(match s.as_str() {
        "default" => Color::Reset,
        // Textual's markup reads these as web colors, not the terminal's ANSI ones
        "black" => Color::Rgb(0, 0, 0),
        "red" => Color::Rgb(255, 0, 0),
        "green" => Color::Rgb(0, 128, 0),
        "yellow" => Color::Rgb(255, 255, 0),
        "blue" => Color::Rgb(0, 0, 255),
        "magenta" => Color::Rgb(255, 0, 255),
        "cyan" => Color::Rgb(0, 255, 255),
        "white" => Color::Rgb(255, 255, 255),
        "grey" | "gray" => Color::Rgb(128, 128, 128),
        "bright_black" => Color::DarkGray,
        "bright_red" => Color::LightRed,
        "bright_green" => Color::LightGreen,
        "bright_yellow" => Color::LightYellow,
        "bright_blue" => Color::LightBlue,
        "bright_magenta" => Color::LightMagenta,
        "bright_cyan" => Color::LightCyan,
        "bright_white" => Color::White,
        "orange" => Color::Rgb(255, 165, 0),
        "orange1" => Color::Rgb(255, 175, 0),
        "purple" => Color::Rgb(128, 0, 128),
        _ => return None,
    })
}

/// A Rich style string: words like `bold`, `not italic`, colours, `on <bg>`.
/// None when it is not a style (Rich then shows the tag as text).
pub fn parse_style(s: &str) -> Option<Style> {
    let mut st = Style::default();
    let words: Vec<&str> = s.split_whitespace().collect();
    if words.is_empty() {
        return None;
    }
    let mut i = 0;
    while i < words.len() {
        let w = words[i].to_ascii_lowercase();
        let m = match w.as_str() {
            "bold" | "b" => Some(Modifier::BOLD),
            "dim" | "d" => Some(Modifier::DIM),
            "italic" | "i" => Some(Modifier::ITALIC),
            "underline" | "u" => Some(Modifier::UNDERLINED),
            "reverse" | "r" => Some(Modifier::REVERSED),
            "strike" | "s" => Some(Modifier::CROSSED_OUT),
            "blink" => Some(Modifier::SLOW_BLINK),
            _ => None,
        };
        if let Some(m) = m {
            st = st.add_modifier(m);
        } else if w == "not" && i + 1 < words.len() {
            i += 1;
            if let Some(Some(m)) = parse_style(words[i]).map(|s| Some(s.add_modifier)) {
                st = st.remove_modifier(m);
            }
        } else if w == "on" && i + 1 < words.len() {
            i += 1;
            st = st.bg(parse_color(words[i])?);
        } else {
            st = st.fg(parse_color(&w)?);
        }
        i += 1;
    }
    Some(st)
}

/// Render markup to one line of spans over `base`.  `[/]` closes the most
/// recent tag; `[/x]` closes the last tag named x; `\[` is a literal `[`.
pub fn to_line(markup: &str, base: Style) -> Line<'static> {
    let mut spans: Vec<Span<'static>> = vec![];
    let mut stack: Vec<(String, Style)> = vec![];
    let mut text = String::new();
    let cur = |stack: &Vec<(String, Style)>| stack.iter().fold(base, |a, (_, s)| a.patch(*s));
    let flush = |text: &mut String, spans: &mut Vec<Span<'static>>, st: Style| {
        if !text.is_empty() {
            spans.push(Span::styled(std::mem::take(text), st));
        }
    };
    let b = markup.as_bytes();
    let mut i = 0;
    while i < markup.len() {
        let c = markup[i..].chars().next().unwrap();
        if c == '\\' && b.get(i + 1) == Some(&b'[') {
            text.push('[');
            i += 2;
            continue;
        }
        if c == '[' {
            if let Some(end) = markup[i + 1..].find(']') {
                let tag = &markup[i + 1..i + 1 + end];
                if let Some(name) = tag.strip_prefix('/') {
                    let st = cur(&stack);
                    flush(&mut text, &mut spans, st);
                    if name.is_empty() {
                        stack.pop();
                    } else if let Some(p) = stack.iter().rposition(|(n, _)| n == name) {
                        stack.remove(p);
                    }
                    i += end + 2;
                    continue;
                }
                if let Some(s) = parse_style(tag) {
                    let st = cur(&stack);
                    flush(&mut text, &mut spans, st);
                    stack.push((tag.to_string(), s));
                    i += end + 2;
                    continue;
                }
            }
        }
        text.push(c);
        i += c.len_utf8();
    }
    let st = cur(&stack);
    flush(&mut text, &mut spans, st);
    Line::from(spans)
}

/// `rich.markup.escape`: text shown as-is inside markup.
pub fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let b = text.as_bytes();
    for (i, ch) in text.char_indices() {
        if ch == '[' {
            // only `[` that could open a tag: `[` followed by a letter, `/`, `@` or `#`
            let next = b.get(i + 1).copied().unwrap_or(b' ');
            if next.is_ascii_alphabetic() || matches!(next, b'/' | b'@' | b'#') {
                out.push('\\');
            }
        }
        out.push(ch);
    }
    out
}

/// The text of markup with the tags taken out.
pub fn plain(markup: &str) -> String {
    to_line(markup, Style::default()).spans.iter().map(|s| s.content.as_ref()).collect()
}

/// A value for `py_format`.
#[derive(Clone, Debug)]
pub enum Arg {
    Str(String),
    Int(i64),
}

/// Python's `template.format(**vars)` for `{name}` and `{name:spec}`
/// (fill, align, sign, width, `,`, precision). Err on any unknown name or
/// bad spec, so the caller can use the default template.
pub fn py_format(template: &str, get: &dyn Fn(&str) -> Option<Arg>) -> Result<String, String> {
    let mut out = String::new();
    let mut it = template.char_indices().peekable();
    while let Some((i, c)) = it.next() {
        match c {
            '{' if matches!(it.peek(), Some((_, '{'))) => {
                it.next();
                out.push('{');
            }
            '}' if matches!(it.peek(), Some((_, '}'))) => {
                it.next();
                out.push('}');
            }
            '}' => return Err("Single '}' encountered in format string".into()),
            '{' => {
                let rest = &template[i + 1..];
                let end = rest.find('}').ok_or("expected '}' before end of string")?;
                let field = &rest[..end];
                for _ in 0..field.chars().count() + 1 {
                    it.next();
                }
                let (name, spec) = field.split_once(':').unwrap_or((field, ""));
                if name.is_empty() || name.chars().all(|c| c.is_ascii_digit()) {
                    return Err("positional fields are not allowed".into());
                }
                let v = get(name).ok_or_else(|| format!("KeyError: {name:?}"))?;
                out.push_str(&apply_spec(&v, spec)?);
            }
            c => out.push(c),
        }
    }
    Ok(out)
}

fn apply_spec(v: &Arg, spec: &str) -> Result<String, String> {
    let chars: Vec<char> = spec.chars().collect();
    let mut i = 0;
    let (mut fill, mut align) = (' ', None);
    let is_align = |c: char| matches!(c, '<' | '>' | '^' | '=');
    if chars.len() >= 2 && is_align(chars[1]) {
        fill = chars[0];
        align = Some(chars[1]);
        i = 2;
    } else if !chars.is_empty() && is_align(chars[0]) {
        align = Some(chars[0]);
        i = 1;
    }
    let mut sign = '-';
    if i < chars.len() && matches!(chars[i], '+' | '-' | ' ') {
        sign = chars[i];
        i += 1;
    }
    if i < chars.len() && chars[i] == '0' {
        if align.is_none() {
            fill = '0';
            align = Some('=');
        }
        i += 1;
    }
    let mut width = 0usize;
    while i < chars.len() && chars[i].is_ascii_digit() {
        width = width * 10 + chars[i].to_digit(10).unwrap() as usize;
        i += 1;
    }
    let mut comma = false;
    if i < chars.len() && (chars[i] == ',' || chars[i] == '_') {
        comma = true;
        i += 1;
    }
    let mut prec = None;
    if i < chars.len() && chars[i] == '.' {
        i += 1;
        let mut p = 0;
        while i < chars.len() && chars[i].is_ascii_digit() {
            p = p * 10 + chars[i].to_digit(10).unwrap() as usize;
            i += 1;
        }
        prec = Some(p);
    }
    let ty = chars.get(i).copied();
    if i + usize::from(ty.is_some()) != chars.len() {
        return Err(format!("Invalid format specifier '{spec}'"));
    }
    let (body, default_align, sign_str) = match v {
        Arg::Str(s) => {
            if !matches!(ty, None | Some('s')) || comma || sign != '-' {
                return Err(format!("Unknown format code for object of type 'str'"));
            }
            let s = match prec {
                Some(p) => s.chars().take(p).collect(),
                None => s.clone(),
            };
            (s, '<', String::new())
        }
        Arg::Int(n) => {
            if !matches!(ty, None | Some('d')) || prec.is_some() {
                return Err("Unknown format code for object of type 'int'".into());
            }
            let digits = n.unsigned_abs().to_string();
            let digits = if comma { group(&digits) } else { digits };
            let s = if *n < 0 {
                "-".to_string()
            } else {
                match sign {
                    '+' => "+".into(),
                    ' ' => " ".into(),
                    _ => String::new(),
                }
            };
            (digits, '>', s)
        }
    };
    let len = body.chars().count() + sign_str.chars().count();
    let pad = width.saturating_sub(len);
    let f = |n: usize| fill.to_string().repeat(n);
    Ok(match align.unwrap_or(default_align) {
        '<' => format!("{sign_str}{body}{}", f(pad)),
        '^' => format!("{}{sign_str}{body}{}", f(pad / 2), f(pad - pad / 2)),
        '=' => format!("{sign_str}{}{body}", f(pad)),
        _ => format!("{}{sign_str}{body}", f(pad)),
    })
}

/// `f"{n:,}"`
pub fn group(digits: &str) -> String {
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i) % 3 == 0 {
            out.push(',');
        }
        out.push(c);
    }
    out
}

pub fn commas(n: usize) -> String {
    group(&n.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn markup() {
        let l = to_line("a [bold #ff0000]b[/bold #ff0000] [green]c[/]\\[d]", Style::default());
        let t: Vec<&str> = l.spans.iter().map(|s| s.content.as_ref()).collect();
        assert_eq!(t, ["a ", "b", " ", "c", "[d]"]);
        assert_eq!(l.spans[1].style.fg, Some(Color::Rgb(255, 0, 0)));
        assert!(l.spans[1].style.add_modifier.contains(Modifier::BOLD));
        assert_eq!(l.spans[3].style.fg, Some(Color::Rgb(0, 128, 0)));
        assert_eq!(plain("[not a style]x"), "[not a style]x");
    }

    #[test]
    fn format() {
        let get = |n: &str| match n {
            "a" => Some(Arg::Str("hi".into())),
            "n" => Some(Arg::Int(1234567)),
            _ => None,
        };
        assert_eq!(py_format("{a}|{a:>5}|{a:*^6}|{n:,}|{n:>12,}|{{x}}", &get).unwrap(), "hi|   hi|**hi**|1,234,567|   1,234,567|{x}");
        assert!(py_format("{zz}", &get).is_err());
        assert!(py_format("{}", &get).is_err());
        assert!(py_format("{a:d}", &get).is_err());
    }
}
