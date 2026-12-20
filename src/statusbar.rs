//! The status bar text (ui spec §2.6).

use std::sync::LazyLock;

use regex::Regex;

use crate::app::{App, SPINNER, commas};

static EMPTY_PAIR: LazyLock<fancy_regex::Regex> =
    LazyLock::new(|| fancy_regex::Regex::new(r"\[([^\]/]+)\]\s*\[/\1\]").unwrap());
static SPACES: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"  +").unwrap());
const SEP: &str = r"(?:\[[\w#/]+\])?\|(?:\[[\w#/]+\])?";
static SEP_RUN: LazyLock<Regex> = LazyLock::new(|| Regex::new(&format!(r"(\s*({SEP})\s*){{2,}}")).unwrap());
static SEP_ONE: LazyLock<Regex> = LazyLock::new(|| Regex::new(SEP).unwrap());
static SEP_LEAD: LazyLock<Regex> = LazyLock::new(|| Regex::new(&format!(r"^\s*{SEP}")).unwrap());
static SEP_TRAIL: LazyLock<Regex> = LazyLock::new(|| Regex::new(&format!(r"{SEP}\s*$")).unwrap());

/// Every `{var}` the format may use, with its text for this frame.
fn vars(app: &App) -> Vec<(String, String)> {
    let mut v: Vec<(String, String)> = vec![];
    let mut put = |k: &str, s: String| v.push((k.to_string(), s));
    for slot in crate::config::THEME_SLOTS {
        put(slot, app.theme.get(slot).to_string());
    }
    put("keymap", app.bindings.name.clone());
    put("theme", app.theme.name.clone());
    put("session", app.session.as_ref().map(|s| format!("[bold]Session[/bold]: {s} ")).unwrap_or_default());
    let Some(t) = app.cur_tab() else {
        for k in ["sort", "filter", "search", "position", "delimiter", "unique", "time_window", "skipped", "behind",
            "pipe", "tailing", "loading", "row", "rows", "col", "cols", "dropped", "memory", "paused"]
        {
            put(k, String::new());
        }
        return v;
    };
    let stream = &app.streams[t.stream];
    let (rows, cols) = (t.rows(), t.buf.as_ref().map_or(0, |b| b.visible().len()));
    let (row, col) = (if rows > 0 { t.row + 1 } else { 0 }, if cols > 0 { t.col + 1 } else { 0 });
    put("row", row.to_string());
    put("rows", rows.to_string());
    put("col", col.to_string());
    put("cols", cols.to_string());
    put("position", format!("[bold]Row[/bold]: {row}/{rows} [bold]Col[/bold]: {col}/{cols}"));
    let b = t.buf.as_ref();
    put(
        "sort",
        b.and_then(|b| b.sort.as_ref())
            .map(|(c, desc)| format!("[bold]Sort[/bold]: {} {}", esc(c), if *desc { "desc" } else { "asc" }))
            .unwrap_or_default(),
    );
    put(
        "filter",
        b.filter(|b| !b.filters.is_empty())
            .map(|b| {
                let parts: Vec<String> = b.filters.iter().map(|f| esc(&filter_text(f))).collect();
                format!("[bold]Filter[/bold]: {}", parts.join(", "))
            })
            .unwrap_or_default(),
    );
    put(
        "search",
        t.search
            .as_ref()
            .map(|s| {
                if t.loading.as_ref().is_some_and(|(r, _)| r == "Searching") {
                    return format!("[bold]Search[/bold]: '{}'", esc(&s.pattern));
                }
                let i = s.idx.map_or(0, |i| i + 1);
                format!("[bold]Search[/bold]: '{}' ({i} / {} matches)", esc(&s.pattern), commas(s.matches.len()))
            })
            .unwrap_or_default(),
    );
    put(
        "delimiter",
        t.parse.label().map(|d| format!("[bold]Delim[/bold]: {} ", esc(&d))).unwrap_or_default(),
    );
    put(
        "unique",
        b.filter(|b| b.grouped()).map(|b| format!("[bold]Unique[/bold]: {} ", esc(&b.unique.join(",")))).unwrap_or_default(),
    );
    put(
        "time_window",
        b.and_then(|b| b.window.as_ref())
            .map(|w| {
                let text = crate::actions::format_window(Some(w));
                match &w.column {
                    Some(c) => format!("[bold]Window[/bold]: {text} ({}) ", esc(c)),
                    None => format!("[bold]Window[/bold]: {text} "),
                }
            })
            .unwrap_or_default(),
    );
    let skipped = match t.skip {
        Some((table, _, count)) if b.is_some_and(|b| b.table == table) => count,
        Some(_) => 0,
        None => b.map_or(0, |b| stream.data.tables.get(b.table).map_or(0, |tb| tb.rejected.len())),
    };
    put("skipped", if skipped > 0 { format!("[bold]Skipped[/bold]: {} ", commas(skipped)) } else { String::new() });
    let behind = b.is_some_and(|b| b.seen < stream.data.tables.get(b.table).map_or(0, |tb| tb.rows()));
    put("behind", if behind { "[yellow]⚠[/yellow] ".into() } else { String::new() });
    // lines that are in no count on this screen are told of
    let gone = stream.data.lines.gone;
    let from = |from: crate::limit::LimitFrom, flag: &str| match from {
        crate::limit::LimitFrom::Setting => ", setting".to_string(),
        crate::limit::LimitFrom::Flag => format!(", {flag}"),
        crate::limit::LimitFrom::Command => String::new(),
    };
    // (the limit when nothing has gone yet, and beside the count when it has)
    let at = app.at_limit;
    let pause = at.holds();
    let lines = app.limit.map(|l| {
        (format!("{}{} lines", if pause { "" } else { "newest " }, commas(l.lines)), commas(l.lines), from(l.from, "--max-lines"))
    });
    let memory = app.memory_limit.map(|m| {
        let size = crate::memory::size(m.bytes);
        (format!("{size} of memory"), size, from(m.from, "--max-memory"))
    });
    // (the limits are on the inputs: nless's own feed has none)
    let limits: Vec<(String, String, String)> = lines.into_iter().chain(memory).filter(|_| !stream.own).collect();
    let said = |long: bool| limits.iter().map(|(l, s, f)| format!("{}{f}", if long { l } else { s })).collect::<Vec<_>>().join("; ");
    put(
        "dropped",
        match (gone, limits.is_empty()) {
            // (reading stops at the limit: the lines that went, went for
            // `:drop` or before it was said)
            // (for a moment: under a limit on the memory, until what
            // fits has been the same for a second)
            (_, false) if app.full && at == crate::limit::AtLimit::Close => {
                format!("[bold]Full[/bold]: closing the input (limit {}) ", said(false))
            }
            (0, false) if app.full => format!("[bold]Full[/bold]: reading waits (limit {}) ", said(false)),
            (0, false) if !stream.done && at == crate::limit::AtLimit::Close => format!("[bold]Limit[/bold]: the input is closed at {} ", said(true)),
            (n, false) if app.full => {
                format!("[bold]Full[/bold]: reading waits (limit {}) [bold]Dropped[/bold]: {} oldest lines ", said(false), commas(n))
            }
            (0, false) if !stream.done && pause => format!("[bold]Limit[/bold]: reading pauses at {} ", said(true)),
            (0, false) if !stream.done => format!("[bold]Limit[/bold]: {} ", said(true)),
            (0, _) => String::new(),
            (n, false) if pause => format!("[bold]Dropped[/bold]: {} oldest lines ", commas(n)),
            (n, false) => format!("[bold]Dropped[/bold]: {} oldest lines (limit {}) ", commas(n), said(false)),
            (n, true) => format!("[bold]Dropped[/bold]: {} oldest lines ", commas(n)),
        },
    );
    put(
        "memory",
        match (app.memory.level, app.memory.last) {
            (crate::memory::Level::Fine, _) | (_, None) => String::new(),
            (level, Some(s)) => {
                let color = if level >= crate::memory::Level::Critical { "red" } else { "yellow" };
                format!(
                    "[bold][{color}]Memory[/{color}][/bold]: {} held, {} left ",
                    crate::memory::size(s.used),
                    crate::memory::size(s.left)
                )
            }
        },
    );
    // an input that nless closed did not end by itself: there may have
    // been more to read, and lines read past a limit are in no count
    let closed = app.streams[app.input_stream(t.stream)].closed.map_or(String::new(), |c| {
        let why = if c.at_limit { format!(" at the limit ({})", said(false)) } else { " (:disconnect)".to_string() };
        let past = if c.past > 0 { format!(", {} lines read after it not kept", commas(c.past)) } else { String::new() };
        format!("[bold]{}[/bold]{why}{past} ", if c.files { "Not followed" } else { "Disconnected" })
    });
    put("paused", if app.is_paused() { format!("{closed}[bold]Paused[/bold] (:resume) ") } else { closed });
    put(
        "pipe",
        if app.pipe_out {
            let info = if rows > 0 { format!(" ({} rows)", commas(rows)) } else { String::new() };
            format!("[bold]⇥ Pipe{info}[/bold] · Q to send ")
        } else {
            String::new()
        },
    );
    put(
        "tailing",
        if t.tailing { "| [bold][status_tailing]Tailing (`t` to stop)[/][/bold]".into() } else { String::new() },
    );
    let loading = if let Some((reason, _)) = &t.loading {
        let frame = SPINNER[(app.frame as usize / 2) % SPINNER.len()];
        let pending = stream.data.lines.len().saturating_sub(rows);
        if pending > 0 {
            format!("| [bold][status_loading]{frame} {} ({} buffered)[/][/bold] ", esc(reason), commas(pending))
        } else {
            format!("| [bold][status_loading]{frame} {}[/][/bold] ", esc(reason))
        }
    } else if let Some(msg) = t.flash_text() {
        format!("| [green]✔[/green] [status_loading]{}[/] ", esc(msg))
    } else {
        String::new()
    };
    put("loading", loading);
    v
}

fn esc(s: &str) -> String {
    crate::markup::escape(s)
}

/// `str.format(**vars)`: `{name}`, `{name:spec}`, `{{` and `}}`.  None
/// where Python raises (an unknown name, a stray brace, a bad spec).
fn fill(fmt: &str, vars: &[(String, String)]) -> Option<String> {
    let mut out = String::with_capacity(fmt.len() + 64);
    let mut it = fmt.chars().peekable();
    while let Some(c) = it.next() {
        match c {
            '{' if it.peek() == Some(&'{') => {
                it.next();
                out.push('{');
            }
            '}' if it.peek() == Some(&'}') => {
                it.next();
                out.push('}');
            }
            '}' => return None,
            '{' => {
                let mut field = String::new();
                loop {
                    match it.next()? {
                        '}' => break,
                        '{' => return None,
                        ch => field.push(ch),
                    }
                }
                let (name, spec) = match field.split_once(':') {
                    Some((n, sp)) => (n, Some(sp)),
                    None => (field.as_str(), None),
                };
                let (name, conv) = match name.split_once('!') {
                    Some((n, cv)) => (n, Some(cv)),
                    None => (name, None),
                };
                let value = &vars.iter().find(|(k, _)| k == name)?.1;
                let value = match conv {
                    None | Some("s") => value.clone(),
                    Some("r") | Some("a") => crate::batch::py_repr(value),
                    _ => return None,
                };
                out.push_str(&format_spec(&value, spec.unwrap_or(""))?);
            }
            ch => out.push(ch),
        }
    }
    Some(out)
}

/// A string's format spec: `[[fill]align][width][.precision][s]`.
fn format_spec(v: &str, spec: &str) -> Option<String> {
    if spec.is_empty() {
        return Some(v.to_string());
    }
    let chars: Vec<char> = spec.chars().collect();
    let mut i = 0;
    let (mut fill, mut align) = (' ', '<');
    let is_align = |c: char| matches!(c, '<' | '>' | '^');
    if chars.len() >= 2 && is_align(chars[1]) {
        fill = chars[0];
        align = chars[1];
        i = 2;
    } else if !chars.is_empty() && is_align(chars[0]) {
        align = chars[0];
        i = 1;
    }
    let mut width = String::new();
    while i < chars.len() && chars[i].is_ascii_digit() {
        width.push(chars[i]);
        i += 1;
    }
    let mut precision = None;
    if i < chars.len() && chars[i] == '.' {
        i += 1;
        let mut p = String::new();
        while i < chars.len() && chars[i].is_ascii_digit() {
            p.push(chars[i]);
            i += 1;
        }
        precision = Some(p.parse::<usize>().ok()?);
    }
    if i < chars.len() && chars[i] == 's' {
        i += 1;
    }
    if i != chars.len() {
        return None;
    }
    let v: String = match precision {
        Some(p) => v.chars().take(p).collect(),
        None => v.to_string(),
    };
    let width: usize = if width.is_empty() { 0 } else { width.parse().ok()? };
    let n = v.chars().count();
    if n >= width {
        return Some(v);
    }
    let pad = width - n;
    let f = |k: usize| fill.to_string().repeat(k);
    Some(match align {
        '>' => format!("{}{v}", f(pad)),
        '^' => format!("{}{v}{}", f(pad / 2), f(pad - pad / 2)),
        _ => format!("{v}{}", f(pad)),
    })
}

/// The status bar's filter text: `col='text'`, `any='text'`, `where …`.
fn filter_text(f: &crate::buffer::Filter) -> String {
    if let Some(e) = &f.expr {
        return format!("where {}", e.source);
    }
    let p = f.pattern.as_ref().map(|p| p.as_str().trim_start_matches("(?i)").to_string()).unwrap_or_default();
    format!("{}{}='{p}'", if f.exclude { "!" } else { "" }, f.column.as_deref().unwrap_or("any"))
}

pub fn post_process(s: &str) -> String {
    let mut s = s.to_string();
    loop {
        let n = EMPTY_PAIR.replace_all(&s, "").into_owned();
        if n == s {
            break;
        }
        s = n;
    }
    let s = SPACES.replace_all(&s, " ");
    // Python keeps the run's first separator (re.search over the match)
    let s = SEP_RUN.replace_all(&s, |c: &regex::Captures| format!(" {} ", SEP_ONE.find(&c[0]).map_or("", |m| m.as_str())));
    let s = SEP_LEAD.replace(&s, "");
    let s = SEP_TRAIL.replace(&s, "");
    crate::pyfmt::py_strip(&s).to_string()
}

/// `string.Formatter().parse`'s field names, or its error.
fn format_fields(fmt: &str) -> Result<Vec<String>, String> {
    let cs: Vec<char> = fmt.chars().collect();
    let mut out = vec![];
    let mut i = 0;
    while i < cs.len() {
        match cs[i] {
            '{' if cs.get(i + 1) == Some(&'{') => i += 2,
            '}' if cs.get(i + 1) == Some(&'}') => i += 2,
            '}' => return Err("Single '}' encountered in format string".into()),
            '{' => {
                if i + 1 == cs.len() {
                    return Err("Single '{' encountered in format string".into());
                }
                let mut depth = 1;
                let mut j = i + 1;
                while j < cs.len() {
                    match cs[j] {
                        '{' => depth += 1,
                        '}' => {
                            depth -= 1;
                            if depth == 0 {
                                break;
                            }
                        }
                        _ => {}
                    }
                    j += 1;
                }
                if j >= cs.len() {
                    return Err("expected '}' before end of string".into());
                }
                let field: String = cs[i + 1..j].iter().collect();
                let end = field.find([':', '!']).unwrap_or(field.len());
                if field[end..].starts_with('!') {
                    let rest = &field[end + 1..];
                    if rest.is_empty() {
                        return Err("end of string while looking for conversion specifier".into());
                    }
                    let mut rc = rest.chars();
                    rc.next();
                    if rc.next().is_some_and(|c| c != ':') {
                        return Err("expected ':' after conversion specifier".into());
                    }
                }
                out.push(field[..end].to_string());
                i = j + 1;
            }
            _ => i += 1,
        }
    }
    Ok(out)
}

/// Rich's `MarkupError` for `markup`, if it has one: a closing tag with
/// nothing open to close.
fn markup_error(markup: &str) -> Option<String> {
    static TAG: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(\\*)\[([a-z#/@][^\[]*?)\]").unwrap());
    let mut stack: Vec<String> = vec![];
    for c in TAG.captures_iter(markup) {
        if c[1].len() % 2 == 1 {
            continue;
        }
        let m = c.get(0).unwrap();
        let pos = markup[..m.start() + c[1].len()].chars().count();
        let tag = c[2].trim();
        if let Some(name) = tag.strip_prefix('/') {
            let name = name.trim();
            if name.is_empty() {
                if stack.pop().is_none() {
                    return Some(format!("closing tag '[/]' at position {pos} has nothing to close"));
                }
            } else {
                let norm = name.to_lowercase();
                match stack.iter().rposition(|s| *s == norm) {
                    Some(p) => {
                        stack.remove(p);
                    }
                    None => return Some(format!("closing tag '[/{name}]' at position {pos} doesn't match any open tag")),
                }
            }
        } else {
            stack.push(tag.split('=').next().unwrap_or(tag).trim().to_lowercase());
        }
    }
    None
}

/// `status_format_error`: why `fmt` can't be the status format, or None.
pub fn status_format_error(app: &App, fmt: &str) -> Option<String> {
    if fmt.trim().is_empty() {
        return Some("The status format can't be empty".into());
    }
    let fields = match format_fields(fmt) {
        Ok(f) => f,
        Err(e) => return Some(format!("Invalid status format: {e}")),
    };
    let v = vars(app);
    let mut unknown: Vec<&String> = fields.iter().filter(|f| !v.iter().any(|(k, _)| k == *f)).collect();
    unknown.sort();
    unknown.dedup();
    if !unknown.is_empty() {
        return Some(format!(
            "Unknown status variable: {}",
            unknown.iter().map(|f| format!("{{{f}}}")).collect::<Vec<_>>().join(", ")
        ));
    }
    let text = fill(fmt, &v)?;
    markup_error(&post_process(&text)).map(|e| format!("Invalid markup in status format: {e}"))
}

/// What must not go unseen: lines that were dropped, memory that is short,
/// reading that is paused.  A format that does not name one of them (every
/// format saved before they were there) has it at its end while there is
/// something to say.
const ALERTS: [&str; 3] = ["dropped", "memory", "paused"];

fn with_alerts(fmt: &str, v: &[(String, String)]) -> String {
    let named = format_fields(fmt).unwrap_or_default();
    let mut out = fmt.to_string();
    for k in ALERTS {
        let said = v.iter().any(|(name, text)| name == k && !text.is_empty());
        if said && !named.iter().any(|n| n == k) {
            out.push_str(&format!(" [{{muted}}]|[/{{muted}}] [{{cursor_fg}}]{{{k}}}[/{{cursor_fg}}]"));
        }
    }
    out
}

pub fn build(app: &App) -> String {
    if app.prof_panel() {
        // (the bars have no row or column to be at)
        let m = app.theme.get("muted");
        return format!("[bold]prof[/bold] a reading a second [{m}]|[/{m}] `:prof table` shows the readings as rows [{m}]|[/{m}] `q` closes ");
    }
    let v = vars(app);
    let text = fill(&with_alerts(&app.config.status_format, &v), &v)
        .unwrap_or_else(|| fill(&with_alerts(crate::config::DEFAULT_STATUS_FORMAT, &v), &v).unwrap_or_default());
    // `[status_tailing]` style tags name theme slots
    let text = text.replace("[status_tailing]", &format!("[{}]", app.theme.get("status_tailing")));
    let text = text.replace("[status_loading]", &format!("[{}]", app.theme.get("status_loading")));
    post_process(&text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_must_be_seen_is_added_to_a_format_that_does_not_name_it() {
        let v: Vec<(String, String)> = [("rows", "5"), ("dropped", "Dropped: 3 oldest lines "), ("memory", ""), ("paused", "Paused ")]
            .map(|(k, s)| (k.to_string(), s.to_string()))
            .into();
        let f = with_alerts("{rows}", &v);
        assert!(f.starts_with("{rows} ") && f.contains("{dropped}") && f.contains("{paused}") && !f.contains("{memory}"), "{f}");
        // a format that places them is left as it is
        assert_eq!(with_alerts("{paused} {rows} {dropped:>30}", &v), "{paused} {rows} {dropped:>30}");
        // and so is every format while there is nothing to say
        assert_eq!(with_alerts("{rows}", &v[..1]), "{rows}");
    }

    #[test]
    fn formats_like_python() {
        let v = vec![("rows".to_string(), "42".to_string())];
        assert_eq!(fill("{{x}} {rows:>5}|{rows:*^6}|{rows:.1}", &v).unwrap(), "{x}    42|**42**|4");
        assert!(fill("{nope}", &v).is_none());
        assert!(fill("{rows", &v).is_none());
        assert!(fill("rows}", &v).is_none());
    }

    #[test]
    fn format_errors_like_python() {
        assert_eq!(format_fields("a}").unwrap_err(), "Single '}' encountered in format string");
        assert_eq!(format_fields("a{").unwrap_err(), "Single '{' encountered in format string");
        assert_eq!(format_fields("{ab").unwrap_err(), "expected '}' before end of string");
        assert_eq!(format_fields("{a:>3} {{x}} {b!r}").unwrap(), vec!["a", "b"]);
        assert!(markup_error("[red]x[/red]").is_none());
        assert_eq!(markup_error("x [/red]").unwrap(), "closing tag '[/red]' at position 2 doesn't match any open tag");
        assert_eq!(markup_error("[/]").unwrap(), "closing tag '[/]' at position 0 has nothing to close");
    }

    #[test]
    fn collapses_separators() {
        let s = "[white][/white] [grey]|[/grey] [white]x[/white] [grey]|[/grey]  [grey]|[/grey] [white]y[/white] [grey]|[/grey]";
        assert_eq!(post_process(s), "[white]x[/white] [grey]|[/grey] [white]y[/white]");
    }
}
