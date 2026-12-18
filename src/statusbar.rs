//! The status bar text (ui spec §2.6).

use std::sync::LazyLock;

use regex::Regex;

use crate::app::{App, SPINNER, commas};

static EMPTY_PAIR: LazyLock<fancy_regex::Regex> =
    LazyLock::new(|| fancy_regex::Regex::new(r"\[([^\]/]+)\]\s*\[/\1\]").unwrap());
static SPACES: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"  +").unwrap());
const SEP: &str = r"(?:\[[\w#/]+\])?\|(?:\[[\w#/]+\])?";
static SEP_RUN: LazyLock<Regex> = LazyLock::new(|| Regex::new(&format!(r"(\s*({SEP})\s*){{2,}}")).unwrap());
static SEP_LEAD: LazyLock<Regex> = LazyLock::new(|| Regex::new(&format!(r"^\s*{SEP}")).unwrap());
static SEP_TRAIL: LazyLock<Regex> = LazyLock::new(|| Regex::new(&format!(r"{SEP}\s*$")).unwrap());
static VAR: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\{(\w+)\}").unwrap());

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
            "pipe", "tailing", "loading", "row", "rows", "col", "cols"]
        {
            put(k, String::new());
        }
        return v;
    };
    let stream = &app.streams[t.stream];
    let (rows, cols) = (t.rows(), t.buf.as_ref().map_or(0, |b| b.visible().len()));
    let (row, col) = (if rows > 0 { t.row + 1 } else { 0 }, if cols > 0 { t.col + 1 } else { 0 });
    put("row", commas(row));
    put("rows", commas(rows));
    put("col", col.to_string());
    put("cols", cols.to_string());
    put("position", format!("[bold]Row[/bold]: {}/{} [bold]Col[/bold]: {col}/{cols}", commas(row), commas(rows)));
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
                let parts: Vec<String> = b.filters.iter().map(|f| esc(&crate::actions::filter_label(f))).collect();
                format!("[bold]Filter[/bold]: {}", parts.join(", "))
            })
            .unwrap_or_default(),
    );
    put(
        "search",
        t.search
            .as_ref()
            .map(|s| {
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
                let col = w.column.clone().unwrap_or_else(|| "arrival".into());
                format!("[bold]Window[/bold]: {} ({}) ", crate::actions::format_window(Some(w)), esc(&col))
            })
            .unwrap_or_default(),
    );
    let skipped = b.map_or(0, |b| stream.data.tables.get(b.table).map_or(0, |tb| tb.rejected.len()));
    put("skipped", if skipped > 0 { format!("[bold]Skipped[/bold]: {} ", commas(skipped)) } else { String::new() });
    let behind = b.is_some_and(|b| b.seen < stream.data.tables.get(b.table).map_or(0, |tb| tb.rows()));
    put("behind", if behind { "[yellow]⚠[/yellow] ".into() } else { String::new() });
    put(
        "pipe",
        if app.pipe_out { format!("[bold]⇥ Pipe ({} rows)[/bold] · Q to send ", commas(rows)) } else { String::new() },
    );
    put(
        "tailing",
        if t.tailing { "| [bold][status_tailing]Tailing (`t` to stop)[/][/bold]".into() } else { String::new() },
    );
    let loading = if let Some((reason, _)) = &t.loading {
        let frame = SPINNER[(app.frame as usize / 2) % SPINNER.len()];
        let buffered = stream.data.lines.len().saturating_sub(b.map_or(0, |b| b.seen));
        format!("| [bold][status_loading]{frame} {} ({} buffered)[/][/bold] ", esc(reason), commas(buffered))
    } else if let Some((msg, _)) = &t.flash {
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

fn fill(fmt: &str, vars: &[(String, String)]) -> Option<String> {
    let mut missing = false;
    let out = VAR.replace_all(fmt, |c: &regex::Captures| match vars.iter().find(|(k, _)| k == &c[1]) {
        Some((_, v)) => v.clone(),
        None => {
            missing = true;
            String::new()
        }
    });
    (!missing).then(|| out.into_owned())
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
    let s = SEP_RUN.replace_all(&s, |c: &regex::Captures| format!(" {} ", &c[2]));
    let s = SEP_LEAD.replace(&s, "");
    let s = SEP_TRAIL.replace(&s, "");
    crate::pyfmt::py_strip(&s).to_string()
}

pub fn build(app: &App) -> String {
    let v = vars(app);
    let text = fill(&app.config.status_format, &v)
        .unwrap_or_else(|| fill(crate::config::DEFAULT_STATUS_FORMAT, &v).unwrap_or_default());
    // `[status_tailing]` style tags name theme slots
    let text = text.replace("[status_tailing]", &format!("[{}]", app.theme.get("status_tailing")));
    let text = text.replace("[status_loading]", &format!("[{}]", app.theme.get("status_loading")));
    post_process(&text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collapses_separators() {
        let s = "[white][/white] [grey]|[/grey] [white]x[/white] [grey]|[/grey]  [grey]|[/grey] [white]y[/white] [grey]|[/grey]";
        assert_eq!(post_process(s), "[white]x[/white] [grey]|[/grey] [white]y[/white]");
    }
}
