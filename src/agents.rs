//! The agents that work in this session (`--listen`): each has a group of
//! its own, named after it, for the views it makes, and a log of all it
//! asked for.  The log is a buffer like any other, on lines that nless
//! writes itself, so it can be searched, filtered and written out.

use serde_json::{Map, Value as J};

use crate::app::{App, Severity};
use crate::control::AGENT_TAB_PREFIX;

pub const LOG: &str = "log";
const HEADER: &str = "time,action,group,tab,detail,result";
const MAX_NAME: usize = 40;

pub struct Agent {
    pub name: String,
    /// The lines of its log.  They stay when its tabs are closed.
    pub stream: usize,
    /// Its group has been opened once.
    opened: bool,
}

/// The name an agent gave, as one short line; "agent" for none.
pub fn clean_name(name: Option<&str>) -> String {
    let line = one_line(name.unwrap_or(""));
    let line = line.trim_start_matches(|c: char| c == ' ' || AGENT_TAB_PREFIX.contains(c));
    let short: String = line.chars().take(MAX_NAME).collect();
    if short.trim().is_empty() { "agent".into() } else { short.trim_end().to_string() }
}

fn one_line(s: &str) -> String {
    s.split(|c: char| c.is_whitespace() || c.is_control()).filter(|w| !w.is_empty()).collect::<Vec<_>>().join(" ")
}

fn csv_cell(s: &str) -> String {
    let s = one_line(s);
    if s.contains([',', '"']) { format!("\"{}\"", s.replace('"', "\"\"")) } else { s }
}

impl App {
    /// The agent of that name, met now or before.
    pub fn agent(&mut self, name: &str) -> usize {
        if let Some(i) = self.agents.iter().position(|a| a.name == name) {
            return i;
        }
        let stream = self.own_stream(LOG, HEADER);
        self.agents.push(Agent { name: name.to_string(), stream, opened: false });
        self.agents.len() - 1
    }

    /// The group of agent `ai`, where it is open.
    pub fn agent_group(&self, ai: usize) -> Option<usize> {
        self.groups.iter().position(|g| g.stream == self.agents[ai].stream)
    }

    /// The group of agent `ai`, opened behind what the user looks at.
    pub fn open_agent_group(&mut self, ai: usize) -> usize {
        if let Some(gi) = self.agent_group(ai) {
            return gi;
        }
        let at = self.cur_group;
        let name = format!("{AGENT_TAB_PREFIX}{}", self.agents[ai].name);
        self.add_group(name, self.agents[ai].stream, false);
        let gi = std::mem::replace(&mut self.cur_group, at);
        self.agents[ai].opened = true;
        self.log_tab(gi, 0);
        self.dirty = true;
        gi
    }

    /// Open its group at its first request.  One the user has closed
    /// stays closed until there is a view to put in it.
    pub fn meet_agent(&mut self, ai: usize) {
        if !self.agents[ai].opened {
            self.open_agent_group(ai);
        }
    }

    fn log_tab(&mut self, gi: usize, ti: usize) {
        let t = &mut self.groups[gi].tabs[ti];
        t.name = LOG.into();
        t.forced = Some(",".into());
        t.tailing = true;
    }

    /// Whether the tab shows the log of an agent.
    pub fn is_agent_log(&self, gi: usize, ti: usize) -> bool {
        let s = self.groups[gi].tabs[ti].stream;
        self.agents.iter().any(|a| a.stream == s)
    }

    /// Write one request to the log of agent `ai`.
    pub fn log_request(&mut self, ai: usize, action: &str, group: &str, tab: &str, detail: &str, result: &str) {
        let time = chrono::Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
        let line = [time.as_str(), action, group, tab, detail, result].map(csv_cell).join(",");
        let st = &mut self.streams[self.agents[ai].stream];
        st.data.lines.push(&line, crate::input::now(), 0);
        st.arrived += 1;
        self.dirty = true;
    }

    /// `o`: go to the log of the agent, then to that of the next one, and
    /// after the last back to where the user was.
    pub fn show_agent_log(&mut self) {
        self.dirty = true;
        if self.agents.is_empty() {
            let how = if self.control_server.is_some() {
                "No agent has done anything in this session yet"
            } else {
                "No agent can reach this session: start nless with --listen"
            };
            self.notify(how, Severity::Info);
            return;
        }
        let shown = self.cur_tab().and_then(|t| self.agents.iter().position(|a| a.stream == t.stream));
        let next = match shown {
            None => {
                self.log_from = self.cur_tab().map(|t| t.pane_id);
                0
            }
            Some(i) if i + 1 < self.agents.len() => i + 1,
            Some(_) => {
                let pane = self.log_from.take();
                let at = |g: &crate::app::Group| g.tabs.iter().position(|t| Some(t.pane_id) == pane);
                if let Some((gi, ti)) = self.groups.iter().enumerate().find_map(|(gi, g)| Some((gi, at(g)?))) {
                    self.cur_group = gi;
                    self.groups[gi].cur = ti;
                } else if let Some(gi) = self.groups.iter().position(|g| !self.streams[g.stream].own) {
                    // (it was closed meanwhile)
                    self.cur_group = gi;
                }
                return;
            }
        };
        let s = self.agents[next].stream;
        let gi = self.open_agent_group(next);
        let ti = self.groups[gi].tabs.iter().position(|t| t.stream == s).unwrap_or_else(|| {
            // (its tab was closed: the lines are still there)
            let pane = self.alloc_pane();
            self.groups[gi].tabs.push(crate::app::Tab::new_pub(pane, LOG.into(), s, 0, false));
            let ti = self.groups[gi].tabs.len() - 1;
            self.log_tab(gi, ti);
            ti
        });
        self.cur_group = gi;
        self.groups[gi].cur = ti;
    }
}

/// What the log says of a request: (detail, result).
pub fn describe(method: &str, params: &Map<String, J>, result: &Result<J, String>) -> (String, String) {
    let str_of = |k: &str| params.get(k).and_then(J::as_str).unwrap_or("").to_string();
    let detail = match method {
        "get_rows" => match params.get("columns").and_then(J::as_array) {
            Some(c) if !c.is_empty() => {
                format!("columns {}", c.iter().filter_map(J::as_str).collect::<Vec<_>>().join(", "))
            }
            _ => String::new(),
        },
        "highlight" => {
            let on = Some(str_of("column")).filter(|c| !c.is_empty()).unwrap_or_else(|| "any column".into());
            let color = Some(str_of("color")).filter(|c| !c.is_empty()).unwrap_or_else(|| "red".into());
            let how = if params.get("remove").is_some_and(crate::control::truthy) { "removed".to_string() } else { color };
            format!("{on} ~ /{}/ {how}", str_of("pattern"))
        }
        "show_row" => {
            let mut s = [("row", ""), ("where", ""), ("pattern", "/")]
                .iter()
                .find_map(|(k, q)| Some((k, q, params.get(*k).filter(|v| !v.is_null())?)))
                .map_or(String::new(), |(k, q, v)| {
                    let v = v.as_str().map_or_else(|| v.to_string(), str::to_string);
                    match (*k, str_of("column")) {
                        // (numbered as the user sees it)
                        ("row", _) => v.parse::<u64>().map_or(format!("row {v}"), |n| format!("row {}", n.saturating_add(1))),
                        ("pattern", c) if !c.is_empty() => format!("{c} ~ {q}{v}{q}"),
                        _ => format!("{k} {q}{v}{q}"),
                    }
                });
            if !str_of("note").is_empty() {
                s = format!("{s}: {}", str_of("note"));
            }
            if params.get("clear").is_some_and(crate::control::truthy) {
                s = if s.is_empty() { "clear the marks".into() } else { format!("clear the marks; {s}") };
            }
            s
        }
        "set_delimiter" => {
            let was = |r: &J| r["previous"]["delimiter"].as_str().unwrap_or("").replace('\t', "\\t");
            let mut how = vec![];
            if let Some(d) = params.get("delimiter").and_then(J::as_str) {
                how.push(format!("split lines as {d}{}", result.as_ref().map_or(String::new(), |r| format!(" (was {})", was(r)))));
            }
            if let Some(h) = params.get("header").and_then(J::as_bool) {
                how.push(if h { "first line is the header" } else { "first line is a row" }.into());
            }
            how.join("; ")
        }
        "rename_tab" => match result {
            Ok(r) => format!("{} → {}", r["previous_name"].as_str().unwrap_or(""), r["name"].as_str().unwrap_or("")),
            Err(_) => format!("→ {}", str_of("name")),
        },
        // the steps, as the panel of the view numbers them
        "create_view" => match result {
            Ok(r) => match r["recipe"].as_array() {
                Some(steps) => steps.iter().filter_map(J::as_str).collect::<Vec<_>>().join("; "),
                None => "copy of the source".into(),
            },
            Err(_) => ["delimiter", "header", "spec"]
                .iter()
                .filter_map(|k| Some((k, params.get(*k).filter(|v| !v.is_null() && **v != serde_json::json!({}))?)))
                .map(|(k, v)| if *k == "spec" { v.to_string() } else { format!("{k} {v}") })
                .collect::<Vec<_>>()
                .join("; "),
        },
        _ => String::new(),
    };
    let rows = |n: &J| {
        let n = n.as_u64().unwrap_or(0) as usize;
        format!("{} row{}", crate::app::commas(n), if n == 1 { "" } else { "s" })
    };
    let said = match (method, result) {
        (_, Err(e)) => format!("refused: {e}"),
        ("get_rows", Ok(r)) => {
            let (from, n) = (r["offset"].as_u64().unwrap_or(0), r["rows"].as_array().map_or(0, |a| a.len()) as u64);
            match n {
                0 => format!("read none of {}", rows(&r["total"])),
                _ => format!("read {}–{} of {}", from + 1, from + n, rows(&r["total"])),
            }
        }
        ("get_unparsed", Ok(r)) => {
            let n = r["lines"].as_array().map_or(0, |a| a.len());
            format!("read {} of {} unparsed lines", crate::app::commas(n), crate::app::commas(r["total"].as_u64().unwrap_or(0) as usize))
        }
        ("show_row", Ok(r)) => match r["row"].as_u64() {
            Some(i) => {
                let how = if r["cursor_moved"] == J::Bool(true) { "cursor on" } else { "marked" };
                format!("{how} row {} of {}", crate::app::commas(i as usize + 1), crate::app::commas(r["rows_shown"].as_u64().unwrap_or(0) as usize))
            }
            None => format!("{} removed", r["removed"]),
        },
        ("get_view" | "create_view" | "set_delimiter", Ok(r)) => {
            let mut s = rows(&r["row_count"]);
            if r["accounting"].is_object() {
                s = format!("{s}; {}", crate::stats::summary(&r["accounting"]));
            }
            for w in r["warnings"].as_array().into_iter().flatten().filter_map(J::as_str) {
                s.push_str(&format!("; ⚠ {w}"));
            }
            s
        }
        ("disconnect", Ok(r)) => match r["disconnected"].as_str() {
            Some("closed") => format!("input closed at {}", rows(&r["row_count"])),
            Some("unfollowed") => format!("file no longer followed, at {}", rows(&r["row_count"])),
            _ => "nothing to disconnect: the input had ended".into(),
        },
        ("highlight", Ok(r)) if r["rows_highlighted"].is_u64() => {
            format!("{} of {}", r["rows_highlighted"], rows(&r["rows_shown"]))
        }
        _ => "ok".into(),
    };
    (detail, said)
}
