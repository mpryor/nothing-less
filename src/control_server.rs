//! The control socket (`--listen`, control_server.py,
//! spec/ui-and-interfaces.md §6): newline-delimited JSON over a Unix
//! socket in a per-user directory.
//!
//! The listener and each connection run on their own threads; every
//! request is sent to the UI loop as an `Event::Control` and answered
//! there, so the app is only ever touched on the UI thread.

use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Sender, channel};

use serde_json::{Map, Value as J, json};

use crate::app::{App, Severity};
use crate::control::{
    self, AGENT_TAB_PREFIX, DEFAULT_ROW_LIMIT, buffer_rows, default_view_name, describe_buffer, describe_highlight,
    parse_highlight, parse_view_spec, py_int, truthy,
};
use crate::input::Event;

pub const PREVIEW_ROWS: i64 = 20;
pub const MAX_REQUEST_BYTES: usize = 1 << 20;

/// `socket_dir`: one socket per running nless.
pub fn socket_dir() -> String {
    let tmp = std::env::temp_dir().to_string_lossy().trim_end_matches('/').to_string();
    let tmp = if tmp.is_empty() { "/".to_string() } else { tmp };
    let base = std::env::var("XDG_RUNTIME_DIR").ok().filter(|s| !s.is_empty()).unwrap_or_else(|| tmp.clone());
    if base == tmp {
        // shared /tmp: namespace by uid
        return format!("{base}/nless-{}", uid());
    }
    format!("{}/nless", base.trim_end_matches('/'))
}

pub fn uid() -> u32 {
    unsafe extern "C" {
        fn getuid() -> u32;
    }
    unsafe { getuid() }
}

pub fn pid_alive(pid: i32) -> bool {
    unsafe extern "C" {
        fn kill(pid: i32, sig: i32) -> i32;
    }
    if unsafe { kill(pid, 0) } == 0 {
        return true;
    }
    // EPERM: it exists, owned by someone else
    std::io::Error::last_os_error().raw_os_error() == Some(1)
}

/// Remove sockets left by nless processes that died without cleaning up.
pub fn sweep_stale_sockets(dir: &str) {
    let Ok(entries) = std::fs::read_dir(dir) else { return };
    for e in entries.flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        let Some(stem) = name.strip_suffix(".sock") else { continue };
        if stem.is_empty() || !stem.chars().all(|c| c.is_ascii_digit()) {
            continue;
        }
        if let Ok(pid) = stem.parse::<i32>() {
            if !pid_alive(pid) {
                let _ = std::fs::remove_file(e.path());
            }
        }
    }
}

/// A running control server; dropping it removes the socket.
pub struct Server {
    pub path: String,
    stopped: Arc<AtomicBool>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::SeqCst);
        let _ = std::fs::remove_file(&self.path);
    }
}

/// `ControlServer.start`: bind the socket and serve requests through `tx`.
pub fn start(tx: Sender<Event>, path: Option<String>) -> Result<Server, String> {
    let path = path.unwrap_or_else(|| format!("{}/{}.sock", socket_dir(), std::process::id()));
    let dir = std::path::Path::new(&path).parent().map(|p| p.to_string_lossy().into_owned()).unwrap_or_default();
    if !std::path::Path::new(&dir).exists() {
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&dir)
            .map_err(|e| crate::pyfmt::os_error(&e, &dir))?;
    }
    let st = std::fs::metadata(&dir).map_err(|e| crate::pyfmt::os_error(&e, &dir))?;
    if st.uid() != uid() || st.permissions().mode() & 0o077 != 0 {
        return Err(format!("refusing to use control socket dir {dir}: must be owned by you with mode 0700"));
    }
    sweep_stale_sockets(&dir);
    if std::path::Path::new(&path).exists() {
        let _ = std::fs::remove_file(&path);
    }
    // The directory is ours and 0700, so nobody else can reach the socket
    // before it is narrowed to 0600. (A umask would be process-wide and
    // race with files other threads create.)
    let listener = UnixListener::bind(&path).map_err(|e| crate::pyfmt::os_error(&e, &path))?;
    let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
    let stopped = Arc::new(AtomicBool::new(false));
    let stop = stopped.clone();
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            if stop.load(Ordering::SeqCst) {
                return;
            }
            let Ok(conn) = conn else { return };
            let tx = tx.clone();
            std::thread::spawn(move || serve(conn, tx));
        }
    });
    Ok(Server { path, stopped })
}

use std::os::unix::fs::DirBuilderExt;


fn serve(conn: UnixStream, tx: Sender<Event>) {
    let Ok(read) = conn.try_clone() else { return };
    let mut reader = BufReader::new(read);
    let mut out = conn;
    loop {
        let mut line = vec![];
        match reader.read_until(b'\n', &mut line) {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
        let response = if line.len() > MAX_REQUEST_BYTES {
            json_line(&json!({"id": null, "error": {"message": "request too large"}}))
        } else {
            let (rtx, rrx) = channel();
            if tx.send(Event::Control { line, reply: rtx }).is_err() {
                return;
            }
            match rrx.recv() {
                Ok(r) => r,
                Err(_) => return,
            }
        };
        if out.write_all(response.as_bytes()).is_err() {
            return;
        }
    }
}

/// `send_line`: `json.dumps(message)` and a newline.
pub fn json_line(v: &J) -> String {
    let mut s = crate::pyjson::dumps(v, crate::pyjson::DEFAULT);
    s.push('\n');
    s
}

/// A request error a client may see.
pub(crate) struct ControlError(pub String);

impl From<String> for ControlError {
    fn from(s: String) -> Self {
        ControlError(s)
    }
}

impl From<&str> for ControlError {
    fn from(s: &str) -> Self {
        ControlError(s.to_string())
    }
}

type R = Result<J, ControlError>;

/// The `offset` and `limit` of a request that reads a page.
fn page_params(params: &Map<String, J>) -> Result<(i64, i64), ControlError> {
    let int = |k: &str, default: i64| params.get(k).map_or(Some(default), |v| py_int(Some(v)));
    match (int("offset", 0), int("limit", DEFAULT_ROW_LIMIT)) {
        (Some(o), Some(l)) => Ok((o, l)),
        _ => Err("offset and limit must be integers".into()),
    }
}

/// The `delimiter` and `header` of a request that splits lines another way.
fn split_params(params: &Map<String, J>) -> Result<(Option<&str>, Option<bool>), ControlError> {
    let delimiter = match params.get("delimiter") {
        None | Some(J::Null) => None,
        Some(J::String(s)) => Some(s.as_str()),
        Some(_) => return Err("'delimiter' must be a string".into()),
    };
    let header = match params.get("header") {
        None | Some(J::Null) => None,
        Some(J::Bool(b)) => Some(*b),
        Some(_) => return Err("'header' must be true or false".into()),
    };
    Ok((delimiter, header))
}

impl App {
    /// `handle_line`: one request line in, one response line out.
    pub fn handle_control(&mut self, line: &[u8]) -> String {
        let text = String::from_utf8_lossy(line);
        let req: J = match serde_json::from_str(&text) {
            Ok(v) => v,
            Err(e) => {
                return json_line(&json!({"id": null, "error": {"message": format!("invalid JSON: {}", crate::pyjson::error_text(&e, &text))}}));
            }
        };
        let J::Object(req) = req else {
            return json_line(&json!({"id": null, "error": {"message": "request must be a JSON object"}}));
        };
        let id = req.get("id").cloned().unwrap_or(J::Null);
        let reply = |r: R| match r {
            Ok(v) => json_line(&json!({"id": id, "result": v})),
            Err(ControlError(m)) => json_line(&json!({"id": id, "error": {"message": m}})),
        };
        let method = req.get("method");
        let params = match req.get("params") {
            Some(p) if truthy(p) => p.clone(),
            _ => J::Object(Map::new()),
        };
        let known = method.and_then(J::as_str).filter(|m| crate::control_methods::METHODS.contains(m));
        let Some(m) = known else {
            let shown = match method {
                Some(J::String(s)) => crate::pyfmt::py_repr(s),
                None | Some(J::Null) => "None".into(),
                Some(v) => py_literal(v),
            };
            return reply(Err(format!("unknown method: {shown}").into()));
        };
        let J::Object(params) = params else {
            return reply(Err("params must be an object".into()));
        };
        // (a ping is the bridge looking for sessions, and not an agent at work)
        let agent = (m != "ping").then(|| {
            let name = crate::agents::clean_name(req.get("agent").and_then(J::as_str));
            self.agent(&name)
        });
        if let Some(ai) = agent.filter(|_| m != "list_tabs") {
            self.meet_agent(ai);
        }
        let key = if m == "create_view" { "source_tab" } else { "tab" };
        let about = (m != "list_tabs").then(|| self.resolve_tab(&params, key).ok()).flatten();
        let mut about = about.map(|(gi, ti)| (self.groups[gi].name.clone(), self.groups[gi].tabs[ti].name.clone()));
        let r = match m {
            "ping" => self.c_ping(),
            "list_tabs" => self.c_list_tabs(),
            "get_view" => self.c_get_view(&params),
            "get_rows" => self.c_get_rows(&params),
            "create_view" => self.c_create_view(&params, agent.unwrap_or(0)),
            "focus_tab" => self.c_focus_tab(&params),
            "close_tab" => self.c_close_tab(&params),
            "rename_tab" => self.c_rename_tab(&params),
            "highlight" => self.c_highlight(&params),
            "show_row" => self.c_show_row(&params).map_err(ControlError),
            "get_unparsed" => self.c_get_unparsed(&params),
            "set_delimiter" => self.c_set_delimiter(&params),
            "disconnect" => self.c_disconnect(&params),
            "export_recipe" => self.c_export_recipe(&params),
            _ => unreachable!(),
        };
        if let Some(ai) = agent {
            let r = r.as_ref().map(J::clone).map_err(|e| e.0.clone());
            if let ("create_view", Ok(v)) = (m, &r) {
                let (gi, ti) = (v["group"].as_u64().unwrap() as usize, v["tab"].as_u64().unwrap() as usize);
                about = Some((self.groups[gi].name.clone(), self.groups[gi].tabs[ti].name.clone()));
            }
            let (group, tab) = about.unwrap_or_default();
            let (detail, result) = crate::agents::describe(m, &params, &r);
            self.log_request(ai, m, &group, &tab, &detail, &result);
        }
        reply(r)
    }

    /// The group a request names, or the active one.
    fn resolve_group(&self, params: &Map<String, J>) -> Result<usize, ControlError> {
        let n = self.groups.len();
        match params.get("group") {
            None | Some(J::Null) => Ok(self.cur_group),
            v => match py_int(v) {
                Some(i) if i >= 0 && (i as usize) < n => Ok(i as usize),
                _ => Err(format!("'group' must be a group index 0..{}", n as i64 - 1).into()),
            },
        }
    }

    /// `_resolve_tab`: (group, tab), by a tab index in the group that is
    /// named or the active one, or the current tab of it.
    pub(crate) fn resolve_tab(&self, params: &Map<String, J>, key: &str) -> Result<(usize, usize), ControlError> {
        let gi = self.resolve_group(params)?;
        let n = self.groups[gi].tabs.len();
        match params.get(key) {
            None | Some(J::Null) => Ok((gi, self.groups[gi].cur)),
            v => match py_int(v) {
                Some(i) if i >= 0 && (i as usize) < n => Ok((gi, i as usize)),
                _ => {
                    let which = match params.get("group") {
                        None | Some(J::Null) => "the active group; pass 'group' for a tab of another".to_string(),
                        _ => format!("group {gi}"),
                    };
                    Err(format!("'{key}' must be a tab index 0..{} in {which}", n as i64 - 1).into())
                }
            },
        }
    }

    pub(crate) fn locate(&self, (gi, ti): (usize, usize)) -> J {
        json!({"group": gi, "tab": ti})
    }

    fn c_ping(&mut self) -> R {
        Ok(json!({
            "pid": std::process::id(),
            "version": env!("CARGO_PKG_VERSION"),
            // for a bridge of another version
            "methods": crate::control_methods::METHODS,
            "group": self.groups[self.cur_group].name,
        }))
    }

    fn c_list_tabs(&mut self) -> R {
        let groups: Vec<J> = self
            .groups
            .iter()
            .enumerate()
            .map(|(gi, g)| {
                let tabs: Vec<J> = g
                    .tabs
                    .iter()
                    .enumerate()
                    .map(|(bi, t)| {
                        json!({
                            "index": bi,
                            "name": t.name,
                            "active": bi == g.cur,
                            "row_count": t.rows(),
                            "agent_created": t.agent_created,
                            "agent_log": self.is_agent_log(gi, bi),
                            "input": self.input_state(t.stream),
                        })
                    })
                    .collect();
                json!({"index": gi, "name": g.name, "active": gi == self.cur_group, "tabs": tabs})
            })
            .collect();
        Ok(json!({"groups": groups}))
    }

    fn tab(&self, (gi, ti): (usize, usize)) -> &crate::app::Tab {
        &self.groups[gi].tabs[ti]
    }

    fn c_get_view(&mut self, params: &Map<String, J>) -> R {
        let at = self.resolve_tab(params, "tab")?;
        let t = self.tab(at);
        let mut view = describe_buffer(self, t);
        let J::Object(m) = &mut view else { unreachable!() };
        if let J::Object(l) = self.locate(at) {
            m.extend(l);
        }
        let cursor = match t.buf.as_ref() {
            Some(b) => {
                let col = t.cursor_column().map(|c| b.columns[c].name.clone());
                json!({"row": t.row, "column": col})
            }
            None => J::Null,
        };
        m.insert("cursor".into(), cursor);
        m.extend(self.input_of(t.stream));
        if params.get("accounting").is_none_or(truthy) {
            let acc = crate::stats::account_tab(self, t).unwrap_or(J::Null);
            m.insert("accounting".into(), acc);
        }
        Ok(view)
    }

    fn c_get_rows(&mut self, params: &Map<String, J>) -> R {
        let (offset, limit) = page_params(params)?;
        let columns: Option<Vec<String>> = match params.get("columns") {
            None | Some(J::Null) => None,
            Some(J::Array(a)) if a.iter().all(J::is_string) => {
                Some(a.iter().map(|v| v.as_str().unwrap().to_string()).collect())
            }
            Some(_) => return Err("columns must be a list of column names".into()),
        };
        let at = self.resolve_tab(params, "tab")?;
        Ok(buffer_rows(self, self.tab(at), offset, limit, columns.as_deref())?)
    }

    /// The lines the table of a tab could not be made from, in the order
    /// they came.  Blank ones are counted and not listed.
    fn c_get_unparsed(&mut self, params: &Map<String, J>) -> R {
        let (offset, limit) = page_params(params)?;
        if offset < 0 {
            return Err("offset must be >= 0".into());
        }
        let (offset, limit) = (offset as usize, limit.clamp(0, control::MAX_ROW_LIMIT) as usize);
        let at = self.resolve_tab(params, "tab")?;
        let t = self.tab(at);
        let d = self.data_of(t);
        let b = t.buf.as_ref().ok_or("the tab is still loading")?;
        let table = &d.tables[b.table];
        // (the lines of a tab on joined JSON or merged inputs are not
        // numbered as those of a file are)
        let numbered = t.origin.is_none() && !t.parse.merged;
        let show = |l: u32, fields: Option<usize>| {
            let l = l as usize;
            let mut m = Map::new();
            if numbered {
                m.insert("line".into(), json!(d.lines.gone + l + 1));
            } else if let Some(s) = d.lines.sources.get(d.lines.source[l] as usize).filter(|_| t.parse.merged) {
                m.insert("source".into(), json!(s));
            }
            if let Some(n) = fields {
                m.insert("fields".into(), json!(n));
            }
            m.insert("text".into(), json!(d.lines.get(l)));
            J::Object(m)
        };
        let blank = |l: u32| crate::pyfmt::py_strip(d.lines.get(l as usize)).is_empty();
        let mut left: Vec<(u32, Option<usize>)> = table.rejected.iter().copied().filter(|&(l, _)| !blank(l)).collect();
        left.sort_by_key(|&(l, _)| l);
        let page: Vec<J> = left.iter().skip(offset).take(limit).map(|&(l, n)| show(l, n)).collect();
        let above: Vec<u32> = t.parse.preamble.iter().copied().filter(|&l| !blank(l)).collect();
        let mut r = self.locate(at);
        let m = r.as_object_mut().unwrap();
        m.insert("delimiter".into(), control::tab_delimiter(t));
        m.insert("fields_expected".into(), json!(table.width));
        m.insert("total".into(), json!(left.len()));
        m.insert("blank".into(), json!(table.rejected.len() - left.len()));
        m.insert("offset".into(), json!(offset));
        m.insert("truncated".into(), json!(offset + page.len() < left.len()));
        m.insert("lines".into(), J::Array(page));
        if offset == 0 && !above.is_empty() {
            if above.len() > limit {
                m.insert("above_header_total".into(), json!(above.len()));
            }
            m.insert("above_header".into(), above.iter().take(limit).map(|&l| show(l, None)).collect());
        }
        Ok(r)
    }

    /// Split the lines of a tab another way, in its place.  Its filters,
    /// grouping and sort were on the columns it had, and go.
    fn c_set_delimiter(&mut self, params: &Map<String, J>) -> R {
        let (delimiter, header) = split_params(params)?;
        if delimiter.is_none() && header.is_none() {
            return Err("pass 'delimiter', 'header' or both".into());
        }
        let at = self.resolve_tab(params, "tab")?;
        let (gi, ti) = at;
        let t = self.tab(at);
        if self.streams[t.stream].own {
            return Err("nless writes the lines of this tab itself; pass 'group' and 'tab' for the tab to change".into());
        }
        let before = describe_buffer(self, t);
        let made = self.reparsed_tab(at, gi, delimiter, header)?;
        let mut new = self.groups[gi].tabs.remove(made);
        let old = &mut self.groups[gi].tabs[ti];
        new.pane_id = old.pane_id;
        new.name = std::mem::take(&mut old.name);
        new.agent_created = old.agent_created;
        new.highlights = std::mem::take(&mut old.highlights);
        let rows = crate::app::commas(new.rows());
        let how = if delimiter.is_some() { "split another way" } else { "header changed" };
        new.flash(format!("Agent: {how} → {rows} rows"));
        *old = new;
        self.dirty = true;
        let t = self.tab(at);
        let accounting = crate::stats::account_tab(self, t).unwrap_or(J::Null);
        if accounting["reconciles"] == J::Bool(false) {
            crate::stats::show_accounting(self, &accounting);
        }
        let t = self.tab(at);
        let mut view = describe_buffer(self, t);
        let J::Object(m) = &mut view else { unreachable!() };
        if let J::Object(l) = self.locate(at) {
            m.extend(l);
        }
        // what was there, to tell the user of or to put back
        let mut previous = Map::new();
        for k in ["delimiter", "filters", "unique", "aggregates", "sort", "sort_desc", "search"] {
            previous.extend(before.get(k).filter(|v| truthy(v)).map(|v| (k.to_string(), v.clone())));
        }
        let derived: Vec<&J> =
            before["columns"].as_array().into_iter().flatten().filter(|c| c.get("derived_from").is_some()).collect();
        if !derived.is_empty() {
            previous.insert("derived_columns".into(), json!(derived));
        }
        m.insert("previous".into(), J::Object(previous));
        m.insert("accounting".into(), accounting);
        m.insert("preview".into(), buffer_rows(self, t, 0, PREVIEW_ROWS, None)?);
        Ok(view)
    }

    /// `input` of a tab's stream, and where nless closed it, how: the
    /// lines read after a limit that closed it are in no count.
    fn input_of(&self, stream: usize) -> Map<String, J> {
        let mut m = Map::new();
        m.insert("input".into(), json!(self.input_state(stream)));
        if let Some(c) = self.streams[self.input_stream(stream)].closed {
            m.insert("input_closed".into(), json!({"at_limit": c.at_limit, "at_line": c.at, "lines_not_kept": c.past}));
        }
        m
    }

    /// `:disconnect` for a tab: its input is closed for good, and every
    /// tab of that input keeps what was read.
    fn c_disconnect(&mut self, params: &Map<String, J>) -> R {
        use crate::limit::Disconnected;
        let at = self.resolve_tab(params, "tab")?;
        let stream = self.tab(at).stream;
        let s = self.input_stream(stream);
        if self.streams[s].own {
            return Err("this tab has no input: nless writes its lines itself".into());
        }
        let did = self.disconnect(s, false);
        let (done, flash) = match did {
            Disconnected::Closed => ("closed", Some("Agent: disconnected the input; what was read stays")),
            Disconnected::Unfollowed => ("unfollowed", Some("Agent: the file is no longer followed; what was read stays")),
            Disconnected::Ended => ("ended", None),
        };
        let tabs = self.groups.iter().flat_map(|g| &g.tabs).filter(|t| self.input_stream(t.stream) == s).count();
        if let Some(f) = flash {
            self.groups[at.0].tabs[at.1].flash(f);
        }
        let t = self.tab(at);
        let mut r = Map::new();
        r.insert("disconnected".into(), json!(done));
        if let J::Object(l) = self.locate(at) {
            r.extend(l);
        }
        r.insert("row_count".into(), json!(t.rows()));
        r.insert("tabs_on_input".into(), json!(tabs));
        r.extend(self.input_of(stream));
        Ok(J::Object(r))
    }

    fn c_focus_tab(&mut self, params: &Map<String, J>) -> R {
        let at = self.resolve_tab(params, "tab")?;
        self.cur_group = at.0;
        self.groups[at.0].cur = at.1;
        self.dirty = true;
        Ok(self.locate(at))
    }

    fn c_rename_tab(&mut self, params: &Map<String, J>) -> R {
        if py_int(params.get("tab")).is_none() {
            return Err("'tab' is required".into());
        }
        let Some(J::String(name)) = params.get("name") else {
            return Err("'name' is required".into());
        };
        // one line, and never a mark the tab has not earned
        let joined = name.split(crate::pyfmt::is_py_space).filter(|s| !s.is_empty()).collect::<Vec<_>>().join(" ");
        let mark = AGENT_TAB_PREFIX.trim();
        let name = crate::pyfmt::py_strip(joined.strip_prefix(mark).unwrap_or(&joined)).to_string();
        if name.is_empty() {
            return Err("'name' must not be empty".into());
        }
        let at = self.resolve_tab(params, "tab")?;
        let (gi, ti) = at;
        let g = &mut self.groups[gi];
        let icon = crate::app::icon_of(&g.name).to_string();
        let t = &mut g.tabs[ti];
        let old = t.name.clone();
        let new = if t.agent_created { format!("{AGENT_TAB_PREFIX}{name}") } else { name };
        // the first tab carries the group's source icon
        t.name = if ti == 0 { format!("{icon} {new}").trim().to_string() } else { new };
        let new = t.name.clone();
        self.dirty = true;
        Ok(json!({"group": gi, "tab": ti, "name": new, "previous_name": old}))
    }

    fn c_highlight(&mut self, params: &Map<String, J>) -> R {
        let remove = params.get("remove").is_some_and(truthy);
        let at = self.resolve_tab(params, "tab")?;
        let t = self.tab(at);
        let names: Vec<String> = t.buf.as_ref().map(control::visible_names).unwrap_or_default();
        let mut new = parse_highlight(params, &names)?;
        let existing = t.highlights.iter().position(|h| h.same_target(&new));
        let t = &mut self.groups[at.0].tabs[at.1];
        if remove {
            let Some(i) = existing else { return Err("no such highlight on this tab".into()) };
            new = t.highlights.remove(i);
        } else if let Some(i) = existing {
            t.highlights[i] = new.clone();
        } else {
            t.highlights.push(new.clone());
        }
        self.dirty = true;
        let t = self.tab(at);
        let (count, shown) = match (t.buf.as_ref(), new.regex()) {
            (Some(b), Some(re)) => {
                use rayon::prelude::*;
                let d = self.data_of(t);
                let vis = b.visible();
                let n = (0..b.len())
                    .into_par_iter()
                    .filter(|&i| {
                        let row: Vec<String> = vis.iter().map(|&c| b.cell(d, i, c).into_owned()).collect();
                        control::highlight_matches(&new, &re, &row, &names)
                    })
                    .count();
                (n, b.len())
            }
            (b, _) => (0, b.map_or(0, |b| b.len())),
        };
        let mut result = self.locate(at);
        let J::Object(m) = &mut result else { unreachable!() };
        m.insert("highlights".into(), J::Array(self.tab(at).highlights.iter().map(describe_highlight).collect()));
        if !remove {
            m.insert("rows_highlighted".into(), json!(count));
            m.insert("rows_shown".into(), json!(shown));
        }
        Ok(result)
    }

    fn c_export_recipe(&mut self, params: &Map<String, J>) -> R {
        let at = self.resolve_tab(params, "tab")?;
        let view = self.tab(at).name.clone();
        Ok(crate::recipe::export_tab(self, at.0, at.1, &view)?)
    }

    fn c_close_tab(&mut self, params: &Map<String, J>) -> R {
        if py_int(params.get("tab")).is_none() {
            return Err("'tab' is required".into());
        }
        let at = self.resolve_tab(params, "tab")?;
        if !self.tab(at).agent_created {
            return Err("can only close tabs created by an agent (marked ✦); ask the user to close other tabs".into());
        }
        let (gi, ti) = at;
        if self.groups[gi].tabs.len() == 1 {
            return Err("it is the only tab of its group; ask the user to close it".into());
        }
        self.close_tab_in(gi, ti);
        let tabs: Vec<J> = self.groups[gi]
            .tabs
            .iter()
            .enumerate()
            .map(|(i, t)| json!({"index": i, "name": t.name, "agent_created": t.agent_created}))
            .collect();
        Ok(json!({"group": gi, "closed": ti, "tabs": tabs}))
    }

    /// `_close_buffer_at`: close a tab of the active group (never the last).
    pub fn close_tab_at(&mut self, idx: usize) {
        self.close_tab_in(self.cur_group, idx);
    }

    fn close_tab_in(&mut self, gi: usize, idx: usize) {
        let g = &mut self.groups[gi];
        if g.tabs.len() <= 1 || idx >= g.tabs.len() {
            return;
        }
        g.tabs.remove(idx);
        if idx < g.cur {
            g.cur -= 1;
        } else if g.cur >= g.tabs.len() {
            g.cur = g.tabs.len() - 1;
        }
        self.dirty = true;
    }

    /// The view goes to the group of the agent, wherever its source is.
    fn c_create_view(&mut self, params: &Map<String, J>, agent: usize) -> R {
        let spec_v = match params.get("spec") {
            Some(v) if truthy(v) => v.clone(),
            _ => J::Object(Map::new()),
        };
        let spec = parse_view_spec(&spec_v)?;
        let focus = params.get("focus").is_none_or(truthy);
        let source = self.resolve_tab(params, "source_tab")?;
        if params.get("group").is_none_or(J::is_null) && self.is_agent_log(source.0, source.1) {
            // (asked for by an index alone, it is a tab of another group
            // that is meant)
            return Err("the source tab is the log of an agent; pass 'group' and 'source_tab' for the tab to derive from".into());
        }
        let (delimiter, header) = split_params(params)?;
        let label = spec.name.clone().filter(|n| !n.is_empty()).unwrap_or_else(|| default_view_name(&spec));
        let name = format!("{AGENT_TAB_PREFIX}{label}");
        let into = self.open_agent_group(agent);
        let (ti, warnings) = if delimiter.is_some() || header.is_some() {
            // the input split anew, for the view to be made from
            let from = self.reparsed_tab(source, into, delimiter, header)?;
            let made = self.create_view_from_spec((into, from), into, &spec, &name, focus);
            self.groups[into].tabs.remove(from);
            if self.groups[into].cur > from {
                self.groups[into].cur -= 1;
            }
            let (ti, warnings) = made?;
            let ti = ti - 1;
            let t = &mut self.groups[into].tabs[ti];
            let mut how = vec![];
            if delimiter.is_some() {
                let d = crate::control::tab_delimiter(t);
                how.push(format!("split lines as {}", d.as_str().unwrap_or_default().replace('\t', "\\t")));
            }
            if let Some(h) = header {
                how.push(if h { "first line is the header" } else { "first line is a row" }.into());
            }
            t.agent_recipe.get_or_insert_default().splice(0..0, how);
            (ti, warnings)
        } else {
            self.create_view_from_spec(source, into, &spec, &name, focus)?
        };
        let at = (into, ti);
        let t = self.tab(at);
        let accounting = crate::stats::account_tab(self, t).unwrap_or(J::Null);
        // (what else there is to say of a view is in the log)
        if accounting["reconciles"] == J::Bool(false) {
            crate::stats::show_accounting(self, &accounting);
        }
        let t = self.tab(at);
        let mut view = describe_buffer(self, t);
        let J::Object(m) = &mut view else { unreachable!() };
        if let J::Object(l) = self.locate(at) {
            m.extend(l);
        }
        m.insert("warnings".into(), json!(warnings));
        m.insert("accounting".into(), accounting);
        m.insert("preview".into(), buffer_rows(self, t, 0, PREVIEW_ROWS, None)?);
        Ok(view)
    }

    /// `_start_control_server`.
    pub fn start_control_server(&mut self) {
        match start(self.tx.clone(), None) {
            Ok(s) => {
                let msg = format!("Agent control listening on {}", s.path);
                self.control_server = Some(s);
                self.notify_titled("Agent control", &msg, Severity::Info, 5.0);
            }
            Err(e) => self.notify(format!("Agent control disabled: {e}"), Severity::Error),
        }
    }
}

/// Python's repr of a JSON value used as a method name.
fn py_literal(v: &J) -> String {
    match v {
        J::Bool(true) => "True".into(),
        J::Bool(false) => "False".into(),
        J::Null => "None".into(),
        J::String(s) => crate::pyfmt::py_repr(s),
        J::Number(n) => n.to_string(),
        J::Array(a) => format!("[{}]", a.iter().map(py_literal).collect::<Vec<_>>().join(", ")),
        J::Object(o) => format!(
            "{{{}}}",
            o.iter().map(|(k, v)| format!("{}: {}", crate::pyfmt::py_repr(k), py_literal(v))).collect::<Vec<_>>().join(", ")
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Write};

    #[test]
    fn request_response_over_socket() {
        use clap::Parser;
        let _home = crate::golden::fresh_config();
        let people = crate::golden::golden_dir().join("inputs/people-1000.csv");
        let args = crate::cli::Args::parse_from(["nless", people.to_str().unwrap()]);
        let opts = crate::cli::validate(args).map_err(|e| e.0).unwrap();
        let mut app = App::new(opts, false);
        app.open_initial();
        for _ in 0..500 {
            app.pump();
            if app.streams[0].done && app.cur_tab().is_some_and(|t| t.buf.is_some()) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        app.pump();
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.path().join("nless.sock").to_string_lossy().into_owned();
        let server = start(app.tx.clone(), Some(path.clone())).unwrap();
        let client = std::thread::spawn(move || {
            let mut s = UnixStream::connect(&path).unwrap();
            let mut r = BufReader::new(s.try_clone().unwrap());
            let mut ask = |line: &str| {
                s.write_all(line.as_bytes()).unwrap();
                let mut out = String::new();
                r.read_line(&mut out).unwrap();
                out
            };
            vec![
                ask("{\"id\": 1, \"method\": \"bogus\"}\n"),
                ask("{\"id\": 2, \"method\": \"create_view\", \"params\": {\"spec\": {\"unique\": \"Sex\"}, \"focus\": false}}\n"),
                ask("{\"id\": 3, \"method\": \"get_rows\", \"params\": {\"group\": 1, \"tab\": 1, \"limit\": 5}}\n"),
                ask("not json\n"),
            ]
        });
        let mut replies = None;
        for _ in 0..1000 {
            app.pump();
            if client.is_finished() {
                replies = Some(client.join().unwrap());
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let replies = replies.expect("client finished");
        assert_eq!(replies[0], "{\"id\": 1, \"error\": {\"message\": \"unknown method: 'bogus'\"}}\n");
        let v: J = serde_json::from_str(&replies[1]).unwrap();
        assert_eq!(v["id"], 2);
        assert_eq!(v["result"]["tab"], 1);
        assert_eq!(v["result"]["unique"], json!(["Sex"]));
        assert_eq!(v["result"]["accounting"]["reconciles"], json!(true));
        assert_eq!(
            replies[2],
            "{\"id\": 3, \"result\": {\"columns\": [\"count\", \"Sex\"], \"rows\": [[\"657\", \"Male\"], [\"592\", \"Female\"]], \"offset\": 0, \"total\": 2, \"truncated\": false}}\n"
        );
        assert_eq!(
            replies[3],
            "{\"id\": null, \"error\": {\"message\": \"invalid JSON: Expecting value: line 1 column 1 (char 0)\"}}\n"
        );
        assert_eq!(app.groups[1].tabs[1].name, "✦ +u:Sex");
        drop(server);
    }
}
