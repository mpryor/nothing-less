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
            .map_err(|e| os_error(&e, &dir))?;
    }
    let st = std::fs::metadata(&dir).map_err(|e| os_error(&e, &dir))?;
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
    let listener = UnixListener::bind(&path).map_err(|e| os_error(&e, &path))?;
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

/// Python's OSError text: `[Errno 13] Permission denied: 'path'`.
fn os_error(e: &std::io::Error, path: &str) -> String {
    match e.raw_os_error() {
        Some(n) => {
            let msg = e.to_string();
            let msg = msg.split(" (os error").next().unwrap_or(&msg).to_string();
            format!("[Errno {n}] {msg}: {}", crate::pyfmt::py_repr(path))
        }
        None => e.to_string(),
    }
}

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
struct ControlError(String);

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
        let known = method.and_then(J::as_str).filter(|m| {
            matches!(
                *m,
                "ping"
                    | "list_tabs"
                    | "get_view"
                    | "get_rows"
                    | "create_view"
                    | "focus_tab"
                    | "close_tab"
                    | "rename_tab"
                    | "highlight"
                    | "export_recipe"
            )
        });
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
        self.note_client();
        let r = match m {
            "ping" => self.c_ping(),
            "list_tabs" => self.c_list_tabs(),
            "get_view" => self.c_get_view(&params),
            "get_rows" => self.c_get_rows(&params),
            "create_view" => self.c_create_view(&params),
            "focus_tab" => self.c_focus_tab(&params),
            "close_tab" => self.c_close_tab(&params),
            "rename_tab" => self.c_rename_tab(&params),
            "highlight" => self.c_highlight(&params),
            "export_recipe" => self.c_export_recipe(&params),
            _ => unreachable!(),
        };
        reply(r)
    }

    fn note_client(&mut self) {
        if !self.control_client_seen {
            self.control_client_seen = true;
            self.notify_titled("Agent control", "An agent connected to this session", Severity::Info, 5.0);
        }
    }

    /// `_resolve_tab`: a tab index in the active group, or the current tab.
    fn resolve_tab(&self, params: &Map<String, J>, key: &str) -> Result<usize, ControlError> {
        let n = self.groups[self.cur_group].tabs.len();
        match params.get(key) {
            None | Some(J::Null) => Ok(self.groups[self.cur_group].cur),
            v => match py_int(v) {
                Some(i) if i >= 0 && (i as usize) < n => Ok(i as usize),
                _ => Err(format!("'{key}' must be a tab index 0..{} in the active group", n as i64 - 1).into()),
            },
        }
    }

    fn locate(&self, ti: usize) -> J {
        json!({"group": self.cur_group, "tab": ti})
    }

    fn c_ping(&mut self) -> R {
        Ok(json!({
            "pid": std::process::id(),
            "version": env!("CARGO_PKG_VERSION"),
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
                        })
                    })
                    .collect();
                json!({"index": gi, "name": g.name, "active": gi == self.cur_group, "tabs": tabs})
            })
            .collect();
        Ok(json!({"groups": groups}))
    }

    fn tab(&self, ti: usize) -> &crate::app::Tab {
        &self.groups[self.cur_group].tabs[ti]
    }

    fn c_get_view(&mut self, params: &Map<String, J>) -> R {
        let ti = self.resolve_tab(params, "tab")?;
        let t = self.tab(ti);
        let mut view = describe_buffer(self, t);
        let J::Object(m) = &mut view else { unreachable!() };
        if let J::Object(l) = self.locate(ti) {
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
        if params.get("accounting").is_none_or(truthy) {
            let acc = crate::stats::account_tab(self, t).unwrap_or(J::Null);
            m.insert("accounting".into(), acc);
        }
        Ok(view)
    }

    fn c_get_rows(&mut self, params: &Map<String, J>) -> R {
        let offset = match params.get("offset") {
            None => Some(0),
            v => py_int(v),
        };
        let limit = match params.get("limit") {
            None => Some(DEFAULT_ROW_LIMIT),
            v => py_int(v),
        };
        let (Some(offset), Some(limit)) = (offset, limit) else {
            return Err("offset and limit must be integers".into());
        };
        let columns: Option<Vec<String>> = match params.get("columns") {
            None | Some(J::Null) => None,
            Some(J::Array(a)) if a.iter().all(J::is_string) => {
                Some(a.iter().map(|v| v.as_str().unwrap().to_string()).collect())
            }
            Some(_) => return Err("columns must be a list of column names".into()),
        };
        let ti = self.resolve_tab(params, "tab")?;
        Ok(buffer_rows(self, self.tab(ti), offset, limit, columns.as_deref())?)
    }

    fn c_focus_tab(&mut self, params: &Map<String, J>) -> R {
        let ti = self.resolve_tab(params, "tab")?;
        self.groups[self.cur_group].cur = ti;
        self.dirty = true;
        Ok(json!({"tab": ti}))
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
        let ti = self.resolve_tab(params, "tab")?;
        let g = &mut self.groups[self.cur_group];
        let icon = crate::app::icon_of(&g.name).to_string();
        let t = &mut g.tabs[ti];
        let old = t.name.clone();
        let new = if t.agent_created { format!("{AGENT_TAB_PREFIX}{name}") } else { name };
        // the first tab carries the group's source icon
        t.name = if ti == 0 { format!("{icon} {new}").trim().to_string() } else { new };
        let new = t.name.clone();
        self.dirty = true;
        self.notify_titled("Agent control", &format!("Renamed tab {}: {old} → {new}", ti + 1), Severity::Info, 5.0);
        Ok(json!({"tab": ti, "name": new, "previous_name": old}))
    }

    fn c_highlight(&mut self, params: &Map<String, J>) -> R {
        let remove = params.get("remove").is_some_and(truthy);
        let ti = self.resolve_tab(params, "tab")?;
        let t = self.tab(ti);
        let names: Vec<String> = t.buf.as_ref().map(control::visible_names).unwrap_or_default();
        let mut new = parse_highlight(params, &names)?;
        let existing = t.highlights.iter().position(|h| h.same_target(&new));
        let t = &mut self.groups[self.cur_group].tabs[ti];
        if remove {
            let Some(i) = existing else { return Err("no such highlight on this tab".into()) };
            new = t.highlights.remove(i);
        } else if let Some(i) = existing {
            t.highlights[i] = new.clone();
        } else {
            t.highlights.push(new.clone());
        }
        self.dirty = true;
        let t = self.tab(ti);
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
        let text = format!("[{c}]{}[/{c}]", crate::markup::escape(&new.label()), c = new.color);
        let body = if remove {
            format!("Removed highlight: {text}")
        } else {
            format!(
                "Highlighted {text}: {} of {} rows (press - to change it)",
                crate::app::commas(count),
                crate::app::commas(shown)
            )
        };
        self.notify_for(format!("[bold]Agent control[/bold]\n{body}"), Severity::Info, 5.0);
        let mut result = self.locate(ti);
        let J::Object(m) = &mut result else { unreachable!() };
        m.insert("highlights".into(), J::Array(self.tab(ti).highlights.iter().map(describe_highlight).collect()));
        if !remove {
            m.insert("rows_highlighted".into(), json!(count));
            m.insert("rows_shown".into(), json!(shown));
        }
        Ok(result)
    }

    fn c_export_recipe(&mut self, params: &Map<String, J>) -> R {
        let ti = self.resolve_tab(params, "tab")?;
        let view = self.tab(ti).name.clone();
        Ok(crate::recipe::export_tab(self, self.cur_group, ti, &view)?)
    }

    fn c_close_tab(&mut self, params: &Map<String, J>) -> R {
        if py_int(params.get("tab")).is_none() {
            return Err("'tab' is required".into());
        }
        let ti = self.resolve_tab(params, "tab")?;
        if !self.tab(ti).agent_created {
            return Err("can only close tabs created by an agent (marked ✦); ask the user to close other tabs".into());
        }
        self.close_tab_at(ti);
        let tabs: Vec<J> = self.groups[self.cur_group]
            .tabs
            .iter()
            .enumerate()
            .map(|(i, t)| json!({"index": i, "name": t.name, "agent_created": t.agent_created}))
            .collect();
        Ok(json!({"closed": ti, "tabs": tabs}))
    }

    /// `_close_buffer_at`: close a tab of the active group (never the last).
    pub fn close_tab_at(&mut self, idx: usize) {
        let g = &mut self.groups[self.cur_group];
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

    fn c_create_view(&mut self, params: &Map<String, J>) -> R {
        let spec_v = match params.get("spec") {
            Some(v) if truthy(v) => v.clone(),
            _ => J::Object(Map::new()),
        };
        let spec = parse_view_spec(&spec_v)?;
        let focus = params.get("focus").is_none_or(truthy);
        let source = self.resolve_tab(params, "source_tab")?;
        let label = spec.name.clone().filter(|n| !n.is_empty()).unwrap_or_else(|| default_view_name(&spec));
        let name = format!("{AGENT_TAB_PREFIX}{label}");
        let (ti, warnings) = self.create_view_from_spec(source, &spec, &name, focus)?;
        let t = self.tab(ti);
        let accounting = crate::stats::account_tab(self, t).unwrap_or(J::Null);
        crate::stats::show_accounting(self, &accounting, false);
        let t = self.tab(ti);
        let mut view = describe_buffer(self, t);
        let J::Object(m) = &mut view else { unreachable!() };
        if let J::Object(l) = self.locate(ti) {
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
        let args = crate::cli::Args::parse_from(["nless", "/home/matt/projects/nothing-less/example_data/people-1000.csv"]);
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
        let dir = std::env::temp_dir().join(format!("nless-test-{}", std::process::id()));
        let _ = std::fs::create_dir(&dir);
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.join("1.sock").to_string_lossy().into_owned();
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
                ask("{\"id\": 3, \"method\": \"get_rows\", \"params\": {\"tab\": 1, \"limit\": 5}}\n"),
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
        assert_eq!(app.groups[0].tabs[1].name, "✦ +u:Sex");
        drop(server);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
