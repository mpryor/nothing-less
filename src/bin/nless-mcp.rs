//! nless-mcp: an MCP (stdio) server that bridges agents to running nless
//! sessions (mcp_bridge.py, spec/ui-and-interfaces.md §7).
//!
//! Each `nless --listen` instance exposes a Unix control socket.  This
//! bridge discovers those sockets and exposes MCP tools that forward to
//! them, so an agent can inspect what the user is looking at and open new
//! derived views as tabs in the user's TUI.
//!
//! Register with Claude Code:  claude mcp add nless -- nless-mcp

#[allow(dead_code)]
#[path = "../pyfmt.rs"]
mod pyfmt;
#[allow(dead_code)]
#[path = "../pyjson.rs"]
mod pyjson;
#[allow(dead_code)] // (the tests check the tools against it)
#[path = "../control_methods.rs"]
mod control_methods;

use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::time::Duration;

use serde_json::{Map, Value as J, json};

const SUPPORTED_PROTOCOL_VERSIONS: [&str; 4] = ["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];
const DEFAULT_PROTOCOL_VERSION: &str = "2025-06-18";
/// A bit above the server's create_view timeout.
const SOCKET_TIMEOUT_S: f64 = 40.0;

const INSTRUCTIONS: &str = "Drive nless, a terminal pager for tabular data, that the user has open in another \
terminal (started with `nless --listen`). The user sees every tab you create.\n\
Typical flow: nless_list_sessions -> nless_get_view (columns, filters, cursor) -> \
nless_get_rows (small samples) -> nless_create_view to open a filtered / \
grouped / sorted tab for the user. Prefer creating views over pulling many rows: \
a `unique` view returns counts per key, and with `aggregates` sums, averages, \
minimums, maximums and distinct counts per key, which is usually what you need. \
To color rows without hiding any, use nless_highlight. \
When the user asks to be shown something, or an example would make your answer plain, \
nless_show_row puts their cursor on a row, with a note from you. \
When lines were dropped at the parse step, nless_get_unparsed reads them. To split the lines \
another way, pass `delimiter` to nless_create_view for a new tab; use nless_set_delimiter to \
change a tab of the user's in place, when they ask for that. A tab's `input` says whether its \
rows can still change (streaming, following, paused) or not (ended, disconnected); \
nless_disconnect stops reading an input for good, only when the user asks.\n\
Your views open in a buffer group of your own, named after you. A tab index counts within its \
group: pass 'group' along with it, as nless_list_sessions and the result of each call give them; \
without it the group the user is looking at is meant. The first tab of your group \
is a log of every call you make, for the user to read.";

const TOOLS: &str = include_str!("../mcp_tools.json");

const SPEC_KEYS: [&str; 11] =
    ["name", "extract", "compute", "filters", "where", "unique", "aggregates", "sort", "sort_desc", "columns", "search"];

/// The control method each tool calls.
const TOOL_METHODS: [(&str, &str); 13] = [
    ("nless_list_sessions", "list_tabs"),
    ("nless_get_view", "get_view"),
    ("nless_get_rows", "get_rows"),
    ("nless_create_view", "create_view"),
    ("nless_close_tab", "close_tab"),
    ("nless_rename_tab", "rename_tab"),
    ("nless_highlight", "highlight"),
    ("nless_show_row", "show_row"),
    ("nless_get_unparsed", "get_unparsed"),
    ("nless_set_delimiter", "set_delimiter"),
    ("nless_disconnect", "disconnect"),
    ("nless_export_recipe", "export_recipe"),
    ("nless_focus_tab", "focus_tab"),
];

const VERSION: &str = env!("CARGO_PKG_VERSION");

/// `2.1.10` as (2, 1, 10), to compare; a part that is not a number is 0.
fn version_key(v: &str) -> Vec<u64> {
    v.split('.').map(|p| p.chars().take_while(char::is_ascii_digit).collect::<String>().parse().unwrap_or(0)).collect()
}

/// What to do when a session's version is not this bridge's, or None.
fn version_warning(session: &str) -> Option<String> {
    use std::cmp::Ordering::*;
    match version_key(session).cmp(&version_key(VERSION)) {
        Equal => None,
        Greater => Some(format!(
            "this nless is version {session} and nless-mcp is {VERSION}: the MCP server was started before nless \
             was upgraded, and has none of the tools added since. Ask the user to restart the MCP server \
             (in Claude Code: /mcp, or restart Claude Code)."
        )),
        Less => Some(format!(
            "this nless is version {session} and nless-mcp is {VERSION}: tools added since {session} will fail. \
             Ask the user to quit nless and start it again with `nless --listen`."
        )),
    }
}

/// Why a session cannot run `method` for `tool`, when its ping says so.
fn unsupported(info: &Map<String, J>, tool: &str, method: &str) -> Option<String> {
    let methods = info.get("methods")?.as_array()?;
    if methods.iter().any(|m| m.as_str() == Some(method)) {
        return None;
    }
    Some(too_old(info, tool))
}

fn too_old(info: &Map<String, J>, tool: &str) -> String {
    let version = info.get("version").and_then(J::as_str).unwrap_or("unknown");
    let pid = info.get("pid").map(py_str).unwrap_or_default();
    format!(
        "the nless session (pid {pid}) is version {version}, which has no {tool}: it came with a later \
         version (this nless-mcp is {VERSION}). Ask the user to quit nless and start it again with `nless --listen`."
    )
}

// ── discovery (control_server.socket_dir / sweep_stale_sockets) ─────

unsafe extern "C" {
    fn getuid() -> u32;
    fn kill(pid: i32, sig: i32) -> i32;
}

thread_local! {
    /// What the client calls itself in `initialize`: the user sees it.
    static CLIENT_NAME: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
thread_local! {
    /// A test's own socket dir, so it never sees the user's sessions.
    pub static TEST_SOCKET_DIR: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

fn socket_dir() -> String {
    #[cfg(test)]
    if let Some(d) = TEST_SOCKET_DIR.with(|d| d.borrow().clone()) {
        return d;
    }
    let tmp = std::env::temp_dir().to_string_lossy().trim_end_matches('/').to_string();
    let tmp = if tmp.is_empty() { "/".to_string() } else { tmp };
    let base = std::env::var("XDG_RUNTIME_DIR").ok().filter(|s| !s.is_empty()).unwrap_or_else(|| tmp.clone());
    if base == tmp {
        return format!("{base}/nless-{}", unsafe { getuid() });
    }
    format!("{}/nless", base.trim_end_matches('/'))
}

fn pid_alive(pid: i32) -> bool {
    if unsafe { kill(pid, 0) } == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() == Some(1)
}

fn sweep_stale_sockets(dir: &str) {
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

/// Python's OSError text: `[Errno 2] No such file or directory`.
fn os_error(e: &std::io::Error) -> String {
    match e.raw_os_error() {
        Some(n) => {
            let msg = e.to_string();
            format!("[Errno {n}] {}", msg.split(" (os error").next().unwrap_or(&msg))
        }
        None => e.to_string(),
    }
}

/// Minimal newline-JSON client for one nless control socket.
struct ControlClient {
    path: String,
    timeout: f64,
    next_id: u64,
}

impl ControlClient {
    fn new(path: &str) -> Self {
        ControlClient { path: path.into(), timeout: SOCKET_TIMEOUT_S, next_id: 0 }
    }

    fn call(&mut self, method: &str, params: Option<J>) -> Result<J, String> {
        self.next_id += 1;
        let params = params.filter(|p| p.as_object().is_some_and(|m| !m.is_empty())).unwrap_or(json!({}));
        let mut req = json!({"id": self.next_id, "method": method, "params": params});
        if let Some(n) = CLIENT_NAME.with(|n| n.borrow().clone()) {
            req["agent"] = J::String(n);
        }
        let sock = UnixStream::connect(&self.path).map_err(|e| format!("cannot connect to {}: {}", self.path, os_error(&e)))?;
        let t = Some(Duration::from_secs_f64(self.timeout));
        let _ = sock.set_read_timeout(t);
        let _ = sock.set_write_timeout(t);
        let mut line = pyjson::dumps(&req, pyjson::DEFAULT);
        line.push('\n');
        (&sock).write_all(line.as_bytes()).map_err(|e| os_error(&e))?;
        let mut reply = Vec::new();
        BufReader::new(&sock).read_until(b'\n', &mut reply).map_err(|e| match e.kind() {
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut => "timed out".to_string(),
            _ => os_error(&e),
        })?;
        if reply.is_empty() {
            return Err("nless closed the connection".into());
        }
        let resp: J = serde_json::from_slice(&reply).map_err(|e| e.to_string())?;
        if let Some(err) = resp.get("error") {
            return Err(match err.get("message") {
                Some(J::String(s)) => s.clone(),
                Some(v) => v.to_string(),
                None => "unknown error".into(),
            });
        }
        resp.get("result").cloned().ok_or_else(|| "'result'".to_string())
    }
}

/// Live nless instances: [{path, ...ping info}].  Drops stale sockets.
pub fn discover() -> Vec<Map<String, J>> {
    let dir = socket_dir();
    sweep_stale_sockets(&dir);
    let mut paths: Vec<String> = std::fs::read_dir(&dir)
        .map(|r| {
            r.flatten()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .filter(|n| n.ends_with(".sock") && !n.starts_with('.'))
                .map(|n| format!("{dir}/{n}"))
                .collect()
        })
        .unwrap_or_default();
    paths.sort();
    let mut found = vec![];
    for path in paths {
        let mut c = ControlClient::new(&path);
        c.timeout = 2.0;
        let Ok(J::Object(info)) = c.call("ping", None) else { continue };
        let mut m = Map::new();
        m.insert("path".into(), J::String(path));
        m.extend(info);
        found.push(m);
    }
    found
}

fn client_for(pid: Option<&J>) -> Result<(ControlClient, Map<String, J>), String> {
    let instances = discover();
    if instances.is_empty() {
        return Err("no running nless sessions found. Ask the user to start one with `nless --listen <file>` (or `cmd | nless --listen`).".into());
    }
    let path = |i: &Map<String, J>| i["path"].as_str().unwrap_or_default().to_string();
    match pid {
        None | Some(J::Null) => {
            if instances.len() > 1 {
                let pids: Vec<String> = instances.iter().map(|i| i["pid"].to_string()).collect();
                return Err(format!("multiple nless sessions running (pids: {}); pass 'pid'", pids.join(", ")));
            }
            let inst = instances.into_iter().next().unwrap();
            Ok((ControlClient::new(&path(&inst)), inst))
        }
        Some(p) => {
            for inst in instances {
                if inst.get("pid").is_some_and(|v| v.as_f64() == p.as_f64() && p.is_number()) {
                    return Ok((ControlClient::new(&path(&inst)), inst));
                }
            }
            Err(format!("no nless session with pid {}", py_str(p)))
        }
    }
}

fn py_str(v: &J) -> String {
    match v {
        J::String(s) => s.clone(),
        J::Null => "None".into(),
        J::Bool(true) => "True".into(),
        J::Bool(false) => "False".into(),
        o => o.to_string(),
    }
}

fn truthy(v: &J) -> bool {
    match v {
        J::Null => false,
        J::Bool(b) => *b,
        J::Number(n) => n.as_f64().is_some_and(|f| f != 0.0),
        J::String(s) => !s.is_empty(),
        J::Array(a) => !a.is_empty(),
        J::Object(o) => !o.is_empty(),
    }
}

fn pick(args: &Map<String, J>, keys: &[&str]) -> J {
    J::Object(keys.iter().filter_map(|k| args.get(*k).map(|v| (k.to_string(), v.clone()))).collect())
}

fn get(args: &Map<String, J>, k: &str) -> J {
    args.get(k).cloned().unwrap_or(J::Null)
}

fn call_tool(name: &str, args: &Map<String, J>) -> Result<J, String> {
    if name == "nless_list_sessions" {
        let mut out = vec![];
        for inst in discover() {
            let result = ControlClient::new(inst["path"].as_str().unwrap_or_default()).call("list_tabs", None)?;
            let mut m = Map::new();
            m.insert("pid".into(), inst["pid"].clone());
            let version = inst.get("version").and_then(J::as_str).unwrap_or("unknown");
            m.insert("version".into(), J::String(version.into()));
            if let Some(w) = version_warning(version) {
                m.insert("warning".into(), J::String(w));
            }
            if let J::Object(r) = result {
                m.extend(r);
            }
            out.push(J::Object(m));
        }
        return Ok(J::Array(out));
    }
    let (mut client, info) = client_for(args.get("pid"))?;
    let Some(&(_, method)) = TOOL_METHODS.iter().find(|(t, _)| *t == name) else {
        return Err(format!("unknown tool: {name}"));
    };
    if let Some(e) = unsupported(&info, name, method) {
        return Err(e);
    }
    // a session from before `ping` listed its methods says only this
    let explain = |e: String| if e.starts_with("unknown method") { format!("{e}: {}", too_old(&info, name)) } else { e };
    tool_call(name, args, &mut client).map_err(explain)
}

fn tool_call(name: &str, args: &Map<String, J>, client: &mut ControlClient) -> Result<J, String> {
    // the tab a tool is about, with its group when that is given
    let at = |more: J| {
        let mut p = Map::new();
        p.insert("tab".into(), get(args, "tab"));
        p.extend(args.get("group").map(|g| ("group".to_string(), g.clone())));
        if let J::Object(m) = more {
            p.extend(m);
        }
        J::Object(p)
    };
    match name {
        "nless_get_view" => {
            let more = args.get("accounting").map_or(json!({}), |a| json!({"accounting": truthy(a)}));
            client.call("get_view", Some(at(more)))
        }
        "nless_get_rows" => client.call("get_rows", Some(pick(args, &["group", "tab", "offset", "limit", "columns"]))),
        "nless_create_view" => {
            let mut p = Map::new();
            p.insert("spec".into(), pick(args, &SPEC_KEYS));
            p.insert("focus".into(), args.get("focus").cloned().unwrap_or(J::Bool(true)));
            if let Some(s) = args.get("source_tab") {
                p.insert("source_tab".into(), s.clone());
            }
            for k in ["group", "delimiter", "header"] {
                p.extend(args.get(k).map(|v| (k.to_string(), v.clone())));
            }
            client.call("create_view", Some(J::Object(p)))
        }
        "nless_close_tab" => client.call("close_tab", Some(at(json!({})))),
        "nless_rename_tab" => {
            client.call("rename_tab", Some(at(json!({"name": get(args, "name")}))))
        }
        "nless_highlight" => {
            client.call("highlight", Some(pick(args, &["group", "tab", "pattern", "column", "color", "scope", "remove"])))
        }
        "nless_show_row" => {
            let keys = ["row", "pattern", "column", "where", "occurrence", "cursor_column", "note", "focus", "mark", "clear"];
            client.call("show_row", Some(at(pick(args, &keys))))
        }
        "nless_get_unparsed" => client.call("get_unparsed", Some(pick(args, &["group", "tab", "offset", "limit"]))),
        "nless_set_delimiter" => client.call("set_delimiter", Some(at(pick(args, &["delimiter", "header"])))),
        "nless_disconnect" => client.call("disconnect", Some(at(json!({})))),
        "nless_export_recipe" => client.call("export_recipe", Some(at(json!({})))),
        "nless_focus_tab" => client.call("focus_tab", Some(at(json!({})))),
        _ => Err(format!("unknown tool: {name}")),
    }
}

/// Handle one JSON-RPC message; None for notifications.
pub fn handle_message(msg: &Map<String, J>) -> Option<J> {
    let method = msg.get("method");
    let id = msg.get("id").cloned().unwrap_or(J::Null);
    if id.is_null() {
        return None; // notification (e.g. notifications/initialized)
    }
    let ok = |result: J| Some(json!({"jsonrpc": "2.0", "id": id, "result": result}));
    let params = msg.get("params").filter(|p| truthy(p)).cloned().unwrap_or(json!({}));
    match method.and_then(J::as_str) {
        Some("initialize") => {
            let info = |k: &str| params.get("clientInfo")?.get(k)?.as_str().filter(|s| !s.trim().is_empty()).map(str::to_string);
            CLIENT_NAME.with(|n| *n.borrow_mut() = info("title").or_else(|| info("name")));
            let requested = params.get("protocolVersion").and_then(J::as_str);
            let version = requested.filter(|r| SUPPORTED_PROTOCOL_VERSIONS.contains(r)).unwrap_or(DEFAULT_PROTOCOL_VERSION);
            ok(json!({
                "protocolVersion": version,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "nless", "version": env!("CARGO_PKG_VERSION")},
                "instructions": INSTRUCTIONS,
            }))
        }
        Some("ping") => ok(json!({})),
        Some("tools/list") => {
            let tools: J = serde_json::from_str(TOOLS).expect("mcp_tools.json");
            ok(json!({"tools": tools}))
        }
        Some("tools/call") => {
            let name = params.get("name").and_then(J::as_str).unwrap_or("");
            let args = match params.get("arguments") {
                Some(J::Object(m)) => m.clone(),
                _ => Map::new(),
            };
            let (text, is_error) = match call_tool(name, &args) {
                Ok(r) => (pyjson::dumps(&r, pyjson::Opts { ensure_ascii: false, ..pyjson::indented(1) }), false),
                Err(e) => (e, true),
            };
            ok(json!({"content": [{"type": "text", "text": text}], "isError": is_error}))
        }
        _ => {
            let shown = method.map(py_str).unwrap_or_else(|| "None".into());
            Some(json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32601, "message": format!("method not found: {shown}")}}))
        }
    }
}

fn main() {
    let stdin = std::io::stdin();
    let mut out = std::io::stdout().lock();
    for line in stdin.lock().lines() {
        let Ok(line) = line else { break };
        if line.trim().is_empty() {
            continue;
        }
        // Python parses the line with its newline
        let line = format!("{line}\n");
        let resp = match serde_json::from_str::<J>(&line) {
            Err(e) => Some(json!({"jsonrpc": "2.0", "id": null, "error": {"code": -32700, "message": format!("parse error: {}", pyjson::error_text(&e, &line))}})),
            Ok(J::Object(m)) => handle_message(&m),
            Ok(_) => None,
        };
        if let Some(r) = resp {
            let _ = writeln!(out, "{}", pyjson::dumps(&r, pyjson::DEFAULT));
            let _ = out.flush();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn handle(line: &str) -> Option<String> {
        let J::Object(m) = serde_json::from_str::<J>(line).unwrap() else { panic!() };
        handle_message(&m).map(|r| pyjson::dumps(&r, pyjson::DEFAULT))
    }

    #[test]
    fn protocol_messages() {
        let init = handle(r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05"}}"#).unwrap();
        assert!(init.starts_with(r#"{"jsonrpc": "2.0", "id": 1, "result": {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}}, "serverInfo": {"name": "nless", "version": ""#));
        let old = handle(r#"{"jsonrpc":"2.0","id":2,"method":"initialize","params":{"protocolVersion":"1999"}}"#).unwrap();
        assert!(old.contains(r#""protocolVersion": "2025-06-18""#));
        assert_eq!(handle(r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#), None);
        assert_eq!(handle(r#"{"id":3,"method":"ping"}"#).unwrap(), r#"{"jsonrpc": "2.0", "id": 3, "result": {}}"#);
        assert_eq!(
            handle(r#"{"id":4,"method":"nope"}"#).unwrap(),
            r#"{"jsonrpc": "2.0", "id": 4, "error": {"code": -32601, "message": "method not found: nope"}}"#
        );
        assert_eq!(
            handle(r#"{"id":5}"#).unwrap(),
            r#"{"jsonrpc": "2.0", "id": 5, "error": {"code": -32601, "message": "method not found: None"}}"#
        );
        let tools = handle(r#"{"id":6,"method":"tools/list"}"#).unwrap();
        for name in ["nless_list_sessions", "nless_create_view", "nless_highlight", "nless_export_recipe", "nless_focus_tab", "nless_show_row", "nless_get_unparsed", "nless_set_delimiter", "nless_disconnect"] {
            assert!(tools.contains(&format!(r#""name": "{name}""#)), "{name}");
        }
    }

    #[test]
    fn each_tool_has_a_method_of_the_server() {
        let tools: J = serde_json::from_str(TOOLS).unwrap();
        let mut names: Vec<&str> = tools.as_array().unwrap().iter().map(|t| t["name"].as_str().unwrap()).collect();
        let mut mapped: Vec<&str> = TOOL_METHODS.iter().map(|(t, _)| *t).collect();
        names.sort();
        mapped.sort();
        assert_eq!(names, mapped);
        for (tool, method) in TOOL_METHODS {
            assert!(control_methods::METHODS.contains(&method), "{tool}: {method}");
        }
    }

    #[test]
    fn versions_are_compared() {
        assert!(version_key("2.1.10") > version_key("2.1.9"));
        assert!(version_key("2.2.0") > version_key("2.1.99"));
        assert_eq!(version_warning(VERSION), None);
        let newer = version_warning("99.0.0").unwrap();
        assert!(newer.contains("99.0.0") && newer.contains(VERSION) && newer.contains("restart the MCP server"), "{newer}");
        let older = version_warning("0.1.0").unwrap();
        assert!(older.contains("0.1.0") && older.contains("start it again with `nless --listen`"), "{older}");
    }

    #[test]
    fn a_tool_the_session_lacks_names_both_versions() {
        let info = |methods: J| {
            let mut m = Map::new();
            m.insert("pid".into(), json!(42));
            m.insert("version".into(), json!("2.0.0"));
            if !methods.is_null() {
                m.insert("methods".into(), methods);
            }
            m
        };
        let old = info(json!(["ping", "list_tabs", "get_view"]));
        assert_eq!(unsupported(&old, "nless_get_view", "get_view"), None);
        let e = unsupported(&old, "nless_show_row", "show_row").unwrap();
        assert!(e.contains("pid 42") && e.contains("version 2.0.0") && e.contains("nless_show_row") && e.contains(VERSION), "{e}");
        // a session too old to list its methods is let through: its error is explained instead
        assert_eq!(unsupported(&info(J::Null), "nless_show_row", "show_row"), None);
    }

    #[test]
    fn python_parse_errors() {
        for (text, want) in [
            ("{bad json\n", "Expecting property name enclosed in double quotes: line 1 column 2 (char 1)"),
            ("{\"a\":\n", "Expecting value: line 2 column 1 (char 6)"),
            ("nul\n", "Expecting value: line 1 column 1 (char 0)"),
            ("{\"a\":1,}\n", "Illegal trailing comma before end of object: line 1 column 7 (char 6)"),
            ("{\"a\":1} x\n", "Extra data: line 1 column 9 (char 8)"),
            ("{\"a\"\n", "Expecting ':' delimiter: line 2 column 1 (char 5)"),
            ("{\"a\":1,\n", "Expecting property name enclosed in double quotes: line 2 column 1 (char 8)"),
        ] {
            let e = serde_json::from_str::<J>(text).unwrap_err();
            assert_eq!(pyjson::error_text(&e, text), want, "{text:?}");
        }
    }
}
