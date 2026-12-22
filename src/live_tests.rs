//! Tests that feed an app by hand: batches arriving over time, requests
//! from an agent, saved state applied to an open tab.

use crate::app::{App, Tab};
use crate::delimiter::Delimiter;
use crate::golden::fresh_config;
use crate::input::{Event, now};
use crate::reconcile::options;

/// An app on one input that the test feeds.
pub struct Live {
    pub app: App,
    pub source: usize,
    pub _home: tempfile::TempDir,
}

pub fn live(args: &[&str]) -> Live {
    let home = fresh_config();
    let mut app = App::new(options(args), false);
    app.size = crate::golden::SIZE;
    let source = app.open_hand_fed("events");
    Live { app, source, _home: home }
}

impl Live {
    pub fn send<S: AsRef<str>>(&self, lines: &[S], at: f64) {
        let lines = lines.iter().map(|l| l.as_ref().to_string()).collect();
        self.app.tx.send(Event::Lines { source: self.source, lines, at }).unwrap();
    }

    pub fn turn(&mut self) {
        self.app.pump();
        self.app.settle();
    }

    /// One batch, old enough that a first one is not held back for more.
    pub fn feed<S: AsRef<str>>(&mut self, lines: &[S]) {
        self.send(lines, now() - 1.0);
        self.turn();
    }

    /// One batch from just now.
    pub fn feed_now<S: AsRef<str>>(&mut self, lines: &[S]) {
        self.send(lines, now());
        self.turn();
    }

    pub fn finish(&mut self) {
        self.app.tx.send(Event::Done { source: self.source, error: None }).unwrap();
        self.turn();
    }

    pub fn tab(&self, i: usize) -> &Tab {
        &self.app.groups[0].tabs[i]
    }

    pub fn columns(&self, i: usize) -> Vec<String> {
        self.app.view_rows(self.tab(i)).0
    }

    pub fn rows(&self, i: usize) -> Vec<Vec<String>> {
        self.app.view_rows(self.tab(i)).1
    }

    fn delimiter(&self) -> &Delimiter {
        self.tab(0).parse.delimiter().expect("a delimiter")
    }

    fn skipped(&self) -> usize {
        crate::ingest::skipped(self.app.data_of(self.tab(0)), self.tab(0).buf.as_ref().unwrap().table).0
    }

    fn header(&self) -> &str {
        self.app.data_of(self.tab(0)).lines.get(self.tab(0).parse.header.unwrap() as usize)
    }

    fn notices(&self) -> Vec<String> {
        self.app.toasts.iter().map(|t| t.text.clone()).collect()
    }
}

fn v(cells: &[&str]) -> Vec<String> {
    cells.iter().map(|c| c.to_string()).collect()
}

// ── batches over time ───────────────────────────────────────────────

mod streaming {
    use super::*;

    const K8S: [&str; 7] = [
        "NAMESPACE      LAST SEEN   TYPE      REASON",
        "payments       40s         Warning   BackOff",
        "auth           12s         Normal    Pulled",
        "payments       39s         Normal    Started",
        "argocd         45s         Normal    Pulled",
        "auth           11s         Warning   BackOff",
        "payments       38s         Normal    Pulled",
    ];

    const QUOTED: [&str; 6] = [
        "id,name,city,description,status",
        r#"1,"Smith, John","New York City","Works in finance dept",active"#,
        r#"2,"Doe, Jane","San Francisco","Leads the engineering team here",active"#,
        r#"3,"Brown, Bob","Los Angeles","Senior VP of operations dept",inactive"#,
        r#"4,"Wilson, Carol","Chicago","Managing director for sales",active"#,
        r#"5,"Davis, Eve","Seattle","Principal engineer in platform",active"#,
    ];

    fn is(d: &Delimiter, s: &str) -> bool {
        matches!(d, Delimiter::Str(x) if x == s)
    }

    #[test]
    fn rows_add_up_over_batches() {
        let mut l = live(&[]);
        l.feed(&["name,age", "Alice,30"]);
        assert!(is(l.delimiter(), ","));
        assert_eq!(l.rows(0).len(), 1);
        l.feed(&["Bob,25", "Cy,41"]);
        assert_eq!(l.rows(0), [v(&["Alice", "30"]), v(&["Bob", "25"]), v(&["Cy", "41"])]);
        for i in 0..10 {
            l.feed_now(&[format!("n{i},{i}")]);
            assert_eq!(l.columns(0), ["name", "age"]);
            assert_eq!(l.rows(0).len(), 4 + i);
        }
        assert_eq!(l.rows(0)[12], ["n9", "9"]);
        assert_eq!(l.skipped(), 0);
    }

    #[test]
    fn each_delimiter_streams() {
        for (d, lines) in [("\t", ["a\tb", "1\t2", "3\t4"]), ("|", ["a|b", "1|2", "3|4"]), (",", ["a,b", "1,2", "3,4"])] {
            let mut l = live(&[]);
            l.feed(&lines[..2]);
            l.feed(&lines[2..]);
            assert!(is(l.delimiter(), d), "{d:?}: {:?}", l.delimiter());
            assert_eq!(l.rows(0), [v(&["1", "2"]), v(&["3", "4"])]);
        }
        let mut l = live(&["-d", ","]);
        l.feed(&["a b,c d", "1 1,2 2"]);
        assert_eq!(l.columns(0), ["a b", "c d"]);
        let mut l = live(&["-d", "json"]);
        l.feed(&[r#"{"a": 1, "b": "x"}"#]);
        l.feed(&[r#"{"a": 2, "b": "y"}"#]);
        assert_eq!(l.columns(0), ["a", "b"]);
        assert_eq!(l.rows(0), [v(&["1", "x"]), v(&["2", "y"])]);
        let mut l = live(&["--raw"]);
        l.feed(&["one", "two"]);
        l.feed(&["three, four"]);
        assert_eq!(l.tab(0).rows(), 3);
        assert!(l.tab(0).raw());
    }

    #[test]
    fn a_large_batch_is_complete() {
        let mut l = live(&[]);
        let lines: Vec<String> = std::iter::once("id,name".to_string()).chain((0..60_000).map(|i| format!("{i},n{i}"))).collect();
        l.feed(&lines);
        let rows = l.rows(0);
        assert_eq!(rows.len(), 60_000);
        assert_eq!(rows[59_999], ["59999", "n59999"]);
    }

    #[test]
    fn a_column_is_as_wide_as_its_widest_cell() {
        let mut l = live(&[]);
        l.feed(&["name,age", "Al,1"]);
        l.app.ensure_widths();
        l.feed(&["Bartholomew,2"]);
        let mut term = ratatui::Terminal::new(ratatui::backend::TestBackend::new(140, 24)).unwrap();
        l.finish();
        crate::golden::settle(&mut l.app, &mut term);
        let text: String = term.backend().buffer().content().iter().map(|c| c.symbol()).collect();
        assert!(text.contains("Bartholomew"));
    }

    /// (After a first batch that settles the reading: fewer lines are read
    /// again with the row, as they would be in a file.)
    #[test]
    fn a_row_that_does_not_fit_is_left_out() {
        let mut l = live(&[]);
        let mut lines = vec!["a,b,c".to_string()];
        lines.extend((0..crate::ingest::FIRST_BATCH_LINES).map(|i| format!("{i},2,3")));
        l.feed(&lines);
        l.feed(&["only,two"]);
        assert_eq!(l.rows(0).len(), crate::ingest::FIRST_BATCH_LINES);
        assert_eq!(l.skipped(), 1);
    }

    /// Quoted text full of spaces must not read as space-aligned columns,
    /// however few lines the first batch has.
    #[test]
    fn comma_wins_over_spaces_in_quoted_cells() {
        for first in 1..=QUOTED.len() {
            let mut l = live(&[]);
            l.feed(&QUOTED[..first]);
            for line in &QUOTED[first..] {
                l.feed_now(&[line]);
            }
            l.finish();
            assert!(is(l.delimiter(), ","), "first batch of {first}: {:?}", l.delimiter());
            assert_eq!(l.rows(0).len(), 5, "first batch of {first}");
            assert_eq!(l.rows(0)[0][1], "Smith, John");
        }
        // one line at a time, all fresh: held back until there is enough
        let mut l = live(&[]);
        for line in QUOTED {
            l.feed_now(&[line]);
        }
        l.finish();
        assert!(is(l.delimiter(), ","));
        assert_eq!(l.rows(0).len(), 5);
    }

    #[test]
    fn grouped_from_the_start() {
        let mut l = live(&["-u", "NAMESPACE"]);
        l.send(&K8S[..3], now() - 1.0);
        l.send(&K8S[3..], now());
        l.turn();
        assert!(matches!(l.delimiter(), Delimiter::DoubleSpace));
        assert_eq!(l.header(), K8S[0]);
        assert_eq!(l.skipped(), 0);
        let mut counts: Vec<Vec<String>> = l.rows(0).iter().map(|r| r[..2].to_vec()).collect();
        counts.sort();
        assert_eq!(counts, [v(&["1", "argocd"]), v(&["2", "auth"]), v(&["3", "payments"])]);
    }

    /// The share of odd lines is of the lines, not of the groups.
    #[test]
    fn a_few_odd_lines_among_few_groups_keep_the_layout() {
        let mut l = live(&["-u", "NAMESPACE"]);
        let mut lines = K8S.to_vec();
        for _ in 0..5 {
            lines.extend(&K8S[1..]);
        }
        l.feed(&lines);
        l.feed_now(&["payments 1s Normal Pulled"; 3]);
        assert!(matches!(l.delimiter(), Delimiter::DoubleSpace));
        assert_eq!(l.header(), K8S[0]);
    }

    #[test]
    fn command_line_names_ignore_case() {
        let mut l = live(&["-u", "namespace", "-f", "type=Normal", "-s", "Namespace=asc"]);
        l.feed(&K8S);
        let b = l.tab(0).buf.as_ref().unwrap();
        assert_eq!(b.unique, ["NAMESPACE"]);
        assert_eq!(b.sort, Some(("NAMESPACE".into(), false)));
        let rows: Vec<Vec<String>> = l.rows(0).iter().map(|r| r[..2].to_vec()).collect();
        assert_eq!(rows, [v(&["1", "argocd"]), v(&["1", "auth"]), v(&["2", "payments"])]);
        assert_eq!(l.notices(), Vec::<String>::new());
    }

    #[test]
    fn an_exact_name_wins_and_a_tie_is_refused() {
        let mut l = live(&["-u", "ID", "-u", "team"]);
        l.feed(&["id,ID,Team,TEAM", "1,x,a,p", "2,x,a,q"]);
        assert_eq!(l.tab(0).buf.as_ref().unwrap().unique, ["ID"]);
        assert_eq!(l.rows(0).len(), 1);
        let n = l.notices();
        assert!(n.len() == 1 && n[0].contains("'team'"), "{n:?}");
    }

    #[test]
    fn unknown_names_are_reported() {
        let mut l = live(&["-u", "nope", "-s", "nada=asc"]);
        l.feed(&K8S);
        let b = l.tab(0).buf.as_ref().unwrap();
        assert!(b.unique.is_empty() && b.sort.is_none());
        assert_eq!(l.rows(0).len(), 6);
        assert_eq!(l.skipped(), 0);
        let text = l.notices().join(" ");
        assert!(text.contains("'nope'") && text.contains("'nada'") && text.contains("NAMESPACE"), "{text}");

        let mut l = live(&["-f", "nope=x"]);
        l.feed(&K8S);
        assert!(l.rows(0).is_empty());
        assert!(l.notices().iter().any(|n| n.contains("'nope'")));
    }

    /// `D` offers layouts that do not fit the lines too, by name, and goes back.
    #[test]
    fn the_layout_picker_offers_everything() {
        let mut l = live(&[]);
        crate::logformats::save_custom_format("Pod logs", r"(?P<pod>\S+)\s+(?P<container>\S+)\s+(?P<rest>.*)").unwrap();
        l.feed(&["id,first name,home town,team", "1,Ann Lee,New York,red", "2,Bo Ray,San Jose,blue"]);
        assert!(matches!(l.delimiter(), Delimiter::Str(s) if s == ","));
        let pick = |l: &mut Live, typed: &str| {
            crate::actions::run(&mut l.app, "delimiter");
            assert!(l.app.prompt.as_ref().unwrap().input.value_of("Syslog (RFC 3164)").is_some());
            for c in typed.chars() {
                let k = if c == ' ' { "space".to_string() } else { c.to_string() };
                l.app.on_event(crossterm::event::Event::Key(crate::golden::key_event(&k)));
            }
            l.app.on_event(crossterm::event::Event::Key(crate::golden::key_event("enter")));
            l.turn();
        };
        // a name in another case is the name
        pick(&mut l, "pod logs");
        assert_eq!(l.columns(0), ["pod", "container", "rest"]);
        assert_eq!(l.tab(0).parse.name.as_deref(), Some("Pod logs"));
        pick(&mut l, ",");
        assert_eq!(l.columns(0), ["id", "first name", "home town", "team"]);
        assert_eq!(l.rows(0).len(), 2);
        // Enter on nothing typed changes nothing
        pick(&mut l, "");
        assert!(matches!(l.delimiter(), Delimiter::Str(s) if s == ","));
    }

    /// `D` lists everything by confidence, also what nless did not pick.
    #[test]
    fn the_layout_picker_is_sorted_by_confidence() {
        let mut l = live(&[]);
        l.feed(&["this, is, a, test", "this, is, a, vest", "I, say, this, injest", "lol, hello, my, chest"]);
        assert!(matches!(l.delimiter(), Delimiter::Str(s) if s == ","));
        let (options, _) = crate::layout::line_choices(&l.app, &[]);
        let percent: Vec<u32> = options.iter().map(|o| o.1.split_once('%').unwrap().0.trim().parse().unwrap()).collect();
        assert!(percent.is_sorted_by(|a, b| a >= b), "{percent:?}");
        let at = |name: &str| options.iter().position(|o| o.0 == name).unwrap();
        assert_eq!(at(","), 0);
        assert!(percent[at("space")] >= 60 && at("space") < at("\\t"));
        assert!(at("Syslog (RFC 3164)") > at("space"));
    }

    /// Two saved formats that both match: the one with more columns is surer.
    #[test]
    fn more_columns_make_a_saved_format_surer() {
        let mut l = live(&[]);
        crate::logformats::save_custom_format("n", "(?P<msg>.*),(?P<msg2>.*)").unwrap();
        crate::logformats::save_custom_format("m", "(?P<msg1>.*),(?P<msg2>.*),(?P<msg3>.*),(?P<msg4>.*)").unwrap();
        l.feed(&["this, is, a, test", "this, is, a, vest", "I, say, this, injest", "lol, hello, my, chest"]);
        assert_eq!(l.tab(0).parse.name.as_deref(), Some("m"));
        let (options, _) = crate::layout::line_choices(&l.app, &[]);
        assert_eq!((options[0].0.as_str(), options[0].1.as_str()), ("m", "97%: msg1, msg2, msg3, msg4 (current)"));
        assert_eq!((options[1].0.as_str(), &options[1].1[..4]), ("n", "94%:"));
    }

    /// `d` lists its choices rated on the column, and a `kv` or `json`
    /// split takes the keys of all of it, not of the cell alone.
    #[test]
    fn a_column_split_takes_every_key() {
        let mut l = live(&["-d", "|"]);
        l.feed(&["id|detail", "1|user=ann action=login", "2|job=sync ms=9", "3|user=bo ms=4"]);
        let key = |l: &mut Live, k: &str| {
            l.app.on_event(crossterm::event::Event::Key(crate::golden::key_event(k)));
            l.turn();
        };
        key(&mut l, "l");
        key(&mut l, "d");
        let p = l.app.prompt.as_ref().unwrap();
        assert_eq!(p.input.items()[0], "kv");
        assert_eq!(p.input.description(0).unwrap(), "95%: key=value: user, action, job, ms");
        assert!(!p.input.items().contains(&"raw".to_string()), "raw splits no column");
        l.app.on_event(crossterm::event::Event::Paste("kv".into()));
        key(&mut l, "enter");
        let names: Vec<String> = l.columns(0).into_iter().filter(|c| c != "detail.ms").collect();
        assert!(["user", "action", "job", "ms"].iter().all(|k| names.contains(&k.to_string())), "{names:?}");
        let at = |l: &Live, c: &str| l.columns(0).iter().position(|n| n == c).unwrap();
        assert_eq!(l.rows(0)[1][at(&l, "job")], "sync");
        // json, from a row whose object has other keys
        let mut l = live(&["-d", "|"]);
        l.feed(&["id|doc", r#"1|{"a": 1}"#, r#"2|{"b": 2}"#, r#"3|{"a": 3}"#]);
        key(&mut l, "l");
        key(&mut l, "d");
        assert_eq!(l.app.prompt.as_ref().unwrap().input.items()[0], "json");
        l.app.on_event(crossterm::event::Event::Paste("json".into()));
        key(&mut l, "enter");
        assert_eq!(l.rows(0)[1][at(&l, "doc.b")], "2");
    }

    /// `d` takes a log format by name, for a log behind a prefix.
    #[test]
    fn a_column_is_split_by_a_log_format() {
        let hap = |i: usize| {
            format!(
                "192.0.2.{i}:33317 [06/Feb/2009:12:14:14.655] http-in static/srv1 10/0/30/69/109 200 2750 - - ---- 1/1/1/1/0 0/0 \"GET /p/{i} HTTP/1.1\""
            )
        };
        let line = |i: usize, s: &str| format!("pod-{i} haproxy {s}");
        let mut l = live(&["-d", r"(?P<pod>\S+) (?P<status>\S+) (?P<message>.*)"]);
        let notice = "[NOTICE]   (1) : see 192.0.2.1:1 [x]";
        l.feed(&[line(0, notice), line(1, &hap(1)), line(2, &hap(2))]);
        let key = |l: &mut Live, k: &str| {
            l.app.on_event(crossterm::event::Event::Key(crate::golden::key_event(k)));
            l.turn();
        };
        key(&mut l, "$");
        key(&mut l, "d");
        let (formats, matching) = crate::layout::column_formats(&l.app);
        assert_eq!((formats[0].0.as_str(), matching), ("HAProxy HTTP", 2), "and \"HAProxy\", which reads TCP lines too");
        for c in "haproxy http".chars() {
            key(&mut l, if c == ' ' { "space".to_string() } else { c.to_string() }.as_str());
        }
        key(&mut l, "enter");
        let at = |l: &Live, c: &str| l.columns(0).iter().position(|n| n == c).unwrap_or_else(|| panic!("{c} in {:?}", l.columns(0)));
        // the name in use gets the column's name in front
        let (path, status, message) = (at(&l, "path"), at(&l, "message.status"), at(&l, "message"));
        let rows = l.rows(0);
        assert_eq!((rows[0][path].as_str(), rows[0][message].as_str()), ("", notice));
        assert_eq!((rows[2][path].as_str(), rows[2][status].as_str()), ("/p/2", "200"));
        l.feed(&[line(3, &hap(3)), line(4, notice)]);
        let rows = l.rows(0);
        assert_eq!(rows.iter().map(|r| r[path].as_str()).collect::<Vec<_>>(), ["", "/p/1", "/p/2", "/p/3", ""]);
        assert_eq!(rows[3][at(&l, "client_ip")], "192.0.2.3");
    }

    /// `P` on a log behind a prefix: the prefix and the format in one, with
    /// the lines the format does not match kept.
    #[test]
    fn a_wrapped_format_is_offered_and_streams() {
        let line = |i: usize| {
            format!(
                "lb-0 haproxy 192.0.2.{i}:33317 [06/Feb/2009:12:14:14.655] http-in static/srv1 10/0/30/69/109 200 2750 - - ---- 1/1/1/1/0 0/0 \"GET /p/{i} HTTP/1.1\""
            )
        };
        let notice = "lb-0 haproxy [NOTICE]   (1) : Loading success.".to_string();
        let mut l = live(&[]);
        let mut first: Vec<String> = (1..20).map(line).collect();
        first.insert(0, notice.clone());
        l.feed(&first);
        let key = |l: &mut Live, k: &str| {
            l.app.on_event(crossterm::event::Event::Key(crate::golden::key_event(k)));
            l.turn();
        };
        key(&mut l, "D");
        let p = &l.app.prompt.as_ref().unwrap().input;
        let top = format!("{} {}", p.items()[0], p.description(0).unwrap());
        assert!(top.contains("stern + HAProxy HTTP ") && top.contains(": pod, container, "), "{top}");
        key(&mut l, "down");
        key(&mut l, "enter");
        l.feed(&[line(20), notice]);
        let at = |c: &str| l.columns(0).iter().position(|n| n == c).unwrap();
        let (pod, path, unparsed) = (at("pod"), at("path"), at("unparsed"));
        let rows = l.rows(0);
        assert_eq!(rows.len(), 22);
        assert!(rows.iter().all(|r| r[pod] == "lb-0"));
        assert_eq!((rows[20][path].as_str(), rows[20][unparsed].as_str()), ("/p/20", ""));
        for r in [&rows[0], &rows[21]] {
            assert_eq!((r[path].as_str(), r[unparsed].as_str()), ("", "[NOTICE]   (1) : Loading success."));
        }
    }

    /// Lines from `stern` open as pod, container and message, with no `P`:
    /// one pod and a container with a hyphen in its name used to be read by a
    /// pattern guessed from the shapes of the two words.
    #[test]
    fn stern_lines_open_as_stern() {
        let words = ["Started request handler for /v1/users", "GET /healthz 200 1ms", "cache miss key=user:42"];
        let plain: Vec<String> = (0..12).map(|i| format!("api-7d9f8b6c5-x2x4q web-server {}", words[i % 3])).collect();
        let mut l = live(&[]);
        l.feed(&plain);
        assert_eq!(l.columns(0), ["pod", "container", "message"]);
        assert_eq!(l.tab(0).parse.name.as_deref(), Some("stern"));
        assert_eq!(l.rows(0)[1], ["api-7d9f8b6c5-x2x4q", "web-server", "GET /healthz 200 1ms"]);
        assert!(l.notices().iter().any(|n| n == "Detected log format: stern"), "{:?}", l.notices());

        // with a known format behind the pod and container, that too
        let spring: Vec<String> = (0..12)
            .map(|i| format!("db-{} app 2026-12-21 10:00:{i:02}.123  INFO 1 --- [main] c.e.demo.Orders : {}", i % 2, words[i % 3]))
            .collect();
        let mut l = live(&[]);
        l.feed(&spring);
        assert_eq!(l.tab(0).parse.name.as_deref(), Some("stern + Spring Boot / Logback"));
        let cols = l.columns(0);
        assert_eq!(cols[..2], ["pod", "container"]);
        assert!(cols.iter().any(|c| c == "logger"), "{cols:?}");
    }

    /// Two words in front of a line are not a pod and a container, and a
    /// table that has pods in its first column is still a table.
    #[test]
    fn what_only_looks_like_stern_is_left_alone() {
        let words: Vec<String> = (0..12).map(|i| format!("alpha beta line {i} of some text, and more")).collect();
        let mut l = live(&[]);
        l.feed(&words);
        assert_ne!(l.columns(0).first().map(String::as_str), Some("pod"));
        assert!(l.tab(0).parse.name.is_none());

        let mut top = vec!["POD NAME CPU(cores) MEMORY(bytes)".to_string()];
        top.extend((0..9).map(|i| format!("api-7d9f8b6c5-x2x4q server{i} {i}m 2{i}Mi")));
        let mut l = live(&[]);
        l.feed(&top);
        assert_eq!(l.columns(0), ["POD", "NAME", "CPU(cores)", "MEMORY(bytes)"]);
    }

    /// A guessed format is saved under the names the user gives its columns.
    #[test]
    fn a_guessed_format_is_saved_with_new_names() {
        let lines = [
            "[job-17] step=compile status=ok took 12s",
            "[job-18] step=test status=fail took 3s and then some",
            "[job-19] step=deploy status=ok",
            "[job-20] step=compile status=ok took 11s at night",
        ];
        let mut l = live(&[]);
        l.feed(&lines);
        assert!(matches!(l.delimiter(), Delimiter::Regex { .. }));
        let before = l.columns(0);
        assert!(before.len() >= 4, "{before:?}");
        let enter = |l: &mut Live, text: &str| {
            for c in text.chars() {
                let k = if c == ' ' { "space".to_string() } else { c.to_string() };
                l.app.on_event(crossterm::event::Event::Key(crate::golden::key_event(&k)));
            }
            l.app.on_event(crossterm::event::Event::Key(crate::golden::key_event("enter")));
            l.turn();
        };
        // it is in use already, so choosing it is how to save it
        crate::actions::run(&mut l.app, "delimiter");
        enter(&mut l, "auto-detected");
        assert_eq!(l.app.prompt.as_ref().unwrap().id, "save_auto_format_input");
        enter(&mut l, "Jobs");
        enter(&mut l, "job id");
        // a name in use is refused, and asked for again
        enter(&mut l, "job_id");
        enter(&mut l, "");
        enter(&mut l, "result");
        l.app.on_event(crossterm::event::Event::Key(crate::golden::key_event("escape")));
        l.turn();
        assert!(l.app.prompt.is_none() && l.app.naming.is_none());
        let mut want = before.clone();
        want[0] = "job_id".into();
        want[2] = "result".into();
        assert_eq!(l.columns(0), want);
        assert_eq!(l.rows(0).len(), 4);
        assert_eq!(l.tab(0).parse.name.as_deref(), Some("Jobs"));
        let saved = crate::logformats::load_custom_formats();
        assert_eq!(saved.len(), 1);
        assert!(matches!(l.delimiter(), Delimiter::Regex { pattern, .. } if *pattern == saved[0].pattern));
        l.feed(&["[job-21] step=test status=ok took 4s"]);
        assert_eq!(l.rows(0).len(), 5);
    }

    /// Highlighting a layout shows it; only Enter applies it.
    #[test]
    fn the_layout_picker_previews() {
        let mut l = live(&[]);
        let mut lines = vec!["id,first name,home town,team".to_string()];
        lines.extend((0..500).map(|i| format!("{i},Ann Lee,New York,red")));
        l.feed(&lines.iter().map(String::as_str).collect::<Vec<_>>());
        l.app.cur_tab_mut().unwrap().row = 300;
        let before = l.columns(0);
        let key = |l: &mut Live, k: &str| {
            l.app.on_event(crossterm::event::Event::Key(crate::golden::key_event(k)));
            crate::layout::refresh(&mut l.app);
        };
        let shown = |l: &Live| {
            let (t, _) = l.app.preview.as_ref()?.shown.as_ref()?;
            Some((t.buf.as_ref().unwrap().names(), t.rows()))
        };
        crate::actions::run(&mut l.app, "delimiter");
        crate::layout::refresh(&mut l.app);
        // nothing is highlighted, and csv is what the tab shows already
        assert_eq!(shown(&l), None);
        for c in "raw".chars() {
            key(&mut l, &c.to_string());
        }
        assert_eq!(shown(&l), Some((vec!["log".to_string(), "_arrival".to_string()], 200)));
        key(&mut l, "escape");
        key(&mut l, "escape");
        assert!(l.app.preview.is_none());
        assert_eq!((l.columns(0), l.rows(0).len(), l.tab(0).row), (before.clone(), 500, 300));
        // choosing the one in use leaves the view as it is
        crate::actions::run(&mut l.app, "delimiter");
        key(&mut l, "down");
        key(&mut l, "enter");
        l.turn();
        assert_eq!((l.columns(0), l.tab(0).row), (before, 300));
    }

    /// A log format is chosen from the `D` list by its name, and previewed
    /// while it is highlighted.
    #[test]
    fn a_log_format_is_chosen_in_the_delimiter_prompt() {
        let mut l = live(&["--raw"]);
        let lines: Vec<String> =
            (0..20).map(|i| format!("Mar  1 12:00:{i:02} web{} sshd[{i}]: Accepted key for user{i}", i % 3)).collect();
        l.feed(&lines);
        let key = |l: &mut Live, k: &str| {
            l.app.on_event(crossterm::event::Event::Key(crate::golden::key_event(k)));
            crate::layout::refresh(&mut l.app);
        };
        crate::actions::run(&mut l.app, "delimiter");
        for c in "syslog".chars() {
            key(&mut l, &c.to_string());
        }
        let first = l.app.prompt.as_ref().unwrap().input.items()[0].clone();
        assert!(first.starts_with("Syslog"), "{first}");
        key(&mut l, "down");
        let (t, _) = l.app.preview.as_ref().unwrap().shown.as_ref().unwrap();
        let shown = t.buf.as_ref().unwrap().names();
        assert!(shown.iter().any(|n| n == "host"), "{shown:?}");
        assert_eq!(l.columns(0)[0], "log");
        key(&mut l, "enter");
        l.turn();
        assert_eq!(l.tab(0).parse.name.as_deref(), Some(first.as_str()));
        assert!(l.columns(0).iter().any(|n| n == "host"));
        assert_eq!(l.rows(0).len(), 20);
        // the name is in the history once, as the format
        crate::actions::run(&mut l.app, "delimiter");
        let h: Vec<String> = l.app.history.for_prompt("delimiter_input").map(str::to_string).collect();
        assert_eq!(h, [first.clone()]);
        let (all, formats) = crate::layout::line_choices(&l.app, &h);
        assert_eq!(all.iter().filter(|a| a.0.starts_with(&first)).count(), 1);
        assert!(formats.contains_key(&first));
    }

    /// The `d` prompt shows the split it would make, on the rows in view.
    #[test]
    fn the_column_prompt_previews() {
        let mut l = live(&["-d", ","]);
        let mut lines = vec!["id,team,path".to_string()];
        lines.extend((0..1000).map(|i| format!("{i},{},/p{i}/q r", if i % 2 == 0 { "red" } else { "blue" })));
        l.feed(&lines);
        let key = |l: &mut Live, k: &str| {
            l.app.on_event(crossterm::event::Event::Key(crate::golden::key_event(k)));
            crate::layout::refresh(&mut l.app);
        };
        let typed = |l: &mut Live, s: &str| {
            l.app.on_event(crossterm::event::Event::Paste(s.to_string()));
            crate::layout::refresh(&mut l.app);
        };
        // the names after the first three, and the cursor row
        let shown = |l: &Live| {
            let (t, d) = l.app.preview.as_ref()?.shown.as_ref()?;
            let b = t.buf.as_ref().unwrap();
            let vis = b.visible();
            Some((
                vis[3..].iter().map(|&c| b.columns[c].name.clone()).collect::<Vec<_>>(),
                vis.iter().map(|&c| b.cell(d, t.row, c).into_owned()).collect::<Vec<_>>(),
                b.len(),
            ))
        };
        let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let before = l.columns(0);
        l.app.cur_tab_mut().unwrap().row = 700;
        key(&mut l, "$");
        key(&mut l, "d");
        assert_eq!(shown(&l), None, "opening the prompt changes nothing");
        // half a regex, then a whole one
        typed(&mut l, r"/(\w+");
        assert_eq!(shown(&l), None);
        typed(&mut l, r")/(?P<rest>.*)");
        let split = s(&["700", "red", "/p700/q r", "p700", "q r"]);
        assert_eq!(shown(&l), Some((s(&["path-1", "rest"]), split.clone(), 200)));
        assert_eq!((l.columns(0), l.rows(0).len()), (before.clone(), 1000));
        // naming its group keeps the preview
        key(&mut l, "enter");
        assert_eq!(shown(&l).unwrap().1, split);
        key(&mut l, "escape");
        key(&mut l, "escape");
        assert!(l.app.preview.is_none());
        assert_eq!((l.columns(0), l.tab(0).row), (before, 700));
        // matches nothing; the start of a name; a delimiter
        for (v, parts) in [(r"(\d+)zzz", None), ("q", None), ("/", Some(s(&["path-1", "path-2", "path-3"])))] {
            key(&mut l, "d");
            typed(&mut l, v);
            assert_eq!(shown(&l).map(|s| s.0), parts, "{v}");
            key(&mut l, "escape");
            key(&mut l, "escape");
        }
        // a highlighted suggestion, without typing
        key(&mut l, "d");
        let at = l.app.prompt.as_ref().unwrap().input.items().iter().position(|i| i == "space").unwrap();
        for _ in 0..=at {
            key(&mut l, "down");
        }
        assert_eq!(shown(&l).unwrap().1[3..], s(&["/p700/q", "r"]));
        key(&mut l, "escape");
        key(&mut l, "escape");
        // a sorted and grouped view keeps its order, counts and aggregates
        l.app.in_place(|t, _| {
            let b = t.buf.as_mut().unwrap();
            b.toggle_unique("team");
            b.sort = Some(("team".into(), false));
        });
        let rows = l.rows(0);
        l.app.cur_tab_mut().unwrap().row = 1;
        key(&mut l, "$");
        key(&mut l, "d");
        typed(&mut l, r"(?P<a>\w)(?P<b>.*)");
        let got = shown(&l).unwrap();
        assert_eq!(rows[1], ["500", "red"]);
        assert_eq!((got.1, got.2), (s(&["500", "red", "r", "ed"]), 2));
        key(&mut l, "enter");
        l.turn();
        assert!(l.app.preview.is_none());
        assert_eq!(l.columns(0).iter().filter(|c| *c == "a" || *c == "b").count(), 2);
    }

    /// The `D` prompt shows the lines under what is typed or highlighted.
    #[test]
    fn the_delimiter_prompt_previews() {
        let mut l = live(&["-d", ","]);
        l.feed(&["id,team", "1 x,red", "2 y,blue"]);
        let key = |l: &mut Live, k: &str| {
            l.app.on_event(crossterm::event::Event::Key(crate::golden::key_event(k)));
            crate::layout::refresh(&mut l.app);
        };
        let typed = |l: &mut Live, s: &str| {
            l.app.on_event(crossterm::event::Event::Paste(s.to_string()));
            crate::layout::refresh(&mut l.app);
        };
        let shown = |l: &Live| {
            let (t, d) = l.app.preview.as_ref()?.shown.as_ref()?;
            let b = t.buf.as_ref().unwrap();
            let names: Vec<String> = b.visible().iter().map(|&c| b.columns[c].name.clone()).collect();
            Some((names.join("|"), b.len(), b.cell(d, b.len() - 1, 0).into_owned()))
        };
        let is = |names: &str, n: usize, cell: &str| Some((names.to_string(), n, cell.to_string()));
        let close = |l: &mut Live| {
            key(l, "escape");
            key(l, "escape");
            assert!(l.app.preview.is_none() && l.app.prompt.is_none());
        };
        key(&mut l, "D");
        assert_eq!(shown(&l), None);
        for (v, want) in [
            ("raw", is("log", 3, "2 y,blue")),
            (r"(?P<n>\d) (?P<rest>.*)", is("n|rest", 2, "2")),
            // in use, no such delimiter, the start of a word, no match, no regex
            (",", None),
            ("|", None),
            ("ra", None),
            (r"(\d{9})", None),
            (r"(\d", None),
        ] {
            typed(&mut l, v);
            assert_eq!(shown(&l), want, "{v}");
            close(&mut l);
            key(&mut l, "D");
        }
        // naming the groups keeps it, under the names so far
        typed(&mut l, r"(\d) (.*)");
        assert_eq!(shown(&l).unwrap().1, 2);
        key(&mut l, "enter");
        typed(&mut l, "num");
        key(&mut l, "enter");
        assert!(shown(&l).unwrap().0.starts_with("num|"));
        close(&mut l);
        assert_eq!(l.columns(0), ["id", "team"]);
        // a highlighted suggestion, then Enter
        key(&mut l, "D");
        let at = l.app.prompt.as_ref().unwrap().input.items().iter().position(|i| i == "raw").unwrap();
        for _ in 0..=at {
            key(&mut l, "down");
        }
        assert_eq!(shown(&l), is("log", 3, "2 y,blue"));
        key(&mut l, "enter");
        assert!(l.app.preview.is_none() && l.tab(0).raw());
    }

    /// `kv` in the `D` prompt: a column for each key in the lines so far.
    #[test]
    fn key_value_lines_are_split_by_d() {
        let mut l = live(&["--raw"]);
        l.feed(&[
            r#"ts=1 level=info msg="started up" user=ann"#,
            "ts=2 level=warn msg=slow ms=900",
            "no pairs here",
            "ts=3 level=info user=bo user=cy",
        ]);
        let key = |l: &mut Live, k: &str| {
            l.app.on_event(crossterm::event::Event::Key(crate::golden::key_event(k)));
            crate::layout::refresh(&mut l.app);
        };
        key(&mut l, "D");
        assert!(l.app.prompt.as_ref().unwrap().input.items()[0] == "kv", "the likeliest");
        l.app.on_event(crossterm::event::Event::Paste("kv".into()));
        key(&mut l, "enter");
        l.turn();
        assert_eq!(l.columns(0), ["ts", "level", "msg", "user", "ms"]);
        assert_eq!(l.tab(0).parse.delimiter().unwrap().display(), "kv");
        let b = l.tab(0).buf.as_ref().unwrap();
        let row = |r: usize| (0..5).map(|c| b.cell(l.app.data_of(l.tab(0)), r, c).into_owned()).collect::<Vec<_>>();
        assert_eq!(row(0), ["1", "info", "started up", "ann", ""]);
        // of a key twice, the last
        assert_eq!(row(2), ["3", "info", "", "cy", ""]);
        assert_eq!((b.len(), l.skipped()), (3, 1));
        // a key first met later has no column; the others are filled
        l.feed(&["ts=4 level=error code=7"]);
        assert_eq!(l.columns(0).len(), 5);
        let b = l.tab(0).buf.as_ref().unwrap();
        assert_eq!(b.cell(l.app.data_of(l.tab(0)), 3, 1), "error");
    }

    /// The columns split from raw lines are drawn, in the preview and after.
    #[test]
    fn a_raw_line_is_split() {
        let mut l = live(&["--raw"]);
        l.feed(&["this, is, a, test", "I, say, this, ingest"]);
        let mut term = ratatui::Terminal::new(ratatui::backend::TestBackend::new(100, 24)).unwrap();
        let mut screen = |l: &mut Live| {
            term.draw(|f| crate::ui::draw(f, &mut l.app)).unwrap();
            term.backend().to_string()
        };
        assert!(l.tab(0).pager());
        l.app.on_event(crossterm::event::Event::Key(crate::golden::key_event("d")));
        assert!(!screen(&mut l).contains("log-1"));
        l.app.on_event(crossterm::event::Event::Paste(",".into()));
        let preview = screen(&mut l);
        // the columns line up: each is as wide as its widest cell
        assert!(preview.contains("log                    log-1   log-2"), "{preview}");
        assert!(preview.contains("log-4"));
        assert!(l.tab(0).pager(), "the tab itself is as it was");
        l.app.on_event(crossterm::event::Event::Key(crate::golden::key_event("enter")));
        assert!(screen(&mut l).contains("log-4"));
        assert!(!l.tab(0).pager());
    }

    fn press(l: &mut Live, keys: &str) {
        use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
        for k in keys.split(' ') {
            let e = match k.strip_prefix("shift+") {
                Some("left") => KeyEvent::new(KeyCode::Left, KeyModifiers::SHIFT),
                Some("right") => KeyEvent::new(KeyCode::Right, KeyModifiers::SHIFT),
                _ => crate::golden::key_event(k),
            };
            l.app.on_event(Event::Key(e));
        }
    }

    /// The arrows go along a raw line, and along a cell wider than the screen.
    #[test]
    fn the_arrows_scroll_sideways() {
        let long = |n: usize| (0..n).map(|i| format!("w{i:03}")).collect::<String>();
        let mut term = ratatui::Terminal::new(ratatui::backend::TestBackend::new(100, 24)).unwrap();
        let mut draw = |l: &mut Live| {
            l.app.ensure_widths();
            term.draw(|f| crate::ui::draw(f, &mut l.app)).unwrap();
            term.backend().to_string()
        };
        // 200 wide
        let mut l = live(&["--raw"]);
        l.feed(&[long(50), "short".into()]);
        draw(&mut l);
        press(&mut l, "right");
        let s = draw(&mut l);
        assert!(s.contains("w013") && !s.contains("w011"), "{s}");
        press(&mut l, "right right right");
        let s = draw(&mut l);
        assert!(s.contains("w049") && s.contains("w025") && !s.contains("w024"), "stops at the end: {s}");
        press(&mut l, "left h left");
        assert!(draw(&mut l).contains("w000"));
        press(&mut l, "$");
        assert!(draw(&mut l).contains("w049"));
        press(&mut l, "0");
        assert!(draw(&mut l).contains("w000"));

        let mut l = live(&["-d", ","]);
        l.feed(&["a,b,c".to_string(), format!("1,{},3", long(50))]);
        draw(&mut l);
        press(&mut l, "right");
        assert!(draw(&mut l).contains("w000"));
        press(&mut l, "right");
        let s = draw(&mut l);
        assert!(l.tab(0).col == 1 && s.contains("w013") && !s.contains("w011"), "{s}");
        press(&mut l, "right right");
        assert!(l.tab(0).col == 1 && draw(&mut l).contains("w049"));
        // past its end is the next column, and back is to the start of the cell
        press(&mut l, "right");
        assert_eq!(l.tab(0).col, 2);
        draw(&mut l);
        press(&mut l, "left");
        assert!(l.tab(0).col == 1 && draw(&mut l).contains("w000"));
        // l goes by columns
        press(&mut l, "l");
        assert_eq!(l.tab(0).col, 2);
    }

    /// In a grouped view the first column is pinned, and 0 still scrolls back to it.
    #[test]
    fn zero_scrolls_back_past_pinned_keys() {
        let mut term = ratatui::Terminal::new(ratatui::backend::TestBackend::new(60, 24)).unwrap();
        let mut draw = |l: &mut Live| {
            l.app.ensure_widths();
            term.draw(|f| crate::ui::draw(f, &mut l.app)).unwrap();
            term.backend().to_string()
        };
        let wide = "x".repeat(30);
        let mut l = live(&["-d", ","]);
        l.feed(&["k,a,b,c,last".to_string(), format!("1,{wide},{wide},{wide},z"), format!("2,{wide},{wide},{wide},z")]);
        draw(&mut l);
        press(&mut l, "U");
        // the other columns shown, as the user can
        for c in l.app.cur_tab_mut().unwrap().buf.as_mut().unwrap().columns.iter_mut() {
            c.hidden = false;
        }
        draw(&mut l);
        press(&mut l, "$");
        let s = draw(&mut l);
        assert!(l.app.cur_tab().unwrap().scroll_x > 0, "{s}");
        press(&mut l, "0");
        let s = draw(&mut l);
        assert_eq!(l.app.cur_tab().unwrap().scroll_x, 0, "{s}");
        assert!(s.contains(" a "), "{s}");
    }

    /// Keys the prompt or list has no use for, and the mouse, scroll a preview.
    #[test]
    fn a_preview_scrolls() {
        use crossterm::event::{Event, KeyModifiers, MouseEvent, MouseEventKind};
        let mut term = ratatui::Terminal::new(ratatui::backend::TestBackend::new(60, 24)).unwrap();
        let mut draw = |l: &mut Live| {
            l.app.ensure_widths();
            term.draw(|f| crate::ui::draw(f, &mut l.app)).unwrap();
        };
        let at = |l: &Live| {
            let t = &l.app.preview.as_ref().unwrap().shown.as_ref().unwrap().0;
            (t.row, t.col, t.scroll_y, t.scroll_x)
        };
        let wheel = |l: &mut Live, kind| {
            l.app.on_event(Event::Mouse(MouseEvent { kind, column: 5, row: 8, modifiers: KeyModifiers::NONE }));
        };
        let cell = "x".repeat(30);
        let line = |i: usize| format!("{i},{cell},{cell},{cell}");
        let mut l = live(&["--raw"]);
        l.feed(&(0..150).map(line).collect::<Vec<_>>());
        draw(&mut l);
        press(&mut l, "D");
        l.app.on_event(Event::Paste(",".into()));
        draw(&mut l);
        assert_eq!(at(&l), (0, 0, 0, 0));
        press(&mut l, "pagedown pagedown");
        draw(&mut l);
        let down = at(&l);
        assert!(down.0 > 20 && down.2 > 0, "{down:?}");
        // plain arrows move in the text, shifted ones in the table
        press(&mut l, "left");
        draw(&mut l);
        assert_eq!(at(&l), down);
        press(&mut l, "shift+right shift+right");
        draw(&mut l);
        assert!(at(&l).1 == 2 && at(&l).3 > 0);
        wheel(&mut l, MouseEventKind::ScrollUp);
        draw(&mut l);
        assert_eq!(at(&l).0, down.0 - 3);
        let x = at(&l).3;
        wheel(&mut l, MouseEventKind::ScrollRight);
        draw(&mut l);
        assert!(at(&l).3 > x);
        // more lines rebuild it where it was
        let was = at(&l);
        l.feed(&(150..170).map(line).collect::<Vec<_>>());
        draw(&mut l);
        assert_eq!(at(&l), was);
        assert_eq!(l.app.prompt.as_ref().unwrap().input.value(), ",");
        press(&mut l, "escape escape");
        draw(&mut l);
        assert!(l.app.preview.is_none());
        let t = l.tab(0);
        assert_eq!((t.row, t.scroll_x, t.pager()), (0, 0, true), "the tab itself did not move");

        // the list has no text to move in
        press(&mut l, "P");
        draw(&mut l);
        for _ in 0..20 {
            if l.app.preview.as_ref().is_some_and(|p| p.shown.as_ref().is_some_and(|s| s.0.visible().len() > 1)) {
                break;
            }
            press(&mut l, "down");
            draw(&mut l);
        }
        press(&mut l, "right pagedown");
        draw(&mut l);
        assert!(at(&l).0 > 0 && at(&l).1 == 1);
    }

    /// Two spaces: split, or a message saying why the table looks as it does.
    #[test]
    fn a_two_space_preview_explains_itself() {
        let typed = |lines: &[&str], prompt: &str| {
            let mut l = live(&["--raw"]);
            l.feed(lines);
            press(&mut l, &format!("{prompt} space"));
            crate::layout::refresh(&mut l.app);
            press(&mut l, "space");
            crate::layout::refresh(&mut l.app);
            l
        };
        let flash = |l: &Live| match l.app.preview.as_ref().and_then(|p| p.shown.as_ref()) {
            Some((t, _)) => (t.visible().len(), t.flash_text().unwrap_or_default().to_string()),
            None => (0, l.tab(0).flash_text().unwrap_or_default().to_string()),
        };
        let table = ["NAME   LAST SEEN   AGE", "a b    1 day       3d", "c      2 days      4d"];
        assert_eq!(flash(&typed(&table, "D")), (3, "Preview".into()));
        let single = ["a b c", "d e f"];
        assert_eq!(flash(&typed(&single, "D")), (0, "space+ does not split these lines".into()));
        assert_eq!(flash(&typed(&single, "d")), (0, "Delimiter did not split cell into multiple parts".into()));
        let few = ["a   b", "c   d", "e f", "g h", "i j", "k l"];
        assert_eq!(flash(&typed(&few, "D")), (2, "Preview: only 2 of the 6 lines fit".into()));
    }

    /// `D` lists the delimiters by how well they split the lines, with what
    /// was typed before among them.
    #[test]
    fn delimiters_are_listed_by_confidence() {
        let mut l = live(&["--raw"]);
        l.feed(&["jas  hia  hii"; 5]);
        let list = |h: &[&str]| {
            let h: Vec<String> = h.iter().map(|s| s.to_string()).collect();
            crate::layout::line_delimiters(&l.app, &h)
        };
        let all = list(&["  ", r"(\S+)  (.*)", "#"]);
        let top: Vec<_> = all[..4].iter().map(|(v, d)| (v.as_str(), d.as_str())).collect();
        let want = [
            ("space+", "85%: 3 columns"),
            ("space", "70%: 3 columns"),
            (r"(\S+)  (.*)", "50%: 2 columns"),
            ("raw", "20% (current)"),
        ];
        assert_eq!(top, want);
        assert!(all.iter().any(|(v, d)| v == "json" && d == "0%"));
        assert_eq!(all.len(), 12, "two spaces are space+ already: {all:?}");
        press(&mut l, "D");
        assert!(l.app.prompt.as_ref().unwrap().input.description(0).unwrap().contains('%'));
        // the log formats fill the rest of the list: what is typed finds the others
        for k in ["j", "s"] {
            press(&mut l, k);
        }
        assert!(l.app.prompt.as_ref().unwrap().input.items().contains(&"json".to_string()));
    }

    #[test]
    fn a_table_under_title_lines_is_detected() {
        let open = |lines: &[&str]| {
            let mut l = live(&[]);
            l.feed(lines);
            let t = l.app.cur_tab().unwrap();
            let b = t.buf.as_ref().unwrap();
            (t.parse.delimiter().unwrap().display().to_string(), b.len(), t.parse.preamble.len())
        };
        let space2 = |n| [vec!["Title"; n], vec!["jas  hia  hii"; 37]].concat();
        let plus = Delimiter::DoubleSpace.display().to_string();
        assert_eq!(open(&space2(5)), (plus.clone(), 36, 5));
        assert_eq!(open(&space2(40)), (plus, 36, 40));
        assert_eq!(open(&["Report", "", "a,b,c", "1,2,3", "4,5,6"]), ("csv".into(), 2, 2));
        // text and code are not tables
        for text in [
            &["Title", "one two three", "four five", "six seven eight nine", "ten"][..],
            &["fn main() {", "let a = 1;", "let b = 2;", "let c = 3;", "}"],
        ] {
            assert_eq!(open(text).0, "raw", "{text:?}");
        }
    }

    /// Title lines do not name the columns when a raw tab is split, and none
    /// of the lines is lost on the way back.
    #[test]
    fn lines_above_a_table_are_not_its_header() {
        let mut l = live(&["--raw"]);
        l.feed(&["Title", "Title", "a  b  c", "1  2  3", "4  5  6"]);
        for d in ["space+", "space", "raw", "space+"] {
            crate::actions::switch_delimiter(&mut l.app, d);
            let t = l.app.cur_tab().unwrap();
            let b = t.buf.as_ref().unwrap();
            let want = if d == "raw" { (1, 5, 0) } else { (3, 2, 2) };
            assert_eq!((b.visible().len(), b.len(), t.parse.preamble.len()), want, "{d}");
        }
        // prose that splits by accident keeps its first line
        let mut l = live(&["--raw"]);
        l.feed(&["Title", "a, b", "c", "d", "e"]);
        crate::actions::switch_delimiter(&mut l.app, ",");
        assert!(l.app.cur_tab().unwrap().parse.preamble.is_empty());
    }

    /// `D` json on a raw tab reads a document spread over many lines, keeps
    /// up with more of it, and `raw` gives the lines back.
    #[test]
    fn raw_lines_of_a_json_document_can_be_read_as_json() {
        let cells = |l: &Live| -> Vec<Vec<String>> {
            let t = l.app.cur_tab().unwrap();
            let (b, d) = (t.buf.as_ref().unwrap(), l.app.data_of(t));
            (0..b.len()).map(|i| b.visible().iter().map(|&c| b.cell(d, i, c).into_owned()).collect()).collect()
        };
        let mut l = live(&["--raw"]);
        let doc = ["[", "  {", "    \"a\": 1,", "    \"b\": \"x\"", "  },", "  {", "    \"a\": 2,"];
        l.feed(&doc);
        press(&mut l, "D j s o n");
        crate::layout::refresh(&mut l.app);
        let (t, _) = l.app.preview.as_ref().unwrap().shown.as_ref().expect("a preview");
        assert_eq!((t.rows(), t.visible().len()), (1, 2));
        press(&mut l, "enter");
        assert_eq!(cells(&l), [["1", "x"]]);
        // the rest of the second object, and a line that is no JSON
        l.feed(&["    \"b\": \"y\"", "  }", "]", "done"]);
        assert_eq!(cells(&l), [["1", "x"], ["2", "y"]]);
        let t = l.app.cur_tab().unwrap();
        assert_eq!(l.app.data_of(t).tables[t.buf.as_ref().unwrap().table].rejected.len(), 1);
        // what is left out is counted on the joined lines
        press(&mut l, "~");
        assert_eq!(cells(&l), [["done"]]);
        press(&mut l, "q");
        crate::actions::do_switch(&mut l.app, "raw");
        assert_eq!(cells(&l).len(), 11);
        assert_eq!(cells(&l)[0], ["["]);
        l.feed(&["more"]);
        assert_eq!(cells(&l).len(), 12);
        // a second tab stays on the lines while the first is JSON
        crate::actions::do_switch(&mut l.app, "json");
        press(&mut l, "N");
        l.turn();
        assert_eq!(l.app.group().tabs.len(), 2);
    }

    /// What was chosen with `D` is not replaced when more lines arrive.
    #[test]
    fn a_chosen_delimiter_is_not_detected_again() {
        let mut l = live(&[]);
        l.feed(&["some words here", "other text", "x"]);
        crate::actions::do_switch(&mut l.app, "raw");
        let more: Vec<String> = (0..60).map(|i| format!("{i},b,c,d")).collect();
        l.feed(&more);
        assert!(l.app.cur_tab().unwrap().parse.raw_mode());
    }

    /// A stack trace early on must not replace a detected log format.
    #[test]
    fn a_log_format_survives_an_early_stack_trace() {
        let log = |s: u32, level: &str, cls: &str, msg: &str| {
            format!("2026-12-17 09:57:{s:02}.338 {level:>5} 1 --- [7891-399] {cls:<45} : {msg}")
        };
        let logs = [
            log(0, "INFO", "c.a.p.OrderService", "Order #848752 status updated to CONFIRMED"),
            log(1, "INFO", "o.s.w.s.DispatcherServlet", "GET /metrics 200 56ms"),
            log(2, "INFO", "c.a.p.CacheManager", "Cache MISS for key=inventory:26011 - fetching"),
            log(3, "INFO", "c.a.p.AuthFilter", "JWT token validated for session 81f2"),
            log(4, "INFO", "c.a.p.RateLimiter", "Request allowed for 10.30.210.49 [72/100]"),
            log(5, "INFO", "o.a.c.h.Http11Processor", "Connection accepted from 10.0.0.7:4431"),
        ];
        let trace = [
            log(7, "ERROR", "c.a.p.DatabaseConnectionPool", "Failed to connect"),
            "org.springframework.dao.DataAccessResourceFailureException: Failed to acquire connection from pool".into(),
            "    at org.springframework.jdbc.datasource.DataSourceUtils.getConnection(DataSourceUtils.java:82)".into(),
            "    at com.acme.payments.OrderService.processOrder(OrderService.java:89)".into(),
            "    at com.acme.payments.PaymentController.submitPayment(PaymentController.java:54)".into(),
            "Caused by: java.sql.SQLTransientConnectionException: HikariPool-1 - Connection is not available".into(),
            "    at com.zaxxer.hikari.pool.HikariPool.createTimeoutException(HikariPool.java:696)".into(),
            "    at com.zaxxer.hikari.pool.HikariPool.getConnection(HikariPool.java:197)".into(),
        ];
        let mut l = live(&[]);
        l.feed(&logs);
        let spring = |l: &Live| {
            matches!(l.delimiter(), Delimiter::Regex { .. }) && l.tab(0).parse.name.as_deref().is_some_and(|n| n.contains("Spring"))
        };
        assert!(spring(&l));
        assert!(!l.tab(0).parse.initial_load_done);
        l.feed_now(&trace);
        assert!(spring(&l));
        assert_eq!(l.rows(0).len(), 7);
    }
}

// ── an agent's requests ─────────────────────────────────────────────

mod control {
    use super::*;
    use serde_json::{Value as J, json};

    const EVENTS: [&str; 6] =
        ["namespace,pod,reason", "prod,api-1,BackOff", "prod,api-1,BackOff", "prod,api-2,Pulled", "dev,web-1,BackOff", "dev,web-1,Killing"];

    fn events() -> Live {
        let mut l = live(&[]);
        l.feed(&EVENTS);
        l
    }

    impl Live {
        fn ask(&mut self, method: &str, params: J) -> Result<J, String> {
            let line = json!({"id": 1, "method": method, "params": params}).to_string();
            let r: J = serde_json::from_str(&self.app.handle_control(line.as_bytes())).unwrap();
            assert_eq!(r["id"], 1);
            match r["error"]["message"].as_str() {
                Some(e) => Err(e.to_string()),
                None => Ok(r["result"].clone()),
            }
        }

        fn ok(&mut self, method: &str, params: J) -> J {
            self.ask(method, params).unwrap()
        }

        #[track_caller]
        fn refused(&mut self, method: &str, params: J, why: &str) {
            let e = self.ask(method, params.clone()).expect_err(&format!("{method} {params}"));
            assert!(e.contains(why), "{method} {params}: {e}");
        }

        /// Tab `i` of the group of the agent: 0 is its log.
        fn view(&self, i: usize) -> &Tab {
            &self.app.groups[1].tabs[i]
        }

        fn view_rows(&self, i: usize) -> Vec<Vec<String>> {
            self.app.view_rows(self.view(i)).1
        }

        fn view_columns(&self, i: usize) -> Vec<String> {
            self.app.view_rows(self.view(i)).0
        }

        fn names(&self) -> Vec<String> {
            self.app.groups[1].tabs.iter().map(|t| t.name.clone()).collect()
        }
    }

    #[test]
    fn a_view_leaves_its_source_alone() {
        let mut l = events();
        let view = l.ok(
            "create_view",
            json!({"spec": {"filters": [{"column": "reason", "pattern": "backoff"}], "unique": ["namespace", "pod"]}}),
        );
        assert_eq!(view["warnings"], json!([]));
        let b = l.view(1).buf.as_ref().unwrap();
        assert_eq!(b.sort, Some(("count".into(), true)));
        assert_eq!(b.filters.len(), 1);
        let src = l.tab(0).buf.as_ref().unwrap();
        assert!(src.filters.is_empty() && src.unique.is_empty() && src.sort.is_none());
        assert_eq!(l.rows(0).len(), 5);
        assert_eq!(l.view_rows(1), [v(&["2", "prod", "api-1"]), v(&["1", "dev", "web-1"])]);
    }

    #[test]
    fn what_cannot_be_applied_is_a_warning() {
        let mut l = events();
        let view = l.ok(
            "create_view",
            json!({"spec": {"filters": [{"column": "nope", "pattern": "x"}], "unique": ["count", "missing"],
                "sort": "ghost", "columns": ["pod", "phantom"]}}),
        );
        assert_eq!(
            view["warnings"],
            json!([
                "filter skipped: no column 'nope'",
                "unique skipped: 'count' cannot be a unique key",
                "unique skipped: no column 'missing'",
                "sort skipped: no column 'ghost'",
                "column 'phantom' not found"
            ])
        );
        assert!(l.view(1).buf.as_ref().unwrap().filters.is_empty());
        assert_eq!(l.view_columns(1), ["pod"]);
    }

    #[test]
    fn composite_key_columns() {
        let mut l = live(&[]);
        l.feed(&["id,dept,region,qty", "1,ops,east,5", "2,ops,west,6"]);
        l.ok("create_view", json!({"spec": {"unique": ["dept", "region"]}}));
        let b = l.view(1).buf.as_ref().unwrap();
        let mut cols: Vec<_> = b.columns.iter().collect();
        cols.sort_by_key(|c| c.render);
        assert_eq!(cols.iter().map(|c| c.render).collect::<Vec<_>>(), (0..cols.len()).collect::<Vec<_>>());
        assert_eq!(cols[..3].iter().map(|c| c.name.as_str()).collect::<Vec<_>>(), ["count", "dept", "region"]);
        let pinned: Vec<_> = cols.iter().filter(|c| c.pinned).map(|c| c.name.as_str()).collect();
        assert_eq!(pinned, ["count", "dept", "region"]);
        let marked: Vec<_> = cols.iter().filter(|c| c.labels.iter().any(|l| l == "U")).map(|c| c.name.as_str()).collect();
        assert_eq!(marked, ["dept", "region"]);
    }

    /// A two-key view keeps counting right while rows stream in.
    #[test]
    fn a_grouped_view_follows_the_stream() {
        let row = |i: usize| format!("{i},{},{},{i}", ["ops", "sales", "r&d"][i % 3], ["east", "west", "", "east"][i % 4 % 3]);
        let mut l = live(&[]);
        let mut lines = vec!["id,dept,region,qty".to_string()];
        lines.extend((0..20).map(row));
        l.feed(&lines);
        l.ok("create_view", json!({"spec": {"unique": ["dept", "region"]}}));
        for start in (20..120).step_by(5) {
            l.feed_now(&(start..start + 5).map(row).collect::<Vec<_>>());
        }
        let mut want = std::collections::BTreeMap::new();
        for i in 0..120 {
            let r = row(i);
            let c: Vec<&str> = r.split(',').collect();
            *want.entry((c[1].to_string(), c[2].to_string())).or_insert(0) += 1;
        }
        let got: std::collections::BTreeMap<_, i32> =
            l.view_rows(1).iter().map(|r| ((r[1].clone(), r[2].clone()), r[0].parse().unwrap())).collect();
        assert_eq!(l.view_rows(1).len(), want.len());
        assert_eq!(got, want);
    }

    /// A group shows its newest line: its columns widen for a longer value,
    /// and stay so when a shorter one takes its place, until the view is
    /// changed.
    #[test]
    fn the_columns_of_a_grouped_view_do_not_narrow_as_lines_arrive() {
        let mut l = live(&[]);
        l.feed(&["dept,region,msg,qty", "ops,east,started,1", "ops,west,ok,2"]);
        l.ok("create_view", json!({"spec": {"unique": ["dept", "region"]}}));
        assert_eq!((l.app.cur_group, l.app.groups[1].cur), (1, 1));
        l.app.ensure_widths();
        let msg = l.view(1).buf.as_ref().unwrap().columns.iter().position(|c| c.name == "msg").unwrap();
        let mut seen = vec![];
        for (east, west) in [(12, 3), (4, 5), (30, 1), (2, 2), (29, 8), (31, 1), (1, 1)] {
            l.feed_now(&[format!("ops,east,{},1", "x".repeat(east)), format!("ops,west,{},2", "y".repeat(west))]);
            l.app.ensure_widths();
            seen.push(l.view(1).widths[msg]);
        }
        assert_eq!(seen, [12, 12, 30, 30, 30, 31, 31]);
        // measured afresh for a changed view, also with lines in between
        l.app.run("buffer.sort");
        l.feed_now(&["ops,east,abcde,1"]);
        l.app.ensure_widths();
        assert_eq!(l.view(1).widths[msg], 5);
    }

    #[test]
    fn describe_and_rows() {
        let mut l = events();
        let d = l.ok("get_view", json!({"tab": 0}));
        assert_eq!(d["row_count"], 5);
        assert_eq!(d["filters"], json!([]));
        let names: Vec<&str> = d["columns"].as_array().unwrap().iter().filter(|c| c["hidden"] != json!(true)).map(|c| c["name"].as_str().unwrap()).collect();
        assert_eq!(names, ["namespace", "pod", "reason"]);
        let r = l.ok("get_rows", json!({"tab": 0, "offset": 1, "limit": 2, "columns": ["pod"]}));
        assert_eq!(r, json!({"columns": ["pod"], "rows": [["api-1"], ["api-2"]], "offset": 1, "total": 5, "truncated": true}));
        l.refused("get_rows", json!({"tab": 0, "columns": ["nope"]}), "not visible");
    }

    #[test]
    fn a_session_of_requests() {
        let mut l = events();
        assert_eq!(l.ok("ping", json!({}))["pid"], std::process::id());
        assert_eq!(l.ok("ping", json!({}))["methods"], json!(crate::control_methods::METHODS), "for a bridge of another version");
        let tabs = l.ok("list_tabs", json!({}));
        assert_eq!(tabs["groups"][0]["tabs"].as_array().unwrap().len(), 1);
        let view = l.ok("create_view", json!({"spec": {"filters": [{"column": "reason", "pattern": "backoff"}], "unique": "pod"}}));
        assert_eq!((&view["group"], &view["tab"]), (&json!(1), &json!(1)));
        assert_eq!(view["unique"], json!(["pod"]));
        assert_eq!(view["preview"]["columns"][0], "count");
        assert_eq!(view["preview"]["rows"][0].as_array().unwrap()[..2], [json!("2"), json!("api-1")]);
        assert_eq!((l.app.groups[0].tabs.len(), l.app.groups[1].tabs.len()), (1, 2));
        assert_eq!((l.app.cur_group, l.app.groups[1].cur), (1, 1));
        assert!(l.view(1).name.starts_with('✦'));
        assert_eq!(l.ok("get_rows", json!({"tab": 1, "limit": 10}))["total"], 2);
        assert_eq!(l.ok("focus_tab", json!({"group": 0, "tab": 0})), json!({"group": 0, "tab": 0}));
        assert_eq!(l.app.cur_group, 0);
        // by its group, a tab is there wherever the user is
        assert_eq!(l.ok("get_rows", json!({"group": 1, "tab": 1}))["total"], 2);
        l.refused("get_rows", json!({"tab": 1}), "0..0 in the active group; pass 'group'");
        l.refused("get_rows", json!({"group": 1, "tab": 2}), "0..1 in group 1");
        l.refused("get_rows", json!({"group": 2}), "'group' must be a group index 0..1");
    }

    #[test]
    fn extract_then_group() {
        let mut l = live(&[]);
        l.feed(&["user,email", "a,a@x.com", "b,b@y.org", "c,c@x.com", "d,d@X.com"]);
        let pattern = ".*@(?P<domain>.+)";
        let view = l.ok(
            "create_view",
            json!({"spec": {"extract": [{"column": "email", "pattern": pattern}],
                "filters": [{"column": "domain", "pattern": "^x"}], "unique": "domain"}}),
        );
        assert_eq!(view["preview"]["columns"], json!(["count", "domain"]));
        let mut rows = l.view_rows(1);
        rows.sort();
        assert_eq!(rows, [v(&["1", "X.com"]), v(&["2", "x.com"])]);
        assert_eq!(l.columns(0), ["user", "email"]);
        let d = l.ok("get_view", json!({"tab": 1}));
        let c = d["columns"].as_array().unwrap().iter().find(|c| c["name"] == "domain").unwrap();
        assert_eq!(c["derived_from"], json!({"source": "email", "via": "regex", "pattern": pattern}));
        assert_eq!(
            l.view(1).agent_recipe.clone().unwrap(),
            ["extract domain from email via /.*@(?P<domain>.+)/", "filter domain ~ /^x/", "group by domain", "sort by count ▼"]
        );
    }

    fn two_views(l: &mut Live, names: [&str; 2]) {
        for n in names {
            l.ok("create_view", json!({"group": 0, "source_tab": 0, "spec": {"name": n, "unique": "pod"}}));
        }
    }

    #[test]
    fn close_tab() {
        let mut l = events();
        two_views(&mut l, ["a", "b"]);
        assert_eq!((l.app.groups[1].tabs.len(), l.app.groups[1].cur), (3, 2));
        assert_eq!(l.app.groups[1].tabs.iter().map(|t| t.agent_created).collect::<Vec<_>>(), [false, true, true]);
        l.refused("close_tab", json!({"tab": 0}), "created by an agent");
        l.refused("close_tab", json!({}), "required");
        let viewed = l.view(2).pane_id;
        assert_eq!(l.ok("close_tab", json!({"tab": 1}))["closed"], 1);
        assert_eq!(l.app.cur_tab().unwrap().pane_id, viewed);
        assert!(l.view(1).name.ends_with('b'));
        l.ok("close_tab", json!({"tab": 1}));
        assert_eq!((l.app.groups[1].tabs.len(), l.app.groups[1].cur), (1, 0));
        assert_eq!(l.app.groups[0].tabs.len(), 1);
    }

    #[test]
    fn rename_tab() {
        let mut l = events();
        two_views(&mut l, ["a", "[error] by pod"]);
        assert_eq!(l.view(2).name, "✦ [error] by pod");
        assert_eq!(
            l.ok("rename_tab", json!({"tab": 1, "name": "x [/b] \n a[0-9]"})),
            json!({"group": 1, "tab": 1, "name": "✦ x [/b] a[0-9]", "previous_name": "✦ a"})
        );
        // the mark is only for tabs an agent made
        assert_eq!(l.ok("rename_tab", json!({"group": 0, "tab": 0, "name": "✦ events"}))["name"], "events");
        l.ok("close_tab", json!({"tab": 1}));
        assert_eq!(l.names(), ["log", "✦ [error] by pod"]);
        assert_eq!(l.tab(0).name, "events");
        l.refused("rename_tab", json!({"name": "x"}), "'tab' is required");
        l.refused("rename_tab", json!({"tab": 0}), "'name' is required");
        l.refused("rename_tab", json!({"tab": 0, "name": " ✦ "}), "must not be empty");
        l.refused("rename_tab", json!({"tab": 9, "name": "x"}), "tab index");
    }

    /// The pods of the rows `h` colours in tab 0.
    fn coloured(l: &Live) -> Vec<String> {
        let t = l.tab(0);
        let (names, rows) = l.app.view_rows(t);
        let h = &t.highlights[0];
        let re = fancy_regex::Regex::new(&format!("(?i){}", h.pattern)).unwrap();
        rows.iter().filter(|r| crate::control::highlight_matches(h, &re, r, &names)).map(|r| r[1].clone()).collect()
    }

    #[test]
    fn highlight() {
        let mut l = events();
        let r = l.ok("highlight", json!({"tab": 0, "pattern": "backoff", "column": "Reason"}));
        let one = json!([{"pattern": "backoff", "column": "reason", "color": "red", "scope": "row"}]);
        assert_eq!(r["highlights"], one);
        assert_eq!((&r["rows_highlighted"], &r["rows_shown"]), (&json!(3), &json!(5)));
        assert_eq!(coloured(&l), ["api-1", "api-1", "web-1"]);
        assert!(l.tab(0).search.is_none());
        assert_eq!(l.app.groups[0].tabs.len(), 1);
        assert_eq!(l.ok("get_view", json!({"tab": 0}))["highlights"], one);

        l.feed_now(&["prod,new-1,BackOff", "prod,new-2,Pulled"]);
        assert_eq!(coloured(&l), ["api-1", "api-1", "web-1", "new-1"]);

        let r = l.ok("highlight", json!({"tab": 0, "pattern": "backoff", "column": "reason", "color": "cyan", "scope": "match"}));
        assert_eq!(r["highlights"], json!([{"pattern": "backoff", "column": "reason", "color": "cyan", "scope": "match"}]));

        l.refused("highlight", json!({}), "'pattern' is required");
        l.refused("highlight", json!({"pattern": "("}), "invalid regex");
        l.refused("highlight", json!({"pattern": "x", "column": "nope"}), "no column 'nope'");
        l.refused("highlight", json!({"pattern": "x", "color": "mauve"}), "'color' must be one of");
        l.refused("highlight", json!({"pattern": "x", "scope": "page"}), "'scope' must be");
        l.refused("highlight", json!({"pattern": "x", "remove": true}), "no such highlight");
        let r = l.ok("highlight", json!({"tab": 0, "pattern": "backoff", "column": "reason", "remove": true}));
        assert_eq!(r["highlights"], json!([]));
    }

    #[test]
    fn errors_are_reported() {
        let mut l = events();
        l.refused("nope", json!({}), "unknown method");
        l.refused("get_view", json!({"tab": 7}), "tab index");
        l.refused("create_view", json!({"spec": {"filters": [{"pattern": "("}]}}), "invalid regex");
        l.refused("get_rows", json!({"limit": "many"}), "integers");
        assert_eq!(l.app.groups[0].tabs.len(), 1);
        for (line, why) in [("{nope", "invalid JSON"), ("[1]", "JSON object")] {
            let r = l.app.handle_control(line.as_bytes());
            assert!(r.contains(why), "{r}");
        }
    }

    #[test]
    fn the_socket() {
        use std::os::unix::fs::PermissionsExt;
        let l = events();
        let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("made/1.sock");
        let path = sock.to_string_lossy().into_owned();
        let server = crate::control_server::start(l.app.tx.clone(), Some(path.clone())).unwrap();
        assert_eq!((mode(&sock), mode(sock.parent().unwrap())), (0o600, 0o700));
        drop(server);
        assert!(!sock.exists());

        std::fs::set_permissions(sock.parent().unwrap(), std::fs::Permissions::from_mode(0o755)).unwrap();
        let e = crate::control_server::start(l.app.tx.clone(), Some(path)).err().expect("refused");
        assert!(e.contains("0700"), "{e}");
    }

    #[test]
    fn only_dead_sessions_are_swept() {
        let dir = tempfile::tempdir().unwrap();
        let (dead, mine) = (format!("{}.sock", (1 << 22) + 7), format!("{}.sock", std::process::id()));
        for n in [dead.as_str(), mine.as_str(), "notapid.sock"] {
            std::fs::write(dir.path().join(n), "").unwrap();
        }
        crate::control_server::sweep_stale_sockets(dir.path().to_str().unwrap());
        assert!(!dir.path().join(dead).exists());
        assert!(dir.path().join(mine).exists() && dir.path().join("notapid.sock").exists());
    }

    // ── the group and the log of an agent ──

    fn say(l: &mut Live, agent: &str, method: &str, params: J) -> J {
        let line = json!({"id": 1, "method": method, "params": params, "agent": agent}).to_string();
        let r = serde_json::from_str(&l.app.handle_control(line.as_bytes())).unwrap();
        l.turn();
        r
    }

    /// The log in group `gi` without the times.
    fn log(l: &Live, gi: usize) -> Vec<Vec<String>> {
        let (names, rows) = l.app.view_rows(&l.app.groups[gi].tabs[0]);
        assert_eq!(names, ["time", "action", "group", "tab", "detail", "result"]);
        rows.into_iter().map(|r| r[1..].to_vec()).collect()
    }

    #[test]
    fn an_agent_has_a_group_of_its_own_and_all_it_does_is_in_its_log() {
        let mut l = events();
        say(&mut l, "Claude Code", "ping", json!({}));
        say(&mut l, "Claude Code", "list_tabs", json!({}));
        assert_eq!(l.app.groups.len(), 1, "looking for sessions opens nothing");
        say(&mut l, "Claude Code", "get_rows", json!({"tab": 0, "limit": 2, "columns": ["pod", "reason"]}));
        assert_eq!(l.app.groups[1].name, "✦ Claude Code");
        assert_eq!((l.app.cur_group, l.app.groups[1].tabs.len()), (0, 1));
        let source = l.app.groups[0].name.clone();
        let input = l.tab(0).name.clone();
        let view = json!({"spec": {"name": "back, off", "filters": [{"column": "reason", "pattern": "back|\"x"}], "unique": "pod"}, "focus": false});
        say(&mut l, "Claude Code", "create_view", view);
        assert_eq!(l.app.cur_group, 0);
        say(&mut l, "Claude Code", "highlight", json!({"pattern": "prod", "color": "cyan"}));
        say(&mut l, "Claude Code", "rename_tab", json!({"group": 1, "tab": 1, "name": "b"}));
        say(&mut l, "Claude Code", "get_rows", json!({"tab": 5}));
        let done = log(&l, 1);
        assert_eq!(done[0], v(&["list_tabs", "", "", "", "ok"]));
        assert_eq!(done[1], v(&["get_rows", &source, &input, "columns pod, reason", "read 1–2 of 5 rows"]));
        assert_eq!(done[2][..4], v(&["create_view", "✦ Claude Code", "✦ back, off", "filter reason ~ /back|\"x/; group by pod; sort by count ▼"]));
        assert_eq!(done[2][4], "2 rows; ✓ reconciles: view shows 2 groups, counts sum to 3");
        assert_eq!(done[3], v(&["highlight", &source, &input, "any column ~ /prod/ cyan", "3 of 5 rows"]));
        assert_eq!(done[4], v(&["rename_tab", "✦ Claude Code", "✦ back, off", "✦ back, off → ✦ b", "ok"]));
        assert!(done[5][4].starts_with("refused: 'tab' must be"), "{:?}", done[5]);
        assert_eq!(done.len(), 6);
        // and none of it is a notification
        assert!(l.app.toasts.is_empty(), "{:?}", l.app.toasts.iter().map(|t| &t.text).collect::<Vec<_>>());
        // the log is a table like others
        let shown = l.ok("get_rows", json!({"group": 1, "tab": 0, "columns": ["action"], "limit": 1}));
        assert_eq!(shown["rows"], json!([["list_tabs"]]));
    }

    #[test]
    fn the_key_goes_to_the_log_of_each_agent_and_back() {
        let mut l = events();
        l.app.run("app.agent_log");
        assert!(l.app.toasts.pop().unwrap().text.contains("--listen"));
        for a in ["one", " ✦ two\n", ""] {
            say(&mut l, a, "get_view", json!({}));
        }
        assert_eq!(l.app.groups[1..].iter().map(|g| g.name.as_str()).collect::<Vec<_>>(), ["✦ one", "✦ two", "✦ agent"]);
        for at in [1, 2, 3, 0, 1] {
            l.app.run("app.agent_log");
            assert_eq!(l.app.cur_group, at);
        }
        // a group that is closed stays closed, and its log is kept
        assert_eq!(l.app.cur_group, 1);
        l.app.close_group();
        say(&mut l, "one", "get_rows", json!({"group": 0, "tab": 0}));
        assert_eq!(l.app.groups.len(), 3);
        l.app.cur_group = 0;
        l.app.run("app.agent_log");
        l.turn();
        let at = l.app.cur_group;
        assert_eq!(l.app.groups[at].name, "✦ one");
        assert_eq!(log(&l, at).len(), 2);
    }

    #[test]
    fn a_view_is_not_made_of_the_log_by_mistake() {
        let mut l = events();
        two_views(&mut l, ["a", "b"]);
        assert_eq!(l.app.cur_group, 1);
        l.refused("create_view", json!({"source_tab": 0, "spec": {"unique": "pod"}}), "pass 'group'");
        assert_eq!(l.app.groups[1].tabs.len(), 3);
        l.turn();
        // asked for by its group, it is what is meant
        let v = l.ok("create_view", json!({"group": 1, "source_tab": 0, "spec": {"unique": "action"}}));
        assert_eq!(v["preview"]["rows"][0], json!(["3", "create_view"]));
        let tabs = l.ok("list_tabs", json!({}));
        let logs: Vec<&J> = tabs["groups"][1]["tabs"].as_array().unwrap().iter().map(|t| &t["agent_log"]).collect();
        assert_eq!(logs[..2], [&json!(true), &json!(false)]);
    }

    /// The group of an agent is saved with its views and without its log,
    /// and opens again as a group, on this input or on another like it.
    #[test]
    fn a_session_has_the_group_of_an_agent() {
        use crate::sessions::*;
        let mut l = events();
        two_views(&mut l, ["a", "b"]);
        let s = capture_session(&l.app, "x");
        let s = session_from_value(&session_to_value(&s)).unwrap();
        let names = |s: &Session| -> Vec<(String, Vec<String>)> {
            s.groups.iter().map(|g| (g.name.clone(), g.buffers.iter().map(|b| b.tab_name.clone()).collect())).collect()
        };
        assert_eq!(names(&s)[0].1, ["original"]);
        assert_eq!(names(&s)[1], ("✦ agent".to_string(), v(&["✦ a", "✦ b"])));
        assert_eq!((s.active_group_idx, s.groups[1].active_buffer_idx), (1, 1));

        let mut other = events();
        other.feed(&["prod,api-9,BackOff", "prod,api-9,BackOff"]);
        load_session(&mut other.app, &s, On::Open);
        other.turn();
        assert_eq!(other.names(), ["✦ a", "✦ b"]);
        assert_eq!((other.app.cur_group, other.app.groups[1].cur), (1, 1));
        let was = l.view_rows(1).len();
        assert_eq!(other.view_columns(0), l.view_columns(1));
        assert_eq!(other.view_rows(0).len(), was + 1, "it is of the rows of this input");
        assert_eq!(names(&capture_session(&other.app, "x")), names(&s));
        // the agent works on in it, and its log is there when asked for
        other.ok("close_tab", json!({"group": 1, "tab": 1}));
        assert_eq!(other.app.groups.len(), 2);
        other.app.run("app.agent_log");
        other.turn();
        assert_eq!(other.names(), ["✦ a", "log"]);
        // and again over what is open
        load_session(&mut other.app, &s, On::Open);
        other.turn();
        assert_eq!((other.app.groups.len(), other.names()), (2, v(&["✦ a", "✦ b"])));
    }

    /// Each view of an agent goes back on the input it was of.
    #[test]
    fn the_views_of_an_agent_on_two_files_are_saved_with_theirs() {
        use crate::sessions::*;
        let dir = std::env::temp_dir().join(format!("nless-session-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("two.csv");
        std::fs::write(&path, "k,n\na,1\na,2\nb,3\n").unwrap();
        let wait = |l: &mut Live| {
            for _ in 0..200 {
                std::thread::sleep(std::time::Duration::from_millis(5));
                l.turn();
            }
        };
        let mut l = events();
        l.app.open_source(crate::input::Source::File(path.to_string_lossy().into_owned()), "📄 two.csv".into(), "two.csv");
        wait(&mut l);
        l.ok("create_view", json!({"group": 0, "source_tab": 0, "spec": {"name": "pods", "unique": "pod"}}));
        l.ok("create_view", json!({"group": 1, "source_tab": 0, "spec": {"name": "keys", "unique": "k"}}));
        let s = capture_session(&l.app, "x");
        assert_eq!(s.groups[2].buffers.iter().map(|b| b.source_group).collect::<Vec<_>>(), [Some(0), Some(1)]);
        let mut again = events();
        load_session(&mut again.app, &s, On::Open);
        wait(&mut again);
        std::fs::remove_dir_all(&dir).unwrap();
        assert_eq!(again.app.groups.len(), 3);
        let shown = |i: usize| again.app.view_rows(&again.app.groups[2].tabs[i]);
        assert_eq!(shown(0).1.len(), 3);
        assert_eq!(shown(1).0, ["count", "k"]);
        assert_eq!(shown(1).1, [v(&["2", "a"]), v(&["1", "b"])]);
    }

    /// What of a session does not fit another input is said.
    #[test]
    fn what_a_session_cannot_apply_is_said() {
        use crate::sessions::*;
        let mut l = events();
        two_views(&mut l, ["a", "b"]);
        let s = capture_session(&l.app, "x");
        let mut other = live(&[]);
        other.feed(&["one,two", "1,2", "3,4"]);
        load_session(&mut other.app, &s, On::Open);
        other.turn();
        let said: Vec<&str> = other.app.toasts.iter().map(|t| t.text.as_str()).collect();
        assert!(said.iter().any(|t| t.starts_with("✦ a: ") && t.contains("skipped")), "{said:?}");
    }

    /// `N` in the group of an agent is a new buffer on the input.
    #[test]
    fn a_new_buffer_in_the_group_of_an_agent_is_on_the_input() {
        let mut l = events();
        two_views(&mut l, ["a", "b"]);
        l.app.run("app.add_buffer");
        l.turn();
        assert_eq!(l.view(3).stream, l.tab(0).stream);
        assert_eq!(l.view_rows(3).len(), 5);
    }

    // ── another delimiter ──

    #[test]
    fn a_view_can_split_the_lines_another_way() {
        let mut l = live(&[]);
        l.feed(&["pod,reason", "api-1|a,BackOff|x", "api-2|b,Started|y"]);
        l.ok("create_view", json!({"spec": {"filters": [{"column": "reason", "pattern": "Back"}]}}));
        // every line of the input, whatever the source shows
        let r = l.ok("create_view", json!({"group": 1, "source_tab": 1, "delimiter": "pipe", "header": false, "focus": false}));
        assert_eq!((&r["tab"], &r["delimiter"], &r["filters"]), (&json!(2), &json!("|"), &json!([])));
        assert_eq!(r["accounting"]["reconciles"], json!(true), "{r}");
        assert_eq!(l.app.groups[1].cur, 1, "the user stays where they were");
        let re = r"(?P<kind>[a-z]+)-(?P<n>\d)\|(?P<rest>.*)";
        let r = l.ok("create_view", json!({"group": 0, "source_tab": 0, "delimiter": re, "spec": {"name": "kinds", "unique": "kind", "columns": ["count", "kind"]}}));
        assert_eq!(l.view_rows(3), [v(&["2", "api"])]);
        assert_eq!(r["accounting"]["reconciles"], json!(true), "{r}");
        assert_eq!(l.view(3).agent_recipe.as_ref().unwrap()[0], format!("split lines as {re}"));
        assert_eq!((l.app.cur_group, l.app.groups[1].cur, l.app.groups[1].tabs.len()), (1, 3, 4));
        assert_eq!(l.columns(0), ["pod", "reason"]);
        assert_eq!(l.rows(0).len(), 2);
        // it follows the stream, as does the source
        l.feed_now(&["web-3|c,Killed|z", "no match"]);
        assert_eq!(l.view_rows(3), [v(&["2", "api"]), v(&["1", "web"])]);
        assert_eq!(l.rows(0).len(), 3);
        assert_eq!(l.ok("get_view", json!({"group": 1, "tab": 3}))["accounting"]["reconciles"], json!(true));
        // and a session has it
        use crate::sessions::*;
        let s = session_from_value(&session_to_value(&capture_session(&l.app, "x"))).unwrap();
        let mut other = live(&[]);
        other.feed(&["pod,reason", "db-1|a,BackOff|x", "db-2|b,Killed|y"]);
        load_session(&mut other.app, &s, On::Open);
        other.turn();
        assert_eq!(other.names(), l.names()[1..]);
        assert_eq!(other.view_columns(1), ["col1", "col2", "col3"]);
        assert_eq!(other.view_rows(2), [v(&["2", "db"])]);
        assert_eq!(other.columns(0), ["pod", "reason"]);
    }

    #[test]
    fn a_first_line_can_be_read_as_a_row() {
        let mut l = events();
        let n = l.rows(0).len();
        let r = l.ok("create_view", json!({"header": false}));
        assert_eq!(l.view_columns(1), ["col1", "col2", "col3"]);
        assert_eq!(r["row_count"], json!(n + 1));
        assert_eq!(r["recipe"], json!(["first line is a row"]));
        let r = l.ok("create_view", json!({"group": 1, "source_tab": 1, "header": true}));
        assert_eq!(l.view_columns(2), ["namespace", "pod", "reason"]);
        assert_eq!(r["accounting"]["reconciles"], json!(true));
    }

    #[test]
    fn json_over_several_lines_is_joined_for_a_view() {
        let mut l = live(&[]);
        l.feed(&["{", " \"a\": 1,", " \"b\": \"x\"", "}", "{", " \"a\": 2,", " \"b\": \"y\"", "}"]);
        l.ok("create_view", json!({"delimiter": "raw"}));
        assert_eq!(l.view_rows(1).len(), 8);
        let r = l.ok("create_view", json!({"group": 1, "source_tab": 1, "delimiter": "json"}));
        assert_eq!(l.view_rows(2), [v(&["1", "x"]), v(&["2", "y"])]);
        assert_ne!(r["accounting"]["reconciles"], json!(false), "{r}");
        l.ok("create_view", json!({"group": 1, "source_tab": 2, "delimiter": "raw"}));
        assert_eq!(l.view_rows(3).len(), 8);
    }

    #[test]
    fn a_delimiter_that_cannot_split_the_lines_is_refused() {
        let mut l = events();
        for (d, why) in [
            (json!(";"), "no line has the delimiter ';'"),
            (json!(r",\s*"), "plain text unless"),
            (json!(""), "is empty"),
            (json!(7), "must be a string"),
            (json!("(?P<a>"), "invalid regex"),
            (json!("(a)(?P<b>.)"), "unnamed groups"),
            (json!(r"(?P<a>\d{9})"), "no line matches"),
            (json!("json"), "no valid JSON"),
        ] {
            l.refused("create_view", json!({"group": 0, "source_tab": 0, "delimiter": d}), why);
        }
        l.refused("create_view", json!({"group": 0, "source_tab": 0, "delimiter": "raw", "header": true}), "no header line");
        assert_eq!(l.names().len(), 1, "nothing is left of them but the log");
        assert_eq!(l.rows(0).len(), 5);
        let r = say(&mut l, "x", "create_view", json!({"group": 0, "source_tab": 0, "delimiter": ";"}));
        assert!(r["error"]["message"].is_string());
        assert_eq!(log(&l, 2)[0][3], "delimiter \";\"");
    }

    // ── rows an agent shows ──

    fn press(l: &mut Live, keys: &str) {
        for k in keys.split(' ') {
            l.app.on_event(crossterm::event::Event::Key(crate::golden::key_event(k)));
        }
        l.turn();
    }

    fn ex(l: &mut Live, command: &str) {
        crate::exmode::submit(&mut l.app, command);
        l.turn();
    }

    /// The note under the table, as drawn, and the rows in the colour of a mark.
    fn note_and_marks(l: &mut Live) -> (Option<String>, Vec<String>) {
        let mark = crate::ui::color(&l.app, "mark_bg");
        let mut term = ratatui::Terminal::new(ratatui::backend::TestBackend::new(60, 20)).unwrap();
        term.draw(|f| crate::ui::draw(f, &mut l.app)).unwrap();
        let buf = term.backend().buffer().clone();
        let text = |y: u16| (0..60).map(|x| buf[(x, y)].symbol()).collect::<String>().trim_end().to_string();
        let note = (5..19).map(text).filter(|r| r.starts_with('✦')).last().map(|r| r.trim_end_matches([' ', '▌']).to_string());
        (note, (3..19).filter(|&y| (0..60).any(|x| buf[(x, y)].bg == mark)).map(text).collect())
    }

    #[test]
    fn a_row_is_shown_marked_and_told_of() {
        let mut l = events();
        press(&mut l, "G");
        l.app.cur_tab_mut().unwrap().tailing = true;
        let r = l.ok("show_row", json!({"row": 2, "cursor_column": "POD", "note": "the only\n  pull"}));
        assert_eq!((&r["group"], &r["tab"], &r["row"], &r["rows_shown"]), (&json!(0), &json!(0), &json!(2), &json!(5)));
        assert_eq!(r["values"], json!({"namespace": "prod", "pod": "api-2", "reason": "Pulled"}));
        let t = l.tab(0);
        assert_eq!((t.row, t.col, t.tailing), (2, 1, false));
        let (note, marks) = note_and_marks(&mut l);
        assert_eq!(note.as_deref(), Some("✦ the only pull"));
        assert_eq!(marks.len(), 1);
        assert!(marks[0].contains("api-2"), "{marks:?}");
        // back to where the cursor was, and the note is only there on its row
        press(&mut l, "' '");
        assert_eq!(l.tab(0).row, 4);
        let (note, marks) = note_and_marks(&mut l);
        assert_eq!((note, marks.len()), (None, 1));
        // `row` is the offset that get_rows has
        assert_eq!(l.ok("get_rows", json!({"offset": 2, "limit": 1}))["rows"], json!([["prod", "api-2", "Pulled"]]));
        // the user takes it away
        ex(&mut l, "delmarks!");
        assert_eq!(note_and_marks(&mut l).1.len(), 0);
    }

    #[test]
    fn a_row_is_found_by_what_is_in_it() {
        let mut l = events();
        let r = l.ok("show_row", json!({"pattern": "backoff", "column": "reason"}));
        assert_eq!((&r["row"], &r["matches"]), (&json!(0), &json!(3)));
        assert_eq!((l.tab(0).row, l.tab(0).col), (0, 2));
        for (want, matches) in [(1, 3), (3, 3)] {
            let r = l.ok("show_row", json!({"pattern": "backoff", "occurrence": "next"}));
            assert_eq!((&r["row"], &r["matches"]), (&json!(want), &json!(matches)));
        }
        let r = l.ok("show_row", json!({"where": "namespace == 'prod' and reason != 'Pulled'", "occurrence": "last"}));
        assert_eq!((&r["row"], &r["matches"]), (&json!(1), &json!(2)));
        // what cannot be shown leaves the cursor where it is, and marks nothing
        let marked = l.tab(0).examples.len();
        for (params, why) in [
            (json!({}), "say which row"),
            (json!({"row": 5}), "no row 5: the view has 5 row(s)"),
            (json!({"row": -1}), "no row -1"),
            (json!({"row": "x"}), "'row' must be an integer"),
            (json!({"row": 1, "pattern": "x"}), "one of 'row', 'pattern' and 'where'"),
            (json!({"pattern": "nowhere"}), "no row of the view matches 'nowhere'"),
            (json!({"pattern": "Pulled", "column": "nope"}), "no column 'nope'"),
            (json!({"pattern": "prod", "occurrence": "next", "column": "reason"}), "no row of the view matches"),
            (json!({"pattern": "api-1", "occurrence": "next"}), "no row under the cursor matches"),
            (json!({"pattern": "("}), "invalid regex"),
            (json!({"pattern": "x", "occurrence": "second"}), "'occurrence' must be"),
            (json!({"where": "pod"}), "needs a condition"),
            (json!({"row": 4, "column": "pod"}), "'column' goes with 'pattern'"),
            (json!({"row": 4, "mark": false, "note": "x"}), "goes with a mark"),
        ] {
            l.refused("show_row", params, why);
            assert_eq!((l.tab(0).row, l.tab(0).examples.len()), (1, marked));
        }
    }

    #[test]
    fn examples_are_gone_through_with_a_key() {
        let mut l = events();
        press(&mut l, ".");
        assert_eq!(l.tab(0).row, 0);
        for (row, note) in [(1, "one"), (3, "two"), (4, "three")] {
            let r = l.ok("show_row", json!({"row": row, "note": note, "focus": false}));
            assert_eq!(r["cursor_moved"], json!(false));
        }
        assert_eq!(l.tab(0).row, 0, "the user is left where they are");
        l.ok("show_row", json!({"row": 1}));
        assert_eq!(l.tab(0).examples.len(), 3, "a row has one mark");
        let mut seen = vec![note_and_marks(&mut l).0.unwrap()];
        for _ in 0..3 {
            press(&mut l, ".");
            seen.push(note_and_marks(&mut l).0.unwrap());
        }
        assert_eq!(seen, ["✦ 1/3 one", "✦ 2/3 two", "✦ 3/3 three", "✦ 1/3 one"]);
        // from elsewhere: back to the one it was at
        press(&mut l, "G .");
        press(&mut l, "k .");
        assert_eq!(l.tab(0).row, 1);
        let r = l.ok("show_row", json!({"clear": true}));
        assert_eq!((&r["removed"], &r["marked"]), (&json!(3), &json!(0)));
        // and from another tab
        l.ok("show_row", json!({"row": 2, "note": "far", "focus": false}));
        l.ok("create_view", json!({"spec": {"unique": "pod"}}));
        assert_eq!(l.app.cur_group, 1);
        press(&mut l, ".");
        assert_eq!((l.app.cur_group, l.tab(0).row), (0, 2));
    }

    #[test]
    fn a_mark_stays_on_its_row() {
        let mut l = events();
        l.ok("show_row", json!({"row": 2, "note": "pull"}));
        press(&mut l, "g s");
        let shown = l.rows(0).iter().position(|r| r[2] == "Pulled").unwrap();
        assert_ne!(shown, 2, "{:?}", l.rows(0));
        press(&mut l, ".");
        assert_eq!(l.tab(0).row, shown);
        let marks = note_and_marks(&mut l).1;
        assert!(marks.len() == 1 && marks[0].contains("Pulled"), "{marks:?}");

        // a group is known by its key, while its count and place change
        l.ok("create_view", json!({"spec": {"unique": ["namespace", "pod"]}}));
        let r = l.ok("show_row", json!({"group": 1, "tab": 1, "where": "count == 1 and pod == 'web-1' or pod == 'api-2'", "note": "low"}));
        assert_eq!(r["values"]["pod"], "api-2");
        l.feed_now(&["prod,api-2,Killed", "prod,api-2,Killed", "prod,api-2,Killed"]);
        press(&mut l, ".");
        let row = l.view(1).row;
        assert_eq!(l.view_rows(1)[row][..3], v(&["4", "prod", "api-2"]));
        assert_eq!(note_and_marks(&mut l).0.as_deref(), Some("✦ low"));
    }

    #[test]
    fn a_mark_moves_with_the_lines_and_goes_with_its_own() {
        let mut l = events();
        for row in [0, 3] {
            l.ok("show_row", json!({"row": row, "focus": false}));
        }
        // the first two rows (and not the header) are dropped
        l.app.drop_lines(0, 1, 3);
        assert_eq!(l.rows(0).len(), 3);
        assert_eq!(l.tab(0).examples.len(), 1);
        press(&mut l, ".");
        assert_eq!(l.rows(0)[l.tab(0).row], v(&["dev", "web-1", "BackOff"]));
        // raw lines have marks as well
        let mut l = events();
        l.ok("set_delimiter", json!({"delimiter": "raw"}));
        l.ok("show_row", json!({"pattern": "pulled", "note": "here", "focus": false}));
        let (_, marks) = note_and_marks(&mut l);
        assert_eq!(marks, ["prod,api-2,Pulled"]);
        press(&mut l, ".");
        assert_eq!(note_and_marks(&mut l).0.as_deref(), Some("✦ here"));
    }

    // ── lines that do not parse, and the delimiter of the user's tab ──

    #[test]
    fn unparsed_lines_are_read_a_page_at_a_time() {
        let mut l = live(&[]);
        l.feed(&["a,b,c"].into_iter().chain(["1,2,3"; 12]).collect::<Vec<_>>());
        l.feed_now(&["broken", "4,5,6", "", "x,y", "7,8,9", "p,q,r,s,t", "9,9,9"]);
        let r = l.ok("get_unparsed", json!({"limit": 2}));
        assert_eq!((&r["total"], &r["blank"], &r["fields_expected"], &r["truncated"]), (&json!(3), &json!(1), &json!(3), &json!(true)), "{r}");
        assert_eq!(r["lines"][0]["text"], "broken");
        assert_eq!(r["lines"][1], json!({"line": 17, "fields": 2, "text": "x,y"}));
        let r = l.ok("get_unparsed", json!({"limit": 2, "offset": 2}));
        assert_eq!(r["lines"], json!([{"line": 19, "fields": 5, "text": "p,q,r,s,t"}]));
        assert_eq!(r["truncated"], json!(false));
        // the count is that of the accounting
        let a = l.ok("get_view", json!({}))["accounting"].to_string();
        assert!(a.contains("\"dropped\":4") || a.contains("\"unparsed\":4"), "{a}");
        // a line keeps its number when others are dropped before it
        l.app.drop_lines(0, 1, 14);
        let r = l.ok("get_unparsed", json!({}));
        assert_eq!(r["lines"][0], json!({"line": 17, "fields": 2, "text": "x,y"}));
        l.refused("get_unparsed", json!({"offset": -1}), "offset must be >= 0");
        l.refused("get_unparsed", json!({"limit": "x"}), "must be integers");
        l.ok("set_delimiter", json!({"delimiter": "raw"}));
        assert_eq!(l.ok("get_unparsed", json!({}))["total"], json!(0));
    }

    #[test]
    fn a_tab_of_the_user_is_split_another_way_in_place() {
        let mut l = live(&[]);
        l.feed(&["pod,reason", "api-1|a,BackOff|x", "api-2|b,Started|y"]);
        l.ok("rename_tab", json!({"tab": 0, "name": "mine"}));
        l.ok("highlight", json!({"pattern": "api"}));
        let name = l.tab(0).name.clone();
        let pane = l.tab(0).pane_id;
        press(&mut l, "s");
        // one that cannot be used leaves all as it was
        for (params, why) in [
            (json!({}), "pass 'delimiter', 'header' or both"),
            (json!({"delimiter": 3}), "must be a string"),
            (json!({"delimiter": "@@"}), "no line has the delimiter"),
            (json!({"delimiter": "raw", "header": true}), "'header' is for delimited text"),
            (json!({"delimiter": "json"}), "no valid JSON"),
            (json!({"delimiter": "csv", "tab": 7}), "'tab' must be"),
        ] {
            l.refused("set_delimiter", params, why);
            assert_eq!((l.columns(0), l.app.groups[0].tabs.len()), (v(&["pod", "reason"]), 1));
            assert!(l.tab(0).buf.as_ref().unwrap().sort.is_some());
        }
        let r = l.ok("set_delimiter", json!({"delimiter": "pipe", "header": false}));
        assert_eq!((&r["delimiter"], &r["group"], &r["tab"]), (&json!("|"), &json!(0), &json!(0)));
        assert_eq!((&r["previous"]["delimiter"], &r["previous"]["sort"]), (&json!(","), &json!("pod")));
        assert_eq!(r["accounting"]["reconciles"], json!(true), "{r}");
        assert_eq!(r["preview"]["rows"].as_array().unwrap().len(), l.rows(0).len());
        let t = l.tab(0);
        assert_eq!((&t.name, t.pane_id, t.highlights.len(), t.agent_created), (&name, pane, 1, false));
        assert_eq!((l.app.groups[0].tabs.len(), l.app.cur_group, l.app.groups[0].cur), (1, 0, 0));
        assert_eq!(l.columns(0), ["col1", "col2", "col3"]);
        // it follows the stream, and goes back
        l.feed_now(&["web-3|c,Killed|z"]);
        assert_eq!(l.rows(0).len(), 3);
        l.ok("set_delimiter", json!({"delimiter": ",", "header": true}));
        assert_eq!((l.columns(0), l.rows(0).len()), (v(&["pod", "reason"]), 3));
        // not the log, whose lines are of nless itself
        l.refused("set_delimiter", json!({"group": 1, "tab": 0, "delimiter": "raw"}), "writes the lines of this tab itself");
        // in the log of the agent
        let log = l.view_rows(0);
        let said: Vec<_> = log.iter().filter(|r| r[1] == "set_delimiter").map(|r| r[4].as_str()).collect();
        assert!(said.contains(&"split lines as pipe (was ,); first line is a row"), "{said:?}");
    }

    #[test]
    fn a_tab_among_others_keeps_its_place() {
        let mut l = events();
        press(&mut l, "N");
        assert_eq!((l.app.groups[0].tabs.len(), l.app.groups[0].cur), (2, 1));
        l.ok("set_delimiter", json!({"tab": 0, "delimiter": "raw"}));
        assert_eq!((l.app.groups[0].tabs.len(), l.app.groups[0].cur), (2, 1));
        assert_eq!(l.columns(0), ["log"]);
        assert_eq!(l.columns(1), ["namespace", "pod", "reason"]);
    }

    #[test]
    fn an_agent_reads_whether_rows_can_change_and_disconnects_when_asked() {
        let mut l = events();
        let input = |l: &mut Live, tab: usize| l.ok("get_view", json!({"group": 0, "tab": tab, "accounting": false}));
        let v = input(&mut l, 0);
        assert_eq!((&v["input"], v.get("input_closed")), (&json!("streaming"), None));
        // the log of the agent has no input
        let tabs = l.ok("list_tabs", json!({}));
        assert_eq!((&tabs["groups"][0]["tabs"][0]["input"], &tabs["groups"][1]["tabs"][0]["input"]), (&json!("streaming"), &json!("none")));
        ex(&mut l, "pause");
        assert_eq!(input(&mut l, 0)["input"], "paused");
        ex(&mut l, "resume");
        press(&mut l, "N");
        let rows = l.rows(0).len();
        let r = l.ok("disconnect", json!({"tab": 0}));
        assert_eq!((&r["disconnected"], &r["input"], &r["tabs_on_input"], &r["group"], &r["tab"]), (&json!("closed"), &json!("disconnected"), &json!(2), &json!(0), &json!(0)), "{r}");
        assert_eq!((&r["row_count"], &r["input_closed"]), (&json!(rows), &json!({"at_limit": false, "at_line": rows + 1, "lines_not_kept": 0})), "{r}");
        assert!(l.app.gate.is_closed(l.source));
        assert_eq!(l.tab(0).flash_text(), Some("Agent: disconnected the input; what was read stays"));
        // every tab of that input is stopped
        assert_eq!(input(&mut l, 1)["input"], "disconnected");
        l.finish();
        assert_eq!((input(&mut l, 0)["input"].clone(), l.rows(0).len()), (json!("disconnected"), rows));
        assert_eq!(l.ok("disconnect", json!({"tab": 1}))["disconnected"], "ended");
        l.refused("disconnect", json!({"group": 1, "tab": 0}), "this tab has no input");
        l.turn();
        let log = l.view_rows(0);
        let said: Vec<_> = log.iter().filter(|r| r[1] == "disconnect").map(|r| r[5].as_str()).collect();
        assert_eq!(said, [format!("input closed at {rows} rows").as_str(), "nothing to disconnect: the input had ended", "refused: this tab has no input: nless writes its lines itself"], "{said:?}");
        // an input that ended by itself
        let mut l = events();
        l.finish();
        assert_eq!(input(&mut l, 0)["input"], "ended");
    }

    // ── the MCP bridge ──

    fn tool(name: &str, args: J) -> J {
        let msg = json!({"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {"name": name, "arguments": args}});
        crate::mcp::handle_message(msg.as_object().unwrap()).unwrap()["result"].clone()
    }

    fn text(r: &J) -> &str {
        r["content"][0]["text"].as_str().unwrap()
    }

    #[test]
    fn mcp_drives_a_live_app() {
        use std::os::unix::fs::PermissionsExt;
        let mut l = events();
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let sock = dir.path().join(format!("{}.sock", std::process::id())).to_string_lossy().into_owned();
        let _server = crate::control_server::start(l.app.tx.clone(), Some(sock)).unwrap();
        let d = dir.path().to_string_lossy().into_owned();
        let client = std::thread::spawn(move || {
            crate::mcp::TEST_SOCKET_DIR.with(|t| *t.borrow_mut() = Some(d));
            let hello = json!({"id": 1, "method": "initialize", "params": {"clientInfo": {"name": "test-agent", "title": "Test Agent"}}});
            crate::mcp::handle_message(hello.as_object().unwrap());
            let shown = tool("nless_show_row", json!({"group": 0, "tab": 0, "pattern": "web-1", "note": "here", "focus": false}));
            assert_eq!(shown["isError"], json!(false), "{shown}");
            assert_eq!(serde_json::from_str::<J>(text(&shown)).unwrap()["row"], 3);
            let left = tool("nless_get_unparsed", json!({"group": 0, "tab": 0, "limit": 5}));
            assert_eq!(serde_json::from_str::<J>(text(&left)).unwrap()["total"], 0, "{left}");
            let split = tool("nless_set_delimiter", json!({"group": 0, "tab": 0, "delimiter": "csv"}));
            assert_eq!(split["isError"], json!(false), "{split}");
            tool("nless_create_view", json!({"name": "by ns", "unique": ["namespace"], "focus": false, "delimiter": "csv"}))
        });
        let end = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !client.is_finished() {
            assert!(std::time::Instant::now() < end, "no reply");
            l.turn();
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        let r = client.join().unwrap();
        assert_eq!(r["isError"], json!(false), "{r}");
        let view: J = serde_json::from_str(text(&r)).unwrap();
        assert_eq!(view["unique"], json!(["namespace"]));
        assert_eq!(view["row_count"], 2);
        assert_eq!(l.app.cur_group, 0);
        assert!(l.view(1).name.ends_with("by ns"));
        assert_eq!(l.app.groups[1].name, "✦ Test Agent");
    }

    #[test]
    fn mcp_without_a_session() {
        let dir = tempfile::tempdir().unwrap();
        // a file that is no live socket, whatever runs under that pid
        std::fs::write(dir.path().join("4194311.sock"), "").unwrap();
        crate::mcp::TEST_SOCKET_DIR.with(|t| *t.borrow_mut() = Some(dir.path().to_string_lossy().into_owned()));
        assert!(crate::mcp::discover().is_empty());
        let r = tool("nless_get_view", json!({}));
        assert_eq!(r["isError"], json!(true));
        assert!(text(&r).contains("nless --listen"), "{r}");
        let msg = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"});
        let tools = crate::mcp::handle_message(msg.as_object().unwrap()).unwrap();
        for t in tools["result"]["tools"].as_array().unwrap() {
            assert_eq!(t["inputSchema"]["type"], "object", "{}", t["name"]);
        }
    }
}

// ── saved state applied to an open tab ──────────────────────────────

mod sessions {
    use super::*;
    use crate::sessions::*;

    const PEOPLE: [&str; 3] = ["name,age,city", "Alice,30,NYC", "Bob,25,LA"];

    fn people() -> Live {
        let mut l = live(&[]);
        l.feed(&PEOPLE);
        l
    }

    fn capture(l: &Live) -> BufferState {
        capture_tab(l.tab(0), l.app.data_of(l.tab(0)), false)
    }

    fn apply(l: &mut Live, s: &BufferState) -> Vec<String> {
        let (t, d) = l.app.tab_and_data().unwrap();
        apply_state(t, d, s, &mut crate::ingest::Notes::default())
    }

    /// Change a tab, capture it, apply that to a new one, capture again.
    fn round_trip(change: impl Fn(&mut Live)) -> Live {
        let mut a = people();
        change(&mut a);
        let s = capture(&a);
        let mut b = people();
        assert_eq!(apply(&mut b, &s), Vec::<String>::new());
        assert_eq!(capture(&b), s);
        assert_eq!(b.rows(0), a.rows(0));
        assert_eq!(b.columns(0), a.columns(0));
        b
    }

    fn filter(column: &str, pattern: &str) -> SessionFilter {
        SessionFilter { column: Some(column.into()), pattern: pattern.into(), exclude: false, flags: 2, expr: None }
    }

    fn computed(name: &str, from: &str) -> SessionComputedColumn {
        SessionComputedColumn {
            name: name.into(),
            col_ref: from.into(),
            delimiter_regex: Some(r"(\w)\w+".into()),
            delimiter_regex_flags: 2,
            ..Default::default()
        }
    }

    #[test]
    fn round_trips() {
        let l = round_trip(|_| ());
        assert_eq!(capture(&l).delimiter.as_deref(), Some(","));
        assert_eq!(l.columns(0).len(), 3);

        let l = round_trip(|l| {
            let (t, d) = l.app.tab_and_data().unwrap();
            let b = t.buf.as_mut().unwrap();
            crate::actions::set_sort(b, Some(("name".into(), true)));
            b.rebuild(d);
        });
        assert_eq!(l.rows(0)[0][0], "Bob");

        let l = round_trip(|l| {
            let s = BufferState { filters: vec![filter("name", "aLICE")], ..capture(l) };
            assert!(apply(l, &s).is_empty());
        });
        assert_eq!(l.rows(0), [v(&["Alice", "30", "NYC"])]);
        assert_ne!(capture(&l).filters[0].flags & 2, 0);

        let l = round_trip(|l| {
            l.app.tab_and_data().unwrap().0.highlights.push(crate::app::Highlight {
                pattern: "Alice".into(),
                color: "#ff0000".into(),
                column: None,
                whole_row: false,
            })
        });
        let h = &l.tab(0).highlights[0];
        assert_eq!((h.pattern.as_str(), h.color.as_str()), ("Alice", "#ff0000"));
    }

    #[test]
    fn what_is_missing_is_reported() {
        let base = capture(&people());
        let cases: Vec<(BufferState, &str)> = vec![
            (BufferState { filters: vec![filter("nonexistent", "foo")], ..base.clone() }, "nonexistent"),
            (BufferState { sort_column: Some("nonexistent".into()), sort_reverse: true, ..base.clone() }, "nonexistent"),
            (BufferState { unique_column_names: vec!["nonexistent".into()], ..base.clone() }, "nonexistent"),
            (BufferState { computed_columns: vec![computed("cc1", "nonexistent")], ..base.clone() }, "nonexistent"),
            (
                BufferState { columns: vec![SessionColumn { name: "gone".into(), hidden: true, ..Default::default() }], ..base.clone() },
                "column setting",
            ),
        ];
        for (s, why) in &cases {
            let mut l = people();
            let skipped = apply(&mut l, s);
            assert!(skipped.len() == 1 && skipped[0].contains(why), "{skipped:?}");
            let b = l.tab(0).buf.as_ref().unwrap();
            // a filter stays: its column might appear later
            assert_eq!(b.filters.len(), s.filters.len());
            assert!(b.sort.is_none());
        }
        let all = BufferState {
            filters: cases[0].0.filters.clone(),
            sort_column: Some("nonexistent".into()),
            columns: cases[4].0.columns.clone(),
            ..base
        };
        assert_eq!(apply(&mut people(), &all).len(), 3);
    }

    #[test]
    fn a_computed_column_keeps_its_flags() {
        let mut l = people();
        let s = BufferState { computed_columns: vec![computed("cc1", "name")], ..capture(&l) };
        assert_eq!(apply(&mut l, &s), Vec::<String>::new());
        let back = capture(&l);
        let c = back.computed_columns.iter().find(|c| c.name == "cc1").unwrap();
        assert_eq!(c.delimiter_regex.as_deref(), Some(r"(\w)\w+"));
        assert_ne!(c.delimiter_regex_flags & 2, 0);
        assert_eq!(l.rows(0)[0].last().unwrap(), "A");
    }

    /// The row accounting matches with the pattern's flags too.
    #[test]
    fn rows_an_extract_missed_are_counted_with_its_flags() {
        let mut c = computed("cc1", "name");
        c.delimiter_regex = Some("([a-z])[a-z]+".into());
        let missed = |l: &Live| crate::stats::account_tab(&l.app, l.tab(0)).unwrap().to_string().contains("did not match");
        for (flags, expect) in [(34, false), (32, true)] {
            c.delimiter_regex_flags = flags;
            let s = BufferState { computed_columns: vec![c.clone()], ..capture(&people()) };
            let mut l = people();
            assert_eq!(apply(&mut l, &s), Vec::<String>::new());
            assert_eq!(missed(&l), expect, "flags {flags}");
        }
    }

    #[test]
    fn an_old_file_gets_the_defaults() {
        let s = state_from_value(&serde_json::json!({"delimiter": ",", "raw_mode": false, "filters": [], "columns": []})).unwrap();
        assert_eq!(s, BufferState { delimiter: Some(",".into()), ..Default::default() });
    }
}

/// A search for plain text finds the same cells whichever way it looks:
/// in every cell, in each line first, or in the whole text first.
#[test]
fn a_plain_search_finds_the_same_cells_each_way() {
    use crossterm::event::Event as Term;
    let mut l = live(&[]);
    l.feed(&[
        "id,text,note",
        // the cell is `say "hi" now`, which the line does not hold
        r#"1,"say ""hi"" now",alp"#,
        // "alp" and "ha" lie end to end in the text and are no match
        "ha,plain,alpha",
        r#"3,"a,b",Alpha"#,
        "4,x,beta",
        "5,,héllo alpha",
    ]);
    let found = |l: &Live, what: &str, from: usize| -> Vec<(String, usize)> {
        let tab = l.app.cur_tab().unwrap();
        let (b, d) = (tab.buf.as_ref().unwrap(), l.app.data_of(tab));
        let mut counts = vec![];
        for pat in ["alpha", "\"hi\" n", "a,b", "x", "zeta", "h", "é", "5", "nothing", "alp"] {
            let re = fancy_regex::Regex::new(&format!("(?i){pat}")).unwrap();
            let cells = crate::actions::find_matches_by(b, d, &re, from, 0);
            for mode in [1, 2] {
                let got = crate::actions::find_matches_by(b, d, &re, from, mode);
                assert_eq!(got, cells, "{what}: {pat:?} looked for in way {mode}");
            }
            counts.push((pat.to_string(), cells.len()));
        }
        counts
    };
    let count = |c: &[(String, usize)], pat: &str| c.iter().find(|(p, _)| p == pat).unwrap().1;
    let c = found(&l, "as loaded", 0);
    assert_eq!((count(&c, "alpha"), count(&c, "\"hi\" n"), count(&c, "a,b"), count(&c, "zeta")), (3, 1, 1, 0), "{c:?}");
    // sorted by the last column
    for k in ["l", "l", "s"] {
        l.app.on_event(Term::Key(crate::golden::key_event(k)));
    }
    l.turn();
    assert_eq!(count(&found(&l, "sorted", 0), "alpha"), 3);
    // a column whose cells are rewritten: "zeta" is in no line
    for k in ["h", ":"] {
        l.app.on_event(Term::Key(crate::golden::key_event(k)));
    }
    l.app.on_event(Term::Paste("s/x/zeta/".into()));
    l.app.on_event(Term::Key(crate::golden::key_event("enter")));
    l.turn();
    assert_eq!(count(&found(&l, "rewritten", 0), "zeta"), 1);
    // rows that arrive later, looked at from the first of them
    let before = l.tab(0).rows();
    l.feed(&[r#"6,"more ""hi"" now",alpha"#, "7,x,y"]);
    let c = found(&l, "more rows", before.min(l.app.cur_tab().unwrap().rows()));
    assert!(count(&c, "h") > 0, "{c:?}");
    found(&l, "all rows again", 0);
}

#[test]
fn a_fast_stream_shows_its_new_rows_once_it_is_seen_to_pause() {
    let batch = |from: usize| -> Vec<String> { (from..from + 5000).map(|i| format!("{i},x")).collect() };
    let mut l = live(&[]);
    l.feed(&["id,name", "0,x"]);
    l.app.streams[0].started -= std::time::Duration::from_secs(2);
    // 5,000 lines in a frame, frame after frame: it could be a file
    // being read through
    l.feed_now(&batch(1));
    l.feed_now(&batch(5001));
    assert!(!l.tab(0).parse.initial_load_done);
    assert!(!l.tab(0).is_fresh(l.rows(0).len() - 1));
    // the reader found the source stopping between its writes
    l.app.tx.send(Event::Paced { source: l.source }).unwrap();
    l.feed_now(&batch(10_001));
    assert!(l.tab(0).parse.initial_load_done);
    let before = l.rows(0).len();
    l.feed_now(&batch(15_001));
    assert_eq!(l.rows(0).len(), before + 5000);
    assert!(!l.tab(0).is_fresh(before - 1));
    assert!(l.tab(0).is_fresh(before));
    assert!(l.tab(0).is_fresh(before + 4999));
}

// ── a limit on the lines held, and the memory ───────────────────────

mod limits {
    use super::*;
    use crate::memory::Sample;
    use std::time::{Duration, Instant};

    /// Rows `from..to` of the table `id,name,n`: every third is of `a`.
    fn csv(from: usize, to: usize) -> Vec<String> {
        (from..to).map(|i| format!("{i},{},{}", ["a", "b", "b"][i % 3], (i * 7) % 100)).collect()
    }

    /// An app that has read the header and rows `0..n`.
    fn fed(args: &[&str], n: usize) -> Live {
        let mut l = live(args);
        let mut first = vec!["id,name,n".to_string()];
        first.extend(csv(0, n));
        l.feed(&first);
        l
    }

    fn ids(l: &Live, tab: usize) -> Vec<usize> {
        l.rows(tab).iter().map(|r| r[0].parse().unwrap()).collect()
    }

    fn gone(l: &Live) -> usize {
        l.app.streams[l.tab(0).stream].data.lines.gone
    }

    fn ex(l: &mut Live, command: &str) {
        crate::exmode::submit(&mut l.app, command);
        l.turn();
    }

    fn press(l: &mut Live, keys: &str) {
        for k in keys.split(' ') {
            l.app.on_event(crossterm::event::Event::Key(crate::golden::key_event(k)));
        }
        l.turn();
    }

    fn titles(l: &Live) -> Vec<String> {
        l.app.toasts.iter().map(|t| t.title.clone()).collect()
    }

    fn status(l: &Live) -> String {
        crate::statusbar::build(&l.app)
    }

    /// The rows add up for the lines that are held.
    fn reconciles(l: &Live, tab: usize) -> serde_json::Value {
        let r = crate::stats::account_tab(&l.app, l.tab(tab)).unwrap();
        assert_eq!(r["reconciles"], serde_json::json!(true), "{r}");
        r
    }

    /// A column of few values is asked by its dictionary, and what is
    /// shown is what is shown without one: as rows come, as the oldest go,
    /// and as the column comes to have too many values and few again.
    #[test]
    fn a_dictionary_changes_nothing_that_is_shown() {
        fn run(no_dict: bool) -> Vec<String> {
            crate::buffer::NO_DICT.with(|n| n.set(no_dict));
            let mut seen = vec![];
            let mut l = fed(&["--max-lines", "400"], 300);
            // (name: `a` and `b`; n: a hundred values; id: one for each row)
            let made = |l: &Live, col: usize| {
                let t = l.tab(0);
                l.app.data_of(t).tables[t.buf.as_ref().unwrap().table].dict_made(col).is_some()
            };
            let mut note = |l: &Live, what: &str| {
                for i in 0..l.app.groups[0].tabs.len() {
                    let (t, b) = (l.tab(i), l.tab(i).buf.as_ref().unwrap());
                    // (but the time each line came, which is the time of the run)
                    let timed = |c: &usize| !matches!(b.columns[*c].src, crate::buffer::Src::Arrival);
                    let values: Vec<_> = (0..b.columns.len()).filter(timed).map(|c| b.values_by_count(l.app.data_of(t), c)).collect();
                    seen.push(format!("{what} / tab {i}: {:?} {:?} {values:?}", l.columns(i), l.rows(i)));
                }
            };
            note(&l, "read");
            assert_eq!((made(&l, 1), made(&l, 2), made(&l, 0)), (!no_dict, !no_dict, false));
            ex(&mut l, "filter name ^a");
            ex(&mut l, "exclude n [05]$");
            note(&l, "filtered");
            press(&mut l, "1");
            ex(&mut l, "exclude name a");
            press(&mut l, "1 l U");
            note(&l, "grouped");
            assert_eq!(l.app.groups[0].tabs.len(), 5, "{seen:?}");
            // a few more rows, then enough that the oldest go
            l.feed(&csv(300, 330));
            note(&l, "more");
            l.feed(&csv(330, 700));
            note(&l, "the oldest gone");
            // a value there was not, and one of no letters
            l.feed(&(700..760).map(|i| format!("{i},{},{}", ["c", "", "a"][i % 3], i % 7)).collect::<Vec<_>>());
            note(&l, "new values");
            // more names than a dictionary holds
            l.feed(&(760..1100).map(|i| format!("{i},x{i},{}", i % 7)).collect::<Vec<_>>());
            note(&l, "many values");
            assert!(!made(&l, 1));
            // and those rows gone again
            l.feed(&csv(1100, 1300));
            l.feed(&csv(1300, 1600));
            note(&l, "few values again");
            assert_eq!((made(&l, 1), ids(&l, 0)), (!no_dict, (1200..1600).collect::<Vec<_>>()));
            l.finish();
            note(&l, "done");
            for i in 0..5 {
                reconciles(&l, i);
            }
            crate::buffer::NO_DICT.with(|n| n.set(false));
            seen
        }
        let (with, without) = (run(false), run(true));
        assert_eq!(with.len(), without.len());
        for (a, b) in with.iter().zip(&without) {
            let at = a.bytes().zip(b.bytes()).position(|(x, y)| x != y).unwrap_or(a.len().min(b.len()));
            let near = |s: &str| s[at.saturating_sub(60)..(at + 60).min(s.len())].to_string();
            assert!(a == b, "{}\nwith:    …{}…\nwithout: …{}…", &a[..a.find(':').unwrap()], near(a), near(b));
        }
        // (and the filters did filter: `a` rows whose n ends in neither 0 nor 5)
        assert!(with.last().unwrap().contains("tab 4"), "{:?}", with.last());
    }

    #[test]
    fn the_newest_lines_are_kept_and_the_rest_are_counted() {
        let mut l = fed(&["--max-lines", "100"], 150);
        let mut read = 150;
        for more in [0, 1, 250, 99, 500] {
            l.feed(&csv(read, read + more));
            read += more;
            assert_eq!(ids(&l, 0), (read - 100..read).collect::<Vec<_>>());
            assert_eq!(gone(&l) + l.rows(0).len(), read);
            // the header is not one of the lines that go
            assert_eq!((l.columns(0), l.header()), (v(&["id", "name", "n"]), "id,name,n"));
        }
        assert!(status(&l).contains("900 oldest lines (limit 100, --max-lines)"), "{}", status(&l));
        l.finish();
        let r = reconciles(&l, 0);
        assert_eq!((r["source"]["lines"].as_u64(), r["source"]["dropped_lines"].as_u64()), (Some(101), Some(900)));
        assert!(r["notes"].to_string().contains("900 older lines were dropped"), "{r}");
    }

    #[test]
    fn nothing_goes_without_a_limit() {
        let mut l = fed(&[], 500);
        l.feed(&csv(500, 5000));
        assert_eq!((l.rows(0).len(), gone(&l)), (5000, 0));
        assert!(!status(&l).contains("Dropped") && !status(&l).contains("Limit"), "{}", status(&l));
        // a limit that is set says so before it has cost a line
        ex(&mut l, "limit 10k");
        assert_eq!((l.rows(0).len(), gone(&l)), (5000, 0));
        assert!(status(&l).contains("newest 10,000 lines"), "{}", status(&l));
        ex(&mut l, "limit off");
        assert!(l.app.limit.is_none());
        ex(&mut l, "limit many");
        assert!(l.notices().iter().any(|n| n.contains("Not a limit: many")), "{:?}", l.notices());
    }

    #[test]
    fn every_view_of_the_stream_loses_the_same_rows() {
        let mut l = fed(&[], 200);
        ex(&mut l, "filter name a");
        assert_eq!(l.app.groups[0].tabs.len(), 2);
        let of_a = |from: usize, to: usize| (from..to).filter(|i| i % 3 == 0).collect::<Vec<_>>();
        assert_eq!(ids(&l, 1), of_a(0, 200));
        ex(&mut l, "limit 50");
        assert_eq!(ids(&l, 0), (150..200).collect::<Vec<_>>());
        assert_eq!(ids(&l, 1), of_a(150, 200));
        l.feed(&csv(200, 220));
        assert_eq!(ids(&l, 0), (170..220).collect::<Vec<_>>());
        assert_eq!(ids(&l, 1), of_a(170, 220));
        l.finish();
        reconciles(&l, 0);
        reconciles(&l, 1);
    }

    #[test]
    fn a_sorted_view_and_a_grouped_one_stay_right() {
        let mut l = fed(&[], 200);
        ex(&mut l, "sort id desc");
        ex(&mut l, "limit 50");
        assert_eq!(ids(&l, 0), (150..200).rev().collect::<Vec<_>>());
        l.feed(&csv(200, 230));
        assert_eq!(ids(&l, 0), (180..230).rev().collect::<Vec<_>>());

        let mut l = fed(&["-u", "name", "--max-lines", "50"], 200);
        let counts = |l: &Live| {
            let mut c: Vec<Vec<String>> = l.rows(0).iter().map(|r| r[..2].to_vec()).collect();
            c.sort();
            c
        };
        // ids 150..200: 17 are of `a`
        assert_eq!(counts(&l), [v(&["17", "a"]), v(&["33", "b"])]);
        l.feed(&csv(200, 201));
        assert_eq!(counts(&l), [v(&["16", "a"]), v(&["34", "b"])]);
    }

    #[test]
    fn the_cursor_and_the_marks_stay_on_their_rows() {
        let mut l = fed(&[], 100);
        l.feed(&csv(100, 110));
        {
            let t = &mut l.app.groups[0].tabs[0];
            // the last ten are the ones that have just arrived
            t.fresh_since = Some(100);
            (t.tailing, t.row, t.scroll_y) = (false, 80, 70);
            t.marks.insert('a', 90);
            t.marks.insert('b', 10);
        }
        ex(&mut l, "limit 50");
        assert_eq!(ids(&l, 0), (60..110).collect::<Vec<_>>());
        let t = l.tab(0);
        assert_eq!((t.row, t.scroll_y, ids(&l, 0)[t.row]), (20, 10, 80));
        // a mark on a row that went is gone with it
        assert_eq!((t.marks.get(&'a'), t.marks.get(&'b')), (Some(&30), None));
        // the rows that had just arrived are still the new ones
        assert!(!t.is_fresh(39) && t.is_fresh(40));
        // a cursor on a row that went is on the oldest that is left
        (l.app.groups[0].tabs[0].row, l.app.groups[0].tabs[0].scroll_y) = (5, 0);
        ex(&mut l, "limit 20");
        assert_eq!((l.tab(0).row, l.tab(0).marks.get(&'a')), (0, Some(&0)));
        // and one that follows the stream is on the newest
        l.app.groups[0].tabs[0].tailing = true;
        ex(&mut l, "limit 10");
        assert_eq!(l.tab(0).row, 9);
    }

    #[test]
    fn drop_clears_the_rows_and_the_stream_goes_on() {
        let mut l = fed(&[], 100);
        ex(&mut l, "drop");
        assert_eq!((l.rows(0).len(), gone(&l), l.tab(0).row), (0, 100, 0));
        assert_eq!((l.columns(0), l.header()), (v(&["id", "name", "n"]), "id,name,n"));
        assert!(l.notices().iter().any(|n| n.contains("Dropped 100 lines")), "{:?}", l.notices());
        assert!(status(&l).contains("100 oldest lines"), "{}", status(&l));
        l.feed(&csv(100, 110));
        assert_eq!(ids(&l, 0), (100..110).collect::<Vec<_>>());
        ex(&mut l, "drop");
        ex(&mut l, "drop");
        assert_eq!((l.rows(0).len(), gone(&l)), (0, 110));
        assert!(l.notices().iter().any(|n| n.contains("No rows to drop")));
    }

    #[test]
    fn json_keeps_its_columns_when_the_first_line_goes() {
        let json = |from: usize, to: usize| -> Vec<String> {
            (from..to).map(|i| format!(r#"{{"id": {i}, "name": "n{i}"}}"#)).collect()
        };
        let mut l = live(&["--max-lines", "10"]);
        l.feed(&json(0, 40));
        assert_eq!(l.columns(0), v(&["id", "name"]));
        assert_eq!(ids(&l, 0), (30..40).collect::<Vec<_>>());
        l.feed(&json(40, 45));
        assert_eq!((ids(&l, 0), l.columns(0)), ((35..45).collect::<Vec<_>>(), v(&["id", "name"])));
        assert_eq!(gone(&l), 35);
        l.finish();
        reconciles(&l, 0);
    }

    #[test]
    fn lines_left_out_are_counted_among_those_held() {
        let odd = |from: usize, to: usize| -> Vec<String> {
            (from..to).map(|i| if i % 10 == 9 { format!("oops-{i}") } else { format!("{i},a,{i}") }).collect()
        };
        let mut l = live(&[]);
        let mut first = vec!["id,name,n".to_string()];
        first.extend(odd(0, 100));
        l.feed(&first);
        assert_eq!((l.rows(0).len(), l.skipped()), (90, 10));
        press(&mut l, "~");
        let left_out = |l: &Live| l.rows(1).iter().map(|r| r.join(" ")).collect::<Vec<_>>();
        assert_eq!(left_out(&l).len(), 10);
        ex(&mut l, "limit 30");
        assert_eq!((l.rows(0).len(), l.skipped(), gone(&l)), (27, 3, 70));
        assert_eq!(left_out(&l), ["oops-79", "oops-89", "oops-99"]);
        l.feed(&odd(100, 120));
        assert_eq!((l.rows(0).len(), l.skipped(), gone(&l)), (27, 3, 90));
        assert_eq!(left_out(&l), ["oops-99", "oops-109", "oops-119"]);
        l.finish();
        reconciles(&l, 0);
    }

    #[test]
    fn merged_files_are_held_to_the_limit_together() {
        let dir = tempfile::tempdir().unwrap();
        let path = |name: &str, from: usize| {
            let p = dir.path().join(name);
            std::fs::write(&p, format!("id,name,n\n{}\n", csv(from, from + 100).join("\n"))).unwrap();
            p.to_str().unwrap().to_string()
        };
        let (a, b) = (path("a.csv", 0), path("b.csv", 100));
        let _home = fresh_config();
        let mut app = App::new(options(&["--merge", &a, &b, "--max-lines", "60"]), false);
        app.size = crate::golden::SIZE;
        app.open_initial();
        let start = Instant::now();
        while !app.streams[0].done && start.elapsed() < Duration::from_secs(20) {
            app.pump();
            std::thread::sleep(Duration::from_millis(2));
        }
        app.pump();
        app.settle();
        let t = &app.groups[0].tabs[0];
        let (columns, rows) = app.view_rows(t);
        assert!(columns.contains(&"_source".to_string()), "{columns:?}");
        // 202 lines: the header that is kept, 60 that are held, the rest gone
        // (the second file's header is a line, and no row)
        let d = app.data_of(t);
        assert_eq!((d.lines.len(), d.lines.gone), (61, 141));
        assert!(rows.len() == 60 || rows.len() == 59, "{} rows", rows.len());
        let id = columns.iter().position(|c| c == "id").unwrap();
        let mut seen: Vec<usize> = rows.iter().map(|r| r[id].parse().unwrap()).collect();
        seen.sort();
        seen.dedup();
        assert_eq!(seen.len(), rows.len());
        let r = crate::stats::account_tab(&app, t).unwrap();
        assert_eq!(r["reconciles"], serde_json::json!(true), "{r}");
    }

    #[test]
    fn a_file_read_to_its_end_is_followed_until_it_is_disconnected() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("a.csv");
        std::fs::write(&p, format!("id,name,n\n{}\n", csv(0, 10).join("\n"))).unwrap();
        let _home = fresh_config();
        let mut app = App::new(options(&[p.to_str().unwrap()]), false);
        app.open_initial();
        let start = Instant::now();
        while !app.streams[0].done && start.elapsed() < Duration::from_secs(20) {
            app.pump();
            std::thread::sleep(Duration::from_millis(2));
        }
        // (its rows can still change: lines written to it are read)
        assert_eq!(app.input_state(0), "following");
        assert_eq!(app.disconnect(0, false), crate::limit::Disconnected::Unfollowed);
        assert_eq!(app.input_state(0), "disconnected");
    }

    #[test]
    fn joined_json_is_held_to_the_limit_and_so_are_its_lines() {
        let object = |i: usize| vec!["  {".to_string(), format!("    \"id\": {i},"), format!("    \"name\": \"n{i}\""), "  },".to_string()];
        let mut l = live(&["--raw"]);
        let mut doc = vec!["[".to_string()];
        doc.extend((0..20).flat_map(object));
        l.feed(&doc);
        press(&mut l, "D j s o n");
        crate::layout::refresh(&mut l.app);
        press(&mut l, "enter");
        let cells = |l: &Live| -> Vec<String> {
            let t = l.app.cur_tab().unwrap();
            let (b, d) = (t.buf.as_ref().unwrap(), l.app.data_of(t));
            (0..b.len()).map(|i| b.cell(d, i, 0).into_owned()).collect()
        };
        assert_eq!(cells(&l).len(), 20);
        ex(&mut l, "limit 6");
        assert_eq!(cells(&l), ["14", "15", "16", "17", "18", "19"]);
        l.feed(&(20..23).flat_map(object).collect::<Vec<_>>());
        assert_eq!(cells(&l), ["17", "18", "19", "20", "21", "22"]);
        // the lines it was read from are held to the same limit
        crate::actions::do_switch(&mut l.app, "raw");
        assert_eq!(cells(&l), ["    \"name\": \"n21\"", "  },", "  {", "    \"id\": 22,", "    \"name\": \"n22\"", "  },"]);
    }

    fn at(used_mb: u64, left_mb: u64) -> Sample {
        Sample { used: used_mb << 20, left: left_mb << 20 }
    }

    #[test]
    fn short_memory_is_told_of_then_asked_about_then_reading_stops() {
        let mut l = fed(&[], 100);
        let t0 = Instant::now();
        let s = Duration::from_secs;
        l.app.take_memory(at(500, 500), t0);
        assert!(titles(&l).is_empty() && !status(&l).contains("Memory"), "{:?}", titles(&l));
        l.app.take_memory(at(800, 200), t0 + s(1));
        assert_eq!(titles(&l), ["Memory is getting short"]);
        assert!(l.notices()[0].contains("nless holds 800 MB and 200 MB is left (80% used)"), "{:?}", l.notices());
        assert!(status(&l).contains("800 MB held, 200 MB left"), "{}", status(&l));
        // told once: not again a second later
        l.app.take_memory(at(810, 190), t0 + s(2));
        assert_eq!(titles(&l).len(), 1);
        l.app.take_memory(at(920, 80), t0 + s(3));
        let asked = l.app.select.as_ref().expect("asked what to do");
        assert_eq!((asked.id.as_str(), asked.options.len()), ("memory_select", 4));
        // the first choice: the newest half from now on
        press(&mut l, "enter");
        assert!(l.app.select.is_none());
        assert_eq!(l.app.limit.map(|x| x.lines), Some(50));
        assert_eq!((ids(&l, 0), gone(&l)), ((50..100).collect::<Vec<_>>(), 50));
        // it still fills: the reading stops, and the question is what
        // to do before it goes on
        l.app.take_memory(at(980, 20), t0 + s(4));
        assert!(l.app.is_paused());
        assert!(titles(&l).contains(&"Memory is full: reading is paused".to_string()), "{:?}", titles(&l));
        assert!(status(&l).contains("Paused"), "{}", status(&l));
        let asked = l.app.select.as_ref().expect("asked what to do");
        assert!(asked.title.starts_with("Memory is full, reading is paused") && asked.options[0].0.contains("and read on"), "{asked:?}");
        press(&mut l, "enter");
        assert!(!l.app.is_paused() && !status(&l).contains("Paused"));
        assert_eq!((l.app.limit.map(|x| x.lines), l.rows(0).len()), (Some(25), 25));
        // what said that the reading is paused is gone with the pause
        assert!(!titles(&l).iter().any(|t| t.contains("paused")), "{:?}", titles(&l));
    }

    #[test]
    fn memory_that_goes_up_and_down_is_not_told_of_each_time() {
        let mut l = fed(&[], 100);
        let t0 = Instant::now();
        let short = |l: &Live| titles(l).iter().filter(|t| *t == "Memory is getting short").count();
        for k in 0..20u64 {
            let (used, left) = if k % 2 == 0 { (800, 200) } else { (500, 500) };
            l.app.take_memory(at(used, left), t0 + Duration::from_secs(k));
        }
        assert_eq!(short(&l), 1);
        assert!(!status(&l).contains("Memory"));
        l.app.take_memory(at(800, 200), t0 + Duration::from_secs(400));
        assert_eq!(short(&l), 2);
        assert!(status(&l).contains("800 MB held, 200 MB left"), "{}", status(&l));
        // the question is another matter: it is asked whenever it gets there
        l.app.take_memory(at(500, 500), t0 + Duration::from_secs(401));
        l.app.take_memory(at(930, 70), t0 + Duration::from_secs(402));
        assert!(l.app.select.is_some());
    }

    #[test]
    fn a_step_in_the_memory_stops_the_reading_and_then_asks() {
        // one reading fine, the next full: a large table growing
        let mut l = fed(&[], 100);
        let t0 = Instant::now();
        let s = Duration::from_secs;
        l.app.take_memory(at(500, 500), t0);
        l.app.take_memory(at(990, 10), t0 + s(1));
        assert!(l.app.is_paused() && l.app.select.is_some());
        // the step is over a second later: the question stays
        l.app.take_memory(at(800, 200), t0 + s(2));
        assert_eq!(l.app.select.as_ref().map(|x| x.options[2].0.as_str()), Some("Stay paused; :resume reads on"));
        press(&mut l, "down down enter");
        assert!(l.app.is_paused() && l.app.select.is_none());
        assert_eq!((l.rows(0).len(), gone(&l)), (100, 0));
        ex(&mut l, "resume");
        assert!(!l.app.is_paused() && !status(&l).contains("Paused"));
        // stopped once: the user let it go on, and it is not stopped again
        l.app.take_memory(at(990, 10), t0 + s(3));
        assert!(!l.app.is_paused() && l.app.select.is_none());
    }

    #[test]
    fn the_question_waits_for_an_open_prompt_and_can_be_declined() {
        let mut l = fed(&[], 100);
        let t0 = Instant::now();
        crate::exmode::open(&mut l.app);
        l.app.take_memory(at(920, 80), t0);
        assert!(l.app.select.is_none() && l.app.prompt.is_some());
        l.app.prompt = None;
        l.app.take_memory(at(921, 79), t0 + Duration::from_secs(1));
        assert_eq!(l.app.select.as_ref().map(|s| s.id.as_str()), Some("memory_select"));
        // the last choice: carry on, and nless neither asks nor pauses again
        press(&mut l, "up enter");
        assert!(l.app.select.is_none() && l.app.memory.quiet);
        l.app.take_memory(at(990, 10), t0 + Duration::from_secs(2));
        assert!(!l.app.is_paused() && l.app.select.is_none());
        assert_eq!((l.rows(0).len(), gone(&l)), (100, 0));
    }

    #[test]
    fn nothing_is_asked_when_nothing_is_being_read() {
        let mut l = fed(&[], 100);
        l.finish();
        let t0 = Instant::now();
        l.app.take_memory(at(920, 80), t0);
        assert!(l.app.select.is_none());
        assert_eq!(titles(&l), ["Memory is nearly full"]);
        l.app.take_memory(at(990, 10), t0 + Duration::from_secs(1));
        assert!(!l.app.is_paused());
    }

    #[test]
    fn the_report_says_what_is_held_and_what_is_left() {
        let mut l = fed(&["--max-lines", "1000"], 100);
        l.app.take_memory(at(300, 700), Instant::now());
        let report = l.app.memory_report();
        for part in ["nless holds 300 MB; 700 MB is left (30%", "101 lines", "line index", "columns", "views", "Row limit: the newest 1,000 lines of each input (--max-lines)"] {
            assert!(report.contains(part), "{part:?} is not in:\n{report}");
        }
        // :memory takes a reading of its own and shows the same report
        ex(&mut l, "memory");
        assert_eq!(titles(&l), ["Memory"]);
        assert!(l.notices()[0].starts_with("nless holds "), "{:?}", l.notices());
    }

    #[test]
    fn a_saved_limit_is_used_and_the_flag_goes_before_it() {
        let mut l = fed(&[], 100);
        ex(&mut l, "set max-lines 40");
        assert_eq!(l.rows(0).len(), 40);
        assert_eq!(crate::config::Config::load().max_lines, 40);
        assert!(status(&l).contains("60 oldest lines (limit 40, setting)"), "{}", status(&l));
        // the next run starts with it; --max-lines 0 turns it off for a run
        let app = App::new(options(&[]), false);
        assert_eq!(app.limit, Some(crate::limit::Limit { lines: 40, from: crate::limit::LimitFrom::Setting }));
        assert_eq!(App::new(options(&["--max-lines", "0"]), false).limit, None);
        ex(&mut l, "set max-lines off");
        assert_eq!((crate::config::Config::load().max_lines, l.app.limit), (0, None));
    }

    // -------------------------------------------------- a limit on the memory

    use crate::limit::{LimitFrom, MemoryLimit};

    const MB: u64 = 1 << 20;

    fn filled(l: &Live) -> u64 {
        l.app.rows_filled().iter().map(|e| e.1).sum()
    }

    /// The lines held of the stream of the first tab, its header among them.
    fn held(l: &Live) -> usize {
        l.app.streams[l.tab(0).stream].data.lines.len()
    }

    fn fits(l: &Live) -> usize {
        l.app.streams[l.tab(0).stream].fits.unwrap()
    }

    /// A limit that leaves the rows `part` of what they fill now, when
    /// nless takes 50 MB besides: a reading of that, and the limit.
    fn room_for(l: &Live, part: f64) -> (u64, MemoryLimit) {
        let rows = filled(l);
        // (a ninth of the room is left for the lines between two cuts, and
        // a twentieth for what the readings are out by)
        let room = (rows as f64 * part * 9.0 / 8.0 * 20.0 / 19.0) as u64;
        (50 * MB + rows, MemoryLimit::new(50 * MB + room, LimitFrom::Command))
    }

    #[test]
    fn reading_can_stop_at_the_limit_and_then_no_line_goes() {
        let mut l = fed(&["--max-lines", "100", "--at-limit", "pause"], 60);
        assert!(status(&l).contains("reading pauses at 100 lines, --max-lines"), "{}", status(&l));
        assert!(!l.app.full);
        // more than fit: the first of them are taken, to the line
        l.feed(&csv(60, 250));
        assert_eq!((ids(&l, 0), gone(&l)), ((0..100).collect::<Vec<_>>(), 0));
        assert!(l.app.full && status(&l).contains("Full[/bold]: reading waits (limit 100, --max-lines)"), "{}", status(&l));
        assert!(!status(&l).contains("Dropped"), "{}", status(&l));
        assert_eq!(titles(&l).iter().filter(|t| *t == "At the limit: reading waits").count(), 1, "{:?}", titles(&l));
        // what comes after them waits behind them, and is said once
        l.feed(&csv(250, 300));
        assert_eq!((l.rows(0).len(), gone(&l)), (100, 0));
        assert_eq!(titles(&l).iter().filter(|t| *t == "At the limit: reading waits").count(), 1);
        ex(&mut l, "resume");
        assert!(l.notices().iter().any(|n| n.contains("Reading waits at the limit")), "{:?}", l.notices());
        // a limit that is higher takes that many more of them
        ex(&mut l, "limit 150");
        assert_eq!((ids(&l, 0), gone(&l)), ((0..150).collect::<Vec<_>>(), 0));
        assert!(l.app.full);
        ex(&mut l, "limit");
        assert!(l.notices().iter().any(|n| n.contains("reading pauses at 150 lines of each input")), "{:?}", l.notices());
        // rows that are cleared make room for the next
        ex(&mut l, "drop");
        l.turn();
        assert_eq!((ids(&l, 0), gone(&l)), ((150..300).collect::<Vec<_>>(), 150));
        assert!(!l.app.full && !titles(&l).iter().any(|t| t.contains("At the limit")), "{:?}", titles(&l));
        assert_eq!((l.columns(0), l.header()), (v(&["id", "name", "n"]), "id,name,n"));
        // the end of the input waits with the lines before it
        l.feed(&csv(300, 320));
        l.finish();
        assert!(l.app.full && !l.app.streams[l.tab(0).stream].done);
        assert_eq!(l.rows(0).len(), 150);
        ex(&mut l, "limit off");
        l.turn();
        assert_eq!((ids(&l, 0), gone(&l)), ((150..320).collect::<Vec<_>>(), 150));
        assert!(!l.app.full && l.app.streams[l.tab(0).stream].done && l.app.stalled.is_empty());
        reconciles(&l, 0);
    }

    #[test]
    fn a_limit_that_stops_reading_and_one_that_rolls_are_changed_for_each_other() {
        // all in one batch, the header with it
        let mut l = fed(&["--max-lines", "100", "--at-limit", "pause"], 300);
        l.turn();
        assert_eq!((ids(&l, 0), gone(&l)), ((0..100).collect::<Vec<_>>(), 0));
        // every view has the same rows
        ex(&mut l, "filter name a");
        assert_eq!(ids(&l, 1), (0..100).filter(|i| i % 3 == 0).collect::<Vec<_>>());
        // to roll: the lines that waited come in, and the oldest go
        ex(&mut l, "limit drop");
        l.turn();
        assert_eq!((ids(&l, 0), gone(&l)), ((200..300).collect::<Vec<_>>(), 200));
        assert_eq!(ids(&l, 1), (200..300).filter(|i| i % 3 == 0).collect::<Vec<_>>());
        assert!(!l.app.full && status(&l).contains("200 oldest lines (limit 100, --max-lines)"), "{}", status(&l));
        // and back, with a limit under what is held: nothing goes for it
        ex(&mut l, "limit 50 pause");
        assert_eq!((ids(&l, 0), gone(&l)), ((200..300).collect::<Vec<_>>(), 200));
        l.feed(&csv(300, 310));
        assert_eq!((l.rows(0).len(), gone(&l)), (100, 200));
        assert!(l.app.full && status(&l).contains("Full[/bold]: reading waits (limit 50) [bold]Dropped[/bold]: 200 oldest lines"), "{}", status(&l));
        // a word that is neither is not taken for a limit
        ex(&mut l, "limit 50 hold");
        assert!(l.notices().iter().any(|n| n.contains("Not a limit: 50 hold")), "{:?}", l.notices());
        l.finish();
        ex(&mut l, "limit off");
        l.turn();
        reconciles(&l, 0);
        reconciles(&l, 1);
    }

    #[test]
    fn an_input_that_is_disconnected_is_closed_and_what_was_read_stays() {
        let mut l = fed(&[], 60);
        assert!(!l.app.gate.is_closed(l.source) && !status(&l).contains("Disconnected"));
        ex(&mut l, "disconnect");
        assert!(l.app.gate.is_closed(l.source));
        assert!(l.notices().iter().any(|n| n.contains("Disconnected: the input is closed")), "{:?}", l.notices());
        assert!(status(&l).contains("Disconnected[/bold] (:disconnect)"), "{}", status(&l));
        // the lines its reader had read whole come still, and then its end
        l.feed(&csv(60, 70));
        l.finish();
        assert_eq!((ids(&l, 0), gone(&l)), ((0..70).collect::<Vec<_>>(), 0));
        let closed = l.app.streams[l.tab(0).stream].closed.unwrap();
        assert_eq!((closed.at_limit, closed.past, closed.at, closed.files), (false, 0, 61, false));
        assert!(l.app.streams[l.tab(0).stream].done && !l.app.reading());
        // a view of it is of the same input
        ex(&mut l, "filter name a");
        assert!(status(&l).contains("Disconnected[/bold] (:disconnect)"), "{}", status(&l));
        ex(&mut l, "disconnect");
        assert!(l.notices().iter().any(|n| n.contains("Nothing to disconnect: the input has ended")), "{:?}", l.notices());
        reconciles(&l, 0);
        // an input that ended by itself was not closed by nless
        let mut l = fed(&[], 10);
        l.finish();
        ex(&mut l, "disconnect");
        assert!(l.notices().iter().any(|n| n.contains("Nothing to disconnect")), "{:?}", l.notices());
        assert!(!l.app.gate.is_closed(l.source) && l.app.streams[l.tab(0).stream].closed.is_none());
        assert!(!status(&l).contains("Disconnected"), "{}", status(&l));
    }

    #[test]
    fn an_input_can_be_closed_at_the_limit_and_the_lines_up_to_it_are_kept() {
        let mut l = fed(&["--max-lines", "100", "--at-limit", "disconnect"], 60);
        assert!(status(&l).contains("Limit[/bold]: the input is closed at 100 lines, --max-lines"), "{}", status(&l));
        assert!(!l.app.gate.is_closed(l.source));
        // more than fit: the first of them are taken, to the line, and
        // the input is closed for the rest
        l.feed(&csv(60, 250));
        assert_eq!((ids(&l, 0), gone(&l)), ((0..100).collect::<Vec<_>>(), 0));
        assert!(l.app.gate.is_closed(l.source) && !l.app.full && l.app.stalled.is_empty());
        let closed = |l: &Live| l.app.streams[l.tab(0).stream].closed.unwrap();
        assert_eq!((closed(&l).at_limit, closed(&l).past), (true, 150));
        assert!(
            status(&l).contains("Disconnected[/bold] at the limit (100, --max-lines), 150 lines read after it not kept"),
            "{}",
            status(&l)
        );
        assert_eq!(titles(&l).iter().filter(|t| *t == "Disconnected at the limit").count(), 1, "{:?}", titles(&l));
        assert!(!titles(&l).iter().any(|t| t.contains("reading waits")), "{:?}", titles(&l));
        assert!(l.notices().iter().any(|n| n.contains("The 101 lines read up to it are kept")), "{:?}", l.notices());
        // what its reader had read by then is counted and not kept, and
        // its end is not held back
        l.feed(&csv(250, 260));
        l.finish();
        assert_eq!((l.rows(0).len(), closed(&l).past, gone(&l)), (100, 160, 0));
        assert!(l.app.streams[l.tab(0).stream].done && l.app.stalled.is_empty() && !l.app.full);
        assert_eq!(titles(&l).iter().filter(|t| *t == "Disconnected at the limit").count(), 1);
        ex(&mut l, "limit");
        assert!(l.notices().iter().any(|n| n.contains("the input is closed at 100 lines of each input")), "{:?}", l.notices());
        reconciles(&l, 0);
    }

    #[test]
    fn a_limit_can_be_set_to_disconnect_in_a_run_and_saved() {
        use crate::limit::AtLimit;
        // lines that waited at a limit that pauses are not kept when it
        // is one that closes: they are past it
        let mut l = fed(&["--max-lines", "100", "--at-limit", "pause"], 300);
        l.turn();
        assert_eq!((l.rows(0).len(), l.app.full), (100, true));
        ex(&mut l, "limit 150 disconnect");
        assert_eq!(l.app.at_limit, AtLimit::Close);
        assert!(l.notices().iter().any(|n| n.contains("The input is disconnected at 150 lines of each input")), "{:?}", l.notices());
        assert_eq!((ids(&l, 0), gone(&l), l.app.full), ((0..150).collect::<Vec<_>>(), 0, false));
        assert!(l.app.gate.is_closed(l.source));
        assert_eq!(l.app.streams[l.tab(0).stream].closed.map(|c| (c.at_limit, c.past)), Some((true, 150)));
        // saved, for the runs to come
        let mut l = fed(&["--max-lines", "100"], 50);
        ex(&mut l, "set at-limit disconnect");
        assert_eq!((crate::config::Config::load().at_limit.as_str(), l.app.at_limit), ("disconnect", AtLimit::Close));
        assert_eq!(App::new(options(&[]), false).at_limit, AtLimit::Close);
        assert_eq!(App::new(options(&["--at-limit", "pause"]), false).at_limit, AtLimit::Pause);
        l.feed(&csv(50, 120));
        assert_eq!((l.rows(0).len(), gone(&l)), (100, 0));
        assert!(l.app.gate.is_closed(l.source));
        // with no limit there is nothing to close an input at
        let mut l = fed(&["--at-limit", "disconnect"], 500);
        l.feed(&csv(500, 5000));
        assert_eq!((l.rows(0).len(), gone(&l)), (5000, 0));
        assert!(!l.app.gate.is_closed(l.source) && !status(&l).contains("Limit"), "{}", status(&l));
    }

    #[test]
    fn under_a_limit_on_the_memory_an_input_is_closed_once_it_has_been_full_a_while() {
        let mut l = fed(&["--at-limit", "disconnect"], 9_000);
        let (used, limit) = room_for(&l, 1.0);
        l.app.set_memory_limit(Some(limit));
        l.app.fit_memory(used);
        let fit = fits(&l);
        assert!((10_000..=10_300).contains(&fit), "{fit}");
        for batch in 0..5 {
            l.feed(&csv(9_000 + batch * 1_000, 10_000 + batch * 1_000));
        }
        // full, and waiting: what fits is worked out again with each
        // reading, and the first is not what the input is closed for
        assert_eq!((held(&l), gone(&l)), (fit + 1, 0));
        assert!(l.app.full && !l.app.gate.is_closed(l.source) && l.app.full_since.is_some());
        assert!(!titles(&l).iter().any(|t| t.contains("reading waits")), "{:?}", titles(&l));
        // a reading that finds more room lets more in
        let (used, limit) = room_for(&l, 1.1);
        l.app.set_memory_limit(Some(limit));
        l.app.fit_memory(used);
        l.turn();
        let fit = fits(&l);
        assert_eq!((held(&l), l.app.full, l.app.gate.is_closed(l.source)), (fit + 1, true, false));
        // and when it has been full for a second the input is closed
        l.app.full_since = Some(std::time::Instant::now() - std::time::Duration::from_secs(2));
        l.turn();
        assert!(l.app.gate.is_closed(l.source) && !l.app.full && l.app.stalled.is_empty());
        assert_eq!((held(&l), gone(&l)), (fit + 1, 0));
        assert_eq!(l.app.streams[l.tab(0).stream].closed.map(|c| (c.at_limit, c.past)), Some((true, 14_000 - fit)));
        assert!(status(&l).contains("Disconnected[/bold] at the limit ("), "{}", status(&l));
        reconciles(&l, 0);
    }

    #[test]
    fn without_a_limit_nothing_waits_whatever_is_done_at_one() {
        let mut l = fed(&["--at-limit", "pause"], 500);
        l.feed(&csv(500, 5000));
        assert_eq!((l.rows(0).len(), gone(&l)), (5000, 0));
        assert!(!l.app.full && l.app.stalled.is_empty() && !status(&l).contains("Limit"), "{}", status(&l));
        assert_eq!(l.app.gate.most.load(std::sync::atomic::Ordering::Relaxed), 0);
        // the readers are held back once there is a limit to stop at
        ex(&mut l, "limit 10k");
        assert!(l.app.gate.most.load(std::sync::atomic::Ordering::Relaxed) > 0);
        ex(&mut l, "limit off");
        assert_eq!(l.app.gate.most.load(std::sync::atomic::Ordering::Relaxed), 0);
    }

    #[test]
    fn what_is_done_at_a_limit_is_saved_and_the_flag_goes_before_it() {
        use crate::limit::AtLimit;
        let mut l = fed(&["--max-lines", "100"], 300);
        assert_eq!((l.rows(0).len(), gone(&l)), (100, 200));
        ex(&mut l, "set at-limit pause");
        assert_eq!((crate::config::Config::load().at_limit.as_str(), l.app.at_limit), ("pause", AtLimit::Pause));
        // it holds from now on in this run: the lines that are gone stay gone
        l.feed(&csv(300, 400));
        assert_eq!((l.rows(0).len(), gone(&l), l.app.full), (100, 200, true));
        // the next run starts with it, and --at-limit goes before it
        assert_eq!(App::new(options(&[]), false).at_limit, AtLimit::Pause);
        assert_eq!(App::new(options(&["--at-limit", "drop"]), false).at_limit, AtLimit::Drop);
        // `drop` is how it is with nothing saved, so nothing is
        ex(&mut l, "set at-limit drop");
        l.turn();
        assert_eq!((crate::config::Config::load().at_limit.as_str(), l.app.at_limit), ("", AtLimit::Drop));
        assert_eq!((ids(&l, 0), gone(&l), l.app.full), ((300..400).collect::<Vec<_>>(), 300, false));
        ex(&mut l, "set at-limit wait");
        assert!(l.notices().iter().any(|n| n.contains("Not a way to keep a limit: wait")), "{:?}", l.notices());
    }

    #[test]
    fn reading_stops_at_the_lines_that_fit_the_memory() {
        let mut l = fed(&["--at-limit", "pause"], 9_000);
        let (used, limit) = room_for(&l, 1.0);
        l.app.set_memory_limit(Some(limit));
        l.app.fit_memory(used);
        // (all of the room is for rows: none is left for lines between cuts)
        let fit = fits(&l);
        assert!((10_000..=10_300).contains(&fit), "{fit}");
        for batch in 0..5 {
            l.feed(&csv(9_000 + batch * 1_000, 10_000 + batch * 1_000));
        }
        assert_eq!((held(&l), gone(&l)), (fit + 1, 0));
        assert_eq!(ids(&l, 0), (0..fit).collect::<Vec<_>>());
        assert!(l.app.full && status(&l).contains("Full"), "{}", status(&l));
        // a limit under what is held takes nothing away
        let (used, limit) = room_for(&l, 0.5);
        l.app.set_memory_limit(Some(limit));
        l.app.fit_memory(used);
        l.turn();
        assert!(fits(&l) < fit && l.app.full);
        assert_eq!((held(&l), gone(&l)), (fit + 1, 0));
        ex(&mut l, "limit off");
        l.turn();
        assert_eq!((l.rows(0).len(), gone(&l)), (14_000, 0));
    }

    #[test]
    fn a_limit_on_the_memory_keeps_the_newest_lines_that_fit() {
        let mut l = fed(&[], 9_000);
        // nothing goes until a reading says what fits
        l.app.set_memory_limit(Some(MemoryLimit::new(MB, LimitFrom::Command)));
        l.feed(&csv(9_000, 9_100));
        assert_eq!((gone(&l), held(&l)), (0, 9_101));
        let (used, limit) = room_for(&l, 0.5);
        l.app.set_memory_limit(Some(limit));
        l.app.fit_memory(used);
        let half = fits(&l);
        assert!((4_400..=4_600).contains(&half), "{half}");
        l.feed(&csv(9_100, 9_200));
        assert_eq!((held(&l), gone(&l)), (half + 1, 9_200 - half));
        assert_eq!(ids(&l, 0), (9_200 - half..9_200).collect::<Vec<_>>());
        assert_eq!(reconciles(&l, 0)["source"]["dropped_lines"], serde_json::json!(9_200 - half));
        assert!(status(&l).contains(&format!("{} oldest lines (limit ", crate::app::commas(9_200 - half))), "{}", status(&l));
        // the memory of the lines that went is not given back at once, and
        // the next reading is as high: no more lines go for that
        for _ in 0..5 {
            l.app.fit_memory(used);
            l.feed(&csv(0, 10));
        }
        let now = fits(&l);
        assert!(now.abs_diff(half) <= half / 20, "{half} then {now}");
        assert!(held(&l) <= now + 1);
        // lines that take more leave room for fewer
        let wide: Vec<String> = (0..2_000).map(|i| format!("{i},{},1", "x".repeat(300))).collect();
        l.feed(&wide);
        l.app.fit_memory(used);
        assert!(fits(&l) < now * 3 / 4, "{now} then {}", fits(&l));
        // what is held is what is filled, and room to grow into
        let (text, each, tables) = l.app.streams[0].data.held();
        assert!(l.app.streams[0].data.filled() <= text + each + tables);
        // giving the room back moves the rows and changes none
        let before = l.rows(0);
        l.app.streams[0].data.compact();
        assert_eq!(l.rows(0), before);
        reconciles(&l, 0);
    }

    /// Rows of about 100 bytes: a limit on the memory goes by megabytes.
    fn long(from: usize, to: usize) -> Vec<String> {
        (from..to).map(|i| format!("{i},{},{}", "x".repeat(88), i % 100)).collect()
    }

    #[test]
    fn the_room_for_what_fits_is_taken_once_and_the_lists_stay_where_they_are() {
        let mut l = live(&[]);
        let mut first = vec!["id,name,n".to_string()];
        first.extend(long(0, 100_000));
        l.feed(&first);
        // four times what is held fits: the room for it is taken now
        let (used, limit) = room_for(&l, 4.0);
        l.app.set_memory_limit(Some(limit));
        l.app.fit_memory(used);
        let fit = fits(&l);
        assert!((380_000..=420_000).contains(&fit), "{fit}");
        let room = l.app.streams[0].data.room();
        assert!(room >= fit + fit / 8, "{room} for {fit}");
        let held_at = |l: &Live| l.app.streams[0].data.held();
        let taken = held_at(&l);
        // as the lines come, and the oldest go, no list is moved
        let mut n = 100_000;
        while gone(&l) == 0 {
            l.feed(&long(n, n + 50_000));
            n += 50_000;
            l.app.fit_memory(used + (filled(&l) - (used - 50 * MB)));
            assert!(n <= 600_000, "nothing went");
        }
        assert_eq!(held_at(&l), taken);
        assert!(held(&l) <= fit + fit / 8 + 50_001, "{}", held(&l));
        // a reading that makes room for many more: only as many fit as
        // there is room in the lists for, an eighth over and a frame's
        l.app.fit_memory(60 * MB);
        let now = fits(&l);
        assert!(now > fit && now + now / 8 < room, "{fit} then {now}, room for {room}");
        // (in batches as a reader sends them under the limit)
        for _ in 0..150 {
            l.feed(&long(n, n + 4_000));
            n += 4_000;
        }
        assert!(gone(&l) > 400_000, "{}", gone(&l));
        assert_eq!(held_at(&l), taken);
        assert_eq!(ids(&l, 0).last(), Some(&(n - 1)));
        reconciles(&l, 0);
        // without the limit the room that lines leave is given back
        let mut plain = live(&[]);
        plain.feed(&first);
        let full = plain.app.streams[0].data.held();
        ex(&mut plain, "limit 1000");
        let after = plain.app.streams[0].data.held();
        assert!(after.0 < full.0 / 10 && after.2 < full.2 / 10, "{full:?} then {after:?}");
    }

    #[test]
    fn rows_take_what_the_readings_say_and_the_room_they_leave_is_given_back() {
        let mut l = live(&[]);
        let mut first = vec!["id,name,n".to_string()];
        first.extend(long(0, 100_000));
        l.feed(&first);
        let (used, limit) = room_for(&l, 2.0);
        let bytes = limit.bytes;
        l.app.set_memory_limit(Some(limit));
        l.app.fit_memory(used);
        let cost = |l: &Live| l.app.memory_limit.unwrap().cost;
        let plain = fits(&l);
        assert_eq!(cost(&l), 1000);
        // the rows take half as much again as they fill.  One reading is
        // not gone by: lines that go for it are gone for good
        let dear = |l: &Live| 50 * MB + filled(l) * 3 / 2;
        l.app.fit_memory(dear(&l));
        assert_eq!((cost(&l), fits(&l)), (1000, plain));
        l.app.fit_memory(dear(&l));
        assert!((1490..=1500).contains(&cost(&l)), "{}", cost(&l));
        let fewer = fits(&l);
        assert!(fewer.abs_diff(plain * 2 / 3) <= plain / 50, "{plain} then {fewer}");
        // nor is one that is far out
        l.app.fit_memory(50 * MB + filled(&l) * 3);
        assert_eq!(fits(&l), fewer);
        // lines go; while nless is not over the limit the lists stay
        let now = Instant::now();
        for b in 0..4 {
            l.feed(&long(100_000 + b * 20_000, 120_000 + b * 20_000));
        }
        assert!(gone(&l) > 0);
        let roomy = l.app.streams[0].data.held();
        assert!(!l.app.give_back(bytes + bytes / 32, now));
        assert_eq!(l.app.streams[0].data.held(), roomy);
        // over it by more, they are moved to the room they need
        let rows = l.rows(0);
        assert!(l.app.give_back(bytes + bytes / 8, now));
        let tight = l.app.streams[0].data.held();
        assert!(tight.0 < roomy.0 * 3 / 4 && tight.2 < roomy.2 * 3 / 4, "{roomy:?} then {tight:?}");
        assert_eq!(l.rows(0), rows);
        reconciles(&l, 0);
        // and not again until lines have gone, nor at once then
        let s = Duration::from_secs;
        assert!(!l.app.give_back(bytes + bytes / 8, now + s(5)));
        l.app.fit_memory(dear(&l));
        for b in 0..8 {
            l.feed(&long(200_000 + b * 5_000, 205_000 + b * 5_000));
        }
        assert!(!l.app.give_back(bytes + bytes / 8, now + s(1)));
        assert!(l.app.give_back(bytes + bytes / 8, now + s(5)));
    }

    #[test]
    fn under_a_limit_on_the_memory_the_lines_are_taken_a_part_at_a_time() {
        let mut l = fed(&[], 100);
        // 16 MB: a frame takes an eighth of a sixteenth of it, 128 KiB
        l.app.set_memory_limit(Some(MemoryLimit::new(16 * MB, LimitFrom::Command)));
        assert_eq!(l.app.gate.most.load(std::sync::atomic::Ordering::Relaxed), 128 << 10);
        for b in 0..8 {
            l.send(&long(b * 1_000, (b + 1) * 1_000), crate::input::now() - 1.0);
        }
        l.turn();
        let first = held(&l);
        assert!((1_101..8_101).contains(&first), "{first}");
        assert!(l.app.behind && l.app.unfit > 0);
        let mut turns = 1;
        while held(&l) < 8_101 {
            l.turn();
            turns += 1;
            assert!(turns < 20);
        }
        assert!(turns >= 3, "{turns}");
        l.turn();
        assert!(!l.app.behind);
        // with no limit all that waits is taken at once
        l.app.set_memory_limit(None);
        assert_eq!(l.app.gate.most.load(std::sync::atomic::Ordering::Relaxed), 0);
        for b in 8..16 {
            l.send(&long(b * 1_000, (b + 1) * 1_000), crate::input::now() - 1.0);
        }
        l.turn();
        assert_eq!(held(&l), 16_101);
    }

    #[test]
    fn the_lesser_of_two_limits_is_kept() {
        let mut l = fed(&["--max-lines", "8000"], 9_000);
        assert_eq!(held(&l), 8_001);
        let (used, limit) = room_for(&l, 0.5);
        l.app.set_memory_limit(Some(limit));
        l.app.fit_memory(used);
        l.feed(&csv(9_000, 9_010));
        assert!((3_900..=4_100).contains(&(held(&l) - 1)), "{}", held(&l));
        assert!(status(&l).contains("(limit 8,000, --max-lines; "), "{}", status(&l));
        ex(&mut l, "limit 300");
        assert_eq!(held(&l), 301);
        assert_eq!(l.app.memory_limit.map(|m| m.bytes), Some(limit.bytes));
        // off takes both off
        ex(&mut l, "limit off");
        assert!(l.app.limit.is_none() && l.app.memory_limit.is_none() && l.app.streams[0].fits.is_none());
        l.feed(&csv(0, 500));
        assert_eq!(held(&l), 801);
    }

    #[test]
    fn a_limit_under_what_nless_takes_alone_is_said_to_be() {
        let mut l = fed(&[], 3_000);
        l.app.set_memory_limit(Some(MemoryLimit::new(10 * MB, LimitFrom::Command)));
        for _ in 0..3 {
            l.app.fit_memory(50 * MB + filled(&l));
            l.feed(&csv(0, 10));
        }
        // never down to nothing, and told of once
        assert_eq!(held(&l), 1_001);
        assert_eq!(titles(&l), ["The memory limit cannot be kept"]);
        assert!(l.notices()[0].contains("nless takes 50.0 MB with no rows at all, and the limit is 10.0 MB"), "{:?}", l.notices());
    }

    #[test]
    fn the_memory_limit_is_set_shown_and_saved() {
        // (where the memory cannot be read the limit is refused)
        if crate::memory::sample().is_none() {
            return;
        }
        let mut l = fed(&["--max-memory", "64gb"], 100);
        assert_eq!(l.app.memory_limit.map(|m| (m.bytes, m.from)), Some((64 << 30, LimitFrom::Flag)));
        assert!(status(&l).contains("Limit[/bold]: 64.0 GB of memory, --max-memory"), "{}", status(&l));
        ex(&mut l, "limit 32gb");
        assert_eq!(l.app.memory_limit.map(|m| (m.bytes, m.from)), Some((32 << 30, LimitFrom::Command)));
        assert_eq!(l.notices(), ["Keeping nless to about 32.0 GB: the oldest lines go as new ones come"]);
        assert_eq!(held(&l), 101);
        ex(&mut l, "limit 100k");
        assert!(status(&l).contains("Limit[/bold]: newest 100,000 lines; 32.0 GB of memory"), "{}", status(&l));
        l.app.toasts.clear();
        ex(&mut l, "limit");
        let said = &l.notices()[0];
        assert!(said.contains("Row limit: the newest 100,000 lines of each input\nMemory limit: about 32.0 GB: the newest "), "{said}");
        assert!(l.app.memory_report().contains("Memory limit: about 32.0 GB"));
        l.app.toasts.clear();
        ex(&mut l, "limit 5 parsecs");
        assert!(l.notices()[0].starts_with("Not a limit: 5 parsecs"), "{:?}", l.notices());
        assert_eq!(l.app.memory_limit.map(|m| m.bytes), Some(32 << 30));
        // saved in megabytes, for the runs to come
        ex(&mut l, "set max-memory 1.5gb");
        assert_eq!(crate::config::Config::load().max_memory_mb, 1536);
        assert_eq!(l.app.memory_limit.map(|m| (m.bytes, m.from)), Some((1536 * MB, LimitFrom::Setting)));
        let next = App::new(options(&[]), false);
        assert_eq!(next.memory_limit.map(|m| (m.bytes, m.from)), Some((1536 * MB, LimitFrom::Setting)));
        assert!(App::new(options(&["--max-memory", "0"]), false).memory_limit.is_none());
        ex(&mut l, "set max-memory off");
        assert!(crate::config::Config::load().max_memory_mb == 0 && l.app.memory_limit.is_none());
        // the config of a run that never set it does not name it
        assert!(!std::fs::read_to_string(crate::config::Config::path()).unwrap_or_default().contains("max_memory"));
    }

    /// The rows of the feed (`:prof`), and its columns.
    fn prof(l: &Live) -> (Vec<String>, Vec<Vec<String>>) {
        let p = l.app.prof.as_ref().expect("the feed is open");
        let g = l.app.groups.iter().find(|g| g.stream == p.stream).expect("its tab is open");
        l.app.view_rows(&g.tabs[0])
    }

    /// Write a row of the feed for the second that has gone by.
    fn tick(l: &mut Live) {
        let was = l.app.prof.as_ref().unwrap().last;
        l.app.prof_tick(was + Duration::from_secs(1));
        l.turn();
    }

    fn cell<'a>(table: &'a (Vec<String>, Vec<Vec<String>>), row: usize, column: &str) -> &'a str {
        let c = table.0.iter().position(|n| n == column).unwrap_or_else(|| panic!("no column {column}: {:?}", table.0));
        &table.1[row][c]
    }

    #[test]
    fn prof_opens_a_tab_that_gets_a_row_a_second_of_what_nless_holds_and_does() {
        let mut l = fed(&[], 100);
        l.app.take_memory(at(300, 700), Instant::now());
        ex(&mut l, "prof");
        assert_eq!((l.app.groups.len(), l.app.cur_group, l.app.groups[1].name.as_str()), (2, 1, "prof"));
        assert!(l.app.prof_panel());
        let t = prof(&l);
        assert_eq!(t.0, crate::prof::HEADER.split(',').collect::<Vec<_>>());
        assert!(t.1.is_empty(), "{:?}", t.1);
        // 50 lines of 3,000 bytes come in the second
        let lines: Vec<String> = (100..150).map(|i| format!("{i},{},1", "x".repeat(3000 - 6))).collect();
        l.feed(&lines);
        l.app.prof.as_mut().unwrap().turn(Duration::from_millis(40), Duration::from_millis(10));
        l.app.prof.as_mut().unwrap().turn(Duration::from_millis(5), Duration::ZERO);
        tick(&mut l);
        let t = prof(&l);
        assert_eq!(t.1.len(), 1);
        let is = |column: &str| cell(&t, 0, column).to_string();
        assert_eq!((is("memory_mb"), is("left_mb"), is("used_pct")), ("300.0".into(), "700.0".into(), "30.0".into()));
        // (the lines held: the header is one of them)
        assert_eq!((is("lines"), is("lines_per_s"), is("mb_per_s"), is("dropped")), ("151".into(), "50".into(), "0.14".into(), "0".into()));
        assert_eq!((is("work_ms"), is("draw_ms"), is("slowest_ms"), is("frames")), ("35.0".into(), "10.0".into(), "40.0".into(), "1".into()));
        assert_eq!(is("state"), "reading");
        // the parts are of what is held, and what they leave is the rest
        let n = |column: &str| is(column).parse::<f64>().unwrap_or_else(|_| panic!("{column}: {}", is(column)));
        assert!(n("lines_mb") >= 0.1, "{:?}", t.1);
        assert!((n("lines_mb") + n("columns_mb") + n("views_mb") + n("other_mb") - 300.0).abs() < 0.3, "{:?}", t.1);
        assert_eq!(is("time").len(), 8);
        // what was counted is of that second only
        tick(&mut l);
        let t = prof(&l);
        assert_eq!((t.1.len(), cell(&t, 1, "lines_per_s"), cell(&t, 1, "work_ms"), cell(&t, 1, "frames")), (2, "0", "0.0", "0"));
        // what waited between two readings is in the later one, though the
        // loop had taken it all in by then
        let before = l.app.gate.peak();
        l.app.gate.waiting.fetch_add(3 * MB, std::sync::atomic::Ordering::Relaxed);
        l.app.gate.peak(); // (which notes what waits now, as a reader does)
        l.app.gate.took(3 * MB as usize);
        tick(&mut l);
        let t = prof(&l);
        assert_eq!((before, cell(&t, t.1.len() - 1, "waiting_mb")), (0, "3.0"));
        tick(&mut l);
        let t = prof(&l);
        assert_eq!(cell(&t, t.1.len() - 1, "waiting_mb"), "0.0");
        // the readings are a table like any other, and a view of them is one
        ex(&mut l, "filter lines_per_s 50");
        let g = &l.app.groups[1];
        assert_eq!((g.tabs.len(), g.cur, l.app.view_rows(&g.tabs[g.cur]).1.len()), (2, 1, 1));
        assert!(!l.app.prof_panel());
    }

    /// Buffers that do not fit in the bar: the current one is always in it,
    /// and an end that has more says so.
    #[test]
    fn the_buffer_bar_follows_the_current_buffer() {
        let mut l = fed(&[], 10);
        press(&mut l, "N N N N N");
        let names = ["a very long name for the first buffer of all", "second one", "third", "the fourth buffer", "fifth", "sixth"];
        assert_eq!(l.app.groups[0].tabs.len(), names.len());
        for (t, name) in l.app.groups[0].tabs.iter_mut().zip(names) {
            t.name = name.to_string();
        }
        for cur in 0..names.len() {
            l.app.groups[0].cur = cur;
            let (rows, _) = drawn(&mut l, 60);
            let bar = rows.iter().find(|r| r.contains(names[cur])).unwrap_or_else(|| panic!("buffer {} is not in the bar: {rows:?}", cur + 1));
            assert!(bar.contains(&format!(" {} {}", cur + 1, names[cur])), "{bar:?}");
            assert_eq!(bar.starts_with('‹'), cur > 0, "{bar:?}");
            assert_eq!(bar.ends_with('›'), cur < 5, "{bar:?}");
        }
        // the mark at an end is the next buffer that way, for a click
        l.app.groups[0].cur = 3;
        let (rows, _) = drawn(&mut l, 60);
        let y = rows.iter().position(|r| r.contains(names[3])).unwrap() as u16;
        let click = |x: u16| {
            use crossterm::event::{Event, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
            Event::Mouse(MouseEvent { kind: MouseEventKind::Down(MouseButton::Left), column: x, row: y, modifiers: KeyModifiers::NONE })
        };
        l.app.on_event(click(59));
        assert_eq!(l.app.groups[0].cur, 5);
        drawn(&mut l, 60);
        l.app.on_event(click(0));
        assert_eq!(l.app.groups[0].cur, 1);
        assert_eq!(l.app.groups[0].tabs.len(), names.len());
        // wide enough for all of them: as it was
        l.app.groups[0].cur = 3;
        let (rows, _) = drawn(&mut l, 140);
        assert!(rows.iter().any(|r| names.iter().all(|n| r.contains(n)) && !r.contains('‹') && !r.contains('›')));
        // a name wider than the bar is cut short, not cut off
        l.app.groups[0].cur = 0;
        let (rows, _) = drawn(&mut l, 30);
        assert!(rows.iter().any(|r| r.starts_with(" 1 a very long name") && r.ends_with("… ›")), "{rows:?}");
    }

    /// The screen as it is drawn, a row a string, and its cells.
    fn drawn(l: &mut Live, width: u16) -> (Vec<String>, ratatui::buffer::Buffer) {
        let mut term = ratatui::Terminal::new(ratatui::backend::TestBackend::new(width, 30)).unwrap();
        term.draw(|f| crate::ui::draw(f, &mut l.app)).unwrap();
        let buf = term.backend().buffer().clone();
        let rows = (0..30).map(|y| (0..width).map(|x| buf[(x, y)].symbol()).collect::<String>().trim_end().to_string()).collect();
        (rows, buf)
    }

    #[test]
    fn the_tab_of_prof_is_drawn_as_a_bar_for_each_number_and_as_rows_when_asked() {
        use crate::prof::Reading;
        use ratatui::style::Color;
        let mut l = fed(&[], 10);
        ex(&mut l, "prof");
        assert!(drawn(&mut l, 120).0.iter().any(|r| r.contains("Taking the first reading")));
        let ms = Duration::from_millis;
        let first = Reading { memory: Some(at(100, 900)), lines_per_s: 25_000.0, state: "reading", ..Default::default() };
        let now = Reading {
            time: "12:00:00".into(),
            memory: Some(at(250, 750)),
            lines: 1234,
            dropped: 5,
            lines_per_s: 50_000.0,
            bytes_per_s: 7.0 * MB as f64,
            waiting: 0,
            cpu: Some(150.0),
            work: ms(20),
            draw: ms(500),
            slowest: ms(300),
            frames: 30,
            parts: (100 * MB as usize, 50 * MB as usize, 0),
            state: "paused",
        };
        l.app.prof.as_mut().unwrap().history.extend([first, now]);
        let (rows, buf) = drawn(&mut l, 120);
        let row = |name: &str| {
            let y = rows.iter().position(|r| r.trim_start().starts_with(name)).unwrap_or_else(|| panic!("no {name}: {rows:#?}"));
            (y as u16, rows[y].as_str())
        };
        assert!(rows.iter().any(|r| r == " ● paused   1,234 lines held   5 dropped   as of 12:00:00"), "{rows:#?}");
        // a quarter of the 26 cells of a bar, to the eighth of a cell; then
        // the number in words, and the readings so far
        assert_eq!(row("Memory").1, format!(" Memory         {:<26}  {:<36}  ▄█", "██████▌", "250 MB · 750 MB left · 25.0%"));
        assert_eq!(row("lines").1, format!("   lines        {:<26}  100 MB · 40%", "██████████▍"));
        assert_eq!(row("columns").1, format!("   columns      {:<26}  50.0 MB · 20%", "█████▎"));
        assert_eq!(row("views").1, "   views                                    0 B · 0%");
        assert_eq!(row("other").1, format!("   other        {:<26}  100 MB · 40%", "██████████▍"));
        // (the most that was read fills the bar)
        assert_eq!(row("Lines read").1, format!(" Lines read     {}  {:<36}  ▅█", "█".repeat(26), "50,000 /s · 7.00 MB/s"));
        assert!(row("Waiting").1.contains("0 B at most, not yet taken in"), "{rows:#?}");
        assert!(row("Processor").1.contains("150% of a core · "), "{rows:#?}");
        assert_eq!(row("Loop work").1, format!(" Loop work      {:<26}  {:<36}  ▁█", "▌", "20.0 ms a second"));
        assert_eq!(row("Loop draw").1, format!(" Loop draw      {:<26}  {:<36}  ▁█", "█████████████", "500.0 ms a second · 30 frames"));
        // a turn that was slow is red, and the bar is full
        let (y, slowest) = row("Slowest turn");
        assert_eq!(slowest, format!(" Slowest turn   {}  {:<36}  ▁█", "█".repeat(26), "300.0 ms"));
        assert_eq!(buf[(16, y)].fg, Color::Red);
        assert_ne!(buf[(16, row("Loop draw").0)].fg, Color::Red);
        assert!(status(&l).contains(":prof table") && !status(&l).contains("Row"), "{}", status(&l));
        // memory that is short is told of by the colour of its bar
        let short = Reading { memory: Some(at(800, 200)), ..l.app.prof.as_ref().unwrap().history[1].clone() };
        l.app.prof.as_mut().unwrap().history.push_back(short);
        let (rows, buf) = drawn(&mut l, 120);
        let y = rows.iter().position(|r| r.starts_with(" Memory")).unwrap() as u16;
        assert_eq!(buf[(16, y)].fg, Color::Yellow);
        // under a limit on the memory the bar is of the limit
        ex(&mut l, "limit 500mb");
        ex(&mut l, "prof");
        let (rows, _) = drawn(&mut l, 120);
        assert!(rows.iter().any(|r| r.contains("800 MB of a 500 MB limit · 160%")), "{rows:#?}");
        ex(&mut l, "limit off");
        ex(&mut l, "prof");
        // (what `:limit` said is put away: it lies over the right of a narrow
        // screen, and how much of it there is depends on the memory this test
        // run takes itself, which can be more than the 500 MB)
        l.app.toasts.clear();
        // a narrow screen has the bars and the numbers
        let (rows, _) = drawn(&mut l, 70);
        assert!(rows.iter().any(|r| r == &format!(" Lines read     {}  50,000 /s · 7.00 MB/s", "█".repeat(13))), "{rows:#?}");
        assert!(!rows.iter().any(|r| r.contains('▅') || r.contains('▁')), "{rows:#?}");
        // `:prof table` shows the readings as rows, and `:prof` the bars again
        tick(&mut l);
        ex(&mut l, "prof table");
        assert!(!l.app.prof_panel() && status(&l).contains("Row"), "{}", status(&l));
        let (rows, _) = drawn(&mut l, 120);
        assert!(rows.iter().any(|r| r.contains("memory_mb")) && !rows.iter().any(|r| r.contains("Lines read")), "{rows:#?}");
        ex(&mut l, "prof");
        assert!(l.app.prof_panel());
        ex(&mut l, "prof sideways");
        assert!(l.notices().iter().any(|n| n.contains("Unknown: sideways")), "{:?}", l.notices());
        // the tabs of the inputs are drawn as they were
        l.app.cur_group = 0;
        let (rows, _) = drawn(&mut l, 120);
        assert!(!l.app.prof_panel() && rows.iter().any(|r| r.contains("name")) && !rows.iter().any(|r| r.contains("Lines read")), "{rows:#?}");
    }

    #[test]
    fn the_feed_of_prof_is_not_an_input_and_no_limit_is_on_it() {
        let mut l = fed(&["--max-lines", "100", "--at-limit", "pause"], 300);
        l.turn();
        assert!(l.app.full);
        ex(&mut l, "prof");
        for _ in 0..150 {
            tick(&mut l);
        }
        let t = prof(&l);
        assert_eq!((t.1.len(), cell(&t, 149, "lines"), cell(&t, 149, "state")), (150, "101", "full"));
        // (the limit is told of in the tabs of the inputs)
        assert!(!status(&l).contains("Full") && !status(&l).contains("imit"), "{}", status(&l));
        l.app.cur_group = 0;
        assert!(status(&l).contains("Full"), "{}", status(&l));
        // `:pause` stops the inputs, and the feed goes on
        ex(&mut l, "limit off");
        ex(&mut l, "pause");
        tick(&mut l);
        let t = prof(&l);
        assert_eq!((t.1.len(), cell(&t, 150, "lines"), cell(&t, 150, "state")), (151, "301", "paused"));
        ex(&mut l, "resume");
        // it has no input to close
        l.app.cur_group = 1;
        ex(&mut l, "disconnect");
        assert!(l.notices().iter().any(|n| n.contains("This tab has no input")), "{:?}", l.notices());
        assert!(!l.app.gate.is_closed(l.source));
        // when the inputs have ended nothing is being read, feed or no feed:
        // short memory then asks nothing
        l.finish();
        assert!(!l.app.reading());
        tick(&mut l);
        assert_eq!(cell(&prof(&l), 151, "state"), "ended");
        let t0 = Instant::now();
        l.app.take_memory(at(980, 20), t0);
        assert!(!l.app.memory_ask && !l.app.is_paused());
    }

    #[test]
    fn prof_goes_to_the_feed_that_is_open_and_closing_its_tab_ends_it() {
        let mut l = fed(&[], 10);
        ex(&mut l, "prof");
        tick(&mut l);
        let s = l.app.prof.as_ref().unwrap().stream;
        l.app.cur_group = 0;
        ex(&mut l, "profile");
        assert_eq!((l.app.groups.len(), l.app.cur_group, prof(&l).1.len()), (2, 1, 1));
        l.app.close_group();
        l.turn();
        assert_eq!(l.app.groups.len(), 1);
        let was = Instant::now();
        l.app.prof_tick(was + Duration::from_secs(1));
        assert!(l.app.prof.is_none() && l.app.streams[s].done && l.app.streams[s].data.lines.is_empty());
        // and it is opened anew
        ex(&mut l, "prof");
        tick(&mut l);
        assert_eq!((l.app.groups.len(), l.app.cur_group, prof(&l).1.len()), (2, 1, 1));
    }

    /// What is typed after `:` so far.
    fn typed(l: &Live) -> String {
        l.app.prompt.as_ref().expect("no prompt is open").input.text().to_string()
    }

    #[test]
    fn the_prompt_of_ex_mode_helps_with_the_arguments_of_a_command() {
        let mut l = fed(&[], 30);
        ex(&mut l, "mark a");

        // the usage is over the suggestions, which are the columns
        press(&mut l, ": s o r t space");
        let (rows, _) = drawn(&mut l, 100);
        assert!(rows.iter().any(|r| r.contains("─ sort <column> [asc|desc]  the column to sort by ─")), "{rows:#?}");
        assert!(rows.iter().any(|r| r.contains("sort id")), "{rows:#?}");
        // a column taken, then an order with what it means beside it
        press(&mut l, "tab tab tab space");
        assert_eq!(typed(&l), "sort n ");
        let (rows, _) = drawn(&mut l, 100);
        assert!(rows.iter().any(|r| r.contains("sort n desc") && r.contains("largest first")), "{rows:#?}");
        press(&mut l, "d down enter");
        assert!(l.app.prompt.is_none());
        let n: Vec<usize> = l.rows(0).iter().map(|r| r[2].parse().unwrap()).collect();
        assert_eq!(n.len(), 30);
        assert!(n.windows(2).all(|w| w[0] >= w[1]), "{n:?}");

        // taking a suggestion keeps the command it belongs to
        press(&mut l, ": d e l i m space r tab");
        assert_eq!(typed(&l), "delim raw");
        press(&mut l, "escape escape");
        assert!(l.app.prompt.is_none());

        // the marks of this tab are the ones offered for deleting
        press(&mut l, ": d e l m a r k space");
        assert_eq!(l.app.prompt.as_ref().unwrap().input.items(), ["delmark a"]);
        press(&mut l, "down enter");
        assert!(l.app.cur_tab().unwrap().marks.is_empty());

        // a command with nothing to suggest still says how it is written,
        // on one row, and the table keeps the rest of the screen
        press(&mut l, ": m a r k space");
        let (rows, _) = drawn(&mut l, 100);
        let at = rows.iter().position(|r| r.contains("── mark <a-z>  a letter to name the cursor's row")).expect("no hint row");
        assert!(rows[at + 1].starts_with('▊'), "{:?}", rows[at + 1]);
        assert!(!rows[at - 1].contains('┌') && !rows[at - 1].contains('└'), "{:?}", rows[at - 1]);
        press(&mut l, "escape");
        assert!(l.app.prompt.is_none());

        // a condition, a piece at a time: column, comparison, a value of that column
        press(&mut l, ": w h e r e space n a tab space");
        assert_eq!(typed(&l), "where name ");
        press(&mut l, "tab");
        assert_eq!(typed(&l), "where name == ");
        // Tab took a suggestion without asking again; a key typed asks
        press(&mut l, "' b");
        assert_eq!(l.app.prompt.as_ref().unwrap().input.items(), ["where name == 'b'"]);
        press(&mut l, "down enter");
        assert!(l.app.prompt.is_none());
        // the rows that pass are a tab of their own
        let names: Vec<String> = l.rows(1).iter().map(|r| r[1].clone()).collect();
        assert_eq!(names.len(), 20);
        assert!(names.iter().all(|v| v == "b"));
    }

    /// The menu of a right-clicked tab is that buffer's, not the current
    /// one's: "Close buffer" on another tab does not close the one in view.
    #[test]
    fn the_menu_of_a_tab_is_about_that_buffer() {
        use crossterm::event::{Event, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
        let mut l = fed(&[], 10);
        press(&mut l, "N N N");
        for (t, name) in l.app.groups[0].tabs.iter_mut().zip(["one", "two", "three", "four"]) {
            t.name = name.to_string();
        }
        let names = |l: &Live| l.app.groups[0].tabs.iter().map(|t| t.name.clone()).collect::<Vec<_>>();
        let right_click = |l: &mut Live, name: &str| {
            let (_, buf) = drawn(l, 100);
            let at = (0..30u16).flat_map(|y| (0..100u16).map(move |x| (x, y))).find(|&(x, y)| {
                (x..100).map(|i| buf[(i, y)].symbol()).collect::<String>().starts_with(name)
            });
            let (x, y) = at.expect("the tab is drawn");
            l.app.on_event(Event::Mouse(MouseEvent { kind: MouseEventKind::Down(MouseButton::Right), column: x, row: y, modifiers: KeyModifiers::NONE }));
            assert!(l.app.menu.is_some());
        };
        // the fourth is in view; the second is closed from its tab
        assert_eq!(l.app.groups[0].cur, 3);
        right_click(&mut l, "two");
        press(&mut l, "down enter");
        assert_eq!(names(&l), ["one", "three", "four"]);
        // a key goes through the menu to the table: still the tab that was clicked
        right_click(&mut l, "three");
        press(&mut l, "1 down enter");
        assert_eq!(names(&l), ["one", "four"]);
        // renamed from its tab: that one, which comes into view
        l.app.groups[0].cur = 0;
        right_click(&mut l, "four");
        press(&mut l, "enter");
        assert_eq!(l.app.groups[0].cur, 1);
        assert_eq!(l.app.prompt.as_ref().map(|p| p.id.as_str()), Some("rename_buffer_input"));
        press(&mut l, "escape");
        // closed by something else while its menu is open: nothing is closed for it
        right_click(&mut l, "four");
        l.app.groups[0].cur = 1;
        l.app.close_tab();
        press(&mut l, "down enter");
        assert_eq!(names(&l), ["one"]);
        assert!(!l.app.quit);
    }
}
