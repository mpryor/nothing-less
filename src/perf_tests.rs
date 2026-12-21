//! Time limits on what must stay quick: a million-row file, and 50,000
//! lines a second into sorted, filtered and grouped views.
//!
//!     cargo test --release --bin nless perf_tests -- --ignored --nocapture
//!
//! Each step runs through the app as a key press does, drawing included.
//! The limits are several times what an idle 8-core laptop needs, so that
//! only a real slowdown fails; NLESS_PERF_SLACK=3 triples them.

use std::fmt::Write;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crossterm::event::Event as TermEvent;
use ratatui::{Terminal, backend::TestBackend};

use crate::app::App;
use crate::golden::{SIZE, fresh_config, key_event};
use crate::reconcile::options;

/// One timing at a time.
static ALONE: Mutex<()> = Mutex::new(());

const HEADER: &str = "id,name,dept,city,amount,date,status,note";
const ROWS: usize = 1_000_000;

fn row(i: usize) -> String {
    // scrambled, so that sorting has work to do
    let h = (i as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 20;
    format!(
        "{i},name{:06},dept{:02},city{:03},{}.{:02},20{:02}-{:02}-{:02},{},some text {h}",
        h % 1_000_000,
        h % 20,
        h / 20 % 200,
        h % 99_991,
        h % 100,
        h % 30,
        h % 12 + 1,
        h % 28 + 1,
        ["active", "idle", "error", "closed"][(h / 7 % 4) as usize],
    )
}

struct Timed {
    app: App,
    term: Terminal<TestBackend>,
    slow: Vec<String>,
    slack: f64,
}

/// Say that a step ends here, for a profile to be cut into the steps
/// (scripts/perf-steps.py).
fn mark(what: &str) {
    if std::env::var_os("NLESS_PERF_MARKS").is_some() {
        // the clock `perf record -k mono` stamps samples with
        println!("MARK {what}|{:?}", Instant::now());
    }
}

impl Timed {
    fn new(app: App) -> Timed {
        assert!(!cfg!(debug_assertions), "time a release build: cargo test --release");
        let slack = std::env::var("NLESS_PERF_SLACK").ok().and_then(|s| s.parse().ok()).unwrap_or(1.0);
        Timed { app, term: Terminal::new(TestBackend::new(SIZE.0, SIZE.1)).unwrap(), slow: vec![], slack }
    }

    fn frame(&mut self) {
        self.app.pump();
        self.app.settle();
        let app = &mut self.app;
        self.term.draw(|f| crate::ui::draw(f, app)).unwrap();
    }

    fn check(&mut self, what: &str, took: Duration, limit_ms: u64) {
        let limit = Duration::from_millis(limit_ms).mul_f64(self.slack);
        println!("{what:<34} {:>8.1} ms  (limit {limit:?})", took.as_secs_f64() * 1e3);
        mark(what);
        if took > limit {
            self.slow.push(format!("{what}: {took:?}, limit {limit:?}"));
        }
    }

    /// Press `keys` (`=text` types text) and draw after each.
    fn press(&mut self, keys: &str) {
        for k in keys.split(' ') {
            match k.strip_prefix('=') {
                Some(text) => text.chars().for_each(|c| self.app.on_event(TermEvent::Key(key_event(&c.to_string())))),
                None => self.app.on_event(TermEvent::Key(key_event(k))),
            }
            self.frame();
        }
    }

    fn step(&mut self, what: &str, keys: &str, limit_ms: u64) {
        let t = Instant::now();
        self.press(keys);
        self.check(what, t.elapsed(), limit_ms);
    }

    fn shown(&self) -> usize {
        let g = &self.app.groups[self.app.cur_group];
        g.tabs[g.cur].buf.as_ref().map_or(0, |b| b.len())
    }

    fn done(self) {
        assert!(self.slow.is_empty(), "too slow:\n  {}", self.slow.join("\n  "));
    }
}

/// Experiment switches: NLESS_LINE_SCAN=0|1|2, NLESS_SPLIT=0|1|2, NLESS_SEARCH=0|1|2.
fn switches() {
    use std::sync::atomic::Ordering::Relaxed;
    if let Some(m) = std::env::var("NLESS_LINE_SCAN").ok().and_then(|v| v.parse().ok()) {
        crate::input::LINE_SCAN.store(m, Relaxed);
    }
    if let Some(m) = std::env::var("NLESS_SPLIT").ok().and_then(|v| v.parse().ok()) {
        crate::store::SPLIT_MODE.store(m, Relaxed);
    }
    if let Some(m) = std::env::var("NLESS_SEARCH").ok().and_then(|v| v.parse().ok()) {
        crate::actions::SEARCH_MODE.store(m, Relaxed);
    }
}

fn big_text() -> String {
    let mut text = format!("{HEADER}\n");
    for i in 0..ROWS {
        writeln!(text, "{}", row(i)).unwrap();
    }
    text
}

fn best(n: usize, mut f: impl FnMut() -> Duration) -> f64 {
    (0..n).map(|_| f()).min().unwrap().as_secs_f64() * 1e3
}

/// Experiment: cutting the input into lines, a byte at a time and with memchr.
#[test]
#[ignore = "timing"]
fn line_ends() {
    use std::sync::atomic::Ordering::Relaxed;
    let _alone = ALONE.lock().unwrap_or_else(|e| e.into_inner());
    let text = big_text();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("big.csv");
    std::fs::write(&path, &text).unwrap();
    let bytes = text.as_bytes();
    fn cut<O: crate::input::LineOut + Default>(bytes: &[u8], count: impl Fn(&O) -> usize) -> Duration {
        let mut s = crate::input::LineSplitter::new();
        let mut out = O::default();
        let t = Instant::now();
        for chunk in bytes.chunks(1 << 20) {
            s.feed(chunk, &mut out);
        }
        s.finish(&mut out);
        let took = t.elapsed();
        assert_eq!(count(&out), ROWS + 1);
        took
    }
    for round in 0..2 {
        for (way, name) in [(0, "byte loop, a copy"), (1, "memchr, a copy"), (2, "memchr, in place")] {
            crate::input::LINE_SCAN.store(way, Relaxed);
            let list = best(7, || cut::<Vec<String>>(bytes, |o| o.len()));
            let block = best(7, || cut::<crate::input::Block>(bytes, |o| o.len()));
            let pump = best(7, || {
                let (tx, rx) = std::sync::mpsc::channel();
                let drain = std::thread::spawn(move || {
                    let mut n = 0;
                    for e in rx {
                        if let crate::input::Event::Lines { lines, .. } = e {
                            n += lines.len();
                        }
                    }
                    n
                });
                let f = std::fs::File::open(&path).unwrap();
                let t = Instant::now();
                assert!(crate::input::pump(f, 0, Some(false), &tx).is_none());
                let took = t.elapsed();
                drop(tx);
                assert_eq!(drain.join().unwrap(), ROWS + 1);
                took
            });
            println!("round {round}  {name:<18} a string a line {list:>6.1} ms   one block {block:>6.1} ms   file read to the end {pump:>6.1} ms");
        }
        // What one pass on the reader's thread would cost: every line end
        // and every comma of each read found together, and nothing else.
        for (level, name) in [(crate::scan::Level::Loop, "byte loop"), (crate::scan::Level::best(), "many bytes at a time")] {
            let mut at = Vec::new();
            let took = best(7, || {
                let t = Instant::now();
                let mut n = 0;
                for chunk in bytes.chunks(1 << 20) {
                    at.clear();
                    let m = crate::scan::Marks { a: b',', b: b'\n', stop: crate::scan::NONE };
                    crate::scan::marks(level, chunk, 0, chunk.len(), m, &mut at);
                    n += at.len();
                }
                let took = t.elapsed();
                assert_eq!(n, (ROWS + 1) * 8);
                took
            });
            println!("round {round}  line ends and commas in one pass, {name}: {took:>6.1} ms");
        }
    }
    crate::input::LINE_SCAN.store(2, Relaxed);
}

/// Experiment: splitting a table of each kind as it was split (each line
/// into a list of cells first), and straight into the table with the
/// places to cut found by a loop or many bytes at a time.
#[test]
#[ignore = "timing"]
fn split_ways() {
    use crate::delimiter::{Delimiter, Splitter};
    use std::sync::atomic::Ordering::Relaxed;
    let _alone = ALONE.lock().unwrap_or_else(|e| e.into_inner());
    let only = std::env::var("NLESS_SPLIT_KIND").ok();
    let pattern = r"(?P<id>\d+),(?P<name>\w+),(?P<dept>\w+),(?P<city>\w+),(?P<amount>[\d.]+),(?P<date>[\d-]+),(?P<status>\w+),(?P<note>.*)";
    let quoted = |r: &str| format!("\"{}\"", r.replace(',', "\",\""));
    let half_quoted = |r: &str| {
        let c: Vec<&str> = r.split(',').collect();
        format!("{},\"{}\",{},\"{}\",{},{},{},\"{}\"", c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7])
    };
    type Case<'a> = (&'a str, Delimiter, usize, usize, Box<dyn Fn(&str) -> String + 'a>);
    let cases: Vec<Case> = vec![
        ("comma", Delimiter::Str(",".into()), 0, 8, Box::new(|r| r.to_string())),
        ("comma, every cell quoted", Delimiter::Str(",".into()), 0, 8, Box::new(|r| quoted(r))),
        ("comma, three cells quoted", Delimiter::Str(",".into()), 0, 8, Box::new(|r| half_quoted(r))),
        ("tab", Delimiter::Str("\t".into()), 0, 8, Box::new(|r| r.replace(',', "\t"))),
        ("bar", Delimiter::Str("|".into()), 0, 8, Box::new(|r| r.replace(',', "|"))),
        ("' | ' (three bytes)", Delimiter::Str(" | ".into()), 0, 8, Box::new(|r| r.replace(',', " | "))),
        ("spaces", Delimiter::Space, 8, 8, Box::new(|r| r.replace(',', " "))),
        ("two spaces or more", Delimiter::DoubleSpace, 8, 8, Box::new(|r| r.replace(',', "   "))),
        ("raw", Delimiter::Raw, 0, 1, Box::new(|r| r.to_string())),
        ("pattern", Delimiter::regex(pattern).unwrap(), 0, 8, Box::new(|r| r.to_string())),
        ("log pattern (Spring Boot)", Delimiter::regex(SPRING).unwrap(), 0, 6, Box::new(|r| spring(r))),
        ("lazy pattern", Delimiter::regex(r"(\S+) (.*?),(.*?),(.*)").unwrap(), 0, 4, Box::new(|r| spring(r))),
        ("json", Delimiter::Json, 0, 8, Box::new(|r| json(r))),
        ("json, a list and an escape", Delimiter::Json, 0, 10, Box::new(|r| json(r).replace("\"note\": \"", "\"note\": [1, 2], \"more\": \"a\\tb ").replace("\"id\": ", "\"ok\": true, \"idn\": "))),
    ];
    let one = rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap();
    println!("{:<26} {:>30}   {:>30}", "", "one thread, ms", "every thread, ms");
    println!("{:<26} {:>9} {:>10} {:>9}   {:>9} {:>10} {:>9}", "", "as it was", "direct", "and wide", "as it was", "direct", "and wide");
    for (name, delim, max, width, change) in cases {
        if only.as_ref().is_some_and(|o| !name.starts_with(o.as_str())) {
            continue;
        }
        let mut lines = crate::store::Lines::default();
        lines.push(&change(HEADER), 0.0, 0);
        for i in 0..ROWS {
            lines.push(&change(&row(i)), 0.0, 0);
        }
        let split = |mode: u8| {
            crate::store::SPLIT_MODE.store(mode, Relaxed);
            best(if matches!(delim, Delimiter::Regex { .. }) { 3 } else { 7 }, || {
                let mut sp = Splitter::new(delim.clone());
                sp.max_fields = max;
                let mut t = crate::store::Table::new(sp, width, 1);
                let s = Instant::now();
                t.catch_up(&lines);
                let took = s.elapsed();
                assert_eq!(t.rows(), ROWS, "{name}");
                took
            })
        };
        let single: Vec<f64> = (0..3).map(|m| one.install(|| split(m))).collect();
        let all: Vec<f64> = (0..3).map(split).collect();
        println!("{name:<26} {:>9.1} {:>10.1} {:>9.1}   {:>9.1} {:>10.1} {:>9.1}", single[0], single[1], single[2], all[0], all[1], all[2]);
    }
    crate::store::SPLIT_MODE.store(2, Relaxed);
}

/// The Spring Boot format of `logformats`.
const SPRING: &str = concat!(
    r"(?P<timestamp>\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}\.\d+\S*) +",
    r"(?P<level>[A-Z]+) +",
    r"(?P<pid>\d+) +--- +\[ *(?P<thread>[^\]]+)\] ",
    r"(?P<logger>\S+) +: ",
    r"(?P<message>.*)",
);

/// The cells of a comma row as a line of a Spring Boot log.
fn spring(r: &str) -> String {
    let c: Vec<&str> = r.split(',').collect();
    format!("{}T12:00:00.123  INFO {} --- [{:>15}] com.example.{}.{} : {},{},{}", c[5], c[0], c[2], c[3], c[1], c[6], c[4], c[7])
}

/// The cells of a comma row as an object of JSON.
fn json(r: &str) -> String {
    let c: Vec<&str> = r.split(',').collect();
    format!(
        r#"{{"id": {}, "name": "{}", "dept": "{}", "city": "{}", "amount": {}, "date": "{}", "status": "{}", "note": "{}"}}"#,
        c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]
    )
}

/// Experiment: a search for plain text by cells, by lines, by the text.
#[test]
#[ignore = "timing"]
fn search_ways() {
    use std::sync::atomic::Ordering::Relaxed;
    let _alone = ALONE.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("big.csv");
    std::fs::write(&path, big_text()).unwrap();
    let _home = fresh_config();
    let start = Instant::now();
    let mut app = App::new(options(&[path.to_str().unwrap()]), false);
    app.size = SIZE;
    app.open_initial();
    let mut t = Timed::new(app);
    while !t.app.streams.iter().all(|s| s.done) || t.shown() < ROWS {
        assert!(start.elapsed() < Duration::from_secs(60));
        std::thread::sleep(Duration::from_millis(1));
        t.frame();
    }
    let views = [("as loaded", ""), ("sorted by name", "g l s"), ("filtered to a quarter", "l l l l l f =^err enter")];
    for (view, keys) in views {
        if !keys.is_empty() {
            t.press(keys);
        }
        let app = &t.app;
        let tab = app.cur_tab().unwrap();
        let b = tab.buf.as_ref().unwrap();
        let d = app.data_of(tab);
        println!("{view}: {} rows", b.len());
        for pat in ["name0012", "error", "zzzz", "e", "name00[12]5"] {
            let re = fancy_regex::Regex::new(&format!("(?i){pat}")).unwrap();
            let mut first = None;
            let mut line = format!("  {pat:<12}");
            for mode in 0..3u8 {
                crate::actions::SEARCH_MODE.store(mode, Relaxed);
                let mut found = vec![];
                let ms = best(7, || {
                    let s = Instant::now();
                    found = crate::actions::find_matches(b, d, &re);
                    s.elapsed()
                });
                let same = first.get_or_insert_with(|| found.clone()) == &found;
                assert!(same, "{view} {pat} mode {mode}: {} against {}", found.len(), first.as_ref().unwrap().len());
                write!(line, " {:>8.1}", ms).unwrap();
            }
            println!("{line}   ms by cells / lines / text   ({} matches)", first.unwrap().len());
        }
    }
}

#[test]
#[ignore = "timing: cargo test --release --bin nless perf_tests -- --ignored --nocapture"]
fn a_million_rows() {
    let _alone = ALONE.lock().unwrap_or_else(|e| e.into_inner());
    switches();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("big.csv");
    let mut text = format!("{HEADER}\n");
    for i in 0..ROWS {
        writeln!(text, "{}", row(i)).unwrap();
    }
    std::fs::write(&path, &text).unwrap();
    drop(text);

    let _home = fresh_config();
    mark("(file written)");
    let start = Instant::now();
    let mut app = App::new(options(&[path.to_str().unwrap()]), false);
    app.size = SIZE;
    app.open_initial();
    let mut t = Timed::new(app);
    while t.shown() == 0 {
        assert!(start.elapsed() < Duration::from_secs(60), "nothing was shown");
        std::thread::sleep(Duration::from_millis(1));
        t.frame();
    }
    t.check("first rows on screen", start.elapsed(), 400);
    while !t.app.streams.iter().all(|s| s.done) || t.shown() < ROWS {
        assert!(start.elapsed() < Duration::from_secs(60), "{} rows after a minute", t.shown());
        std::thread::sleep(Duration::from_millis(1));
        t.frame();
    }
    t.check("every row loaded", start.elapsed(), 1500);
    assert_eq!(t.shown(), ROWS);

    t.step("jump to the end", "G", 100);
    t.step("sort by name", "g l s", 1500);
    t.step("sort by amount", "l l l s", 1500);
    t.step("search", "/ =name0012 enter", 1000);
    let tabs = t.app.groups[0].tabs.len();
    // the match was in "name", and the cursor went there
    t.step("filter by status", "l l l l l f =^err enter", 1000);
    assert_eq!(t.app.groups[0].tabs.len(), tabs + 1);
    let filtered = t.shown();
    assert!(filtered > ROWS / 5 && filtered < ROWS / 3, "{filtered} rows");
    t.step("group by status", "U", 1000);
    // a group for most rows: the most a group-by has to hold
    // (the first tab: every row, sorted by amount; the cursor is on "status")
    t.step("group by name", "1 h h h h h U", 1500);
    {
        let g = &t.app.groups[0];
        let b = g.tabs[g.cur].buf.as_ref().unwrap();
        assert!(t.shown() > ROWS / 2 && t.shown() < ROWS, "{} groups {:?} {:?}", t.shown(), b.unique, g.tabs.len());
    }
    t.done();
}

/// A million lines of JSON, and a million of a log that a pattern reads,
/// opened as files: until every row is in the table, the general way and
/// straight into the table.
#[test]
#[ignore = "timing: cargo test --release --bin nless perf_tests -- --ignored --nocapture"]
fn a_million_lines_of_json_and_of_a_log() {
    use std::sync::atomic::Ordering::Relaxed;
    let _alone = ALONE.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let _home = fresh_config();
    for (name, line, columns) in [("json", json as fn(&str) -> String, 9), ("spring", spring, 7)] {
        let path = dir.path().join(format!("big-{name}.log"));
        let mut text = String::new();
        for i in 0..ROWS {
            writeln!(text, "{}", line(&row(i))).unwrap();
        }
        std::fs::write(&path, &text).unwrap();
        drop(text);
        for mode in [0, 2] {
            crate::store::SPLIT_MODE.store(mode, Relaxed);
            mark("(file written)");
            let took = best(3, || {
                let start = Instant::now();
                let mut app = App::new(options(&[path.to_str().unwrap()]), false);
                app.size = SIZE;
                app.open_initial();
                let mut t = Timed::new(app);
                while !t.app.streams.iter().all(|s| s.done) || t.shown() < ROWS {
                    assert!(start.elapsed() < Duration::from_secs(60), "{} rows after a minute", t.shown());
                    std::thread::sleep(Duration::from_millis(1));
                    t.frame();
                }
                let took = start.elapsed();
                let g = &t.app.groups[t.app.cur_group];
                let names: Vec<String> = g.tabs[g.cur].buf.as_ref().unwrap().columns.iter().map(|c| format!("{:?}", c.name)).collect();
                assert_eq!(names.len(), columns, "{name}: {names:?}");
                took
            });
            let how = if mode == 0 { "the general way" } else { "straight into the table" };
            println!("{name:<8} {how:<28} {took:>8.1} ms");
            mark(&format!("{name} {how}"));
        }
    }
    crate::store::SPLIT_MODE.store(2, Relaxed);
}

#[test]
#[ignore = "timing: cargo test --release --bin nless perf_tests -- --ignored --nocapture"]
fn fifty_thousand_lines_a_second() {
    const BATCH: usize = 5_000;
    const BATCHES: usize = 40;
    const BEFORE: usize = 300_000;
    let _alone = ALONE.lock().unwrap_or_else(|e| e.into_inner());
    let crate::live_tests::Live { app, source, _home } = crate::live_tests::live(&["--tail"]);
    let mut t = Timed::new(app);
    let send = |t: &Timed, lines: Vec<String>| {
        t.app.tx.send(crate::input::Event::Lines { source, lines: lines.iter().collect(), at: crate::input::now() - 1.0 }).unwrap();
    };
    send(&t, std::iter::once(HEADER.to_string()).chain((0..BEFORE).map(row)).collect());
    t.frame();
    assert_eq!(t.shown(), BEFORE);
    // a sorted, a filtered and a grouped view, all kept up to date
    t.press("l l l l s l l f =^err enter");
    let filtered = t.app.groups[0].cur;
    t.press("1 l l U");
    assert!(t.app.groups[0].tabs.len() >= 3, "{} tabs", t.app.groups[0].tabs.len());

    mark("(views opened)");
    let mut work = Duration::ZERO;
    let mut worst = Duration::ZERO;
    let mut next = BEFORE;
    for _ in 0..BATCHES {
        let lines = (next..next + BATCH).map(row).collect();
        next += BATCH;
        send(&t, lines);
        let s = Instant::now();
        t.frame();
        work += s.elapsed();
        worst = worst.max(s.elapsed());
    }
    let group = &t.app.groups[0];
    assert_eq!(group.tabs[0].buf.as_ref().unwrap().len(), next);
    let errors = (0..next).filter(|i| row(*i).contains(",error,")).count();
    assert_eq!(group.tabs[filtered].buf.as_ref().unwrap().len(), errors);
    // half of real time leaves room for reading the input and for keys
    let second = work.mul_f64(50_000.0 / (BATCH * BATCHES) as f64);
    t.check("work per 50,000 lines", second, 500);
    t.check("slowest batch of 5,000", worst, 250);
    t.done();
}
