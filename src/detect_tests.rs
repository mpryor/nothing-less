//! How files are read, from the lines to the cells: which delimiter is
//! inferred, which line is the header, what each line is split into, and
//! where the lines that are no rows went.
//!
//! `cases()` lists one small file per situation with everything that should
//! come of it. The tests below read all of them in each of the ways nless
//! can: at once, in pieces, with `--no-tui`, and by switching with `D`. The
//! lines are fixed and the config is empty, so a run does not depend on the
//! machine or the one before it.

use crate::actions::do_switch;
use crate::delimiter::{Delimiter, infer_delimiter};
use crate::live_tests::{Live, live};
use crate::reconcile::options;

struct Case {
    name: &'static str,
    lines: Vec<String>,
    /// As the status bar names it.
    delim: &'static str,
    columns: Vec<&'static str>,
    /// How many rows, and the first of them.
    rows: usize,
    first: Vec<&'static str>,
    /// Lines above the header, and lines left out below it.
    above: usize,
    skipped: usize,
}

fn case(name: &'static str, text: &str, delim: &'static str, columns: &[&'static str], rows: usize, first: &[&'static str]) -> Case {
    Case {
        name,
        lines: text.lines().map(str::to_string).collect(),
        delim,
        columns: columns.to_vec(),
        rows,
        first: first.to_vec(),
        above: 0,
        skipped: 0,
    }
}

/// Lines nless should show as they are.
fn raw(name: &'static str, text: &'static str) -> Case {
    let n = text.lines().count();
    case(name, text, "raw", &["log"], n, &[text.lines().next().unwrap()])
}

impl Case {
    fn above(mut self, n: usize) -> Case {
        self.above = n;
        self
    }

    fn skipped(mut self, n: usize) -> Case {
        self.skipped = n;
        self
    }

    fn headerless(&self) -> bool {
        matches!(self.delim, "raw" | "json")
    }

    fn blank(&self) -> usize {
        if self.delim == "raw" { 0 } else { self.lines.iter().skip(self.above).filter(|l| l.trim().is_empty()).count() }
    }
}

const ABC: &[&str] = &["a", "b", "c"];
const ONE: &[&str] = &["1", "2", "3"];

fn cases() -> Vec<Case> {
    let spaced = |title: usize| format!("{}a  bb  c\n{}", "Title\n".repeat(title), "jas  hia  hii\n".repeat(36));
    vec![
        // ── commas
        case("csv", "a,b,c\n1,2,3\n4,5,6", "csv", ABC, 2, ONE),
        case("csv, two lines", "a,b,c\n1,2,3", "csv", ABC, 1, ONE),
        case("csv, two columns", "name,age\nAl,30\nBo,25", "csv", &["name", "age"], 2, &["Al", "30"]),
        case("csv, empty cells", "a,b,c\n1,,3\n,,\n7,8,", "csv", ABC, 3, &["1", "", "3"]),
        case("csv, spaces after the commas", "a, b, c\n1, 2, 3\n4, 5, 6", "csv", ABC, 2, ONE),
        case(
            "csv, commas and quotes in quotes",
            "id,name,note\n1,\"Smith, John\",\"said \"\"hi\"\"\"\n2,\"Doe, Jane\",x",
            "csv",
            &["id", "name", "note"],
            2,
            &["1", "Smith, John", "said \"hi\""],
        ),
        case(
            "csv, cells full of words",
            "id,summary,state\n1,the quick brown fox jumps,new\n2,over the lazy old dog,new\n3,and runs far far away,old",
            "csv",
            &["id", "summary", "state"],
            3,
            &["1", "the quick brown fox jumps", "new"],
        ),
        case("csv, other delimiters in the cells", "a,b,c\n1|x,2;y,3 z\n4|x,5;y,6 z", "csv", ABC, 2, &["1|x", "2;y", "3 z"]),
        case("csv, a short and a long row", "a,b,c\n1,2,3\n2,2,2\n3,3,3\n4,5\n6,7,8\n9,9,9,9\n1,1,1\n1,1,1\n1,1,1", "csv", ABC, 7, ONE).skipped(2),
        case("csv, unicode", "naïve,日本,c\né,語 x,3\nü,語,6", "csv", &["naïve", "日本", "c"], 2, &["é", "語 x", "3"]),
        // ── tabs, pipes, semicolons
        case("tsv", "a\tb\tc\n1\t2\t3\n4\t5\t6", "tab", ABC, 2, ONE),
        case("tsv, spaces and commas in the cells", "a\tb\tc\n1 x\t2, y\t3\n4 x\t5, y\t6", "tab", ABC, 2, &["1 x", "2, y", "3"]),
        case("tsv, empty cells", "a\tb\tc\n1\t\t3\n4\t5\t\n7\t8\t9", "tab", ABC, 3, &["1", "", "3"]),
        case("pipes", "a|b|c\n1|2|3\n4|5|6", "|", ABC, 2, ONE),
        case("pipes with spaces around", "a | b | c\n1 | 2 | 3\n4 | 5 | 6", "|", ABC, 2, ONE),
        case("semicolons", "a;b;c\n1;2;3\n4;5;6", ";", ABC, 2, ONE),
        case("semicolons, decimal commas", "a;b;c\n1,5;2,5;3,5\n4,5;5,5;6,5", ";", ABC, 2, &["1,5", "2,5", "3,5"]),
        // ── one space or more
        case("single spaces", "a b c\n1 2 3\n4 5 6", "space", ABC, 2, ONE),
        case("two spaces", &spaced(0), "space+", &["a", "bb", "c"], 36, &["jas", "hia", "hii"]),
        case("two spaces, uneven words", "a  bcd  e\nabc  d  efg\nx  yy  zzz", "space+", &["a", "bcd", "e"], 2, &["abc", "d", "efg"]),
        case(
            "aligned to the left",
            "NAME   READY   AGE\nab     1/1     3d\nabcd   0/1     12d",
            "space+",
            &["NAME", "READY", "AGE"],
            2,
            &["ab", "1/1", "3d"],
        ),
        case(
            "aligned to the right",
            "name     size    used\nabc        12     345\nabcd     1234       5",
            "space",
            &["name", "size", "used"],
            2,
            &["abc", "12", "345"],
        ),
        case(
            "kubectl get events",
            "LAST SEEN   TYPE      REASON    OBJECT\n\
             40s         Warning   BackOff   pod/api-1\n\
             12s         Normal    Pulled    pod/web-2\n\
             39s         Normal    Started   pod/web-3",
            "space+",
            &["LAST SEEN", "TYPE", "REASON", "OBJECT"],
            3,
            &["40s", "Warning", "BackOff", "pod/api-1"],
        ),
        case(
            "ps, a last column with spaces",
            "  PID TTY          TIME CMD\n\
             \x20 101 pts/0    00:00:01 zsh -l\n\
             \x20 202 pts/0    00:00:00 vim a b c\n\
             \x20 303 pts/1    00:00:02 ps",
            "space",
            &["PID", "TTY", "TIME", "CMD"],
            3,
            &["101", "pts/0", "00:00:01", "zsh -l"],
        ),
        // ── JSON
        case("json lines", "{\"a\": 1, \"b\": \"x\"}\n{\"a\": 2, \"b\": \"y, z\"}", "json", &["a", "b"], 2, &["1", "x"]),
        case("json, nested", "{\"a\": {\"b\": [1]}, \"c\": null}\n{\"a\": {}, \"c\": true}", "json", &["a", "c"], 2, &["{\"b\": [1]}", "None"]),
        // ── no table
        raw("a third of the rows uneven", "a,b,c\n1,2,3\n4,5\n6,7,8\n9,9,9,9\n1,1,1"),
        raw("one line", "hello"),
        raw("prose", "It was a dark night.\nThe rain fell, and fell.\nNobody came\nto the old house by the river."),
        raw("one word a line", "alpha\nbeta\ngamma\ndelta"),
        raw("code", "fn main() {\n    let a = 1;\n    if a > 2 {\n        run(a, 2, 3);\n    }\n\n    println!(\"{a}\");\n}"),
        // ── a table under title lines
        case("title, csv", "Report\na,b,c\n1,2,3\n4,5,6", "csv", ABC, 2, ONE).above(1),
        case("title and a blank line, csv", "Report\n\na,b,c\n1,2,3\n4,5,6", "csv", ABC, 2, ONE).above(2),
        case("title, tsv", "Report\na\tb\tc\n1\t2\t3\n4\t5\t6", "tab", ABC, 2, ONE).above(1),
        case("title, pipes", "Report\na|b|c\n1|2|3\n4|5|6", "|", ABC, 2, ONE).above(1),
        case("title, semicolons", "Report\na;b;c\n1;2;3\n4;5;6", ";", ABC, 2, ONE).above(1),
        case("5 titles, two spaces", &spaced(5), "space+", &["a", "bb", "c"], 36, &["jas", "hia", "hii"]).above(5),
        case("40 titles, two spaces", &spaced(40), "space+", &["a", "bb", "c"], 36, &["jas", "hia", "hii"]).above(40),
        // too little to tell a table from text
        raw("title, two rows", "Report\na,b,c\n1,2,3"),
        raw("title, two columns", "Report\na,b\n1,2\n3,4"),
        raw("title, uneven rows", "Report\na,b,c\n1,2\n3,4,5,6\n7"),
    ]
}

/// Run `test` on every case, and say which ones fail.
fn each(test: impl Fn(&Case)) {
    let mut failed = vec![];
    for c in cases() {
        if let Err(e) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| test(&c))) {
            let why = e.downcast_ref::<String>().cloned().or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()));
            failed.push(format!("{}: {}", c.name, why.unwrap_or_default()));
        }
    }
    assert!(failed.is_empty(), "{} cases fail:\n{}", failed.len(), failed.join("\n"));
}

/// What became of the lines in the current tab.
#[derive(Debug, PartialEq, Clone)]
struct Seen {
    delim: String,
    columns: Vec<String>,
    rows: Vec<Vec<String>>,
    above: usize,
    skipped: usize,
}

fn seen(l: &Live) -> Seen {
    let t = l.app.cur_tab().unwrap();
    let (columns, rows) = l.app.view_rows(t);
    Seen {
        delim: t.parse.delimiter().expect("a delimiter").display(),
        columns,
        rows,
        above: t.parse.preamble.len(),
        skipped: l.app.data_of(t).tables[t.buf.as_ref().unwrap().table].rejected.len(),
    }
}

fn open(args: &[&str], batches: &[&[String]]) -> Live {
    let mut l = live(args);
    for b in batches {
        l.feed(b);
    }
    l.finish();
    l
}

fn check(c: &Case, s: &Seen, how: &str) {
    let name = format!("{} ({how})", c.name);
    assert_eq!(s.delim, c.delim, "{name}: delimiter");
    assert_eq!(s.columns, c.columns, "{name}: columns");
    assert_eq!(s.rows.len(), c.rows, "{name}: rows: {:?}", s.rows);
    assert_eq!(s.rows[0], c.first, "{name}: first row");
    assert_eq!((s.above, s.skipped), (c.above, c.skipped), "{name}: lines above and left out");
    let header = if c.headerless() { 0 } else { 1 };
    let accounted = s.above + header + s.rows.len() + s.skipped + c.blank();
    assert_eq!(accounted, c.lines.len(), "{name}: every line is somewhere");
}

#[test]
fn files_are_read_as_expected() {
    each(|c| {
        // again and again: maps are seeded anew each time
        for _ in 0..3 {
            check(c, &seen(&open(&[], &[&c.lines])), "at once");
        }
    });
}

/// Lines arriving in pieces end up as they do in one.
#[test]
fn the_pieces_do_not_matter() {
    each(|c| {
        // what the first piece must hold: the titles and three lines below
        let least = (c.above + 3).min(c.lines.len());
        for cut in [least, least + 1, c.lines.len() - 1] {
            if cut < least || cut >= c.lines.len() {
                continue;
            }
            let (a, b) = c.lines.split_at(cut);
            check(c, &seen(&open(&[], &[a, b])), &format!("cut at {cut}"));
        }
        let mut pieces = vec![&c.lines[..least]];
        pieces.extend(c.lines[least..].chunks(1));
        check(c, &seen(&open(&[], &pieces)), "line by line");
    });
}

/// `--no-tui` reads a file as the TUI does.
#[test]
fn batch_mode_agrees() {
    each(|c| {
        let mut out = vec![];
        let r = crate::batch::run_inner(&options(&["--no-tui", "-o", "csv"]), &c.lines, &mut out);
        assert!(r.is_ok(), "{}", c.name);
        let out = String::from_utf8(out).unwrap();
        if c.delim == "raw" {
            assert_eq!(out.lines().collect::<Vec<_>>(), c.lines, "{}", c.name);
            return;
        }
        let got: Vec<Vec<String>> =
            out.lines().map(|l| crate::pyfmt::py_csv_row_cow(l).into_iter().map(|c| c.into_owned()).collect()).collect();
        let s = seen(&open(&[], &[&c.lines]));
        assert_eq!(got[0], s.columns, "{}", c.name);
        assert_eq!(got[1..], s.rows, "{}", c.name);
    });
}

/// `-d` is taken at its word, whatever the lines look like.
#[test]
fn a_given_delimiter_is_not_inferred() {
    each(|c| {
        for (d, shown) in [("raw", "raw"), (",", "csv"), ("\\t", "tab"), ("|", "|"), (" ", "space"), ("  ", "space+")] {
            let s = seen(&open(&["-d", d], &[&c.lines]));
            assert_eq!(s.delim, shown, "{} with -d {d:?}", c.name);
            if d == "raw" {
                let lines: Vec<String> = s.rows.iter().map(|r| r[0].clone()).collect();
                let whole: Vec<String> = c.lines.iter().map(|l| l.replace('\t', " ")).collect();
                assert_eq!(lines.len(), whole.len(), "{}", c.name);
            }
        }
        // the one it is, given: the same table, when nothing is above it
        let given = match c.delim {
            "csv" => ",",
            "tab" => "\\t",
            "space" => " ",
            "space+" => "  ",
            d => d,
        };
        if c.above == 0 {
            check(c, &seen(&open(&["-d", given], &[&c.lines])), "given");
        }
    });
}

/// From each delimiter to each other and back: the table is the one it was,
/// and `raw` always gives every line back in order.
#[test]
fn switching_loses_nothing() {
    const ALL: [&str; 8] = [",", "\\t", "space", "space+", "|", ";", "json", r"(?P<x>\S+)(?P<y>.*)"];
    each(|c| {
        let mut l = open(&[], &[&c.lines]);
        let before = seen(&l);
        do_switch(&mut l.app, "raw");
        let lines = seen(&l).rows;
        assert_eq!(lines.len(), c.lines.len(), "{}", c.name);
        let back = match c.delim {
            "csv" => ",",
            "tab" => "\\t",
            d => d,
        };
        for d in ALL {
            do_switch(&mut l.app, back);
            assert_eq!(seen(&l), before, "{}: back from before {d}", c.name);
            do_switch(&mut l.app, d);
            let s = seen(&l);
            if d == "json" && c.delim != "json" {
                assert_eq!(s, before, "{}: no JSON to switch to", c.name);
            }
            do_switch(&mut l.app, "raw");
            assert_eq!(seen(&l).rows, lines, "{}: raw after {d}", c.name);
        }
    });
}

/// `D` puts the delimiter that was inferred first, and `P` too. Of raw lines
/// the most likely delimiter may stand above `raw`: few lines say little.
#[test]
fn the_inferred_delimiter_is_listed_first() {
    each(|c| {
        let mut l = open(&[], &[&c.lines]);
        let all = crate::layout::line_delimiters(&l.app, &[]);
        let percent = |d: &str| d.split_once('%').unwrap().0.parse::<u32>().unwrap();
        assert!(all.is_sorted_by(|a, b| percent(&a.1) >= percent(&b.1)), "{}: {all:?}", c.name);
        let current = all.iter().position(|o| o.1.ends_with("(current)")).expect("the one in use");
        assert!(current == 0 || c.delim == "raw" && current == 1, "{}: {all:?}", c.name);
        for _ in 0..3 {
            assert_eq!(crate::layout::line_delimiters(&l.app, &[]), all, "{}", c.name);
        }
        crate::actions::run(&mut l.app, "detect_log_format");
        let first = &l.app.select.as_ref().unwrap().options[0].0;
        let name = first.split_once("%  ").unwrap().1;
        assert!(name.starts_with(c.delim) || c.delim == "raw", "{}: P starts with {first}", c.name);
    });
}

/// The numbers in the `D` list, for one file of each kind.
#[test]
fn confidence_is_what_it_was() {
    let top = |name: &str| -> Vec<String> {
        let c = cases().into_iter().find(|c| c.name == name).unwrap();
        let l = open(&[], &[&c.lines]);
        crate::layout::line_delimiters(&l.app, &[]).into_iter().take(3).map(|(v, d)| format!("{v} {d}")).collect()
    };
    for (name, want) in [
        ("csv", [", 98%: 3 columns (current)", "raw 20%", "\\t 0%"]),
        ("two spaces", ["space+ 98%: 3 columns (current)", "space 90%: 3 columns", "raw 20%"]),
        ("json lines", ["json 98% (current)", "", ""]),
        ("prose", ["space 52%: 5 columns", "raw 50% (current)", ", 12%: 2 columns"]),
    ] {
        let got = top(name);
        for (g, w) in got.iter().zip(want).filter(|(_, w)| !w.is_empty()) {
            assert_eq!(g, w, "{name}: {got:?}");
        }
    }
}

#[test]
fn nothing_to_infer_from_is_raw() {
    for lines in [&[][..], &[""], &["", "  ", "\t"]] {
        assert!(matches!(infer_delimiter(lines), Delimiter::Raw), "{lines:?}");
    }
}
