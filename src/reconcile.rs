//! Reconciliation: what nless computes, checked against SQLite.
//!
//! A port of the Python test suite's test_reconcile.py.  Generated cells go
//! two ways: into an in-memory SQLite table, and into a CSV file nless
//! reads.  Every view (filter, expression, computed column, group, sort,
//! extract, aggregate) is built in nless and written again as a SQL query,
//! and the two must be equal: same rows, same order, same counts.  So must
//! the rows behind a group, the column totals, nless's own row accounting,
//! and batch mode's output.
//!
//! The cells are awkward on purpose: empty, differing only in case or
//! surrounding blanks, numbers to some tools and not others, quoted
//! delimiters and quotes, text in square brackets, non-ASCII text.
//!
//! The large run is ignored by default:
//!
//!     cargo test --release reconcile -- --ignored
//!     NLESS_RECONCILE_SEED=7 cargo test --release reconcile::seed -- --ignored

use crate::app::App;
use crate::golden::{SIZE, Term, fresh_config, key_event, settle};
use crossterm::event::Event as TermEvent;
use num_bigint::BigInt;
use num_rational::Ratio;
use num_traits::{Signed, ToPrimitive, Zero};
use rusqlite::Connection;
use rusqlite::functions::{Aggregate, Context, FunctionFlags};
use rusqlite::types::ValueRef;
use serde_json::{Value as J, json};
use std::cmp::Ordering;

/// `num_rational::BigRational` is of another num-bigint version.
type BigRational = Ratio<BigInt>;
type Table = (Vec<String>, Vec<Vec<String>>);

// ── generated data ──────────────────────────────────────────────────

const BASE: [&str; 7] = ["id", "dept", "region", "amount", "qty", "email", "note"];
/// Keys that differ only in case or in surrounding blanks, with the
/// delimiter in them, empty, or whose natural order is not their text order.
const DEPTS: &[&str] = &[
    "Ops", "ops", "OPS", " Ops", "Ops ", "Sales", "sales", "R&D", "", "Ops-2", "Ops-10", "a,b", "a", "a|a", "[Ops]", "Ops[1]",
];
const REGIONS: &[&str] = &["east", "west", "north", "East", "", "c", "b,c", "a|b", "b", "north west"];
/// Read as numbers by nless: plain decimals, with or without an exponent,
/// and digits in groups of three.
const NUMBERS: &[&str] = &[
    "007", "1e3", "+5", "5.", ".5", "-3", "-0.5", "0", "5", "5.0", "2E2", "1,200", "-12,345.67", "1,234,567",
];
const NOT_NUMBERS: &[&str] = &[
    "n/a", "0x10", "NaN", "inf", "-inf", "1_000", "$5", "5%", "-", "1,2", "12,34", "1200,000", "0,123", "1,200,",
];
const DOMAINS: &[&str] = &["example.com", "Example.com", "corp.example.org", "mail.test"];
const NOTES: &[&str] = &[
    "ok", "", "timeout after 30s", "Timeout", "a, b and c", "said \"no\"", "\"quoted\"", "it's fine", "[ERROR] disk full",
    "[error] retry", "arr[0]", "arr[1]", "[bold]not styling[/bold]", "closing [/b] tag", "status :100: done", "back\\slash",
    "trailing\\", "tab\there", "  padded  ", "naïve café", "日本語のテキスト", "semi;colon|pipe", "error: example failed",
];
const FILL: &[&str] = &["", "x", "y z", "1", "2.5", "[k]", "a,b"];

/// splitmix64
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn pick(&mut self, from: &[&str]) -> String {
        from[self.below(from.len() as u64) as usize].to_string()
    }
}

#[derive(Clone, Copy)]
struct Set {
    seed: u64,
    rows: usize,
    extra: usize,
    /// Open the groups with awkward keys too, not only the largest and smallest.
    awkward: bool,
}

fn generate(s: Set) -> Table {
    let mut r = Rng(s.seed);
    let names = BASE.iter().map(|c| c.to_string()).chain((0..s.extra).map(|i| format!("x{i}"))).collect();
    let rows = (1..=s.rows)
        .map(|i| {
            let amount = match r.below(100) {
                0..5 => String::new(),
                5..12 => r.pick(NOT_NUMBERS),
                12..22 => r.pick(NUMBERS),
                22..60 => (r.below(5051) as i64 - 50).to_string(),
                _ => {
                    let c = r.below(500_001);
                    format!("{}.{:02}", c / 100, c % 100)
                }
            };
            let qty = if r.below(20) == 0 { String::new() } else { r.below(21).to_string() };
            let email = match r.below(100) {
                0..5 => String::new(),
                5..8 => "not-an-email".into(),
                8..10 => format!("user{i}@"),
                10..12 => format!("a@b@{}", r.pick(DOMAINS)),
                _ => format!("user{}@{}", i % 37, r.pick(DOMAINS)),
            };
            let mut row = vec![i.to_string(), r.pick(DEPTS), r.pick(REGIONS), amount, qty, email, r.pick(NOTES)];
            row.extend((0..s.extra).map(|_| r.pick(FILL)));
            row
        })
        .collect();
    (names, rows)
}

fn csv_text((names, rows): &Table) -> String {
    let mut out = String::new();
    for row in std::iter::once(names).chain(rows) {
        for (i, c) in row.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            if c.contains([',', '"']) {
                out += &format!("\"{}\"", c.replace('"', "\"\""));
            } else {
                out += c;
            }
        }
        out.push('\n');
    }
    out
}

// ── the oracle ──────────────────────────────────────────────────────

/// nless's rule for "this cell is a number", written a second time: plain
/// decimal notation, or digits in groups of three.
fn is_number(cell: &str) -> bool {
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let body = cell.strip_prefix(['+', '-']).unwrap_or(cell);
    if cell.contains(',') {
        let (whole, rest) = body.split_once('.').unwrap_or((body, "0"));
        let mut groups = whole.split(',');
        let first = groups.next().unwrap();
        return digits(first)
            && first.len() <= 3
            && !first.starts_with('0')
            && groups.all(|g| g.len() == 3 && digits(g))
            && digits(rest);
    }
    let (mantissa, exp) = match body.split_once(['e', 'E']) {
        Some((m, e)) => (m, Some(e.strip_prefix(['+', '-']).unwrap_or(e))),
        None => (body, None),
    };
    let (a, b) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let all = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    exp.is_none_or(digits) && all(a) && all(b) && !(a.is_empty() && b.is_empty())
}

/// The exact value of a cell `is_number` accepts (or of SQL's `n/d`).
fn exact(text: &str) -> BigRational {
    if let Some((n, d)) = text.split_once('/') {
        return BigRational::new(n.parse().unwrap(), d.parse().unwrap());
    }
    let t = text.replace(',', "");
    let (m, e) = t.split_once(['e', 'E']).unwrap_or((&t, "0"));
    let (a, b) = m.split_once('.').unwrap_or((m, ""));
    let n: BigInt = format!("{a}{b}").parse().unwrap();
    let e = e.parse::<i32>().unwrap() - b.len() as i32;
    BigRational::from(n) * BigRational::from(BigInt::from(10)).pow(e)
}

/// A cell as nless shows it: trimmed, a tab shown as two blanks.
fn as_read(cell: &str) -> String {
    cell.replace('\t', "  ").trim().to_string()
}

/// Order of a text column: ignore case, compare digit runs as numbers.
fn natural(a: &str, b: &str) -> Ordering {
    // text and digit runs by turns, the first one text
    fn parts(s: &str) -> Vec<(bool, usize, String)> {
        let mut out = vec![(false, 0, String::new())];
        for c in s.to_lowercase().chars() {
            let d = c.is_ascii_digit();
            if out.last().unwrap().0 != d {
                out.push((d, 0, String::new()));
            }
            out.last_mut().unwrap().2.push(c);
        }
        if out.last().unwrap().0 {
            out.push((false, 0, String::new()));
        }
        for p in out.iter_mut().filter(|p| p.0) {
            p.2 = p.2.trim_start_matches('0').to_string();
            p.1 = p.2.len();
        }
        out
    }
    parts(a).cmp(&parts(b))
}

/// An aggregate over the cells that are numbers, in exact fractions, where
/// SQLite's own SUM and AVG are in binary floating point.  NULL for none.
struct Exact(fn(&[BigRational]) -> BigRational);

impl Aggregate<Vec<BigRational>, Option<String>> for Exact {
    fn init(&self, _: &mut Context<'_>) -> rusqlite::Result<Vec<BigRational>> {
        Ok(vec![])
    }
    fn step(&self, c: &mut Context<'_>, acc: &mut Vec<BigRational>) -> rusqlite::Result<()> {
        if let Some(s) = c.get::<Option<String>>(0)?.filter(|s| is_number(s)) {
            acc.push(exact(&s));
        }
        Ok(())
    }
    fn finalize(&self, _: &mut Context<'_>, acc: Option<Vec<BigRational>>) -> rusqlite::Result<Option<String>> {
        Ok(acc.filter(|a| !a.is_empty()).map(|a| {
            let r = (self.0)(&a);
            format!("{}/{}", r.numer(), r.denom())
        }))
    }
}

fn sum(v: &[BigRational]) -> BigRational {
    v.iter().fold(BigRational::zero(), |a, b| a + b)
}

fn oracle((names, rows): &Table) -> Connection {
    let c = Connection::open_in_memory().unwrap();
    let pure = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC;
    c.create_scalar_function("is_num", 1, pure, |x| Ok(is_number(x.get_raw(0).as_str().unwrap()))).unwrap();
    c.create_collation("by_text", natural).unwrap();
    c.create_aggregate_function("exact_sum", 1, pure, Exact(sum)).unwrap();
    c.create_aggregate_function("exact_avg", 1, pure, Exact(|v| sum(v) / BigRational::from(BigInt::from(v.len())))).unwrap();
    c.create_aggregate_function("exact_min", 1, pure, Exact(|v| v.iter().min().unwrap().clone())).unwrap();
    c.create_aggregate_function("exact_max", 1, pure, Exact(|v| v.iter().max().unwrap().clone())).unwrap();
    let cols: Vec<String> = names.iter().map(|n| format!("\"{n}\" TEXT")).collect();
    c.execute_batch(&format!("CREATE TABLE t ({}); BEGIN", cols.join(", "))).unwrap();
    {
        let mut ins = c.prepare(&format!("INSERT INTO t VALUES ({})", vec!["?"; names.len()].join(", "))).unwrap();
        for row in rows {
            ins.execute(rusqlite::params_from_iter(row.iter().map(|x| as_read(x)))).unwrap();
        }
    }
    c.execute_batch("COMMIT").unwrap();
    c
}

fn query(c: &Connection, sql: &str, params: &[String]) -> Table {
    let mut st = c.prepare(sql).unwrap_or_else(|e| panic!("{e}: {sql}"));
    let names: Vec<String> = st.column_names().iter().map(|s| s.to_string()).collect();
    let mut rows = st.query(rusqlite::params_from_iter(params)).unwrap();
    let mut out = vec![];
    while let Some(r) = rows.next().unwrap() {
        out.push(
            (0..names.len())
                .map(|i| match r.get_ref(i).unwrap() {
                    ValueRef::Null => String::new(),
                    ValueRef::Integer(n) => n.to_string(),
                    ValueRef::Real(f) => f.to_string(),
                    ValueRef::Text(t) => String::from_utf8(t.to_vec()).unwrap(),
                    ValueRef::Blob(_) => unreachable!(),
                })
                .collect(),
        );
    }
    (names, out)
}

/// SQL for the value of a cell `is_num` accepts.
fn num(c: &str) -> String {
    format!("CAST(REPLACE({c}, ',', '') AS REAL)")
}

/// SQL for a match of `text` in any case, as a filter on it gives.
fn has(c: &str, text: &str) -> String {
    format!("instr(lower({c}), '{text}') > 0")
}

/// Order of a number column: empty, then numbers by value, then text;
/// descending is that order reversed.  Ties stay in arrival order.
fn typed(c: &str, way: &str) -> String {
    format!(
        "CASE WHEN {c} = '' THEN 0 WHEN is_num({c}) THEN 1 ELSE 2 END {way}, CASE WHEN is_num({c}) THEN {} END {way}, \
         CASE WHEN NOT is_num({c}) THEN {c} END {way}, rowid",
        num(c)
    )
}

fn textual(c: &str, way: &str) -> String {
    format!("{c} COLLATE by_text {way}, rowid")
}

// ── the views ───────────────────────────────────────────────────────

/// How a column's cells are compared; as text unless said otherwise.
#[derive(Clone, Copy, PartialEq)]
enum As {
    Number,
    /// SQLite computes in binary floating point, nless in decimal.
    Approximate,
    /// A mean, which nless rounds to six or more decimal places.
    Rounded,
}

struct View {
    name: &'static str,
    spec: J,
    sql: String,
    loose: Vec<(&'static str, As)>,
}

/// Most rows first; groups of the same size in the order first seen.
const BY_COUNT: &str = "ORDER BY COUNT(*) DESC, MIN(rowid)";

fn any_example(columns: &[String]) -> String {
    columns.iter().map(|c| has(c, "example")).collect::<Vec<_>>().join(" OR ")
}

fn views(columns: &[String]) -> Vec<View> {
    use As::*;
    let every = columns.join(", ");
    let (amount, qty) = (num("amount"), num("qty"));
    let domain = "CASE WHEN instr(email, '@') > 0 AND length(email) > instr(email, '@') \
                  THEN substr(email, instr(email, '@') + 1) ELSE '' END";
    let double = "CASE WHEN is_num(qty) THEN CAST(CAST(qty AS INTEGER) * 2 + CAST(id AS INTEGER) AS TEXT) END";
    let fsum = format!("SUM(CASE WHEN is_num(amount) THEN {amount} END)");
    let favg = format!("AVG(CASE WHEN is_num(amount) THEN {amount} END)");
    let agg = |f: &str, c: &str| format!("exact_{f}({c}) AS \"{f}({c})\"");
    let mut out: Vec<View> = vec![];
    let mut add = |name, spec, sql, loose: &[(&'static str, As)]| out.push(View { name, spec, sql, loose: loose.to_vec() });

    let mut rows = |name, spec, tail: String| add(name, spec, format!("SELECT {every} FROM t {tail}"), &[]);
    rows("all rows", json!({}), "ORDER BY rowid".into());
    rows(
        "filter on a column",
        json!({"filters": [{"column": "dept", "pattern": "ops"}]}),
        format!("WHERE {} ORDER BY rowid", has("dept", "ops")),
    );
    rows(
        "filter anchored at both ends",
        json!({"filters": [{"column": "dept", "pattern": "^ops$"}]}),
        "WHERE lower(dept) = 'ops' ORDER BY rowid".into(),
    );
    rows(
        "filter on an empty cell",
        json!({"filters": [{"column": "region", "pattern": "^$"}]}),
        "WHERE region = '' ORDER BY rowid".into(),
    );
    rows(
        "filter on a bracket",
        json!({"filters": [{"column": "note", "pattern": r"^\[error\]"}]}),
        "WHERE lower(substr(note, 1, 7)) = '[error]' ORDER BY rowid".into(),
    );
    rows(
        "exclude filter",
        json!({"filters": [{"column": "region", "pattern": "east", "exclude": true}]}),
        format!("WHERE NOT {} ORDER BY rowid", has("region", "east")),
    );
    rows(
        "two filters",
        json!({"filters": [{"column": "dept", "pattern": "sales"}, {"column": "note", "pattern": "timeout", "exclude": true}]}),
        format!("WHERE {} AND NOT {} ORDER BY rowid", has("dept", "sales"), has("note", "timeout")),
    );
    rows(
        "filter on any column",
        json!({"filters": [{"pattern": "example"}]}),
        format!("WHERE {} ORDER BY rowid", any_example(columns)),
    );
    rows(
        "where: number comparison",
        json!({"where": "amount > 100"}),
        format!("WHERE is_num(amount) AND {amount} > 100 ORDER BY rowid"),
    );
    rows(
        "where: and",
        json!({"where": "amount >= 5 && qty < 3"}),
        format!("WHERE is_num(amount) AND {amount} >= 5 AND is_num(qty) AND {qty} < 3 ORDER BY rowid"),
    );
    rows(
        "where: or keeps a row when one side is true",
        json!({"where": "amount > 6 || dept == \"Ops\""}),
        format!("WHERE (is_num(amount) AND {amount} > 6) OR dept = 'Ops' ORDER BY rowid"),
    );
    rows(
        "where: not leaves out rows it cannot decide",
        json!({"where": "!(amount > 6)"}),
        format!("WHERE is_num(amount) AND NOT {amount} > 6 ORDER BY rowid"),
    );
    rows(
        "where: text is compared exactly",
        json!({"where": "dept != \"ops\" && region == \"East\""}),
        "WHERE dept <> 'ops' AND region = 'East' ORDER BY rowid".into(),
    );
    rows(
        "where: text functions",
        json!({"where": "contains(lower(note), \"error\")"}),
        format!("WHERE {} ORDER BY rowid", has("note", "error")),
    );
    rows("sort by a number column", json!({"sort": "amount"}), format!("ORDER BY {}", typed("amount", "ASC")));
    rows(
        "sort by a number column, descending",
        json!({"sort": "amount", "sort_desc": true}),
        format!("ORDER BY {}", typed("amount", "DESC")),
    );
    rows("sort by a number column with empty cells", json!({"sort": "qty"}), format!("ORDER BY {}", typed("qty", "ASC")));
    rows("sort by a text column", json!({"sort": "dept"}), format!("ORDER BY {}", textual("dept", "ASC")));
    rows(
        "sort by a text column, descending",
        json!({"sort": "note", "sort_desc": true}),
        format!("ORDER BY {}", textual("note", "DESC")),
    );
    rows(
        "filter, then sort",
        json!({"filters": [{"column": "dept", "pattern": "ops"}], "sort": "amount"}),
        format!("WHERE {} ORDER BY {}", has("dept", "ops"), typed("amount", "ASC")),
    );
    let _ = rows;

    add(
        "computed column: whole numbers",
        json!({"compute": [{"name": "double", "expr": "qty * 2 + id"}]}),
        format!(
            "SELECT {every}, CASE WHEN is_num(qty) THEN CAST(qty AS INTEGER) * 2 + CAST(id AS INTEGER) END AS double FROM t ORDER BY rowid"
        ),
        &[("double", Number)],
    );
    add(
        "computed column: decimals",
        json!({"compute": [{"name": "total", "expr": "amount * qty"}]}),
        format!("SELECT {every}, CASE WHEN is_num(amount) AND is_num(qty) THEN {amount} * {qty} END AS total FROM t ORDER BY rowid"),
        &[("total", Approximate)],
    );
    add(
        "computed column: division by zero is empty",
        json!({"compute": [{"name": "each", "expr": "amount / qty"}]}),
        format!("SELECT {every}, CASE WHEN is_num(amount) AND is_num(qty) THEN {amount} / {qty} END AS each FROM t ORDER BY rowid"),
        &[("each", Approximate)],
    );
    add(
        "computed column, then filtered on",
        json!({"compute": [{"name": "total", "expr": "amount * qty"}], "where": "total > 1000"}),
        format!(
            "SELECT {every}, {amount} * {qty} AS total FROM t WHERE is_num(amount) AND is_num(qty) AND {amount} * {qty} > 1000 ORDER BY rowid"
        ),
        &[("total", Approximate)],
    );
    add("chosen columns, in the file's order", json!({"columns": ["id", "note", "dept"]}), "SELECT id, dept, note FROM t ORDER BY rowid".into(), &[]);

    for (name, key) in [
        ("group", "dept"),
        ("group on a column with empty cells", "region"),
        ("group on a free-text column", "note"),
        ("group on a number column", "amount"),
    ] {
        add(name, json!({"unique": [key]}), format!("SELECT COUNT(*) AS count, {key} FROM t GROUP BY {key} {BY_COUNT}"), &[]);
    }
    add(
        "group on two columns",
        json!({"unique": ["dept", "region"]}),
        format!("SELECT COUNT(*) AS count, dept, region FROM t GROUP BY dept, region {BY_COUNT}"),
        &[],
    );
    add(
        "filter, then group",
        json!({"filters": [{"column": "region", "pattern": "west"}], "unique": ["dept"]}),
        format!("SELECT COUNT(*) AS count, dept FROM t WHERE {} GROUP BY dept {BY_COUNT}", has("region", "west")),
        &[],
    );
    add(
        "where, then group",
        json!({"where": "amount > 100", "unique": ["region"]}),
        format!("SELECT COUNT(*) AS count, region FROM t WHERE is_num(amount) AND {amount} > 100 GROUP BY region {BY_COUNT}"),
        &[],
    );
    add(
        "group, sorted by key",
        json!({"unique": ["dept"], "sort": "dept"}),
        "SELECT COUNT(*) AS count, dept FROM t GROUP BY dept ORDER BY dept COLLATE by_text, MIN(rowid)".into(),
        &[],
    );
    let extract = json!([{"column": "email", "pattern": "[^@]*@(?P<domain>.+)"}]);
    add(
        "extract, then group",
        json!({"extract": extract, "unique": ["domain"]}),
        format!("SELECT COUNT(*) AS count, {domain} AS domain FROM t GROUP BY {domain} {BY_COUNT}"),
        &[],
    );
    add(
        "group with a sum",
        json!({"unique": ["dept"], "aggregates": ["sum(amount)"]}),
        format!("SELECT COUNT(*) AS count, dept, {} FROM t GROUP BY dept {BY_COUNT}", agg("sum", "amount")),
        &[("sum(amount)", Number)],
    );
    add(
        "group with every aggregate",
        json!({"unique": ["region"], "aggregates":
            ["sum(amount)", "avg(amount)", "min(amount)", "max(amount)", "distinct(note)", "sum(qty)", "avg(qty)"]}),
        format!(
            "SELECT COUNT(*) AS count, region, {}, {}, {}, {}, COUNT(DISTINCT note) AS \"distinct(note)\", {}, {} FROM t GROUP BY region {BY_COUNT}",
            agg("sum", "amount"),
            agg("avg", "amount"),
            agg("min", "amount"),
            agg("max", "amount"),
            agg("sum", "qty"),
            agg("avg", "qty")
        ),
        &[
            ("sum(amount)", Number),
            ("min(amount)", Number),
            ("max(amount)", Number),
            ("sum(qty)", Number),
            ("avg(amount)", Rounded),
            ("avg(qty)", Rounded),
        ],
    );
    add(
        "group on two columns with aggregates",
        json!({"unique": ["dept", "region"], "aggregates": ["sum(amount)", "avg(qty)", "distinct(email)"]}),
        format!(
            "SELECT COUNT(*) AS count, dept, region, {}, {}, COUNT(DISTINCT email) AS \"distinct(email)\" FROM t GROUP BY dept, region {BY_COUNT}",
            agg("sum", "amount"),
            agg("avg", "qty")
        ),
        &[("sum(amount)", Number), ("avg(qty)", Rounded)],
    );
    add(
        "filter, then group with aggregates",
        json!({"filters": [{"column": "region", "pattern": "west"}], "unique": ["dept"],
               "aggregates": ["sum(amount)", "max(qty)", "distinct(region)"]}),
        format!(
            "SELECT COUNT(*) AS count, dept, {}, {}, COUNT(DISTINCT region) AS \"distinct(region)\" FROM t WHERE {} GROUP BY dept {BY_COUNT}",
            agg("sum", "amount"),
            agg("max", "qty"),
            has("region", "west")
        ),
        &[("sum(amount)", Number), ("max(qty)", Number)],
    );
    add(
        "group, sorted by a sum, largest first",
        json!({"unique": ["dept", "region"], "aggregates": ["sum(amount)"], "sort": "sum(amount)", "sort_desc": true}),
        format!(
            "SELECT COUNT(*) AS count, dept, region, {} FROM t GROUP BY dept, region ORDER BY {fsum} IS NULL, {fsum} DESC, MIN(rowid)",
            agg("sum", "amount")
        ),
        &[("sum(amount)", Number)],
    );
    add(
        "group, sorted by an average",
        json!({"unique": ["dept", "region"], "aggregates": ["avg(amount)"], "sort": "avg(amount)"}),
        format!(
            "SELECT COUNT(*) AS count, dept, region, {} FROM t GROUP BY dept, region ORDER BY {favg} IS NOT NULL, {favg}, MIN(rowid)",
            agg("avg", "amount")
        ),
        &[("avg(amount)", Rounded)],
    );
    add(
        "group with the sum of a computed column",
        json!({"compute": [{"name": "double", "expr": "qty * 2 + id"}], "unique": ["dept"], "aggregates": ["sum(double)", "min(double)"]}),
        format!(
            "SELECT COUNT(*) AS count, dept, exact_sum({double}) AS \"sum(double)\", exact_min({double}) AS \"min(double)\" FROM t GROUP BY dept {BY_COUNT}"
        ),
        &[("sum(double)", Number), ("min(double)", Number)],
    );
    add(
        "extract, then group with aggregates",
        json!({"extract": extract, "unique": ["domain"], "aggregates": ["distinct(dept)", "sum(qty)"]}),
        format!(
            "SELECT COUNT(*) AS count, {domain} AS domain, COUNT(DISTINCT dept) AS \"distinct(dept)\", {} FROM t GROUP BY {domain} {BY_COUNT}",
            agg("sum", "qty")
        ),
        &[("sum(qty)", Number)],
    );
    out
}

/// Grouped views whose groups are opened, and the columns they group on.
const DRILLED: [(&str, &[&str]); 3] =
    [("group", &["dept"]), ("group on two columns", &["dept", "region"]), ("group with a sum", &["dept"])];

/// Groups opened besides the two largest and the smallest: keys that are
/// part of another, differ from another only in case, are empty, or have
/// the delimiter or a bracket in them.
const OPENED: &[&[&str]] = &[
    &[""], &["Ops"], &["ops"], &["a"], &["a,b"], &["[Ops]"], &["Ops-2"], &["a,b", "c"], &["a", "b,c"], &["a|a", "b"],
    &["a", "a|b"], &["", ""], &["Ops", "east"], &["ops", "East"], &["[Ops]", ""],
];

// ── comparing ───────────────────────────────────────────────────────

fn same(got: &str, want: &str, how: As) -> bool {
    if got.is_empty() || want.is_empty() {
        return got == want;
    }
    match how {
        As::Number => exact(got) == exact(want),
        As::Rounded => (exact(got) - exact(want)).abs() <= BigRational::new(1.into(), 2_000_000.into()),
        As::Approximate => {
            let (g, w): (f64, f64) = (got.parse().unwrap(), want.parse().unwrap());
            (g - w).abs() <= (1e-12 * g.abs().max(w.abs())).max(1e-12)
        }
    }
}

fn compare(got: &Table, want: &Table, loose: &[(&str, As)]) -> Result<(), String> {
    if got.0 != want.0 {
        return Err(format!("columns: nless {:?}, sqlite {:?}", got.0, want.0));
    }
    for (n, (g, w)) in got.1.iter().zip(&want.1).enumerate() {
        for (i, c) in got.0.iter().enumerate() {
            let ok = match loose.iter().find(|l| l.0 == c) {
                Some((_, how)) => same(&g[i], &w[i], *how),
                None => g[i] == w[i],
            };
            if !ok {
                return Err(format!("row {n}, {c}: nless {:?}, sqlite {:?}\n    nless {g:?}\n    sqlite {w:?}", g[i], w[i]));
            }
        }
    }
    if got.1.len() != want.1.len() {
        return Err(format!("nless has {} rows, sqlite {}", got.1.len(), want.1.len()));
    }
    Ok(())
}

/// `Count: 3 | Sum: 1,200 | (2 skipped)`: one figure, commas taken out.
fn figure(summary: &str, label: &str) -> Option<String> {
    summary.split(" | ").find_map(|p| Some(p.strip_prefix(label)?.strip_prefix(": ")?.replace(',', "")))
}

fn check_totals(summary: &str, c: &Connection, column: &str, filtered: bool) -> Result<(), String> {
    let tail = if filtered { format!("WHERE {}", has("dept", "ops")) } else { String::new() };
    let (_, rows) = query(
        c,
        &format!(
            "SELECT COUNT(*), COUNT(DISTINCT {column}), COALESCE(SUM(is_num({column})), 0), exact_sum({column}), \
             exact_min({column}), exact_max({column}), exact_avg({column}) FROM t {tail}"
        ),
        &[],
    );
    let w = &rows[0];
    let wrong = |what: &str| Err(format!("{what}: nless {summary:?}, sqlite {w:?}"));
    let fig = |l: &str| figure(summary, l);
    if fig("Count").as_ref() != Some(&w[0]) || fig("Distinct").as_ref() != Some(&w[1]) {
        return wrong("count or distinct");
    }
    let (count, numeric): (usize, usize) = (w[0].parse().unwrap(), w[2].parse().unwrap());
    if numeric == 0 {
        return if fig("Sum").is_none() { Ok(()) } else { wrong("a sum of no numbers") };
    }
    let skipped = summary
        .split(" | ")
        .find(|p| !p.contains(": "))
        .map_or(0, |p| p.trim_matches(['(', ')']).split(' ').next().unwrap().replace(',', "").parse().unwrap());
    if skipped != count - numeric {
        return wrong("skipped");
    }
    for (label, i) in [("Sum", 3), ("Min", 4), ("Max", 5)] {
        if fig(label).is_none_or(|f| exact(&f) != exact(&w[i])) {
            return wrong(label);
        }
    }
    let Some(mean) = fig("Avg") else { return wrong("no average") };
    let ok = match mean.strip_prefix('≈') {
        Some(m) => {
            let places = m.split_once('.').map_or(0, |p| p.1.len());
            (exact(m) - exact(&w[6])).abs() <= BigRational::from(BigInt::from(10)).pow(-(places as i32))
        }
        None => exact(&mean) == exact(&w[6]),
    };
    if ok { Ok(()) } else { wrong("Avg") }
}

// ── running nless ───────────────────────────────────────────────────

pub fn options(args: &[&str]) -> crate::cli::Options {
    use clap::Parser;
    let argv = std::iter::once("nless").chain(args.iter().copied());
    crate::cli::validate(crate::cli::Args::parse_from(argv)).map_err(|e| e.0).unwrap()
}

fn shown(app: &App, ti: usize) -> Table {
    app.view_rows(&app.groups[0].tabs[ti])
}

/// Open some groups of the grouped view in tab `ti`, as Enter on the
/// group's row does, and compare each with the rows SQLite finds for it.
fn drill(app: &mut App, term: &mut Term, ti: usize, keys: &[&str], c: &Connection, columns: &[String], awkward: bool) -> Result<usize, String> {
    let (_, groups) = shown(app, ti);
    let mut opened = 0;
    for (i, g) in groups.iter().enumerate() {
        let key = &g[1..=keys.len()];
        let ends = i < 2 || i + 1 == groups.len();
        if !ends && !(awkward && OPENED.iter().any(|o| *o == key)) {
            continue;
        }
        let before = app.groups[0].tabs.len();
        app.groups[0].cur = ti;
        let t = &mut app.groups[0].tabs[ti];
        (t.row, t.col) = (i, 0);
        app.on_event(TermEvent::Key(key_event("enter")));
        settle(app, term);
        if app.groups[0].tabs.len() != before + 1 {
            return Err(format!("group {key:?}: no tab opened"));
        }
        let at = app.groups[0].cur;
        let (names, rows) = shown(app, at);
        // the opened view shows its key columns first: back to the file's order
        let order: Vec<usize> = columns.iter().map(|c| names.iter().position(|n| n == c).unwrap()).collect();
        let rows: Vec<Vec<String>> = rows.iter().map(|r| order.iter().map(|&j| r[j].clone()).collect()).collect();
        let cond: Vec<String> = keys.iter().map(|k| format!("{k} = ?")).collect();
        let sql = format!("SELECT {} FROM t WHERE {} ORDER BY rowid", columns.join(", "), cond.join(" AND "));
        let n = rows.len();
        compare(&(columns.to_vec(), rows), &query(c, &sql, key), &[]).map_err(|e| format!("group {key:?}: {e}"))?;
        if n.to_string() != g[0] {
            return Err(format!("group {key:?} counts {} rows and opens {n}", g[0]));
        }
        app.close_tab();
        settle(app, term);
        opened += 1;
    }
    Ok(opened)
}

fn check(set: Set) {
    let table = generate(set);
    let c = oracle(&table);
    let columns = table.0.clone();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.csv");
    std::fs::write(&path, csv_text(&table)).unwrap();
    let path = path.to_str().unwrap();
    let mut failed: Vec<String> = vec![];
    let mut note = |what: &str, r: Result<(), String>| {
        if let Err(e) = r {
            failed.push(format!("{what}: {e}"));
        }
    };

    let _home = fresh_config();
    let mut app = App::new(options(&[path]), false);
    app.size = SIZE;
    let mut term = ratatui::Terminal::new(ratatui::backend::TestBackend::new(SIZE.0, SIZE.1)).unwrap();
    app.open_initial();
    settle(&mut app, &mut term);
    assert!(app.streams[0].done, "still loading");

    for v in views(&columns) {
        let spec = crate::control::parse_view_spec(&v.spec).unwrap_or_else(|e| panic!("{}: {e}", v.name));
        let (ti, warnings) = match app.create_view_from_spec((0, 0), 0, &spec, v.name, true) {
            Ok(r) => r,
            Err(e) => {
                note(v.name, Err(e));
                continue;
            }
        };
        settle(&mut app, &mut term);
        if !warnings.is_empty() {
            note(v.name, Err(format!("warnings: {warnings:?}")));
        }
        let want = query(&c, &v.sql, &[]);
        note(v.name, compare(&shown(&app, ti), &want, &v.loose));

        // nless's account of the view agrees with SQLite, not only with nless
        let a = crate::stats::account_tab(&app, &app.groups[0].tabs[ti]).unwrap();
        let sums: i64 = want.1.iter().map(|r| r[0].parse::<i64>().unwrap_or(0)).sum();
        let ok = a["reconciles"] == json!(true)
            && a["source"]["lines"] == json!(set.rows + 1)
            && a["expected"]["rows"] == json!(want.1.len())
            && a["expected"].get("sum_of_counts").is_none_or(|s| *s == json!(sums));
        note(v.name, if ok { Ok(()) } else { Err(format!("accounting: {a}")) });

        if let "all rows" | "filter on a column" = v.name {
            for column in ["amount", "qty", "id", "dept"] {
                let t = &app.groups[0].tabs[ti];
                let b = t.buf.as_ref().unwrap();
                let s = crate::stats::column_aggregations(b, app.data_of(t), b.col_index(column).unwrap()).unwrap();
                note(&format!("{}, totals of {column}", v.name), check_totals(&s, &c, column, v.name != "all rows"));
            }
        }
        if let Some((_, keys)) = DRILLED.iter().find(|d| d.0 == v.name) {
            let r = drill(&mut app, &mut term, ti, keys, &c, &columns, set.awkward);
            note(v.name, r.and_then(|n| if n >= 3 { Ok(()) } else { Err(format!("only {n} groups opened")) }));
        }
        app.groups[0].cur = ti;
        app.close_tab();
        assert_eq!(app.groups[0].tabs.len(), 1);
    }

    // Batch mode: the command line, and the SQL for it.  A unique key here
    // keeps each group's first row, with no count.
    let first = |k: &str| format!("WHERE rowid IN (SELECT MIN(rowid) FROM t GROUP BY {k}) ORDER BY rowid");
    for (args, tail) in [
        (&[][..], "ORDER BY rowid".to_string()),
        (&["-f", "dept=ops"], format!("WHERE {} ORDER BY rowid", has("dept", "ops"))),
        (&["-f", "any=example"], format!("WHERE {} ORDER BY rowid", any_example(&columns))),
        (&["-x", "region=east"], format!("WHERE NOT {} ORDER BY rowid", has("region", "east"))),
        (&["-s", "amount=asc"], format!("ORDER BY {}", typed("amount", "ASC"))),
        (&["-s", "amount=desc"], format!("ORDER BY {}", typed("amount", "DESC"))),
        (&["-s", "dept=asc"], format!("ORDER BY {}", textual("dept", "ASC"))),
        (&["-f", "dept=ops", "-s", "qty=desc"], format!("WHERE {} ORDER BY {}", has("dept", "ops"), typed("qty", "DESC"))),
        (&["-u", "dept"], first("dept")),
        (&["-u", "dept", "-u", "region"], first("dept, region")),
    ] {
        let mut argv = vec!["--no-tui", "-o", "json"];
        argv.extend_from_slice(args);
        argv.push(path);
        let o = options(&argv);
        let mut out = vec![];
        crate::batch::run_inner(&o, &crate::batch::read_lines(&o).unwrap(), &mut out).map_err(|e| e.0).unwrap();
        let got = json_rows(&columns, std::str::from_utf8(&out).unwrap());
        let want = query(&c, &format!("SELECT {} FROM t {tail}", columns.join(", ")), &[]);
        note(&format!("batch {args:?}"), got.and_then(|g| compare(&g, &want, &[])));
    }
    assert!(failed.is_empty(), "seed {}, {} rows: {} differ\n  {}", set.seed, set.rows, failed.len(), failed.join("\n  "));
}

/// Batch mode's JSON, one object to a line, as rows.
fn json_rows(columns: &[String], text: &str) -> Result<Table, String> {
    let mut rows = vec![];
    for line in text.lines() {
        let o: serde_json::Map<String, J> = serde_json::from_str(line).map_err(|e| format!("{e}: {line}"))?;
        if !o.keys().eq(columns) {
            return Err(format!("keys {:?}", o.keys().collect::<Vec<_>>()));
        }
        rows.push(o.values().map(|v| v.as_str().map_or_else(|| v.to_string(), str::to_string)).collect());
    }
    Ok((columns.to_vec(), rows))
}

#[test]
fn mixed() {
    check(Set { seed: 1, rows: 400, extra: 0, awkward: true });
}

#[test]
fn wide() {
    check(Set { seed: 3, rows: 120, extra: 80, awkward: false });
}

#[test]
fn long() {
    check(Set { seed: 4, rows: 6000, extra: 0, awkward: false });
}

#[test]
#[ignore = "large: cargo test --release reconcile -- --ignored"]
fn large() {
    std::thread::scope(|s| {
        for (seed, rows, extra) in [(2, 400, 0), (5, 2_500, 0), (11, 100_000, 0), (12, 100_000, 0), (14, 2_000, 400)] {
            s.spawn(move || check(Set { seed, rows, extra, awkward: rows <= 2_500 && extra == 0 }));
        }
    });
}

/// Data nobody has looked at yet: the seed in NLESS_RECONCILE_SEED, or one
/// from the clock.  A failure names it.
#[test]
#[ignore = "a new seed every run"]
fn seed() {
    let clock = || std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos().to_u64().unwrap();
    let seed = std::env::var("NLESS_RECONCILE_SEED").ok().map_or_else(clock, |s| s.parse().unwrap());
    eprintln!("NLESS_RECONCILE_SEED={seed}");
    check(Set { seed, rows: 20_000, extra: 0, awkward: true });
}

/// The oracle itself, on the cells the rules are about.
#[test]
fn oracle_rules() {
    for n in NUMBERS {
        assert!(is_number(n), "{n}");
        let r = exact(n);
        // both parts are exact in a float, so the quotient is the nearest one
        assert_eq!(r.numer().to_f64().unwrap() / r.denom().to_f64().unwrap(), n.replace(',', "").parse::<f64>().unwrap(), "{n}");
    }
    for n in NOT_NUMBERS.iter().chain(&["", "+", ".", "e3", "1e", "--5", "1 2"]) {
        assert!(!is_number(n), "{n}");
    }
    assert_eq!(natural("Ops-2", "ops-10"), Ordering::Less);
    assert_eq!(natural("Ops", "ops"), Ordering::Equal);
    assert_eq!(natural("a", "a1"), Ordering::Less);
}

/// Cells with padding, quotes, tabs, line ends and lines that do not fit:
/// the TUI and batch output must read them alike and leave out the same.
#[test]
fn cell_reading() {
    const FILLER: usize = 30;
    let mut text = String::from("\u{feff}label,value,other\n");
    for i in 0..FILLER {
        text += &format!("filler{i},x,y\n");
    }
    text += "trim,  padded  ,\" in quotes \"\n";
    text += "tab,\"x\ty\",\tz\n";
    text += "quotes,\"he said \"\"hi\"\"\",\"a,b\"\n";
    text += "empty,\"\",\n";
    text += "crlf,1,2\r\n";
    text += "short,1\nlong,1,2,3\n";
    text += "\"line one\nline two\",z,w\n";
    text += "\"open,1,2\n";
    text += "\n   \n,,\nlast,1,2";

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reading.csv");
    std::fs::write(&path, &text).unwrap();
    let path = path.to_str().unwrap();

    let _home = fresh_config();
    let mut app = App::new(options(&[path]), false);
    app.size = SIZE;
    let mut term = ratatui::Terminal::new(ratatui::backend::TestBackend::new(SIZE.0, SIZE.1)).unwrap();
    app.open_initial();
    settle(&mut app, &mut term);
    let (columns, rows) = shown(&app, 0);
    assert_eq!(columns, ["label", "value", "other"]);
    assert_eq!(rows.len(), FILLER + 8);
    for want in [
        ["trim", "padded", "in quotes"],
        ["tab", "x  y", "z"],
        ["quotes", "he said \"hi\"", "a,b"],
        ["empty", "", ""],
        ["crlf", "1", "2"],
        ["line two\"", "z", "w"],
        ["", "", ""],
        ["last", "1", "2"],
    ] {
        assert!(rows.iter().any(|r| *r == want), "{want:?} in {:?}", &rows[FILLER..]);
    }
    let odd = ["short", "long", "open", "\"open", "line one"];
    assert!(!rows.iter().any(|r| odd.iter().any(|o| r[0].starts_with(o))), "{:?}", &rows[FILLER..]);

    let acc = crate::stats::account_tab(&app, &app.groups[0].tabs[0]).unwrap();
    assert_eq!(acc["reconciles"], serde_json::json!(true), "{acc}");
    let parse = acc["steps"].as_array().unwrap().iter().find(|s| s["step"] == "parse").unwrap();
    assert_eq!(parse["blank"], 2, "{parse}");
    assert_eq!(parse["dropped"].as_i64().unwrap() - 2, 4, "{parse}");

    let o = options(&["--no-tui", "-o", "json", path]);
    let mut out = vec![];
    crate::batch::run_inner(&o, &crate::batch::read_lines(&o).unwrap(), &mut out).map_err(|e| e.0).unwrap();
    assert_eq!(json_rows(&columns, std::str::from_utf8(&out).unwrap()).unwrap(), (columns, rows));
}
