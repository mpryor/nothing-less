//! Batch goldens: each case in tests/golden/batch.cases runs
//! `nless --no-tui ARGS < FILE` and compares stdout, the last stderr line
//! and the exit code with tests/golden/expected/batch/NAME.txt, which
//! scripts/gen_golden.py wrote from the Python original.  Cases listed in
//! tests/golden/divergences.txt hold reviewed Rust output instead; rewrite
//! them with `NLESS_GOLDEN_BLESS=name,name`.

use std::path::Path;
use std::process::{Command, Stdio};

fn shlex(s: &str) -> Vec<String> {
    let mut out = vec![];
    let mut cur = String::new();
    let mut have = false;
    let mut it = s.chars().peekable();
    while let Some(c) = it.next() {
        match c {
            '\'' => {
                have = true;
                for c in it.by_ref() {
                    if c == '\'' {
                        break;
                    }
                    cur.push(c);
                }
            }
            '"' => {
                have = true;
                while let Some(c) = it.next() {
                    match c {
                        '"' => break,
                        '\\' if matches!(it.peek(), Some('"' | '\\')) => cur.push(it.next().unwrap()),
                        c => cur.push(c),
                    }
                }
            }
            '\\' => {
                have = true;
                if let Some(c) = it.next() {
                    cur.push(c);
                }
            }
            c if c.is_whitespace() => {
                if have {
                    out.push(std::mem::take(&mut cur));
                    have = false;
                }
            }
            c => {
                have = true;
                cur.push(c);
            }
        }
    }
    if have {
        out.push(cur);
    }
    out
}

/// Python's last stderr line that is not part of a traceback.
fn last_error_line(err: &str) -> &str {
    err.lines().filter(|l| !l.is_empty() && !l.starts_with(' ') && !l.starts_with("Traceback")).last().unwrap_or("")
}

#[test]
fn batch_goldens() {
    let g = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden");
    let inputs = g.join("inputs");
    let div: Vec<String> = std::fs::read_to_string(g.join("divergences.txt"))
        .unwrap_or_default()
        .lines()
        .filter(|l| !l.trim().is_empty() && !l.starts_with('#'))
        .map(|l| l.split(':').next().unwrap().trim().to_string())
        .collect();
    let bless: Vec<String> = std::env::var("NLESS_GOLDEN_BLESS").map(|v| v.split(',').map(str::to_string).collect()).unwrap_or_default();
    let text = std::fs::read_to_string(g.join("batch.cases")).unwrap();
    let mut failed = vec![];
    let mut n = 0;
    for line in text.lines().map(str::trim).filter(|l| !l.is_empty() && !l.starts_with('#')) {
        let (name, rest) = line.split_once(':').unwrap();
        let name = name.trim();
        let args = shlex(rest);
        n += 1;
        let home = tempfile::tempdir().unwrap();
        let cfg = home.path().join(".config/nless");
        std::fs::create_dir_all(&cfg).unwrap();
        std::fs::copy(g.join("config.json"), cfg.join("config.json")).unwrap();
        let stdin = if args[0] == "-" { Stdio::null() } else { Stdio::from(std::fs::File::open(inputs.join(&args[0])).unwrap()) };
        let o = Command::new(env!("CARGO_BIN_EXE_nless"))
            .arg("--no-tui")
            .args(&args[1..])
            .current_dir(&inputs)
            .env("HOME", home.path())
            .env("TZ", "UTC")
            .stdin(stdin)
            .output()
            .unwrap();
        let got = format!(
            "{}--- stderr: {}\n--- exit: {}\n",
            String::from_utf8_lossy(&o.stdout),
            last_error_line(&String::from_utf8_lossy(&o.stderr)),
            o.status.code().unwrap_or(-1)
        );
        let path = g.join("expected/batch").join(format!("{name}.txt"));
        if bless.iter().any(|b| b == name || b == "all") {
            assert!(div.iter().any(|d| d == name), "{name}: bless only a case listed in divergences.txt");
            std::fs::write(&path, &got).unwrap();
            continue;
        }
        if got != std::fs::read_to_string(&path).unwrap_or_default() {
            let out = std::env::temp_dir().join(format!("nless-golden-batch-{name}.txt"));
            std::fs::write(&out, &got).unwrap();
            failed.push(format!("{name}  (got {})", out.display()));
        }
    }
    assert!(failed.is_empty(), "{} of {n} batch goldens differ:\n  {}", failed.len(), failed.join("\n  "));
}
