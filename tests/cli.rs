//! The binary's exit codes and messages for arguments it refuses.

use std::process::{Command, Stdio};

fn run(args: &[&str]) -> (i32, String, String) {
    let home = tempfile::tempdir().unwrap();
    let o = Command::new(env!("CARGO_BIN_EXE_nless"))
        .args(args)
        .env("HOME", home.path())
        .stdin(Stdio::null())
        .output()
        .unwrap();
    let text = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
    (o.status.code().expect("an exit code"), text(&o.stdout), text(&o.stderr))
}

#[test]
fn files_that_cannot_be_read() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing.txt");
    for (path, why) in [(missing.as_path(), "No such file or directory"), (dir.path(), "Is a directory")] {
        for mode in [&[][..], &["--no-tui"][..]] {
            let (code, _, err) = run(&[mode, &[path.to_str().unwrap()]].concat());
            assert_eq!(code, 1, "{mode:?} {path:?}: {err}");
            assert!(err.contains(why), "{err}");
        }
    }
}

#[test]
fn arguments_that_do_not_parse() {
    for args in [
        ["-f", "bad-filter-no-equals"],
        ["-x", "bad-filter-no-equals"],
        ["-s", "bad_format"],
        ["-F", "no-arrow-here"],
        ["-o", "xml"],
    ] {
        let (code, out, err) = run(&args);
        assert!(code != 0 && !(out + &err).is_empty(), "{args:?}: {code}");
    }
}

/// Batch mode says how many lines it left out, and where the first was.
#[test]
fn lines_left_out_are_counted() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.csv");
    std::fs::write(&path, "a,b,c\n1,2,3\nshort,1\nlong,1,2,3\n\n4,5,6\n").unwrap();
    let (code, out, err) = run(&["--no-tui", "-d", ",", path.to_str().unwrap()]);
    assert_eq!((code, out.as_str()), (0, "a,b,c\r\n1,2,3\r\n4,5,6\r\n"));
    assert_eq!(err, "nless: 2 lines left out: not 3 columns like the header (first: line 3)\n");
}
