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

/// Of several tables in one output batch mode writes the first, says where
/// it ends, and writes another when asked for it by number.
#[test]
fn one_table_of_several() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("all.txt");
    let text = "\
NAME                       READY   STATUS    RESTARTS   AGE
pod/web-7d4b9c6f5-abcde    1/1     Running   0          2d
pod/cache-0                1/1     Running   0          5m

NAME                 TYPE        CLUSTER-IP     EXTERNAL-IP   PORT(S)   AGE
service/kubernetes   ClusterIP   10.43.0.1      <none>        443/TCP   30d

NAME                  READY   UP-TO-DATE   AVAILABLE   AGE
deployment.apps/web   2/2     2            2           2d
";
    std::fs::write(&path, text).unwrap();
    let path = path.to_str().unwrap();

    let (code, out, err) = run(&["--no-tui", path]);
    assert_eq!((code, out.as_str()), (0, "NAME,READY,STATUS,RESTARTS,AGE\r\npod/web-7d4b9c6f5-abcde,1/1,Running,0,2d\r\npod/cache-0,1/1,Running,0,5m\r\n"));
    assert_eq!(err, "nless: the table ends at line 3: the 4 lines under it are another table, left out (--table 2 reads it)\n");

    let (code, out, err) = run(&["--no-tui", "--table", "2", path]);
    assert_eq!((code, out.as_str()), (0, "NAME,TYPE,CLUSTER-IP,EXTERNAL-IP,PORT(S),AGE\r\nservice/kubernetes,ClusterIP,10.43.0.1,<none>,443/TCP,30d\r\n"));
    assert_eq!(err, "nless: the table ends at line 6: the 2 lines under it are another table, left out (--table 3 reads it)\n");

    let (code, out, err) = run(&["--no-tui", "--table", "3", path]);
    assert_eq!((code, out.as_str(), err.as_str()), (0, "NAME,READY,UP-TO-DATE,AVAILABLE,AGE\r\ndeployment.apps/web,2/2,2,2,2d\r\n", ""));

    let (code, out, err) = run(&["--no-tui", "--table", "4", path]);
    assert_eq!((code, out.as_str(), err.as_str()), (1, "", "nless: --table 4: the input has 3 tables\n"));

    let (code, _, _) = run(&["--no-tui", "--table", "0", path]);
    assert_ne!(code, 0);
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
