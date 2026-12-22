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
    /// Told only from all of its lines: a first batch of them, which is
    /// what a reading is settled on, reads otherwise.
    whole: bool,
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
        whole: false,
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

    fn whole(mut self) -> Case {
        self.whole = true;
        self
    }

    /// Every line is a row: by the delimiter, or in a table found to have
    /// no header, whose columns are numbered.
    fn headerless(&self) -> bool {
        matches!(self.delim, "raw" | "json") || self.columns[0] == "col1"
    }

}

const ABC: &[&str] = &["a", "b", "c"];
/// The names of columns in a table without a header.
const COL9: &[&str] = &["col1", "col2", "col3", "col4", "col5", "col6", "col7", "col8", "col9"];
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
        // (a line at a time, twice a first batch of them is all titles)
        case("40 titles, two spaces", &spaced(40), "space+", &["a", "bb", "c"], 36, &["jas", "hia", "hii"])
            .above(40)
            .whole(),
        // too little to tell a table from text
        raw("title, two rows", "Report\na,b,c\n1,2,3"),
        raw("title, two columns", "Report\na,b\n1,2\n3,4"),
        raw("title, uneven rows", "Report\na,b,c\n1,2\n3,4,5,6\n7"),
        // ── a title of several words: its words are no columns
        case("title of five words, two spaces", &titled("Active Internet connections (only servers)", 3), "space+", PROTO, 3, &["tcp", "0", "a:0"])
            .above(1),
        case("title of five words, many rows", &titled("Active Internet connections (only servers)", 12), "space+", PROTO, 12, &["tcp", "0", "a:0"])
            .above(1),
        case("title of two words, two spaces", &titled("Monthly report", 3), "space+", PROTO, 3, &["tcp", "0", "a:0"]).above(1),
        case(
            "titles, a rule and a blank line",
            &titled("Some tool v1.2 output\n=====================\n", 3),
            "space+",
            PROTO,
            3,
            &["tcp", "0", "a:0"],
        )
        .above(3),
        case(
            "title of six words, aligned columns",
            "Monthly sales report for the north\nname   qty  city\napple  3    Oslo\npear   4    Rome\nfig    5    Bern",
            "space+",
            &["name", "qty", "city"],
            3,
            &["apple", "3", "Oslo"],
        )
        .above(1),
        // a header is no title: its names stand over the columns
        case(
            "header one space apart, rows aligned",
            "Proto Recv-Q Local\ntcp   0      a:1\nudp   0      b:2\nudp   0      c:3",
            "space",
            PROTO,
            3,
            &["tcp", "0", "a:1"],
        ),
        case(
            "header one space apart, rows two",
            "name qty city\napple  3  Oslo\npear  4  Rome\nfig  5  Bern",
            "space",
            &["name", "qty", "city"],
            3,
            &["apple", "3", "Oslo"],
        ),
        case(
            "header with a name of two words",
            "Filesystem Size Mounted on\nsda        10G  root\nsdb        20G  home\nsdc        5G   var",
            "space",
            &["Filesystem", "Size", "Mounted on"],
            3,
            &["sda", "10G", "root"],
        ),
        // ── JSON among other things
        case(
            "json, blank lines between",
            "{\"a\": 1, \"b\": \"x\"}\n\n{\"a\": 2, \"b\": \"y\"}\n\n{\"a\": 3, \"b\": \"z\"}",
            "json",
            &["a", "b"],
            3,
            &["1", "x"],
        )
        .skipped(2),
        // a blank line is no row: it is counted with the lines left out
        case("csv, a blank line between rows", "a,b,c\n1,2,3\n\n4,5,6\n7,8,9", "csv", ABC, 3, ONE).skipped(1),
        case(
            "csv, a cell starting with a brace",
            "name,age,city\n{invalid json,30,NYC\nBob,25,LA",
            "csv",
            &["name", "age", "city"],
            2,
            &["{invalid json", "30", "NYC"],
        ),
        // a brace at the start of every line is not yet JSON
        case("csv, every cell in braces", "{a},{b},{c}\n{1},{2},{3}\n{4},{5},{6}", "csv", &["{a}", "{b}", "{c}"], 2, &["{1}", "{2}", "{3}"]),
    ]
    .into_iter()
    .chain(commands())
    .chain(without_a_header())
    .chain(with_a_header_like_a_row())
    .collect()
}

/// Tables with no header: the first line is a row like the rest, and the
/// columns are numbered. (Python named them after the first row.)
fn without_a_header() -> Vec<Case> {
    vec![
        case("no header: numbers", "1,2,3\n4,5,6\n7,8,9", "csv", &COL9[..3], 3, ONE),
        case(
            "no header: times first",
            "2024-01-01T00:00:00Z,INFO,started\n2024-01-01T00:00:01Z,WARN,slow\n2024-01-01T00:00:02Z,INFO,done",
            "csv",
            &COL9[..3],
            3,
            &["2024-01-01T00:00:00Z", "INFO", "started"],
        ),
        case(
            "no header: du -sh",
            "4.0K\t/etc/adduser.conf\n12K\t/etc/alternatives\n1.5M\t/etc/apparmor.d\n4.0K\t/etc/bash.bashrc",
            "tab",
            &COL9[..2],
            4,
            &["4.0K", "/etc/adduser.conf"],
        ),
        case(
            "no header: git log, tabs between",
            "a1b2c3d\tmatt\tfix the header\n0f9e8d7\tamy\tadd a test\n1234abc\tjoe\tbump",
            "tab",
            &COL9[..3],
            3,
            &["a1b2c3d", "matt", "fix the header"],
        ),
        case(
            "no header: /proc/meminfo",
            "MemTotal:       16381984 kB\nMemFree:        12056704 kB\nMemAvailable:   14020052 kB\nBuffers:          212340 kB",
            "space",
            &COL9[..3],
            4,
            &["MemTotal:", "16381984", "kB"],
        ),
        case(
            "no header: wc -l",
            "  214 src/app.rs\n 1830 src/actions.rs\n   96 src/cli.rs\n 2140 total",
            "space",
            &COL9[..2],
            4,
            &["214", "src/app.rs"],
        ),
        // a word every line has in the same place: told from three rows under
        // the first, not from two
        case(
            "no header: the same word in every line",
            "eth0 is up\nlo is up\nwlan0 is down\ndocker0 is down\nbr0 is up",
            "space",
            &COL9[..3],
            5,
            &["eth0", "is", "up"],
        ),
    ]
}

/// Headers that could be taken for a row, and one row that is taken for a
/// header: a first line of words over words says nothing either way.
fn with_a_header_like_a_row() -> Vec<Case> {
    vec![
        case(
            "header: years",
            "country,2020,2021,2022\nUS,100,200,300\nFR,10,20,30\nDE,5,6,7",
            "csv",
            &["country", "2020", "2021", "2022"],
            3,
            &["US", "100", "200", "300"],
        ),
        case(
            "header: quantiles",
            "bucket,0.5,0.9,0.99\napi,1.2,3.4,5.6\nweb,2.2,4.4,6.6\ndb,0.2,0.4,0.6",
            "csv",
            &["bucket", "0.5", "0.9", "0.99"],
            3,
            &["api", "1.2", "3.4", "5.6"],
        ),
        case(
            "header: years over fractions",
            "2020,2021,2022\n1.5,2.5,3.5\n4.5,5.5,6.5\n7.5,8.5,9.5",
            "csv",
            &["2020", "2021", "2022"],
            3,
            &["1.5", "2.5", "3.5"],
        ),
        case("header: ordinals", "1st,2nd,3rd\n10,20,30\n40,50,60\n70,80,90", "csv", &["1st", "2nd", "3rd"], 3, &["10", "20", "30"]),
        case("header: units", "5min,15min\n0.15,0.20\n0.35,0.40\n0.55,0.60", "csv", &["5min", "15min"], 3, &["0.15", "0.20"]),
        case(
            "header: the value of every row beside it",
            "status,status_code\nok,200\nok,200\nok,200\nok,200",
            "csv",
            &["status", "status_code"],
            4,
            &["ok", "200"],
        ),
        case(
            "header: its own name in the rows",
            "type,value\ntype,1\ntype,2\nkind,3",
            "csv",
            &["type", "value"],
            3,
            &["type", "1"],
        ),
        case("header: names ending in a colon", "Name:\tAge:\nbob\t3\namy\t4\njoe\t5", "tab", &["Name:", "Age:"], 3, &["bob", "3"]),
        case("header: over paths", "path,size\n/etc/a,10\n/etc/b,20\n/etc/c,30", "csv", &["path", "size"], 3, &["/etc/a", "10"]),
        case(
            "header: over commits",
            "sha,author\nabc1234,matt\ndef5678,amy\n0123abc,joe",
            "csv",
            &["sha", "author"],
            3,
            &["abc1234", "matt"],
        ),
        case(
            "header: again further down",
            "1K-blocks\tUsed\n100\t5\n1K-blocks\tUsed\n200\t6",
            "tab",
            &["1K-blocks", "Used"],
            3,
            &["100", "5"],
        ),
        case("header: one row under it", "1,2,3\n4,5,6", "csv", ONE, 1, &["4", "5", "6"]),
        // no header, and no telling: words over words, a number over numbers
        case(
            "header: a row of words, taken for one",
            "alice,30,paris\nbob,25,rome\ncarol,41,oslo",
            "csv",
            &["alice", "30", "paris"],
            2,
            &["bob", "25", "rome"],
        ),
    ]
}

const PROTO: &[&str] = &["Proto", "Recv-Q", "Local"];

/// `title` over three columns two spaces apart.
fn titled(title: &str, rows: usize) -> String {
    let rows: Vec<String> = (0..rows).map(|i| format!("tcp  0  a:{i}")).collect();
    format!("{title}\nProto  Recv-Q  Local\n{}", rows.join("\n"))
}

/// What commands print.
fn commands() -> Vec<Case> {
    vec![
        case(
            "lsof, cells left empty",
            "COMMAND     PID   TID TASKCMD   USER   FD      TYPE             DEVICE  SIZE/OFF             NODE NAME\n\
             init(Ubun     1                 root  cwd   unknown                                               /proc/1/cwd (readlink: Permission denied)\n\
             init(Ubun     1     8 Interop   root  cwd   unknown                                               /proc/1/task/8/cwd (readlink: Permission denied)\n\
             init          6                 root  cwd   unknown                                               /proc/6/cwd (readlink: Permission denied)\n\
             init          6     7 init      root  cwd   unknown                                               /proc/6/task/7/cwd (readlink: Permission denied)",
            "space",
            &["COMMAND", "PID", "TID", "TASKCMD", "USER", "FD", "TYPE", "DEVICE", "SIZE/OFF", "NODE", "NAME"],
            4,
            &["init(Ubun", "1", "", "", "root", "cwd", "unknown", "", "", "", "/proc/1/cwd (readlink: Permission denied)"],
        ),
        case(
            "lsof -ni tcp, a last column with spaces",
            "COMMAND   PID USER   FD   TYPE DEVICE SIZE/OFF NODE NAME\n\
             zellij    856 matt   24u  IPv4 428952      0t0  TCP 127.0.0.1:46029->127.0.0.1:8082 (SYN_SENT)\n\
             zellij    856 matt   38u  IPv4 426939      0t0  TCP 127.0.0.1:46039->127.0.0.1:8082 (SYN_SENT)\n\
             zellij    856 matt   39u  IPv4 430344      0t0  TCP 127.0.0.1:47729->127.0.0.1:8082 (SYN_SENT)\n\
             node     1234 matt   12u  IPv6 531000      0t0  TCP *:3000 (LISTEN)",
            "space",
            &["COMMAND", "PID", "USER", "FD", "TYPE", "DEVICE", "SIZE/OFF", "NODE", "NAME"],
            4,
            &["zellij", "856", "matt", "24u", "IPv4", "428952", "0t0", "TCP", "127.0.0.1:46029->127.0.0.1:8082 (SYN_SENT)"],
        ),
        case(
            "netstat, a title and names of two words",
            "Active Internet connections (only servers)\n\
             Proto Recv-Q Send-Q Local Address           Foreign Address         State       PID/Program name\n\
             tcp        0      0 127.0.0.1:40881         0.0.0.0:*               LISTEN      27281/ttyd\n\
             tcp        0      0 127.0.0.1:40675         0.0.0.0:*               LISTEN      28459/ttyd\n\
             tcp        0      0 10.255.255.254:53       0.0.0.0:*               LISTEN      -",
            "space",
            &["Proto", "Recv-Q", "Send-Q", "Local Address", "Foreign Address", "State", "PID/Program name"],
            3,
            &["tcp", "0", "0", "127.0.0.1:40881", "0.0.0.0:*", "LISTEN", "27281/ttyd"],
        )
        .above(1),
        // the sockets under the connections are another table: the first
        // ends at its title.  (Its header fits the columns above by chance,
        // and its rows would be rows cut at the wrong places.)
        case(
            "netstat -an, the sockets under the connections",
            &netstat(),
            "space",
            &["Proto", "Recv-Q", "Send-Q", "Local Address", "Foreign Address", "State"],
            20,
            &["tcp", "0", "0", "0.0.0.0:8000", "0.0.0.0:*", "LISTEN"],
        )
        .above(1)
        .skipped(8),
        // little is connected: the second table starts within the first
        // lines read, and is not all there is under lines "above the table"
        case(
            "netstat -an, a few connections",
            "Active Internet connections (servers and established)\n\
             Proto Recv-Q Send-Q Local Address           Foreign Address         State      \n\
             tcp        0      0 0.0.0.0:22              0.0.0.0:*               LISTEN     \n\
             tcp        0      0 127.0.0.1:8000          0.0.0.0:*               LISTEN     \n\
             udp        0      0 0.0.0.0:111             0.0.0.0:*                          \n\
             Active UNIX domain sockets (servers and established)\n\
             Proto RefCnt Flags       Type       State         I-Node   Path\n\
             unix  2      [ ACC ]     STREAM     LISTENING     22602    /run/app/interop\n\
             unix  2      [ ACC ]     STREAM     LISTENING     1653     /run/dbus/system_bus_socket\n\
             unix  3      [ ]         STREAM     CONNECTED     20561    /run/systemd/journal/stdout",
            "space",
            &["Proto", "Recv-Q", "Send-Q", "Local Address", "Foreign Address", "State"],
            3,
            &["tcp", "0", "0", "0.0.0.0:22", "0.0.0.0:*", "LISTEN"],
        )
        .above(1)
        .skipped(5),
        // no header: the first entry is a row, where Python took it for the names
        case(
            "ls -la, the total and a file name with a space",
            "total 312\n\
             drwxr-xr-x  16 matt matt   4096 Mar 18 18:58 .\n\
             drwxrwxr-x  15 matt matt   4096 Mar 17 08:33 ..\n\
             -rw-r--r--   1 matt matt    125 Mar 18 18:57 .gitignore\n\
             -rw-r--r--   1 matt matt      0 Mar 18 19:43 file name.txt",
            "space",
            COL9,
            4,
            &["drwxr-xr-x", "16", "matt", "matt", "4096", "Mar", "18", "18:58", "."],
        )
        .above(1),
        case(
            "ss -tlnp",
            "State    Recv-Q   Send-Q     Local Address:Port     Peer Address:Port  Process\n\
             LISTEN   0        128              0.0.0.0:22            0.0.0.0:*      users:((\"sshd\",pid=1234,fd=3))\n\
             LISTEN   0        511              0.0.0.0:80            0.0.0.0:*      users:((\"nginx\",pid=5678,fd=6))\n\
             LISTEN   0        128                 [::]:22               [::]:*      users:((\"sshd\",pid=1234,fd=4))\n\
             LISTEN   0        4096           127.0.0.1:5432          0.0.0.0:*      users:((\"postgres\",pid=9012,fd=5))",
            "space+",
            &["State", "Recv-Q", "Send-Q", "Local Address:Port", "Peer Address:Port", "Process"],
            4,
            &["LISTEN", "0", "128", "0.0.0.0:22", "0.0.0.0:*", "users:((\"sshd\",pid=1234,fd=3))"],
        ),
        case(
            "mount, no header",
            "sysfs on /sys type sysfs (rw,nosuid,nodev,noexec,relatime)\n\
             proc on /proc type proc (rw,nosuid,nodev,noexec,relatime)\n\
             /dev/sda1 on / type ext4 (rw,relatime,discard)\n\
             tmpfs on /run type tmpfs (rw,nosuid,nodev,noexec,relatime,size=1632852k,mode=755)\n\
             tmpfs on /dev/shm type tmpfs (rw,nosuid,nodev)",
            "space",
            &COL9[..6],
            5,
            &["sysfs", "on", "/sys", "type", "sysfs", "(rw,nosuid,nodev,noexec,relatime)"],
        ),
        raw(
            "ip addr",
            "1: lo: <LOOPBACK,UP,LOWER_UP> mtu 65536 qdisc noqueue state UNKNOWN group default qlen 1000\n\
             \x20   link/loopback 00:00:00:00:00:00 brd 00:00:00:00:00:00\n\
             \x20   inet 127.0.0.1/8 scope host lo\n\
             \x20      valid_lft forever preferred_lft forever\n\
             2: eth0: <BROADCAST,MULTICAST,UP,LOWER_UP> mtu 1500 qdisc mq state UP group default qlen 1000\n\
             \x20   link/ether 00:15:5d:e8:12:34 brd ff:ff:ff:ff:ff:ff\n\
             \x20   inet 172.28.0.2/20 brd 172.28.15.255 scope global eth0",
        ),
        case("kubectl get pods, a restart with its age", &PODS.join("\n"), "space+", PODS_COLUMNS, 3, &["default", "nginx-deployment-5d7f8c9b47-abc12", "1/1", "Running", "0", "10d"]),
        case(
            "ps aux, a command with arguments",
            "USER         PID %CPU %MEM    VSZ   RSS TTY      STAT START   TIME COMMAND\n\
             root           1  0.0  0.0 169128 13120 ?        Ss   Mar14   0:02 /sbin/init\n\
             matt        1234  1.2  0.5 123456 56789 pts/0    Sl+  10:30   0:45 python /home/matt/app.py arg1 arg2\n\
             www-data    5678  0.3  0.2  98765 23456 ?        S    09:00   1:23 /usr/sbin/apache2 -k start",
            "space",
            &["USER", "PID", "%CPU", "%MEM", "VSZ", "RSS", "TTY", "STAT", "START", "TIME", "COMMAND"],
            3,
            &["root", "1", "0.0", "0.0", "169128", "13120", "?", "Ss", "Mar14", "0:02", "/sbin/init"],
        ),
        case(
            "df -h, Mounted on",
            "Filesystem      Size  Used Avail Use% Mounted on\n\
             /dev/sda1        50G   20G   28G  42% /\n\
             tmpfs           3.9G     0  3.9G   0% /dev/shm\n\
             /dev/sdb1       100G   60G   35G  64% /home",
            "space",
            &["Filesystem", "Size", "Used", "Avail", "Use%", "Mounted on"],
            3,
            &["/dev/sda1", "50G", "20G", "28G", "42%", "/"],
        ),
        // a header of fewer words than its rows: `Date Modified` is one
        // name over three words, so only the positions say what goes where
        case(
            "eza -lh, Date Modified",
            "Permissions Size User Date Modified Git Name\n\
             .rw-r--r--   10k matt 17 Dec 08:34   -- agents.md\n\
             drwxr-xr-x     - matt 14 Dec 17:47   -- assets\n\
             .rw-r--r--   19k matt 18 Dec 14:27   -- configuration.md\n\
             .rw-r--r--    41 matt  3 Mar 19:32   -- contributing.md",
            "space",
            &["Permissions", "Size", "User", "Date Modified", "Git", "Name"],
            4,
            &[".rw-r--r--", "10k", "matt", "17 Dec 08:34", "--", "agents.md"],
        ),
        case(
            "eza -lh, icons before the names",
            "Permissions Size User Date Modified Name\n\
             .rw-r--r--   10k matt 17 Dec 08:34  \u{f48a} agents.md\n\
             drwxr-xr-x     - matt 14 Dec 17:47  \u{e5ff} assets\n\
             .rw-r--r--   19k matt 18 Dec 14:27  \u{f48a} configuration.md",
            "space",
            &["Permissions", "Size", "User", "Date Modified", "Name"],
            3,
            &[".rw-r--r--", "10k", "matt", "17 Dec 08:34", "\u{f48a} agents.md"],
        ),
        case(
            "systemctl list-units, a legend under the table",
            &[
                "  UNIT                                 LOAD   ACTIVE SUB     DESCRIPTION                                            ",
                "  accounts-daemon.service              loaded active running Accounts Service                                       ",
                "  apport.service                       loaded active exited  LSB: automatic crash report generation                 ",
                "  atd.service                          loaded active running Deferred execution scheduler                           ",
                "  binfmt-support.service               loaded active exited  Enable support for additional executable binary formats",
                "  blk-availability.service             loaded active exited  Availability of block devices                          ",
                "  console-getty.service                loaded active running Console Getty                                          ",
                "",
                "LOAD   = Reflects whether the unit definition was properly loaded.",
                "ACTIVE = The high-level unit activation state, i.e. generalization of SUB.",
                "SUB    = The low-level unit activation state, values depend on unit type.",
                "",
                "44 loaded units listed. Pass --all to see loaded but inactive units, too.",
                "To show all installed unit files use 'systemctl list-unit-files'.",
            ]
            .join("\n"),
            "space",
            &["UNIT", "LOAD", "ACTIVE", "SUB", "DESCRIPTION"],
            6,
            &["accounts-daemon.service", "loaded", "active", "running", "Accounts Service"],
        )
        .skipped(7),
        // the tables under the first are not its rows read wrongly: the
        // header of the second is not put over the rows of the first.  (In
        // pieces: `tables_under_a_table_leave_its_header`.)
        case(
            "kubectl get all, three tables",
            &[
                "NAME                       READY   STATUS    RESTARTS   AGE",
                "pod/web-7d4b9c6f5-abcde    1/1     Running   0          2d",
                "pod/cache-0                1/1     Running   0          5m",
                "pod/web-7d4b9c6f5-fghij    1/1     Running   3          2d",
                "",
                "NAME                 TYPE        CLUSTER-IP     EXTERNAL-IP   PORT(S)   AGE",
                "service/kubernetes   ClusterIP   10.43.0.1      <none>        443/TCP   30d",
                "service/web          ClusterIP   10.43.12.200   <none>        80/TCP    2d",
                "",
                "NAME                  READY   UP-TO-DATE   AVAILABLE   AGE",
                "deployment.apps/web   2/2     2            2           2d",
            ]
            .join("\n"),
            // (as the first table reads alone: `kubectl get pods`)
            "space+",
            &["NAME", "READY", "STATUS", "RESTARTS", "AGE"],
            3,
            &["pod/web-7d4b9c6f5-abcde", "1/1", "Running", "0", "2d"],
        )
        .skipped(7),
        // more lines than are looked at, and a note under them: the lines
        // looked at are the same ones with and without the TUI.  (All but
        // the note are a first batch, and read as `space`.)
        case(
            "last, a note under more rows than are looked at",
            &format!(
                "{}\nwtmp begins Thu Dec 17 08:34:01 2026",
                (0..21).map(|i| format!("al       pts/{i:<8} tmux({}).%0  Fri Dec 18 17:{i:02} - 17:{:02}  (00:01)\n", 456000 + i, i + 1)).collect::<String>()
            ),
            "space+",
            &["col1", "col2", "col3", "col4", "col5"],
            21,
            &["al", "pts/0", "tmux(456000).%0", "Fri Dec 18 17:00 - 17:01", "(00:01)"],
        )
        .skipped(2)
        .whole(),
        case(
            "systemctl list-timers, dates and spans",
            &[
                "NEXT                        LEFT          LAST                        PASSED       UNIT                         ACTIVATES                     ",
                "Fri 2026-12-18 23:15:38 MST 4h 58min left Fri 2026-12-18 16:15:31 MST 2h 1min ago  apt-daily.timer              apt-daily.service             ",
                "Sat 2026-12-19 00:00:00 MST 5h 42min left Fri 2026-12-18 00:00:38 MST 18h ago      logrotate.timer              logrotate.service             ",
                "Sat 2026-12-19 00:00:00 MST 5h 42min left Fri 2026-12-18 00:00:38 MST 18h ago      man-db.timer                 man-db.service                ",
                "Sat 2026-12-19 06:57:29 MST 12h left      Fri 2026-12-18 06:15:53 MST 12h ago      apt-daily-upgrade.timer      apt-daily-upgrade.service     ",
                "Sat 2026-12-19 08:49:53 MST 14h left      Fri 2026-12-18 08:49:53 MST 9h ago       systemd-tmpfiles-clean.timer systemd-tmpfiles-clean.service",
                "Sat 2026-12-19 08:56:55 MST 14h left      Fri 2026-12-18 14:58:53 MST 3h 18min ago motd-news.timer              motd-news.service             ",
                "Sun 2026-12-20 03:10:52 MST 1 day 8h left Sun 2026-12-13 11:24:12 MST 5 days ago   e2scrub_all.timer            e2scrub_all.service           ",
                "",
                "7 timers listed.",
                "Pass --all to see loaded but inactive timers, too.",
            ]
            .join("\n"),
            "space+",
            &["NEXT", "LEFT", "LAST", "PASSED", "UNIT", "ACTIVATES"],
            7,
            &["Fri 2026-12-18 23:15:38 MST", "4h 58min left", "Fri 2026-12-18 16:15:31 MST", "2h 1min ago", "apt-daily.timer", "apt-daily.service"],
        )
        .skipped(3),
        case(
            "systemctl list-unit-files, one space after the widest state",
            &[
                "UNIT FILE                                  STATE           VENDOR PRESET",
                "proc-sys-fs-binfmt_misc.automount          static          enabled      ",
                "-.mount                                    generated       enabled      ",
                "dev-hugepages.mount                        static          enabled      ",
                "dev-mqueue.mount                           static          enabled      ",
                "proc-fs-nfsd.mount                         static          enabled      ",
                "proc-sys-fs-binfmt_misc.mount              disabled        enabled      ",
                "run-rpc_pipefs.mount                       static          enabled      ",
                "snap-core18-3084.mount                     enabled         enabled      ",
                "snap-core18-3267.mount                     enabled         enabled      ",
                "console-getty.service                      enabled-runtime disabled     ",
                "snap-core24-2124.mount                     enabled         enabled      ",
                "snap-core24-2307.mount                     enabled         enabled      ",
                "snap-core26-750.mount                      enabled         enabled      ",
                "snap-core26-848.mount                      enabled         enabled      ",
                "snap-lxd-41228.mount                       enabled         enabled      ",
                "snap-lxd-41632.mount                       enabled         enabled      ",
                "snap-snapd-28254.mount                     enabled         enabled      ",
                "snap-snapd-28332.mount                     enabled         enabled      ",
                "snap.mount                                 generated       enabled      ",
                "sys-fs-fuse-connections.mount              static          enabled      ",
                "sys-kernel-config.mount                    static          enabled      ",
                "sys-kernel-debug.mount                     static          enabled      ",
                "",
                "350 unit files listed.",
            ]
            .join("\n"),
            "space+",
            &["UNIT FILE", "STATE", "VENDOR PRESET"],
            22,
            &["proc-sys-fs-binfmt_misc.automount", "static", "enabled"],
        )
        .skipped(2),
        case(
            "ss -tlnp, wide and no process",
            &[
                "State     Recv-Q    Send-Q        Local Address:Port        Peer Address:Port   Process                                                                         ",
                "LISTEN    0         4096                0.0.0.0:46840            0.0.0.0:*                                                                                      ",
                "LISTEN    0         1000         10.255.255.254:53               0.0.0.0:*                                                                                      ",
                "LISTEN    0         4096                0.0.0.0:46072            0.0.0.0:*                                                                                      ",
                "LISTEN    0         128                    [::]:22                  [::]:*                                                                                      ",
                "LISTEN    0         64                     [::]:44750               [::]:*                                                                                      ",
                "LISTEN    0         64                     [::]:2049                [::]:*                                                                                      ",
            ]
            .join("\n"),
            "space+",
            &["State", "Recv-Q", "Send-Q", "Local Address:Port", "Peer Address:Port", "Process"],
            6,
            &["LISTEN", "0", "4096", "0.0.0.0:46840", "0.0.0.0:*", ""],
        ),
        case(
            "lsblk, a model of two words",
            &[
                "NAME MODEL              SIZE TYPE",
                "sda  Virtual Disk     388.4M disk",
                "sdb  Virtual Disk         8G disk",
                "sdc  Virtual Disk       256G disk",
            ]
            .join("\n"),
            "space",
            &["NAME", "MODEL", "SIZE", "TYPE"],
            3,
            &["sda", "Virtual Disk", "388.4M", "disk"],
        ),
        case(
            "lastlog, cells left empty and dates",
            &[
                "Username         Port     From             Latest",
                "root             pts/8                     Tue Dec 15 08:56:56 -0700 2026",
                "daemon                                     **Never logged in**",
                "bin                                        **Never logged in**",
                "sys                                        **Never logged in**",
                "sync                                       **Never logged in**",
                "matt             pts/1                     Thu Dec 17 08:34:28 -0700 2026",
            ]
            .join("\n"),
            "space+",
            &["Username", "Port", "From", "Latest"],
            6,
            &["root", "pts/8", "", "Tue Dec 15 08:56:56 -0700 2026"],
        ),
        case(
            "ps -eo lstart, a date under one name",
            &[
                "    PID USER                      STARTED COMMAND",
                "      1 root     Thu Dec 17 08:34:24 2026 systemd",
                "      2 root     Thu Dec 17 08:34:24 2026 init-systemd(Ub",
                "      8 root     Thu Dec 17 08:34:25 2026 init",
                "     48 root     Thu Dec 17 08:34:25 2026 systemd-journal",
                "     65 root     Thu Dec 17 08:34:25 2026 blkmapd",
                " 612548 matt     Fri Dec 18 18:17:11 2026 nless",
                " 612583 matt     Fri Dec 18 18:17:26 2026 zsh",
                " 612603 matt     Fri Dec 18 18:17:27 2026 ps",
            ]
            .join("\n"),
            "space",
            &["PID", "USER", "STARTED", "COMMAND"],
            8,
            &["1", "root", "Thu Dec 17 08:34:24 2026", "systemd"],
        ),
        case(
            "loginctl, no seat",
            &[
                "SESSION  UID USER SEAT TTY  ",
                "      1 1000 matt      pts/1",
                "",
                "1 sessions listed.",
            ]
            .join("\n"),
            "space",
            &["SESSION", "UID", "USER", "SEAT", "TTY"],
            1,
            &["1", "1000", "matt", "", "pts/1"],
        )
        .skipped(2),
        case(
            "docker ps, cells of several words",
            "CONTAINER ID   IMAGE                    COMMAND                  CREATED         STATUS         PORTS                    NAMES\n\
             a1b2c3d4e5f6   nginx:latest             \"/docker-entrypoint.…\"   2 hours ago     Up 2 hours     0.0.0.0:80->80/tcp       web-server\n\
             f6e5d4c3b2a1   postgres:16              \"docker-entrypoint.s…\"   3 hours ago     Up 3 hours     0.0.0.0:5432->5432/tcp   db\n\
             1234abcd5678   redis:7-alpine           \"docker-entrypoint.s…\"   5 hours ago     Up 5 hours     0.0.0.0:6379->6379/tcp   cache",
            "space+",
            &["CONTAINER ID", "IMAGE", "COMMAND", "CREATED", "STATUS", "PORTS", "NAMES"],
            3,
            &["a1b2c3d4e5f6", "nginx:latest", "\"/docker-entrypoint.…\"", "2 hours ago", "Up 2 hours", "0.0.0.0:80->80/tcp", "web-server"],
        ),
        case(
            "a report title over ps",
            "System Report\n\
             USER   PID  %CPU  %MEM    VSZ   RSS  TTY   STAT  START  TIME  COMMAND\n\
             root     1   0.0   0.0   2616  1752  ?     Sl    07:17  0:00  /init\n\
             matt   100   0.0   0.0  15240  9080  pts/0 Ss    07:17  0:00  -zsh",
            "space",
            &["USER", "PID", "%CPU", "%MEM", "VSZ", "RSS", "TTY", "STAT", "START", "TIME", "COMMAND"],
            2,
            &["root", "1", "0.0", "0.0", "2616", "1752", "?", "Sl", "07:17", "0:00", "/init"],
        )
        .above(1),
        case(
            "free, a first column without a name",
            &[
                "               total        used        free      shared  buff/cache   available",
                "Mem:            15Gi       2.5Gi        10Gi       3.0Mi       3.0Gi        12Gi",
                "Swap:          8.0Gi          0B       8.0Gi",
            ]
            .join("\n"),
            "space",
            &["", "total", "used", "free", "shared", "buff/cache", "available"],
            2,
            &["Mem:", "15Gi", "2.5Gi", "10Gi", "3.0Mi", "3.0Gi", "12Gi"],
        ),
        case(
            "ps aux, one command far longer than the rest",
            &[
                "USER         PID %CPU %MEM    VSZ   RSS TTY      STAT START   TIME COMMAND",
                "root           1  0.0  0.0 170088 12092 ?        Ss   Dec17   0:01 /sbin/init",
                "root           2  0.0  0.0   2616  1444 ?        Sl   Dec17   0:00 /init",
                "root          61  0.0  0.1  68680 17208 ?        S<s  Dec17   0:00 /lib/systemd/systemd-journald",
                "syslog       214  0.0  0.0 224344  4660 ?        Ssl  Dec17   0:00 /usr/sbin/rsyslogd -n -iNONE",
                "matt         611  0.4  2.3 39636512 379816 pts/1 Sl+  08:34   9:01 node /usr/lib/node_modules/app/server.js --flag-0=value-0 --flag-1=value-1 --flag-2=value-2 --flag-3=value-3 --flag-4=value-4 --flag-5=value-5 --flag-6=value-6 --flag-7=value-7 --flag-8=value-8 --flag-9=value-9 --flag-10=value-10 --flag-11=value-11 --flag-12=value-12 --flag-13=value-13 --flag-14=value-14 --flag-15=value-15 --flag-16=value-16 --flag-17=value-17 --flag-18=value-18 --flag-19=value-19 --flag-20=value-20 --flag-21=value-21 --flag-22=value-22 --flag-23=value-23 --flag-24=value-24 --flag-25=value-25 --flag-26=value-26 --flag-27=value-27 --flag-28=value-28 --flag-29=value-29",
                "matt         702  0.0  0.0  10072  3460 pts/1    R+   18:40   0:00 ps aux",
            ]
            .join("\n"),
            "space",
            &["USER", "PID", "%CPU", "%MEM", "VSZ", "RSS", "TTY", "STAT", "START", "TIME", "COMMAND"],
            6,
            &["root", "1", "0.0", "0.0", "170088", "12092", "?", "Ss", "Dec17", "0:01", "/sbin/init"],
        ),
        case(
            "ps -ef, one command far longer than the rest",
            &[
                "UID          PID    PPID  C STIME TTY          TIME CMD",
                "root           1       0  0 Dec17 ?        00:00:01 /sbin/init",
                "root           2       1  0 Dec17 ?        00:00:00 /init",
                "root          61       1  0 Dec17 ?        00:00:00 /lib/systemd/systemd-journald",
                "matt         611     374  0 08:34 pts/1    00:09:01 node /usr/lib/node_modules/app/server.js --flag-0=value-0 --flag-1=value-1 --flag-2=value-2 --flag-3=value-3 --flag-4=value-4 --flag-5=value-5 --flag-6=value-6 --flag-7=value-7 --flag-8=value-8 --flag-9=value-9 --flag-10=value-10 --flag-11=value-11 --flag-12=value-12 --flag-13=value-13 --flag-14=value-14 --flag-15=value-15 --flag-16=value-16 --flag-17=value-17 --flag-18=value-18 --flag-19=value-19 --flag-20=value-20 --flag-21=value-21 --flag-22=value-22 --flag-23=value-23 --flag-24=value-24 --flag-25=value-25 --flag-26=value-26 --flag-27=value-27 --flag-28=value-28 --flag-29=value-29",
                "matt         702     374  0 18:40 pts/1    00:00:00 ps -ef",
            ]
            .join("\n"),
            "space",
            &["UID", "PID", "PPID", "C", "STIME", "TTY", "TIME", "CMD"],
            5,
            &["root", "1", "0", "0", "Dec17", "?", "00:00:01", "/sbin/init"],
        ),
        case(
            "findmnt, a tree in the first column",
            &[
                "TARGET                         SOURCE                  FSTYPE   OPTIONS",
                "/                              /dev/sdc                ext4     rw,relatime,discard,errors=remount-ro,data=ordered",
                "├─/mnt/wsl                     none                    tmpfs    rw,relatime",
                "├─/usr/lib/wsl/drivers         drivers                 9p       ro,nosuid,nodev,noatime,dirsync,aname=drivers;fmask=222;dmask=222,mmap,access=client",
                "├─/mnt/wslg                    none                    tmpfs    rw,relatime",
                "│ ├─/mnt/wslg/distro           /dev/sdc                ext4     ro,relatime,discard,errors=remount-ro,data=ordered",
                "│ └─/mnt/wslg/doc              none[/usr/share/doc]    overlay  rw,relatime,lowerdir=/systemvhd,upperdir=/system/rw/upper,workdir=/system/rw/work",
                "├─/init                        rootfs[/init]           rootfs   ro,size=8185608k,nr_inodes=2046402",
                "├─/dev                         none                    devtmpfs rw,nosuid,relatime,size=8185608k,nr_inodes=2046402,mode=755",
                "│ └─/dev/pts                   devpts                  devpts   rw,nosuid,noexec,noatime,gid=5,mode=620,ptmxmode=000",
                "└─/proc                        proc                    proc     rw,nosuid,nodev,noexec,noatime",
            ]
            .join("\n"),
            "space+",
            &["TARGET", "SOURCE", "FSTYPE", "OPTIONS"],
            10,
            &["/", "/dev/sdc", "ext4", "rw,relatime,discard,errors=remount-ro,data=ordered"],
        ),
        case(
            "w, a line of load above and a command of one word",
            &[
                " 18:40:52 up 1 day, 10:06,  1 user,  load average: 3.11, 2.16, 1.45",
                "USER     TTY      FROM             LOGIN@   IDLE   JCPU   PCPU WHAT",
                "matt     pts/1    -                Thu08   34:06m  0.29s  0.29s -zsh",
            ]
            .join("\n"),
            "space",
            &["USER", "TTY", "FROM", "LOGIN@", "IDLE", "JCPU", "PCPU", "WHAT"],
            1,
            &["matt", "pts/1", "-", "Thu08", "34:06m", "0.29s", "0.29s", "-zsh"],
        )
        .above(1),
        case(
            "w, commands of several words",
            &[
                " 18:40:52 up 1 day, 10:06,  3 users,  load average: 3.11, 2.16, 1.45",
                "USER     TTY      FROM             LOGIN@   IDLE   JCPU   PCPU WHAT",
                "matt     pts/1    -                Thu08   34:06m  0.29s  0.29s -zsh",
                "matt     pts/2    10.0.0.7         09:12    2.00s  1.10s  0.02s vim src/main.rs",
                "root     tty1     -                Wed21    1day   0.05s  0.01s tail -f /var/log/syslog",
            ]
            .join("\n"),
            "space",
            &["USER", "TTY", "FROM", "LOGIN@", "IDLE", "JCPU", "PCPU", "WHAT"],
            3,
            &["matt", "pts/1", "-", "Thu08", "34:06m", "0.29s", "0.29s", "-zsh"],
        )
        .above(1),
        case(
            "top, a summary above",
            &[
                "top - 18:40:51 up 1 day, 10:06,  1 user,  load average: 3.39, 2.20, 1.45",
                "Tasks:  84 total,   1 running,  83 sleeping,   0 stopped,   0 zombie",
                "%Cpu(s):  0.0 us,  0.0 sy,  0.8 ni, 98.4 id,  0.0 wa,  0.0 hi,  0.8 si,  0.0 st",
                "MiB Mem :  15998.0 total,  10338.6 free,   2596.0 used,   3063.5 buff/cache",
                "MiB Swap:   8192.0 total,   8192.0 free,      0.0 used.  13072.9 avail Mem ",
                "",
                "    PID USER      PR  NI    VIRT    RES    SHR S  %CPU  %MEM     TIME+ COMMAND",
                "  20952 matt      20   0   37.8g 379816 182200 S   6.7   2.3   9:01.12 node",
                "      1 root      20   0  170088  12092   8440 S   0.0   0.1   0:01.97 systemd",
                "      2 root      20   0    2616   1444   1320 S   0.0   0.0   0:00.01 init",
                "     61 root      19  -1   68680  17208  16100 S   0.0   0.1   0:00.48 systemd-journal",
                "    214 syslog    20   0  224344   4660   3800 S   0.0   0.0   0:00.11 rsyslogd",
            ]
            .join("\n"),
            "space",
            &["PID", "USER", "PR", "NI", "VIRT", "RES", "SHR", "S", "%CPU", "%MEM", "TIME+", "COMMAND"],
            5,
            &["20952", "matt", "20", "0", "37.8g", "379816", "182200", "S", "6.7", "2.3", "9:01.12", "node"],
        )
        .above(6),
        case(
            "dpkg -l, a legend above and marks for a name",
            &[
                "Desired=Unknown/Install/Remove/Purge/Hold",
                "| Status=Not/Inst/Conf-files/Unpacked/halF-conf/Half-inst/trig-aWait/Trig-pend",
                "|/ Err?=(none)/Reinst-required (Status,Err: uppercase=bad)",
                "||/ Name                Version                   Architecture Description",
                "+++-===================-=========================-============-=============================================",
                "ii  accountsservice     0.6.55-0ubuntu12~20.04.7  amd64        query and manipulate user account information",
                "ii  acl                 2.2.53-6                  amd64        access control list - utilities",
                "ii  adduser             3.118ubuntu2              all          add and remove users and groups",
                "rc  apport              2.20.11-0ubuntu27.27      all          automatically generate crash reports",
            ]
            .join("\n"),
            "space",
            &["||/", "Name", "Version", "Architecture", "Description"],
            4,
            &["ii", "accountsservice", "0.6.55-0ubuntu12~20.04.7", "amd64", "query and manipulate user account information"],
        )
        .above(3)
        .skipped(1),
        case(
            "pip list, a rule under the header",
            &[
                "Package          Version",
                "---------------- -------",
                "aiohappyeyeballs 2.6.1",
                "aiohttp          3.12.15",
                "attrs            25.3.0",
            ]
            .join("\n"),
            "space",
            &["Package", "Version"],
            3,
            &["aiohappyeyeballs", "2.6.1"],
        )
        .skipped(1),
        case(
            "vmstat, a title and numbers wider than their columns",
            &[
                "procs -----------memory---------- ---swap-- -----io---- -system-- ------cpu-----",
                " r  b   swpd   free   buff  cache   si   so    bi    bo   in   cs us sy id wa st",
                " 0  0      0 10586280  47172 3089824    0    0    24    28   41   28  4  1 95  0  0",
                " 0  0      0 10586280  47172 3089956    0    0     0     0  316 1420  0  0 99  0  0",
            ]
            .join("\n"),
            "space",
            &["r", "b", "swpd", "free", "buff", "cache", "si", "so", "bi", "bo", "in", "cs", "us", "sy", "id", "wa", "st"],
            2,
            &["0", "0", "0", "10586280", "47172", "3089824", "0", "0", "24", "28", "41", "28", "4", "1", "95", "0", "0"],
        )
        .above(1),
        case(
            "ss -s, a table under its summary",
            &[
                "Total: 333",
                "TCP:   35 (estab 11, closed 4, orphaned 0, timewait 4)",
                "",
                "Transport Total     IP        IPv6",
                "RAW\t  0         0         0        ",
                "UDP\t  16        9         7        ",
                "TCP\t  31        24        7        ",
                "INET\t  47        33        14       ",
                "FRAG\t  0         0         0        ",
            ]
            .join("\n"),
            "space",
            &["Transport", "Total", "IP", "IPv6"],
            5,
            &["RAW", "0", "0", "0"],
        )
        .above(3),
        case(
            "lspci, commas in sentences",
            &[
                "46db:00:00.0 System peripheral: Red Hat, Inc. Device 105a (rev 01)",
                "5582:00:00.0 SCSI storage controller: Red Hat, Inc. Virtio console (rev 01)",
                "6eef:00:00.0 3D controller: Microsoft Corporation Device 008e",
                "8a2c:00:00.0 System peripheral: Red Hat, Inc. Device 105a (rev 01)",
            ]
            .join("\n"),
            "raw",
            &["log"],
            4,
            &["46db:00:00.0 System peripheral: Red Hat, Inc. Device 105a (rev 01)"],
        ),
        case(
            "cargo tree, a tree",
            &[
                "nless v2.0.0 (/src/nless)",
                "├── ahash v0.8.17",
                "│   [build-dependencies]",
                "│   └── version_check v0.9.5",
                "├── anyhow v1.0.105",
                "├── chrono v0.4.46",
                "│   └── num-traits v0.2.19",
                "└── clap v4.6.10",
            ]
            .join("\n"),
            "raw",
            &["log"],
            8,
            &["nless v2.0.0 (/src/nless)"],
        ),
        case(
            "dmesg, times in brackets",
            &[
                "[    0.000000] Linux version 5.15.153.1 (gcc 11.2.0, GNU ld 2.37) #1 SMP",
                "[    0.000000] Command line: initrd=\\initrd.img panic=-1 nr_cpus=8",
                "[    0.000000] KERNEL supported cpus:",
                "[    0.000000]   Intel GenuineIntel",
                "[    0.012345] x86/fpu: Supporting XSAVE feature 0x001: 'x87 floating point registers'",
                "[    1.204511] EXT4-fs (sdc): mounted filesystem with ordered data mode",
            ]
            .join("\n"),
            "raw",
            &["log"],
            6,
            &["[    0.000000] Linux version 5.15.153.1 (gcc 11.2.0, GNU ld 2.37) #1 SMP"],
        ),
        case(
            "timedatectl, names set against their colons",
            &[
                "               Local time: Fri 2026-12-18 19:02:14 MST",
                "           Universal time: Sat 2026-12-19 02:02:14 UTC",
                "                 RTC time: Sat 2026-12-19 02:02:14    ",
                "                Time zone: America/Denver (MST, -0700)",
                "System clock synchronized: yes                        ",
                "              NTP service: inactive                   ",
                "          RTC in local TZ: no                         ",
            ]
            .join("\n"),
            "raw",
            &["log"],
            7,
            &["               Local time: Fri 2026-12-18 19:02:14 MST"],
        ),
        case(
            "ls -la, a total above and no header",
            &[
                "total 688",
                "drwxr-xr-x  157 root root  4096 Dec 10 10:33 .",
                "drwxr-xr-x   14 root root  4096 Apr 23  2020 ..",
                "drwxr-xr-x    3 root root  4096 Apr 23  2020 GConf",
                "drwxr-xr-x    3 root root  4096 Sep 30  2025 ModemManager",
                "drwxr-xr-x    2 root root  4096 Sep 30  2025 OVMF",
                "-rw-r--r--    1 root root  2981 Jun  3  2026 adduser.conf",
            ]
            .join("\n"),
            "space",
            COL9,
            6,
            &["drwxr-xr-x", "157", "root", "root", "4096", "Dec", "10", "10:33", "."],
        )
        .above(1),
        case(
            "ipcs, three headers and no rows",
            &[
                "",
                "------ Message Queues --------",
                "key        msqid      owner      perms      used-bytes   messages    ",
                "",
                "------ Shared Memory Segments --------",
                "key        shmid      owner      perms      bytes      nattch     status      ",
                "",
                "------ Semaphore Arrays --------",
                "key        semid      owner      perms      nsems     ",
            ]
            .join("\n"),
            "raw",
            &["log"],
            9,
            &[""],
        ),
        case(
            "a table drawn with + - and |",
            &[
                "+----+-------------+-------+",
                "| id |    name     | score |",
                "+----+-------------+-------+",
                "|  1 | alice smith |   3.5 |",
                "|  2 | bob         |  4.25 |",
                "|  3 | carol jones |   1.0 |",
                "+----+-------------+-------+",
            ]
            .join("\n"),
            "|",
            &["id", "name", "score"],
            3,
            &["1", "alice smith", "3.5"],
        )
        .above(1)
        .skipped(2),
        case(
            "a markdown table",
            &[
                "| Name  | Stars | Notes |",
                "|:------|------:|:-----:|",
                "| nless |   120 | pager |",
                "| jq    | 30000 | -     |",
                "| fx    |       | json  |",
            ]
            .join("\n"),
            "|",
            &["Name", "Stars", "Notes"],
            3,
            &["nless", "120", "pager"],
        )
        .skipped(1),
        case(
            "a table drawn with box lines",
            &[
                "┌────┬─────────────┬───────┐",
                "│ id │    name     │ score │",
                "├────┼─────────────┼───────┤",
                "│  1 │ alice smith │   3.5 │",
                "│  2 │ bob         │  4.25 │",
                "│  3 │ carol jones │   1.0 │",
                "└────┴─────────────┴───────┘",
            ]
            .join("\n"),
            "│",
            &["id", "name", "score"],
            3,
            &["1", "alice smith", "3.5"],
        )
        .above(1)
        .skipped(2),
        case(
            "psql, a rule under the header and a count below",
            &[
                " id |    name     | score ",
                "----+-------------+-------",
                "  1 | alice smith |   3.5",
                "  2 | bob         |  4.25",
                "  3 | carol jones |   1.0",
                "(3 rows)",
            ]
            .join("\n"),
            "|",
            &["id", "name", "score"],
            3,
            &["1", "alice smith", "3.5"],
        )
        .skipped(2),
    ]
}

/// `netstat -an`: the connections, and the sockets under them with no blank
/// line between.
fn netstat() -> String {
    let mut lines = vec![
        "Active Internet connections (servers and established)".to_string(),
        "Proto Recv-Q Send-Q Local Address           Foreign Address         State      ".to_string(),
    ];
    lines.extend((0..14).map(|i| format!("{:<5} {:>6} {:>6} {:<23} {:<23} {:<11}", "tcp", 0, 0, format!("0.0.0.0:{}", 8000 + i), "0.0.0.0:*", "LISTEN")));
    lines.extend((0..6).map(|i| format!("{:<5} {:>6} {:>6} {:<23} {:<23} {:<11}", "udp6", 0, 0, format!(":::{}", 5350 + i), ":::*", "")));
    lines.push("Active UNIX domain sockets (servers and established)".to_string());
    lines.push("Proto RefCnt Flags       Type       State         I-Node   Path".to_string());
    lines.extend((0..6).map(|i| {
        let kind = if i == 2 { "SEQPACKET" } else { "STREAM" };
        format!("unix  2      [ ACC ]     {kind:<10} LISTENING     {:<8} /run/user/1000/bus-{i}", 22600 + i)
    }));
    lines.join("\n")
}

/// `netstat -an` on macOS: `(state)` for a name, a table with no rows, a
/// title whose words could be names, and short tables one under another.
fn netstat_macos() -> String {
    let mut lines = vec![
        "Active Internet connections (including servers)".to_string(),
        "Proto Recv-Q Send-Q  Local Address          Foreign Address        (state)    ".to_string(),
    ];
    lines.extend((0..20).map(|i| format!("{:<5} {:>6} {:>6}  {:<22} {:<22} {:<11}", "tcp4", 0, 0, format!("192.168.1.20.{}", 52000 + i), "203.0.113.10.443", "ESTABLISHED")));
    lines.extend((0..5).map(|i| format!("{:<5} {:>6} {:>6}  {:<22} {:<22} {:<11}", "udp4", 0, 0, format!("*.{}", 5353 + i), "*.*", "")));
    lines.push("Active Multipath Internet connections".to_string());
    lines.push("Proto/ID  Flags      Local Address          Foreign Address        (state)    ".to_string());
    lines.push("Active LOCAL (UNIX) domain sockets".to_string());
    lines.push("Address          Type   Recv-Q Send-Q            Inode             Conn             Refs          Nextref Addr".to_string());
    lines.extend((0..20).map(|i| {
        let path = if i % 2 == 0 { " /var/run/mDNSResponder" } else { "" };
        format!("{:16x} {:<6} {:>6} {:>6} {:16x} {:16x} {:16x} {:16x}{path}", 0xa1b2c3d4e5f60000u64 + i * 77, "stream", 0, 0, 0, 0xa1b2c3d4e5f61000u64 + i, 0, 0)
    }));
    lines.push("Registered kernel control modules".to_string());
    lines.push("id       flags    pcbcount rcvbuf   sndbuf   name ".to_string());
    lines.extend((0..8).map(|i| format!("{:8x} {:8x} {i:>8} {:>8} {:>8} com.apple.flow-divert{i}", i + 1, 9, 131072, 65536)));
    lines.push("Active kernel event sockets".to_string());
    lines.push("Proto Recv-Q Send-Q vendor  class subcla".to_string());
    lines.extend((0..7).map(|i| format!("{:<5} {:>6} {:>6} {:>6} {:>6} {:>6}", "kevt", 0, 0, 1, i % 6, i)));
    lines.push("Active kernel control sockets".to_string());
    lines.push("Proto Recv-Q Send-Q   unit     id name".to_string());
    lines.extend((0..6).map(|i| format!("{:<5} {:>6} {:>6} {:>6} {:>6} com.apple.netsrc", "kctl", 0, 0, i + 1, i + 1)));
    lines.join("\n")
}

/// Each table of `netstat -an` on macOS is in a tab of its own, however the
/// lines arrive; the one with no rows is in none.
#[test]
fn the_tables_of_netstat_on_macos_open_in_tabs() {
    let lines: Vec<String> = netstat_macos().lines().map(str::to_string).collect();
    let whole = tabs(&open(&[], &[&lines]));
    let expected: [(&str, &[&str], usize); 5] = [
        (&whole[0].0, &["Proto", "Recv-Q", "Send-Q", "Local Address", "Foreign Address", "(state)"], 25),
        ("Active LOCAL (UNIX) domain sockets", &["Address", "Type", "Recv-Q", "Send-Q", "Inode", "Conn", "Refs", "Nextref", "Addr"], 20),
        ("Registered kernel control modules", &["id", "flags", "pcbcount", "rcvbuf", "sndbuf", "name"], 8),
        ("Active kernel event sockets", &["Proto", "Recv-Q", "Send-Q", "vendor", "class", "subcla"], 7),
        ("Active kernel control sockets", &["Proto", "Recv-Q", "Send-Q", "unit", "id", "name"], 6),
    ];
    let expected: Vec<_> = expected.iter().map(|(n, c, r)| (crate::ingest::short_title(n), c.iter().map(|c| c.to_string()).collect::<Vec<_>>(), *r)).collect();
    assert_eq!(whole, expected);
    for cut in 1..lines.len() {
        let (a, b) = lines.split_at(cut);
        assert_eq!(tabs(&open(&[], &[a, b])), whole, "cut at {cut}");
    }
    for n in [1, 2, 3, 7, 16, 31] {
        let pieces: Vec<_> = lines.chunks(n).collect();
        assert_eq!(tabs(&open(&[], &pieces)), whole, "{n} lines at a time");
    }
}

/// The same where the names of the first table are set as wide as IPv6
/// addresses and its rows are not, the table under it has one row, a value
/// runs over the start of its column in the last row of the sockets, and two
/// tables at the end have empty columns.
#[test]
fn netstat_on_macos_with_names_wider_than_the_rows() {
    let base: Vec<String> = netstat_macos().lines().map(str::to_string).collect();
    let mut lines = base.clone();
    lines[1] = format!("Proto Recv-Q Send-Q  {:<45} {:<45} {:<11}", "Local Address", "Foreign Address", "(state)");
    let at = |lines: &[String], title: &str| lines.iter().position(|l| l.starts_with(title)).unwrap();
    let multipath = at(&lines, "Active Multipath");
    lines.insert(multipath, "ip 4       0      0  192.168.1.9.*          *.*                               ".into());
    lines.insert(multipath + 3, "ip64       0      0  192.168.1.9.*          *.*                               ".into());
    let kernel = at(&lines, "Registered");
    lines.insert(kernel, format!("{:16x} {:<6} {:>6} {:>6} {:16x} {:16x} {:16x} {:16x} /private//var/run/syslog", 0x3c4d5e6f7081920u64, "dgram", 0, 0, 0x1a2b3c4d5e6f7081u64, 0, 0x2b3c4d5e6f708192u64, 0));
    for title in ["Active pfkey sockets", "Active routing sockets"] {
        lines.push(title.into());
        lines.push("Proto  Recv-Q Send-Q Local Address      Foreign Address    ".into());
    }
    lines.extend([0, 0, 7174, 7208].map(|n| format!("unspec {n:>6} {:>6} {:<38}", 0, "")));

    let l = open(&[], &[&lines]);
    let whole = tabs(&l);
    let rows: Vec<_> = whole.iter().map(|t| (t.0.as_str(), t.2)).skip(1).collect();
    assert_eq!(whole[0].1, ["Proto", "Recv-Q", "Send-Q", "Local Address", "Foreign Address", "(state)"]);
    assert_eq!(whole[0].2, 26);
    assert_eq!(l.rows(0)[0], ["tcp4", "0", "0", "192.168.1.20.52000", "203.0.113.10.443", "ESTABLISHED"]);
    assert_eq!(l.rows(0)[20], ["udp4", "0", "0", "*.5353", "*.*", ""]);
    assert_eq!(l.rows(0)[25], ["ip 4", "0", "0", "192.168.1.9.*", "*.*", ""]);
    assert_eq!(rows, [
        ("Active Multipath Internet conne…", 1),
        ("Active LOCAL (UNIX) domain sock…", 21),
        ("Registered kernel control modul…", 8),
        ("Active kernel event sockets", 7),
        ("Active kernel control sockets", 6),
        ("Active routing sockets", 4),
    ]);
    assert_eq!(l.rows(2)[20], ["3c4d5e6f7081920", "dgram", "0", "0", "1a2b3c4d5e6f7081", "0", "2b3c4d5e6f708192", "0", "/private//var/run/syslog"]);
    assert_eq!(whole[6].1, ["Proto", "Recv-Q", "Send-Q", "Local Address", "Foreign Address"]);
    assert_eq!(l.rows(6)[3], ["unspec", "7208", "0", "", ""]);
    for cut in 1..lines.len() {
        let (a, b) = lines.split_at(cut);
        assert_eq!(tabs(&open(&[], &[a, b])), whole, "cut at {cut}");
    }
    for n in [1, 2, 3, 7, 16, 31] {
        let pieces: Vec<_> = lines.chunks(n).collect();
        assert_eq!(tabs(&open(&[], &pieces)), whole, "{n} lines at a time");
    }
    // the same with only sockets that have no state
    let udp: Vec<String> = lines[..2].iter().chain(&lines[22..27]).cloned().collect();
    let l = open(&[], &[&udp]);
    assert_eq!(l.columns(0), whole[0].1);
    assert_eq!(l.rows(0)[0], ["udp4", "0", "0", "*.5353", "*.*", ""]);
}

/// A title set close over names set further apart is a title, though its
/// words could be names; a header set close over rows is a header.
#[test]
fn a_title_of_words_is_told_from_a_header() {
    let columns = |text: &str| {
        let lines: Vec<String> = text.lines().map(str::to_string).collect();
        open(&[], &[&lines]).columns(0)
    };
    assert_eq!(columns("Registered kernel control modules\nid  flags  name\n 1      9  alpha\n 2      9  beta\n 3      8  gamma"), ["id", "flags", "name"]);
    assert_eq!(columns("name owner state\nalice  root   up\nbob    root   down\ncarol  admin  up"), ["name", "owner", "state"]);
}

const PODS: [&str; 4] = [
    "NAMESPACE     NAME                                      READY   STATUS    RESTARTS         AGE",
    "default       nginx-deployment-5d7f8c9b47-abc12         1/1     Running   0                10d",
    "kube-system   coredns-5d78c9869d-xyz34                  1/1     Running   4584 (3m4s ago)   10d",
    "kube-system   etcd-control-plane                        1/1     Running   0                10d",
];
const PODS_COLUMNS: &[&str] = &["NAMESPACE", "NAME", "READY", "STATUS", "RESTARTS", "AGE"];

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
    let accounted = s.above + header + s.rows.len() + s.skipped;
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

/// Lines arriving in pieces end up as they do in one: a first piece of a
/// line or two is read again with what comes after it.
#[test]
fn the_pieces_do_not_matter() {
    each(|c| {
        for cut in [1, 2, 3, 4, 5, 8, c.lines.len() - 1] {
            if cut >= c.lines.len() || (c.whole && cut >= crate::ingest::FIRST_BATCH_LINES) {
                continue;
            }
            let (a, b) = c.lines.split_at(cut);
            check(c, &seen(&open(&[], &[a, b])), &format!("cut at {cut}"));
        }
        if !c.whole {
            let pieces: Vec<_> = c.lines.chunks(1).collect();
            check(c, &seen(&open(&[], &pieces)), "line by line");
        }
    });
}

/// The tables `kubectl get all` prints under the first are left out, however
/// the lines arrive: more lines are left out than are rows, and still no
/// other way to split them is looked for.
#[test]
fn tables_under_a_table_leave_its_header() {
    let c = cases().into_iter().find(|c| c.name == "kubectl get all, three tables").unwrap();
    for cut in [3, 4, 5, 6, 8, c.lines.len() - 1] {
        let (a, b) = c.lines.split_at(cut);
        let l = open(&[], &[a, b]);
        let s = seen(&l);
        assert_eq!(s.columns, c.columns, "cut at {cut}");
        assert_eq!((s.rows.len(), s.skipped), (3, 7), "cut at {cut}: {:?}", s.rows);
        assert_eq!(s.rows[0], c.first, "cut at {cut}");
        assert!(!notices(&l).iter().any(|n| n.contains("Switched delimiter")), "cut at {cut}: {:?}", notices(&l));
    }
}

/// What each tab shows: its name, its columns and its rows.
fn tabs(l: &Live) -> Vec<(String, Vec<String>, usize)> {
    let g = &l.app.groups[l.app.cur_group];
    assert_eq!(g.cur, 0, "the first table stays the one in view");
    (0..g.tabs.len()).map(|i| (g.tabs[i].name.clone(), l.columns(i), l.rows(i).len())).collect()
}

/// Each table of an output is in a tab of its own, however the lines arrive:
/// the first where it was, the others after it, named by their title.
#[test]
fn a_table_under_a_table_opens_in_a_tab() {
    let strs = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let all = cases();
    let lines = |name: &str| all.iter().find(|c| c.name == name).unwrap().lines.clone();

    let k = lines("kubectl get all, three tables");
    let whole = tabs(&open(&[], &[&k]));
    let shown: Vec<_> = whole.iter().skip(1).cloned().collect();
    assert_eq!(
        shown,
        [
            ("table 2".to_string(), strs(&["NAME", "TYPE", "CLUSTER-IP", "EXTERNAL-IP", "PORT(S)", "AGE"]), 2),
            ("table 3".to_string(), strs(&["NAME", "READY", "UP-TO-DATE", "AVAILABLE", "AGE"]), 1),
        ]
    );
    assert_eq!((&whole[0].1, whole[0].2), (&strs(&["NAME", "READY", "STATUS", "RESTARTS", "AGE"]), 3));

    let n = lines("netstat -an, the sockets under the connections");
    let l = open(&[], &[&n]);
    let both = tabs(&l);
    assert_eq!(both.len(), 2, "{both:?}");
    assert_eq!(both[1], ("Active UNIX domain sockets".to_string(), strs(&["Proto", "RefCnt", "Flags", "Type", "State", "I-Node", "Path"]), 6));
    assert_eq!(l.rows(1)[2], strs(&["unix", "2", "[ ACC ]", "SEQPACKET", "LISTENING", "22602", "/run/user/1000/bus-2"]));
    assert_eq!(
        notices(&l),
        ["1 line above the table left out (press ~ to view)", "Table ends at line 22: the table under it is in the buffer “Active UNIX domain sockets”"],
    );

    let few = lines("netstat -an, a few connections");
    let short = tabs(&open(&[], &[&few]));
    assert_eq!(short.len(), 2, "{short:?}");
    assert_eq!((short[0].2, &short[1].0, short[1].2), (3, &"Active UNIX domain sockets".to_string(), 3));

    for (lines, whole) in [(&k, &whole), (&n, &both), (&few, &short)] {
        for cut in 1..lines.len() {
            let (a, b) = lines.split_at(cut);
            assert_eq!(&tabs(&open(&[], &[a, b])), whole, "cut at {cut}");
        }
        let pieces: Vec<_> = lines.chunks(1).collect();
        assert_eq!(&tabs(&open(&[], &pieces)), whole, "line by line");
    }
}

/// `--table N` shows the tab of the Nth table first, however the lines arrive.
#[test]
fn the_table_asked_for_is_shown_first() {
    let all = cases();
    let lines = |name: &str| all.iter().find(|c| c.name == name).unwrap().lines.clone();
    let cur = |l: &Live| (l.app.groups[0].tabs.len(), l.app.groups[0].cur);
    let (k, n) = (lines("kubectl get all, three tables"), lines("netstat -an, the sockets under the connections"));
    assert_eq!(cur(&open(&["--table", "3"], &[&k])), (3, 2));
    assert_eq!(cur(&open(&["--table", "2"], &[&n])), (2, 1));
    assert_eq!(cur(&open(&["--table", "1"], &[&n])), (2, 0));
    // (a table the input does not have: the first stays)
    assert_eq!(cur(&open(&["--table", "5"], &[&n])), (2, 0));
    let pieces: Vec<_> = n.chunks(1).collect();
    let l = open(&["--table", "2"], &pieces);
    assert_eq!(cur(&l), (2, 1));
    assert_eq!(l.columns(1), ["Proto", "RefCnt", "Flags", "Type", "State", "I-Node", "Path"]);
}

/// Rows of words pushed out of their columns by a long value, one after
/// another, each read as a header could, with the rows under it as its
/// table: without a title over them they are rows.
#[test]
fn rows_pushed_out_of_their_columns_start_no_table() {
    let words = ["alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel"];
    let mut lines = vec![format!("{:<12}{:<12}{:<12}{:<12}", "NAME", "OWNER", "STATE", "NOTE")];
    for i in 0..400usize {
        let w = |k: usize| words[(i * 7 + k * 3 + i / 5) % words.len()];
        lines.push(match i < 40 {
            true => format!("{:<12}{:<12}{:<12}{:<12}", w(0), w(1), w(2), w(3)),
            false => format!("{}longername {:<12}{:<12}{:<12}", w(0), w(1), w(2), w(3)),
        });
    }
    for pieces in [vec![&lines[..]], lines.chunks(7).collect()] {
        let l = open(&[], &pieces);
        assert_eq!((l.app.groups[0].tabs.len(), l.rows(0).len()), (1, 400));
        assert_eq!(l.rows(0)[399].len(), 4);
        assert!(notices(&l).is_empty(), "{:?}", notices(&l));
    }
    let mut out = Vec::new();
    crate::batch::run_inner(&options(&["--no-tui", "-o", "csv"]), &lines, &mut out).ok().unwrap();
    assert_eq!(String::from_utf8(out).unwrap().lines().count(), 401);
}

/// The lines of the next table are rows of the one above until enough of
/// them are in to tell: then they are taken out, and nothing is said of rows
/// that do not match.
#[test]
fn rows_of_the_next_table_are_taken_out() {
    let c = cases().into_iter().find(|c| c.name == "netstat -an, the sockets under the connections").unwrap();
    let mut l = live(&[]);
    l.feed(&c.lines[..25]);
    assert_eq!(l.app.groups[0].tabs.len(), 1);
    assert_eq!(seen(&l).rows.len(), 23, "the lines of the next table are rows for now");
    l.feed(&c.lines[25..]);
    l.finish();
    let s = seen(&l);
    assert_eq!((s.rows.len(), s.skipped), (20, 8));
    assert_eq!(l.app.groups[0].tabs.len(), 2);
    assert!(!notices(&l).iter().any(|n| n.contains("not matching") || n.contains("Switched")), "{:?}", notices(&l));
}

/// A slow stream gives a line or two before the rest.  What they were taken
/// for gives way to what more lines show, the tab says so, and the table of
/// the first reading is not kept.
#[test]
fn a_few_first_lines_are_read_again() {
    let c = cases().into_iter().find(|c| c.name == "no header: the same word in every line").unwrap();
    let mut l = live(&[]);
    l.feed(&c.lines[..1]);
    assert_eq!(seen(&l).delim, "raw", "one line of words is no table");
    l.feed(&c.lines[1..]);
    check(&c, &seen(&l), "the stream still open");
    let said = l.tab(0).flash_text().unwrap_or_default().to_string();
    assert!(said.starts_with(&format!("Read again with {} lines in: ", c.lines.len())), "{said}");
    assert_eq!(l.app.data_of(l.tab(0)).tables.len(), 1);
    l.finish();
    check(&c, &seen(&l), "at its end");
}

/// A tab sorted in the meantime keeps the reading it was sorted in.
#[test]
fn a_tab_changed_by_hand_is_not_read_again() {
    let c = cases().into_iter().find(|c| c.name == "title, csv").unwrap();
    let mut l = live(&[]);
    l.feed(&c.lines[..1]);
    assert_eq!(seen(&l).delim, "raw");
    crate::actions::set_sort(l.app.cur_tab_mut().unwrap().buf.as_mut().unwrap(), Some(("log".into(), true)));
    l.feed(&c.lines[1..]);
    l.finish();
    let s = seen(&l);
    assert_eq!((s.delim.as_str(), s.rows.len()), ("raw", c.lines.len()));
    assert_eq!(l.tab(0).flash_text(), None);
}

/// One line of words is a sentence, in the TUI and without it; one line
/// split by commas or tabs is the header of a table with no rows.
#[test]
fn one_line_of_words_is_no_header() {
    for line in [" 22:24:55 up 1 day,  2:03,  1 user,  load average: 0.00, 0.01, 0.00", "hello world", "Fri Dec 18 22:40:00 MST 2026"] {
        let text = vec![line.to_string()];
        let s = seen(&open(&[], &[&text]));
        assert_eq!((s.delim.as_str(), s.rows), ("raw", vec![vec![line.to_string()]]));
        assert_eq!(batch_agrees(line, &text), "raw");
        // said to be split at its spaces, it is
        let s = seen(&open(&["-d", "space"], &[&text]));
        assert_eq!((s.delim.as_str(), s.rows.len()), ("space", 0));
    }
    for (line, delim, columns) in [
        ("name,age,city", "csv", 3),
        ("name\tage\tcity", "tab", 3),
    ] {
        let s = seen(&open(&[], &[&[line.to_string()]]));
        assert_eq!((s.delim.as_str(), s.columns.len(), s.rows.len()), (delim, columns, 0), "{line}");
    }
}

/// Whitespace written as a regex where a delimiter is asked for means the
/// spaces, not those characters.
#[test]
fn whitespace_as_a_regex_is_the_spaces() {
    for (typed, name) in [(r"\s+", "space"), (r"\s{2,}", "space+"), (r"\s\s+", "space+")] {
        assert_eq!(crate::ingest::parse_delimiter_input(typed).unwrap().display(), name, "{typed}");
    }
    let text: Vec<String> = ["a b c", "1 2 3", "4 5 6"].map(String::from).to_vec();
    let mut l = open(&["-d", "raw"], &[&text]);
    do_switch(&mut l.app, r"\s+");
    l.turn();
    let s = seen(&l);
    assert_eq!((s.delim.as_str(), s.columns, s.rows.len()), ("space", vec!["a".to_string(), "b".into(), "c".into()], 2));
    let s = seen(&open(&["-d", r"\s+"], &[&text]));
    assert_eq!((s.delim.as_str(), s.rows.len()), ("space", 2));
    let mut out = vec![];
    assert!(crate::batch::run_inner(&options(&["--no-tui", "-d", r"\s+", "-o", "csv"]), &text, &mut out).is_ok());
    assert_eq!(String::from_utf8(out).unwrap().lines().collect::<Vec<_>>(), ["a,b,c", "1,2,3", "4,5,6"]);
}

/// Once a first batch of lines is in, the reading stands: a row that does
/// not fit it is left out, as it is in a file.
#[test]
fn a_full_first_batch_is_not_read_again() {
    let mut lines: Vec<String> = vec!["a,b,c".into()];
    lines.extend((0..crate::ingest::FIRST_BATCH_LINES).map(|i| format!("{i},x,y")));
    let mut l = live(&[]);
    l.feed(&lines);
    l.feed(&["these words are not a row of it at all"]);
    l.feed(&["and neither are these, nor these, nor these, nor these"]);
    let s = seen(&l);
    assert_eq!((s.delim.as_str(), s.rows.len(), s.skipped), ("csv", crate::ingest::FIRST_BATCH_LINES, 2));
    assert_eq!(l.tab(0).flash_text(), None);
}

/// A stack trace at the start does not hide the log under it.  Fewer lines
/// than a first batch are read again as the log comes; a whole first batch
/// that came out raw is looked at once more, when twice as many lines are in.
#[test]
fn a_log_under_a_stack_trace_is_found() {
    const FIRST: usize = crate::ingest::FIRST_BATCH_LINES;
    let trace: Vec<String> = (0..FIRST)
        .map(|i| match i % 5 {
            0 => format!("org.springframework.dao.DataAccessResourceFailureException: Failed to acquire connection {i} from pool"),
            3 => "Caused by: java.sql.SQLTransientConnectionException: HikariPool-1 - Connection is not available".to_string(),
            _ => format!("    at com.acme.payments.OrderService.step{i}(OrderService.java:{})", 80 + i),
        })
        .collect();
    let log = |i: usize| {
        format!("2026-12-17 09:57:{:02}.338  INFO 1 --- [7891-399] c.a.p.OrderService                            : Order #{i} confirmed", i % 60)
    };
    let named = |l: &Live| l.tab(0).parse.name.clone().unwrap_or_default();
    for ahead in [5, 10] {
        let mut l = live(&[]);
        l.feed(&trace[..ahead]);
        assert_eq!(seen(&l).delim, "raw");
        let mut n = ahead;
        while named(&l).is_empty() && n < 2 * FIRST {
            l.feed_now(&[log(n)]);
            n += 1;
        }
        assert!(named(&l).contains("Spring"), "{ahead} lines of trace, {n} lines in: {:?}", named(&l));
        assert!(l.tab(0).redetect.is_none(), "a log format is not looked at again");
        assert_eq!(seen(&l).rows.len(), n - ahead);
    }
    // a first batch in full
    let mut l = live(&[]);
    let mut lines = trace[..9].to_vec();
    lines.extend((0..FIRST - 9).map(log));
    l.feed(&lines);
    assert_eq!(seen(&l).delim, "raw");
    for n in FIRST..2 * FIRST - 1 {
        l.feed_now(&[log(n)]);
        assert_eq!(named(&l), "", "{} lines in", n + 1);
    }
    l.feed_now(&[log(0)]);
    assert!(named(&l).contains("Spring"), "{:?}", named(&l));
}

/// `--no-tui` reads a file as the TUI does.
#[test]
fn batch_mode_agrees() {
    each(|c| assert_eq!(batch_agrees(c.name, &c.lines), c.delim));
}

/// Checks that `--no-tui` gives the table the TUI shows of these lines, and
/// returns the delimiter the TUI read them by.
fn batch_agrees(name: &str, text: &[String]) -> String {
    let mut out = vec![];
    let r = crate::batch::run_inner(&options(&["--no-tui", "-o", "csv"]), text, &mut out);
    assert!(r.is_ok(), "{name}");
    let out = String::from_utf8(out).unwrap();
    let s = seen(&open(&[], &[text]));
    if s.delim == "raw" {
        assert_eq!(out.lines().collect::<Vec<_>>(), text, "{name}");
        return s.delim;
    }
    let got: Vec<Vec<String>> =
        out.lines().map(|l| crate::pyfmt::py_csv_row_cow(l).into_iter().map(|c| c.into_owned()).collect()).collect();
    assert_eq!(got[0], s.columns, "{name}");
    assert_eq!(got.len() - 1, s.rows.len(), "{name}: rows");
    for (i, (g, t)) in got[1..].iter().zip(&s.rows).enumerate() {
        assert_eq!(g, t, "{name}: row {}", i + 1);
    }
    s.delim
}

/// Logs are read by their format in `--no-tui` as they are in the TUI:
/// the same columns and the same rows, for every log there is to try.
#[test]
fn batch_mode_reads_logs_as_the_tui_does() {
    let root = env!("CARGO_MANIFEST_DIR");
    let mut by_format = 0;
    let mut tried = vec![];
    for dir in ["tests/golden/inputs", "example_data"] {
        let mut files: Vec<_> = std::fs::read_dir(format!("{root}/{dir}")).unwrap().map(|e| e.unwrap().path()).collect();
        files.sort();
        for f in files {
            let name = f.file_name().unwrap().to_string_lossy().into_owned();
            // one read of a file is the TUI's first batch: larger files are fed in pieces
            let small = f.metadata().is_ok_and(|m| m.is_file() && m.len() < 1 << 20);
            let Some(text) = small.then(|| std::fs::read_to_string(&f).ok()).flatten() else { continue };
            // a JSON document over several lines is put together by the reader, and
            // lines of JSON with other keys than the first are another matter
            if text.trim().is_empty() || name.ends_with(".json") || name.ends_with(".jsonl") {
                continue;
            }
            by_format += usize::from(batch_agrees(&name, &lines(&text)).starts_with("regex"));
            tried.push(name);
        }
    }
    assert!(by_format >= 5, "{by_format} of {tried:?} read by a log format");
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

/// A value wider than its column is not cut where the columns start: in a
/// row the columns were not taken from (the sample is the first, middle and
/// last lines; the first twenty for `--no-tui`), and in one they were, where
/// the columns are those of the other rows.
#[test]
fn a_value_wider_than_its_column_is_kept_whole() {
    let table = |head: &[&str], row: &dyn Fn(usize) -> String| -> Vec<String> {
        head.iter().map(|l| l.to_string()).chain((0..60).map(row)).collect()
    };
    let cells = |c: &[&str]| c.iter().map(|c| c.to_string()).collect::<Vec<_>>();
    for (a, b) in [(40, 44), (2, 3), (0, 29), (3, 59)] {
        // `netstat -tuln`: an address too long pushes the rest of its row
        // right; two of them in a row, each by as much as it is too long
        let netstat = |titled: bool, two: bool| {
            let title = ["Active Internet connections (only servers)"];
            let head = ["Proto Recv-Q Send-Q Local Address           Foreign Address         State      "];
            table(&[&title[..usize::from(titled)], &head[..]].concat(), &|i| {
                let (proto, local, state) = match i {
                    _ if i == a => ("tcp6", "2001:db8:85a3::8a2e:370:7334:8443".to_string(), "LISTEN"),
                    _ if i == b => ("udp6", "fe80::215:5dff:fe3a:68b1:546".to_string(), ""),
                    _ if i % 3 == 2 => ("udp", format!("127.0.0.{i}:{}", 5000 + i), ""),
                    _ => ("tcp", format!("127.0.0.{i}:{}", 8000 + i), "LISTEN"),
                };
                let foreign = match i {
                    _ if i == a && two => "2001:db8:85a3::8a2e:370:7335:51234",
                    _ if i == a || i == b => ":::*",
                    _ => "0.0.0.0:*",
                };
                format!("{proto:<5} {:>6} {:>6} {local:<23} {foreign:<23} {state:<11}", 0, 0)
            })
        };
        // `lsblk`: sizes are written to the right, and one is wider than the others
        let lsblk = table(&["NAME   MAJ:MIN RM   SIZE RO TYPE MOUNTPOINTS"], &|i| {
            let size = if i == a || i == b { "931.5G".to_string() } else { format!("{}G", i % 50 + 10) };
            let (kind, mount) = if i % 3 == 0 && i != a && i != b { ("disk", String::new()) } else { ("part", format!("/mnt/data {i}")) };
            format!("{:<6} {:>3}:{:<3} {:>2} {size:>6} {:>2} {kind:<4} {mount}", format!("sd{i}"), 8, i, 0, 0).trim_end().to_string()
        });
        // a status too long, beside an empty cell; a name too long, before a value of two words
        let plain = table(&["NAME      STATUS    NOTE          AGE"], &|i| {
            let name = if i == b { format!("a-long-name-{i}") } else { format!("web-{i}") };
            let status = if i == a { "Terminating" } else { "Running" };
            let note = if i % 4 == 0 && i != b || i == a { "" } else { "first boot" };
            format!("{name:<9} {status:<9} {note:<13} 10d")
        });
        // `conda list`: two spaces apart, but for the row with a name too long
        let conda = table(&["Name                    Version          Build            Channel"], &|i| {
            let name = if i == a || i == b { format!("a-very-long-package-name-{i}") } else { format!("pkg{i}") };
            format!("{name:<23} {:<16} {:<16} conda-forge", format!("1.{i}.0"), "py311_0")
        });
        let (tcp, udp) = (["tcp6", "0", "0", "2001:db8:85a3::8a2e:370:7334:8443", ":::*", "LISTEN"], ["udp6", "0", "0", "fe80::215:5dff:fe3a:68b1:546", ":::*", ""]);
        let two = ["tcp6", "0", "0", "2001:db8:85a3::8a2e:370:7334:8443", "2001:db8:85a3::8a2e:370:7335:51234", "LISTEN"];
        let (at_a, at_b) = (format!("/mnt/data {a}"), format!("/mnt/data {b}"));
        let expected = [
            ("netstat", netstat(true, false), "space", 1, cells(&tcp), cells(&udp)),
            ("netstat, no title", netstat(false, false), "space", 0, cells(&tcp), cells(&udp)),
            ("netstat, two in a row", netstat(true, true), "space", 1, cells(&two), cells(&udp)),
            ("lsblk", lsblk, "space", 0, cells(&[&format!("sd{a}"), &format!("8:{a}"), "0", "931.5G", "0", "part", &at_a]), cells(&[&format!("sd{b}"), &format!("8:{b}"), "0", "931.5G", "0", "part", &at_b])),
            ("plain", plain, "space+", 0, cells(&[&format!("web-{a}"), "Terminating", "", "10d"]), cells(&[&format!("a-long-name-{b}"), "Running", "first boot", "10d"])),
            // (with a row of three among those looked at, the rows are not
            // all two spaces apart: split at one, into as many as the header)
            ("conda", conda, if a == 40 { "space+" } else { "space" }, 0, cells(&[&format!("a-very-long-package-name-{a}"), &format!("1.{a}.0"), "py311_0", "conda-forge"]), cells(&[&format!("a-very-long-package-name-{b}"), &format!("1.{b}.0"), "py311_0", "conda-forge"])),
        ];
        for (name, lines, delim, above, first, second) in expected {
            let name = format!("{name}, rows {a} and {b}");
            let s = seen(&open(&[], &[&lines]));
            assert_eq!(s.delim, delim, "{name}");
            assert_eq!((s.rows.len(), s.above, s.skipped), (60, above, 0), "{name}");
            assert_eq!((&s.rows[a], &s.rows[b]), (&first, &second), "{name}");
            // the other rows are cut as they were
            assert!(s.rows.iter().all(|r| r.len() == s.columns.len() && !r[0].contains(' ')), "{name}");
            let mut out = vec![];
            assert!(crate::batch::run_inner(&options(&["--no-tui", "-o", "csv"]), &lines, &mut out).is_ok(), "{name}");
            let out = String::from_utf8(out).unwrap();
            let got: Vec<Vec<String>> = out.lines().map(|l| crate::pyfmt::py_csv_row_cow(l).into_iter().map(|c| c.into_owned()).collect()).collect();
            assert_eq!(got[1..], s.rows, "{name}: --no-tui");
        }
    }
}

/// A saved view or session reads the lines as they were read: in a tab that
/// has just inferred the same, and in one that reads them otherwise.
#[test]
fn a_saved_tab_is_read_as_it_was() {
    each(|c| {
        let l = open(&[], &[&c.lines]);
        let before = seen(&l);
        let t = l.app.cur_tab().unwrap();
        let state = crate::sessions::capture_tab(t, l.app.data_of(t), false);
        let saved = crate::sessions::state_to_value(&state);
        let state = crate::sessions::state_from_value(&saved).unwrap();
        for from in ["", "raw", ",", "space"] {
            let mut l = open(&[], &[&c.lines]);
            if !from.is_empty() {
                do_switch(&mut l.app, from);
            }
            let g = l.app.cur_group;
            let ti = l.app.groups[g].cur;
            let left = crate::sessions::apply_to(&mut l.app, g, ti, &state);
            assert_eq!(left, Vec::<String>::new(), "{}: from {from:?}", c.name);
            assert_eq!(seen(&l), before, "{}: from {from:?}", c.name);
        }
    });
}

/// `D` puts the delimiter that was inferred first, also among the log formats. Of raw lines
/// the most likely delimiters may stand above `raw` (` ` and `  ` often split
/// alike): few lines say little.
#[test]
fn the_inferred_delimiter_is_listed_first() {
    each(|c| {
        let mut l = open(&[], &[&c.lines]);
        let all = crate::layout::line_delimiters(&l.app, &[]);
        let percent = |d: &str| d.split_once('%').unwrap().0.parse::<u32>().unwrap();
        assert!(all.is_sorted_by(|a, b| percent(&a.1) >= percent(&b.1)), "{}: {all:?}", c.name);
        let current = all.iter().position(|o| o.1.ends_with("(current)")).expect("the one in use");
        assert!(current == 0 || c.delim == "raw" && current <= 2, "{}: {all:?}", c.name);
        for _ in 0..3 {
            assert_eq!(crate::layout::line_delimiters(&l.app, &[]), all, "{}", c.name);
        }
        let (all, formats) = crate::layout::line_choices(&l.app, &[]);
        let first = &all[0].0;
        let name = match formats.get(first) {
            Some(_) => first.clone(),
            None => crate::ingest::parse_delimiter_input(first).unwrap().display().to_string(),
        };
        assert!(name.starts_with(c.delim) || c.delim == "raw", "{}: D starts with {first} ({name})", c.name);
    });
}

/// A table drawn with borders is rated by its cells: the lines drawn in it
/// do not count against the bar, nor what is outside it as columns.
#[test]
fn a_drawn_table_is_rated_by_its_cells() {
    for c in cases().iter().filter(|c| c.name.contains("drawn") || c.name.contains("markdown")) {
        let l = open(&[], &[&c.lines]);
        let first = crate::layout::line_delimiters(&l.app, &[]).remove(0);
        assert_eq!(first, (c.delim.to_string(), "98%: 3 columns (current)".to_string()), "{}", c.name);
    }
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

fn lines(text: &str) -> Vec<String> {
    text.lines().map(str::to_string).collect()
}

/// Keys as the golden cases name them, with a space between.
fn keys(l: &mut Live, keys: &str) {
    for k in keys.split(' ') {
        l.app.on_event(crossterm::event::Event::Key(crate::golden::key_event(k)));
    }
    l.turn();
}

fn notices(l: &Live) -> Vec<String> {
    l.app.toasts.iter().map(|t| t.text.clone()).collect()
}

/// `d` on the column called `column`, keeping the names it gives.
fn split(l: &mut Live, column: &str, by: &str) {
    let at = seen(l).columns.iter().position(|c| c == column).expect("the column");
    l.app.cur_tab_mut().unwrap().col = at;
    crate::actions::apply_column_delimiter(&mut l.app, by);
    if l.app.prompt.is_some() {
        keys(l, "escape");
    }
    l.turn();
}

fn table(l: &Live) -> (Vec<String>, Vec<Vec<String>>) {
    let s = seen(l);
    (s.columns, s.rows)
}

fn row(cells: &[&str]) -> Vec<String> {
    cells.iter().map(|c| c.to_string()).collect()
}

/// A table without a header says so, and only then.
#[test]
fn a_table_without_a_header_says_so() {
    for c in without_a_header() {
        let l = open(&[], &[&c.lines]);
        assert!(notices(&l).iter().any(|n| n == crate::ingest::NO_HEADER), "{}: {:?}", c.name, notices(&l));
    }
    for c in with_a_header_like_a_row() {
        let l = open(&[], &[&c.lines]);
        assert!(!notices(&l).iter().any(|n| n == crate::ingest::NO_HEADER), "{}: {:?}", c.name, notices(&l));
    }
}

/// The header is looked for again when the delimiter is chosen: lines read
/// raw and then split are the table they are when split at once.
#[test]
fn a_switch_finds_no_header_as_a_load_does() {
    for c in without_a_header().into_iter().chain(with_a_header_like_a_row()) {
        let loaded = seen(&open(&[], &[&c.lines]));
        let mut l = open(&["-d", "raw"], &[&c.lines]);
        assert_eq!(seen(&l).rows.len(), c.lines.len(), "{}", c.name);
        do_switch(&mut l.app, if c.delim == "csv" { "," } else if c.delim == "tab" { "\\t" } else { c.delim });
        assert_eq!(seen(&l), loaded, "{}", c.name);
        check(&c, &seen(&l), "switched to");
    }
}

/// The names of a table without a header are numbers, not its first row:
/// they sort, filter and count as any column, and the first row is counted.
#[test]
fn the_first_row_of_a_table_without_a_header_is_data() {
    let text = lines("3,c\n1,a\n2,b\n1,a");
    let mut out = vec![];
    let r = crate::batch::run_inner(&options(&["--no-tui", "-o", "csv", "-s", "col1=asc", "-u", "col2"]), &text, &mut out);
    assert!(r.is_ok());
    assert_eq!(String::from_utf8(out).unwrap().lines().collect::<Vec<_>>(), ["col1,col2", "1,a", "2,b", "3,c"]);
}

const NAMED: &str = "name,age\nAlice,30\nBob,25\nCy,41";
const BARE: &str = "3,c\n1,a\n2,b\n1,a";

/// `--header` and `--no-header` are taken at their word, whatever the lines
/// look like, in the TUI and in `--no-tui`; and nothing is said of what
/// was not found but given.
#[test]
fn the_first_line_is_what_it_is_said_to_be() {
    // (lines, flag, columns, rows, first row)
    let said: [(&str, &str, [&str; 2], usize, [&str; 2]); 4] = [
        (NAMED, "--no-header", ["col1", "col2"], 4, ["name", "age"]),
        (NAMED, "--header", ["name", "age"], 3, ["Alice", "30"]),
        (BARE, "--no-header", ["col1", "col2"], 4, ["3", "c"]),
        (BARE, "--header", ["3", "c"], 3, ["1", "a"]),
    ];
    for (text, flag, columns, rows, first) in said {
        let text = lines(text);
        let l = open(&[flag], &[&text]);
        let s = seen(&l);
        assert_eq!((s.columns.clone(), s.rows.len(), s.rows[0].clone()), (row(&columns), rows, row(&first)), "{flag}");
        assert!(!notices(&l).iter().any(|n| n == crate::ingest::NO_HEADER), "{flag}: {:?}", notices(&l));
        // in pieces, and with the delimiter given too
        for args in [&[flag][..], &[flag, "-d", ","]] {
            let l = open(args, &[&text[..2], &text[2..]]);
            assert_eq!(seen(&l), s, "{args:?}");
        }
        let mut out = vec![];
        assert!(crate::batch::run_inner(&options(&["--no-tui", flag]), &text, &mut out).is_ok());
        let out = String::from_utf8(out).unwrap();
        let mut expected = vec![columns.join(",")];
        expected.extend(s.rows.iter().map(|r| r.join(",")));
        assert_eq!(out.lines().collect::<Vec<_>>(), expected, "--no-tui {flag}");
    }
    // a table read by its header, with the header as a row
    let ps = lines("PID  NAME      STATE\n1    systemd   running\n22   sshd      running\n333  cron      sleeping");
    let headed = seen(&open(&[], &[&ps]));
    let l = open(&["--no-header"], &[&ps]);
    let s = seen(&l);
    assert_eq!(s.columns, ["col1", "col2", "col3"]);
    assert_eq!(s.rows[0], ["PID", "NAME", "STATE"]);
    assert_eq!(s.rows[1..], headed.rows);
    // lines with no header line are read as they are
    for flag in ["--header", "--no-header"] {
        let json = lines("{\"a\": 1}\n{\"a\": 2}");
        assert_eq!(seen(&open(&[flag], &[&json])), seen(&open(&[], &[&json])), "{flag}");
        assert_eq!(seen(&open(&[flag, "--raw"], &[&json])).rows.len(), 2, "{flag}");
    }
    use clap::Parser;
    assert!(crate::cli::Args::try_parse_from(["nless", "--header", "--no-header"]).is_err());
}

/// `^` reads the first line the other way, and back; the choice stays when
/// the delimiter is changed, and every line is in the table or its header.
#[test]
fn the_first_line_can_be_read_the_other_way() {
    for (text, found) in [(NAMED, true), (BARE, false)] {
        let text = lines(text);
        let mut l = open(&[], &[&text]);
        let before = seen(&l);
        assert_eq!(before.columns[0] != "col1", found);
        keys(&mut l, "^");
        let other = seen(&l);
        assert_eq!(other.columns[0] != "col1", !found, "{other:?}");
        assert_eq!(other.rows.len() + usize::from(!found), text.len());
        assert_eq!(other, seen(&open(&[if found { "--no-header" } else { "--header" }], &[&text])));
        // it stays through other delimiters
        for d in ["raw", ","] {
            do_switch(&mut l.app, d);
        }
        assert_eq!(seen(&l), other);
        keys(&mut l, "^");
        assert_eq!(seen(&l), before);
        do_switch(&mut l.app, "raw");
        do_switch(&mut l.app, ",");
        assert_eq!(seen(&l), before);
    }
    // the ex commands say which; saying what it is already changes nothing
    let mut l = open(&[], &[&lines(NAMED)]);
    keys(&mut l, "| A l i c e enter");
    crate::exmode::submit(&mut l.app, "header");
    assert_eq!((seen(&l).columns, seen(&l).rows.len()), (row(&["name", "age"]), 1), "the filter is kept");
    crate::exmode::submit(&mut l.app, "noheader");
    assert_eq!((seen(&l).columns, seen(&l).rows.len()), (row(&["col1", "col2"]), 4));
    crate::exmode::submit(&mut l.app, "header");
    assert_eq!(seen(&l), seen(&open(&[], &[&lines(NAMED)])));
    // lines with no header line say so and stay as they are
    let mut l = open(&["--raw"], &[&lines(NAMED)]);
    let before = seen(&l);
    keys(&mut l, "^");
    assert_eq!(seen(&l), before);
    assert!(notices(&l).iter().any(|n| n.contains("no header line")), "{:?}", notices(&l));
}

/// A session saved before a table could be found to have no header reads
/// the first line as the header it was then; one saved since reads it as
/// it was read, found or said.
#[test]
fn a_saved_tab_keeps_its_reading_of_the_first_line() {
    let apply = |l: &mut Live, state: &crate::sessions::BufferState| {
        let g = l.app.cur_group;
        let ti = l.app.groups[g].cur;
        crate::sessions::apply_to(&mut l.app, g, ti, state)
    };
    let saved = |l: &Live| {
        let t = l.app.cur_tab().unwrap();
        let v = crate::sessions::state_to_value(&crate::sessions::capture_tab(t, l.app.data_of(t), false));
        crate::sessions::state_from_value(&v).unwrap()
    };
    let bare = lines(BARE);
    // an old session: no word of the header, and a sort on a column named by the first row
    let mut old = saved(&open(&["--header"], &[&bare]));
    assert!(!old.no_header);
    old.sort_column = Some("3".into());
    let v = crate::sessions::state_to_value(&old);
    assert!(v.get("no_header").is_none(), "a table with a header is saved as it always was");
    let old = crate::sessions::state_from_value(&v).unwrap();
    let mut l = open(&[], &[&bare]);
    assert_eq!(seen(&l).columns, ["col1", "col2"]);
    assert_eq!(apply(&mut l, &old), Vec::<String>::new());
    assert_eq!(seen(&l).columns, ["3", "c"]);
    assert_eq!(seen(&l).rows, [row(&["1", "a"]), row(&["1", "a"]), row(&["2", "b"])]);
    // a header said to be a row, saved and opened again
    let named = lines(NAMED);
    let was = open(&["--no-header"], &[&named]);
    let state = saved(&was);
    assert!(state.no_header);
    for from in ["", "raw", ";"] {
        let mut l = open(&[], &[&named]);
        if !from.is_empty() {
            do_switch(&mut l.app, from);
        }
        assert_eq!(apply(&mut l, &state), Vec::<String>::new(), "from {from:?}");
        assert_eq!(seen(&l), seen(&was), "from {from:?}");
    }
}

/// What was asked of the old columns means nothing for the new ones.
#[test]
fn a_switch_clears_the_sort_the_search_and_the_filters() {
    let mut l = open(&[], &[&lines("name,age,city\nAlice,30,NYC\nBob,25,LA\nCy,41,NYC\nDee,19,NYC")]);
    keys(&mut l, "| N Y C enter");
    keys(&mut l, "s");
    keys(&mut l, "/ C y enter");
    {
        let t = l.app.cur_tab().unwrap();
        let b = t.buf.as_ref().unwrap();
        assert_eq!(b.filters.len(), 1);
        assert_eq!(b.sort, Some(("name".to_string(), false)));
        assert!(t.search.is_some());
        assert_eq!(t.row, 1, "on the row found");
        assert_eq!(seen(&l).rows.len(), 3);
    }
    crate::actions::switch_delimiter(&mut l.app, "raw");
    l.turn();
    let t = l.app.cur_tab().unwrap();
    let b = t.buf.as_ref().unwrap();
    assert!(b.filters.is_empty());
    assert_eq!(b.sort, None);
    assert!(t.search.is_none());
    assert_eq!((t.row, t.col), (0, 0));
    assert_eq!(t.flash_text().as_deref(), Some("Filters cleared — delimiter changed"));
    assert_eq!(seen(&l).rows.len(), 5, "every line, the header too");
}

/// The lines above the first object are kept out of the way, and come back.
#[test]
fn json_starts_at_the_first_object() {
    let text = "starting up\nversion 1.2\n{\"a\": 1, \"b\": \"x\"}\n{\"a\": 2, \"b\": \"y\"}\n{\"a\": 3, \"b\": \"z\"}";
    let mut l = open(&["-d", "raw"], &[&lines(text)]);
    crate::actions::switch_delimiter(&mut l.app, "json");
    l.turn();
    let s = seen(&l);
    assert_eq!((s.delim.as_str(), s.above, s.skipped), ("json", 2, 0));
    assert_eq!(table(&l), (row(&["a", "b"]), vec![row(&["1", "x"]), row(&["2", "y"]), row(&["3", "z"])]));
    assert_eq!(notices(&l), ["2 lines not matching delimiter, skipped (press ~ to view)"]);
    crate::actions::switch_delimiter(&mut l.app, "raw");
    l.turn();
    let s = seen(&l);
    assert_eq!((s.above, s.skipped), (0, 0));
    assert_eq!(s.rows.iter().map(|r| r[0].as_str()).collect::<Vec<_>>(), text.lines().collect::<Vec<_>>());
}

/// A delimiter that cannot be used leaves the table as it is, and says why.
#[test]
fn a_delimiter_that_cannot_be_used_changes_nothing() {
    let mut l = open(&[], &[&lines("a,b,c\n1,2,3\n4,5,6")]);
    let before = seen(&l);
    for (d, says) in [
        ("[invalid", "Invalid regex: "),
        ("(?P<a>x", "Invalid regex: "),
        ("(a", "Invalid regex: "),
        ("json", "Failed to parse JSON logs: no valid JSON found"),
    ] {
        crate::actions::switch_delimiter(&mut l.app, d);
        l.turn();
        assert_eq!(seen(&l), before, "{d}");
        assert!(notices(&l).last().unwrap().starts_with(says), "{d}: {:?}", notices(&l));
        assert!(l.app.prompt.is_none(), "{d}");
    }
    assert_eq!(notices(&l).len(), 4, "one each");
}

/// A regex with groups is one; without groups the text itself is looked for
/// (but for whitespace: `whitespace_as_a_regex_is_the_spaces`).
#[test]
fn a_regex_without_groups_is_taken_as_text() {
    let mut l = open(&[], &[&lines("a\\w+b\\w+c\n1\\w+2\\w+3\n4\\w+5\\w+6")]);
    assert_eq!(seen(&l).delim, "raw");
    crate::actions::switch_delimiter(&mut l.app, r"\w+");
    l.turn();
    assert_eq!(seen(&l).delim, r"\w+");
    assert_eq!(table(&l), (row(&["a", "b", "c"]), vec![row(&["1", "2", "3"]), row(&["4", "5", "6"])]));
    assert!(notices(&l).is_empty());

    let mut l = open(&["-d", "raw"], &[&lines("a b c\n1 2 3\n4 5 6")]);
    crate::actions::switch_delimiter(&mut l.app, r"\w+");
    l.turn();
    assert_eq!(table(&l), (row(&["a b c"]), vec![row(&["1 2 3"]), row(&["4 5 6"])]), "no words are split on");

    crate::actions::switch_delimiter(&mut l.app, r"(?P<x>\d) (?P<y>.*)");
    l.turn();
    let s = seen(&l);
    assert_eq!(s.delim, r"regex((?P<x>\d) (?P<y>.*))");
    assert_eq!((s.columns, s.rows, s.skipped), (row(&["x", "y"]), vec![row(&["1", "2 3"]), row(&["4", "5 6"])], 1));
}

/// `d` on a column: a cell with fewer parts than the others leaves the last
/// ones empty, and a part can be split again.
#[test]
fn a_column_is_split_into_as_many_as_its_longest_cell() {
    let mut l = open(&[], &[&lines("id,path,msg\n1,a/b/c,k:v x:y\n2,d/e,p:q r:s\n3,f,one")]);
    split(&mut l, "path", "/");
    assert_eq!(
        table(&l),
        (
            row(&["id", "path", "msg", "path-1", "path-2", "path-3"]),
            vec![
                row(&["1", "a/b/c", "k:v x:y", "a", "b", "c"]),
                row(&["2", "d/e", "p:q r:s", "d", "e", ""]),
                row(&["3", "f", "one", "f", "", ""]),
            ]
        )
    );
    split(&mut l, "msg", "space");
    split(&mut l, "msg-2", ":");
    let (columns, rows) = table(&l);
    assert_eq!(columns[6..], ["msg-1", "msg-2", "msg-2-1", "msg-2-2"]);
    assert_eq!(rows[0][6..], ["k:v", "x:y", "x", "y"]);
    assert_eq!(rows[1][6..], ["p:q", "r:s", "r", "s"]);
    assert_eq!(rows[2][6..], ["one", "", "", ""]);
    assert_eq!(
        notices(&l),
        [
            "Split \"path\" on \"/\" → path-1, path-2, path-3",
            "Split \"msg\" on ' ' → msg-1, msg-2",
            "Split \"msg-2\" on \":\" → msg-2-1, msg-2-2",
        ]
    );
    let s = seen(&l);
    assert_eq!((s.delim.as_str(), s.skipped), ("csv", 0), "the lines are read as before");
}

#[test]
fn a_column_is_split_by_the_groups_of_a_regex() {
    let mut l = open(&[], &[&lines("id,req\n1,GET /a HTTP/1.1\n2,POST /b HTTP/2\n3,nothing")]);
    split(&mut l, "req", r"(?P<method>\S+) (?P<path>\S+) (?P<proto>\S+)");
    assert_eq!(
        table(&l),
        (
            row(&["id", "req", "method", "path", "proto"]),
            vec![
                row(&["1", "GET /a HTTP/1.1", "GET", "/a", "HTTP/1.1"]),
                row(&["2", "POST /b HTTP/2", "POST", "/b", "HTTP/2"]),
                // no match: the row stays, with nothing in the new columns
                row(&["3", "nothing", "", "", ""]),
            ]
        )
    );
}

#[test]
fn a_column_of_json_is_split_by_its_keys() {
    let text = "id\tdata\n1\t{\"key1\": \"a\", \"key2\": 1}\n2\t{\"key1\": \"b\"}\n3\tnot json";
    let mut l = open(&[], &[&lines(text)]);
    assert_eq!(seen(&l).delim, "tab");
    split(&mut l, "data", "json");
    let (columns, rows) = table(&l);
    assert_eq!(columns, ["id", "data", "data.key1", "data.key2"]);
    assert_eq!(rows[0][2..], ["a", "1"]);
    assert_eq!(rows[1][2..], ["b", ""], "a key the object does not have");
    assert_eq!(rows[2][2..], ["", ""], "no object");
}

#[test]
fn raw_lines_are_split_as_a_column() {
    let mut l = open(&["-d", "raw"], &[&lines("a b c\nd e f\ng h")]);
    split(&mut l, "log", "space");
    assert_eq!(
        table(&l),
        (
            row(&["log", "log-1", "log-2", "log-3"]),
            vec![row(&["a b c", "a", "b", "c"]), row(&["d e f", "d", "e", "f"]), row(&["g h", "g", "h", ""])]
        )
    );
    assert_eq!(seen(&l).delim, "raw");
}

/// `kubectl get pods -w`: a restart with its age (`4584 (3m4s ago)`) comes
/// when the columns are already known, and is one cell of them.
#[test]
fn a_cell_of_several_words_arriving_later_is_one_cell() {
    let mut l = live(&[]);
    l.feed(&[PODS[0], PODS[1], PODS[3]]);
    let s = seen(&l);
    assert_eq!((s.delim.as_str(), s.rows.len()), ("space+", 2));
    assert_eq!(s.columns, PODS_COLUMNS);
    l.feed(&[PODS[2]]);
    l.finish();
    let s = seen(&l);
    assert_eq!(s.rows[2], ["kube-system", "coredns-5d78c9869d-xyz34", "1/1", "Running", "4584 (3m4s ago)", "10d"]);
    assert_eq!((s.rows.len(), s.skipped), (3, 0));
}
