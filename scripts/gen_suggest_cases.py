"""Dump Python suggestion-provider outputs for the Rust differential test
(src/suggest.rs `suggest_diff`). Run from a
checkout of the python-1.x branch:

    cd ../nless-python && poetry run python ../nothing-less/scripts/gen_suggest_cases.py /tmp/x/cases.json
    NLESS_SUGGEST_DIFF=/tmp/x/cases.json cargo test --release suggest_diff -- --ignored --nocapture

Creates a filesystem fixture `fsfix/` next to the output file."""
import json, os, random, sys, shutil
from types import SimpleNamespace

from nless import suggestions as S

if len(sys.argv) != 2:
    sys.exit("usage: cd <python-1.x checkout> && poetry run python gen_suggest_cases.py OUT.json")
OUT = os.path.abspath(sys.argv[1])
FIX = os.path.join(os.path.dirname(OUT), "fsfix")
rng = random.Random(1234)

# ---- filesystem fixture ----
shutil.rmtree(FIX, ignore_errors=True)
os.makedirs(FIX)
def touch(p):
    p = os.path.join(FIX, p); os.makedirs(os.path.dirname(p), exist_ok=True); open(p, "w").close()
for f in ["Alpha.txt", "alpha2.csv", "beta/inner.txt", "beta/Inner2.txt", "beta/sub/x", ".hidden",
          "Data Dir/d.txt", "data.json", "zeta", "über.txt", "Zulu.TXT", "_under"]:
    touch(f)
for i in range(25):
    touch(f"f{i:02d}.log")
os.symlink("beta", os.path.join(FIX, "link_to_beta"))
os.symlink("nowhere", os.path.join(FIX, "broken"))
os.chdir(FIX)

def prefixes(*ss):
    out = []
    for s in ss:
        out += [s[:i] for i in range(len(s) + 1)]
    return out

def rand_inputs(alphabet, n, maxlen=8):
    return ["".join(rng.choice(alphabet) for _ in range(rng.randint(0, maxlen))) for _ in range(n)]

def run(kind, config, provider, inputs):
    seen, cases = set(), []
    for inp in inputs:
        if inp in seen:
            continue
        seen.add(inp)
        out = provider.get_suggestions(inp)
        desc = {}
        if hasattr(provider, "get_description"):
            items = list(out)
            if kind == "exmode":
                items += S.ExModeSuggestionProvider.COMMANDS + ["nope", ""]
            if kind == "timewindow":
                items += ["off", "ts 5m+", "x -> ", "x -> UTC>", "x -> UTC>US/Eastern iso", "x -> weird", "5m ", " ", "", "a b c 1h"]
            for it in items:
                desc[it] = provider.get_description(it)
        cases.append({"input": inp, "output": out, "descriptions": desc})
    return {"kind": kind, "config": config, "cases": cases}

providers = []

# ---- history ----
hist_sets = [[], ["foo", "bar"], ["apple", "banana", "apricot"], ["search foo", "foo search", "foobar"],
             ["Hello", "HELLO", "hello"], ["a", "b", "a", "c"], ["x y", "ÜBER", "über", "straße", "İstanbul"]]
for h in hist_sets:
    ins = ["", "a", "A", "ap", "foo", "hel", "o", " ", "x", "über", "Ü", "ss", "i", "zzz"] + rand_inputs("abfoxlHE ", 20, 4)
    providers.append(run("history", {"history": h}, S.HistorySuggestionProvider(h), ins))

# ---- static ----
static_sets = [(["csv", "tsv", "raw"], ["tsv", "raw"]), ([], ["a", "b", "a", "c"]),
               ([f"opt{i}" for i in range(30)], ["h1", "opt3", "h2", "h1"]),
               ([",", "\\t", "space", "space+", "|", ";", ":", "raw"], ["\\s+", "x", "raw"])]
for o, h in static_sets:
    ins = ["", "s", "sv", "a", "opt", "opt1", "1", "h", ",", "\\", "sp", "SPACE", "+", "zz"] + rand_inputs("ascvt1o\\+", 20, 4)
    providers.append(run("static", {"options": o, "history": h}, S.StaticSuggestionProvider(o, history=h), ins))

# ---- column delimiter ----
cells = ["", "a,b,c", "a|b|c|d|e|f", "x=1 y=2 z=3", 'k="a b", j=\'c\' m=3', '{"a": 1, "b": [1,2], "a": 3}',
         '[1, 2, 3]', '[1]', '{}', '[]', '"str"', '{"a":1', 'NaN', '[NaN, Infinity, -Infinity]',
         '{"k1":1,"k2":2,"k3":3,"k4":4,"k5":5,"k6":6,"k7":7}', "1.2.3.4", "a\tb\tc", "a; b ; ;c",
         "host=a.b-c path=/x|y", "key:val", "  ", "a,b|c;d:e.f\tg", "a=1", "[1, 2, ]", '{"a": tru}',
         ' [ 1 , "x\\u00e9" ] ', '{"\\ud83d\\ude00": 1, "x": 2}', "1.5e10", "-0", "01", "[1e5, -2.5E-3, 0.1]",
         "p1|p2|p3|p4|p5", "a=1,b=2,c=3,d=4,e=5,f=6"]
for cell in cells:
    for h in ([], ["x", ";", "y", "x"]):
        ins = ["", "j", "k", ",", "|", "\\", "s", "SP", "t", "a", "x", ":", ";", ".", "r"]
        providers.append(run("coldelim", {"cell": cell, "history": h}, S.ColumnDelimiterSuggestionProvider(cell, h), ins))

# ---- time window ----
tz = S.TimeWindowSuggestionProvider._get_all_tz()
for dt in ([], ["timestamp"], ["timestamp", "Time Col", "ts"]):
    opts = ["off", "30s", "1m", "5m", "5m+", "15m", "15m+", "1h", "1h+"]
    for col in dt:
        for dur in ["5m", "5m+", "15m", "15m+", "1h", "1h+"]:
            opts.append(f"{col} {dur}")
    ins = ["", "5", "5m", "1h+", "t", "T", "timestamp", "timestamp ", "ts ", "ts", "Time", "Time Col ",
           "o", "+", "m", "timestamp 5", "x -> ", "timestamp -> ", "timestamp -> i", "timestamp -> e",
           "timestamp -> %", "timestamp -> %Y", "timestamp -> u", "timestamp -> US", "timestamp -> US/",
           "timestamp -> US/E", "timestamp -> eastern", "timestamp -> UTC>", "timestamp -> UTC>US",
           "timestamp -> UTC>US/Pacific", "timestamp -> UTC>US/Pacific ", "timestamp -> UTC>US/Pacific %",
           "timestamp -> UTC>US/Pacific  ep", "timestamp ->  UTC > Asia", "timestamp -> >", "timestamp -> > ",
           "a -> b -> c", " ts -> iso", "timestamp -> Europe/", "timestamp -> europe/l", "timestamp -> ber",
           "timestamp -> s", "timestamp -> rel", "timestamp -> UTC>bad zone", "timestamp ->", "timestamp->x",
           "timestamp -> \t", "timestamp -> UTC>\tx", "t -> a"]
    ins += prefixes("timestamp -> America/New_York>Europe/London %H:%M:%S")
    providers.append(run("timewindow", {"options": opts, "dt_cols": dt}, S.TimeWindowSuggestionProvider(opts, dt), ins))

# ---- pipe ----
for o in (["timestamp", "level", "message", "Level2", "host"], [f"c{i}" for i in range(30)], []):
    ins = ["", "l", "L", "level|", "level|l", "Level|", " level |", "level||", "|", "e", "timestamp|level|",
           "x|", "a|b|", "c1|c", "c1|c2|", " l", "level| l", "LEVEL2|level"] + rand_inputs("leth|cs1 ", 25, 6)
    providers.append(run("pipe", {"options": o}, S.PipeSeparatedSuggestionProvider(o), ins))

# ---- column values ----
for vals in (["error", "warn", "info", "Error code", "debug", "ERR"], [f"v{i}" for i in range(50)] + ["xv", "vX"], []):
    ins = ["", "e", "E", "err", "r", "v", "v1", "x", "info", " ", "zz"] + rand_inputs("erviox1 ", 20, 4)
    providers.append(run("colvalue", {"values": vals}, S.ColumnValueSuggestionProvider(vals), ins))

# ---- file paths ----
fp_ins = ["", "a", "A", "al", "Alp", "beta", "beta/", "beta/i", "beta/I", "beta/inner", "./beta/", "./b", "beta//",
          "beta/./", "./", ".", "..", "nope/", "nope/x", "f", "f1", "F2", "Data", "Data Dir/", "Data Dir/d",
          "link_to_beta/", "link_to_beta/s", "broken", "br", ".h", "~", "~/", "zeta/", "zeta/x", "ü", "Ü", "z",
          "beta/sub/", "beta/sub", "_", "f2", "x", ".//beta"]
providers.append(run("filepath", {"base": FIX}, S.FilePathSuggestionProvider(), fp_ins))

# ---- shell ----
exes = sorted(["ls", "less", "lsof", "LSB", "grep", "git", "gzip", "kubectl", "python3", "py"] + [f"l{i}" for i in range(30)])
for h in ([], ["ls -la", "git status", "grep foo bar", "ls -la"]):
    p = S.ShellCommandSuggestionProvider(h)
    p._scan_thread.join()
    p._executables = exes
    ins = ["", "l", "L", "ls", "ls ", "ls -", "g", "gi", "git s", "p", "z", " ", "foo", "l1"] + rand_inputs("lsgi -p", 20, 5)
    providers.append(run("shell", {"history": h, "executables": exes}, p, ins))

# ---- ex mode ----
columns = [("timestamp", False), ("level", False), ("message", False), ("multi word col", False), ("secret", True),
           ("response time", False), ("sum(amount)", False), ("count", False), ("amount", False), ("dept", False),
           ("host", False), ("latency", False), ("a.b", False), ("Status", False), ("über", False), ("Level", False)]
rows = [["2024-01-01", "INFO", "hello", "x y", "s1", "5", "10", "1", "100", "eng", "web1", "120", "q", "200", "ü", "L"],
        ["2024-01-02", " error ", "bye", "", "s2", "7", "", "2", "250", "Sales", "web2", "80", "", "404"],
        ["2024-01-03", "INFO", "Hello", "x y", "s3", "", "", "3", "", "eng", "db", "900", "r", "500", "Ü", "l"],
        ["2024-01-04", "warn", "", "z", "secretval"],
        ["2024-01-05"]]
themes = ["monokai", "default", "Dracula", "nord", "solarized-dark", "gruvbox"]
keymaps = ["vim", "emacs", "default", "Less"]

class Buf:
    current_columns = [SimpleNamespace(name=n, hidden=h) for n, h in columns]
    displayed_rows = rows
app = SimpleNamespace(_get_current_buffer=lambda: Buf())
ex = S.ExModeSuggestionProvider(app)
ex._theme_names = lambda: sorted(themes)
ex._keymap_names = lambda: sorted(keymaps)
ex_ins = ["", " ", "  ", "s", "S", "so", "sort", "sort ", "sort ti", "sort TI", "sort timestamp", "sort timestamp ",
          "sort timestamp d", "sort timestamp D", "sort Timestamp a", "sort multi", "sort \"multi word col\" ",
          "sort secret ", "sort nope ", "sort  level  ", "Sort level ", "type ", "type l", "type level ",
          "type level n", "type level  d", "type level x", "bucket ", "bucket t", "bucket timestamp ",
          "bucket timestamp 1", "bucket _arr", "bucket _arrival ", "bucket count ", "bucket sum(amount) ",
          "filter ", "filter l", "filter level", "filter level ", "filter level i", "filter level E",
          "filter LEVEL ", "f level ", "e level  in", "exclude message h", "filter secret ", "filter secret s",
          "filter multi ", "filter nope ", "filter status 4", "filter über ", "F level ",
          "agg ", "agg m", "agg M", "agg sum(", "agg sum(a", "agg sum(amount), d", "agg sum(amount)", "agg sum(amount),",
          "agg sum(amount),  avg(", "aggregate min(l", "agg x(", "agg sum(c", "agg sum(amount), avg(de",
          "where ", "where la", "where latency > 5 && re", "where latency > 5 && ", "where latency > 5",
          "where (", "where (l", "where 1l", "where a.", "where x-", "where L", "let secs", "let secs = h",
          "let secs = ", "let secs =", "let x = (", "add-column y = am", "addcol z = s", "let = l",
          "where latency>5&&ho", "where `resp", "cols ", "cols t", "cols level|", "cols level|m", "columns ",
          "columns l", "cols all", "cols level| ", "set", "set ", "set t", "set th", "set theme", "set theme ",
          "set theme d", "set theme D", "set keymap ", "set keymap v", "set KEYMAP e", "set foo ", "set theme  m",
          "w", "w ", "w a", "w beta/", "write beta/i", "o ", "open f1", "o nope/", "delim", "delim ",
          "delim s", "delim space", "delim \\", "delim S", "delimiter r", "foobar ", "q", "q!", "q ", "help",
          "m", "mark", "mark ", "d", "del", "delm", "wh", "x", "s/", "s/a/b/", "clear", "c", "recipe ",
          "\tsort", " sort", "sort\t", "sort\tl", "filter\tlevel ", "where\tla", "set\ttheme ", "agg\tsum(a",
          "type \"multi word col\" ", "Where La", "LET x = l"]
ex_ins += prefixes("where latency > 500 && status != 200 && host", "agg sum(amount), avg(latency), distinct(host)",
                   "filter level error", "sort timestamp desc", "bucket timestamp 15m", "set keymap emacs",
                   "cols level|message|host", "type latency numeric")
ex_ins += rand_inputs("sortfilewhagcm ()|,=", 150, 10)
providers.append(run("exmode", {"columns": [{"name": n, "hidden": h} for n, h in columns], "rows": rows,
                                "themes": themes, "keymaps": keymaps, "base": FIX}, ex, ex_ins))

doc = {"timezones": tz, "providers": providers}
with open(OUT, "w") as f:
    json.dump(doc, f, ensure_ascii=False)
n = sum(len(p["cases"]) for p in providers)
d = sum(len(c["descriptions"]) for p in providers for c in p["cases"])
print(f"wrote {OUT}: {len(providers)} provider configs, {n} inputs, {d} descriptions")
