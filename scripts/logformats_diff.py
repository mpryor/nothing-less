"""Dump Python logformats detection/inference results for the Rust differential test."""

import json
import random
import sys

import nless.logformats as lf


def fnv(s: str) -> int:
    h = 0xCBF29CE484222325
    for b in s.encode("utf-8"):
        h ^= b
        h = (h * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return h


lf.hash = fnv  # deterministic stand-in for randomized str hash

CUSTOM = [
    lf.LogFormat(
        name="My App",
        pattern=__import__("re").compile(
            r"(?P<timestamp>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}) \[(?P<service>\w+)\] (?P<level>\w+): (?P<message>.*)"
        ),
        priority=100,
    ),
    lf.LogFormat(
        name="Loose", pattern=__import__("re").compile(r"(?P<first>\S+) (?P<rest>.*)"), priority=-150
    ),
]

R = random.Random(1234)

LEVELS = ["INFO", "WARN", "ERROR", "DEBUG", "TRACE", "info", "warning", "Error", "FATAL", "NOTICE"]
WORDS = ["started", "connection", "refused", "user", "login", "ok", "failed", "retrying", "db", "cache",
         "miss", "hit", "timeout", "über", "naïve", "日本語", "µs", "a=b", "x", "--", "-", "|", "[x]", '"q"']
LOGGERS = ["com.example.App", "c.e.MyApp", "org.springframework.web.Servlet", "myapp", "root", "app.db"]
METHODS = ["GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"]
PATHS = ["/", "/index.html", "/api/v1/users/42", "/static/app.js?v=3", "/health"]


def ip():
    return ".".join(str(R.randint(0, 255)) for _ in range(4))


def date(sep="-"):
    return f"{R.randint(2019, 2025)}{sep}{R.randint(1, 12):02d}{sep}{R.randint(1, 28):02d}"


def time(frac=None):
    t = f"{R.randint(0, 23):02d}:{R.randint(0, 59):02d}:{R.randint(0, 59):02d}"
    if frac:
        t += frac + str(R.randint(0, 999999)).zfill(R.choice([3, 6]))
    return t


def msg(n=None):
    return " ".join(R.choice(WORDS) for _ in range(n or R.randint(0, 6)))


def uuid():
    h = lambda n: "".join(R.choice("0123456789abcdef") for _ in range(n))
    return f"{h(8)}-{h(4)}-{h(4)}-{h(4)}-{h(12)}"


MON = ["Jan", "Feb", "Mar", "Oct", "Dec"]

GENS = {
    "combined": lambda: f'{ip()} - {R.choice(["-", "frank"])} [10/Oct/2000:{time()} -0700] "{R.choice(METHODS)} {R.choice(PATHS)} HTTP/1.1" {R.choice([200, 301, 404, 500])} {R.choice(["2326", "-"])} "{R.choice(["-", "http://x.com/"])}" "Mozilla/5.0 (X11)"',
    "common": lambda: f'{ip()} - - [10/Oct/2000:{time()} -0700] "{R.choice(METHODS)} {R.choice(PATHS)} HTTP/1.0" {R.choice([200, 404])} {R.randint(0, 9999)}',
    "rfc5424": lambda: f"<{R.randint(0, 191)}>1 {date()}T{time('.')}Z host{R.randint(1, 9)} app {R.randint(1, 999)} ID{R.randint(1, 99)} - {msg()}",
    "nginx_err": lambda: f"{date('/')} {time()} [{R.choice(['error', 'warn', 'crit'])}] {R.randint(1, 9999)}#{R.randint(0, 9)}: *{R.randint(1, 99)} {msg()}",
    "lambda": lambda: f"{date()}T{time('.')}Z\t{uuid()}\t{R.choice(['INFO', 'ERROR'])}\t{msg()}",
    "rfc3164": lambda: f"{R.choice(MON)} {R.randint(1, 28):>2} {time()} host{R.randint(1, 3)} {R.choice(['sshd', 'cron', 'kernel'])}{R.choice(['', '[' + str(R.randint(1, 9999)) + ']'])}: {msg()}",
    "java": lambda: f"{date()} {time(',')} {R.choice(LEVELS[:5])} {R.choice(LOGGERS)} {msg()}",
    "isolevel": lambda: f"{date()}T{time('.')}Z {R.choice(['INFO', 'WARN', 'ERROR'])} {msg()}",
    "bracket": lambda: f"[{date()} {time()}] [{R.choice(['info', 'error'])}] {msg()}",
    "spring": lambda: f"{date()}T{time('.')}+00:00  {R.choice(['INFO', 'WARN'])} {R.randint(1, 99999)} --- [{R.choice(['main', 'http-nio-8080-exec-1', '  restartedMain'])}] {R.choice(LOGGERS)} : {msg()}",
    "go": lambda: f"{date('/')} {time()} {msg()}",
    "logrus": lambda: f'time="{date()}T{time()}Z" level={R.choice(["info", "warning"])} msg="{msg()}" key={R.randint(1, 9)}',
    "elixir": lambda: f"{R.choice(['', date() + ' '])}{time('.')} [{R.choice(['info', 'error'])}] {msg()}",
    "ruby": lambda: f"{R.choice('DIWEF')}, [{date()}T{time('.')} #{R.randint(1, 99999)}]  {R.choice(['INFO', 'WARN'])} -- {R.choice(['', 'app'])}: {msg()}",
    "laravel": lambda: f"[{date()} {time()}] {R.choice(['local', 'production'])}.{R.choice(['INFO', 'ERROR'])}: {msg()} {{}} []",
    "envlogger": lambda: f"[{date()}T{time()}Z {R.choice(['INFO', 'WARN'])}  myapp::{R.choice(['db', 'net'])}] {msg()}",
    "dotnet": lambda: f"{R.choice(['info', 'warn', 'fail'])}: Microsoft.Hosting.Lifetime[{R.randint(0, 99)}] {msg()}",
    "pydefault": lambda: f"{R.choice(['INFO', 'WARNING', 'ERROR'])}:{R.choice(['root', 'myapp'])}:{msg()}",
    "pydash": lambda: f"{date()} {time(',')} - {R.choice(['myapp', 'db'])} - {R.choice(['INFO', 'ERROR'])} - {msg()}",
    "klog": lambda: f"{R.choice('IWE')}{R.randint(101, 1231):04d} {time('.')}       {R.randint(1, 9)} {R.choice(['main.go', 'server.go'])}:{R.randint(1, 999)}] {msg()}",
    "k8s_events": lambda: f"{R.randint(1, 59)}m        {R.choice(['Normal', 'Warning'])}   {R.choice(['Pulled', 'Created', 'BackOff'])}   pod/web-{R.randint(1, 9)}   {msg()}",
    "json": lambda: json.dumps({"ts": f"{date()}T{time()}Z", "level": R.choice(LEVELS), "msg": msg()}),
    "kv": lambda: f"ts={date()}T{time()}Z level={R.choice(['info', 'warn'])} caller=main.go:{R.randint(1, 99)} msg={R.choice(WORDS)} dur={R.randint(1, 999)}ms",
    "spaced": lambda: f"{date()} {time()} {R.choice(LEVELS)} [{R.choice(['main', 'Thread-' + str(R.randint(1, 9)), 'pool-1-thread-2', 'worker'])}] {R.choice(LOGGERS)} {msg()}",
    "access2": lambda: f"{ip()} {R.choice(METHODS)} {R.choice(PATHS)} {R.choice([200, 404, 503])} {R.randint(1, 999)}.{R.randint(0, 9)}ms {uuid()}",
    "pipes": lambda: f"{date()} {time()} | {R.choice(LEVELS)} | {R.choice(LOGGERS)} | {R.randint(1, 99)} | {msg()}",
    "tabs": lambda: "\t".join([f"{date()}T{time()}", R.choice(LEVELS), R.choice(LOGGERS), msg()]),
    "dashes": lambda: f"{date()} {time('.')} - {R.choice(['a.b', 'c.d'])} - {R.choice(LEVELS)} - {R.randint(1, 9)} - {msg()}",
    "msgfirst": lambda: f"{msg(R.randint(1, 4))} {R.choice(LEVELS)} {date()}",
    "csv": lambda: ",".join([str(R.randint(1, 99)), R.choice(WORDS), f"{R.random():.3f}"]),
    "prio": lambda: f"<{R.randint(1, 99)}> #{R.randint(1, 99)} {R.choice('IWEFD')} {R.randint(100, 999)} {msg()}",
    "shape": lambda: f"ab-{R.randint(10, 99)}:x{R.randint(1, 9)} cd_{R.randint(1, 9)}.e {msg()}",
    "unicode": lambda: f"{R.choice(['٢٠٢٤-٠١-١٥', '２０２４-01-15', '2024-01-15'])} {R.choice(['ınfo', 'INFO', 'ﬁne'])} {R.choice(['x²', 'é1', 'v½'])} {msg()}",
    "free": lambda: msg(R.randint(1, 8)),
}

STATIC = [
    [
        '127.0.0.1 - frank [10/Oct/2000:13:55:36 -0700] "GET /apache_pb.gif HTTP/1.0" 200 2326 "http://www.example.com/start.html" "Mozilla/4.08"'
    ],
    ["2024-01-15T14:23:01.123+00:00  INFO 12345 --- [main] c.e.MyApp : message"],
    ["I, [2024-01-15T14:23:01.123456 #12345]  INFO -- : message"],
    ['[2024-01-15 14:23:01] channel.LEVEL: message {"ctx":{}} []'],
    ["[2024-01-15T14:23:01Z INFO  myapp::module] message"],
    ["info: Microsoft.Hosting[14] message"],
    [],
    ["", "   ", "\t"],
    ["a", "b", "c"],
]


def mutate(line: str) -> str:
    op = R.randrange(8)
    if not line:
        return line
    i = R.randrange(len(line))
    if op == 0:
        return line[:i] + line[i + 1 :]
    if op == 1:
        return line[:i] + R.choice(' -:[]"/.=|\t0aZ#<>') + line[i:]
    if op == 2:
        return "  " + line + " "
    if op == 3:
        return line.upper()
    if op == 4:
        return line[:i]
    if op == 5:
        toks = line.split(" ")
        R.shuffle(toks)
        return " ".join(toks)
    return line


def make_case():
    kind = R.random()
    n = R.randint(1, 15)
    if kind < 0.55:
        g = R.choice(list(GENS))
        lines = [GENS[g]() for _ in range(n)]
    elif kind < 0.75:
        gs = R.sample(list(GENS), 2)
        lines = [GENS[R.choice(gs)]() for _ in range(n)]
    else:
        g = R.choice(list(GENS))
        lines = [GENS[g]() for _ in range(n)]
        lines = [mutate(l) if R.random() < 0.4 else l for l in lines]
    if R.random() < 0.1:
        lines.insert(R.randrange(len(lines) + 1), R.choice(["", "  ", "\t"]))
    return lines


def results(lines, use_custom):
    lf.load_custom_formats = (lambda: list(CUSTOM)) if use_custom else (lambda: [])
    det = lf.detect_log_formats(lines)
    inf = lf.infer_log_pattern(lines)
    infer = None
    if inf is not None:
        infer = {
            "pattern": inf.pattern.pattern,
            "groups": list(inf.pattern.groupindex),
            "matches": [bool(inf.pattern.match(l)) for l in lines],
        }

    def combined(min_ratio):
        c = list(det)
        if inf is not None:
            ne = [l for l in lines if l.strip()]
            if ne:
                m = sum(1 for l in ne if inf.pattern.match(l))
                ratio = m / len(ne)
                score = ratio * 100 + len(inf.pattern.groupindex) * 2
                if ratio >= min_ratio:
                    c.append((inf, score))
                    c.sort(key=lambda x: x[1], reverse=True)
        return [[f.name, s] for f, s in c]

    return {
        "lines": lines,
        "custom": use_custom,
        "detect": [[f.name, s] for f, s in det],
        "infer": infer,
        "load": combined(0.8),
        "manual": combined(0.0),
    }


def main():
    n = int(sys.argv[2]) if len(sys.argv) > 2 else 5000
    cases = []
    for s in STATIC:
        cases.append(results(s, False))
        cases.append(results(s, True))
    for g in GENS.values():  # every generator, clean, several sizes
        for size in (1, 3, 5, 15):
            cases.append(results([g() for _ in range(size)], False))
    while len(cases) < n:
        cases.append(results(make_case(), R.random() < 0.2))
    out = {
        "custom": [{"name": f.name, "pattern": f.pattern.pattern, "priority": f.priority} for f in CUSTOM],
        "cases": cases,
    }
    with open(sys.argv[1], "w") as f:
        json.dump(out, f)
    inferred = sum(1 for c in cases if c["infer"])
    print(f"{len(cases)} cases, {inferred} with an inferred pattern")


main()
