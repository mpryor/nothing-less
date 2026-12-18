#!/usr/bin/env bash
# Differential test: compare `nless --no-tui` output of the Python original
# (NLESS_PY, default ../nless-python: `git worktree add ../nless-python python-1.x`) against this port, byte for byte.
set -u
HERE=$(cd "$(dirname "$0")/.." && pwd)
PYREPO=${NLESS_PY:-$HERE/../nless-python}
PYBIN=$(cd "$PYREPO" && poetry env info -p)/bin/nless
RS=$HERE/target/release/nless
W=$(mktemp -d); trap 'rm -rf $W' EXIT
E=$HERE/tests/golden/inputs
fail=0; n=0
run() {
  local f=$1; shift
  "$PYBIN" --no-tui "$@" < "$f" > $W/py.out 2> $W/py.err; local pc=$?
  "$RS" --no-tui "$@" < "$f" > $W/rs.out 2> $W/rs.err; local rc=$?
  n=$((n+1))
  local pe re; pe=$(grep -v '^ \|^Traceback' $W/py.err | tail -1); re=$(tail -1 $W/rs.err)
  if ! cmp -s $W/py.out $W/rs.out || [ $pc != $rc ] || [ "$pe" != "$re" ]; then
    fail=$((fail+1)); echo "DIFF: $(basename $f) $*  (exit $pc vs $rc)"
    diff <(head -c 4000 $W/py.out) <(head -c 4000 $W/rs.out) | head -8
    [ "$pe" != "$re" ] && printf '  py err: %s\n  rs err: %s\n' "$pe" "$re"
  fi
}
F=$W/fx; mkdir -p $F
ps aux | head -60 > $F/ps.txt
printf 'name\tcount\twhen\nb\t10\t2024-01-02 03:04:05\na\t9\t2023-05-01 10:00:00\nc\t1,200\t2024-01-02 03:04:06\nd\t\t2022-12-12 01:01:01\nb\t-3.5\t2024-03-03 00:00:00\n' > $F/t.tsv
printf '{"a": 1, "b": "x", "c": {"d": [1,2]}}\n{"a": 1E3, "b": "\xc3\xa9", "c": null}\n\n{"a": -0, "b": true, "c": 2.50}\n' > $F/j.jsonl
python3 - > $F/dates.csv <<'PY'
import random
random.seed(1)
print("ts,level,ms,host")
for i in range(300):
    print(f"2024-0{random.randint(1,9)}-1{random.randint(0,9)}T1{random.randint(0,9)}:0{random.randint(0,9)}:00Z,{random.choice(['INFO','WARN','ERROR'])},{random.randint(0,5000)/10},h{random.randint(1,5)}")
PY
run $E/people-1000.csv
run $E/people-1000.csv -s "Date of birth=desc"
run $E/people-1000.csv -s "first name=asc" -c "name|sex"
run $E/people-1000.csv -f "Sex=^fe" -x "any=engineer" -o json
run $E/people-1000.csv -u Sex -o markdown
run $E/people-1000.csv -u "Job Title" -s Index=desc -o tsv
run $E/people-1000.csv -s Nope=asc
run $E/people-1000.csv -o html -c index
run $E/people-1000.csv -o raw
run $E/people-1000-with-junk.csv
run $E/people-1000-with-junk.csv -s Phone=asc
run $F/ps.txt -s %CPU=desc
run $F/ps.txt -c "pid|command"
run $F/t.tsv -s count=desc
run $F/t.tsv -s when=asc -o json
run $F/t.tsv -F "when -> epoch"
run $F/t.tsv -F "when -> UTC>US/Eastern %H:%M %Z"
run $F/j.jsonl -o csv
run $F/j.jsonl -s a=asc
run $F/dates.csv -s ts=desc
run $F/dates.csv -s ms=asc -f level=warn
run $F/dates.csv -F "ts -> iso" -s host=asc
run $F/dates.csv -F "ts -> %d/%m %H" -u level -u host
run $E/app.log
run $E/log_with_just_json.txt
run $E/log_with_json_and_other_fields.txt
run $E/test_numeric_sort -s 1=asc
echo "$fail / $n differ"
