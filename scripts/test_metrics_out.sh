#!/bin/sh
set -eu
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$here")
engine=${ENGINE:?ENGINE is required}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
fail=0

python3 -I "$root/synth/gen_synth.py" --type C --out "$work/events.tsv" --stores 4 --events-per-store 5000 > /dev/null
in="$work/events.tsv"

$engine bench --in "$in" --shards 2 --out "$work/h_paced" --rate 10000 --metrics-out "$work/paced.jsonl" > /dev/null
if python3 -I "$root/compare/metrics_check.py" --history-dir "$work/h_paced" "$work/paced.jsonl"; then echo "PASS paced"; else echo "FAIL paced"; fail=1; fi

$engine bench --in "$in" --shards 2 --out "$work/h_free" --metrics-out "$work/free.jsonl" > /dev/null
if python3 -I "$root/compare/metrics_check.py" --history-dir "$work/h_free" "$work/free.jsonl"; then echo "PASS unpaced"; else echo "FAIL unpaced"; fail=1; fi

for q in 1 8192; do
  $engine bench --in "$in" --shards 2 --out "$work/h_q$q" --rate 10000 --queue $q --metrics-out "$work/q$q.jsonl" > /dev/null
  if python3 -I "$root/compare/metrics_check.py" --history-dir "$work/h_q$q" "$work/q$q.jsonl"; then echo "PASS queue $q"; else echo "FAIL queue $q"; fail=1; fi
done

set +e
$engine bench --in "$in" --shards 2 --out "$work/h_q0" --queue 0 > /dev/null 2>&1
rc=$?
set -e
if [ "$rc" -ne 0 ]; then echo "PASS queue 0 refused"; else echo "FAIL queue 0 refused"; fail=1; fi

python3 -I - "$work/schedule.tsv" <<'PY'
import sys
with open(sys.argv[1], "w", newline="\n") as f:
    f.write("count\toffset_ns\n")
    for i in range(100):
        f.write("200\t%d\n" % (i * 20000000))
PY
$engine bench --in "$in" --shards 2 --out "$work/h_sched" --schedule "$work/schedule.tsv" --metrics-out "$work/sched.jsonl" > /dev/null
if python3 -I "$root/compare/metrics_check.py" --history-dir "$work/h_sched" "$work/sched.jsonl" && python3 -I "$root/compare/scene_judge.py" "$work/sched.jsonl" > /dev/null; then echo "PASS scheduled"; else echo "FAIL scheduled"; fail=1; fi

set +e
$engine bench --in "$in" --shards 2 --out "$work/h_both" --schedule "$work/schedule.tsv" --rate 1000 --metrics-out "$work/both.jsonl" > /dev/null 2>&1
rc=$?
set -e
if [ "$rc" -eq 2 ]; then echo "PASS schedule with rate refused"; else echo "FAIL schedule with rate refused: exit $rc"; fail=1; fi

set +e
$engine bench --in "$in" --shards 2 --out "$work/h_again" --metrics-out "$work/free.jsonl" > /dev/null 2>&1
rc=$?
set -e
if [ "$rc" -eq 2 ]; then echo "PASS existing file refused"; else echo "FAIL existing file refused: exit $rc"; fail=1; fi

exit $fail
