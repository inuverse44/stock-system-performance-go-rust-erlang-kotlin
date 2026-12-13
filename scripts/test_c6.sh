#!/bin/sh
set -eu
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$here")
engine=${ENGINE:-"python3 -I $root/reference/engine.py"}
c6=$root/testdata/c6
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
fail=0
t_end=2026-11-16T23:59:59.000000000Z
t_mid=2026-11-16T12:30:00.000000000Z

$engine ingest --in "$c6/events.tsv" --out "$work/h" --shards 1
python3 -I "$here/history_merge.py" "$work/h" "$work/history.tsv"
if cmp -s "$work/history.tsv" "$c6/expected_history.tsv"; then echo "PASS history"; else echo "FAIL history"; diff "$work/history.tsv" "$c6/expected_history.tsv" | head -20; fail=1; fi

for name in end mid; do
  eval at=\$t_$name
  $engine balance --in "$c6/events.tsv" --at "$at" --out "$work/balance_$name.csv"
  if cmp -s "$work/balance_$name.csv" "$c6/expected_balance_$name.csv"; then echo "PASS balance_$name"; else echo "FAIL balance_$name"; diff "$work/balance_$name.csv" "$c6/expected_balance_$name.csv" | head -20; fail=1; fi
done

half=$(( ($(wc -l < "$c6/events.tsv") - 1) / 2 ))
head -n 1 "$c6/events.tsv" > "$work/a.tsv"
head -n $((half + 1)) "$c6/events.tsv" | tail -n +2 >> "$work/a.tsv"
head -n 1 "$c6/events.tsv" > "$work/b.tsv"
tail -n +$((half + 2)) "$c6/events.tsv" >> "$work/b.tsv"

$engine ingest --in "$c6/events.tsv" --in "$c6/events.tsv" --out "$work/twice" --shards 1
python3 -I "$here/history_merge.py" "$work/twice" "$work/twice.tsv"
if cmp -s "$work/twice.tsv" "$c6/expected_history.tsv"; then echo "PASS idempotent"; else echo "FAIL idempotent"; fail=1; fi

$engine ingest --in "$work/a.tsv" --out "$work/first" --shards 1
$engine ingest --in "$work/a.tsv" --in "$work/b.tsv" --out "$work/split" --shards 1
if python3 -I "$here/history_merge.py" --prefix-check "$work/first" "$work/split"; then echo "PASS append-only"; else echo "FAIL append-only"; fail=1; fi
python3 -I "$here/history_merge.py" "$work/split" "$work/split.tsv"
if cmp -s "$work/split.tsv" "$c6/expected_history.tsv"; then echo "PASS split-equals-whole"; else echo "FAIL split-equals-whole"; fail=1; fi

exit $fail
