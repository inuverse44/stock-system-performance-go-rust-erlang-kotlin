#!/bin/sh
set -eu
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$here")
engine=${ENGINE:?ENGINE is required}
engine2=${ENGINE2:?ENGINE2 is required}
if [ $# -ge 1 ]; then
  work=$1
else
  work=$(mktemp -d)
  trap 'rm -rf "$work"' EXIT
fi
at=${AT:-2026-11-16T14:59:59.000000000Z}
fail=0
mkdir -p "$work"

check() {
  name=$1
  shift
  python3 -I "$root/synth/gen_synth.py" "$@" --out "$work/$name.tsv" --seed 1 > "$work/$name.gen.json"
  sha256sum "$work/$name.tsv"
  for i in 1 2; do
    if [ "$i" -eq 1 ]; then e=$engine; else e=$engine2; fi
    $e ingest --in "$work/$name.tsv" --out "$work/$name.h$i" --shards 4
    $e balance --in "$work/$name.tsv" --at "$at" --out "$work/$name.b$i.csv"
    python3 -I "$here/history_merge.py" "$work/$name.h$i" "$work/$name.history$i.tsv"
  done
  if cmp -s "$work/$name.b1.csv" "$work/$name.b2.csv"; then echo "PASS $name balance"; else echo "FAIL $name balance"; fail=1; fi
  if cmp -s "$work/$name.history1.tsv" "$work/$name.history2.tsv"; then echo "PASS $name history"; else echo "FAIL $name history"; fail=1; fi
}

check typeC --type C --stores 4 --events-per-store 100000
check typeA --type A --stores 4 --events-per-store 100000
exit $fail
