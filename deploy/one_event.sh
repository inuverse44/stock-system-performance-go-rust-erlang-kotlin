#!/bin/sh
set -eu
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$here")
out=${1:?usage: one_event.sh <dir>}
mkdir -p "$out"
python3 -I "$root/synth/gen_synth.py" --type C --stores 1 --events-per-store 1 --jans-per-store 10 --out "$out/full.tsv" >/dev/null
head -n 2 "$out/full.tsv" >"$out/one.tsv"
rm -f "$out/full.tsv"
