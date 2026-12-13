#!/bin/sh
set -eu
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$here")
engine=${ENGINE:?ENGINE is required}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

python3 -I "$root/synth/gen_synth.py" --type C --out "$work/events.tsv" --stores 3 --events-per-store 2000 --jans-per-store 300 --bursts 2 --burst-min 100 --burst-max 200 --arrival-seconds 60 --schedule-out "$work/schedule.tsv" > /dev/null
rows=$(($(wc -l < "$work/events.tsv") - 1))
counted=$(awk 'NR > 1 { n += $1 } END { print n }' "$work/schedule.tsv")
if [ "$rows" -ne "$counted" ]; then echo "FAIL schedule counts: $counted != $rows"; exit 1; fi

$engine bench --in "$work/events.tsv" --schedule "$work/schedule.tsv" --speed 200000 --shards 2 --out "$work/h" > "$work/result.json"
ingested=$(python3 -I -c 'import json, sys; d = json.loads(sys.stdin.read().strip().splitlines()[-1]); print(d.get("events_ingested", d.get("events")))' < "$work/result.json")
if [ "$ingested" -eq "$rows" ]; then echo "PASS scheduled bench"; else echo "FAIL scheduled bench: ingested $ingested of $rows"; cat "$work/result.json"; exit 1; fi
