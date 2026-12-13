#!/bin/bash
set -u
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$here")
. "$root/compare/staged_timeout.sh"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
fail=0

check() {
  if [ "$2" -eq "$3" ]; then echo "PASS $1"; else echo "FAIL $1: want $3, got $2"; fail=1; fi
}

fake() {
  sleep "$1"
  printf '{"v":1,"kind":"start"}\n' > "$3"
  sleep "$2"
  exit "$4"
}

t0=$(date +%s)
staged_timeout 3 10 "$work/a.jsonl" fake 4 1 "$work/a.jsonl" 0
rc=$?
check "slow load is outside the run limit" "$rc" 0
check "slow load run took the load time" "$(( $(date +%s) - t0 >= 5 ))" 1

staged_timeout 2 10 "$work/b.jsonl" fake 1 6 "$work/b.jsonl" 0
check "run longer than the limit after start" "$?" 124

staged_timeout 30 2 "$work/c.jsonl" fake 6 0 "$work/c.jsonl" 0
check "load longer than the load limit" "$?" 124

staged_timeout 5 5 "$work/d.jsonl" fake 0 0 "$work/d.jsonl" 3
check "exit code is kept" "$?" 3

staged_timeout 5 5 "$work/e.jsonl" sh -c 'exit 0'
check "process without metrics that ends early" "$?" 0

exit "$fail"
