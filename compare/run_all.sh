#!/bin/sh
set -eu
here=$(cd "$(dirname "$0")" && pwd)
out=${1:?usage: run_all.sh <out dir>}
mkdir -p "$out"
export REPS=${REPS:-11}
export RATE_VARIANTS=go,go400,rust1,rust4096,erl1,erl4096
export FSYNC_VARIANTS=go,go400,rust,erlang
VARIANTS=go,go400,rust,erlang python3 -I "$here/bench.py" tput "$out/tput.jsonl" 1,4,0 8,4,0 64,4,0
VARIANTS=go,go400,rust,erlang python3 -I "$here/bench.py" tput "$out/tput_n1.jsonl" 1,1,0 8,1,0
VARIANTS=go,go400,rust python3 -I "$here/bench.py" tput "$out/tput_n1_k64.jsonl" 64,1,0
python3 -I "$here/bench.py" fsync "$out/fsync.jsonl" 8,4,0
python3 -I "$here/bench.py" rate "$out/rate.jsonl" 1,4,10000 8,4,100000 8,4,300000 8,4,530000
python3 -I "$here/bench.py" rate "$out/rate_k64.jsonl" 64,4,250000
