#!/bin/bash
set -uo pipefail
export HOME=${HOME:-/root}
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$here")
RESULTS=${RESULTS:?RESULTS is required}
WORK=${WORK:-/var/bench/work}
PHASES=${PHASES:-"install build startup memory tput rate scenes"}
SHARDS=${SHARDS:-8}
REPS=${REPS:-11}
TPUT_STORES=${TPUT_STORES:-64}
RATE_STORES=${RATE_STORES:-100}
EVENTS_PER_STORE=${EVENTS_PER_STORE:-180000}
SEARCH_STEPS=${SEARCH_STEPS:-6}
STAGE_TIMEOUT_FACTOR=${STAGE_TIMEOUT_FACTOR:-2}
STAGE_TIMEOUT_SLACK=${STAGE_TIMEOUT_SLACK:-30}
STAGE_LOAD_LIMIT=${STAGE_LOAD_LIMIT:-900}
MIN_STAGE_SECONDS=${MIN_STAGE_SECONDS:-45}
STARTUP_REPS=${STARTUP_REPS:-21}
MEM_REPS=${MEM_REPS:-3}
MEM_STORES=${MEM_STORES:-8}
P99_MS=${P99_MS:-1000}
SLACK=${SLACK:-0.1}
AT=${AT:-2026-11-16T14:59:59.000000000Z}
GO_VERSION=${GO_VERSION:-1.24.7}
GRADLE_VERSION=${GRADLE_VERSION:-8.14.3}
K3S_VERSION=${K3S_VERSION:-}
RATE_QUEUES=${RATE_QUEUES:-256}
SCENES=${SCENES:-"calm peak purchase overlap ramp"}
SCENE_REPS=${SCENE_REPS:-1}
SCENE_SPEED=${SCENE_SPEED:-1}
SCENE_STORES=${SCENE_STORES:-8}
SCENE_BURST=${SCENE_BURST:-5000}
SCENE_LIMIT_MS=${SCENE_LIMIT_MS:-1000}
SCENE_SHARE=${SCENE_SHARE:-0.99}
RAMPD_STEPS=${RAMPD_STEPS:-16}
RAMPD_SECONDS=${RAMPD_SECONDS:-10}
RAMPD_REPS=${RAMPD_REPS:-1}
METRIC_LANGS=${METRIC_LANGS:-"go rust kotlin erlang"}
ALL_LANGS=${ALL_LANGS:-"go rust kotlin erlang"}
. "$here/staged_timeout.sh"
rc=0
mkdir -p "$RESULTS" "$WORK/bin" "$WORK/data" "$WORK/out"
export PATH="/usr/local/go/bin:$HOME/.cargo/bin:/opt/gradle/bin:$PATH"

log() { printf '%s\t%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" | tee -a "$RESULTS/phases.log"; }
note_fail() { rc=1; log "FAIL $*"; }
want() { case " $PHASES " in *" $1 "*) return 0 ;; *) return 1 ;; esac; }

engine() {
  case "$1" in
    go) echo "$WORK/bin/stock-go" ;;
    rust) echo "$WORK/bin/stock-rs" ;;
    kotlin) echo "$root/scripts/stock-kt" ;;
    erlang) echo "$root/erlang/stock-erl" ;;
  esac
}

fetch_verified() {
  url=$1
  sum=$2
  dest=$3
  curl -fsSL "$url" -o "$dest" || return 1
  echo "$sum  $dest" | sha256sum -c - >/dev/null
}

phase_install() {
  log "install start"
  export DEBIAN_FRONTEND=noninteractive
  apt-get update -q || return 1
  apt-get install -y -q python3 curl ca-certificates gnupg build-essential sysstat time docker.io erlang-base erlang-dev erlang-eunit unzip || return 1
  if ! command -v go >/dev/null; then
    sum=$(curl -fsSL "https://go.dev/dl/?mode=json&include=all" | python3 -I -c "
import json, sys
v = '$GO_VERSION'
for r in json.load(sys.stdin):
    if r['version'] == 'go' + v:
        for f in r['files']:
            if f['os'] == 'linux' and f['arch'] == 'amd64' and f['kind'] == 'archive':
                print(f['sha256'])
") || return 1
    [ -n "$sum" ] || return 1
    fetch_verified "https://go.dev/dl/go$GO_VERSION.linux-amd64.tar.gz" "$sum" "$WORK/go.tgz" || return 1
    tar -C /usr/local -xzf "$WORK/go.tgz" || return 1
  fi
  if ! command -v cargo >/dev/null; then
    base=https://static.rust-lang.org/rustup/dist/x86_64-unknown-linux-gnu
    sum=$(curl -fsSL "$base/rustup-init.sha256" | awk '{print $1}') || return 1
    fetch_verified "$base/rustup-init" "$sum" "$WORK/rustup-init" || return 1
    chmod +x "$WORK/rustup-init"
    "$WORK/rustup-init" -y --profile minimal --default-toolchain stable || return 1
  fi
  if ! command -v java >/dev/null || ! java -version 2>&1 | grep -q '"21\.'; then
    curl -fsSL https://packages.adoptium.net/artifactory/api/gpg/key/public | gpg --dearmor -o /usr/share/keyrings/adoptium.gpg || return 1
    echo "deb [signed-by=/usr/share/keyrings/adoptium.gpg] https://packages.adoptium.net/artifactory/deb bookworm main" > /etc/apt/sources.list.d/adoptium.list
    apt-get update -q || return 1
    apt-get install -y -q temurin-21-jdk || return 1
  fi
  if ! command -v gradle >/dev/null; then
    base=https://services.gradle.org/distributions/gradle-$GRADLE_VERSION-bin.zip
    sum=$(curl -fsSL "$base.sha256") || return 1
    fetch_verified "$base" "$sum" "$WORK/gradle.zip" || return 1
    unzip -q -o "$WORK/gradle.zip" -d /opt || return 1
    ln -sfn "/opt/gradle-$GRADLE_VERSION" /opt/gradle
  fi
  {
    echo "== versions"
    go version
    rustc --version
    cargo --version
    java -version 2>&1
    gradle --version | sed -n 1,6p
    erl -noshell -eval 'io:format("OTP ~s~n", [erlang:system_info(otp_release)]), halt().'
    python3 --version
    docker --version
    uname -a
    lscpu | sed -n 1,20p
    free -b
  } > "$RESULTS/versions.txt" 2>&1
  log "install done"
}

phase_build() {
  log "build start"
  (cd "$root/go" && go build -trimpath -o "$WORK/bin/stock-go" ./cmd/stock) || return 1
  (cd "$root/rust" && cargo build --release && cp target/release/stock-proto "$WORK/bin/stock-rs") || return 1
  (cd "$root/kotlin" && gradle jar -q) || return 1
  (cd "$root/erlang" && make) || return 1
  for l in $ALL_LANGS; do
    if [ ! -x "$(engine "$l")" ]; then
      log "missing engine for $l"
      return 1
    fi
  done
  (cd "$WORK/bin" && sha256sum stock-go stock-rs "$root"/kotlin/build/libs/*.jar > "$RESULTS/binaries.sha256")
  log "build done"
}

gen_data() {
  name=$1
  stores=$2
  f="$WORK/data/$name.tsv"
  if [ ! -f "$f" ]; then
    python3 -I "$root/synth/gen_synth.py" --type A --stores "$stores" --events-per-store "$EVENTS_PER_STORE" --seed 1 --out "$f" > "$RESULTS/gen-$name.json" || return 1
  fi
  sha256sum "$f" > "$RESULTS/data-$name.sha256"
}

drop_caches() {
  sync
  echo 3 > /proc/sys/vm/drop_caches 2>/dev/null || true
}

phase_startup() {
  log "startup start"
  d="$RESULTS/startup"
  mkdir -p "$d"
  "$root/deploy/one_event.sh" "$WORK/one" || return 1
  systemctl start docker || return 1
  (cd "$root" && deploy/build_images.sh > "$d/S1-image-sizes.tsv" 2> "$d/S1-build-notes.txt") || return 1
  for l in go rust kotlin; do
    : > "$d/S2-$l-container.tsv"
    : > "$d/S2-$l-direct.tsv"
    for i in $(seq 1 "$STARTUP_REPS"); do
      rm -rf "$WORK/out/s2c"
      mkdir -p "$WORK/out/s2c"
      s=$(date +%s%N)
      docker run --rm -v "$WORK/one:/data:ro" -v "$WORK/out/s2c:/out" "stock-bench/$l:local" ingest --in /data/one.tsv --out /out > /dev/null 2>&1
      code=$?
      e=$(date +%s%N)
      printf '%s\t%s\t%s\n' "$i" $(( (e - s) / 1000000 )) "$code" >> "$d/S2-$l-container.tsv"
      rm -rf "$WORK/out/s2"
      s=$(date +%s%N)
      "$(engine "$l")" ingest --in "$WORK/one/one.tsv" --out "$WORK/out/s2" > /dev/null 2>&1
      code=$?
      e=$(date +%s%N)
      printf '%s\t%s\t%s\n' "$i" $(( (e - s) / 1000000 )) "$code" >> "$d/S2-$l-direct.tsv"
    done
  done
  if [ -n "$K3S_VERSION" ]; then
    curl -fsSL https://get.k3s.io | INSTALL_K3S_VERSION="$K3S_VERSION" sh - || return 1
  else
    curl -fsSL https://get.k3s.io | sh - || return 1
  fi
  k3s --version > "$d/k3s-version.txt"
  export KUBECONFIG=/etc/rancher/k3s/k3s.yaml
  for i in $(seq 1 60); do kubectl get nodes 2>/dev/null | grep -q ' Ready' && break; sleep 2; done
  for l in go rust kotlin; do
    docker save "stock-bench/$l:local" | k3s ctr images import - > /dev/null || return 1
    : > "$d/S4-$l.tsv"
    for i in $(seq 1 "$STARTUP_REPS"); do
      out=$("$root/deploy/run_job.sh" "$l" "$WORK/one")
      code=$?
      printf '%s\t%s\t%s\n' "$i" "$(printf '%s' "$out" | cut -f2)" "$code" >> "$d/S4-$l.tsv"
    done
  done
  log "startup done"
}

phase_tput() {
  log "tput start"
  gen_data tput "$TPUT_STORES" || return 1
  d="$RESULTS/tput"
  mkdir -p "$d"
  for i in $(seq 1 "$REPS"); do
    order=$ALL_LANGS
    if [ $((i % 2)) -eq 0 ]; then
      order=$(for x in $ALL_LANGS; do echo "$x"; done | tac | tr '\n' ' ')
    fi
    for l in $order; do
      drop_caches
      rm -rf "$WORK/out/$l"
      extra=()
      case " $METRIC_LANGS " in *" $l "*) extra=(--metrics-out "$d/$l-$i.jsonl") ;; esac
      "$(engine "$l")" bench --in "$WORK/data/tput.tsv" --shards "$SHARDS" --at "$AT" --out "$WORK/out/$l" "${extra[@]}" > "$d/$l-$i.json" 2> "$d/$l-$i.err"
      code=$?
      echo "$code" > "$d/$l-$i.exit"
      [ "$code" -eq 0 ] || note_fail "tput $l run $i exit $code"
      rm -rf "$WORK/out/$l"
    done
  done
  for l in $METRIC_LANGS; do
    python3 -I "$here/metrics_summary.py" max "$d"/$l-*.jsonl > "$d/summary-$l.json" 2> "$d/summary-$l.err" || note_fail "tput summary $l"
  done
  log "tput done"
}

phase_rate() {
  log "rate start"
  gen_data rate "$RATE_STORES" || return 1
  for q in $RATE_QUEUES; do
    if [ "$RATE_QUEUES" = 256 ]; then
      rate_one "$q" "$RESULTS/rate"
    else
      rate_one "$q" "$RESULTS/rate-q$q"
    fi
  done
  log "rate done"
}

rate_one() {
  q=$1
  d=$2
  log "rate queue $q start"
  total=$(awk 'END { print NR - 1 }' "$WORK/data/rate.tsv")
  cap=$(( total / MIN_STAGE_SECONDS ))
  mkdir -p "$d"
  for l in $METRIC_LANGS; do
    hi=$(python3 -I -c "import json; print(int(json.load(open('$RESULTS/tput/summary-$l.json'))['median_ev_s']))" 2>/dev/null)
    if [ -z "$hi" ]; then
      note_fail "rate $l: no max throughput summary"
      continue
    fi
    if [ "$hi" -gt "$cap" ]; then
      log "rate $l: upper bound $hi capped to $cap by data volume ($total events, $MIN_STAGE_SECONDS s per stage)"
      hi=$cap
    fi
    lo=0
    decided=
    : > "$d/$l-search.tsv"
    for s in $(seq 1 "$SEARCH_STEPS"); do
      mid=$(( (lo + hi) / 2 ))
      [ "$mid" -gt 0 ] || break
      f="$d/$l-$s-rate$mid.jsonl"
      drop_caches
      rm -rf "$WORK/out/$l"
      limit=$(( total / mid * STAGE_TIMEOUT_FACTOR + STAGE_TIMEOUT_SLACK ))
      staged_timeout "$limit" "$STAGE_LOAD_LIMIT" "$f" "$(engine "$l")" bench --in "$WORK/data/rate.tsv" --shards "$SHARDS" --at "$AT" --rate "$mid" --queue "$q" --out "$WORK/out/$l" --metrics-out "$f" > "${f%.jsonl}.json" 2> "${f%.jsonl}.err"
      code=$?
      echo "$code" > "${f%.jsonl}.exit"
      rm -rf "$WORK/out/$l"
      if [ "$code" -eq 124 ]; then
        log "rate $l step $s rate $mid: not finished in $limit s, counted as late"
        printf '%s\t%s\t%s\n' "$s" "$mid" "late_timeout" >> "$d/$l-search.tsv"
        hi=$mid
        decided=late
        continue
      fi
      if [ "$code" -ne 0 ]; then
        note_fail "rate $l step $s rate $mid exit $code"
        break
      fi
      python3 -I "$here/metrics_summary.py" run --p99-ms "$P99_MS" --slack "$SLACK" "$f" > "${f%.jsonl}.summary.json" 2> "${f%.jsonl}.summary.err"
      verdict=$(python3 -I -c "
import json
j = json.load(open('${f%.jsonl}.summary.json'))['judgement']
print('unjudged' if not j or not j.get('judged') else ('ok' if j['not_late'] else 'late'))
" 2>/dev/null || echo unjudged)
      printf '%s\t%s\t%s\n' "$s" "$mid" "$verdict" >> "$d/$l-search.tsv"
      case "$verdict" in
        ok) lo=$mid ;;
        late) hi=$mid; decided=late ;;
        *) note_fail "rate $l step $s rate $mid could not be judged"; break ;;
      esac
    done
    log "rate $l: sustained rate between $lo and $hi events/s"
    if [ -n "$decided" ]; then
      upper=measured_late
    else
      upper=untested_cap
    fi
    printf '%s\t%s\t%s\t%s\n' "$l" "$lo" "$hi" "$upper" >> "$d/bounds.tsv"
  done
  log "rate queue $q done"
}

phase_memory() {
  log "memory start"
  d="$RESULTS/memory"
  mkdir -p "$d"
  gen_data mem "$MEM_STORES" || return 1
  for l in $ALL_LANGS; do
    for i in $(seq 1 "$MEM_REPS"); do
      rm -rf "$WORK/out/$l"
      /usr/bin/time -v -o "$d/$l-$i.time" "$(engine "$l")" bench --in "$WORK/data/mem.tsv" --shards "$SHARDS" --at "$AT" --out "$WORK/out/$l" > "$d/$l-$i.json" 2> "$d/$l-$i.err" || note_fail "memory $l run $i"
      rm -rf "$WORK/out/$l"
    done
  done
  log "memory done"
}

scene_run() {
  d=$1
  sc=$2
  wdir=$3
  reps=$4
  min_arr=$5
  speed=$6
  sched="$wdir/schedule-$sc.tsv"
  [ -f "$sched" ] || { note_fail "scenes unknown scene $sc"; return 0; }
  total=$(awk -F'\t' -v n="$sc" '$1 == n {print $2}' "$d/totals.tsv")
  last=$(tail -n 1 "$sched" | cut -f2)
  stores=$SCENE_STORES
  f="$wdir/$sc.tsv"
  full="$wdir/$sc.full.tsv"
  python3 -I "$root/synth/gen_synth.py" --type A --stores "$stores" --events-per-store $(( (total + stores - 1) / stores )) --seed 1 --out "$full" > "$d/gen-$sc.json" || { note_fail "scenes gen $sc"; return 0; }
  head -n $((total + 1)) "$full" > "$f"
  rm -f "$full"
  [ $(( $(wc -l < "$f") - 1 )) -eq "$total" ] || { note_fail "scenes input for $sc has fewer than $total events"; return 0; }
  sha256sum "$f" "$sched" > "$d/data-$sc.sha256"
  limit=$(python3 -I -c "print(int($last / 1e9 / $speed * $STAGE_TIMEOUT_FACTOR + $STAGE_TIMEOUT_SLACK))")
  for i in $(seq 1 "$reps"); do
    for l in $METRIC_LANGS; do
      drop_caches
      rm -rf "$WORK/out/$l"
      m="$d/$sc-$l-$i.jsonl"
      staged_timeout "$limit" "$STAGE_LOAD_LIMIT" "$m" "$(engine "$l")" bench --in "$f" --schedule "$sched" --speed "$speed" --shards "$SHARDS" --at "$AT" --out "$WORK/out/$l" --metrics-out "$m" > "$d/$sc-$l-$i.json" 2> "$d/$sc-$l-$i.err"
      code=$?
      echo "$code" > "$d/$sc-$l-$i.exit"
      if [ "$code" -ne 0 ]; then
        if [ "$code" -eq 124 ]; then log "scenes $sc $l run $i timed out"; else note_fail "scenes $sc $l run $i exit $code"; fi
      fi
      python3 -I "$here/scene_judge.py" --limit-ms "$SCENE_LIMIT_MS" --share "$SCENE_SHARE" --min-arrivals "$min_arr" "$m" > "$d/$sc-$l-$i.judge.json" 2> "$d/$sc-$l-$i.judge.err"
      [ -s "$d/$sc-$l-$i.judge.json" ] || note_fail "scenes judge $sc $l run $i"
      rm -rf "$WORK/out/$l"
    done
  done
  rm -f "$f"
}

scene_summary() {
  d=$1
  python3 -I - "$d" <<'PY'
import glob
import json
import os
import sys

d = sys.argv[1]
rows = []
for p in sorted(glob.glob(os.path.join(d, "*.judge.json"))):
    name = os.path.basename(p)[: -len(".judge.json")]
    scene, lang, rep = name.rsplit("-", 2)
    try:
        j = json.loads(open(p, encoding="utf-8").read().strip().splitlines()[-1])
    except (ValueError, IndexError):
        j = {"verdict": "unreadable"}
    knee = j.get("first_second_below_share")
    rows.append([scene, lang, rep, j.get("verdict"), j.get("reason", ""), j.get("fraction_within", ""), knee["arrivals_per_s"] if knee else ""])
with open(os.path.join(d, "summary.tsv"), "w", encoding="utf-8", newline="\n") as f:
    f.write("scene\tlang\trun\tverdict\treason\tfraction_within\tknee_arrivals_per_s\n")
    for r in rows:
        f.write("\t".join(str(x) for x in r) + "\n")
PY
}

phase_scenes() {
  log "scenes start"
  d="$RESULTS/scenes"
  mkdir -p "$d" "$WORK/scenes"
  python3 -I "$root/synth/scenes.py" --outdir "$WORK/scenes" --burst "$SCENE_BURST" > "$d/totals.tsv" || return 1
  for sc in $SCENES; do
    scene_run "$d" "$sc" "$WORK/scenes" "$SCENE_REPS" 100 "$SCENE_SPEED"
  done
  scene_summary "$d"
  log "scenes done"
}

phase_rampd() {
  log "rampd start"
  d="$RESULTS/rampd"
  mkdir -p "$d" "$WORK/rampd"
  python3 -I "$root/synth/scenes.py" --outdir "$WORK/rampd" --doubling-steps "$RAMPD_STEPS" --doubling-seconds "$RAMPD_SECONDS" > "$d/totals.tsv" || return 1
  scene_run "$d" ramp-doubling "$WORK/rampd" "$RAMPD_REPS" 0 1
  scene_summary "$d"
  for l in $METRIC_LANGS; do
    for i in $(seq 1 "$RAMPD_REPS"); do
      j="$d/ramp-doubling-$l-$i.judge.json"
      [ -s "$j" ] || continue
      python3 -I "$here/ramp_doubling_summary.py" --share "$SCENE_SHARE" "$j" > "$d/limit-$l-$i.json" 2> "$d/limit-$l-$i.err" || note_fail "rampd $l run $i has no limit (the run did not finish)"
    done
  done
  log "rampd done"
}

for p in $PHASES; do
  case "$p" in
    install|build|startup|tput|rate|memory|scenes|rampd) ;;
    *) echo "unknown phase $p"; exit 2 ;;
  esac
done
cp "$0" "$RESULTS/run_cloud.sh.copy"
for v in PHASES SHARDS REPS TPUT_STORES RATE_STORES EVENTS_PER_STORE SEARCH_STEPS MIN_STAGE_SECONDS STAGE_TIMEOUT_FACTOR STAGE_TIMEOUT_SLACK STAGE_LOAD_LIMIT STARTUP_REPS MEM_REPS MEM_STORES RATE_QUEUES SCENES SCENE_REPS SCENE_SPEED SCENE_STORES SCENE_BURST SCENE_LIMIT_MS SCENE_SHARE RAMPD_STEPS RAMPD_SECONDS RAMPD_REPS P99_MS SLACK AT GO_VERSION GRADLE_VERSION K3S_VERSION METRIC_LANGS ALL_LANGS; do
  printf '%s=%s\n' "$v" "${!v}"
done > "$RESULTS/settings.env"
want install && { phase_install || { note_fail install; exit "$rc"; }; }
want build && { phase_build || { note_fail build; exit "$rc"; }; }
want startup && { phase_startup || note_fail startup; }
want tput && { phase_tput || note_fail tput; }
want rate && { phase_rate || note_fail rate; }
want memory && { phase_memory || note_fail memory; }
want scenes && { phase_scenes || note_fail scenes; }
want rampd && { phase_rampd || note_fail rampd; }
exit "$rc"
