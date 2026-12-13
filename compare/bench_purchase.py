import json
import os
import shutil
import subprocess
import sys

GO = os.environ.get("BIN_GO", "/tmp/stock-proto/bin/stock-go")
RS = os.environ.get("BIN_RS", "/tmp/stock-proto/bin/stock-rs")
EVENTS = os.environ["EVENTS"]
SCHEDULE = os.environ["SCHEDULE"]
OUT = os.environ.get("OUTDIR", "/tmp/stock-proto/benchout")
SHARDS = os.environ.get("SHARDS", "8")


def run(lang, speed):
    d = os.path.join(OUT, lang)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    exe = GO if lang == "go" else RS
    cmd = [exe, "bench", "--in", EVENTS, "--schedule", SCHEDULE, "--speed", str(speed), "--shards", SHARDS, "--out", d]
    p = subprocess.run(cmd, capture_output=True, text=True)
    shutil.rmtree(d, ignore_errors=True)
    if p.returncode != 0:
        sys.stderr.write(p.stderr[:300])
        sys.exit(1)
    j = json.loads(p.stdout.strip().splitlines()[-1])
    if lang == "go":
        r = {
            "events": j["events_ingested"],
            "rows": j["history_rows"],
            "batches": j["batches"],
            "late": j["batch_late_count"],
            "lag_p50_ms": j["batch_lag_p50_ns"] / 1e6,
            "lag_max_ms": j["batch_lag_max_ns"] / 1e6,
            "proc_p50_ms": j["batch_proc_p50_ns"] / 1e6,
            "proc_max_ms": j["batch_proc_max_ns"] / 1e6,
            "ev_sched_p50_ms": j["sched_latency_p50_ns"] / 1e6,
            "ev_sched_p99_ms": j["sched_latency_p99_ns"] / 1e6,
            "ev_sched_max_ms": j["sched_latency_max_ns"] / 1e6,
        }
    else:
        s = j["ingest_latency_sched"]
        r = {
            "events": j["events"],
            "rows": j["history_rows"],
            "batches": j["batches"],
            "late": j["batch_late_count"],
            "lag_p50_ms": j["batch_lag_p50_us"] / 1e3,
            "lag_max_ms": j["batch_lag_max_us"] / 1e3,
            "proc_p50_ms": j["batch_proc_p50_us"] / 1e3,
            "proc_max_ms": j["batch_proc_max_us"] / 1e3,
            "ev_sched_p50_ms": s["p50_us"] / 1e3,
            "ev_sched_p99_ms": s["p99_us"] / 1e3,
            "ev_sched_max_ms": s["max_us"] / 1e3,
        }
    r.update(lang=lang, speed=speed)
    return r


def main():
    log = open(sys.argv[1], "a")
    reps = int(sys.argv[2])
    speeds = [float(x) for x in sys.argv[3:]]
    for rep in range(reps):
        for sp in speeds:
            for lang in (["go", "rust"] if rep % 2 == 0 else ["rust", "go"]):
                r = run(lang, sp)
                r["rep"] = rep
                log.write(json.dumps(r) + "\n")
                log.flush()
                print(rep, lang, sp, r["late"], round(r["lag_max_ms"], 1), flush=True)


main()
