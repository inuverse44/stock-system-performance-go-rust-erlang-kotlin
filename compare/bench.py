import json
import os
import shutil
import subprocess
import sys
import time

GO = os.environ.get("BIN_GO", "/tmp/stock-proto/bin/stock-go")
RS = os.environ.get("BIN_RS", "/tmp/stock-proto/bin/stock-rs")
GOB = os.environ.get("BIN_GOBASE", "/tmp/stock-proto/bin/stock-go-base")
KT = os.environ.get("BIN_KT", os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts", "stock-kt"))
EVENTS = os.environ.get("EVENTS", "/tmp/stock-proto/data/events.tsv")
OUT = os.environ.get("OUTDIR", "/tmp/stock-proto/benchout")
T1 = "2026-11-16T14:59:59.000000000Z"
ERL = os.environ.get("BIN_ERL", os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "erlang", "stock-erl"))
BINS = {"go": GO, "gobase": GOB, "rust": RS, "kotlin": KT, "erlang": ERL}


VARIANTS = {
    "go": ("go", {}, None),
    "go400": ("go", {"GOGC": "400"}, None),
    "rust": ("rust", {}, None),
    "rust1": ("rust", {}, 1),
    "rust4096": ("rust", {}, 4096),
    "kotlin": ("kotlin", {}, None),
    "gobase": ("gobase", {}, None),
    "erlang": ("erlang", {}, None),
    "erl1": ("erlang", {}, 1),
    "erl4096": ("erlang", {}, 4096),
}


def run(variant, k, n, rate=None, fsync=False):
    lang, extra, chunk = VARIANTS[variant]
    d = os.path.join(OUT, lang)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    cmd = [BINS[lang], "bench", "--in", EVENTS, "--replicate", str(k), "--shards", str(n), "--at", T1, "--out", d]
    if rate:
        cmd += ["--rate", str(rate)]
    if fsync:
        cmd += ["--fsync"]
    if chunk and lang in ("rust", "erlang"):
        cmd += ["--chunk", str(chunk)]
    outf = os.path.join(OUT, "stdout.txt")
    t = time.monotonic()
    with open(outf, "w") as fo:
        p = subprocess.Popen(cmd, stdout=fo, stderr=subprocess.PIPE, text=True, env={**os.environ, **extra})
        _, status, ru = os.wait4(p.pid, 0)
        err = p.stderr.read()
    wall = time.monotonic() - t
    p.returncode = os.waitstatus_to_exitcode(status)
    shutil.rmtree(d, ignore_errors=True)
    if p.returncode != 0:
        print("FAIL", lang, k, n, rate, p.returncode, err[:300], flush=True)
        sys.exit(1)
    j = json.loads(open(outf).read().strip().splitlines()[-1])
    j["wall_s"] = round(wall, 3)
    j["maxrss_mb"] = round(ru.ru_maxrss / 1024, 1)
    j["_k"] = k
    j["_n"] = n
    j["_rate"] = rate
    j["_fsync"] = fsync
    j["_chunk"] = chunk
    j["_variant"] = variant
    return j


def norm(j):
    if j["lang"] in ("go", "gobase", "kotlin"):
        r = {
            "eps": j["events_per_sec"],
            "secs": j["ingest_seconds"],
            "events": j["events_ingested"],
            "rows": j["history_rows"],
            "lat_p50_us": j["ingest_latency_p50_ns"] / 1e3,
            "lat_p99_us": j["ingest_latency_p99_ns"] / 1e3,
            "lat_max_us": j["ingest_latency_max_ns"] / 1e3,
            "lag_max_us": j["dispatch_lag_max_ns"] / 1e3,
            "s_p50_us": j["sched_latency_p50_ns"] / 1e3,
            "s_p99_us": j["sched_latency_p99_ns"] / 1e3,
            "s_max_us": j["sched_latency_max_ns"] / 1e3,
            "q_p50_us": j["query_latency_p50_ns"] / 1e3,
            "q_p99_us": j["query_latency_p99_ns"] / 1e3,
        }
        if j["lang"] == "kotlin":
            r.update(gc_count=j["gc_count"], gc_time_ms=j["gc_time_ms"], gc_count_m=j["gc_count_measured"], gc_time_ms_m=j["gc_time_ms_measured"], secs_m=j["ingest_seconds"], start_ms=j["jvm_start_to_measure_ms"])
    else:
        lat = j["ingest_latency"] or {}
        r = {
            "eps": j["throughput_eps"],
            "secs": j["elapsed_s"],
            "events": j["events"],
            "rows": j["history_rows"],
            "lat_p50_us": lat.get("p50_us"),
            "lat_p99_us": lat.get("p99_us"),
            "lat_max_us": lat.get("max_us"),
            "lag_max_us": None,
            "s_p50_us": (j.get("ingest_latency_sched") or {}).get("p50_us"),
            "s_p99_us": (j.get("ingest_latency_sched") or {}).get("p99_us"),
            "s_max_us": (j.get("ingest_latency_sched") or {}).get("max_us"),
            "q_p50_us": j["query"]["p50_us"],
            "q_p99_us": j["query"]["p99_us"],
        }
    r.update(lang=j["_variant"], k=j["_k"], n=j["_n"], rate=j["_rate"], fsync=j["_fsync"], chunk=j["_chunk"], wall_s=j["wall_s"], maxrss_mb=j["maxrss_mb"])
    return r


def cell(log, lang, k, n, rate=None, fsync=False):
    j = run(lang, k, n, rate, fsync)
    r = norm(j)
    log.write(json.dumps({"raw": j, "norm": r}, ensure_ascii=False) + "\n")
    log.flush()
    return r


def order(variants, rep):
    return variants if rep % 2 == 0 else variants[::-1]


def main():
    phase = sys.argv[1]
    log = open(sys.argv[2], "a")
    reps = int(os.environ.get("REPS", "5"))
    specs = [tuple(map(float, x.split(","))) for x in sys.argv[3:]]
    if phase == "tput":
        for rep in range(int(os.environ.get("START", "0")), reps):
            for k, n, _ in specs:
                for v in order(os.environ.get("VARIANTS", "go,go400,rust").split(","), rep):
                    r = cell(log, v, int(k), int(n))
                    print("tput", rep, v, int(k), int(n), round(r["eps"]), r["maxrss_mb"], flush=True)
    elif phase == "rate":
        for rep in range(int(os.environ.get("START", "0")), reps):
            for k, n, rate in specs:
                for v in order(os.environ.get("RATE_VARIANTS", "go,go400,rust1,rust4096").split(","), rep):
                    r = cell(log, v, int(k), int(n), rate)
                    print("rate", rep, v, int(k), int(n), rate, round(r["eps"]), r["lat_p50_us"], r["lat_p99_us"], r["s_p50_us"], r["s_p99_us"], flush=True)
    elif phase == "fsync":
        for rep in range(int(os.environ.get("START", "0")), reps):
            for k, n, _ in specs:
                for v in order(os.environ.get("FSYNC_VARIANTS", "go,go400,rust").split(","), rep):
                    for fs in (False, True):
                        r = cell(log, v, int(k), int(n), None, fs)
                        print("fsync", rep, v, fs, round(r["eps"]), flush=True)


main()
