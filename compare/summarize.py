import json
import statistics
import sys
from collections import defaultdict


def stat(vals):
    vals = [v for v in vals if v is not None]
    if not vals:
        return None
    return statistics.median(vals), min(vals), max(vals)


def fmt(s, scale=1.0, nd=0):
    if s is None:
        return "-"
    m, lo, hi = s
    return f"{m / scale:,.{nd}f} ({lo / scale:,.{nd}f}-{hi / scale:,.{nd}f})"


VARS = ["go", "gobase", "go400", "rust", "rust1", "rust4096", "kotlin", "erlang", "erl1", "erl4096"]


def rows(cells, k, n, rate, fs):
    return {v: cells[(k, n, rate, fs, v)][1:] for v in VARS if (k, n, rate, fs, v) in cells}


def main():
    mode = sys.argv[1]
    cells = defaultdict(list)
    for line in open(sys.argv[2]):
        r = json.loads(line)["norm"]
        cells[(r["k"], r["n"], r["rate"], r["fsync"], r["lang"])].append(r)
    keys = sorted({c[:4] for c in cells}, key=lambda x: (x[2] or 0, x[0], x[1], x[3]))
    if mode == "tput":
        print("| K | N | implementation | 10k ev/s median (min-max) | ratio to Go (default) | max RSS MB |")
        print("|---|---|---|---|---|---|")
        for k, n, rate, fs in keys:
            rs = rows(cells, k, n, rate, fs)
            base = stat([r["eps"] for r in rs["go"]])[0]
            for v, x in rs.items():
                s = stat([r["eps"] for r in x])
                print(f"| {k} | {n} | {v} | {fmt(s, 1e4, 1)} | {s[0] / base:.2f} | {fmt(stat([r['maxrss_mb'] for r in x]))} |")
    elif mode == "rate":
        print("| K | N | target ev/s | implementation | achieved ev/s | from-routing p50 / p99 µs | from-schedule p50 / p99 µs | from-schedule max ms | Go max lag ms |")
        print("|---|---|---|---|---|---|---|---|---|")
        for k, n, rate, fs in keys:
            for v, x in rows(cells, k, n, rate, fs).items():
                lag = fmt(stat([r["lag_max_us"] for r in x]), 1000, 1) if v.startswith("go") else "-"
                print(f"| {k} | {n} | {rate:,.0f} | {v} | {fmt(stat([r['eps'] for r in x]))} | {fmt(stat([r['lat_p50_us'] for r in x]), 1, 1)} / {fmt(stat([r['lat_p99_us'] for r in x]), 1, 0)} | {fmt(stat([r['s_p50_us'] for r in x]), 1, 1)} / {fmt(stat([r['s_p99_us'] for r in x]), 1, 0)} | {fmt(stat([r['s_max_us'] for r in x]), 1000, 1)} | {lag} |")
    elif mode == "query":
        print("| K | N | implementation | query p50 µs | query p99 µs |")
        print("|---|---|---|---|---|")
        for k, n, rate, fs in keys:
            for v, x in rows(cells, k, n, rate, fs).items():
                print(f"| {k} | {n} | {v} | {fmt(stat([r['q_p50_us'] for r in x]), 1, 2)} | {fmt(stat([r['q_p99_us'] for r in x]), 1, 1)} |")
    elif mode == "jvm":
        print("| K | N | total GC count | total GC pause ms | interval GC count | interval GC pause ms | interval seconds | JVM start to measurement ms |")
        print("|---|---|---|---|---|---|---|---|")
        for k, n, rate, fs in keys:
            x = rows(cells, k, n, rate, fs).get("kotlin")
            if x:
                print(f"| {k} | {n} | {fmt(stat([r['gc_count'] for r in x]))} | {fmt(stat([r['gc_time_ms'] for r in x]))} | {fmt(stat([r['gc_count_m'] for r in x]))} | {fmt(stat([r['gc_time_ms_m'] for r in x]))} | {fmt(stat([r['secs_m'] for r in x]), 1, 2)} | {fmt(stat([r['start_ms'] for r in x]))} |")
    elif mode == "fsync":
        print("| K | N | implementation | fsync | 10k ev/s median (min-max) |")
        print("|---|---|---|---|---|")
        for k, n, rate, fs in keys:
            for v, x in rows(cells, k, n, rate, fs).items():
                print(f"| {k} | {n} | {v} | {'yes' if fs else 'no'} | {fmt(stat([r['eps'] for r in x]), 1e4, 1)} |")


main()
