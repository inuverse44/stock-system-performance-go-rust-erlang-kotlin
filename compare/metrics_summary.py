import argparse
import json
import math
import os
import statistics
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from metrics_bounds import BOUNDS, NBINS, bound_index_at_most
from metrics_check import check_rows, load_rows

WINDOW_NS = 30 * 1000000000
EDGE_NS = 5 * 1000000000


def load(path):
    rows, errs = load_rows(path)
    if not errs:
        errs = check_rows(rows)
    if errs:
        raise ValueError("%s: %s" % (path, "; ".join(errs)))
    return rows[0], rows[1:-1], rows[-1]


def percentile_bound(hist, q):
    total = sum(hist)
    if total == 0:
        return None
    target = math.ceil(q * total)
    cum = 0
    for i, c in enumerate(hist):
        cum += c
        if cum >= target:
            if i >= len(BOUNDS):
                return None
            return BOUNDS[i]
    return None


def percentiles(hist):
    out = {}
    for name, q in (("p50", 0.5), ("p90", 0.9), ("p99", 0.99), ("p999", 0.999)):
        b = percentile_bound(hist, q)
        out[name + "_le_ns"] = b
        if b is None and sum(hist) > 0:
            out[name + "_over_ns"] = BOUNDS[-1]
    return out


def hist_diff(a, b):
    if b is None:
        return list(a)
    return [x - y for x, y in zip(a, b)]


def stream_end_index(start, ticks):
    total = start["total_events"]
    for i, t in enumerate(ticks):
        if t["due_total"] >= total:
            return i
    return len(ticks) - 1


def judge(start, ticks, p99_ms, slack):
    rate = start["rate"]
    if rate is None:
        return None
    ei = stream_end_index(start, ticks)
    stage = ticks[: ei + 1]
    end_ns = stage[-1]["t_ns"]
    w0 = end_ns - WINDOW_NS
    if w0 < 0:
        return {"judged": False, "reason": "the run is shorter than 30 seconds"}
    idx = bound_index_at_most(int(p99_ms * 1000000))
    base = None
    for t in stage:
        if t["t_ns"] <= w0:
            base = t
    diff = hist_diff(stage[-1]["lat_sched_hist"], base["lat_sched_hist"] if base else None)
    count = sum(diff)
    if count == 0:
        return {"judged": False, "reason": "no events in the last 30 seconds"}
    within = sum(diff[: idx + 1]) if idx >= 0 else 0
    frac = within / count
    window = [t for t in stage if t["t_ns"] > w0]
    first = [t["due_total"] - t["processed_total"] for t in window if t["t_ns"] - w0 <= EDGE_NS]
    last = [t["due_total"] - t["processed_total"] for t in window if end_ns - t["t_ns"] <= EDGE_NS]
    if not first or not last:
        return {"judged": False, "reason": "no tick in the first or last 5 seconds"}
    m_first = statistics.median(first)
    m_last = statistics.median(last)
    cond_latency = frac >= 0.99
    cond_backlog = m_last <= m_first + rate * slack
    return {
        "judged": True,
        "stage_end_ns": end_ns,
        "p99_ms_requested": p99_ms,
        "p99_bound_used_ms": (BOUNDS[idx] / 1e6) if idx >= 0 else None,
        "window_events": count,
        "within_fraction": frac,
        "backlog_first_median": m_first,
        "backlog_last_median": m_last,
        "slack": slack,
        "latency_ok": cond_latency,
        "backlog_ok": cond_backlog,
        "not_late": cond_latency and cond_backlog,
    }


def summarize(path, p99_ms=1000.0, slack=0.1):
    start, ticks, end = load(path)
    last = ticks[-1]
    secs = last["t_ns"] / 1e9
    out = {
        "file": path,
        "lang": start["lang"],
        "runtime_version": start["runtime_version"],
        "shards": start["shards"],
        "rate": start["rate"],
        "total_events": start["total_events"],
        "seconds": secs,
        "throughput_ev_s": last["processed_total"] / secs,
        "sales_throughput_ev_s": last["processed_sales_total"] / secs,
    }
    if start["rate"] is not None:
        out["lat_sched"] = percentiles(last["lat_sched_hist"])
        out["lat_sched"]["max_ns"] = end["lat_sched_max_ns"]
        out["lat_ingest"] = percentiles(last["lat_ingest_hist"])
        out["lat_ingest"]["max_ns"] = end["lat_ingest_max_ns"]
        out["judgement"] = judge(start, ticks, p99_ms, slack)
    return out


def aggregate(paths):
    if len(paths) < 2:
        raise ValueError("the first run is discarded, so at least 2 runs are needed")
    loaded = []
    for p in paths:
        start, ticks, end = load(p)
        loaded.append((start["wall_start_unix_ms"], p, start))
    loaded.sort(key=lambda x: (x[0], x[1]))
    ref = loaded[0][2]
    for _, p, st in loaded:
        for k in ("lang", "shards", "replicate"):
            if st[k] != ref[k]:
                raise ValueError("%s: %s is %r, which differs from %r in the first run" % (p, k, st[k], ref[k]))
        if st["rate"] is not None:
            raise ValueError("%s: a run with rate cannot be used for maximum throughput" % p)
    runs = [summarize(p) for _, p, _ in loaded]
    kept = runs[1:]
    vals = sorted(r["throughput_ev_s"] for r in kept)
    return {
        "lang": ref["lang"],
        "shards": ref["shards"],
        "runs": len(runs),
        "kept": len(kept),
        "median_ev_s": statistics.median(vals),
        "min_ev_s": vals[0],
        "max_ev_s": vals[-1],
        "sales_median_ev_s": statistics.median(r["sales_throughput_ev_s"] for r in kept),
    }


def svg(hist, title, ymax_log):
    w, h = 960, 320
    left, bottom, top = 60, 40, 30
    plot_w = w - left - 20
    plot_h = h - bottom - top
    bw = plot_w / NBINS
    parts = ['<svg xmlns="http://www.w3.org/2000/svg" width="%d" height="%d" viewBox="0 0 %d %d">' % (w, h, w, h)]
    parts.append('<rect width="%d" height="%d" fill="#fff"/>' % (w, h))
    parts.append('<text x="%d" y="18" font-size="13" font-family="sans-serif">%s</text>' % (left, title))
    for i, c in enumerate(hist):
        if c <= 0:
            continue
        v = math.log10(c + 1)
        bh = plot_h * min(v / ymax_log, 1.0)
        parts.append('<rect x="%.2f" y="%.2f" width="%.2f" height="%.2f" fill="#000"/>' % (left + i * bw, top + plot_h - bh, max(bw - 0.5, 0.5), bh))
    parts.append('<line x1="%d" y1="%d" x2="%d" y2="%d" stroke="#000"/>' % (left, top + plot_h, left + plot_w, top + plot_h))
    parts.append('<line x1="%d" y1="%d" x2="%d" y2="%d" stroke="#000"/>' % (left, top, left, top + plot_h))
    for e in range(3, 12):
        b = 10 ** e
        if b in BOUNDS:
            x = left + (BOUNDS.index(b) + 1) * bw
            label = "%gus" % (b / 1e3) if b < 1e6 else ("%gms" % (b / 1e6) if b < 1e9 else "%gs" % (b / 1e9))
            parts.append('<text x="%.1f" y="%d" font-size="10" font-family="sans-serif" text-anchor="middle">%s</text>' % (x, h - 22, label))
    for k in range(0, int(ymax_log) + 1):
        y = top + plot_h - plot_h * k / ymax_log
        parts.append('<text x="%d" y="%.1f" font-size="10" font-family="sans-serif" text-anchor="end">1e%d</text>' % (left - 4, y + 3, k))
    parts.append("</svg>")
    return "\n".join(parts) + "\n"


def main(argv):
    p = argparse.ArgumentParser(prog="metrics_summary.py")
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("files", nargs="+")
    r.add_argument("--p99-ms", type=float, default=1000.0)
    r.add_argument("--slack", type=float, default=0.1)
    m = sub.add_parser("max")
    m.add_argument("files", nargs="+")
    g = sub.add_parser("svg")
    g.add_argument("file")
    g.add_argument("--out", required=True)
    g.add_argument("--which", choices=["sched", "ingest"], default="sched")
    g.add_argument("--ymax-log", type=float, default=8.0)
    args = p.parse_args(argv)
    try:
        if args.cmd == "run":
            for f in args.files:
                print(json.dumps(summarize(f, args.p99_ms, args.slack), ensure_ascii=False, sort_keys=True))
        elif args.cmd == "max":
            print(json.dumps(aggregate(args.files), ensure_ascii=False, sort_keys=True))
        else:
            start, ticks, end = load(args.file)
            if start["rate"] is None:
                raise ValueError("a run without rate has no histogram")
            hist = ticks[-1]["lat_%s_hist" % args.which]
            title = "%s rate=%s %s" % (start["lang"], start["rate"], args.which)
            with open(args.out, "w", encoding="utf-8", newline="\n") as f:
                f.write(svg(hist, title, args.ymax_log))
    except ValueError as e:
        sys.stderr.write("%s\n" % e)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
