import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from metrics_bounds import bound_index_at_most
from metrics_check import check_rows, load_rows
from metrics_summary import hist_diff


def judge(start, ticks, limit_ms, share, min_arrivals):
    if start.get("schedule") is None:
        raise ValueError("the run was not made with --schedule")
    total = start["total_events"]
    idx = bound_index_at_most(int(limit_ms * 1000000))
    last = ticks[-1]
    done = last["processed_total"]
    hist = last["lat_sched_hist"]
    within = sum(hist[: idx + 1]) if idx >= 0 else 0
    frac = within / total if total else 0.0
    out = {
        "limit_ms": limit_ms,
        "share": share,
        "total_events": total,
        "processed": done,
        "within_limit": within,
        "fraction_within": frac,
        "complete": done == total,
    }
    if done != total:
        out["verdict"] = "fail"
        out["reason"] = "incomplete"
    else:
        out["verdict"] = "pass" if frac >= share else "fail"
    knee = None
    per_second = []
    prev = None
    for t in ticks:
        if prev is not None:
            arrivals = t["due_total"] - prev["due_total"]
            diff = hist_diff(t["lat_sched_hist"], prev["lat_sched_hist"])
            count = sum(diff)
            seconds = (t["t_ns"] - prev["t_ns"]) / 1e9
            w = sum(diff[: idx + 1]) if idx >= 0 else 0
            frac_s = w / count if count > 0 else None
            shown = frac_s if arrivals >= min_arrivals else None
            per_second.append({"seq": t["seq"], "arrivals": arrivals, "applied": count, "fraction_within": shown})
            if knee is None and count > 0 and frac_s < share:
                knee = {
                    "seq": t["seq"],
                    "t_ns": t["t_ns"],
                    "arrivals_per_s": arrivals / seconds,
                    "applied": count,
                    "fraction_within": frac_s,
                }
        prev = t
    out["first_second_below_share"] = knee
    out["per_second"] = per_second
    out["min_arrivals_for_display"] = min_arrivals
    out["note"] = "the second is the one in which the events were applied, so it can come after the arrival peak; a second with few events can fall below the share on one late event"
    return out


def main(argv):
    p = argparse.ArgumentParser(description="Judge a scene run made with --schedule and --metrics-out")
    p.add_argument("metrics")
    p.add_argument("--limit-ms", type=float, default=1000.0)
    p.add_argument("--share", type=float, default=0.99)
    p.add_argument("--min-arrivals", type=int, default=100, help="seconds with fewer arrivals show no fraction")
    args = p.parse_args(argv)
    rows, errs = load_rows(args.metrics)
    if not errs:
        errs = check_rows(rows)
    if errs:
        sys.stdout.write(json.dumps({"verdict": "fail", "reason": "incomplete", "errors": errs[:5]}, sort_keys=True) + "\n")
        return 1
    start, ticks = rows[0], rows[1:-1]
    res = judge(start, ticks, args.limit_ms, args.share, args.min_arrivals)
    res["lang"] = start["lang"]
    sys.stdout.write(json.dumps(res, sort_keys=True) + "\n")
    return 0 if res["verdict"] == "pass" else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
