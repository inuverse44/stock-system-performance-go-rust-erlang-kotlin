import json
import math
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from metrics_bounds import BOUNDS, NBINS

START_KEYS = {"v", "kind", "lang", "runtime_version", "wall_start_unix_ms", "interval_ns", "shards", "replicate", "rate", "chunk", "total_events", "lat_bounds_ns", "argv"}
TICK_KEYS = {"v", "kind", "seq", "t_ns", "due_total", "accepted_total", "processed_total", "processed_sales_total", "shard_accepted_total", "shard_processed_total", "shard_queue_len", "history_rows_total", "history_bytes_total", "lat_sched_hist", "lat_ingest_hist", "rt"}
END_KEYS = {"v", "kind", "status", "t_ns", "ticks", "lat_sched_max_ns", "lat_ingest_max_ns"}
LANGS = {"go", "rust", "kotlin", "erlang"}


def is_int(x):
    return isinstance(x, int) and not isinstance(x, bool)


def is_int_array(x, n=None):
    return isinstance(x, list) and all(is_int(e) for e in x) and (n is None or len(x) == n)


def load_rows(path):
    rows = []
    errs = []
    with open(path, encoding="utf-8", newline="") as f:
        data = f.read()
    if data and not data.endswith("\n"):
        errs.append("last line does not end with LF")
    lines = data.split("\n")
    if lines and lines[-1] == "":
        lines.pop()
    for i, line in enumerate(lines):
        if line == "":
            errs.append("line %d is empty" % (i + 1))
            continue
        try:
            rows.append(json.loads(line))
        except ValueError as e:
            errs.append("line %d is not valid JSON: %s" % (i + 1, e))
    return rows, errs


def check_keys(row, keys, label, errs):
    got = set(row.keys())
    if got != keys:
        missing = sorted(keys - got)
        extra = sorted(got - keys)
        errs.append("%s keys differ. missing=%s extra=%s" % (label, missing, extra))
        return False
    return True


def check_rows(rows):
    errs = []
    if len(rows) < 2:
        return ["not enough lines"]
    start, end = rows[0], rows[-1]
    ticks = rows[1:-1]
    if not isinstance(start, dict) or start.get("kind") != "start":
        return ["line 1 is not start"]
    if not isinstance(end, dict) or end.get("kind") != "end":
        return ["last line is not end"]
    for i, t in enumerate(ticks):
        if not isinstance(t, dict) or t.get("kind") != "tick":
            return ["line %d is not tick" % (i + 2)]
    sched = start.get("schedule")
    keys = START_KEYS | {"schedule"} if "schedule" in start else START_KEYS
    ok = check_keys(start, keys, "start", errs)
    if not ok:
        return errs
    if not is_int(start["v"]) or start["v"] != 1:
        errs.append("start.v is not 1")
    if start["lang"] not in LANGS:
        errs.append("start.lang is invalid: %r" % (start["lang"],))
    if not isinstance(start["runtime_version"], str):
        errs.append("start.runtime_version is not a string")
    for k in ("wall_start_unix_ms", "interval_ns", "shards", "replicate", "total_events") + (() if sched is not None else ("chunk",)):
        if not is_int(start[k]):
            errs.append("start.%s is not an integer" % k)
    if start["interval_ns"] != 1000000000:
        errs.append("start.interval_ns is not 1000000000")
    rate = start["rate"]
    if rate is not None and (isinstance(rate, bool) or not isinstance(rate, (int, float)) or not math.isfinite(rate) or rate <= 0):
        errs.append("start.rate is neither a finite number greater than 0 nor null")
    if not (isinstance(start["argv"], list) and all(isinstance(a, str) for a in start["argv"])):
        errs.append("start.argv is not an array of strings")
    if start["lat_bounds_ns"] != BOUNDS:
        errs.append("start.lat_bounds_ns differs from the 161 bounds in the specification")
    if sched is not None:
        if rate is not None:
            errs.append("schedule and rate are both set")
        if not (isinstance(sched, dict) and set(sched) == {"groups", "speed", "send"}):
            errs.append("start.schedule is not an object with groups, speed and send")
        else:
            if not is_int(sched["groups"]) or sched["groups"] < 1:
                errs.append("start.schedule.groups is not an integer of at least 1")
            sp = sched["speed"]
            if isinstance(sp, bool) or not isinstance(sp, (int, float)) or not math.isfinite(sp) or sp <= 0:
                errs.append("start.schedule.speed is not a finite number greater than 0")
            if sched["send"] != "group":
                errs.append("start.schedule.send is not group")
        if start["chunk"] is not None:
            errs.append("schedule is set but chunk is not null")
    elif rate is not None and start["chunk"] != 1:
        errs.append("rate is set but chunk is not 1")
    if errs:
        return errs
    n = start["shards"]
    total = start["total_events"]
    has_rate = rate is not None or sched is not None
    prev = None
    for idx, t in enumerate(ticks):
        label = "tick %d" % idx
        if not check_keys(t, TICK_KEYS, label, errs):
            return errs
        if not is_int(t["v"]) or t["v"] != 1:
            errs.append("%s: v is not the integer 1" % label)
        for k in ("seq", "t_ns", "accepted_total", "processed_total", "processed_sales_total", "history_rows_total", "history_bytes_total"):
            if not is_int(t[k]):
                errs.append("%s: %s is not an integer" % (label, k))
        for k in ("shard_accepted_total", "shard_processed_total", "shard_queue_len"):
            if not is_int_array(t[k], n):
                errs.append("%s: %s is not an integer array of length %d" % (label, k, n))
        if not isinstance(t["rt"], dict):
            errs.append("%s: rt is not an object" % label)
        if has_rate:
            if not is_int(t["due_total"]):
                errs.append("%s: due_total is not an integer" % label)
            for k in ("lat_sched_hist", "lat_ingest_hist"):
                if not is_int_array(t[k], NBINS):
                    errs.append("%s: %s is not an integer array of length %d" % (label, k, NBINS))
        else:
            for k in ("due_total", "lat_sched_hist", "lat_ingest_hist"):
                if t[k] is not None:
                    errs.append("%s: rate is absent but %s is not null" % (label, k))
        if errs:
            return errs
        if t["seq"] != idx:
            errs.append("%s: seq is not %d" % (label, idx))
        if sum(t["shard_accepted_total"]) != t["accepted_total"]:
            errs.append("%s: accepted_total differs from the sum over shards" % label)
        if sum(t["shard_processed_total"]) != t["processed_total"]:
            errs.append("%s: processed_total differs from the sum over shards" % label)
        for s in range(n):
            q = t["shard_accepted_total"][s] - t["shard_processed_total"][s]
            if t["shard_queue_len"][s] != q or q < 0:
                errs.append("%s: shard %d shard_queue_len differs from the difference or is negative" % (label, s))
        if not (t["processed_sales_total"] <= t["processed_total"] <= t["accepted_total"] <= total):
            errs.append("%s: processed_sales <= processed <= accepted <= total_events is violated" % label)
        if has_rate:
            hs = sum(t["lat_sched_hist"])
            hi = sum(t["lat_ingest_hist"])
            for name, h in (("lat_sched_hist", hs), ("lat_ingest_hist", hi)):
                if not (t["processed_total"] <= h <= t["accepted_total"]):
                    errs.append("%s: processed <= sum of %s <= accepted is violated" % (label, name))
            slack = 0 if sched is not None else 1
            if not (t["accepted_total"] <= t["due_total"] + slack and t["due_total"] <= total):
                errs.append("%s: accepted <= due + %d or due <= total_events is violated" % (label, slack))
        if prev is not None:
            if t["t_ns"] <= prev["t_ns"]:
                errs.append("%s: t_ns did not increase" % label)
            for k in ("accepted_total", "processed_total", "processed_sales_total", "history_rows_total", "history_bytes_total"):
                if t[k] < prev[k]:
                    errs.append("%s: %s decreased" % (label, k))
            for k in ("shard_accepted_total", "shard_processed_total"):
                if any(a < b for a, b in zip(t[k], prev[k])):
                    errs.append("%s: %s decreased" % (label, k))
            if has_rate:
                for k in ("lat_sched_hist", "lat_ingest_hist"):
                    if any(a < b for a, b in zip(t[k], prev[k])):
                        errs.append("%s: a bin of %s decreased" % (label, k))
            if has_rate and t["due_total"] < prev["due_total"]:
                errs.append("%s: due_total decreased" % label)
        prev = t
    if errs:
        return errs
    if not check_keys(end, END_KEYS, "end", errs):
        return errs
    if not is_int(end["v"]) or end["v"] != 1:
        errs.append("end.v is not the integer 1")
    if end["status"] != "ok":
        errs.append("end.status is not ok: %r" % (end["status"],))
    if not is_int(end["t_ns"]) or not is_int(end["ticks"]):
        errs.append("end.t_ns or end.ticks is not an integer")
    if has_rate:
        for k in ("lat_sched_max_ns", "lat_ingest_max_ns"):
            if not is_int(end[k]):
                errs.append("end.%s is not an integer" % k)
    else:
        for k in ("lat_sched_max_ns", "lat_ingest_max_ns"):
            if end[k] is not None:
                errs.append("rate is absent but end.%s is not null" % k)
    if not ticks:
        errs.append("there is no tick line")
        return errs
    last = ticks[-1]
    if end["ticks"] != len(ticks):
        errs.append("end.ticks differs from the number of tick lines")
    if end["t_ns"] != last["t_ns"]:
        errs.append("end.t_ns differs from the last tick")
    if not (last["accepted_total"] == last["processed_total"] == total):
        errs.append("in the last tick, accepted = processed = total_events does not hold")
    if has_rate:
        for k in ("lat_sched_hist", "lat_ingest_hist"):
            if sum(last[k]) != total:
                errs.append("in the last tick, the sum of %s differs from total_events" % k)
    return errs


def tick_gaps(rows, limit_ns=1500000000):
    ticks = [r for r in rows if isinstance(r, dict) and r.get("kind") == "tick"]
    out = []
    for a, b in zip(ticks, ticks[1:]):
        gap = b["t_ns"] - a["t_ns"]
        if gap > limit_ns:
            out.append((a["seq"], b["seq"], gap))
    return out


def history_bytes(history_dir):
    total = 0
    names = [n for n in os.listdir(history_dir) if n.startswith("history-") and n.endswith(".tsv")]
    if not names:
        return None
    for n in names:
        total += os.path.getsize(os.path.join(history_dir, n))
    return total


def check_history(rows, history_dir):
    ticks = [r for r in rows if isinstance(r, dict) and r.get("kind") == "tick"]
    if not ticks:
        return ["there is no tick, so history bytes cannot be compared"]
    size = history_bytes(history_dir)
    if size is None:
        return ["no history-*.tsv in %s" % history_dir]
    if size != ticks[-1]["history_bytes_total"]:
        return ["history_bytes_total %d differs from the sum of history file sizes %d" % (ticks[-1]["history_bytes_total"], size)]
    return []


def tick_count_warning(rows):
    ticks = [r for r in rows if isinstance(r, dict) and r.get("kind") == "tick"]
    if not ticks:
        return None
    secs = int(ticks[-1]["t_ns"] // 1000000000)
    if not (secs <= len(ticks) <= secs + 2):
        return "%d tick lines. A %d-second run should have %d to %d" % (len(ticks), secs, secs, secs + 2)
    return None


def check_file(path, history_dir=None):
    rows, errs = load_rows(path)
    if errs:
        return errs
    errs = check_rows(rows)
    if not errs and history_dir:
        errs = check_history(rows, history_dir)
    return errs


def main(argv):
    history_dir = None
    args = list(argv)
    if "--history-dir" in args:
        i = args.index("--history-dir")
        if i + 1 >= len(args):
            sys.stderr.write("--history-dir needs a value\n")
            return 2
        history_dir = args[i + 1]
        del args[i : i + 2]
    if not args or (history_dir and len(args) != 1):
        sys.stderr.write("usage: metrics_check.py [--history-dir <dir>] <file> [<file> ...]\n")
        return 2
    bad = 0
    for path in args:
        errs = check_file(path, history_dir)
        if errs:
            bad += 1
            for e in errs:
                print("%s: NG: %s" % (path, e))
        else:
            print("%s: OK" % path)
            rows, _ = load_rows(path)
            for a, b, g in tick_gaps(rows):
                print("%s: warn: %.2f seconds between tick %d and %d" % (path, g / 1e9, a, b))
            w = tick_count_warning(rows)
            if w:
                print("%s: warn: %s" % (path, w))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
