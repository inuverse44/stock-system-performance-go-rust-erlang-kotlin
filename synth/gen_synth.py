import argparse
import bisect
import datetime
import hashlib
import heapq
import json
import os
import random
import shutil
import sys
import tempfile

COLS = [
    "event_id", "store", "jan", "txn", "event_type", "strategy", "priority",
    "stored_at", "event_time", "arrival_time", "calc_time", "qty_milli",
    "expect_effective",
]
HEADER = "\t".join(COLS) + "\n"

ARRIVAL_CHAIN = [("order", 5, 0, "vendor"), ("ASN", 4, 10, "store"), ("sorting", 4, 30, "store"), ("store_arrival", 4, 40, "store")]
CONFIRM_TYPES = ["purchase_store_order", "purchase_hq_order", "inter_store_transfer_in", "return"]
ADJUST_TYPES = ["opening_stock", "stock_adjustment"]

DEFAULT_MIX = {"sale": 0.80, "arrival": 0.10, "confirm": 0.07, "adjust": 0.03}


def fmt_ts(base, sec, ns=0):
    t = base + datetime.timedelta(seconds=sec)
    return t.strftime("%Y-%m-%dT%H:%M:%S") + ".%09dZ" % ns


def parse_mix(text):
    if not text:
        return dict(DEFAULT_MIX)
    mix = {}
    for part in text.split(","):
        k, v = part.split(":")
        if k not in DEFAULT_MIX:
            raise SystemExit("unknown mix key: %s" % k)
        mix[k] = float(v)
    for k in DEFAULT_MIX:
        mix.setdefault(k, 0.0)
    if sum(mix.values()) <= 0:
        raise SystemExit("mix sums to zero")
    return mix


def effective_flags(lines):
    s2 = [l for l in lines if l["strategy"] == 2]
    s3 = [l for l in lines if l["strategy"] == 3]
    s4 = [l for l in lines if l["strategy"] == 4]
    s5 = [l for l in lines if l["strategy"] == 5]
    eff = set()
    for l in lines:
        if l["strategy"] == 1:
            eff.add(l["event_id"])
    if s2:
        eff.add(max(s2, key=lambda l: (l["event_time"], l["event_id"]))["event_id"])
    if s3:
        eff.add(max(s3, key=lambda l: (l["event_time"], l["event_id"]))["event_id"])
    elif s4:
        eff.add(max(s4, key=lambda l: (l["priority"], l["event_time"], l["event_id"]))["event_id"])
    elif s5:
        eff.add(max(s5, key=lambda l: (l["event_time"], l["event_id"]))["event_id"])
    return eff


class ArrivalModel:
    def __init__(self, rng, total_events, bursts, burst_min, burst_max, seconds, slots):
        self.slots = slots
        weights = []
        burst_total = 0
        burst_w = []
        for _ in range(bursts):
            w = rng.randint(burst_min, burst_max)
            burst_w.append(w)
            burst_total += w
        small_n = max(seconds - bursts, 1)
        small_target = max(total_events - burst_total, small_n)
        mean = small_target / small_n
        small_w = [rng.expovariate(1.0 / mean) + 1e-9 for _ in range(small_n)]
        offsets = rng.sample(range(slots), bursts + small_n)
        self.secs = offsets
        weights = burst_w + small_w
        self.cum = []
        acc = 0.0
        for w in weights:
            acc += w
            self.cum.append(acc)
        self.total = acc

    def pick(self, rng):
        x = rng.random() * self.total
        i = bisect.bisect_left(self.cum, x)
        if i >= len(self.secs):
            i = len(self.secs) - 1
        return self.secs[i]


def gen_store(args, store, mix, day, arrival_day):
    rng = random.Random("%s:%s:%d" % (args.seed, args.type, store))
    kinds = list(mix.keys())
    kw = [mix[k] for k in kinds]
    jan_base = 4900000000000 + (store % 100000) * 1000000
    rows = []
    produced = 0
    n = 0
    arrival_secs = args.arrival_seconds
    bursts = args.bursts
    if args.type == "C":
        bursts = 0
    model = ArrivalModel(rng, args.events_per_store, bursts, args.burst_min, args.burst_max, arrival_secs, 86400)
    skew = args.jan_skew
    jans = args.jans_per_store

    def pick_jan():
        return str(jan_base + int(jans * (rng.random() ** skew)))

    while produced < args.events_per_store:
        kind = rng.choices(kinds, kw)[0]
        n += 1
        txn = "s%d-%d" % (store, n)
        jan = pick_jan()
        ev_sec = rng.randrange(86400)
        ev_ns = rng.randrange(1000000000)
        lines = []
        if kind == "sale":
            count = 2 if rng.random() < args.multi_line_rate else 1
            for i in range(count):
                ret = rng.random() < 0.02
                qty = rng.randint(1, 5) * 1000
                if rng.random() < 0.05:
                    qty += 500
                lines.append(dict(typ="sale_return" if ret else "sale", strategy=1, priority=0, stored_at="store", qty=qty if ret else -qty, dt=0))
        elif kind == "arrival":
            depth = rng.randint(1, len(ARRIVAL_CHAIN))
            for i in range(depth):
                typ, st, pr, sa = ARRIVAL_CHAIN[i]
                lines.append(dict(typ=typ, strategy=st, priority=pr, stored_at=sa, qty=rng.randint(1, 24) * 1000, dt=i * 60))
        elif kind == "confirm":
            count = 2 if rng.random() < args.multi_line_rate else 1
            for i in range(count):
                lines.append(dict(typ=rng.choice(CONFIRM_TYPES), strategy=3, priority=0, stored_at="store", qty=rng.randint(1, 50) * 1000, dt=i * 30))
        else:
            lines.append(dict(typ=rng.choice(ADJUST_TYPES), strategy=2, priority=0, stored_at="store", qty=rng.randint(0, 100) * 1000, dt=0))
        arr_sec = model.pick(rng)
        arrival = fmt_ts(arrival_day, arr_sec)
        recs = []
        for i, l in enumerate(lines):
            et = ev_sec + l["dt"]
            if et >= 86400:
                et = 86399
            event_time = fmt_ts(day, et, ev_ns)
            calc_off = rng.randint(1, 5) if rng.random() < 0.1 else 0
            calc_time = fmt_ts(day, min(et + calc_off, 86399), ev_ns)
            recs.append(dict(
                event_id="%s#%d" % (txn, i), store=store, jan=jan, txn=txn, event_type=l["typ"],
                strategy=l["strategy"], priority=l["priority"], stored_at=l["stored_at"],
                event_time=event_time, arrival_time=arrival, calc_time=calc_time, qty_milli=l["qty"],
            ))
        eff = effective_flags(recs)
        for r in recs:
            r["expect_effective"] = 1 if r["event_id"] in eff else 0
            line = "\t".join(str(r[c]) for c in COLS)
            rows.append((arrival, r["event_id"], line))
            produced += 1
            if rng.random() < args.dup_rate:
                rows.append((arrival, r["event_id"], line))
                produced += 1
    rows.sort(key=lambda x: (x[0], x[1]))
    return rows


def sha_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def run_events(args):
    mix = parse_mix(args.mix)
    if args.type == "C":
        mix = {"sale": 1.0, "arrival": 0.0, "confirm": 0.0, "adjust": 0.0}
        if args.arrival_seconds == ARRIVAL_SECONDS_DEFAULT:
            args.arrival_seconds = 86400
    day = datetime.datetime(*[int(x) for x in args.date.split("-")], tzinfo=datetime.timezone.utc)
    arrival_day = day + datetime.timedelta(days=1)
    out_dir = os.path.dirname(os.path.abspath(args.out))
    os.makedirs(out_dir, exist_ok=True)
    tmp = tempfile.mkdtemp(dir=out_dir, prefix=".synth-")
    try:
        paths = []
        for i in range(args.stores):
            store = args.store_base + i
            rows = gen_store(args, store, mix, day, arrival_day)
            p = os.path.join(tmp, "%06d.part" % i)
            with open(p, "w", encoding="utf-8", newline="\n") as f:
                for a, e, line in rows:
                    f.write(a + "\t" + e + "\t" + line + "\n")
            paths.append(p)
        handles = [open(p, encoding="utf-8", newline="\n") for p in paths]
        total = 0
        groups = []
        try:
            with open(args.out, "w", encoding="utf-8", newline="\n") as out:
                out.write(HEADER)
                for line in heapq.merge(*handles):
                    parts = line.split("\t", 2)
                    out.write(parts[2])
                    total += 1
                    if parts[0] == (groups[-1][0] if groups else None):
                        groups[-1][1] += 1
                    else:
                        groups.append([parts[0], 1])
        finally:
            for h in handles:
                h.close()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    result = {"type": args.type, "rows": total, "stores": args.stores, "seed": args.seed, "out": args.out, "sha256": sha_file(args.out)}
    if args.schedule_out:
        write_schedule(args.schedule_out, groups)
        result["schedule"] = args.schedule_out
        result["schedule_groups"] = len(groups)
        result["schedule_sha256"] = sha_file(args.schedule_out)
    return result


def write_schedule(path, groups):
    stamps = {}
    for a, _ in groups:
        stamps[a] = datetime.datetime.strptime(a[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=datetime.timezone.utc)
    base = stamps[groups[0][0]]
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write("count\toffset_ns\n")
        for a, n in groups:
            f.write("%d\t%d\n" % (n, int((stamps[a] - base).total_seconds()) * 1000000000))


def run_batches(args):
    if args.stores < args.files_per_batch:
        raise SystemExit("type B needs --stores >= --files-per-batch (%d < %d)" % (args.stores, args.files_per_batch))
    day = datetime.datetime(*[int(x) for x in args.date.split("-")], tzinfo=datetime.timezone.utc)
    arrival_day = day + datetime.timedelta(days=1)
    os.makedirs(args.out, exist_ok=True)
    listing = []
    rows_total = 0
    for b in range(args.batches):
        bdir = os.path.join(args.out, "batch-%03d" % b)
        os.makedirs(bdir, exist_ok=True)
        arrival = fmt_ts(arrival_day, b * args.batch_interval)
        for k in range(args.files_per_batch):
            fidx = b * args.files_per_batch + k
            store = args.store_base + fidx % args.stores
            rng = random.Random("%s:B:%d:%d" % (args.seed, b, k))
            jan_base = 4900000000000 + (store % 100000) * 1000000
            path = os.path.join(bdir, "store-%d-%05d.tsv" % (store, fidx))
            with open(path, "w", encoding="utf-8", newline="\n") as f:
                f.write(HEADER)
                for i in range(args.rows_per_file):
                    txn = "p%d-%d-%d" % (store, b, i)
                    jan = str(jan_base + int(args.jans_per_store * (rng.random() ** args.jan_skew)))
                    et = rng.randrange(86400)
                    ns = rng.randrange(1000000000)
                    ts = fmt_ts(day, et, ns)
                    rec = [txn + "#0", str(store), jan, txn, "purchase_store_order", "3", "0", "store", ts, arrival, ts, str(rng.randint(1, 50) * 1000), "1"]
                    f.write("\t".join(rec) + "\n")
                    rows_total += 1
            listing.append("%s  %s" % (sha_file(path), os.path.relpath(path, args.out)))
    listing.sort(key=lambda s: s.split("  ", 1)[1])
    manifest = os.path.join(args.out, "SHA256SUMS")
    with open(manifest, "w", encoding="utf-8", newline="\n") as f:
        f.write("\n".join(listing) + "\n")
    return {"type": "B", "files": len(listing), "rows": rows_total, "seed": args.seed, "out": args.out, "sha256": sha_file(manifest)}


ARRIVAL_SECONDS_DEFAULT = 1492


def build_parser():
    p = argparse.ArgumentParser(prog="gen_synth.py")
    p.add_argument("--type", required=True, choices=["A", "B", "C"])
    p.add_argument("--out", required=True)
    p.add_argument("--seed", default="1")
    p.add_argument("--date", default="2026-11-16")
    p.add_argument("--stores", type=int, default=None)
    p.add_argument("--store-base", type=int, default=1000)
    p.add_argument("--events-per-store", type=int, default=100000)
    p.add_argument("--jans-per-store", type=int, default=50000)
    p.add_argument("--jan-skew", type=float, default=3.0)
    p.add_argument("--mix", default="")
    p.add_argument("--multi-line-rate", type=float, default=0.05)
    p.add_argument("--dup-rate", type=float, default=0.01)
    p.add_argument("--bursts", type=int, default=12)
    p.add_argument("--burst-min", type=int, default=5000)
    p.add_argument("--burst-max", type=int, default=7000)
    p.add_argument("--arrival-seconds", type=int, default=ARRIVAL_SECONDS_DEFAULT)
    p.add_argument("--files-per-batch", type=int, default=40)
    p.add_argument("--rows-per-file", type=int, default=500)
    p.add_argument("--batches", type=int, default=288)
    p.add_argument("--batch-interval", type=int, default=300)
    p.add_argument("--schedule-out", default="")
    return p


def main(argv):
    args = build_parser().parse_args(argv)
    if args.stores is None:
        args.stores = {"A": 1, "B": 1000, "C": 64}[args.type]
    if args.stores < 1 or args.events_per_store < 1 or args.jans_per_store < 1:
        raise SystemExit("stores, events-per-store and jans-per-store must be positive")
    if args.type == "B":
        if args.schedule_out:
            raise SystemExit("--schedule-out is for types A and C")
        result = run_batches(args)
    else:
        result = run_events(args)
    result["python_version"] = sys.version.split()[0]
    result["args"] = argv
    sys.stdout.write(json.dumps(result, ensure_ascii=False, sort_keys=True) + "\n")


if __name__ == "__main__":
    main(sys.argv[1:])
