import bisect
import os
import sys

COLS = [
    "event_id", "store", "jan", "txn", "event_type", "strategy", "priority",
    "stored_at", "event_time", "arrival_time", "calc_time", "qty_milli",
    "expect_effective",
]
HIST_HEADER = (
    "seq\tstore\tjan\tevent_id\ttxn\tevent_type\tstrategy\taction\tdelta_milli\t"
    "event_time\tcalc_time\tarrival_time\tstored_at\tbalance_after_milli\n"
)


class Event:
    __slots__ = tuple(COLS[:-1]) + ("key",)

    def __init__(self, f):
        self.event_id = f[0]
        self.store = int(f[1])
        self.jan = f[2]
        self.txn = f[3]
        self.event_type = f[4]
        self.strategy = int(f[5])
        self.priority = int(f[6])
        self.stored_at = f[7]
        self.event_time = f[8]
        self.arrival_time = f[9]
        self.calc_time = f[10]
        self.qty_milli = int(f[11])
        self.key = (self.calc_time, 0 if self.strategy == 2 else 1, self.event_id)


def effective_ids(events):
    eff = set()
    s2 = [e for e in events if e.strategy == 2]
    s3 = [e for e in events if e.strategy == 3]
    s4 = [e for e in events if e.strategy == 4]
    s5 = [e for e in events if e.strategy == 5]
    for e in events:
        if e.strategy == 1:
            eff.add(e.event_id)
    if s2:
        eff.add(max(s2, key=lambda e: (e.event_time, e.event_id)).event_id)
    if s3:
        eff.add(max(s3, key=lambda e: (e.event_time, e.event_id)).event_id)
    elif s4:
        eff.add(max(s4, key=lambda e: (e.priority, e.event_time, e.event_id)).event_id)
    elif s5:
        eff.add(max(s5, key=lambda e: (e.event_time, e.event_id)).event_id)
    return eff


def fmt_qty(milli):
    sign = "-" if milli < 0 else ""
    a = abs(milli)
    return "%s%d.%03d" % (sign, a // 1000, a % 1000)


def balance_of(rows):
    last_set = -1
    n = len(rows)
    for i in range(n):
        if rows[i][0][1] == 0:
            last_set = i
    total = 0
    start = 0
    if last_set >= 0:
        total = rows[last_set][1]
        start = last_set + 1
    for i in range(start, n):
        total += rows[i][1]
    return total


class Engine:
    def __init__(self):
        self.seen = set()
        self.txns = {}
        self.eff = {}
        self.rows = {}
        self.seq = {}
        self.has_store_row = set()
        self.history = []
        self.out = []

    def ingest(self, events):
        for e in events:
            self.one(e)

    def one(self, e):
        k = (e.store, e.event_id)
        if k in self.seen:
            return
        self.seen.add(k)
        if e.stored_at == "store":
            self.has_store_row.add((e.store, e.jan))
        tk = (e.store, e.txn)
        lst = self.txns.setdefault(tk, [])
        lst.append(e)
        old = self.eff.get(tk, set())
        new = effective_ids(lst)
        self.eff[tk] = new
        cancelled = [x for x in lst if x.event_id in old and x.event_id not in new]
        applied = [x for x in lst if x.event_id in new and x.event_id not in old]
        jk = (e.store, e.jan)
        rows = self.rows.setdefault(jk, [])
        for x in cancelled:
            if x.stored_at == "store":
                rows.remove((x.key, x.qty_milli))
        for x in applied:
            if x.stored_at == "store":
                bisect.insort(rows, (x.key, x.qty_milli))
        bal = balance_of(rows)
        for x in cancelled:
            self.emit(x, "cancel", -x.qty_milli, e.arrival_time, bal)
        for x in applied:
            self.emit(x, "set" if x.strategy == 2 else "apply", x.qty_milli, e.arrival_time, bal)

    def emit(self, x, action, delta, arrival, bal):
        s = self.seq.get(x.store, 0) + 1
        self.seq[x.store] = s
        self.out.append((x.store, s, "\t".join([
            str(s), str(x.store), x.jan, x.event_id, x.txn, x.event_type, str(x.strategy),
            action, str(delta), x.event_time, x.calc_time, arrival, x.stored_at, str(bal),
        ]) + "\n"))


def balance_of_at(rows, at):
    sel = [r for r in rows if r[0][0] <= at]
    return balance_of(sel)


def read_events(path):
    with open(path, encoding="utf-8", newline="") as f:
        header = f.readline().rstrip("\n").split("\t")
        if header != COLS:
            raise SystemExit("bad header in %s" % path)
        return [Event(l.rstrip("\n").split("\t")) for l in f if l.strip()]


def write_history(eng, path):
    with open(path, "w", encoding="utf-8", newline="") as w:
        w.write(HIST_HEADER)
        for _, _, line in eng.out:
            w.write(line)


def write_balance(eng, at, path):
    res = []
    for (store, jan) in eng.has_store_row:
        res.append((store, jan, balance_of_at(eng.rows.get((store, jan), []), at)))
    res.sort(key=lambda r: (r[0], r[1]))
    with open(path, "w", encoding="utf-8", newline="") as w:
        w.write("store,jan,as_of,qty\n")
        for store, jan, b in res:
            w.write("%d,%s,%s,%s\n" % (store, jan, at, fmt_qty(b)))


def parse_args(argv):
    opts = {"in": []}
    i = 0
    while i < len(argv):
        a = argv[i]
        if not a.startswith("--"):
            raise SystemExit("bad arg %s" % a)
        v = argv[i + 1]
        if a == "--in":
            opts["in"].append(v)
        else:
            opts[a[2:]] = v
        i += 2
    return opts


def main(argv):
    if len(argv) < 2:
        raise SystemExit("usage: engine.py ingest|balance ...")
    cmd = argv[1]
    o = parse_args(argv[2:])
    eng = Engine()
    for p in o["in"]:
        eng.ingest(read_events(p))
    if cmd == "ingest":
        os.makedirs(o["out"], exist_ok=True)
        write_history(eng, os.path.join(o["out"], "history-0.tsv"))
    elif cmd == "balance":
        write_balance(eng, o["at"], o["out"])
        if "history" in o:
            write_history(eng, o["history"])
    else:
        raise SystemExit("unknown command")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
