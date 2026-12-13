import hashlib
import os
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
GEN = os.path.join(HERE, "gen_synth.py")
sys.path.insert(0, os.path.join(ROOT, "reference"))
import engine as ref

SMALL = ["--events-per-store", "2000", "--jans-per-store", "300", "--bursts", "2", "--burst-min", "100", "--burst-max", "200", "--arrival-seconds", "60"]


def run(*args):
    r = subprocess.run([sys.executable, "-I", GEN, *args], capture_output=True, text=True, check=True)
    return r.stdout


def read_rows(path):
    with open(path, encoding="utf-8") as f:
        header = f.readline().rstrip("\n").split("\t")
        rows = [l.rstrip("\n").split("\t") for l in f]
    return header, rows


def sha(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


class TypeATest(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.TemporaryDirectory()
        self.out = os.path.join(self.d.name, "a.tsv")
        run("--type", "A", "--stores", "3", "--out", self.out, "--seed", "7", *SMALL)

    def tearDown(self):
        self.d.cleanup()

    def test_header_and_columns(self):
        header, rows = read_rows(self.out)
        self.assertEqual(header, ref.COLS)
        self.assertTrue(all(len(r) == 13 for r in rows))
        self.assertGreaterEqual(len(rows), 3 * 2000)

    def test_sorted_by_arrival_then_event_id(self):
        _, rows = read_rows(self.out)
        keys = [(r[9], r[0]) for r in rows]
        self.assertEqual(keys, sorted(keys))

    def test_same_seed_same_bytes_other_seed_differs(self):
        out2 = os.path.join(self.d.name, "a2.tsv")
        out3 = os.path.join(self.d.name, "a3.tsv")
        run("--type", "A", "--stores", "3", "--out", out2, "--seed", "7", *SMALL)
        run("--type", "A", "--stores", "3", "--out", out3, "--seed", "8", *SMALL)
        self.assertEqual(sha(self.out), sha(out2))
        self.assertNotEqual(sha(self.out), sha(out3))

    def test_expect_effective_matches_reference(self):
        events = ref.read_events(self.out)
        by_txn = {}
        for e in events:
            by_txn.setdefault((e.store, e.txn), []).append(e)
        _, rows = read_rows(self.out)
        flag = {(r[1], r[0]): r[12] for r in rows}
        for (store, txn), evs in by_txn.items():
            eff = ref.effective_ids(evs)
            for e in evs:
                self.assertEqual(flag[(str(store), e.event_id)], "1" if e.event_id in eff else "0")

    def test_one_jan_per_txn_and_shared_arrival(self):
        _, rows = read_rows(self.out)
        jans, arrs = {}, {}
        for r in rows:
            k = (r[1], r[3])
            jans.setdefault(k, set()).add(r[2])
            arrs.setdefault(k, set()).add(r[9])
        self.assertTrue(all(len(v) == 1 for v in jans.values()))
        self.assertTrue(all(len(v) == 1 for v in arrs.values()))

    def test_duplicates_are_identical_rows(self):
        _, rows = read_rows(self.out)
        seen = {}
        dups = 0
        for r in rows:
            k = (r[1], r[0])
            if k in seen:
                dups += 1
                self.assertEqual(seen[k], r)
            seen[k] = r
        self.assertGreater(dups, 0)

    def test_timestamp_format(self):
        _, rows = read_rows(self.out)
        for r in rows[:50]:
            for i in (8, 9, 10):
                self.assertRegex(r[i], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{9}Z$")

    def test_reference_engine_runs(self):
        outdir = os.path.join(self.d.name, "hist")
        r = subprocess.run([sys.executable, "-I", os.path.join(ROOT, "reference", "engine.py"), "ingest", "--in", self.out, "--out", outdir], capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)


class TypeCTest(unittest.TestCase):
    def test_sales_only(self):
        with tempfile.TemporaryDirectory() as d:
            out = os.path.join(d, "c.tsv")
            run("--type", "C", "--stores", "4", "--out", out, "--seed", "1", "--events-per-store", "1000", "--jans-per-store", "100")
            _, rows = read_rows(out)
            self.assertEqual({r[5] for r in rows}, {"1"})
            self.assertEqual({r[12] for r in rows}, {"1"})
            self.assertEqual(len({r[1] for r in rows}), 4)


class DefaultShapeTest(unittest.TestCase):
    def test_default_store(self):
        with tempfile.TemporaryDirectory() as d:
            out = os.path.join(d, "a.tsv")
            res = run("--type", "A", "--stores", "1", "--out", out, "--seed", "1")
            self.assertIn("python_version", res)
            _, rows = read_rows(out)
            self.assertGreaterEqual(len(rows), 100000)
            self.assertLess(len(rows), 101000)
            per_sec = {}
            seen = set()
            dups = 0
            for r in rows:
                per_sec[r[9]] = per_sec.get(r[9], 0) + 1
                k = (r[1], r[0])
                if k in seen:
                    dups += 1
                seen.add(k)
            self.assertEqual(sum(1 for v in per_sec.values() if v >= 5000), 12)
            self.assertTrue(1300 <= len(per_sec) <= 1500)
            self.assertTrue(0.005 <= dups / len(rows) <= 0.015)

    def test_type_c_deterministic(self):
        with tempfile.TemporaryDirectory() as d:
            a, b = os.path.join(d, "a.tsv"), os.path.join(d, "b.tsv")
            for o in (a, b):
                run("--type", "C", "--stores", "3", "--out", o, "--seed", "5", "--events-per-store", "500", "--jans-per-store", "50")
            self.assertEqual(sha(a), sha(b))


class TypeBTest(unittest.TestCase):
    def test_too_few_stores_stops(self):
        with tempfile.TemporaryDirectory() as d:
            r = subprocess.run([sys.executable, "-I", GEN, "--type", "B", "--out", os.path.join(d, "b"), "--stores", "10"], capture_output=True, text=True)
            self.assertNotEqual(r.returncode, 0)
            self.assertFalse(os.path.exists(os.path.join(d, "b")))

    def test_batches(self):
        with tempfile.TemporaryDirectory() as d:
            out = os.path.join(d, "b")
            res = run("--type", "B", "--out", out, "--seed", "1", "--stores", "100", "--files-per-batch", "40", "--rows-per-file", "5", "--batches", "3", "--jans-per-store", "50")
            self.assertIn('"files": 120', res)
            batches = sorted(x for x in os.listdir(out) if x.startswith("batch-"))
            self.assertEqual(len(batches), 3)
            for b in batches:
                files = os.listdir(os.path.join(out, b))
                self.assertEqual(len(files), 40)
                arrivals = set()
                for f in files:
                    _, rows = read_rows(os.path.join(out, b, f))
                    self.assertEqual(len(rows), 5)
                    arrivals |= {r[9] for r in rows}
                self.assertEqual(len(arrivals), 1)
            res2 = run("--type", "B", "--out", out + "2", "--seed", "1", "--stores", "100", "--files-per-batch", "40", "--rows-per-file", "5", "--batches", "3", "--jans-per-store", "50")
            self.assertEqual(res.split('"sha256"')[1], res2.split('"sha256"')[1])


class ScheduleTest(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.TemporaryDirectory()
        self.out = os.path.join(self.d.name, "c.tsv")
        self.sched = os.path.join(self.d.name, "c.sched.tsv")
        self.stdout = run("--type", "C", "--stores", "3", "--out", self.out, "--seed", "5", "--schedule-out", self.sched, *SMALL)

    def tearDown(self):
        self.d.cleanup()

    def read_schedule(self):
        with open(self.sched, encoding="utf-8") as f:
            lines = f.read().split("\n")
        self.assertEqual(lines[0], "count\toffset_ns")
        self.assertEqual(lines[-1], "")
        return [tuple(int(x) for x in l.split("\t")) for l in lines[1:-1]]

    def test_counts_cover_every_row_in_order(self):
        _, rows = read_rows(self.out)
        groups = self.read_schedule()
        self.assertEqual(sum(c for c, _ in groups), len(rows))
        pos = 0
        for count, _ in groups:
            self.assertEqual(len({r[9] for r in rows[pos:pos + count]}), 1)
            pos += count

    def test_groups_are_arrival_seconds(self):
        _, rows = read_rows(self.out)
        groups = self.read_schedule()
        self.assertEqual(len(groups), len({r[9] for r in rows}))
        self.assertEqual(groups[0][1], 0)
        offsets = [o for _, o in groups]
        self.assertEqual(offsets, sorted(set(offsets)))
        self.assertTrue(all(o % 1000000000 == 0 for o in offsets))

    def test_offsets_match_arrival_times(self):
        import datetime

        _, rows = read_rows(self.out)
        groups = self.read_schedule()

        def sec(ts):
            return datetime.datetime.strptime(ts[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=datetime.timezone.utc)

        base = sec(rows[0][9])
        pos = 0
        for count, offset in groups:
            self.assertEqual(int((sec(rows[pos][9]) - base).total_seconds()) * 1000000000, offset)
            pos += count

    def test_stdout_reports_schedule(self):
        import json

        d = json.loads(self.stdout)
        self.assertEqual(d["schedule"], self.sched)
        self.assertEqual(d["schedule_groups"], len(self.read_schedule()))
        self.assertEqual(d["schedule_sha256"], sha(self.sched))

    def test_same_seed_same_schedule(self):
        sched2 = os.path.join(self.d.name, "c2.sched.tsv")
        run("--type", "C", "--stores", "3", "--out", os.path.join(self.d.name, "c2.tsv"), "--seed", "5", "--schedule-out", sched2, *SMALL)
        self.assertEqual(sha(self.sched), sha(sched2))

    def test_type_b_refuses_schedule(self):
        r = subprocess.run([sys.executable, "-I", GEN, "--type", "B", "--stores", "4", "--files-per-batch", "2", "--batches", "1", "--rows-per-file", "5", "--out", os.path.join(self.d.name, "b"), "--schedule-out", os.path.join(self.d.name, "b.sched")], capture_output=True, text=True)
        self.assertNotEqual(r.returncode, 0)
        self.assertFalse(os.path.exists(os.path.join(self.d.name, "b.sched")))

    def test_no_schedule_unless_asked(self):
        out = os.path.join(self.d.name, "n.tsv")
        stdout = run("--type", "C", "--stores", "3", "--out", out, "--seed", "5", *SMALL)
        self.assertNotIn("schedule", stdout)


if __name__ == "__main__":
    unittest.main()
