import os
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(HERE, "scenes.py")


def read(path):
    with open(path, encoding="utf-8") as f:
        lines = f.read().split("\n")
    assert lines[0] == "count\toffset_ns"
    return [tuple(int(x) for x in l.split("\t")) for l in lines[1:] if l]


class ScenesTest(unittest.TestCase):
    def test_totals_and_shape(self):
        with tempfile.TemporaryDirectory() as d:
            r = subprocess.run([sys.executable, "-I", SCRIPT, "--outdir", d], capture_output=True, text=True)
            self.assertEqual(r.returncode, 0, r.stderr)
            want = {"calm": 600, "peak": 24000, "purchase": 5600, "overlap": 17000, "ramp": 63000}
            for name, total in want.items():
                rows = read(os.path.join(d, "schedule-%s.tsv" % name))
                self.assertEqual(sum(c for c, _ in rows), total, name)
                offsets = [o for _, o in rows]
                self.assertEqual(offsets, sorted(set(offsets)), name)
            purchase = dict((o // 1000000000, c) for c, o in read(os.path.join(d, "schedule-purchase.tsv")))
            self.assertEqual(purchase[60], 2 + 5000)
            self.assertEqual(purchase[59], 2)
            ramp = dict((o // 1000000000, c) for c, o in read(os.path.join(d, "schedule-ramp.tsv")))
            self.assertEqual(ramp[0], 10)
            self.assertEqual(ramp[599], 200)

    def test_ramp_doubling(self):
        with tempfile.TemporaryDirectory() as d:
            r = subprocess.run([sys.executable, "-I", SCRIPT, "--outdir", d, "--doubling-steps", "4", "--doubling-seconds", "5"], capture_output=True, text=True)
            self.assertEqual(r.returncode, 0, r.stderr)
            rows = dict((o // 1000000000, c) for c, o in read(os.path.join(d, "schedule-ramp-doubling.tsv")))
            self.assertEqual([rows[0], rows[5], rows[10], rows[15]], [10, 20, 40, 80])
            self.assertEqual(sum(rows.values()), 5 * 150)
            self.assertIn("ramp-doubling\t750\t20", r.stdout)

    def test_ramp_doubling_args_refused(self):
        with tempfile.TemporaryDirectory() as d:
            r = subprocess.run([sys.executable, "-I", SCRIPT, "--outdir", d, "--doubling-steps", "0"], capture_output=True, text=True)
            self.assertEqual(r.returncode, 2)

    def test_burst_size(self):
        with tempfile.TemporaryDirectory() as d:
            subprocess.run([sys.executable, "-I", SCRIPT, "--outdir", d, "--burst", "100"], check=True, capture_output=True)
            rows = read(os.path.join(d, "schedule-overlap.tsv"))
            self.assertEqual(sum(c for c, _ in rows), 12100)


if __name__ == "__main__":
    unittest.main()
