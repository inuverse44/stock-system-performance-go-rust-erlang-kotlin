import os
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(HERE, "daily_schedule.py")


def make(events, *extra):
    d = tempfile.mkdtemp()
    out = os.path.join(d, "s.tsv")
    subprocess.run([sys.executable, "-I", SCRIPT, "--events", str(events), "--out", out, *extra], capture_output=True, check=True)
    with open(out, encoding="utf-8") as f:
        lines = f.read().split("\n")
    return lines


class DailyScheduleTest(unittest.TestCase):
    def test_counts_sum_to_events(self):
        for n in (1, 1000, 1641600):
            lines = make(n)
            self.assertEqual(lines[0], "count\toffset_ns")
            rows = [l.split("\t") for l in lines[1:] if l]
            self.assertEqual(sum(int(r[0]) for r in rows), n)

    def test_offsets_increase_and_follow_the_cycle(self):
        lines = make(1641600)
        rows = [tuple(int(x) for x in l.split("\t")) for l in lines[1:] if l]
        offsets = [r[1] for r in rows]
        self.assertEqual(offsets, sorted(set(offsets)))
        by_second = {o // 1000000000: c for c, o in rows}
        self.assertLessEqual(by_second[6 * 3600], 3)
        self.assertGreaterEqual(by_second[18 * 3600], 34)
        self.assertLessEqual(max(by_second.values()), 37)

    def test_rejects_bad_arguments(self):
        r = subprocess.run([sys.executable, "-I", SCRIPT, "--events", "0", "--out", os.devnull], capture_output=True)
        self.assertNotEqual(r.returncode, 0)
        r = subprocess.run([sys.executable, "-I", SCRIPT, "--events", "10", "--low", "0", "--peak", "0", "--out", os.devnull], capture_output=True)
        self.assertEqual(r.returncode, 1)
        self.assertNotIn(b"ZeroDivisionError", r.stderr)


if __name__ == "__main__":
    unittest.main()
