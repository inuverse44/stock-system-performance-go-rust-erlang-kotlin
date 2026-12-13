import json
import os
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(HERE, "ramp_doubling_summary.py")


def judge(fracs, drain=2):
    per = []
    seq = 0
    for k, f in enumerate(fracs):
        for _ in range(3):
            seq += 1
            per.append({"seq": seq, "arrivals": 10 * 2**k, "applied": 10 * 2**k, "fraction_within": f})
    for _ in range(drain):
        seq += 1
        per.append({"seq": seq, "arrivals": 0, "applied": 5, "fraction_within": 0.5})
    return {"lang": "go", "verdict": "fail", "per_second": per}


def run(j, *extra):
    with tempfile.TemporaryDirectory() as d:
        p = os.path.join(d, "j.json")
        with open(p, "w", encoding="utf-8") as f:
            f.write(json.dumps(j) + "\n")
        r = subprocess.run([sys.executable, "-I", SCRIPT, p] + list(extra), capture_output=True, text=True)
    return r


class RampDoublingSummaryTest(unittest.TestCase):
    def test_limit_range(self):
        r = run(judge([1.0, 1.0, 1.0, 0.5, 0.2], drain=0))
        self.assertEqual(r.returncode, 0, r.stderr)
        out = json.loads(r.stdout)
        self.assertEqual(out["limit"], {"kind": "range", "last_ok_rate": 20, "first_below_rate": 40})
        self.assertEqual(out["steps"][2]["seconds_below"], 1)
        self.assertEqual(out["steps"][1]["min_fraction"], 1.0)

    def test_late_events_count_in_the_step_that_sent_them(self):
        j = judge([1.0, 1.0, 1.0, 1.0], drain=0)
        j["per_second"][6]["fraction_within"] = 0.9
        out = json.loads(run(j).stdout)
        self.assertEqual(out["limit"], {"kind": "range", "last_ok_rate": 10, "first_below_rate": 20})

    def test_not_reached(self):
        r = run(judge([1.0, 1.0, 0.995], drain=0))
        out = json.loads(r.stdout)
        self.assertEqual(out["limit"], {"kind": "not_reached", "at_least": 40})

    def test_first_step_below(self):
        out = json.loads(run(judge([0.3, 0.2], drain=0)).stdout)
        self.assertEqual(out["limit"]["last_ok_rate"], None)
        self.assertEqual(out["limit"]["first_below_rate"], 10)

    def test_drain_counts_in_last_step(self):
        out = json.loads(run(judge([1.0, 1.0], drain=2)).stdout)
        self.assertEqual(out["steps"][-1]["seconds"], 4)
        self.assertEqual(out["limit"]["kind"], "range")
        self.assertEqual(out["limit"]["first_below_rate"], 20)

    def test_unreadable_file(self):
        r = subprocess.run([sys.executable, "-I", SCRIPT, "/nonexistent.json"], capture_output=True, text=True)
        self.assertEqual(r.returncode, 1)
        self.assertIn("error", json.loads(r.stdout))


if __name__ == "__main__":
    unittest.main()
