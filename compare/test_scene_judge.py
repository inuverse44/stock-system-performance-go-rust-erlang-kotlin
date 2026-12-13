import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import metrics_check as mc
import scene_judge as sj
from metrics_bounds import BOUNDS, NBINS

FAST_BIN = 40
SLOW_BIN = 130


def rows(per_second, slow_from=None, stop_early=False):
    total = sum(per_second)
    start = {
        "v": 1, "kind": "start", "lang": "go", "runtime_version": "x", "wall_start_unix_ms": 1765456200000,
        "interval_ns": 1000000000, "shards": 2, "replicate": 1, "rate": None,
        "schedule": {"groups": len(per_second), "speed": 1, "send": "group"}, "chunk": None,
        "total_events": total, "lat_bounds_ns": list(BOUNDS), "argv": ["bench"],
    }
    out = [start]
    hist = [0] * NBINS
    done = 0
    due = 0
    for i in range(len(per_second) + 1):
        if i < len(per_second):
            due += per_second[i]
        n = per_second[i] if i < len(per_second) else 0
        if stop_early and i >= len(per_second) - 1:
            n = 0
        hist[SLOW_BIN if slow_from is not None and i >= slow_from else FAST_BIN] += n
        done += n
        sa = [done // 2, done - done // 2]
        out.append({
            "v": 1, "kind": "tick", "seq": i, "t_ns": i * 1000000000, "due_total": due,
            "accepted_total": done, "processed_total": done, "processed_sales_total": done,
            "shard_accepted_total": sa, "shard_processed_total": list(sa), "shard_queue_len": [0, 0],
            "history_rows_total": done, "history_bytes_total": done,
            "lat_sched_hist": list(hist), "lat_ingest_hist": list(hist), "rt": {},
        })
    out.append({"v": 1, "kind": "end", "status": "ok", "t_ns": out[-1]["t_ns"], "ticks": len(per_second) + 1,
                "lat_sched_max_ns": 1, "lat_ingest_max_ns": 1})
    return out


class SceneJudgeTest(unittest.TestCase):
    def test_check_accepts_schedule_rows(self):
        self.assertEqual(mc.check_rows(rows([200] * 5)), [])

    def test_check_rejects_schedule_with_chunk(self):
        r = rows([200] * 5)
        r[0]["chunk"] = 1
        self.assertTrue(mc.check_rows(r))

    def test_check_rejects_accepted_above_due(self):
        r = rows([200] * 5)
        r[3]["due_total"] -= 1
        self.assertTrue(mc.check_rows(r))

    def test_pass(self):
        r = rows([200] * 5)
        res = sj.judge(r[0], r[1:-1], 1000.0, 0.99, 100)
        self.assertEqual(res["verdict"], "pass")
        self.assertIsNone(res["first_second_below_share"])

    def test_fail_when_slow_and_knee_found(self):
        r = rows([200] * 6, slow_from=3)
        res = sj.judge(r[0], r[1:-1], 1000.0, 0.99, 100)
        self.assertEqual(res["verdict"], "fail")
        self.assertEqual(res["first_second_below_share"]["seq"], 3)
        self.assertEqual(res["first_second_below_share"]["arrivals_per_s"], 200.0)

    def test_incomplete_fails(self):
        r = rows([200] * 5, stop_early=True)
        res = sj.judge(r[0], r[1:-1], 1000.0, 0.99, 100)
        self.assertEqual(res["verdict"], "fail")
        self.assertEqual(res["reason"], "incomplete")

    def test_small_seconds_are_hidden_but_count_for_the_knee(self):
        r = rows([10] * 6, slow_from=2)
        res = sj.judge(r[0], r[1:-1], 1000.0, 0.99, 100)
        self.assertEqual(res["first_second_below_share"]["seq"], 2)
        self.assertTrue(all(x["fraction_within"] is None for x in res["per_second"]))

    def run_cli(self, rs):
        import json
        import subprocess
        import tempfile
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "m.jsonl")
            with open(p, "w", encoding="utf-8", newline="\n") as f:
                for x in rs:
                    f.write(json.dumps(x) + "\n")
            r = subprocess.run([sys.executable, "-I", os.path.join(HERE, "scene_judge.py"), p], capture_output=True, text=True)
        return r

    def test_cli_pass(self):
        import json
        r = self.run_cli(rows([200] * 5))
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(json.loads(r.stdout)["verdict"], "pass")

    def test_cli_incomplete_run_prints_json(self):
        import json
        full = rows([200] * 5)
        for rs in (full[:-1], rows([200] * 5, stop_early=True)):
            r = self.run_cli(rs)
            self.assertEqual(r.returncode, 1)
            self.assertEqual(r.stderr, "")
            out = json.loads(r.stdout)
            self.assertEqual(out["verdict"], "fail")
            self.assertEqual(out["reason"], "incomplete")

    def test_requires_schedule(self):
        r = rows([200] * 3)
        r[0]["schedule"] = None
        with self.assertRaises(ValueError):
            sj.judge(r[0], r[1:-1], 1000.0, 0.99, 100)


if __name__ == "__main__":
    unittest.main()
