import copy
import json
import os
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import metrics_check as mc
import metrics_summary as ms
from metrics_bounds import BOUNDS, NBINS, bin_of


def make_rows(lang="go", shards=2, rate=1000, seconds=62, lat_bin=40, backlog_growth=0, sales_share=1.0, proc_ratio=None, drain=0):
    total = rate * seconds if rate else 100000
    per_tick = total // seconds
    start = {
        "v": 1, "kind": "start", "lang": lang, "runtime_version": "x", "wall_start_unix_ms": 1765456200000,
        "interval_ns": 1000000000, "shards": shards, "replicate": 1, "rate": rate, "chunk": 1 if rate else 2048,
        "total_events": total, "lat_bounds_ns": list(BOUNDS), "argv": ["bench", "--metrics-out", "m.jsonl", "a\"b\\c\td\u00e9\u00fc"],
    }
    rows = [start]
    sched = [0] * NBINS
    ingest = [0] * NBINS
    processed = 0
    for i in range(seconds + 1 + drain):
        t_ns = i * 1000000000
        due = min(total, i * rate + 1) if rate else None
        accepted = min(total, (i * per_tick) + (1 if i else 0))
        lag = backlog_growth * i
        processed = max(0, min(accepted, accepted - lag)) if i < seconds else total
        if proc_ratio is not None:
            if i < seconds:
                processed = int(accepted * proc_ratio)
            elif i < seconds + drain:
                processed = int(total * proc_ratio) + (total - int(total * proc_ratio)) * (i - seconds + 1) // drain
            else:
                processed = total
        if i >= seconds:
            accepted = total
        if processed > 0:
            sched = [0] * NBINS
            sched[lat_bin] = processed
            ingest = [0] * NBINS
            ingest[lat_bin] = processed
        sa = [accepted // shards] * shards
        sa[0] += accepted - sum(sa)
        sp = [processed // shards] * shards
        sp[0] += processed - sum(sp)
        tick = {
            "v": 1, "kind": "tick", "seq": i, "t_ns": t_ns, "due_total": due, "accepted_total": accepted,
            "processed_total": processed, "processed_sales_total": int(processed * sales_share),
            "shard_accepted_total": sa, "shard_processed_total": sp,
            "shard_queue_len": [a - b for a, b in zip(sa, sp)],
            "history_rows_total": processed, "history_bytes_total": processed * 100,
            "lat_sched_hist": list(sched) if rate else None, "lat_ingest_hist": list(ingest) if rate else None,
            "rt": {"gc_count_total": i},
        }
        rows.append(tick)
    rows.append({"v": 1, "kind": "end", "status": "ok", "t_ns": rows[-1]["t_ns"], "ticks": seconds + 1 + drain,
                 "lat_sched_max_ns": 123 if rate else None, "lat_ingest_max_ns": 123 if rate else None})
    return rows


def write(path, rows):
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False, separators=(",", ":")) + "\n")


class BoundsTest(unittest.TestCase):
    def test_table(self):
        cases = [(-5, 0), (0, 0), (1000, 0), (1001, 1), (1120, 1), (1121, 2), (999999999, 120), (1000000000, 120), (1000000001, 121), (100000000000, 160), (100000000001, 161)]
        for v, e in cases:
            self.assertEqual(bin_of(v), e, v)

    def test_shape(self):
        self.assertEqual(len(BOUNDS), 161)
        self.assertEqual(BOUNDS[120], 1000000000)
        self.assertEqual(BOUNDS[:3], [1000, 1120, 1260])
        self.assertEqual(BOUNDS[-1], 100000000000)


class CheckTest(unittest.TestCase):
    def errs(self, rows):
        return mc.check_rows(copy.deepcopy(rows))

    def test_good_with_rate(self):
        self.assertEqual(self.errs(make_rows()), [])

    def test_good_without_rate(self):
        self.assertEqual(self.errs(make_rows(rate=None)), [])

    def test_roundtrip_through_file(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "m.jsonl")
            write(p, make_rows())
            self.assertEqual(mc.check_file(p), [])
            rows, _ = mc.load_rows(p)
            self.assertEqual(rows[0]["argv"][-1], "a\"b\\c\td\u00e9\u00fc")

    def test_missing_key(self):
        rows = make_rows()
        del rows[3]["history_rows_total"]
        self.assertTrue(self.errs(rows))

    def test_extra_key(self):
        rows = make_rows()
        rows[3]["extra"] = 1
        self.assertTrue(self.errs(rows))

    def test_float_in_int_key(self):
        rows = make_rows()
        rows[3]["accepted_total"] = float(rows[3]["accepted_total"])
        self.assertTrue(self.errs(rows))

    def test_bounds_differ(self):
        rows = make_rows()
        rows[0]["lat_bounds_ns"][5] += 1
        self.assertTrue(self.errs(rows))

    def test_hist_length(self):
        rows = make_rows()
        rows[3]["lat_sched_hist"] = rows[3]["lat_sched_hist"][:-1]
        self.assertTrue(self.errs(rows))

    def test_seq_skip(self):
        rows = make_rows()
        rows[4]["seq"] = 9
        self.assertTrue(self.errs(rows))

    def test_cumulative_decrease(self):
        rows = make_rows()
        rows[10]["history_rows_total"] = 0
        self.assertTrue(self.errs(rows))

    def test_sum_mismatch(self):
        rows = make_rows()
        rows[5]["shard_accepted_total"][0] += 1
        self.assertTrue(self.errs(rows))

    def test_chunk_with_rate(self):
        rows = make_rows()
        rows[0]["chunk"] = 4096
        self.assertTrue(self.errs(rows))

    def test_rate_missing_but_hist_present(self):
        rows = make_rows(rate=None)
        rows[3]["lat_sched_hist"] = [0] * NBINS
        self.assertTrue(self.errs(rows))

    def test_end_status_error(self):
        rows = make_rows()
        rows[-1]["status"] = "error"
        self.assertTrue(self.errs(rows))

    def test_end_ticks_mismatch(self):
        rows = make_rows()
        rows[-1]["ticks"] = 3
        self.assertTrue(self.errs(rows))

    def test_not_finished(self):
        rows = make_rows()
        rows[-2]["processed_total"] -= 1
        rows[-2]["shard_processed_total"][0] -= 1
        rows[-2]["shard_queue_len"][0] += 1
        rows[-2]["processed_sales_total"] -= 1
        self.assertTrue(self.errs(rows))

    def test_first_row_not_start(self):
        rows = make_rows()
        rows[0], rows[1] = rows[1], rows[0]
        self.assertTrue(self.errs(rows))

    def test_invalid_json_line(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "m.jsonl")
            with open(p, "w") as f:
                f.write("{bad\n")
            self.assertTrue(mc.check_file(p))

    def test_v_bool_rejected(self):
        rows = make_rows()
        rows[3]["v"] = True
        self.assertTrue(self.errs(rows))
        rows = make_rows()
        rows[0]["v"] = True
        self.assertTrue(self.errs(rows))

    def test_rate_nan_rejected(self):
        for bad in (float("nan"), float("inf"), 0, -5, True):
            rows = make_rows()
            rows[0]["rate"] = bad
            self.assertTrue(self.errs(rows), bad)

    def test_empty_line_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "m.jsonl")
            write(p, make_rows())
            with open(p, "a") as f:
                f.write("\n")
            self.assertTrue(mc.check_file(p))

    def test_history_dir(self):
        rows = make_rows()
        size = rows[-2]["history_bytes_total"]
        with tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, "history-0.tsv"), "wb") as f:
                f.write(b"x" * (size - 10))
            with open(os.path.join(d, "history-1.tsv"), "wb") as f:
                f.write(b"x" * 10)
            self.assertEqual(mc.check_history(rows, d), [])
            with open(os.path.join(d, "history-1.tsv"), "ab") as f:
                f.write(b"x")
            self.assertTrue(mc.check_history(rows, d))

    def test_history_dir_empty(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertTrue(mc.check_history(make_rows(), d))

    def test_history_dir_cli(self):
        rows = make_rows()
        size = rows[-2]["history_bytes_total"]
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "m.jsonl")
            write(p, rows)
            h = os.path.join(d, "h")
            os.mkdir(h)
            with open(os.path.join(h, "history-0.tsv"), "wb") as f:
                f.write(b"x" * size)
            self.assertEqual(mc.main(["--history-dir", h, p]), 0)
            with open(os.path.join(h, "history-0.tsv"), "ab") as f:
                f.write(b"x")
            self.assertEqual(mc.main(["--history-dir", h, p]), 1)

    def test_tick_count_warning(self):
        self.assertIsNone(mc.tick_count_warning(make_rows()))
        rows = make_rows()
        del rows[10:20]
        self.assertTrue(mc.tick_count_warning(rows))

    def test_gaps(self):
        rows = make_rows()
        rows[5]["t_ns"] += 800000000
        gaps = mc.tick_gaps(rows)
        self.assertTrue(gaps)


class SummaryTest(unittest.TestCase):
    def test_percentile(self):
        h = [0] * NBINS
        h[10] = 90
        h[20] = 9
        h[130] = 1
        self.assertEqual(ms.percentile_bound(h, 0.5), BOUNDS[10])
        self.assertEqual(ms.percentile_bound(h, 0.99), BOUNDS[20])
        self.assertEqual(ms.percentile_bound(h, 1.0), BOUNDS[130])
        h2 = [0] * NBINS
        h2[161] = 5
        self.assertIsNone(ms.percentile_bound(h2, 0.5))
        self.assertIsNone(ms.percentile_bound([0] * NBINS, 0.5))

    def run_file(self, rows, **kw):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "m.jsonl")
            write(p, rows)
            return ms.summarize(p, **kw)

    def test_throughput(self):
        s = self.run_file(make_rows(rate=1000, seconds=62), p99_ms=1000.0)
        self.assertAlmostEqual(s["throughput_ev_s"], 1000.0, delta=1.0)
        self.assertEqual(s["lat_sched"]["max_ns"], 123)

    def test_sales_share(self):
        s = self.run_file(make_rows(sales_share=0.5))
        self.assertAlmostEqual(s["sales_throughput_ev_s"] / s["throughput_ev_s"], 0.5, places=2)

    def test_not_late(self):
        s = self.run_file(make_rows(lat_bin=100))
        self.assertTrue(s["judgement"]["not_late"])

    def test_late_by_latency(self):
        s = self.run_file(make_rows(lat_bin=130))
        j = s["judgement"]
        self.assertFalse(j["latency_ok"])
        self.assertFalse(j["not_late"])

    def test_late_by_backlog(self):
        s = self.run_file(make_rows(lat_bin=100, backlog_growth=300))
        j = s["judgement"]
        self.assertTrue(j["latency_ok"])
        self.assertFalse(j["backlog_ok"])

    def test_late_hidden_by_drain(self):
        rows = make_rows(lat_bin=100, proc_ratio=0.9, drain=10)
        self.assertEqual(mc.check_rows(copy.deepcopy(rows)), [])
        j = self.run_file(rows)["judgement"]
        self.assertFalse(j["backlog_ok"])
        self.assertFalse(j["not_late"])
        self.assertEqual(j["stage_end_ns"], 62 * 1000000000)

    def test_drain_does_not_change_good_run(self):
        a = self.run_file(make_rows(lat_bin=100))["judgement"]
        b = self.run_file(make_rows(lat_bin=100, proc_ratio=1.0, drain=10))["judgement"]
        self.assertTrue(a["not_late"])
        self.assertTrue(b["not_late"])
        self.assertEqual(a["stage_end_ns"], b["stage_end_ns"])

    def test_p99_bound_used(self):
        s = self.run_file(make_rows(lat_bin=100), p99_ms=950.0)
        self.assertEqual(s["judgement"]["p99_bound_used_ms"], 891.0)

    def test_short_run_not_judged(self):
        s = self.run_file(make_rows(seconds=10))
        self.assertFalse(s["judgement"]["judged"])

    def test_no_rate_has_no_judgement(self):
        s = self.run_file(make_rows(rate=None))
        self.assertNotIn("judgement", s)

    def test_aggregate_drops_first(self):
        with tempfile.TemporaryDirectory() as d:
            paths = []
            for i, secs in enumerate([20, 10, 10, 10]):
                p = os.path.join(d, "m%d.jsonl" % i)
                rows = make_rows(rate=None, seconds=secs)
                write(p, rows)
                paths.append(p)
            a = ms.aggregate(paths)
            self.assertEqual(a["runs"], 4)
            self.assertEqual(a["kept"], 3)

    def test_aggregate_sorts_by_start_time(self):
        with tempfile.TemporaryDirectory() as d:
            paths = []
            for i, (secs, wall) in enumerate([(10, 3000), (10, 2000), (20, 1000)]):
                p = os.path.join(d, "a%d.jsonl" % i)
                rows = make_rows(rate=None, seconds=secs)
                rows[0]["wall_start_unix_ms"] = wall
                write(p, rows)
                paths.append(p)
            a = ms.aggregate(paths)
            self.assertEqual(a["runs"], 3)
            self.assertEqual(a["kept"], 2)
            self.assertAlmostEqual(a["median_ev_s"], 100000 / 10, delta=1)

    def test_aggregate_rejects_mixed(self):
        cases = [("lang", "rust"), ("shards", 4), ("replicate", 2), ("rate", 1000)]
        for key, val in cases:
            with tempfile.TemporaryDirectory() as d:
                paths = []
                for i in range(3):
                    p = os.path.join(d, "m%d.jsonl" % i)
                    rows = make_rows(rate=None, seconds=10)
                    rows[0]["wall_start_unix_ms"] += i
                    if i == 2:
                        rows[0][key] = val
                    write(p, rows)
                    paths.append(p)
                with self.assertRaises(ValueError, msg=key):
                    ms.aggregate(paths)

    def test_svg(self):
        h = [0] * NBINS
        h[10] = 100
        out = ms.svg(h, "go rate=1000 sched", 8.0)
        self.assertTrue(out.startswith("<svg"))
        self.assertIn("<rect", out)

    def test_cli(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "m.jsonl")
            write(p, make_rows())
            self.assertEqual(ms.main(["run", p]), 0)
            self.assertEqual(ms.main(["svg", p, "--out", os.path.join(d, "o.svg")]), 0)
            self.assertTrue(os.path.exists(os.path.join(d, "o.svg")))
            self.assertEqual(mc.main([p]), 0)


if __name__ == "__main__":
    unittest.main()
