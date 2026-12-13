# synth

`gen_synth.py` generates synthetic data. Standard library only; run it with `python3 -I`. With a fixed seed the output is byte-for-byte the same.

```
python3 -I synth/test_gen_synth.py
python3 -I synth/gen_synth.py --type A --stores 64 --out /tmp/stock-proto/data/a.tsv --seed 1
python3 -I synth/gen_synth.py --type C --stores 64 --out /tmp/stock-proto/data/c.tsv --seed 1
python3 -I synth/gen_synth.py --type B --out /tmp/stock-proto/data/b --seed 1
```

Types: A is one day for S stores, resembling one busy store. B is a purchase batch every 5 minutes, 40 files. C is sales only.

| Topic | Details |
|---|---|
| Output | A and C write the same 13 columns as `events.tsv` to one file, ordered by arrival time and `event_id`. B writes one file per store under `batch-NNN/` with a `SHA256SUMS` file. One line of JSON (row count and sha256) is printed to stdout |
| Defaults | 100,000 events per store per day, 50,000 JANs, 12 large bursts (5,000–7,000 each), 1% duplicates, 5% of transactions with 2 rows. All can be changed by arguments |
| Correctness | `expect_effective` matches the reference implementation's `effective_ids` (tested). One JAN per transaction. Rows of the same transaction have the same arrival time |
| Provisional values | The mix of kinds (sales 80%, store arrival 10%, stock confirmation 7%, replacement 3%) is provisional and not matched to real counts [unverified]. With skew 3.0, a store actually produces about 31,700 distinct JANs, fewer than the default 50,000. For type C, use S at least as large as the N being measured |
| Schedule | `--schedule-out FILE` (types A and C) also writes a schedule: a `count` and `offset_ns` line for each arrival second, in the order of the events file, with the offset counted from the first arrival. `bench --schedule FILE --speed N` plays it back; the offsets span the day, so pass a large `--speed` to shorten the run. The size and shape of the peaks come from `--bursts`, `--burst-min`, `--burst-max` and `--arrival-seconds`. Type B does not take it. The schedule covers the events file as written, so it cannot be combined with `--replicate` |
| Daily cycle | `daily_schedule.py --events N --out FILE` writes a one-day schedule with a daily cycle: about 2 arrivals per second at 06:00 rising to about 36 at 18:00 (`--low`, `--peak`, `--min-hour`), one group per second. The rates are example values. The rates are reached when N is about 1,640,000 (the average rate times 86,400 seconds); a smaller N lowers all of them in proportion. N must equal the number of events in the input file (`wc -l` minus the header line). Example: `python3 -I synth/gen_synth.py --type A --stores 10 --events-per-store 164160 --out a.tsv` and `python3 -I synth/daily_schedule.py --events $(($(wc -l < a.tsv) - 1)) --out s.tsv`, then `bench --in a.tsv --schedule s.tsv --speed 1000` replays the day in about 86 seconds |
| Scenes | `scenes.py --outdir DIR [--burst N]` writes five schedules for short test scenes: `schedule-calm.tsv` (2 per second for 5 minutes), `schedule-peak.tsv` (40 per second for 10 minutes), `schedule-purchase.tsv` (2 per second for 5 minutes with a burst of N events, default 5,000, in second 60), `schedule-overlap.tsv` (40 per second for 5 minutes with the same burst) and `schedule-ramp.tsv` (10 per second rising by 10 every 30 seconds up to 200). The rates and the burst size are example values. The input file needs as many events as the schedule total (a type A file with that many events) |
