# compare

Comparison of the implementations.

| File | What it is |
|---|---|
| `bench.py` | Runs the measurements |
| `summarize.py` | Turns the results into tables |
| `arrival.py` | Arrival aggregation |
| `bench_purchase.py` | The purchase-batch benchmark driver |
| `metrics_check.py`, `metrics_summary.py`, `metrics_bounds.py` | Validation (T1) and aggregation of the `--metrics-out` output: a table with 161 bins, percentiles, a check for falling behind, and a histogram SVG. Standard library only; run with `python3 -I`. |
| `scene_judge.py` | Judges one scene run made with `--schedule` and `--metrics-out`: passes when at least 99% of all events (the limit and share are arguments; the values are provisional) are applied within 1,000 ms of their scheduled time and every event was processed; also reports the first second below that share (seconds with fewer than 100 arrivals are skipped). Run with `python3 -I` |
| `REPORT.md` | The report |
| `REPORT-erlang.md` | The three-language comparison with the Erlang implementation |
| `run_cloud.sh` | Runs a whole cloud measurement on a fresh Debian 12 VM (called from `infra/startup.sh.tftpl` with `RESULTS` set): installs tools, builds the four engines, measures startup (S1 to S4), memory, maximum throughput (10 runs per language) the highest rate that is not late (a bisection judged by `metrics_summary.py`) and the five short scenes of `synth/scenes.py` (phase `scenes`, judged by `scene_judge.py`; `SCENES`, `SCENE_REPS`, `SCENE_SPEED`, `SCENE_BURST`, `SCENE_LIMIT_MS` and `SCENE_SHARE` set them, and the scenes take about 35 minutes per language and repetition at speed 1). `PHASES` and the sizes are environment variables; see the top of the script. |
| `run_all.sh` | Runs every phase of the Erlang comparison (11 runs per condition) |

Speed comparison: `REPORT.md`. Measurements use one container with 4 cores and include no DB or network.
