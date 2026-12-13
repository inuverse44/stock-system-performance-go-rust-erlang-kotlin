# stock-proto

A small prototype of a stock system. It keeps every change as an append-only event, and produces a balance (stock at a given time) and a history (for analysis). It follows the same rules as an existing stock system and is implemented in Go, Rust, Kotlin and Erlang, with a Python reference implementation.


## Layout

| Path | What it is |
|---|---|
| [`reference/`](reference/README.md) | Python reference implementation, the yardstick for the rules. Also documents the event format and the rules |
| [`go/`](go/README.md) | Go implementation |
| [`rust/`](rust/README.md) | Rust implementation |
| [`kotlin/`](kotlin/README.md) | Kotlin (JVM) implementation |
| [`erlang/`](erlang/README.md) | Erlang/OTP implementation |
| [`synth/`](synth/README.md) | Synthetic data generator |
| [`scripts/`](scripts/README.md) | Checks against the C6 test data |
| [`compare/`](compare/README.md) | Benchmark driver, summaries, metrics tools and reports |
| [`deploy/`](deploy/README.md) | Container images and k3s job for measuring startup time |
| [`infra/`](infra/README.md) | GCP definitions and scripts for cloud benchmarks |
| [`report/`](report/stock-proto-language-report.pdf) | Benchmark report (PDF) and its LaTeX source and figures |
| `testdata/` | Small test inputs and expected outputs |

Real data and files derived from it are never committed (`.gitignore`, `scripts/check_size.sh`).

## Quick start

```
scripts/test_c6.sh
```

`scripts/test_c6.sh` runs the reference implementation by default. Set `ENGINE` to test another one; see each language directory.
