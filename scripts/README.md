# scripts

| Script | What it does |
|---|---|
| `test_c6.sh` | Checks C6 and C4 (b)(c) on a small example. `ENGINE="<command>"` swaps the implementation |
| `check_synth_equal.sh` | `ENGINE=<a> ENGINE2=<b> scripts/check_synth_equal.sh [workdir]` generates synthetic type C and type A input and checks that `balance` and `history` of two engines are byte-identical at 4 shards |
| `history_merge.py` | Merges the per-shard history files (used by `test_c6.sh`) |
| `check_size.sh` | Guards against committing real data or files derived from it |
| `check_no_japanese.py` | Fails if any tracked text file contains Japanese characters, including ones written as `\uXXXX`, `\u{X}`, `\N{NAME}` or `&#N;` escapes (CI runs it; `test_check_no_japanese.py` tests it) |
| `stock-kt` | Launcher for the Kotlin implementation |

```
scripts/test_c6.sh
```

`ENGINE` defaults to the reference implementation. Test data for C6 is in `testdata/c6/`: a hand-written input `events.tsv`, and the expected `expected_history.tsv` and `expected_balance_{end,mid}.csv`.
