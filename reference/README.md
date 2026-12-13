# reference

`engine.py` is the Python reference implementation. It is the yardstick for the rules and is not used for speed measurements. The Go, Rust and Kotlin implementations produce the same output.

Run it with `python3 -I reference/engine.py`.

## events.tsv

Produced by whatever converts the source data. Times are UTC, `YYYY-MM-DDTHH:MM:SS.nnnnnnnnnZ` (fixed 9 fractional digits, no spaces), so string order is time order. Rows are ordered by `arrival_time`, then `event_id`. `--at` takes the same format.

## Engine command line

An engine (`ENGINE` in the scripts) is a command with:

- `ingest --in … --out <dir> [--shards N]`, which writes `<dir>/history-<shard>.tsv`
- `balance --in … --at <T> --out <file>`

## Rule details

| Topic | Decision |
|---|---|
| Effective events in a transaction | Three groups are decided separately. (1) strategy 1: all are effective. (2) strategy 2: the one with the latest `event_time` (ties: larger `event_id`). (3) if any strategy 3 exists, the one with the latest `event_time`; otherwise the strategy 4 with the largest `priority` (ties: latest `event_time`, then larger `event_id`); otherwise the strategy 5 with the latest `event_time` |
| `event_id` ordering | Byte order of the string (Go `<`, Rust `str` comparison, Python `str`) |
| Rows emitted per event | One `cancel` row per cancelled row (in the order they arrived in the transaction), then one `apply` or `set`. An ineffective event emits no rows: the history records changes in what is effective or cancelled, not received rows |
| `cancel` rows | `delta_milli` has the opposite sign of the cancelled row (for `set`, the opposite sign of the value). `event_id`, `txn`, `event_type`, `strategy`, `event_time`, `calc_time` and `stored_at` are copied from the cancelled row. `arrival_time` is that of the event that caused the cancel (when it became known) |
| `delta_milli` | Rows whose `stored_at` is not a store still output the quantity as is. They are not counted in the balance or in `balance_after_milli` |
| `balance_after_milli` | The balance of that store and JAN after applying all of the event's rows (all effective store rows, no time limit). `cancel` and `apply` of the same event have the same value |
| `seq` | Per store, from 1, in output order |
| Balance ordering | Effective store rows are ordered by (`calc_time`, `set` first, `event_id`). Only rows with `calc_time ≤ T` are used: start from the last `set` value and add later deltas. With no `set`, start from 0 |
| Balance is over "the current effective set" | The balance at time T is decided by the rows of the effective set after the last ingest whose `calc_time ≤ T` (not the set that was effective at T) |
| `balance.csv` | Every `(store, JAN)` that ever had a row whose location is a store (even if none is effective now). Stores in numeric order, JANs in string order. `as_of` is the `--at` string as given. `qty` has 3 decimals (`-0.500`) |
| `history.tsv` | `ingest` writes `history-<shard>.tsv` per shard (with header, appended in output order). `scripts/history_merge.py` merges them into one, ordered by numeric store and `seq` |
| Groups mixing in a transaction | (C6 1014–1016) strategies 2 and 4, and 1 and 3, are both effective. A 5 that arrives after a 4 is ineffective and emits no rows |
| Duplicates | If `(store, event_id)` is the same, the second and later are ignored and emit no rows |
| Assumption: one JAN per transaction | The reference implementation assumes a transaction `(store, txn)` has exactly one JAN. If an input has a transaction with more than one JAN, do not trust the reference result |
| Reading C4 (c) | With a single command, one run cannot ingest twice and take an intermediate sha256. Instead, compare whether the output of a run with `--in a` is the beginning (per shard) of the output of a run with `--in a --in b`. This assumes B and C append to the files on every ingest, so that "rows already written are never changed" can be seen |

To check C4 (a) from the history, take the `apply` and `set` rows, minus the rows cancelled later, as "effective rows".
