# Erlang implementation

Erlang/OTP only, no dependencies. `src/stock_shard.erl` holds the shard process and the rules, `src/stock_engine.erl` routes events to shards, `src/stock_bench.erl` is the benchmark, `src/stock_cli.erl` is the command line and `stock-erl` starts it. It provides `ingest`, `balance` and `bench`. `make test` checks C6, C4 (b)(c) (calling `ingest` twice, and in two halves, within one run), the last apply time and the schedule parser.

```
cd erlang && make && make test
cd ..
ENGINE="$PWD/erlang/stock-erl" scripts/test_c6.sh
erlang/stock-erl bench --in events.tsv --replicate K --shards N [--rate R] [--chunk C] [--schedule <file> --speed S] [--fsync] [--out <dir>] [--at <T>]
```

| Topic | Details |
|---|---|
| Structure | One process per shard. The transaction table is an ETS table owned by the shard; the per-(store, JAN) row lists live in the process state as a map. The routing process sends chunks of 2048 events as messages. It stops sending when the number of messages sent minus the number acknowledged reaches 256; a shard acknowledges every 32 messages (the same role as the queue of 256 in Go and Rust) |
| Routing | Stores are numbered 0, 1, 2, … in order of first appearance and go to the shard given by that number modulo the shard count (the same formula as Go, Rust and Kotlin) |
| Duplicates | An event is a duplicate when the transaction table already holds the same `event_id` for the same `(store, txn)`. `event_id` is `<txn>#<index>`, so a repeated id can only occur inside one transaction. Go and Rust keep a separate `(store, event_id)` table; this version has none, which saves memory |
| Row lists | Newest `calc_time` first. A balance walks from the head down to the first `set` row |
| Last apply time | `stock_engine:applied_at(Store, Jan, Engine)` returns the wall-clock Unix time in nanoseconds of the last time a row of that `(store, JAN)` entered or left the store balance. 0 when nothing was applied. Duplicates and rows that do not enter the store balance do not change it. Output files do not contain it |
| Queries | A balance query is a message to the shard process and a reply (Go and Rust call a function). The query latency printed by `bench` therefore includes the round trip |
| `bench` | Measures from after loading until the history is fully written. `--replicate K` builds all copies first, with store numbers shifted by +10000×k. With `--rate R` events are sent in chunks of `--chunk` (default 4096; 1 sends one at a time) and latency is measured from both "time put into routing" and "scheduled time". With `--schedule` (a file with a header and `count<TAB>offset_ns` per arrival group) and `--speed S`, each group is sent at `offset_ns / S` after the start and the run waits for it to finish before the next; the JSON gains `batches`, `batch_late_count`, `batch_lag_*` and `batch_proc_*`. `--metrics-out <file>` writes per-second metrics as JSON Lines in the same format as the Go implementation (the file must not exist; a write failure exits 2; with `--rate` events are sent one at a time and `--chunk` is ignored; with `--schedule` the counters are added per group and shard and `start.schedule` is set (metrics spec v0.4); `--rate` and `--schedule` cannot be used together with it). The `rt` object holds `run_queue`, `gc_count_total` and `memory_total_bytes`. The JSON also reports `otp`, `emu_flavor` and `schedulers_online` |
| Memory settings | The bench process sets `fullsweep_after` to 65535 and collects garbage once before measuring, because it holds every event in its heap while routing. Go and Rust have no counterpart |
| Strings | Reading copies each text field (`binary:copy`) so that small strings live on the heap and sending a message does not need reference counting. The effect of removing the copies is [unverified] |
| Transaction size | A transaction's events are appended one at a time (`++`), which is quadratic in the number of events in one transaction. The largest transaction in the measured input has 4 events |
| Start flags | `erl -noshell -pa ebin` only; scheduler settings are the defaults |
