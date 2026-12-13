# Rust implementation

Standard library only, no dependencies. `src/engine.rs` is the shard layer (one thread per shard, `sync_channel`); `src/shard.rs` holds the rules. It provides `ingest`, `balance` and `bench`. `cargo test --release` checks C6 and C4 (b)(c), including calling `ingest` twice within one run.

```
cd rust && cargo build --release
ENGINE="$PWD/target/release/stock-proto" ../scripts/test_c6.sh
target/release/stock-proto bench --in events.tsv --replicate K --shards N [--rate R] [--fsync] [--out <dir>] [--at <T>]
```

`bench` measures from after loading until the full history is written and prints one line of JSON. With `--rate` it also measures the latency from "time put into routing" and from "scheduled time"; `--chunk C` is the chunk size for rate runs (default 4096). `--at` rejects anything but UTC with 9 fractional digits (`…59.000000000Z`). If the history cannot be written, the exit code is 2.

`--replicate` makes K copies with store numbers shifted by +10000×k. Shards are chosen as in the Go implementation: stores are numbered 0, 1, 2, … in order of first appearance, modulo the shard count (replaces the design's "hash(store) mod N").

`--metrics-out <file>` (bench only) writes per-second metrics as JSON Lines in the same format as the Go implementation. The file must not exist; if it does, or cannot be written, the exit code is 2. With `--rate` events are sent one at a time (`--chunk` is ignored). With `--schedule` the counters are added per group and shard and `start.schedule` is set (metrics spec v0.4); `--rate` and `--schedule` cannot be used together with it. The `rt` object holds `rss_bytes` read from `/proc/self/status` (0 where unavailable).
