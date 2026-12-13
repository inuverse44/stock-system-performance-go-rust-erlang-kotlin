# Kotlin (JVM) implementation

Standard library and JDK only, built with Gradle. `src/main/kotlin/stock/` has Event, Shard (the rules), Engine (routing), Bench and Main. `../scripts/stock-kt` is a thin launcher script (default heap limit `-Xmx13g`; override with `STOCK_JVM_OPTS`).

```
cd kotlin && gradle test jar
ENGINE="$PWD/../scripts/stock-kt" ../scripts/test_c6.sh
../scripts/stock-kt bench --in events.tsv --replicate K --shards N [--rate R] [--fsync]
```

| Topic | Details |
|---|---|
| Structure | Same as Go: one thread per shard (no locks). Ingest hands over chunks of 2048 events through an `ArrayBlockingQueue` of depth 256. The transaction table, JAN table and history output are per shard (folded into per-store state) |
| I/O | Reads and writes ISO-8859-1, so bytes and characters map one to one. String order equals byte order, and input bytes are written out unchanged |
| Startup | JVM settings are the defaults except the heap limit `-Xmx13g`, decided once before measuring and the same in every cell. GC is G1 (the default for 4 cores and 15GB) |
| bench | Same JSON keys as the Go bench, plus `kotlin_version`, `java_version`, `max_heap_bytes`, `gc_names`, `gc_count`, `gc_time_ms`, `jvm_start_to_measure_ms` and `jvm_input_args`. The measured interval is the same as Go and Rust (from after all events are built until the history is written). JIT warm-up is inside the interval. `System.gc()` is called once before measuring (like `runtime.GC()` in Go) |

`--metrics-out <file>` (bench only) writes per-second metrics as JSON Lines in the same format as the Go implementation. The file must not exist; if it does, or cannot be written, the exit code is 2. With `--rate` events are sent one at a time. With `--schedule` the counters are added per group and shard and `start.schedule` is set (metrics spec v0.4); `--rate` and `--schedule` cannot be used together with it. The `rt` object holds `gc_count_total`, `gc_time_total_ns` and `heap_used_bytes`.
