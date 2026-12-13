# Go implementation

Standard library only. `stock/` is the library (`Engine.Ingest`); `cmd/stock/` is the CLI (`ingest`, `balance`, `bench`).

```
cd go && gofmt -l . && go vet ./... && go test ./...
go build -o /tmp/stock-proto/bin/stock-go ./cmd/stock
cd ..
ENGINE=/tmp/stock-proto/bin/stock-go scripts/test_c6.sh
stock-go bench --in events.tsv --replicate K --shards N [--rate R] [--fsync] [--out <dir>]
```

| Topic | Details |
|---|---|
| Structure | One goroutine per shard (no locks). The transaction table, the JAN table and the history output are per shard |
| Routing | Stores are numbered 0, 1, 2, … in order of first appearance in the input, and a store goes to the shard given by that number modulo the shard count (this keeps the imbalance within one store; it replaces the design's "hash(store) mod N"). Rust and Kotlin use the same formula |
| Input assumption | A transaction has exactly one JAN. If two or more arrive, ingest stops with an error (`Close` returns the error and the CLI exits with code 1) |
| Output | Rows are in the history file by the time `Ingest` returns (so C4 (c) can be checked inside one run). `Ingest` after `Close` returns `ErrClosed` |
| `--shards` | Defaults to the number of cores |
| bench | Measures from after loading until the history is fully written. `--replicate K` runs the input K times, with store numbers shifted by +10000×k (all copies are built before measuring, as in Rust). Only with `--rate R` is ingest latency measured, from both "time put into routing" and "scheduled time" (with a rate, events are sent one at a time). Query latency uses 10,000 random keys. Prints one line of JSON |
| Queries | `Engine.Balance` may only be used while ingest is stopped (no locks) |
