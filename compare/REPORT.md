# Go and Rust comparison report v0.3

- Date: 2026-12-11. Subject: the Go and Rust implementations on main, plus the changes made for this comparison (see "What was aligned for measuring" below). This version reflects the review findings (re-measure latency, DB, unit of ev/s)
- Premise and purpose: to choose a language for handling heavy traffic, compare two implementations with the same rules and the same routing formula on how fast they are in the same container. The current architecture (DB etc.) is not assumed
- Environment: a cloud container, 4 cores (Xeon 2.1GHz), 15GB memory, go1.24.7, rustc 1.97.0. History output goes to the container disk (/tmp).
- No accounting values are included (only counts, rates, times, memory and sha256)
- Terms: event = one stock change (one sales row, one purchase row, etc.; one row of events.tsv). ev/s = events per second (rows, not transactions or slips). RSS = peak real memory used by the process. GC = Go's automatic memory reclamation (pauses show up in latency). p50, p99 = median and 99th-percentile latency (99% of operations finish within this time). fsync = a call that forces written data to disk (without it, data only reaches OS memory). K = number of copies of one store (stands in for the number of stores), N = number of shards (units of parallel processing)

## Conclusions

| Item | Result |
|---|---|
| DB | **Not used.** The design puts DB, HTTP and a persistent queue out of scope. State is in memory and history is in files. Speed with a DB was not measured [unverified] |
| Go and Rust output | balance and history are byte-identical (C5). But both were built to match the same reference implementation, so this alone is not evidence of correctness. The comparison with the actual system above is the evidence |
| Speed (aligned conditions) | At K=8, N=4 Rust is 1.39 times Go, and also 1.39 times at K=64, N=4. One store (K=1) is the same. Changing Go's GC setting (GOGC=400) narrows it only to 1.07 times (K=8) and 1.13 times (K=64). **A language difference remains** (v0.1's "nearly equal" is withdrawn) |
| Latency | Measuring from the "scheduled time" shows delays that the "time put into routing" does not (below). At 100k ev/s (K=8), p99 is nearly the same: Go 8.8ms, Rust 9.5 to 12.7ms. p50 is smaller for Rust (19µs vs 53µs). At K=8 and 300k, Go is 77ms and Rust is 60ms (one at a time, same as Go) and 32ms (4096 at a time), so the difference is small when compared one at a time. **Delays of seconds appeared only for Go at K=64 and 250k (p99 1.6 s; Rust 0.2 to 0.3 s)** |
| Memory | K=1: Go 202MB, Rust 237MB. K=64: Go 9.9GB, Rust 12.7GB (both build all events first). Rust uses about 30% more. How Event is stored seems to be the cause [unverified] |

## Consistency checks

Checks C4 and C5 were run for Go and for Rust.

| Check | Compared with | Result (same for Go and Rust) |
|---|---|---|
| C4 | History consistency | (a) balance equals the sum over history (b) ingesting the same input twice does not grow the history (c) append-only. All PASS |
| C5 | Go and Rust | balance.csv and history.tsv are byte-identical |

## What was aligned for measuring (changes since v0.1; included in go/ and rust/)

| Item | Change |
|---|---|
| Replication | Go also replicates all events before measuring starts (same as Rust; in v0.1 only Go built them inside the measured time) |
| Chunks and queues | Go also uses chunks of 2048 and a queue of 256 without a rate (same as Rust; in v0.1 Go used 1024 and 64) |
| Latency origin | In addition to "time put into routing", the latency from the "scheduled time" is also reported (both). The scheduled time is the time when events are lined up one at a time at the target rate. It includes the time routing fell behind |
| Sending | Added `--chunk` to Rust (chunk size with a rate; default 4096). Go sends one at a time with a rate. Rust is measured both with 1 (rust1) and with 4096 (rust4096) |
| Go GC | Both `go` (default) and `go400` (GOGC=400) are measured |

## How to read (decided beforehand)

| Item | Decision |
|---|---|
| Runs | Alternate the implementations 5 times (3 times for K=64 with a rate, and for N=1, K=64 only), discard the first run, and report the median of the rest (min-max). Everything was recorded with `script` and listed in `run_all.sh`. The counts are as in the tables; v0.1's "250k, 300k, N=3" was withdrawn and everything was re-measured with the same counts |
| Throughput | From after all events are in memory until the history is fully written. No rate |
| Latency | Both origins are reported. The "scheduled time" origin is read primarily (so that delays are not hidden). Go's `dispatch_lag` (maximum routing lag) is also reported |
| Keeping up | Latency is compared only for cells whose achieved rate is at least 99% of the target. Cells that fall short are for reference |
| Routing | Order-of-first-appearance number of the store, mod shard count (same for both). Rust uses a custom hash and Go uses the standard map. Hash differences may be mixed into the gap [unverified] |
| Cores | 4 cores. At N=4 the routing thread competes with the shards |
| Percentile index | Go truncates and Rust rounds (a slight difference; not read into) |
| Time record | The time taken to build was not recorded. Line counts are below |

## Throughput (no rate, 10k events/second)

### N=4 (4 shards)

| K | N | implementation | 10k ev/s median (min-max) | ratio to Go (default) | max RSS MB |
|---|---|---|---|---|---|
| 1 | 4 | go | 35.0 (32.0-37.4) | 1.00 | 202 (202-202) |
| 1 | 4 | go400 | 34.1 (29.0-37.0) | 0.97 | 242 (242-242) |
| 1 | 4 | rust | 33.8 (23.7-38.0) | 0.96 | 237 (237-238) |
| 8 | 4 | go | 80.6 (70.9-85.2) | 1.00 | 1,160 (1,087-1,210) |
| 8 | 4 | go400 | 85.9 (83.0-89.7) | 1.07 | 1,355 (1,355-1,383) |
| 8 | 4 | rust | 112.4 (112.1-116.6) | 1.39 | 1,654 (1,649-1,655) |
| 64 | 4 | go | 62.6 (59.9-66.2) | 1.00 | 9,904 (9,873-10,066) |
| 64 | 4 | go400 | 70.9 (69.1-72.5) | 1.13 | 9,926 (9,914-10,025) |
| 64 | 4 | rust | 87.3 (80.7-91.6) | 1.39 | 12,723 (12,510-12,920) |

### N=1 (1 shard; 5 runs for K=1 and 8, 3 runs for K=64)

| K | N | implementation | 10k ev/s median (min-max) | ratio to Go (default) | max RSS MB |
|---|---|---|---|---|---|
| 1 | 1 | go | 37.1 (34.8-38.4) | 1.00 | 200 (192-200) |
| 1 | 1 | go400 | 35.3 (34.4-36.6) | 0.95 | 241 (241-242) |
| 1 | 1 | rust | 35.5 (33.8-38.6) | 0.96 | 237 (237-237) |
| 8 | 1 | go | 28.3 (27.1-29.1) | 1.00 | 1,214 (1,152-1,238) |
| 8 | 1 | go400 | 28.7 (28.1-29.5) | 1.01 | 1,317 (1,316-1,325) |
| 8 | 1 | rust | 30.1 (28.9-30.4) | 1.06 | 1,536 (1,536-1,536) |
| 64 | 1 | go | 21.9 (21.8-22.0) | 1.00 | 8,835 (8,691-8,978) |
| 64 | 1 | go400 | 22.5 (22.5-22.5) | 1.03 | 9,651 (9,609-9,692) |
| 64 | 1 | rust | 24.1 (23.9-24.3) | 1.10 | 13,250 (13,250-13,250) |

- K=1 is one store, so increasing N does not parallelize. All 3 implementations are about the same at 340,000 to 370,000.
- At N=1 the difference is small, 1.0 to 1.1 times. At N=4 with K=8 and 64, Rust is 1.39 times. With GOGC=400, Go reaches only 1.07 to 1.13 times. The difference appears when parallelized.
- K=64 at N=1 is 2 runs, after discarding the first of 3.

## Balance query latency (after ingest, 10,000 random JANs; µs; median over all throughput runs)

| K | N | implementation | query p50 µs | query p99 µs |
|---|---|---|---|---|
| 1 | 1 | go | 0.83 (0.75-0.92) | 1.9 (1.5-3.3) |
| 1 | 1 | go400 | 0.91 (0.87-0.99) | 1.9 (1.8-2.1) |
| 1 | 1 | rust | 0.70 (0.65-0.80) | 1.6 (1.4-1.8) |
| 1 | 4 | go | 0.91 (0.76-0.99) | 2.8 (1.5-14.5) |
| 1 | 4 | go400 | 0.89 (0.82-0.96) | 1.7 (1.7-3.8) |
| 1 | 4 | rust | 0.70 (0.64-0.76) | 1.5 (1.4-4.0) |
| 8 | 1 | go | 1.08 (1.05-1.12) | 2.2 (2.1-2.2) |
| 8 | 1 | go400 | 1.11 (1.03-1.15) | 2.3 (2.1-3.8) |
| 8 | 1 | rust | 1.03 (0.96-1.12) | 9.8 (9.3-10.7) |
| 8 | 4 | go | 1.16 (1.10-1.38) | 2.6 (2.2-18.7) |
| 8 | 4 | go400 | 1.14 (1.08-1.26) | 7.0 (2.3-15.9) |
| 8 | 4 | rust | 1.04 (1.00-1.25) | 7.6 (2.0-12.9) |
| 64 | 1 | go | 1.69 (1.44-1.94) | 23.3 (16.6-30.0) |
| 64 | 1 | go400 | 1.54 (1.53-1.56) | 19.2 (17.7-20.8) |
| 64 | 1 | rust | 1.50 (1.44-1.55) | 12.4 (11.5-13.2) |
| 64 | 4 | go | 1.60 (1.55-1.89) | 15.8 (3.0-18.1) |
| 64 | 4 | go400 | 1.81 (1.60-2.10) | 19.6 (15.3-26.5) |
| 64 | 4 | rust | 1.46 (1.41-1.49) | 11.4 (10.9-12.1) |

p50 is 1 to 2µs in every case. With a large K, p99 is 10 to 20µs. The differences are small and within the noise.

## fsync (K=8, N=4, 5 runs)

| K | N | implementation | fsync | 10k ev/s median (min-max) |
|---|---|---|---|---|
| 8 | 4 | go | no | 83.9 (80.6-90.0) |
| 8 | 4 | go400 | no | 88.6 (86.6-89.6) |
| 8 | 4 | rust | no | 115.8 (109.6-117.9) |
| 8 | 4 | go | yes | 80.6 (76.2-85.6) |
| 8 | 4 | go400 | yes | 82.7 (79.5-83.4) |
| 8 | 4 | rust | yes | 101.8 (95.3-113.8) |

With fsync, Go is about 4% slower and Rust about 12% slower (median).

## Latency (events fed one at a time at the target rate; p50 and p99 in µs, maximum in ms)

Targets: 10k and 100k are the design's examples. 300k, 530k (K=8) and 250k (K=64) are examples from raising the rate. The implementations rust1 and rust4096 are Rust with the given chunk size.

| K | N | target ev/s | implementation | achieved ev/s | from-routing p50 / p99 µs | from-schedule p50 / p99 µs | from-schedule max ms | Go max lag ms |
|---|---|---|---|---|---|---|---|---|
| 1 | 4 | 10,000 | go | 10,000 (10,000-10,000) | 89.9 (89.8-90.4) / 676 (288-1,164) | 90.0 (89.9-90.4) / 962 (394-1,458) | 16.3 (12.3-25.5) | 3.0 (2.8-8.0) |
| 1 | 4 | 10,000 | go400 | 10,000 (10,000-10,000) | 90.1 (89.8-90.3) / 274 (269-292) | 90.2 (89.9-90.3) / 402 (377-443) | 5.5 (3.0-7.5) | 4.4 (2.6-7.4) |
| 1 | 4 | 10,000 | rust1 | 9,999 (9,998-9,999) | 16.9 (16.6-17.2) / 286 (89-580) | 17.2 (16.9-17.5) / 559 (137-1,470) | 25.8 (24.0-29.8) | - |
| 1 | 4 | 10,000 | rust4096 | 9,999 (9,999-9,999) | 16.8 (16.6-17.6) / 189 (143-301) | 17.1 (16.9-17.9) / 464 (252-659) | 25.0 (24.5-32.8) | - |
| 8 | 4 | 100,000 | go | 99,994 (99,992-99,995) | 52.2 (51.8-52.6) / 6,740 (5,969-7,853) | 53.1 (52.7-53.7) / 8,822 (7,026-11,512) | 30.3 (20.2-49.6) | 21.2 (10.5-42.3) |
| 8 | 4 | 100,000 | go400 | 99,993 (99,992-99,995) | 51.6 (51.0-51.9) / 3,884 (3,166-4,028) | 52.5 (52.1-52.9) / 127,237 (108,772-166,431) | 193.8 (179.9-211.6) | 188.5 (171.5-206.7) |
| 8 | 4 | 100,000 | rust1 | 99,924 (99,915-99,926) | 18.0 (17.8-18.3) / 999 (920-1,123) | 19.9 (19.2-20.3) / 12,689 (7,609-14,933) | 66.9 (54.3-80.5) | - |
| 8 | 4 | 100,000 | rust4096 | 99,925 (99,911-99,938) | 18.2 (18.0-18.4) / 3,596 (1,596-4,440) | 19.1 (18.8-19.4) / 9,516 (3,561-10,451) | 75.8 (59.8-82.6) | - |
| 8 | 4 | 300,000 | go | 299,946 (299,924-299,967) | 46.1 (43.6-47.7) / 3,792 (3,671-3,895) | 46.8 (44.3-48.7) / 76,746 (68,431-86,689) | 87.0 (80.1-117.9) | 84.8 (77.9-114.8) |
| 8 | 4 | 300,000 | go400 | 299,972 (299,962-299,976) | 46.0 (43.3-54.4) / 4,349 (4,213-4,625) | 47.1 (44.1-56.6) / 326,710 (295,827-360,725) | 351.5 (321.4-380.6) | 349.3 (318.9-378.2) |
| 8 | 4 | 300,000 | rust1 | 299,218 (297,810-299,534) | 192.3 (180.4-337.8) / 3,485 (3,384-4,711) | 2,051.9 (1,681.2-4,715.6) / 60,051 (53,888-78,915) | 70.6 (62.1-87.9) | - |
| 8 | 4 | 300,000 | rust4096 | 299,438 (299,391-299,469) | 31.5 (30.8-32.3) / 14,250 (9,513-25,609) | 46.5 (45.7-48.2) / 32,272 (27,394-35,137) | 59.0 (53.3-63.9) | - |
| 8 | 4 | 530,000 | go | 527,572 (524,788-529,946) | 193.8 (174.3-248.2) / 3,415 (2,714-3,532) | 684.0 (378.1-1,723.4) / 113,321 (104,194-135,034) | 122.9 (116.0-138.4) | 121.6 (114.2-136.9) |
| 8 | 4 | 530,000 | go400 | 508,111 (497,206-511,995) | 77.9 (71.1-87.6) / 4,441 (4,118-4,691) | 87.0 (76.0-104.9) / 364,741 (360,215-377,738) | 371.6 (367.9-384.5) | 370.3 (366.4-383.5) |
| 8 | 4 | 530,000 | rust1 | 350,618 (349,173-356,323) | 463.6 (449.4-473.1) / 3,622 (3,588-3,717) | 647,992.2 (630,301.6-687,677.7) / 1,350,043 (1,289,968-1,365,696) | 1,366.2 (1,302.2-1,384.0) | - |
| 8 | 4 | 530,000 | rust4096 | 528,139 (527,895-528,434) | 346.4 (268.0-519.8) / 22,839 (18,116-35,011) | 466.6 (350.7-702.0) / 42,054 (36,866-47,004) | 53.8 (50.0-59.5) | - |
| 64 | 4 | 250,000 | go | 249,993 (249,992-249,994) | 57.2 (55.6-58.8) / 6,973 (6,928-7,019) | 58.1 (56.4-59.8) / 1,577,500 (1,519,609-1,635,391) | 1,780.6 (1,721.1-1,840.2) | 1,777.9 (1,717.9-1,837.8) |
| 64 | 4 | 250,000 | go400 | 249,996 (249,994-249,998) | 45.2 (45.2-45.3) / 3,414 (3,262-3,565) | 46.0 (45.9-46.0) / 3,197,624 (3,161,931-3,233,316) | 3,389.8 (3,375.9-3,403.7) | 3,386.0 (3,372.0-3,400.0) |
| 64 | 4 | 250,000 | rust1 | 249,604 (249,536-249,672) | 54.5 (54.2-54.8) / 3,196 (3,122-3,270) | 314.7 (312.2-317.2) / 323,265 (308,814-337,716) | 417.1 (388.2-445.9) | - |
| 64 | 4 | 250,000 | rust4096 | 249,629 (249,578-249,680) | 30.5 (30.4-30.6) / 52,644 (50,422-54,866) | 44.5 (44.4-44.7) / 205,492 (195,158-215,826) | 450.0 (441.7-458.3) | - |

What can be read (only cells that kept up; numbers as in the records):

| Item | Reading |
|---|---|
| Difference of origin | Even when p99 is 3 to 7ms from the "time put into routing", from the "scheduled time" Go is 77ms at K=8 and 300k, and 1.6 s at K=64 and 250k. The former does not include the time routing falls behind |
| Low rates (10k, 100k) | p50 is smaller for Rust (17 to 19µs vs 52 to 90µs). p99 (scheduled time) at 100k is 8.8ms for Go and 9.5 to 12.7ms for Rust. At 10k it is 0.96ms for Go and 0.46 to 0.56ms for Rust |
| High rates | Go is 77ms at K=8 and 300k, and 1.6 s at K=64 and 250k (maximum lag 1.8 s). Rust (4096) is 32ms at K=8 and 300k, and 205ms at K=64 and 250k. rust1 (one at a time) does not reach 530k (350k), so the ceiling drops if events are not chunked |
| GOGC=400 | Ingest speed rises, but p99 from the scheduled time got worse (127ms at K=8 and 100k, 327ms at 300k, 3.2 s at K=64). Probably because GC runs less often but each run is longer [unverified] |
| Cause of Go's lag | At K=64 the effect of Go's GC is likely strong (in one GC record taken during review, GC runs taking 3.3 s and 9.6 s occurred during the measurement and the maximum lag was 2.2 s; the state held exceeds 7GB) [one run only]. Go's design of sending one at a time with a queue of 256 with a rate may also contribute; this was not isolated [unverified] |

## Size

| Item | Lines (including tests) |
|---|---|
| Go (go/) | 1,266 (281 of them tests) |
| Rust (rust/) | 1,153 (176 of them tests) |

As of this version (including the bench changes). The time taken to build was not recorded.

## Not verified

- Why latency got worse with GOGC=400, and whether Go's lag is due to the small queue [unverified]
- Why Rust's p99 stretches to tens to hundreds of ms (how chunks are sent, memory pressure, the OS) [unverified]
- The effect of the hash (custom in Rust, standard in Go) and of how Event is stored (memory difference) [unverified]
- One container, 4 cores. Environments with more cores, with a network or DB, and capacity for all stores and the real distribution were not measured [unverified]

## Decisions needed

| Item | Content |
|---|---|
| 1 | Decide the target values (peak ev/s for all stores, and the tolerable delay). The measured capacity is about 340,000 ev/s for one store and 630,000 to 1.12 million ev/s with 4 shards. If the target is in the 100,000 ev/s range, the single data point of Go's p99 of 8.8ms at K=8 and 100k suggests Go would be enough, but it stays a rough guide until the tolerable delay is decided |
| 2 | Latency measurement was changed to start from the scheduled time. Should Go with a rate (one at a time, queue of 256) be realigned to the chunked sending? |

## Reproduction

```
python3 -I compare/bench.py tput <out.jsonl> 1,4,0 8,4,0 64,4,0
REPS=3 python3 -I compare/bench.py tput <out.jsonl> 64,1,0
python3 -I compare/bench.py fsync <out.jsonl> 8,4,0
python3 -I compare/bench.py rate <out.jsonl> 1,4,10000 8,4,100000 8,4,300000 8,4,530000
python3 -I compare/bench.py rate <out.jsonl> 64,4,250000
python3 -I compare/summarize.py tput|rate|fsync|query <out.jsonl>
python3 -I compare/arrival.py <events.tsv>
```

Environment variables: BIN_GO and BIN_RS (binaries), EVENTS, and REPS (number of runs). Go is built with `CGO_ENABLED=0 go build -trimpath -buildvcs=false -o <bin> ./cmd/stock` (the measured binaries were built without `-buildvcs=false`; the code is the same and only the sha256 differs by the commit stamp), and Rust with `cargo build --release` (the binary sha256 is in the env log of the evidence). Raw records are not included in this repository.
