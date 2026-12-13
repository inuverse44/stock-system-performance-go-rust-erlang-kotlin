package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"
	"runtime/pprof"
	"strings"
	"time"

	"stockproto/stock"
)

type multi []string

func (m *multi) String() string     { return strings.Join(*m, ",") }
func (m *multi) Set(v string) error { *m = append(*m, v); return nil }

func load(path string) ([]stock.Event, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return stock.ParseEvents(string(data))
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: stock ingest|balance|bench ...")
		os.Exit(2)
	}
	cmd := os.Args[1]
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	var ins multi
	fs.Var(&ins, "in", "input events.tsv (repeatable for ingest)")
	out := fs.String("out", "", "output dir (ingest, bench) or file (balance)")
	shards := fs.Int("shards", 0, "number of shards")
	at := fs.String("at", "", "RFC 3339 time (balance, bench)")
	replicate := fs.Int("replicate", 1, "copies of the input with shifted store numbers (bench)")
	rate := fs.Float64("rate", 0, "events per second (bench); 0 is unpaced")
	schedule := fs.String("schedule", "", "schedule file: count and offset_ns per arrival group (bench)")
	speed := fs.Float64("speed", 1, "speed-up factor for the schedule (bench)")
	queue := fs.Int("queue", 256, "shard queue length in batches (bench)")
	fsync := fs.Bool("fsync", false, "fsync history files (bench)")
	queries := fs.Int("queries", 10000, "balance queries (bench)")
	cpuProfile := fs.String("cpuprofile", "", "write a CPU profile to this file (bench)")
	metricsOut := fs.String("metrics-out", "", "write per-second metrics as JSON Lines to this file (bench)")
	memProfile := fs.String("memprofile", "", "write an allocation profile to this file (bench)")
	fs.Parse(os.Args[2:])
	if len(ins) == 0 {
		fail(fmt.Errorf("--in is required"))
	}
	if *queue < 1 {
		fail(fmt.Errorf("--queue must be at least 1"))
	}
	if *at != "" && !validTime(*at) {
		fail(fmt.Errorf("--at must look like 2026-11-16T14:59:59.000000000Z"))
	}
	switch cmd {
	case "ingest":
		if *out == "" {
			fail(fmt.Errorf("--out is required"))
		}
		eng, err := stock.NewEngine(stock.Options{Shards: *shards, Dir: *out})
		if err != nil {
			fail(err)
		}
		for _, p := range ins {
			evs, err := load(p)
			if err != nil {
				fail(err)
			}
			if err := eng.Ingest(evs); err != nil {
				fail(err)
			}
		}
		if err := eng.Close(); err != nil {
			fail(err)
		}
	case "balance":
		if *out == "" || *at == "" {
			fail(fmt.Errorf("--out and --at are required"))
		}
		dir, err := os.MkdirTemp("", "stock-balance-")
		if err != nil {
			fail(err)
		}
		defer os.RemoveAll(dir)
		eng, err := stock.NewEngine(stock.Options{Shards: *shards, Dir: dir})
		if err != nil {
			fail(err)
		}
		for _, p := range ins {
			evs, err := load(p)
			if err != nil {
				fail(err)
			}
			if err := eng.Ingest(evs); err != nil {
				fail(err)
			}
		}
		if err := eng.Close(); err != nil {
			fail(err)
		}
		if err := stock.WriteBalance(*out, eng.Balances(*at), *at); err != nil {
			fail(err)
		}
	case "bench":
		evs, err := load(ins[0])
		if err != nil {
			fail(err)
		}
		dir := *out
		if dir == "" {
			dir, err = os.MkdirTemp("/tmp", "stock-bench-")
			if err != nil {
				fail(err)
			}
			defer os.RemoveAll(dir)
		}
		qat := *at
		if qat == "" {
			qat = "2026-11-16T14:59:59.000000000Z"
		}
		if *memProfile != "" {
			runtime.MemProfileRate = 4096
		}
		if *cpuProfile != "" {
			f, err := os.Create(*cpuProfile)
			if err != nil {
				fail(err)
			}
			if err := pprof.StartCPUProfile(f); err != nil {
				fail(err)
			}
		}
		var groups []stock.Group
		if *schedule != "" {
			sd, err := os.ReadFile(*schedule)
			if err != nil {
				fail(err)
			}
			groups, err = stock.ParseSchedule(string(sd))
			if err != nil {
				fail(err)
			}
		}
		var mx *stock.Metrics
		if *metricsOut != "" {
			if *schedule != "" && *rate > 0 {
				fmt.Fprintln(os.Stderr, "error: --metrics-out with --schedule cannot be combined with --rate")
				os.Exit(2)
			}
			mf, err := os.OpenFile(*metricsOut, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
			if err != nil {
				fmt.Fprintln(os.Stderr, "error:", err)
				os.Exit(2)
			}
			rep := *replicate
			if rep < 1 {
				rep = 1
			}
			mx = stock.NewMetrics(mf, stock.MetricsConfig{
				Argv: os.Args[1:], Rate: *rate, Replicate: rep, TotalEvents: int64(len(evs)) * int64(rep), Groups: groups, Speed: *speed,
			})
		}
		res, err := stock.Bench(stock.BenchConfig{
			Schedule: groups, Speed: *speed,
			Events: evs, Replicate: *replicate, Shards: *shards, Rate: *rate,
			Dir: dir, Fsync: *fsync, Queue: *queue, QueryAt: qat, Queries: *queries, Metrics: mx,
		})
		pprof.StopCPUProfile()
		if err != nil {
			fail(err)
		}
		if *memProfile != "" {
			f, err := os.Create(*memProfile)
			if err != nil {
				fail(err)
			}
			if err := pprof.Lookup("allocs").WriteTo(f, 0); err != nil {
				fail(err)
			}
			if err := f.Close(); err != nil {
				fail(err)
			}
		}
		b, _ := json.Marshal(res)
		fmt.Println(string(b))
		if mx != nil {
			if merr := mx.Err(); merr != nil {
				fmt.Fprintln(os.Stderr, "error: metrics-out:", merr)
				os.Exit(2)
			}
		}
	default:
		fail(fmt.Errorf("unknown command %s", cmd))
	}
}

func validTime(s string) bool {
	if len(s) != 30 || s[10] != 'T' || s[19] != '.' || s[29] != 'Z' {
		return false
	}
	_, err := time.Parse(time.RFC3339Nano, s)
	return err == nil
}
