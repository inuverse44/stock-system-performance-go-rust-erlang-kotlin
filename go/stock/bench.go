package stock

import (
	"math/rand"
	"os"
	"runtime"
	"sort"
	"time"
)

type BenchConfig struct {
	Events    []Event
	Replicate int
	Shards    int
	Rate      float64
	Dir       string
	Fsync     bool
	Queue     int
	QueryAt   string
	Queries   int
	Schedule  []Group
	Speed     float64
	Metrics   *Metrics
}

type BenchResult struct {
	Lang           string  `json:"lang"`
	GoVersion      string  `json:"go_version"`
	NumCPU         int     `json:"num_cpu"`
	GoMaxProcs     int     `json:"gomaxprocs"`
	InputEvents    int     `json:"input_events"`
	Replicate      int     `json:"replicate"`
	Shards         int     `json:"shards"`
	Rate           float64 `json:"rate"`
	Fsync          bool    `json:"fsync"`
	EventsIngested int64   `json:"events_ingested"`
	HistoryRows    int64   `json:"history_rows"`
	HistoryBytes   int64   `json:"history_bytes"`
	IngestSeconds  float64 `json:"ingest_seconds"`
	EventsPerSec   float64 `json:"events_per_sec"`
	LatP50Ns       int64   `json:"ingest_latency_p50_ns"`
	LatP99Ns       int64   `json:"ingest_latency_p99_ns"`
	LatMaxNs       int64   `json:"ingest_latency_max_ns"`
	LatSP50Ns      int64   `json:"sched_latency_p50_ns"`
	LatSP99Ns      int64   `json:"sched_latency_p99_ns"`
	LatSMaxNs      int64   `json:"sched_latency_max_ns"`
	DispatchLagNs  int64   `json:"dispatch_lag_max_ns"`
	QueryCount     int     `json:"query_count"`
	QueryP50Ns     int64   `json:"query_latency_p50_ns"`
	QueryP99Ns     int64   `json:"query_latency_p99_ns"`
	Batches        int     `json:"batches,omitempty"`
	Speed          float64 `json:"speed,omitempty"`
	BatchLateCount int     `json:"batch_late_count"`
	BatchLagP50Ns  int64   `json:"batch_lag_p50_ns,omitempty"`
	BatchLagMaxNs  int64   `json:"batch_lag_max_ns,omitempty"`
	BatchProcP50Ns int64   `json:"batch_proc_p50_ns,omitempty"`
	BatchProcMaxNs int64   `json:"batch_proc_max_ns,omitempty"`
}

func percentile(sorted []int64, p float64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(float64(len(sorted)-1) * p)
	return sorted[i]
}

func Bench(c BenchConfig) (BenchResult, error) {
	if c.Replicate < 1 {
		c.Replicate = 1
	}
	res := BenchResult{
		Lang:        "go",
		GoVersion:   runtime.Version(),
		NumCPU:      runtime.NumCPU(),
		GoMaxProcs:  runtime.GOMAXPROCS(0),
		InputEvents: len(c.Events),
		Replicate:   c.Replicate,
		Rate:        c.Rate,
		Fsync:       c.Fsync,
	}
	if err := os.MkdirAll(c.Dir, 0o755); err != nil {
		return res, err
	}
	finished := false
	if c.Metrics != nil {
		defer func() {
			if !finished {
				c.Metrics.Finish(false)
			}
		}()
	}
	eng, err := NewEngine(Options{Shards: c.Shards, Dir: c.Dir, RecordLatency: c.Rate > 0 || len(c.Schedule) > 0, Fsync: c.Fsync, Metrics: c.Metrics, Queue: c.Queue})
	if err != nil {
		return res, err
	}
	res.Shards = len(eng.shards)
	var stats FeedStats
	all := make([]Event, 0, len(c.Events)*c.Replicate)
	for _, ev := range c.Events {
		for k := 0; k < c.Replicate; k++ {
			all = append(all, replicaOf(ev, k))
		}
	}
	runtime.GC()
	t0 := time.Now()
	var sst ScheduleStats
	if len(c.Schedule) > 0 {
		if err := eng.IngestScheduled(all, c.Schedule, c.Speed, &sst); err != nil {
			return res, err
		}
		stats.Sent = sst.Sent
	} else if err := eng.IngestPaced(all, 1, c.Rate, &stats); err != nil {
		return res, err
	}
	if err := eng.Close(); err != nil {
		return res, err
	}
	elapsed := time.Since(t0)
	if c.Metrics != nil {
		finished = true
		c.Metrics.Finish(true)
	}
	res.EventsIngested = stats.Sent
	res.IngestSeconds = elapsed.Seconds()
	res.EventsPerSec = float64(stats.Sent) / elapsed.Seconds()
	res.HistoryRows, res.HistoryBytes = eng.HistoryRows()
	res.DispatchLagNs = stats.MaxLagNs
	if len(c.Schedule) > 0 {
		lag := sortedCopy(sst.LagNs)
		proc := sortedCopy(sst.ProcNs)
		res.Batches = len(lag)
		res.Speed = c.Speed
		res.BatchLateCount = sst.LateCount
		res.BatchLagP50Ns = percentile(lag, 0.5)
		res.BatchLagMaxNs = lag[len(lag)-1]
		res.BatchProcP50Ns = percentile(proc, 0.5)
		res.BatchProcMaxNs = proc[len(proc)-1]
	}
	if c.Rate > 0 || len(c.Schedule) > 0 {
		lat := eng.Latencies()
		sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
		res.LatP50Ns = percentile(lat, 0.5)
		res.LatP99Ns = percentile(lat, 0.99)
		if len(lat) > 0 {
			res.LatMaxNs = lat[len(lat)-1]
		}
		ls := eng.LatenciesSched()
		sort.Slice(ls, func(i, j int) bool { return ls[i] < ls[j] })
		res.LatSP50Ns = percentile(ls, 0.5)
		res.LatSP99Ns = percentile(ls, 0.99)
		if len(ls) > 0 {
			res.LatSMaxNs = ls[len(ls)-1]
		}
	}
	keys := eng.Keys()
	if len(keys) > 0 && c.Queries > 0 {
		rng := rand.New(rand.NewSource(1))
		qs := make([]int64, c.Queries)
		for i := range qs {
			k := keys[rng.Intn(len(keys))]
			q0 := time.Now()
			eng.Balance(k.Store, k.JAN, c.QueryAt)
			qs[i] = int64(time.Since(q0))
		}
		sort.Slice(qs, func(i, j int) bool { return qs[i] < qs[j] })
		res.QueryCount = len(qs)
		res.QueryP50Ns = percentile(qs, 0.5)
		res.QueryP99Ns = percentile(qs, 0.99)
	}
	return res, nil
}
