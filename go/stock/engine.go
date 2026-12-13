package stock

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
)

const DefaultQueue = 256

type Options struct {
	Shards        int
	Dir           string
	RecordLatency bool
	Fsync         bool
	Metrics       *Metrics
	Queue         int
}

type Engine struct {
	shards []*shard
	opts   Options
	closed bool
	routes map[int]int
}

type BalanceRow struct {
	Store int
	JAN   string
	Qty   int64
}

func NewEngine(opts Options) (*Engine, error) {
	if opts.Shards <= 0 {
		opts.Shards = runtime.NumCPU()
	}
	queue := opts.Queue
	if queue <= 0 {
		queue = DefaultQueue
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, err
	}
	e := &Engine{opts: opts, routes: make(map[int]int)}
	if opts.Metrics != nil {
		opts.Metrics.attach(opts.Shards)
	}
	for i := 0; i < opts.Shards; i++ {
		var sm *shardMetrics
		if opts.Metrics != nil {
			sm = opts.Metrics.sm[i]
		}
		s, err := newShard(i, filepath.Join(opts.Dir, fmt.Sprintf("history-%d.tsv", i)), opts.RecordLatency, sm, queue)
		if err != nil {
			return nil, err
		}
		e.shards = append(e.shards, s)
		go s.run()
	}
	return e, nil
}

func (e *Engine) route(store int) int {
	if i, ok := e.routes[store]; ok {
		return i
	}
	i := len(e.routes) % len(e.shards)
	e.routes[store] = i
	return i
}

var ErrClosed = errors.New("engine is closed")

func (e *Engine) Ingest(events []Event) error {
	return e.IngestPaced(events, 1, 0, nil)
}

func replicaOf(ev Event, k int) Event {
	ev.Store += 10000 * k
	return ev
}

type FeedStats struct {
	Sent     int64
	MaxLagNs int64
}

func (e *Engine) IngestPaced(events []Event, replicate int, rate float64, stats *FeedStats) error {
	if e.closed {
		return ErrClosed
	}
	n := len(e.shards)
	paced := rate > 0
	batchSize := 2048
	if paced {
		batchSize = 1
	}
	pending := make([][]Event, n)
	flush := func(i int, now int64, due int64) {
		if len(pending[i]) == 0 {
			return
		}
		if e.opts.Metrics != nil {
			e.opts.Metrics.sm[i].accepted.v.Add(uint64(len(pending[i])))
		}
		e.shards[i].in <- batch{events: pending[i], sent: now, due: due}
		select {
		case b := <-e.shards[i].free:
			pending[i] = b
		default:
			pending[i] = make([]Event, 0, batchSize)
		}
	}
	for i := range pending {
		pending[i] = make([]Event, 0, batchSize)
	}
	var start int64
	var interval float64
	if paced {
		start = nanotime()
		interval = 1e9 / rate
	}
	if e.opts.Metrics != nil {
		if !paced {
			start = nanotime()
		}
		e.opts.Metrics.begin(start)
	}
	var count int64
	for idx := range events {
		for k := 0; k < replicate; k++ {
			ev := events[idx]
			if k > 0 {
				ev = replicaOf(ev, k)
			}
			var now, due int64
			if paced {
				due = start + int64(float64(count)*interval)
				for {
					now = nanotime()
					d := due - now
					if d <= 0 {
						break
					}
					if d > 100000 {
						sleepNs(d - 50000)
					}
				}
				if lag := now - due; stats != nil && lag > stats.MaxLagNs {
					stats.MaxLagNs = lag
				}
			}
			count++
			si := e.route(ev.Store)
			pending[si] = append(pending[si], ev)
			if paced {
				flush(si, now, due)
			} else if len(pending[si]) >= batchSize {
				flush(si, 0, 0)
			}
		}
	}
	for i := range pending {
		flush(i, 0, 0)
	}
	if stats != nil {
		stats.Sent += count
	}
	for _, s := range e.shards {
		s.in <- batch{}
	}
	for _, s := range e.shards {
		<-s.done
	}
	return nil
}

func (e *Engine) Close() error {
	if e.closed {
		return nil
	}
	e.closed = true
	var first error
	for _, s := range e.shards {
		close(s.in)
	}
	for _, s := range e.shards {
		<-s.done
	}
	for _, s := range e.shards {
		if err := s.w.Flush(); err != nil && first == nil {
			first = err
		}
		if s.err != nil && first == nil {
			first = s.err
		}
		if e.opts.Fsync {
			if err := s.file.Sync(); err != nil && first == nil {
				first = err
			}
		}
		if err := s.file.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

func (e *Engine) Balance(store int, jan string, at string) int64 {
	si, ok := e.routes[store]
	if !ok {
		return 0
	}
	s := e.shards[si]
	j := s.jans[janKey{store, jan}]
	if j == nil {
		return 0
	}
	return j.balanceAt(at)
}

func (e *Engine) AppliedAt(store int, jan string) int64 {
	si, ok := e.routes[store]
	if !ok {
		return 0
	}
	j := e.shards[si].jans[janKey{store, jan}]
	if j == nil {
		return 0
	}
	return j.appliedNs
}

func (e *Engine) Keys() []BalanceRow {
	var res []BalanceRow
	for _, s := range e.shards {
		for k := range s.hasStore {
			res = append(res, BalanceRow{Store: k.store, JAN: k.jan})
		}
	}
	sort.Slice(res, func(i, j int) bool {
		if res[i].Store != res[j].Store {
			return res[i].Store < res[j].Store
		}
		return res[i].JAN < res[j].JAN
	})
	return res
}

func (e *Engine) Balances(at string) []BalanceRow {
	res := e.Keys()
	for i := range res {
		res[i].Qty = e.Balance(res[i].Store, res[i].JAN, at)
	}
	return res
}

func (e *Engine) HistoryRows() (rows int64, bytes int64) {
	for _, s := range e.shards {
		rows += s.rows
		bytes += s.bytes
	}
	return
}

func (e *Engine) Latencies() []int64 {
	var all []int64
	for _, s := range e.shards {
		all = append(all, s.lat...)
	}
	return all
}

func (e *Engine) LatenciesSched() []int64 {
	var all []int64
	for _, s := range e.shards {
		all = append(all, s.latS...)
	}
	return all
}

func FormatQty(milli int64) string {
	sign := ""
	if milli < 0 {
		sign = "-"
		milli = -milli
	}
	return sign + strconv.FormatInt(milli/1000, 10) + "." + fmt.Sprintf("%03d", milli%1000)
}

func WriteBalance(path string, rows []BalanceRow, at string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(f)
	w.WriteString("store,jan,as_of,qty\n")
	for _, r := range rows {
		w.WriteString(strconv.Itoa(r.Store))
		w.WriteByte(',')
		w.WriteString(r.JAN)
		w.WriteByte(',')
		w.WriteString(at)
		w.WriteByte(',')
		w.WriteString(FormatQty(r.Qty))
		w.WriteByte('\n')
	}
	if err := w.Flush(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
