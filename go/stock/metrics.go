package stock

import (
	"bufio"
	"os"
	"runtime"
	"runtime/debug"
	rtmetrics "runtime/metrics"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"unicode/utf8"
)

const NBins = 162

var latMantissas = [20]int64{100, 112, 126, 141, 158, 178, 200, 224, 251, 282, 316, 355, 398, 447, 501, 562, 631, 708, 794, 891}

var LatBounds = buildLatBounds()

func buildLatBounds() []int64 {
	out := make([]int64, 0, NBins-1)
	pow := int64(10)
	for e := 0; e < 8; e++ {
		for _, m := range latMantissas {
			out = append(out, m*pow)
		}
		pow *= 10
	}
	out = append(out, 100000000000)
	return out
}

func binOf(v int64) int {
	return sort.Search(len(LatBounds), func(i int) bool { return LatBounds[i] >= v })
}

type padCounter struct {
	v atomic.Uint64
	_ [120]byte
}

type shardMetrics struct {
	accepted  padCounter
	processed padCounter
	sales     padCounter
	rows      padCounter
	bytes     padCounter
	sched     [NBins]atomic.Uint64
	ingest    [NBins]atomic.Uint64
	maxSched  int64
	maxIngest int64
}

type MetricsConfig struct {
	Argv        []string
	Rate        float64
	Replicate   int
	TotalEvents int64
	Groups      []Group
	Speed       float64
}

type Metrics struct {
	cfg     MetricsConfig
	f       *os.File
	w       *bufio.Writer
	sm      []*shardMetrics
	buf     []byte
	started chan struct{}
	once    sync.Once
	stop    chan struct{}
	done    chan struct{}
	fin     sync.Once
	startNs int64
	wallMs  int64
	seq     int64
	err     error
	lastT   int64
	samples []rtmetrics.Sample
	dueNs   []int64
	dueCum  []int64
}

func NewMetrics(f *os.File, cfg MetricsConfig) *Metrics {
	m := &Metrics{
		cfg:     cfg,
		f:       f,
		w:       bufio.NewWriterSize(f, 1<<16),
		started: make(chan struct{}),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
		samples: []rtmetrics.Sample{
			{Name: "/gc/cycles/total:gc-cycles"},
			{Name: "/memory/classes/heap/objects:bytes"},
			{Name: "/sched/goroutines:goroutines"},
		},
	}
	if len(cfg.Groups) > 0 {
		speed := cfg.Speed
		if speed <= 0 {
			speed = 1
		}
		var cum int64
		for _, g := range cfg.Groups {
			cum += int64(g.Count)
			m.dueNs = append(m.dueNs, int64(float64(g.OffsetNs)/speed))
			m.dueCum = append(m.dueCum, cum)
		}
	}
	go m.run()
	return m
}

func (m *Metrics) Err() error { return m.err }

func (m *Metrics) attach(n int) {
	m.sm = make([]*shardMetrics, n)
	for i := range m.sm {
		m.sm[i] = &shardMetrics{}
	}
}

func (m *Metrics) begin(start int64) {
	m.once.Do(func() {
		m.startNs = start
		m.wallMs = nowUnixMs() - (nanotime()-start)/1000000
		close(m.started)
	})
}

func (m *Metrics) scheduled() bool { return len(m.cfg.Groups) > 0 }

func (m *Metrics) rated() bool { return m.cfg.Rate > 0 || m.scheduled() }

func (m *Metrics) dueTotal(tns int64) int64 {
	i := sort.Search(len(m.dueNs), func(i int) bool { return m.dueNs[i] > tns })
	if i == 0 {
		return 0
	}
	return m.dueCum[i-1]
}

func (m *Metrics) run() {
	select {
	case <-m.started:
	case <-m.stop:
		close(m.done)
		return
	}
	m.writeStart()
	m.writeTick()
	for k := int64(1); ; k++ {
		target := m.startNs + k*1000000000
		for {
			select {
			case <-m.stop:
				close(m.done)
				return
			default:
			}
			d := target - nanotime()
			if d <= 0 {
				break
			}
			if d > 200000 {
				if d > 20000000 {
					d = 20000000
				}
				sleepNs(d - 100000)
			} else {
				runtime.Gosched()
			}
		}
		m.writeTick()
	}
}

func (m *Metrics) emit() {
	m.buf = append(m.buf, '\n')
	if _, err := m.w.Write(m.buf); err != nil && m.err == nil {
		m.err = err
	}
	if err := m.w.Flush(); err != nil && m.err == nil {
		m.err = err
	}
	m.buf = m.buf[:0]
}

func appendJSONString(b []byte, s string) []byte {
	const hex = "0123456789abcdef"
	b = append(b, '"')
	for i := 0; i < len(s); {
		c := s[i]
		if c < utf8.RuneSelf {
			switch {
			case c == '"':
				b = append(b, '\\', '"')
			case c == '\\':
				b = append(b, '\\', '\\')
			case c == '\n':
				b = append(b, '\\', 'n')
			case c == '\r':
				b = append(b, '\\', 'r')
			case c == '\t':
				b = append(b, '\\', 't')
			case c < 0x20:
				b = append(b, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xf])
			default:
				b = append(b, c)
			}
			i++
			continue
		}
		_, size := utf8.DecodeRuneInString(s[i:])
		b = append(b, s[i:i+size]...)
		i += size
	}
	return append(b, '"')
}

func appendIntArray(b []byte, vals []uint64) []byte {
	b = append(b, '[')
	for i, v := range vals {
		if i > 0 {
			b = append(b, ',')
		}
		b = strconv.AppendUint(b, v, 10)
	}
	return append(b, ']')
}

func (m *Metrics) chunk() int64 {
	if m.cfg.Rate > 0 {
		return 1
	}
	return 2048
}

func (m *Metrics) writeStart() {
	b := m.buf[:0]
	b = append(b, `{"v":1,"kind":"start","lang":"go","runtime_version":`...)
	b = appendJSONString(b, runtime.Version())
	b = append(b, `,"wall_start_unix_ms":`...)
	b = strconv.AppendInt(b, m.wallMs, 10)
	b = append(b, `,"interval_ns":1000000000,"shards":`...)
	b = strconv.AppendInt(b, int64(len(m.sm)), 10)
	b = append(b, `,"replicate":`...)
	b = strconv.AppendInt(b, int64(m.cfg.Replicate), 10)
	b = append(b, `,"rate":`...)
	if m.cfg.Rate > 0 {
		b = strconv.AppendFloat(b, m.cfg.Rate, 'f', -1, 64)
	} else {
		b = append(b, "null"...)
	}
	b = append(b, `,"schedule":`...)
	if m.scheduled() {
		b = append(b, `{"groups":`...)
		b = strconv.AppendInt(b, int64(len(m.cfg.Groups)), 10)
		b = append(b, `,"speed":`...)
		sp := m.cfg.Speed
		if sp <= 0 {
			sp = 1
		}
		b = strconv.AppendFloat(b, sp, 'f', -1, 64)
		b = append(b, `,"send":"group"}`...)
	} else {
		b = append(b, "null"...)
	}
	b = append(b, `,"chunk":`...)
	if m.scheduled() {
		b = append(b, "null"...)
	} else {
		b = strconv.AppendInt(b, m.chunk(), 10)
	}
	b = append(b, `,"total_events":`...)
	b = strconv.AppendInt(b, m.cfg.TotalEvents, 10)
	b = append(b, `,"lat_bounds_ns":[`...)
	for i, v := range LatBounds {
		if i > 0 {
			b = append(b, ',')
		}
		b = strconv.AppendInt(b, v, 10)
	}
	b = append(b, `],"argv":[`...)
	for i, a := range m.cfg.Argv {
		if i > 0 {
			b = append(b, ',')
		}
		b = appendJSONString(b, a)
	}
	b = append(b, "]}"...)
	m.buf = b
	m.emit()
}

func (m *Metrics) writeTick() {
	n := len(m.sm)
	acc := make([]uint64, n)
	proc := make([]uint64, n)
	var sales, rows, bytes uint64
	var sched, ingest [NBins]uint64
	rated := m.rated()
	for i, s := range m.sm {
		sales += s.sales.v.Load()
		proc[i] = s.processed.v.Load()
		if rated {
			for j := range s.sched {
				sched[j] += s.sched[j].Load()
				ingest[j] += s.ingest[j].Load()
			}
		}
		acc[i] = s.accepted.v.Load()
		rows += s.rows.v.Load()
		bytes += s.bytes.v.Load()
	}
	tns := nanotime() - m.startNs
	var accT, procT uint64
	queue := make([]uint64, n)
	for i := range acc {
		accT += acc[i]
		procT += proc[i]
		queue[i] = acc[i] - proc[i]
	}
	rtmetrics.Read(m.samples)
	var gc debug.GCStats
	debug.ReadGCStats(&gc)
	b := m.buf[:0]
	b = append(b, `{"v":1,"kind":"tick","seq":`...)
	b = strconv.AppendInt(b, m.seq, 10)
	m.seq++
	b = append(b, `,"t_ns":`...)
	b = strconv.AppendInt(b, tns, 10)
	b = append(b, `,"due_total":`...)
	if rated {
		var due int64
		if m.scheduled() {
			due = m.dueTotal(tns)
		} else {
			due = int64(float64(tns)*m.cfg.Rate/1e9) + 1
		}
		if due > m.cfg.TotalEvents {
			due = m.cfg.TotalEvents
		}
		b = strconv.AppendInt(b, due, 10)
	} else {
		b = append(b, "null"...)
	}
	b = append(b, `,"accepted_total":`...)
	b = strconv.AppendUint(b, accT, 10)
	b = append(b, `,"processed_total":`...)
	b = strconv.AppendUint(b, procT, 10)
	b = append(b, `,"processed_sales_total":`...)
	b = strconv.AppendUint(b, sales, 10)
	b = append(b, `,"shard_accepted_total":`...)
	b = appendIntArray(b, acc)
	b = append(b, `,"shard_processed_total":`...)
	b = appendIntArray(b, proc)
	b = append(b, `,"shard_queue_len":`...)
	b = appendIntArray(b, queue)
	b = append(b, `,"history_rows_total":`...)
	b = strconv.AppendUint(b, rows, 10)
	b = append(b, `,"history_bytes_total":`...)
	b = strconv.AppendUint(b, bytes, 10)
	b = append(b, `,"lat_sched_hist":`...)
	if rated {
		b = appendIntArray(b, sched[:])
	} else {
		b = append(b, "null"...)
	}
	b = append(b, `,"lat_ingest_hist":`...)
	if rated {
		b = appendIntArray(b, ingest[:])
	} else {
		b = append(b, "null"...)
	}
	b = append(b, `,"rt":{"gc_count_total":`...)
	b = strconv.AppendUint(b, sampleUint(m.samples[0]), 10)
	b = append(b, `,"gc_pause_total_ns":`...)
	b = strconv.AppendInt(b, int64(gc.PauseTotal), 10)
	b = append(b, `,"heap_bytes":`...)
	b = strconv.AppendUint(b, sampleUint(m.samples[1]), 10)
	b = append(b, `,"goroutines":`...)
	b = strconv.AppendUint(b, sampleUint(m.samples[2]), 10)
	b = append(b, "}}"...)
	m.buf = b
	m.emit()
	m.lastT = tns
}

func sampleUint(s rtmetrics.Sample) uint64 {
	if s.Value.Kind() == rtmetrics.KindUint64 {
		return s.Value.Uint64()
	}
	return 0
}

func (m *Metrics) Finish(ok bool) error {
	m.fin.Do(func() {
		m.begin(nanotime())
		close(m.stop)
		<-m.done
		if m.seq == 0 {
			m.writeStart()
		}
		m.writeTick()
		status := "ok"
		if !ok || m.err != nil {
			status = "error"
		}
		var maxS, maxI int64
		for _, s := range m.sm {
			if s.maxSched > maxS {
				maxS = s.maxSched
			}
			if s.maxIngest > maxI {
				maxI = s.maxIngest
			}
		}
		b := m.buf[:0]
		b = append(b, `{"v":1,"kind":"end","status":"`...)
		b = append(b, status...)
		b = append(b, `","t_ns":`...)
		b = strconv.AppendInt(b, m.lastT, 10)
		b = append(b, `,"ticks":`...)
		b = strconv.AppendInt(b, m.seq, 10)
		if m.rated() {
			b = append(b, `,"lat_sched_max_ns":`...)
			b = strconv.AppendInt(b, maxS, 10)
			b = append(b, `,"lat_ingest_max_ns":`...)
			b = strconv.AppendInt(b, maxI, 10)
		} else {
			b = append(b, `,"lat_sched_max_ns":null,"lat_ingest_max_ns":null`...)
		}
		b = append(b, '}')
		m.buf = b
		m.emit()
		if err := m.f.Close(); err != nil && m.err == nil {
			m.err = err
		}
	})
	return m.err
}
