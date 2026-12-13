package stock

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

type Group struct {
	Count    int
	OffsetNs int64
}

type ScheduleStats struct {
	Sent      int64
	LagNs     []int64
	ProcNs    []int64
	LateCount int
}

func ParseSchedule(s string) ([]Group, error) {
	var gs []Group
	for i, line := range strings.Split(s, "\n") {
		line = strings.TrimRight(line, "\r")
		if line == "" || i == 0 {
			continue
		}
		f := strings.Split(line, "\t")
		if len(f) != 2 {
			return nil, fmt.Errorf("schedule line %d: want 2 columns", i+1)
		}
		c, err := strconv.Atoi(f[0])
		if err != nil || c < 0 {
			return nil, fmt.Errorf("schedule line %d: bad count", i+1)
		}
		o, err := strconv.ParseInt(f[1], 10, 64)
		if err != nil || o < 0 {
			return nil, fmt.Errorf("schedule line %d: bad offset", i+1)
		}
		gs = append(gs, Group{Count: c, OffsetNs: o})
	}
	if len(gs) == 0 {
		return nil, fmt.Errorf("schedule has no groups")
	}
	return gs, nil
}

func (e *Engine) barrier() {
	for _, s := range e.shards {
		s.in <- batch{}
	}
	for _, s := range e.shards {
		<-s.done
	}
}

func (e *Engine) IngestScheduled(events []Event, groups []Group, speed float64, stats *ScheduleStats) error {
	if e.closed {
		return ErrClosed
	}
	total := 0
	for _, g := range groups {
		total += g.Count
	}
	if total != len(events) {
		return fmt.Errorf("schedule covers %d events, input has %d", total, len(events))
	}
	if speed <= 0 {
		speed = 1
	}
	n := len(e.shards)
	pending := make([][]Event, n)
	start := nanotime()
	if e.opts.Metrics != nil {
		e.opts.Metrics.begin(start)
	}
	pos := 0
	for gi, g := range groups {
		due := start + int64(float64(g.OffsetNs)/speed)
		var now int64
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
		for i := range pending {
			pending[i] = nil
		}
		for _, ev := range events[pos : pos+g.Count] {
			si := e.route(ev.Store)
			pending[si] = append(pending[si], ev)
		}
		pos += g.Count
		for si := range pending {
			if len(pending[si]) > 0 {
				if e.opts.Metrics != nil {
					e.opts.Metrics.sm[si].accepted.v.Add(uint64(len(pending[si])))
				}
				e.shards[si].in <- batch{events: pending[si], sent: now, due: due}
			}
		}
		e.barrier()
		done := nanotime()
		if stats != nil {
			stats.LagNs = append(stats.LagNs, done-due)
			stats.ProcNs = append(stats.ProcNs, done-now)
			if gi+1 < len(groups) && done > start+int64(float64(groups[gi+1].OffsetNs)/speed) {
				stats.LateCount++
			}
			stats.Sent += int64(g.Count)
		}
	}
	return nil
}

func sortedCopy(v []int64) []int64 {
	c := append([]int64(nil), v...)
	sort.Slice(c, func(i, j int) bool { return c[i] < c[j] })
	return c
}
