package stock

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
	"sort"
	"strconv"
)

type txnKey struct {
	store int
	txn   string
}

type janKey struct {
	store int
	jan   string
}

type eventKey struct {
	store int
	id    string
}

type txnState struct {
	events []Event
	eff    []bool
}

type row struct {
	id    string
	qty   int64
	calc  Ts
	later uint8
}

func (a *row) less(b *row) bool {
	if c := bytes.Compare(a.calc[:], b.calc[:]); c != 0 {
		return c < 0
	}
	if a.later != b.later {
		return a.later < b.later
	}
	return a.id < b.id
}

type janState struct {
	rows      []row
	appliedNs int64
}

func (j *janState) insert(r row) {
	i := sort.Search(len(j.rows), func(i int) bool { return !j.rows[i].less(&r) })
	j.rows = append(j.rows, row{})
	copy(j.rows[i+1:], j.rows[i:])
	j.rows[i] = r
}

func (j *janState) remove(r row) {
	i := sort.Search(len(j.rows), func(i int) bool { return !j.rows[i].less(&r) })
	if i < len(j.rows) && j.rows[i].calc == r.calc && j.rows[i].later == r.later && j.rows[i].id == r.id && j.rows[i].qty == r.qty {
		j.rows = append(j.rows[:i], j.rows[i+1:]...)
	}
}

func sumRows(rows []row) int64 {
	var total int64
	for i := len(rows) - 1; i >= 0; i-- {
		total += rows[i].qty
		if rows[i].later == 0 {
			break
		}
	}
	return total
}

func (j *janState) balanceAt(at string) int64 {
	n := sort.Search(len(j.rows), func(i int) bool { return string(j.rows[i].calc[:]) > at })
	return sumRows(j.rows[:n])
}

type batch struct {
	events []Event
	sent   int64
	due    int64
}

type shard struct {
	id       int
	in       chan batch
	free     chan []Event
	done     chan struct{}
	seen     map[eventKey]struct{}
	txns     map[txnKey]*txnState
	jans     map[janKey]*janState
	hasStore map[janKey]struct{}
	seq      map[int]int64
	file     *os.File
	w        *bufio.Writer
	buf      []byte
	effBuf   []bool
	rows     int64
	bytes    int64
	lat      []int64
	latS     []int64
	record   bool
	mx       *shardMetrics
	err      error
}

func newShard(id int, path string, record bool, mx *shardMetrics, queue int) (*shard, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	s := &shard{
		id:       id,
		in:       make(chan batch, queue),
		free:     make(chan []Event, 512),
		done:     make(chan struct{}),
		seen:     make(map[eventKey]struct{}),
		txns:     make(map[txnKey]*txnState),
		jans:     make(map[janKey]*janState),
		hasStore: make(map[janKey]struct{}),
		seq:      make(map[int]int64),
		file:     f,
		w:        bufio.NewWriterSize(f, 1<<20),
		record:   record,
		mx:       mx,
	}
	if _, err := s.w.WriteString(HistoryHeader); err != nil {
		return nil, err
	}
	s.bytes += int64(len(HistoryHeader))
	if mx != nil {
		mx.bytes.v.Add(uint64(len(HistoryHeader)))
	}
	return s, nil
}

func (s *shard) run() {
	for b := range s.in {
		if b.events == nil {
			if err := s.w.Flush(); err != nil && s.err == nil {
				s.err = err
			}
			s.done <- struct{}{}
			continue
		}
		var sales uint64
		for i := range b.events {
			s.one(&b.events[i])
			if b.events[i].Strategy == 1 {
				sales++
			}
			if b.sent != 0 && (s.record || s.mx != nil) {
				now := nanotime()
				if s.record {
					s.lat = append(s.lat, now-b.sent)
					s.latS = append(s.latS, now-b.due)
				}
				if s.mx != nil {
					ls, li := now-b.due, now-b.sent
					if ls > s.mx.maxSched {
						s.mx.maxSched = ls
					}
					if li > s.mx.maxIngest {
						s.mx.maxIngest = li
					}
					s.mx.sched[binOf(ls)].Add(1)
					s.mx.ingest[binOf(li)].Add(1)
				}
			}
		}
		if s.mx != nil {
			s.mx.processed.v.Add(uint64(len(b.events)))
			s.mx.sales.v.Add(sales)
		}
		select {
		case s.free <- b.events[:0]:
		default:
		}
	}
	close(s.done)
}

func computeEffective(events []Event, eff []bool) {
	best2, best3, best4, best5 := -1, -1, -1, -1
	for i := range events {
		e := &events[i]
		eff[i] = false
		switch e.Strategy {
		case 1:
			eff[i] = true
		case 2:
			if best2 < 0 || timeIDGreater(e, &events[best2]) {
				best2 = i
			}
		case 3:
			if best3 < 0 || timeIDGreater(e, &events[best3]) {
				best3 = i
			}
		case 4:
			if best4 < 0 || priorityGreater(e, &events[best4]) {
				best4 = i
			}
		case 5:
			if best5 < 0 || timeIDGreater(e, &events[best5]) {
				best5 = i
			}
		}
	}
	if best2 >= 0 {
		eff[best2] = true
	}
	if best3 >= 0 {
		eff[best3] = true
	} else if best4 >= 0 {
		eff[best4] = true
	} else if best5 >= 0 {
		eff[best5] = true
	}
}

func timeIDGreater(a, b *Event) bool {
	if c := bytes.Compare(a.EventTime[:], b.EventTime[:]); c != 0 {
		return c > 0
	}
	return a.EventID > b.EventID
}

func priorityGreater(a, b *Event) bool {
	if a.Priority != b.Priority {
		return a.Priority > b.Priority
	}
	return timeIDGreater(a, b)
}

func rowOf(e *Event) row {
	later := uint8(1)
	if e.isSet() {
		later = 0
	}
	return row{calc: e.CalcTime, later: later, id: e.EventID, qty: e.QtyMilli}
}

func (s *shard) one(e *Event) {
	ek := eventKey{e.Store, e.EventID}
	if _, dup := s.seen[ek]; dup {
		return
	}
	s.seen[ek] = struct{}{}
	jk := janKey{e.Store, e.JAN}
	if e.isStoreRow() {
		s.hasStore[jk] = struct{}{}
	}
	tk := txnKey{e.Store, e.Txn}
	st := s.txns[tk]
	if st == nil {
		st = &txnState{}
		s.txns[tk] = st
	}
	if len(st.events) > 0 && st.events[0].JAN != e.JAN && s.err == nil {
		s.err = fmt.Errorf("transaction %s (store %d) has more than one JAN: %s, %s", e.Txn, e.Store, st.events[0].JAN, e.JAN)
	}
	st.events = append(st.events, *e)
	oldEff := st.eff
	n := len(st.events)
	if cap(s.effBuf) < n {
		s.effBuf = make([]bool, 2*n)
	}
	newEff := s.effBuf[:n]
	computeEffective(st.events, newEff)

	jan := s.jans[jk]
	if jan == nil {
		jan = &janState{}
		s.jans[jk] = jan
	}
	changed := false
	for i := 0; i < n-1; i++ {
		if oldEff[i] && !newEff[i] && st.events[i].isStoreRow() {
			jan.remove(rowOf(&st.events[i]))
			changed = true
		}
	}
	for i := 0; i < n; i++ {
		if newEff[i] && (i == n-1 || !oldEff[i]) && st.events[i].isStoreRow() {
			jan.insert(rowOf(&st.events[i]))
			changed = true
		}
	}
	if changed {
		jan.appliedNs = unixNanoNow()
	}
	bal := sumRows(jan.rows)
	for i := 0; i < n-1; i++ {
		if oldEff[i] && !newEff[i] {
			x := &st.events[i]
			s.emit(x, "cancel", -x.QtyMilli, &e.ArrivalTime, bal)
		}
	}
	for i := 0; i < n; i++ {
		if newEff[i] && (i == n-1 || !oldEff[i]) {
			x := &st.events[i]
			action := "apply"
			if x.isSet() {
				action = "set"
			}
			s.emit(x, action, x.QtyMilli, &e.ArrivalTime, bal)
		}
	}
	st.eff = append(st.eff, false)
	copy(st.eff, newEff)
}

func (s *shard) emit(x *Event, action string, delta int64, arrival *Ts, bal int64) {
	seq := s.seq[x.Store] + 1
	s.seq[x.Store] = seq
	b := s.buf[:0]
	b = strconv.AppendInt(b, seq, 10)
	b = append(b, '\t')
	b = strconv.AppendInt(b, int64(x.Store), 10)
	b = append(b, '\t')
	b = append(b, x.JAN...)
	b = append(b, '\t')
	b = append(b, x.EventID...)
	b = append(b, '\t')
	b = append(b, x.Txn...)
	b = append(b, '\t')
	b = append(b, (*typeNames.Load())[x.EventType]...)
	b = append(b, '\t')
	b = strconv.AppendInt(b, int64(x.Strategy), 10)
	b = append(b, '\t')
	b = append(b, action...)
	b = append(b, '\t')
	b = strconv.AppendInt(b, delta, 10)
	b = append(b, '\t')
	b = append(b, x.EventTime[:]...)
	b = append(b, '\t')
	b = append(b, x.CalcTime[:]...)
	b = append(b, '\t')
	b = append(b, arrival[:]...)
	b = append(b, '\t')
	b = append(b, storedNames[x.StoredAt]...)
	b = append(b, '\t')
	b = strconv.AppendInt(b, bal, 10)
	b = append(b, '\n')
	s.buf = b
	if _, err := s.w.Write(b); err != nil && s.err == nil {
		s.err = err
	}
	s.rows++
	s.bytes += int64(len(b))
	if s.mx != nil {
		s.mx.rows.v.Add(1)
		s.mx.bytes.v.Add(uint64(len(b)))
	}
}
