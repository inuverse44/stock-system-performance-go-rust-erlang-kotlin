package stock

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

var EventColumns = []string{
	"event_id", "store", "jan", "txn", "event_type", "strategy", "priority",
	"stored_at", "event_time", "arrival_time", "calc_time", "qty_milli",
	"expect_effective",
}

const HistoryHeader = "seq\tstore\tjan\tevent_id\ttxn\tevent_type\tstrategy\taction\tdelta_milli\tevent_time\tcalc_time\tarrival_time\tstored_at\tbalance_after_milli\n"

type Ts [30]byte

const (
	StoredStore uint8 = iota
	StoredVendor
	StoredCenter
)

var storedNames = [...]string{"store", "vendor", "center"}

var (
	typeMu    sync.Mutex
	typeIDs   = map[string]uint8{}
	typeNames atomic.Pointer[[]string]
)

func internType(name string) (uint8, error) {
	typeMu.Lock()
	defer typeMu.Unlock()
	if id, ok := typeIDs[name]; ok {
		return id, nil
	}
	var cur []string
	if p := typeNames.Load(); p != nil {
		cur = *p
	}
	if len(cur) >= 256 {
		return 0, fmt.Errorf("too many event types")
	}
	next := make([]string, len(cur)+1)
	copy(next, cur)
	next[len(cur)] = strings.Clone(name)
	id := uint8(len(cur))
	typeIDs[next[id]] = id
	typeNames.Store(&next)
	return id, nil
}

type Event struct {
	EventID     string
	JAN         string
	Txn         string
	QtyMilli    int64
	Store       int
	Priority    int32
	EventTime   Ts
	ArrivalTime Ts
	CalcTime    Ts
	EventType   uint8
	StoredAt    uint8
	Strategy    int8
}

func (e *Event) isStoreRow() bool {
	return e.StoredAt == StoredStore
}

func (e *Event) isSet() bool {
	return e.Strategy == 2
}

func parseTs(s string) (Ts, bool) {
	var t Ts
	if len(s) != len(t) || s[len(s)-1] != 'Z' {
		return t, false
	}
	copy(t[:], s)
	return t, true
}

func parseStored(s string) (uint8, bool) {
	for i, n := range storedNames {
		if s == n {
			return uint8(i), true
		}
	}
	return 0, false
}

func ParseEvents(data string) ([]Event, error) {
	nl := strings.IndexByte(data, '\n')
	if nl < 0 {
		return nil, fmt.Errorf("no header")
	}
	if strings.TrimRight(data[:nl], "\r") != strings.Join(EventColumns, "\t") {
		return nil, fmt.Errorf("bad header")
	}
	rest := data[nl+1:]
	events := make([]Event, 0, strings.Count(rest, "\n")+1)
	var f [13]string
	lineNo := 1
	for len(rest) > 0 {
		lineNo++
		end := strings.IndexByte(rest, '\n')
		var line string
		if end < 0 {
			line, rest = rest, ""
		} else {
			line, rest = rest[:end], rest[end+1:]
		}
		if strings.TrimSpace(line) == "" {
			continue
		}
		n := 0
		for n < 12 {
			t := strings.IndexByte(line, '\t')
			if t < 0 {
				break
			}
			f[n] = line[:t]
			line = line[t+1:]
			n++
		}
		if n != 12 {
			return nil, fmt.Errorf("line %d: expected 13 columns", lineNo)
		}
		f[12] = line
		store, err := strconv.Atoi(f[1])
		if err != nil {
			return nil, fmt.Errorf("line %d: store: %w", lineNo, err)
		}
		strategy, err := strconv.Atoi(f[5])
		if err != nil {
			return nil, fmt.Errorf("line %d: strategy: %w", lineNo, err)
		}
		priority, err := strconv.Atoi(f[6])
		if err != nil {
			return nil, fmt.Errorf("line %d: priority: %w", lineNo, err)
		}
		qty, err := strconv.ParseInt(f[11], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("line %d: qty_milli: %w", lineNo, err)
		}
		typ, err := internType(f[4])
		if err != nil {
			return nil, fmt.Errorf("line %d: event_type: %w", lineNo, err)
		}
		stored, ok := parseStored(f[7])
		if !ok {
			return nil, fmt.Errorf("line %d: bad stored_at", lineNo)
		}
		et, ok1 := parseTs(f[8])
		at, ok2 := parseTs(f[9])
		ct, ok3 := parseTs(f[10])
		if !ok1 || !ok2 || !ok3 {
			return nil, fmt.Errorf("line %d: bad timestamp", lineNo)
		}
		events = append(events, Event{
			EventID:     f[0],
			Store:       store,
			JAN:         f[2],
			Txn:         f[3],
			EventType:   typ,
			Strategy:    int8(strategy),
			Priority:    int32(priority),
			StoredAt:    stored,
			EventTime:   et,
			ArrivalTime: at,
			CalcTime:    ct,
			QtyMilli:    qty,
		})
	}
	return events, nil
}
