package stock

import (
	"bytes"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

const (
	tEnd = "2026-11-16T23:59:59.000000000Z"
	tMid = "2026-11-16T12:30:00.000000000Z"
)

func c6(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "testdata", "c6", name))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func mergeHistory(t *testing.T, dir string) string {
	t.Helper()
	files, _ := filepath.Glob(filepath.Join(dir, "history-*.tsv"))
	sort.Strings(files)
	type r struct {
		store, seq int
		line       string
	}
	var rows []r
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.SplitAfter(string(b), "\n")
		if lines[0] != HistoryHeader {
			t.Fatalf("header in %s", f)
		}
		for _, l := range lines[1:] {
			if l == "" {
				continue
			}
			c := strings.SplitN(l, "\t", 3)
			seq, _ := strconv.Atoi(c[0])
			store, _ := strconv.Atoi(c[1])
			rows = append(rows, r{store, seq, l})
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].store != rows[j].store {
			return rows[i].store < rows[j].store
		}
		return rows[i].seq < rows[j].seq
	})
	var sb strings.Builder
	sb.WriteString(HistoryHeader)
	for _, x := range rows {
		sb.WriteString(x.line)
	}
	return sb.String()
}

func run(t *testing.T, shards int, inputs ...[]Event) (*Engine, string) {
	t.Helper()
	dir := t.TempDir()
	e, err := NewEngine(Options{Shards: shards, Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	for _, in := range inputs {
		e.Ingest(in)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	return e, dir
}

func parse(t *testing.T, s string) []Event {
	t.Helper()
	evs, err := ParseEvents(s)
	if err != nil {
		t.Fatal(err)
	}
	return evs
}

func balanceCSV(t *testing.T, e *Engine, at string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "b.csv")
	if err := WriteBalance(p, e.Balances(at), at); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(p)
	return string(b)
}

func TestC6HistoryAndBalance(t *testing.T) {
	events := parse(t, c6(t, "events.tsv"))
	for _, shards := range []int{1, 2, 4, 7} {
		e, dir := run(t, shards, events)
		if got, want := mergeHistory(t, dir), c6(t, "expected_history.tsv"); got != want {
			t.Errorf("shards=%d history differs", shards)
		}
		if got, want := balanceCSV(t, e, tEnd), c6(t, "expected_balance_end.csv"); got != want {
			t.Errorf("shards=%d balance end differs", shards)
		}
		if got, want := balanceCSV(t, e, tMid), c6(t, "expected_balance_mid.csv"); got != want {
			t.Errorf("shards=%d balance mid differs", shards)
		}
	}
}

func TestIdempotentIngest(t *testing.T) {
	events := parse(t, c6(t, "events.tsv"))
	_, dir := run(t, 3, events, events)
	if got, want := mergeHistory(t, dir), c6(t, "expected_history.tsv"); got != want {
		t.Error("second ingest of the same events changed the history")
	}
}

func TestAppendOnlySplit(t *testing.T) {
	events := parse(t, c6(t, "events.tsv"))
	half := len(events) / 2
	_, first := run(t, 3, events[:half])
	_, split := run(t, 3, events[:half], events[half:])
	files, _ := filepath.Glob(filepath.Join(first, "history-*.tsv"))
	for _, f := range files {
		a, _ := os.ReadFile(f)
		b, _ := os.ReadFile(filepath.Join(split, filepath.Base(f)))
		if len(b) < len(a) || !bytes.Equal(a, b[:len(a)]) {
			t.Errorf("%s is not a prefix", filepath.Base(f))
		}
	}
	if got, want := mergeHistory(t, split), c6(t, "expected_history.tsv"); got != want {
		t.Error("split ingest differs from whole")
	}
}

func TestReplicaKeepsStoresApart(t *testing.T) {
	events := parse(t, c6(t, "events.tsv"))
	dir := t.TempDir()
	e, err := NewEngine(Options{Shards: 2, Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	var st FeedStats
	e.IngestPaced(events, 3, 0, &st)
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	if st.Sent != int64(3*len(events)) {
		t.Fatalf("sent %d", st.Sent)
	}
	rows, _ := e.HistoryRows()
	single, _ := run(t, 2, events)
	base, _ := single.HistoryRows()
	if rows <= 2*base {
		t.Errorf("rows %d vs base %d", rows, base)
	}
}

func TestParseRejectsBadHeader(t *testing.T) {
	if _, err := ParseEvents("a\tb\n1\t2\n"); err == nil {
		t.Error("expected error")
	}
}

func TestFormatQty(t *testing.T) {
	cases := map[int64]string{0: "0.000", 500: "0.500", -500: "-0.500", 12345: "12.345", -1000: "-1.000"}
	for in, want := range cases {
		if got := FormatQty(in); got != want {
			t.Errorf("%d: %s", in, got)
		}
	}
}

func TestRoutingBalancedAcrossReplicas(t *testing.T) {
	events := parse(t, c6(t, "events.tsv"))
	for _, tc := range []struct{ k, shards int }{{8, 4}, {8, 8}, {64, 4}, {5, 3}} {
		e, err := NewEngine(Options{Shards: tc.shards, Dir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		if err := e.IngestPaced(events, tc.k, 0, nil); err != nil {
			t.Fatal(err)
		}
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
		count := make([]int, tc.shards)
		for _, i := range e.routes {
			count[i]++
		}
		min, max := count[0], count[0]
		for _, c := range count {
			if c < min {
				min = c
			}
			if c > max {
				max = c
			}
		}
		if max-min > 1 {
			t.Errorf("k=%d shards=%d stores per shard %v", tc.k, tc.shards, count)
		}
	}
}

func TestMultiJANTransactionFails(t *testing.T) {
	evs := parse(t, c6(t, "events.tsv"))
	bad := []Event{evs[0], evs[0]}
	bad[1].EventID = "other#9"
	bad[1].JAN = "9999999"
	e, err := NewEngine(Options{Shards: 1, Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Ingest(bad); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err == nil || !strings.Contains(err.Error(), "more than one JAN") {
		t.Errorf("got %v", err)
	}
}

func TestIngestAfterCloseFails(t *testing.T) {
	e, err := NewEngine(Options{Shards: 1, Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	if err := e.Ingest(nil); err != ErrClosed {
		t.Errorf("got %v", err)
	}
}

func TestAppendOnlyInOneRun(t *testing.T) {
	events := parse(t, c6(t, "events.tsv"))
	half := len(events) / 2
	dir := t.TempDir()
	e, err := NewEngine(Options{Shards: 2, Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	e.Ingest(events[:half])
	files, _ := filepath.Glob(filepath.Join(dir, "history-*.tsv"))
	before := map[string][]byte{}
	for _, f := range files {
		b, _ := os.ReadFile(f)
		before[f] = b
	}
	e.Ingest(events[half:])
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	grew := false
	for f, a := range before {
		b, _ := os.ReadFile(f)
		if len(b) < len(a) || !bytes.Equal(a, b[:len(a)]) {
			t.Errorf("%s: first part changed", filepath.Base(f))
		}
		if len(b) > len(a) {
			grew = true
		}
	}
	if !grew {
		t.Error("second ingest added nothing")
	}
	if got, want := mergeHistory(t, dir), c6(t, "expected_history.tsv"); got != want {
		t.Error("history differs")
	}
}

const c6Header = "event_id\tstore\tjan\ttxn\tevent_type\tstrategy\tpriority\tstored_at\tevent_time\tarrival_time\tcalc_time\tqty_milli\texpect_effective\n"

func TestAppliedAtIsLastApplyTime(t *testing.T) {
	vendorOnly := "v1#0\t101\t2001\tv1\torder\t5\t0\tvendor\t2026-11-16T10:00:00.000000000Z\t2026-11-17T00:00:01.000000000Z\t2026-11-16T10:00:00.000000000Z\t10000\t0\n"
	first := "s1#0\t101\t2002\ts1\torder\t5\t0\tvendor\t2026-11-16T10:00:00.000000000Z\t2026-11-17T00:00:01.000000000Z\t2026-11-16T10:00:00.000000000Z\t10000\t0\n" +
		"s1#1\t101\t2002\ts1\tASN\t4\t10\tstore\t2026-11-16T11:00:00.000000000Z\t2026-11-17T00:00:02.000000000Z\t2026-11-16T11:00:00.000000000Z\t10000\t1\n"
	later := "s2#0\t101\t2002\ts2\torder\t5\t0\tvendor\t2026-11-16T12:00:00.000000000Z\t2026-11-17T00:00:03.000000000Z\t2026-11-16T12:00:00.000000000Z\t5000\t0\n" +
		"s2#1\t101\t2002\ts2\tASN\t4\t10\tstore\t2026-11-16T13:00:00.000000000Z\t2026-11-17T00:00:04.000000000Z\t2026-11-16T13:00:00.000000000Z\t5000\t1\n"
	dir := t.TempDir()
	e, err := NewEngine(Options{Shards: 2, Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	t0 := unixNanoNow()
	if err := e.Ingest(parse(t, c6Header+vendorOnly+first)); err != nil {
		t.Fatal(err)
	}
	t1 := unixNanoNow()
	a1 := e.AppliedAt(101, "2002")
	if a1 < t0 || a1 > t1 {
		t.Fatalf("applied_at %d not in [%d, %d]", a1, t0, t1)
	}
	if got := e.AppliedAt(101, "2001"); got != 0 {
		t.Errorf("vendor-only JAN has applied_at %d", got)
	}
	if got := e.AppliedAt(999, "2002"); got != 0 {
		t.Errorf("unknown store has applied_at %d", got)
	}
	if err := e.Ingest(parse(t, c6Header+first)); err != nil {
		t.Fatal(err)
	}
	if got := e.AppliedAt(101, "2002"); got != a1 {
		t.Errorf("duplicate ingest changed applied_at: %d != %d", got, a1)
	}
	if err := e.Ingest(parse(t, c6Header+later)); err != nil {
		t.Fatal(err)
	}
	if got := e.AppliedAt(101, "2002"); got <= a1 {
		t.Errorf("later event did not advance applied_at: %d <= %d", got, a1)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
}
