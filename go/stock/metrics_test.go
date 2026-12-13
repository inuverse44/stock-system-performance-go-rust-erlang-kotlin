package stock

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestBinOf(t *testing.T) {
	cases := []struct {
		v    int64
		want int
	}{
		{-5, 0}, {0, 0}, {1000, 0}, {1001, 1}, {1120, 1}, {1121, 2},
		{999999999, 120}, {1000000000, 120}, {1000000001, 121},
		{100000000000, 160}, {100000000001, 161},
	}
	for _, c := range cases {
		if got := binOf(c.v); got != c.want {
			t.Errorf("binOf(%d) = %d, want %d", c.v, got, c.want)
		}
	}
}

func TestBoundsShape(t *testing.T) {
	if len(LatBounds) != 161 || LatBounds[0] != 1000 || LatBounds[120] != 1000000000 || LatBounds[160] != 100000000000 {
		t.Fatalf("bad bounds: len=%d", len(LatBounds))
	}
	for i := 1; i < len(LatBounds); i++ {
		if LatBounds[i] <= LatBounds[i-1] {
			t.Fatalf("bounds not increasing at %d", i)
		}
	}
}

func TestAppendJSONString(t *testing.T) {
	in := "a\"b\\c\td\ne\x01\u00e9\u00fc"
	out := string(appendJSONString(nil, in))
	var back string
	if err := json.Unmarshal([]byte(out), &back); err != nil {
		t.Fatalf("not valid JSON: %v: %s", err, out)
	}
	if back != in {
		t.Fatalf("round trip: %q != %q", back, in)
	}
	if strings.ContainsAny(out, "\t\n\x01") {
		t.Fatalf("control characters left unescaped: %q", out)
	}
}

func runMetricsBench(t *testing.T, rate float64) (rows []map[string]any, dir string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "testdata", "c6", "events.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	evs, err := ParseEvents(string(data))
	if err != nil {
		t.Fatal(err)
	}
	dir = t.TempDir()
	path := filepath.Join(dir, "m.jsonl")
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	rep := 20
	mx := NewMetrics(f, MetricsConfig{Argv: []string{"bench", "x\"y"}, Rate: rate, Replicate: rep, TotalEvents: int64(len(evs) * rep)})
	_, err = Bench(BenchConfig{Events: evs, Replicate: rep, Shards: 2, Rate: rate, Dir: filepath.Join(dir, "out"), QueryAt: "2026-11-16T14:59:59.000000000Z", Metrics: mx})
	if err != nil {
		t.Fatal(err)
	}
	if mx.Err() != nil {
		t.Fatal(mx.Err())
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(strings.TrimRight(string(raw), "\n"), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("line is not JSON: %v: %s", err, line)
		}
		rows = append(rows, m)
	}
	return rows, dir
}

func num(m map[string]any, k string) uint64 { return uint64(m[k].(float64)) }

func sumArr(v any) uint64 {
	var s uint64
	for _, x := range v.([]any) {
		s += uint64(x.(float64))
	}
	return s
}

func TestMetricsPaced(t *testing.T) {
	rows, dir := runMetricsBench(t, 200)
	first, last := rows[0], rows[len(rows)-1]
	if first["kind"] != "start" || last["kind"] != "end" || last["status"] != "ok" {
		t.Fatalf("bad first/last rows: %v %v", first["kind"], last["kind"])
	}
	if len(first["lat_bounds_ns"].([]any)) != 161 || first["chunk"].(float64) != 1 {
		t.Fatalf("bad start row")
	}
	ticks := rows[1 : len(rows)-1]
	tick := ticks[len(ticks)-1]
	total := num(first, "total_events")
	if num(tick, "accepted_total") != total || num(tick, "processed_total") != total {
		t.Fatalf("final counts: %v %v want %d", tick["accepted_total"], tick["processed_total"], total)
	}
	if sumArr(tick["lat_sched_hist"]) != total || sumArr(tick["lat_ingest_hist"]) != total {
		t.Fatalf("histogram totals differ from total_events")
	}
	if len(tick["lat_sched_hist"].([]any)) != NBins {
		t.Fatalf("hist length")
	}
	var prev uint64
	for i, tk := range ticks {
		if int(num(tk, "seq")) != i {
			t.Fatalf("seq %d", i)
		}
		p, a := num(tk, "processed_total"), num(tk, "accepted_total")
		h := sumArr(tk["lat_sched_hist"])
		if !(p <= h && h <= a) || p < prev || num(tk, "processed_sales_total") > p {
			t.Fatalf("invariant broken at tick %d: p=%d h=%d a=%d", i, p, h, a)
		}
		prev = p
	}
	var size int64
	entries, _ := os.ReadDir(filepath.Join(dir, "out"))
	for _, e := range entries {
		info, _ := e.Info()
		size += info.Size()
	}
	if int64(num(tick, "history_bytes_total")) != size {
		t.Fatalf("history_bytes_total %v != files %d", tick["history_bytes_total"], size)
	}
	if last["lat_sched_max_ns"] == nil {
		t.Fatalf("lat_sched_max_ns should be set")
	}
}

func TestMetricsUnpaced(t *testing.T) {
	rows, _ := runMetricsBench(t, 0)
	first, last := rows[0], rows[len(rows)-1]
	if first["rate"] != nil || first["chunk"].(float64) != 2048 {
		t.Fatalf("bad start row")
	}
	tick := rows[len(rows)-2]
	if tick["due_total"] != nil || tick["lat_sched_hist"] != nil || last["lat_sched_max_ns"] != nil {
		t.Fatalf("rate-less run should have null due/hist/max")
	}
	if num(tick, "processed_total") != num(first, "total_events") {
		t.Fatalf("processed != total")
	}
}

func TestMetricsScheduled(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "testdata", "c6", "events.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	evs, err := ParseEvents(string(data))
	if err != nil {
		t.Fatal(err)
	}
	var groups []Group
	left := len(evs)
	for off := int64(0); left > 0; off += 100000000 {
		n := 7
		if n > left {
			n = left
		}
		groups = append(groups, Group{Count: n, OffsetNs: off})
		left -= n
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "m.jsonl")
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	mx := NewMetrics(f, MetricsConfig{Argv: []string{"bench"}, Replicate: 1, TotalEvents: int64(len(evs)), Groups: groups, Speed: 4})
	_, err = Bench(BenchConfig{Events: evs, Schedule: groups, Speed: 4, Shards: 2, Dir: filepath.Join(dir, "out"), QueryAt: "2026-11-16T14:59:59.000000000Z", Metrics: mx})
	if err != nil {
		t.Fatal(err)
	}
	if mx.Err() != nil {
		t.Fatal(mx.Err())
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var rows []map[string]any
	for _, line := range strings.Split(strings.TrimRight(string(raw), "\n"), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("line is not JSON: %v", err)
		}
		rows = append(rows, m)
	}
	first := rows[0]
	if first["rate"] != nil || first["chunk"] != nil {
		t.Fatalf("rate and chunk must be null: %v %v", first["rate"], first["chunk"])
	}
	sch := first["schedule"].(map[string]any)
	if int(sch["groups"].(float64)) != len(groups) || sch["send"] != "group" {
		t.Fatalf("bad schedule object: %v", sch)
	}
	ticks := rows[1 : len(rows)-1]
	for _, tk := range ticks {
		if num(tk, "accepted_total") > num(tk, "due_total") {
			t.Fatalf("accepted %v above due %v", tk["accepted_total"], tk["due_total"])
		}
	}
	last := ticks[len(ticks)-1]
	total := num(first, "total_events")
	if num(last, "accepted_total") != total || num(last, "processed_total") != total || num(last, "due_total") != total {
		t.Fatalf("final counts: %v %v %v want %d", last["accepted_total"], last["processed_total"], last["due_total"], total)
	}
	if sumArr(last["lat_sched_hist"]) != total {
		t.Fatalf("histogram sum %d want %d", sumArr(last["lat_sched_hist"]), total)
	}
}

func TestDueTotal(t *testing.T) {
	m := &Metrics{dueNs: []int64{0, 250000000, 500000000}, dueCum: []int64{3, 10, 11}}
	cases := []struct{ t, want int64 }{{-1, 0}, {0, 3}, {249999999, 3}, {250000000, 10}, {500000000, 11}, {9e9, 11}}
	for _, c := range cases {
		if got := m.dueTotal(c.t); got != c.want {
			t.Fatalf("dueTotal(%d) = %d want %d", c.t, got, c.want)
		}
	}
}
