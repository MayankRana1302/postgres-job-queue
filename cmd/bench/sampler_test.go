package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"postgres-job-queue/internal/db"
)

func sec(n int) time.Duration { return time.Duration(n) * time.Second }

type tick struct {
	measured   bool
	dead, size int64
	fresh      bool
	age        float64
}

// drive simulates `n` one-second samples. fail(i) makes the relation query fail at sample i.
func drive(mode string, n int, fail func(i int) bool) []tick {
	rc := newRelCache(mode)
	var out []tick
	for i := 0; i < n; i++ {
		now := sec(i)
		t := tick{measured: rc.next()}
		if t.measured && !(fail != nil && fail(i)) {
			rc.record(now, int64(1000+i), int64(5000+i)) // values identify which sample measured them
		}
		t.dead, t.size, t.fresh, t.age = rc.current(now)
		out = append(out, t)
	}
	return out
}

func TestStandardModeMeasuresEverySample(t *testing.T) {
	for i, p := range drive(modeStandard, 12, nil) {
		if !p.measured || !p.fresh || p.age != 0 || p.dead != int64(1000+i) {
			t.Fatalf("sample %d: %+v", i, p)
		}
	}
}

func TestReducedModeCadenceAndFreshness(t *testing.T) {
	got := drive(modeReducedRelations, 12, nil)
	for i, p := range got {
		wantMeasure := i%5 == 0 // samples 0, 5, 10
		if p.measured != wantMeasure || p.fresh != wantMeasure {
			t.Errorf("sample %d: measured=%v fresh=%v, want %v", i, p.measured, p.fresh, wantMeasure)
		}
		last := i - i%5 // the sample that took the value now shown
		if p.dead != int64(1000+last) || p.size != int64(5000+last) {
			t.Errorf("sample %d shows values from sample %d, want %d", i, p.dead-1000, last)
		}
		if p.age != float64(i-last) {
			t.Errorf("sample %d age %v, want %d", i, p.age, i-last)
		}
	}
	n := 0
	for _, p := range got {
		if p.measured {
			n++
		}
	}
	if n != 3 {
		t.Errorf("%d relation queries in 12 samples, want 3", n)
	}
}

func TestNeverMeasuredIsNotFresh(t *testing.T) {
	// The very first measurement fails: the sample must say "unknown", not zero-and-fresh.
	got := drive(modeReducedRelations, 4, func(i int) bool { return i < 2 })
	for i := 0; i < 2; i++ {
		if g := got[i]; g.fresh || g.age != -1 || g.dead != 0 {
			t.Errorf("sample %d before any measurement: %+v", i, g)
		}
	}
	// It retries on the very next sample (never waits 5 s with nothing), then succeeds.
	if !got[1].measured || !got[2].measured || !got[2].fresh || got[2].dead != 1002 {
		t.Errorf("retry did not happen/succeed: %+v %+v", got[1], got[2])
	}
	if got[3].measured || got[3].fresh || got[3].age != 1 || got[3].dead != 1002 {
		t.Errorf("sample after recovery: %+v", got[3])
	}
}

func TestFailedRefreshKeepsOldValuesMarkedStale(t *testing.T) {
	got := drive(modeReducedRelations, 8, func(i int) bool { return i == 5 })
	// Sample 5 was due but failed: old values (from sample 0) stay, age 5, not fresh.
	if p := got[5]; !p.measured || p.fresh || p.age != 5 || p.dead != 1000 {
		t.Errorf("failed refresh at 5: %+v", p)
	}
	// And the retry happens on sample 6, not at sample 10.
	if p := got[6]; !p.measured || !p.fresh || p.dead != 1006 || p.age != 0 {
		t.Errorf("retry at 6: %+v", p)
	}
	if p := got[7]; p.measured || p.fresh || p.age != 1 || p.dead != 1006 {
		t.Errorf("sample 7: %+v", p)
	}
}

func TestQueryTimingSummary(t *testing.T) {
	var q queryTimings
	for i := 1; i <= 100; i++ {
		q.add(sec(i), qRelations, time.Duration(i)*time.Millisecond) // 1..100 ms
	}
	q.add(sec(1), qHorizon, 2*time.Millisecond)
	s := q.summary()
	r := s[qRelations]
	if r.Count != 100 || r.P50 != 50 || r.P95 != 95 || r.P99 != 99 || r.Max != 100 {
		t.Errorf("relations: %+v", r)
	}
	if h := s[qHorizon]; h.Count != 1 || h.Max != 2 || h.P50 != 2 {
		t.Errorf("horizon: %+v", h)
	}
	if _, ok := s[qStatements]; ok {
		t.Error("a query that never ran must not appear")
	}
}

func TestSampleModeValidation(t *testing.T) {
	for m, want := range map[string]bool{"standard": true, "reduced-relations": true, "": false, "Standard": false, "reduced": false} {
		if validSampleMode(m) != want {
			t.Errorf("validSampleMode(%q) != %v", m, want)
		}
	}
}

func TestTimeseriesCarriesRelationAge(t *testing.T) {
	c := config{Warmup: sec(1), Baseline: sec(1), Condition: sec(1), Recovery: sec(1)}
	samples := []sample{
		{At: sec(0), DeadTup: 10, RelFresh: true, RelAge: 0}, // series() has always skipped the first sample (it needs a predecessor)
		{At: sec(1), DeadTup: 10, RelFresh: true, RelAge: 0},
		{At: sec(2), DeadTup: 10, RelFresh: false, RelAge: 1},
		// no sample at second 3
		{At: sec(4), DeadTup: 12, RelFresh: true, RelAge: 0},
	}
	pts := series(c, &collector{}, samples)
	want := map[int]float64{0: -1, 1: 0, 2: 1, 3: -1, 4: 0}
	for sec, age := range want {
		if pts[sec].RelAge != age {
			t.Errorf("second %d: age %v, want %v", sec, pts[sec].RelAge, age)
		}
	}
}

// Reports must still work for runs made before this option existed.
func TestReportHandlesOlderAndNewRuns(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) {
		os.MkdirAll(filepath.Join(dir, name), 0o755)
		os.WriteFile(filepath.Join(dir, name, "summary.json"), []byte(body), 0o644)
	}
	write("old-run", `{"config":{"engine":"row","scenario":"baseline","rate_per_s":200,"workers":4},"windows":{},"health_checks":[],"valid":true}`)
	nw, _ := json.Marshal(summary{Config: config{Engine: "log", Scenario: "snapshot", Rate: 200, Workers: 4}, Valid: true,
		SampleMode: modeReducedRelations, SamplerQueries: map[string]queryTiming{qRelations: {Count: 7, P99: 12.5, Max: 30}}})
	write("new-run", string(nw))
	if err := cmdReport([]string{"-dir", dir}); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(filepath.Join(dir, "REPORT.md"))
	lines := strings.Split(string(b), "\n")
	var oldRow, newRow string
	for _, l := range lines {
		if strings.HasPrefix(l, "| old-run") {
			oldRow = l
		}
		if strings.HasPrefix(l, "| new-run") {
			newRow = l
		}
	}
	if !strings.HasSuffix(oldRow, "| n/a (older run) | - | - | - |") {
		t.Errorf("old run row: %s", oldRow)
	}
	if !strings.HasSuffix(newRow, "| reduced-relations | 7 | 12.50 ms | 30.00 ms |") {
		t.Errorf("new run row: %s", newRow)
	}
	// Same number of cells in the header, separator and rows.
	cells := func(l string) int { return strings.Count(l, "|") }
	var header string
	for _, l := range lines {
		if strings.HasPrefix(l, "| run |") {
			header = l
		}
	}
	if cells(header) != cells(oldRow) || cells(header) != cells(newRow) {
		t.Errorf("column counts differ: header %d old %d new %d", cells(header), cells(oldRow), cells(newRow))
	}
}

// Against a real database (set TEST_DATABASE_URL, a database with pg_stat_statements):
// the mode must change only how often the relation query runs.
func TestTakeSampleQueryCountsPerMode(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}
	ctx := context.Background()
	conn, err := db.ConnectDSN(ctx, dsn, "jq-bench-sampler-test", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	for mode, wantRel := range map[string]int{modeStandard: 12, modeReducedRelations: 3} {
		rc, tm := newRelCache(mode), &queryTimings{}
		var pb, pt uint64
		zero := func() int64 { return 0 }
		var fresh int
		for i := 0; i < 12; i++ {
			s, err := takeSample(ctx, conn, "row", rc, tm, &pb, &pt, zero, zero)
			if err != nil {
				t.Fatal(err)
			}
			if s.RelFresh {
				fresh++
			}
			if s.RelAge < 0 {
				t.Fatalf("%s sample %d has no relation values", mode, i)
			}
		}
		sum := tm.summary()
		if sum[qStatements].Count != 12 || sum[qHorizon].Count != 12 || sum[qRelations].Count != wantRel || fresh != wantRel {
			t.Errorf("%s: statements=%d horizon=%d relations=%d fresh=%d, want 12/12/%d/%d", mode,
				sum[qStatements].Count, sum[qHorizon].Count, sum[qRelations].Count, fresh, wantRel, wantRel)
		}
	}
}
