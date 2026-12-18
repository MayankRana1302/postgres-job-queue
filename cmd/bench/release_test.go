package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDrainRequiresZeroRemaining(t *testing.T) {
	c := config{Rate: 200, Warmup: time.Second, Baseline: 10 * time.Second, Condition: 10 * time.Second, Recovery: 10 * time.Second}
	for _, left := range []int64{-1, 0, 1, 999} {
		s := summarise(c, &collector{}, nil, "", left)
		requireCheck(t, s, "queue drained after the run", left == 0)
	}
}

func TestIdleControlRequiresPresentHolder(t *testing.T) {
	c := config{Rate: 200, Scenario: "idle-rc", Warmup: time.Second, Baseline: 10 * time.Second, Condition: 10 * time.Second, Recovery: 10 * time.Second}
	for _, tc := range []struct {
		samples []sample
		note    string
		want    bool
	}{
		{nil, "", false},
		{[]sample{{At: 17 * time.Second}}, "scenario=idle-rc", false},
		{[]sample{{At: 17 * time.Second, HolderPresent: true}}, "holder error: lost connection", false},
		{[]sample{{At: 17 * time.Second, HolderPresent: true}}, "scenario=idle-rc", true},
	} {
		s := summarise(c, &collector{}, tc.samples, tc.note, 0)
		requireCheck(t, s, "condition holder present in sampled window", tc.want)
	}
}

func TestFailedSamplerQueryIsCounted(t *testing.T) {
	var q queryTimings
	q.add(time.Second, qRelations, 5*time.Millisecond)
	q.addResult(2*time.Second, qRelations, 25*time.Millisecond, errors.New("query failed"))
	if got := q.summary()[qRelations]; got.Count != 2 || got.Failed != 1 || got.Max != 25 {
		t.Fatalf("unexpected summary: %+v", got)
	}
}

func TestReportRejectsCorruptSummary(t *testing.T) {
	dir := t.TempDir()
	run := filepath.Join(dir, "broken")
	if err := os.Mkdir(run, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(run, "summary.json"), []byte("{"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := cmdReport([]string{"-dir", dir}); err == nil {
		t.Fatal("report accepted invalid JSON")
	}
}

func requireCheck(t *testing.T, s summary, name string, want bool) {
	t.Helper()
	for _, ch := range s.Checks {
		if ch.Name == name {
			if ch.Pass != want {
				t.Errorf("%s: %+v, want %v", name, ch, want)
			}
			return
		}
	}
	t.Fatalf("missing health check %q", name)
}
