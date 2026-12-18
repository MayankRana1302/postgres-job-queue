package main

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"postgres-job-queue/internal/stats"
)

type dist struct {
	N   int     `json:"n"`
	P50 float64 `json:"p50_ms"`
	P95 float64 `json:"p95_ms"`
	P99 float64 `json:"p99_ms"`
}

type bufs struct {
	Calls         int64   `json:"calls"`
	HitPerCall    float64 `json:"hit_per_call"`
	ReadPerCall   float64 `json:"read_per_call"`
	ExecMsPerCall float64 `json:"exec_ms_per_call"`
}

// window is the set of measurements for one time range of the run.
type window struct {
	Name          string          `json:"name"`
	FromS         float64         `json:"from_s"`
	ToS           float64         `json:"to_s"`
	EnqOK         int             `json:"enqueue_ok"`
	EnqFailed     int             `json:"enqueue_failed"`    // definite failures only
	EnqAmbiguous  int             `json:"enqueue_ambiguous"` // cancelled, timed out or connection lost: outcome unknown
	EnqPerS       float64         `json:"enqueue_per_s"`
	Enqueue       dist            `json:"enqueue_latency"`
	SchedDelayP99 float64         `json:"sched_delay_p99_ms"`
	ClaimGot      dist            `json:"claim_latency_got_job"`
	ClaimAllP99   float64         `json:"claim_latency_all_p99_ms"`
	EmptyFraction float64         `json:"claim_empty_fraction"`
	Complete      dist            `json:"complete_latency"`
	Wait          dist            `json:"queue_wait_due_to_claim"`
	DonePerS      float64         `json:"done_per_s"`
	Buffers       map[string]bufs `json:"buffers_by_statement"`
	HitPerJob     float64         `json:"buffer_hits_per_finished_job"`
	ReadPerJob    float64         `json:"buffer_reads_per_finished_job"`
	CPUAvg        float64         `json:"cpu_busy_avg"`
	DeadTupEnd    int64           `json:"dead_tuples_end"`
	SizeMBEnd     float64         `json:"relations_size_mb_end"`
	HorizonMax    int64           `json:"horizon_age_max"`
}

type check struct {
	Name string `json:"name"`
	Pass bool   `json:"pass"`
	Note string `json:"note"`
}

type summary struct {
	Config         config                 `json:"config"`
	Windows        map[string]window      `json:"windows"`
	HolderNote     string                 `json:"holder_note"`
	LeftInQueue    int64                  `json:"left_in_queue_at_end"`
	Checks         []check                `json:"health_checks"`
	Accounting     enqueueAccounting      `json:"enqueue_accounting"`
	Valid          bool                   `json:"valid"`
	Ratios         map[string]float64     `json:"ratios_condition_late_vs_baseline"`
	SampleMode     string                 `json:"sample_mode"`
	SamplerQueries map[string]queryTiming `json:"sampler_query_timing"`
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func distOf(v []time.Duration) dist {
	if len(v) == 0 {
		return dist{}
	}
	return dist{N: len(v), P50: ms(stats.Percentile(v, 50)), P95: ms(stats.Percentile(v, 95)), P99: ms(stats.Percentile(v, 99))}
}

func within(t time.Duration, from, to time.Duration) bool { return t >= from && t < to }

// measure computes one window over [from, to).
func measure(name string, c config, col *collector, samples []sample, from, to time.Duration) window {
	w := window{Name: name, FromS: from.Seconds(), ToS: to.Seconds(), Buffers: map[string]bufs{}}
	secs := (to - from).Seconds()
	var enq, sched, claimGot, claimAll, comp, wait []time.Duration
	for _, r := range col.enq {
		if !within(r.at, from, to) {
			continue
		}
		sched = append(sched, r.delay)
		if r.ok {
			w.EnqOK++
			enq = append(enq, r.lat)
		} else if isAmbiguous(r.outcome) {
			w.EnqAmbiguous++
		} else {
			w.EnqFailed++
		}
	}
	empty := 0
	for _, r := range col.claims {
		if !within(r.at, from, to) {
			continue
		}
		claimAll = append(claimAll, r.dur)
		if r.got {
			claimGot = append(claimGot, r.dur)
		} else {
			empty++
		}
	}
	done := 0
	for _, r := range col.jobs {
		if !within(r.at, from, to) || r.outcome != "ok" {
			continue
		}
		done++
		comp = append(comp, r.complete)
		wait = append(wait, r.waited)
	}
	w.EnqPerS = float64(w.EnqOK) / secs
	w.Enqueue = distOf(enq)
	w.SchedDelayP99 = ms(stats.Percentile(sched, 99))
	w.ClaimGot = distOf(claimGot)
	w.ClaimAllP99 = ms(stats.Percentile(claimAll, 99))
	if len(claimAll) > 0 {
		w.EmptyFraction = float64(empty) / float64(len(claimAll))
	}
	w.Complete = distOf(comp)
	w.Wait = distOf(wait)
	w.DonePerS = float64(done) / secs

	// Buffers: difference between the first sample at/after `from` and the
	// last sample at/before `to` (the sampler runs once a second).
	var first, last *sample
	var cpuSum float64
	cpuN := 0
	for i := range samples {
		s := &samples[i]
		if s.At >= from && first == nil {
			first = s
		}
		if s.At <= to {
			last = s
		}
		if within(s.At, from, to) {
			if s.CPUBusy >= 0 {
				cpuSum += s.CPUBusy
				cpuN++
			}
			w.HorizonMax = max(w.HorizonMax, s.HorizonAge)
		}
	}
	if cpuN > 0 {
		w.CPUAvg = cpuSum / float64(cpuN)
	}
	if first != nil && last != nil && last.At > first.At {
		var hit, read int64
		for tag, b := range last.Tags {
			a := first.Tags[tag]
			d := bufs{Calls: b.Calls - a.Calls}
			dh, dr := b.Hit-a.Hit, b.Read-a.Read
			if d.Calls > 0 {
				d.HitPerCall = float64(dh) / float64(d.Calls)
				d.ReadPerCall = float64(dr) / float64(d.Calls)
				d.ExecMsPerCall = (b.ExecMs - a.ExecMs) / float64(d.Calls)
			}
			w.Buffers[tag] = d
			hit += dh
			read += dr
		}
		if fin := last.Finished - first.Finished; fin > 0 {
			w.HitPerJob = float64(hit) / float64(fin)
			w.ReadPerJob = float64(read) / float64(fin)
		}
		w.DeadTupEnd = last.DeadTup
		w.SizeMBEnd = float64(last.SizeBytes) / (1 << 20)
	}
	return w
}

func summarise(c config, col *collector, samples []sample, holderNote string, left int64) summary {
	tBase := c.Warmup
	tCond := tBase + c.Baseline
	tRec := tCond + c.Condition
	end := tRec + c.Recovery
	third := func(a, b time.Duration) time.Duration { return a + (b-a)*2/3 }
	s := summary{Config: c, HolderNote: holderNote, LeftInQueue: left, Windows: map[string]window{}}
	for _, w := range []window{
		measure("baseline", c, col, samples, tBase, tCond),
		measure("condition", c, col, samples, tCond, tRec),
		measure("condition_late", c, col, samples, third(tCond, tRec), tRec),
		measure("recovery", c, col, samples, tRec, end),
		measure("recovery_late", c, col, samples, third(tRec, end), end),
		measure("measured_run", c, col, samples, tBase, end),
	} {
		s.Windows[w.Name] = w
	}
	base, late, run := s.Windows["baseline"], s.Windows["condition_late"], s.Windows["measured_run"]
	ratio := func(a, b float64) float64 {
		if b == 0 {
			return math.NaN()
		}
		return a / b
	}
	s.Ratios = map[string]float64{
		"claim_p99":                           ratio(late.ClaimGot.P99, base.ClaimGot.P99),
		"claim_hit_per_call":                  ratio(late.Buffers["jq:claim"].HitPerCall, base.Buffers["jq:claim"].HitPerCall),
		"hit_per_finished_job":                ratio(late.HitPerJob, base.HitPerJob),
		"done_per_s":                          ratio(late.DonePerS, base.DonePerS),
		"recovery_late_claim_p99_vs_baseline": ratio(s.Windows["recovery_late"].ClaimGot.P99, base.ClaimGot.P99),
	}
	for k, v := range s.Ratios {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			s.Ratios[k] = 0
		}
	}
	add := func(name string, pass bool, note string) { s.Checks = append(s.Checks, check{name, pass, note}) }
	add("scheduler delay p99 < 20 ms", run.SchedDelayP99 < 20, fmt.Sprintf("%.2f ms", run.SchedDelayP99))
	want := float64(c.Rate) * (end - tBase).Seconds()
	arr := float64(run.EnqOK) / want
	add("achieved >= 99% of target arrival rate", arr >= 0.99, fmt.Sprintf("%.1f%% (%d of %.0f)", arr*100, run.EnqOK, want))
	add("no enqueue failures", run.EnqFailed == 0, fmt.Sprintf("%d failed", run.EnqFailed))
	if base.CPUAvg > 0 {
		add("baseline machine CPU < 70%", base.CPUAvg < 0.70, fmt.Sprintf("%.0f%%", base.CPUAvg*100))
	} else {
		add("baseline machine CPU < 70%", false, "CPU not measured on this OS")
	}
	add("queue drained after the run", left == 0, fmt.Sprintf("%d jobs left", left))
	// Guard against the attribution silently finding nothing (a claim statement
	// that was run but is reported as 0 calls would make every buffer metric 0).
	if n := len(samples); n > 0 {
		var missing []string
		for _, t := range []string{tagEnqueue, tagClaim, tagComplete} {
			if samples[n-1].Tags[t].Calls == 0 {
				missing = append(missing, t)
			}
		}
		add("pg_stat_statements attributed enqueue, claim and complete statements", len(missing) == 0, fmt.Sprintf("missing: %v", missing))
	} else {
		add("pg_stat_statements attributed enqueue, claim and complete statements", false, "no samples")
	}
	var condN, condX, condPresent int
	var hmax int64
	for _, sm := range samples {
		if within(sm.At, tCond+5*time.Second, tRec) {
			condN++
			if sm.HolderPresent {
				condPresent++
			}
			if sm.HolderXmin {
				condX++
			}
			hmax = max(hmax, sm.HorizonAge)
		}
	}
	frac := 0.0
	if condN > 0 {
		frac = float64(condX) / float64(condN)
	}
	if c.Scenario != "baseline" {
		add("condition holder present in sampled window", condN > 0 && condPresent == condN && !strings.HasPrefix(holderNote, "holder error:") && holderNote != "", fmt.Sprintf("%d of %d samples", condPresent, condN))
	}
	switch c.Scenario {
	case "snapshot":
		add("snapshot holder really held an xmin", frac >= 0.95 && hmax > 0, fmt.Sprintf("xmin set in %.0f%% of samples, oldest xmin age %d xids", frac*100, hmax))
	case "idle-rc":
		add("idle READ COMMITTED holder held no xmin", condN > 0 && frac <= 0.05, fmt.Sprintf("xmin set in %.0f%% of samples", frac*100))
	}
	s.Valid = true
	for _, ch := range s.Checks {
		if !ch.Pass {
			s.Valid = false
		}
	}
	return s
}

func printSummary(s summary) {
	f := func(w window) string {
		return fmt.Sprintf("claim p50/p95/p99 %.2f/%.2f/%.2f ms | enqueue p99 %.2f ms | complete p99 %.2f ms | done %.0f/s | claim hits/call %.1f reads/call %.2f | CPU %.0f%%",
			w.ClaimGot.P50, w.ClaimGot.P95, w.ClaimGot.P99, w.Enqueue.P99, w.Complete.P99, w.DonePerS,
			w.Buffers["jq:claim"].HitPerCall, w.Buffers["jq:claim"].ReadPerCall, w.CPUAvg*100)
	}
	fmt.Printf("\n== %s / %s ==\n", s.Config.Engine, s.Config.Scenario)
	for _, n := range []string{"baseline", "condition_late", "recovery_late"} {
		fmt.Printf("%-15s %s\n", n, f(s.Windows[n]))
	}
	a := s.Accounting
	fmt.Printf("enqueue accounting: attempted %d = confirmed %d + failed %d + ambiguous %d | finished %d + remaining %d + dead %d | ambiguous committed %d | reconciled %v (%s)\n",
		a.Attempted, a.Confirmed, a.Failed, a.Ambiguous, a.Finished, a.Remaining, a.Dead, a.AmbiguousCommitted, a.Reconciled, a.Note)
	fmt.Printf("holder: %s\n", s.HolderNote)
	fmt.Printf("sampler mode: %s\n", s.SampleMode)
	for _, name := range sortedKeys(s.SamplerQueries) {
		q := s.SamplerQueries[name]
		fmt.Printf("  sampler query %-18s n=%d failed=%d  p50 %.2f  p95 %.2f  p99 %.2f  max %.2f ms\n", name, q.Count, q.Failed, q.P50, q.P95, q.P99, q.Max)
	}
	for _, ch := range s.Checks {
		st := "ok  "
		if !ch.Pass {
			st = "FAIL"
		}
		fmt.Printf("  [%s] %s: %s\n", st, ch.Name, ch.Note)
	}
	fmt.Printf("run valid: %v\n", s.Valid)
}

func sortedKeys[V any](m map[string]V) []string {
	k := make([]string, 0, len(m))
	for key := range m {
		k = append(k, key)
	}
	slices.Sort(k)
	return k
}
