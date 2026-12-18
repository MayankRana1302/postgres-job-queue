package main

import (
	"encoding/csv"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"time"

	"postgres-job-queue/internal/stats"
)

type point struct {
	T                   int
	Enq, Done           int
	ClaimP50, ClaimP99  float64
	CompleteP99         float64
	WaitP99             float64
	ClaimHit, ClaimRead float64
	Dead                int64
	SizeMB              float64
	Horizon             int64
	CPU                 float64
	RelAge              float64 // seconds since Dead/SizeMB were measured; 0 = fresh; -1 = no sample or never measured
}

func series(c config, col *collector, samples []sample) []point {
	end := int((c.Warmup + c.Baseline + c.Condition + c.Recovery).Seconds())
	pts := make([]point, end+1)
	claims := make([][]time.Duration, end+1)
	comps := make([][]time.Duration, end+1)
	waits := make([][]time.Duration, end+1)
	in := func(d time.Duration) (int, bool) { s := int(d.Seconds()); return s, d >= 0 && s <= end }
	for i := range pts {
		pts[i].T = i
		pts[i].CPU = -1
		pts[i].RelAge = -1
	}
	for _, r := range col.enq {
		if s, ok := in(r.at); ok && r.ok {
			pts[s].Enq++
		}
	}
	for _, r := range col.claims {
		if s, ok := in(r.at); ok && r.got {
			claims[s] = append(claims[s], r.dur)
		}
	}
	for _, r := range col.jobs {
		if s, ok := in(r.at); ok && r.outcome == "ok" {
			pts[s].Done++
			comps[s] = append(comps[s], r.complete)
			waits[s] = append(waits[s], r.waited)
		}
	}
	for i := range pts {
		pts[i].ClaimP50 = ms(stats.Percentile(claims[i], 50))
		pts[i].ClaimP99 = ms(stats.Percentile(claims[i], 99))
		pts[i].CompleteP99 = ms(stats.Percentile(comps[i], 99))
		pts[i].WaitP99 = ms(stats.Percentile(waits[i], 99))
	}
	for i := 1; i < len(samples); i++ {
		s, p := samples[i], samples[i-1]
		t, ok := in(s.At)
		if !ok {
			continue
		}
		cl, pc := s.Tags["jq:claim"], p.Tags["jq:claim"]
		if d := cl.Calls - pc.Calls; d > 0 {
			pts[t].ClaimHit = float64(cl.Hit-pc.Hit) / float64(d)
			pts[t].ClaimRead = float64(cl.Read-pc.Read) / float64(d)
		}
		pts[t].Dead, pts[t].SizeMB, pts[t].Horizon, pts[t].CPU = s.DeadTup, float64(s.SizeBytes)/(1<<20), s.HorizonAge, s.CPUBusy
		pts[t].RelAge = s.RelAge
	}
	return pts
}

func writeTimeseries(path string, c config, col *collector, samples []sample) (err error) {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	w := csv.NewWriter(f)
	w.Write([]string{"t_s", "enqueued", "finished", "claim_p50_ms", "claim_p99_ms", "complete_p99_ms", "wait_p99_ms", "claim_hits_per_call", "claim_reads_per_call", "dead_tuples", "size_mb", "horizon_age", "cpu_busy", "rel_age_s"})
	for _, p := range series(c, col, samples) {
		w.Write([]string{fmt.Sprint(p.T), fmt.Sprint(p.Enq), fmt.Sprint(p.Done), fmt.Sprintf("%.3f", p.ClaimP50), fmt.Sprintf("%.3f", p.ClaimP99),
			fmt.Sprintf("%.3f", p.CompleteP99), fmt.Sprintf("%.3f", p.WaitP99), fmt.Sprintf("%.2f", p.ClaimHit), fmt.Sprintf("%.3f", p.ClaimRead),
			fmt.Sprint(p.Dead), fmt.Sprintf("%.2f", p.SizeMB), fmt.Sprint(p.Horizon), fmt.Sprintf("%.3f", p.CPU), fmt.Sprintf("%.3f", p.RelAge)})
	}
	w.Flush()
	return w.Error()
}

type line struct {
	name, color string
	v           []float64
}

// writeChart draws timeseries.csv as a self-contained SVG: no libraries.
func writeChart(path string, c config, col *collector, samples []sample) error {
	pts := series(c, col, samples)
	get := func(f func(point) float64) []float64 {
		v := make([]float64, len(pts))
		for i, p := range pts {
			v[i] = f(p)
		}
		return v
	}
	panels := []struct {
		title string
		log   bool
		lines []line
	}{
		{"Claim latency, ms (per-second p50 and p99, jobs actually claimed; log scale)", true, []line{
			{"p50", "#2a7fbf", get(func(p point) float64 { return p.ClaimP50 })},
			{"p99", "#c0392b", get(func(p point) float64 { return p.ClaimP99 })}}},
		{"Shared-buffer hits per claim call (read per call is in the CSV)", false, []line{
			{"hits/call", "#6a4c93", get(func(p point) float64 { return p.ClaimHit })}}},
		{"Jobs per second: enqueued vs finished", false, []line{
			{"enqueued", "#2a7fbf", get(func(p point) float64 { return float64(p.Enq) })},
			{"finished", "#27a05a", get(func(p point) float64 { return float64(p.Done) })}}},
		{deadTitle(c), false, []line{
			{"dead tuples", "#b9770e", get(func(p point) float64 { return float64(p.Dead) })}}},
	}
	const W, H, L, R, T, B, gap = 960, 190, 70, 20, 28, 24, 20
	total := len(panels)*(H+gap) + 30
	var sb strings.Builder
	fmt.Fprintf(&sb, `<svg xmlns="http://www.w3.org/2000/svg" width="%d" height="%d" font-family="sans-serif" font-size="11">`, W, total)
	fmt.Fprintf(&sb, `<rect width="100%%" height="100%%" fill="#fff"/><text x="10" y="16" font-size="13" font-weight="bold">%s / %s - %d jobs/s, %d workers</text>`, c.Engine, c.Scenario, c.Rate, c.Workers)
	end := float64(len(pts) - 1)
	x := func(t float64) float64 { return L + t/end*(W-L-R) }
	phases := []struct {
		from, to   time.Duration
		name, fill string
	}{
		{0, c.Warmup, "warm-up", "#eee"},
		{c.Warmup, c.Warmup + c.Baseline, "baseline", "#e8f4ea"},
		{c.Warmup + c.Baseline, c.Warmup + c.Baseline + c.Condition, "condition", "#fdecea"},
		{c.Warmup + c.Baseline + c.Condition, c.Warmup + c.Baseline + c.Condition + c.Recovery, "recovery", "#e8f0fa"},
	}
	for i, p := range panels {
		y0 := 30 + i*(H+gap)
		top, bot := float64(y0+T), float64(y0+H-B)
		fmt.Fprintf(&sb, `<text x="%d" y="%d" font-weight="bold">%s</text>`, L, y0+14, p.title)
		for _, ph := range phases {
			fmt.Fprintf(&sb, `<rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" fill="%s"/>`, x(ph.from.Seconds()), top, x(ph.to.Seconds())-x(ph.from.Seconds()), bot-top, ph.fill)
			if i == 0 {
				fmt.Fprintf(&sb, `<text x="%.1f" y="%.1f" fill="#666">%s</text>`, x(ph.from.Seconds())+3, top-3, ph.name)
			}
		}
		lo, hi := math.Inf(1), math.Inf(-1)
		for _, l := range p.lines {
			for _, v := range l.v {
				if p.log && v <= 0 {
					continue
				}
				lo, hi = math.Min(lo, v), math.Max(hi, v)
			}
		}
		if math.IsInf(lo, 1) {
			lo, hi = 0, 1
		}
		if !p.log {
			lo = 0
		}
		if hi <= lo {
			hi = lo + 1
		}
		scale := func(v float64) float64 {
			if p.log {
				v = math.Max(v, lo)
				return bot - (math.Log10(v)-math.Log10(lo))/(math.Log10(hi)-math.Log10(lo)+1e-9)*(bot-top)
			}
			return bot - (v-lo)/(hi-lo)*(bot-top)
		}
		fmt.Fprintf(&sb, `<text x="%d" y="%.1f" text-anchor="end" fill="#444">%s</text><text x="%d" y="%.1f" text-anchor="end" fill="#444">%s</text>`, L-4, top+8, short(hi), L-4, bot, short(lo))
		for _, l := range p.lines {
			var pb strings.Builder
			for t, v := range l.v {
				if p.log && v <= 0 {
					continue
				}
				fmt.Fprintf(&pb, "%.1f,%.1f ", x(float64(t)), scale(v))
			}
			fmt.Fprintf(&sb, `<polyline fill="none" stroke="%s" stroke-width="1.2" points="%s"/>`, l.color, pb.String())
		}
		for k, l := range p.lines {
			fmt.Fprintf(&sb, `<text x="%d" y="%d" fill="%s">%s</text>`, W-R-70, y0+14+k*12, l.color, l.name)
		}
	}
	fmt.Fprintf(&sb, `<text x="%d" y="%d" fill="#666">time since run start, seconds (0 to %.0f)</text></svg>`, L, total-6, end)
	return os.WriteFile(path, []byte(sb.String()), 0o644)
}

func short(v float64) string {
	switch {
	case v >= 1e6:
		return fmt.Sprintf("%.1fM", v/1e6)
	case v >= 1e3:
		return fmt.Sprintf("%.1fk", v/1e3)
	case v >= 10:
		return fmt.Sprintf("%.0f", v)
	}
	return fmt.Sprintf("%.2g", v)
}

func deadTitle(c config) string {
	t := "Dead tuples (all jq_ tables, from pg_stat_user_tables)"
	if c.SampleMode == modeReducedRelations {
		t += " - measured every 5 s, held between measurements"
	}
	return t
}
