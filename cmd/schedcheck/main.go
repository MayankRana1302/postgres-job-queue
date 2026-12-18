// schedcheck explains WHY a benchmark run's scheduler delay was high. It is
// read-only: it reads enqueue.csv and config.json from a run folder and
// changes nothing.
//
//	schedcheck results\row-baseline-20261217-101500
//
// The producer (cmd/bench/main.go, produce) is one goroutine per producer that
// does: sleep until the scheduled time, take a timestamp, run ONE blocking
// enqueue, repeat. So an event can be late for two different reasons:
//
//	wake lag : the goroutine was idle (previous enqueue already finished) but
//	           started later than scheduled. Timer or OS scheduling problem.
//	backlog  : the previous enqueue was still running (or had only just
//	           finished) at the scheduled time. A slow enqueue, i.e. a database
//	           stall, delayed everything behind it.
//
// New CSVs record the producer explicitly. Older CSVs infer it from the schedule:
// t0 + p*interval/P + k*interval.
package main

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"
)

type ev struct {
	start, delay, lat int64 // microseconds
	ok                bool
	prod              int
}

const lateUS = 20_000 // the benchmark's validity threshold, for classifying only

func main() {
	if len(os.Args) != 2 {
		fmt.Println("usage: schedcheck <run folder>")
		os.Exit(2)
	}
	dir := os.Args[1]
	var cfg struct {
		Rate      int    `json:"rate_per_s"`
		Producers int    `json:"producers"`
		Warmup    int64  `json:"warmup_ns"`
		Engine    string `json:"engine"`
		Scenario  string `json:"scenario"`
	}
	raw, err := os.ReadFile(filepath.Join(dir, "config.json"))
	check(err)
	check(json.Unmarshal(raw, &cfg))
	if cfg.Rate <= 0 || cfg.Producers <= 0 {
		check(fmt.Errorf("invalid rate or producer count"))
	}
	evs := load(filepath.Join(dir, "enqueue.csv"), cfg.Rate, cfg.Producers)
	fmt.Printf("run: %s  engine=%s scenario=%s rate=%d/s producers=%d  events=%d\n", filepath.Base(dir), cfg.Engine, cfg.Scenario, cfg.Rate, cfg.Producers, len(evs))
	interval := int64(float64(time.Second/time.Microsecond) * float64(cfg.Producers) / float64(cfg.Rate))

	// Per producer, in schedule order.
	by := make([][]ev, cfg.Producers)
	for _, e := range evs {
		by[e.prod] = append(by[e.prod], e)
	}
	var delays, lats []float64
	warmUS := cfg.Warmup / 1000
	var late, lateWake, lateBacklog, lateInWarm int
	type episode struct {
		prod                 int
		startUS, endUS       int64
		n                    int
		maxDelay, maxLatUS   int64
		origin               string
		originGapUS, prevLat int64
	}
	var eps []episode
	for p, list := range by {
		slices.SortFunc(list, func(a, b ev) int { return int(a.start - b.start) })
		var cur *episode
		for i, e := range list {
			if e.start >= warmUS {
				delays = append(delays, float64(e.delay)/1000)
				lats = append(lats, float64(e.lat)/1000)
			}
			isLate := e.delay > lateUS
			if isLate && e.start < warmUS {
				lateInWarm++
			}
			if !isLate {
				cur = nil
				continue
			}
			var gap, prevLat int64 = -1, 0
			origin := "first event of run"
			if i > 0 {
				prev := list[i-1]
				gap = e.start - (prev.start + prev.lat)
				prevLat = prev.lat
				if gap <= 1000 {
					origin = "backlog (previous enqueue still running / just ended)"
				} else {
					origin = "wake lag (producer was idle, woke late)"
				}
			}
			if e.start >= warmUS {
				late++
				if gap > 1000 {
					lateWake++
				} else if gap >= 0 {
					lateBacklog++
				}
			}
			if cur == nil {
				eps = append(eps, episode{prod: p, startUS: e.start, origin: origin, originGapUS: gap, prevLat: prevLat})
				cur = &eps[len(eps)-1]
			}
			cur.n++
			cur.endUS = e.start
			cur.maxDelay = max(cur.maxDelay, e.delay)
			cur.maxLatUS = max(cur.maxLatUS, e.lat)
		}
	}
	slices.Sort(delays)
	slices.Sort(lats)
	pct := func(v []float64, q float64) float64 {
		if len(v) == 0 {
			return math.NaN()
		}
		return v[min(len(v)-1, int(math.Ceil(q/100*float64(len(v))))-1)]
	}
	fmt.Printf("\nmeasured window (after %.0f s warm-up): %d events\n", float64(warmUS)/1e6, len(delays))
	fmt.Printf("  scheduler delay  p50 %.2f  p95 %.2f  p99 %.2f  max %.2f ms\n", pct(delays, 50), pct(delays, 95), pct(delays, 99), pct(delays, 100))
	fmt.Printf("  enqueue latency  p50 %.2f  p95 %.2f  p99 %.2f  max %.2f ms\n", pct(lats, 50), pct(lats, 95), pct(lats, 99), pct(lats, 100))
	fmt.Printf("  events later than 20 ms: %d (%.2f%%); of those started right after the previous enqueue ended (backlog): %d, after idle time (wake lag): %d\n",
		late, 100*float64(late)/math.Max(1, float64(len(delays))), lateBacklog, lateWake)
	if lateInWarm > 0 {
		fmt.Printf("  (%d late events fell inside the warm-up and are not part of the verdict)\n", lateInWarm)
	}
	fmt.Printf("  schedule interval per producer: %.1f ms. An enqueue slower than that delays the next one.\n", float64(interval)/1000)

	fmt.Println("\nstall episodes (runs of consecutive late events on one producer):")
	if len(eps) == 0 {
		fmt.Println("  none")
	}
	for _, e := range eps {
		fmt.Printf("  t=%7.2fs producer %d: %3d late events over %5.0f ms, max delay %6.1f ms, slowest enqueue in it %6.1f ms; began as: %s",
			float64(e.startUS)/1e6, e.prod, e.n, float64(e.endUS-e.startUS)/1000, float64(e.maxDelay)/1000, float64(e.maxLatUS)/1000, e.origin)
		if e.originGapUS >= 0 {
			fmt.Printf(" [idle gap %.1f ms, previous enqueue took %.1f ms]", float64(e.originGapUS)/1000, float64(e.prevLat)/1000)
		}
		fmt.Println()
	}
	fmt.Println("\nHow to read this:")
	fmt.Println("  many 'backlog' episodes whose slowest enqueue is >> the interval  -> enqueue calls stalled; investigate the database, network and client scheduling.")
	fmt.Println("  many 'wake lag' episodes with fast enqueues                       -> the OS/Go timer or CPU scheduling delayed the generator (power plan, contention).")
	fmt.Println("  episodes only in the first seconds                                -> start-up (connections opening, cold caches), not steady state.")
}

func load(path string, rate, producers int) []ev {
	f, err := os.Open(path)
	check(err)
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	check(err)
	interval := float64(time.Second/time.Microsecond) * float64(producers) / float64(rate)
	if len(rows) == 0 || len(rows[0]) < 4 {
		check(fmt.Errorf("missing enqueue.csv header"))
	}
	producerColumn := slices.Index(rows[0], "producer")
	var out []ev
	for _, r := range rows[1:] {
		t, err := strconv.ParseInt(r[0], 10, 64)
		check(err)
		d, err := strconv.ParseInt(r[1], 10, 64)
		check(err)
		l, err := strconv.ParseInt(r[2], 10, 64)
		check(err)
		ok, err := strconv.ParseBool(r[3])
		check(err)
		intended := float64(t - d) // microseconds since run start
		phase := math.Mod(intended, interval)
		p := int(math.Round(phase/(interval/float64(producers)))) % producers
		if producerColumn >= 0 {
			p, err = strconv.Atoi(r[producerColumn])
			check(err)
		}
		if p < 0 || p >= producers {
			check(fmt.Errorf("invalid producer index %d", p))
		}
		out = append(out, ev{start: t, delay: d, lat: l, ok: ok, prod: p})
	}
	return out
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
