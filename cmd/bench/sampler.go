package main

import (
	"encoding/csv"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"postgres-job-queue/internal/stats"
)

// Sampling modes. This is a DIAGNOSTIC option for measuring how much the
// benchmark's own monitoring costs; "standard" is the default and is the
// behaviour every earlier run used.
const (
	modeStandard         = "standard"          // all three sampler queries, every second
	modeReducedRelations = "reduced-relations" // the relation-size query only every relEvery-th second

	relEvery = 5 // samples between relation-size measurements in reduced mode
)

func validSampleMode(m string) bool { return m == modeStandard || m == modeReducedRelations }

// relCache decides when the (dead tuples, relation size) query runs and keeps
// the last measured values for the samples in between. It never reports a
// retained or missing value as fresh: every sample carries RelFresh and RelAge.
type relCache struct {
	mode     string
	have     bool          // a measurement has succeeded at least once
	at       time.Duration // run time of the sample that took the last measurement
	dead     int64
	size     int64
	since    int  // samples since the last successful measurement (including this one)
	measured bool // the current sample took a fresh measurement
}

func newRelCache(mode string) *relCache { return &relCache{mode: mode} }

// next is called once at the start of every sample. It reports whether this
// sample must run the relation query.
func (r *relCache) next() bool {
	r.since++
	r.measured = false
	return r.mode != modeReducedRelations || !r.have || r.since >= relEvery
}

// record stores a successful measurement taken by the sample that started at `at`.
func (r *relCache) record(at time.Duration, dead, size int64) {
	r.have, r.at, r.dead, r.size = true, at, dead, size
	r.since = 0
	r.measured = true
}

// current returns what to put in the sample: the values, whether they were
// measured by this very sample, and their age in seconds. With no measurement
// ever made it returns (0, 0, false, -1): a missing value is never fresh.
func (r *relCache) current(now time.Duration) (dead, size int64, fresh bool, ageS float64) {
	if !r.have {
		return 0, 0, false, -1
	}
	if r.measured {
		return r.dead, r.size, true, 0
	}
	return r.dead, r.size, false, (now - r.at).Seconds()
}

// ---- per-query timing ----

type timingRec struct {
	at   time.Duration // run time of the sample
	name string
	dur  time.Duration
	err  string
}

// queryTimings records how long each sampler query took, per execution.
type queryTimings struct{ recs []timingRec }

func (q *queryTimings) add(at time.Duration, name string, d time.Duration) {
	q.addResult(at, name, d, nil)
}

func (q *queryTimings) addResult(at time.Duration, name string, d time.Duration, err error) {
	r := timingRec{at: at, name: name, dur: d}
	if err != nil {
		r.err = oneLine(err.Error(), 300)
	}
	q.recs = append(q.recs, r)
}

type queryTiming struct {
	Count  int     `json:"count"`
	Failed int     `json:"failed"`
	P50    float64 `json:"p50_ms"`
	P95    float64 `json:"p95_ms"`
	P99    float64 `json:"p99_ms"`
	Max    float64 `json:"max_ms"`
}

// summary gives count, p50, p95, p99 and max per query name (nearest-rank
// percentiles, the same function the rest of the benchmark uses).
func (q *queryTimings) summary() map[string]queryTiming {
	by := map[string][]time.Duration{}
	failed := map[string]int{}
	for _, r := range q.recs {
		by[r.name] = append(by[r.name], r.dur)
		if r.err != "" {
			failed[r.name]++
		}
	}
	out := map[string]queryTiming{}
	for name, d := range by {
		out[name] = queryTiming{Count: len(d), Failed: failed[name], P50: ms(stats.Percentile(d, 50)), P95: ms(stats.Percentile(d, 95)),
			P99: ms(stats.Percentile(d, 99)), Max: ms(stats.Percentile(d, 100))}
	}
	return out
}

// Names of the three sampler queries in timings and reports.
const (
	qStatements = "pg_stat_statements"
	qRelations  = "relations"
	qHorizon    = "horizon"
)

// writeQueryTimings saves every individual query duration (raw data).
func writeQueryTimings(path string, q *queryTimings, t0 time.Duration) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := csv.NewWriter(f)
	w.Write([]string{"t_s", "query", "duration_us", "error"})
	for _, r := range q.recs {
		w.Write([]string{fmt.Sprintf("%.3f", (r.at - t0).Seconds()), r.name, strconv.FormatInt(r.dur.Microseconds(), 10), r.err})
	}
	w.Flush()
	return errors.Join(w.Error(), f.Close())
}
