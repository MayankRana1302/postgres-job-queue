package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"postgres-job-queue/internal/clock"
	"postgres-job-queue/internal/queue"
)

// Outcomes of one enqueue attempt.
//
//	ok                   the database confirmed the commit.
//	failed               the database (or the driver, before sending anything) reported an
//	                     error: the job was definitely NOT enqueued.
//	ambiguous_cancelled  the call was cancelled, or ambiguous_timeout it ran out of time, or
//	ambiguous_connection the connection broke: the client does not know whether the
//	                     commit happened. The job may or may not exist.
//
// Ambiguous attempts are never counted as failures or as successes. They are
// resolved at the end of the run against the database's own counts (reconcile).
const (
	outOK        = "ok"
	outFailed    = "failed"
	outCancelled = "ambiguous_cancelled"
	outTimeout   = "ambiguous_timeout"
	outConn      = "ambiguous_connection"
)

func isAmbiguous(outcome string) bool { return strings.HasPrefix(outcome, "ambiguous_") }

// classifyEnqueue decides what an error from Store.Enqueue means.
func classifyEnqueue(err error) string {
	var pe *pgconn.PgError
	switch {
	case err == nil:
		return outOK
	case errors.As(err, &pe):
		return outFailed // the server answered with an error: nothing was committed
	case errors.Is(err, context.DeadlineExceeded):
		return outTimeout
	case errors.Is(err, context.Canceled):
		return outCancelled
	case pgconn.SafeToRetry(err):
		return outFailed // the request was never sent
	}
	return outConn
}

// producerSpec describes one producer's schedule.
type producerSpec struct {
	ID, Producers, Rate int
	T0, Total, Grace    time.Duration
}

// runProducer is the open-loop producer loop. Scheduling stops when `sched` is
// cancelled or the schedule reaches T0+Total. An enqueue already in flight is
// NOT cancelled with `sched`: it runs on a context derived from `base`, and only
// after scheduling has stopped is it given Grace more time before being cancelled
// (then recorded as ambiguous). Before that point there is no extra timeout, so
// behaviour during the measured run is unchanged.
func runProducer(sched, base context.Context, sp producerSpec, enqueue func(context.Context) error, afterError func(), col *collector, ok *atomic.Int64) {
	ectx, cancelE := context.WithCancel(base)
	defer cancelE()
	stop := context.AfterFunc(sched, func() { time.AfterFunc(sp.Grace, cancelE) })
	defer stop()

	interval := time.Duration(float64(time.Second) * float64(sp.Producers) / float64(sp.Rate))
	next := sp.T0 + interval*time.Duration(sp.ID)/time.Duration(sp.Producers)
	for sched.Err() == nil && next < sp.T0+sp.Total {
		sleepUntil(sched, next)
		if sched.Err() != nil {
			return
		}
		start := clock.Now()
		err := enqueue(ectx)
		end := clock.Now()
		rec := enqRec{at: start, delay: start - next, lat: end - start, producer: sp.ID, intended: next, outcome: classifyEnqueue(err)}
		rec.ok = rec.outcome == outOK
		if err != nil {
			rec.errText = oneLine(err.Error(), 300)
		}
		col.addEnq(rec)
		if rec.ok {
			ok.Add(1)
		} else if sched.Err() == nil && afterError != nil {
			afterError()
		}
		next += interval
	}
}

func oneLine(s string, max int) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) > max {
		s = s[:max]
	}
	return s
}

// enqueueAccounting is the end-of-run reconciliation of every enqueue with the
// database's own view. Counts cover the whole run (all phases).
type enqueueAccounting struct {
	Attempted int `json:"attempted"`
	Confirmed int `json:"confirmed_ok"`
	Failed    int `json:"failed"`
	Ambiguous int `json:"ambiguous"`
	// From the workers and the database at the end of the run.
	Finished  int `json:"finished_ok"`
	Remaining int `json:"remaining_ready_delayed_running"`
	Dead      int `json:"dead_lettered"`
	// Jobs that exist beyond the confirmed ones: finished + remaining + dead - confirmed.
	// They can only be ambiguous enqueues that did commit.
	AmbiguousCommitted int    `json:"ambiguous_committed"`
	Reconciled         bool   `json:"reconciled"`
	Note               string `json:"note"`
}

// countOutcomes tallies the enqueue records.
func countOutcomes(col *collector) enqueueAccounting {
	var a enqueueAccounting
	col.mu.Lock()
	defer col.mu.Unlock()
	for _, r := range col.enq {
		a.Attempted++
		switch {
		case r.outcome == outOK:
			a.Confirmed++
		case isAmbiguous(r.outcome):
			a.Ambiguous++
		default:
			a.Failed++
		}
	}
	return a
}

// reconcile fills in the database side. Every job that exists must be one the
// producers confirmed, or an ambiguous enqueue that committed:
//
//	0 <= finished + remaining + dead - confirmed <= ambiguous
//
// Anything outside that range means jobs appeared from nowhere or vanished.
func reconcile(a enqueueAccounting, finished, remaining, dead int) enqueueAccounting {
	a.Finished, a.Remaining, a.Dead = finished, remaining, dead
	extra := finished + remaining + dead - a.Confirmed
	a.AmbiguousCommitted = extra
	a.Reconciled = extra >= 0 && extra <= a.Ambiguous
	switch {
	case a.Reconciled && a.Ambiguous == 0:
		a.Note = "every confirmed enqueue is accounted for"
	case a.Reconciled:
		a.Note = fmt.Sprintf("%d of %d ambiguous enqueues had committed", extra, a.Ambiguous)
	case extra < 0:
		a.Note = fmt.Sprintf("%d confirmed jobs are missing (finished %d + remaining %d + dead %d < confirmed %d)", -extra, finished, remaining, dead, a.Confirmed)
	default:
		a.Note = fmt.Sprintf("%d more jobs exist than were confirmed, but only %d enqueues were ambiguous", extra, a.Ambiguous)
	}
	return a
}

// finalCounts reads the database's remaining and dead-letter counts.
func finalCounts(ctx context.Context, st queue.Store) (remaining, dead int, err error) {
	c, err := st.Counts(ctx)
	return int(c.Ready + c.Delayed + c.Running), int(c.Dead), err
}

// addAccountingChecks adds the two checks that depend on the end-of-run
// reconciliation and recomputes validity. The older checks and thresholds are
// untouched; an ambiguous or unreconciled run is never reported as valid.
func addAccountingChecks(s *summary) {
	a := s.Accounting
	s.Checks = append(s.Checks,
		check{"no ambiguous enqueue outcomes (whole run)", a.Ambiguous == 0, fmt.Sprintf("%d ambiguous, %d of them committed", a.Ambiguous, max(a.AmbiguousCommitted, 0))},
		check{"enqueue, completion and remaining counts reconcile", a.Reconciled, a.Note},
	)
	s.Valid = true
	for _, ch := range s.Checks {
		if !ch.Pass {
			s.Valid = false
		}
	}
}

var enqueueHeader = []string{"t_us", "sched_delay_us", "latency_us", "ok", "producer", "intended_us", "outcome", "error"}

// enqueueRow is one enqueue.csv line. The first four columns are unchanged, so
// existing readers keep working; the new ones are appended.
func enqueueRow(r enqRec) []string {
	outcome := r.outcome
	if outcome == "" {
		outcome = outOK
		if !r.ok {
			outcome = outFailed
		}
	}
	return []string{us(r.at), us(r.delay), us(r.lat), strconv.FormatBool(r.ok),
		strconv.Itoa(r.producer), us(r.intended), outcome, r.errText}
}
