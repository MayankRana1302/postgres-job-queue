package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/jackc/pgx/v5"

	"postgres-job-queue/internal/clock"
	"postgres-job-queue/internal/db"
)

func TestClassifyEnqueue(t *testing.T) {
	wrapped := func(e error) error { return fmt.Errorf("enqueue: %w", e) }
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"nil", nil, outOK},
		{"server error", wrapped(&pgconn.PgError{Code: "23505"}), outFailed},
		{"deadline", wrapped(context.DeadlineExceeded), outTimeout},
		{"cancelled", wrapped(context.Canceled), outCancelled},
		{"connection lost", wrapped(errors.New("unexpected EOF")), outConn},
		{"closed conn", wrapped(errors.New("conn closed")), outConn},
	} {
		if got := classifyEnqueue(tc.err); got != tc.want {
			t.Errorf("%s: got %s want %s", tc.name, got, tc.want)
		}
	}
	if !isAmbiguous(outCancelled) || !isAmbiguous(outTimeout) || !isAmbiguous(outConn) || isAmbiguous(outOK) || isAmbiguous(outFailed) {
		t.Error("isAmbiguous wrong")
	}
}

func TestReconcile(t *testing.T) {
	base := enqueueAccounting{Attempted: 74, Confirmed: 70, Failed: 0, Ambiguous: 4}
	for _, tc := range []struct {
		name                         string
		finished, remaining, dead    int
		wantReconciled               bool
		wantCommitted                int
		confirmed, ambiguous, failed int
	}{
		{"all confirmed, all finished", 70, 0, 0, true, 0, 70, 0, 0},
		{"two ambiguous committed (the -2 case)", 72, 0, 0, true, 2, 70, 2, 0},
		{"none of the ambiguous committed", 70, 0, 0, true, 0, 70, 2, 0},
		{"some still remaining, some dead", 60, 8, 2, true, 0, 70, 0, 0},
		{"lost job", 68, 0, 0, false, -2, 70, 2, 0},
		{"more jobs than could exist", 73, 0, 0, false, 3, 70, 2, 0},
		{"jobs appeared with no ambiguity", 71, 0, 0, false, 1, 70, 0, 0},
	} {
		a := base
		a.Confirmed, a.Ambiguous, a.Failed = tc.confirmed, tc.ambiguous, tc.failed
		got := reconcile(a, tc.finished, tc.remaining, tc.dead)
		if got.Reconciled != tc.wantReconciled || got.AmbiguousCommitted != tc.wantCommitted {
			t.Errorf("%s: reconciled=%v committed=%d, want %v %d (%s)", tc.name, got.Reconciled, got.AmbiguousCommitted, tc.wantReconciled, tc.wantCommitted, got.Note)
		}
		if got.Note == "" {
			t.Errorf("%s: no note", tc.name)
		}
	}
}

// An unreconciled or ambiguous run must never be valid.
func TestAccountingChecksInvalidate(t *testing.T) {
	s := summary{Valid: true}
	s.Accounting = reconcile(enqueueAccounting{Confirmed: 70, Ambiguous: 2}, 72, 0, 0)
	addAccountingChecks(&s)
	if s.Valid {
		t.Fatal("run with ambiguous enqueues was reported valid")
	}
	var amb, rec *check
	for i := range s.Checks {
		switch {
		case strings.HasPrefix(s.Checks[i].Name, "no ambiguous"):
			amb = &s.Checks[i]
		case strings.HasPrefix(s.Checks[i].Name, "enqueue, completion"):
			rec = &s.Checks[i]
		}
	}
	if amb == nil || amb.Pass || rec == nil || !rec.Pass {
		t.Fatalf("checks: %+v", s.Checks)
	}
	clean := summary{Valid: true, Accounting: reconcile(enqueueAccounting{Confirmed: 70}, 70, 0, 0)}
	addAccountingChecks(&clean)
	if !clean.Valid {
		t.Fatalf("clean run invalid: %+v", clean.Checks)
	}
}

func spec(grace time.Duration) producerSpec {
	return producerSpec{ID: 1, Producers: 2, Rate: 100, T0: clock.Now(), Total: time.Hour, Grace: grace}
}

// The bug: an enqueue in flight at the deadline was cancelled with the run and
// recorded as a failure. Now it finishes and is recorded ok, and nothing new starts.
func TestProducerInFlightEnqueueFinishesAfterScheduleStops(t *testing.T) {
	sched, stopSched := context.WithCancel(context.Background())
	var col collector
	var ok atomic.Int64
	var calls atomic.Int64
	started := make(chan struct{})
	release := make(chan struct{})
	enqueue := func(ctx context.Context) error {
		if calls.Add(1) == 1 {
			close(started)
			select {
			case <-release:
				return nil // commit completed despite the schedule having ended
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		runProducer(sched, context.Background(), spec(5*time.Second), enqueue, nil, &col, &ok)
	}()
	<-started
	stopSched() // the benchmark deadline passes while the enqueue is in flight
	time.Sleep(100 * time.Millisecond)
	close(release)
	wg.Wait()
	if len(col.enq) != 1 {
		t.Fatalf("records: %d, want 1 (no arrivals after the deadline)", len(col.enq))
	}
	r := col.enq[0]
	if r.outcome != outOK || !r.ok || ok.Load() != 1 {
		t.Fatalf("in-flight enqueue was not recorded ok: %+v", r)
	}
	if calls.Load() != 1 {
		t.Fatalf("enqueue called %d times after the deadline", calls.Load())
	}
	if r.producer != 1 {
		t.Fatalf("producer id %d", r.producer)
	}
}

// An enqueue that outlasts the grace period is cancelled and is ambiguous,
// not a failure.
func TestProducerGraceExceededIsAmbiguousTimeout(t *testing.T) {
	sched, stopSched := context.WithCancel(context.Background())
	var col collector
	var ok atomic.Int64
	started := make(chan struct{})
	enqueue := func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}
	done := make(chan struct{})
	go func() {
		runProducer(sched, context.Background(), spec(150*time.Millisecond), enqueue, nil, &col, &ok)
		close(done)
	}()
	<-started
	t0 := time.Now()
	stopSched()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("producer did not stop after the grace period")
	}
	if d := time.Since(t0); d < 140*time.Millisecond {
		t.Fatalf("enqueue was cancelled after %v, before the grace period", d)
	}
	r := col.enq[0]
	if r.ok || !isAmbiguous(r.outcome) || ok.Load() != 0 {
		t.Fatalf("got %+v", r)
	}
	if r.errText == "" {
		t.Fatal("error text not recorded")
	}
}

// Before the deadline nothing changes: arrivals follow the schedule and the
// intended time is recorded per producer.
func TestProducerRecordsIntendedTimes(t *testing.T) {
	sched, stopSched := context.WithTimeout(context.Background(), 350*time.Millisecond)
	defer stopSched()
	var col collector
	var ok atomic.Int64
	sp := producerSpec{ID: 1, Producers: 2, Rate: 20, T0: clock.Now(), Total: time.Hour, Grace: time.Second}
	runProducer(sched, context.Background(), sp, func(context.Context) error { return nil }, nil, &col, &ok)
	if len(col.enq) < 3 {
		t.Fatalf("only %d arrivals", len(col.enq))
	}
	interval := 100 * time.Millisecond // 2 producers at 20/s
	for i, r := range col.enq {
		want := sp.T0 + interval*time.Duration(sp.ID)/2 + interval*time.Duration(i)
		if r.intended != want {
			t.Fatalf("arrival %d intended %v want %v", i, r.intended, want)
		}
		if r.delay != r.at-r.intended {
			t.Fatalf("delay %v != at-intended", r.delay)
		}
	}
}

func TestProducerDefiniteFailureIsRecorded(t *testing.T) {
	sched, stop := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer stop()
	var col collector
	var ok atomic.Int64
	var reconnects atomic.Int64
	runProducer(sched, context.Background(), producerSpec{ID: 0, Producers: 1, Rate: 50, T0: clock.Now(), Total: time.Hour, Grace: time.Second},
		func(context.Context) error { return &pgconn.PgError{Code: "53300", Message: "too many\nconnections"} },
		func() { reconnects.Add(1) }, &col, &ok)
	if len(col.enq) == 0 || ok.Load() != 0 || reconnects.Load() == 0 {
		t.Fatalf("records %d ok %d reconnects %d", len(col.enq), ok.Load(), reconnects.Load())
	}
	for _, r := range col.enq {
		if r.outcome != outFailed || strings.Contains(r.errText, "\n") || !strings.Contains(r.errText, "too many") {
			t.Fatalf("%+v", r)
		}
	}
}

func TestWriteRawEnqueueColumns(t *testing.T) {
	dir := t.TempDir()
	col := &collector{}
	col.addEnq(enqRec{at: time.Millisecond, delay: 2 * time.Microsecond, lat: 3 * time.Millisecond, ok: true, producer: 1, intended: 500 * time.Microsecond, outcome: outOK})
	col.addEnq(enqRec{at: 2 * time.Millisecond, ok: false, producer: 0, intended: time.Millisecond, outcome: outTimeout, errText: "context deadline exceeded"})
	if err := writeRaw(dir, col, nil); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(dir, "enqueue.csv"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	want := []string{
		"t_us,sched_delay_us,latency_us,ok,producer,intended_us,outcome,error",
		"1000,2,3000,true,1,500,ok,",
		"2000,0,0,false,0,1000,ambiguous_timeout,context deadline exceeded",
	}
	if len(lines) != len(want) {
		t.Fatalf("lines: %q", lines)
	}
	for i := range want {
		if lines[i] != want[i] {
			t.Errorf("line %d: %q want %q", i, lines[i], want[i])
		}
	}
}

func TestCountOutcomes(t *testing.T) {
	col := &collector{}
	for _, o := range []string{outOK, outOK, outFailed, outTimeout, outCancelled, outConn} {
		col.addEnq(enqRec{outcome: o, ok: o == outOK})
	}
	a := countOutcomes(col)
	if a.Attempted != 6 || a.Confirmed != 2 || a.Failed != 1 || a.Ambiguous != 3 {
		t.Fatalf("%+v", a)
	}
	// Window counters keep failed and ambiguous apart.
	col2 := &collector{}
	col2.addEnq(enqRec{at: time.Second, outcome: outFailed})
	col2.addEnq(enqRec{at: time.Second, outcome: outCancelled})
	w := measure("w", config{}, col2, nil, 0, 2*time.Second)
	if w.EnqFailed != 1 || w.EnqAmbiguous != 1 {
		t.Fatalf("failed %d ambiguous %d", w.EnqFailed, w.EnqAmbiguous)
	}
}

// Real driver errors, against a database (set TEST_DATABASE_URL): a statement
// cut off by a deadline or a cancel must classify as ambiguous, and a server
// error as a definite failure.
func TestClassifyRealDriverErrors(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}
	ctx := context.Background()
	conn := func() *pgx.Conn {
		c, err := db.ConnectDSN(ctx, dsn, "jq-bench-test", nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close(ctx) })
		return c
	}
	tctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	_, err := conn().Exec(tctx, "SELECT pg_sleep(2)")
	if got := classifyEnqueue(err); got != outTimeout {
		t.Errorf("deadline: %s (%v)", got, err)
	}
	cctx, cancel2 := context.WithCancel(ctx)
	time.AfterFunc(100*time.Millisecond, cancel2)
	_, err = conn().Exec(cctx, "SELECT pg_sleep(2)")
	if got := classifyEnqueue(err); got != outCancelled {
		t.Errorf("cancel: %s (%v)", got, err)
	}
	_, err = conn().Exec(ctx, "SELECT 1/0")
	if got := classifyEnqueue(err); got != outFailed {
		t.Errorf("server error: %s (%v)", got, err)
	}
}
