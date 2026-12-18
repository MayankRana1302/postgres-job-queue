// Package conformance holds behavioural checks that every queue engine must
// pass. The same checks run from `go test` and from `jq verify`, so there is
// one definition of "the queue works".
package conformance

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"postgres-job-queue/internal/db"
	"postgres-job-queue/internal/migrate"
	"postgres-job-queue/internal/queue"
)

// Env says where and what to test.
type Env struct {
	DSN    string
	Engine string
	Only   string // run only checks whose name contains this text
}

// Result is the outcome of one check.
type Result struct {
	Name   string
	Detail string // measurements or notes
	Err    error
	Took   time.Duration
}

type check struct {
	name string
	fn   func(ctx context.Context, r *rig) (string, error)
}

// Run executes all checks for env.Engine and returns one Result per check.
func Run(ctx context.Context, env Env) []Result {
	admin, err := db.ConnectDSN(ctx, env.DSN, "jqtest-admin", nil)
	if err != nil {
		return []Result{{Name: "connect", Err: err}}
	}
	defer admin.Close(context.WithoutCancel(ctx))
	if _, err := migrate.Up(ctx, admin); err != nil {
		return []Result{{Name: "migrate", Err: err}}
	}

	var out []Result
	for _, c := range checks {
		if env.Only != "" && !strings.Contains(c.name, env.Only) {
			continue
		}
		r := &rig{env: env, admin: admin, runs: map[int64][]run{}}
		start := time.Now()
		cctx, cancel := context.WithTimeout(ctx, 120*time.Second)
		detail, err := c.fn(cctx, r)
		cancel()
		r.stopAll()
		out = append(out, Result{Name: c.name, Detail: detail, Err: err, Took: time.Since(start)})
	}
	return out
}

// run is one execution of a handler.
type run struct {
	attempt int
	at      time.Time
	payload string
	done    bool // handler returned
}

type rig struct {
	env   Env
	admin *pgx.Conn
	cfg   queue.Config
	store queue.Store // on the admin connection

	mu    sync.Mutex
	runs  map[int64][]run
	stops []func()
}

// reset empties the queue and prepares a Store using cfg.
func (r *rig) reset(ctx context.Context, cfg queue.Config) error {
	r.cfg = cfg
	if err := queue.Reset(ctx, r.admin, cfg); err != nil {
		return err
	}
	s, err := queue.New(r.env.Engine, r.admin, cfg)
	r.store = s
	return err
}

func (r *rig) enqueue(ctx context.Context, p queue.EnqueueParams) (queue.EnqueueResult, error) {
	return r.store.Enqueue(ctx, r.admin, p)
}

func (r *rig) runsOf(uid int64) []run {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]run(nil), r.runs[uid]...)
}

func (r *rig) totalRuns() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, v := range r.runs {
		n += len(v)
	}
	return n
}

func (r *rig) record(j *queue.Job, done bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if done {
		if v := r.runs[j.UID]; len(v) > 0 {
			v[len(v)-1].done = true
		}
		return
	}
	r.runs[j.UID] = append(r.runs[j.UID], run{attempt: j.Attempt, at: time.Now(), payload: string(j.Payload)})
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// handlers are the job kinds the checks use. A payload of the form "ms" is
// how long the "slow" kind works.
func (r *rig) handlers() map[string]queue.Handler {
	ok := func(ctx context.Context, j *queue.Job) error {
		r.record(j, false)
		r.record(j, true)
		return nil
	}
	return map[string]queue.Handler{
		"ok": ok,
		"flaky2": func(ctx context.Context, j *queue.Job) error {
			r.record(j, false)
			if j.Attempt <= 2 {
				return fmt.Errorf("flaky failure %d", j.Attempt)
			}
			r.record(j, true)
			return nil
		},
		"boom": func(ctx context.Context, j *queue.Job) error {
			r.record(j, false)
			return errors.New("boom")
		},
		"perm": func(ctx context.Context, j *queue.Job) error {
			r.record(j, false)
			return queue.Permanent(errors.New("cannot ever work"))
		},
		"panic1": func(ctx context.Context, j *queue.Job) error {
			r.record(j, false)
			if j.Attempt == 1 {
				panic("handler exploded")
			}
			r.record(j, true)
			return nil
		},
		"slow": func(ctx context.Context, j *queue.Job) error {
			r.record(j, false)
			ms, _ := strconv.Atoi(string(j.Payload))
			if err := sleepCtx(ctx, time.Duration(ms)*time.Millisecond); err != nil {
				return err
			}
			r.record(j, true)
			return nil
		},
	}
}

// startWorker runs a worker in the background with test-friendly timings.
// tweak may change the configuration. It returns a function that stops the
// worker and waits for it.
func (r *rig) startWorker(ctx context.Context, tweak func(*queue.WorkerConfig)) (stop func() time.Duration) {
	cfg := queue.WorkerConfig{
		Engine: r.env.Engine,
		Connect: func(ctx context.Context, app string) (*pgx.Conn, error) {
			return db.ConnectDSN(ctx, r.env.DSN, app, nil)
		},
		Store:         r.cfg,
		Name:          "jqtest-worker",
		Concurrency:   3,
		Poll:          5 * time.Millisecond,
		Lease:         2 * time.Second,
		ShutdownGrace: 10 * time.Second,
		MaintainEvery: 200 * time.Millisecond,
		Handlers:      r.handlers(),
	}
	if tweak != nil {
		tweak(&cfg)
	}
	w, err := queue.NewWorker(cfg)
	if err != nil {
		panic(err)
	}
	wctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	go func() { defer close(done); w.Run(wctx) }()
	var once sync.Once
	var took time.Duration
	stop = func() time.Duration {
		once.Do(func() {
			t0 := time.Now()
			cancel()
			select {
			case <-done:
			case <-time.After(30 * time.Second):
			}
			took = time.Since(t0)
		})
		return took
	}
	r.mu.Lock()
	r.stops = append(r.stops, func() { stop() })
	r.mu.Unlock()
	return stop
}

func (r *rig) stopAll() {
	r.mu.Lock()
	stops := r.stops
	r.stops = nil
	r.mu.Unlock()
	for _, s := range stops {
		s()
	}
}

// waitFor polls cond until it is true or the timeout passes.
func waitFor(ctx context.Context, timeout time.Duration, what string, cond func() (bool, error)) error {
	deadline := time.Now().Add(timeout)
	for {
		ok, err := cond()
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out after %v waiting for %s", timeout, what)
		}
		if err := sleepCtx(ctx, 20*time.Millisecond); err != nil {
			return err
		}
	}
}

// drained waits until nothing is ready, delayed or running.
func (r *rig) drained(ctx context.Context, timeout time.Duration) error {
	return waitFor(ctx, timeout, "queue to drain", func() (bool, error) {
		c, err := r.store.Counts(ctx)
		return c.Ready == 0 && c.Delayed == 0 && c.Running == 0, err
	})
}

func (r *rig) deadRows(ctx context.Context) (n int, attempts int, lastErr string, err error) {
	err = r.admin.QueryRow(ctx, `SELECT count(*), COALESCE(max(attempts), 0), COALESCE(max(last_error), '')
		FROM jq_dead WHERE engine = $1`, r.env.Engine).Scan(&n, &attempts, &lastErr)
	return
}

func fast() queue.Config {
	return queue.Config{
		Backoff:         queue.Backoff{Base: 200 * time.Millisecond, Max: 5 * time.Second},
		Grace:           time.Second,
		PartitionSize:   100000,
		PartitionsAhead: 3,
	}
}
