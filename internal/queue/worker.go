package queue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"postgres-job-queue/internal/clock"
)

// Handler runs one job. Return nil for success, an error to retry with
// backoff, or Permanent(err) to dead-letter immediately. ctx is cancelled if
// the lease is lost or the shutdown grace period runs out.
type Handler func(ctx context.Context, job *Job) error

// JobResult is one finished attempt, passed to Observer.OnJob. All times use
// the high-resolution clock package.
type JobResult struct {
	Worker      int
	Kind        string
	Attempt     int
	StartedAt   time.Duration // clock.Now() when the claim began
	Waited      time.Duration // due -> claimed
	ClaimDur    time.Duration
	WorkDur     time.Duration
	CompleteDur time.Duration
	Outcome     string // ok, retried, dead, lost, error
}

// Observer receives measurements. Callbacks run on worker goroutines, so they
// must be quick and safe for concurrent use. Any field may be nil.
type Observer struct {
	OnClaim func(worker int, at, dur time.Duration, got bool)
	OnJob   func(JobResult)
}

// WorkerConfig configures a Worker.
type WorkerConfig struct {
	Engine  string
	Connect func(ctx context.Context, appName string) (*pgx.Conn, error)
	Store   Config

	Name          string                          // prefix of worker ids; default "worker"
	Concurrency   int                             // goroutines, each with its own connection; default 4
	Poll          time.Duration                   // wait after finding no job; default 10ms
	Lease         time.Duration                   // how long a claim lasts without a heartbeat; default 30s
	Heartbeat     time.Duration                   // default Lease/3
	ShutdownGrace time.Duration                   // how long running jobs may finish after Stop; default 30s
	MaintainEvery time.Duration                   // 0 disables the built-in maintenance loop
	Handlers      map[string]Handler              // by job kind
	Observer      *Observer                       // optional
	Log           *slog.Logger                    // optional
	RetryDelay    func(attempt int) time.Duration // optional override of Store.Backoff
}

// Worker claims and runs jobs.
type Worker struct {
	cfg WorkerConfig
	log *slog.Logger
}

// NewWorker validates cfg and fills in defaults.
func NewWorker(cfg WorkerConfig) (*Worker, error) {
	if cfg.Connect == nil {
		return nil, errors.New("WorkerConfig.Connect is required")
	}
	if _, err := New(cfg.Engine, nil, cfg.Store); err != nil {
		return nil, err
	}
	if cfg.Name == "" {
		cfg.Name = "worker"
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 4
	}
	if cfg.Poll <= 0 {
		cfg.Poll = 10 * time.Millisecond
	}
	if cfg.Lease <= 0 {
		cfg.Lease = 30 * time.Second
	}
	if cfg.Heartbeat <= 0 {
		cfg.Heartbeat = cfg.Lease / 3
	}
	if cfg.ShutdownGrace <= 0 {
		cfg.ShutdownGrace = 30 * time.Second
	}
	cfg.Store = cfg.Store.withDefaults()
	lg := cfg.Log
	if lg == nil {
		lg = slog.New(slog.DiscardHandler)
	}
	return &Worker{cfg: cfg, log: lg}, nil
}

// Run works until ctx is cancelled, then stops claiming, lets running jobs
// finish (up to ShutdownGrace) and returns.
func (w *Worker) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	for i := 0; i < w.cfg.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.loop(ctx, i)
		}()
	}
	if w.cfg.MaintainEvery > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			RunMaintenance(ctx, w.cfg.Engine, w.cfg.Connect, w.cfg.Store, w.cfg.MaintainEvery, w.log)
		}()
	}
	wg.Wait()
	return nil
}

// loop is one worker goroutine: claim, run, record, repeat.
func (w *Worker) loop(ctx context.Context, n int) {
	id := fmt.Sprintf("%s-%d", w.cfg.Name, n)
	var conn *pgx.Conn
	var store Store
	defer func() {
		if conn != nil {
			conn.Close(context.WithoutCancel(ctx))
		}
	}()

	for ctx.Err() == nil {
		if conn == nil || conn.IsClosed() {
			c, err := w.connect(ctx, id)
			if err != nil {
				return // only fails when ctx is cancelled
			}
			conn = c
			store, _ = New(w.cfg.Engine, conn, w.cfg.Store)
		}

		// Database calls are not cancelled by Stop: a half-finished claim could
		// strand a job until its lease expires. They have their own timeout.
		dbctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		t0 := clock.Now()
		job, err := store.Claim(dbctx, id, w.cfg.Lease)
		claimDur := clock.Now() - t0
		cancel()
		if err != nil {
			w.log.Warn("claim failed", "worker", id, "err", err)
			conn.Close(context.WithoutCancel(ctx))
			conn = nil
			sleep(ctx, time.Second)
			continue
		}
		if o := w.cfg.Observer; o != nil && o.OnClaim != nil {
			o.OnClaim(n, t0, claimDur, job != nil)
		}
		if job == nil {
			sleep(ctx, w.cfg.Poll)
			continue
		}
		res := w.process(ctx, store, job)
		res.Worker, res.StartedAt, res.ClaimDur = n, t0, claimDur
		if o := w.cfg.Observer; o != nil && o.OnJob != nil {
			o.OnJob(res)
		}
		if res.Outcome == "error" { // a database call failed: reconnect
			conn.Close(context.WithoutCancel(ctx))
			conn = nil
		}
	}
}

// connect retries with a pause until it succeeds or ctx is cancelled.
func (w *Worker) connect(ctx context.Context, id string) (*pgx.Conn, error) {
	for {
		c, err := w.cfg.Connect(ctx, id)
		if err == nil {
			return c, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		w.log.Warn("connect failed", "worker", id, "err", err)
		sleep(ctx, time.Second)
	}
}

// process runs the handler with a heartbeat, then records the result.
func (w *Worker) process(ctx context.Context, store Store, job *Job) (res JobResult) {
	res = JobResult{Kind: job.Kind, Attempt: job.Attempt, Waited: job.Waited}

	// The handler's context ignores Stop at first, so running jobs can finish.
	// Once Stop has been called it is cancelled after ShutdownGrace.
	jobCtx, cancelJob := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelJob()
	stopWatch := context.AfterFunc(ctx, func() { time.AfterFunc(w.cfg.ShutdownGrace, cancelJob) })
	defer stopWatch()

	// Heartbeat goroutine. It uses the same connection as this goroutine, which
	// is safe because this goroutine does not touch the connection until the
	// heartbeat goroutine has been stopped and joined (below).
	var lost atomic.Bool
	hbStop, hbDone := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(hbDone)
		t := time.NewTicker(w.cfg.Heartbeat)
		defer t.Stop()
		for {
			select {
			case <-hbStop:
				return
			case <-t.C:
				hctx, c := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
				ok, err := store.Heartbeat(hctx, job, w.cfg.Lease)
				c()
				if err == nil && !ok {
					lost.Store(true)
					cancelJob() // someone else owns the job now
					return
				}
				if err != nil {
					w.log.Warn("heartbeat failed", "job", job.UID, "err", err)
				}
			}
		}
	}()

	start := clock.Now()
	herr := w.runHandler(jobCtx, job)
	res.WorkDur = clock.Now() - start
	close(hbStop)
	<-hbDone

	dbctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	t0 := clock.Now()
	defer func() { res.CompleteDur = clock.Now() - t0 }()

	if herr == nil {
		ok, err := store.Complete(dbctx, job)
		switch {
		case err != nil:
			w.log.Warn("complete failed; the lease will expire and the job will be recovered", "job", job.UID, "err", err)
			res.Outcome = "error"
		case !ok:
			w.log.Warn("lost the job before completing it; result discarded", "job", job.UID)
			res.Outcome = "lost"
		default:
			res.Outcome = "ok"
		}
		return res
	}

	retryIn := w.retryDelay(job)
	if isPermanent(herr) {
		retryIn = -1
	}
	out, err := store.Fail(dbctx, job, herr, retryIn)
	if err != nil {
		w.log.Warn("fail failed; the lease will expire and the job will be recovered", "job", job.UID, "err", err)
		res.Outcome = "error"
		return res
	}
	res.Outcome = out.String()
	return res
}

func (w *Worker) retryDelay(job *Job) time.Duration {
	if w.cfg.RetryDelay != nil {
		return w.cfg.RetryDelay(job.Attempt)
	}
	return w.cfg.Store.Backoff.Delay(job.Attempt, rand.Float64)
}

// runHandler calls the handler and turns a panic into an error, so one bad
// job cannot kill the worker.
func (w *Worker) runHandler(ctx context.Context, job *Job) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panic: %v", r)
		}
	}()
	h, ok := w.cfg.Handlers[job.Kind]
	if !ok {
		return Permanent(fmt.Errorf("no handler for kind %q", job.Kind))
	}
	return h(ctx, job)
}

// sleep waits for d or until ctx is cancelled.
func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
