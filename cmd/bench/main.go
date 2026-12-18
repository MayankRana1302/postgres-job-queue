// bench runs one reproducible experiment: producers at a fixed rate, real
// queue workers, an optional long-running snapshot, and measurements of
// latency, throughput and buffer accesses over time.
//
//	bench run -engine row -scenario snapshot -rate 200 -workers 4
//	bench report -dir results
package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"postgres-job-queue/internal/clock"
	"postgres-job-queue/internal/db"
	"postgres-job-queue/internal/migrate"
	"postgres-job-queue/internal/queue"
)

type config struct {
	Revision   string        `json:"benchmark_revision,omitempty"`
	Engine     string        `json:"engine"`
	Scenario   string        `json:"scenario"` // baseline | idle-rc | snapshot
	Rate       int           `json:"rate_per_s"`
	Producers  int           `json:"producers"`
	Workers    int           `json:"workers"`
	Work       time.Duration `json:"work_ns"`
	Payload    int           `json:"payload_bytes"`
	Poll       time.Duration `json:"poll_ns"`
	Warmup     time.Duration `json:"warmup_ns"`
	Baseline   time.Duration `json:"baseline_ns"`
	Condition  time.Duration `json:"condition_ns"`
	Recovery   time.Duration `json:"recovery_ns"`
	Grace      time.Duration `json:"enqueue_grace_ns"` // in-flight enqueues may finish this long after the schedule ends
	Vacuum     string        `json:"vacuum"`           // manual | none
	SampleMode string        `json:"sample_mode"`      // standard | reduced-relations (diagnostic: sampler overhead)
	Label      string        `json:"label"`
	Out        string        `json:"out"`
	Started    string        `json:"started"`
	GoVersion  string        `json:"go_version"`
	GOOS       string        `json:"goos"`
	NumCPU     int           `json:"num_cpu"`
	DurationNs time.Duration `json:"-"`
}

func main() {
	if len(os.Args) < 2 {
		fmt.Println("usage: bench run [flags] | bench report [-dir results]")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	var err error
	switch os.Args[1] {
	case "run":
		err = cmdRun(ctx, os.Args[2:])
	case "report":
		err = cmdReport(os.Args[2:])
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func cmdRun(ctx context.Context, args []string) error {
	var c config
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	fs.StringVar(&c.Engine, "engine", "row", "row or log")
	fs.StringVar(&c.Scenario, "scenario", "snapshot", "baseline (no extra transaction) | idle-rc (idle READ COMMITTED transaction) | snapshot (REPEATABLE READ holder)")
	fs.IntVar(&c.Rate, "rate", 200, "jobs enqueued per second (open loop)")
	fs.IntVar(&c.Producers, "producers", 2, "producer connections sharing the rate")
	fs.IntVar(&c.Workers, "workers", 4, "worker goroutines (one connection each)")
	fs.DurationVar(&c.Work, "work", 0, "simulated work per job (0 = measure the queue itself)")
	fs.IntVar(&c.Payload, "payload", 100, "payload bytes per job")
	fs.DurationVar(&c.Poll, "poll", 10*time.Millisecond, "worker wait after an empty claim")
	fs.DurationVar(&c.Warmup, "warmup", 3*time.Minute, "warm-up phase (not analysed)")
	fs.DurationVar(&c.Baseline, "baseline", 5*time.Minute, "baseline phase")
	fs.DurationVar(&c.Condition, "condition", 15*time.Minute, "condition phase (snapshot held here)")
	fs.DurationVar(&c.Recovery, "recovery", 5*time.Minute, "recovery phase (snapshot released, VACUUM run)")
	fs.DurationVar(&c.Grace, "enqueue-grace", 10*time.Second, "after the run ends, how long an in-flight enqueue may keep running before it is cancelled and recorded as ambiguous")
	fs.StringVar(&c.Vacuum, "vacuum", "manual", "manual = run VACUUM VERBOSE when recovery starts; none = leave it to autovacuum")
	fs.StringVar(&c.SampleMode, "sample-mode", modeStandard, "standard = all sampler queries every second | reduced-relations = relation-size query only every 5th second (diagnostic for monitoring overhead)")
	fs.StringVar(&c.Label, "label", "", "free text saved in config.json (machine, notes)")
	fs.StringVar(&c.Out, "out", "results", "results folder; each run gets its own sub-folder")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if c.Engine != "row" && c.Engine != "log" {
		return errors.New("-engine must be row or log")
	}
	if c.Scenario != "baseline" && c.Scenario != "idle-rc" && c.Scenario != "snapshot" {
		return errors.New("-scenario must be baseline, idle-rc or snapshot")
	}
	if !validSampleMode(c.SampleMode) {
		return errors.New("-sample-mode must be standard or reduced-relations")
	}
	if c.Rate < 1 || c.Producers < 1 || c.Workers < 1 {
		return errors.New("-rate, -producers and -workers must be at least 1")
	}
	if c.Payload < 0 || c.Work < 0 || c.Poll <= 0 || c.Grace < 0 ||
		c.Warmup < 0 || c.Baseline <= 0 || c.Condition <= 0 || c.Recovery <= 0 {
		return errors.New("invalid payload, timing or phase duration")
	}
	if time.Duration(float64(time.Second)*float64(c.Producers)/float64(c.Rate)) <= 0 {
		return errors.New("producer interval is too small")
	}
	if c.Vacuum != "manual" && c.Vacuum != "none" {
		return errors.New("-vacuum must be manual or none")
	}
	c.Revision = "004-log-visibility-lease-fence"
	c.Started = time.Now().Format(time.RFC3339)
	c.GoVersion, c.GOOS, c.NumCPU = runtime.Version(), runtime.GOOS, runtime.NumCPU()
	return run(ctx, c)
}

func run(ctx context.Context, c config) error {
	dir := filepath.Join(c.Out, fmt.Sprintf("%s-%s-%s", c.Engine, c.Scenario, time.Now().Format("20060102-150405")))
	if err := os.MkdirAll(c.Out, 0o755); err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0o755); err != nil {
		return err
	}
	fmt.Println("run folder:", dir)
	if err := writeJSON(filepath.Join(dir, "config.json"), c); err != nil {
		return err
	}

	admin, err := db.Connect(ctx, "jq-bench-admin")
	if err != nil {
		return err
	}
	defer admin.Close(context.WithoutCancel(ctx))
	if _, err := migrate.Up(ctx, admin); err != nil {
		return err
	}
	qcfg := queue.Config{}
	if err := queue.Reset(ctx, admin, qcfg); err != nil {
		return err
	}
	for _, q := range []string{`SELECT pg_stat_statements_reset()`, `VACUUM FULL jq_jobs`, `ANALYZE`} {
		if _, err := admin.Exec(ctx, q); err != nil {
			return fmt.Errorf("%s: %w", q, err)
		}
	}
	if err := writeEnvironment(ctx, admin, filepath.Join(dir, "environment.txt")); err != nil {
		return err
	}

	total := c.Warmup + c.Baseline + c.Condition + c.Recovery
	tBase := c.Warmup
	tCond := tBase + c.Baseline
	tRec := tCond + c.Condition

	var col collector
	var enqOK, finOK atomic.Int64

	// Workers: the real queue.Worker, observed.
	payload := make([]byte, c.Payload)
	handler := func(ctx context.Context, j *queue.Job) error {
		if c.Work > 0 {
			select {
			case <-time.After(c.Work):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	obs := &queue.Observer{
		OnClaim: func(_ int, at, dur time.Duration, got bool) { col.addClaim(claimRec{at: at, dur: dur, got: got}) },
		OnJob: func(r queue.JobResult) {
			done := r.StartedAt + r.ClaimDur + r.WorkDur + r.CompleteDur
			col.addJob(jobRec{at: done, waited: r.Waited, claim: r.ClaimDur, work: r.WorkDur, complete: r.CompleteDur, outcome: r.Outcome})
			if r.Outcome == "ok" {
				finOK.Add(1)
			}
		},
	}
	w, err := queue.NewWorker(queue.WorkerConfig{
		Engine:  c.Engine,
		Connect: func(ctx context.Context, app string) (*pgx.Conn, error) { return db.Connect(ctx, app) },
		Store:   qcfg, Name: "jq-bench-worker", Concurrency: c.Workers, Poll: c.Poll,
		MaintainEvery: time.Second, Handlers: map[string]queue.Handler{"bench": handler}, Observer: obs,
	})
	if err != nil {
		return err
	}

	t0 := clock.Now() // run time zero; phases are offsets from here
	rctx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	var wg sync.WaitGroup

	wctx, stopWorkers := context.WithCancel(context.WithoutCancel(ctx))
	workersDone := make(chan struct{})
	go func() { defer close(workersDone); w.Run(wctx) }()

	// Producers (open loop: the schedule does not wait for the database).
	for p := 0; p < c.Producers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			produce(rctx, c, p, t0, total, payload, &col, &enqOK)
		}(p)
	}

	// Holder: starts at the condition phase, ends at recovery.
	var holderNote atomic.Value
	holderNote.Store("")
	wg.Add(1)
	go func() {
		defer wg.Done()
		if c.Scenario == "baseline" {
			return
		}
		if !sleepUntil(rctx, t0+tCond) {
			return
		}
		note, err := holdTransaction(rctx, c.Scenario, t0+tRec)
		if err != nil {
			note = "holder error: " + err.Error()
		}
		holderNote.Store(note)
	}()

	// Manual VACUUM at the start of recovery.
	vacTxt := filepath.Join(dir, "vacuum.txt")
	var vacuumErr error
	vacuumStarted := false
	wg.Add(1)
	go func() {
		defer wg.Done()
		if c.Vacuum != "manual" || !sleepUntil(rctx, t0+tRec+2*time.Second) {
			return
		}
		vacuumStarted = true
		vctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 60*time.Second)
		defer cancel()
		vacuumErr = runVacuum(vctx, c.Engine, vacTxt)
	}()

	// Sampler.
	var samples []sample
	rc := newRelCache(c.SampleMode)
	var tm queryTimings
	var sampleErrors int
	wg.Add(1)
	go func() {
		defer wg.Done()
		conn, err := db.Connect(context.WithoutCancel(ctx), "jq-bench-sampler")
		if err != nil {
			sampleErrors++
			fmt.Fprintln(os.Stderr, "sampler:", err)
			return
		}
		defer conn.Close(context.WithoutCancel(ctx))
		var pb, pt uint64
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-rctx.Done():
				return
			case <-tick.C:
				sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				s, err := takeSample(sctx, conn, c.Engine, rc, &tm, &pb, &pt, enqOK.Load, finOK.Load)
				cancel()
				if err != nil {
					sampleErrors++
					fmt.Fprintln(os.Stderr, "sample:", err)
					continue
				}
				samples = append(samples, s)
				if len(samples)%30 == 0 {
					fmt.Printf("  t=%4ds enq=%d done=%d phase=%s\n", int((s.At - t0).Seconds()), s.Enqueued, s.Finished, phaseName(s.At-t0, tBase, tCond, tRec))
				}
			}
		}
	}()

	// Wait for the run to end.
	select {
	case <-time.After(time.Until(time.Now().Add(total - (clock.Now() - t0)))):
	case <-ctx.Done():
		fmt.Println("interrupted: saving what was measured so far")
	}
	cancelRun() // stops new arrivals; in-flight enqueues get up to c.Grace to finish
	wg.Wait()
	acct := countOutcomes(&col)
	// Let workers drain what is left (bounded), judged by the database's own
	// counts rather than by the client-side tallies, which can disagree when an
	// enqueue's outcome was ambiguous.
	dctx := context.WithoutCancel(ctx)
	adminStore, err := queue.New(c.Engine, admin, qcfg)
	if err != nil {
		stopWorkers()
		<-workersDone
		return err
	}
	drainCtx, cancelDrain := context.WithTimeout(dctx, 10*time.Second)
	defer cancelDrain()
drainLoop:
	for {
		rem, _, e := finalCounts(drainCtx, adminStore)
		if e == nil && rem == 0 {
			break
		}
		select {
		case <-drainCtx.Done():
			break drainLoop
		case <-time.After(100 * time.Millisecond):
		}
	}
	stopWorkers()
	<-workersDone
	finalCtx, cancelFinal := context.WithTimeout(dctx, 5*time.Second)
	defer cancelFinal()
	remaining, dead, cerr := finalCounts(finalCtx, adminStore)
	if cerr != nil {
		fmt.Fprintln(os.Stderr, "final counts:", cerr)
		acct.Note = "could not read final counts: " + cerr.Error()
		acct.Finished, acct.Remaining, acct.Dead, acct.AmbiguousCommitted = int(finOK.Load()), -1, -1, -1
		remaining = -1
	} else {
		acct = reconcile(acct, int(finOK.Load()), remaining, dead)
	}
	left := int64(remaining)

	// Shift all times so that 0 = run start.
	for i := range col.enq {
		col.enq[i].at -= t0
		col.enq[i].intended -= t0
	}
	for i := range col.claims {
		col.claims[i].at -= t0
	}
	for i := range col.jobs {
		col.jobs[i].at -= t0
	}
	for i := range samples {
		samples[i].At -= t0
	}
	sum := summarise(c, &col, samples, holderNote.Load().(string), left)
	sum.Accounting = acct
	sum.SampleMode = c.SampleMode
	sum.SamplerQueries = tm.summary()
	queryErrors := 0
	for _, q := range sum.SamplerQueries {
		queryErrors += q.Failed
	}
	sum.Checks = append(sum.Checks, check{"sampler completed without errors", sampleErrors == 0 && queryErrors == 0,
		fmt.Sprintf("%d incomplete samples, %d failed queries", sampleErrors, queryErrors)})
	if c.Vacuum == "manual" {
		note := "completed"
		if !vacuumStarted {
			note = "not started"
		} else if vacuumErr != nil {
			note = vacuumErr.Error()
		}
		sum.Checks = append(sum.Checks, check{"manual vacuum succeeded", vacuumStarted && vacuumErr == nil, note})
	}
	runNote := "schedule ended normally"
	if ctx.Err() != nil {
		runNote = ctx.Err().Error()
	}
	sum.Checks = append(sum.Checks, check{"run not interrupted", ctx.Err() == nil, runNote})
	addAccountingChecks(&sum)
	if err := writeRaw(dir, &col, samples); err != nil {
		return err
	}
	if err := writeQueryTimings(filepath.Join(dir, "sampler_queries.csv"), &tm, t0); err != nil {
		return fmt.Errorf("sampler_queries.csv: %w", err)
	}
	if err := writeTimeseries(filepath.Join(dir, "timeseries.csv"), c, &col, samples); err != nil {
		return err
	}
	if err := writeChart(filepath.Join(dir, "chart.svg"), c, &col, samples); err != nil {
		return err
	}
	// Only publish a summary after all required measurement files were written.
	if err := writeJSON(filepath.Join(dir, "summary.json"), sum); err != nil {
		return err
	}
	printSummary(sum)
	fmt.Println("results in", dir)
	return nil
}

func phaseName(t, base, cond, rec time.Duration) string {
	switch {
	case t < base:
		return "warmup"
	case t < cond:
		return "baseline"
	case t < rec:
		return "condition"
	}
	return "recovery"
}

func sleepUntil(ctx context.Context, at time.Duration) bool {
	d := at - clock.Now()
	if d <= 0 {
		return ctx.Err() == nil
	}
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// produce connects one producer and runs its schedule (see runProducer). The
// schedule stops with ctx; an enqueue already in flight is allowed to finish.
func produce(ctx context.Context, c config, p int, t0, total time.Duration, payload []byte, col *collector, ok *atomic.Int64) {
	base := context.WithoutCancel(ctx)
	conn, err := db.Connect(ctx, "jq-bench-producer")
	if err != nil {
		fmt.Fprintln(os.Stderr, "producer connect:", err)
		return
	}
	defer func() { conn.Close(base) }()
	st, err := queue.New(c.Engine, conn, queue.Config{})
	if err != nil {
		return
	}
	enqueue := func(ectx context.Context) error {
		_, err := st.Enqueue(ectx, conn, queue.EnqueueParams{Kind: "bench", Payload: payload})
		return err
	}
	reconnect := func() {
		if conn.IsClosed() {
			if nc, e := db.Connect(base, "jq-bench-producer"); e == nil {
				conn = nc
				st, _ = queue.New(c.Engine, conn, queue.Config{})
			}
		}
	}
	runProducer(ctx, base, producerSpec{ID: p, Producers: c.Producers, Rate: c.Rate, T0: t0, Total: total, Grace: c.Grace},
		enqueue, reconnect, col, ok)
}

// holdTransaction opens the transaction that holds back cleanup, and keeps it
// until `until`. For "snapshot" this is REPEATABLE READ plus a query, which
// fixes a snapshot for the whole transaction. For "idle-rc" it is an idle
// READ COMMITTED transaction, which holds no snapshot between statements:
// this is the control that should NOT hold the horizon back.
func holdTransaction(ctx context.Context, scenario string, until time.Duration) (string, error) {
	conn, err := db.Connect(ctx, "jq-bench-holder")
	if err != nil {
		return "", err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	if scenario == "snapshot" {
		if _, err := conn.Exec(ctx, `BEGIN ISOLATION LEVEL REPEATABLE READ`); err != nil {
			return "", err
		}
	} else {
		if _, err := conn.Exec(ctx, `BEGIN ISOLATION LEVEL READ COMMITTED`); err != nil {
			return "", err
		}
	}
	snap := "-"
	if scenario == "snapshot" {
		// A query inside REPEATABLE READ fixes the snapshot for the whole transaction.
		if err := conn.QueryRow(ctx, `SELECT txid_current_snapshot()::text`).Scan(&snap); err != nil {
			return "", err
		}
	} else if _, err := conn.Exec(ctx, `SELECT 1`); err != nil {
		// Idle READ COMMITTED: one trivial statement, then nothing. No snapshot is kept.
		return "", err
	}
	var xminSet bool
	chk, err := db.Connect(ctx, "jq-bench-check")
	if err != nil {
		return "", err
	}
	defer chk.Close(context.WithoutCancel(ctx))
	if err := chk.QueryRow(ctx, `SELECT backend_xmin IS NOT NULL FROM pg_stat_activity WHERE application_name='jq-bench-holder' LIMIT 1`).Scan(&xminSet); err != nil {
		return "", err
	}
	note := fmt.Sprintf("scenario=%s holder snapshot=%s backend_xmin_set=%v", scenario, snap, xminSet)
	sleepUntil(ctx, until)
	_, _ = conn.Exec(context.WithoutCancel(ctx), `ROLLBACK`)
	return note, nil
}

func runVacuum(ctx context.Context, engine, path string) error {
	var notices strings.Builder
	conn, err := db.ConnectDSN(ctx, db.DSN(), "jq-bench-vacuum", func(cc *pgx.ConnConfig) {
		cc.OnNotice = func(_ *pgconn.PgConn, n *pgconn.Notice) { notices.WriteString(n.Message + "\n") }
	})
	if err != nil {
		return errors.Join(err, os.WriteFile(path, []byte("connect failed: "+err.Error()), 0o644))
	}
	defer conn.Close(ctx)
	target := "jq_jobs, jq_idem, jq_state"
	if engine == "log" {
		target = "jq_state, jq_idem, jq_delayed, jq_tick, jq_dead"
	}
	t := time.Now()
	_, err = conn.Exec(ctx, `VACUUM (VERBOSE) `+target)
	out := fmt.Sprintf("VACUUM (VERBOSE) %s\nstarted %s, took %v, err=%v\n\n%s", target, t.Format(time.RFC3339), time.Since(t), err, notices.String())
	return errors.Join(err, os.WriteFile(path, []byte(out), 0o644))
}

func writeEnvironment(ctx context.Context, conn *pgx.Conn, path string) error {
	var b strings.Builder
	fmt.Fprintf(&b, "go: %s %s/%s cpus=%d\n", runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU())
	var v string
	if err := conn.QueryRow(ctx, `SELECT version()`).Scan(&v); err != nil {
		return err
	}
	fmt.Fprintf(&b, "postgres: %s\n", v)
	for _, s := range []string{"shared_buffers", "work_mem", "effective_cache_size", "max_wal_size", "synchronous_commit", "fsync",
		"autovacuum", "autovacuum_naptime", "autovacuum_vacuum_scale_factor", "autovacuum_vacuum_cost_delay", "autovacuum_vacuum_cost_limit",
		"track_io_timing", "max_connections", "shared_preload_libraries", "wal_sync_method", "wal_buffers"} {
		var val string
		if err := conn.QueryRow(ctx, `SELECT current_setting($1)`, s).Scan(&val); err == nil {
			fmt.Fprintf(&b, "%s = %s\n", s, val)
		}
	}
	if runtime.GOOS == "windows" {
		b.WriteString("\n(on Windows also record: powercfg /getactivescheme)\n")
	}
	return os.WriteFile(path, []byte(b.String()), 0o644)
}

func writeJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}

func us(d time.Duration) string { return strconv.FormatInt(d.Microseconds(), 10) }

// writeRaw saves every raw measurement so results can be re-analysed later.
func writeRaw(dir string, col *collector, samples []sample) error {
	write := func(name string, header []string, rows func(w *csv.Writer)) error {
		f, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		w := csv.NewWriter(f)
		w.Write(header)
		rows(w)
		w.Flush()
		return errors.Join(w.Error(), f.Close())
	}
	if err := write("enqueue.csv", enqueueHeader, func(w *csv.Writer) {
		for _, r := range col.enq {
			w.Write(enqueueRow(r))
		}
	}); err != nil {
		return err
	}
	if err := write("claims.csv", []string{"t_us", "latency_us", "got_job"}, func(w *csv.Writer) {
		for _, r := range col.claims {
			w.Write([]string{us(r.at), us(r.dur), strconv.FormatBool(r.got)})
		}
	}); err != nil {
		return err
	}
	if err := write("jobs.csv", []string{"t_done_us", "waited_us", "claim_us", "work_us", "complete_us", "outcome"}, func(w *csv.Writer) {
		for _, r := range col.jobs {
			w.Write([]string{us(r.at), us(r.waited), us(r.claim), us(r.work), us(r.complete), r.outcome})
		}
	}); err != nil {
		return err
	}
	return write("samples.csv", []string{"t_s", "tag", "calls", "blks_hit", "blks_read", "exec_ms", "dead_tup", "size_bytes", "horizon_age", "holder_xmin", "cpu_busy", "enqueued", "finished", "rel_fresh", "rel_age_s", "holder_present"}, func(w *csv.Writer) {
		for _, s := range samples {
			for tag, t := range s.Tags {
				w.Write([]string{fmt.Sprintf("%.3f", s.At.Seconds()), tag, strconv.FormatInt(t.Calls, 10), strconv.FormatInt(t.Hit, 10),
					strconv.FormatInt(t.Read, 10), fmt.Sprintf("%.3f", t.ExecMs), strconv.FormatInt(s.DeadTup, 10), strconv.FormatInt(s.SizeBytes, 10),
					strconv.FormatInt(s.HorizonAge, 10), strconv.FormatBool(s.HolderXmin), fmt.Sprintf("%.4f", s.CPUBusy),
					strconv.FormatInt(s.Enqueued, 10), strconv.FormatInt(s.Finished, 10),
					strconv.FormatBool(s.RelFresh), fmt.Sprintf("%.3f", s.RelAge), strconv.FormatBool(s.HolderPresent)})
			}
		}
	})
}
