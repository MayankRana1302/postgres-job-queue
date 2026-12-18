// jq is the command-line front end: migrate, enqueue, work, status, dead, verify.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"

	"postgres-job-queue/internal/conformance"
	"postgres-job-queue/internal/db"
	"postgres-job-queue/internal/migrate"
	"postgres-job-queue/internal/queue"
)

const usage = `jq - PostgreSQL job queue

usage: jq <command> [flags]

  migrate                         create or update the tables
  enqueue  -engine row|log ...    add a job
  work     -engine row|log ...    run a worker (Ctrl+C = graceful stop)
  status   -engine row|log        show counts
  dead     list|retry|purge       manage dead letters
  verify   -engine row|log|both   run the conformance checks (EMPTIES jq_* tables)

The database comes from DATABASE_URL, or defaults to
  host=127.0.0.1 port=5432 user=postgres dbname=jobqueue_bench   (password: PGPASSWORD)
Run "jq <command> -h" for flags.
`

func main() {
	if len(os.Args) < 2 {
		fmt.Print(usage)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "migrate":
		err = cmdMigrate(ctx)
	case "enqueue":
		err = cmdEnqueue(ctx, args)
	case "work":
		err = cmdWork(ctx, args)
	case "status":
		err = cmdStatus(ctx, args)
	case "dead":
		err = cmdDead(ctx, args)
	case "verify":
		err = cmdVerify(ctx, args)
	case "-h", "--help", "help":
		fmt.Print(usage)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", cmd, usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func cmdMigrate(ctx context.Context) error {
	conn, err := db.Connect(ctx, "jq-migrate")
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	applied, err := migrate.Up(ctx, conn)
	if err != nil {
		return err
	}
	if len(applied) == 0 {
		fmt.Println("already up to date")
	}
	for _, a := range applied {
		fmt.Println("applied", a)
	}
	return nil
}

func cmdEnqueue(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("enqueue", flag.ExitOnError)
	engine := fs.String("engine", "row", "row or log")
	kind := fs.String("kind", "echo", "job kind (a handler name)")
	payload := fs.String("payload", "", "job payload (text)")
	delay := fs.Duration("delay", 0, "run no earlier than this long from now, e.g. 30s")
	key := fs.String("key", "", "idempotency key: the same key enqueues only once")
	maxAttempts := fs.Int("max-attempts", 0, "attempts before dead-lettering (default 5)")
	count := fs.Int("n", 1, "how many jobs (a -key is only valid with -n 1)")
	fs.Parse(args)
	if *key != "" && *count != 1 {
		return errors.New("-key needs -n 1")
	}
	conn, err := db.Connect(ctx, "jq-enqueue")
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	st, err := queue.New(*engine, conn, queue.Config{})
	if err != nil {
		return err
	}
	for i := 0; i < *count; i++ {
		res, err := st.Enqueue(ctx, conn, queue.EnqueueParams{Kind: *kind, Payload: []byte(*payload),
			Delay: *delay, MaxAttempts: *maxAttempts, IdempotencyKey: *key})
		if err != nil {
			return err
		}
		if res.Duplicate {
			fmt.Printf("duplicate of job %d (key %q already used)\n", res.UID, *key)
		} else if *count <= 5 {
			fmt.Printf("enqueued job %d\n", res.UID)
		}
	}
	if *count > 5 {
		fmt.Printf("enqueued %d jobs\n", *count)
	}
	return nil
}

func cmdStatus(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	engine := fs.String("engine", "row", "row or log")
	fs.Parse(args)
	conn, err := db.Connect(ctx, "jq-status")
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	st, err := queue.New(*engine, conn, queue.Config{})
	if err != nil {
		return err
	}
	c, err := st.Counts(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("engine=%s ready=%d delayed=%d running=%d dead=%d\n", *engine, c.Ready, c.Delayed, c.Running, c.Dead)
	return nil
}

// demoHandlers are example job kinds so the worker does something visible.
func demoHandlers(log *slog.Logger) map[string]queue.Handler {
	return map[string]queue.Handler{
		"echo": func(ctx context.Context, j *queue.Job) error {
			log.Info("echo", "job", j.UID, "payload", string(j.Payload), "attempt", j.Attempt)
			return nil
		},
		// sleep: payload is a duration like "5s". Long sleeps rely on heartbeats.
		"sleep": func(ctx context.Context, j *queue.Job) error {
			d, err := time.ParseDuration(string(j.Payload))
			if err != nil {
				return queue.Permanent(err)
			}
			select {
			case <-time.After(d):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
		// flaky: fails on the first two attempts, then succeeds.
		"flaky": func(ctx context.Context, j *queue.Job) error {
			if j.Attempt < 3 {
				return fmt.Errorf("flaky failure on attempt %d", j.Attempt)
			}
			log.Info("flaky succeeded", "job", j.UID, "attempt", j.Attempt)
			return nil
		},
		"boom":  func(ctx context.Context, j *queue.Job) error { return errors.New("boom") },
		"panic": func(ctx context.Context, j *queue.Job) error { panic("demo panic") },
	}
}

func cmdWork(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("work", flag.ExitOnError)
	engine := fs.String("engine", "row", "row or log")
	conc := fs.Int("concurrency", 4, "jobs run in parallel (one DB connection each)")
	lease := fs.Duration("lease", 30*time.Second, "how long a claim lasts without a heartbeat")
	grace := fs.Duration("shutdown-grace", 30*time.Second, "after Ctrl+C, how long running jobs may finish")
	poll := fs.Duration("poll", 10*time.Millisecond, "wait when the queue is empty")
	maint := fs.Duration("maintain-every", time.Second, "maintenance interval (0 = off, run it elsewhere)")
	name := fs.String("name", "worker", "worker name prefix")
	fs.Parse(args)

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	w, err := queue.NewWorker(queue.WorkerConfig{
		Engine: *engine,
		Connect: func(ctx context.Context, app string) (*pgx.Conn, error) {
			return db.Connect(ctx, app)
		},
		Name: *name, Concurrency: *conc, Lease: *lease, ShutdownGrace: *grace, Poll: *poll,
		MaintainEvery: *maint, Handlers: demoHandlers(log), Log: log,
	})
	if err != nil {
		return err
	}
	log.Info("worker started", "engine", *engine, "concurrency", *conc, "hint", "Ctrl+C stops gracefully")
	err = w.Run(ctx)
	log.Info("worker stopped")
	return err
}

func cmdDead(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: jq dead list|retry|purge [-engine row|log] [-id N]")
	}
	sub := args[0]
	fs := flag.NewFlagSet("dead", flag.ExitOnError)
	engine := fs.String("engine", "row", "row or log")
	id := fs.Int64("id", 0, "one job id (0 = all)")
	fs.Parse(args[1:])
	conn, err := db.Connect(ctx, "jq-dead")
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	switch sub {
	case "list":
		rows, err := conn.Query(ctx, `SELECT job_uid, kind, attempts, died_at, COALESCE(last_error,'')
			FROM jq_dead WHERE engine=$1 ORDER BY died_at DESC LIMIT 50`, *engine)
		if err != nil {
			return err
		}
		defer rows.Close()
		n := 0
		for rows.Next() {
			var uid int64
			var kind, lerr string
			var att int
			var at time.Time
			if err := rows.Scan(&uid, &kind, &att, &at, &lerr); err != nil {
				return err
			}
			fmt.Printf("%d\t%s\tattempts=%d\t%s\t%s\n", uid, kind, att, at.Format(time.RFC3339), lerr)
			n++
		}
		fmt.Printf("(%d shown)\n", n)
		return rows.Err()
	case "purge":
		tag, err := conn.Exec(ctx, `DELETE FROM jq_dead WHERE engine=$1 AND ($2=0 OR job_uid=$2)`, *engine, *id)
		if err != nil {
			return err
		}
		fmt.Println("purged", tag.RowsAffected())
		return nil
	case "retry":
		// Move dead jobs back into the queue as fresh jobs, atomically.
		st, err := queue.New(*engine, conn, queue.Config{})
		if err != nil {
			return err
		}
		tx, err := conn.Begin(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback(ctx)
		rows, err := tx.Query(ctx, `DELETE FROM jq_dead WHERE engine=$1 AND ($2=0 OR job_uid=$2)
			RETURNING kind, payload`, *engine, *id)
		if err != nil {
			return err
		}
		type dj struct {
			kind string
			p    []byte
		}
		var jobs []dj
		for rows.Next() {
			var d dj
			if err := rows.Scan(&d.kind, &d.p); err != nil {
				return err
			}
			jobs = append(jobs, d)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, d := range jobs {
			if _, err := st.Enqueue(ctx, tx, queue.EnqueueParams{Kind: d.kind, Payload: d.p}); err != nil {
				return err
			}
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
		fmt.Println("re-enqueued", len(jobs))
		return nil
	}
	return fmt.Errorf("unknown dead subcommand %q", sub)
}

func cmdVerify(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	engine := fs.String("engine", "both", "row, log or both")
	only := fs.String("only", "", "run only checks whose name contains this")
	yes := fs.Bool("yes", false, "confirm that jq_* tables in this database may be emptied")
	fs.Parse(args)
	if !*yes {
		return errors.New("verify EMPTIES all jq_* tables in " + db.DSN() + "\nuse a scratch database and add -yes")
	}
	engines := []string{*engine}
	if *engine == "both" {
		engines = []string{"row", "log"}
	}
	failed := 0
	for _, e := range engines {
		fmt.Printf("== engine %s\n", e)
		for _, r := range conformance.Run(ctx, conformance.Env{DSN: db.DSN(), Engine: e, Only: *only}) {
			status := "PASS"
			detail := r.Detail
			if r.Err != nil {
				status, detail = "FAIL", r.Err.Error()
				failed++
			}
			fmt.Printf("  %s  %-58s %5.1fs  %s\n", status, r.Name, r.Took.Seconds(), strings.TrimSpace(detail))
		}
	}
	if failed > 0 {
		return fmt.Errorf("%d check(s) failed", failed)
	}
	fmt.Println("all checks passed")
	return nil
}
