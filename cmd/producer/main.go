// producer inserts jobs on a fixed schedule (an "open loop") and records
// what happened to every one of them.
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
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"postgres-job-queue/internal/clock"
	"postgres-job-queue/internal/db"
	"postgres-job-queue/internal/stats"
)

type config struct {
	Rate         int           `json:"rate_per_second"`
	Duration     time.Duration `json:"duration_ns"`
	Connections  int           `json:"connections"`
	PayloadBytes int           `json:"payload_bytes"`
	Noop         bool          `json:"noop"`
	OutDir       string        `json:"out_dir"`
	StartedAt    time.Time     `json:"started_at"`
}

// record is the life of one job as the producer saw it. All times are
// measured from the start of the run.
type record struct {
	seq       int
	due       time.Duration // when the schedule said to send it
	fired     time.Duration // when the scheduler actually released it
	sent      time.Duration // when a free connection picked it up
	committed time.Duration // when the INSERT had committed
	jobID     int64
	err       error
}

// insertFunc sends one job and returns its id.
type insertFunc func(ctx context.Context) (int64, error)

func main() {
	var cfg config
	flag.IntVar(&cfg.Rate, "rate", 200, "jobs per second")
	flag.DurationVar(&cfg.Duration, "duration", 30*time.Second, "how long to produce, e.g. 30s or 5m")
	flag.IntVar(&cfg.Connections, "connections", 4, "database connections")
	flag.IntVar(&cfg.PayloadBytes, "payload", 200, "payload size in bytes")
	flag.BoolVar(&cfg.Noop, "noop", false, "skip the database, to test the generator alone")
	flag.StringVar(&cfg.OutDir, "out", "results", "folder that receives one subfolder per run")
	flag.Parse()

	// Ctrl+C cancels ctx. The scheduler stops; jobs already released are finished.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	if err := run(ctx, cfg); err != nil {
		fmt.Fprintln(os.Stderr, "producer failed:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg config) error {
	if cfg.Rate <= 0 || cfg.Connections <= 0 || cfg.Duration <= 0 || cfg.PayloadBytes < 0 {
		return errors.New("rate, connections and duration must be positive")
	}
	total := int(cfg.Duration.Seconds() * float64(cfg.Rate))
	if total == 0 {
		return errors.New("duration is too short for even one job at this rate")
	}

	// Connect everything before the clock starts.
	inserters := make([]insertFunc, cfg.Connections)
	for i := range inserters {
		if cfg.Noop {
			inserters[i] = func(context.Context) (int64, error) { return 0, nil }
			continue
		}
		conn, err := db.Connect(ctx, "jq-producer")
		if err != nil {
			return err
		}
		defer conn.Close(context.Background())
		inserters[i] = newInserter(conn, make([]byte, cfg.PayloadBytes))
	}

	cfg.StartedAt = time.Now()
	runDir, err := createRunDir(cfg)
	if err != nil {
		return err
	}
	fmt.Printf("producing %d jobs at %d/s into %s\n", total, cfg.Rate, runDir)

	// The queue holds every job of the run, so the scheduler never blocks on a
	// slow database. That is what makes the loop "open".
	queue := make(chan record, total)
	done := make(chan record, total)

	var wg sync.WaitGroup
	start := clock.Now()
	for _, insert := range inserters {
		wg.Add(1)
		go func() { // a goroutine: a cheap thread managed by Go
			defer wg.Done()
			for r := range queue { // ends when the channel is closed and empty
				r.sent = clock.Now() - start
				// Not ctx: Ctrl+C must not abort an insert that is in flight.
				insertCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				r.jobID, r.err = insert(insertCtx)
				cancel()
				r.committed = clock.Now() - start
				done <- r
			}
		}()
	}

	schedule(ctx, start, cfg.Rate, total, queue)
	wg.Wait()
	close(done)

	var records []record
	for r := range done {
		records = append(records, r)
	}
	if err := writeCSV(filepath.Join(runDir, "producer.csv"), records); err != nil {
		return err
	}
	return summarise(cfg, records)
}

// schedule releases job number i at i/rate seconds after start.
func schedule(ctx context.Context, start time.Duration, rate, total int, queue chan<- record) {
	defer close(queue)
	for i := 0; i < total; i++ {
		// Computed from i each time, so small errors never add up.
		due := time.Duration(i) * time.Second / time.Duration(rate)
		if wait := due - (clock.Now() - start); wait > 0 {
			time.Sleep(wait)
		}
		if ctx.Err() != nil {
			return
		}
		queue <- record{seq: i, due: due, fired: clock.Now() - start}
	}
}

func newInserter(conn *pgx.Conn, payload []byte) insertFunc {
	return func(ctx context.Context) (int64, error) {
		var id int64
		// Outside an explicit transaction, this statement commits by itself.
		err := conn.QueryRow(ctx,
			`/* enqueue */ INSERT INTO jobs (payload) VALUES ($1) RETURNING id`,
			payload).Scan(&id)
		return id, err
	}
}

// createRunDir makes a new folder for this run and saves the settings in it.
// os.Mkdir fails if the folder exists, so old results are never overwritten.
func createRunDir(cfg config) (string, error) {
	if err := os.MkdirAll(cfg.OutDir, 0o755); err != nil {
		return "", err
	}
	name := "producer-" + cfg.StartedAt.Format("20060102-150405.000")
	dir := filepath.Join(cfg.OutDir, name)
	if err := os.Mkdir(dir, 0o755); err != nil {
		return "", err
	}
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return "", err
	}
	return dir, os.WriteFile(filepath.Join(dir, "config.json"), data, 0o644)
}

func writeCSV(path string, records []record) (err error) {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	// A failed Close can mean lost data, so report it.
	defer func() { err = errors.Join(err, f.Close()) }()

	w := csv.NewWriter(f)
	us := func(d time.Duration) string { return strconv.FormatInt(d.Microseconds(), 10) }
	w.Write([]string{"seq", "due_us", "fired_us", "sent_us", "committed_us", "job_id", "error"})
	for _, r := range records {
		message := ""
		if r.err != nil {
			message = r.err.Error()
		}
		w.Write([]string{strconv.Itoa(r.seq), us(r.due), us(r.fired), us(r.sent),
			us(r.committed), strconv.FormatInt(r.jobID, 10), message})
	}
	w.Flush()
	return w.Error()
}

func summarise(cfg config, records []record) error {
	var late, waiting, inserting []time.Duration
	var last time.Duration
	var failed int
	var firstError error
	for _, r := range records {
		late = append(late, r.fired-r.due)
		waiting = append(waiting, r.sent-r.fired)
		if r.err != nil {
			failed++
			firstError = r.err
			continue
		}
		inserting = append(inserting, r.committed-r.sent)
		last = max(last, r.committed)
	}

	ok := len(records) - failed
	fmt.Printf("committed %d, failed %d\n", ok, failed)
	if last > 0 {
		fmt.Printf("achieved rate: %.1f/s (target %d)\n", float64(ok)/last.Seconds(), cfg.Rate)
	}
	for _, row := range []struct {
		name   string
		values []time.Duration
	}{
		{"scheduler delay", late},
		{"connection wait", waiting},
		{"insert time", inserting},
	} {
		fmt.Printf("%-16s p50 %-12v p95 %-12v p99 %v\n", row.name,
			stats.Percentile(row.values, 50),
			stats.Percentile(row.values, 95),
			stats.Percentile(row.values, 99))
	}
	if failed > 0 {
		return fmt.Errorf("%d inserts failed, one error: %w", failed, firstError)
	}
	return nil
}
