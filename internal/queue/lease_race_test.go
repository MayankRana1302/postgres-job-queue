package queue

import (
	"context"
	"os"
	"testing"
	"time"

	"postgres-job-queue/internal/db"
	"postgres-job-queue/internal/migrate"
)

// An expiry scan can select an id before a heartbeat commits. Rechecking its
// lease before writing a result must prevent the renewed job from being retried.
func TestLogExpiryRechecksRenewedLease(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	conn, err := db.ConnectDSN(ctx, dsn, "jqtest-renewed-lease", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.WithoutCancel(ctx))
	if _, err := migrate.Up(ctx, conn); err != nil {
		t.Fatal(err)
	}
	cfg := Config{}
	if err := Reset(ctx, conn, cfg); err != nil {
		t.Fatal(err)
	}
	store := &logStore{conn: conn, cfg: cfg.withDefaults()}
	if _, err := store.Enqueue(ctx, conn, EnqueueParams{Kind: "ok"}); err != nil {
		t.Fatal(err)
	}

	// Start with an already-expired lease so this test does not rely on sleeps.
	job, err := store.Claim(ctx, "test", -time.Second)
	if err != nil || job == nil {
		t.Fatalf("claim: %v, %v", job, err)
	}
	var expired bool
	if err := conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM jq_lease WHERE log_id = $1 AND lease_until <= clock_timestamp())", job.Handle).Scan(&expired); err != nil || !expired {
		t.Fatalf("expected expired lease: %v, %v", expired, err)
	}

	// Model the renewal committing between selection and the actual expiry.
	if ok, err := store.Heartbeat(ctx, job, time.Minute); err != nil || !ok {
		t.Fatalf("renewal: %v, %v", ok, err)
	}
	if recovered, err := store.expireOne(ctx, job.Handle); err != nil || recovered {
		t.Fatalf("renewed job was not protected: recovered=%v, err=%v", recovered, err)
	}
	if ok, err := store.Complete(ctx, job); err != nil || !ok {
		t.Fatalf("original worker could not complete renewed job: %v, %v", ok, err)
	}
	counts, err := store.Counts(ctx)
	if err != nil || counts.Ready+counts.Delayed+counts.Running+counts.Dead != 0 {
		t.Fatalf("expected queue drained: %+v, %v", counts, err)
	}
}
