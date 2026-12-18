package queue_test

import (
	"context"
	"os"
	"testing"

	"postgres-job-queue/internal/conformance"
)

// These tests need a PostgreSQL database. They create the jq_* tables there
// and EMPTY them, so point TEST_DATABASE_URL at a scratch database:
//
//	$env:TEST_DATABASE_URL = "host=127.0.0.1 user=postgres password=... dbname=jobqueue_test"
func TestEngines(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}
	for _, engine := range []string{"row", "log"} {
		t.Run(engine, func(t *testing.T) {
			for _, r := range conformance.Run(context.Background(), conformance.Env{DSN: dsn, Engine: engine}) {
				t.Logf("%-62s %6.1fs  %s", r.Name, r.Took.Seconds(), r.Detail)
				if r.Err != nil {
					t.Errorf("FAIL %s: %v", r.Name, r.Err)
				}
			}
		})
	}
}
