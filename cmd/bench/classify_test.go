package main

import (
	"bufio"
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"
)

var commentTag = regexp.MustCompile(`/\* (jq:[a-z]+) \*/`)

// The golden files hold every jq_ statement PostgreSQL 16.15's pg_stat_statements
// recorded while the conformance suite ran against one engine (see
// testdata/README). PostgreSQL 16 keeps the comments, so each statement's real
// tag is known from its comment; the test removes the comment (as PostgreSQL 19
// does) and requires classify to give the same answer.
func TestClassifyMatchesCommentTagsOnRealStatements(t *testing.T) {
	for _, engine := range []string{"row", "log"} {
		f, err := os.Open("testdata/pgss_pg16_" + engine + ".jsonl")
		if err != nil {
			t.Fatal(err)
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		seen := map[string]int{}
		for sc.Scan() {
			var r struct{ Query string }
			if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
				t.Fatal(err)
			}
			want := ""
			if m := commentTag.FindStringSubmatch(r.Query); m != nil {
				want = m[1]
			}
			stripped := commentTag.ReplaceAllString(r.Query, "")
			if strings.Contains(stripped, "/*") {
				t.Fatalf("test data still has a comment: %q", stripped)
			}
			for _, q := range []string{r.Query, stripped} { // with and without the comment
				gotEngine, gotTag := classify(q)
				if gotTag != want {
					t.Errorf("%s: %q classified as %q, want %q", engine, normalize(q), gotTag, want)
				}
				if want != "" && gotEngine != engine {
					t.Errorf("%s: %q attributed to engine %q", engine, want, gotEngine)
				}
			}
			if want != "" {
				seen[want]++
			}
		}
		f.Close()
		for _, tag := range []string{tagEnqueue, tagClaim, tagComplete, tagFail, tagHeartbeat, tagMaintain} {
			if seen[tag] == 0 {
				t.Errorf("%s golden data has no %s statement: the test would not notice it breaking", engine, tag)
			}
		}
	}
}

// Statements in the test data that are NOT measured must stay unmeasured; the
// golden test covers them, but name the dangerous look-alikes explicitly.
func TestClassifyRejectsLookAlikes(t *testing.T) {
	for name, q := range map[string]string{
		"sweeper move (no ON CONFLICT)":       "INSERT INTO jq_done (log_id, outcome) VALUES ($1, $2)",
		"lease expiry insert":                 "INSERT INTO jq_done (log_id, outcome, error) VALUES ($1, $2, $3) ON CONFLICT (log_id) DO NOTHING",
		"renewal claim lock":                  "SELECT $2 FROM jq_claim WHERE log_id = $1 FOR UPDATE",
		"lease expiry recheck":                "INSERT INTO jq_done (log_id, outcome, error) SELECT $1::bigint, $2, $3 WHERE NOT EXISTS (SELECT $4 FROM jq_lease WHERE log_id = $1 AND lease_until > clock_timestamp()) ON CONFLICT (log_id) DO NOTHING",
		"retry re-insert into delayed":        "INSERT INTO jq_delayed (job_uid, kind, payload, attempt, max_attempts, enqueued_at, run_at) VALUES ($1, $2, $3, $4, $5, $6, clock_timestamp() + make_interval(secs => $7::float8)) ON CONFLICT (job_uid) DO NOTHING",
		"retry re-insert into log":            "INSERT INTO jq_log (id, job_uid, kind, payload, attempt, max_attempts, enqueued_at, run_at) VALUES (nextval($6), $1, $2, $3, $4, $5, clock_timestamp())",
		"sweeper claim":                       "INSERT INTO jq_claim (log_id, worker) VALUES ($1, $2) ON CONFLICT (log_id) DO NOTHING",
		"sampler's own query":                 "SELECT query, calls FROM pg_stat_statements WHERE query ILIKE $1 AND x LIKE '%jq_%' /* jq:claim */",
		"sampler relation query":              "SELECT COALESCE(sum(n_dead_tup), 0) FROM pg_stat_user_tables WHERE relname LIKE $1",
		"vacuum":                              "VACUUM (VERBOSE) jq_jobs, jq_idem",
		"truncate":                            "TRUNCATE jq_jobs, jq_dead",
		"counts":                              "SELECT count(*) FROM jq_jobs WHERE state = $1",
		"min unclaimed":                       "SELECT min(l.id) FROM jq_log l WHERE NOT EXISTS (SELECT $1 FROM jq_claim c WHERE c.log_id = l.id)",
		"claim-like text inside other stmt":   "SELECT $1 FROM jq_jobs WHERE note = 'update jq_jobs set state'",
		"state read":                          "SELECT val FROM jq_state WHERE name = $1",
		"idempotency cleanup":                 "DELETE FROM jq_idem WHERE key IN (SELECT key FROM jq_idem WHERE created_at < now() LIMIT $1)",
		"unrelated table with similar prefix": "UPDATE other SET state = $1 WHERE id = $2",
	} {
		if e, tag := classify(q); tag != "" {
			t.Errorf("%s: classified as %s/%s", name, e, tag)
		}
	}
}

func TestClassifyIgnoresCommentsWhitespaceAndCase(t *testing.T) {
	variants := []string{
		"/* jq:claim */\nUPDATE jq_jobs SET state = $1 WHERE id = (SELECT id FROM jq_jobs FOR UPDATE SKIP LOCKED LIMIT $2)",
		"UPDATE jq_jobs SET state = $1 WHERE id = (SELECT id FROM jq_jobs FOR UPDATE SKIP LOCKED LIMIT $2)",
		"  update   jq_jobs\n\tset state = $1 where id = (select id from jq_jobs for update skip locked limit $2) -- trailing",
		"/* some other comment */ UPDATE jq_jobs SET state = $1 WHERE id = (SELECT id FROM jq_jobs FOR UPDATE SKIP LOCKED LIMIT $2)",
	}
	for _, q := range variants {
		if e, tag := classify(q); e != "row" || tag != tagClaim {
			t.Errorf("%q -> %s/%s", q, e, tag)
		}
	}
}

func TestAggregateTags(t *testing.T) {
	rowClaim := "UPDATE jq_jobs SET state = $1 WHERE id = (SELECT id FROM jq_jobs FOR UPDATE SKIP LOCKED LIMIT $2)"
	logClaim := "WITH cand AS (SELECT l.id FROM jq_log l FOR UPDATE OF l SKIP LOCKED LIMIT $1), ins AS (INSERT INTO jq_claim (log_id) SELECT id FROM cand), lease AS (INSERT INTO jq_lease (log_id) SELECT log_id FROM ins) SELECT 1"
	plainEnq := "INSERT INTO jq_jobs (id, kind) VALUES (nextval($1), $2)"
	keyedEnq := "WITH k AS (INSERT INTO jq_idem (key, job_uid) VALUES ($5, nextval($6)) ON CONFLICT (key) DO NOTHING RETURNING job_uid) INSERT INTO jq_jobs (id, kind) SELECT k.job_uid, $1 FROM k"
	rows := []ssRow{
		{Query: rowClaim, Calls: 10, Hit: 1000, Read: 4, ExecMs: 5},
		{Query: "/* jq:claim */ " + rowClaim, Calls: 5, Hit: 500, Read: 1, ExecMs: 2}, // same statement under another user
		{Query: logClaim, Calls: 99, Hit: 99999, Read: 99, ExecMs: 99},                // other engine: must not count
		{Query: plainEnq, Calls: 3, Hit: 30},
		{Query: keyedEnq, Calls: 2, Hit: 20}, // a second enqueue variant: summed into the same tag
		{Query: "VACUUM jq_jobs", Calls: 1, Hit: 7},
		{Query: "SELECT query FROM pg_stat_statements WHERE query ILIKE '%jq_%'", Calls: 1000, Hit: 1000},
	}
	row := aggregateTags(rows, "row")
	if c := row[tagClaim]; c.Calls != 15 || c.Hit != 1500 || c.Read != 5 || c.ExecMs != 7 {
		t.Errorf("row claim = %+v", c)
	}
	if e := row[tagEnqueue]; e.Calls != 5 || e.Hit != 50 {
		t.Errorf("row enqueue = %+v", e)
	}
	if len(row) != 2 {
		t.Errorf("row tags = %v, want only claim and enqueue", row)
	}
	lg := aggregateTags(rows, "log")
	if c := lg[tagClaim]; c.Calls != 99 || c.Hit != 99999 || len(lg) != 1 {
		t.Errorf("log tags = %+v", lg)
	}
	if n := len(aggregateTags(nil, "row")); n != 0 {
		t.Errorf("empty input gave %d tags", n)
	}
}

func TestClassifyVisibilitySafeEnqueues(t *testing.T) {
	for _, tc := range []struct {
		sql, want string
	}{
		{"INSERT INTO jq_log (id, job_uid) VALUES (jq_next_log_id(), nextval($4)) RETURNING job_uid", tagEnqueue},
		{"INSERT INTO jq_log (id, job_uid) VALUES (jq_next_log_id(), $1)", ""},
		{"WITH k AS (INSERT INTO jq_idem (key, job_uid) VALUES ($4, nextval($5)) RETURNING job_uid) INSERT INTO jq_log (id, job_uid) SELECT jq_next_log_id(), k.job_uid FROM k", tagEnqueue},
	} {
		_, tag := classify(tc.sql)
		if tag != tc.want {
			t.Errorf("%s: got %q, want %q", tc.sql, tag, tc.want)
		}
	}
}
