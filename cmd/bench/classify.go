package main

import (
	"strings"
)

// Attribution of pg_stat_statements rows to queue operations.
//
// The queue's SQL carries tag comments (/* jq:claim */ ...), but PostgreSQL does
// not promise to keep comments in pg_stat_statements.query (PostgreSQL 19 on
// the Windows test machine did not), so the benchmark must not depend on them.
// classify recognises each measured statement from its normalised text instead:
// the statement's leading keywords, the tables it touches, and a few structural
// markers. Rules are anchored at the start of the statement so that the
// benchmark's own queries (which mention jq_ tables in string literals) and
// maintenance/DDL statements are never counted.
//
// Which statements count is the same set the comments used to select. Statements
// that were never tagged (partition management, state reads, lease-expiry
// bookkeeping, retries' re-inserts, the sweeper's moves, ...) return no tag.
// classify_test.go checks this against real pg_stat_statements text.

// Tags are the statement categories the benchmark reports. They keep their old
// "jq:" spelling because summary.json, samples.csv and the report use them.
const (
	tagEnqueue   = "jq:enqueue"
	tagClaim     = "jq:claim"
	tagComplete  = "jq:complete"
	tagFail      = "jq:fail"
	tagHeartbeat = "jq:heartbeat"
	tagMaintain  = "jq:maintain"
)

// normalize removes comments, lower-cases, collapses whitespace and removes the
// space after an opening parenthesis.
func normalize(q string) string {
	var b strings.Builder
	b.Grow(len(q))
	for i := 0; i < len(q); {
		switch {
		case strings.HasPrefix(q[i:], "/*"):
			end := strings.Index(q[i+2:], "*/")
			if end < 0 {
				i = len(q)
			} else {
				i += end + 4
			}
			b.WriteByte(' ')
		case strings.HasPrefix(q[i:], "--"):
			end := strings.IndexByte(q[i:], '\n')
			if end < 0 {
				i = len(q)
			} else {
				i += end
			}
			b.WriteByte(' ')
		default:
			b.WriteByte(q[i])
			i++
		}
	}
	n := strings.Join(strings.Fields(strings.ToLower(b.String())), " ")
	return strings.ReplaceAll(n, "( ", "(") // "( insert" and "(insert" are the same statement
}

func has(n string, subs ...string) bool {
	for _, s := range subs {
		if !strings.Contains(n, s) {
			return false
		}
	}
	return true
}

// classify returns the engine ("row" or "log") and tag of a statement, or
// ("", "") if it is not one of the measured statements.
func classify(query string) (engine, tag string) {
	n := normalize(query)
	pre := func(p string) bool { return strings.HasPrefix(n, p) }
	switch {
	// ---- row engine (table jq_jobs) ----
	case pre("update jq_jobs set state") && has(n, "for update skip locked"):
		return "row", tagClaim
	case pre("update jq_jobs set lease_until") && !has(n, "skip locked"):
		return "row", tagHeartbeat
	case pre("delete from jq_jobs where"):
		return "row", tagComplete
	case pre("insert into jq_jobs ("),
		pre("with k as (insert into jq_idem") && has(n, "insert into jq_jobs"):
		return "row", tagEnqueue
	case pre("with cur as") && has(n, "from jq_jobs", "insert into jq_dead"):
		return "row", tagFail
	case pre("with exp as") && has(n, "from jq_jobs", "insert into jq_dead"):
		return "row", tagMaintain

	// ---- log engine (jq_log, jq_claim, jq_lease, jq_done, jq_delayed) ----
	case pre("with cand as") && has(n, "from jq_log", "insert into jq_claim", "insert into jq_lease"):
		return "log", tagClaim
	case pre("insert into jq_done (log_id, outcome) values") && has(n, "on conflict"):
		// The sweeper's identical insert has no ON CONFLICT clause.
		return "log", tagComplete
	case pre("insert into jq_done (log_id, outcome, error) values ($1, $3, $2)"):
		// A failure's text is "($1, 'failed', $2)", which PostgreSQL normalises
		// to "($1, $3, $2)". The lease-expiry insert, "($1, 'expired', 'lease
		// expired')", becomes "($1, $2, $3)" and is deliberately not matched.
		return "log", tagFail
	case pre("insert into jq_lease (log_id, lease_until) select"):
		return "log", tagHeartbeat
	case pre("insert into jq_log (") && (strings.Count(n, "nextval(") == 2 || (has(n, "jq_next_log_id()") && strings.Count(n, "nextval(") == 1)):
		// Enqueue allocates both the log id and job uid. Migration 004
		// wraps log id allocation; retries and sweeper moves allocate only a log id.
		return "log", tagEnqueue
	case pre("insert into jq_delayed (") && !has(n, "on conflict"):
		// The retry path inserts into jq_delayed with ON CONFLICT.
		return "log", tagEnqueue
	case pre("with k as (insert into jq_idem") && (has(n, "insert into jq_log") || has(n, "insert into jq_delayed")):
		return "log", tagEnqueue
	case pre("with due as") && has(n, "delete from jq_delayed", "insert into jq_log"):
		return "log", tagMaintain
	case pre("select l.id, l.job_uid") && has(n, "from jq_log l", "not exists", "jq_claim"):
		return "log", tagMaintain
	}
	return "", ""
}

// ssRow is one row of pg_stat_statements (the columns the benchmark uses).
type ssRow struct {
	Query     string
	Calls     int64
	Hit, Read int64
	ExecMs    float64
}

// aggregateTags adds up the rows that belong to `engine`, per tag. Several rows
// can map to one tag (for example the plain and the keyed enqueue statements,
// or the same statement run by different users); their counters are summed.
// Each row is classified exactly once, so a statement is never counted twice.
func aggregateTags(rows []ssRow, engine string) map[string]tagStat {
	out := map[string]tagStat{}
	for _, r := range rows {
		e, tag := classify(r.Query)
		if tag == "" || e != engine {
			continue
		}
		t := out[tag]
		t.Calls += r.Calls
		t.Hit += r.Hit
		t.Read += r.Read
		t.ExecMs += r.ExecMs
		out[tag] = t
	}
	return out
}
