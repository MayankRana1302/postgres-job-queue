package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// cmdReport reads every summary.json under -dir and writes REPORT.md: one
// row per run, nothing averaged away, invalid runs flagged.
func cmdReport(args []string) error {
	fs := flag.NewFlagSet("report", flag.ExitOnError)
	dir := fs.String("dir", "results", "folder holding run folders")
	fs.Parse(args)
	files, err := filepath.Glob(filepath.Join(*dir, "*", "summary.json"))
	if err != nil {
		return err
	}
	slices.Sort(files)
	if len(files) == 0 {
		return fmt.Errorf("no summary.json files under %s", *dir)
	}
	var b strings.Builder
	b.WriteString("# Benchmark report\n\nOne row per run. Latencies in ms. `hits/claim` = shared-buffer hits per claim statement call (from pg_stat_statements). ")
	b.WriteString("`late` = last third of the condition phase; `rec` = last third of the recovery phase. Runs marked INVALID failed a health check (see summary.json) and must not be used as evidence.\n\n")
	b.WriteString("| run | engine | scenario | revision | rate | workers | valid | base claim p99 | late claim p99 | x | rec claim p99 | base hits/claim | late hits/claim | x | base done/s | late done/s | base enq p99 | late enq p99 | late complete p99 | sample mode | relations query n | relations query p99 | relations query max |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			return fmt.Errorf("read %s: %w", f, err)
		}
		var s summary
		if err := json.Unmarshal(raw, &s); err != nil {
			return fmt.Errorf("parse %s: %w", f, err)
		}
		base, late, rec := s.Windows["baseline"], s.Windows["condition_late"], s.Windows["recovery_late"]
		valid := "yes"
		if !s.Valid {
			valid = "INVALID"
		}
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %d | %d | %s | %.2f | %.2f | %.1f | %.2f | %.1f | %.1f | %.1f | %.0f | %.0f | %.2f | %.2f | %.2f | %s | %s | %s | %s |\n",
			filepath.Base(filepath.Dir(f)), s.Config.Engine, s.Config.Scenario, revisionCell(s), s.Config.Rate, s.Config.Workers, valid,
			base.ClaimGot.P99, late.ClaimGot.P99, s.Ratios["claim_p99"], rec.ClaimGot.P99,
			base.Buffers["jq:claim"].HitPerCall, late.Buffers["jq:claim"].HitPerCall, s.Ratios["claim_hit_per_call"],
			base.DonePerS, late.DonePerS, base.Enqueue.P99, late.Enqueue.P99, late.Complete.P99,
			modeCell(s), relCell(s, "n"), relCell(s, "p99"), relCell(s, "max"))
	}
	out := filepath.Join(*dir, "REPORT.md")
	if err := os.WriteFile(out, []byte(b.String()), 0o644); err != nil {
		return err
	}
	fmt.Println("wrote", out)
	fmt.Print(b.String())
	return nil
}

// modeCell is the sampling mode; runs made before the option existed have none recorded.
func modeCell(s summary) string {
	if s.SampleMode == "" {
		return "n/a (older run)"
	}
	return s.SampleMode
}

// relCell is one figure of the relation-size sampler query, "-" if not recorded.
func relCell(s summary, what string) string {
	q, ok := s.SamplerQueries[qRelations]
	if !ok {
		return "-"
	}
	switch what {
	case "n":
		return fmt.Sprint(q.Count)
	case "p99":
		return fmt.Sprintf("%.2f ms", q.P99)
	}
	return fmt.Sprintf("%.2f ms", q.Max)
}

func revisionCell(s summary) string {
	if s.Config.Revision == "" {
		return "historical"
	}
	return s.Config.Revision
}
