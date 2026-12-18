// timerprobe measures how late this machine wakes a Go goroutine that sleeps
// until a schedule, with NO database involved. It uses the same pattern as the
// benchmark's producer (cmd/bench/main.go: sleepUntil = time.After, then clock.Now),
// so its lateness is the floor that the benchmark's "scheduler delay" cannot go below.
//
//	timerprobe -interval 10ms -duration 60s            # idle machine
//	timerprobe -interval 10ms -duration 60s -burn 4    # 4 busy goroutines, to see the effect of CPU load
//
// Run it as the ONLY change between two runs. Output is a one-line summary plus
// timerprobe.csv (t_us, late_us) in the current folder.
package main

import (
	"encoding/csv"
	"flag"
	"fmt"
	"math"
	"os"
	"runtime"
	"slices"
	"strconv"
	"time"

	"postgres-job-queue/internal/clock"
)

func main() {
	interval := flag.Duration("interval", 10*time.Millisecond, "wake-up period")
	duration := flag.Duration("duration", 60*time.Second, "how long")
	burn := flag.Int("burn", 0, "number of goroutines that spin on the CPU meanwhile")
	flag.Parse()
	if *interval <= 0 || *duration <= *interval || *burn < 0 {
		fmt.Fprintln(os.Stderr, "interval must be positive, duration greater than interval, and burn nonnegative")
		os.Exit(2)
	}
	for i := 0; i < *burn; i++ {
		go func() {
			x := 1.0
			for {
				x = math.Sqrt(x + 1)
			}
		}()
	}
	start := clock.Now()
	next := start + *interval
	var late []time.Duration
	var ts []time.Duration
	for next < start+*duration {
		if d := next - clock.Now(); d > 0 {
			<-time.After(d)
		}
		now := clock.Now()
		late = append(late, now-next)
		ts = append(ts, now-start)
		next += *interval
	}
	f, err := os.Create("timerprobe.csv")
	if err == nil {
		w := csv.NewWriter(f)
		w.Write([]string{"t_us", "late_us"})
		for i := range late {
			w.Write([]string{strconv.FormatInt(ts[i].Microseconds(), 10), strconv.FormatInt(late[i].Microseconds(), 10)})
		}
		w.Flush()
		f.Close()
	}
	s := slices.Clone(late)
	slices.Sort(s)
	p := func(q float64) float64 {
		return float64(s[min(len(s)-1, int(math.Ceil(q/100*float64(len(s))))-1)].Microseconds()) / 1000
	}
	fmt.Printf("%s/%s cpus=%d GOMAXPROCS=%d go=%s interval=%v burn=%d events=%d\n", runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.GOMAXPROCS(0), runtime.Version(), *interval, *burn, len(s))
	fmt.Printf("lateness ms: p50 %.2f  p95 %.2f  p99 %.2f  p99.9 %.2f  max %.2f   (benchmark threshold on p99: 20)\n", p(50), p(95), p(99), p(99.9), p(100))
}
