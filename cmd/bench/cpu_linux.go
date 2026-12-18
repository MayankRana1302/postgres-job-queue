package main

import (
	"os"
	"strconv"
	"strings"
)

// cpuTimes returns cumulative (busy, total) CPU ticks of the whole machine.
func cpuTimes() (busy, total uint64, ok bool) {
	b, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0, 0, false
	}
	line := strings.SplitN(string(b), "\n", 2)[0]
	f := strings.Fields(line)
	if len(f) < 5 || f[0] != "cpu" {
		return 0, 0, false
	}
	var v []uint64
	for _, s := range f[1:] {
		n, _ := strconv.ParseUint(s, 10, 64)
		v = append(v, n)
	}
	for _, n := range v {
		total += n
	}
	idle := v[3]
	if len(v) > 4 {
		idle += v[4] // iowait counts as not busy
	}
	return total - idle, total, true
}
