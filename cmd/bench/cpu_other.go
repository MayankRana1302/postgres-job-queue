//go:build !linux && !windows

package main

func cpuTimes() (busy, total uint64, ok bool) { return 0, 0, false }
