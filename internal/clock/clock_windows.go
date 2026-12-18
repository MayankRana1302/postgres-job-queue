// Package clock measures short durations.
//
// This file is compiled only on Windows (the _windows filename suffix does
// that). It reads QueryPerformanceCounter, the high-resolution Windows timer.
package clock

import (
	"syscall"
	"time"
	"unsafe"
)

var (
	kernel32  = syscall.NewLazyDLL("kernel32.dll")
	queryCtr  = kernel32.NewProc("QueryPerformanceCounter")
	queryFreq = kernel32.NewProc("QueryPerformanceFrequency")

	frequency = read(queryFreq) // ticks per second, fixed since boot
	origin    = read(queryCtr)
)

func read(p *syscall.LazyProc) int64 {
	var v int64
	p.Call(uintptr(unsafe.Pointer(&v)))
	return v
}

// Now returns the time elapsed since the program started.
func Now() time.Duration {
	ticks := read(queryCtr) - origin
	// Split into whole seconds and remainder so the multiply cannot overflow.
	sec := ticks / frequency
	rem := ticks % frequency
	return time.Duration(sec)*time.Second + time.Duration(rem*int64(time.Second)/frequency)
}
