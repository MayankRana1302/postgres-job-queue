package main

import (
	"syscall"
	"unsafe"
)

var getSystemTimes = syscall.NewLazyDLL("kernel32.dll").NewProc("GetSystemTimes")

// cpuTimes returns cumulative (busy, total) CPU time of the whole machine.
// On Windows the "kernel" time already includes idle time.
func cpuTimes() (busy, total uint64, ok bool) {
	var idle, kernel, user syscall.Filetime
	r, _, _ := getSystemTimes.Call(uintptr(unsafe.Pointer(&idle)), uintptr(unsafe.Pointer(&kernel)), uintptr(unsafe.Pointer(&user)))
	if r == 0 {
		return 0, 0, false
	}
	ft := func(f syscall.Filetime) uint64 { return uint64(f.HighDateTime)<<32 | uint64(f.LowDateTime) }
	total = ft(kernel) + ft(user)
	return total - ft(idle), total, true
}
