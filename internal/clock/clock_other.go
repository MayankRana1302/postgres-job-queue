//go:build !windows

package clock

import "time"

var origin = time.Now()

// Now returns the time elapsed since the program started.
func Now() time.Duration { return time.Since(origin) }
