package clock

import "time"

// Resolution returns the smallest step the clock was seen to take.
func Resolution() time.Duration {
	smallest := time.Hour
	for i := 0; i < 1000; i++ {
		start := Now()
		next := Now()
		for next == start {
			next = Now()
		}
		smallest = min(smallest, next-start)
	}
	return smallest
}
