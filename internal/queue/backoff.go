package queue

import (
	"math"
	"time"
)

// Backoff computes retry delays: Base * 2^(attempt-1), capped at Max, then
// randomised by +-Jitter (0.2 = plus or minus 20%) so that many failing jobs
// do not all retry at the same instant.
type Backoff struct {
	Base   time.Duration
	Max    time.Duration
	Jitter float64
}

// DefaultBackoff: 1s, 2s, 4s ... up to 5 minutes, with 20% jitter.
var DefaultBackoff = Backoff{Base: time.Second, Max: 5 * time.Minute, Jitter: 0.2}

// Delay returns the wait before the next attempt after attempt number
// `attempt` (1 = the first attempt just failed). rnd must return [0,1).
func (b Backoff) Delay(attempt int, rnd func() float64) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := float64(b.Base) * math.Pow(2, float64(attempt-1))
	if max := float64(b.Max); max > 0 && d > max {
		d = max
	}
	if b.Jitter > 0 && rnd != nil {
		d *= 1 + b.Jitter*(2*rnd()-1)
	}
	return time.Duration(d)
}
