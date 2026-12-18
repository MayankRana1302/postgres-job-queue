package queue

import (
	"testing"
	"time"
)

func TestBackoffGrowsAndCaps(t *testing.T) {
	b := Backoff{Base: time.Second, Max: 10 * time.Second}
	want := []time.Duration{1, 2, 4, 8, 10, 10}
	for i, w := range want {
		if got := b.Delay(i+1, nil); got != w*time.Second {
			t.Errorf("attempt %d: got %v want %v", i+1, got, w*time.Second)
		}
	}
}

func TestBackoffJitterStaysInRange(t *testing.T) {
	b := Backoff{Base: time.Second, Max: time.Minute, Jitter: 0.2}
	if got := b.Delay(1, func() float64 { return 0 }); got != 800*time.Millisecond {
		t.Errorf("low end: %v", got)
	}
	if got := b.Delay(1, func() float64 { return 0.999999 }); got < 1190*time.Millisecond || got > 1200*time.Millisecond {
		t.Errorf("high end: %v", got)
	}
}
