package stats

import (
	"testing"
	"time"
)

func TestPercentile(t *testing.T) {
	values := []time.Duration{40, 10, 30, 20}
	cases := []struct {
		p    float64
		want time.Duration
	}{
		{0, 10}, {25, 10}, {50, 20}, {75, 30}, {99, 40}, {100, 40},
	}
	for _, c := range cases {
		if got := Percentile(values, c.p); got != c.want {
			t.Errorf("Percentile(%v) = %v, want %v", c.p, got, c.want)
		}
	}
	if values[0] != 40 {
		t.Error("Percentile changed its input")
	}
	if Percentile(nil, 50) != 0 {
		t.Error("empty input should give 0")
	}
}
