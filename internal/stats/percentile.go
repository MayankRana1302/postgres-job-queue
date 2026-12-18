// Package stats has the small calculations used in run summaries.
package stats

import (
	"math"
	"slices"
	"time"
)

// Percentile returns the nearest-rank percentile: the smallest value that is
// greater than or equal to p percent of all values. It does not modify values.
func Percentile(values []time.Duration, p float64) time.Duration {
	if len(values) == 0 {
		return 0
	}
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	rank := int(math.Ceil(p / 100 * float64(len(sorted))))
	return sorted[min(max(rank, 1), len(sorted))-1]
}
