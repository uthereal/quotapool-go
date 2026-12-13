package quotapool

import (
	"math"
	"slices"
	"sync"
)

// Estimator tracks a rolling window of request counts and computes percentiles.
type Estimator struct {
	mu       sync.Mutex
	samples  []uint32
	fallback uint32
	pos      int
	count    int
}

// defaultEstimatorWindow is the rolling window size for a zero-value Estimator.
const defaultEstimatorWindow = 64

// NewEstimator constructs an Estimator retaining the last window samples.
func NewEstimator(window int, fallback uint32) *Estimator {
	if window <= 0 {
		window = 1
	}
	return &Estimator{
		samples:  make([]uint32, window),
		fallback: fallback,
	}
}

// Record adds a completed request count sample to the rolling window.
func (e *Estimator) Record(count uint32) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if len(e.samples) == 0 {
		e.samples = make([]uint32, defaultEstimatorWindow)
	}
	e.samples[e.pos] = count
	e.pos = (e.pos + 1) % len(e.samples)
	if e.count < len(e.samples) {
		e.count++
	}
}

// Percentile returns the nearest-rank p-th percentile or the fallback.
func (e *Estimator) Percentile(p float64) uint32 {
	e.mu.Lock()
	if e.count == 0 {
		fallback := e.fallback
		e.mu.Unlock()
		return fallback
	}
	buf := make([]uint32, e.count)
	copy(buf, e.samples[:e.count])
	e.mu.Unlock()

	slices.Sort(buf)
	if p <= 0 {
		return buf[0]
	}
	if p >= 1 {
		return buf[len(buf)-1]
	}
	idx := int(math.Ceil(p*float64(len(buf)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(buf) {
		idx = len(buf) - 1
	}
	return buf[idx]
}
