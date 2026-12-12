package estimator

import (
	"math"
	"slices"
	"sync"
)

// Estimator tracks a rolling window of request counts and computes percentiles.
type Estimator interface {
	// Record adds a completed request count sample to the rolling window.
	Record(count uint32)

	// Percentile returns the p-th percentile (0.0 to 1.0) or the fallback.
	Percentile(p float64) (value uint32)

	// Count returns the number of recorded samples currently stored.
	Count() (count int)
}

// defaultEstimator implements Estimator using a fixed-size ring buffer.
type defaultEstimator struct {
	mu       sync.Mutex
	samples  []uint32
	fallback uint32
	pos      int
	count    int
}

// New constructs an Estimator retaining the last size samples.
func New(size int, fallback uint32) Estimator {
	if size <= 0 {
		size = 1
	}
	return &defaultEstimator{
		samples:  make([]uint32, size),
		fallback: fallback,
	}
}

// Record stores count at the next ring position, overwriting the oldest value.
func (e *defaultEstimator) Record(count uint32) {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.samples[e.pos] = count
	e.pos = (e.pos + 1) % len(e.samples)
	if e.count < len(e.samples) {
		e.count++
	}
}

// Percentile returns the nearest-rank percentile across recorded samples.
func (e *defaultEstimator) Percentile(p float64) uint32 {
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

// Count returns the number of samples recorded in the window.
func (e *defaultEstimator) Count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.count
}
