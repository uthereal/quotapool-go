package quotapool

import "github.com/uthereal/quotapool-go/internal/estimator"

// Estimator tracks a rolling window of request counts and computes percentiles.
type Estimator interface {
	// Record adds a completed request count sample to the rolling window.
	Record(count uint32)

	// Percentile returns the p-th percentile (0.0 to 1.0) or the fallback.
	Percentile(p float64) (value uint32)

	// Count returns the number of recorded samples currently stored.
	Count() (count int)
}

// NewEstimator constructs an Estimator retaining the last size samples.
func NewEstimator(size int, fallback uint32) Estimator {
	return estimator.New(size, fallback)
}
