package estimator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/uthereal/quotapool-go/internal/estimator"
)

func TestEstimatorFallbackWhenEmpty(t *testing.T) {
	est := estimator.New(10, 12)
	assert.Equal(t, 0, est.Count())
	assert.Equal(t, uint32(12), est.Percentile(0.90))
}

func TestEstimatorPercentilesAndWraparound(t *testing.T) {
	est := estimator.New(5, 99)
	for _, v := range []uint32{10, 20, 30, 40, 50} {
		est.Record(v)
	}

	assert.Equal(t, 5, est.Count())
	assert.Equal(t, uint32(10), est.Percentile(0.0))
	assert.Equal(t, uint32(30), est.Percentile(0.5))
	assert.Equal(t, uint32(50), est.Percentile(0.9))
	assert.Equal(t, uint32(50), est.Percentile(1.0))

	// Overwrite the oldest two entries (10, 20) with 100, 200.
	est.Record(100)
	est.Record(200)
	assert.Equal(t, 5, est.Count())
	assert.Equal(t, uint32(30), est.Percentile(0.0))
	assert.Equal(t, uint32(200), est.Percentile(0.9))
}
