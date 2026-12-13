package nodepool_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/uthereal/quotapool-go/internal/nodepool"
)

func TestPoolDualGateRateAndInFlight(t *testing.T) {
	now := time.Unix(1000, 0)
	p := nodepool.New(
		[]nodepool.Input[string]{
			{ID: "n1", Target: "http://n1"},
		},
		nodepool.WithRatePerNode[string](1),
		nodepool.WithMaxInFlight[string](2),
		nodepool.WithNowFunc[string](func() time.Time { return now }),
	)
	defer p.Close()

	h1, nextReady, ok := p.TryAcquire(now, nil)
	require.True(t, ok)
	assert.True(t, nextReady.IsZero())
	assert.Equal(t, "http://n1", h1.Target())

	// Same timestamp must be rejected by strict 1 req/s spacing.
	_, nextReady, ok = p.TryAcquire(now, nil)
	require.False(t, ok)
	assert.Equal(t, now.Add(time.Second), nextReady)

	// After 1 second, second in-flight slot is allowed.
	now = now.Add(time.Second)
	h2, _, ok := p.TryAcquire(now, nil)
	require.True(t, ok)

	// After another second, maxInFlight=2 blocks a third concurrent call.
	now = now.Add(time.Second)
	_, nextReady, ok = p.TryAcquire(now, nil)
	require.False(t, ok)
	assert.True(t, nextReady.IsZero())

	// Releasing one slot allows a new acquisition.
	h1.Done(false)
	h3, _, ok := p.TryAcquire(now, nil)
	require.True(t, ok)
	h2.Done(false)
	h3.Done(false)
}

func TestPoolZeroRateDisablesNode(t *testing.T) {
	now := time.Unix(1000, 0)
	p := nodepool.New(
		[]nodepool.Input[string]{
			{ID: "n1", Target: "http://n1"},
		},
		nodepool.WithRatePerNode[string](0),
		nodepool.WithNowFunc[string](func() time.Time { return now }),
	)
	defer p.Close()

	_, _, ok := p.TryAcquire(now, nil)
	assert.False(t, ok)
	assert.False(t, p.HasHealthyExcluding(nil))
	assert.Equal(t, 0.0, p.EffectiveRPS(now))
}

func TestPoolEffectiveRPSHangDetection(t *testing.T) {
	now := time.Unix(1000, 0)
	p := nodepool.New(
		[]nodepool.Input[string]{
			{ID: "n1", Target: "http://n1"},
		},
		nodepool.WithRatePerNode[string](1),
		nodepool.WithMaxInFlight[string](2),
		nodepool.WithNowFunc[string](func() time.Time { return now }),
	)
	defer p.Close()

	assert.InDelta(t, 1.0, p.EffectiveRPS(now), 0.001)

	h, _, ok := p.TryAcquire(now, nil)
	require.True(t, ok)

	// After 4s with a hanging request, EffectiveRPS = min(1, 2/4) = 0.5.
	now = now.Add(4 * time.Second)
	assert.InDelta(t, 0.5, p.EffectiveRPS(now), 0.001)

	h.Done(false)
}

func TestPoolBackoffAndHealthProbeRecovery(t *testing.T) {
	var failProbe atomic.Bool
	failProbe.Store(true)

	var capChanges atomic.Int32
	p := nodepool.New(
		[]nodepool.Input[string]{
			{ID: "n1", Target: "http://n1"},
		},
		nodepool.WithRatePerNode[string](1),
		nodepool.WithMaxInFlight[string](2),
		nodepool.WithBackoff[string](15*time.Millisecond, 50*time.Millisecond),
		nodepool.WithHealthCheck[string](
			25*time.Millisecond,
			func(ctx context.Context, target string) error {
				if failProbe.Load() {
					return errors.New("still down")
				}
				return nil
			},
		),
		nodepool.WithOnCapacityChange[string](func() {
			capChanges.Add(1)
		}),
	)
	defer p.Close()

	h, _, ok := p.TryAcquire(time.Now(), nil)
	require.True(t, ok)
	h.Done(true)

	assert.False(t, p.HasHealthyExcluding(nil))
	assert.Equal(t, int32(1), capChanges.Load())

	// Allow probe to succeed on subsequent cooldown expiry.
	failProbe.Store(false)
	require.Eventually(t, func() bool {
		return p.HasHealthyExcluding(nil)
	}, 2*time.Second, 10*time.Millisecond)
	assert.GreaterOrEqual(t, capChanges.Load(), int32(2))
}
