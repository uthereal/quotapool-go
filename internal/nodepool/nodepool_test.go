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
		[]nodepool.Input[string, string]{
			{ID: "n1", Target: "http://n1", Tags: []string{"global"}},
		},
		nodepool.WithRatePerNode[string, string](1),
		nodepool.WithMaxInFlight[string, string](2),
		nodepool.WithNowFunc[string, string](func() time.Time { return now }),
	)
	defer p.Close()

	h1, nextReady, ok := p.TryAcquire(now, "", nil)
	require.True(t, ok)
	assert.True(t, nextReady.IsZero())
	assert.Equal(t, "http://n1", h1.Target())

	// Same timestamp must be rejected by strict 1 req/s spacing.
	_, nextReady, ok = p.TryAcquire(now, "global", nil)
	require.False(t, ok)
	assert.Equal(t, now.Add(time.Second), nextReady)

	// After 1 second, second in-flight slot is allowed.
	now = now.Add(time.Second)
	h2, _, ok := p.TryAcquire(now, "global", nil)
	require.True(t, ok)

	// After another second, maxInFlight=2 blocks a third concurrent call.
	now = now.Add(time.Second)
	_, nextReady, ok = p.TryAcquire(now, "", nil)
	require.False(t, ok)
	assert.True(t, nextReady.IsZero())

	// Releasing one slot allows a new acquisition.
	h1.Done(false)
	h3, _, ok := p.TryAcquire(now, "", nil)
	require.True(t, ok)
	h2.Done(false)
	h3.Done(false)
}

func TestPoolTagFilteringAndOverlap(t *testing.T) {
	now := time.Unix(1000, 0)
	p := nodepool.New(
		[]nodepool.Input[string, string]{
			{
				ID:     "n1",
				Target: "http://n1",
				Tags:   []string{"general", "global", "global:match_list"},
			},
			{
				ID:     "n2",
				Target: "http://n2",
				Tags:   []string{"general", "garena"},
			},
		},
		nodepool.WithRatePerNode[string, string](1),
		nodepool.WithMaxInFlight[string, string](2),
		nodepool.WithNowFunc[string, string](func() time.Time { return now }),
	)
	defer p.Close()

	assert.True(t, p.TagsOverlap("global", "global:match_list"))
	assert.True(t, p.TagsOverlap("general", "garena"))
	assert.False(t, p.TagsOverlap("global", "garena"))
	assert.False(t, p.TagsOverlap("global", "nonexistent"))

	// Acquire n1 via "global:match_list".
	h1, _, ok := p.TryAcquire(now, "global:match_list", nil)
	require.True(t, ok)
	assert.Equal(t, "http://n1", h1.Target())

	// Same timestamp on overlapping tag "global" must be rate-limited.
	_, nextReady, ok := p.TryAcquire(now, "global", nil)
	require.False(t, ok)
	assert.Equal(t, now.Add(time.Second), nextReady)

	// Disjoint tag "garena" acquires n2 immediately.
	h2, _, ok := p.TryAcquire(now, "garena", nil)
	require.True(t, ok)
	assert.Equal(t, "http://n2", h2.Target())

	// Nonexistent tag has no healthy nodes and fails immediately.
	assert.False(t, p.HasHealthyExcluding("missing", nil))
	_, nextReady, ok = p.TryAcquire(now, "missing", nil)
	assert.False(t, ok)
	assert.True(t, nextReady.IsZero())

	// StatsForTag reports accurate subset metrics.
	globalStats := p.StatsForTag(now, "global")
	assert.Equal(t, 1, globalStats.TotalNodes)
	assert.Equal(t, 1, globalStats.AliveNodes)
	assert.Equal(t, 1, globalStats.ActiveInFlight)
	assert.InDelta(t, 1.0, globalStats.MaxRPS, 0.001)

	allStats := p.Stats(now)
	assert.Equal(t, 2, allStats.TotalNodes)
	assert.Equal(t, 2, allStats.AliveNodes)
	assert.Equal(t, 2, allStats.ActiveInFlight)

	h1.Done(false)
	h2.Done(false)
}

func TestPoolZeroRateDisablesNode(t *testing.T) {
	now := time.Unix(1000, 0)
	p := nodepool.New(
		[]nodepool.Input[string, string]{
			{ID: "n1", Target: "http://n1"},
		},
		nodepool.WithRatePerNode[string, string](0),
		nodepool.WithNowFunc[string, string](func() time.Time { return now }),
	)
	defer p.Close()

	_, _, ok := p.TryAcquire(now, "", nil)
	assert.False(t, ok)
	assert.False(t, p.HasHealthyExcluding("", nil))
	assert.Equal(t, 0.0, p.EffectiveRPS(now))
}

func TestPoolEffectiveRPSHangDetection(t *testing.T) {
	now := time.Unix(1000, 0)
	p := nodepool.New(
		[]nodepool.Input[string, string]{
			{ID: "n1", Target: "http://n1"},
		},
		nodepool.WithRatePerNode[string, string](1),
		nodepool.WithMaxInFlight[string, string](2),
		nodepool.WithNowFunc[string, string](func() time.Time { return now }),
	)
	defer p.Close()

	assert.InDelta(t, 1.0, p.EffectiveRPS(now), 0.001)

	h, _, ok := p.TryAcquire(now, "", nil)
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
		[]nodepool.Input[string, string]{
			{ID: "n1", Target: "http://n1"},
		},
		nodepool.WithRatePerNode[string, string](1),
		nodepool.WithMaxInFlight[string, string](2),
		nodepool.WithBackoff[string, string](
			15*time.Millisecond, 50*time.Millisecond,
		),
		nodepool.WithHealthCheck[string, string](
			25*time.Millisecond,
			func(ctx context.Context, target string) error {
				if failProbe.Load() {
					return errors.New("still down")
				}
				return nil
			},
		),
		nodepool.WithOnCapacityChange[string, string](func() {
			capChanges.Add(1)
		}),
	)
	defer p.Close()

	h, _, ok := p.TryAcquire(time.Now(), "", nil)
	require.True(t, ok)
	h.Done(true)

	assert.False(t, p.HasHealthyExcluding("", nil))
	assert.Equal(t, int32(1), capChanges.Load())

	// Allow probe to succeed on subsequent cooldown expiry.
	failProbe.Store(false)
	require.Eventually(t, func() bool {
		return p.HasHealthyExcluding("", nil)
	}, 2*time.Second, 10*time.Millisecond)
	assert.GreaterOrEqual(t, capChanges.Load(), int32(2))
}
