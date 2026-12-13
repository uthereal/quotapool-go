package lease_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/uthereal/quotapool-go/internal/lease"
)

func TestManagerAdmissionHeadroomAndPreemption(t *testing.T) {
	now := time.Unix(1000, 0)
	mgr := lease.NewManager[int, string](
		func(time.Time, string) lease.TagCapacity {
			return lease.TagCapacity{
				TotalNodes:   5,
				AliveNodes:   5,
				EffectiveRPS: 5.0,
			}
		},
		lease.WithTierHeadroom[int, string](1, 1.0),
		lease.WithTierHeadroom[int, string](2, 2.0),
		lease.WithNowFunc[int, string](func() time.Time { return now }),
	)
	defer mgr.Close()

	ctx := context.Background()

	// Tier 2 needs 2.0 headroom -> max available is 3.0.
	l2, err := mgr.Acquire(ctx, lease.Spec[int, string]{
		Tier:              2,
		EstimatedRequests: 30,
		Deadline:          now.Add(10 * time.Second),
	})
	require.NoError(t, err)
	defer l2.Close()

	// Another tier 2 job requesting 1.0 RPS must fail (3.0+1.0 > 5.0-2.0).
	_, err = mgr.Acquire(ctx, lease.Spec[int, string]{
		Tier:              2,
		EstimatedRequests: 10,
		Deadline:          now.Add(10 * time.Second),
	})
	require.ErrorIs(t, err, lease.ErrCapacityInsufficient)

	// Top tier (0) requesting 3.0 RPS preempts tier 2 to fit in 5.0 RPS.
	l0, err := mgr.Acquire(ctx, lease.Spec[int, string]{
		Tier:              0,
		EstimatedRequests: 30,
		Deadline:          now.Add(10 * time.Second),
	})
	require.NoError(t, err)
	defer l0.Close()

	require.ErrorIs(t, context.Cause(l2.Context()), lease.ErrShedPreempted)
}

func TestManagerAdjustSunkCostAndRenew(t *testing.T) {
	now := time.Unix(1000, 0)
	mgr := lease.NewManager[int, string](
		func(time.Time, string) lease.TagCapacity {
			return lease.TagCapacity{
				TotalNodes:   4,
				AliveNodes:   4,
				EffectiveRPS: 4.0,
			}
		},
		lease.WithTierHeadroom[int, string](1, 1.0),
		lease.WithNowFunc[int, string](func() time.Time { return now }),
	)
	defer mgr.Close()

	ctx := context.Background()

	l1, err := mgr.Acquire(ctx, lease.Spec[int, string]{
		Tier:              1,
		EstimatedRequests: 20,
		Deadline:          now.Add(10 * time.Second),
	})
	require.NoError(t, err)
	defer l1.Close()

	l2, err := mgr.Acquire(ctx, lease.Spec[int, string]{
		Tier:              2,
		EstimatedRequests: 20,
		Deadline:          now.Add(10 * time.Second),
	})
	require.NoError(t, err)
	defer l2.Close()

	// Sunk-cost top-up on l1 (from 2.0 to 3.5 RPS) preempts lower tier l2.
	err = l1.Adjust(35)
	require.NoError(t, err)
	require.ErrorIs(t, context.Cause(l2.Context()), lease.ErrShedPreempted)

	// Renew l1 atomically for a new window within headroom (3.0 <= 4.0-1.0).
	err = l1.Renew(lease.Spec[int, string]{
		Tier:              1,
		EstimatedRequests: 30,
		Deadline:          now.Add(10 * time.Second),
	})
	require.NoError(t, err)
	committed, _ := mgr.Stats()
	assert.InDelta(t, 3.0, committed, 0.001)

	err = l1.Renew(lease.Spec[int, string]{Tier: 1, EstimatedRequests: 10})
	require.ErrorIs(t, err, lease.ErrInvalidDeadline)

	_, err = mgr.Acquire(ctx, lease.Spec[int, string]{
		Tier:              1,
		EstimatedRequests: 10,
	})
	require.ErrorIs(t, err, lease.ErrInvalidDeadline)
}

func TestManagerRebalanceShedsHighestTierAndMostRemaining(t *testing.T) {
	now := time.Unix(1000, 0)
	var capRPS atomic.Int64
	capRPS.Store(6)

	mgr := lease.NewManager[int, string](
		func(time.Time, string) lease.TagCapacity {
			v := int(capRPS.Load())
			return lease.TagCapacity{
				TotalNodes:   6,
				AliveNodes:   v,
				EffectiveRPS: float64(v),
			}
		},
		lease.WithNowFunc[int, string](func() time.Time { return now }),
	)
	defer mgr.Close()

	ctx := context.Background()

	l0, err := mgr.Acquire(ctx, lease.Spec[int, string]{
		Tier:              0,
		EstimatedRequests: 20,
		Deadline:          now.Add(10 * time.Second),
	})
	require.NoError(t, err)
	defer l0.Close()

	l1AlmostDone, err := mgr.Acquire(ctx, lease.Spec[int, string]{
		Tier:              1,
		EstimatedRequests: 10,
		Deadline:          now.Add(10 * time.Second),
	})
	require.NoError(t, err)
	defer l1AlmostDone.Close()

	l1JustStarted, err := mgr.Acquire(ctx, lease.Spec[int, string]{
		Tier:              1,
		EstimatedRequests: 30,
		Deadline:          now.Add(10 * time.Second),
	})
	require.NoError(t, err)
	defer l1JustStarted.Close()

	// Drop capacity from 6.0 to 3.0 -> l1JustStarted (3.0 RPS) must be shed,
	// preserving l0 (2.0 RPS) and l1AlmostDone (1.0 RPS).
	capRPS.Store(3)
	mgr.Rebalance()

	assert.NoError(t, l0.Context().Err())
	assert.NoError(t, l1AlmostDone.Context().Err())
	require.ErrorIs(
		t, context.Cause(l1JustStarted.Context()), lease.ErrShedCapacityDrop,
	)
}

func TestManagerWaitlistWakesOnRelease(t *testing.T) {
	now := time.Unix(1000, 0)
	mgr := lease.NewManager[int, string](
		func(time.Time, string) lease.TagCapacity {
			return lease.TagCapacity{
				TotalNodes:   2,
				AliveNodes:   2,
				EffectiveRPS: 2.0,
			}
		},
		lease.WithNowFunc[int, string](func() time.Time { return now }),
	)
	defer mgr.Close()

	ctx := context.Background()
	l1, err := mgr.Acquire(ctx, lease.Spec[int, string]{
		Tier:              1,
		EstimatedRequests: 20,
		Deadline:          now.Add(10 * time.Second),
	})
	require.NoError(t, err)

	go func() {
		time.Sleep(30 * time.Millisecond)
		l1.Close()
	}()

	l2, err := mgr.Acquire(ctx, lease.Spec[int, string]{
		Tier:              1,
		EstimatedRequests: 20,
		Deadline:          now.Add(10 * time.Second),
		MaxWait:           500 * time.Millisecond,
	})
	require.NoError(t, err)
	defer l2.Close()

	committed, active := mgr.Stats()
	assert.InDelta(t, 2.0, committed, 0.001)
	assert.Equal(t, 1, active)
}

func TestManagerTagAdmissionAndHealthWait(t *testing.T) {
	now := time.Unix(1000, 0)
	var globalAlive atomic.Int64
	globalAlive.Store(0)

	mgr := lease.NewManager[int, string](
		func(_ time.Time, tag string) lease.TagCapacity {
			switch tag {
			case "missing":
				return lease.TagCapacity{}
			case "global":
				alive := int(globalAlive.Load())
				return lease.TagCapacity{
					TotalNodes:   1,
					AliveNodes:   alive,
					EffectiveRPS: float64(alive),
				}
			default:
				return lease.TagCapacity{
					TotalNodes:   1,
					AliveNodes:   1,
					EffectiveRPS: 1.0,
				}
			}
		},
		lease.WithNowFunc[int, string](func() time.Time { return now }),
	)
	defer mgr.Close()

	ctx := context.Background()

	// Zero total nodes for tag must immediately return ErrNoHealthyNodes
	// even when MaxWait is positive.
	_, err := mgr.Acquire(ctx, lease.Spec[int, string]{
		Tier:              0,
		Tag:               "missing",
		EstimatedRequests: 5,
		Deadline:          now.Add(10 * time.Second),
		MaxWait:           500 * time.Millisecond,
	})
	require.ErrorIs(t, err, lease.ErrNoHealthyNodes)

	// Zero alive nodes with MaxWait == 0 returns ErrNoHealthyNodes.
	_, err = mgr.Acquire(ctx, lease.Spec[int, string]{
		Tier:              0,
		Tag:               "global",
		EstimatedRequests: 5,
		Deadline:          now.Add(10 * time.Second),
	})
	require.ErrorIs(t, err, lease.ErrNoHealthyNodes)

	// Zero alive nodes with MaxWait > 0 waits until node recovers.
	go func() {
		time.Sleep(30 * time.Millisecond)
		globalAlive.Store(1)
		mgr.Rebalance()
	}()

	l, err := mgr.Acquire(ctx, lease.Spec[int, string]{
		Tier:              0,
		Tag:               "global",
		EstimatedRequests: 5,
		Deadline:          now.Add(10 * time.Second),
		MaxWait:           500 * time.Millisecond,
	})
	require.NoError(t, err)
	assert.Equal(t, "global", l.Tag())
	l.Close()
}
