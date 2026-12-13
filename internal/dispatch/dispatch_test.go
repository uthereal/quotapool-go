package dispatch_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/uthereal/quotapool-go/internal/dispatch"
)

func TestSchedulerTwoBandPriorityAndEDF(t *testing.T) {
	var allow atomic.Bool
	var mu sync.Mutex
	var order []string
	var nextToken atomic.Int32

	sched := dispatch.New[int, string, int](
		func(now time.Time, tag string, exclude map[string]struct{}) (
			int, time.Time, bool,
		) {
			if !allow.Load() {
				return 0, time.Time{}, false
			}
			// Grant one token per Notify call.
			if nextToken.Add(-1) < 0 {
				nextToken.Store(0)
				return 0, time.Time{}, false
			}
			return 1, time.Time{}, true
		},
	)
	defer sched.Close()

	base := time.Now()
	specs := []struct {
		name string
		req  dispatch.Request[int, string]
	}{
		{
			name: "opportunistic-t0",
			req: dispatch.Request[int, string]{
				Tier:      0,
				InProfile: false,
				Deadline:  base.Add(5 * time.Second),
			},
		},
		{
			name: "inprofile-t1-late",
			req: dispatch.Request[int, string]{
				Tier:      1,
				InProfile: true,
				Deadline:  base.Add(20 * time.Second),
			},
		},
		{
			name: "inprofile-t1-early",
			req: dispatch.Request[int, string]{
				Tier:      1,
				InProfile: true,
				Deadline:  base.Add(10 * time.Second),
			},
		},
		{
			name: "inprofile-t0",
			req: dispatch.Request[int, string]{
				Tier:      0,
				InProfile: true,
				Deadline:  base.Add(30 * time.Second),
			},
		},
	}

	var wg sync.WaitGroup
	for _, s := range specs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := sched.Acquire(context.Background(), s.req)
			require.NoError(t, err)
			mu.Lock()
			order = append(order, s.name)
			mu.Unlock()
		}()
	}

	// Give goroutines time to enqueue while gate is closed.
	time.Sleep(40 * time.Millisecond)

	allow.Store(true)
	for range specs {
		nextToken.Store(1)
		sched.Notify()
		time.Sleep(15 * time.Millisecond)
	}
	wg.Wait()

	assert.Equal(t, []string{
		"inprofile-t0",
		"inprofile-t1-early",
		"inprofile-t1-late",
		"opportunistic-t0",
	}, order)
}

func TestSchedulerTimerWakeupAndCancel(t *testing.T) {
	readyAt := time.Now().Add(40 * time.Millisecond)
	sched := dispatch.New[int, string, string](
		func(now time.Time, tag string, exclude map[string]struct{}) (
			string, time.Time, bool,
		) {
			if now.Before(readyAt) {
				return "", readyAt, false
			}
			return tag, time.Time{}, true
		},
	)
	defer sched.Close()

	ctxTimeout, cancelTimeout := context.WithTimeout(
		context.Background(), time.Second,
	)
	defer cancelTimeout()

	got, err := sched.Acquire(ctxTimeout, dispatch.Request[int, string]{
		Tier:      0,
		Tag:       "global",
		InProfile: true,
		Deadline:  time.Now().Add(time.Second),
	})
	require.NoError(t, err)
	assert.Equal(t, "global", got)

	// Cancelled context must fail immediately.
	ctxCancelled, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = sched.Acquire(ctxCancelled, dispatch.Request[int, string]{})
	require.ErrorIs(t, err, context.Canceled)
}
