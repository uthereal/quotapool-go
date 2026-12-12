package dispatch

import (
	"context"
	"sync"
	"time"

	"github.com/uthereal/quotapool-go/internal/priorityqueue"
)

// Scheduler dispatches requests in two-band priority and EDF order.
type Scheduler[T ~int, H any] struct {
	acquire AcquireFunc[H]
	nowFn   func() time.Time

	mu       sync.Mutex
	queue    *priorityqueue.Queue[*queuedItem[T, H]]
	nextSeq  uint64
	closed   bool
	wakeCh   chan struct{}
	stopCh   chan struct{}
	loopDone chan struct{}
}

// queuedItem represents a pending Acquire call waiting in the priority heap.
type queuedItem[T ~int, H any] struct {
	ctx  context.Context
	req  Request[T]
	seq  uint64
	done chan dispatchResult[H]
}

// dispatchResult delivers either an acquired handle or a terminal error.
type dispatchResult[H any] struct {
	handle H
	err    error
}

// New constructs and starts a Scheduler backed by acquire.
func New[T ~int, H any](
	acquire AcquireFunc[H], opts ...Option[T, H],
) *Scheduler[T, H] {
	s := &Scheduler[T, H]{
		acquire:  acquire,
		nowFn:    time.Now,
		queue:    priorityqueue.New(compareItems[T, H]),
		wakeCh:   make(chan struct{}, 1),
		stopCh:   make(chan struct{}),
		loopDone: make(chan struct{}),
	}
	for _, opt := range opts {
		opt(s)
	}
	go s.run()
	return s
}

// Acquire enqueues req and waits until a handle is granted or ctx ends.
func (s *Scheduler[T, H]) Acquire(
	ctx context.Context, req Request[T],
) (H, error) {
	var zero H
	err := ctx.Err()
	if err != nil {
		return zero, context.Cause(ctx)
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return zero, ErrClosed
	}

	s.nextSeq++
	item := &queuedItem[T, H]{
		ctx:  ctx,
		req:  req,
		seq:  s.nextSeq,
		done: make(chan dispatchResult[H], 1),
	}
	entry := s.queue.Push(item)
	s.mu.Unlock()

	s.Notify()

	select {
	case res := <-item.done:
		return res.handle, res.err
	case <-ctx.Done():
		s.mu.Lock()
		removed := s.queue.Remove(entry)
		s.mu.Unlock()
		if !removed {
			res := <-item.done
			return res.handle, res.err
		}
		return zero, context.Cause(ctx)
	}
}

// Notify wakes the background drain loop without blocking.
func (s *Scheduler[T, H]) Notify() {
	select {
	case s.wakeCh <- struct{}{}:
	default:
	}
}

// Close shuts down the scheduler and rejects all pending Acquire calls.
func (s *Scheduler[T, H]) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	for s.queue.Len() > 0 {
		item, ok := s.queue.Pop()
		if ok {
			item.done <- dispatchResult[H]{err: ErrClosed}
		}
	}
	s.mu.Unlock()

	close(s.stopCh)
	<-s.loopDone
}

// run executes the single-timer non-spinning dispatch loop.
func (s *Scheduler[T, H]) run() {
	defer close(s.loopDone)

	var timer *time.Timer
	var timerC <-chan time.Time

	stopTimer := func() {
		if timer == nil {
			return
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timerC = nil
	}
	defer stopTimer()

	for {
		select {
		case <-s.stopCh:
			return
		case <-s.wakeCh:
			stopTimer()
			nextWake := s.drain()
			if !nextWake.IsZero() {
				delay := nextWake.Sub(s.nowFn())
				if delay <= 0 {
					delay = time.Millisecond
				}
				if timer == nil {
					timer = time.NewTimer(delay)
				} else {
					timer.Reset(delay)
				}
				timerC = timer.C
			}
		case <-timerC:
			timerC = nil
			nextWake := s.drain()
			if !nextWake.IsZero() {
				delay := nextWake.Sub(s.nowFn())
				if delay <= 0 {
					delay = time.Millisecond
				}
				timer.Reset(delay)
				timerC = timer.C
			}
		}
	}
}

// drain pops items in priority order, dispatching any with a ready resource.
func (s *Scheduler[T, H]) drain() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed || s.queue.Len() == 0 {
		return time.Time{}
	}

	now := s.nowFn()
	var deferred []*queuedItem[T, H]
	var earliestNext time.Time

	for s.queue.Len() > 0 {
		item, ok := s.queue.Pop()
		if !ok {
			break
		}
		if item.ctx.Err() != nil {
			item.done <- dispatchResult[H]{err: context.Cause(item.ctx)}
			continue
		}

		handle, nextReady, acquired := s.acquire(now, item.req.Exclude)
		if acquired {
			item.done <- dispatchResult[H]{handle: handle}
			continue
		}

		if !nextReady.IsZero() &&
			(earliestNext.IsZero() || nextReady.Before(earliestNext)) {
			earliestNext = nextReady
		}
		deferred = append(deferred, item)
	}

	for _, item := range deferred {
		s.queue.Push(item)
	}
	return earliestNext
}

// compareItems orders requests by inProfile, tier ascending, then EDF.
func compareItems[T ~int, H any](
	a *queuedItem[T, H], b *queuedItem[T, H],
) bool {
	if a.req.InProfile != b.req.InProfile {
		return a.req.InProfile
	}
	if a.req.Tier != b.req.Tier {
		return a.req.Tier < b.req.Tier
	}
	if !a.req.Deadline.Equal(b.req.Deadline) {
		return a.req.Deadline.Before(b.req.Deadline)
	}
	return a.seq < b.seq
}
