package dispatch

import (
	"container/heap"
	"context"
	"sync"
	"time"
)

// Scheduler dispatches requests in two-band priority and EDF order.
type Scheduler[T ~int, K comparable, H any] struct {
	acquire AcquireFunc[H, K]
	nowFn   func() time.Time

	mu       sync.Mutex
	queue    itemHeap[T, K, H]
	nextSeq  uint64
	closed   bool
	wakeCh   chan struct{}
	stopCh   chan struct{}
	loopDone chan struct{}
}

// queuedItem represents a pending Acquire call waiting in the priority heap.
type queuedItem[T ~int, K comparable, H any] struct {
	ctx   context.Context
	req   Request[T, K]
	seq   uint64
	index int
	done  chan dispatchResult[H]
}

// dispatchResult delivers either an acquired handle or a terminal error.
type dispatchResult[H any] struct {
	handle H
	err    error
}

// itemHeap implements container/heap.Interface for queuedItem pointers.
type itemHeap[T ~int, K comparable, H any] []*queuedItem[T, K, H]

// New constructs and starts a Scheduler backed by acquire.
func New[T ~int, K comparable, H any](
	acquire AcquireFunc[H, K], opts ...Option[T, K, H],
) *Scheduler[T, K, H] {
	s := &Scheduler[T, K, H]{
		acquire:  acquire,
		nowFn:    time.Now,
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
func (s *Scheduler[T, K, H]) Acquire(
	ctx context.Context, req Request[T, K],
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
	item := &queuedItem[T, K, H]{
		ctx:   ctx,
		req:   req,
		seq:   s.nextSeq,
		index: -1,
		done:  make(chan dispatchResult[H], 1),
	}
	heap.Push(&s.queue, item)
	s.mu.Unlock()

	s.Notify()

	select {
	case res := <-item.done:
		return res.handle, res.err
	case <-ctx.Done():
		s.mu.Lock()
		inHeap := item.index >= 0 && item.index < len(s.queue) &&
			s.queue[item.index] == item
		if inHeap {
			heap.Remove(&s.queue, item.index)
		}
		s.mu.Unlock()
		if !inHeap {
			res := <-item.done
			return res.handle, res.err
		}
		return zero, context.Cause(ctx)
	}
}

// Notify wakes the background drain loop without blocking.
func (s *Scheduler[T, K, H]) Notify() {
	select {
	case s.wakeCh <- struct{}{}:
	default:
	}
}

// Close shuts down the scheduler and rejects all pending Acquire calls.
func (s *Scheduler[T, K, H]) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	for len(s.queue) > 0 {
		item := heap.Pop(&s.queue).(*queuedItem[T, K, H])
		item.done <- dispatchResult[H]{err: ErrClosed}
	}
	s.mu.Unlock()

	close(s.stopCh)
	<-s.loopDone
}

// run executes the single-timer non-spinning dispatch loop.
func (s *Scheduler[T, K, H]) run() {
	defer close(s.loopDone)

	var timer *time.Timer
	var timerC <-chan time.Time
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	resetWake := func(nextWake time.Time) {
		if nextWake.IsZero() {
			return
		}
		delay := max(nextWake.Sub(s.nowFn()), time.Millisecond)
		if timer == nil {
			timer = time.NewTimer(delay)
		} else {
			timer.Reset(delay)
		}
		timerC = timer.C
	}

	for {
		select {
		case <-s.stopCh:
			return
		case <-s.wakeCh:
			if timer != nil {
				timer.Stop()
				timerC = nil
			}
			resetWake(s.drain())
		case <-timerC:
			timerC = nil
			resetWake(s.drain())
		}
	}
}

// drain pops items in priority order, dispatching any with a ready resource.
func (s *Scheduler[T, K, H]) drain() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed || len(s.queue) == 0 {
		return time.Time{}
	}

	now := s.nowFn()
	var deferred []*queuedItem[T, K, H]
	var earliestNext time.Time

	for len(s.queue) > 0 {
		item := heap.Pop(&s.queue).(*queuedItem[T, K, H])
		if item.ctx.Err() != nil {
			item.done <- dispatchResult[H]{err: context.Cause(item.ctx)}
			continue
		}

		handle, nextReady, acquired := s.acquire(
			now, item.req.Tag, item.req.Exclude,
		)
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
		heap.Push(&s.queue, item)
	}
	return earliestNext
}

// Len returns the number of queued items in the heap.
func (h itemHeap[T, K, H]) Len() int {
	return len(h)
}

// Less reports whether item i sorts before item j.
func (h itemHeap[T, K, H]) Less(i int, j int) bool {
	return compareItems(h[i], h[j])
}

// Swap exchanges items i and j and updates their tracked heap indices.
func (h itemHeap[T, K, H]) Swap(i int, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

// Push appends x to the heap slice and records its index.
func (h *itemHeap[T, K, H]) Push(x any) {
	item := x.(*queuedItem[T, K, H])
	item.index = len(*h)
	*h = append(*h, item)
}

// Pop removes and returns the last item in the heap slice.
func (h *itemHeap[T, K, H]) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.index = -1
	*h = old[:n-1]
	return item
}

// compareItems orders requests by inProfile, tier ascending, then EDF.
func compareItems[T ~int, K comparable, H any](
	a *queuedItem[T, K, H], b *queuedItem[T, K, H],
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
