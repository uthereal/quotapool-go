package lease

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"
)

// Manager controls tiered lease admission, waitlist wakeup, and shedding.
type Manager[T ~int] struct {
	capacityFn        func(now time.Time) float64
	mapTierToHeadroom map[T]float64
	nowFn             func() time.Time

	mu           sync.Mutex
	nextID       uint64
	mapIDToLease map[uint64]*Lease[T]
	waitlist     []*waiter[T]
	closed       bool
}

// Lease represents an admitted quota reservation for a multi-request job.
type Lease[T ~int] struct {
	id        uint64
	manager   *Manager[T]
	ctx       context.Context
	cancel    context.CancelCauseFunc
	tier      T
	remaining atomic.Uint32

	mu           sync.Mutex
	deadline     time.Time
	reservedRate float64
	inProfileLim *rate.Limiter
	closed       bool
}

// waiter holds a pending Acquire request blocked on capacity availability.
type waiter[T ~int] struct {
	spec  Spec[T]
	ready chan *Lease[T]
}

// NewManager constructs a Manager backed by capacityFn and options.
func NewManager[T ~int](
	capacityFn func(now time.Time) float64, opts ...Option[T],
) *Manager[T] {
	m := &Manager[T]{
		capacityFn:        capacityFn,
		mapTierToHeadroom: make(map[T]float64),
		nowFn:             time.Now,
		mapIDToLease:      make(map[uint64]*Lease[T]),
	}
	for _, opt := range opts {
		opt(m)
	}
	return m
}

// Acquire reserves rate capacity for spec or waits up to spec.MaxWait.
func (m *Manager[T]) Acquire(
	ctx context.Context, spec Spec[T],
) (*Lease[T], error) {
	err := ctx.Err()
	if err != nil {
		return nil, err
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, ErrPoolClosed
	}

	now := m.nowFn()
	need := requiredRate(spec.EstimatedRequests, spec.Deadline, now)
	admitted, ok := m.tryAdmitLocked(spec, need, now)
	if ok {
		m.mu.Unlock()
		return admitted, nil
	}

	if spec.MaxWait <= 0 {
		m.mu.Unlock()
		return nil, ErrCapacityInsufficient
	}

	w := &waiter[T]{
		spec:  spec,
		ready: make(chan *Lease[T], 1),
	}
	m.waitlist = append(m.waitlist, w)
	m.sortWaitlistLocked()
	m.mu.Unlock()

	timer := time.NewTimer(spec.MaxWait)
	defer timer.Stop()

	select {
	case l, open := <-w.ready:
		if !open {
			return nil, ErrPoolClosed
		}
		return l, nil
	case <-timer.C:
		m.removeWaiter(w)
		select {
		case l, open := <-w.ready:
			if open {
				return l, nil
			}
			return nil, ErrPoolClosed
		default:
			return nil, ErrWaitTimeout
		}
	case <-ctx.Done():
		m.removeWaiter(w)
		select {
		case l, open := <-w.ready:
			if open {
				l.Close()
			}
		default:
		}
		return nil, ctx.Err()
	}
}

// Rebalance sheds excess lower-tier leases on drops or wakes waiters on gains.
func (m *Manager[T]) Rebalance() {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		return
	}

	now := m.nowFn()
	capRPS := m.capacityFn(now)

	var active []*Lease[T]
	var committed float64
	for _, l := range m.mapIDToLease {
		l.mu.Lock()
		if !l.closed {
			rateNeed := requiredRate(l.remaining.Load(), l.deadline, now)
			l.setReservedRateLocked(rateNeed)
			committed += l.reservedRate
			active = append(active, l)
		}
		l.mu.Unlock()
	}

	if committed <= capRPS {
		m.wakeWaitlistLocked(now)
		return
	}

	// Shed highest numeric tier first, then most remaining work first.
	slices.SortFunc(active, compareShedOrder[T])
	for _, l := range active {
		if committed <= capRPS {
			break
		}
		l.mu.Lock()
		committed -= l.reservedRate
		l.closed = true
		l.mu.Unlock()
		delete(m.mapIDToLease, l.id)
		l.cancel(ErrShedCapacityDrop)
	}
}

// Stats returns the total committed RPS and count of active leases.
func (m *Manager[T]) Stats() (float64, int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.committedRateLocked(), len(m.mapIDToLease)
}

// Close cancels all active leases and rejects all waiting acquisitions.
func (m *Manager[T]) Close() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true

	active := make([]*Lease[T], 0, len(m.mapIDToLease))
	for id, l := range m.mapIDToLease {
		l.mu.Lock()
		l.closed = true
		l.mu.Unlock()
		active = append(active, l)
		delete(m.mapIDToLease, id)
	}

	waiters := m.waitlist
	m.waitlist = nil
	m.mu.Unlock()

	for _, l := range active {
		l.cancel(ErrPoolClosed)
	}
	for _, w := range waiters {
		close(w.ready)
	}
}

// Context returns the lease context cancelled on shed or Close.
func (l *Lease[T]) Context() context.Context {
	return l.ctx
}

// Tier returns the priority tier assigned to the lease.
func (l *Lease[T]) Tier() T {
	return l.tier
}

// Deadline returns the current completion deadline for the lease.
func (l *Lease[T]) Deadline() time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.deadline
}

// Remaining returns the estimated remaining request count for the lease.
func (l *Lease[T]) Remaining() uint32 {
	return l.remaining.Load()
}

// ConsumeInProfile reports whether the next request fits in guaranteed pace.
func (l *Lease[T]) ConsumeInProfile() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.inProfileLim == nil {
		return false
	}
	return l.inProfileLim.AllowN(l.manager.nowFn(), 1)
}

// RecordSuccess decrements the remaining request counter without underflow.
func (l *Lease[T]) RecordSuccess() {
	for {
		cur := l.remaining.Load()
		if cur == 0 {
			return
		}
		if l.remaining.CompareAndSwap(cur, cur-1) {
			return
		}
	}
}

// Adjust updates remaining requests with sunk-cost protection.
func (l *Lease[T]) Adjust(remaining uint32) error {
	m := l.manager
	m.mu.Lock()
	defer m.mu.Unlock()

	err := l.inactiveErrLocked()
	if err != nil {
		return err
	}

	now := m.nowFn()
	l.mu.Lock()
	deadline := l.deadline
	oldRate := l.reservedRate
	l.mu.Unlock()

	newRate := requiredRate(remaining, deadline, now)
	delta := newRate - oldRate

	if delta <= 0 {
		l.remaining.Store(remaining)
		l.mu.Lock()
		l.setReservedRateLocked(newRate)
		l.mu.Unlock()
		m.wakeWaitlistLocked(now)
		return nil
	}

	capRPS := m.capacityFn(now)
	committed := m.committedRateLocked()
	if committed+delta <= capRPS {
		l.remaining.Store(remaining)
		l.mu.Lock()
		l.setReservedRateLocked(newRate)
		l.mu.Unlock()
		return nil
	}

	deficit := (committed + delta) - capRPS
	preempted := m.shedLowerTiersLocked(l.tier, deficit, ErrShedPreempted)
	if !preempted {
		return ErrCapacityInsufficient
	}

	l.remaining.Store(remaining)
	l.mu.Lock()
	l.setReservedRateLocked(newRate)
	l.mu.Unlock()
	return nil
}

// Renew atomically rolls the lease into a new cycle without releasing its slot.
func (l *Lease[T]) Renew(spec Spec[T]) error {
	m := l.manager
	m.mu.Lock()
	defer m.mu.Unlock()

	err := l.inactiveErrLocked()
	if err != nil {
		return err
	}

	now := m.nowFn()
	newRate := requiredRate(spec.EstimatedRequests, spec.Deadline, now)

	l.mu.Lock()
	oldRate := l.reservedRate
	l.mu.Unlock()

	delta := newRate - oldRate
	capRPS := m.capacityFn(now)
	headroom := m.mapTierToHeadroom[l.tier]
	committed := m.committedRateLocked()

	if committed+delta > capRPS-headroom {
		if l.tier != 0 {
			return ErrCapacityInsufficient
		}
		deficit := (committed + delta) - capRPS
		if deficit > 0 {
			ok := m.shedLowerTiersLocked(l.tier, deficit, ErrShedPreempted)
			if !ok {
				return ErrCapacityInsufficient
			}
		}
	}

	l.remaining.Store(spec.EstimatedRequests)
	l.mu.Lock()
	l.deadline = spec.Deadline
	l.setReservedRateLocked(newRate)
	l.mu.Unlock()

	if delta < 0 {
		m.wakeWaitlistLocked(now)
	}
	return nil
}

// Close releases the lease reservation and wakes waiting acquisitions.
func (l *Lease[T]) Close() {
	m := l.manager
	m.mu.Lock()
	l.mu.Lock()
	alreadyClosed := l.closed
	l.closed = true
	l.mu.Unlock()

	if alreadyClosed {
		m.mu.Unlock()
		return
	}

	delete(m.mapIDToLease, l.id)
	m.wakeWaitlistLocked(m.nowFn())
	m.mu.Unlock()

	l.cancel(nil)
}

// tryAdmitLocked admits spec if headroom permits or top-tier preemption fits.
func (m *Manager[T]) tryAdmitLocked(
	spec Spec[T], need float64, now time.Time,
) (*Lease[T], bool) {
	capRPS := m.capacityFn(now)
	headroom := m.mapTierToHeadroom[spec.Tier]
	committed := m.committedRateLocked()

	if committed+need <= capRPS-headroom {
		return m.createLeaseLocked(spec, need), true
	}

	if spec.Tier == 0 && need <= capRPS {
		deficit := (committed + need) - capRPS
		if m.shedLowerTiersLocked(spec.Tier, deficit, ErrShedPreempted) {
			return m.createLeaseLocked(spec, need), true
		}
	}
	return nil, false
}

// createLeaseLocked instantiates and registers a new active Lease.
func (m *Manager[T]) createLeaseLocked(
	spec Spec[T], need float64,
) *Lease[T] {
	m.nextID++
	ctxLease, cancelLease := context.WithCancelCause(context.Background())

	l := &Lease[T]{
		id:       m.nextID,
		manager:  m,
		ctx:      ctxLease,
		cancel:   cancelLease,
		tier:     spec.Tier,
		deadline: spec.Deadline,
	}
	l.remaining.Store(spec.EstimatedRequests)
	l.setReservedRateLocked(need)

	m.mapIDToLease[l.id] = l
	return l
}

// shedLowerTiersLocked cancels active leases strictly below tier until deficit
// is reclaimed.
func (m *Manager[T]) shedLowerTiersLocked(
	tier T, deficit float64, cause error,
) bool {
	if deficit <= 0 {
		return true
	}

	var candidates []*Lease[T]
	var available float64
	for _, l := range m.mapIDToLease {
		l.mu.Lock()
		eligible := !l.closed && l.tier > tier
		if eligible {
			available += l.reservedRate
			candidates = append(candidates, l)
		}
		l.mu.Unlock()
	}
	if available < deficit {
		return false
	}

	slices.SortFunc(candidates, compareShedOrder[T])

	var reclaimed float64
	for _, c := range candidates {
		if reclaimed >= deficit {
			break
		}
		c.mu.Lock()
		reclaimed += c.reservedRate
		c.closed = true
		c.mu.Unlock()
		delete(m.mapIDToLease, c.id)
		c.cancel(cause)
	}
	return true
}

// wakeWaitlistLocked admits any waiting requests that now fit in capacity.
func (m *Manager[T]) wakeWaitlistLocked(now time.Time) {
	if len(m.waitlist) == 0 {
		return
	}

	var remaining []*waiter[T]
	for _, w := range m.waitlist {
		need := requiredRate(w.spec.EstimatedRequests, w.spec.Deadline, now)
		admitted, ok := m.tryAdmitLocked(w.spec, need, now)
		if ok {
			w.ready <- admitted
			continue
		}
		remaining = append(remaining, w)
	}
	m.waitlist = remaining
}

// removeWaiter removes w from the waitlist if it is still queued.
func (m *Manager[T]) removeWaiter(w *waiter[T]) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for i, cur := range m.waitlist {
		if cur == w {
			m.waitlist = slices.Delete(m.waitlist, i, i+1)
			return
		}
	}
}

// sortWaitlistLocked orders waiters by tier ascending, then deadline ascending.
func (m *Manager[T]) sortWaitlistLocked() {
	slices.SortFunc(m.waitlist, func(a *waiter[T], b *waiter[T]) int {
		if a.spec.Tier < b.spec.Tier {
			return -1
		}
		if a.spec.Tier > b.spec.Tier {
			return 1
		}
		if a.spec.Deadline.Before(b.spec.Deadline) {
			return -1
		}
		if a.spec.Deadline.After(b.spec.Deadline) {
			return 1
		}
		return 0
	})
}

// committedRateLocked sums the reserved rates of all active leases.
func (m *Manager[T]) committedRateLocked() float64 {
	var total float64
	for _, l := range m.mapIDToLease {
		l.mu.Lock()
		if !l.closed {
			total += l.reservedRate
		}
		l.mu.Unlock()
	}
	return total
}

// inactiveErrLocked returns an error if the lease has been closed or shed.
func (l *Lease[T]) inactiveErrLocked() error {
	l.mu.Lock()
	closed := l.closed
	l.mu.Unlock()

	if closed || l.ctx.Err() != nil {
		cause := context.Cause(l.ctx)
		if cause != nil {
			return cause
		}
		return ErrPoolClosed
	}
	return nil
}

// setReservedRateLocked updates reservedRate and adjusts the in-profile pacer.
func (l *Lease[T]) setReservedRateLocked(newRate float64) {
	l.reservedRate = newRate
	if newRate <= 0 {
		l.inProfileLim = nil
		return
	}
	if l.inProfileLim == nil {
		l.inProfileLim = rate.NewLimiter(rate.Limit(newRate), 1)
		return
	}
	l.inProfileLim.SetLimit(rate.Limit(newRate))
}

// compareShedOrder orders leases for shedding: highest numeric tier first,
// then most remaining work first.
func compareShedOrder[T ~int](a *Lease[T], b *Lease[T]) int {
	if a.tier > b.tier {
		return -1
	}
	if a.tier < b.tier {
		return 1
	}
	aRem := a.remaining.Load()
	bRem := b.remaining.Load()
	if aRem > bRem {
		return -1
	}
	if aRem < bRem {
		return 1
	}
	return 0
}

// requiredRate computes the sustained RPS needed to finish remaining requests.
func requiredRate(remaining uint32, deadline time.Time, now time.Time) float64 {
	if remaining == 0 {
		return 0
	}
	secs := deadline.Sub(now).Seconds()
	if secs <= 0 {
		return float64(remaining)
	}
	return float64(remaining) / secs
}
