package lease

import (
	"context"
	"slices"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// Manager controls tiered lease admission, waitlist wakeup, and shedding.
type Manager[T ~int, K comparable] struct {
	capacityFn        CapacityFunc[K]
	overlapFn         OverlapFunc[K]
	mapTierToHeadroom map[T]float64
	nowFn             func() time.Time

	mu           sync.Mutex
	nextID       uint64
	mapIDToLease map[uint64]*Lease[T, K]
	waitlist     []*waiter[T, K]
	closed       bool
}

// Lease represents an admitted quota reservation for a multi-request job.
type Lease[T ~int, K comparable] struct {
	id           uint64
	manager      *Manager[T, K]
	ctx          context.Context
	cancel       context.CancelCauseFunc
	tier         T
	tag          K
	remaining    uint32
	deadline     time.Time
	reservedRate float64
	inProfileLim *rate.Limiter
	closed       bool
}

// waiter holds a pending Acquire request blocked on capacity availability.
type waiter[T ~int, K comparable] struct {
	spec  Spec[T, K]
	ready chan *Lease[T, K]
}

// NewManager constructs a Manager backed by capacityFn and options.
func NewManager[T ~int, K comparable](
	capacityFn CapacityFunc[K], opts ...Option[T, K],
) *Manager[T, K] {
	m := &Manager[T, K]{
		capacityFn:        capacityFn,
		overlapFn:         defaultOverlap[K],
		mapTierToHeadroom: make(map[T]float64),
		nowFn:             time.Now,
		mapIDToLease:      make(map[uint64]*Lease[T, K]),
	}
	for _, opt := range opts {
		opt(m)
	}
	return m
}

// Acquire reserves rate capacity for spec or waits up to spec.MaxWait.
func (m *Manager[T, K]) Acquire(
	ctx context.Context, spec Spec[T, K],
) (*Lease[T, K], error) {
	if spec.Deadline.IsZero() {
		return nil, ErrInvalidDeadline
	}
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
	capInfo := m.capacityFn(now, spec.Tag)
	if capInfo.TotalNodes == 0 {
		m.mu.Unlock()
		return nil, ErrNoHealthyNodes
	}

	if capInfo.AliveNodes > 0 {
		need := requiredRate(spec.EstimatedRequests, spec.Deadline, now)
		admitted, ok := m.tryAdmitLocked(spec, need, capInfo)
		if ok {
			m.mu.Unlock()
			return admitted, nil
		}
	}

	if spec.MaxWait <= 0 {
		m.mu.Unlock()
		if capInfo.AliveNodes == 0 {
			return nil, ErrNoHealthyNodes
		}
		return nil, ErrCapacityInsufficient
	}

	w := &waiter[T, K]{
		spec:  spec,
		ready: make(chan *Lease[T, K], 1),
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
func (m *Manager[T, K]) Rebalance() {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		return
	}

	now := m.nowFn()
	var active []*Lease[T, K]
	for _, l := range m.mapIDToLease {
		if !l.closed {
			rateNeed := requiredRate(l.remaining, l.deadline, now)
			l.setReservedRateLocked(rateNeed)
			active = append(active, l)
		}
	}

	slices.SortFunc(active, func(a *Lease[T, K], b *Lease[T, K]) int {
		if a.id < b.id {
			return -1
		}
		if a.id > b.id {
			return 1
		}
		return 0
	})

	mapTagToSeen := make(map[K]struct{}, len(active))
	var tags []K
	for _, l := range active {
		_, seen := mapTagToSeen[l.tag]
		if !seen {
			mapTagToSeen[l.tag] = struct{}{}
			tags = append(tags, l.tag)
		}
	}

	for _, tag := range tags {
		m.rebalanceTagLocked(now, tag)
	}
	m.wakeWaitlistLocked(now)
}

// Stats returns the total committed RPS and count of active leases.
func (m *Manager[T, K]) Stats() (float64, int) {
	var zero K
	return m.StatsForTag(zero)
}

// StatsForTag returns committed RPS and active lease count overlapping tag.
func (m *Manager[T, K]) StatsForTag(tag K) (float64, int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.committedStatsLocked(tag)
}

// Close cancels all active leases and rejects all waiting acquisitions.
func (m *Manager[T, K]) Close() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true

	active := make([]*Lease[T, K], 0, len(m.mapIDToLease))
	for id, l := range m.mapIDToLease {
		l.closed = true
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
func (l *Lease[T, K]) Context() context.Context {
	return l.ctx
}

// Tier returns the priority tier assigned to the lease.
func (l *Lease[T, K]) Tier() T {
	return l.tier
}

// Tag returns the capability tag assigned to the lease.
func (l *Lease[T, K]) Tag() K {
	return l.tag
}

// Deadline returns the current completion deadline for the lease.
func (l *Lease[T, K]) Deadline() time.Time {
	l.manager.mu.Lock()
	defer l.manager.mu.Unlock()
	return l.deadline
}

// ConsumeInProfile reports whether the next request fits in guaranteed pace.
func (l *Lease[T, K]) ConsumeInProfile() bool {
	l.manager.mu.Lock()
	defer l.manager.mu.Unlock()
	if l.inProfileLim == nil {
		return false
	}
	return l.inProfileLim.AllowN(l.manager.nowFn(), 1)
}

// RecordSuccess decrements the remaining request counter without underflow.
func (l *Lease[T, K]) RecordSuccess() {
	l.manager.mu.Lock()
	defer l.manager.mu.Unlock()
	if l.remaining > 0 {
		l.remaining--
	}
}

// Adjust updates remaining requests with sunk-cost protection.
func (l *Lease[T, K]) Adjust(remaining uint32) error {
	m := l.manager
	m.mu.Lock()
	defer m.mu.Unlock()

	err := l.inactiveErrLocked()
	if err != nil {
		return err
	}

	now := m.nowFn()
	newRate := requiredRate(remaining, l.deadline, now)
	delta := newRate - l.reservedRate

	if delta <= 0 {
		l.remaining = remaining
		l.setReservedRateLocked(newRate)
		m.wakeWaitlistLocked(now)
		return nil
	}

	capInfo := m.capacityFn(now, l.tag)
	if capInfo.AliveNodes == 0 {
		return ErrNoHealthyNodes
	}
	capRPS := capInfo.EffectiveRPS
	committed := m.committedRateLocked(l.tag)
	if committed+delta <= capRPS {
		l.remaining = remaining
		l.setReservedRateLocked(newRate)
		return nil
	}

	deficit := (committed + delta) - capRPS
	preempted := m.shedLowerTiersLocked(
		l.tag, l.tier, deficit, ErrShedPreempted,
	)
	if !preempted {
		return ErrCapacityInsufficient
	}

	l.remaining = remaining
	l.setReservedRateLocked(newRate)
	return nil
}

// Renew atomically rolls the lease into a new cycle without releasing its slot.
func (l *Lease[T, K]) Renew(spec Spec[T, K]) error {
	if spec.Deadline.IsZero() {
		return ErrInvalidDeadline
	}

	m := l.manager
	m.mu.Lock()
	defer m.mu.Unlock()

	err := l.inactiveErrLocked()
	if err != nil {
		return err
	}

	now := m.nowFn()
	capInfo := m.capacityFn(now, l.tag)
	if capInfo.AliveNodes == 0 {
		return ErrNoHealthyNodes
	}
	newRate := requiredRate(spec.EstimatedRequests, spec.Deadline, now)
	delta := newRate - l.reservedRate
	capRPS := capInfo.EffectiveRPS
	headroom := m.mapTierToHeadroom[l.tier]
	committed := m.committedRateLocked(l.tag)

	if committed+delta > capRPS-headroom {
		if l.tier != 0 {
			return ErrCapacityInsufficient
		}
		deficit := (committed + delta) - capRPS
		if deficit > 0 {
			ok := m.shedLowerTiersLocked(
				l.tag, l.tier, deficit, ErrShedPreempted,
			)
			if !ok {
				return ErrCapacityInsufficient
			}
		}
	}

	l.remaining = spec.EstimatedRequests
	l.deadline = spec.Deadline
	l.setReservedRateLocked(newRate)

	if delta < 0 {
		m.wakeWaitlistLocked(now)
	}
	return nil
}

// Close releases the lease reservation and wakes waiting acquisitions.
func (l *Lease[T, K]) Close() {
	m := l.manager
	m.mu.Lock()
	if l.closed {
		m.mu.Unlock()
		return
	}
	l.closed = true
	delete(m.mapIDToLease, l.id)
	m.wakeWaitlistLocked(m.nowFn())
	m.mu.Unlock()

	l.cancel(nil)
}

// rebalanceTagLocked sheds overlapping leases exceeding capRPS for tag.
func (m *Manager[T, K]) rebalanceTagLocked(now time.Time, tag K) {
	capRPS := m.capacityFn(now, tag).EffectiveRPS
	var overlapping []*Lease[T, K]
	var committed float64
	for _, l := range m.mapIDToLease {
		if l.closed || !m.tagsOverlap(tag, l.tag) {
			continue
		}
		committed += l.reservedRate
		overlapping = append(overlapping, l)
	}
	if committed <= capRPS {
		return
	}

	// Shed highest numeric tier first, then most remaining work first.
	slices.SortFunc(overlapping, compareShedOrder[T, K])
	for _, l := range overlapping {
		if committed <= capRPS {
			break
		}
		committed -= l.reservedRate
		l.closed = true
		delete(m.mapIDToLease, l.id)
		l.cancel(ErrShedCapacityDrop)
	}
}

// tryAdmitLocked admits spec if headroom permits or top-tier preemption fits.
func (m *Manager[T, K]) tryAdmitLocked(
	spec Spec[T, K], need float64, capInfo TagCapacity,
) (*Lease[T, K], bool) {
	capRPS := capInfo.EffectiveRPS
	headroom := m.mapTierToHeadroom[spec.Tier]
	committed := m.committedRateLocked(spec.Tag)

	if committed+need <= capRPS-headroom {
		return m.createLeaseLocked(spec, need), true
	}

	if spec.Tier == 0 && need <= capRPS {
		deficit := (committed + need) - capRPS
		preempted := m.shedLowerTiersLocked(
			spec.Tag, spec.Tier, deficit, ErrShedPreempted,
		)
		if preempted {
			return m.createLeaseLocked(spec, need), true
		}
	}
	return nil, false
}

// createLeaseLocked instantiates and registers a new active Lease.
func (m *Manager[T, K]) createLeaseLocked(
	spec Spec[T, K], need float64,
) *Lease[T, K] {
	m.nextID++
	ctxLease, cancelLease := context.WithCancelCause(context.Background())

	l := &Lease[T, K]{
		id:        m.nextID,
		manager:   m,
		ctx:       ctxLease,
		cancel:    cancelLease,
		tier:      spec.Tier,
		tag:       spec.Tag,
		remaining: spec.EstimatedRequests,
		deadline:  spec.Deadline,
	}
	l.setReservedRateLocked(need)

	m.mapIDToLease[l.id] = l
	return l
}

// shedLowerTiersLocked cancels active leases overlapping tag strictly below
// tier until deficit is reclaimed.
func (m *Manager[T, K]) shedLowerTiersLocked(
	tag K, tier T, deficit float64, cause error,
) bool {
	if deficit <= 0 {
		return true
	}

	var candidates []*Lease[T, K]
	var available float64
	for _, l := range m.mapIDToLease {
		if !l.closed && l.tier > tier && m.tagsOverlap(tag, l.tag) {
			available += l.reservedRate
			candidates = append(candidates, l)
		}
	}
	if available < deficit {
		return false
	}

	slices.SortFunc(candidates, compareShedOrder[T, K])

	var reclaimed float64
	for _, c := range candidates {
		if reclaimed >= deficit {
			break
		}
		reclaimed += c.reservedRate
		c.closed = true
		delete(m.mapIDToLease, c.id)
		c.cancel(cause)
	}
	return true
}

// wakeWaitlistLocked admits any waiting requests that now fit in capacity.
func (m *Manager[T, K]) wakeWaitlistLocked(now time.Time) {
	if len(m.waitlist) == 0 {
		return
	}

	var remaining []*waiter[T, K]
	for _, w := range m.waitlist {
		capInfo := m.capacityFn(now, w.spec.Tag)
		if capInfo.AliveNodes == 0 {
			remaining = append(remaining, w)
			continue
		}
		need := requiredRate(w.spec.EstimatedRequests, w.spec.Deadline, now)
		admitted, ok := m.tryAdmitLocked(w.spec, need, capInfo)
		if ok {
			w.ready <- admitted
			continue
		}
		remaining = append(remaining, w)
	}
	m.waitlist = remaining
}

// removeWaiter removes w from the waitlist if it is still queued.
func (m *Manager[T, K]) removeWaiter(w *waiter[T, K]) {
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
func (m *Manager[T, K]) sortWaitlistLocked() {
	slices.SortFunc(m.waitlist, func(a *waiter[T, K], b *waiter[T, K]) int {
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

// committedRateLocked sums the reserved rates of active leases overlapping tag.
func (m *Manager[T, K]) committedRateLocked(tag K) float64 {
	committed, _ := m.committedStatsLocked(tag)
	return committed
}

// committedStatsLocked returns committed RPS and count for leases overlapping
// tag.
func (m *Manager[T, K]) committedStatsLocked(tag K) (float64, int) {
	var zero K
	var total float64
	var count int
	for _, l := range m.mapIDToLease {
		if l.closed {
			continue
		}
		if tag == zero || m.tagsOverlap(tag, l.tag) {
			total += l.reservedRate
			count++
		}
	}
	return total, count
}

// tagsOverlap reports whether tag a and tag b share eligible nodes.
func (m *Manager[T, K]) tagsOverlap(a K, b K) bool {
	if a == b {
		return true
	}
	return m.overlapFn(a, b)
}

// inactiveErrLocked returns an error if the lease has been closed or shed.
func (l *Lease[T, K]) inactiveErrLocked() error {
	if l.closed || l.ctx.Err() != nil {
		cause := context.Cause(l.ctx)
		if cause != nil {
			return cause
		}
		return ErrPoolClosed
	}
	return nil
}

// setReservedRateLocked updates reservedRate and adjusts the in-profile pacer.
func (l *Lease[T, K]) setReservedRateLocked(newRate float64) {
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

// defaultOverlap treats equal tags and zero wildcard tags as overlapping.
func defaultOverlap[K comparable](a K, b K) bool {
	var zero K
	return a == b || a == zero || b == zero
}

// compareShedOrder orders leases for shedding: highest numeric tier first,
// then most remaining work first.
func compareShedOrder[T ~int, K comparable](
	a *Lease[T, K], b *Lease[T, K],
) int {
	if a.tier > b.tier {
		return -1
	}
	if a.tier < b.tier {
		return 1
	}
	if a.remaining > b.remaining {
		return -1
	}
	if a.remaining < b.remaining {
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
