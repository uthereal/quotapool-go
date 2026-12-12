package nodepool

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sethvargo/go-retry"
)

// defaultRatePerNode is the default strict integer RPS per node.
const defaultRatePerNode = uint8(1)

// defaultMaxInFlight is the default concurrent in-flight cap per node.
const defaultMaxInFlight = uint8(3)

// defaultBackoffBase is the default initial Fibonacci backoff step.
const defaultBackoffBase = 1 * time.Second

// defaultBackoffMax is the default maximum Fibonacci backoff step.
const defaultBackoffMax = 2 * time.Minute

// defaultHealthInterval is the default interval between healthy node probes.
const defaultHealthInterval = 10 * time.Second

// ewmaKeepWeight is the retention factor for existing EWMA latency samples.
const ewmaKeepWeight = 0.8

// ewmaSampleWeight is the weight applied to each new latency observation.
const ewmaSampleWeight = 0.2

// Node represents a single dual-gated downstream target in the pool.
type Node[T any] struct {
	ID            string
	Target        T
	IsHealthy     atomic.Bool
	rps           uint8
	minInterval   int64
	nextAt        atomic.Int64
	lastUsed      atomic.Int64
	inFlight      []atomic.Int64
	ewmaNanos     atomic.Int64
	failures      atomic.Uint64
	recovered     atomic.Pointer[chan struct{}]
	cooldownTimer atomic.Pointer[time.Timer]
	wakeHealth    chan struct{}
}

// Handle represents a single acquired in-flight execution slot on a Node.
type Handle[T any] struct {
	pool      *Pool[T]
	node      *Node[T]
	slotIdx   int
	startedAt time.Time
	done      atomic.Bool
}

// Pool manages a set of dual-gated nodes with health probing and backoff.
type Pool[T any] struct {
	nodes            []*Node[T]
	ratePerNode      uint8
	maxInFlight      uint8
	backoffBase      time.Duration
	backoffMax       time.Duration
	backoff          retry.Backoff
	healthInterval   time.Duration
	probe            ProbeFunc[T]
	onCapacityChange func()
	onSlotRelease    func()
	nowFn            func() time.Time
	stopCh           chan struct{}
	closed           atomic.Bool
	wg               sync.WaitGroup
}

// New constructs a Pool over inputs with the supplied options.
func New[T any](inputs []Input[T], opts ...Option[T]) *Pool[T] {
	p := &Pool[T]{
		ratePerNode:    defaultRatePerNode,
		maxInFlight:    defaultMaxInFlight,
		backoffBase:    defaultBackoffBase,
		backoffMax:     defaultBackoffMax,
		healthInterval: defaultHealthInterval,
		nowFn:          time.Now,
		stopCh:         make(chan struct{}),
	}
	for _, opt := range opts {
		opt(p)
	}
	p.backoff = retry.WithCappedDuration(
		p.backoffMax, retry.NewFibonacci(p.backoffBase),
	)

	var minInterval int64
	if p.ratePerNode > 0 {
		minInterval = int64(time.Second) / int64(p.ratePerNode)
	}

	nodes := make([]*Node[T], len(inputs))
	for i := range inputs {
		n := &Node[T]{
			ID:          inputs[i].ID,
			Target:      inputs[i].Target,
			rps:         p.ratePerNode,
			minInterval: minInterval,
			inFlight:    make([]atomic.Int64, p.maxInFlight),
			wakeHealth:  make(chan struct{}, 1),
		}
		n.IsHealthy.Store(true)
		nodes[i] = n
	}
	p.nodes = nodes

	if p.probe != nil && p.healthInterval > 0 {
		for _, n := range p.nodes {
			p.wg.Add(1)
			go p.healthLoop(n)
		}
	}
	return p
}

// Target returns the underlying target handle for the acquired node.
func (h *Handle[T]) Target() T {
	return h.node.Target
}

// NodeID returns the identifier of the acquired node.
func (h *Handle[T]) NodeID() string {
	return h.node.ID
}

// Done releases the in-flight slot and updates node health or latency EWMA.
func (h *Handle[T]) Done(failed bool) {
	if !h.done.CompareAndSwap(false, true) {
		return
	}
	latency := h.pool.nowFn().Sub(h.startedAt)
	h.node.inFlight[h.slotIdx].Store(0)

	if failed {
		wasHealthy := h.node.IsHealthy.Swap(false)
		if wasHealthy {
			h.pool.scheduleCooldown(h.node)
			h.pool.notifyCapacityChange()
		}
		h.pool.notifySlotRelease()
		return
	}

	h.node.failures.Store(0)
	h.node.updateEWMA(latency)
	h.pool.notifySlotRelease()
}

// TryAcquire selects the least-loaded ready node not in exclude.
func (p *Pool[T]) TryAcquire(
	now time.Time, exclude map[string]struct{},
) (*Handle[T], time.Time, bool) {
	if p.closed.Load() {
		return nil, time.Time{}, false
	}

	nowNano := normalizeNano(now)
	maxRetries := len(p.nodes) + 1
	for range maxRetries {
		var best *Node[T]
		bestInFlight := math.MaxInt
		bestLastUsed := int64(math.MaxInt64)
		var earliestNano int64

		for _, n := range p.nodes {
			_, excluded := exclude[n.ID]
			if excluded || !n.IsHealthy.Load() || n.rps == 0 {
				continue
			}

			active := n.activeInFlight()
			if active >= len(n.inFlight) {
				continue
			}

			nextAt := n.nextAt.Load()
			if nowNano < nextAt {
				if earliestNano == 0 || nextAt < earliestNano {
					earliestNano = nextAt
				}
				continue
			}

			lastUsed := n.lastUsed.Load()
			better := active < bestInFlight ||
				(active == bestInFlight && lastUsed < bestLastUsed)
			if better {
				best = n
				bestInFlight = active
				bestLastUsed = lastUsed
			}
		}

		if best == nil {
			if earliestNano > 0 {
				return nil, time.Unix(0, earliestNano), false
			}
			return nil, time.Time{}, false
		}

		slotIdx, waitNano, ok := best.tryClaim(nowNano)
		if ok {
			return &Handle[T]{
				pool:      p,
				node:      best,
				slotIdx:   slotIdx,
				startedAt: now,
			}, time.Time{}, true
		}
		if waitNano > 0 && (earliestNano == 0 || waitNano < earliestNano) {
			earliestNano = waitNano
		}
	}
	return nil, time.Time{}, false
}

// HasHealthyExcluding reports whether a healthy enabled node is not excluded.
func (p *Pool[T]) HasHealthyExcluding(exclude map[string]struct{}) bool {
	if p.closed.Load() {
		return false
	}
	for _, n := range p.nodes {
		_, excluded := exclude[n.ID]
		if excluded || n.rps == 0 {
			continue
		}
		if n.IsHealthy.Load() {
			return true
		}
	}
	return false
}

// EffectiveRPS returns the sum of sustainable RPS across all healthy nodes.
func (p *Pool[T]) EffectiveRPS(now time.Time) float64 {
	var total float64
	for _, n := range p.nodes {
		total += n.EffectiveRPS(now)
	}
	return total
}

// Stats returns a point-in-time snapshot of pool health and throughput metrics.
func (p *Pool[T]) Stats(now time.Time) Stats {
	stats := Stats{
		TotalNodes: len(p.nodes),
	}
	for _, n := range p.nodes {
		stats.MaxRPS += float64(n.rps)
		stats.ActiveInFlight += n.activeInFlight()
		if n.IsHealthy.Load() {
			stats.AliveNodes++
			stats.EffectiveRPS += n.EffectiveRPS(now)
		} else {
			stats.DeadNodes++
		}
	}
	return stats
}

// Close stops all background health probes and pending cooldown timers.
func (p *Pool[T]) Close() {
	if !p.closed.CompareAndSwap(false, true) {
		return
	}
	close(p.stopCh)
	for _, n := range p.nodes {
		timer := n.cooldownTimer.Swap(nil)
		if timer != nil {
			timer.Stop()
		}
	}
	p.wg.Wait()
}

// EffectiveRPS computes the sustainable RPS of n given its rate and latency.
func (n *Node[T]) EffectiveRPS(now time.Time) float64 {
	if !n.IsHealthy.Load() || n.rps == 0 {
		return 0
	}

	effectiveLat := n.ewmaNanos.Load()
	nowNano := normalizeNano(now)
	for i := range n.inFlight {
		started := n.inFlight[i].Load()
		if started > 0 {
			age := nowNano - started
			if age > effectiveLat {
				effectiveLat = age
			}
		}
	}

	rpsFloat := float64(n.rps)
	if effectiveLat <= 0 {
		return rpsFloat
	}
	latSeconds := float64(effectiveLat) / float64(time.Second)
	concurrencyBound := float64(len(n.inFlight)) / latSeconds
	return min(rpsFloat, concurrencyBound)
}

// tryClaim atomically reserves an in-flight slot and strict rate window on n.
func (n *Node[T]) tryClaim(nowNano int64) (int, int64, bool) {
	if n.rps == 0 || !n.IsHealthy.Load() {
		return -1, 0, false
	}

	slotIdx := -1
	for i := range n.inFlight {
		if n.inFlight[i].CompareAndSwap(0, nowNano) {
			slotIdx = i
			break
		}
	}
	if slotIdx < 0 {
		return -1, 0, false
	}

	for {
		cur := n.nextAt.Load()
		if nowNano < cur {
			n.inFlight[slotIdx].Store(0)
			return -1, cur, false
		}
		if n.nextAt.CompareAndSwap(cur, nowNano+n.minInterval) {
			break
		}
	}

	if !n.IsHealthy.Load() {
		n.inFlight[slotIdx].Store(0)
		return -1, 0, false
	}
	n.lastUsed.Store(nowNano)
	return slotIdx, 0, true
}

// activeInFlight counts the currently occupied in-flight slots on n.
func (n *Node[T]) activeInFlight() int {
	var count int
	for i := range n.inFlight {
		if n.inFlight[i].Load() > 0 {
			count++
		}
	}
	return count
}

// updateEWMA blends latency into n.ewmaNanos via a lock-free CAS loop.
func (n *Node[T]) updateEWMA(latency time.Duration) {
	latNano := latency.Nanoseconds()
	if latNano <= 0 {
		return
	}
	for {
		cur := n.ewmaNanos.Load()
		var next int64
		if cur == 0 {
			next = latNano
		} else {
			blended := ewmaKeepWeight*float64(cur) +
				ewmaSampleWeight*float64(latNano)
			next = int64(blended)
		}
		if n.ewmaNanos.CompareAndSwap(cur, next) {
			return
		}
	}
}

// nextBackoffDelay advances n's Fibonacci backoff and returns the next delay.
func (p *Pool[T]) nextBackoffDelay(n *Node[T]) time.Duration {
	attempt := n.failures.Add(1) - 1
	delay, _ := p.backoff(attempt)
	return delay
}

// scheduleCooldown arms a single AfterFunc timer to close n's recovery channel.
func (p *Pool[T]) scheduleCooldown(n *Node[T]) {
	if p.closed.Load() {
		return
	}

	delay := p.nextBackoffDelay(n)
	ch := make(chan struct{})
	n.recovered.Store(&ch)

	timer := time.AfterFunc(delay, func() {
		if p.closed.Load() {
			return
		}
		close(ch)
		if p.probe == nil {
			n.recovered.Store(nil)
			n.IsHealthy.Store(true)
			p.notifyCapacityChange()
		}
	})
	prev := n.cooldownTimer.Swap(timer)
	if prev != nil {
		prev.Stop()
	}

	if p.probe != nil {
		select {
		case n.wakeHealth <- struct{}{}:
		default:
		}
	}
}

// healthLoop runs periodic probes for healthy nodes and waits on cooldowns.
func (p *Pool[T]) healthLoop(n *Node[T]) {
	defer p.wg.Done()
	ticker := time.NewTicker(p.healthInterval)
	defer ticker.Stop()

	for {
		if !n.IsHealthy.Load() {
			chPtr := n.recovered.Load()
			if chPtr != nil {
				select {
				case <-p.stopCh:
					return
				case <-*chPtr:
					p.probeNode(n)
					continue
				}
			}
		}

		select {
		case <-p.stopCh:
			return
		case <-n.wakeHealth:
		case <-ticker.C:
			if n.IsHealthy.Load() {
				p.probeNode(n)
			}
		}
	}
}

// probeNode executes the configured health probe against n and updates state.
func (p *Pool[T]) probeNode(n *Node[T]) {
	ctxProbe, cancelProbe := context.WithTimeout(
		context.Background(), p.healthInterval,
	)
	defer cancelProbe()

	// Cancel probe promptly if pool closes while probing.
	doneProbe := make(chan struct{})
	go func() {
		select {
		case <-p.stopCh:
			cancelProbe()
		case <-doneProbe:
		}
	}()

	start := p.nowFn()
	err := p.probe(ctxProbe, n.Target)
	close(doneProbe)
	if p.closed.Load() {
		return
	}

	if err != nil {
		wasHealthy := n.IsHealthy.Swap(false)
		p.scheduleCooldown(n)
		if wasHealthy {
			p.notifyCapacityChange()
		}
		return
	}

	n.failures.Store(0)
	n.recovered.Store(nil)
	n.updateEWMA(p.nowFn().Sub(start))
	wasHealthy := n.IsHealthy.Swap(true)
	if !wasHealthy {
		p.notifyCapacityChange()
	}
}

// notifyCapacityChange invokes the capacity-change callback if configured.
func (p *Pool[T]) notifyCapacityChange() {
	if p.onCapacityChange != nil {
		p.onCapacityChange()
	}
}

// notifySlotRelease invokes the slot-release callback if configured.
func (p *Pool[T]) notifySlotRelease() {
	if p.onSlotRelease != nil {
		p.onSlotRelease()
	}
}

// normalizeNano converts t to a strictly positive Unix nanosecond timestamp.
func normalizeNano(t time.Time) int64 {
	ns := t.UnixNano()
	if ns <= 0 {
		return 1
	}
	return ns
}
