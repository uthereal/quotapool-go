package nodepool

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/sethvargo/go-retry"
)

// Node represents a single dual-gated downstream target in the pool.
type Node[T any, K comparable] struct {
	ID              string
	Target          T
	mapTagToPresent map[K]struct{}
	rps             uint8
	minInterval     time.Duration
	wakeHealth      chan struct{}

	mu            sync.Mutex
	healthy       bool
	nextAt        time.Time
	lastUsed      time.Time
	inFlight      []time.Time
	ewma          time.Duration
	cooldownUntil time.Time
	cooldownReady bool
	cooldownTimer *time.Timer
	failures      uint64
	backoff       retry.Backoff
}

// Handle represents a single acquired in-flight execution slot on a Node.
type Handle[T any, K comparable] struct {
	pool      *Pool[T, K]
	node      *Node[T, K]
	slotIdx   int
	startedAt time.Time
	done      bool
}

// Pool manages a set of dual-gated nodes with health probing and backoff.
type Pool[T any, K comparable] struct {
	nodes            []*Node[T, K]
	ratePerNode      uint8
	maxInFlight      uint8
	backoffBase      time.Duration
	backoffMax       time.Duration
	healthInterval   time.Duration
	probe            ProbeFunc[T]
	onCapacityChange func()
	onSlotRelease    func()
	nowFn            func() time.Time
	ctx              context.Context
	cancel           context.CancelFunc
	closeOnce        sync.Once
	wg               sync.WaitGroup
}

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

// New constructs a Pool over inputs with the supplied options.
func New[T any, K comparable](
	inputs []Input[T, K], opts ...Option[T, K],
) *Pool[T, K] {
	ctxPool, cancelPool := context.WithCancel(context.Background())
	p := &Pool[T, K]{
		ratePerNode:    defaultRatePerNode,
		maxInFlight:    defaultMaxInFlight,
		backoffBase:    defaultBackoffBase,
		backoffMax:     defaultBackoffMax,
		healthInterval: defaultHealthInterval,
		nowFn:          time.Now,
		ctx:            ctxPool,
		cancel:         cancelPool,
	}
	for _, opt := range opts {
		opt(p)
	}

	var minInterval time.Duration
	if p.ratePerNode > 0 {
		minInterval = time.Second / time.Duration(p.ratePerNode)
	}

	nodes := make([]*Node[T, K], len(inputs))
	for i := range inputs {
		backoff := retry.WithCappedDuration(
			p.backoffMax, retry.NewFibonacci(p.backoffBase),
		)
		mapTagToPresent := make(map[K]struct{}, len(inputs[i].Tags))
		for _, tag := range inputs[i].Tags {
			mapTagToPresent[tag] = struct{}{}
		}
		nodes[i] = &Node[T, K]{
			ID:              inputs[i].ID,
			Target:          inputs[i].Target,
			mapTagToPresent: mapTagToPresent,
			rps:             p.ratePerNode,
			minInterval:     minInterval,
			wakeHealth:      make(chan struct{}, 1),
			healthy:         true,
			inFlight:        make([]time.Time, p.maxInFlight),
			backoff:         backoff,
		}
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
func (h *Handle[T, K]) Target() T {
	return h.node.Target
}

// Done releases the in-flight slot and updates node health or latency EWMA.
func (h *Handle[T, K]) Done(failed bool) {
	n := h.node
	n.mu.Lock()
	if h.done {
		n.mu.Unlock()
		return
	}
	h.done = true
	latency := h.pool.nowFn().Sub(h.startedAt)
	n.inFlight[h.slotIdx] = time.Time{}

	if failed {
		wasHealthy := n.healthy
		n.healthy = false
		if wasHealthy {
			h.pool.scheduleCooldownLocked(n)
		}
		n.mu.Unlock()
		if wasHealthy {
			h.pool.notifyCapacityChange()
		}
		h.pool.notifySlotRelease()
		return
	}

	n.failures = 0
	n.updateEWMALocked(latency)
	n.mu.Unlock()
	h.pool.notifySlotRelease()
}

// TryAcquire selects the least-loaded ready node matching tag not in exclude.
func (p *Pool[T, K]) TryAcquire(
	now time.Time, tag K, exclude map[string]struct{},
) (handle *Handle[T, K], nextReady time.Time, ok bool) {
	if p.ctx.Err() != nil {
		return nil, time.Time{}, false
	}

	maxRetries := len(p.nodes) + 1
	for range maxRetries {
		var best *Node[T, K]
		bestInFlight := math.MaxInt
		var bestLastUsed time.Time
		var earliest time.Time

		for _, n := range p.nodes {
			_, excluded := exclude[n.ID]
			if excluded || n.rps == 0 || !n.hasTag(tag) {
				continue
			}

			n.mu.Lock()
			if !n.healthy {
				n.mu.Unlock()
				continue
			}
			active := n.activeInFlightLocked()
			if active >= len(n.inFlight) {
				n.mu.Unlock()
				continue
			}
			nextAt := n.nextAt
			lastUsed := n.lastUsed
			n.mu.Unlock()

			if now.Before(nextAt) {
				if earliest.IsZero() || nextAt.Before(earliest) {
					earliest = nextAt
				}
				continue
			}

			better := active < bestInFlight ||
				(active == bestInFlight && lastUsed.Before(bestLastUsed))
			if better {
				best = n
				bestInFlight = active
				bestLastUsed = lastUsed
			}
		}

		if best == nil {
			return nil, earliest, false
		}

		slotIdx, waitAt, claimed := best.tryClaim(now)
		if claimed {
			return &Handle[T, K]{
				pool:      p,
				node:      best,
				slotIdx:   slotIdx,
				startedAt: now,
			}, time.Time{}, true
		}
		if !waitAt.IsZero() && (earliest.IsZero() || waitAt.Before(earliest)) {
			earliest = waitAt
		}
	}
	return nil, time.Time{}, false
}

// HasHealthyExcluding reports whether a healthy node matching tag is available.
func (p *Pool[T, K]) HasHealthyExcluding(
	tag K, exclude map[string]struct{},
) bool {
	if p.ctx.Err() != nil {
		return false
	}
	for _, n := range p.nodes {
		_, excluded := exclude[n.ID]
		if excluded || n.rps == 0 || !n.hasTag(tag) {
			continue
		}
		n.mu.Lock()
		healthy := n.healthy
		n.mu.Unlock()
		if healthy {
			return true
		}
	}
	return false
}

// TagsOverlap reports whether tags a and b share at least one healthy node.
func (p *Pool[T, K]) TagsOverlap(a K, b K) bool {
	if a == b {
		return true
	}
	for _, n := range p.nodes {
		if n.rps == 0 || !n.hasTag(a) || !n.hasTag(b) {
			continue
		}
		n.mu.Lock()
		healthy := n.healthy
		n.mu.Unlock()
		if healthy {
			return true
		}
	}
	return false
}

// EffectiveRPS returns the sum of sustainable RPS across all healthy nodes.
func (p *Pool[T, K]) EffectiveRPS(now time.Time) float64 {
	var zero K
	return p.EffectiveRPSForTag(now, zero)
}

// EffectiveRPSForTag returns sustainable RPS across healthy nodes matching tag.
func (p *Pool[T, K]) EffectiveRPSForTag(now time.Time, tag K) float64 {
	var total float64
	for _, n := range p.nodes {
		if !n.hasTag(tag) {
			continue
		}
		total += n.EffectiveRPS(now)
	}
	return total
}

// Stats returns a point-in-time snapshot of pool health and throughput metrics.
func (p *Pool[T, K]) Stats(now time.Time) Stats {
	var zero K
	return p.StatsForTag(now, zero)
}

// StatsForTag returns a snapshot of health and throughput for nodes with tag.
func (p *Pool[T, K]) StatsForTag(now time.Time, tag K) Stats {
	var stats Stats
	for _, n := range p.nodes {
		if !n.hasTag(tag) {
			continue
		}
		stats.TotalNodes++
		n.mu.Lock()
		stats.MaxRPS += float64(n.rps)
		stats.ActiveInFlight += n.activeInFlightLocked()
		if n.healthy {
			stats.AliveNodes++
			stats.EffectiveRPS += n.effectiveRPSLocked(now)
		} else {
			stats.DeadNodes++
		}
		n.mu.Unlock()
	}
	return stats
}

// Close stops all background health probes and pending cooldown timers.
func (p *Pool[T, K]) Close() {
	p.closeOnce.Do(func() {
		p.cancel()
		for _, n := range p.nodes {
			n.mu.Lock()
			if n.cooldownTimer != nil {
				n.cooldownTimer.Stop()
				n.cooldownTimer = nil
			}
			n.mu.Unlock()
		}
		p.wg.Wait()
	})
}

// EffectiveRPS computes the sustainable RPS of n given its rate and latency.
func (n *Node[T, K]) EffectiveRPS(now time.Time) float64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.effectiveRPSLocked(now)
}

// hasTag reports whether n carries tag or tag is the zero wildcard value.
func (n *Node[T, K]) hasTag(tag K) bool {
	var zero K
	if tag == zero {
		return true
	}
	_, ok := n.mapTagToPresent[tag]
	return ok
}

// effectiveRPSLocked computes sustainable RPS while holding n.mu.
func (n *Node[T, K]) effectiveRPSLocked(now time.Time) float64 {
	if !n.healthy || n.rps == 0 {
		return 0
	}

	effectiveLat := n.ewma
	for _, started := range n.inFlight {
		if !started.IsZero() {
			age := now.Sub(started)
			if age > effectiveLat {
				effectiveLat = age
			}
		}
	}

	rpsFloat := float64(n.rps)
	if effectiveLat <= 0 {
		return rpsFloat
	}
	concurrencyBound := float64(len(n.inFlight)) / effectiveLat.Seconds()
	return min(rpsFloat, concurrencyBound)
}

// tryClaim atomically reserves an in-flight slot and strict rate window on n.
func (n *Node[T, K]) tryClaim(now time.Time) (int, time.Time, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.rps == 0 || !n.healthy {
		return -1, time.Time{}, false
	}

	slotIdx := -1
	for i := range n.inFlight {
		if n.inFlight[i].IsZero() {
			slotIdx = i
			break
		}
	}
	if slotIdx < 0 {
		return -1, time.Time{}, false
	}
	if now.Before(n.nextAt) {
		return -1, n.nextAt, false
	}

	n.inFlight[slotIdx] = now
	n.nextAt = now.Add(n.minInterval)
	n.lastUsed = now
	return slotIdx, time.Time{}, true
}

// activeInFlightLocked counts occupied in-flight slots while holding n.mu.
func (n *Node[T, K]) activeInFlightLocked() int {
	var count int
	for _, started := range n.inFlight {
		if !started.IsZero() {
			count++
		}
	}
	return count
}

// updateEWMALocked blends latency into n.ewma while holding n.mu.
func (n *Node[T, K]) updateEWMALocked(latency time.Duration) {
	if latency <= 0 {
		return
	}
	if n.ewma == 0 {
		n.ewma = latency
		return
	}
	blended := ewmaKeepWeight*float64(n.ewma) +
		ewmaSampleWeight*float64(latency)
	n.ewma = time.Duration(blended)
}

// scheduleCooldownLocked arms a cooldown timer while holding n.mu.
func (p *Pool[T, K]) scheduleCooldownLocked(n *Node[T, K]) {
	if p.ctx.Err() != nil {
		return
	}

	attempt := n.failures
	n.failures++
	delay, _ := n.backoff(attempt)

	n.cooldownUntil = p.nowFn().Add(delay)
	n.cooldownReady = false
	if n.cooldownTimer != nil {
		n.cooldownTimer.Stop()
	}

	n.cooldownTimer = time.AfterFunc(delay, func() {
		if p.ctx.Err() != nil {
			return
		}
		if p.probe == nil {
			n.mu.Lock()
			n.healthy = true
			n.cooldownUntil = time.Time{}
			n.mu.Unlock()
			p.notifyCapacityChange()
			return
		}
		n.mu.Lock()
		n.cooldownReady = true
		n.mu.Unlock()
		n.wake()
	})

	if p.probe != nil {
		n.wake()
	}
}

// wake signals the node's health loop without blocking.
func (n *Node[T, K]) wake() {
	select {
	case n.wakeHealth <- struct{}{}:
	default:
	}
}

// healthLoop runs periodic probes for healthy nodes and waits on cooldowns.
func (p *Pool[T, K]) healthLoop(n *Node[T, K]) {
	defer p.wg.Done()
	ticker := time.NewTicker(p.healthInterval)
	defer ticker.Stop()

	for {
		n.mu.Lock()
		healthy := n.healthy
		ready := n.cooldownReady
		if ready {
			n.cooldownReady = false
		}
		n.mu.Unlock()

		if !healthy && ready {
			p.probeNode(n)
			continue
		}

		var waitC <-chan time.Time
		if healthy {
			waitC = ticker.C
		}

		select {
		case <-p.ctx.Done():
			return
		case <-n.wakeHealth:
		case <-waitC:
			p.probeNode(n)
		}
	}
}

// probeNode executes the configured health probe against n and updates state.
func (p *Pool[T, K]) probeNode(n *Node[T, K]) {
	ctxProbe, cancelProbe := context.WithTimeout(p.ctx, p.healthInterval)
	defer cancelProbe()

	start := p.nowFn()
	err := p.probe(ctxProbe, n.Target)
	if p.ctx.Err() != nil {
		return
	}

	n.mu.Lock()
	if err != nil {
		wasHealthy := n.healthy
		n.healthy = false
		p.scheduleCooldownLocked(n)
		n.mu.Unlock()
		if wasHealthy {
			p.notifyCapacityChange()
		}
		return
	}

	n.failures = 0
	n.cooldownUntil = time.Time{}
	n.cooldownReady = false
	n.updateEWMALocked(p.nowFn().Sub(start))
	wasHealthy := n.healthy
	n.healthy = true
	n.mu.Unlock()
	if !wasHealthy {
		p.notifyCapacityChange()
	}
}

// notifyCapacityChange invokes the capacity-change callback if configured.
func (p *Pool[T, K]) notifyCapacityChange() {
	if p.onCapacityChange != nil {
		p.onCapacityChange()
	}
}

// notifySlotRelease invokes the slot-release callback if configured.
func (p *Pool[T, K]) notifySlotRelease() {
	if p.onSlotRelease != nil {
		p.onSlotRelease()
	}
}
