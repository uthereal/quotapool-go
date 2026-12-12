package quotapool

import (
	"context"
	"net/http"
	"time"

	"github.com/uthereal/quotapool-go/internal/dispatch"
	"github.com/uthereal/quotapool-go/internal/lease"
	"github.com/uthereal/quotapool-go/internal/nodepool"
)

// Pool manages tiered lease admission and dual-gated HTTP dispatch.
type Pool[T Tier] interface {
	// AcquireLease reserves quota for a job or waits up to spec.MaxWait.
	AcquireLease(
		ctx context.Context, spec LeaseSpec[T],
	) (lease Lease[T], err error)

	// Stats returns a point-in-time snapshot of pool health and capacity.
	Stats() (stats PoolStats)

	// Close shuts down background probes, scheduler loops, and active leases.
	Close() (err error)
}

// realClock implements Clock using the standard time.Now function.
type realClock struct{}

// defaultPool implements Pool by wiring nodepool, lease, and dispatch.
type defaultPool[T Tier] struct {
	ratePerNode         uint8
	maxInFlight         uint8
	maxAttempts         uint8
	backoffBase         time.Duration
	backoffMax          time.Duration
	healthInterval      time.Duration
	probe               HealthProbe
	clock               Clock
	mapTierToHeadroom   map[T]float64
	mapStatusToFailover map[int]struct{}

	nodes     *nodepool.Pool[Endpoint]
	leases    *lease.Manager[T]
	scheduler *dispatch.Scheduler[T, *nodepool.Handle[Endpoint]]
}

// defaultRatePerNode is the default integer RPS limit per endpoint.
const defaultRatePerNode = uint8(1)

// defaultMaxInFlight is the default concurrent in-flight limit per endpoint.
const defaultMaxInFlight = uint8(3)

// defaultMaxAttempts is the default maximum endpoint attempts per Do call.
const defaultMaxAttempts = uint8(2)

// defaultBackoffBase is the default initial Fibonacci backoff step.
const defaultBackoffBase = 1 * time.Second

// defaultBackoffMax is the default per-step Fibonacci backoff cap.
const defaultBackoffMax = 2 * time.Minute

// defaultHealthInterval is the default periodic health probe interval.
const defaultHealthInterval = 10 * time.Second

// Now returns the current system time.
func (realClock) Now() time.Time {
	return time.Now()
}

// NewPool constructs a Pool over endpoints with the supplied options.
func NewPool[T Tier](
	endpoints []Endpoint, opts ...Option[T],
) (Pool[T], error) {
	if len(endpoints) == 0 {
		return nil, ErrNoEndpoints
	}

	p := &defaultPool[T]{
		ratePerNode:       defaultRatePerNode,
		maxInFlight:       defaultMaxInFlight,
		maxAttempts:       defaultMaxAttempts,
		backoffBase:       defaultBackoffBase,
		backoffMax:        defaultBackoffMax,
		healthInterval:    defaultHealthInterval,
		clock:             realClock{},
		mapTierToHeadroom: make(map[T]float64),
		mapStatusToFailover: map[int]struct{}{
			http.StatusBadGateway: {},
		},
	}
	for _, opt := range opts {
		opt(p)
	}

	inputs := make([]nodepool.Input[Endpoint], len(endpoints))
	for i := range endpoints {
		ep := endpoints[i]
		if ep.Client == nil {
			ep.Client = http.DefaultClient
		}
		inputs[i] = nodepool.Input[Endpoint]{
			ID:     ep.ID,
			Target: ep,
		}
	}

	var nodes *nodepool.Pool[Endpoint]

	leaseOpts := make([]lease.Option[T], 0, len(p.mapTierToHeadroom)+1)
	leaseOpts = append(leaseOpts, lease.WithNowFunc[T](p.clock.Now))
	for tier, headroom := range p.mapTierToHeadroom {
		leaseOpts = append(leaseOpts, lease.WithTierHeadroom(tier, headroom))
	}
	p.leases = lease.NewManager(
		func(now time.Time) float64 {
			return nodes.EffectiveRPS(now)
		},
		leaseOpts...,
	)

	p.scheduler = dispatch.New[T, *nodepool.Handle[Endpoint]](
		func(now time.Time, exclude map[string]struct{}) (
			*nodepool.Handle[Endpoint], time.Time, bool,
		) {
			return nodes.TryAcquire(now, exclude)
		},
		dispatch.WithNowFunc[T, *nodepool.Handle[Endpoint]](p.clock.Now),
	)

	nodeOpts := []nodepool.Option[Endpoint]{
		nodepool.WithRatePerNode[Endpoint](p.ratePerNode),
		nodepool.WithMaxInFlight[Endpoint](p.maxInFlight),
		nodepool.WithBackoff[Endpoint](p.backoffBase, p.backoffMax),
		nodepool.WithNowFunc[Endpoint](p.clock.Now),
		nodepool.WithOnCapacityChange[Endpoint](func() {
			p.leases.Rebalance()
			p.scheduler.Notify()
		}),
		nodepool.WithOnSlotRelease[Endpoint](func() {
			p.scheduler.Notify()
		}),
	}
	if p.probe != nil {
		probeFn := p.probe
		nodeOpts = append(
			nodeOpts,
			nodepool.WithHealthCheck(
				p.healthInterval,
				func(ctx context.Context, ep Endpoint) error {
					return probeFn(ctx, ep)
				},
			),
		)
	}

	nodes = nodepool.New(inputs, nodeOpts...)
	p.nodes = nodes
	return p, nil
}

// AcquireLease reserves quota for spec or waits up to spec.MaxWait.
func (p *defaultPool[T]) AcquireLease(
	ctx context.Context, spec LeaseSpec[T],
) (Lease[T], error) {
	inner, err := p.leases.Acquire(ctx, lease.Spec[T]{
		Tier:              spec.Tier,
		EstimatedRequests: spec.EstimatedRequests,
		Deadline:          spec.Deadline,
		MaxWait:           spec.MaxWait,
	})
	if err != nil {
		return nil, err
	}
	return &defaultLease[T]{
		pool:  p,
		inner: inner,
	}, nil
}

// Stats returns a point-in-time snapshot of node and lease capacity metrics.
func (p *defaultPool[T]) Stats() PoolStats {
	nodeStats := p.nodes.Stats(p.clock.Now())
	committed, activeLeases := p.leases.Stats()
	available := max(0.0, nodeStats.EffectiveRPS-committed)

	return PoolStats{
		TotalNodes:     nodeStats.TotalNodes,
		AliveNodes:     nodeStats.AliveNodes,
		DeadNodes:      nodeStats.DeadNodes,
		MaxRPS:         nodeStats.MaxRPS,
		EffectiveRPS:   nodeStats.EffectiveRPS,
		CommittedRPS:   committed,
		AvailableRPS:   available,
		ActiveInFlight: nodeStats.ActiveInFlight,
		ActiveLeases:   activeLeases,
	}
}

// Close shuts down the lease manager, scheduler, and node pool.
func (p *defaultPool[T]) Close() error {
	p.leases.Close()
	p.scheduler.Close()
	p.nodes.Close()
	return nil
}
