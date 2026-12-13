package quotapool

import (
	"context"
	"net/http"
	"slices"
	"time"

	"github.com/uthereal/quotapool-go/internal/dispatch"
	"github.com/uthereal/quotapool-go/internal/lease"
	"github.com/uthereal/quotapool-go/internal/nodepool"
)

// Pool manages tiered lease admission and dual-gated HTTP dispatch.
type Pool[T Tier, K comparable] struct {
	ratePerNode         uint8
	maxInFlight         uint8
	maxAttempts         uint8
	backoffBase         time.Duration
	backoffMax          time.Duration
	healthInterval      time.Duration
	probe               HealthProbe[K]
	nowFn               func() time.Time
	mapTierToHeadroom   map[T]float64
	mapStatusToFailover map[int]struct{}

	nodes     *nodepool.Pool[Endpoint[K], K]
	leases    *lease.Manager[T, K]
	scheduler *dispatch.Scheduler[T, K, *nodepool.Handle[Endpoint[K], K]]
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

// NewPool constructs a Pool over endpoints with the supplied options.
func NewPool[T Tier, K comparable](
	endpoints []Endpoint[K], opts ...Option[T, K],
) (*Pool[T, K], error) {
	if len(endpoints) == 0 {
		return nil, ErrNoEndpoints
	}

	p := &Pool[T, K]{
		ratePerNode:       defaultRatePerNode,
		maxInFlight:       defaultMaxInFlight,
		maxAttempts:       defaultMaxAttempts,
		backoffBase:       defaultBackoffBase,
		backoffMax:        defaultBackoffMax,
		healthInterval:    defaultHealthInterval,
		nowFn:             time.Now,
		mapTierToHeadroom: make(map[T]float64),
		mapStatusToFailover: map[int]struct{}{
			http.StatusBadGateway: {},
		},
	}
	for _, opt := range opts {
		opt(p)
	}

	inputs := make([]nodepool.Input[Endpoint[K], K], len(endpoints))
	for i := range endpoints {
		ep := endpoints[i]
		ep.Tags = slices.Clone(ep.Tags)
		if ep.Client == nil {
			ep.Client = http.DefaultClient
		}
		inputs[i] = nodepool.Input[Endpoint[K], K]{
			ID:     ep.ID,
			Target: ep,
			Tags:   ep.Tags,
		}
	}

	var nodes *nodepool.Pool[Endpoint[K], K]

	leaseOpts := make([]lease.Option[T, K], 0, len(p.mapTierToHeadroom)+2)
	leaseOpts = append(
		leaseOpts,
		lease.WithNowFunc[T, K](p.nowFn),
		lease.WithOverlapFunc[T, K](func(a K, b K) bool {
			return nodes.TagsOverlap(a, b)
		}),
	)
	for tier, headroom := range p.mapTierToHeadroom {
		leaseOpts = append(
			leaseOpts, lease.WithTierHeadroom[T, K](tier, headroom),
		)
	}
	p.leases = lease.NewManager(
		func(now time.Time, tag K) lease.TagCapacity {
			st := nodes.StatsForTag(now, tag)
			return lease.TagCapacity{
				TotalNodes:   st.TotalNodes,
				AliveNodes:   st.AliveNodes,
				EffectiveRPS: st.EffectiveRPS,
			}
		},
		leaseOpts...,
	)

	p.scheduler = dispatch.New[T, K, *nodepool.Handle[Endpoint[K], K]](
		func(now time.Time, tag K, exclude map[string]struct{}) (
			*nodepool.Handle[Endpoint[K], K], time.Time, bool,
		) {
			return nodes.TryAcquire(now, tag, exclude)
		},
		dispatch.WithNowFunc[T, K, *nodepool.Handle[Endpoint[K], K]](p.nowFn),
	)

	nodeOpts := []nodepool.Option[Endpoint[K], K]{
		nodepool.WithRatePerNode[Endpoint[K], K](p.ratePerNode),
		nodepool.WithMaxInFlight[Endpoint[K], K](p.maxInFlight),
		nodepool.WithBackoff[Endpoint[K], K](p.backoffBase, p.backoffMax),
		nodepool.WithNowFunc[Endpoint[K], K](p.nowFn),
		nodepool.WithOnCapacityChange[Endpoint[K], K](func() {
			p.leases.Rebalance()
			p.scheduler.Notify()
		}),
		nodepool.WithOnSlotRelease[Endpoint[K], K](func() {
			p.scheduler.Notify()
		}),
	}
	if p.probe != nil {
		probeFn := p.probe
		nodeOpts = append(
			nodeOpts,
			nodepool.WithHealthCheck[Endpoint[K], K](
				p.healthInterval,
				func(ctx context.Context, ep Endpoint[K]) error {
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
func (p *Pool[T, K]) AcquireLease(
	ctx context.Context, spec LeaseSpec[T, K],
) (*Lease[T, K], error) {
	inner, err := p.leases.Acquire(ctx, lease.Spec[T, K]{
		Tier:              spec.Tier,
		Tag:               spec.Tag,
		EstimatedRequests: spec.EstimatedRequests,
		Deadline:          spec.Deadline,
		MaxWait:           spec.MaxWait,
	})
	if err != nil {
		return nil, err
	}
	return &Lease[T, K]{
		pool:  p,
		inner: inner,
	}, nil
}

// Stats returns a point-in-time snapshot of node and lease capacity metrics.
func (p *Pool[T, K]) Stats() PoolStats {
	var zero K
	return p.StatsForTag(zero)
}

// StatsForTag returns a snapshot of node and lease metrics matching tag.
func (p *Pool[T, K]) StatsForTag(tag K) PoolStats {
	nodeStats := p.nodes.StatsForTag(p.nowFn(), tag)
	committed, activeLeases := p.leases.StatsForTag(tag)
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
func (p *Pool[T, K]) Close() error {
	p.leases.Close()
	p.scheduler.Close()
	p.nodes.Close()
	return nil
}
