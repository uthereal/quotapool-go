package quotapool

import "time"

// Option configures a Pool during construction.
type Option[T Tier] func(*defaultPool[T])

// WithRatePerNode sets the strict integer requests-per-second limit per node.
func WithRatePerNode[T Tier](rps uint8) Option[T] {
	return func(p *defaultPool[T]) {
		p.ratePerNode = rps
	}
}

// WithMaxInFlight sets the maximum simultaneous in-flight requests per node.
func WithMaxInFlight[T Tier](max uint8) Option[T] {
	return func(p *defaultPool[T]) {
		p.maxInFlight = max
	}
}

// WithTierHeadroom sets the free RPS margin required before admitting tier.
func WithTierHeadroom[T Tier](tier T, headroom float64) Option[T] {
	return func(p *defaultPool[T]) {
		p.mapTierToHeadroom[tier] = headroom
	}
}

// WithFailoverStatuses sets the HTTP status codes that trigger node failover.
func WithFailoverStatuses[T Tier](statuses ...int) Option[T] {
	return func(p *defaultPool[T]) {
		mapStatusToFailover := make(map[int]struct{}, len(statuses))
		for _, code := range statuses {
			mapStatusToFailover[code] = struct{}{}
		}
		p.mapStatusToFailover = mapStatusToFailover
	}
}

// WithMaxAttempts sets the maximum number of endpoint attempts per Do call.
func WithMaxAttempts[T Tier](attempts uint8) Option[T] {
	return func(p *defaultPool[T]) {
		p.maxAttempts = attempts
	}
}

// WithBackoff sets the Fibonacci backoff base and per-step maximum duration.
func WithBackoff[T Tier](base time.Duration, max time.Duration) Option[T] {
	return func(p *defaultPool[T]) {
		p.backoffBase = base
		p.backoffMax = max
	}
}

// WithHealthCheck enables periodic health probing on all endpoints.
func WithHealthCheck[T Tier](
	interval time.Duration, probe HealthProbe,
) Option[T] {
	return func(p *defaultPool[T]) {
		p.healthInterval = interval
		p.probe = probe
	}
}

// WithClock overrides the clock used for timestamps and scheduling math.
func WithClock[T Tier](c Clock) Option[T] {
	return func(p *defaultPool[T]) {
		p.clock = c
	}
}
