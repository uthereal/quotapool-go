package quotapool

import "time"

// Option configures a Pool during construction.
type Option[T Tier, K comparable] func(*Pool[T, K])

// WithRatePerNode sets the strict integer requests-per-second limit per node.
func WithRatePerNode[T Tier, K comparable](rps uint8) Option[T, K] {
	return func(p *Pool[T, K]) {
		p.ratePerNode = rps
	}
}

// WithMaxInFlight sets the maximum simultaneous in-flight requests per node.
func WithMaxInFlight[T Tier, K comparable](max uint8) Option[T, K] {
	return func(p *Pool[T, K]) {
		p.maxInFlight = max
	}
}

// WithTierHeadroom sets the free RPS margin required before admitting tier.
func WithTierHeadroom[T Tier, K comparable](
	tier T, headroom float64,
) Option[T, K] {
	return func(p *Pool[T, K]) {
		p.mapTierToHeadroom[tier] = headroom
	}
}

// WithFailoverStatuses sets the HTTP status codes that trigger node failover.
func WithFailoverStatuses[T Tier, K comparable](
	statuses ...int,
) Option[T, K] {
	return func(p *Pool[T, K]) {
		mapStatusToFailover := make(map[int]struct{}, len(statuses))
		for _, code := range statuses {
			mapStatusToFailover[code] = struct{}{}
		}
		p.mapStatusToFailover = mapStatusToFailover
	}
}

// WithMaxAttempts sets the maximum number of endpoint attempts per Do call.
func WithMaxAttempts[T Tier, K comparable](attempts uint8) Option[T, K] {
	return func(p *Pool[T, K]) {
		p.maxAttempts = attempts
	}
}

// WithBackoff sets the Fibonacci backoff base and per-step maximum duration.
func WithBackoff[T Tier, K comparable](
	base time.Duration, max time.Duration,
) Option[T, K] {
	return func(p *Pool[T, K]) {
		p.backoffBase = base
		p.backoffMax = max
	}
}

// WithHealthCheck enables periodic health probing on all endpoints.
func WithHealthCheck[T Tier, K comparable](
	interval time.Duration, probe HealthProbe[K],
) Option[T, K] {
	return func(p *Pool[T, K]) {
		p.healthInterval = interval
		p.probe = probe
	}
}

// withNowFunc overrides the time source used for timestamps and scheduling.
func withNowFunc[T Tier, K comparable](fn func() time.Time) Option[T, K] {
	return func(p *Pool[T, K]) {
		p.nowFn = fn
	}
}
