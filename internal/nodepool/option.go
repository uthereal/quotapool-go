package nodepool

import "time"

// Option configures a Pool during construction.
type Option[T any, K comparable] func(*Pool[T, K])

// WithRatePerNode sets the integer requests-per-second limit for each node.
func WithRatePerNode[T any, K comparable](rps uint8) Option[T, K] {
	return func(p *Pool[T, K]) {
		p.ratePerNode = rps
	}
}

// WithMaxInFlight sets the maximum concurrent in-flight calls per node.
func WithMaxInFlight[T any, K comparable](max uint8) Option[T, K] {
	return func(p *Pool[T, K]) {
		p.maxInFlight = max
	}
}

// WithBackoff sets the Fibonacci backoff base and per-step cap durations.
func WithBackoff[T any, K comparable](
	base time.Duration, max time.Duration,
) Option[T, K] {
	return func(p *Pool[T, K]) {
		p.backoffBase = base
		p.backoffMax = max
	}
}

// WithHealthCheck configures periodic health probing for nodes in the pool.
func WithHealthCheck[T any, K comparable](
	interval time.Duration, probe ProbeFunc[T],
) Option[T, K] {
	return func(p *Pool[T, K]) {
		p.healthInterval = interval
		p.probe = probe
	}
}

// WithOnCapacityChange registers a callback invoked when node health changes.
func WithOnCapacityChange[T any, K comparable](fn func()) Option[T, K] {
	return func(p *Pool[T, K]) {
		p.onCapacityChange = fn
	}
}

// WithOnSlotRelease registers a callback invoked when an in-flight slot frees.
func WithOnSlotRelease[T any, K comparable](fn func()) Option[T, K] {
	return func(p *Pool[T, K]) {
		p.onSlotRelease = fn
	}
}

// WithNowFunc overrides the clock function used for timestamps and latency.
func WithNowFunc[T any, K comparable](fn func() time.Time) Option[T, K] {
	return func(p *Pool[T, K]) {
		p.nowFn = fn
	}
}
