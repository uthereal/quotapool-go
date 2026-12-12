package nodepool

import "time"

// Option configures a Pool during construction.
type Option[T any] func(*Pool[T])

// WithRatePerNode sets the integer requests-per-second limit for each node.
func WithRatePerNode[T any](rps uint8) Option[T] {
	return func(p *Pool[T]) {
		p.ratePerNode = rps
	}
}

// WithMaxInFlight sets the maximum concurrent in-flight calls per node.
func WithMaxInFlight[T any](max uint8) Option[T] {
	return func(p *Pool[T]) {
		p.maxInFlight = max
	}
}

// WithBackoff sets the Fibonacci backoff base and per-step cap durations.
func WithBackoff[T any](base time.Duration, max time.Duration) Option[T] {
	return func(p *Pool[T]) {
		p.backoffBase = base
		p.backoffMax = max
	}
}

// WithHealthCheck configures periodic health probing for nodes in the pool.
func WithHealthCheck[T any](
	interval time.Duration, probe ProbeFunc[T],
) Option[T] {
	return func(p *Pool[T]) {
		p.healthInterval = interval
		p.probe = probe
	}
}

// WithOnCapacityChange registers a callback invoked when node health changes.
func WithOnCapacityChange[T any](fn func()) Option[T] {
	return func(p *Pool[T]) {
		p.onCapacityChange = fn
	}
}

// WithOnSlotRelease registers a callback invoked when an in-flight slot frees.
func WithOnSlotRelease[T any](fn func()) Option[T] {
	return func(p *Pool[T]) {
		p.onSlotRelease = fn
	}
}

// WithNowFunc overrides the clock function used for timestamps and latency.
func WithNowFunc[T any](fn func() time.Time) Option[T] {
	return func(p *Pool[T]) {
		p.nowFn = fn
	}
}
