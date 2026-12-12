package lease

import "time"

// Option configures a Manager during construction.
type Option[T ~int] func(*Manager[T])

// WithTierHeadroom sets the free RPS margin required before admitting tier.
func WithTierHeadroom[T ~int](tier T, headroom float64) Option[T] {
	return func(m *Manager[T]) {
		m.mapTierToHeadroom[tier] = headroom
	}
}

// WithNowFunc overrides the clock function used for rate calculations.
func WithNowFunc[T ~int](fn func() time.Time) Option[T] {
	return func(m *Manager[T]) {
		m.nowFn = fn
	}
}
