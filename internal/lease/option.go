package lease

import "time"

// Option configures a Manager during construction.
type Option[T ~int, K comparable] func(*Manager[T, K])

// WithTierHeadroom sets the free RPS margin required before admitting tier.
func WithTierHeadroom[T ~int, K comparable](
	tier T, headroom float64,
) Option[T, K] {
	return func(m *Manager[T, K]) {
		m.mapTierToHeadroom[tier] = headroom
	}
}

// WithNowFunc overrides the clock function used for rate calculations.
func WithNowFunc[T ~int, K comparable](fn func() time.Time) Option[T, K] {
	return func(m *Manager[T, K]) {
		m.nowFn = fn
	}
}

// WithOverlapFunc sets the predicate reporting whether two tags share nodes.
func WithOverlapFunc[T ~int, K comparable](fn OverlapFunc[K]) Option[T, K] {
	return func(m *Manager[T, K]) {
		m.overlapFn = fn
	}
}
