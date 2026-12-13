package dispatch

import "time"

// Option configures a Scheduler during construction.
type Option[T ~int, K comparable, H any] func(*Scheduler[T, K, H])

// WithNowFunc overrides the clock function used for timer calculations.
func WithNowFunc[T ~int, K comparable, H any](
	fn func() time.Time,
) Option[T, K, H] {
	return func(s *Scheduler[T, K, H]) {
		s.nowFn = fn
	}
}
