package dispatch

import "time"

// Option configures a Scheduler during construction.
type Option[T ~int, H any] func(*Scheduler[T, H])

// WithNowFunc overrides the clock function used for timer calculations.
func WithNowFunc[T ~int, H any](fn func() time.Time) Option[T, H] {
	return func(s *Scheduler[T, H]) {
		s.nowFn = fn
	}
}
