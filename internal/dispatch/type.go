package dispatch

import "time"

// AcquireFunc attempts to claim a ready resource handle not in exclude.
type AcquireFunc[H any] func(
	now time.Time, exclude map[string]struct{},
) (handle H, nextReady time.Time, ok bool)

// Request describes the scheduling priority and exclusions for an Acquire call.
type Request[T ~int] struct {
	Tier      T
	InProfile bool
	Deadline  time.Time
	Exclude   map[string]struct{}
}
