package dispatch

import "time"

// AcquireFunc attempts to claim a ready resource handle for tag not in exclude.
type AcquireFunc[H any, K comparable] func(
	now time.Time, tag K, exclude map[string]struct{},
) (handle H, nextReady time.Time, ok bool)

// Request describes the scheduling priority, tag, and exclusions for Acquire.
type Request[T ~int, K comparable] struct {
	Tier      T
	Tag       K
	InProfile bool
	Deadline  time.Time
	Exclude   map[string]struct{}
}
