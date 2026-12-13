package lease

import "time"

// TagCapacity describes the node counts and sustainable RPS for a tag.
type TagCapacity struct {
	TotalNodes   int
	AliveNodes   int
	EffectiveRPS float64
}

// CapacityFunc returns the node counts and sustainable RPS for tag at now.
type CapacityFunc[K comparable] func(now time.Time, tag K) TagCapacity

// OverlapFunc reports whether two tags share at least one eligible node.
type OverlapFunc[K comparable] func(a K, b K) bool

// Spec defines the admission parameters for acquiring or renewing a lease.
type Spec[T ~int, K comparable] struct {
	Tier              T
	Tag               K
	EstimatedRequests uint32
	Deadline          time.Time
	MaxWait           time.Duration
}
