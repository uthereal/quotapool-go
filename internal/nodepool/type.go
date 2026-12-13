package nodepool

import "context"

// Input defines a node identifier, target handle, and capability tags.
type Input[T any, K comparable] struct {
	ID     string
	Target T
	Tags   []K
}

// ProbeFunc checks whether a node target is healthy.
type ProbeFunc[T any] func(ctx context.Context, target T) error

// Stats holds a point-in-time snapshot of node pool health and throughput.
type Stats struct {
	TotalNodes     int
	AliveNodes     int
	DeadNodes      int
	MaxRPS         float64
	EffectiveRPS   float64
	ActiveInFlight int
}
