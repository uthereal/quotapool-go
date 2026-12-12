package lease

import "time"

// Spec defines the admission parameters for acquiring or renewing a lease.
type Spec[T ~int] struct {
	Tier              T
	EstimatedRequests uint32
	Deadline          time.Time
	MaxWait           time.Duration
}
