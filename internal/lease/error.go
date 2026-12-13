package lease

import "errors"

// ErrCapacityInsufficient indicates that pool capacity cannot satisfy a lease.
var ErrCapacityInsufficient = errors.New("insufficient capacity for lease")

// ErrNoHealthyNodes indicates that no healthy endpoints match the request tag.
var ErrNoHealthyNodes = errors.New("no healthy nodes available")

// ErrWaitTimeout indicates that waiting for lease capacity exceeded MaxWait.
var ErrWaitTimeout = errors.New("timed out waiting for lease capacity")

// ErrShedCapacityDrop indicates an active lease was shed after capacity fell.
var ErrShedCapacityDrop = errors.New("lease shed due to capacity compression")

// ErrShedPreempted indicates an active lease was preempted by higher priority.
var ErrShedPreempted = errors.New("lease preempted by higher-priority work")

// ErrPoolClosed indicates that the pool has been closed.
var ErrPoolClosed = errors.New("pool is closed")

// ErrInvalidDeadline indicates that a lease deadline is zero.
var ErrInvalidDeadline = errors.New("lease deadline must not be zero")
