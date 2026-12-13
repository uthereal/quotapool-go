package quotapool

import (
	"errors"

	"github.com/uthereal/quotapool-go/internal/lease"
)

// ErrCapacityInsufficient indicates that pool capacity cannot satisfy a lease.
var ErrCapacityInsufficient = lease.ErrCapacityInsufficient

// ErrWaitTimeout indicates that waiting for lease capacity exceeded MaxWait.
var ErrWaitTimeout = lease.ErrWaitTimeout

// ErrShedCapacityDrop indicates an active lease was shed after capacity fell.
var ErrShedCapacityDrop = lease.ErrShedCapacityDrop

// ErrShedPreempted indicates an active lease was preempted by higher priority.
var ErrShedPreempted = lease.ErrShedPreempted

// ErrInvalidDeadline indicates that a lease deadline is zero.
var ErrInvalidDeadline = lease.ErrInvalidDeadline

// ErrNoHealthyNodes indicates that no untried healthy endpoints remain.
var ErrNoHealthyNodes = errors.New("no healthy nodes available")

// ErrMaxAttemptsExceeded indicates all configured failover attempts failed.
var ErrMaxAttemptsExceeded = errors.New("maximum request attempts exceeded")

// ErrPoolClosed indicates that the pool has been closed.
var ErrPoolClosed = lease.ErrPoolClosed

// ErrNoEndpoints indicates that NewPool was called with an empty endpoint list.
var ErrNoEndpoints = errors.New("at least one endpoint is required")
