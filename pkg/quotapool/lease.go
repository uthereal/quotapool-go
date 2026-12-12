package quotapool

import (
	"context"
	"errors"
	"io"

	"github.com/uthereal/quotapool-go/internal/dispatch"
	"github.com/uthereal/quotapool-go/internal/lease"
)

// Lease represents an admitted quota reservation for a multi-request job.
type Lease[T Tier] interface {
	// Do executes a request through the lease with capacity-gated failover.
	Do(ctx context.Context, fn RequestFunc) (resp *Response, err error)

	// Adjust updates the remaining request count with sunk-cost protection.
	Adjust(remaining uint32) (err error)

	// Renew atomically rolls the lease into a new window without releasing it.
	Renew(spec LeaseSpec[T]) (err error)

	// Context returns the lease context cancelled when shed or closed.
	Context() (ctx context.Context)

	// Close releases the lease reservation and wakes waiting acquisitions.
	Close()
}

// defaultLease implements Lease on top of internal lease and dispatch layers.
type defaultLease[T Tier] struct {
	pool  *defaultPool[T]
	inner *lease.Lease[T]
}

// Do dispatches a request built by fn and transparently fails over on errors.
func (l *defaultLease[T]) Do(
	ctx context.Context, fn RequestFunc,
) (*Response, error) {
	ctxCall, cancelCall := context.WithCancelCause(ctx)
	defer cancelCall(nil)

	leaseCtx := l.inner.Context()
	stopWatch := context.AfterFunc(leaseCtx, func() {
		cancelCall(context.Cause(leaseCtx))
	})
	defer stopWatch()

	inProfile := l.inner.ConsumeInProfile()
	mapTriedToUsed := make(map[string]struct{}, l.pool.maxAttempts)
	var failovers uint8

	for attempt := uint8(1); attempt <= l.pool.maxAttempts; attempt++ {
		if ctxCall.Err() != nil {
			return nil, context.Cause(ctxCall)
		}
		if !l.pool.nodes.HasHealthyExcluding(mapTriedToUsed) {
			return nil, ErrNoHealthyNodes
		}

		handle, err := l.pool.scheduler.Acquire(ctxCall, dispatch.Request[T]{
			Tier:      l.inner.Tier(),
			InProfile: inProfile || attempt > 1,
			Deadline:  l.inner.Deadline(),
			Exclude:   mapTriedToUsed,
		})
		if err != nil {
			switch {
			case errors.Is(err, dispatch.ErrClosed):
				return nil, ErrPoolClosed
			default:
				return nil, err
			}
		}

		ep := handle.Target()
		mapTriedToUsed[ep.ID] = struct{}{}

		req, err := fn(ctxCall, ep.BaseURL)
		if err != nil {
			handle.Done(false)
			return nil, err
		}

		httpResp, err := ep.Client.Do(req)
		if err != nil {
			if ctxCall.Err() != nil {
				handle.Done(false)
				return nil, context.Cause(ctxCall)
			}
			handle.Done(true)
			if ctxCall.Err() != nil {
				return nil, context.Cause(ctxCall)
			}
			if !l.pool.nodes.HasHealthyExcluding(mapTriedToUsed) {
				return nil, ErrNoHealthyNodes
			}
			failovers++
			continue
		}

		_, shouldFailover := l.pool.mapStatusToFailover[httpResp.StatusCode]
		if shouldFailover {
			_, _ = io.Copy(io.Discard, httpResp.Body)
			_ = httpResp.Body.Close()
			handle.Done(true)
			if ctxCall.Err() != nil {
				return nil, context.Cause(ctxCall)
			}
			if !l.pool.nodes.HasHealthyExcluding(mapTriedToUsed) {
				return nil, ErrNoHealthyNodes
			}
			failovers++
			continue
		}

		body, err := io.ReadAll(httpResp.Body)
		_ = httpResp.Body.Close()
		handle.Done(false)
		if err != nil {
			return nil, err
		}

		l.inner.RecordSuccess()
		return &Response{
			StatusCode: httpResp.StatusCode,
			Header:     httpResp.Header.Clone(),
			Body:       body,
			EndpointID: ep.ID,
			Failovers:  failovers,
		}, nil
	}

	return nil, ErrMaxAttemptsExceeded
}

// Adjust updates the remaining request count with sunk-cost protection.
func (l *defaultLease[T]) Adjust(remaining uint32) error {
	return l.inner.Adjust(remaining)
}

// Renew atomically rolls the lease into spec without releasing its slot.
func (l *defaultLease[T]) Renew(spec LeaseSpec[T]) error {
	return l.inner.Renew(lease.Spec[T]{
		Tier:              spec.Tier,
		EstimatedRequests: spec.EstimatedRequests,
		Deadline:          spec.Deadline,
		MaxWait:           spec.MaxWait,
	})
}

// Context returns the lease context cancelled when shed or closed.
func (l *defaultLease[T]) Context() context.Context {
	return l.inner.Context()
}

// Close releases the lease reservation and wakes waiting acquisitions.
func (l *defaultLease[T]) Close() {
	l.inner.Close()
}
