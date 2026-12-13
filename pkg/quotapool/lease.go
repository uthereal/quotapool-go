package quotapool

import (
	"context"
	"errors"
	"io"

	"github.com/uthereal/quotapool-go/internal/dispatch"
	"github.com/uthereal/quotapool-go/internal/lease"
)

// Lease represents an admitted quota reservation for a multi-request job.
type Lease[T Tier, K comparable] struct {
	pool  *Pool[T, K]
	inner *lease.Lease[T, K]
}

// Do executes a request through the lease with capacity-gated failover.
func (l *Lease[T, K]) Do(
	ctx context.Context, fn RequestFunc,
) (*Response, error) {
	ctxCall, cancelCall := context.WithCancelCause(ctx)
	defer cancelCall(nil)

	leaseCtx := l.inner.Context()
	stopWatch := context.AfterFunc(leaseCtx, func() {
		cancelCall(context.Cause(leaseCtx))
	})
	defer stopWatch()

	tag := l.inner.Tag()
	inProfile := l.inner.ConsumeInProfile()
	mapTriedToUsed := make(map[string]struct{}, l.pool.maxAttempts)
	var failovers uint8

	for attempt := range l.pool.maxAttempts {
		if !l.pool.nodes.HasHealthyExcluding(tag, mapTriedToUsed) {
			return nil, ErrNoHealthyNodes
		}

		handle, err := l.pool.scheduler.Acquire(ctxCall, dispatch.Request[T, K]{
			Tier:      l.inner.Tier(),
			Tag:       tag,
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
			failovers++
			continue
		}

		_, shouldFailover := l.pool.mapStatusToFailover[httpResp.StatusCode]
		if shouldFailover {
			_, _ = io.Copy(io.Discard, httpResp.Body)
			_ = httpResp.Body.Close()
			handle.Done(true)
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
func (l *Lease[T, K]) Adjust(remaining uint32) error {
	return l.inner.Adjust(remaining)
}

// Renew atomically rolls the lease into spec without releasing its slot.
func (l *Lease[T, K]) Renew(spec LeaseSpec[T, K]) error {
	return l.inner.Renew(lease.Spec[T, K]{
		Tier:              spec.Tier,
		Tag:               spec.Tag,
		EstimatedRequests: spec.EstimatedRequests,
		Deadline:          spec.Deadline,
		MaxWait:           spec.MaxWait,
	})
}

// Context returns the lease context cancelled when shed or closed.
func (l *Lease[T, K]) Context() context.Context {
	return l.inner.Context()
}

// Close releases the lease reservation and wakes waiting acquisitions.
func (l *Lease[T, K]) Close() {
	l.inner.Close()
}
