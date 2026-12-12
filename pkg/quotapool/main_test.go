package quotapool_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/uthereal/quotapool-go/pkg/quotapool"
)

// testTier defines three priority tiers for integration tests.
type testTier int

// tierCriticalPlus is the highest-priority tier.
const tierCriticalPlus testTier = 0

// tierCritical is the mid-priority tier.
const tierCritical testTier = 1

// tierSheddable is the lowest-priority tier.
const tierSheddable testTier = 2

// fakeClock provides a controllable Clock implementation for unit tests.
type fakeClock struct {
	now atomic.Int64
}

// newFakeClock constructs a fakeClock initialized to start.
func newFakeClock(start time.Time) *fakeClock {
	c := &fakeClock{}
	c.now.Store(start.UnixNano())
	return c
}

// Now returns the fakeClock's current timestamp.
func (c *fakeClock) Now() time.Time {
	return time.Unix(0, c.now.Load())
}

// Advance moves the fakeClock forward by d.
func (c *fakeClock) Advance(d time.Duration) {
	c.now.Add(int64(d))
}

// newStatusServer creates an httptest.Server responding with status and body.
func newStatusServer(
	t *testing.T, status int, body string,
) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
		},
	))
	t.Cleanup(srv.Close)
	return srv
}

// getRequest builds a simple HTTP GET RequestFunc targeting path.
func getRequest(path string) quotapool.RequestFunc {
	return func(ctx context.Context, baseURL string) (*http.Request, error) {
		return http.NewRequestWithContext(
			ctx, http.MethodGet, baseURL+path, nil,
		)
	}
}
