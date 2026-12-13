package quotapool_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/uthereal/quotapool-go/pkg/quotapool"
)

// testTier defines three priority tiers for integration tests.
type testTier int

// testTag defines capability tags for integration tests.
type testTag string

// tierCriticalPlus is the highest-priority tier.
const tierCriticalPlus testTier = 0

// tierCritical is the mid-priority tier.
const tierCritical testTier = 1

// tierSheddable is the lowest-priority tier.
const tierSheddable testTier = 2

// tagGeneral identifies endpoints capable of general requests.
const tagGeneral testTag = "general"

// tagGlobal identifies global-region endpoints.
const tagGlobal testTag = "global"

// tagGlobalMatchList identifies global match-list endpoints.
const tagGlobalMatchList testTag = "global:match_list"

// tagGarena identifies garena-region endpoints.
const tagGarena testTag = "garena"

// tagMissing is a capability tag assigned to zero endpoints.
const tagMissing testTag = "missing"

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

// newTimestampServer creates an httptest.Server recording request timestamps.
func newTimestampServer(t *testing.T) (*httptest.Server, func() []time.Time) {
	t.Helper()
	var mu sync.Mutex
	var hits []time.Time
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			hits = append(hits, time.Now())
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		},
	))
	t.Cleanup(srv.Close)
	return srv, func() []time.Time {
		mu.Lock()
		defer mu.Unlock()
		out := make([]time.Time, len(hits))
		copy(out, hits)
		return out
	}
}

// getRequest builds a simple HTTP GET RequestFunc targeting path.
func getRequest(path string) quotapool.RequestFunc {
	return func(ctx context.Context, baseURL string) (*http.Request, error) {
		return http.NewRequestWithContext(
			ctx, http.MethodGet, baseURL+path, nil,
		)
	}
}
