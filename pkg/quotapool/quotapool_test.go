package quotapool_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/uthereal/quotapool-go/pkg/quotapool"
)

func TestNewPoolRequiresEndpoints(t *testing.T) {
	_, err := quotapool.NewPool[testTier](nil)
	require.ErrorIs(t, err, quotapool.ErrNoEndpoints)
}

func TestPoolFailoverOn502AndStats(t *testing.T) {
	badSrv := newStatusServer(t, http.StatusBadGateway, "bad gateway")
	goodSrv := newStatusServer(t, http.StatusOK, "hello")

	endpoints := []quotapool.Endpoint{
		{ID: "bad", BaseURL: badSrv.URL, Client: badSrv.Client()},
		{ID: "good", BaseURL: goodSrv.URL, Client: goodSrv.Client()},
	}

	pool, err := quotapool.NewPool[testTier](
		endpoints,
		quotapool.WithRatePerNode[testTier](2),
		quotapool.WithMaxInFlight[testTier](2),
		quotapool.WithMaxAttempts[testTier](2),
		quotapool.WithBackoff[testTier](5*time.Second, 30*time.Second),
	)
	require.NoError(t, err)
	defer func() {
		_ = pool.Close()
	}()

	ctxTimeout, cancelTimeout := context.WithTimeout(
		context.Background(), 5*time.Second,
	)
	defer cancelTimeout()

	l, err := pool.AcquireLease(ctxTimeout, quotapool.LeaseSpec[testTier]{
		Tier:              tierCriticalPlus,
		EstimatedRequests: 2,
		Deadline:          time.Now().Add(5 * time.Second),
	})
	require.NoError(t, err)
	defer l.Close()

	resp, err := l.Do(ctxTimeout, getRequest("/ping"))
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "good", resp.EndpointID)
	assert.Equal(t, []byte("hello"), resp.Body)

	// Second call must hit the healthy node directly without failover.
	resp2, err := l.Do(ctxTimeout, getRequest("/ping"))
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, resp2.StatusCode)
	assert.Equal(t, "good", resp2.EndpointID)
	assert.Equal(t, uint8(0), resp2.Failovers)

	stats := pool.Stats()
	assert.Equal(t, 2, stats.TotalNodes)
	assert.Equal(t, 1, stats.ActiveLeases)
}

func TestPoolSheddingOnCapacityDropDuringFailover(t *testing.T) {
	badSrv := newStatusServer(t, http.StatusBadGateway, "bad gateway")
	goodSrv := newStatusServer(t, http.StatusOK, "ok")

	endpoints := []quotapool.Endpoint{
		{ID: "bad", BaseURL: badSrv.URL, Client: badSrv.Client()},
		{ID: "good", BaseURL: goodSrv.URL, Client: goodSrv.Client()},
	}

	pool, err := quotapool.NewPool[testTier](
		endpoints,
		quotapool.WithRatePerNode[testTier](1),
		quotapool.WithMaxInFlight[testTier](2),
		quotapool.WithMaxAttempts[testTier](2),
		quotapool.WithBackoff[testTier](10*time.Second, 30*time.Second),
	)
	require.NoError(t, err)
	defer func() {
		_ = pool.Close()
	}()

	ctxTimeout, cancelTimeout := context.WithTimeout(
		context.Background(), 5*time.Second,
	)
	defer cancelTimeout()

	// Top tier takes 0.9 RPS; sheddable takes 0.9 RPS (total 1.8 RPS <= 2.0).
	lTop, err := pool.AcquireLease(ctxTimeout, quotapool.LeaseSpec[testTier]{
		Tier:              tierCriticalPlus,
		EstimatedRequests: 9,
		Deadline:          time.Now().Add(10 * time.Second),
	})
	require.NoError(t, err)
	defer lTop.Close()

	lLow, err := pool.AcquireLease(ctxTimeout, quotapool.LeaseSpec[testTier]{
		Tier:              tierSheddable,
		EstimatedRequests: 9,
		Deadline:          time.Now().Add(10 * time.Second),
	})
	require.NoError(t, err)
	defer lLow.Close()

	// Firing a request on lTop will hit badSrv -> failover to goodSrv,
	// dropping pool capacity from 2.0 to 1.0 RPS and shedding lLow.
	resp, err := lTop.Do(ctxTimeout, getRequest("/work"))
	require.NoError(t, err)
	assert.Equal(t, "good", resp.EndpointID)
	assert.Equal(t, uint8(1), resp.Failovers)

	require.ErrorIs(
		t, context.Cause(lLow.Context()), quotapool.ErrShedCapacityDrop,
	)
}

func TestPoolEstimatorAndZeroValue(t *testing.T) {
	srv := newStatusServer(t, http.StatusOK, "ok")

	pool, err := quotapool.NewPool[testTier](
		[]quotapool.Endpoint{
			{ID: "n1", BaseURL: srv.URL, Client: srv.Client()},
		},
		quotapool.WithTierHeadroom[testTier](tierCritical, 0.5),
		quotapool.WithFailoverStatuses[testTier](
			http.StatusBadGateway, http.StatusServiceUnavailable,
		),
	)
	require.NoError(t, err)
	defer func() {
		_ = pool.Close()
	}()

	var zeroEst quotapool.Estimator
	assert.Equal(t, uint32(0), zeroEst.Percentile(0.9))
	zeroEst.Record(10)
	zeroEst.Record(20)
	assert.Equal(t, uint32(20), zeroEst.Percentile(0.9))

	est := quotapool.NewEstimator(3, 5)
	assert.Equal(t, uint32(5), est.Percentile(0.9))
	est.Record(8)
	est.Record(12)
	est.Record(16)
	assert.Equal(t, uint32(16), est.Percentile(0.9))
	est.Record(100)
	assert.Equal(t, uint32(12), est.Percentile(0.0))
	assert.Equal(t, uint32(100), est.Percentile(1.0))

	stats := pool.Stats()
	assert.Equal(t, 1, stats.TotalNodes)
	assert.Equal(t, 1, stats.AliveNodes)
	assert.InDelta(t, 1.0, stats.EffectiveRPS, 0.001)

	_, err = pool.AcquireLease(
		context.Background(),
		quotapool.LeaseSpec[testTier]{
			Tier:              tierCriticalPlus,
			EstimatedRequests: 1,
		},
	)
	require.ErrorIs(t, err, quotapool.ErrInvalidDeadline)
}
