package quotapool_test

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/uthereal/quotapool-go/pkg/quotapool"
)

func TestNewPoolRequiresEndpoints(t *testing.T) {
	_, err := quotapool.NewPool[testTier, testTag](nil)
	require.ErrorIs(t, err, quotapool.ErrNoEndpoints)
}

func TestPoolFailoverOn502AndStats(t *testing.T) {
	badSrv := newStatusServer(t, http.StatusBadGateway, "bad gateway")
	goodSrv := newStatusServer(t, http.StatusOK, "hello")

	endpoints := []quotapool.Endpoint[testTag]{
		{ID: "bad", BaseURL: badSrv.URL, Client: badSrv.Client()},
		{ID: "good", BaseURL: goodSrv.URL, Client: goodSrv.Client()},
	}

	pool, err := quotapool.NewPool[testTier, testTag](
		endpoints,
		quotapool.WithRatePerNode[testTier, testTag](2),
		quotapool.WithMaxInFlight[testTier, testTag](2),
		quotapool.WithMaxAttempts[testTier, testTag](2),
		quotapool.WithBackoff[testTier, testTag](5*time.Second, 30*time.Second),
	)
	require.NoError(t, err)
	defer func() {
		_ = pool.Close()
	}()

	ctxTimeout, cancelTimeout := context.WithTimeout(
		context.Background(), 5*time.Second,
	)
	defer cancelTimeout()

	l, err := pool.AcquireLease(
		ctxTimeout,
		quotapool.LeaseSpec[testTier, testTag]{
			Tier:              tierCriticalPlus,
			EstimatedRequests: 2,
			Deadline:          time.Now().Add(5 * time.Second),
		},
	)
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

	endpoints := []quotapool.Endpoint[testTag]{
		{ID: "bad", BaseURL: badSrv.URL, Client: badSrv.Client()},
		{ID: "good", BaseURL: goodSrv.URL, Client: goodSrv.Client()},
	}

	pool, err := quotapool.NewPool[testTier, testTag](
		endpoints,
		quotapool.WithRatePerNode[testTier, testTag](1),
		quotapool.WithMaxInFlight[testTier, testTag](2),
		quotapool.WithMaxAttempts[testTier, testTag](2),
		quotapool.WithBackoff[testTier, testTag](
			10*time.Second, 30*time.Second,
		),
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
	lTop, err := pool.AcquireLease(
		ctxTimeout,
		quotapool.LeaseSpec[testTier, testTag]{
			Tier:              tierCriticalPlus,
			EstimatedRequests: 9,
			Deadline:          time.Now().Add(10 * time.Second),
		},
	)
	require.NoError(t, err)
	defer lTop.Close()

	lLow, err := pool.AcquireLease(
		ctxTimeout,
		quotapool.LeaseSpec[testTier, testTag]{
			Tier:              tierSheddable,
			EstimatedRequests: 9,
			Deadline:          time.Now().Add(10 * time.Second),
		},
	)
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

	pool, err := quotapool.NewPool[testTier, testTag](
		[]quotapool.Endpoint[testTag]{
			{ID: "n1", BaseURL: srv.URL, Client: srv.Client()},
		},
		quotapool.WithTierHeadroom[testTier, testTag](tierCritical, 0.5),
		quotapool.WithFailoverStatuses[testTier, testTag](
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
		quotapool.LeaseSpec[testTier, testTag]{
			Tier:              tierCriticalPlus,
			EstimatedRequests: 1,
		},
	)
	require.ErrorIs(t, err, quotapool.ErrInvalidDeadline)
}

func TestPoolOverlappingTagsEnforceStrictRatePerHost(t *testing.T) {
	srv, getHits := newTimestampServer(t)

	pool, err := quotapool.NewPool[testTier, testTag](
		[]quotapool.Endpoint[testTag]{
			{
				ID:      "shared-host",
				BaseURL: srv.URL,
				Client:  srv.Client(),
				Tags:    []testTag{tagGeneral, tagGlobal, tagGlobalMatchList},
			},
		},
		quotapool.WithRatePerNode[testTier, testTag](1),
		quotapool.WithMaxInFlight[testTier, testTag](3),
	)
	require.NoError(t, err)
	defer func() {
		_ = pool.Close()
	}()

	ctxTimeout, cancelTimeout := context.WithTimeout(
		context.Background(), 5*time.Second,
	)
	defer cancelTimeout()

	// Two concurrent leases on different tags sharing the same physical host.
	l1, err := pool.AcquireLease(
		ctxTimeout,
		quotapool.LeaseSpec[testTier, testTag]{
			Tier:              tierCriticalPlus,
			Tag:               tagGlobal,
			EstimatedRequests: 4,
			Deadline:          time.Now().Add(10 * time.Second),
		},
	)
	require.NoError(t, err)
	defer l1.Close()

	l2, err := pool.AcquireLease(
		ctxTimeout,
		quotapool.LeaseSpec[testTier, testTag]{
			Tier:              tierCriticalPlus,
			Tag:               tagGlobalMatchList,
			EstimatedRequests: 4,
			Deadline:          time.Now().Add(10 * time.Second),
		},
	)
	require.NoError(t, err)
	defer l2.Close()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		resp, doErr := l1.Do(ctxTimeout, getRequest("/global"))
		require.NoError(t, doErr)
		assert.Equal(t, "shared-host", resp.EndpointID)
	}()
	go func() {
		defer wg.Done()
		resp, doErr := l2.Do(ctxTimeout, getRequest("/match_list"))
		require.NoError(t, doErr)
		assert.Equal(t, "shared-host", resp.EndpointID)
	}()
	wg.Wait()

	hits := getHits()
	require.Len(t, hits, 2)
	gap := hits[1].Sub(hits[0])
	assert.GreaterOrEqual(t, gap, 900*time.Millisecond)
}

func TestPoolZeroTagMatchesAllEndpoints(t *testing.T) {
	srv1 := newStatusServer(t, http.StatusOK, "n1")
	srv2 := newStatusServer(t, http.StatusOK, "n2")

	pool, err := quotapool.NewPool[testTier, testTag](
		[]quotapool.Endpoint[testTag]{
			{
				ID:      "n1",
				BaseURL: srv1.URL,
				Client:  srv1.Client(),
				Tags:    []testTag{tagGlobal},
			},
			{
				ID:      "n2",
				BaseURL: srv2.URL,
				Client:  srv2.Client(),
				Tags:    []testTag{tagGarena},
			},
		},
		quotapool.WithRatePerNode[testTier, testTag](1),
		quotapool.WithMaxInFlight[testTier, testTag](2),
	)
	require.NoError(t, err)
	defer func() {
		_ = pool.Close()
	}()

	ctxTimeout, cancelTimeout := context.WithTimeout(
		context.Background(), 5*time.Second,
	)
	defer cancelTimeout()

	// Zero tag ("") matches both n1 and n2 -> 2.0 RPS capacity.
	l, err := pool.AcquireLease(
		ctxTimeout,
		quotapool.LeaseSpec[testTier, testTag]{
			Tier:              tierCriticalPlus,
			EstimatedRequests: 2,
			Deadline:          time.Now().Add(2 * time.Second),
		},
	)
	require.NoError(t, err)
	defer l.Close()

	resp1, err := l.Do(ctxTimeout, getRequest("/a"))
	require.NoError(t, err)
	resp2, err := l.Do(ctxTimeout, getRequest("/b"))
	require.NoError(t, err)

	assert.NotEqual(t, resp1.EndpointID, resp2.EndpointID)
}

func TestPoolMissingTagReturnsNoHealthyNodesImmediately(t *testing.T) {
	srv := newStatusServer(t, http.StatusOK, "ok")

	pool, err := quotapool.NewPool[testTier, testTag](
		[]quotapool.Endpoint[testTag]{
			{
				ID:      "n1",
				BaseURL: srv.URL,
				Client:  srv.Client(),
				Tags:    []testTag{tagGlobal},
			},
		},
	)
	require.NoError(t, err)
	defer func() {
		_ = pool.Close()
	}()

	ctxTimeout, cancelTimeout := context.WithTimeout(
		context.Background(), 5*time.Second,
	)
	defer cancelTimeout()

	start := time.Now()
	_, err = pool.AcquireLease(
		ctxTimeout,
		quotapool.LeaseSpec[testTier, testTag]{
			Tier:              tierCriticalPlus,
			Tag:               tagMissing,
			EstimatedRequests: 1,
			Deadline:          time.Now().Add(10 * time.Second),
			MaxWait:           2 * time.Second,
		},
	)
	require.ErrorIs(t, err, quotapool.ErrNoHealthyNodes)
	assert.Less(t, time.Since(start), 500*time.Millisecond)
}

func TestPoolStatsForTag(t *testing.T) {
	badGlobal := newStatusServer(t, http.StatusBadGateway, "down")
	goodGlobal := newStatusServer(t, http.StatusOK, "ok")
	goodGarena := newStatusServer(t, http.StatusOK, "ok")

	pool, err := quotapool.NewPool[testTier, testTag](
		[]quotapool.Endpoint[testTag]{
			{
				ID:      "global-bad",
				BaseURL: badGlobal.URL,
				Client:  badGlobal.Client(),
				Tags:    []testTag{tagGeneral, tagGlobal},
			},
			{
				ID:      "global-good",
				BaseURL: goodGlobal.URL,
				Client:  goodGlobal.Client(),
				Tags:    []testTag{tagGeneral, tagGlobal, tagGlobalMatchList},
			},
			{
				ID:      "garena-good",
				BaseURL: goodGarena.URL,
				Client:  goodGarena.Client(),
				Tags:    []testTag{tagGeneral, tagGarena},
			},
		},
		quotapool.WithRatePerNode[testTier, testTag](1),
		quotapool.WithMaxInFlight[testTier, testTag](2),
		quotapool.WithMaxAttempts[testTier, testTag](2),
		quotapool.WithBackoff[testTier, testTag](
			10*time.Second, 30*time.Second,
		),
	)
	require.NoError(t, err)
	defer func() {
		_ = pool.Close()
	}()

	ctxTimeout, cancelTimeout := context.WithTimeout(
		context.Background(), 5*time.Second,
	)
	defer cancelTimeout()

	// Acquire 0.5 RPS on global and 0.4 RPS on garena.
	lGlobal, err := pool.AcquireLease(
		ctxTimeout,
		quotapool.LeaseSpec[testTier, testTag]{
			Tier:              tierCriticalPlus,
			Tag:               tagGlobal,
			EstimatedRequests: 5,
			Deadline:          time.Now().Add(10 * time.Second),
		},
	)
	require.NoError(t, err)
	defer lGlobal.Close()

	lGarena, err := pool.AcquireLease(
		ctxTimeout,
		quotapool.LeaseSpec[testTier, testTag]{
			Tier:              tierCriticalPlus,
			Tag:               tagGarena,
			EstimatedRequests: 4,
			Deadline:          time.Now().Add(10 * time.Second),
		},
	)
	require.NoError(t, err)
	defer lGarena.Close()

	// Trigger failover on global-bad so it becomes dead.
	resp, err := lGlobal.Do(ctxTimeout, getRequest("/check"))
	require.NoError(t, err)
	assert.Equal(t, "global-good", resp.EndpointID)

	globalStats := pool.StatsForTag(tagGlobal)
	assert.Equal(t, 2, globalStats.TotalNodes)
	assert.Equal(t, 1, globalStats.AliveNodes)
	assert.Equal(t, 1, globalStats.DeadNodes)
	assert.InDelta(t, 2.0, globalStats.MaxRPS, 0.001)
	assert.InDelta(t, 1.0, globalStats.EffectiveRPS, 0.05)
	assert.InDelta(t, 0.5, globalStats.CommittedRPS, 0.05)
	assert.InDelta(t, 0.5, globalStats.AvailableRPS, 0.05)
	assert.Equal(t, 1, globalStats.ActiveLeases)

	garenaStats := pool.StatsForTag(tagGarena)
	assert.Equal(t, 1, garenaStats.TotalNodes)
	assert.Equal(t, 1, garenaStats.AliveNodes)
	assert.Equal(t, 0, garenaStats.DeadNodes)
	assert.InDelta(t, 1.0, garenaStats.MaxRPS, 0.001)
	assert.InDelta(t, 1.0, garenaStats.EffectiveRPS, 0.05)
	assert.InDelta(t, 0.4, garenaStats.CommittedRPS, 0.05)
	assert.InDelta(t, 0.6, garenaStats.AvailableRPS, 0.05)
	assert.Equal(t, 1, garenaStats.ActiveLeases)

	matchListStats := pool.StatsForTag(tagGlobalMatchList)
	assert.Equal(t, 1, matchListStats.TotalNodes)
	assert.Equal(t, 1, matchListStats.AliveNodes)
	assert.Equal(t, 0, matchListStats.DeadNodes)
	assert.InDelta(t, 1.0, matchListStats.MaxRPS, 0.001)
	assert.InDelta(t, 1.0, matchListStats.EffectiveRPS, 0.05)
	assert.InDelta(t, 0.5, matchListStats.CommittedRPS, 0.05)
	assert.InDelta(t, 0.5, matchListStats.AvailableRPS, 0.05)
	assert.Equal(t, 1, matchListStats.ActiveLeases)

	allStats := pool.Stats()
	assert.Equal(t, 3, allStats.TotalNodes)
	assert.Equal(t, 2, allStats.AliveNodes)
	assert.Equal(t, 1, allStats.DeadNodes)
	assert.InDelta(t, 3.0, allStats.MaxRPS, 0.001)
	assert.InDelta(t, 2.0, allStats.EffectiveRPS, 0.05)
	assert.InDelta(t, 0.9, allStats.CommittedRPS, 0.05)
	assert.InDelta(t, 1.1, allStats.AvailableRPS, 0.05)
	assert.Equal(t, 2, allStats.ActiveLeases)
}
