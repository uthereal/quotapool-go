package quotapool

import (
	"context"
	"net/http"
	"time"
)

// Tier constrains caller-defined priority tiers where 0 is highest priority.
type Tier interface {
	~int
}

// Clock supplies the current time for scheduling, pacing, and latency tracking.
type Clock interface {
	// Now returns the current time.
	Now() (now time.Time)
}

// RequestFunc constructs a fresh HTTP request for a selected endpoint baseURL.
type RequestFunc func(
	ctx context.Context, baseURL string,
) (req *http.Request, err error)

// HealthProbe verifies whether ep is healthy and ready to serve traffic.
type HealthProbe func(ctx context.Context, ep Endpoint) (err error)

// Endpoint pairs a downstream identifier and base URL with its HTTP client.
type Endpoint struct {
	ID      string
	BaseURL string
	Client  *http.Client
}

// LeaseSpec configures a multi-request quota reservation request.
type LeaseSpec[T Tier] struct {
	Tier              T
	EstimatedRequests uint32
	Deadline          time.Time
	MaxWait           time.Duration
}

// Response holds the buffered HTTP response and failover metadata from a call.
type Response struct {
	StatusCode int
	Header     http.Header
	Body       []byte
	EndpointID string
	Failovers  uint8
}

// PoolStats captures a point-in-time snapshot of pool health and capacity.
type PoolStats struct {
	TotalNodes     int
	AliveNodes     int
	DeadNodes      int
	MaxRPS         float64
	EffectiveRPS   float64
	CommittedRPS   float64
	AvailableRPS   float64
	ActiveInFlight int
	ActiveLeases   int
}
