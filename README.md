# quotapool-go

Tiered, lease-based quota scheduling across rate-limited HTTP endpoints for Go.

## Overview

`quotapool-go` decouples physical endpoint protection (strict integer requests per second, bounded in-flight concurrency, hang-aware EWMA latency, Fibonacci backoff, and health probing) from job-level quota admission (priority tiers, capability tags, tier headroom, waitlist with `MaxWait`, sunk-cost `Adjust`, gap-free `Renew`, and proactive shedding).

Each physical endpoint can carry multiple overlapping capability tags (`K comparable`), while sharing a single rate window, in-flight cap, and health probe per host. Passing the zero value of `K` in `LeaseSpec.Tag` matches every endpoint in the pool.

## Installation

```bash
go get github.com/uthereal/quotapool-go
```

## Quick Start

```go
package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/uthereal/quotapool-go/pkg/quotapool"
)

type Priority int

type Capability string

const (
	TierCriticalPlus Priority = 0
	TierCritical     Priority = 1
	TierSheddable    Priority = 2
)

const (
	CapGeneral Capability = "general"
	CapGlobal  Capability = "global"
)

func main() {
	endpoints := []quotapool.Endpoint[Capability]{
		{
			ID:      "node-1",
			BaseURL: "https://node-1.example.com",
			Client:  http.DefaultClient,
			Tags:    []Capability{CapGeneral, CapGlobal},
		},
		{
			ID:      "node-2",
			BaseURL: "https://node-2.example.com",
			Client:  http.DefaultClient,
			Tags:    []Capability{CapGeneral},
		},
	}

	pool, err := quotapool.NewPool[Priority, Capability](
		endpoints,
		quotapool.WithRatePerNode[Priority, Capability](1),
		quotapool.WithMaxInFlight[Priority, Capability](3),
		quotapool.WithTierHeadroom[Priority, Capability](TierCritical, 1.0),
		quotapool.WithTierHeadroom[Priority, Capability](TierSheddable, 2.0),
		quotapool.WithFailoverStatuses[Priority, Capability](http.StatusBadGateway),
		quotapool.WithMaxAttempts[Priority, Capability](2),
		quotapool.WithBackoff[Priority, Capability](1*time.Second, 2*time.Minute),
	)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer func(pool *quotapool.Pool[Priority, Capability]) {
		_ = pool.Close()
	}(pool)

	ctx := context.Background()
	lease, err := pool.AcquireLease(ctx, quotapool.LeaseSpec[Priority, Capability]{
		Tier:              TierCriticalPlus,
		Tag:               CapGlobal,
		EstimatedRequests: 10,
		Deadline:          time.Now().Add(15 * time.Second),
		MaxWait:           3 * time.Second,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer lease.Close()

	_, err = lease.Do(ctx, func(ctx context.Context, baseURL string) (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/health", nil)
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
```

## License

[MIT](LICENSE)
