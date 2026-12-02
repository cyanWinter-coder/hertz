/*
 * Copyright 2022 CloudWeGo Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package sd

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloudwego/hertz/pkg/app/client"
	"github.com/cloudwego/hertz/pkg/app/client/discovery"
	"github.com/cloudwego/hertz/pkg/app/client/loadbalance"
	"github.com/cloudwego/hertz/pkg/app/client/retry"
	"github.com/cloudwego/hertz/pkg/common/config"
	"github.com/cloudwego/hertz/pkg/common/test/assert"
	"github.com/cloudwego/hertz/pkg/protocol"
)

func addrOf(srv *httptest.Server) string {
	return strings.TrimPrefix(srv.URL, "http://")
}

// TestDiscoveryRetryReconfirmsGeneration reproduces the race in which the
// instance list is refreshed while a client retry is in flight. The first
// attempt is served by the old instance A; the refresh swaps the list to B;
// the retry must re-confirm the selection generation and reach B instead of
// being pinned to A.
func TestDiscoveryRetryReconfirmsGeneration(t *testing.T) {
	var aHits, bHits int64

	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt64(&bHits, 1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("from-b"))
	}))
	defer srvB.Close()
	insB := discovery.NewInstance("tcp", addrOf(srvB), 10, nil)

	// The instance list is shared atomically with the resolver and the
	// refresh goroutine. The old-instance handler publishes the refreshed
	// list [B] as soon as it is contacted.
	var list atomic.Value
	srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt64(&aHits, 1)
		list.Store([]discovery.Instance{insB})
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer srvA.Close()
	insA := discovery.NewInstance("tcp", addrOf(srvA), 10, nil)
	list.Store([]discovery.Instance{insA})

	resolver := &discovery.SynthesizedResolver{
		NameFunc: func() string { return "race-gen-" + t.Name() },
		TargetFunc: func(_ context.Context, target *discovery.TargetInfo) string {
			return target.Host
		},
		ResolveFunc: func(_ context.Context, _ string) (discovery.Result, error) {
			return discovery.Result{CacheKey: "svc", Instances: list.Load().([]discovery.Instance)}, nil
		},
	}
	lbOpts := loadbalance.Options{
		RefreshInterval: 5 * time.Millisecond,
		ExpireInterval:  5 * time.Second,
	}

	cli, err := client.NewClient(
		client.WithRetryConfig(
			retry.WithMaxAttemptTimes(3),
			retry.WithMaxDelay(time.Second),
			retry.WithDelayPolicy(func(_ uint, _ error, _ *retry.Config) time.Duration {
				// Long enough for the 5ms refresh tick to publish the new
				// generation before the first retry reconfirms.
				return 120 * time.Millisecond
			}),
		),
	)
	assert.Nil(t, err)
	cli.SetRetryIfFunc(func(req *protocol.Request, resp *protocol.Response, err error) bool {
		return err != nil || resp.StatusCode() >= http.StatusInternalServerError
	})
	cli.Use(Discovery(resolver, WithLoadBalanceOptions(loadbalance.NewWeightedBalancer(), lbOpts)))
	defer cli.CloseIdleConnections()

	status, body, err := cli.Get(context.Background(), nil, "http://sd-race-service/ping", config.WithSD(true))
	assert.Nil(t, err)
	assert.DeepEqual(t, http.StatusOK, status)
	assert.DeepEqual(t, "from-b", string(body))

	gotA := atomic.LoadInt64(&aHits)
	gotB := atomic.LoadInt64(&bHits)
	assert.Assertf(t, gotA >= 1, "old instance should serve the first attempt, got %d hits", gotA)
	assert.Assertf(t, gotB == 1, "new instance must serve exactly one successful retry, got %d", gotB)
	// The client-level loop owns the attempt budget: no nested per-host retry
	// may multiply the number of requests.
	assert.Assertf(t, gotA+gotB <= 3, "unexpected attempt count A=%d B=%d", gotA, gotB)
}

// roundRobinBalancer is a deterministic round-robin Loadbalancer used to
// verify that ordinary selection distribution keeps working.
type roundRobinBalancer struct {
	counter atomic.Uint64
}

func (r *roundRobinBalancer) Pick(res discovery.Result) discovery.Instance {
	if len(res.Instances) == 0 {
		return nil
	}
	idx := r.counter.Add(1) - 1
	return res.Instances[idx%uint64(len(res.Instances))]
}

func (r *roundRobinBalancer) Rebalance(discovery.Result) {}
func (r *roundRobinBalancer) Delete(string)              {}
func (r *roundRobinBalancer) Name() string               { return "test_round_robin" }

// TestDiscoveryRoundRobinCompatibility ensures normal round-robin selection
// across a stable instance list is unchanged by the selection-intent work.
func TestDiscoveryRoundRobinCompatibility(t *testing.T) {
	var hitsA, hitsB int64
	srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt64(&hitsA, 1)
		_, _ = w.Write([]byte("A"))
	}))
	defer srvA.Close()
	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt64(&hitsB, 1)
		_, _ = w.Write([]byte("B"))
	}))
	defer srvB.Close()

	inss := []discovery.Instance{
		discovery.NewInstance("tcp", addrOf(srvA), 10, nil),
		discovery.NewInstance("tcp", addrOf(srvB), 10, nil),
	}
	resolver := &discovery.SynthesizedResolver{
		NameFunc: func() string { return "rr-" + t.Name() },
		TargetFunc: func(_ context.Context, target *discovery.TargetInfo) string {
			return target.Host
		},
		ResolveFunc: func(_ context.Context, _ string) (discovery.Result, error) {
			return discovery.Result{CacheKey: "svc-rr", Instances: inss}, nil
		},
	}
	lbOpts := loadbalance.Options{
		RefreshInterval: time.Hour, // no background refresh interference
		ExpireInterval:  time.Hour,
	}
	cli, err := client.NewClient()
	assert.Nil(t, err)
	cli.Use(Discovery(resolver, WithLoadBalanceOptions(&roundRobinBalancer{}, lbOpts)))
	defer cli.CloseIdleConnections()

	for i := 0; i < 4; i++ {
		status, body, gerr := cli.Get(context.Background(), nil, "http://sd-rr-service/ping", config.WithSD(true))
		assert.Nil(t, gerr)
		assert.DeepEqual(t, http.StatusOK, status)
		assert.Assert(t, string(body) == "A" || string(body) == "B")
	}
	assert.DeepEqual(t, int64(2), atomic.LoadInt64(&hitsA))
	assert.DeepEqual(t, int64(2), atomic.LoadInt64(&hitsB))
}

// TestDiscoverySingleBackendCompatibility verifies the SD middleware with a
// single customized address still drives the request to that backend.
func TestDiscoverySingleBackendCompatibility(t *testing.T) {
	var hits int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt64(&hits, 1)
		_, _ = w.Write([]byte("single"))
	}))
	defer srv.Close()

	cli, err := client.NewClient()
	assert.Nil(t, err)
	cli.Use(Discovery(
		nil, // resolver is replaced by WithCustomizedAddrs
		WithCustomizedAddrs(addrOf(srv)),
	))
	defer cli.CloseIdleConnections()

	status, body, gerr := cli.Get(context.Background(), nil, "http://single-service/ping", config.WithSD(true))
	assert.Nil(t, gerr)
	assert.DeepEqual(t, http.StatusOK, status)
	assert.DeepEqual(t, "single", string(body))
	assert.DeepEqual(t, int64(1), atomic.LoadInt64(&hits))
}
