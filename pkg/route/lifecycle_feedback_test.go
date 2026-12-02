/*
 * Copyright 2026 CloudWeGo Authors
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

package route

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloudwego/hertz/internal/testutils"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/common/config"
	"github.com/cloudwego/hertz/pkg/common/test/assert"
	"github.com/cloudwego/hertz/pkg/network"
	"github.com/cloudwego/hertz/pkg/network/netpoll"
	"github.com/cloudwego/hertz/pkg/network/standard"
)

func feedbackLifecycleOptions(ln net.Listener) *config.Options {
	opt := config.NewOptions(nil)
	opt.Listener = ln
	opt.TransporterNewer = standard.NewTransporter
	opt.ExitWaitTimeout = 2 * time.Second
	return opt
}

func feedbackDisableKeepAliveClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{DisableKeepAlives: true},
		Timeout:   3 * time.Second,
	}
}

func feedbackWaitPhase(t *testing.T, e *Engine, want Phase, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if e.Phase() == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("engine phase = %s, want %s", e.Phase(), want)
}

// TestEngineLifecyclePhaseTransitions verifies the explicit
// new -> starting -> running -> draining -> stopped phases and idempotent
// repeated Shutdown/Close.
func TestEngineLifecyclePhaseTransitions(t *testing.T) {
	ln := testutils.NewTestListener(t)
	defer ln.Close()
	e := NewEngine(feedbackLifecycleOptions(ln))

	assert.DeepEqual(t, PhaseNew, e.Phase())

	e.GET("/ping", func(c context.Context, ctx *app.RequestContext) {
		ctx.String(http.StatusOK, "pong")
	})

	go e.Run()
	testutils.WaitEngineRunning(e)
	assert.DeepEqual(t, PhaseRunning, e.Phase())
	assert.True(t, e.IsRunning())

	client := feedbackDisableKeepAliveClient()
	resp, err := client.Get("http://" + ln.Addr().String() + "/ping")
	assert.Nil(t, err)
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	assert.DeepEqual(t, http.StatusOK, resp.StatusCode)
	assert.DeepEqual(t, "pong", string(body))

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	assert.Nil(t, e.Shutdown(ctx))

	select {
	case <-e.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return after Shutdown")
	}
	assert.DeepEqual(t, PhaseStopped, e.Phase())
	assert.DeepEqual(t, statusClosed, atomic.LoadUint32(&e.status))

	// Repeated shutdown and close are idempotent.
	assert.Nil(t, e.Shutdown(context.Background()))
	assert.Nil(t, e.Shutdown(context.Background()))
	assert.Nil(t, e.Close())
	assert.Nil(t, e.Close())
}

// TestEngineShutdownConcurrentIdempotent ensures concurrent/repeated
// Shutdown calls all join the first drain instead of returning
// errStatusNotRunning or touching the transport twice.
func TestEngineShutdownConcurrentIdempotent(t *testing.T) {
	ln := testutils.NewTestListener(t)
	defer ln.Close()
	e := NewEngine(feedbackLifecycleOptions(ln))
	e.GET("/ping", func(c context.Context, ctx *app.RequestContext) {
		ctx.String(http.StatusOK, "pong")
	})

	go e.Run()
	testutils.WaitEngineRunning(e)

	const n = 8
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			errs[idx] = e.Shutdown(context.Background())
		}(i)
	}
	wg.Wait()
	for _, err := range errs {
		assert.Nil(t, err)
	}

	select {
	case <-e.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return after concurrent Shutdown")
	}
	assert.DeepEqual(t, PhaseStopped, e.Phase())
}

// TestEngineShutdownDrainTimeoutResult verifies that an in-flight request
// which cannot finish within ExitWaitTimeout produces an explicit
// ErrDrainTimeout result instead of a silent nil success.
func TestEngineShutdownDrainTimeoutResult(t *testing.T) {
	ln := testutils.NewTestListener(t)
	defer ln.Close()

	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	handling := make(chan struct{})

	opt := feedbackLifecycleOptions(ln)
	opt.ExitWaitTimeout = 150 * time.Millisecond
	e := NewEngine(opt)
	e.GET("/block", func(c context.Context, ctx *app.RequestContext) {
		close(handling)
		<-release
		ctx.String(http.StatusOK, "done")
	})

	go e.Run()
	testutils.WaitEngineRunning(e)

	client := feedbackDisableKeepAliveClient()
	reqErr := make(chan error, 1)
	go func() {
		resp, err := client.Get("http://" + ln.Addr().String() + "/block")
		if err != nil {
			reqErr <- err
			return
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || string(body) != "done" {
			reqErr <- fmt.Errorf("unexpected response status=%d body=%q", resp.StatusCode, body)
			return
		}
		reqErr <- nil
	}()

	select {
	case <-handling:
	case <-time.After(2 * time.Second):
		t.Fatal("handler was not invoked")
	}

	start := time.Now()
	err := e.Shutdown(context.Background())
	if err == nil || !errors.Is(err, ErrDrainTimeout) {
		t.Fatalf("expected ErrDrainTimeout, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("Shutdown blocked for %v despite short drain budget", elapsed)
	}

	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-reqErr:
		assert.Nil(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight request did not complete after handler release")
	}

	select {
	case <-e.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop after drain")
	}
	_ = e.Close()
}

// TestEngineRunListenFailureRollback verifies that a bind failure returns
// an error from Run, transitions to PhaseStopped and releases resources via
// the rollback path; subsequent Close calls stay idempotent.
func TestEngineRunListenFailureRollback(t *testing.T) {
	occupied := testutils.NewTestListener(t)
	defer occupied.Close()

	opt := config.NewOptions(nil)
	opt.Network = "tcp"
	opt.Addr = occupied.Addr().String()
	opt.TransporterNewer = standard.NewTransporter
	e := NewEngine(opt)

	err := e.Run()
	if err == nil {
		t.Fatal("expected Run to return the listen error")
	}
	assert.DeepEqual(t, PhaseStopped, e.Phase())
	assert.DeepEqual(t, statusClosed, atomic.LoadUint32(&e.status))
	assert.Nil(t, e.Close())
	assert.Nil(t, e.Close())
}

// TestEngineRunNetpollBindPanicRecovered verifies the default netpoll
// transporter's historical panic on bind failure is converted into a Run
// error with rollback instead of crashing the goroutine/process.
func TestEngineRunNetpollBindPanicRecovered(t *testing.T) {
	opt := config.NewOptions(nil)
	opt.Network = "unknown-network"
	opt.TransporterNewer = netpoll.NewTransporter
	e := NewEngine(opt)

	runErr := make(chan error, 1)
	go func() { runErr <- e.Run() }()

	select {
	case err := <-runErr:
		if err == nil || !strings.Contains(err.Error(), "panicked") {
			t.Fatalf("expected recovered panic error, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run hung after netpoll listen failure")
	}
	feedbackWaitPhase(t, e, PhaseStopped, time.Second)
	assert.Nil(t, e.Close())
}

// TestEngineMultiListenersLifecycle verifies an engine serving several
// listeners through the coordinated group: both ports serve, Shutdown drains
// all, and every listener is released.
func TestEngineMultiListenersLifecycle(t *testing.T) {
	ln1 := testutils.NewTestListener(t)
	defer ln1.Close()
	ln2 := testutils.NewTestListener(t)
	defer ln2.Close()

	opt := config.NewOptions(nil)
	opt.TransporterNewer = standard.NewTransporter
	opt.ExitWaitTimeout = 2 * time.Second
	opt.Listeners = []net.Listener{ln1, ln2}
	e := NewEngine(opt)

	group, ok := e.transport.(*network.MultiTransporter)
	assert.Assert(t, ok, "expected MultiTransporter, got %T", e.transport)
	assert.DeepEqual(t, 2, len(group.Children()))

	e.GET("/ping", func(c context.Context, ctx *app.RequestContext) {
		ctx.String(http.StatusOK, "pong")
	})

	go e.Run()
	testutils.WaitEngineRunning(e)
	assert.DeepEqual(t, PhaseRunning, e.Phase())

	client := feedbackDisableKeepAliveClient()
	for _, ln := range []net.Listener{ln1, ln2} {
		resp, err := client.Get("http://" + ln.Addr().String() + "/ping")
		assert.Nil(t, err)
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		assert.DeepEqual(t, http.StatusOK, resp.StatusCode)
		assert.DeepEqual(t, "pong", string(body))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	assert.Nil(t, e.Shutdown(ctx))
	select {
	case <-e.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return after multi-listener Shutdown")
	}
	assert.DeepEqual(t, PhaseStopped, e.Phase())

	for _, ln := range []net.Listener{ln1, ln2} {
		c, err := net.DialTimeout("tcp", ln.Addr().String(), 200*time.Millisecond)
		if err == nil {
			_ = c.Close()
			t.Fatalf("listener %s is still accepting after Shutdown", ln.Addr())
		}
	}

	assert.Nil(t, e.Close())
	assert.Nil(t, e.Close())
}
