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

package server

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/cloudwego/hertz/internal/testutils"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/common/test/assert"
	"github.com/cloudwego/hertz/pkg/network/standard"
	"github.com/cloudwego/hertz/pkg/route"
)

// feedbackTestTLSConfig builds a self-signed TLS config for loopback tests.
func feedbackTestTLSConfig(t *testing.T) *tls.Config {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		MinVersion:   tls.VersionTLS12,
	}
}

func feedbackHTTPClient(t *testing.T, tlsCfg *tls.Config) *http.Client {
	t.Helper()
	tr := &http.Transport{DisableKeepAlives: true}
	if tlsCfg != nil {
		tr.TLSClientConfig = tlsCfg
	}
	return &http.Client{Transport: tr, Timeout: 5 * time.Second}
}

func feedbackWaitPhase(t *testing.T, h *Hertz, want route.Phase, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if h.Phase() == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("hertz phase = %s, want %s", h.Phase(), want)
}

// TestLifecycleTLSSingleListener verifies the TLS single-listener public
// behavior stays intact through the new lifecycle: HTTPS serves, graceful
// Shutdown drains and Close is idempotent.
func TestLifecycleTLSSingleListener(t *testing.T) {
	ln := testutils.NewTestListener(t)
	defer ln.Close()

	tlsCfg := feedbackTestTLSConfig(t)
	h := New(
		WithListener(ln),
		WithTLS(tlsCfg),
		WithExitWaitTime(2*time.Second),
	)
	h.GET("/secure", func(c context.Context, ctx *app.RequestContext) {
		ctx.String(http.StatusOK, "tls-ok")
	})

	go h.Run()
	waitEngineRunning(h)
	assert.DeepEqual(t, route.PhaseRunning, h.Phase())

	client := feedbackHTTPClient(t, &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS12})
	resp, err := client.Get("https://" + ln.Addr().String() + "/secure")
	assert.Nil(t, err)
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	assert.DeepEqual(t, http.StatusOK, resp.StatusCode)
	assert.DeepEqual(t, "tls-ok", string(body))

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	assert.Nil(t, h.Shutdown(ctx))

	select {
	case <-h.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("Hertz Run did not return after TLS Shutdown")
	}
	assert.DeepEqual(t, route.PhaseStopped, h.Phase())
	assert.Nil(t, h.Close())
	assert.Nil(t, h.Close())
}

// TestLifecycleWithListenersPublic verifies the new WithListeners option
// serves every listener under one lifecycle and releases all of them on
// Shutdown; repeated Close is idempotent.
func TestLifecycleWithListenersPublic(t *testing.T) {
	ln1 := testutils.NewTestListener(t)
	defer ln1.Close()
	ln2 := testutils.NewTestListener(t)
	defer ln2.Close()

	h := New(
		WithListeners(ln1, ln2),
		WithTransport(standard.NewTransporter),
		WithExitWaitTime(2*time.Second),
	)
	h.GET("/ping", func(c context.Context, ctx *app.RequestContext) {
		ctx.String(http.StatusOK, "pong")
	})

	spinDone := make(chan struct{})
	go func() {
		h.Spin()
		close(spinDone)
	}()
	waitEngineRunning(h)

	client := feedbackHTTPClient(t, nil)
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
	assert.Nil(t, h.Shutdown(ctx))

	select {
	case <-spinDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Spin did not return after Shutdown")
	}

	for _, ln := range []net.Listener{ln1, ln2} {
		c, err := net.DialTimeout("tcp", ln.Addr().String(), 200*time.Millisecond)
		if err == nil {
			_ = c.Close()
			t.Fatalf("listener %s still accepting after Shutdown", ln.Addr())
		}
	}

	assert.Nil(t, h.Close())
	assert.Nil(t, h.Close())
}

// TestLifecycleRepeatedWithListenerOptions verifies that passing
// WithListener more than once also yields a coordinated multi-listener
// server.
func TestLifecycleRepeatedWithListenerOptions(t *testing.T) {
	ln1 := testutils.NewTestListener(t)
	defer ln1.Close()
	ln2 := testutils.NewTestListener(t)
	defer ln2.Close()

	h := New(
		WithListener(ln1),
		WithListener(ln2),
		WithTransport(standard.NewTransporter),
		WithExitWaitTime(2*time.Second),
	)
	h.GET("/ping", func(c context.Context, ctx *app.RequestContext) {
		ctx.String(http.StatusOK, "pong")
	})

	go h.Run()
	waitEngineRunning(h)

	client := feedbackHTTPClient(t, nil)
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
	assert.Nil(t, h.Shutdown(ctx))
	select {
	case <-h.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
	}
	assert.Nil(t, h.Close())
}

// TestLifecycleRepeatedSignalsForceClose drives the default Spin loop with a
// synthetic signal channel: the first signal starts draining an in-flight
// request, a repeated signal forces Close and the loop returns without
// double-close errors.
func TestLifecycleRepeatedSignalsForceClose(t *testing.T) {
	ln := testutils.NewTestListener(t)
	defer ln.Close()

	release := make(chan struct{})
	var releaseOnce sync.Once
	// Ensure the blocked handler is always unblocked even if an assertion
	// fails before the explicit release below.
	defer releaseOnce.Do(func() { close(release) })
	handling := make(chan struct{})

	h := New(
		WithListener(ln),
		WithTransport(standard.NewTransporter),
		WithExitWaitTime(10*time.Second),
	)
	h.GET("/block", func(c context.Context, ctx *app.RequestContext) {
		close(handling)
		<-release
		ctx.String(http.StatusOK, "ok")
	})

	errCh := make(chan error, 1)
	go func() { errCh <- h.Run() }()
	waitEngineRunning(h)

	client := feedbackHTTPClient(t, nil)
	reqDone := make(chan error, 1)
	go func() {
		resp, err := client.Get("http://" + ln.Addr().String() + "/block")
		if err != nil {
			reqDone <- err
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		reqDone <- nil
	}()

	select {
	case <-handling:
	case <-time.After(2 * time.Second):
		t.Fatal("handler was not invoked")
	}

	sigCh := make(chan os.Signal, 4)
	spinDone := make(chan struct{})
	go func() {
		h.runDefaultSpin(errCh, sigCh)
		close(spinDone)
	}()

	// First close signal -> graceful drain (blocked request keeps it busy).
	sigCh <- syscall.SIGTERM
	feedbackWaitPhase(t, h, route.PhaseDraining, time.Second)

	// Repeated close signal -> force close; the loop must return promptly and
	// idempotently.
	sigCh <- syscall.SIGINT
	select {
	case <-spinDone:
	case <-time.After(3 * time.Second):
		t.Fatal("Spin loop did not return after repeated signal")
	}
	assert.DeepEqual(t, route.PhaseStopped, h.Phase())

	// Let the in-flight handler finish; the request must still get its reply.
	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-reqDone:
		assert.Nil(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight request did not complete after release")
	}

	select {
	case <-h.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop after force close")
	}
}

// TestLifecycleCustomSignalWaiterErrorCloses verifies the preserved custom
// waiter contract: returning an error triggers an immediate idempotent Close.
func TestLifecycleCustomSignalWaiterErrorCloses(t *testing.T) {
	ln := testutils.NewTestListener(t)
	defer ln.Close()

	h := New(WithListener(ln), WithTransport(standard.NewTransporter))
	h.GET("/ping", func(c context.Context, ctx *app.RequestContext) {
		ctx.String(http.StatusOK, "pong")
	})

	waiterErr := errors.New("custom waiter failure")
	h.SetCustomSignalWaiter(func(err chan error) error {
		// Wait until Run is serving, then report a fatal condition.
		time.Sleep(50 * time.Millisecond)
		return waiterErr
	})

	spinDone := make(chan struct{})
	go func() {
		h.Spin()
		close(spinDone)
	}()
	waitEngineRunning(h)

	select {
	case <-spinDone:
	case <-time.After(3 * time.Second):
		t.Fatal("Spin did not return after custom waiter error")
	}
	assert.DeepEqual(t, route.PhaseStopped, h.Phase())
	assert.Nil(t, h.Close())
}
