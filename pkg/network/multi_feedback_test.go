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

package network

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeChildTransporter is a controllable Transporter for MultiTransporter
// tests. Its Serve loop blocks until stop is closed (by Shutdown/Close).
type fakeChildTransporter struct {
	listenErr    error
	panicOnServe bool

	stopOnce sync.Once
	stop     chan struct{}

	serveStarted chan struct{}
	startOnce    sync.Once

	closeCount    int32
	shutdownCount int32
	shutdownErr   error

	ln net.Listener
}

func newFakeChild() *fakeChildTransporter {
	return &fakeChildTransporter{
		stop:         make(chan struct{}),
		serveStarted: make(chan struct{}),
	}
}

func (f *fakeChildTransporter) ListenAndServe(_ OnData) error {
	f.startOnce.Do(func() { close(f.serveStarted) })
	if f.panicOnServe {
		panic("fake bind failure")
	}
	if f.listenErr != nil {
		return f.listenErr
	}
	<-f.stop
	return nil
}

func (f *fakeChildTransporter) Close() error {
	atomic.AddInt32(&f.closeCount, 1)
	f.stopOnce.Do(func() { close(f.stop) })
	return nil
}

func (f *fakeChildTransporter) Shutdown(ctx context.Context) error {
	atomic.AddInt32(&f.shutdownCount, 1)
	f.stopOnce.Do(func() { close(f.stop) })
	if f.shutdownErr != nil {
		return f.shutdownErr
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}

func (f *fakeChildTransporter) Listener() net.Listener {
	return f.ln
}

func waitChan(t *testing.T, ch <-chan struct{}, timeout time.Duration, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatal(msg)
	}
}

func TestMultiTransporterFanOutShutdown(t *testing.T) {
	child0 := newFakeChild()
	child1 := newFakeChild()
	group := NewMultiTransporter(child0, child1)

	serveErr := make(chan error, 1)
	go func() { serveErr <- group.ListenAndServe(func(context.Context, interface{}) error { return nil }) }()

	waitChan(t, child0.serveStarted, time.Second, "child0 did not start serving")
	waitChan(t, child1.serveStarted, time.Second, "child1 did not start serving")

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := group.Shutdown(ctx); err != nil {
		t.Fatalf("group Shutdown returned error: %v", err)
	}

	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatalf("group ListenAndServe returned unexpected error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("group ListenAndServe did not return after Shutdown")
	}

	if got := atomic.LoadInt32(&child0.shutdownCount); got != 1 {
		t.Fatalf("child0 Shutdown called %d times, want 1", got)
	}
	if got := atomic.LoadInt32(&child1.shutdownCount); got != 1 {
		t.Fatalf("child1 Shutdown called %d times, want 1", got)
	}
}

func TestMultiTransporterStartupFailureRollsBack(t *testing.T) {
	good := newFakeChild()
	badErr := errors.New("bind: address already in use")
	bad := newFakeChild()
	bad.listenErr = badErr

	group := NewMultiTransporter(good, bad)

	serveErr := make(chan error, 1)
	go func() { serveErr <- group.ListenAndServe(func(context.Context, interface{}) error { return nil }) }()

	select {
	case err := <-serveErr:
		if !errors.Is(err, badErr) {
			t.Fatalf("expected rollback cause %v, got %v", badErr, err)
		}
	case <-time.After(time.Second):
		t.Fatal("group did not return after child startup failure")
	}

	// The successful child must have been closed as rollback.
	if got := atomic.LoadInt32(&good.closeCount); got != 1 {
		t.Fatalf("good child Close called %d times, want exactly 1 (rollback)", got)
	}
	if got := atomic.LoadInt32(&bad.closeCount); got != 1 {
		t.Fatalf("failed child Close called %d times, want exactly 1", got)
	}

	// Repeated Close is idempotent at group level: children are not closed again.
	if err := group.Close(); err != nil {
		t.Fatalf("repeated group Close error: %v", err)
	}
	if err := group.Close(); err != nil {
		t.Fatalf("double group Close error: %v", err)
	}
	if got := atomic.LoadInt32(&good.closeCount); got != 1 {
		t.Fatalf("good child Close called %d times after repeated group Close, want 1", got)
	}
}

func TestMultiTransporterPanicRollsBack(t *testing.T) {
	good := newFakeChild()
	panicky := newFakeChild()
	panicky.panicOnServe = true

	group := NewMultiTransporter(good, panicky)
	err := group.ListenAndServe(func(context.Context, interface{}) error { return nil })
	if err == nil {
		t.Fatal("expected error from panicking child, got nil")
	}
	if got := atomic.LoadInt32(&good.closeCount); got != 1 {
		t.Fatalf("good child Close called %d times, want 1 for rollback", got)
	}
}

func TestMultiTransporterCloseIdempotentAndAggregates(t *testing.T) {
	child0 := newFakeChild()
	child1 := newFakeChild()
	child1.shutdownErr = errors.New("shutdown boom")
	group := NewMultiTransporter(child0, child1)

	if err := group.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := group.Close(); err != nil {
		t.Fatalf("second Close must return the cached result: %v", err)
	}
	if got := atomic.LoadInt32(&child0.closeCount); got != 1 {
		t.Fatalf("child0 Close count=%d, want 1", got)
	}
	if got := atomic.LoadInt32(&child1.closeCount); got != 1 {
		t.Fatalf("child1 Close count=%d, want 1", got)
	}

	// Shutdown fans out and joins child errors.
	child2 := newFakeChild()
	child3 := newFakeChild()
	child3.shutdownErr = errors.New("drain boom")
	g2 := NewMultiTransporter(child2, child3)
	err := g2.Shutdown(context.Background())
	if err == nil || !errors.Is(err, child3.shutdownErr) {
		t.Fatalf("expected joined shutdown error, got %v", err)
	}
}

func TestMultiTransporterListenerAndName(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	withListener := newFakeChild()
	withListener.ln = ln
	without := newFakeChild()

	group := NewMultiTransporter(without, withListener)
	if got := group.Listener(); got != ln {
		t.Fatalf("Listener() = %v, want %v", got, ln)
	}
	if got := group.TransporterName(); got != "multi" {
		t.Fatalf("TransporterName() = %q, want multi", got)
	}
	if len(group.Children()) != 2 {
		t.Fatalf("Children len=%d, want 2", len(group.Children()))
	}
}
