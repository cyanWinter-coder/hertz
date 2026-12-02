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

package client

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloudwego/hertz/pkg/app/client/retry"
	"github.com/cloudwego/hertz/pkg/common/test/assert"
	"github.com/cloudwego/hertz/pkg/protocol"
)

// oneShotRequestBody yields its payload exactly once and then reports EOF.
// It models a non-rewindable request body stream.
type oneShotRequestBody struct {
	data  []byte
	pos   int
	reads int32
}

func (r *oneShotRequestBody) Read(p []byte) (int, error) {
	atomic.AddInt32(&r.reads, 1)
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	return n, nil
}

func newRetryTestClient(t *testing.T, maxAttempts uint, delay time.Duration, decide clientRetryDecision) *Client {
	t.Helper()
	c, err := NewClient(WithRetryConfig(
		retry.WithMaxAttemptTimes(maxAttempts),
		retry.WithMaxDelay(time.Second),
		retry.WithDelayPolicy(func(_ uint, _ error, _ *retry.Config) time.Duration {
			return delay
		}),
	))
	assert.Nil(t, err)
	c.SetRetryIfFunc(func(req *protocol.Request, resp *protocol.Response, err error) bool {
		return decide(req, resp, err)
	})
	t.Cleanup(func() { c.CloseIdleConnections() })
	return c
}

type clientRetryDecision func(req *protocol.Request, resp *protocol.Response, err error) bool

func alwaysRetry(_ *protocol.Request, _ *protocol.Response, _ error) bool { return true }

// TestRetryReplaysByteBody verifies that a bytes-backed request body is sent
// in full on every retry attempt (the body is retained, not consumed).
func TestRetryReplaysByteBody(t *testing.T) {
	var (
		hits   int64
		mu     sync.Mutex
		bodies [][]byte
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&hits, 1)
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, append([]byte(nil), body...))
		mu.Unlock()
		if atomic.LoadInt64(&hits) == 1 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	c := newRetryTestClient(t, 3, 5*time.Millisecond, func(_ *protocol.Request, resp *protocol.Response, err error) bool {
		return err != nil || resp.StatusCode() >= http.StatusInternalServerError
	})

	req := protocol.AcquireRequest()
	defer protocol.ReleaseRequest(req)
	req.SetMethod("POST")
	req.SetRequestURI(srv.URL + "/echo")
	payload := []byte("replayable-byte-body-payload")
	req.SetBody(payload)
	resp := protocol.AcquireResponse()
	defer protocol.ReleaseResponse(resp)

	err := c.Do(context.Background(), req, resp)
	assert.Nil(t, err)
	assert.DeepEqual(t, http.StatusOK, resp.StatusCode())
	assert.DeepEqual(t, int64(2), atomic.LoadInt64(&hits))

	mu.Lock()
	defer mu.Unlock()
	assert.DeepEqual(t, 2, len(bodies))
	for i, body := range bodies {
		assert.Assertf(t, bytes.Equal(payload, body), "attempt %d body must be replayed intact", i+1)
	}
}

// TestRetryDoesNotReplayConsumedStreamBody verifies that a one-shot streaming
// body is never retried automatically: the backend must see exactly one
// attempt carrying the complete stream payload.
func TestRetryDoesNotReplayConsumedStreamBody(t *testing.T) {
	var hits int64
	var received []byte
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&hits, 1)
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		received = append(received, body...)
		mu.Unlock()
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer srv.Close()

	c := newRetryTestClient(t, 3, 5*time.Millisecond, alwaysRetry)

	req := protocol.AcquireRequest()
	defer protocol.ReleaseRequest(req)
	req.SetMethod("POST")
	req.SetRequestURI(srv.URL + "/stream")
	payload := []byte("one-shot-stream-payload")
	stream := &oneShotRequestBody{data: payload}
	req.SetBodyStream(stream, len(payload))
	assert.Assert(t, req.IsBodyStream())
	assert.Assert(t, !req.IsReplayable())

	resp := protocol.AcquireResponse()
	defer protocol.ReleaseResponse(resp)
	err := c.Do(context.Background(), req, resp)
	// The backend answered 502 (no transport error), so Do returns nil with
	// the final response; the important guarantee is the single attempt.
	assert.Nil(t, err)
	assert.DeepEqual(t, http.StatusBadGateway, resp.StatusCode())
	assert.DeepEqual(t, int64(1), atomic.LoadInt64(&hits))

	mu.Lock()
	assert.DeepEqual(t, payload, received)
	mu.Unlock()
}

// TestRetryCancellationDuringBackoff verifies that cancelling the context
// while waiting for the next retry aborts the logical call promptly and does
// not start another attempt.
func TestRetryCancellationDuringBackoff(t *testing.T) {
	var hits int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt64(&hits, 1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer srv.Close()

	c := newRetryTestClient(t, 5, 500*time.Millisecond, alwaysRetry)

	req := protocol.AcquireRequest()
	defer protocol.ReleaseRequest(req)
	req.SetRequestURI(srv.URL + "/cancel")
	resp := protocol.AcquireResponse()
	defer protocol.ReleaseResponse(resp)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- c.Do(ctx, req, resp)
	}()

	// Wait for the first attempt to reach the backend.
	deadline := time.Now().Add(2 * time.Second)
	for atomic.LoadInt64(&hits) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	assert.DeepEqual(t, int64(1), atomic.LoadInt64(&hits))

	cancel()
	select {
	case err := <-done:
		assert.Assertf(t, errors.Is(err, context.Canceled), "expected context.Canceled, got %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("retry call did not return after context cancellation")
	}
	assert.Assertf(t, atomic.LoadInt64(&hits) == 1, "no retry attempt may start after cancellation, hits=%d", atomic.LoadInt64(&hits))
}

// TestRequestReplayableClassification locks the body replayability rule.
func TestRequestReplayableClassification(t *testing.T) {
	req := protocol.AcquireRequest()
	defer protocol.ReleaseRequest(req)

	req.SetBody([]byte("bytes"))
	assert.Assert(t, req.IsReplayable())
	assert.Assert(t, !req.IsBodyStream())

	req.SetBodyString("string")
	assert.Assert(t, req.IsReplayable())

	req.SetBodyRaw([]byte("raw"))
	assert.Assert(t, req.IsReplayable())

	req.SetBodyStream(&oneShotRequestBody{data: []byte("stream")}, 6)
	assert.Assert(t, req.IsBodyStream())
	assert.Assert(t, !req.IsReplayable())
}
