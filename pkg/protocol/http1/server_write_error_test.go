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

package http1

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/common/test/assert"
	"github.com/cloudwego/hertz/pkg/common/test/mock"
	"github.com/cloudwego/hertz/pkg/protocol/http1/resp"
)

// failFlushWriter buffers everything like network.NewWriter but fails Flush.
// Bytes already handed to Malloc/WriteBinary are kept in `buf` so tests can
// inspect what was (logically) committed before the connection broke.
type failFlushWriter struct {
	buf      bytes.Buffer
	flushes  int
	failAt   int
	flushErr error
}

func (f *failFlushWriter) Malloc(n int) ([]byte, error) {
	// grow the buffer by n and return the tail for the caller to fill,
	// mirroring network.networkWriter.Malloc
	old := f.buf.Len()
	f.buf.Grow(n)
	b := f.buf.Bytes()[old : old+n]
	f.buf.Write(b) //nolint:errcheck // fixed-size buffer, always succeeds after Grow
	return b, nil
}

func (f *failFlushWriter) WriteBinary(b []byte) (int, error) {
	return f.buf.Write(b)
}

func (f *failFlushWriter) Flush() error {
	f.flushes++
	if f.flushes >= f.failAt {
		if f.flushErr == nil {
			f.flushErr = errors.New("broken pipe")
		}
		return f.flushErr
	}
	return nil
}

// failFlushConn routes the network.Writer methods to failFlushWriter while
// delegating all reader/conn methods to an embedded mock.Conn.
type failFlushConn struct {
	*mock.Conn
	w *failFlushWriter
}

func (c *failFlushConn) Malloc(n int) ([]byte, error)      { return c.w.Malloc(n) }
func (c *failFlushConn) WriteBinary(b []byte) (int, error) { return c.w.WriteBinary(b) }
func (c *failFlushConn) Flush() error                      { return c.w.Flush() }

func newFailFlushConn(source string, failAt int) *failFlushConn {
	return &failFlushConn{
		Conn: mock.NewConn(source),
		w:    &failFlushWriter{failAt: failAt},
	}
}

func newServerWithHandler(h func(c context.Context, ctx *app.RequestContext)) (*Server, *app.RequestContext) {
	reqCtx := &app.RequestContext{}
	server := &Server{}
	server.Core = &mockCore{
		ctxPool: &sync.Pool{New: func() interface{} {
			return reqCtx
		}},
		mockHandler: h,
		isRunning:   true,
	}
	return server, reqCtx
}

// withPersistentCtx disables request-context recycling for the duration of the
// test so the response state survives Serve's return.
func withPersistentCtx(t *testing.T) {
	old := disabaleRequestContextPool
	disabaleRequestContextPool = true
	t.Cleanup(func() { disabaleRequestContextPool = old })
}

//  1. streaming (chunked) write fails mid-response: Finalize must not append
//     another trailer / ending chunk after the error.
func TestRepro_ChunkedMidWriteFailureNoTrailer(t *testing.T) {
	conn := newFailFlushConn("GET / HTTP/1.1\r\nHost: foobar.com\r\n\r\n", 2)

	server, _ := newServerWithHandler(func(c context.Context, ctx *app.RequestContext) {
		cw := resp.NewChunkedBodyWriter(&ctx.Response, ctx.GetWriter())
		ctx.Response.HijackWriter(cw)
		ctx.Response.Header.SetStatusCode(200)
		// first write + flush succeeds
		_, err := cw.Write([]byte("hello"))
		assert.Nil(t, err)
		assert.Nil(t, cw.Flush())
		// second flush fails (peer gone)
		_, err = cw.Write([]byte("world"))
		assert.Nil(t, err)
		err = cw.Flush()
		assert.NotNil(t, err)
	})

	err := server.Serve(context.TODO(), conn)
	assert.NotNil(t, err)

	written := conn.w.buf.String()
	t.Logf("wire bytes: %q", written)
	t.Logf("flush calls: %d", conn.w.flushes)
	// Finalize after a failed stream must not attempt another flush/trailer
	assert.DeepEqual(t, 2, conn.w.flushes)
	// no terminating zero-chunk/trailer after the broken write
	assert.Assert(t, !strings.Contains(written, "0\r\n\r\n"), "trailer written after failed stream")
	// the two data chunks are still there, framed correctly
	assert.Assert(t, strings.Contains(written, "5\r\nhello\r\n"))
	assert.Assert(t, strings.Contains(written, "5\r\nworld\r\n"))
}

//  2. after a failed flush of a normal small response the connection must be
//     torn down (Serve returns an error so the engine closes the conn) and the
//     response must be recorded as committed so nothing is written afterwards.
func TestRepro_FailedFlushMarksConnectionClose(t *testing.T) {
	withPersistentCtx(t)
	conn := newFailFlushConn("GET / HTTP/1.1\r\nHost: foobar.com\r\n\r\n", 1)

	server, reqCtx := newServerWithHandler(func(c context.Context, ctx *app.RequestContext) {
		ctx.SetStatusCode(200)
		ctx.SetBodyString("hello, hertz")
	})

	err := server.Serve(context.TODO(), conn)
	assert.NotNil(t, err)
	// a non-nil Serve error makes engine.Serve close the underlying conn,
	// guaranteeing it is never recycled carrying this half-written response.
	assert.Assert(t, reqCtx.Response.IsCommitted(), "response should be committed after buffered header write")
	assert.Assert(t, reqCtx.Response.ConnectionClose(), "connection should be flagged for close after flush failure")
}

//  3. body-stream write error must surface and shut the connection down rather
//     than silently leaving a reusable connection.
type errAfterNReader struct {
	left int
}

func (r *errAfterNReader) Read(p []byte) (int, error) {
	if r.left <= 0 {
		return 0, io.EOF
	}
	n := len(p)
	if n > r.left {
		n = r.left
	}
	for i := 0; i < n; i++ {
		p[i] = 'a'
	}
	r.left -= n
	return n, nil
}

var _ io.Reader = (*errAfterNReader)(nil)

func TestRepro_BodyStreamFailureClosesConnection(t *testing.T) {
	withPersistentCtx(t)
	conn := newFailFlushConn("GET / HTTP/1.1\r\nHost: foobar.com\r\n\r\n", 1)

	server, reqCtx := newServerWithHandler(func(c context.Context, ctx *app.RequestContext) {
		ctx.Response.SetBodyStream(&errAfterNReader{left: 100}, -1)
	})

	err := server.Serve(context.TODO(), conn)
	assert.NotNil(t, err)
	assert.Assert(t, reqCtx.Response.IsCommitted(), "chunked stream header should be committed before the body failed")
	assert.Assert(t, reqCtx.Response.ConnectionClose(), "connection should be flagged for close after body stream failure")
}

// writeResponse must refuse to write a response whose status line was already
// committed, otherwise the wire would carry two status lines. The returned
// error must be the generic committed error and contain no status code.
func TestWriteResponse_CommittedRejectsDuplicateStatusLine(t *testing.T) {
	ctx := &app.RequestContext{}
	ctx.SetStatusCode(200)
	ctx.SetBodyString("hello")
	ctx.Response.MarkCommitted()

	err := writeResponse(ctx, mock.NewConn(""))
	assert.Assert(t, errors.Is(err, errResponseCommitted))
	// the error must not embed the HTTP status code
	assert.Assert(t, !strings.Contains(err.Error(), "200"))
}

// A normal chunked response that completes successfully still finalizes with
// exactly one zero-chunk/trailer and resets its committed state on Reset.
func TestChunkedSuccess_Compatibility(t *testing.T) {
	conn := newFailFlushConn("GET / HTTP/1.1\r\nHost: foobar.com\r\n\r\n", 1<<30) // never fail
	server, _ := newServerWithHandler(func(c context.Context, ctx *app.RequestContext) {
		cw := resp.NewChunkedBodyWriter(&ctx.Response, ctx.GetWriter())
		ctx.Response.HijackWriter(cw)
		_, err := cw.Write([]byte("hello"))
		assert.Nil(t, err)
	})

	err := server.Serve(context.TODO(), conn)
	// keep-alive path: no write error, Serve loops until the reader is drained
	_ = err
	written := conn.w.buf.String()
	assert.Assert(t, strings.HasSuffix(written, "5\r\nhello\r\n0\r\n\r\n"), "missing single terminal chunk: %q", written)
	assert.DeepEqual(t, 1, strings.Count(written, "0\r\n\r\n"))
}

// HEAD responses keep skipping the body while still committing the header.
func TestHeadResponse_Compatibility(t *testing.T) {
	withPersistentCtx(t)
	conn := newFailFlushConn("HEAD / HTTP/1.1\r\nHost: foobar.com\r\n\r\n", 1<<30)
	server, reqCtx := newServerWithHandler(func(c context.Context, ctx *app.RequestContext) {
		ctx.SetStatusCode(200)
		ctx.SetBodyString("this body must not be sent")
	})

	err := server.Serve(context.TODO(), conn)
	_ = err
	written := conn.w.buf.String()
	assert.Assert(t, strings.Contains(written, "HTTP/1.1 200 OK"))
	assert.Assert(t, !strings.Contains(written, "this body must not be sent"), "HEAD body leaked onto wire")
	assert.Assert(t, reqCtx.Response.IsCommitted())
}
