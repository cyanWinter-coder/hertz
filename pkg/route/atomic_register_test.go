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

package route

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/cloudwego/hertz/pkg/common/config"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
	"github.com/cloudwego/hertz/pkg/route/param"
)

// routesOn returns the pristine paths registered for the given method.
func routesOn(e *Engine, method string) []string {
	var got []string
	for _, r := range e.Routes() {
		if r.Method == method {
			got = append(got, r.Path)
		}
	}
	return got
}

func mustPanicWith(t *testing.T, want string, fn func()) {
	t.Helper()
	recv := catchPanic(fn)
	if recv == nil {
		t.Fatalf("expected panic containing %q, got none", want)
	}
	if !strings.Contains(fmt.Sprint(recv), want) {
		t.Fatalf("expected panic containing %q, got %v", want, recv)
	}
}

// A failed registration must leave the live routing table byte-for-byte
// unchanged: no half-inserted prefix nodes, no route lost.
func TestAtomicRegistrationRollsBack(t *testing.T) {
	e := NewEngine(config.NewOptions(nil))
	e.GET("/api/v1/users", handlerFunc("/api/v1/users")...)
	e.GET("/api/v1/groups/:gid", handlerFunc("/api/v1/groups/:gid")...)
	// A deep route makes the wildcard position part of a covered subtree, so
	// the same suffix shape with a different param name is a real conflict.
	e.GET("/api/v1/groups/:gid/members", handlerFunc("/api/v1/groups/:gid/members")...)

	before := routesOn(e, consts.MethodGet)

	// Same wildcard position and suffix shape, diverging param name: the
	// insert fails midway but the private clone must be discarded wholesale.
	mustPanicWith(t, "conflicts", func() {
		e.GET("/api/v1/groups/:other/members", handlerFunc("bad")...)
	})
	// Duplicate registration is another guaranteed mid-walk failure.
	mustPanicWith(t, "conflicts", func() {
		e.GET("/api/v1/users", handlerFunc("dup")...)
	})

	after := routesOn(e, consts.MethodGet)
	if len(after) != len(before) {
		t.Fatalf("route table changed after failed registration: before=%v after=%v", before, after)
	}
	for i := range before {
		if before[i] != after[i] {
			t.Fatalf("route table changed after failed registration: before=%v after=%v", before, after)
		}
	}

	// The previously registered routes still match exactly as before.
	for _, tc := range []struct {
		url  string
		want string
	}{
		{"/api/v1/users", "/api/v1/users"},
		{"/api/v1/groups/7", "/api/v1/groups/:gid"},
		{"/api/v1/groups/7/members", "/api/v1/groups/:gid/members"},
	} {
		ctx := e.NewContext()
		ctx.Request.SetRequestURI(tc.url)
		ctx.Request.Header.SetMethod(consts.MethodGet)
		e.ServeHTTP(context.Background(), ctx)
		if got := getHelper(ctx, "path"); got != tc.want {
			t.Fatalf("GET %s: got route %q, want %q", tc.url, got, tc.want)
		}
	}

	// A valid registration after the failed ones still works.
	e.GET("/api/v1/groups/:gid/owners", handlerFunc("/api/v1/groups/:gid/owners")...)
	ctx := e.NewContext()
	ctx.Request.SetRequestURI("/api/v1/groups/7/owners")
	ctx.Request.Header.SetMethod(consts.MethodGet)
	e.ServeHTTP(context.Background(), ctx)
	if got := getHelper(ctx, "path"); got != "/api/v1/groups/:gid/owners" {
		t.Fatalf("post-rollback registration mismatch: %q", got)
	}
	if got := ctx.Param("gid"); got != "7" {
		t.Fatalf("param gid mismatch: %q", got)
	}
}

// The conflict error must identify both the incoming route and the
// already-registered route that owns the conflicting node.
func TestConflictErrorNamesSource(t *testing.T) {
	tree := &router{method: "GET", root: &node{}}
	if err := tree.addRoute("/users/:id/files", fakeHandler("/users/:id/files")); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	err := tree.addRoute("/users/:uid/photos", fakeHandler("/users/:uid/photos"))
	if err == nil {
		t.Fatal("expected conflict error, got nil")
	}
	conflict, ok := err.(*routeConflictError)
	if !ok {
		t.Fatalf("expected *routeConflictError, got %T: %v", err, err)
	}
	if conflict.newPath != "/users/:uid/photos" {
		t.Fatalf("newPath mismatch: %q", conflict.newPath)
	}
	if conflict.newName != "uid" || conflict.existingName != "id" {
		t.Fatalf("param names mismatch: new=%q existing=%q", conflict.newName, conflict.existingName)
	}
	if !strings.Contains(conflict.Error(), "/users/:uid/photos") ||
		!strings.Contains(conflict.Error(), "uid") ||
		!strings.Contains(conflict.Error(), "id") {
		t.Fatalf("error message loses conflict details: %v", conflict)
	}

	// Duplicate handler registration reports the occupying route as source.
	err = tree.addRoute("/users/:id/files", fakeHandler("dup"))
	if err == nil {
		t.Fatal("expected duplicate conflict, got nil")
	}
	if dup, ok := err.(*routeConflictError); !ok || dup.existPath != "/users/:id/files" {
		t.Fatalf("expected source route in error, got %v", err)
	}
}

// Sibling routes that diverge below a shared wildcard node keep independent
// param names in every registration order.
func TestSiblingWildcardForkKeepsIndependentNames(t *testing.T) {
	for _, routes := range [][]string{
		{"/:parama/start", "/:paramb"},
		{"/:paramb", "/:parama/start"},
	} {
		tree := &router{method: "GET", root: &node{}}
		for _, r := range routes {
			if err := tree.addRoute(r, fakeHandler(r)); err != nil {
				t.Fatalf("routes %v: unexpected error for %s: %v", routes, r, err)
			}
		}
		checkRequests(t, tree, testRequests{
			{"/1", false, "/:paramb", nil},
			{"/1/start", false, "/:parama/start", nil},
		})
	}
}

// Once a registration succeeds, an immutable snapshot stays usable even when
// the engine keeps mutating its live table.
func TestRequestSnapshotIsolation(t *testing.T) {
	e := NewEngine(config.NewOptions(nil))
	e.GET("/v1/items/:id", handlerFunc("v1")...)

	snapshot := e.snapshotTrees()

	// Mutate the live table many times; the snapshot must keep resolving only
	// what existed when it was taken.
	for i := 0; i < 20; i++ {
		path := fmt.Sprintf("/v2/items/%d", i)
		e.GET(path, handlerFunc(path)...)
	}
	// A failing registration must not disturb either table.
	catchPanic(func() {
		e.GET("/v1/items/:id", handlerFunc("dup")...)
	})

	r := snapshot.get(consts.MethodGet)
	if r == nil {
		t.Fatal("snapshot lost its method tree")
	}
	ps := make(param.Params, 0, 4)
	v := r.find("/v1/items/9", &ps, false)
	if v.handlers == nil || v.fullPath != "/v1/items/:id" {
		t.Fatalf("snapshot no longer resolves original route: %+v", v)
	}
	if got := ps.ByName("id"); got != "9" {
		t.Fatalf("snapshot param mismatch: %q", got)
	}
	if v2 := r.find("/v2/items/3", &ps, false); v2.handlers != nil {
		t.Fatal("snapshot unexpectedly contains a route added after it was taken")
	}
}

// Hot registration concurrent with in-flight matching must never crash or
// observe a half-built tree.
func TestConcurrentRegistrationAndMatching(t *testing.T) {
	e := NewEngine(config.NewOptions(nil))
	e.GET("/base/:id", handlerFunc("base")...)

	stop := make(chan struct{})
	var wg sync.WaitGroup

	// Readers hammer the table continuously.
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				ctx := e.NewContext()
				ctx.Request.SetRequestURI("/base/42")
				ctx.Request.Header.SetMethod(consts.MethodGet)
				e.ServeHTTP(context.Background(), ctx)
				if got := ctx.FullPath(); got != "/base/:id" {
					panic(fmt.Sprintf("in-flight match drifted: %q", got))
				}
			}
		}()
	}

	// Writer alternates valid additions and guaranteed-failing ones.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			path := fmt.Sprintf("/hot/%d/:name", i)
			e.GET(path, handlerFunc(path)...)
			catchPanic(func() {
				// Duplicate registration always fails validation.
				e.GET("/base/:id", handlerFunc("dup")...)
			})
		}
		close(stop)
	}()

	wg.Wait()

	// All successful registrations are visible on the final table.
	if got := len(routesOn(e, consts.MethodGet)); got != 201 {
		t.Fatalf("expected 201 routes (1 base + 200 hot), got %d", got)
	}
}

// maxParams grows with registrations and is always read atomically; contexts
// created at any point never undersize the param slice for a live route.
func TestMaxParamsUpdatedAtomically(t *testing.T) {
	e := NewEngine(config.NewOptions(nil))
	e.GET("/a/:one", handlerFunc("a")...)
	if got := e.maxParams.Load(); got != 1 {
		t.Fatalf("maxParams after first route: got %d want 1", got)
	}
	e.GET("/b/:one/:two/:three", handlerFunc("b")...)
	if got := e.maxParams.Load(); got != 3 {
		t.Fatalf("maxParams after deeper route: got %d want 3", got)
	}

	ctx := e.NewContext()
	if cap(ctx.Params) < 3 {
		t.Fatalf("context param capacity %d too small for live routes", cap(ctx.Params))
	}
}
