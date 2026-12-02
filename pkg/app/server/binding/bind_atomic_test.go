/*
 * Copyright 2024 CloudWeGo Authors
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

package binding

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/cloudwego/hertz/pkg/common/test/assert"
	"github.com/cloudwego/hertz/pkg/protocol"
	"github.com/cloudwego/hertz/pkg/route/param"
)

// A failed Bind must not leave a half-bound object behind: the target
// keeps its zero value.
func TestBind_AtomicZeroValueOnFailure(t *testing.T) {
	type Req struct {
		Name string `query:"name"`
		Age  int    `query:"age"`
	}
	req := newMockRequest().
		SetRequestURI("http://foobar.com?name=foo&age=abc")
	var r Req
	err := DefaultBinder().Bind(req.Req, &r, nil)
	if err == nil {
		t.Fatal("expected an error, but got nil")
	}
	assert.DeepEqual(t, Req{}, r)
}

// Atomicity also holds for mixed binding sources: a valid JSON body must
// not leak into the target when a later query field fails to bind.
func TestBind_AtomicMixedSourceOnFailure(t *testing.T) {
	type Req struct {
		A string `json:"a"`
		B int    `query:"b"`
	}
	req := newMockRequest().
		SetRequestURI("http://foobar.com?b=notanint").
		SetJSONContentType().
		SetBody([]byte(`{"a":"hello"}`))
	var r Req
	err := DefaultBinder().Bind(req.Req, &r, nil)
	if err == nil {
		t.Fatal("expected an error, but got nil")
	}
	assert.DeepEqual(t, Req{}, r)
}

// A failed Bind leaves a pre-populated target untouched.
func TestBind_AtomicKeepsPreviousValueOnFailure(t *testing.T) {
	type Req struct {
		Name string `query:"name"`
		Age  int    `query:"age"`
	}
	req := newMockRequest().
		SetRequestURI("http://foobar.com?name=foo&age=abc")
	r := Req{Name: "preset", Age: 30}
	err := DefaultBinder().Bind(req.Req, &r, nil)
	if err == nil {
		t.Fatal("expected an error, but got nil")
	}
	assert.DeepEqual(t, Req{Name: "preset", Age: 30}, r)
}

// A successful Bind still merges request values into a pre-populated target.
func TestBind_MergeOnSuccess(t *testing.T) {
	type Req struct {
		Name string `query:"name"`
		Age  int    `query:"age"`
	}
	req := newMockRequest().
		SetRequestURI("http://foobar.com?age=18")
	r := Req{Name: "preset"}
	err := DefaultBinder().Bind(req.Req, &r, nil)
	if err != nil {
		t.Fatal(err)
	}
	assert.DeepEqual(t, Req{Name: "preset", Age: 18}, r)
}

// When more than one field fails, Bind aggregates the failures with their
// field paths instead of returning only the first one.
func TestBind_AggregateFieldErrors(t *testing.T) {
	type Sub struct {
		C int `query:"c"`
	}
	type Req struct {
		A   int `query:"a"`
		B   int `query:"b"`
		Sub Sub
	}
	req := newMockRequest().
		SetRequestURI("http://foobar.com?a=x&b=y&c=z")
	var r Req
	err := DefaultBinder().Bind(req.Req, &r, nil)
	if err == nil {
		t.Fatal("expected an error, but got nil")
	}

	var bindErrs BindErrors
	if !errors.As(err, &bindErrs) {
		t.Fatalf("expected BindErrors, but got %T: %v", err, err)
	}
	assert.DeepEqual(t, 3, len(bindErrs))
	assert.DeepEqual(t, "A", bindErrs[0].FieldPath)
	assert.DeepEqual(t, "B", bindErrs[1].FieldPath)
	assert.DeepEqual(t, "Sub.C", bindErrs[2].FieldPath)

	// the aggregated message carries every field path
	for _, path := range []string{"A", "B", "Sub.C"} {
		if !strings.Contains(err.Error(), path+": ") {
			t.Fatalf("expected the aggregated error to contain field path %q, but got: %v", path, err)
		}
	}
	// a failed Bind is atomic
	assert.DeepEqual(t, Req{}, r)
}

// A single failed field keeps returning the original error unchanged.
func TestBind_SingleFieldErrorUnchanged(t *testing.T) {
	type Req struct {
		A int `query:"a,required"`
	}
	req := newMockRequest().
		SetRequestURI("http://foobar.com")
	var r Req
	err := DefaultBinder().Bind(req.Req, &r, nil)
	assert.DeepEqual(t, "'a' field is a 'required' parameter, but the request does not have this parameter", err.Error())
}

var errCustomizedDecode = errors.New("customized decode failed: bad format")

// The reason of a custom type decoder error is preserved: returned as-is
// when it is the only failure.
func TestBind_CustomizedErrorPreserved(t *testing.T) {
	type Foo struct {
		F CustomizedDecode `query:"f"`
	}
	bindConfig := NewBindConfig()
	err := bindConfig.RegTypeUnmarshal(reflect.TypeOf(CustomizedDecode{}),
		func(req *protocol.Request, params param.Params, text string) (reflect.Value, error) {
			return reflect.Value{}, fmt.Errorf("wrap: %w", errCustomizedDecode)
		})
	if err != nil {
		t.Fatal(err)
	}
	binder := NewDefaultBinder(bindConfig)

	req := newMockRequest().
		SetRequestURI("http://foobar.com?f=1")
	var r Foo
	err = binder.Bind(req.Req, &r, nil)
	if err == nil {
		t.Fatal("expected an error, but got nil")
	}
	// the original reason is kept, not compressed into a generic error
	assert.DeepEqual(t, "wrap: customized decode failed: bad format", err.Error())
	assert.True(t, errors.Is(err, errCustomizedDecode))
}

// In an aggregated failure the custom decoder error keeps its reason and
// can be inspected with errors.Is/As.
func TestBind_CustomizedErrorPreservedInAggregation(t *testing.T) {
	type Foo struct {
		F CustomizedDecode `query:"f"`
		A int              `query:"a"`
	}
	bindConfig := NewBindConfig()
	err := bindConfig.RegTypeUnmarshal(reflect.TypeOf(CustomizedDecode{}),
		func(req *protocol.Request, params param.Params, text string) (reflect.Value, error) {
			return reflect.Value{}, errCustomizedDecode
		})
	if err != nil {
		t.Fatal(err)
	}
	binder := NewDefaultBinder(bindConfig)

	req := newMockRequest().
		SetRequestURI("http://foobar.com?f=1&a=abc")
	var r Foo
	err = binder.Bind(req.Req, &r, nil)
	if err == nil {
		t.Fatal("expected an error, but got nil")
	}

	var bindErrs BindErrors
	if !errors.As(err, &bindErrs) {
		t.Fatalf("expected BindErrors, but got %T: %v", err, err)
	}
	assert.DeepEqual(t, 2, len(bindErrs))
	assert.DeepEqual(t, "F", bindErrs[0].FieldPath)
	assert.DeepEqual(t, "A", bindErrs[1].FieldPath)
	// the custom reason survives the aggregation
	assert.True(t, errors.Is(err, errCustomizedDecode))
	if !strings.Contains(err.Error(), errCustomizedDecode.Error()) {
		t.Fatalf("expected the aggregated error to contain the custom reason, but got: %v", err)
	}
	// a failed Bind is atomic
	assert.DeepEqual(t, Foo{}, r)
}
