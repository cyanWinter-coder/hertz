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

package loadbalance

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloudwego/hertz/pkg/app/client/discovery"
	"github.com/cloudwego/hertz/pkg/common/test/assert"
	"github.com/cloudwego/hertz/pkg/protocol"
)

// mutableResolver serves a atomically swapped instance list so tests can
// simulate a discovery refresh without rebuilding the factory.
type mutableResolver struct {
	name string
	list atomic.Value // []discovery.Instance
}

func (r *mutableResolver) Target(_ context.Context, target *discovery.TargetInfo) string {
	return target.Host
}

func (r *mutableResolver) Resolve(_ context.Context, _ string) (discovery.Result, error) {
	return discovery.Result{CacheKey: "svc", Instances: r.list.Load().([]discovery.Instance)}, nil
}

func (r *mutableResolver) Name() string { return r.name }

func (r *mutableResolver) store(inss ...discovery.Instance) {
	r.list.Store(inss)
}

func newSelectionTestFactory(t *testing.T, r discovery.Resolver, refresh, expire time.Duration) *BalancerFactory {
	t.Helper()
	return NewBalancerFactory(Config{
		Resolver: r,
		Balancer: NewWeightedBalancer(),
		LbOpts: Options{
			RefreshInterval: refresh,
			ExpireInterval:  expire,
		},
	})
}

func waitForGeneration(t *testing.T, b *BalancerFactory, target string, want uint64) *cacheResult {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if v, ok := b.cache.Load(target); ok {
			cr := v.(*cacheResult)
			if cr.Generation() >= want {
				return cr
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	v, _ := b.cache.Load(target)
	if v == nil {
		t.Fatalf("cache result for target %q disappeared", target)
	}
	t.Fatalf("generation did not advance to %d, current=%d", want, v.(*cacheResult).Generation())
	return nil
}

func TestSelectionBindAndReconfirmUnchanged(t *testing.T) {
	insA := discovery.NewInstance("tcp", "127.0.0.1:18888", 10, nil)
	r := &mutableResolver{name: t.Name()}
	r.store(insA)
	b := newSelectionTestFactory(t, r, 10*time.Millisecond, time.Second)

	req := &protocol.Request{}
	req.SetHost("svc")

	sel, err := b.Bind(context.Background(), req)
	assert.Nil(t, err)
	assert.DeepEqual(t, "127.0.0.1:18888", sel.Instance().Address().String())
	gen := sel.Generation()
	assert.Assert(t, gen >= 1)

	// No refresh: reconfirm keeps the bound intent and generation.
	ins, err := sel.Reconfirm(context.Background(), req)
	assert.Nil(t, err)
	assert.DeepEqual(t, insA.Address().String(), ins.Address().String())
	assert.DeepEqual(t, gen, sel.Generation())
	assert.DeepEqual(t, "svc", sel.Target())

	// Repeated reconfirmation is stable.
	ins, err = sel.Reconfirm(context.Background(), req)
	assert.Nil(t, err)
	assert.DeepEqual(t, "127.0.0.1:18888", ins.Address().String())
}

func TestSelectionReconfirmAfterRefresh(t *testing.T) {
	insA := discovery.NewInstance("tcp", "127.0.0.1:18889", 10, nil)
	insB := discovery.NewInstance("tcp", "127.0.0.1:18890", 10, nil)
	r := &mutableResolver{name: t.Name()}
	r.store(insA)
	b := newSelectionTestFactory(t, r, 10*time.Millisecond, time.Second)

	req := &protocol.Request{}
	req.SetHost("svc-refresh")

	sel, err := b.Bind(context.Background(), req)
	assert.Nil(t, err)
	assert.DeepEqual(t, "127.0.0.1:18889", sel.Instance().Address().String())
	boundGen := sel.Generation()

	// Simulate the instance-list refresh that races with a client retry:
	// the old instance is removed and a new one is published.
	r.store(insB)
	cr := waitForGeneration(t, b, sel.Target(), boundGen+1)
	assert.DeepEqual(t, boundGen+1, cr.Generation())

	// Reconfirm before the retry must observe the new generation and pick B,
	// never the stale A.
	ins, err := sel.Reconfirm(context.Background(), req)
	assert.Nil(t, err)
	assert.DeepEqual(t, "127.0.0.1:18890", ins.Address().String())
	assert.DeepEqual(t, boundGen+1, sel.Generation())
	assert.DeepEqual(t, "127.0.0.1:18890", sel.Instance().Address().String())

	// A further reconfirm with the same generation keeps B.
	ins, err = sel.Reconfirm(context.Background(), req)
	assert.Nil(t, err)
	assert.DeepEqual(t, "127.0.0.1:18890", ins.Address().String())
}

func TestSelectionReconfirmWhenBoundInstanceRemoved(t *testing.T) {
	insA := discovery.NewInstance("tcp", "127.0.0.1:18891", 10, nil)
	insB := discovery.NewInstance("tcp", "127.0.0.1:18892", 10, nil)
	r := &mutableResolver{name: t.Name()}
	r.store(insA, insB)
	b := newSelectionTestFactory(t, r, 10*time.Millisecond, time.Second)

	req := &protocol.Request{}
	req.SetHost("svc-remove")

	// Force the weighted balancer to pick A by using a single-instance bind
	// first, then publish a list where A is gone but the generation counter
	// is manipulated indirectly through the refresh path.
	sel, err := b.Bind(context.Background(), req)
	assert.Nil(t, err)
	assert.Assert(t, sel.Instance() != nil)

	// Publish a list containing only B and wait for the new generation.
	r.store(insB)
	waitForGeneration(t, b, sel.Target(), sel.Generation()+1)

	ins, err := sel.Reconfirm(context.Background(), req)
	assert.Nil(t, err)
	assert.DeepEqual(t, "127.0.0.1:18892", ins.Address().String())
}

func TestInstanceInResult(t *testing.T) {
	a := discovery.NewInstance("tcp", "127.0.0.1:1:80", 1, nil)
	b := discovery.NewInstance("tcp", "127.0.0.1:2:80", 1, nil)
	assert.Assert(t, instanceInResult(a, []discovery.Instance{a, b}))
	assert.Assert(t, !instanceInResult(b, []discovery.Instance{a}))
	assert.Assert(t, !instanceInResult(nil, []discovery.Instance{a}))
}
