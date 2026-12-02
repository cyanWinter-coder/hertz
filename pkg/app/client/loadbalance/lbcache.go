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
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cloudwego/hertz/pkg/app/client/discovery"
	"github.com/cloudwego/hertz/pkg/common/errors"
	"github.com/cloudwego/hertz/pkg/common/hlog"
	"github.com/cloudwego/hertz/pkg/protocol"
	"golang.org/x/sync/singleflight"
)

type cacheResult struct {
	res atomic.Value // newest and previous discovery result
	// generation is a monotonic version of the published discovery result.
	// It is incremented every time a fresh result is stored (initial resolve
	// or periodic refresh). A logical call binds its Selection to one
	// generation and re-confirms it before every retry.
	generation  uint64
	expire      int32  // 0 = normal, 1 = expire and collect next ticker
	serviceName string // service psm
}

// publish stores a new discovery result and advances the generation.
// Rebalance on the load balancer must happen before publish so that a
// concurrent retry observing the new generation also sees fresh LB state.
func (c *cacheResult) publish(res discovery.Result) uint64 {
	c.res.Store(res)
	return atomic.AddUint64(&c.generation, 1)
}

// Generation returns the current discovery result generation.
func (c *cacheResult) Generation() uint64 {
	return atomic.LoadUint64(&c.generation)
}

var (
	balancerFactories    sync.Map // key: resolver name + load-balancer name
	balancerFactoriesSfg singleflight.Group
)

func cacheKey(resolver, balancer string, opts Options) string {
	return fmt.Sprintf("%s|%s|{%s %s}", resolver, balancer, opts.RefreshInterval, opts.ExpireInterval)
}

type BalancerFactory struct {
	opts     Options
	cache    sync.Map // key -> LoadBalancer
	resolver discovery.Resolver
	impl     Loadbalancer
	implCtx  LoadbalancerCtx // non-nil iff impl also implements LoadbalancerCtx
	sfg      singleflight.Group
}

type Config struct {
	Resolver discovery.Resolver
	Balancer Loadbalancer
	LbOpts   Options
}

// NewBalancerFactory get or create a balancer with given target.
// If it has the same key(resolver.Target(target)), we will cache and reuse the Balance.
func NewBalancerFactory(config Config) *BalancerFactory {
	config.LbOpts.Check()
	uniqueKey := cacheKey(config.Resolver.Name(), config.Balancer.Name(), config.LbOpts)
	val, ok := balancerFactories.Load(uniqueKey)
	if ok {
		return val.(*BalancerFactory)
	}
	val, _, _ = balancerFactoriesSfg.Do(uniqueKey, func() (interface{}, error) {
		b := &BalancerFactory{
			opts:     config.LbOpts,
			resolver: config.Resolver,
			impl:     config.Balancer,
		}
		b.implCtx, _ = config.Balancer.(LoadbalancerCtx)
		go b.watcher()
		go b.refresh()
		balancerFactories.Store(uniqueKey, b)
		return b, nil
	})
	return val.(*BalancerFactory)
}

// watch expired balancer
func (b *BalancerFactory) watcher() {
	for range time.Tick(b.opts.ExpireInterval) {
		b.cache.Range(func(key, value interface{}) bool {
			cache := value.(*cacheResult)
			if atomic.CompareAndSwapInt32(&cache.expire, 0, 1) {
				// 1. set expire flag
				// 2. wait next ticker for collect, maybe the balancer is used again
				// (avoid being immediate delete the balancer which had been created recently)
			} else {
				b.cache.Delete(key)
				b.impl.Delete(key.(string))
			}
			return true
		})
	}
}

// cache key with resolver name prefix avoid conflict for balancer
func renameResultCacheKey(res *discovery.Result, resolverName string) {
	res.CacheKey = resolverName + ":" + res.CacheKey
}

// refresh is used to update service discovery information periodically.
func (b *BalancerFactory) refresh() {
	ticker := time.NewTicker(b.opts.RefreshInterval)
	defer ticker.Stop()
	for range ticker.C {
		b.cache.Range(func(key, value interface{}) bool {
			target := key.(string)
			res, err := b.resolver.Resolve(context.Background(), target)
			if err != nil {
				hlog.SystemLogger().Warnf("resolver refresh failed, key=%s error=%s", target, err.Error())
				return true
			}
			renameResultCacheKey(&res, b.resolver.Name())
			cache := value.(*cacheResult)
			// Refresh the balancer routing state before publishing the new
			// result generation; otherwise a retry reconfirming the new
			// generation could pick from the balancer's stale instance cache.
			b.impl.Rebalance(res)
			cache.publish(res)
			atomic.StoreInt32(&cache.expire, 0)
			return true
		})
	}
}

// Target returns the cache target (resolver-specific service key) for req.
func (b *BalancerFactory) Target(ctx context.Context, req *protocol.Request) string {
	return b.resolver.Target(ctx, &discovery.TargetInfo{Host: string(req.Host()), Tags: req.Options().Tags()})
}

// pickInstance selects an instance from res using the configured balancer,
// preferring the context-aware PickCtx extension when available.
func (b *BalancerFactory) pickInstance(ctx context.Context, req *protocol.Request, res discovery.Result) (discovery.Instance, error) {
	var ins discovery.Instance
	if b.implCtx != nil {
		ins = b.implCtx.PickCtx(ctx, req, res)
	} else {
		ins = b.impl.Pick(res)
	}
	if ins == nil {
		hlog.SystemLogger().Errorf("null instance. serviceName: %s, options: %v", string(req.Host()), req.Options())
		return nil, errors.NewPublic("instance not found")
	}
	return ins, nil
}

// Selection binds one logical client call to the discovery result generation
// it selected from.
//
// A Selection is created once per logical call with BalancerFactory.Bind and
// re-confirmed with Selection.Reconfirm before every retry attempt. When the
// instance list is refreshed concurrently, the result generation advances
// and Reconfirm picks an instance from the newest result instead of keeping
// the stale one. When the generation is unchanged and the bound instance is
// still present, the original selection is retained so a logical call keeps
// its intent across retries.
type Selection struct {
	factory    *BalancerFactory
	target     string
	generation uint64
	instance   discovery.Instance
}

// Bind ensures the target discovery result is cached, records its current
// generation and picks the initial instance for one logical call.
func (b *BalancerFactory) Bind(ctx context.Context, req *protocol.Request) (*Selection, error) {
	target := b.Target(ctx, req)
	cacheRes, err := b.getCacheResultForTarget(ctx, req, target)
	if err != nil {
		return nil, err
	}
	atomic.StoreInt32(&cacheRes.expire, 0)
	res := cacheRes.res.Load().(discovery.Result)
	ins, err := b.pickInstance(ctx, req, res)
	if err != nil {
		return nil, err
	}
	return &Selection{
		factory:    b,
		target:     target,
		generation: cacheRes.Generation(),
		instance:   ins,
	}, nil
}

// Target is the discovery cache target this selection is bound to.
func (s *Selection) Target() string {
	return s.target
}

// Generation is the discovery result generation this selection was bound to.
func (s *Selection) Generation() uint64 {
	return s.generation
}

// Instance is the instance currently selected for this logical call.
func (s *Selection) Instance() discovery.Instance {
	return s.instance
}

// Reconfirm re-validates the selection before a retry attempt.
//
// If the discovery generation advanced (the instance list was refreshed) or
// the bound instance disappeared from the current result, an instance is
// picked from the newest result and the selection is advanced. Otherwise the
// bound instance is reused.
func (s *Selection) Reconfirm(ctx context.Context, req *protocol.Request) (discovery.Instance, error) {
	cacheRes, err := s.factory.getCacheResultForTarget(ctx, req, s.target)
	if err != nil {
		return nil, err
	}
	atomic.StoreInt32(&cacheRes.expire, 0)
	currentGeneration := cacheRes.Generation()
	res := cacheRes.res.Load().(discovery.Result)
	if currentGeneration == s.generation && s.instance != nil && instanceInResult(s.instance, res.Instances) {
		return s.instance, nil
	}
	ins, err := s.factory.pickInstance(ctx, req, res)
	if err != nil {
		return nil, err
	}
	s.generation = currentGeneration
	s.instance = ins
	return ins, nil
}

func instanceInResult(ins discovery.Instance, instances []discovery.Instance) bool {
	if ins == nil {
		return false
	}
	addr := ins.Address().String()
	for _, candidate := range instances {
		if candidate.Address().String() == addr {
			return true
		}
	}
	return false
}

func (b *BalancerFactory) GetInstance(ctx context.Context, req *protocol.Request) (discovery.Instance, error) {
	cacheRes, err := b.getCacheResult(ctx, req)
	if err != nil {
		return nil, err
	}
	atomic.StoreInt32(&cacheRes.expire, 0)
	res := cacheRes.res.Load().(discovery.Result)
	return b.pickInstance(ctx, req, res)
}

func (b *BalancerFactory) getCacheResult(ctx context.Context, req *protocol.Request) (*cacheResult, error) {
	return b.getCacheResultForTarget(ctx, req, b.Target(ctx, req))
}

func (b *BalancerFactory) getCacheResultForTarget(ctx context.Context, req *protocol.Request, target string) (*cacheResult, error) {
	cr, existed := b.cache.Load(target)
	if existed {
		return cr.(*cacheResult), nil
	}
	cr, err, _ := b.sfg.Do(target, func() (interface{}, error) {
		cache := &cacheResult{
			serviceName: string(req.Host()),
		}
		res, err := b.resolver.Resolve(ctx, target)
		if err != nil {
			return cache, err
		}
		renameResultCacheKey(&res, b.resolver.Name())
		b.impl.Rebalance(res)
		cache.publish(res)
		atomic.StoreInt32(&cache.expire, 0)
		b.cache.Store(target, cache)
		return cache, nil
	})
	if err != nil {
		return nil, err
	}
	return cr.(*cacheResult), nil
}
