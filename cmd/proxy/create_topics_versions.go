// Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
// This project is supported and financed by Scalytics, Inc. (www.scalytics.io).
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"net"
	"sync"
	"time"

	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	createTopicsVersionFlight   = "create-topics-version"
	createTopicsFallbackVersion = int16(2)
	createTopicsStaleTTLs       = 5
)

type createTopicsVersionCache struct {
	mu          sync.Mutex
	known       bool
	version     int16
	succeeded   bool
	lastSuccess time.Time
	expires     time.Time
	refreshing  bool
	now         func() time.Time
	spawn       func(func())
	dial        func(context.Context, string) (net.Conn, error)
}

func (c *createTopicsVersionCache) clock() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *createTopicsVersionCache) background(fn func()) {
	if c.spawn != nil {
		c.spawn(fn)
		return
	}
	go fn()
}

func (p *proxy) createTopicsVersionTTL() time.Duration {
	if p.cacheTTL > 0 {
		return p.cacheTTL
	}
	return 60 * time.Second
}

func (p *proxy) createTopicsVersionRetry() time.Duration {
	if p.backendBackoff > 0 {
		return min(p.backendBackoff, p.createTopicsVersionTTL())
	}
	return min(500*time.Millisecond, p.createTopicsVersionTTL())
}

func (p *proxy) createTopicsVersion(ctx context.Context) int16 {
	if p.store == nil && len(p.backends) == 0 {
		return protocol.CreateTopicsMaxVersion
	}
	c := &p.createTopicsCache
	c.mu.Lock()
	if c.known {
		version := c.version
		if !c.refreshing && !c.clock().Before(c.expires) {
			c.refreshing = true
			c.background(func() { p.probeAndStoreCreateTopicsVersion(ctx) })
		}
		c.mu.Unlock()
		return version
	}
	c.mu.Unlock()
	version, _, _ := p.metaFlight.Do(createTopicsVersionFlight, func() (any, error) {
		c.mu.Lock()
		if c.known {
			defer c.mu.Unlock()
			return c.version, nil
		}
		c.mu.Unlock()
		return p.probeAndStoreCreateTopicsVersion(ctx), nil
	})
	return version.(int16)
}

func (p *proxy) probeAndStoreCreateTopicsVersion(ctx context.Context) int16 {
	version, ok := p.backendCreateTopicsVersion(ctx)
	c := &p.createTopicsCache
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clock()
	ttl := p.createTopicsVersionTTL()
	c.refreshing, c.known = false, true
	if ok {
		c.version, c.succeeded, c.lastSuccess = version, true, now
		c.expires = now.Add(ttl)
		return c.version
	}
	if !c.succeeded || now.Sub(c.lastSuccess) >= createTopicsStaleTTLs*ttl {
		c.version, c.succeeded = createTopicsFallbackVersion, false
	}
	c.expires = now.Add(p.createTopicsVersionRetry())
	return c.version
}

func (p *proxy) backendCreateTopicsVersion(ctx context.Context) (int16, bool) {
	timeout := p.dialTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	backends, err := p.currentBackends(ctx)
	if err != nil || len(backends) == 0 {
		return -1, false
	}
	pool := newConnPool(timeout)
	pool.dial = p.createTopicsCache.dial
	if pool.dial == nil {
		pool.dial = p.dialBackend
	}
	defer pool.Close()
	maximum := protocol.CreateTopicsMaxVersion
	header := &protocol.RequestHeader{APIKey: protocol.APIKeyApiVersion, ClientID: kmsg.StringPtr("kafscale-proxy")}
	for _, addr := range backends {
		conn, err := pool.Borrow(ctx, addr)
		if err != nil {
			return -1, false
		}
		response, err := p.sendToOwner(ctx, header, conn, addr, kmsg.NewPtrApiVersionsRequest())
		if err != nil {
			p.closeConn(conn, addr)
			return -1, false
		}
		pool.Return(addr, conn)
		versions := response.(*kmsg.ApiVersionsResponse)
		if versions.ErrorCode != 0 {
			return -1, false
		}
		found := false
		for _, api := range versions.ApiKeys {
			if api.ApiKey == protocol.APIKeyCreateTopics {
				maximum = min(maximum, api.MaxVersion)
				found = api.MinVersion <= maximum
				break
			}
		}
		if !found {
			return -1, true
		}
	}
	return maximum, true
}
