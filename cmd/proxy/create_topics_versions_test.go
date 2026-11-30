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
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/pkg/authn"
	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type fakeCreateTopicsBackends struct {
	mu       sync.Mutex
	versions map[string]int16
	dials    atomic.Int32
}

func (f *fakeCreateTopicsBackends) set(addr string, version int16) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.versions[addr] = version
}

func (f *fakeCreateTopicsBackends) get(addr string) int16 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.versions[addr]
}

func (f *fakeCreateTopicsBackends) dial(_ context.Context, addr string) (net.Conn, error) {
	f.dials.Add(1)
	if f.get(addr) == -2 {
		return nil, errors.New("offline")
	}
	server, client := net.Pipe()
	go func() {
		defer func() { _ = server.Close() }()
		for {
			frame, err := protocol.ReadFrame(server)
			if err != nil {
				return
			}
			header, request, err := protocol.ParseRequest(frame.Payload)
			if err != nil || request.Key() != protocol.APIKeyApiVersion || header.APIVersion != 0 {
				return
			}
			response := kmsg.NewPtrApiVersionsResponse()
			if version := f.get(addr); version >= 0 {
				response.ApiKeys = []kmsg.ApiVersionsResponseApiKey{{ApiKey: protocol.APIKeyCreateTopics, MinVersion: 0, MaxVersion: version}}
			}
			if err := protocol.WriteFrame(server, protocol.EncodeResponse(header.CorrelationID, 0, response)); err != nil {
				return
			}
		}
	}()
	return client, nil
}

func newCreateTopicsVersionProxy(versions ...int16) (*proxy, *fakeCreateTopicsBackends) {
	backends := &fakeCreateTopicsBackends{versions: make(map[string]int16)}
	p := &proxy{apiVersions: generateProxyApiVersions(), dialTimeout: time.Second, cacheTTL: time.Minute, backendBackoff: time.Second}
	for i, version := range versions {
		addr := fmt.Sprint(i)
		p.backends = append(p.backends, addr)
		backends.versions[addr] = version
	}
	p.createTopicsCache.dial = backends.dial
	return p, backends
}

func advertisedCreateTopicsVersion(t *testing.T, p *proxy) int16 {
	t.Helper()
	return advertisedCreateTopicsVersionFor(t, p, context.Background())
}

func advertisedCreateTopicsVersionFor(t *testing.T, p *proxy, ctx context.Context) int16 {
	t.Helper()
	wire, err := p.handleApiVersions(ctx, &protocol.RequestHeader{APIVersion: 3})
	if err != nil {
		t.Fatal(err)
	}
	response := kmsg.NewPtrApiVersionsResponse()
	response.Version = 3
	if err := response.ReadFrom(wire[4:]); err != nil {
		t.Fatal(err)
	}
	for _, api := range response.ApiKeys {
		if api.ApiKey == protocol.APIKeyCreateTopics {
			return api.MaxVersion
		}
	}
	return -1
}

func TestProxyCreateTopicsVersionTracksBackends(t *testing.T) {
	for _, tc := range []struct {
		versions []int16
		want     int16
		dials    int32
	}{
		{[]int16{2, 7}, 2, 2}, {[]int16{7, 7}, 7, 2}, {[]int16{3, 5}, 3, 2}, {[]int16{7, -1}, -1, 2}, {[]int16{7, -2}, 2, 2}, {[]int16{-2, -2}, 2, 1},
	} {
		t.Run(fmt.Sprint(tc.versions), func(t *testing.T) {
			p, backends := newCreateTopicsVersionProxy(tc.versions...)
			fixed := time.Unix(1000, 0)
			p.createTopicsCache.now = func() time.Time { return fixed }
			for i := 0; i < 3; i++ {
				if got := advertisedCreateTopicsVersion(t, p); got != tc.want {
					t.Fatalf("advertised=%d want=%d", got, tc.want)
				}
			}
			if backends.dials.Load() != tc.dials {
				t.Fatalf("probed %d times, want %d", backends.dials.Load(), tc.dials)
			}
		})
	}
}

func TestProxyCreateTopicsVersionRefreshesInBackground(t *testing.T) {
	p, backends := newCreateTopicsVersionProxy(7)
	var clockMu sync.Mutex
	now := time.Unix(1000, 0)
	advance := func(d time.Duration) {
		clockMu.Lock()
		defer clockMu.Unlock()
		now = now.Add(d)
	}
	p.createTopicsCache.now = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	spawned := make(chan func(), 4)
	p.createTopicsCache.spawn = func(fn func()) { spawned <- fn }
	runRefresh := func() {
		t.Helper()
		select {
		case fn := <-spawned:
			fn()
		default:
			t.Fatal("no background refresh was started")
		}
	}
	noRefresh := func() {
		t.Helper()
		if len(spawned) != 0 {
			t.Fatal("unexpected background refresh")
		}
	}
	expect := func(want int16) {
		t.Helper()
		if got := advertisedCreateTopicsVersion(t, p); got != want {
			t.Fatalf("advertised=%d want=%d", got, want)
		}
	}

	expect(7)
	noRefresh()
	backends.set("0", 3)
	advance(time.Minute - time.Nanosecond)
	expect(7)
	noRefresh()

	advance(time.Nanosecond)
	expect(7)
	expect(7)
	runRefresh()
	noRefresh()
	expect(3)

	backends.set("0", -2)
	advance(time.Minute)
	expect(3)
	runRefresh()
	expect(3)
	noRefresh()

	backends.set("0", 5)
	advance(time.Second)
	expect(3)
	runRefresh()
	expect(5)
	if backends.dials.Load() != 4 {
		t.Fatalf("probed %d times, want 4", backends.dials.Load())
	}
}

func TestProxyCreateTopicsVersionProbesWithClientIdentity(t *testing.T) {
	p, backends := newCreateTopicsVersionProxy(7)
	now := time.Unix(1000, 0)
	p.createTopicsCache.now = func() time.Time { return now }
	spawned := make(chan func(), 1)
	p.createTopicsCache.spawn = func(fn func()) { spawned <- fn }
	principals := make(chan string, 2)
	p.createTopicsCache.dial = func(ctx context.Context, addr string) (net.Conn, error) {
		principals <- authn.Principal(ctx)
		return backends.dial(ctx, addr)
	}
	ctx, cancel := context.WithCancel(authn.WithPrincipal(context.Background(), "client-a"))
	if got := advertisedCreateTopicsVersionFor(t, p, ctx); got != 7 {
		t.Fatalf("advertised=%d", got)
	}
	now = now.Add(time.Minute)
	if got := advertisedCreateTopicsVersionFor(t, p, authn.WithPrincipal(context.Background(), "client-b")); got != 7 {
		t.Fatalf("advertised=%d", got)
	}
	cancel()
	(<-spawned)()
	for _, want := range []string{"client-a", "client-b"} {
		if got := <-principals; got != want {
			t.Fatalf("probe principal=%q want %q", got, want)
		}
	}
}

func TestProxyCreateTopicsVersionFallsBackWhenStale(t *testing.T) {
	p, backends := newCreateTopicsVersionProxy(-2)
	now := time.Unix(1000, 0)
	p.createTopicsCache.now = func() time.Time { return now }
	spawned := make(chan func(), 1)
	p.createTopicsCache.spawn = func(fn func()) { spawned <- fn }
	refreshAfter := func(d time.Duration, want int16) {
		t.Helper()
		now = now.Add(d)
		advertisedCreateTopicsVersion(t, p)
		(<-spawned)()
		if got := advertisedCreateTopicsVersion(t, p); got != want {
			t.Fatalf("advertised=%d want=%d", got, want)
		}
	}
	if got := advertisedCreateTopicsVersion(t, p); got != createTopicsFallbackVersion {
		t.Fatalf("cold start advertised=%d", got)
	}
	backends.set("0", 7)
	refreshAfter(time.Second, 7)
	backends.set("0", -2)
	for elapsed := time.Minute; elapsed < 5*time.Minute; elapsed += time.Minute {
		refreshAfter(time.Minute, 7)
	}
	refreshAfter(time.Minute, createTopicsFallbackVersion)
	refreshAfter(time.Second, createTopicsFallbackVersion)
	backends.set("0", 5)
	refreshAfter(time.Second, 5)
}
