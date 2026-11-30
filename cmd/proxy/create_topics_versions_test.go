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
	"sync/atomic"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestProxyCreateTopicsVersionTracksBackends(t *testing.T) {
	for _, tc := range []struct {
		versions []int16
		want     int16
	}{
		{[]int16{2, 7}, 2}, {[]int16{7, 7}, 7}, {[]int16{3, 5}, 3}, {[]int16{7, -1}, -1}, {[]int16{7, -2}, -1},
	} {
		t.Run(fmt.Sprint(tc.versions), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			p := &proxy{apiVersions: generateProxyApiVersions(), dialTimeout: time.Second}
			versions := make(map[string]int16)
			for i, version := range tc.versions {
				addr := fmt.Sprint(i)
				p.backends = append(p.backends, addr)
				versions[addr] = version
			}
			pool := newConnPool(time.Second)
			defer pool.Close()
			var dials atomic.Int32
			pool.dial = func(_ context.Context, addr string) (net.Conn, error) {
				dials.Add(1)
				if versions[addr] == -2 {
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
						if versions[addr] >= 0 {
							response.ApiKeys = []kmsg.ApiVersionsResponseApiKey{{ApiKey: protocol.APIKeyCreateTopics, MinVersion: 0, MaxVersion: versions[addr]}}
						}
						if err := protocol.WriteFrame(server, protocol.EncodeResponse(header.CorrelationID, 0, response)); err != nil {
							return
						}
					}
				}()
				return client, nil
			}
			for i := 0; i < 2; i++ {
				wire, err := p.handleApiVersions(ctx, &protocol.RequestHeader{APIVersion: 3, CorrelationID: int32(i)}, pool)
				if err != nil {
					t.Fatal(err)
				}
				response := kmsg.NewPtrApiVersionsResponse()
				response.Version = 3
				if err := response.ReadFrom(wire[4:]); err != nil {
					t.Fatal(err)
				}
				got := int16(-1)
				for _, api := range response.ApiKeys {
					if api.ApiKey == protocol.APIKeyCreateTopics {
						got = api.MaxVersion
					}
				}
				if got != tc.want {
					t.Fatalf("advertised=%d want=%d", got, tc.want)
				}
			}
			if tc.want >= 0 && dials.Load() != int32(len(tc.versions)) {
				t.Fatalf("connections not reused: %d", dials.Load())
			}
		})
	}
}
