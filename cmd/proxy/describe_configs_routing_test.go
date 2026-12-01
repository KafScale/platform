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

	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestDescribeConfigsRoutesBrokerResources(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	p := lfsTestProxy(nil, time.Minute)
	p.brokerAddrs = map[string]string{"0": "broker0", "1": "broker1", "2": "unreachable"}
	pool := newConnPool(time.Second)
	defer pool.Close()
	var mu sync.Mutex
	var requests []string
	pool.dial = func(ctx context.Context, addr string) (net.Conn, error) {
		if addr == "unreachable" {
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
				header, parsed, err := protocol.ParseRequest(frame.Payload)
				if err != nil {
					return
				}
				req := parsed.(*kmsg.DescribeConfigsRequest)
				if len(req.Resources) != 1 {
					return
				}
				resource := req.Resources[0]
				mu.Lock()
				requests = append(requests, addr+":"+resource.ResourceName)
				mu.Unlock()
				response := kmsg.NewPtrDescribeConfigsResponse()
				result := kmsg.NewDescribeConfigsResponseResource()
				result.ResourceType, result.ResourceName = resource.ResourceType, resource.ResourceName
				if resource.ResourceName == "1" {
					result.ErrorCode = protocol.CLUSTER_AUTHORIZATION_FAILED
				} else {
					result.Configs = []kmsg.DescribeConfigsResponseResourceConfig{{Name: "broker.id", Value: kmsg.StringPtr("0")}}
				}
				response.Resources = []kmsg.DescribeConfigsResponseResource{result}
				if err := protocol.WriteFrame(server, protocol.EncodeResponse(header.CorrelationID, header.APIVersion, response)); err != nil {
					return
				}
			}
		}()
		return client, nil
	}
	req := kmsg.NewPtrDescribeConfigsRequest()
	req.Version = 4
	for _, name := range []string{"0", "1", "0", "2", "99", "invalid", "-1"} {
		req.Resources = append(req.Resources, kmsg.DescribeConfigsRequestResource{ResourceType: kmsg.ConfigResourceTypeBroker, ResourceName: name, ConfigNames: []string{"broker.id"}})
	}
	header := &protocol.RequestHeader{APIKey: req.Key(), APIVersion: 4, CorrelationID: 71}
	payload := kmsg.NewRequestFormatter().AppendRequest(nil, req, 71)[4:]
	data, err := p.handleDescribeConfigsRouting(ctx, header, payload, pool)
	if err != nil {
		t.Fatal(err)
	}
	body, ok := protocol.SkipResponseHeader(req.Key(), 4, data)
	if !ok {
		t.Fatal("invalid response header")
	}
	response := kmsg.NewPtrDescribeConfigsResponse()
	response.SetVersion(4)
	if err := response.ReadFrom(body); err != nil {
		t.Fatal(err)
	}
	if len(response.Resources) != len(req.Resources) {
		t.Fatal(response)
	}
	for i, resource := range response.Resources {
		if resource.ResourceName != req.Resources[i].ResourceName {
			t.Fatal(resource)
		}
		expected := int16(protocol.INVALID_REQUEST)
		switch i {
		case 0, 2:
			expected = 0
		case 1:
			expected = protocol.CLUSTER_AUTHORIZATION_FAILED
		case 3:
			expected = protocol.REQUEST_TIMED_OUT
		}
		if resource.ErrorCode != expected {
			t.Fatalf("resource %d: %+v", i, resource)
		}
		if expected == 0 {
			if len(resource.Configs) != 1 || resource.Configs[0].Value == nil || *resource.Configs[0].Value != "0" {
				t.Fatal(resource)
			}
		} else if len(resource.Configs) != 0 {
			t.Fatal(resource)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(requests) != 3 || requests[0] != "broker0:0" || requests[1] != "broker1:1" || requests[2] != "broker0:0" {
		t.Fatalf("misrouted: %v", requests)
	}
}

func TestDescribeConfigsBatchesTopicsAndDefaults(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	var connections, topicCalls, brokerCalls atomic.Int32
	backendDone := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			backendDone <- err
			return
		}
		connections.Add(1)
		defer func() { _ = conn.Close() }()
		for call := 0; call < 4; call++ {
			frame, err := protocol.ReadFrame(conn)
			if err != nil {
				backendDone <- err
				return
			}
			header, parsed, err := protocol.ParseRequest(frame.Payload)
			if err != nil {
				backendDone <- err
				return
			}
			req := parsed.(*kmsg.DescribeConfigsRequest)
			if !req.IncludeSynonyms || !req.IncludeDocumentation {
				backendDone <- fmt.Errorf("request flags lost")
				return
			}
			if len(req.Resources) == 1 {
				brokerCalls.Add(1)
			} else if len(req.Resources) == 101 {
				topicCalls.Add(1)
			} else {
				backendDone <- fmt.Errorf("unexpected batch size %d", len(req.Resources))
				return
			}
			response := kmsg.NewPtrDescribeConfigsResponse()
			response.ThrottleMillis = 17
			for i := len(req.Resources) - 1; i >= 0; i-- {
				resource := req.Resources[i]
				result := kmsg.NewDescribeConfigsResponseResource()
				result.ResourceName, result.ResourceType = resource.ResourceName, resource.ResourceType
				if resource.ResourceType == kmsg.ConfigResourceTypeTopic {
					if len(resource.ConfigNames) != 1 || resource.ConfigNames[0] != "retention.ms" {
						backendDone <- fmt.Errorf("topic filter lost")
						return
					}
					if resource.ResourceName == "topic-50" {
						result.ErrorCode = protocol.TOPIC_AUTHORIZATION_FAILED
					} else {
						result.Configs = []kmsg.DescribeConfigsResponseResourceConfig{{Name: "retention.ms", Value: kmsg.StringPtr("1000")}}
					}
				} else if resource.ResourceName != "" {
					result.Configs = []kmsg.DescribeConfigsResponseResourceConfig{
						{
							Name:  "advertised.listeners",
							Value: kmsg.StringPtr("INTERNAL://internal-broker:9092,EXTERNAL://internal-broker:9093"),
							ConfigSynonyms: []kmsg.DescribeConfigsResponseResourceConfigConfigSynonym{
								{Name: "advertised.listeners", Value: kmsg.StringPtr("internal-broker:9092")},
								{Name: "advertised.listeners", Value: nil},
							},
						},
						{
							Name:           "listeners",
							Value:          kmsg.StringPtr("PLAINTEXT://internal-broker:9092"),
							ConfigSynonyms: []kmsg.DescribeConfigsResponseResourceConfigConfigSynonym{{Name: "listeners", Value: kmsg.StringPtr("PLAINTEXT://internal-broker:9092")}},
						},
					}
				}
				response.Resources = append(response.Resources, result)
			}
			if err := protocol.WriteFrame(conn, protocol.EncodeResponse(header.CorrelationID, header.APIVersion, response)); err != nil {
				backendDone <- err
				return
			}
		}
		backendDone <- nil
	}()
	p := lfsTestProxy(nil, time.Minute)
	p.backends = []string{listener.Addr().String()}
	p.brokerAddrs = map[string]string{"0": listener.Addr().String()}
	p.advertisedHost, p.advertisedPort = "public.example", 19092
	req := kmsg.NewPtrDescribeConfigsRequest()
	req.Version, req.IncludeSynonyms, req.IncludeDocumentation = 4, true, true
	for i := 0; i < 100; i++ {
		req.Resources = append(req.Resources, kmsg.DescribeConfigsRequestResource{ResourceType: kmsg.ConfigResourceTypeTopic, ResourceName: fmt.Sprintf("topic-%d", i), ConfigNames: []string{"retention.ms"}})
		if i == 0 {
			req.Resources = append(req.Resources, kmsg.DescribeConfigsRequestResource{ResourceType: kmsg.ConfigResourceTypeBroker, ResourceName: "0"})
		}
	}
	req.Resources = append(req.Resources, kmsg.DescribeConfigsRequestResource{ResourceType: kmsg.ConfigResourceTypeBroker, ResourceName: ""})
	pool := newConnPool(time.Second)
	defer pool.Close()
	for call := 0; call < 2; call++ {
		wire, err := p.handleDescribeConfigsRouting(ctx, &protocol.RequestHeader{APIVersion: 4, CorrelationID: 9}, kmsg.NewRequestFormatter().AppendRequest(nil, req, 9)[4:], pool)
		if err != nil {
			t.Fatal(err)
		}
		body, ok := protocol.SkipResponseHeader(req.Key(), 4, wire)
		if !ok {
			t.Fatal("invalid response header")
		}
		response := kmsg.NewPtrDescribeConfigsResponse()
		response.SetVersion(4)
		if err := response.ReadFrom(body); err != nil {
			t.Fatal(err)
		}
		if len(response.Resources) != len(req.Resources) || response.ThrottleMillis != 17 {
			t.Fatal(response)
		}
		for i, result := range response.Resources {
			if result.ResourceName != req.Resources[i].ResourceName || result.ResourceType != req.Resources[i].ResourceType {
				t.Fatalf("response order changed: %+v", result)
			}
			expected := int16(0)
			if result.ResourceName == "topic-50" {
				expected = protocol.TOPIC_AUTHORIZATION_FAILED
			}
			if result.ErrorCode != expected {
				t.Fatal(result)
			}
			if result.ResourceType == kmsg.ConfigResourceTypeBroker && result.ResourceName == "0" {
				if len(result.Configs) != 2 || result.Configs[0].Value == nil || *result.Configs[0].Value != "INTERNAL://public.example:19092,EXTERNAL://public.example:19092" {
					t.Fatalf("backend listener leaked: %+v", result)
				}
				synonyms := result.Configs[0].ConfigSynonyms
				if len(synonyms) != 2 || synonyms[0].Value == nil || *synonyms[0].Value != "PLAINTEXT://public.example:19092" || synonyms[1].Value != nil {
					t.Fatalf("backend listener leaked through synonyms: %+v", synonyms)
				}
				other := result.Configs[1]
				if *other.Value != "PLAINTEXT://internal-broker:9092" || *other.ConfigSynonyms[0].Value != "PLAINTEXT://internal-broker:9092" {
					t.Fatalf("only advertised.listeners is rewritten: %+v", other)
				}
			}
		}
	}

	select {
	case err := <-backendDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("backend did not complete")
	}
	if connections.Load() != 1 || topicCalls.Load() != 2 || brokerCalls.Load() != 2 {
		t.Fatalf("connections=%d topicCalls=%d brokerCalls=%d", connections.Load(), topicCalls.Load(), brokerCalls.Load())
	}
}

func TestRewriteAdvertisedListeners(t *testing.T) {
	for _, tc := range []struct {
		name, input, host, want string
		secure                  bool
	}{
		{name: "plaintext", input: "PLAINTEXT://broker:9092", host: "public.example", want: "PLAINTEXT://public.example:19092"},
		{name: "ssl", input: "SSL://broker:9093", host: "public.example", want: "SSL://public.example:19092", secure: true},
		{name: "named", input: "INTERNAL://broker:9092, EXTERNAL://broker:9093", host: "public.example", want: "INTERNAL://public.example:19092,EXTERNAL://public.example:19092"},
		{name: "ipv6", input: "PLAINTEXT://[::1]:9092", host: "2001:db8::1", want: "PLAINTEXT://[2001:db8::1]:19092"},
		{name: "legacy", input: "broker:9092", host: "public.example", want: "PLAINTEXT://public.example:19092"},
		{name: "plaintext_to_tls", input: "PLAINTEXT://broker:9092", host: "public.example", want: "SSL://public.example:19092", secure: true},
		{name: "ssl_to_plaintext", input: "SSL://broker:9093", host: "public.example", want: "PLAINTEXT://public.example:19092"},
		{name: "legacy_tls", input: "broker:9092", host: "public.example", want: "SSL://public.example:19092", secure: true},
		{name: "empty", host: "public.example"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &proxy{advertisedHost: tc.host, advertisedPort: 19092}
			if tc.secure {
				p.security = &proxySecurity{}
			}
			input := tc.input
			got := p.rewriteAdvertisedListeners(&input)
			if got == nil || *got != tc.want || input != tc.input {
				t.Fatalf("rewritten=%v input=%q, want %q", got, input, tc.want)
			}
		})
	}
	if got := (&proxy{}).rewriteAdvertisedListeners(nil); got != nil {
		t.Fatal("nil listener value changed")
	}
}

func TestDescribeConfigsRetriesStaleConnection(t *testing.T) {
	for _, broker := range []bool{false, true} {
		for _, fail := range []bool{false, true} {
			t.Run(fmt.Sprintf("broker=%t/fail=%t", broker, fail), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				p := lfsTestProxy(nil, time.Minute)
				p.backends = []string{"backend"}
				p.brokerAddrs = map[string]string{"0": "backend"}
				pool := newConnPool(time.Second)
				defer pool.Close()
				stale, peer := net.Pipe()
				_ = peer.Close()
				pool.Return("backend", stale)
				dials := 0
				pool.dial = func(context.Context, string) (net.Conn, error) {
					dials++
					if fail {
						return nil, errors.New("backend offline")
					}
					server, client := net.Pipe()
					go func() {
						defer func() { _ = server.Close() }()
						frame, err := protocol.ReadFrame(server)
						if err != nil {
							return
						}
						header, parsed, err := protocol.ParseRequest(frame.Payload)
						if err != nil {
							return
						}
						response := kmsg.NewPtrDescribeConfigsResponse()
						for _, resource := range parsed.(*kmsg.DescribeConfigsRequest).Resources {
							response.Resources = append(response.Resources, kmsg.DescribeConfigsResponseResource{ResourceType: resource.ResourceType, ResourceName: resource.ResourceName})
						}
						_ = protocol.WriteFrame(server, protocol.EncodeResponse(header.CorrelationID, header.APIVersion, response))
					}()
					return client, nil
				}
				req := kmsg.NewPtrDescribeConfigsRequest()
				req.Version = 4
				kind, name := kmsg.ConfigResourceTypeTopic, "orders"
				if broker {
					kind, name = kmsg.ConfigResourceTypeBroker, "0"
				}
				req.Resources = []kmsg.DescribeConfigsRequestResource{{ResourceType: kind, ResourceName: name}}
				header := &protocol.RequestHeader{APIVersion: 4, CorrelationID: 12}
				wire, err := p.handleDescribeConfigsRouting(ctx, header, kmsg.NewRequestFormatter().AppendRequest(nil, req, 12)[4:], pool)
				if err != nil {
					t.Fatal(err)
				}
				body, ok := protocol.SkipResponseHeader(req.Key(), 4, wire)
				response := kmsg.NewPtrDescribeConfigsResponse()
				response.Version = 4
				if !ok || response.ReadFrom(body) != nil || len(response.Resources) != 1 {
					t.Fatal("invalid response")
				}
				want := int16(0)
				if fail {
					want = protocol.REQUEST_TIMED_OUT
				}
				if dials != 1 || response.Resources[0].ErrorCode != want || (fail && len(pool.conns) != 0) {
					t.Fatalf("dials=%d response=%+v pooled=%d", dials, response.Resources, len(pool.conns))
				}
			})
		}
	}
}
