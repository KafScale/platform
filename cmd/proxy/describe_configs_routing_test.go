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
	"net"
	"sync"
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
			defer server.Close()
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
					// Broker authorization errors must pass through unchanged.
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
	for _, name := range []string{"0", "1", "0", "2", "99", "invalid", "", "-1"} {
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
