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
	"testing"

	"github.com/KafScale/platform/v2/pkg/metadata"
	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestDescribeConfigsBrokerID(t *testing.T) {
	h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
	req := kmsg.NewPtrDescribeConfigsRequest()
	req.Version = 4
	for _, name := range []string{"1", "0", "2", "-1", "invalid", "", "2147483648"} {
		req.Resources = append(req.Resources, kmsg.DescribeConfigsRequestResource{ResourceType: kmsg.ConfigResourceTypeBroker, ResourceName: name, ConfigNames: []string{"broker.id"}})
	}
	req.Resources = append(req.Resources, kmsg.DescribeConfigsRequestResource{ResourceType: kmsg.ConfigResourceTypeTopic, ResourceName: "orders", ConfigNames: []string{"retention.ms"}})
	payload, err := h.handleDescribeConfigs(context.Background(), &protocol.RequestHeader{CorrelationID: 1, APIVersion: 4}, req)
	if err != nil {
		t.Fatal(err)
	}
	resp := decodeKmsgResponse(t, 4, payload, kmsg.NewPtrDescribeConfigsResponse)
	if len(resp.Resources) != len(req.Resources) {
		t.Fatal(resp)
	}
	for i, resource := range resp.Resources {
		if resource.ResourceName != req.Resources[i].ResourceName || resource.ResourceType != req.Resources[i].ResourceType {
			t.Fatal(resource)
		}
		if i == 0 {
			if resource.ErrorCode != 0 || len(resource.Configs) != 1 || resource.Configs[0].Value == nil || *resource.Configs[0].Value != "1" {
				t.Fatal(resource)
			}
		} else if resource.ResourceType == kmsg.ConfigResourceTypeTopic || resource.ResourceName == "" {
			if resource.ErrorCode != 0 {
				t.Fatal(resource)
			}
		} else if resource.ErrorCode != protocol.INVALID_REQUEST || len(resource.Configs) != 0 || resource.ErrorMessage == nil {
			t.Fatal(resource)
		}
	}
}

func TestDescribeConfigsBrokerListenerURI(t *testing.T) {
	for _, tc := range []struct{ host, want string }{
		{"broker.example", "PLAINTEXT://broker.example:19092"},
		{"2001:db8::1", "PLAINTEXT://[2001:db8::1]:19092"},
	} {
		h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
		t.Cleanup(h.coordinator.Stop)
		h.brokerInfo.Host, h.brokerInfo.Port = tc.host, 19092
		req := kmsg.NewPtrDescribeConfigsRequest()
		req.Resources = []kmsg.DescribeConfigsRequestResource{{ResourceType: kmsg.ConfigResourceTypeBroker, ResourceName: "1", ConfigNames: []string{configAdvertised}}}
		wire, err := h.handleDescribeConfigs(context.Background(), &protocol.RequestHeader{APIVersion: 4}, req)
		if err != nil {
			t.Fatal(err)
		}
		resp := decodeKmsgResponse(t, 4, wire, kmsg.NewPtrDescribeConfigsResponse)
		if len(resp.Resources) != 1 || resp.Resources[0].ErrorCode != 0 || len(resp.Resources[0].Configs) != 1 || resp.Resources[0].Configs[0].Value == nil || *resp.Resources[0].Configs[0].Value != tc.want {
			t.Fatalf("broker listener: %+v", resp)
		}
	}
}
