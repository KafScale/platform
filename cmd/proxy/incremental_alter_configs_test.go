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
	"testing"

	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestProxyAdvertisesIncrementalAlterConfigs(t *testing.T) {
	for _, entry := range generateProxyApiVersions() {
		if entry.ApiKey == protocol.APIKeyIncrementalAlterConfigs {
			if entry.MinVersion != 0 || entry.MaxVersion != 1 {
				t.Fatalf("IncrementalAlterConfigs advertised %d..%d", entry.MinVersion, entry.MaxVersion)
			}
			return
		}
	}
	t.Fatal("IncrementalAlterConfigs is not advertised")
}

func TestBuildNotReadyResponseIncrementalAlterConfigs(t *testing.T) {
	for version := int16(0); version <= 1; version++ {
		req := kmsg.NewPtrIncrementalAlterConfigsRequest()
		req.Version = version
		req.Resources = []kmsg.IncrementalAlterConfigsRequestResource{
			{ResourceType: kmsg.ConfigResourceTypeTopic, ResourceName: "orders"},
			{ResourceType: kmsg.ConfigResourceTypeBroker, ResourceName: "0"},
		}
		header := &protocol.RequestHeader{APIKey: protocol.APIKeyIncrementalAlterConfigs, APIVersion: version, CorrelationID: 9}
		wire, ok, err := (&proxy{}).buildNotReadyResponse(header, req.AppendTo(nil))
		if err != nil || !ok {
			t.Fatalf("v%d: ok=%v err=%v", version, ok, err)
		}
		body, ok := protocol.SkipResponseHeader(protocol.APIKeyIncrementalAlterConfigs, version, wire)
		if !ok {
			t.Fatalf("v%d: bad response header", version)
		}
		resp := kmsg.NewPtrIncrementalAlterConfigsResponse()
		resp.Version = version
		if err := resp.ReadFrom(body); err != nil {
			t.Fatalf("v%d: decode: %v", version, err)
		}
		if len(resp.Resources) != 2 {
			t.Fatalf("v%d: %+v", version, resp.Resources)
		}
		for i, result := range resp.Resources {
			if result.ErrorCode != protocol.REQUEST_TIMED_OUT || result.ResourceType != req.Resources[i].ResourceType || result.ResourceName != req.Resources[i].ResourceName {
				t.Fatalf("v%d resource %d: %+v", version, i, result)
			}
		}
	}
}
