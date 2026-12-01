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
	"strconv"
	"strings"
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

func describeTopicConfigs(t *testing.T, h *handler, req *kmsg.DescribeConfigsRequest) []kmsg.DescribeConfigsResponseResourceConfig {
	t.Helper()
	wire, err := h.handleDescribeConfigs(context.Background(), &protocol.RequestHeader{APIVersion: 4}, req)
	if err != nil {
		t.Fatal(err)
	}
	resp := decodeKmsgResponse(t, 4, wire, kmsg.NewPtrDescribeConfigsResponse)
	if len(resp.Resources) != 1 || resp.Resources[0].ErrorCode != 0 {
		t.Fatalf("describe configs: %+v", resp)
	}
	return resp.Resources[0].Configs
}

func TestDescribeTopicConfigsAllKeys(t *testing.T) {
	h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
	t.Cleanup(h.coordinator.Stop)
	req := kmsg.NewPtrDescribeConfigsRequest()
	req.Resources = []kmsg.DescribeConfigsRequestResource{{ResourceType: kmsg.ConfigResourceTypeTopic, ResourceName: "orders"}}
	configs := describeTopicConfigs(t, h, req)
	segmentBytes := strconv.Itoa(h.segmentBytes)
	want := []struct {
		name, value string
		readOnly    bool
		configType  kmsg.ConfigType
	}{
		{"cleanup.policy", "delete", true, kmsg.ConfigTypeList},
		{"compression.type", "producer", true, kmsg.ConfigTypeString},
		{"message.timestamp.type", "CreateTime", true, kmsg.ConfigTypeString},
		{"min.insync.replicas", "1", true, kmsg.ConfigTypeInt},
		{"retention.bytes", "-1", false, kmsg.ConfigTypeLong},
		{"retention.ms", "-1", false, kmsg.ConfigTypeLong},
		{"segment.bytes", segmentBytes, false, kmsg.ConfigTypeInt},
	}
	if len(configs) != len(want) {
		t.Fatalf("got %d configs, want %d: %+v", len(configs), len(want), configs)
	}
	for i, w := range want {
		c := configs[i]
		if c.Name != w.name || c.Value == nil || *c.Value != w.value || c.ReadOnly != w.readOnly || c.ConfigType != w.configType {
			t.Errorf("config %d = %s=%v readOnly=%v type=%v, want %s=%s readOnly=%v type=%v", i, c.Name, c.Value, c.ReadOnly, c.ConfigType, w.name, w.value, w.readOnly, w.configType)
		}
		if c.Source != kmsg.ConfigSourceDefaultConfig || c.IsSensitive {
			t.Errorf("%s source=%v sensitive=%v, want DEFAULT_CONFIG and not sensitive", c.Name, c.Source, c.IsSensitive)
		}
		if len(c.ConfigSynonyms) != 0 || c.Documentation != nil {
			t.Errorf("%s returned synonyms or documentation that were not requested", c.Name)
		}
	}
}

func TestDescribeTopicConfigsOverridesSynonymsAndDocumentation(t *testing.T) {
	store := metadata.NewInMemoryStore(defaultMetadata())
	h := newTestHandler(store)
	t.Cleanup(h.coordinator.Stop)
	cfg, err := store.FetchTopicConfig(context.Background(), "orders")
	if err != nil {
		t.Fatal(err)
	}
	cfg.RetentionMs, cfg.RetentionBytes, cfg.SegmentBytes = 60000, -1, 1024
	if err := store.UpdateTopicConfig(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	req := kmsg.NewPtrDescribeConfigsRequest()
	req.IncludeSynonyms = true
	req.IncludeDocumentation = true
	req.Resources = []kmsg.DescribeConfigsRequestResource{{ResourceType: kmsg.ConfigResourceTypeTopic, ResourceName: "orders"}}
	configs := describeTopicConfigs(t, h, req)
	byName := map[string]kmsg.DescribeConfigsResponseResourceConfig{}
	for _, c := range configs {
		byName[c.Name] = c
		if c.Documentation == nil || *c.Documentation == "" {
			t.Errorf("%s has no documentation", c.Name)
		}
	}
	checkSynonyms := func(name string, want ...kmsg.DescribeConfigsResponseResourceConfigConfigSynonym) {
		t.Helper()
		got := byName[name].ConfigSynonyms
		if len(got) != len(want) {
			t.Fatalf("%s synonyms = %+v, want %d", name, got, len(want))
		}
		for i := range want {
			if got[i].Name != want[i].Name || got[i].Value == nil || *got[i].Value != *want[i].Value || got[i].Source != want[i].Source {
				t.Fatalf("%s synonym %d = %s=%v source %v, want %s=%s source %v", name, i, got[i].Name, got[i].Value, got[i].Source, want[i].Name, *want[i].Value, want[i].Source)
			}
		}
	}
	dynamic, def := kmsg.ConfigSourceDynamicTopicConfig, kmsg.ConfigSourceDefaultConfig
	for name, value := range map[string]string{"retention.ms": "60000", "segment.bytes": "1024"} {
		c := byName[name]
		if c.Value == nil || *c.Value != value || c.Source != dynamic || c.ReadOnly {
			t.Fatalf("%s = %+v, want dynamic override %s", name, c, value)
		}
	}
	checkSynonyms("retention.ms", configSynonym("retention.ms", "60000", dynamic), configSynonym("retention.ms", "-1", def))
	checkSynonyms("segment.bytes", configSynonym("segment.bytes", "1024", dynamic), configSynonym("segment.bytes", strconv.Itoa(h.segmentBytes), def))
	checkSynonyms("retention.bytes", configSynonym("retention.bytes", "-1", def))
	checkSynonyms("cleanup.policy", configSynonym("cleanup.policy", "delete", def))
	if c := byName["retention.bytes"]; c.Source != def {
		t.Fatalf("retention.bytes=-1 must be reported as the default, got %+v", c)
	}
	for _, c := range describeConfigEntries(h.topicConfigValues(cfg), nil, false, false) {
		if c.IsDefault != (c.Source == def) {
			t.Fatalf("%s is_default=%v with source %v", c.Name, c.IsDefault, c.Source)
		}
	}
	for _, name := range []string{"retention.ms", "retention.bytes", "segment.bytes"} {
		if doc := *byName[name].Documentation; !strings.Contains(doc, "Stored and returned to clients") {
			t.Errorf("%s documentation must say the value is only stored, got %q", name, doc)
		}
	}
}

func TestDescribeTopicConfigsRequestedNames(t *testing.T) {
	h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
	t.Cleanup(h.coordinator.Stop)
	req := kmsg.NewPtrDescribeConfigsRequest()
	req.Resources = []kmsg.DescribeConfigsRequestResource{{ResourceType: kmsg.ConfigResourceTypeTopic, ResourceName: "orders", ConfigNames: []string{"min.insync.replicas", "max.message.bytes", "cleanup.policy"}}}
	configs := describeTopicConfigs(t, h, req)
	if len(configs) != 2 || configs[0].Name != "cleanup.policy" || configs[1].Name != "min.insync.replicas" {
		t.Fatalf("requested names: %+v", configs)
	}
	req.Resources[0].ConfigNames = []string{}
	if configs := describeTopicConfigs(t, h, req); len(configs) != 0 {
		t.Fatalf("an empty name list returns no configs, got %+v", configs)
	}
}

func TestDescribeBrokerConfigsSynonyms(t *testing.T) {
	h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
	t.Cleanup(h.coordinator.Stop)
	req := kmsg.NewPtrDescribeConfigsRequest()
	req.IncludeSynonyms = true
	req.IncludeDocumentation = true
	req.Resources = []kmsg.DescribeConfigsRequestResource{{ResourceType: kmsg.ConfigResourceTypeBroker, ResourceName: "1"}}
	configs := describeTopicConfigs(t, h, req)
	if len(configs) == 0 {
		t.Fatal("no broker configs")
	}
	for _, c := range configs {
		if !c.ReadOnly || c.Source != kmsg.ConfigSourceDefaultConfig || c.Documentation != nil {
			t.Errorf("broker config %+v", c)
		}
		if len(c.ConfigSynonyms) != 1 || c.ConfigSynonyms[0].Name != c.Name || *c.ConfigSynonyms[0].Value != *c.Value || c.ConfigSynonyms[0].Source != kmsg.ConfigSourceDefaultConfig {
			t.Errorf("broker config %s synonyms %+v", c.Name, c.ConfigSynonyms)
		}
	}
}
