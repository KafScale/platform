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
	"strconv"
	"strings"
	"testing"

	metadatapb "github.com/KafScale/platform/v2/pkg/gen/metadata"
	"github.com/KafScale/platform/v2/pkg/metadata"
	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func createTopicsWireResponse(t *testing.T, h *handler, version int16, req *kmsg.CreateTopicsRequest) *kmsg.CreateTopicsResponse {
	t.Helper()
	req.SetVersion(version)
	payload := kmsg.NewRequestFormatter(kmsg.FormatterClientID("creator")).AppendRequest(nil, req, 123)[4:]
	header, parsed, err := protocol.ParseRequest(payload)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := h.Handle(context.Background(), header, parsed)
	if err != nil {
		t.Fatal(err)
	}
	return decodeKmsgResponse(t, version, wire, kmsg.NewPtrCreateTopicsResponse)
}

func TestCreateTopicsVersionedDefaults(t *testing.T) {
	t.Setenv("KAFSCALE_SEGMENT_BYTES", "8388608")
	for version := int16(0); version <= 7; version++ {
		for _, validateOnly := range []bool{false, true} {
			if version == 0 && validateOnly {
				continue
			}
			for _, tc := range []struct {
				name       string
				partitions int32
				replicas   int16
				want       int32
			}{
				{"explicit", 4, 1, 4}, {"defaults", -1, -1, 3}, {"default_partitions", -1, 1, 3}, {"default_replicas", 2, -1, 2},
			} {
				t.Run(fmt.Sprintf("v%d/%s/validate%t", version, tc.name, validateOnly), func(t *testing.T) {
					store := metadata.NewInMemoryStore(defaultMetadata())
					h := newTestHandler(store)
					t.Cleanup(h.coordinator.Stop)
					h.autoCreateTopics = false
					h.autoCreatePartitions = 3
					req := kmsg.NewPtrCreateTopicsRequest()
					req.ValidateOnly = validateOnly
					req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: "created", NumPartitions: tc.partitions, ReplicationFactor: tc.replicas}}
					resp := createTopicsWireResponse(t, h, version, req)
					if len(resp.Topics) != 1 {
						t.Fatal(resp)
					}
					result := resp.Topics[0]
					expected := int16(0)
					if version < 4 {
						if tc.partitions == -1 {
							expected = kerr.InvalidPartitions.Code
						} else if tc.replicas == -1 {
							expected = kerr.InvalidReplicationFactor.Code
						}
					}
					if result.ErrorCode != expected {
						t.Fatalf("response: %+v, want %d", result, expected)
					}
					exists := topicExists(t, context.Background(), store, "created")
					if exists != (expected == 0 && !validateOnly) {
						t.Fatalf("created=%t validate=%t error=%d", exists, validateOnly, result.ErrorCode)
					}
					if expected != 0 {
						if result.NumPartitions != -1 || result.ReplicationFactor != -1 || len(result.Configs) != 0 || result.TopicID != [16]byte{} {
							t.Fatal(result)
						}
						return
					}
					if version >= 5 {
						if result.NumPartitions != tc.want || result.ReplicationFactor != 1 || result.ConfigErrorCode != 0 {
							t.Fatal(result)
						}
						expectedConfigs := map[string]string{
							"cleanup.policy": "delete", "compression.type": "producer", "message.timestamp.type": "CreateTime", "min.insync.replicas": "1",
							"retention.ms": "-1", "retention.bytes": "-1", "segment.bytes": strconv.FormatInt(int64(h.segmentBytes), 10),
						}
						readOnly := map[string]bool{"cleanup.policy": true, "compression.type": true, "message.timestamp.type": true, "min.insync.replicas": true}
						if len(result.Configs) != len(expectedConfigs) {
							t.Fatal(result.Configs)
						}
						for _, cfg := range result.Configs {
							if cfg.Value == nil || *cfg.Value != expectedConfigs[cfg.Name] || cfg.Source != int8(kmsg.ConfigSourceDefaultConfig) || cfg.ReadOnly != readOnly[cfg.Name] || cfg.IsSensitive {
								t.Fatal(cfg)
							}
						}
					} else if result.NumPartitions != -1 || result.ReplicationFactor != -1 || len(result.Configs) != 0 {
						t.Fatal(result)
					}
					if version == 7 && !validateOnly {
						meta, err := store.Metadata(context.Background(), []string{"created"})
						if err != nil || len(meta.Topics) != 1 || result.TopicID == [16]byte{} || result.TopicID != meta.Topics[0].TopicID {
							t.Fatalf("topic ID: %+v %v", result, err)
						}
					} else if result.TopicID != [16]byte{} {
						t.Fatal(result)
					}
					if exists {
						meta, err := store.Metadata(context.Background(), []string{"created"})
						if err != nil || len(meta.Topics[0].Partitions) != int(tc.want) {
							t.Fatalf("resolved topology: %+v %v", meta, err)
						}
					}
					if req.Topics[0].NumPartitions != tc.partitions || req.Topics[0].ReplicationFactor != tc.replicas {
						t.Fatal("request was mutated")
					}
				})
			}
		}
	}
}

func TestCreateTopicsInvalidParameters(t *testing.T) {
	for _, version := range []int16{0, 4, 5, 7} {
		for _, validateOnly := range []bool{false, true} {
			if version == 0 && validateOnly {
				continue
			}
			for _, tc := range []struct {
				name       string
				partitions int32
				replicas   int16
				assignment bool
				config     bool
				code       int16
			}{
				{name: "zero_partitions", partitions: 0, replicas: 1, code: kerr.InvalidPartitions.Code},
				{name: "negative_partitions", partitions: -2, replicas: 1, code: kerr.InvalidPartitions.Code},
				{name: "zero_replicas", partitions: 1, replicas: 0, code: kerr.InvalidReplicationFactor.Code},
				{name: "excessive_replicas", partitions: 1, replicas: 2, code: kerr.InvalidReplicationFactor.Code},
				{name: "negative_replicas", partitions: 1, replicas: -2, code: kerr.InvalidReplicationFactor.Code},
				{name: "manual_assignment", partitions: -1, replicas: -1, assignment: true, code: kerr.InvalidReplicaAssignment.Code},
				{name: "config_override", partitions: 1, replicas: 1, config: true, code: kerr.InvalidConfig.Code},
			} {
				t.Run(fmt.Sprintf("v%d/%s/validate%t", version, tc.name, validateOnly), func(t *testing.T) {
					store := metadata.NewInMemoryStore(defaultMetadata())
					h := newTestHandler(store)
					t.Cleanup(h.coordinator.Stop)
					req := kmsg.NewPtrCreateTopicsRequest()
					req.ValidateOnly = validateOnly
					topic := kmsg.CreateTopicsRequestTopic{Topic: "rejected", NumPartitions: tc.partitions, ReplicationFactor: tc.replicas}
					if tc.assignment {
						topic.ReplicaAssignment = []kmsg.CreateTopicsRequestTopicReplicaAssignment{{Partition: 0, Replicas: []int32{0}}}
					}
					if tc.config {
						topic.Configs = []kmsg.CreateTopicsRequestTopicConfig{{Name: "unsupported.config", Value: kmsg.StringPtr("1000")}}
					}
					req.Topics = []kmsg.CreateTopicsRequestTopic{topic}
					result := createTopicsWireResponse(t, h, version, req).Topics[0]
					if result.ErrorCode != tc.code || topicExists(t, context.Background(), store, "rejected") {
						t.Fatal(result)
					}
				})
			}
		}
	}
}

func TestCreateTopicsFallbackAndMixedResources(t *testing.T) {
	for _, partitions := range []int32{0, -3, 6} {
		t.Run(fmt.Sprint(partitions), func(t *testing.T) {
			store := metadata.NewInMemoryStore(defaultMetadata())
			h := newTestHandler(store)
			t.Cleanup(h.coordinator.Stop)
			h.autoCreatePartitions = partitions
			req := kmsg.NewPtrCreateTopicsRequest()
			req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: "defaulted", NumPartitions: -1, ReplicationFactor: -1}, {Topic: "explicit", NumPartitions: 2, ReplicationFactor: 1}, {Topic: "invalid", NumPartitions: 0, ReplicationFactor: 1}}
			resp := createTopicsWireResponse(t, h, 7, req)
			if len(resp.Topics) != 3 || resp.Topics[0].ErrorCode != 0 || resp.Topics[0].NumPartitions != max(partitions, 1) || resp.Topics[1].ErrorCode != 0 || resp.Topics[1].NumPartitions != 2 || resp.Topics[2].ErrorCode != kerr.InvalidPartitions.Code {
				t.Fatal(resp)
			}
		})
	}
}

type createConfigReadFailureStore struct {
	metadata.Store
	reads int
}

func (s *createConfigReadFailureStore) FetchTopicConfig(context.Context, string) (*metadatapb.TopicConfig, error) {
	s.reads++
	return nil, errors.New("config unavailable")
}

func TestCreateTopicsReportsWrittenConfigs(t *testing.T) {
	for _, dry := range []bool{false, true} {
		t.Run(fmt.Sprint(dry), func(t *testing.T) {
			store := &createConfigReadFailureStore{Store: metadata.NewInMemoryStore(defaultMetadata())}
			h := newTestHandler(store)
			t.Cleanup(h.coordinator.Stop)
			req := kmsg.NewPtrCreateTopicsRequest()
			req.ValidateOnly = dry
			req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: "created", NumPartitions: -1, ReplicationFactor: -1}}
			result := createTopicsWireResponse(t, h, 7, req).Topics[0]
			if result.ErrorCode != 0 || result.ConfigErrorCode != 0 || result.NumPartitions != 1 || result.ReplicationFactor != 1 || len(result.Configs) != 7 || store.reads != 0 {
				t.Fatal(result, store.reads)
			}
		})
	}
}

func TestCreateTopicsConfigAuthorization(t *testing.T) {
	t.Setenv("KAFSCALE_ACL_ENABLED", "true")
	t.Setenv("KAFSCALE_ACL_JSON", `{"default_policy":"deny","principals":[{"name":"creator","allow":[{"action":"admin","resource":"cluster","name":"*"}]}]}`)
	store := metadata.NewInMemoryStore(defaultMetadata())
	h := newTestHandler(store)
	t.Cleanup(h.coordinator.Stop)
	req := kmsg.NewPtrCreateTopicsRequest()
	req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: "created", NumPartitions: -1, ReplicationFactor: -1}}
	result := createTopicsWireResponse(t, h, 7, req).Topics[0]
	if result.ErrorCode != 0 || result.ConfigErrorCode != protocol.TOPIC_AUTHORIZATION_FAILED || len(result.Configs) != 0 || !topicExists(t, context.Background(), store, "created") {
		t.Fatal(result)
	}
}

func TestCreateTopicsMaxVersion(t *testing.T) {
	found := false
	for _, entry := range generateApiVersions() {
		if entry.ApiKey == protocol.APIKeyCreateTopics {
			found = true
			if entry.MinVersion != 0 || entry.MaxVersion != 7 {
				t.Fatal(entry)
			}
		}
	}
	if !found {
		t.Fatal("CreateTopics is not advertised")
	}
	h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
	t.Cleanup(h.coordinator.Stop)
	for _, version := range []int16{-1, 8} {
		if _, err := h.handleCreateTopics(context.Background(), &protocol.RequestHeader{APIVersion: version}, kmsg.NewPtrCreateTopicsRequest()); err == nil {
			t.Fatalf("accepted version %d", version)
		}
	}
}

type createTopicWriteFailureStore struct {
	metadata.Store
	err error
}

func (s *createTopicWriteFailureStore) CreateTopic(context.Context, metadata.TopicSpec) (*protocol.MetadataTopic, error) {
	return nil, s.err
}

func TestCreateTopicsDeadlineErrors(t *testing.T) {
	for _, failure := range []error{context.Canceled, context.DeadlineExceeded} {
		t.Run(failure.Error(), func(t *testing.T) {
			base := metadata.NewInMemoryStore(defaultMetadata())
			store := &createTopicWriteFailureStore{Store: base, err: fmt.Errorf("create: %w", failure)}
			h := newTestHandler(store)
			t.Cleanup(h.coordinator.Stop)
			req := kmsg.NewPtrCreateTopicsRequest()
			req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: "failed", NumPartitions: -1, ReplicationFactor: -1}}
			result := createTopicsWireResponse(t, h, 7, req).Topics[0]
			if result.ErrorCode != protocol.REQUEST_TIMED_OUT || result.NumPartitions != -1 || result.ReplicationFactor != -1 || result.TopicID != [16]byte{} || topicExists(t, context.Background(), base, "failed") {
				t.Fatal(result)
			}
		})
	}
}

func TestCreateTopicsPolicyErrorsV7(t *testing.T) {
	for _, unavailable := range []bool{false, true} {
		t.Run(fmt.Sprint(unavailable), func(t *testing.T) {
			base := metadata.NewInMemoryStore(defaultMetadata())
			var store metadata.Store = base
			if unavailable {
				store = unavailableMetadataStore{Store: base}
			}
			h := newTestHandler(store)
			t.Cleanup(h.coordinator.Stop)
			h.allowAdminAPIs = unavailable
			req := kmsg.NewPtrCreateTopicsRequest()
			req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: "denied", NumPartitions: -1, ReplicationFactor: -1}}
			result := createTopicsWireResponse(t, h, 7, req).Topics[0]
			code := int16(protocol.TOPIC_AUTHORIZATION_FAILED)
			if unavailable {
				code = protocol.REQUEST_TIMED_OUT
			}
			if result.ErrorCode != code || result.NumPartitions != -1 || result.ReplicationFactor != -1 || len(result.Configs) != 0 || topicExists(t, context.Background(), base, "denied") {
				t.Fatal(result)
			}
		})
	}
}

func TestCreateTopicsConfigOverrides(t *testing.T) {
	for version := int16(0); version <= 7; version++ {
		for _, dry := range []bool{false, true} {
			if version == 0 && dry {
				continue
			}
			store := metadata.NewInMemoryStore(defaultMetadata())
			h := newTestHandler(store)
			t.Cleanup(h.coordinator.Stop)
			req := kmsg.NewPtrCreateTopicsRequest()
			req.ValidateOnly = dry
			req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: "configured", NumPartitions: 2, ReplicationFactor: 1, Configs: []kmsg.CreateTopicsRequestTopicConfig{
				{Name: "retention.ms", Value: kmsg.StringPtr("60000")}, {Name: "retention.bytes", Value: kmsg.StringPtr("10000")}, {Name: "segment.bytes", Value: kmsg.StringPtr("1024")},
			}}}
			result := createTopicsWireResponse(t, h, version, req).Topics[0]
			if result.ErrorCode != 0 || result.ConfigErrorCode != 0 {
				t.Fatalf("v%d dry=%t: %+v", version, dry, result)
			}
			if dry {
				if topicExists(t, context.Background(), store, "configured") {
					t.Fatal("dry run created topic")
				}
			} else {
				cfg, err := store.FetchTopicConfig(context.Background(), "configured")
				if err != nil || cfg.RetentionMs != 60000 || cfg.RetentionBytes != 10000 || cfg.SegmentBytes != 1024 || cfg.Partitions != 2 || cfg.ReplicationFactor != 1 {
					t.Fatalf("config: %+v %v", cfg, err)
				}
			}
			if version >= 5 {
				want := map[string]string{
					"cleanup.policy": "delete", "compression.type": "producer", "message.timestamp.type": "CreateTime", "min.insync.replicas": "1",
					"retention.ms": "60000", "retention.bytes": "10000", "segment.bytes": "1024",
				}
				for _, cfg := range result.Configs {
					stored := cfg.Name == "retention.ms" || cfg.Name == "retention.bytes" || cfg.Name == "segment.bytes"
					source := int8(kmsg.ConfigSourceDefaultConfig)
					if stored {
						source = int8(kmsg.ConfigSourceDynamicTopicConfig)
					}
					if cfg.Value == nil || *cfg.Value != want[cfg.Name] || cfg.Source != source || cfg.ReadOnly == stored {
						t.Fatalf("resolved config: %+v", cfg)
					}
				}
				if len(result.Configs) != len(want) {
					t.Fatal(result)
				}
			}
		}
	}
}

func TestCreateTopicsInvalidConfigsDoNotCreate(t *testing.T) {
	for _, configs := range [][]kmsg.CreateTopicsRequestTopicConfig{
		{{Name: "cleanup.policy", Value: kmsg.StringPtr("compact")}},
		{{Name: "retention.ms", Value: kmsg.StringPtr("-2")}},
		{{Name: "retention.bytes", Value: kmsg.StringPtr("oops")}},
		{{Name: "segment.bytes", Value: kmsg.StringPtr("0")}},
		{{Name: "segment.bytes", Value: kmsg.StringPtr("13")}},
		{{Name: "segment.bytes", Value: kmsg.StringPtr("2147483648")}},
		{{Name: "retention.ms"}},
		{{Name: "retention.ms", Value: kmsg.StringPtr("1")}, {Name: "retention.ms", Value: kmsg.StringPtr("2")}},
	} {
		for _, dry := range []bool{false, true} {
			store := metadata.NewInMemoryStore(defaultMetadata())
			h := newTestHandler(store)
			t.Cleanup(h.coordinator.Stop)
			req := kmsg.NewPtrCreateTopicsRequest()
			req.ValidateOnly = dry
			req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: "invalid-config", NumPartitions: 1, ReplicationFactor: 1, Configs: configs}}
			result := createTopicsWireResponse(t, h, 7, req).Topics[0]
			if result.ErrorCode != kerr.InvalidConfig.Code || topicExists(t, context.Background(), store, "invalid-config") {
				t.Fatal(result)
			}
		}
	}
}

func TestCreateTopicsDuplicateNames(t *testing.T) {
	for _, dry := range []bool{false, true} {
		store := metadata.NewInMemoryStore(defaultMetadata())
		h := newTestHandler(store)
		t.Cleanup(h.coordinator.Stop)
		req := kmsg.NewPtrCreateTopicsRequest()
		req.ValidateOnly = dry
		req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: "duplicate", NumPartitions: 1, ReplicationFactor: 1}, {Topic: "unique", NumPartitions: 1, ReplicationFactor: 1}, {Topic: "duplicate", NumPartitions: 2, ReplicationFactor: 1}}
		resp := createTopicsWireResponse(t, h, 7, req)
		if resp.Topics[0].ErrorCode != protocol.INVALID_REQUEST || resp.Topics[2].ErrorCode != protocol.INVALID_REQUEST || resp.Topics[1].ErrorCode != 0 || topicExists(t, context.Background(), store, "duplicate") {
			t.Fatal(resp)
		}
	}
}

type deadlineCreateStore struct{ metadata.Store }

func (s deadlineCreateStore) CreateTopic(ctx context.Context, _ metadata.TopicSpec) (*protocol.MetadataTopic, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestCreateTopicsRequestTimeout(t *testing.T) {
	for _, timeout := range []int32{-1, 0} {
		store := metadata.NewInMemoryStore(defaultMetadata())
		h := newTestHandler(store)
		t.Cleanup(h.coordinator.Stop)
		req := kmsg.NewPtrCreateTopicsRequest()
		req.TimeoutMillis = timeout
		req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: "immediate", NumPartitions: 1, ReplicationFactor: 1}}
		result := createTopicsWireResponse(t, h, 7, req).Topics[0]
		if result.ErrorCode != 0 || !topicExists(t, context.Background(), store, "immediate") {
			t.Fatalf("timeout %d: %+v", timeout, result)
		}
	}
	store := metadata.NewInMemoryStore(defaultMetadata())
	h := newTestHandler(deadlineCreateStore{store})
	t.Cleanup(h.coordinator.Stop)
	req := kmsg.NewPtrCreateTopicsRequest()
	req.TimeoutMillis = 1
	req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: "timeout", NumPartitions: 1, ReplicationFactor: 1}}
	result := createTopicsWireResponse(t, h, 7, req).Topics[0]
	if result.ErrorCode != protocol.REQUEST_TIMED_OUT || topicExists(t, context.Background(), store, "timeout") {
		t.Fatal(result)
	}
}

func TestCreateTopicsReplicationFactorUpToBrokers(t *testing.T) {
	state := defaultMetadata()
	state.Brokers = append(state.Brokers, protocol.MetadataBroker{NodeID: 2}, protocol.MetadataBroker{NodeID: 3})
	brokers := len(state.Brokers)
	for _, dry := range []bool{false, true} {
		store := metadata.NewInMemoryStore(state)
		h := newTestHandler(store)
		t.Cleanup(h.coordinator.Stop)
		req := kmsg.NewPtrCreateTopicsRequest()
		req.ValidateOnly = dry
		req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: "replicated", NumPartitions: 1, ReplicationFactor: int16(brokers)}, {Topic: "too-many", NumPartitions: 1, ReplicationFactor: int16(brokers + 1)}}
		resp := createTopicsWireResponse(t, h, 7, req)
		accepted, rejected := resp.Topics[0], resp.Topics[1]
		if accepted.ErrorCode != 0 || accepted.ReplicationFactor != 1 || topicExists(t, context.Background(), store, "replicated") == dry {
			t.Fatal(accepted)
		}
		if rejected.ErrorCode != kerr.InvalidReplicationFactor.Code || rejected.ErrorMessage == nil || !strings.Contains(*rejected.ErrorMessage, fmt.Sprintf("%d available brokers", brokers)) || topicExists(t, context.Background(), store, "too-many") {
			t.Fatal(rejected)
		}
		if !dry {
			cfg, err := store.FetchTopicConfig(context.Background(), "replicated")
			if err != nil || cfg.ReplicationFactor != 1 {
				t.Fatal(cfg, err)
			}
		}
	}
}

func TestCreateTopicsWithoutBrokersMatchesValidateOnly(t *testing.T) {
	var results []kmsg.CreateTopicsResponseTopic
	for _, dry := range []bool{false, true} {
		state := defaultMetadata()
		state.Brokers = nil
		h := newTestHandler(metadata.NewInMemoryStore(state))
		t.Cleanup(h.coordinator.Stop)
		req := kmsg.NewPtrCreateTopicsRequest()
		req.ValidateOnly = dry
		req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: "orphan", NumPartitions: 1, ReplicationFactor: 1}}
		results = append(results, createTopicsWireResponse(t, h, 7, req).Topics[0])
	}
	create, validate := results[0], results[1]
	if create.ErrorCode != kerr.InvalidReplicationFactor.Code || create.ErrorCode != validate.ErrorCode || create.ErrorMessage == nil || validate.ErrorMessage == nil || *create.ErrorMessage != *validate.ErrorMessage {
		t.Fatal(create, validate)
	}
}

func TestCreateTopicsSegmentBytesBounds(t *testing.T) {
	for _, value := range []string{"14", "2147483647"} {
		store := metadata.NewInMemoryStore(defaultMetadata())
		h := newTestHandler(store)
		t.Cleanup(h.coordinator.Stop)
		req := kmsg.NewPtrCreateTopicsRequest()
		req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: "segments", NumPartitions: 1, ReplicationFactor: 1, Configs: []kmsg.CreateTopicsRequestTopicConfig{{Name: "segment.bytes", Value: kmsg.StringPtr(value)}}}}
		result := createTopicsWireResponse(t, h, 7, req).Topics[0]
		cfg, err := store.FetchTopicConfig(context.Background(), "segments")
		if result.ErrorCode != 0 || err != nil || strconv.FormatInt(cfg.SegmentBytes, 10) != value {
			t.Fatal(value, result, cfg, err)
		}
	}
}

func createTopicConfigs(pairs ...string) []kmsg.CreateTopicsRequestTopicConfig {
	configs := make([]kmsg.CreateTopicsRequestTopicConfig, 0, len(pairs)/2)
	for i := 0; i < len(pairs); i += 2 {
		configs = append(configs, kmsg.CreateTopicsRequestTopicConfig{Name: pairs[i], Value: kmsg.StringPtr(pairs[i+1])})
	}
	return configs
}

func TestCreateTopicsAcceptsStreamsRepartitionConfigs(t *testing.T) {
	for _, configs := range [][]kmsg.CreateTopicsRequestTopicConfig{
		createTopicConfigs("cleanup.policy", "delete", "segment.bytes", "52428800", "retention.ms", "-1", "message.timestamp.type", "CreateTime"),
		createTopicConfigs("cleanup.policy", "delete", "message.timestamp.type", "CreateTime", "min.insync.replicas", "2"),
		createTopicConfigs("compression.type", " producer "),
	} {
		for _, dry := range []bool{false, true} {
			store := metadata.NewInMemoryStore(defaultMetadata())
			h := newTestHandler(store)
			t.Cleanup(h.coordinator.Stop)
			req := kmsg.NewPtrCreateTopicsRequest()
			req.ValidateOnly = dry
			req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: "app-repartition", NumPartitions: 3, ReplicationFactor: -1, Configs: configs}}
			result := createTopicsWireResponse(t, h, 7, req).Topics[0]
			if result.ErrorCode != 0 || topicExists(t, context.Background(), store, "app-repartition") == dry {
				t.Fatal(configs, dry, result)
			}
			reported := make(map[string]string)
			for _, config := range result.Configs {
				reported[config.Name] = *config.Value
			}
			if len(reported) != 7 || reported["cleanup.policy"] != "delete" || reported["compression.type"] != "producer" || reported["min.insync.replicas"] != "1" {
				t.Fatal(reported)
			}
		}
	}
}

func TestCreateTopicsRejectsUnsupportedCompatibilityConfigs(t *testing.T) {
	for _, tc := range []struct {
		name, value, message string
	}{
		{"cleanup.policy", "compact", "cleanup.policy=compact is not supported; KafScale has no log compaction"},
		{"cleanup.policy", "compact,delete", "cleanup.policy=compact is not supported; KafScale has no log compaction"},
		{"cleanup.policy", "delete, compact", "cleanup.policy=compact is not supported; KafScale has no log compaction"},
		{"cleanup.policy", "remove", "only delete is accepted"},
		{"message.timestamp.type", "LogAppendTime", "KafScale stores CreateTime"},
		{"min.insync.replicas", "0", "at least 1"},
		{"min.insync.replicas", "two", "at least 1"},
		{"compression.type", "gzip", "only producer is accepted"},
		{"compression.type", "", "only producer is accepted"},
		{"compression.type", "PRODUCER", "only producer is accepted"},
	} {
		for _, dry := range []bool{false, true} {
			store := metadata.NewInMemoryStore(defaultMetadata())
			h := newTestHandler(store)
			t.Cleanup(h.coordinator.Stop)
			req := kmsg.NewPtrCreateTopicsRequest()
			req.ValidateOnly = dry
			req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: "connect-configs", NumPartitions: 1, ReplicationFactor: 1, Configs: createTopicConfigs(tc.name, tc.value)}}
			result := createTopicsWireResponse(t, h, 7, req).Topics[0]
			if result.ErrorCode != kerr.InvalidConfig.Code || result.ErrorMessage == nil || !strings.Contains(*result.ErrorMessage, tc.message) || topicExists(t, context.Background(), store, "connect-configs") {
				t.Fatal(tc, result)
			}
		}
	}
}

func TestAlterConfigsSegmentBytesBounds(t *testing.T) {
	for _, tc := range []struct {
		value string
		code  int16
	}{
		{"13", protocol.INVALID_CONFIG}, {"14", protocol.NONE}, {"2147483647", protocol.NONE}, {"2147483648", protocol.INVALID_CONFIG},
	} {
		store := metadata.NewInMemoryStore(defaultMetadata())
		h := newTestHandler(store)
		t.Cleanup(h.coordinator.Stop)
		if _, err := store.CreateTopic(context.Background(), metadata.TopicSpec{Name: "segments", NumPartitions: 1, ReplicationFactor: 1}); err != nil {
			t.Fatal(err)
		}
		req := kmsg.NewPtrAlterConfigsRequest()
		req.Resources = []kmsg.AlterConfigsRequestResource{{ResourceType: kmsg.ConfigResourceTypeTopic, ResourceName: "segments", Configs: []kmsg.AlterConfigsRequestResourceConfig{{Name: "segment.bytes", Value: kmsg.StringPtr(tc.value)}}}}
		payload, err := h.Handle(context.Background(), &protocol.RequestHeader{APIKey: protocol.APIKeyAlterConfigs, APIVersion: 1}, req)
		if err != nil {
			t.Fatal(err)
		}
		resp := decodeKmsgResponse(t, 1, payload, kmsg.NewPtrAlterConfigsResponse)
		cfg, err := store.FetchTopicConfig(context.Background(), "segments")
		if err != nil || len(resp.Resources) != 1 || resp.Resources[0].ErrorCode != tc.code {
			t.Fatal(tc.value, resp, err)
		}
		if stored := strconv.FormatInt(cfg.SegmentBytes, 10) == tc.value; stored != (tc.code == protocol.NONE) {
			t.Fatal(tc.value, cfg.SegmentBytes)
		}
	}
}
