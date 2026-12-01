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
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/internal/testutil"
	metadatapb "github.com/KafScale/platform/v2/pkg/gen/metadata"
	"github.com/KafScale/platform/v2/pkg/metadata"
	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/protobuf/proto"
)

type countingConfigStore struct {
	*metadata.InMemoryStore
	updates   int
	updateErr error
}

func (s *countingConfigStore) ChangeTopicConfig(ctx context.Context, topic string, change func(*metadatapb.TopicConfig) error) error {
	if s.updateErr != nil {
		return s.updateErr
	}
	before, _ := s.FetchTopicConfig(ctx, topic)
	if err := s.InMemoryStore.ChangeTopicConfig(ctx, topic, change); err != nil {
		return err
	}
	if after, _ := s.FetchTopicConfig(ctx, topic); !proto.Equal(before, after) {
		s.updates++
	}
	return nil
}

type alterOp struct {
	name  string
	op    kmsg.IncrementalAlterConfigOp
	value *string
}

func set(name, value string) alterOp { return alterOp{name, kmsg.IncrementalAlterConfigOpSet, &value} }
func del(name string) alterOp        { return alterOp{name, kmsg.IncrementalAlterConfigOpDelete, nil} }
func appendOp(name, value string) alterOp {
	return alterOp{name, kmsg.IncrementalAlterConfigOpAppend, &value}
}
func subtract(name, value string) alterOp {
	return alterOp{name, kmsg.IncrementalAlterConfigOpSubtract, &value}
}

func alterResource(kind kmsg.ConfigResourceType, name string, ops ...alterOp) kmsg.IncrementalAlterConfigsRequestResource {
	resource := kmsg.NewIncrementalAlterConfigsRequestResource()
	resource.ResourceType, resource.ResourceName = kind, name
	for _, op := range ops {
		resource.Configs = append(resource.Configs, kmsg.IncrementalAlterConfigsRequestResourceConfig{Name: op.name, Op: op.op, Value: op.value})
	}
	return resource
}

func topicResource(ops ...alterOp) kmsg.IncrementalAlterConfigsRequestResource {
	return alterResource(kmsg.ConfigResourceTypeTopic, "orders", ops...)
}

func newAlterHandler(t *testing.T) (*handler, *countingConfigStore) {
	t.Helper()
	store := &countingConfigStore{InMemoryStore: metadata.NewInMemoryStore(defaultMetadata())}
	h := newTestHandler(store)
	t.Cleanup(h.coordinator.Stop)
	return h, store
}

func incrementalAlter(t *testing.T, h *handler, version int16, validateOnly bool, clientID *string, resources ...kmsg.IncrementalAlterConfigsRequestResource) []kmsg.IncrementalAlterConfigsResponseResource {
	t.Helper()
	req := kmsg.NewPtrIncrementalAlterConfigsRequest()
	req.Version, req.ValidateOnly, req.Resources = version, validateOnly, resources
	payload, err := h.Handle(context.Background(), &protocol.RequestHeader{APIKey: protocol.APIKeyIncrementalAlterConfigs, APIVersion: version, ClientID: clientID}, req)
	if err != nil {
		t.Fatal(err)
	}
	resp := decodeKmsgResponse(t, version, payload, kmsg.NewPtrIncrementalAlterConfigsResponse)
	if len(resp.Resources) != len(resources) {
		t.Fatalf("got %d results for %d resources", len(resp.Resources), len(resources))
	}
	for i, result := range resp.Resources {
		if result.ResourceType != resources[i].ResourceType || result.ResourceName != resources[i].ResourceName {
			t.Fatalf("result %d is for %d/%q", i, result.ResourceType, result.ResourceName)
		}
	}
	return resp.Resources
}

func describedTopic(t *testing.T, h *handler) map[string]kmsg.DescribeConfigsResponseResourceConfig {
	t.Helper()
	req := kmsg.NewPtrDescribeConfigsRequest()
	req.Version = 4
	req.Resources = []kmsg.DescribeConfigsRequestResource{{ResourceType: kmsg.ConfigResourceTypeTopic, ResourceName: "orders"}}
	payload, err := h.Handle(context.Background(), &protocol.RequestHeader{APIKey: protocol.APIKeyDescribeConfigs, APIVersion: 4}, req)
	if err != nil {
		t.Fatal(err)
	}
	resp := decodeKmsgResponse(t, 4, payload, kmsg.NewPtrDescribeConfigsResponse)
	if len(resp.Resources) != 1 || resp.Resources[0].ErrorCode != protocol.NONE {
		t.Fatalf("describe: %+v", resp)
	}
	configs := make(map[string]kmsg.DescribeConfigsResponseResourceConfig)
	for _, config := range resp.Resources[0].Configs {
		configs[config.Name] = config
	}
	return configs
}

func describedValue(t *testing.T, h *handler, name string) (string, kmsg.ConfigSource) {
	t.Helper()
	config, ok := describedTopic(t, h)[name]
	if !ok || config.Value == nil {
		t.Fatalf("%s missing from DescribeConfigs", name)
	}
	return *config.Value, config.Source
}

func TestIncrementalAlterConfigsTopicOperations(t *testing.T) {
	defaultSegment := describedTopic(t, newTestHandler(metadata.NewInMemoryStore(defaultMetadata())))["segment.bytes"].Value
	for _, tc := range []struct {
		name    string
		before  []alterOp
		ops     []alterOp
		code    int16
		message string
		key     string
		want    string
		source  kmsg.ConfigSource
	}{
		{name: "set_retention_ms", ops: []alterOp{set("retention.ms", "60000")}, key: "retention.ms", want: "60000", source: kmsg.ConfigSourceDynamicTopicConfig},
		{name: "set_retention_bytes_trimmed", ops: []alterOp{set("retention.bytes", " 1048576 ")}, key: "retention.bytes", want: "1048576", source: kmsg.ConfigSourceDynamicTopicConfig},
		{name: "set_retention_infinite", before: []alterOp{set("retention.ms", "60000")}, ops: []alterOp{set("retention.ms", "-1")}, key: "retention.ms", want: "-1", source: kmsg.ConfigSourceDefaultConfig},
		{name: "set_segment_min", ops: []alterOp{set("segment.bytes", "14")}, key: "segment.bytes", want: "14", source: kmsg.ConfigSourceDynamicTopicConfig},
		{name: "set_segment_max", ops: []alterOp{set("segment.bytes", "2147483647")}, key: "segment.bytes", want: "2147483647", source: kmsg.ConfigSourceDynamicTopicConfig},
		{name: "delete_retention_ms", before: []alterOp{set("retention.ms", "60000")}, ops: []alterOp{del("retention.ms")}, key: "retention.ms", want: "-1", source: kmsg.ConfigSourceDefaultConfig},
		{name: "delete_retention_bytes", before: []alterOp{set("retention.bytes", "100")}, ops: []alterOp{del("retention.bytes")}, key: "retention.bytes", want: "-1", source: kmsg.ConfigSourceDefaultConfig},
		{name: "delete_segment_bytes", before: []alterOp{set("segment.bytes", "1024")}, ops: []alterOp{del("segment.bytes")}, key: "segment.bytes", want: *defaultSegment, source: kmsg.ConfigSourceDefaultConfig},
		{name: "delete_unset_key", ops: []alterOp{del("retention.ms")}, key: "retention.ms", want: "-1", source: kmsg.ConfigSourceDefaultConfig},
		{name: "set_and_delete_together", before: []alterOp{set("segment.bytes", "1024")}, ops: []alterOp{set("retention.ms", "5000"), del("segment.bytes")}, key: "segment.bytes", want: *defaultSegment, source: kmsg.ConfigSourceDefaultConfig},
		{name: "segment_below_min", ops: []alterOp{set("segment.bytes", "13")}, code: protocol.INVALID_CONFIG, message: `invalid value for topic config "segment.bytes"`, key: "segment.bytes", want: *defaultSegment, source: kmsg.ConfigSourceDefaultConfig},
		{name: "segment_above_max", ops: []alterOp{set("segment.bytes", "2147483648")}, code: protocol.INVALID_CONFIG, key: "segment.bytes", want: *defaultSegment, source: kmsg.ConfigSourceDefaultConfig},
		{name: "retention_below_minus_one", ops: []alterOp{set("retention.ms", "-2")}, code: protocol.INVALID_CONFIG, key: "retention.ms", want: "-1", source: kmsg.ConfigSourceDefaultConfig},
		{name: "retention_not_a_number", ops: []alterOp{set("retention.bytes", "lots")}, code: protocol.INVALID_CONFIG, key: "retention.bytes", want: "-1", source: kmsg.ConfigSourceDefaultConfig},
		{name: "set_without_value", ops: []alterOp{{"retention.ms", kmsg.IncrementalAlterConfigOpSet, nil}}, code: protocol.INVALID_REQUEST, message: "null value not supported for: retention.ms", key: "retention.ms", want: "-1", source: kmsg.ConfigSourceDefaultConfig},
		{name: "append_scalar", ops: []alterOp{appendOp("retention.ms", "5")}, code: protocol.INVALID_CONFIG, message: "is not a list", key: "retention.ms", want: "-1", source: kmsg.ConfigSourceDefaultConfig},
		{name: "subtract_scalar", ops: []alterOp{subtract("segment.bytes", "5")}, code: protocol.INVALID_CONFIG, message: "is not a list", key: "segment.bytes", want: *defaultSegment, source: kmsg.ConfigSourceDefaultConfig},
		{name: "unknown_key", ops: []alterOp{set("max.message.bytes", "1")}, code: protocol.INVALID_CONFIG, message: `invalid or unsupported topic config "max.message.bytes"`, key: "retention.ms", want: "-1", source: kmsg.ConfigSourceDefaultConfig},
		{name: "unknown_operation", ops: []alterOp{{"retention.ms", 4, kmsg.StringPtr("1")}}, code: protocol.INVALID_REQUEST, message: "unknown config operation 4", key: "retention.ms", want: "-1", source: kmsg.ConfigSourceDefaultConfig},
		{name: "duplicate_key", ops: []alterOp{set("retention.ms", "1"), del("retention.ms")}, code: protocol.INVALID_REQUEST, message: "appears more than once", key: "retention.ms", want: "-1", source: kmsg.ConfigSourceDefaultConfig},
		{name: "one_invalid_entry_rejects_all", ops: []alterOp{set("retention.ms", "60000"), set("cleanup.policy", "compact")}, code: protocol.INVALID_CONFIG, message: "no log compaction", key: "retention.ms", want: "-1", source: kmsg.ConfigSourceDefaultConfig},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, version := range []int16{0, 1} {
				h, _ := newAlterHandler(t)
				if len(tc.before) > 0 {
					if result := incrementalAlter(t, h, version, false, nil, topicResource(tc.before...))[0]; result.ErrorCode != protocol.NONE {
						t.Fatalf("setup: %+v", result)
					}
				}
				result := incrementalAlter(t, h, version, false, nil, topicResource(tc.ops...))[0]
				if result.ErrorCode != tc.code {
					t.Fatalf("v%d error %d, want %d: %+v", version, result.ErrorCode, tc.code, result)
				}
				if tc.code != protocol.NONE && (result.ErrorMessage == nil || !strings.Contains(*result.ErrorMessage, tc.message)) {
					t.Fatalf("v%d message %v, want %q", version, result.ErrorMessage, tc.message)
				}
				if tc.code == protocol.NONE && result.ErrorMessage != nil {
					t.Fatalf("v%d unexpected message %q", version, *result.ErrorMessage)
				}
				value, source := describedValue(t, h, tc.key)
				if value != tc.want || source != tc.source {
					t.Fatalf("v%d %s = %q (source %d), want %q (source %d)", version, tc.key, value, source, tc.want, tc.source)
				}
			}
		})
	}
}

func TestIncrementalAlterConfigsFixedKeys(t *testing.T) {
	for _, tc := range []struct {
		name    string
		op      alterOp
		code    int16
		message string
	}{
		{"set_cleanup_delete", set("cleanup.policy", "delete"), protocol.NONE, ""},
		{"set_cleanup_compact", set("cleanup.policy", "compact"), protocol.INVALID_CONFIG, "no log compaction"},
		{"set_cleanup_compact_delete", set("cleanup.policy", "compact,delete"), protocol.INVALID_CONFIG, "no log compaction"},
		{"set_cleanup_unknown", set("cleanup.policy", "archive"), protocol.INVALID_CONFIG, "only delete is accepted"},
		{"set_cleanup_no_value", alterOp{"cleanup.policy", kmsg.IncrementalAlterConfigOpSet, nil}, protocol.INVALID_REQUEST, "null value not supported for: cleanup.policy"},
		{"delete_cleanup", del("cleanup.policy"), protocol.NONE, ""},
		{"append_cleanup_delete", appendOp("cleanup.policy", "delete"), protocol.NONE, ""},
		{"append_cleanup_compact", appendOp("cleanup.policy", "compact"), protocol.INVALID_CONFIG, "no log compaction"},
		{"append_cleanup_no_value", alterOp{"cleanup.policy", kmsg.IncrementalAlterConfigOpAppend, nil}, protocol.INVALID_REQUEST, "null value not supported for: cleanup.policy"},
		{"subtract_cleanup_compact", subtract("cleanup.policy", "compact"), protocol.NONE, ""},
		{"subtract_cleanup_delete", subtract("cleanup.policy", "delete"), protocol.INVALID_CONFIG, "must keep delete"},
		{"subtract_cleanup_list_with_delete", subtract("cleanup.policy", "compact, delete"), protocol.INVALID_CONFIG, "must keep delete"},
		{"subtract_cleanup_no_value", alterOp{"cleanup.policy", kmsg.IncrementalAlterConfigOpSubtract, nil}, protocol.INVALID_REQUEST, "null value not supported for: cleanup.policy"},
		{"set_timestamp_create", set("message.timestamp.type", "CreateTime"), protocol.NONE, ""},
		{"set_timestamp_log_append", set("message.timestamp.type", "LogAppendTime"), protocol.INVALID_CONFIG, "KafScale stores CreateTime"},
		{"delete_timestamp", del("message.timestamp.type"), protocol.NONE, ""},
		{"append_timestamp", appendOp("message.timestamp.type", "CreateTime"), protocol.INVALID_CONFIG, "is not a list"},
		{"set_compression_producer", set("compression.type", "producer"), protocol.NONE, ""},
		{"set_compression_gzip", set("compression.type", "gzip"), protocol.INVALID_CONFIG, "only producer is accepted"},
		{"subtract_compression", subtract("compression.type", "producer"), protocol.INVALID_CONFIG, "is not a list"},
		{"set_min_insync_two", set("min.insync.replicas", "2"), protocol.NONE, ""},
		{"set_min_insync_zero", set("min.insync.replicas", "0"), protocol.INVALID_CONFIG, "at least 1"},
		{"delete_min_insync", del("min.insync.replicas"), protocol.NONE, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, store := newAlterHandler(t)
			before := describedTopic(t, h)
			result := incrementalAlter(t, h, 1, false, nil, topicResource(tc.op))[0]
			if result.ErrorCode != tc.code {
				t.Fatalf("error %d, want %d: %+v", result.ErrorCode, tc.code, result)
			}
			if tc.code != protocol.NONE && (result.ErrorMessage == nil || !strings.Contains(*result.ErrorMessage, tc.message)) {
				t.Fatalf("message %v, want %q", result.ErrorMessage, tc.message)
			}
			if store.updates != 0 {
				t.Fatalf("fixed keys must not be stored, got %d writes", store.updates)
			}
			after := describedTopic(t, h)
			for name, config := range before {
				if *after[name].Value != *config.Value || after[name].ReadOnly != config.ReadOnly || after[name].Source != config.Source {
					t.Fatalf("%s changed from %+v to %+v", name, config, after[name])
				}
			}
		})
	}
}

func TestIncrementalAlterConfigsValidateOnly(t *testing.T) {
	h, store := newAlterHandler(t)
	results := incrementalAlter(t, h, 1, true, nil, topicResource(set("retention.ms", "60000")), alterResource(kmsg.ConfigResourceTypeTopic, "missing", set("retention.ms", "1")))
	if results[0].ErrorCode != protocol.NONE || results[1].ErrorCode != protocol.UNKNOWN_TOPIC_OR_PARTITION {
		t.Fatalf("validate only: %+v", results)
	}
	if store.updates != 0 {
		t.Fatalf("validate only wrote %d times", store.updates)
	}
	if value, _ := describedValue(t, h, "retention.ms"); value != "-1" {
		t.Fatalf("validate only stored retention.ms=%s", value)
	}
	if result := incrementalAlter(t, h, 1, true, nil, topicResource(set("segment.bytes", "1")))[0]; result.ErrorCode != protocol.INVALID_CONFIG {
		t.Fatalf("validate only must still validate: %+v", result)
	}
}

func TestIncrementalAlterConfigsWritesOnlyChanges(t *testing.T) {
	h, store := newAlterHandler(t)
	if result := incrementalAlter(t, h, 1, false, nil, topicResource(del("retention.ms"), set("cleanup.policy", "delete")))[0]; result.ErrorCode != protocol.NONE || store.updates != 0 {
		t.Fatalf("no-op change: %+v, writes %d", result, store.updates)
	}
	if result := incrementalAlter(t, h, 1, false, nil, topicResource(set("retention.ms", "100")))[0]; result.ErrorCode != protocol.NONE || store.updates != 1 {
		t.Fatalf("change: %+v, writes %d", result, store.updates)
	}
	if result := incrementalAlter(t, h, 1, false, nil, topicResource(set("retention.ms", "100")))[0]; result.ErrorCode != protocol.NONE || store.updates != 1 {
		t.Fatalf("same value again: %+v, writes %d", result, store.updates)
	}
}

func TestIncrementalAlterConfigsStoreErrors(t *testing.T) {
	for _, tc := range []struct {
		err     error
		code    int16
		message string
	}{
		{metadata.ErrUnknownTopic, protocol.UNKNOWN_TOPIC_OR_PARTITION, ""},
		{context.DeadlineExceeded, protocol.REQUEST_TIMED_OUT, ""},
		{errors.New("etcd write failed"), protocol.UNKNOWN_SERVER_ERROR, ""},
		{metadata.ErrTopicGenerationChanged, protocol.REQUEST_TIMED_OUT, "topic was deleted and created again during the change; retry the request"},
		{metadata.ErrTopicConfigConflict, protocol.REQUEST_TIMED_OUT, "topic metadata changed concurrently 5 times; retry the request"},
	} {
		h, store := newAlterHandler(t)
		store.updateErr = tc.err
		results := []kmsg.IncrementalAlterConfigsResponseResource{incrementalAlter(t, h, 1, false, nil, topicResource(set("retention.ms", "100")))[0]}
		legacy := legacyAlter(t, h, "retention.ms", "100")
		results = append(results, kmsg.IncrementalAlterConfigsResponseResource{ErrorCode: legacy.ErrorCode, ErrorMessage: legacy.ErrorMessage})
		for _, result := range results {
			message := ""
			if result.ErrorMessage != nil {
				message = *result.ErrorMessage
			}
			if result.ErrorCode != tc.code || message != tc.message || (tc.message == "" && result.ErrorMessage != nil) {
				t.Fatalf("%v: code %d message %q, want %d %q", tc.err, result.ErrorCode, message, tc.code, tc.message)
			}
		}
	}
}

func TestConfigErrorsNameTheKey(t *testing.T) {
	h, store := newAlterHandler(t)
	legacy := func(kind kmsg.ConfigResourceType, name string, configs ...kmsg.AlterConfigsRequestResourceConfig) kmsg.AlterConfigsResponseResource {
		req := kmsg.NewPtrAlterConfigsRequest()
		req.Resources = []kmsg.AlterConfigsRequestResource{{ResourceType: kind, ResourceName: name, Configs: configs}}
		payload, err := h.Handle(context.Background(), &protocol.RequestHeader{APIKey: protocol.APIKeyAlterConfigs, APIVersion: 1}, req)
		if err != nil {
			t.Fatal(err)
		}
		return decodeKmsgResponse(t, 1, payload, kmsg.NewPtrAlterConfigsResponse).Resources[0]
	}
	entry := func(name string, value *string) kmsg.AlterConfigsRequestResourceConfig {
		return kmsg.AlterConfigsRequestResourceConfig{Name: name, Value: value}
	}
	for _, tc := range []struct {
		name    string
		got     kmsg.AlterConfigsResponseResource
		code    int16
		message string
	}{
		{"legacy_bad_value", legacy(kmsg.ConfigResourceTypeTopic, "orders", entry("retention.ms", kmsg.StringPtr("abc"))), protocol.INVALID_CONFIG, `invalid value for topic config "retention.ms"`},
		{"legacy_fixed_key", legacy(kmsg.ConfigResourceTypeTopic, "orders", entry("cleanup.policy", kmsg.StringPtr("delete"))), protocol.INVALID_CONFIG, `invalid or unsupported topic config "cleanup.policy"`},
		{"legacy_unknown_key", legacy(kmsg.ConfigResourceTypeTopic, "orders", entry("max.message.bytes", kmsg.StringPtr("1"))), protocol.INVALID_CONFIG, `invalid or unsupported topic config "max.message.bytes"`},
		{"legacy_unknown_topic", legacy(kmsg.ConfigResourceTypeTopic, "missing", entry("retention.ms", kmsg.StringPtr("1"))), protocol.UNKNOWN_TOPIC_OR_PARTITION, ""},
		{"legacy_null_values", legacy(kmsg.ConfigResourceTypeTopic, "orders", entry("retention.ms", nil), entry("segment.bytes", nil)), protocol.INVALID_REQUEST, "null value not supported for: retention.ms, segment.bytes"},
		{"legacy_null_broker", legacy(kmsg.ConfigResourceTypeBroker, "0", entry("kafscale.s3.bucket", nil)), protocol.INVALID_REQUEST, "null value not supported for: kafscale.s3.bucket"},
	} {
		message := ""
		if tc.got.ErrorMessage != nil {
			message = *tc.got.ErrorMessage
		}
		if tc.got.ErrorCode != tc.code || message != tc.message || (tc.message == "" && tc.got.ErrorMessage != nil) {
			t.Fatalf("%s: code %d message %q, want %d %q", tc.name, tc.got.ErrorCode, message, tc.code, tc.message)
		}
	}
	for _, tc := range []struct {
		name     string
		resource kmsg.IncrementalAlterConfigsRequestResource
		code     int16
		message  string
	}{
		{"incremental_bad_value", topicResource(set("segment.bytes", "13")), protocol.INVALID_CONFIG, `invalid value for topic config "segment.bytes"`},
		{"incremental_unknown_topic", alterResource(kmsg.ConfigResourceTypeTopic, "missing", set("retention.ms", "1")), protocol.UNKNOWN_TOPIC_OR_PARTITION, ""},
		{"incremental_null_values", topicResource(alterOp{"retention.ms", kmsg.IncrementalAlterConfigOpSet, nil}, del("segment.bytes"), alterOp{"cleanup.policy", kmsg.IncrementalAlterConfigOpAppend, nil}), protocol.INVALID_REQUEST, "null value not supported for: retention.ms, cleanup.policy"},
		{"incremental_null_broker", alterResource(kmsg.ConfigResourceTypeBroker, "0", alterOp{"kafscale.s3.bucket", kmsg.IncrementalAlterConfigOpSet, nil}), protocol.INVALID_REQUEST, "null value not supported for: kafscale.s3.bucket"},
	} {
		result := incrementalAlter(t, h, 1, false, nil, tc.resource)[0]
		message := ""
		if result.ErrorMessage != nil {
			message = *result.ErrorMessage
		}
		if result.ErrorCode != tc.code || message != tc.message || (tc.message == "" && result.ErrorMessage != nil) {
			t.Fatalf("%s: code %d message %q, want %d %q", tc.name, result.ErrorCode, message, tc.code, tc.message)
		}
	}
	if store.updates != 0 {
		t.Fatalf("rejected changes wrote %d times", store.updates)
	}
}

func TestIncrementalAlterConfigsResources(t *testing.T) {
	h, _ := newAlterHandler(t)
	results := incrementalAlter(t, h, 1, false, nil,
		topicResource(set("retention.ms", "60000")),
		alterResource(kmsg.ConfigResourceTypeTopic, "missing", set("retention.ms", "1")),
		alterResource(kmsg.ConfigResourceTypeTopic, "", set("retention.ms", "1")),
		alterResource(kmsg.ConfigResourceTypeBroker, "0", set("kafscale.s3.bucket", "other"), set("log.retention.ms", "1")),
		alterResource(kmsg.ConfigResourceTypeBroker, "", set("advertised.listeners", "PLAINTEXT://x:1")),
		alterResource(kmsg.ConfigResourceTypeBroker, "1", set("num.io.threads", "4")),
		alterResource(kmsg.ConfigResourceTypeBrokerLogger, "0", set("kafka.server", "DEBUG")),
		alterResource(kmsg.ConfigResourceTypeGroupConfig, "group", set("consumer.session.timeout.ms", "1")),
	)
	want := []struct {
		code    int16
		message string
	}{
		{protocol.NONE, ""},
		{protocol.UNKNOWN_TOPIC_OR_PARTITION, ""},
		{protocol.INVALID_REQUEST, "topic name is required"},
		{protocol.INVALID_CONFIG, "broker configs are read-only; set them on the KafscaleCluster resource: kafscale.s3.bucket with spec.s3.bucket"},
		{protocol.INVALID_CONFIG, "advertised.listeners with spec.brokers.advertisedHost and spec.brokers.advertisedPort"},
		{protocol.INVALID_CONFIG, "broker configs are read-only; set them on the KafscaleCluster resource"},
		{protocol.INVALID_CONFIG, "KAFSCALE_LOG_LEVEL"},
		{protocol.INVALID_REQUEST, "only topic configs can be changed"},
	}
	for i, result := range results {
		if result.ErrorCode != want[i].code || (want[i].message != "" && (result.ErrorMessage == nil || !strings.Contains(*result.ErrorMessage, want[i].message))) {
			t.Fatalf("resource %d: %+v, want %d %q", i, result, want[i].code, want[i].message)
		}
	}
	if results[3].ErrorMessage != nil && strings.Contains(*results[3].ErrorMessage, "log.retention.ms") {
		t.Fatalf("unmapped broker key named a source: %q", *results[3].ErrorMessage)
	}
	if value, _ := describedValue(t, h, "retention.ms"); value != "60000" {
		t.Fatalf("valid topic resource not applied next to failing resources: %s", value)
	}
}

func TestIncrementalAlterConfigsDuplicateResources(t *testing.T) {
	h, store := newAlterHandler(t)
	results := incrementalAlter(t, h, 1, false, nil, topicResource(set("retention.ms", "1")), topicResource(set("retention.ms", "2")), alterResource(kmsg.ConfigResourceTypeTopic, "orders-2"))
	for i := 0; i < 2; i++ {
		if results[i].ErrorCode != protocol.INVALID_REQUEST || results[i].ErrorMessage == nil || !strings.Contains(*results[i].ErrorMessage, "more than once") {
			t.Fatalf("duplicate resource %d: %+v", i, results[i])
		}
	}
	if results[2].ErrorCode != protocol.UNKNOWN_TOPIC_OR_PARTITION || store.updates != 0 {
		t.Fatalf("other resource: %+v, writes %d", results[2], store.updates)
	}
}

func TestIncrementalAlterConfigsEtcdUnavailable(t *testing.T) {
	h := newTestHandler(unavailableMetadataStore{Store: metadata.NewInMemoryStore(defaultMetadata())})
	t.Cleanup(h.coordinator.Stop)
	for _, result := range incrementalAlter(t, h, 1, false, nil, topicResource(set("retention.ms", "1")), alterResource(kmsg.ConfigResourceTypeBroker, "0", set("kafscale.s3.bucket", "x"))) {
		if result.ErrorCode != protocol.REQUEST_TIMED_OUT {
			t.Fatalf("etcd unavailable: %+v", result)
		}
	}
}

func TestIncrementalAlterConfigsDenied(t *testing.T) {
	t.Setenv("KAFSCALE_ACL_ENABLED", "true")
	t.Setenv("KAFSCALE_ACL_JSON", `{"default_policy":"deny","principals":[{"name":"client-a","allow":[{"action":"fetch","resource":"topic","name":"orders"}]}]}`)
	h, store := newAlterHandler(t)
	clientID := "client-a"
	results := incrementalAlter(t, h, 1, false, &clientID, topicResource(set("retention.ms", "1")), alterResource(kmsg.ConfigResourceTypeBroker, "0", set("kafscale.s3.bucket", "x")))
	if results[0].ErrorCode != protocol.TOPIC_AUTHORIZATION_FAILED || results[1].ErrorCode != protocol.CLUSTER_AUTHORIZATION_FAILED || store.updates != 0 {
		t.Fatalf("denied: %+v, writes %d", results, store.updates)
	}
}

func TestIncrementalAlterConfigsAdvertised(t *testing.T) {
	for _, entry := range generateApiVersions() {
		if entry.ApiKey == protocol.APIKeyIncrementalAlterConfigs {
			if entry.MinVersion != 0 || entry.MaxVersion != 1 {
				t.Fatalf("IncrementalAlterConfigs versions %d-%d, want 0-1", entry.MinVersion, entry.MaxVersion)
			}
			if adminAPIName(entry.ApiKey) != "IncrementalAlterConfigs" {
				t.Fatalf("admin metric name %q", adminAPIName(entry.ApiKey))
			}
			return
		}
	}
	t.Fatal("IncrementalAlterConfigs is not advertised")
}

func TestAlterConfigsReadOnlyResources(t *testing.T) {
	h, store := newAlterHandler(t)
	resource := func(kind kmsg.ConfigResourceType, name string, configs ...string) kmsg.AlterConfigsRequestResource {
		r := kmsg.NewAlterConfigsRequestResource()
		r.ResourceType, r.ResourceName = kind, name
		for _, config := range configs {
			entry := kmsg.NewAlterConfigsRequestResourceConfig()
			entry.Name, entry.Value = config, kmsg.StringPtr("1")
			r.Configs = append(r.Configs, entry)
		}
		return r
	}
	req := kmsg.NewPtrAlterConfigsRequest()
	req.Resources = []kmsg.AlterConfigsRequestResource{
		resource(kmsg.ConfigResourceTypeBroker, "0", "kafscale.cache.bytes", "log.retention.ms"),
		resource(kmsg.ConfigResourceTypeBroker, "", "num.io.threads"),
		resource(kmsg.ConfigResourceTypeBrokerLogger, "0", "kafka.server"),
		resource(kmsg.ConfigResourceTypeGroupConfig, "group", "consumer.session.timeout.ms"),
		resource(kmsg.ConfigResourceTypeTopic, "", "retention.ms"),
	}
	payload, err := h.Handle(context.Background(), &protocol.RequestHeader{APIKey: protocol.APIKeyAlterConfigs, APIVersion: 1}, req)
	if err != nil {
		t.Fatal(err)
	}
	resp := decodeKmsgResponse(t, 1, payload, kmsg.NewPtrAlterConfigsResponse)
	want := []struct {
		code    int16
		message string
	}{
		{protocol.INVALID_CONFIG, "broker configs are read-only; set them on the KafscaleCluster resource: kafscale.cache.bytes with spec.config.cacheSize"},
		{protocol.INVALID_CONFIG, "broker configs are read-only; set them on the KafscaleCluster resource"},
		{protocol.INVALID_CONFIG, "broker log levels are read-only; set KAFSCALE_LOG_LEVEL in the operator environment"},
		{protocol.INVALID_REQUEST, ""},
		{protocol.INVALID_REQUEST, ""},
	}
	if len(resp.Resources) != len(want) {
		t.Fatalf("resources: %+v", resp.Resources)
	}
	for i, result := range resp.Resources {
		message := ""
		if result.ErrorMessage != nil {
			message = *result.ErrorMessage
		}
		if result.ErrorCode != want[i].code || message != want[i].message || result.ResourceType != req.Resources[i].ResourceType || result.ResourceName != req.Resources[i].ResourceName {
			t.Fatalf("resource %d: %+v %q, want %d %q", i, result, message, want[i].code, want[i].message)
		}
	}
	if store.updates != 0 {
		t.Fatalf("read-only resources wrote %d updates", store.updates)
	}
}

type hookStore struct {
	*metadata.EtcdStore
	before  func()
	changes int
}

func (s *hookStore) ChangeTopicConfig(ctx context.Context, topic string, change func(*metadatapb.TopicConfig) error) error {
	return s.EtcdStore.ChangeTopicConfig(ctx, topic, func(cfg *metadatapb.TopicConfig) error {
		s.changes++
		s.before()
		return change(cfg)
	})
}

func newSharedEtcdStores(t *testing.T, count int) []*metadata.EtcdStore {
	t.Helper()
	ctx := context.Background()
	endpoints := testutil.StartEmbeddedEtcd(t)
	stores := make([]*metadata.EtcdStore, count)
	for i := range stores {
		store, err := metadata.NewEtcdStore(ctx, defaultMetadata(), metadata.EtcdStoreConfig{Endpoints: endpoints, ConflictBackoff: func(int) time.Duration { return 0 }})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		stores[i] = store
	}
	payload, err := json.Marshal(defaultMetadata())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stores[0].EtcdClient().Put(ctx, "/kafscale/metadata/snapshot", string(payload)); err != nil {
		t.Fatal(err)
	}
	return stores
}

func legacyAlter(t *testing.T, h *handler, name, value string) kmsg.AlterConfigsResponseResource {
	t.Helper()
	req := kmsg.NewPtrAlterConfigsRequest()
	req.Resources = []kmsg.AlterConfigsRequestResource{{ResourceType: kmsg.ConfigResourceTypeTopic, ResourceName: "orders", Configs: []kmsg.AlterConfigsRequestResourceConfig{{Name: name, Value: kmsg.StringPtr(value)}}}}
	payload, err := h.Handle(context.Background(), &protocol.RequestHeader{APIKey: protocol.APIKeyAlterConfigs, APIVersion: 1}, req)
	if err != nil {
		t.Fatal(err)
	}
	resp := decodeKmsgResponse(t, 1, payload, kmsg.NewPtrAlterConfigsResponse)
	if len(resp.Resources) != 1 {
		t.Fatalf("resources: %+v", resp.Resources)
	}
	return resp.Resources[0]
}

func TestConcurrentTopicConfigChangesBothSurvive(t *testing.T) {
	incremental := func(t *testing.T, h *handler, name, value string) int16 {
		return incrementalAlter(t, h, 1, false, nil, alterResource(kmsg.ConfigResourceTypeTopic, "orders", set(name, value)))[0].ErrorCode
	}
	legacy := func(t *testing.T, h *handler, name, value string) int16 {
		return legacyAlter(t, h, name, value).ErrorCode
	}
	for _, tc := range []struct {
		name         string
		outer, inner func(*testing.T, *handler, string, string) int16
	}{
		{"incremental_then_legacy", incremental, legacy},
		{"legacy_then_incremental", legacy, incremental},
		{"incremental_then_incremental", incremental, incremental},
		{"legacy_then_legacy", legacy, legacy},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stores := newSharedEtcdStores(t, 2)
			other := newTestHandler(stores[1])
			t.Cleanup(other.coordinator.Stop)
			var once sync.Once
			racing := &hookStore{EtcdStore: stores[0], before: func() {
				once.Do(func() {
					if code := tc.inner(t, other, "retention.bytes", "2048"); code != protocol.NONE {
						t.Errorf("inner alter: %d", code)
					}
				})
			}}
			h := newTestHandler(racing)
			t.Cleanup(h.coordinator.Stop)
			if code := tc.outer(t, h, "retention.ms", "60000"); code != protocol.NONE {
				t.Fatalf("outer alter: %d", code)
			}
			if racing.changes != 2 {
				t.Fatalf("outer change ran %d times, want a retry after the conflict", racing.changes)
			}
			for _, store := range stores {
				cfg, err := store.FetchTopicConfig(context.Background(), "orders")
				if err != nil || cfg.RetentionMs != 60000 || cfg.RetentionBytes != 2048 {
					t.Fatalf("stored config %+v %v, want both changes", cfg, err)
				}
			}
		})
	}
}

func TestTopicConfigConflictRetriesRunOut(t *testing.T) {
	stores := newSharedEtcdStores(t, 2)
	value := int64(0)
	racing := &hookStore{EtcdStore: stores[0], before: func() {
		value++
		if err := stores[1].ChangeTopicConfig(context.Background(), "orders", func(cfg *metadatapb.TopicConfig) error {
			cfg.RetentionBytes = value
			return nil
		}); err != nil {
			t.Errorf("competing write: %v", err)
		}
	}}
	h := newTestHandler(racing)
	t.Cleanup(h.coordinator.Stop)
	result := incrementalAlter(t, h, 1, false, nil, alterResource(kmsg.ConfigResourceTypeTopic, "orders", set("retention.ms", "60000")))[0]
	if result.ErrorCode != protocol.REQUEST_TIMED_OUT || result.ErrorMessage == nil || *result.ErrorMessage != metadata.ErrTopicConfigConflict.Error() {
		t.Fatalf("incremental: %+v", result)
	}
	if racing.changes != metadata.TopicConfigChangeAttempts {
		t.Fatalf("attempts %d, want %d", racing.changes, metadata.TopicConfigChangeAttempts)
	}
	legacyResult := legacyAlter(t, h, "retention.ms", "60000")
	if legacyResult.ErrorCode != protocol.REQUEST_TIMED_OUT || legacyResult.ErrorMessage == nil || *legacyResult.ErrorMessage != metadata.ErrTopicConfigConflict.Error() {
		t.Fatalf("legacy: %+v", legacyResult)
	}
	cfg, err := stores[1].FetchTopicConfig(context.Background(), "orders")
	if err != nil || cfg.RetentionMs != -1 || cfg.RetentionBytes != value {
		t.Fatalf("stored config %+v %v, want only the competing writes", cfg, err)
	}
}
