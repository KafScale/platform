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
	"strings"

	"github.com/KafScale/platform/v2/pkg/acl"
	metadatapb "github.com/KafScale/platform/v2/pkg/gen/metadata"
	"github.com/KafScale/platform/v2/pkg/metadata"
	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var brokerConfigSources = map[string]string{
	configAdvertised:    "spec.brokers.advertisedHost and spec.brokers.advertisedPort",
	configS3Bucket:      "spec.s3.bucket",
	configS3Region:      "spec.s3.region",
	configS3Endpoint:    "spec.s3.endpoint",
	configCacheBytes:    "spec.config.cacheSize",
	configSegmentBytesB: "spec.config.segmentBytes",
	configFlushInterval: "spec.config.flushIntervalMs",
}

func alterConfigsDeniedCode(resourceType kmsg.ConfigResourceType) int16 {
	if resourceType == kmsg.ConfigResourceTypeTopic {
		return protocol.TOPIC_AUTHORIZATION_FAILED
	}
	return protocol.CLUSTER_AUTHORIZATION_FAILED
}

func (h *handler) unauthorizedIncrementalAlterConfigs(principal string, header *protocol.RequestHeader, req *kmsg.IncrementalAlterConfigsRequest) ([]byte, error) {
	h.recordAuthzDeniedWithPrincipal(principal, acl.ActionAdmin, acl.ResourceCluster, "cluster")
	resp := kmsg.NewPtrIncrementalAlterConfigsResponse()
	for _, resource := range req.Resources {
		resp.Resources = append(resp.Resources, incrementalAlterResult(resource, alterConfigsDeniedCode(resource.ResourceType), nil))
	}
	return protocol.EncodeResponse(header.CorrelationID, header.APIVersion, resp), nil
}

func incrementalAlterResult(resource kmsg.IncrementalAlterConfigsRequestResource, code int16, err *kerr.Error) kmsg.IncrementalAlterConfigsResponseResource {
	result := kmsg.NewIncrementalAlterConfigsResponseResource()
	result.ResourceType, result.ResourceName, result.ErrorCode = resource.ResourceType, resource.ResourceName, code
	if err != nil {
		result.ErrorCode, result.ErrorMessage = err.Code, configErrorMessage(err)
	}
	return result
}

func configErrorMessage(err *kerr.Error) *string {
	if err == kerr.ErrorForCode(err.Code) {
		return nil
	}
	return kmsg.StringPtr(err.Message)
}

func nullConfigValues(names []string) *kerr.Error {
	return &kerr.Error{Code: kerr.InvalidRequest.Code, Message: "null value not supported for: " + strings.Join(names, ", ")}
}

func topicConfigValueError(name string) *kerr.Error {
	switch name {
	case configRetentionMs, configRetentionBytes, configSegmentBytes:
		return invalidConfig(fmt.Sprintf("invalid value for topic config %q", name))
	}
	return invalidConfig(fmt.Sprintf("invalid or unsupported topic config %q", name))
}

func (h *handler) handleIncrementalAlterConfigs(ctx context.Context, header *protocol.RequestHeader, req *kmsg.IncrementalAlterConfigsRequest) ([]byte, error) {
	type resourceKey struct {
		kind kmsg.ConfigResourceType
		name string
	}
	counts := make(map[resourceKey]int, len(req.Resources))
	for _, resource := range req.Resources {
		counts[resourceKey{resource.ResourceType, resource.ResourceName}]++
	}
	available := h.etcdAvailable()
	resp := kmsg.NewPtrIncrementalAlterConfigsResponse()
	for _, resource := range req.Resources {
		var err *kerr.Error
		switch {
		case counts[resourceKey{resource.ResourceType, resource.ResourceName}] > 1:
			err = &kerr.Error{Code: kerr.InvalidRequest.Code, Message: "the resource appears more than once in the request"}
		case !available:
			err = &kerr.Error{Code: kerr.RequestTimedOut.Code, Message: "etcd unavailable"}
		default:
			err = h.incrementalAlterResource(ctx, resource, req.ValidateOnly)
		}
		resp.Resources = append(resp.Resources, incrementalAlterResult(resource, protocol.NONE, err))
	}
	return protocol.EncodeResponse(header.CorrelationID, header.APIVersion, resp), nil
}

func (h *handler) incrementalAlterResource(ctx context.Context, resource kmsg.IncrementalAlterConfigsRequestResource, validateOnly bool) *kerr.Error {
	var nulls []string
	for _, entry := range resource.Configs {
		if entry.Op != kmsg.IncrementalAlterConfigOpDelete && entry.Value == nil {
			nulls = append(nulls, entry.Name)
		}
	}
	if len(nulls) > 0 {
		return nullConfigValues(nulls)
	}
	switch resource.ResourceType {
	case kmsg.ConfigResourceTypeTopic:
	case kmsg.ConfigResourceTypeBroker, kmsg.ConfigResourceTypeBrokerLogger:
		names := make([]string, 0, len(resource.Configs))
		for _, entry := range resource.Configs {
			names = append(names, entry.Name)
		}
		return readOnlyConfigResource(resource.ResourceType, names)
	default:
		return &kerr.Error{Code: kerr.InvalidRequest.Code, Message: fmt.Sprintf("config resource type %d is not supported; only topic configs can be changed", resource.ResourceType)}
	}
	if resource.ResourceName == "" {
		return &kerr.Error{Code: kerr.InvalidRequest.Code, Message: "topic name is required"}
	}
	seen := make(map[string]bool, len(resource.Configs))
	for _, entry := range resource.Configs {
		if seen[entry.Name] {
			return &kerr.Error{Code: kerr.InvalidRequest.Code, Message: fmt.Sprintf("topic config %q appears more than once", entry.Name)}
		}
		seen[entry.Name] = true
	}
	return h.changeTopicConfig(ctx, resource.ResourceName, validateOnly, func(cfg *metadatapb.TopicConfig) *kerr.Error {
		for _, entry := range resource.Configs {
			if invalid := applyIncrementalTopicConfig(cfg, entry); invalid != nil {
				return invalid
			}
		}
		return nil
	})
}

func (h *handler) changeTopicConfig(ctx context.Context, topic string, validateOnly bool, apply func(*metadatapb.TopicConfig) *kerr.Error) *kerr.Error {
	change := func(cfg *metadatapb.TopicConfig) error {
		if invalid := apply(cfg); invalid != nil {
			return invalid
		}
		return nil
	}
	var err error
	if validateOnly {
		var cfg *metadatapb.TopicConfig
		if cfg, err = h.store.FetchTopicConfig(ctx, topic); err == nil {
			err = change(cfg)
		}
	} else {
		err = metadata.ChangeTopicConfig(ctx, h.store, topic, change)
	}
	if err == nil {
		return nil
	}
	return topicConfigStoreError(err)
}

func topicConfigStoreError(err error) *kerr.Error {
	var invalid *kerr.Error
	switch {
	case errors.As(err, &invalid):
		return invalid
	case errors.Is(err, metadata.ErrTopicConfigConflict):
		return &kerr.Error{Code: kerr.RequestTimedOut.Code, Message: err.Error()}
	case errors.Is(err, metadata.ErrTopicGenerationChanged):
		return &kerr.Error{Code: kerr.RequestTimedOut.Code, Message: "topic was deleted and created again during the change; retry the request"}
	case errors.Is(err, metadata.ErrUnknownTopic):
		return kerr.UnknownTopicOrPartition
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return kerr.RequestTimedOut
	default:
		return kerr.UnknownServerError
	}
}

func readOnlyConfigResource(resourceType kmsg.ConfigResourceType, names []string) *kerr.Error {
	switch resourceType {
	case kmsg.ConfigResourceTypeBroker:
		message := "broker configs are read-only; set them on the KafscaleCluster resource"
		var sources []string
		for _, name := range names {
			if source, ok := brokerConfigSources[name]; ok {
				sources = append(sources, fmt.Sprintf("%s with %s", name, source))
			}
		}
		if len(sources) > 0 {
			message += ": " + strings.Join(sources, ", ")
		}
		return invalidConfig(message)
	case kmsg.ConfigResourceTypeBrokerLogger:
		return invalidConfig("broker log levels are read-only; set KAFSCALE_LOG_LEVEL in the operator environment")
	}
	return nil
}

func applyIncrementalTopicConfig(cfg *metadatapb.TopicConfig, entry kmsg.IncrementalAlterConfigsRequestResourceConfig) *kerr.Error {
	switch entry.Op {
	case kmsg.IncrementalAlterConfigOpSet, kmsg.IncrementalAlterConfigOpDelete, kmsg.IncrementalAlterConfigOpAppend, kmsg.IncrementalAlterConfigOpSubtract:
	default:
		return &kerr.Error{Code: kerr.InvalidRequest.Code, Message: fmt.Sprintf("unknown config operation %d for %q", entry.Op, entry.Name)}
	}
	switch entry.Name {
	case configRetentionMs, configRetentionBytes, configSegmentBytes:
		switch entry.Op {
		case kmsg.IncrementalAlterConfigOpSet:
			if !applyTopicConfig(cfg, entry.Name, entry.Value) {
				return topicConfigValueError(entry.Name)
			}
		case kmsg.IncrementalAlterConfigOpDelete:
			resetTopicConfig(cfg, entry.Name)
		default:
			return invalidConfig(fmt.Sprintf("topic config %q is not a list, so it cannot be appended to or subtracted from", entry.Name))
		}
	case configCleanupPolicy, configTimestampType, configMinInsyncReplicas, configCompressionType:
		switch entry.Op {
		case kmsg.IncrementalAlterConfigOpSet:
			_, invalid := checkIgnoredCreateConfig(entry.Name, entry.Value)
			return invalid
		case kmsg.IncrementalAlterConfigOpDelete:
		default:
			if entry.Name != configCleanupPolicy {
				return invalidConfig(fmt.Sprintf("topic config %q is not a list, so it cannot be appended to or subtracted from", entry.Name))
			}
			if entry.Op == kmsg.IncrementalAlterConfigOpAppend {
				_, invalid := checkIgnoredCreateConfig(entry.Name, entry.Value)
				return invalid
			}
			for _, policy := range strings.Split(*entry.Value, ",") {
				if strings.TrimSpace(policy) == "delete" {
					return invalidConfig("cleanup.policy must keep delete; KafScale has no log compaction")
				}
			}
		}
	default:
		return invalidConfig(fmt.Sprintf("invalid or unsupported topic config %q", entry.Name))
	}
	return nil
}

func resetTopicConfig(cfg *metadatapb.TopicConfig, name string) {
	switch name {
	case configRetentionMs:
		cfg.RetentionMs = -1
	case configRetentionBytes:
		cfg.RetentionBytes = -1
	case configSegmentBytes:
		cfg.SegmentBytes = 0
	}
}
