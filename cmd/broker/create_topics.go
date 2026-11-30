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
	"math"

	"github.com/KafScale/platform/v2/pkg/acl"
	metadatapb "github.com/KafScale/platform/v2/pkg/gen/metadata"
	"github.com/KafScale/platform/v2/pkg/metadata"
	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func (h *handler) normalizeCreateTopic(topic kmsg.CreateTopicsRequestTopic, version int16) (kmsg.CreateTopicsRequestTopic, *kerr.Error) {
	if err := metadata.ValidateTopicName(topic.Topic); err != nil {
		return topic, kerr.InvalidTopicException
	}
	if len(topic.ReplicaAssignment) != 0 {
		return topic, &kerr.Error{Code: kerr.InvalidReplicaAssignment.Code, Message: "manual replica assignment is not supported"}
	}
	if version >= 4 {
		if topic.NumPartitions == -1 {
			topic.NumPartitions = max(h.autoCreatePartitions, 1)
		}
		if topic.ReplicationFactor == -1 {
			topic.ReplicationFactor = 1
		}
	}
	if topic.NumPartitions <= 0 {
		return topic, kerr.InvalidPartitions
	}
	if topic.ReplicationFactor < 1 {
		return topic, &kerr.Error{Code: kerr.InvalidReplicationFactor.Code, Message: fmt.Sprintf("replication factor must be at least 1, or -1 for the default; requested %d", topic.ReplicationFactor)}
	}
	return topic, nil
}

func (h *handler) checkCreateBrokers(ctx context.Context, replicationFactor int16) error {
	meta, err := h.store.Metadata(ctx, nil)
	if err != nil {
		return err
	}
	if int(replicationFactor) > len(meta.Brokers) {
		return &kerr.Error{Code: kerr.InvalidReplicationFactor.Code, Message: fmt.Sprintf("replication factor %d is larger than the %d available brokers", replicationFactor, len(meta.Brokers))}
	}
	return nil
}

func (h *handler) createTopicResponseConfigs(ctx context.Context, header *protocol.RequestHeader, cfg *metadatapb.TopicConfig, result *kmsg.CreateTopicsResponseTopic) {
	principal := principalFromContext(ctx, header)
	if !h.allowTopic(principal, result.Topic, acl.ActionFetch) {
		h.recordAuthzDeniedWithPrincipal(principal, acl.ActionFetch, acl.ResourceTopic, result.Topic)
		result.ConfigErrorCode = protocol.TOPIC_AUTHORIZATION_FAILED
		return
	}
	for _, config := range h.topicConfigEntries(cfg, nil) {
		result.Configs = append(result.Configs, kmsg.CreateTopicsResponseTopicConfig{Name: config.Name, Value: config.Value, ReadOnly: config.ReadOnly, Source: int8(config.Source), IsSensitive: config.IsSensitive})
	}
}

const minSegmentBytes = 14

type topicConfigCreator interface {
	CreateTopicWithConfig(context.Context, metadata.TopicSpec, *metadatapb.TopicConfig) (*protocol.MetadataTopic, error)
}

func createTopicConfig(topic kmsg.CreateTopicsRequestTopic) (*metadatapb.TopicConfig, *kerr.Error) {
	cfg := &metadatapb.TopicConfig{Name: topic.Topic, RetentionMs: -1, RetentionBytes: -1}
	seen := make(map[string]bool, len(topic.Configs))
	for _, entry := range topic.Configs {
		if seen[entry.Name] || !applyTopicConfig(cfg, entry.Name, entry.Value) {
			return nil, &kerr.Error{Code: kerr.InvalidConfig.Code, Message: fmt.Sprintf("invalid or unsupported topic config %q", entry.Name)}
		}
		seen[entry.Name] = true
	}
	return cfg, nil
}

func applyTopicConfig(cfg *metadatapb.TopicConfig, name string, input *string) bool {
	if input == nil {
		return false
	}
	value, err := parseConfigInt64(*input)
	if err != nil {
		return false
	}
	switch name {
	case configRetentionMs:
		if value < -1 {
			return false
		}
		cfg.RetentionMs = value
	case configRetentionBytes:
		if value < -1 {
			return false
		}
		cfg.RetentionBytes = value
	case configSegmentBytes:
		if value < minSegmentBytes || value > math.MaxInt32 {
			return false
		}
		cfg.SegmentBytes = value
	default:
		return false
	}
	return true
}

func (h *handler) createTopicResult(ctx context.Context, header *protocol.RequestHeader, dry bool, requested kmsg.CreateTopicsRequestTopic, result *kmsg.CreateTopicsResponseTopic) {
	topic, invalid := h.normalizeCreateTopic(requested, header.APIVersion)
	if invalid != nil {
		result.ErrorCode, result.ErrorMessage = invalid.Code, kmsg.StringPtr(invalid.Error())
		return
	}
	cfg, invalid := createTopicConfig(topic)
	if invalid != nil {
		result.ErrorCode, result.ErrorMessage = invalid.Code, kmsg.StringPtr(invalid.Error())
		return
	}
	var created *protocol.MetadataTopic
	var err error
	spec := metadata.TopicSpec{Name: topic.Topic, NumPartitions: topic.NumPartitions, ReplicationFactor: 1}
	err = h.checkCreateBrokers(ctx, topic.ReplicationFactor)
	switch {
	case err != nil:
	case dry:
		err = h.validateCreateTopic(ctx, topic)
	case len(topic.Configs) == 0:
		created, err = h.store.CreateTopic(ctx, spec)
	default:
		if creator, ok := h.store.(topicConfigCreator); ok {
			created, err = creator.CreateTopicWithConfig(ctx, spec, cfg)
		} else {
			err = errors.New("metadata store does not support atomic topic config creation")
		}
	}
	if err != nil {
		var kafkaError *kerr.Error
		switch {
		case errors.As(err, &kafkaError):
			result.ErrorCode = kafkaError.Code
		case errors.Is(err, metadata.ErrTopicExists):
			result.ErrorCode = protocol.TOPIC_ALREADY_EXISTS
		case errors.Is(err, metadata.ErrInvalidTopic):
			result.ErrorCode = protocol.INVALID_TOPIC_EXCEPTION
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			result.ErrorCode = protocol.REQUEST_TIMED_OUT
		default:
			result.ErrorCode = protocol.UNKNOWN_SERVER_ERROR
		}
		result.ErrorMessage = kmsg.StringPtr(err.Error())
		return
	}
	if created != nil {
		result.TopicID = created.TopicID
	}
	if header.APIVersion >= 5 {
		result.NumPartitions, result.ReplicationFactor = topic.NumPartitions, 1
		h.createTopicResponseConfigs(ctx, header, cfg, result)
	}
}
