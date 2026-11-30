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
	if topic.ReplicationFactor <= 0 {
		return topic, kerr.InvalidReplicationFactor
	}
	if len(topic.Configs) > 0 {
		return topic, &kerr.Error{Code: kerr.InvalidConfig.Code, Message: "creation-time config overrides are not supported; use AlterConfigs"}
	}
	return topic, nil
}

func (h *handler) createTopicResponseConfigs(ctx context.Context, header *protocol.RequestHeader, validateOnly bool, result *kmsg.CreateTopicsResponseTopic) {
	principal := principalFromContext(ctx, header)
	if !h.allowTopic(principal, result.Topic, acl.ActionFetch) {
		h.recordAuthzDeniedWithPrincipal(principal, acl.ActionFetch, acl.ResourceTopic, result.Topic)
		result.ConfigErrorCode = protocol.TOPIC_AUTHORIZATION_FAILED
		return
	}
	cfg := &metadatapb.TopicConfig{RetentionMs: -1, RetentionBytes: -1}
	if !validateOnly {
		stored, err := h.store.FetchTopicConfig(ctx, result.Topic)
		if err != nil {
			result.ConfigErrorCode = protocol.UNKNOWN_SERVER_ERROR
			return
		}
		cfg = stored
	}
	for _, config := range h.topicConfigEntries(cfg, nil) {
		result.Configs = append(result.Configs, kmsg.CreateTopicsResponseTopicConfig{Name: config.Name, Value: config.Value, ReadOnly: config.ReadOnly, Source: int8(config.Source), IsSensitive: config.IsSensitive})
	}
}
