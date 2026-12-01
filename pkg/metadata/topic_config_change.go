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

package metadata

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	metadatapb "github.com/KafScale/platform/v2/pkg/gen/metadata"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"
)

type TopicConfigChanger interface {
	ChangeTopicConfig(ctx context.Context, topic string, change func(*metadatapb.TopicConfig) error) error
}

var (
	_ TopicConfigChanger = (*EtcdStore)(nil)
	_ TopicConfigChanger = (*InMemoryStore)(nil)
)

const TopicConfigChangeAttempts = 5

var ErrTopicConfigConflict = fmt.Errorf("topic metadata changed concurrently %d times; retry the request", TopicConfigChangeAttempts)

var errTopicConfigUnchanged = errors.New("topic config unchanged")

var nonAtomicTopicConfigWarning sync.Once

func ChangeTopicConfig(ctx context.Context, store Store, topic string, change func(*metadatapb.TopicConfig) error) error {
	if changer, ok := store.(TopicConfigChanger); ok {
		return changer.ChangeTopicConfig(ctx, topic, change)
	}
	nonAtomicTopicConfigWarning.Do(func() {
		slog.Default().Warn("topic config changes are not atomic for this metadata store; implement metadata.TopicConfigChanger to make them atomic", "store", fmt.Sprintf("%T", store), "topic", topic)
	})
	current, err := store.FetchTopicConfig(ctx, topic)
	if err != nil {
		return err
	}
	updated, err := changedTopicConfig(current, topic, change)
	if err != nil {
		return err
	}
	if updated == nil {
		return nil
	}
	return store.UpdateTopicConfig(ctx, updated)
}

func changedTopicConfig(current *metadatapb.TopicConfig, topic string, change func(*metadatapb.TopicConfig) error) (*metadatapb.TopicConfig, error) {
	updated := cloneTopicConfig(current)
	if err := change(updated); err != nil {
		return nil, err
	}
	updated.Name = topic
	if proto.Equal(current, updated) {
		return nil, nil
	}
	return updated, nil
}

func (s *InMemoryStore) ChangeTopicConfig(ctx context.Context, topic string, change func(*metadatapb.TopicConfig) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if topic == "" {
		return ErrInvalidTopic
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.state.Topics {
		entry := &s.state.Topics[i]
		if *entry.Topic != topic {
			continue
		}
		current, ok := s.topicConfigs[topic]
		if !ok {
			current = defaultTopicConfigFromTopic(entry, 0)
		}
		updated, err := changedTopicConfig(current, topic, change)
		if err != nil || updated == nil {
			return err
		}
		updated.Partitions = int32(len(entry.Partitions))
		s.topicConfigs[topic] = updated
		return nil
	}
	return ErrUnknownTopic
}

func (s *EtcdStore) ChangeTopicConfig(ctx context.Context, topic string, change func(*metadatapb.TopicConfig) error) error {
	return s.changeTopicConfig(ctx, topic, TopicConfigChangeAttempts, change)
}

func (s *EtcdStore) changeTopicConfig(ctx context.Context, topic string, attempts int, change func(*metadatapb.TopicConfig) error) error {
	if topic == "" {
		return ErrInvalidTopic
	}
	s.persistMu.Lock()
	defer s.persistMu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var observedGeneration *int64
	var committed *metadatapb.TopicConfig
	_, err := s.mutateSnapshotAttempts(ctx, attempts, func(candidate *InMemoryStore, revision int64) ([]clientv3.Cmp, []clientv3.Op, error) {
		current, err := candidate.FetchTopicConfig(ctx, topic)
		if err != nil {
			return nil, nil, err
		}
		resp, err := s.client.Get(ctx, TopicConfigKey(topic), clientv3.WithRev(revision))
		s.recordEtcdResult(err)
		if err != nil {
			return nil, nil, err
		}
		var configRevision int64
		if len(resp.Kvs) > 0 {
			if current, err = DecodeTopicConfig(resp.Kvs[0].Value); err != nil {
				return nil, nil, err
			}
			configRevision = resp.Kvs[0].ModRevision
		}
		updated, err := changedTopicConfig(current, topic, change)
		if err != nil {
			return nil, nil, err
		}
		if updated == nil {
			return nil, nil, errTopicConfigUnchanged
		}
		if err := candidate.UpdateTopicConfig(ctx, updated); err != nil {
			return nil, nil, err
		}
		generation, err := s.topicGenerationAt(ctx, topic, revision)
		if err != nil {
			return nil, nil, err
		}
		if observedGeneration != nil && *observedGeneration != generation {
			return nil, nil, ErrTopicGenerationChanged
		}
		observedGeneration = &generation
		if committed, err = candidate.FetchTopicConfig(ctx, topic); err != nil {
			return nil, nil, err
		}
		payload, err := EncodeTopicConfig(committed)
		if err != nil {
			return nil, nil, err
		}
		guard := clientv3.Compare(clientv3.ModRevision(TopicConfigKey(topic)), "=", configRevision)
		return []clientv3.Cmp{guard}, []clientv3.Op{clientv3.OpPut(TopicConfigKey(topic), string(payload))}, nil
	})
	switch {
	case errors.Is(err, errTopicConfigUnchanged):
		return nil
	case errors.Is(err, errSnapshotConflict):
		return ErrTopicConfigConflict
	case err != nil:
		return err
	}
	return s.metadata.UpdateTopicConfig(context.WithoutCancel(ctx), committed)
}
