// Copyright 2025, 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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
	"testing"

	"github.com/KafScale/platform/v2/internal/testutil"
	metadatapb "github.com/KafScale/platform/v2/pkg/gen/metadata"
	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type plainTopicConfigStore struct {
	Store
	updates int
}

func (s *plainTopicConfigStore) UpdateTopicConfig(ctx context.Context, cfg *metadatapb.TopicConfig) error {
	s.updates++
	return s.Store.UpdateTopicConfig(ctx, cfg)
}

func topicConfigChangeState() ClusterMetadata {
	return ClusterMetadata{
		Brokers: []protocol.MetadataBroker{{NodeID: 1}},
		Topics: []protocol.MetadataTopic{{Topic: kmsg.StringPtr("orders"), Partitions: []protocol.MetadataPartition{
			{Partition: 0, Leader: 1, Replicas: []int32{1}},
			{Partition: 1, Leader: 1, Replicas: []int32{1}},
		}}},
	}
}

func TestChangeTopicConfig(t *testing.T) {
	ctx := context.Background()
	stores := map[string]func(*testing.T) (Store, func() int){
		"memory": func(t *testing.T) (Store, func() int) {
			return NewInMemoryStore(topicConfigChangeState()), nil
		},
		"etcd": func(t *testing.T) (Store, func() int) {
			endpoints := testutil.StartEmbeddedEtcd(t)
			putSnapshot(t, endpoints, topicConfigChangeState())
			return newTestEtcdStore(t, ctx, topicConfigChangeState(), endpoints), nil
		},
		"fallback": func(t *testing.T) (Store, func() int) {
			store := &plainTopicConfigStore{Store: NewInMemoryStore(topicConfigChangeState())}
			return store, func() int { return store.updates }
		},
	}
	for name, build := range stores {
		t.Run(name, func(t *testing.T) {
			store, updates := build(t)
			if err := ChangeTopicConfig(ctx, store, "orders", func(cfg *metadatapb.TopicConfig) error {
				cfg.RetentionMs = 60000
				cfg.Name = "renamed"
				cfg.Partitions = 9
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			rejected := errors.New("rejected")
			if err := ChangeTopicConfig(ctx, store, "orders", func(cfg *metadatapb.TopicConfig) error {
				cfg.RetentionBytes = 1
				return rejected
			}); !errors.Is(err, rejected) {
				t.Fatalf("rejected change: %v", err)
			}
			if err := ChangeTopicConfig(ctx, store, "orders", func(*metadatapb.TopicConfig) error { return nil }); err != nil {
				t.Fatal(err)
			}
			if err := ChangeTopicConfig(ctx, store, "missing", func(*metadatapb.TopicConfig) error { return nil }); !errors.Is(err, ErrUnknownTopic) {
				t.Fatalf("missing topic: %v", err)
			}
			cfg, err := store.FetchTopicConfig(ctx, "orders")
			if err != nil || cfg.Name != "orders" || cfg.RetentionMs != 60000 || cfg.RetentionBytes != -1 || cfg.Partitions != 2 {
				t.Fatalf("stored config %+v %v", cfg, err)
			}
			if updates != nil && updates() != 1 {
				t.Fatalf("fallback wrote %d times, want 1", updates())
			}
		})
	}
}

func TestEtcdChangeTopicConfigRetriesRunOut(t *testing.T) {
	ctx := context.Background()
	endpoints := testutil.StartEmbeddedEtcd(t)
	putSnapshot(t, endpoints, topicConfigChangeState())
	store := newTestEtcdStore(t, ctx, topicConfigChangeState(), endpoints)
	other := newTestEtcdStore(t, ctx, topicConfigChangeState(), endpoints)
	attempts := 0
	err := store.ChangeTopicConfig(ctx, "orders", func(cfg *metadatapb.TopicConfig) error {
		attempts++
		if err := other.ChangeTopicConfig(ctx, "orders", func(competing *metadatapb.TopicConfig) error {
			competing.RetentionBytes = int64(attempts)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		cfg.RetentionMs = 60000
		return nil
	})
	if !errors.Is(err, ErrTopicConfigConflict) || attempts != TopicConfigChangeAttempts {
		t.Fatalf("err %v after %d attempts", err, attempts)
	}
	cfg, err := other.FetchTopicConfig(ctx, "orders")
	if err != nil || cfg.RetentionMs != -1 || cfg.RetentionBytes != TopicConfigChangeAttempts {
		t.Fatalf("stored config %+v %v", cfg, err)
	}
}
