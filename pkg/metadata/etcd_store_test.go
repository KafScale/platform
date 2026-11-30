// Copyright 2025 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/KafScale/platform/v2/internal/testutil"
	metadatapb "github.com/KafScale/platform/v2/pkg/gen/metadata"
	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func newTestEtcdStore(t *testing.T, ctx context.Context, initial ClusterMetadata, endpoints []string) *EtcdStore {
	t.Helper()
	store, err := NewEtcdStore(ctx, initial, EtcdStoreConfig{Endpoints: endpoints})
	if err != nil {
		t.Fatalf("NewEtcdStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestEtcdStoreCreateTopicPersistsSnapshot(t *testing.T) {
	endpoints := testutil.StartEmbeddedEtcd(t)

	ctx := context.Background()
	initial := ClusterMetadata{
		Brokers: []protocol.MetadataBroker{
			{NodeID: 1, Host: "broker-0", Port: 9092},
		},
		ControllerID: 1,
	}
	store := newTestEtcdStore(t, ctx, initial, endpoints)

	_, err := store.CreateTopic(ctx, TopicSpec{
		Name:              "orders",
		NumPartitions:     3,
		ReplicationFactor: 1,
	})
	if err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	waitForTopicInSnapshot(t, endpoints, "orders")
}

func TestEtcdStoreTopicConfigAndPartitions(t *testing.T) {
	endpoints := testutil.StartEmbeddedEtcd(t)

	ctx := context.Background()
	initial := ClusterMetadata{
		Brokers: []protocol.MetadataBroker{
			{NodeID: 1, Host: "broker-0", Port: 9092},
		},
		ControllerID: 1,
	}
	store := newTestEtcdStore(t, ctx, initial, endpoints)
	if _, err := store.CreateTopic(ctx, TopicSpec{Name: "orders", NumPartitions: 1, ReplicationFactor: 1}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	cfg, err := store.FetchTopicConfig(ctx, "orders")
	if err != nil {
		t.Fatalf("FetchTopicConfig: %v", err)
	}
	cfg.RetentionMs = 120000
	if err := store.UpdateTopicConfig(ctx, cfg); err != nil {
		t.Fatalf("UpdateTopicConfig: %v", err)
	}
	updated, err := store.FetchTopicConfig(ctx, "orders")
	if err != nil {
		t.Fatalf("FetchTopicConfig: %v", err)
	}
	if updated.RetentionMs != 120000 {
		t.Fatalf("unexpected retention: %d", updated.RetentionMs)
	}
	if err := store.CreatePartitions(ctx, "orders", 2); err != nil {
		t.Fatalf("CreatePartitions: %v", err)
	}

	cli := newEtcdClient(t, endpoints)
	defer func() { _ = cli.Close() }()
	ctxTimeout, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := cli.Get(ctxTimeout, PartitionStateKey("orders", 1))
	if err != nil {
		t.Fatalf("get partition state: %v", err)
	}
	if resp.Count == 0 {
		t.Fatalf("expected partition state for new partition")
	}
}

func TestEtcdStoreDeleteTopicRemovesOffsets(t *testing.T) {
	endpoints := testutil.StartEmbeddedEtcd(t)

	ctx := context.Background()
	initial := ClusterMetadata{
		Brokers: []protocol.MetadataBroker{
			{NodeID: 1, Host: "broker-0", Port: 9092},
		},
		ControllerID: 1,
		Topics: []protocol.MetadataTopic{
			{
				Topic: kmsg.StringPtr("orders"),
				Partitions: []protocol.MetadataPartition{
					{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}},
					{Partition: 1, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}},
				},
			},
		},
	}
	store := newTestEtcdStore(t, ctx, initial, endpoints)

	writeSnapshotFixture(t, store.client, initial)

	if err := store.UpdateOffsets(ctx, "orders", 0, 10); err != nil {
		t.Fatalf("UpdateOffsets: %v", err)
	}
	if err := store.CommitConsumerOffset(ctx, "group-a", "orders", 0, 5, "meta"); err != nil {
		t.Fatalf("CommitConsumerOffset: %v", err)
	}

	if err := store.DeleteTopic(ctx, "orders"); err != nil {
		t.Fatalf("DeleteTopic: %v", err)
	}

	waitForTopicRemoval(t, endpoints, "orders")

	cli := newEtcdClient(t, endpoints)
	defer func() { _ = cli.Close() }()

	ctxTimeout, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := cli.Get(ctxTimeout, "/kafscale/topics/orders/", clientv3.WithPrefix())
	if err != nil {
		t.Fatalf("get offsets prefix: %v", err)
	}
	if resp.Count != 0 {
		t.Fatalf("expected offsets to be deleted, got %d keys", resp.Count)
	}

	ctxTimeout, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err = cli.Get(ctxTimeout, "/kafscale/consumers/", clientv3.WithPrefix())
	if err != nil {
		t.Fatalf("get consumers prefix: %v", err)
	}
	for _, kv := range resp.Kvs {
		if string(kv.Key) == "/kafscale/consumers/group-a/offsets/orders/0" {
			t.Fatalf("consumer offset still present after delete")
		}
	}
}

func TestEtcdStoreConsumerGroupPersistence(t *testing.T) {
	endpoints := testutil.StartEmbeddedEtcd(t)

	ctx := context.Background()
	store := newTestEtcdStore(t, ctx, ClusterMetadata{}, endpoints)

	group := &metadatapb.ConsumerGroup{
		GroupId:      "group-1",
		State:        "stable",
		ProtocolType: "consumer",
		Protocol:     "range",
		Leader:       "member-1",
		GenerationId: 3,
		Members: map[string]*metadatapb.GroupMember{
			"member-1": {
				Subscriptions: []string{"orders"},
				Assignments: []*metadatapb.Assignment{
					{Topic: "orders", Partitions: []int32{0, 1}},
				},
			},
		},
	}
	if err := store.PutConsumerGroup(ctx, group); err != nil {
		t.Fatalf("PutConsumerGroup: %v", err)
	}
	loaded, err := store.FetchConsumerGroup(ctx, "group-1")
	if err != nil {
		t.Fatalf("FetchConsumerGroup: %v", err)
	}
	if loaded == nil || loaded.GenerationId != 3 || loaded.Leader != "member-1" {
		t.Fatalf("unexpected group data: %#v", loaded)
	}
	groups, err := store.ListConsumerGroups(ctx)
	if err != nil {
		t.Fatalf("ListConsumerGroups: %v", err)
	}
	if len(groups) != 1 || groups[0].GetGroupId() != "group-1" {
		t.Fatalf("unexpected list groups: %#v", groups)
	}
	if err := store.DeleteConsumerGroup(ctx, "group-1"); err != nil {
		t.Fatalf("DeleteConsumerGroup: %v", err)
	}
	loaded, err = store.FetchConsumerGroup(ctx, "group-1")
	if err != nil {
		t.Fatalf("FetchConsumerGroup after delete: %v", err)
	}
	if loaded != nil {
		t.Fatalf("expected group deleted, got %#v", loaded)
	}
}

func waitForTopicInSnapshot(t *testing.T, endpoints []string, topic string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		meta, err := loadSnapshot(endpoints)
		if err == nil && topicExists(meta, topic) {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("topic %s was not persisted to snapshot", topic)
}

func waitForTopicRemoval(t *testing.T, endpoints []string, topic string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		meta, err := loadSnapshot(endpoints)
		if err == nil && !topicExists(meta, topic) {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("topic %s still present in snapshot", topic)
}

func loadSnapshot(endpoints []string) (*ClusterMetadata, error) {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 3 * time.Second,
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = cli.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	resp, err := cli.Get(ctx, snapshotKey())
	if err != nil {
		return nil, err
	}
	if len(resp.Kvs) == 0 {
		return nil, fmt.Errorf("snapshot missing")
	}
	var meta ClusterMetadata
	if err := json.Unmarshal(resp.Kvs[0].Value, &meta); err != nil {
		return nil, err
	}
	return &meta, nil
}

func topicExists(meta *ClusterMetadata, topic string) bool {
	if meta == nil {
		return false
	}
	for _, t := range meta.Topics {
		if *t.Topic == topic && t.ErrorCode == 0 {
			return true
		}
	}
	return false
}

func newEtcdClient(t *testing.T, endpoints []string) *clientv3.Client {
	t.Helper()
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("new etcd client: %v", err)
	}
	return cli
}

func TestEtcdStoreMetadataAndAvailable(t *testing.T) {
	endpoints := testutil.StartEmbeddedEtcd(t)
	ctx := context.Background()
	initial := ClusterMetadata{
		Brokers:      []protocol.MetadataBroker{{NodeID: 1, Host: "b0", Port: 9092}},
		ControllerID: 1,
		Topics: []protocol.MetadataTopic{
			{Topic: kmsg.StringPtr("orders"), Partitions: []protocol.MetadataPartition{{Partition: 0, Leader: 1}}},
		},
	}
	store := newTestEtcdStore(t, ctx, initial, endpoints)

	// Metadata
	meta, err := store.Metadata(ctx, nil)
	if err != nil {
		t.Fatalf("Metadata: %v", err)
	}
	if len(meta.Brokers) != 1 || len(meta.Topics) != 1 {
		t.Fatalf("unexpected metadata: %+v", meta)
	}

	// Available
	if !store.Available() {
		t.Fatal("expected Available to return true")
	}

	// EtcdClient
	cli := store.EtcdClient()
	if cli == nil {
		t.Fatal("expected non-nil etcd client")
	}
}

func TestEtcdStoreNextOffset(t *testing.T) {
	endpoints := testutil.StartEmbeddedEtcd(t)
	ctx := context.Background()
	initial := ClusterMetadata{
		Brokers:      []protocol.MetadataBroker{{NodeID: 1, Host: "b0", Port: 9092}},
		ControllerID: 1,
	}
	store := newTestEtcdStore(t, ctx, initial, endpoints)

	_, err := store.CreateTopic(ctx, TopicSpec{Name: "events", NumPartitions: 2, ReplicationFactor: 1})
	if err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	offset, err := store.NextOffset(ctx, "events", 0)
	if err != nil {
		t.Fatalf("NextOffset: %v", err)
	}
	if offset != 0 {
		t.Fatalf("expected 0 initial offset, got %d", offset)
	}

	if err := store.UpdateOffsets(ctx, "events", 0, 42); err != nil {
		t.Fatalf("UpdateOffsets: %v", err)
	}

	offset, err = store.NextOffset(ctx, "events", 0)
	if err != nil {
		t.Fatalf("NextOffset: %v", err)
	}
	if offset != 43 {
		t.Fatalf("expected 43, got %d", offset)
	}
}

func TestEtcdStoreRefreshSnapshotRecoversAfterLatePublish(t *testing.T) {
	endpoints := testutil.StartEmbeddedEtcd(t)
	ctx := context.Background()

	store := newTestEtcdStore(t, ctx, ClusterMetadata{}, endpoints)

	meta, err := store.Metadata(ctx, nil)
	if err != nil {
		t.Fatalf("Metadata: %v", err)
	}
	if len(meta.Brokers) != 0 {
		t.Fatalf("expected empty brokers before snapshot publish, got %d", len(meta.Brokers))
	}

	late := ClusterMetadata{
		Brokers: []protocol.MetadataBroker{
			{NodeID: 0, Host: "broker-0", Port: 9092},
			{NodeID: 1, Host: "broker-1", Port: 9092},
		},
		ControllerID: 0,
		Topics: []protocol.MetadataTopic{
			{
				Topic: kmsg.StringPtr("events"),
				Partitions: []protocol.MetadataPartition{
					{Partition: 0, Leader: 0},
				},
			},
		},
	}
	putSnapshot(t, endpoints, late)

	if err := store.RefreshSnapshot(ctx); err != nil {
		t.Fatalf("RefreshSnapshot: %v", err)
	}
	meta, err = store.Metadata(ctx, nil)
	if err != nil {
		t.Fatalf("Metadata after refresh: %v", err)
	}
	if len(meta.Brokers) != 2 {
		t.Fatalf("expected 2 brokers after refresh, got %d", len(meta.Brokers))
	}
	if len(meta.Topics) != 1 || *meta.Topics[0].Topic != "events" {
		t.Fatalf("expected events topic after refresh, got %+v", meta.Topics)
	}
}

func TestEtcdStoreWatchSnapshotRecoversAfterLatePublish(t *testing.T) {
	endpoints := testutil.StartEmbeddedEtcd(t)
	ctx := context.Background()

	store := newTestEtcdStore(t, ctx, ClusterMetadata{}, endpoints)

	late := ClusterMetadata{
		Brokers: []protocol.MetadataBroker{
			{NodeID: 0, Host: "broker-0", Port: 9092},
		},
		ControllerID: 0,
		Topics: []protocol.MetadataTopic{
			{
				Topic: kmsg.StringPtr("orders"),
				Partitions: []protocol.MetadataPartition{
					{Partition: 0, Leader: 0},
				},
			},
		},
	}
	putSnapshot(t, endpoints, late)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		meta, err := store.Metadata(ctx, nil)
		if err != nil {
			t.Fatalf("Metadata: %v", err)
		}
		if len(meta.Brokers) == 1 && len(meta.Topics) == 1 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("watch did not pick up late-published snapshot")
}

func putSnapshot(t *testing.T, endpoints []string, meta ClusterMetadata) {
	t.Helper()
	cli := newEtcdClient(t, endpoints)
	defer func() { _ = cli.Close() }()
	payload, err := json.Marshal(meta)
	if err != nil {
		t.Fatalf("marshal snapshot: %v", err)
	}
	putCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := cli.Put(putCtx, snapshotKey(), string(payload)); err != nil {
		t.Fatalf("put snapshot: %v", err)
	}
}

func TestEtcdStoreConsumerOffsets(t *testing.T) {
	endpoints := testutil.StartEmbeddedEtcd(t)
	ctx := context.Background()
	store := newTestEtcdStore(t, ctx, ClusterMetadata{}, endpoints)

	if err := store.CommitConsumerOffset(ctx, "g1", "orders", 0, 100, "meta-0"); err != nil {
		t.Fatalf("CommitConsumerOffset: %v", err)
	}
	if err := store.CommitConsumerOffset(ctx, "g1", "orders", 1, 200, "meta-1"); err != nil {
		t.Fatalf("CommitConsumerOffset: %v", err)
	}

	// Fetch individual offset
	offset, meta, err := store.FetchConsumerOffset(ctx, "g1", "orders", 0)
	if err != nil {
		t.Fatalf("FetchConsumerOffset: %v", err)
	}
	if offset != 100 || meta != "meta-0" {
		t.Fatalf("expected 100/meta-0, got %d/%q", offset, meta)
	}

	// Fetch non-existent
	offset, _, err = store.FetchConsumerOffset(ctx, "g1", "orders", 99)
	if err != nil {
		t.Fatalf("FetchConsumerOffset missing: %v", err)
	}
	// Non-existent key returns 0 (default value)
	if offset != 0 {
		t.Fatalf("expected 0 for missing offset, got %d", offset)
	}

	// List offsets
	offsets, err := store.ListConsumerOffsets(ctx)
	if err != nil {
		t.Fatalf("ListConsumerOffsets: %v", err)
	}
	if len(offsets) != 2 {
		t.Fatalf("expected 2 offsets, got %d", len(offsets))
	}
}

func TestEtcdCreateTopicWithConfigAtomic(t *testing.T) {
	ctx := context.Background()
	endpoints := testutil.StartEmbeddedEtcd(t)
	base := newTestEtcdStore(t, ctx, snapshotFixture(), endpoints)
	writeSnapshotFixture(t, base.client, snapshotFixture())
	failed := snapshotMutationStore(t, base, snapshotFailKV{KV: base.client.KV, failWrite: true})
	spec := TopicSpec{Name: "configured", NumPartitions: 2, ReplicationFactor: 1}
	cfg := &metadatapb.TopicConfig{RetentionMs: 60000, RetentionBytes: 10000, SegmentBytes: 1024}
	if _, err := failed.CreateTopicWithConfig(ctx, spec, cfg); err == nil {
		t.Fatal("failed transaction succeeded")
	}
	meta, _ := base.Metadata(ctx, nil)
	stored, err := base.client.Get(ctx, TopicConfigKey(spec.Name))
	if topicExists(meta, spec.Name) || err != nil || len(stored.Kvs) != 0 {
		t.Fatal("failed transaction exposed topic or config")
	}
	if _, err := base.CreateTopicWithConfig(ctx, spec, cfg); err != nil {
		t.Fatal(err)
	}
	restarted := newTestEtcdStore(t, ctx, snapshotFixture(), endpoints)
	if err := restarted.RefreshSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	for _, store := range []*EtcdStore{base, restarted} {
		got, err := store.FetchTopicConfig(ctx, spec.Name)
		if err != nil || got.RetentionMs != 60000 || got.RetentionBytes != 10000 || got.SegmentBytes != 1024 || got.Partitions != 2 || got.ReplicationFactor != 1 {
			t.Fatalf("config: %+v %v", got, err)
		}
	}
	if _, err := base.CreateTopicWithConfig(ctx, spec, &metadatapb.TopicConfig{RetentionMs: 1}); !errors.Is(err, ErrTopicExists) {
		t.Fatal(err)
	}
	got, _ := base.FetchTopicConfig(ctx, spec.Name)
	if got.RetentionMs != 60000 {
		t.Fatal("duplicate create overwrote config")
	}
}

func TestEtcdCreateTopicSucceedsWhenCacheUpdateFails(t *testing.T) {
	ctx := context.Background()
	endpoints := testutil.StartEmbeddedEtcd(t)
	store := newTestEtcdStore(t, ctx, snapshotFixture(), endpoints)
	writeSnapshotFixture(t, store.client, snapshotFixture())
	refreshed := make(chan *metadatapb.TopicConfig, 1)
	var calls atomic.Int32
	store.cacheConfig = func(ctx context.Context, cfg *metadatapb.TopicConfig) error {
		if calls.Add(1) == 1 {
			return errors.New("cache unavailable")
		}
		err := store.metadata.UpdateTopicConfig(ctx, cfg)
		refreshed <- cfg
		return err
	}
	spec := TopicSpec{Name: "cached", NumPartitions: 2, ReplicationFactor: 1}
	if _, err := store.CreateTopicWithConfig(ctx, spec, &metadatapb.TopicConfig{RetentionMs: 60000, RetentionBytes: -1}); err != nil {
		t.Fatalf("committed create returned %v", err)
	}
	select {
	case cfg := <-refreshed:
		if cfg.RetentionMs != 60000 {
			t.Fatalf("refreshed config: %+v", cfg)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("cache was not refreshed")
	}
	cached, err := store.metadata.FetchTopicConfig(ctx, spec.Name)
	if err != nil || cached.RetentionMs != 60000 {
		t.Fatalf("cached config: %+v %v", cached, err)
	}
}
