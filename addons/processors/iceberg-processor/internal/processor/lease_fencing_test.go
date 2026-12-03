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

package processor

import (
	"context"
	"errors"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"

	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/checkpoint"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/config"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/decoder"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/discovery"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/schema"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/sink"
)

type failingRenewStore struct{ testStore }

func (s *failingRenewStore) RenewLease(ctx context.Context, lease checkpoint.Lease) error {
	return checkpoint.ErrLeaseLost
}

func TestLeaseRenewalFailureCancelsPartitionWork(t *testing.T) {
	original := leaseRenewInterval
	leaseRenewInterval = time.Millisecond
	t.Cleanup(func() { leaseRenewInterval = original })
	p := &Processor{store: &failingRenewStore{}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lost := make(chan error, 1)
	stop := p.startLeaseRenewal(ctx, checkpoint.Lease{Topic: "orders"}, lost, cancel)
	defer stop()
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("partition work was not cancelled after the lease was lost")
	}
	if err := <-lost; !errors.Is(err, checkpoint.ErrLeaseLost) {
		t.Fatalf("lost = %v", err)
	}
}

type blockingSink struct {
	entered chan struct{}
	resume  chan struct{}
}

func (s *blockingSink) Write(ctx context.Context, records []sink.Record) (int, error) {
	close(s.entered)
	<-s.resume
	return 0, nil
}

func (s *blockingSink) Close(ctx context.Context) error { return nil }

func TestStaleWorkerCannotCommitAfterNewOwnerClaims(t *testing.T) {
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LogLevel = "error"
	cfg.LogOutputs = []string{filepath.Join(cfg.Dir, "etcd.log")}
	local := url.URL{Scheme: "http", Host: "127.0.0.1:0"}
	cfg.ListenClientUrls = []url.URL{local}
	cfg.AdvertiseClientUrls = []url.URL{local}
	cfg.ListenPeerUrls = []url.URL{local}
	cfg.AdvertisePeerUrls = []url.URL{local}
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)
	e, err := embed.StartEtcd(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.Close)
	<-e.Server.ReadyNotify()
	endpoint := "http://" + e.Clients[0].Addr().String()
	client, err := clientv3.New(clientv3.Config{Endpoints: []string{endpoint}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	store, err := checkpoint.NewEtcdStore(config.Config{
		Etcd:    config.EtcdConfig{Endpoints: []string{endpoint}},
		Offsets: config.OffsetConfig{Backend: "etcd", LeaseTTLSeconds: 30, KeyPrefix: "processors"},
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	stale, err := store.ClaimLease(ctx, "orders", 0, "worker-a")
	if err != nil {
		t.Fatal(err)
	}
	writer := &blockingSink{entered: make(chan struct{}), resume: make(chan struct{})}
	p := &Processor{
		decode:         &testDecoder{records: map[string][]decoder.Record{"segment-0": {{Topic: "orders", Offset: 0}}}},
		store:          store,
		sink:           writer,
		mappingByTopic: ordersMapping,
	}
	work := partitionWork{topic: "orders", segments: []discovery.SegmentRef{{Topic: "orders", SegmentKey: "segment-0"}}}
	done := make(chan error, 1)
	go func() { done <- p.processPartition(ctx, work, stale, make(chan error)) }()

	<-writer.entered
	if _, err := client.Revoke(ctx, clientv3.LeaseID(stale.LeaseID)); err != nil {
		t.Fatal(err)
	}
	current, err := store.ClaimLease(ctx, "orders", 0, "worker-b")
	if err != nil {
		t.Fatal(err)
	}
	close(writer.resume)
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	state, err := store.LoadOffset(ctx, "orders", 0)
	if err != nil {
		t.Fatal(err)
	}
	if state.Offset != -1 {
		t.Fatalf("stale worker committed offset %d", state.Offset)
	}
	if err := store.CommitOffset(ctx, current, checkpoint.OffsetState{Topic: "orders", Offset: 0}); err != nil {
		t.Fatalf("new owner commit: %v", err)
	}
}

type partitionRenewStore struct {
	testStore
	lost int32
}

func (s *partitionRenewStore) RenewLease(ctx context.Context, lease checkpoint.Lease) error {
	if lease.Partition == s.lost {
		return checkpoint.ErrLeaseLost
	}
	return nil
}

type blockingValidator struct{ mode schema.Mode }

func (v blockingValidator) Mode() schema.Mode { return v.mode }

func (v blockingValidator) Validate(ctx context.Context, topic string, payload []byte) error {
	if string(payload) != "block" {
		return nil
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestLeaseLossDuringValidationKeepsOtherPartitionsRunning(t *testing.T) {
	original := leaseRenewInterval
	leaseRenewInterval = time.Millisecond
	t.Cleanup(func() { leaseRenewInterval = original })
	for _, mode := range []schema.Mode{schema.ModeStrict, schema.ModeLenient} {
		t.Run(string(mode), func(t *testing.T) {
			store := &partitionRenewStore{lost: 0}
			writer := &testSink{writes: make(chan struct{}, 2)}
			p := &Processor{
				discover: &testLister{segments: []discovery.SegmentRef{
					{Topic: "orders", Partition: 0, SegmentKey: "segment-0"},
					{Topic: "orders", Partition: 1, SegmentKey: "segment-1"},
				}},
				decode: &testDecoder{records: map[string][]decoder.Record{
					"segment-0": {{Topic: "orders", Partition: 0, Offset: 0, Value: []byte("block")}},
					"segment-1": {{Topic: "orders", Partition: 1, Offset: 0, Value: []byte("ok")}},
				}},
				store:          store,
				sink:           writer,
				validator:      blockingValidator{mode: mode},
				mappingByTopic: ordersMapping,
			}
			if err := p.poll(context.Background(), "worker"); err != nil {
				t.Fatalf("poll stopped on lease loss: %v", err)
			}
			if len(writer.all) != 1 || writer.all[0].Partition != 1 {
				t.Fatalf("writes = %+v", writer.all)
			}
			if _, ok := store.offsets[offsetKey("orders", 0)]; ok {
				t.Fatalf("offset committed for unvalidated partition: %v", store.offsets)
			}
			if off, ok := store.offsets[offsetKey("orders", 1)]; !ok || off != 0 {
				t.Fatalf("offsets = %v", store.offsets)
			}
		})
	}
}
