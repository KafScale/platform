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

package main

import (
	"context"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/internal/testutil"
	"github.com/KafScale/platform/v2/pkg/metadata"
	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/KafScale/platform/v2/pkg/storage"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type stuckS3 struct {
	*storage.MemoryS3Client
	release chan struct{}
}

func (s *stuckS3) UploadSegment(ctx context.Context, key string, body []byte) error {
	<-s.release
	return s.MemoryS3Client.UploadSegment(ctx, key, body)
}

func handlerWithStuckLogs(t *testing.T, count int) *handler {
	t.Helper()
	s3 := &stuckS3{MemoryS3Client: storage.NewMemoryS3Client(), release: make(chan struct{})}
	t.Cleanup(func() { close(s3.release) })
	h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
	t.Cleanup(h.coordinator.Stop)
	cfg := storage.PartitionLogConfig{
		Buffer:  storage.WriteBufferConfig{MaxBytes: 1 << 20, FlushInterval: time.Hour},
		Segment: storage.SegmentWriterConfig{IndexIntervalMessages: 1},
	}
	h.logs = map[string]map[int32]*storage.PartitionLog{}
	for i := 0; i < count; i++ {
		topic := string(rune('a' + i))
		plog := storage.NewPartitionLog("default", topic, 0, 0, s3, nil, cfg, nil, nil, nil)
		batch, err := storage.NewRecordBatchFromBytes(testBatchBytes(0, 0, 1))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := plog.AppendBatches(context.Background(), []storage.RecordBatch{batch}, false); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(plog.Close)
		h.logs[topic] = map[int32]*storage.PartitionLog{0: plog}
	}
	return h
}

func TestFlushAllLogsReturnsAtItsDeadlineWhenStorageIsStuck(t *testing.T) {
	original := shutdownFlushParallelism
	shutdownFlushParallelism = 2
	t.Cleanup(func() { shutdownFlushParallelism = original })
	h := handlerWithStuckLogs(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	failed := h.flushAllLogs(ctx)
	if failed != 3 {
		t.Fatalf("failed %d, want all 3 counted as failed", failed)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("flushAllLogs took %s with a 30ms budget", elapsed)
	}
}

func TestShutdownFinishesWithinTheFlushBudgetWhenStorageIsSlow(t *testing.T) {
	h := handlerWithStuckLogs(t, 2)
	start := time.Now()
	drained, failed := h.shutdownFlush(func() {}, time.Second, 30*time.Millisecond)
	if !drained || failed != 2 {
		t.Fatalf("drained %v, failed %d", drained, failed)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("shutdown took %s with a 30ms flush budget", elapsed)
	}
}

func etcdBackedHandler(t *testing.T, ctx context.Context, s3 storage.S3Client) *handler {
	t.Helper()
	meta := defaultMetadata()
	meta.Brokers = []protocol.MetadataBroker{{NodeID: 0, Host: "broker-0", Port: 9092}, {NodeID: 1, Host: "broker-1", Port: 9092}}
	meta.Topics[0].Partitions[0].Leader = 1
	store, err := metadata.NewEtcdStore(ctx, meta, metadata.EtcdStoreConfig{Endpoints: testutil.StartEmbeddedEtcd(t)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	h := newHandler(store, s3, meta.Brokers[0], testLogger())
	t.Cleanup(h.coordinator.Stop)
	t.Cleanup(h.leaseManager.ReleaseAll)
	h.logConfig.Buffer.MaxBytes = 1 << 20
	h.logConfig.Buffer.FlushInterval = time.Hour
	return h
}

func TestHandoverCancelledByShutdownKeepsTheLeaseAndTheShutdownFlushWritesTheRecord(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	s3 := newCountingS3("orders")
	h := etcdBackedHandler(t, ctx, s3)
	shutdown, stop := context.WithCancel(context.Background())
	h.shutdown = shutdown
	produceAcksZero(t, h, "orders")
	if s3.uploads["orders"].Load() != 0 {
		t.Fatal("record flushed before the handover")
	}
	stop()
	h.leaseManager.Handover("orders", 0, time.Minute)
	if !h.leaseManager.Owns("orders", 0) {
		t.Fatal("a handover cancelled by shutdown released the lease")
	}
	if cachedLog(h, "orders") == nil {
		t.Fatal("a handover cancelled by shutdown dropped the log")
	}
	if _, failed := h.shutdownFlush(func() {}, time.Second, 10*time.Second); failed != 0 {
		t.Fatalf("shutdown flush failed %d logs", failed)
	}
	if s3.uploads["orders"].Load() != 1 {
		t.Fatal("the buffered record did not reach storage")
	}
	h.leaseManager.ReleaseAll()
	if h.leaseManager.Owns("orders", 0) {
		t.Fatal("ReleaseAll kept the lease")
	}
	if h.handoverFlushFailures.Load() != 0 {
		t.Fatal("a cancelled handover was counted as a flush failure")
	}
}

func TestProduceDuringShutdownTakesNoLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	h := etcdBackedHandler(t, ctx, storage.NewMemoryS3Client())
	h.shuttingDown.Store(true)
	req := &kmsg.ProduceRequest{Version: 9, Acks: -1, TimeoutMillis: 1000, Topics: []kmsg.ProduceRequestTopic{{Topic: "orders", Partitions: []kmsg.ProduceRequestTopicPartition{{Partition: 0, Records: timestampBatchBytes(1000, 0)}}}}}
	wire, err := h.handleProduce(ctx, &protocol.RequestHeader{APIVersion: 9}, req)
	if err != nil {
		t.Fatal(err)
	}
	p := decodeKmsgResponse(t, 9, wire, kmsg.NewPtrProduceResponse).Topics[0].Partitions[0]
	if p.ErrorCode != protocol.NOT_LEADER_OR_FOLLOWER {
		t.Fatalf("error code %d, want NOT_LEADER_OR_FOLLOWER", p.ErrorCode)
	}
	if h.leaseManager.Owns("orders", 0) {
		t.Fatal("a produce during shutdown took a partition lease")
	}
}

func TestShutdownContextDefaultsToBackground(t *testing.T) {
	h := &handler{}
	if h.shutdownContext().Err() != nil {
		t.Fatal("default shutdown context is already done")
	}
}

func TestRebalanceStopsOnceTheContextIsCancelled(t *testing.T) {
	endpoints := testutil.StartEmbeddedEtcd(t)
	h := rebalanceTestHandler(t, endpoints, true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	listening := func(context.Context, string) bool {
		cancel()
		return true
	}
	if got := h.rebalancePartitions(ctx, listening, time.Minute); got != 0 {
		t.Fatalf("released = %d after the context was cancelled, want 0", got)
	}
}

func TestProduceIsRejectedOnceShutdownStarts(t *testing.T) {
	s3 := newCountingS3("orders")
	h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
	t.Cleanup(h.coordinator.Stop)
	h.s3 = s3
	h.shuttingDown.Store(true)
	req := &kmsg.ProduceRequest{Version: 9, Acks: -1, TimeoutMillis: 1000, Topics: []kmsg.ProduceRequestTopic{{Topic: "orders", Partitions: []kmsg.ProduceRequestTopicPartition{{Records: timestampBatchBytes(1000, 0)}}}}}
	wire, err := h.handleProduce(context.Background(), &protocol.RequestHeader{APIVersion: 9}, req)
	if err != nil {
		t.Fatal(err)
	}
	p := decodeKmsgResponse(t, 9, wire, kmsg.NewPtrProduceResponse).Topics[0].Partitions[0]
	if p.ErrorCode != protocol.NOT_LEADER_OR_FOLLOWER {
		t.Fatalf("error code %d, want NOT_LEADER_OR_FOLLOWER", p.ErrorCode)
	}
	if s3.uploads["orders"].Load() != 0 || h.logs["orders"] != nil {
		t.Fatal("a produce during shutdown reached the log")
	}
}
