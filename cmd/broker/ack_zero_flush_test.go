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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/pkg/metadata"
	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/KafScale/platform/v2/pkg/storage"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestAcksZeroRecordsBecomeVisibleOnFlushInterval(t *testing.T) {
	ctx := context.Background()
	h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
	t.Cleanup(h.coordinator.Stop)
	h.logConfig.Buffer.MaxBytes = 1 << 20
	h.logConfig.Buffer.FlushInterval = 10 * time.Millisecond
	req := &kmsg.ProduceRequest{Version: 9, Acks: 0, TimeoutMillis: 1000, Topics: []kmsg.ProduceRequestTopic{{Topic: "orders", Partitions: []kmsg.ProduceRequestTopicPartition{{Records: timestampBatchBytes(1000, 0)}}}}}
	wire, err := h.handleProduce(ctx, &protocol.RequestHeader{APIVersion: 9}, req)
	if err != nil || wire != nil {
		t.Fatalf("acks=0 produce: %v %v", wire, err)
	}
	highWatermark := func() int64 {
		fetch := kmsg.NewPtrFetchRequest()
		fetch.IsolationLevel, fetch.MaxBytes = 1, 1<<20
		fetch.Topics = []kmsg.FetchRequestTopic{{Topic: "orders", Partitions: []kmsg.FetchRequestTopicPartition{{PartitionMaxBytes: 1 << 20}}}}
		fetched, _, err := h.fetchResponseOnce(ctx, &protocol.RequestHeader{APIVersion: 4}, fetch)
		if err != nil {
			t.Fatal(err)
		}
		return fetched.Topics[0].Partitions[0].HighWatermark
	}
	deadline := time.After(10 * time.Second)
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for highWatermark() != 1 {
		select {
		case <-deadline:
			t.Fatal("acks=0 record never became visible")
		case <-tick.C:
		}
	}
}

type countingS3 struct {
	*storage.MemoryS3Client
	conflict atomic.Bool
	uploads  map[string]*atomic.Int32
}

func newCountingS3(topics ...string) *countingS3 {
	s := &countingS3{MemoryS3Client: storage.NewMemoryS3Client(), uploads: map[string]*atomic.Int32{}}
	for _, topic := range topics {
		s.uploads[topic] = &atomic.Int32{}
	}
	return s
}

func (s *countingS3) UploadSegment(ctx context.Context, key string, body []byte) error {
	if s.conflict.Load() {
		return storage.ErrPreconditionFailed
	}
	if err := s.MemoryS3Client.UploadSegment(ctx, key, body); err != nil {
		return err
	}
	for topic, count := range s.uploads {
		if strings.Contains(key, "/"+topic+"/") {
			count.Add(1)
		}
	}
	return nil
}

func produceAcksZero(t *testing.T, h *handler, topic string) {
	t.Helper()
	req := &kmsg.ProduceRequest{Version: 9, Acks: 0, TimeoutMillis: 1000, Topics: []kmsg.ProduceRequestTopic{{Topic: topic, Partitions: []kmsg.ProduceRequestTopicPartition{{Records: timestampBatchBytes(1000, 0)}}}}}
	wire, err := h.handleProduce(context.Background(), &protocol.RequestHeader{APIVersion: 9}, req)
	if err != nil || wire != nil {
		t.Fatalf("acks=0 produce: %v %v", wire, err)
	}
}

func waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	deadline := time.After(10 * time.Second)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for !done() {
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for %s", what)
		case <-tick.C:
		}
	}
}

func cachedLog(h *handler, topic string) *storage.PartitionLog {
	h.logMu.Lock()
	defer h.logMu.Unlock()
	return h.logs[topic][0]
}

func twoTopicMetadata() metadata.ClusterMetadata {
	meta := defaultMetadata()
	extra := meta.Topics[0]
	name := "sentinel"
	extra.Topic = &name
	meta.Topics = append(meta.Topics, extra)
	return meta
}

func TestScheduledFlushConflictEvictsFencedHandle(t *testing.T) {
	s3 := newCountingS3()
	h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
	t.Cleanup(h.coordinator.Stop)
	h.s3 = s3
	h.logConfig.Buffer.MaxBytes = 1 << 20
	h.logConfig.Buffer.FlushInterval = 5 * time.Millisecond
	s3.conflict.Store(true)
	produceAcksZero(t, h, "orders")
	waitFor(t, "fenced handle eviction", func() bool { return cachedLog(h, "orders") == nil })
	s3.conflict.Store(false)
	if _, err := h.getPartitionLog(context.Background(), "orders", 0); err != nil {
		t.Fatalf("log could not be reloaded: %v", err)
	}
}

func TestEvictPartitionLogOnlyRemovesTheSameHandle(t *testing.T) {
	h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
	t.Cleanup(h.coordinator.Stop)
	current, err := h.getPartitionLog(context.Background(), "orders", 0)
	if err != nil {
		t.Fatal(err)
	}
	stale := storage.NewPartitionLog("default", "orders", 0, 0, storage.NewMemoryS3Client(), nil, storage.PartitionLogConfig{}, nil, nil, nil)
	h.dropConflictingPartitionLog("orders", 0, stale)
	if cachedLog(h, "orders") != current {
		t.Fatal("a stale handle evicted the current log")
	}
	h.evictPartitionLog("orders", 0, current)
	if cachedLog(h, "orders") != nil {
		t.Fatal("the current handle was not evicted")
	}
}

func assertNoFlushAfterDrop(t *testing.T, s3 *countingS3, drop func(h *handler)) {
	t.Helper()
	h := newTestHandler(metadata.NewInMemoryStore(twoTopicMetadata()))
	t.Cleanup(h.coordinator.Stop)
	h.s3 = s3
	h.logConfig.Buffer.MaxBytes = 1 << 20
	h.logConfig.Buffer.FlushInterval = 20 * time.Millisecond
	produceAcksZero(t, h, "orders")
	drop(h)
	produceAcksZero(t, h, "sentinel")
	waitFor(t, "the sentinel flush", func() bool { return s3.uploads["sentinel"].Load() > 0 })
	if s3.uploads["orders"].Load() != 0 {
		t.Fatal("a dropped log still flushed")
	}
}

func TestDropTopicLogsStopsPendingFlush(t *testing.T) {
	assertNoFlushAfterDrop(t, newCountingS3("orders", "sentinel"), func(h *handler) { h.dropTopicLogs("orders") })
}

func TestDropPartitionLogStopsPendingFlush(t *testing.T) {
	assertNoFlushAfterDrop(t, newCountingS3("orders", "sentinel"), func(h *handler) { h.dropPartitionLog("orders", 0, 0) })
}

func TestDropPartitionLogIgnoresOtherTokens(t *testing.T) {
	h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
	t.Cleanup(h.coordinator.Stop)
	current, err := h.getPartitionLog(context.Background(), "orders", 0)
	if err != nil {
		t.Fatal(err)
	}
	h.dropPartitionLog("orders", 0, 7)
	if cachedLog(h, "orders") != current {
		t.Fatal("a log for another token was dropped")
	}
}

func TestFlushAllLogsMakesBufferedRecordsDurable(t *testing.T) {
	s3 := newCountingS3("orders")
	h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
	t.Cleanup(h.coordinator.Stop)
	h.s3 = s3
	h.logConfig.Buffer.MaxBytes = 1 << 20
	h.logConfig.Buffer.FlushInterval = time.Hour
	produceAcksZero(t, h, "orders")
	if s3.uploads["orders"].Load() != 0 {
		t.Fatal("record flushed before shutdown")
	}
	h.flushAllLogs(context.Background())
	if s3.uploads["orders"].Load() != 1 {
		t.Fatal("buffered record was not flushed on shutdown")
	}
}

func TestFlushAllLogsReportsFailures(t *testing.T) {
	s3 := newCountingS3("orders")
	h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
	t.Cleanup(h.coordinator.Stop)
	h.s3 = s3
	h.logConfig.Buffer.MaxBytes = 1 << 20
	h.logConfig.Buffer.FlushInterval = time.Hour
	produceAcksZero(t, h, "orders")
	s3.conflict.Store(true)
	h.flushAllLogs(context.Background())
	if s3.uploads["orders"].Load() != 0 {
		t.Fatal("failed flush uploaded a segment")
	}
}

func TestFlushIntervalFromEnv(t *testing.T) {
	cases := map[string]time.Duration{"": 500 * time.Millisecond, "250": 250 * time.Millisecond, "0": 500 * time.Millisecond, "-5": 500 * time.Millisecond}
	for value, want := range cases {
		t.Setenv("KAFSCALE_FLUSH_INTERVAL_MS", value)
		if got := flushIntervalFromEnv(testLogger()); got != want {
			t.Fatalf("value %q gave %v, want %v", value, got, want)
		}
	}
}
