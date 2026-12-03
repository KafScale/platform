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
	"net/http/httptest"
	"strings"
	"sync"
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
	if failed := h.flushAllLogs(context.Background()); failed != 0 {
		t.Fatalf("%d logs failed to flush", failed)
	}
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
	if failed := h.flushAllLogs(context.Background()); failed != 1 {
		t.Fatalf("expected one failed log, got %d", failed)
	}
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

func TestShutdownFlushTimeoutFromEnv(t *testing.T) {
	cases := map[string]time.Duration{"": 20 * time.Second, "45": 45 * time.Second, "0": 20 * time.Second, "-1": 20 * time.Second}
	for value, want := range cases {
		t.Setenv("KAFSCALE_SHUTDOWN_FLUSH_TIMEOUT_SECONDS", value)
		if got := shutdownFlushTimeoutFromEnv(testLogger()); got != want {
			t.Fatalf("value %q gave %v, want %v", value, got, want)
		}
	}
}

func TestShutdownFlushRunsAfterInFlightRequestsFinish(t *testing.T) {
	s3 := newCountingS3("orders")
	h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
	t.Cleanup(h.coordinator.Stop)
	h.s3 = s3
	h.logConfig.Buffer.MaxBytes = 1 << 20
	h.logConfig.Buffer.FlushInterval = time.Hour
	produceAcksZero(t, h, "orders")
	var uploadsWhenDrained int32 = -1
	wait := func() {
		produceAcksZero(t, h, "orders")
		uploadsWhenDrained = s3.uploads["orders"].Load()
	}
	drained, failed := h.shutdownFlush(wait, 10*time.Second, 10*time.Second)
	if !drained || failed != 0 {
		t.Fatalf("drained %v, failed %d", drained, failed)
	}
	if uploadsWhenDrained != 0 {
		t.Fatalf("flushed %d segments before the drain finished", uploadsWhenDrained)
	}
	if got := h.logs["orders"][0].BufferedHighWatermark(); got != 2 {
		t.Fatalf("high watermark %d, want both records", got)
	}
	if s3.uploads["orders"].Load() != 1 {
		t.Fatalf("expected one flush covering both records, got %d", s3.uploads["orders"].Load())
	}
}

func TestShutdownFlushStillFlushesWhenTheDrainTimesOut(t *testing.T) {
	s3 := newCountingS3("orders")
	h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
	t.Cleanup(h.coordinator.Stop)
	h.s3 = s3
	h.logConfig.Buffer.MaxBytes = 1 << 20
	h.logConfig.Buffer.FlushInterval = time.Hour
	produceAcksZero(t, h, "orders")
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	drained, failed := h.shutdownFlush(func() { <-release }, time.Millisecond, 10*time.Second)
	if drained || failed != 0 {
		t.Fatalf("drained %v, failed %d", drained, failed)
	}
	if s3.uploads["orders"].Load() != 1 {
		t.Fatal("buffered record was not flushed after the drain timed out")
	}
}

type barrierS3 struct {
	*storage.MemoryS3Client
	need    int32
	current atomic.Int32
	peak    atomic.Int32
	reached chan struct{}
	once    sync.Once
}

func (s *barrierS3) UploadSegment(ctx context.Context, key string, body []byte) error {
	now := s.current.Add(1)
	defer s.current.Add(-1)
	for {
		peak := s.peak.Load()
		if now <= peak || s.peak.CompareAndSwap(peak, now) {
			break
		}
	}
	if now >= s.need {
		s.once.Do(func() { close(s.reached) })
	}
	select {
	case <-s.reached:
	case <-ctx.Done():
		return ctx.Err()
	}
	return s.MemoryS3Client.UploadSegment(ctx, key, body)
}

func TestFlushAllLogsFlushesInParallelWithABound(t *testing.T) {
	original := shutdownFlushParallelism
	shutdownFlushParallelism = 3
	t.Cleanup(func() { shutdownFlushParallelism = original })
	s3 := &barrierS3{MemoryS3Client: storage.NewMemoryS3Client(), need: 3, reached: make(chan struct{})}
	h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
	t.Cleanup(h.coordinator.Stop)
	cfg := storage.PartitionLogConfig{
		Buffer:  storage.WriteBufferConfig{MaxBytes: 1 << 20, FlushInterval: time.Hour},
		Segment: storage.SegmentWriterConfig{IndexIntervalMessages: 1},
	}
	h.logs = map[string]map[int32]*storage.PartitionLog{}
	for i := 0; i < 6; i++ {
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
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if failed := h.flushAllLogs(ctx); failed != 0 {
		t.Fatalf("%d logs failed to flush", failed)
	}
	if s3.peak.Load() != 3 {
		t.Fatalf("peak concurrency %d, want exactly the bound of 3", s3.peak.Load())
	}
}

func TestHandoverFlushFailureIsCounted(t *testing.T) {
	s3 := newCountingS3("orders")
	h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
	t.Cleanup(h.coordinator.Stop)
	h.s3 = s3
	h.logConfig.Buffer.MaxBytes = 1 << 20
	h.logConfig.Buffer.FlushInterval = time.Hour
	produceAcksZero(t, h, "orders")
	s3.conflict.Store(true)
	released := 0
	cachedLog(h, "orders").DrainAndRelease(context.Background(), func() { released++ })
	if released != 1 || h.handoverFlushFailures.Load() != 1 {
		t.Fatalf("released %d times, failures %d", released, h.handoverFlushFailures.Load())
	}
	rec := httptest.NewRecorder()
	h.metricsHandler(rec, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(rec.Body.String(), "kafscale_broker_handover_flush_failures_total 1\n") {
		t.Fatal("handover failure counter missing from the metrics output")
	}
}
