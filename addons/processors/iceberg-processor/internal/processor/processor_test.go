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

package processor

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/checkpoint"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/config"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/decoder"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/discovery"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/metrics"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/schema"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/sink"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestFilterRecords(t *testing.T) {
	records := []sink.Record{
		{Topic: "orders", Partition: 0, Offset: 10},
		{Topic: "orders", Partition: 0, Offset: 11},
		{Topic: "orders", Partition: 0, Offset: 12},
	}

	filtered := filterRecords(records, 10)
	if len(filtered) != 2 {
		t.Fatalf("expected 2 records, got %d", len(filtered))
	}
	if filtered[0].Offset != 11 || filtered[1].Offset != 12 {
		t.Fatalf("unexpected offsets: %d, %d", filtered[0].Offset, filtered[1].Offset)
	}

	filtered = filterRecords(records, 12)
	if len(filtered) != 0 {
		t.Fatalf("expected 0 records, got %d", len(filtered))
	}
}

type testStore struct {
	mu           sync.Mutex
	offsets      map[string]int64
	claimed      []checkpoint.Lease
	renewCalls   int32
	releaseCalls int32
	released     []checkpoint.Lease
	claimErr     map[string]error
}

func (s *testStore) ClaimLease(ctx context.Context, topic string, partition int32, ownerID string) (checkpoint.Lease, error) {
	if err := s.claimErr[offsetKey(topic, partition)]; err != nil {
		return checkpoint.Lease{}, err
	}
	lease := checkpoint.Lease{Topic: topic, Partition: partition, OwnerID: ownerID}
	s.mu.Lock()
	s.claimed = append(s.claimed, lease)
	s.mu.Unlock()
	return lease, nil
}

func (s *testStore) RenewLease(ctx context.Context, lease checkpoint.Lease) error {
	atomic.AddInt32(&s.renewCalls, 1)
	return nil
}

func (s *testStore) ReleaseLease(ctx context.Context, lease checkpoint.Lease) error {
	atomic.AddInt32(&s.releaseCalls, 1)
	s.mu.Lock()
	s.released = append(s.released, lease)
	s.mu.Unlock()
	return nil
}

func (s *testStore) LoadOffset(ctx context.Context, topic string, partition int32) (checkpoint.OffsetState, error) {
	key := offsetKey(topic, partition)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.offsets == nil {
		s.offsets = make(map[string]int64)
	}
	offset, ok := s.offsets[key]
	if !ok {
		offset = -1
	}
	return checkpoint.OffsetState{Topic: topic, Partition: partition, Offset: offset}, nil
}

func (s *testStore) CommitOffset(ctx context.Context, lease checkpoint.Lease, state checkpoint.OffsetState) error {
	key := offsetKey(state.Topic, state.Partition)
	s.mu.Lock()
	if s.offsets == nil {
		s.offsets = make(map[string]int64)
	}
	s.offsets[key] = state.Offset
	s.mu.Unlock()
	return nil
}

type testLister struct {
	segments []discovery.SegmentRef
}

func (l *testLister) ListCompleted(ctx context.Context) ([]discovery.SegmentRef, error) {
	return l.segments, nil
}

type testDecoder struct {
	mu      sync.Mutex
	records map[string][]decoder.Record
	calls   map[string]int
}

func (d *testDecoder) Decode(ctx context.Context, segmentKey string, indexKey string, topic string, partition int32) ([]decoder.Record, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.calls == nil {
		d.calls = map[string]int{}
	}
	d.calls[segmentKey]++
	return append([]decoder.Record(nil), d.records[segmentKey]...), nil
}

func (d *testDecoder) decoded(key string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls[key] > 0
}

type testSink struct {
	mu     sync.Mutex
	all    []sink.Record
	writes chan struct{}
}

func (s *testSink) Write(ctx context.Context, records []sink.Record) (int, error) {
	s.mu.Lock()
	s.all = append(s.all, records...)
	s.mu.Unlock()
	select {
	case s.writes <- struct{}{}:
	default:
	}
	return 0, nil
}

func (s *testSink) Close(ctx context.Context) error {
	return nil
}

func TestStartLeaseRenewal(t *testing.T) {
	originalInterval := leaseRenewInterval
	leaseRenewInterval = 10 * time.Millisecond
	t.Cleanup(func() {
		leaseRenewInterval = originalInterval
	})

	store := &testStore{}
	p := &Processor{store: store}

	leaseLost := make(chan error, 1)
	stop := p.startLeaseRenewal(context.Background(), checkpoint.Lease{Topic: "orders", Partition: 0}, leaseLost, func() {})
	time.Sleep(35 * time.Millisecond)
	stop()

	if atomic.LoadInt32(&store.renewCalls) == 0 {
		t.Fatalf("expected at least one lease renewal call")
	}
}

var ordersMapping = map[string]config.Mapping{"orders": {Topic: "orders", Table: "prod.orders", Lfs: config.LfsConfig{Mode: "off"}}}

func TestProcessorOneReplicaProcessesEveryPartition(t *testing.T) {
	segments := []discovery.SegmentRef{
		{Topic: "cli-events", Partition: 0, SegmentKey: "cli-0"},
		{Topic: "orders", Partition: 0, SegmentKey: "segment-0"},
		{Topic: "orders", Partition: 1, SegmentKey: "segment-1"},
	}
	records := map[string][]decoder.Record{
		"cli-0":     {{Topic: "cli-events", Partition: 0, Offset: 0}},
		"segment-0": {{Topic: "orders", Partition: 0, Offset: 10, Timestamp: 1}},
		"segment-1": {{Topic: "orders", Partition: 1, Offset: 20, Timestamp: 1}},
	}
	store := &testStore{}
	sinkWriter := &testSink{writes: make(chan struct{}, 2)}
	dec := &testDecoder{records: records}
	p := &Processor{
		cfg:            config.Config{Processor: config.ProcessorConfig{PollIntervalSeconds: 1}},
		discover:       &testLister{segments: segments},
		decode:         dec,
		store:          store,
		sink:           sinkWriter,
		mappingByTopic: ordersMapping,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()
	for range 2 {
		select {
		case <-sinkWriter.writes:
		case <-ctx.Done():
			t.Fatal("one replica did not process every partition")
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.offsets[offsetKey("orders", 0)] != 10 || store.offsets[offsetKey("orders", 1)] != 20 {
		t.Fatalf("offsets = %v", store.offsets)
	}
	for _, lease := range store.claimed {
		if lease.Topic == "cli-events" {
			t.Fatal("claimed a lease for an unmapped topic")
		}
	}
	if int(atomic.LoadInt32(&store.releaseCalls)) != len(store.claimed) {
		t.Fatalf("claims %d releases %d", len(store.claimed), atomic.LoadInt32(&store.releaseCalls))
	}
	if dec.decoded("cli-0") {
		t.Fatal("decoded a segment of an unmapped topic")
	}
	sinkWriter.mu.Lock()
	defer sinkWriter.mu.Unlock()
	for _, record := range sinkWriter.all {
		if record.Topic != "orders" {
			t.Fatalf("wrote unmapped topic %q", record.Topic)
		}
	}
}

func TestProcessPartitionSkipsSegmentsBeforeCommittedOffset(t *testing.T) {
	dec := &testDecoder{records: map[string][]decoder.Record{
		"segment-0":  {{Topic: "orders", Offset: 0}},
		"segment-10": {{Topic: "orders", Offset: 15}, {Topic: "orders", Offset: 16}},
	}}
	store := &testStore{offsets: map[string]int64{offsetKey("orders", 0): 15}}
	sinkWriter := &testSink{writes: make(chan struct{}, 1)}
	p := &Processor{decode: dec, store: store, sink: sinkWriter, mappingByTopic: ordersMapping}
	work := partitionWork{topic: "orders", segments: []discovery.SegmentRef{
		{Topic: "orders", BaseOffset: 0, SegmentKey: "segment-0"},
		{Topic: "orders", BaseOffset: 10, SegmentKey: "segment-10"},
	}}
	if err := p.processPartition(context.Background(), work, checkpoint.Lease{}, make(chan error)); err != nil {
		t.Fatal(err)
	}
	if dec.decoded("segment-0") {
		t.Fatal("decoded a segment that is fully committed")
	}
	if len(sinkWriter.all) != 1 || sinkWriter.all[0].Offset != 16 {
		t.Fatalf("writes = %+v", sinkWriter.all)
	}
}

func TestProcessPartitionStopsWhenLeaseIsLost(t *testing.T) {
	dec := &testDecoder{records: map[string][]decoder.Record{"segment-0": {{Topic: "orders", Offset: 0}}}}
	p := &Processor{decode: dec, store: &testStore{}, sink: &testSink{}, mappingByTopic: ordersMapping}
	lost := make(chan error, 1)
	lost <- fmt.Errorf("lease expired")
	work := partitionWork{topic: "orders", segments: []discovery.SegmentRef{{Topic: "orders", SegmentKey: "segment-0"}}}
	if err := p.processPartition(context.Background(), work, checkpoint.Lease{}, lost); err != nil {
		t.Fatal(err)
	}
	if dec.decoded("segment-0") {
		t.Fatal("kept processing after the lease was lost")
	}
}

func TestProcessPartitionStopsAtFailedSegment(t *testing.T) {
	dec := &testDecoder{records: map[string][]decoder.Record{
		"segment-0": {{Topic: "orders", Offset: 0}},
		"segment-1": {{Topic: "orders", Offset: 1}},
	}}
	store := &testStore{}
	p := &Processor{decode: dec, store: store, sink: &failingSink{}, mappingByTopic: ordersMapping}
	work := partitionWork{topic: "orders", segments: []discovery.SegmentRef{
		{Topic: "orders", BaseOffset: 0, SegmentKey: "segment-0"},
		{Topic: "orders", BaseOffset: 1, SegmentKey: "segment-1"},
	}}
	if err := p.processPartition(context.Background(), work, checkpoint.Lease{}, make(chan error)); err != nil {
		t.Fatal(err)
	}
	if dec.decoded("segment-1") {
		t.Fatal("moved past a segment that failed to write")
	}
	if _, ok := store.offsets[offsetKey("orders", 0)]; ok {
		t.Fatal("committed an offset after a failed write")
	}
}

type failingSink struct{}

func (failingSink) Write(ctx context.Context, records []sink.Record) (int, error) {
	return 0, fmt.Errorf("catalog unavailable")
}

func (failingSink) Close(ctx context.Context) error { return nil }

func offsetKey(topic string, partition int32) string {
	return fmt.Sprintf("%s:%d", topic, partition)
}

func TestProcessorCheckpointsRecreatedTopicByStorageName(t *testing.T) {
	segments := []discovery.SegmentRef{{Topic: "orders", StorageTopic: "orders@1", SegmentKey: "segment-0", IndexKey: "index-0"}}
	records := map[string][]decoder.Record{"segment-0": {
		{Topic: "orders", Partition: 0, Offset: 0, Timestamp: 1},
		{Topic: "orders", Partition: 0, Offset: 1, Timestamp: 1},
	}}
	store := &testStore{offsets: map[string]int64{offsetKey("orders", 0): 100}}
	sinkWriter := &testSink{writes: make(chan struct{}, 1)}
	p := &Processor{
		cfg:      config.Config{Processor: config.ProcessorConfig{PollIntervalSeconds: 1}},
		discover: &testLister{segments: segments},
		decode:   &testDecoder{records: records},
		store:    store,
		sink:     sinkWriter,

		mappingByTopic: ordersMapping,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()
	select {
	case <-sinkWriter.writes:
		cancel()
	case <-ctx.Done():
		t.Fatal("re-created topic records were not written")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.claimed[0].Topic != "orders@1" {
		t.Fatalf("lease claimed on %q", store.claimed[0].Topic)
	}
	if store.offsets[offsetKey("orders@1", 0)] != 1 || store.offsets[offsetKey("orders", 0)] != 100 {
		t.Fatalf("unexpected checkpoints %v", store.offsets)
	}
	sinkWriter.mu.Lock()
	defer sinkWriter.mu.Unlock()
	if len(sinkWriter.all) != 2 || sinkWriter.all[0].Topic != "orders" {
		t.Fatalf("unexpected writes %+v", sinkWriter.all)
	}
}

type changingGenerationLister struct{ polls int }

func (l *changingGenerationLister) ListCompleted(ctx context.Context) ([]discovery.SegmentRef, error) {
	l.polls++
	storageTopic := "orders"
	if l.polls > 1 {
		storageTopic = "orders@1"
	}
	return []discovery.SegmentRef{{Topic: "orders", StorageTopic: storageTopic, Partition: 0, SegmentKey: storageTopic}}, nil
}
func TestProcessorClaimsNewGenerationAfterTopicRecreate(t *testing.T) {
	store := &testStore{}
	writer := &testSink{writes: make(chan struct{}, 2)}
	p := &Processor{cfg: config.Config{Processor: config.ProcessorConfig{PollIntervalSeconds: 1}}, discover: &changingGenerationLister{}, decode: &testDecoder{records: map[string][]decoder.Record{"orders": {{Topic: "orders", Partition: 0, Offset: 0}}, "orders@1": {{Topic: "orders", Partition: 0, Offset: 0}}}}, store: store, sink: writer, mappingByTopic: ordersMapping}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()
	for range 2 {
		select {
		case <-writer.writes:
		case <-ctx.Done():
			t.Fatal("new generation was blocked by the retired lease")
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.claimed) != 2 || store.claimed[1].Topic != "orders@1" {
		t.Fatal(store.claimed)
	}
	if atomic.LoadInt32(&store.releaseCalls) != 2 {
		t.Fatal("retired lease was not released")
	}
}

func TestGroupByPartitionUsesCurrentGeneration(t *testing.T) {
	p := &Processor{mappingByTopic: ordersMapping}
	work := p.groupByPartition([]discovery.SegmentRef{
		{Topic: "orders", StorageTopic: "orders@2", Partition: 0, BaseOffset: 5, SegmentKey: "b"},
		{Topic: "orders", StorageTopic: "orders@2", Partition: 0, BaseOffset: 0, SegmentKey: "a"},
		{Topic: "orders", Partition: 1, SegmentKey: "c"},
	})
	if len(work) != 2 || work[0].topic != "orders" || work[0].partition != 1 || work[1].topic != "orders@2" {
		t.Fatalf("work = %+v", work)
	}
	if work[1].segments[0].SegmentKey != "a" || work[1].segments[1].SegmentKey != "b" {
		t.Fatalf("segments not in offset order: %+v", work[1].segments)
	}
}

func TestProcessPartitionDecodesCommittedSegmentOnce(t *testing.T) {
	dec := &testDecoder{records: map[string][]decoder.Record{"segment-0": {{Topic: "orders", Offset: 0}, {Topic: "orders", Offset: 1}}}}
	store := &testStore{}
	writer := &testSink{writes: make(chan struct{}, 1)}
	p := &Processor{decode: dec, store: store, sink: writer, mappingByTopic: ordersMapping}
	work := partitionWork{topic: "orders", segments: []discovery.SegmentRef{{Topic: "orders", SegmentKey: "segment-0"}}}
	for range 3 {
		if err := p.processPartition(context.Background(), work, checkpoint.Lease{}, make(chan error)); err != nil {
			t.Fatal(err)
		}
	}
	if dec.calls["segment-0"] != 1 {
		t.Fatalf("segment decoded %d times", dec.calls["segment-0"])
	}
	if len(writer.all) != 2 {
		t.Fatalf("writes = %+v", writer.all)
	}
	p.forgetSegments(nil)
	if len(p.segmentEnd) != 0 {
		t.Fatalf("segment ends kept for unlisted segments: %v", p.segmentEnd)
	}
}

type lossOnWriteSink struct{ lost chan error }

func (s lossOnWriteSink) Write(ctx context.Context, records []sink.Record) (int, error) {
	s.lost <- checkpoint.ErrLeaseLost
	return 0, nil
}

func (lossOnWriteSink) Close(ctx context.Context) error { return nil }

func TestProcessPartitionSkipsCommitWhenLeaseLostDuringWrite(t *testing.T) {
	dec := &testDecoder{records: map[string][]decoder.Record{"segment-0": {{Topic: "orders", Offset: 0}}}}
	store := &testStore{}
	lost := make(chan error, 1)
	p := &Processor{decode: dec, store: store, sink: lossOnWriteSink{lost: lost}, mappingByTopic: ordersMapping}
	work := partitionWork{topic: "orders", segments: []discovery.SegmentRef{{Topic: "orders", SegmentKey: "segment-0"}}}
	if err := p.processPartition(context.Background(), work, checkpoint.Lease{}, lost); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.offsets[offsetKey("orders", 0)]; ok {
		t.Fatal("committed an offset after the lease was lost")
	}
}

func runOnePoll(t *testing.T, store *testStore) *testSink {
	t.Helper()
	writer := &testSink{writes: make(chan struct{}, 2)}
	p := &Processor{
		discover: &testLister{segments: []discovery.SegmentRef{
			{Topic: "orders", Partition: 0, SegmentKey: "segment-0"},
			{Topic: "orders", Partition: 1, SegmentKey: "segment-1"},
		}},
		decode: &testDecoder{records: map[string][]decoder.Record{
			"segment-0": {{Topic: "orders", Partition: 0, Offset: 0}},
			"segment-1": {{Topic: "orders", Partition: 1, Offset: 0}},
		}},
		store:          store,
		sink:           writer,
		mappingByTopic: ordersMapping,
	}
	if err := p.poll(context.Background(), "worker"); err != nil {
		t.Fatal(err)
	}
	return writer
}

func TestPollSkipsPartitionHeldByAnotherPod(t *testing.T) {
	store := &testStore{claimErr: map[string]error{offsetKey("orders", 0): checkpoint.ErrLeaseHeld}}
	before := testutil.ToFloat64(metrics.ErrorsTotal.WithLabelValues("checkpoint"))
	writer := runOnePoll(t, store)
	if len(writer.all) != 1 || writer.all[0].Partition != 1 {
		t.Fatalf("writes = %+v", writer.all)
	}
	if len(store.released) != 1 || store.released[0].Partition != 1 {
		t.Fatalf("released = %+v", store.released)
	}
	if got := testutil.ToFloat64(metrics.ErrorsTotal.WithLabelValues("checkpoint")); got != before {
		t.Fatalf("held lease counted as error: %v -> %v", before, got)
	}
}

func TestPollCountsClaimFailures(t *testing.T) {
	store := &testStore{claimErr: map[string]error{offsetKey("orders", 0): fmt.Errorf("etcd unavailable")}}
	before := testutil.ToFloat64(metrics.ErrorsTotal.WithLabelValues("checkpoint"))
	writer := runOnePoll(t, store)
	if len(writer.all) != 1 || writer.all[0].Partition != 1 {
		t.Fatalf("writes = %+v", writer.all)
	}
	if got := testutil.ToFloat64(metrics.ErrorsTotal.WithLabelValues("checkpoint")); got != before+1 {
		t.Fatalf("claim failure not counted: %v -> %v", before, got)
	}
}

type rejectValidator struct{ bad map[string]bool }

func (v rejectValidator) Mode() schema.Mode { return schema.ModeLenient }

func (v rejectValidator) Validate(ctx context.Context, topic string, payload []byte) error {
	if v.bad[string(payload)] {
		return fmt.Errorf("bad payload: %w", schema.ErrInvalidRecord)
	}
	return nil
}

func TestProcessPartitionCommitsPastTrailingInvalidRecords(t *testing.T) {
	cases := map[string][]decoder.Record{
		"last invalid": {{Topic: "orders", Offset: 0, Value: []byte("ok")}, {Topic: "orders", Offset: 1, Value: []byte("bad")}},
		"all invalid":  {{Topic: "orders", Offset: 0, Value: []byte("bad")}, {Topic: "orders", Offset: 1, Value: []byte("bad")}},
	}
	for name, records := range cases {
		t.Run(name, func(t *testing.T) {
			dec := &testDecoder{records: map[string][]decoder.Record{"segment-0": records}}
			store := &testStore{}
			p := &Processor{decode: dec, store: store, sink: &testSink{writes: make(chan struct{}, 1)}, validator: rejectValidator{bad: map[string]bool{"bad": true}}, mappingByTopic: ordersMapping}
			work := partitionWork{topic: "orders", segments: []discovery.SegmentRef{{Topic: "orders", SegmentKey: "segment-0"}}}
			for range 3 {
				if err := p.processPartition(context.Background(), work, checkpoint.Lease{}, make(chan error)); err != nil {
					t.Fatal(err)
				}
			}
			if dec.calls["segment-0"] != 1 {
				t.Fatalf("segment decoded %d times", dec.calls["segment-0"])
			}
			if store.offsets[offsetKey("orders", 0)] != 1 {
				t.Fatalf("offsets = %v", store.offsets)
			}
		})
	}
}

func TestProcessPartitionCommitsWorkPartition(t *testing.T) {
	dec := &testDecoder{records: map[string][]decoder.Record{"segment-0": {{Topic: "orders", Partition: 7, Offset: 3}}}}
	store := &testStore{}
	p := &Processor{decode: dec, store: store, sink: &testSink{writes: make(chan struct{}, 1)}, mappingByTopic: ordersMapping}
	work := partitionWork{topic: "orders@1", partition: 2, segments: []discovery.SegmentRef{{Topic: "orders", SegmentKey: "segment-0"}}}
	if err := p.processPartition(context.Background(), work, checkpoint.Lease{}, make(chan error)); err != nil {
		t.Fatal(err)
	}
	if store.offsets[offsetKey("orders@1", 2)] != 3 || len(store.offsets) != 1 {
		t.Fatalf("offsets = %v", store.offsets)
	}
}

type cancelOnWriteSink struct{ cancel context.CancelFunc }

func (s cancelOnWriteSink) Write(ctx context.Context, records []sink.Record) (int, error) {
	s.cancel()
	return 0, ctx.Err()
}

func (cancelOnWriteSink) Close(ctx context.Context) error { return nil }

type cancelOnDecode struct{ cancel context.CancelFunc }

func (d cancelOnDecode) Decode(ctx context.Context, segmentKey string, indexKey string, topic string, partition int32) ([]decoder.Record, error) {
	d.cancel()
	return nil, ctx.Err()
}

func TestProcessPartitionCancelledWorkIsNotCountedAsError(t *testing.T) {
	work := partitionWork{topic: "orders", segments: []discovery.SegmentRef{{Topic: "orders", SegmentKey: "segment-0"}}}
	sinkBefore := testutil.ToFloat64(metrics.ErrorsTotal.WithLabelValues("sink"))
	decodeBefore := testutil.ToFloat64(metrics.ErrorsTotal.WithLabelValues("decode"))

	ctx, cancel := context.WithCancel(context.Background())
	store := &testStore{}
	p := &Processor{decode: &testDecoder{records: map[string][]decoder.Record{"segment-0": {{Topic: "orders", Offset: 0}}}}, store: store, sink: cancelOnWriteSink{cancel: cancel}, mappingByTopic: ordersMapping}
	if err := p.processPartition(ctx, work, checkpoint.Lease{}, make(chan error)); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.offsets[offsetKey("orders", 0)]; ok {
		t.Fatal("committed after a cancelled write")
	}

	ctx, cancel = context.WithCancel(context.Background())
	p = &Processor{decode: cancelOnDecode{cancel: cancel}, store: &testStore{}, sink: &testSink{}, mappingByTopic: ordersMapping}
	if err := p.processPartition(ctx, work, checkpoint.Lease{}, make(chan error)); err != nil {
		t.Fatal(err)
	}

	if got := testutil.ToFloat64(metrics.ErrorsTotal.WithLabelValues("sink")); got != sinkBefore {
		t.Fatalf("cancelled write counted as sink error: %v -> %v", sinkBefore, got)
	}
	if got := testutil.ToFloat64(metrics.ErrorsTotal.WithLabelValues("decode")); got != decodeBefore {
		t.Fatalf("cancelled decode counted as decode error: %v -> %v", decodeBefore, got)
	}
}

type flakyDecoder struct {
	testDecoder
	failing map[string]error
}

func (d *flakyDecoder) Decode(ctx context.Context, segmentKey string, indexKey string, topic string, partition int32) ([]decoder.Record, error) {
	records, _ := d.testDecoder.Decode(ctx, segmentKey, indexKey, topic, partition)
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.failing[segmentKey]; err != nil {
		return nil, err
	}
	return records, nil
}

func TestPollReportsAPartitionStalledOnAnUndecodableSegment(t *testing.T) {
	dec := &flakyDecoder{
		testDecoder: testDecoder{records: map[string][]decoder.Record{
			"segment-0": {{Topic: "orders", Partition: 0, Offset: 0}},
			"segment-1": {{Topic: "orders", Partition: 0, Offset: 1}},
			"segment-2": {{Topic: "orders", Partition: 0, Offset: 2}},
		}},
		failing: map[string]error{"segment-1": fmt.Errorf("decompress snappy batch at offset 1: corrupt input")},
	}
	store := &testStore{}
	writer := &testSink{writes: make(chan struct{}, 8)}
	p := &Processor{
		discover: &testLister{segments: []discovery.SegmentRef{
			{Topic: "orders", Partition: 0, BaseOffset: 0, SegmentKey: "segment-0"},
			{Topic: "orders", Partition: 0, BaseOffset: 1, SegmentKey: "segment-1"},
			{Topic: "orders", Partition: 0, BaseOffset: 2, SegmentKey: "segment-2"},
		}},
		decode:         dec,
		store:          store,
		sink:           writer,
		mappingByTopic: ordersMapping,
	}
	var logs bytes.Buffer
	log.SetOutput(&logs)
	defer log.SetOutput(os.Stderr)
	stalled := metrics.PartitionStalled.WithLabelValues("orders", "0")
	before := testutil.ToFloat64(metrics.ErrorsTotal.WithLabelValues("decode"))
	for i := 0; i < 2; i++ {
		if err := p.poll(context.Background(), "worker"); err != nil {
			t.Fatal(err)
		}
	}
	if got := testutil.ToFloat64(stalled); got != 1 {
		t.Fatalf("partition_stalled = %v, want 1", got)
	}
	if got := testutil.ToFloat64(metrics.ErrorsTotal.WithLabelValues("decode")); got != before+2 {
		t.Fatalf("decode errors %v -> %v, want +2", before, got)
	}
	if n := strings.Count(logs.String(), "segment=segment-1 failed"); n != 1 {
		t.Fatalf("logged %d times, want once:\n%s", n, logs.String())
	}
	if !strings.Contains(logs.String(), "topic=orders partition=0") || !strings.Contains(logs.String(), "stalled after offset 0") || !strings.Contains(logs.String(), "corrupt input") {
		t.Fatalf("log misses details: %s", logs.String())
	}
	if dec.decoded("segment-2") || len(writer.all) != 1 {
		t.Fatalf("moved past the undecodable segment: %+v", writer.all)
	}

	dec.mu.Lock()
	delete(dec.failing, "segment-1")
	dec.mu.Unlock()
	if err := p.poll(context.Background(), "worker"); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(stalled); got != 0 {
		t.Fatalf("partition_stalled = %v after recovery, want 0", got)
	}
	if len(writer.all) != 3 || store.offsets[offsetKey("orders", 0)] != 2 {
		t.Fatalf("writes %+v offsets %+v", writer.all, store.offsets)
	}
	if !strings.Contains(logs.String(), "segment=segment-1 succeeded after earlier failures") {
		t.Fatalf("recovery not logged: %s", logs.String())
	}
}

func TestPollClearsTheStalledGaugeWhenAnotherPodHoldsThePartition(t *testing.T) {
	metrics.PartitionStalled.WithLabelValues("orders", "0").Set(1)
	store := &testStore{claimErr: map[string]error{offsetKey("orders", 0): checkpoint.ErrLeaseHeld}}
	runOnePoll(t, store)
	if got := testutil.ToFloat64(metrics.PartitionStalled.WithLabelValues("orders", "0")); got != 0 {
		t.Fatalf("partition_stalled = %v, want 0", got)
	}
}
