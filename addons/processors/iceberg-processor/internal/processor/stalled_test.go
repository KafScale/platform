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
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"testing"

	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/checkpoint"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/decoder"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/discovery"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/metrics"
	"github.com/aws/smithy-go"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func stalledSeries(t *testing.T) map[string]float64 {
	t.Helper()
	ch := make(chan prometheus.Metric, 64)
	metrics.PartitionStalled.Collect(ch)
	close(ch)
	out := map[string]float64{}
	for m := range ch {
		var d dto.Metric
		if err := m.Write(&d); err != nil {
			t.Fatal(err)
		}
		key := ""
		for _, label := range d.Label {
			key += label.GetName() + "=" + label.GetValue() + " "
		}
		out[strings.TrimSpace(key)] = d.GetGauge().GetValue()
	}
	return out
}

func stalledValue(t *testing.T, series string) float64 {
	t.Helper()
	return stalledSeries(t)[series]
}

type failingDecoder struct {
	testDecoder
	fail func(segmentKey string, attempt int) error
	n    map[string]int
}

func (d *failingDecoder) Decode(ctx context.Context, segmentKey, indexKey, topic string, partition int32) ([]decoder.Record, error) {
	d.mu.Lock()
	if d.n == nil {
		d.n = map[string]int{}
	}
	d.n[segmentKey]++
	attempt := d.n[segmentKey]
	d.mu.Unlock()
	if err := d.fail(segmentKey, attempt); err != nil {
		return nil, err
	}
	return d.testDecoder.Decode(ctx, segmentKey, indexKey, topic, partition)
}

func newStalledProcessor(lister *testLister, store *testStore, dec decoder.Decoder) *Processor {
	return &Processor{discover: lister, decode: dec, store: store, sink: &testSink{writes: make(chan struct{}, 8)}, mappingByTopic: ordersMapping}
}

func alwaysFail(string, int) error {
	return errors.New("decompress gzip batch at offset 0: corrupt input")
}

func TestStalledGaugeUsesTheSegmentTopicWhenAnotherPodTakesAReCreatedTopic(t *testing.T) {
	metrics.PartitionStalled.Reset()
	seg := discovery.SegmentRef{Topic: "orders", StorageTopic: "orders@2", Partition: 0, BaseOffset: 0, SegmentKey: "orders@2/0/segment-0"}
	lister := &testLister{segments: []discovery.SegmentRef{seg}}
	store := &testStore{}
	p := newStalledProcessor(lister, store, &failingDecoder{fail: alwaysFail})
	if err := p.poll(context.Background(), "worker"); err != nil {
		t.Fatal(err)
	}
	if got := stalledSeries(t); got["partition=0 topic=orders"] != 1 || len(got) != 1 {
		t.Fatalf("series after the failure: %v", got)
	}

	store.claimErr = map[string]error{offsetKey("orders@2", 0): checkpoint.ErrLeaseHeld}
	if err := p.poll(context.Background(), "worker"); err != nil {
		t.Fatal(err)
	}
	got := stalledSeries(t)
	if got["partition=0 topic=orders"] != 0 {
		t.Fatalf("orders/0 stays stalled after the lease moved: %v", got)
	}
	for series := range got {
		if strings.Contains(series, "orders@2") {
			t.Fatalf("stray series for the storage topic: %v", got)
		}
	}
	if len(p.decodeFailures) != 0 {
		t.Fatalf("failures kept after the lease moved: %v", p.decodeFailures)
	}
}

func TestStalledGaugeClearsWhenTheStalledSegmentExpiresOrTheTopicIsDeleted(t *testing.T) {
	metrics.PartitionStalled.Reset()
	seg := discovery.SegmentRef{Topic: "orders", Partition: 0, BaseOffset: 0, SegmentKey: "segment-0"}
	lister := &testLister{segments: []discovery.SegmentRef{seg}}
	p := newStalledProcessor(lister, &testStore{}, &failingDecoder{fail: alwaysFail})
	if err := p.poll(context.Background(), "worker"); err != nil {
		t.Fatal(err)
	}
	if got := stalledValue(t, "partition=0 topic=orders"); got != 1 {
		t.Fatalf("gauge %v, want 1", got)
	}
	lister.segments = nil
	if err := p.poll(context.Background(), "worker"); err != nil {
		t.Fatal(err)
	}
	if got := stalledValue(t, "partition=0 topic=orders"); got != 0 {
		t.Fatalf("gauge %v after the segment vanished, want 0", got)
	}
	if len(p.decodeFailures) != 0 {
		t.Fatalf("failures kept: %v", p.decodeFailures)
	}
}

func TestStalledGaugeStaysSetWhileAnotherGenerationOfTheTopicIsStalled(t *testing.T) {
	metrics.PartitionStalled.Reset()
	first := discovery.SegmentRef{Topic: "orders", StorageTopic: "orders", Partition: 0, SegmentKey: "orders/0/segment-0"}
	second := discovery.SegmentRef{Topic: "orders", StorageTopic: "orders@2", Partition: 0, SegmentKey: "orders@2/0/segment-0"}
	lister := &testLister{segments: []discovery.SegmentRef{first, second}}
	p := newStalledProcessor(lister, &testStore{}, &failingDecoder{fail: alwaysFail})
	if err := p.poll(context.Background(), "worker"); err != nil {
		t.Fatal(err)
	}
	lister.segments = []discovery.SegmentRef{second}
	if err := p.poll(context.Background(), "worker"); err != nil {
		t.Fatal(err)
	}
	if got := stalledValue(t, "partition=0 topic=orders"); got != 1 {
		t.Fatalf("gauge %v while one generation is still stalled, want 1", got)
	}
	lister.segments = nil
	if err := p.poll(context.Background(), "worker"); err != nil {
		t.Fatal(err)
	}
	if got := stalledValue(t, "partition=0 topic=orders"); got != 0 {
		t.Fatalf("gauge %v, want 0", got)
	}
}

type requestIDError struct{ code string }

func (e requestIDError) Error() string                 { return e.code }
func (e requestIDError) ErrorCode() string             { return e.code }
func (e requestIDError) ErrorMessage() string          { return e.code }
func (e requestIDError) ErrorFault() smithy.ErrorFault { return smithy.FaultServer }

func TestDecodeFailureLogIgnoresChangingRequestIDs(t *testing.T) {
	metrics.PartitionStalled.Reset()
	seg := discovery.SegmentRef{Topic: "orders", Partition: 0, BaseOffset: 0, SegmentKey: "segment-0"}
	lister := &testLister{segments: []discovery.SegmentRef{seg}}
	dec := &failingDecoder{fail: func(key string, attempt int) error {
		switch {
		case attempt <= 5:
			return fmt.Errorf("get segment-0: operation error S3: GetObject, https response error StatusCode: 403, RequestID: REQ%04d, HostID: host%04d, api error AccessDenied: %w", attempt, attempt, requestIDError{code: "AccessDenied"})
		case attempt <= 8:
			return fmt.Errorf("decompress gzip batch at offset 0: corrupt input")
		}
		return nil
	}, testDecoder: testDecoder{records: map[string][]decoder.Record{"segment-0": {{Topic: "orders", Partition: 0, Offset: 0}}}}}
	p := newStalledProcessor(lister, &testStore{}, dec)
	var logs bytes.Buffer
	log.SetOutput(&logs)
	defer log.SetOutput(os.Stderr)
	for i := 0; i < 8; i++ {
		if err := p.poll(context.Background(), "worker"); err != nil {
			t.Fatal(err)
		}
	}
	if n := strings.Count(logs.String(), "segment=segment-0 failed"); n != 2 {
		t.Fatalf("logged %d failures for 5 download errors then 3 decode errors, want 2:\n%s", n, logs.String())
	}
	if err := p.poll(context.Background(), "worker"); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "segment=segment-0 succeeded after earlier failures") {
		t.Fatalf("recovery not logged:\n%s", logs.String())
	}
	if got := stalledValue(t, "partition=0 topic=orders"); got != 0 {
		t.Fatalf("gauge %v after recovery", got)
	}
}

func TestFailureClassIsStableAcrossAttempts(t *testing.T) {
	a := fmt.Errorf("RequestID: A: %w", requestIDError{code: "NoSuchKey"})
	b := fmt.Errorf("RequestID: B: %w", requestIDError{code: "NoSuchKey"})
	if failureClass(a) != failureClass(b) || failureClass(a) != "s3 NoSuchKey" {
		t.Fatalf("%q %q", failureClass(a), failureClass(b))
	}
	if got := failureClass(errors.New("decompress zstd batch at offset 3: corrupt")); got != "decode" {
		t.Fatalf("%q", got)
	}
	if got := failureClass(fmt.Errorf("read body: %w", context.DeadlineExceeded)); got != "transport" {
		t.Fatalf("%q", got)
	}
}

func TestStalledGaugeClearsWhenAnotherPodCommittedPastTheFailedSegment(t *testing.T) {
	metrics.PartitionStalled.Reset()
	first := discovery.SegmentRef{Topic: "orders", Partition: 0, BaseOffset: 0, SegmentKey: "segment-0"}
	second := discovery.SegmentRef{Topic: "orders", Partition: 0, BaseOffset: 10, SegmentKey: "segment-1"}
	lister := &testLister{segments: []discovery.SegmentRef{first, second}}
	store := &testStore{}
	p := newStalledProcessor(lister, store, &failingDecoder{
		fail: func(key string, attempt int) error {
			if key == "segment-0" {
				return alwaysFail(key, attempt)
			}
			return nil
		},
		testDecoder: testDecoder{records: map[string][]decoder.Record{
			"segment-0": {{Topic: "orders", Partition: 0, Offset: 0}},
			"segment-1": {{Topic: "orders", Partition: 0, Offset: 10}},
		}},
	})
	if err := p.poll(context.Background(), "worker"); err != nil {
		t.Fatal(err)
	}
	if got := stalledValue(t, "partition=0 topic=orders"); got != 1 {
		t.Fatalf("gauge %v after the first failure, want 1", got)
	}
	if _, ok := p.decodeFailures["segment-0"]; !ok {
		t.Fatal("expected a failure entry for segment-0")
	}

	store.mu.Lock()
	if store.offsets == nil {
		store.offsets = map[string]int64{}
	}
	store.offsets[offsetKey("orders", 0)] = 9
	store.mu.Unlock()
	if err := p.poll(context.Background(), "worker"); err != nil {
		t.Fatal(err)
	}
	if _, ok := p.decodeFailures["segment-0"]; ok {
		t.Fatalf("failure entry kept after the checkpoint moved past the segment: %v", p.decodeFailures)
	}
	if got := stalledValue(t, "partition=0 topic=orders"); got != 0 {
		t.Fatalf("gauge %v after another pod committed past the segment, want 0", got)
	}
}

func TestStalledGaugeClearsWhenARememberedSegmentEndsAtTheCommittedOffset(t *testing.T) {
	metrics.PartitionStalled.Reset()
	seg := discovery.SegmentRef{Topic: "orders", Partition: 0, BaseOffset: 0, SegmentKey: "segment-0"}
	lister := &testLister{segments: []discovery.SegmentRef{seg}}
	store := &testStore{}
	p := newStalledProcessor(lister, store, &failingDecoder{fail: alwaysFail})
	if err := p.poll(context.Background(), "worker"); err != nil {
		t.Fatal(err)
	}
	p.segmentEnd = map[string]int64{"segment-0": 4}
	store.mu.Lock()
	if store.offsets == nil {
		store.offsets = map[string]int64{}
	}
	store.offsets[offsetKey("orders", 0)] = 4
	store.mu.Unlock()
	if err := p.poll(context.Background(), "worker"); err != nil {
		t.Fatal(err)
	}
	if len(p.decodeFailures) != 0 {
		t.Fatalf("failure entry kept: %v", p.decodeFailures)
	}
	if got := stalledValue(t, "partition=0 topic=orders"); got != 0 {
		t.Fatalf("gauge %v, want 0", got)
	}
}
