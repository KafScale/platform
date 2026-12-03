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
	"context"
	"testing"

	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/checkpoint"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/config"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/decoder"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/discovery"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/metrics"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/sink"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

type skippingSink struct {
	testSink
	skip int
}

func (s *skippingSink) Write(ctx context.Context, records []sink.Record) (int, error) {
	if _, err := s.testSink.Write(ctx, records); err != nil {
		return 0, err
	}
	return min(s.skip, len(records)), nil
}

func runRequiredScenario(t *testing.T, records []decoder.Record, skip int) (*skippingSink, *testStore) {
	t.Helper()
	dec := &testDecoder{records: map[string][]decoder.Record{"segment-0": records}}
	store := &testStore{}
	out := &skippingSink{testSink: testSink{writes: make(chan struct{}, 1)}, skip: skip}
	mapping := map[string]config.Mapping{"orders": {Topic: "orders", Lfs: config.LfsConfig{Mode: "off"}, Schema: config.MappingSchemaConfig{Source: "registry"}}}
	p := &Processor{decode: dec, store: store, sink: out, mappingByTopic: mapping}
	work := partitionWork{topic: "orders", segments: []discovery.SegmentRef{{Topic: "orders", SegmentKey: "segment-0"}}}
	if err := p.processPartition(context.Background(), work, checkpoint.Lease{}, make(chan error)); err != nil {
		t.Fatal(err)
	}
	return out, store
}

func TestProcessPartitionCountsRecordsTheSinkSkipped(t *testing.T) {
	records := []decoder.Record{
		{Topic: "orders", Offset: 0, Value: []byte("hello")},
		{Topic: "orders", Offset: 1, Value: []byte(`{"order_id":1}`)},
		{Topic: "orders", Offset: 2, Value: []byte(`{"status":"paid"}`)},
	}
	missingBefore := testutil.ToFloat64(metrics.RecordsTotal.WithLabelValues("orders", "missing_required"))
	writtenBefore := testutil.ToFloat64(metrics.RecordsTotal.WithLabelValues("orders", "written"))
	out, store := runRequiredScenario(t, records, 2)
	if len(out.all) != 3 {
		t.Fatalf("sink received %d records", len(out.all))
	}
	if store.offsets[offsetKey("orders", 0)] != 2 {
		t.Fatalf("offsets = %v", store.offsets)
	}
	if got := testutil.ToFloat64(metrics.RecordsTotal.WithLabelValues("orders", "missing_required")) - missingBefore; got != 2 {
		t.Fatalf("missing_required counter moved by %v", got)
	}
	if got := testutil.ToFloat64(metrics.RecordsTotal.WithLabelValues("orders", "written")) - writtenBefore; got != 1 {
		t.Fatalf("written counter moved by %v", got)
	}
}

func TestProcessPartitionAdvancesPastSegmentWhereEveryRecordIsSkipped(t *testing.T) {
	records := []decoder.Record{
		{Topic: "orders", Offset: 0, Value: []byte("hello")},
		{Topic: "orders", Offset: 1, Value: []byte("world")},
	}
	_, store := runRequiredScenario(t, records, 2)
	if store.offsets[offsetKey("orders", 0)] != 1 {
		t.Fatalf("offset did not advance past the skipped records: %v", store.offsets)
	}
}
