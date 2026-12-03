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

var requiredOrderID = []config.Column{{Name: "order_id", Type: "long", Required: true}, {Name: "status", Type: "string"}}

func TestDropMissingRequired(t *testing.T) {
	records := []sink.Record{
		{Topic: "orders", Offset: 0, Value: []byte("hello")},
		{Topic: "orders", Offset: 1, Value: []byte(`{"order_id":1,"status":"paid"}`)},
		{Topic: "orders", Offset: 2, Value: []byte(`{"status":"paid"}`)},
		{Topic: "orders", Offset: 3, Value: []byte(`{"order_id":null}`)},
		{Topic: "orders", Offset: 4, Value: []byte(`{"order_id":0}`)},
	}
	kept, missing := dropMissingRequired(records, requiredOrderID)
	if missing != 3 || len(kept) != 2 || kept[0].Offset != 1 || kept[1].Offset != 4 {
		t.Fatalf("kept %+v, missing %d", kept, missing)
	}
}

func TestDropMissingRequiredWithoutRequiredColumns(t *testing.T) {
	records := []sink.Record{{Topic: "orders", Offset: 0, Value: []byte("hello")}}
	kept, missing := dropMissingRequired(records, []config.Column{{Name: "status", Type: "string"}})
	if missing != 0 || len(kept) != 1 {
		t.Fatalf("kept %+v, missing %d", kept, missing)
	}
}

func TestProcessPartitionSkipsRecordsMissingRequiredColumns(t *testing.T) {
	dec := &testDecoder{records: map[string][]decoder.Record{"segment-0": {
		{Topic: "orders", Offset: 0, Value: []byte("hello")},
		{Topic: "orders", Offset: 1, Value: []byte(`{"order_id":1}`)},
		{Topic: "orders", Offset: 2, Value: []byte(`{"status":"paid"}`)},
	}}}
	store := &testStore{}
	out := &testSink{writes: make(chan struct{}, 1)}
	mapping := map[string]config.Mapping{"orders": {Topic: "orders", Lfs: config.LfsConfig{Mode: "off"}, Schema: config.MappingSchemaConfig{Columns: requiredOrderID}}}
	p := &Processor{decode: dec, store: store, sink: out, mappingByTopic: mapping}
	work := partitionWork{topic: "orders", segments: []discovery.SegmentRef{{Topic: "orders", SegmentKey: "segment-0"}}}
	before := testutil.ToFloat64(metrics.RecordsTotal.WithLabelValues("orders", "missing_required"))
	if err := p.processPartition(context.Background(), work, checkpoint.Lease{}, make(chan error)); err != nil {
		t.Fatal(err)
	}
	if len(out.all) != 1 || out.all[0].Offset != 1 {
		t.Fatalf("sink received %+v", out.all)
	}
	if store.offsets[offsetKey("orders", 0)] != 2 {
		t.Fatalf("offsets = %v", store.offsets)
	}
	if got := testutil.ToFloat64(metrics.RecordsTotal.WithLabelValues("orders", "missing_required")) - before; got != 2 {
		t.Fatalf("missing_required counter moved by %v", got)
	}
}

func TestProcessPartitionCommitsPastRecordsAllMissingRequiredColumns(t *testing.T) {
	dec := &testDecoder{records: map[string][]decoder.Record{"segment-0": {
		{Topic: "orders", Offset: 0, Value: []byte("hello")},
		{Topic: "orders", Offset: 1, Value: []byte("world")},
	}}}
	store := &testStore{}
	out := &testSink{writes: make(chan struct{}, 1)}
	mapping := map[string]config.Mapping{"orders": {Topic: "orders", Lfs: config.LfsConfig{Mode: "off"}, Schema: config.MappingSchemaConfig{Columns: requiredOrderID}}}
	p := &Processor{decode: dec, store: store, sink: out, mappingByTopic: mapping}
	work := partitionWork{topic: "orders", segments: []discovery.SegmentRef{{Topic: "orders", SegmentKey: "segment-0"}}}
	if err := p.processPartition(context.Background(), work, checkpoint.Lease{}, make(chan error)); err != nil {
		t.Fatal(err)
	}
	if len(out.all) != 0 || store.offsets[offsetKey("orders", 0)] != 1 {
		t.Fatalf("sink %+v offsets %v", out.all, store.offsets)
	}
}
