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
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/checkpoint"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/config"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/decoder"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/discovery"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/metrics"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/schema"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/sink"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func flakyRegistry(t *testing.T, mode string) (schema.Validator, *atomic.Bool) {
	t.Helper()
	down := &atomic.Bool{}
	down.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if down.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte(`{"type":"object"}`))
	}))
	t.Cleanup(srv.Close)
	validator, err := schema.New(config.Config{Schema: config.SchemaConfig{Mode: mode, Registry: config.RegistryConfig{BaseURL: srv.URL}}})
	if err != nil {
		t.Fatal(err)
	}
	return validator, down
}

func registryTestProcessor(validator schema.Validator, store *testStore, writer *testSink) *Processor {
	return &Processor{
		discover: &testLister{segments: []discovery.SegmentRef{
			{Topic: "orders", Partition: 0, SegmentKey: "segment-0"},
			{Topic: "orders", Partition: 1, SegmentKey: "segment-1"},
		}},
		decode: &testDecoder{records: map[string][]decoder.Record{
			"segment-0": {{Topic: "orders", Partition: 0, Offset: 0, Value: []byte(`{"id":1}`)}},
			"segment-1": {{Topic: "orders", Partition: 1, Offset: 0, Value: []byte(`{"id":2}`)}},
		}},
		store:          store,
		sink:           writer,
		validator:      validator,
		mappingByTopic: ordersMapping,
	}
}

func TestRegistryOutageIsRetriedNotSkipped(t *testing.T) {
	for _, mode := range []string{"lenient", "strict"} {
		t.Run(mode, func(t *testing.T) {
			validator, down := flakyRegistry(t, mode)
			store := &testStore{}
			writer := &testSink{writes: make(chan struct{}, 4)}
			p := registryTestProcessor(validator, store, writer)
			before := testutil.ToFloat64(metrics.ErrorsTotal.WithLabelValues("schema"))

			if err := p.poll(context.Background(), "worker"); err != nil {
				t.Fatalf("poll stopped on registry outage: %v", err)
			}
			if len(store.offsets) != 0 || len(writer.all) != 0 {
				t.Fatalf("offsets = %v writes = %+v", store.offsets, writer.all)
			}
			if got := testutil.ToFloat64(metrics.ErrorsTotal.WithLabelValues("schema")); got != before+2 {
				t.Fatalf("schema errors %v -> %v", before, got)
			}

			down.Store(false)
			if err := p.poll(context.Background(), "worker"); err != nil {
				t.Fatal(err)
			}
			if len(writer.all) != 2 {
				t.Fatalf("writes after recovery = %+v", writer.all)
			}
			for _, partition := range []int32{0, 1} {
				if off, ok := store.offsets[offsetKey("orders", partition)]; !ok || off != 0 {
					t.Fatalf("offsets = %v", store.offsets)
				}
			}
		})
	}
}

type strictRejectValidator struct{}

func (strictRejectValidator) Mode() schema.Mode { return schema.ModeStrict }

func (strictRejectValidator) Validate(ctx context.Context, topic string, payload []byte) error {
	return fmt.Errorf("bad payload: %w", schema.ErrInvalidRecord)
}

func TestStrictInvalidRecordStopsPoll(t *testing.T) {
	store := &testStore{}
	p := registryTestProcessor(strictRejectValidator{}, store, &testSink{writes: make(chan struct{}, 2)})
	if err := p.poll(context.Background(), "worker"); !errors.Is(err, schema.ErrInvalidRecord) {
		t.Fatalf("err = %v", err)
	}
	if len(store.offsets) != 0 {
		t.Fatalf("offsets = %v", store.offsets)
	}
}

type shutdownAfterWriteSink struct{ cancel context.CancelFunc }

func (s *shutdownAfterWriteSink) Write(ctx context.Context, records []sink.Record) (int, error) {
	s.cancel()
	return 0, nil
}

func (s *shutdownAfterWriteSink) Close(ctx context.Context) error { return nil }

type ctxCheckingStore struct{ testStore }

func (s *ctxCheckingStore) CommitOffset(ctx context.Context, lease checkpoint.Lease, state checkpoint.OffsetState) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.testStore.CommitOffset(ctx, lease, state)
}

func TestCommitAfterWriteSurvivesShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := &ctxCheckingStore{}
	p := &Processor{
		decode:         &testDecoder{records: map[string][]decoder.Record{"segment-0": {{Topic: "orders", Offset: 4}}}},
		store:          store,
		sink:           &shutdownAfterWriteSink{cancel: cancel},
		mappingByTopic: ordersMapping,
	}
	work := partitionWork{topic: "orders", segments: []discovery.SegmentRef{{Topic: "orders", SegmentKey: "segment-0"}}}
	if err := p.processPartition(ctx, work, checkpoint.Lease{}, make(chan error)); err != nil {
		t.Fatal(err)
	}
	if off, ok := store.offsets[offsetKey("orders", 0)]; !ok || off != 4 {
		t.Fatalf("offsets = %v", store.offsets)
	}
}

type failingLoadStore struct{ testStore }

func (s *failingLoadStore) LoadOffset(ctx context.Context, topic string, partition int32) (checkpoint.OffsetState, error) {
	return checkpoint.OffsetState{}, errors.New("etcd unavailable")
}

func TestLoadOffsetErrorCountedOnlyWhenNotCancelled(t *testing.T) {
	work := partitionWork{topic: "orders", segments: []discovery.SegmentRef{{Topic: "orders", SegmentKey: "segment-0"}}}
	p := &Processor{store: &failingLoadStore{}, mappingByTopic: ordersMapping}
	counter := metrics.ErrorsTotal.WithLabelValues("checkpoint")

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	before := testutil.ToFloat64(counter)
	if err := p.processPartition(cancelled, work, checkpoint.Lease{}, make(chan error)); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(counter); got != before {
		t.Fatalf("cancelled load counted: %v -> %v", before, got)
	}

	if err := p.processPartition(context.Background(), work, checkpoint.Lease{}, make(chan error)); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(counter); got != before+1 {
		t.Fatalf("load failure not counted: %v -> %v", before, got)
	}
}
