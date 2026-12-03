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

package main

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/internal/testutil"
	"github.com/KafScale/platform/v2/pkg/metadata"
	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/KafScale/platform/v2/pkg/storage"
)

type blockingOffsetsStore struct {
	metadata.Store
	entered chan struct{}
	release chan struct{}
}

func (s *blockingOffsetsStore) UpdateOffsets(ctx context.Context, topic string, partition int32, offset int64) error {
	close(s.entered)
	<-s.release
	return s.Store.UpdateOffsets(ctx, topic, partition, offset)
}

func TestLeaseLossDoesNotWaitForAFlushInFlight(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	etcdStore, err := metadata.NewEtcdStore(ctx, defaultMetadata(), metadata.EtcdStoreConfig{Endpoints: testutil.StartEmbeddedEtcd(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = etcdStore.Close() }()
	h := newHandler(etcdStore, storage.NewMemoryS3Client(), protocol.MetadataBroker{NodeID: 0}, testLogger())
	defer h.coordinator.Stop()
	defer h.leaseManager.ReleaseAll()
	plog, err := h.getPartitionLog(ctx, "orders", 0)
	if err != nil {
		t.Fatal(err)
	}
	blocking := &blockingOffsetsStore{Store: etcdStore, entered: make(chan struct{}), release: make(chan struct{})}
	h.store = blocking
	var unblock sync.Once
	defer unblock.Do(func() { close(blocking.release) })
	batch, err := storage.NewRecordBatchFromBytes(testBatchBytes(0, 0, 1))
	if err != nil {
		t.Fatal(err)
	}
	flushed := make(chan error, 1)
	go func() {
		_, err := plog.AppendBatches(ctx, []storage.RecordBatch{batch}, true)
		flushed <- err
	}()
	select {
	case <-blocking.entered:
	case <-ctx.Done():
		t.Fatal("the flush never reached the offsets commit")
	}
	lost := make(chan struct{})
	go func() {
		h.leaseManager.ReleaseAll()
		close(lost)
	}()
	select {
	case <-lost:
	case <-ctx.Done():
		t.Fatal("losing the lease waited for the flush in flight")
	}
	checked := make(chan uint64, 1)
	go func() { checked <- h.leaseManager.OwnershipToken("orders", 0) }()
	select {
	case token := <-checked:
		if token != 0 {
			t.Fatalf("ownership token %d after the lease was lost", token)
		}
	case <-ctx.Done():
		t.Fatal("the ownership check was blocked")
	}
	unblock.Do(func() { close(blocking.release) })
	<-flushed
}
