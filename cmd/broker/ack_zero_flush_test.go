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

	"github.com/KafScale/platform/v2/pkg/metadata"
	"github.com/KafScale/platform/v2/pkg/protocol"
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
