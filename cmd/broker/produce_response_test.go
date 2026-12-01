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
	"testing"
	"time"

	"github.com/KafScale/platform/v2/pkg/metadata"
	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/KafScale/platform/v2/pkg/storage"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func produceOne(t *testing.T, h *handler, version int16) kmsg.ProduceResponseTopicPartition {
	t.Helper()
	resp, err := h.handleProduce(context.Background(), &protocol.RequestHeader{APIKey: protocol.APIKeyProduce, APIVersion: version}, &kmsg.ProduceRequest{
		Version: version, Acks: -1, TimeoutMillis: 1000,
		Topics: []kmsg.ProduceRequestTopic{{Topic: "orders", Partitions: []kmsg.ProduceRequestTopicPartition{{Partition: 0, Records: testBatchBytes(0, 0, 1)}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	decoded := decodeKmsgResponse(t, version, resp, kmsg.NewPtrProduceResponse)
	if len(decoded.Topics) != 1 || len(decoded.Topics[0].Partitions) != 1 {
		t.Fatalf("unexpected produce response: %+v", decoded)
	}
	return decoded.Topics[0].Partitions[0]
}

func fetchLogStartOffset(t *testing.T, h *handler, offset int64) kmsg.FetchResponseTopicPartition {
	t.Helper()
	resp, err := h.handleFetch(context.Background(), &protocol.RequestHeader{APIKey: protocol.APIKeyFetch, APIVersion: 11}, &kmsg.FetchRequest{
		Version: 11, MaxWaitMillis: 1,
		Topics: []kmsg.FetchRequestTopic{{Topic: "orders", Partitions: []kmsg.FetchRequestTopicPartition{{Partition: 0, FetchOffset: offset, PartitionMaxBytes: 1 << 20}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	decoded := decodeKmsgResponse(t, 11, resp, kmsg.NewPtrFetchResponse)
	if len(decoded.Topics) != 1 || len(decoded.Topics[0].Partitions) != 1 {
		t.Fatalf("unexpected fetch response: %+v", decoded)
	}
	return decoded.Topics[0].Partitions[0]
}

func TestProduceResponseCreateTimeAndLogStart(t *testing.T) {
	for _, version := range []int16{2, 5, 8, 9} {
		h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
		for i := int64(0); i < 2; i++ {
			p := produceOne(t, h, version)
			if p.ErrorCode != protocol.NONE || p.BaseOffset != i {
				t.Fatalf("v%d produce %d: %+v", version, i, p)
			}
			if p.LogAppendTime != -1 {
				t.Fatalf("v%d LogAppendTime = %d, want -1 for CreateTime topics", version, p.LogAppendTime)
			}
			wantStart := int64(-1)
			if version >= 5 {
				wantStart = 0
			}
			if p.LogStartOffset != wantStart {
				t.Fatalf("v%d LogStartOffset = %d, want %d", version, p.LogStartOffset, wantStart)
			}
		}
	}
}

func TestProduceAndFetchReportExpiredLogStart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s3 := storage.NewMemoryS3Client()
	writer := storage.NewPartitionLog("default", "orders", 0, 0, s3, nil, storage.PartitionLogConfig{
		Buffer:  storage.WriteBufferConfig{MaxBytes: 1},
		Segment: storage.SegmentWriterConfig{IndexIntervalMessages: 1},
	}, nil, nil, nil)
	for i := 0; i < 3; i++ {
		batch, err := storage.NewRecordBatchFromBytes(testBatchBytes(0, 0, 1))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := writer.AppendBatch(ctx, batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := s3.DeleteSegment(ctx, "default/orders/0/segment-00000000000000000000.kfs"); err != nil {
		t.Fatal(err)
	}
	if err := s3.DeleteIndex(ctx, "default/orders/0/segment-00000000000000000000.index"); err != nil {
		t.Fatal(err)
	}
	h := newHandler(metadata.NewInMemoryStore(defaultMetadata()), s3, protocol.MetadataBroker{NodeID: 1, Host: "localhost", Port: 19092}, testLogger())
	h.s3Namespace = "default"

	p := produceOne(t, h, 8)
	if p.ErrorCode != protocol.NONE || p.BaseOffset != 3 || p.LogAppendTime != -1 || p.LogStartOffset != 1 {
		t.Fatalf("produce after expiry: %+v", p)
	}
	fetched := fetchLogStartOffset(t, h, 1)
	if fetched.ErrorCode != protocol.NONE || fetched.LogStartOffset != 1 {
		t.Fatalf("fetch after expiry: %+v", fetched)
	}
	listed, err := h.handleListOffsets(ctx, &protocol.RequestHeader{APIKey: protocol.APIKeyListOffsets, APIVersion: 1}, &kmsg.ListOffsetsRequest{
		Version: 1, ReplicaID: -1,
		Topics: []kmsg.ListOffsetsRequestTopic{{Topic: "orders", Partitions: []kmsg.ListOffsetsRequestTopicPartition{{Partition: 0, Timestamp: -2}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	earliest := decodeKmsgResponse(t, 1, listed, kmsg.NewPtrListOffsetsResponse).Topics[0].Partitions[0]
	if earliest.Offset != fetched.LogStartOffset {
		t.Fatalf("ListOffsets earliest %d differs from LogStartOffset %d", earliest.Offset, fetched.LogStartOffset)
	}
}

func TestFetchErrorLeavesLogStartUnknown(t *testing.T) {
	h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
	if p := produceOne(t, h, 8); p.ErrorCode != protocol.NONE {
		t.Fatalf("produce: %+v", p)
	}
	fetched := fetchLogStartOffset(t, h, 5)
	if fetched.ErrorCode != protocol.OFFSET_OUT_OF_RANGE || fetched.LogStartOffset != -1 {
		t.Fatalf("out of range fetch: %+v", fetched)
	}
	if ok := fetchLogStartOffset(t, h, 0); ok.ErrorCode != protocol.NONE || ok.LogStartOffset != 0 {
		t.Fatalf("fetch at start: %+v", ok)
	}
}
