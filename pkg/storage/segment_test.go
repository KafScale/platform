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

package storage

import (
	"encoding/binary"
	"testing"
	"time"
)

func TestBuildSegment(t *testing.T) {
	batches := []RecordBatch{
		{
			BaseOffset:      0,
			LastOffsetDelta: 1,
			MessageCount:    2,
			Bytes:           makeBatchBytes(0, 1, 2, 0),
		},
		{
			BaseOffset:      2,
			LastOffsetDelta: 0,
			MessageCount:    1,
			Bytes:           makeBatchBytes(2, 0, 1, 0),
		},
	}
	cfg := SegmentWriterConfig{IndexIntervalMessages: 2}
	created := time.UnixMilli(1700000000000)
	artifact, err := BuildSegment(cfg, batches, created)
	if err != nil {
		t.Fatalf("BuildSegment: %v", err)
	}
	if artifact.MessageCount != 3 {
		t.Fatalf("expected 3 messages got %d", artifact.MessageCount)
	}
	if len(artifact.IndexBytes) == 0 {
		t.Fatalf("index bytes missing")
	}

	// Validate header fields
	if string(artifact.SegmentBytes[:4]) != segmentMagic {
		t.Fatalf("segment magic mismatch")
	}
	baseOffset := int64(binary.BigEndian.Uint64(artifact.SegmentBytes[8:16]))
	if baseOffset != 0 {
		t.Fatalf("base offset mismatch: %d", baseOffset)
	}
	messageCount := int32(binary.BigEndian.Uint32(artifact.SegmentBytes[16:20]))
	if messageCount != 3 {
		t.Fatalf("message count mismatch %d", messageCount)
	}
}

func TestBuildSegmentNoBatches(t *testing.T) {
	if _, err := BuildSegment(SegmentWriterConfig{}, nil, time.Now()); err == nil {
		t.Fatalf("expected error when no batches supplied")
	}
}

func TestVerifiedTimestampHeaderChecksum(t *testing.T) {
	artifact, err := BuildSegment(SegmentWriterConfig{}, []RecordBatch{buildRecoveryBatch(0, 100, []int64{0})}, time.Unix(1, 0))
	if err != nil {
		t.Fatal(err)
	}
	for _, position := range []int{7, 8, 16, 20, 28, 31} {
		data := append([]byte(nil), artifact.SegmentBytes...)
		data[position] ^= 2
		if _, _, _, err := rebuildSegmentState(data, 0, 0, 1); err == nil {
			t.Fatalf("header corruption at %d accepted", position)
		}
	}
	legacy := buildHeader(0, 1, time.Unix(1, 0))
	binary.BigEndian.PutUint16(legacy[6:8], segmentFlagVerifiedTimestamps)
	if _, err := parseSegmentHeaderCreatedAt(legacy); err == nil {
		t.Fatal("unverified legacy header acquired verified timestamp flag")
	}
}
