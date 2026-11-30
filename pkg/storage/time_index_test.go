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

package storage

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"sync"
	"testing"
	"time"
)

func TestTimeIndexPersistenceAndCompatibility(t *testing.T) {
	batches := []RecordBatch{buildRecoveryBatch(0, 3000, []int64{0}), buildRecoveryBatch(1, 1000, []int64{0}), buildRecoveryBatch(2, 4000, []int64{0})}
	artifact, err := BuildSegment(SegmentWriterConfig{IndexIntervalMessages: 1000}, batches, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	crc := binary.BigEndian.Uint32(artifact.SegmentBytes[len(artifact.SegmentBytes)-segmentFooterLen:])
	entries, err := parseTimeIndex(artifact.IndexBytes, crc)
	if err != nil || !equalTimeIndexes(entries, artifact.TimeIndex) || len(entries) != 3 {
		t.Fatalf("time index: %+v, %v", entries, err)
	}
	for i, expected := range []int64{3000, 3000, 4000} {
		if entries[i].MaxTimestamp != expected || entries[i].Offset != int64(i) {
			t.Fatal(entries)
		}
	}
	offsets, err := ParseIndex(artifact.IndexBytes)
	if err != nil || len(offsets) != 1 || offsets[0].Offset != 0 {
		t.Fatalf("legacy offset parser: %+v %v", offsets, err)
	}
	legacy := artifact.IndexBytes[:indexHeaderLen+len(offsets)*indexEntryLen]
	if entries, err := parseTimeIndex(legacy, crc); err != nil || len(entries) != 0 {
		t.Fatalf("legacy index: %+v %v", entries, err)
	}
	for _, mutate := range []func([]byte) []byte{
		func(b []byte) []byte { return b[:len(b)-1] },
		func(b []byte) []byte { b[len(b)-1] ^= 1; return b },
		func(b []byte) []byte { b[len(legacy)+4] = 1; return b },
		func(b []byte) []byte { b[len(legacy)+12] ^= 1; return b },
	} {
		data := mutate(append([]byte(nil), artifact.IndexBytes...))
		if _, err := parseTimeIndex(data, crc); err == nil {
			t.Fatal("corrupt index accepted")
		}
	}
	for _, mode := range []string{"valid", "legacy", "missing", "corrupt", "forged"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			s3 := NewMemoryS3Client()
			log := NewPartitionLog("default", "times", 0, 0, s3, nil, PartitionLogConfig{}, nil, nil, nil)
			if err := s3.UploadSegment(ctx, log.segmentKey(0), artifact.SegmentBytes); err != nil {
				t.Fatal(err)
			}
			index := append([]byte(nil), artifact.IndexBytes...)
			switch mode {
			case "legacy":
				index = legacy
			case "corrupt":
				index[len(index)-1] ^= 1
			case "forged":
				trailer := index[len(legacy):]
				for i := 0; i < 3; i++ {
					binary.BigEndian.PutUint64(trailer[timeIndexHeaderLen+i*timeIndexEntryLen:], 1000)
				}
				binary.BigEndian.PutUint32(trailer[len(trailer)-4:], crc32.Checksum(trailer[:len(trailer)-4], crcTable))
			}
			if mode != "missing" {
				if err := s3.UploadIndex(ctx, log.indexKey(0), index); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := log.RestoreFromS3(ctx); err != nil {
				t.Fatal(err)
			}
			if offset, ts, err := log.OffsetForTimestamp(ctx, 2500); err != nil || offset != 0 || ts != 3000 {
				t.Fatalf("lookup skipped record: %d %d %v", offset, ts, err)
			}
			stored, _ := s3.DownloadIndex(ctx, log.indexKey(0))
			if mode != "missing" && string(stored) != string(index) {
				t.Fatal("recovery rewrote immutable sidecar")
			}
		})
	}
}

type timestampRangeRead struct {
	key       string
	rangeRead *ByteRange
}
type timestampProbeS3 struct {
	*MemoryS3Client
	mu         sync.Mutex
	reads      []timestampRangeRead
	indexReads int
}

func (s *timestampProbeS3) DownloadSegment(ctx context.Context, key string, rng *ByteRange) ([]byte, error) {
	s.mu.Lock()
	s.reads = append(s.reads, timestampRangeRead{key, rng})
	s.mu.Unlock()
	return s.MemoryS3Client.DownloadSegment(ctx, key, rng)
}
func (s *timestampProbeS3) DownloadIndex(ctx context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	s.indexReads++
	s.mu.Unlock()
	return s.MemoryS3Client.DownloadIndex(ctx, key)
}
func (s *timestampProbeS3) reset() { s.mu.Lock(); s.reads = nil; s.mu.Unlock() }

func TestTimeIndexSkipsS3SegmentsAndBatches(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprint(restart), func(t *testing.T) {
			ctx := context.Background()
			s3 := &timestampProbeS3{MemoryS3Client: NewMemoryS3Client()}
			cfg := PartitionLogConfig{Buffer: WriteBufferConfig{MaxBytes: 1 << 20}, Segment: SegmentWriterConfig{IndexIntervalMessages: 1000}}
			log := NewPartitionLog("default", "times", 0, 0, s3, nil, cfg, nil, nil, nil)
			for i := 0; i < 3; i++ {
				batches := []RecordBatch{buildRecoveryBatch(0, int64(i*1000+100), []int64{0}), buildRecoveryBatch(0, int64(i*1000+500), []int64{0})}
				if _, err := log.AppendBatches(ctx, batches, true); err != nil {
					t.Fatal(err)
				}
			}
			if restart {
				log = NewPartitionLog("default", "times", 0, 0, s3, nil, cfg, nil, nil, nil)
				if _, err := log.RestoreFromS3(ctx); err != nil {
					t.Fatal(err)
				}
				if s3.indexReads != 3 {
					t.Fatalf("time indexes not loaded from S3: %d", s3.indexReads)
				}
			}
			s3.reset()
			offset, ts, err := log.OffsetForTimestamp(ctx, 2200)
			if err != nil || offset != 5 || ts != 2500 {
				t.Fatalf("lookup: %d %d %v", offset, ts, err)
			}
			s3.mu.Lock()
			if len(s3.reads) != 1 {
				t.Fatalf("expected one candidate batch read, got %+v", s3.reads)
			}
			read := s3.reads[0]
			batch := buildRecoveryBatch(0, 2100, []int64{0})
			if read.key != log.segmentKey(4) || read.rangeRead == nil || read.rangeRead.Start != int64(segmentHeaderLen+len(batch.Bytes)) || read.rangeRead.End-read.rangeRead.Start+1 != int64(len(batch.Bytes)) {
				t.Fatalf("over-broad S3 read: %+v", read)
			}
			s3.mu.Unlock()
			s3.reset()
			offset, ts, err = log.OffsetForTimestamp(ctx, 3000)
			if err != nil || offset != -1 || ts != -1 {
				t.Fatalf("future: %d %d %v", offset, ts, err)
			}
			s3.mu.Lock()
			defer s3.mu.Unlock()
			if len(s3.reads) != 0 {
				t.Fatalf("future lookup read S3: %+v", s3.reads)
			}
		})
	}
}
