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
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestTimeIndexPersistenceAndCompatibility(t *testing.T) {
	batches := []RecordBatch{buildRecoveryBatch(0, 3000, []int64{0}), buildRecoveryBatch(1, 1000, []int64{0}), buildRecoveryBatch(2, 4000, []int64{0})}
	artifact, err := buildSegment(SegmentWriterConfig{IndexIntervalMessages: 1000}, batches, time.Now(), 1)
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
			wantEntries := 1
			if mode == "valid" {
				wantEntries = 3
			}
			if len(log.timeIndexes[0]) != wantEntries {
				t.Fatalf("restored entries=%d, want %d", len(log.timeIndexes[0]), wantEntries)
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
			log := NewPartitionLogWithOptions("default", "times", 0, 0, s3, nil, PartitionLogOptions{PartitionLogConfig: cfg, TimeIndexIntervalBatches: 1}, nil, nil, nil)
			for i := 0; i < 3; i++ {
				batches := []RecordBatch{buildRecoveryBatch(0, int64(i*1000+100), []int64{0}), buildRecoveryBatch(0, int64(i*1000+500), []int64{0})}
				if _, err := log.AppendBatches(ctx, batches, true); err != nil {
					t.Fatal(err)
				}
			}
			if restart {
				log = NewPartitionLogWithOptions("default", "times", 0, 0, s3, nil, PartitionLogOptions{PartitionLogConfig: cfg, TimeIndexIntervalBatches: 1}, nil, nil, nil)
				if _, err := log.RestoreFromS3(ctx); err != nil {
					t.Fatal(err)
				}
				if s3.indexReads != 3 {
					t.Fatalf("restore sidecar reads: %d", s3.indexReads)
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

func TestSparseTimeIndexUsesRecordTimestamps(t *testing.T) {
	for _, interval := range []int32{0, 1, 4} {
		t.Run(fmt.Sprint(interval), func(t *testing.T) {
			ctx := context.Background()
			s3 := &timestampProbeS3{MemoryS3Client: NewMemoryS3Client()}
			cfg := PartitionLogOptions{PartitionLogConfig: PartitionLogConfig{Buffer: WriteBufferConfig{MaxBytes: 1 << 20}}, TimeIndexIntervalBatches: interval}
			log := NewPartitionLogWithOptions("default", "times", 0, 41, s3, nil, cfg, nil, nil, nil)
			var batches []RecordBatch
			for i := 0; i < 257; i++ {
				batch := buildRecoveryBatch(0, int64(1000+i), []int64{0})
				declared := int64(0)
				if i%2 == 1 {
					declared = math.MaxInt64
				}
				binary.BigEndian.PutUint64(batch.Bytes[35:43], uint64(declared))
				binary.BigEndian.PutUint32(batch.Bytes[17:21], crc32Checksum(batch.Bytes[21:]))
				batches = append(batches, batch)
			}
			if _, err := log.AppendBatches(ctx, batches, true); err != nil {
				t.Fatal(err)
			}
			density := interval
			if density == 0 {
				density = defaultTimeIndexIntervalBatches
			}
			if got, want := len(log.timeIndexes[41]), (len(batches)+int(density)-1)/int(density); got != want {
				t.Fatalf("entries %d, want %d", got, want)
			}
			for _, restored := range []bool{false, true} {
				if restored {
					log = NewPartitionLogWithOptions("default", "times", 0, 41, s3, nil, cfg, nil, nil, nil)
					if _, err := log.RestoreFromS3(ctx); err != nil {
						t.Fatal(err)
					}
				}
				s3.reset()
				offset, timestamp, err := log.OffsetForTimestamp(ctx, 1200)
				if err != nil || offset != 241 || timestamp != 1200 {
					t.Fatalf("sparse match: %d %d %v", offset, timestamp, err)
				}
				s3.mu.Lock()
				reads := len(s3.reads)
				s3.mu.Unlock()
				if reads != 1 {
					t.Fatalf("expected one sparse-window GET, got %d", reads)
				}
				s3.reset()
				offset, timestamp, err = log.OffsetForTimestamp(ctx, 2000)
				if err != nil || offset != -1 || timestamp != -1 {
					t.Fatalf("future: %d %d %v", offset, timestamp, err)
				}
				s3.mu.Lock()
				reads = len(s3.reads)
				s3.mu.Unlock()
				if reads != 0 {
					t.Fatalf("untrusted MaxTimestamp caused %d downloads", reads)
				}
			}
		})
	}
}

type timestampGateS3 struct {
	*MemoryS3Client
	reached chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *timestampGateS3) DownloadSegment(ctx context.Context, key string, rng *ByteRange) ([]byte, error) {
	blocked := false
	if rng != nil {
		s.once.Do(func() { close(s.reached); blocked = true })
	}
	if blocked {
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.MemoryS3Client.DownloadSegment(ctx, key, rng)
}

func TestTimestampLookupRacesFlushAndAppend(t *testing.T) {
	for _, appendMore := range []bool{false, true} {
		t.Run(fmt.Sprint(appendMore), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			s3 := &timestampGateS3{MemoryS3Client: NewMemoryS3Client(), reached: make(chan struct{}), release: make(chan struct{})}
			log := NewPartitionLog("default", "times", 0, 7, s3, nil, PartitionLogConfig{Buffer: WriteBufferConfig{MaxBytes: 1 << 20}}, nil, nil, nil)
			if _, err := log.AppendBatches(ctx, []RecordBatch{buildRecoveryBatch(0, 100, []int64{0, 100})}, true); err != nil {
				t.Fatal(err)
			}
			if _, err := log.AppendBatch(ctx, buildRecoveryBatch(0, 300, []int64{0})); err != nil {
				t.Fatal(err)
			}
			log.timeIndexes[7] = nil
			target := int64(250)
			if appendMore {
				target = 350
			}
			type result struct {
				offset, timestamp int64
				err               error
			}
			done := make(chan result, 1)
			go func() {
				offset, timestamp, err := log.OffsetForTimestamp(ctx, target)
				done <- result{offset, timestamp, err}
			}()
			select {
			case <-s3.reached:
			case <-ctx.Done():
				t.Fatal("lookup did not reach S3")
			}
			if appendMore {
				if _, err := log.AppendBatch(ctx, buildRecoveryBatch(0, 400, []int64{0})); err != nil {
					t.Fatal(err)
				}
			}
			if err := log.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			close(s3.release)
			select {
			case got := <-done:
				wantOffset, wantTimestamp := int64(9), int64(300)
				if appendMore {
					wantOffset, wantTimestamp = -1, -1
				}
				if got.err != nil || got.offset != wantOffset || got.timestamp != wantTimestamp {
					t.Fatalf("lookup raced flush: %+v, want %d %d", got, wantOffset, wantTimestamp)
				}
			case <-ctx.Done():
				t.Fatal("lookup did not complete")
			}
			if appendMore {
				if offset, ts, err := log.OffsetForTimestamp(ctx, 350); err != nil || offset != 10 || ts != 400 {
					t.Fatalf("subsequent lookup: %d %d %v", offset, ts, err)
				}
			}
		})
	}
}

func TestTimestampLookupSkipsMultipleSegments(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprint(restart), func(t *testing.T) {
			ctx := context.Background()
			s3 := &timestampProbeS3{MemoryS3Client: NewMemoryS3Client()}
			cfg := PartitionLogOptions{PartitionLogConfig: PartitionLogConfig{Buffer: WriteBufferConfig{MaxBytes: 1 << 20}}, TimeIndexIntervalBatches: 2}
			log := NewPartitionLogWithOptions("default", "times", 0, 100, s3, nil, cfg, nil, nil, nil)
			for segment := 0; segment < 32; segment++ {
				var batches []RecordBatch
				for _, delta := range []int64{100, 400, 200, 300} {
					batches = append(batches, buildRecoveryBatch(0, int64(segment)*1000+delta, []int64{0}))
				}
				if _, err := log.AppendBatches(ctx, batches, true); err != nil {
					t.Fatal(err)
				}
			}
			if restart {
				log = NewPartitionLogWithOptions("default", "times", 0, 100, s3, nil, cfg, nil, nil, nil)
				if _, err := log.RestoreFromS3(ctx); err != nil {
					t.Fatal(err)
				}
				if s3.indexReads != 32 {
					t.Fatalf("sidecar GETs: %d", s3.indexReads)
				}
			}
			s3.reset()
			offset, timestamp, err := log.OffsetForTimestamp(ctx, 30150)
			if err != nil || offset != 221 || timestamp != 30400 {
				t.Fatalf("multi-segment match: %d %d %v", offset, timestamp, err)
			}
			s3.mu.Lock()
			reads := append([]timestampRangeRead(nil), s3.reads...)
			s3.mu.Unlock()
			if len(reads) != 1 || reads[0].key != log.segmentKey(220) || reads[0].rangeRead == nil || reads[0].rangeRead.Start != segmentHeaderLen {
				t.Fatalf("irrelevant segment reads: %+v", reads)
			}
			batch := buildRecoveryBatch(0, 30100, []int64{0})
			if reads[0].rangeRead.End-reads[0].rangeRead.Start+1 != int64(2*len(batch.Bytes)) {
				t.Fatal("read beyond the candidate window")
			}
			s3.reset()
			offset, timestamp, err = log.OffsetForTimestamp(ctx, 100000)
			if err != nil || offset != -1 || timestamp != -1 {
				t.Fatalf("future match: %d %d %v", offset, timestamp, err)
			}
			s3.mu.Lock()
			defer s3.mu.Unlock()
			if len(s3.reads) != 0 {
				t.Fatalf("future lookup read %d segments", len(s3.reads))
			}
		})
	}
}

func TestStoredTimeIndexValidatesWindows(t *testing.T) {
	batches := []RecordBatch{buildRecoveryBatch(10, 300, []int64{0}), buildRecoveryBatch(11, 100, []int64{0}), buildRecoveryBatch(12, 400, []int64{0})}
	artifact, err := buildSegment(SegmentWriterConfig{}, batches, time.Now(), 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"valid", "maximum", "offset", "position", "extra", "first"} {
		t.Run(mode, func(t *testing.T) {
			stored := append([]TimeIndexEntry(nil), artifact.TimeIndex...)
			switch mode {
			case "maximum":
				stored[1].MaxTimestamp++
			case "offset":
				stored[1].Offset++
			case "position":
				stored[1].Position++
			case "extra":
				stored = append(stored, TimeIndexEntry{MaxTimestamp: 400, Offset: 13, Position: int32(len(artifact.SegmentBytes))})
			case "first":
				stored[0].Position++
			}
			_, got, _, err := rebuildSegmentStateWithStoredTimeIndex(artifact.SegmentBytes, 10, 12, 1, 128, stored)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "valid" {
				if len(got) != 3 || &got[0] != &stored[0] {
					t.Fatal("valid persisted index was rebuilt")
				}
			} else if len(got) != 1 || got[0].MaxTimestamp != 400 || got[0].Offset != 10 {
				t.Fatalf("invalid index did not fall back: %+v", got)
			}
		})
	}
}

func TestLegacyTimeIndexRebuildIgnoresBatchMaximum(t *testing.T) {
	ctx := context.Background()
	batch := buildRecoveryBatch(10, 100, []int64{0, 200})
	artifact, err := BuildSegment(SegmentWriterConfig{}, []RecordBatch{batch}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	data := artifact.SegmentBytes
	binary.BigEndian.PutUint16(data[6:8], 0)
	body := data[segmentHeaderLen : len(data)-segmentFooterLen]
	binary.BigEndian.PutUint64(body[35:43], 0)
	binary.BigEndian.PutUint32(body[17:21], crc32Checksum(body[21:]))
	binary.BigEndian.PutUint32(data[len(data)-segmentFooterLen:], crc32Checksum(body))
	s3 := &timestampProbeS3{MemoryS3Client: NewMemoryS3Client()}
	log := NewPartitionLog("default", "legacy", 0, 10, s3, nil, PartitionLogConfig{}, nil, nil, nil)
	if err := s3.UploadSegment(ctx, log.segmentKey(10), data); err != nil {
		t.Fatal(err)
	}
	if _, err := log.RestoreFromS3(ctx); err != nil {
		t.Fatal(err)
	}
	if s3.indexReads != 0 {
		t.Fatal("legacy restore downloaded an unusable sidecar")
	}
	if offset, timestamp, err := log.OffsetForTimestamp(ctx, 200); err != nil || offset != 11 || timestamp != 300 {
		t.Fatalf("legacy lookup: %d %d %v", offset, timestamp, err)
	}
}

func BenchmarkTimestampIndexRestore(b *testing.B) {
	compressor, err := kgo.DefaultCompressor(kgo.GzipCompression())
	if err != nil {
		b.Fatal(err)
	}
	var batches []RecordBatch
	for i := 0; i < 128; i++ {
		batch := buildRecoveryBatch(int64(i*100), int64(i*1000), make([]int64, 100))
		compressed, codec := compressor.Compress(new(bytes.Buffer), batch.Bytes[recordBatchHeaderLen:])
		batch.Bytes = append(batch.Bytes[:recordBatchHeaderLen:recordBatchHeaderLen], compressed...)
		binary.BigEndian.PutUint16(batch.Bytes[21:23], uint16(codec))
		binary.BigEndian.PutUint32(batch.Bytes[8:12], uint32(len(batch.Bytes)-batchFrameHeaderLen))
		binary.BigEndian.PutUint32(batch.Bytes[17:21], crc32Checksum(batch.Bytes[21:]))
		batches = append(batches, batch)
	}
	artifact, err := buildSegment(SegmentWriterConfig{}, batches, time.Now(), 16)
	if err != nil {
		b.Fatal(err)
	}
	for _, legacy := range []bool{true, false} {
		b.Run(fmt.Sprintf("legacy=%t", legacy), func(b *testing.B) {
			data := append([]byte(nil), artifact.SegmentBytes...)
			if legacy {
				binary.BigEndian.PutUint16(data[6:8], 0)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, entries, _, err := rebuildSegmentStateWithStoredTimeIndex(data, 0, artifact.LastOffset, 128, 16, artifact.TimeIndex)
				if err != nil || len(entries) != 8 {
					b.Fatalf("restore: %d %v", len(entries), err)
				}
			}
		})
	}
}
