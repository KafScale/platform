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
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestOffsetForTimestamp(t *testing.T) {
	for codecID, codec := range []kgo.CompressionCodec{kgo.NoCompression(), kgo.GzipCompression(), kgo.SnappyCompression(), kgo.Lz4Compression(), kgo.ZstdCompression()} {
		for _, state := range []string{"buffer", "mixed", "restored"} {
			t.Run(fmt.Sprintf("codec%d/%s", codecID, state), func(t *testing.T) {
				ctx := context.Background()
				s3 := NewMemoryS3Client()
				cfg := PartitionLogConfig{Buffer: WriteBufferConfig{MaxBytes: 1 << 20}, Segment: SegmentWriterConfig{IndexIntervalMessages: 1}}
				log := NewPartitionLog("default", "times", 0, 5, s3, nil, cfg, nil, nil, nil)
				compressor, err := kgo.DefaultCompressor(codec)
				if err != nil {
					t.Fatal(err)
				}
				appendBatch := func(first int64, deltas []int64) {
					t.Helper()
					batch := buildRecoveryBatch(0, first, deltas)
					compressed, actual := batch.Bytes[61:], kgo.CodecNone
					if compressor != nil {
						compressed, actual = compressor.Compress(new(bytes.Buffer), batch.Bytes[61:])
					}
					batch.Bytes = append(batch.Bytes[:61:61], compressed...)
					binary.BigEndian.PutUint16(batch.Bytes[21:23], uint16(actual))
					binary.BigEndian.PutUint32(batch.Bytes[8:12], uint32(len(batch.Bytes)-12))
					binary.BigEndian.PutUint32(batch.Bytes[17:21], crc32Checksum(batch.Bytes[21:]))
					if _, err := log.AppendBatch(ctx, batch); err != nil {
						t.Fatal(err)
					}
				}
				appendBatch(1000, []int64{0, 400, 100})
				if state != "buffer" {
					if err := log.Flush(ctx); err != nil {
						t.Fatal(err)
					}
				}
				appendBatch(1200, []int64{0, 800})
				if state == "restored" {
					if err := log.Flush(ctx); err != nil {
						t.Fatal(err)
					}
					log = NewPartitionLog("default", "times", 0, 5, s3, nil, cfg, nil, nil, nil)
					if _, err := log.RestoreFromS3(ctx); err != nil {
						t.Fatal(err)
					}
				}
				for _, tc := range []struct{ target, offset, timestamp int64 }{
					{0, 5, 1000}, {1000, 5, 1000}, {1001, 6, 1400}, {1100, 6, 1400},
					{1401, 9, 2000}, {2000, 9, 2000}, {2001, -1, -1}, {4102444800000, -1, -1},
				} {
					offset, timestamp, err := log.OffsetForTimestamp(ctx, tc.target)
					if err != nil || offset != tc.offset || timestamp != tc.timestamp {
						t.Fatalf("target %d: got (%d,%d,%v), want (%d,%d)", tc.target, offset, timestamp, err, tc.offset, tc.timestamp)
					}
				}
			})
		}
	}
}

func TestOffsetForTimestampEmptyAndCanceled(t *testing.T) {
	log := NewPartitionLog("default", "times", 0, 0, NewMemoryS3Client(), nil, PartitionLogConfig{}, nil, nil, nil)
	if offset, timestamp, err := log.OffsetForTimestamp(context.Background(), 0); err != nil || offset != -1 || timestamp != -1 {
		t.Fatalf("empty: %d %d %v", offset, timestamp, err)
	}
	if _, err := log.AppendBatch(context.Background(), buildRecoveryBatch(0, 1000, []int64{0})); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := log.OffsetForTimestamp(ctx, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled: %v", err)
	}
}

func TestBatchOffsetForTimestampMalformed(t *testing.T) {
	for _, mutate := range []func([]byte) []byte{
		func(b []byte) []byte { return b[:61] },
		func(b []byte) []byte { binary.BigEndian.PutUint16(b[21:23], 7); return b },
		func(b []byte) []byte { b[61] = 127; return b },
	} {
		batch := mutate(buildRecoveryBatch(0, 1000, []int64{0}).Bytes)
		if _, _, err := batchOffsetForTimestamp(batch, 0, 1, 0, kgo.DefaultDecompressor()); err == nil {
			t.Fatal("malformed batch succeeded")
		}
	}
}

func TestSegmentPersistsVerifiedBatchMaxima(t *testing.T) {
	for _, codec := range []kgo.CompressionCodec{kgo.NoCompression(), kgo.GzipCompression(), kgo.SnappyCompression(), kgo.Lz4Compression(), kgo.ZstdCompression()} {
		compressor, err := kgo.DefaultCompressor(codec)
		if err != nil {
			t.Fatal(err)
		}
		batch := buildRecoveryBatch(5, 100, []int64{0, 200, 50})
		compressed, actual := batch.Bytes[recordBatchHeaderLen:], kgo.CodecNone
		if compressor != nil {
			compressed, actual = compressor.Compress(new(bytes.Buffer), compressed)
		}
		batch.Bytes = append(batch.Bytes[:recordBatchHeaderLen:recordBatchHeaderLen], compressed...)
		binary.BigEndian.PutUint16(batch.Bytes[21:23], uint16(actual))
		binary.BigEndian.PutUint32(batch.Bytes[8:12], uint32(len(batch.Bytes)-batchFrameHeaderLen))
		binary.BigEndian.PutUint64(batch.Bytes[35:43], 0)
		binary.BigEndian.PutUint32(batch.Bytes[17:21], crc32Checksum(batch.Bytes[21:]))
		original := append([]byte(nil), batch.Bytes...)
		artifact, err := BuildSegment(SegmentWriterConfig{}, []RecordBatch{batch}, time.Unix(1, 0))
		if err != nil {
			t.Fatal(err)
		}
		stored := artifact.SegmentBytes[segmentHeaderLen : len(artifact.SegmentBytes)-segmentFooterLen]
		if binary.BigEndian.Uint16(artifact.SegmentBytes[6:8]) != segmentFlagVerifiedTimestamps || binary.BigEndian.Uint64(stored[35:43]) != 300 || binary.BigEndian.Uint32(stored[17:21]) != crc32Checksum(stored[21:]) {
			t.Fatalf("codec %d: unverified stored timestamps", actual)
		}
		if !bytes.Equal(original, batch.Bytes) {
			t.Fatal("segment build mutated its input")
		}
	}
}
