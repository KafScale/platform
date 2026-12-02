// Copyright 2025, 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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

package decoder

import (
	"bytes"
	"encoding/binary"
	"errors"
	"runtime"
	"strings"
	"testing"

	"github.com/klauspost/compress/s2"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func allocatedDuring(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func withDecompressLimit(t *testing.T, limit int64) {
	t.Helper()
	previous := batchDecompressor
	batchDecompressor = newDecompressor(limit)
	t.Cleanup(func() { batchDecompressor = previous })
}

func rawBatch(raw []byte, numRecords int32, codec kgo.CompressionCodecType) []byte {
	batch := kmsg.RecordBatch{
		FirstOffset:    7,
		Magic:          2,
		Attributes:     int16(codec),
		FirstTimestamp: 1_700_000_000_000,
		MaxTimestamp:   1_700_000_000_000,
		ProducerID:     -1,
		ProducerEpoch:  -1,
		FirstSequence:  -1,
		NumRecords:     numRecords,
		Records:        raw,
	}
	batch.Length = int32(49 + len(raw))
	return batch.AppendTo(nil)
}

func TestDecompressedSizeLimitAppliesToEveryCodec(t *testing.T) {
	const limit = 1 << 20
	const bombSize = 64 << 20
	bomb := codecRecord{key: "k", value: strings.Repeat("\x00", bombSize)}
	small := codecRecord{key: "k", value: strings.Repeat("a", 4096)}
	codecs := []struct {
		name     string
		codec    kgo.CompressionCodecType
		compress func(t *testing.T) func([]byte) []byte
		label    string
	}{
		{"gzip", kgo.CodecGzip, func(t *testing.T) func([]byte) []byte { return kgoCompress(t, kgo.GzipCompression()) }, "gzip"},
		{"snappy", kgo.CodecSnappy, func(t *testing.T) func([]byte) []byte { return kgoCompress(t, kgo.SnappyCompression()) }, "snappy"},
		{"snappy xerial framing", kgo.CodecSnappy, func(t *testing.T) func([]byte) []byte { return xerialSnappy }, "snappy"},
		{"lz4", kgo.CodecLz4, func(t *testing.T) func([]byte) []byte { return kgoCompress(t, kgo.Lz4Compression()) }, "lz4"},
		{"zstd", kgo.CodecZstd, func(t *testing.T) func([]byte) []byte { return kgoCompress(t, kgo.ZstdCompression()) }, "zstd"},
	}
	for _, tc := range codecs {
		t.Run(tc.name, func(t *testing.T) {
			withDecompressLimit(t, limit)
			compress := tc.compress(t)
			bombBatch := codecBatch(t, 7, tc.codec, compress, bomb)
			if len(bombBatch) > bombSize/16 {
				t.Fatalf("test batch is %d bytes, not a bomb", len(bombBatch))
			}
			var err error
			allocated := allocatedDuring(func() {
				_, err = decodeSegment(codecSegment(bombBatch), "orders", 0, 0)
			})
			want := "decompress " + tc.label + " batch at offset 7"
			if err == nil || !strings.Contains(err.Error(), want) || !errors.Is(err, errDecompressedTooLarge) {
				t.Fatalf("got %v, want %q wrapping the size limit error", err, want)
			}
			if allocated > bombSize/3 {
				t.Fatalf("decoding the bomb of %d bytes allocated %d bytes", bombSize, allocated)
			}
			records, err := decodeSegment(codecSegment(codecBatch(t, 7, tc.codec, compress, small)), "orders", 0, 0)
			if err != nil || len(records) != 1 || len(records[0].Value) != 4096 {
				t.Fatalf("batch under the limit: %v %v", records, err)
			}
		})
	}
}

func TestSnappyLengthHeaderIsCheckedBeforeDecoding(t *testing.T) {
	const limit = 1 << 20
	d := newDecompressor(limit)
	huge := binary.AppendUvarint(nil, 1<<31)
	huge = append(huge, 0, 'x')
	chunk := binary.AppendUvarint(nil, 600<<10)
	chunk = append(chunk, 0, 'x')
	xerial := []byte{0x82, 'S', 'N', 'A', 'P', 'P', 'Y', 0, 0, 0, 0, 1, 0, 0, 0, 1}
	for i := 0; i < 3; i++ {
		xerial = binary.BigEndian.AppendUint32(xerial, uint32(len(chunk)))
		xerial = append(xerial, chunk...)
	}
	for name, data := range map[string][]byte{"raw header": huge, "xerial chunks add up": xerial} {
		t.Run(name, func(t *testing.T) {
			var err error
			allocated := allocatedDuring(func() { _, err = d.decompress(data, 2, d.limit) })
			if !errors.Is(err, errDecompressedTooLarge) {
				t.Fatalf("got %v, want the size limit error", err)
			}
			if allocated > limit {
				t.Fatalf("allocated %d bytes for a rejected header", allocated)
			}
		})
	}
}

func TestHugeRecordCountInTheHeaderDoesNotAllocate(t *testing.T) {
	one := codecRecordBytes(0, codecRecord{key: "k", value: "v"})
	cases := map[string][]byte{
		"plain": rawBatch(one, 1<<31-1, kgo.CodecNone),
		"gzip":  rawBatch(kgoCompress(t, kgo.GzipCompression())(one), 1<<31-1, kgo.CodecGzip),
	}
	for name, batch := range cases {
		t.Run(name, func(t *testing.T) {
			var err error
			allocated := allocatedDuring(func() { _, err = decodeSegment(codecSegment(batch), "orders", 0, 0) })
			if err == nil || !strings.Contains(err.Error(), "decode record 1 of the batch at offset 7") {
				t.Fatalf("got %v", err)
			}
			if allocated > 4<<20 {
				t.Fatalf("a batch of %d bytes with a huge record count allocated %d bytes", len(batch), allocated)
			}
		})
	}
}

func TestHostileLengthsInsideARecordAreRejected(t *testing.T) {
	const big = 1 << 29
	varint := func(values ...int64) []byte {
		var out []byte
		for _, v := range values {
			out = binary.AppendVarint(out, v)
		}
		return out
	}
	withLength := func(body []byte) []byte {
		return append(binary.AppendVarint(nil, int64(len(body))), body...)
	}
	cases := []struct {
		name string
		raw  []byte
		want string
	}{
		{"record length", append(binary.AppendVarint(nil, big), 0, 0, 0), "exceeds"},
		{"key length", withLength(append([]byte{0}, varint(0, 0, big)...)), "unexpected EOF"},
		{"value length", withLength(append([]byte{0}, varint(0, 0, -1, big)...)), "unexpected EOF"},
		{"header count", withLength(append([]byte{0}, varint(0, 0, -1, -1, big)...)), "EOF"},
		{"negative header count", withLength(append([]byte{0}, varint(0, 0, -1, -1, -5)...)), "invalid header count"},
		{"header key length", withLength(append([]byte{0}, varint(0, 0, -1, -1, 1, big)...)), "unexpected EOF"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var err error
			allocated := allocatedDuring(func() {
				_, err = decodeSegment(codecSegment(rawBatch(tc.raw, 1, kgo.CodecNone)), "orders", 0, 0)
			})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want an error containing %q", err, tc.want)
			}
			if allocated > 4<<20 {
				t.Fatalf("allocated %d bytes for a hostile length", allocated)
			}
		})
	}
}

func TestSnappyAndXerialStillDecodeUnderTheLimit(t *testing.T) {
	d := newDecompressor(1 << 20)
	raw := bytes.Repeat([]byte("kafscale "), 1000)
	for name, data := range map[string][]byte{"raw": s2.EncodeSnappy(nil, raw), "xerial": xerialSnappy(raw)} {
		out, err := d.decompress(data, 2, d.limit)
		if err != nil || !bytes.Equal(out, raw) {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

func TestSegmentDecompressedBudgetCountsEveryBatch(t *testing.T) {
	const budget = 1 << 20
	const perBatch = 300 << 10
	record := codecRecord{key: "k", value: strings.Repeat("\x00", perBatch)}
	compress := kgoCompress(t, kgo.GzipCompression())
	var compressed [][]byte
	var plain [][]byte
	for i := 0; i < 5; i++ {
		compressed = append(compressed, codecBatch(t, int64(i*10), kgo.CodecGzip, compress, record))
		plain = append(plain, codecBatch(t, int64(i*10), kgo.CodecNone, nil, record))
	}
	if len(compressed[0]) > maxDecompressedBatchBytes/8 {
		t.Fatalf("a test batch is %d bytes, not under the batch limit", len(compressed[0]))
	}
	for name, batches := range map[string][][]byte{"gzip": compressed, "uncompressed": plain} {
		t.Run(name, func(t *testing.T) {
			_, err := decodeSegment(codecSegment(batches...), "orders", 0, budget)
			if err == nil || !errors.Is(err, errSegmentDecompressedTooLarge) {
				t.Fatalf("got %v, want the segment budget error", err)
			}
			if !strings.Contains(err.Error(), "offset 30") && !strings.Contains(err.Error(), "offset 40") {
				t.Fatalf("error does not name the batch that crossed the budget: %v", err)
			}
			under, err := decodeSegment(codecSegment(batches[:2]...), "orders", 0, budget)
			if err != nil || len(under) != 2 {
				t.Fatalf("two batches under the budget: %d records, %v", len(under), err)
			}
		})
	}
}
