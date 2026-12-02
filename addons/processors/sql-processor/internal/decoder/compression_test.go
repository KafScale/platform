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
	"fmt"
	"strings"
	"testing"

	"github.com/klauspost/compress/s2"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type codecRecord struct {
	key, value string
	header     string
}

func codecRecordBytes(offsetDelta int64, r codecRecord) []byte {
	body := []byte{0}
	body = binary.AppendVarint(body, offsetDelta*10)
	body = binary.AppendVarint(body, offsetDelta)
	body = binary.AppendVarint(body, int64(len(r.key)))
	body = append(body, r.key...)
	body = binary.AppendVarint(body, int64(len(r.value)))
	body = append(body, r.value...)
	if r.header == "" {
		body = binary.AppendVarint(body, 0)
	} else {
		body = binary.AppendVarint(body, 1)
		body = binary.AppendVarint(body, int64(len("h")))
		body = append(body, 'h')
		body = binary.AppendVarint(body, int64(len(r.header)))
		body = append(body, r.header...)
	}
	return append(binary.AppendVarint(nil, int64(len(body))), body...)
}

func codecBatch(t *testing.T, baseOffset int64, codec kgo.CompressionCodecType, compress func([]byte) []byte, records ...codecRecord) []byte {
	t.Helper()
	var raw []byte
	for i, r := range records {
		raw = append(raw, codecRecordBytes(int64(i), r)...)
	}
	data := raw
	if compress != nil {
		data = compress(raw)
	}
	batch := kmsg.RecordBatch{
		FirstOffset:     baseOffset,
		Magic:           2,
		Attributes:      int16(codec),
		LastOffsetDelta: int32(len(records) - 1),
		FirstTimestamp:  1_700_000_000_000,
		MaxTimestamp:    1_700_000_000_000 + int64(len(records)-1)*10,
		ProducerID:      -1,
		ProducerEpoch:   -1,
		FirstSequence:   -1,
		NumRecords:      int32(len(records)),
		Records:         data,
	}
	batch.Length = int32(49 + len(data))
	return batch.AppendTo(nil)
}

func kgoCompress(t *testing.T, codec kgo.CompressionCodec) func([]byte) []byte {
	t.Helper()
	compressor, err := kgo.DefaultCompressor(codec)
	if err != nil {
		t.Fatal(err)
	}
	return func(raw []byte) []byte {
		out, _ := compressor.Compress(new(bytes.Buffer), raw)
		return append([]byte(nil), out...)
	}
}

func xerialSnappy(raw []byte) []byte {
	out := []byte{0x82, 'S', 'N', 'A', 'P', 'P', 'Y', 0, 0, 0, 0, 1, 0, 0, 0, 1}
	half := len(raw) / 2
	for _, chunk := range [][]byte{raw[:half], raw[half:]} {
		block := s2.EncodeSnappy(nil, chunk)
		out = binary.BigEndian.AppendUint32(out, uint32(len(block)))
		out = append(out, block...)
	}
	return out
}

func codecSegment(batches ...[]byte) []byte {
	segment := make([]byte, segmentHeaderLen)
	copy(segment, segmentMagic)
	for _, batch := range batches {
		segment = append(segment, batch...)
	}
	return append(segment, make([]byte, segmentFooterLen)...)
}

func TestDecodeSegmentReadsEveryCompressionCodec(t *testing.T) {
	codecs := []struct {
		name     string
		codec    kgo.CompressionCodecType
		compress func(t *testing.T) func([]byte) []byte
	}{
		{"none", kgo.CodecNone, func(t *testing.T) func([]byte) []byte { return nil }},
		{"gzip", kgo.CodecGzip, func(t *testing.T) func([]byte) []byte { return kgoCompress(t, kgo.GzipCompression()) }},
		{"snappy", kgo.CodecSnappy, func(t *testing.T) func([]byte) []byte { return kgoCompress(t, kgo.SnappyCompression()) }},
		{"snappy xerial framing", kgo.CodecSnappy, func(t *testing.T) func([]byte) []byte { return xerialSnappy }},
		{"lz4", kgo.CodecLz4, func(t *testing.T) func([]byte) []byte { return kgoCompress(t, kgo.Lz4Compression()) }},
		{"zstd", kgo.CodecZstd, func(t *testing.T) func([]byte) []byte { return kgoCompress(t, kgo.ZstdCompression()) }},
	}
	for _, tc := range codecs {
		t.Run(tc.name, func(t *testing.T) {
			var compressed []codecRecord
			for i := 0; i < 20; i++ {
				compressed = append(compressed, codecRecord{key: fmt.Sprintf("k%d", i), value: strings.Repeat(fmt.Sprintf("value-%d ", i), 8), header: "h"})
			}
			segment := codecSegment(
				codecBatch(t, 100, kgo.CodecNone, nil, codecRecord{key: "plain-0", value: "a"}, codecRecord{key: "plain-1", value: "b"}),
				codecBatch(t, 102, tc.codec, tc.compress(t), compressed...),
				codecBatch(t, 122, kgo.CodecNone, nil, codecRecord{key: "plain-2", value: "c"}),
			)
			records, err := decodeSegment(segment, "orders", 3, 0)
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			if len(records) != 23 {
				t.Fatalf("got %d records, want 23", len(records))
			}
			for i, r := range records {
				if r.Offset != int64(100+i) || r.Topic != "orders" || r.Partition != 3 {
					t.Fatalf("record %d: offset %d topic %s partition %d", i, r.Offset, r.Topic, r.Partition)
				}
			}
			for i := 0; i < 20; i++ {
				r := records[2+i]
				if string(r.Key) != compressed[i].key || string(r.Value) != compressed[i].value {
					t.Fatalf("record %d: %q %q", i, r.Key, r.Value)
				}
				if r.Timestamp != 1_700_000_000_000+int64(i)*10 {
					t.Fatalf("record %d timestamp %d", i, r.Timestamp)
				}
				if len(r.Headers) != 1 || r.Headers[0].Key != "h" || string(r.Headers[0].Value) != "h" {
					t.Fatalf("record %d headers %+v", i, r.Headers)
				}
			}
			if string(records[22].Key) != "plain-2" {
				t.Fatalf("batch after the compressed one: %q", records[22].Key)
			}
		})
	}
}

func TestDecodeSegmentReportsUndecodableBatches(t *testing.T) {
	good := codecBatch(t, 0, kgo.CodecNone, nil, codecRecord{key: "k", value: "v"})
	garbage := func([]byte) []byte { return []byte("this is not compressed data at all") }
	cases := []struct {
		name  string
		batch []byte
		want  string
	}{
		{"corrupt gzip", codecBatch(t, 1, kgo.CodecGzip, garbage, codecRecord{key: "k", value: "v"}), "decompress gzip batch at offset 1"},
		{"corrupt snappy", codecBatch(t, 1, kgo.CodecSnappy, garbage, codecRecord{key: "k", value: "v"}), "decompress snappy batch at offset 1"},
		{"corrupt lz4", codecBatch(t, 1, kgo.CodecLz4, garbage, codecRecord{key: "k", value: "v"}), "decompress lz4 batch at offset 1"},
		{"corrupt zstd", codecBatch(t, 1, kgo.CodecZstd, garbage, codecRecord{key: "k", value: "v"}), "decompress zstd batch at offset 1"},
		{"unknown codec", codecBatch(t, 1, kgo.CompressionCodecType(5), nil, codecRecord{key: "k", value: "v"}), "batch at offset 1 uses unknown compression codec 5"},
		{"truncated records", codecBatch(t, 1, kgo.CodecGzip, func(raw []byte) []byte { return kgoCompress(t, kgo.GzipCompression())(raw[:len(raw)-3]) }, codecRecord{key: "k", value: "v"}), "decode record 0 of the batch at offset 1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := decodeSegment(codecSegment(good, tc.batch), "orders", 0, 0)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want an error containing %q", err, tc.want)
			}
		})
	}
}
