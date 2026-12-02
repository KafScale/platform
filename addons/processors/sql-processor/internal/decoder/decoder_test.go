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
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestParseIndex(t *testing.T) {
	data := make([]byte, 16+12)
	copy(data[0:4], []byte(indexMagic))
	binary.BigEndian.PutUint32(data[6:10], 1)
	binary.BigEndian.PutUint64(data[16:24], 42)
	binary.BigEndian.PutUint32(data[24:28], 99)

	entries, err := parseIndex(data)
	if err != nil {
		t.Fatalf("parse index: %v", err)
	}
	if len(entries) != 1 || entries[0].Offset != 42 || entries[0].Position != 99 {
		t.Fatalf("unexpected entries: %+v", entries)
	}
}

func TestParseIndexInvalid(t *testing.T) {
	if _, err := parseIndex([]byte("bad")); err == nil {
		t.Fatalf("expected error for invalid index")
	}
	data := make([]byte, 16)
	copy(data[0:4], []byte("BAD!"))
	if _, err := parseIndex(data); err == nil {
		t.Fatalf("expected error for invalid magic")
	}
}

func TestDecodeSegmentInvalidMagic(t *testing.T) {
	_, err := decodeSegment([]byte("bad"), "orders", 0, 0)
	if err == nil {
		t.Fatalf("expected error for invalid magic")
	}
}

func TestDecodeRecordBatch(t *testing.T) {
	record := buildRecord(0, 0, []byte("k"), []byte("v"))
	batch := buildBatch(5, 1000, record)
	segment := buildSegment(batch)

	records, err := decodeSegment(segment, "orders", 0, 0)
	if err != nil {
		t.Fatalf("decode segment: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(records))
	}
	if records[0].Offset != 5 || string(records[0].Key) != "k" || string(records[0].Value) != "v" {
		t.Fatalf("unexpected record: %+v", records[0])
	}
}

func TestDecodeCountsAndLogsAnUndecodableSegmentOnce(t *testing.T) {
	batch := buildBatch(5, 1000, buildRecord(0, 0, []byte("k"), []byte("v")))
	batch[21], batch[22] = 0, 1
	client := &fakeGetObjectClient{objects: map[string][]byte{"orders/0/bad.kfs": buildSegment(batch)}}
	dec := &s3Decoder{client: client, bucket: "test-bucket", metrics: newS3Metrics()}
	var logs bytes.Buffer
	log.SetOutput(&logs)
	defer log.SetOutput(os.Stderr)
	before := testutil.ToFloat64(metrics.DecodeErrors)
	for i := 0; i < 2; i++ {
		_, err := dec.Decode(context.Background(), "orders/0/bad.kfs", "", "orders", 0)
		if err == nil || !strings.Contains(err.Error(), "orders/0/bad.kfs") || !strings.Contains(err.Error(), "decompress gzip batch at offset 5") {
			t.Fatalf("got %v", err)
		}
	}
	if got := testutil.ToFloat64(metrics.DecodeErrors); got != before+2 {
		t.Fatalf("decode errors %v -> %v, want +2", before, got)
	}
	if n := strings.Count(logs.String(), "segment=orders/0/bad.kfs failed"); n != 1 {
		t.Fatalf("logged %d times, want once:\n%s", n, logs.String())
	}
	if !strings.Contains(logs.String(), "topic=orders partition=0") {
		t.Fatalf("log misses topic and partition: %s", logs.String())
	}
}

func TestDecodeSkipsIndexDownload(t *testing.T) {
	segment := buildSegment(buildBatch(5, 1000, buildRecord(0, 0, []byte("k"), []byte("v"))))
	client := &fakeGetObjectClient{
		objects: map[string][]byte{
			"segment.kfs": segment,
		},
	}
	dec := &s3Decoder{
		client:  client,
		bucket:  "test-bucket",
		metrics: newS3Metrics(),
	}

	records, err := dec.Decode(context.Background(), "segment.kfs", "segment.index", "orders", 0)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(records))
	}
	if len(client.requests) != 1 || client.requests[0] != "segment.kfs" {
		t.Fatalf("unexpected requests: %+v", client.requests)
	}
}

func buildSegment(batch []byte) []byte {
	segment := make([]byte, 0, segmentHeaderLen+len(batch)+segmentFooterLen)
	header := make([]byte, segmentHeaderLen)
	copy(header[0:4], []byte(segmentMagic))
	segment = append(segment, header...)
	segment = append(segment, batch...)
	footer := make([]byte, segmentFooterLen)
	copy(footer[12:16], []byte("END!"))
	segment = append(segment, footer...)
	return segment
}

func buildBatch(baseOffset int64, firstTimestamp int64, record []byte) []byte {
	headerRest := make([]byte, recordBatchHeaderLen-12)
	binary.BigEndian.PutUint64(headerRest[27-12:35-12], uint64(firstTimestamp))
	binary.BigEndian.PutUint32(headerRest[57-12:61-12], 1)
	batchLen := len(headerRest) + len(record)
	frame := make([]byte, 12+batchLen)
	binary.BigEndian.PutUint64(frame[0:8], uint64(baseOffset))
	binary.BigEndian.PutUint32(frame[8:12], uint32(batchLen))
	copy(frame[12:], headerRest)
	copy(frame[12+len(headerRest):], record)
	return frame
}

func buildRecord(tsDelta int32, offsetDelta int32, key []byte, value []byte) []byte {
	payload := makeRecordPayload(tsDelta, offsetDelta, key, value)
	encoded := encodeVarint(int32(len(payload)))
	out := make([]byte, 0, len(encoded)+len(payload))
	out = append(out, encoded...)
	out = append(out, payload...)
	return out
}

func writeVarint(buf *bytes.Buffer, value int32) {
	encoded := encodeVarint(value)
	buf.Write(encoded)
}

func encodeVarint(value int32) []byte {
	zigzag := uint32((value << 1) ^ (value >> 31))
	out := make([]byte, 0, 5)
	for {
		b := byte(zigzag & 0x7f)
		zigzag >>= 7
		if zigzag != 0 {
			b |= 0x80
		}
		out = append(out, b)
		if zigzag == 0 {
			break
		}
	}
	return out
}

func makeRecordPayload(tsDelta int32, offsetDelta int32, key []byte, value []byte) []byte {
	var body bytes.Buffer
	body.WriteByte(0)
	writeVarint(&body, tsDelta)
	writeVarint(&body, offsetDelta)
	writeVarint(&body, int32(len(key)))
	body.Write(key)
	writeVarint(&body, int32(len(value)))
	body.Write(value)
	writeVarint(&body, 0)
	return body.Bytes()
}

type fakeGetObjectClient struct {
	objects  map[string][]byte
	requests []string
}

func (f *fakeGetObjectClient) GetObject(ctx context.Context, params *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	key := aws.ToString(params.Key)
	f.requests = append(f.requests, key)
	data, ok := f.objects[key]
	if !ok {
		return nil, errors.New("missing object")
	}
	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(data))}, nil
}

func TestDecodeVerifiesTheFooterOfADownloadedSegment(t *testing.T) {
	good := buildSegment(buildBatch(5, 1000, buildRecord(0, 0, []byte("k"), []byte("v"))))
	bad := append([]byte(nil), good...)
	copy(bad[len(bad)-4:], "ABC!")
	short := []byte("KA")
	client := &fakeGetObjectClient{objects: map[string][]byte{"good.kfs": good, "bad.kfs": bad, "short.kfs": short}}
	dec := &s3Decoder{client: client, bucket: "test-bucket", metrics: newS3Metrics()}
	before := testutil.ToFloat64(metrics.DecodeErrors)

	records, err := dec.DecodeSegment(context.Background(), Segment{Key: "good.kfs", Topic: "orders", VerifyFooter: true})
	if err != nil || len(records) != 1 {
		t.Fatalf("segment with footer: %d records, %v", len(records), err)
	}
	for _, key := range []string{"bad.kfs", "short.kfs"} {
		_, err = dec.DecodeSegment(context.Background(), Segment{Key: key, Topic: "orders", VerifyFooter: true})
		if !errors.Is(err, ErrIncompleteSegment) {
			t.Fatalf("%s: got %v, want ErrIncompleteSegment", key, err)
		}
	}
	if got := testutil.ToFloat64(metrics.DecodeErrors); got != before {
		t.Fatalf("missing footer counted as decode error: %v -> %v", before, got)
	}
	if _, err = dec.DecodeSegment(context.Background(), Segment{Key: "bad.kfs", Topic: "orders"}); errors.Is(err, ErrIncompleteSegment) {
		t.Fatalf("footer must only be checked when asked for")
	}
	if len(client.requests) != 4 {
		t.Fatalf("requests %v, want one full download per call and no range read", client.requests)
	}
}

func TestDecodeDoesNotCacheASegmentWithoutFooter(t *testing.T) {
	good := buildSegment(buildBatch(5, 1000, buildRecord(0, 0, []byte("k"), []byte("v"))))
	bad := append([]byte(nil), good...)
	copy(bad[len(bad)-4:], "ABC!")
	client := &fakeGetObjectClient{objects: map[string][]byte{"seg.kfs": bad}}
	dec := &s3Decoder{client: client, bucket: "test-bucket", metrics: newS3Metrics(), cache: newSegmentCache(1<<20, 1<<20)}
	version := SegmentVersion{Size: int64(len(bad)), Modified: time.Unix(1_800_000_000, 0)}
	if _, err := dec.DecodeSegment(context.Background(), Segment{Key: "seg.kfs", Topic: "orders", Version: version, VerifyFooter: true}); !errors.Is(err, ErrIncompleteSegment) {
		t.Fatalf("got %v", err)
	}
	if _, cached := dec.cache.get("seg.kfs", version); cached {
		t.Fatalf("segment without footer was cached")
	}
}
