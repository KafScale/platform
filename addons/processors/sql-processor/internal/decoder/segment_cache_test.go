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
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/config"
	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

type versionedObject struct {
	data     []byte
	modified time.Time
	etag     string
}

type versionedClient struct {
	mu      sync.Mutex
	objects map[string]versionedObject
	calls   map[string]int
}

func newVersionedClient() *versionedClient {
	return &versionedClient{objects: map[string]versionedObject{}, calls: map[string]int{}}
}

func (c *versionedClient) GetObject(_ context.Context, params *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	key := aws.ToString(params.Key)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls[key]++
	object, ok := c.objects[key]
	if !ok {
		return nil, &types.NoSuchKey{}
	}
	return &s3.GetObjectOutput{
		Body:         io.NopCloser(bytes.NewReader(object.data)),
		ETag:         aws.String(object.etag),
		LastModified: aws.Time(object.modified),
	}, nil
}

func (c *versionedClient) put(key, value, etag string, modified time.Time) Segment {
	data := buildSegment(buildBatch(1, 1000, buildRecord(0, 0, []byte("k"), []byte(value))))
	c.mu.Lock()
	c.objects[key] = versionedObject{data: data, modified: modified, etag: etag}
	c.mu.Unlock()
	return Segment{Key: key, Topic: "orders", Version: SegmentVersion{Size: int64(len(data)), Modified: modified.Add(123 * time.Millisecond), ETag: etag}}
}

func (c *versionedClient) count(key string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls[key]
}

func newCachedDecoder(client GetObjectAPI, maxBytes, maxSegmentBytes int64) *s3Decoder {
	return NewS3(client, config.Config{
		S3:           config.S3Config{Bucket: "test-bucket"},
		SegmentCache: config.SegmentCacheConfig{MaxBytes: maxBytes, MaxSegmentBytes: maxSegmentBytes},
	}).(*s3Decoder)
}

func decodeValue(t *testing.T, dec *s3Decoder, segment Segment) string {
	t.Helper()
	records, err := dec.DecodeSegment(context.Background(), segment)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 1 {
		t.Fatalf("got %d records", len(records))
	}
	return string(records[0].Value)
}

var listed = time.Unix(1_800_000_000, 0).UTC()

func TestSegmentCacheServesTheSecondReadFromMemory(t *testing.T) {
	client := newVersionedClient()
	segment := client.put("a.kfs", "one", `"e1"`, listed)
	dec := newCachedDecoder(client, 1<<20, 1<<20)
	hits := testutil.ToFloat64(metrics.SegmentCacheHits)
	misses := testutil.ToFloat64(metrics.SegmentCacheMisses)
	for i := 0; i < 3; i++ {
		if got := decodeValue(t, dec, segment); got != "one" {
			t.Fatalf("read %d got %q", i, got)
		}
	}
	if n := client.count("a.kfs"); n != 1 {
		t.Fatalf("downloaded %d times, want once", n)
	}
	if got := testutil.ToFloat64(metrics.SegmentCacheHits) - hits; got != 2 {
		t.Fatalf("cache hits +%v, want +2", got)
	}
	if got := testutil.ToFloat64(metrics.SegmentCacheMisses) - misses; got != 1 {
		t.Fatalf("cache misses +%v, want +1", got)
	}
}

func TestSegmentCacheEvictsTheLeastRecentlyUsedSegmentByByteLimit(t *testing.T) {
	client := newVersionedClient()
	a := client.put("a.kfs", "aaaa", `"a"`, listed)
	b := client.put("b.kfs", "bbbb", `"b"`, listed)
	c := client.put("c.kfs", "cccc", `"c"`, listed)
	limit := a.Version.Size*2 + a.Version.Size/2
	dec := newCachedDecoder(client, limit, limit)
	decodeValue(t, dec, a)
	decodeValue(t, dec, b)
	decodeValue(t, dec, a)
	decodeValue(t, dec, c)
	if got := dec.cache.bytes(); got > limit {
		t.Fatalf("cache holds %d bytes, limit %d", got, limit)
	}
	if got := dec.cache.len(); got != 2 {
		t.Fatalf("cache holds %d segments, want 2", got)
	}
	decodeValue(t, dec, a)
	decodeValue(t, dec, c)
	if client.count("a.kfs") != 1 || client.count("c.kfs") != 1 {
		t.Fatalf("recently used segments were evicted: a %d, c %d downloads", client.count("a.kfs"), client.count("c.kfs"))
	}
	decodeValue(t, dec, b)
	if n := client.count("b.kfs"); n != 2 {
		t.Fatalf("least recently used segment downloaded %d times, want 2", n)
	}
}

func TestSegmentCacheSkipsSegmentsOverTheSegmentLimit(t *testing.T) {
	client := newVersionedClient()
	segment := client.put("a.kfs", "one", `"e1"`, listed)
	dec := newCachedDecoder(client, 1<<20, segment.Version.Size-1)
	decodeValue(t, dec, segment)
	decodeValue(t, dec, segment)
	if n := client.count("a.kfs"); n != 2 || dec.cache.len() != 0 {
		t.Fatalf("oversized segment: %d downloads, %d cached", n, dec.cache.len())
	}
}

func TestSegmentCacheRefetchesARewrittenSegment(t *testing.T) {
	client := newVersionedClient()
	dec := newCachedDecoder(client, 1<<20, 1<<20)
	first := client.put("a.kfs", "one", `"e1"`, listed)
	decodeValue(t, dec, first)

	resized := client.put("a.kfs", "longer", `"e2"`, listed)
	if got := decodeValue(t, dec, resized); got != "longer" {
		t.Fatalf("size change: got %q", got)
	}
	retagged := client.put("a.kfs", "lonGer", `"e3"`, listed)
	if retagged.Version.Size != resized.Version.Size {
		t.Fatal("test segments must have the same size")
	}
	if got := decodeValue(t, dec, retagged); got != "lonGer" {
		t.Fatalf("ETag change: got %q", got)
	}
	touched := client.put("a.kfs", "LonGer", `"e3"`, listed.Add(time.Hour))
	if got := decodeValue(t, dec, touched); got != "LonGer" {
		t.Fatalf("last modified change: got %q", got)
	}
	if n := client.count("a.kfs"); n != 4 {
		t.Fatalf("downloads %d, want one per version", n)
	}
	decodeValue(t, dec, touched)
	if n := client.count("a.kfs"); n != 4 {
		t.Fatalf("unchanged segment downloaded again: %d", n)
	}
}

func TestSegmentCacheDropsDeletedSegments(t *testing.T) {
	client := newVersionedClient()
	dec := newCachedDecoder(client, 1<<20, 1<<20)
	a := client.put("a.kfs", "one", `"a"`, listed)
	b := client.put("b.kfs", "two", `"b"`, listed)
	other := client.put("other.kfs", "three", `"o"`, listed)
	other.Topic = "payments"
	decodeValue(t, dec, a)
	decodeValue(t, dec, b)
	decodeValue(t, dec, other)

	client.mu.Lock()
	delete(client.objects, "a.kfs")
	client.mu.Unlock()
	dec.RetainSegments("orders", map[string]struct{}{"b.kfs": {}})
	if dec.cache.len() != 2 {
		t.Fatalf("cache holds %d segments, want b and the other topic", dec.cache.len())
	}
	_, err := dec.DecodeSegment(context.Background(), a)
	var missing *types.NoSuchKey
	if !errors.As(err, &missing) {
		t.Fatalf("deleted segment: got %v, want NoSuchKey", err)
	}
	decodeValue(t, dec, b)
	decodeValue(t, dec, other)
	if client.count("b.kfs") != 1 || client.count("other.kfs") != 1 {
		t.Fatal("retained segments were dropped")
	}
}

func TestSegmentCacheSkipsObjectsThatChangedSinceTheListing(t *testing.T) {
	client := newVersionedClient()
	dec := newCachedDecoder(client, 1<<20, 1<<20)
	stale := client.put("a.kfs", "one", `"e1"`, listed)
	client.put("a.kfs", "two", `"e2"`, listed)
	if got := decodeValue(t, dec, stale); got != "two" {
		t.Fatalf("got %q", got)
	}
	if dec.cache.len() != 0 {
		t.Fatal("cached an object that does not match the listing")
	}
	unknown := Segment{Key: "a.kfs", Topic: "orders"}
	decodeValue(t, dec, unknown)
	if dec.cache.len() != 0 {
		t.Fatal("cached a segment without a known version")
	}
}

func TestSegmentCacheOffWithANegativeLimit(t *testing.T) {
	client := newVersionedClient()
	segment := client.put("a.kfs", "one", `"e1"`, listed)
	dec := newCachedDecoder(client, -1, 1<<20)
	decodeValue(t, dec, segment)
	decodeValue(t, dec, segment)
	if dec.cache != nil || client.count("a.kfs") != 2 {
		t.Fatalf("cache %v, downloads %d", dec.cache, client.count("a.kfs"))
	}
}

func TestSegmentCacheKeepsTheDecompressedBudget(t *testing.T) {
	client := newVersionedClient()
	segment := client.put("a.kfs", "a value longer than the budget", `"e1"`, listed)
	dec := NewS3(client, config.Config{
		S3:           config.S3Config{Bucket: "test-bucket"},
		Query:        config.QueryConfig{MaxDecompressedBytes: 8},
		SegmentCache: config.SegmentCacheConfig{MaxBytes: 1 << 20, MaxSegmentBytes: 1 << 20},
	}).(*s3Decoder)
	for i := 0; i < 2; i++ {
		_, err := dec.DecodeSegment(context.Background(), segment)
		if !errors.Is(err, errSegmentDecompressedTooLarge) {
			t.Fatalf("read %d: got %v, want the decompressed budget error", i, err)
		}
	}
	if dec.cache.len() != 0 {
		t.Fatal("cached a segment over the decompressed budget")
	}
}
