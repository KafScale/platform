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

package discovery

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type fakeObject struct {
	data     []byte
	modified time.Time
}

type fakeBucket struct {
	mu          sync.Mutex
	objects     map[string]fakeObject
	lists       atomic.Int64
	gets        atomic.Int64
	prefixes    []string
	getDelay    time.Duration
	onGet       func()
	inFlight    atomic.Int64
	maxInFlight atomic.Int64
}

func newFakeBucket() *fakeBucket {
	return &fakeBucket{objects: make(map[string]fakeObject)}
}

func (b *fakeBucket) put(key string, data []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.objects[key] = fakeObject{data: data, modified: time.Unix(1_700_000_000+int64(len(b.objects)), 0)}
}

func (b *fakeBucket) remove(key string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.objects, key)
}

func (b *fakeBucket) addSegment(topic string, partition int32, base int64, complete bool) string {
	stem := fmt.Sprintf("ns/%s/%d/segment-%020d", topic, partition, base)
	footer := "END!"
	if !complete {
		footer = "ABC!"
	}
	b.put(stem+".kfs", []byte("KAFS segment body "+footer))
	b.put(stem+".index", []byte("IDX"))
	return stem + ".kfs"
}

func (b *fakeBucket) ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	b.lists.Add(1)
	prefix := aws.ToString(in.Prefix)
	b.mu.Lock()
	b.prefixes = append(b.prefixes, prefix)
	keys := make([]string, 0, len(b.objects))
	for key := range b.objects {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	start := 0
	if token := aws.ToString(in.ContinuationToken); token != "" {
		start, _ = strconv.Atoi(token)
	}
	end := min(start+1000, len(keys))
	out := &s3.ListObjectsV2Output{}
	for _, key := range keys[start:end] {
		obj := b.objects[key]
		out.Contents = append(out.Contents, types.Object{Key: aws.String(key), Size: aws.Int64(int64(len(obj.data))), LastModified: aws.Time(obj.modified)})
	}
	b.mu.Unlock()
	if end < len(keys) {
		out.IsTruncated = aws.Bool(true)
		out.NextContinuationToken = aws.String(strconv.Itoa(end))
	}
	return out, nil
}

func (b *fakeBucket) GetObject(ctx context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	b.gets.Add(1)
	now := b.inFlight.Add(1)
	defer b.inFlight.Add(-1)
	for {
		seen := b.maxInFlight.Load()
		if now <= seen || b.maxInFlight.CompareAndSwap(seen, now) {
			break
		}
	}
	if b.onGet != nil {
		b.onGet()
	}
	if b.getDelay > 0 {
		time.Sleep(b.getDelay)
	}
	b.mu.Lock()
	obj, ok := b.objects[aws.ToString(in.Key)]
	b.mu.Unlock()
	if !ok {
		return nil, &types.NoSuchKey{}
	}
	data := obj.data
	if r := aws.ToString(in.Range); strings.HasPrefix(r, "bytes=-") {
		n, _ := strconv.Atoi(strings.TrimPrefix(r, "bytes=-"))
		if n < len(data) {
			data = data[len(data)-n:]
		}
	}
	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(data))}, nil
}

func fillBusyBucket(b *fakeBucket, segments int) {
	for i := 0; i < segments; i++ {
		b.addSegment("busy", int32(i%4), int64(i*70), true)
	}
}

func testLister(b *fakeBucket, verifiedMax, concurrency int) *s3Lister {
	return &s3Lister{client: b, bucket: "bucket", prefix: "ns/", verified: newVerifiedSegments(verifiedMax), concurrency: concurrency}
}

func TestListTopicsReadsOnlyThePrefixOfTheQueriedTopic(t *testing.T) {
	b := newFakeBucket()
	fillBusyBucket(b, 2000)
	for i := 0; i < 4; i++ {
		b.addSegment("smoke", 0, int64(i*10), true)
	}
	b.addSegment("smoke@2", 1, 0, true)
	b.addSegment("smokers", 0, 0, true)
	l := testLister(b, 0, 0)

	segments, err := l.ListTopics(context.Background(), []string{"smoke"})
	if err != nil {
		t.Fatal(err)
	}
	if len(segments) != 5 {
		t.Fatalf("got %d segments, want 5", len(segments))
	}
	for _, segment := range segments {
		if segment.Topic != "smoke" {
			t.Fatalf("listed segment of topic %q", segment.Topic)
		}
	}
	if got := b.gets.Load(); got != 5 {
		t.Fatalf("footer checks %d, want 5", got)
	}
	if b.lists.Load() != 1 || b.prefixes[0] != "ns/smoke" {
		t.Fatalf("list calls %d with prefixes %v, want one call for ns/smoke", b.lists.Load(), b.prefixes)
	}
}

func TestDiscoveryChecksEachFooterOnceAt2000Segments(t *testing.T) {
	b := newFakeBucket()
	fillBusyBucket(b, 2000)
	l := testLister(b, 0, 0)
	ctx := context.Background()

	segments, err := l.ListCompleted(ctx)
	if err != nil || len(segments) != 2000 {
		t.Fatalf("first listing: %d segments, %v", len(segments), err)
	}
	if got := b.gets.Load(); got != 2000 {
		t.Fatalf("first listing made %d footer checks, want 2000", got)
	}
	for i := 0; i < 3; i++ {
		segments, err = l.ListCompleted(ctx)
		if err != nil || len(segments) != 2000 {
			t.Fatalf("listing %d: %d segments, %v", i, len(segments), err)
		}
	}
	if got := b.gets.Load(); got != 2000 {
		t.Fatalf("later listings made %d more footer checks, want 0", got-2000)
	}
	if got := b.lists.Load(); got != 4*4 {
		t.Fatalf("list calls %d, want 4 pages per listing", got)
	}
	if segments[0].MaxOffset == nil || *segments[0].MaxOffset != 279 {
		t.Fatalf("max offset of the first segment: %v", segments[0].MaxOffset)
	}

	for i := 2000; i < 2010; i++ {
		b.addSegment("busy", int32(i%4), int64(i*70), true)
	}
	if segments, _ = l.ListCompleted(ctx); len(segments) != 2010 {
		t.Fatalf("got %d segments after adding 10", len(segments))
	}
	if got := b.gets.Load(); got != 2010 {
		t.Fatalf("new segments needed %d footer checks, want 10", got-2000)
	}

	for i := 0; i < 500; i++ {
		b.remove(fmt.Sprintf("ns/busy/%d/segment-%020d.kfs", i%4, i*70))
	}
	if segments, _ = l.ListCompleted(ctx); len(segments) != 1510 {
		t.Fatalf("got %d segments after deleting 500", len(segments))
	}
	if got := l.verified.len(); got != 1510 {
		t.Fatalf("verified cache keeps %d entries, want 1510 after deletes", got)
	}
}

func TestIncompleteOrReplacedSegmentsAreCheckedAgain(t *testing.T) {
	b := newFakeBucket()
	key := b.addSegment("orders", 0, 0, false)
	l := testLister(b, 0, 0)
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if segments, err := l.ListTopics(ctx, []string{"orders"}); err != nil || len(segments) != 0 {
			t.Fatalf("segment without footer listed: %v %v", segments, err)
		}
	}
	if got := b.gets.Load(); got != 2 {
		t.Fatalf("footer checks %d, want 2", got)
	}
	b.put(key, []byte("KAFS longer segment body END!"))
	if segments, _ := l.ListTopics(ctx, []string{"orders"}); len(segments) != 1 {
		t.Fatalf("completed segment not listed: %v", segments)
	}
	if segments, _ := l.ListTopics(ctx, []string{"orders"}); len(segments) != 1 {
		t.Fatalf("verified segment not listed: %v", segments)
	}
	if got := b.gets.Load(); got != 3 {
		t.Fatalf("footer checks %d, want 3", got)
	}
	b.put(key, []byte("KAFS replaced body ABC!"))
	if segments, _ := l.ListTopics(ctx, []string{"orders"}); len(segments) != 0 {
		t.Fatalf("replaced segment without footer listed: %v", segments)
	}
}

func TestFooterChecksRunInParallelUpToTheBound(t *testing.T) {
	const bound = 4
	b := newFakeBucket()
	for i := 0; i < 40; i++ {
		b.addSegment("orders", 0, int64(i), true)
	}
	full := make(chan struct{})
	var once sync.Once
	b.onGet = func() {
		if b.inFlight.Load() >= bound {
			once.Do(func() { close(full) })
		}
		select {
		case <-full:
		case <-time.After(10 * time.Second):
			t.Error("footer checks did not run in parallel")
		}
	}
	segments, err := testLister(b, 0, bound).ListCompleted(context.Background())
	if err != nil || len(segments) != 40 {
		t.Fatalf("%d segments, %v", len(segments), err)
	}
	if got := b.maxInFlight.Load(); got != bound {
		t.Fatalf("max parallel footer checks %d, want %d", got, bound)
	}
}

func TestVerifiedSegmentCacheIsBounded(t *testing.T) {
	b := newFakeBucket()
	fillBusyBucket(b, 300)
	l := testLister(b, 100, 0)
	for i := 0; i < 2; i++ {
		if segments, err := l.ListCompleted(context.Background()); err != nil || len(segments) != 300 {
			t.Fatalf("%d segments, %v", len(segments), err)
		}
	}
	if got := l.verified.len(); got != 100 {
		t.Fatalf("cache holds %d entries, want 100", got)
	}
	disabled := testLister(newFakeBucket(), -1, 0)
	disabled.client.(*fakeBucket).addSegment("orders", 0, 0, true)
	for i := 0; i < 2; i++ {
		if _, err := disabled.ListCompleted(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if got := disabled.client.(*fakeBucket).gets.Load(); got != 2 {
		t.Fatalf("disabled cache made %d footer checks, want 2", got)
	}
}

func TestCachedListerKeepsEachTopicUntilTheTTL(t *testing.T) {
	b := newFakeBucket()
	fillBusyBucket(b, 2000)
	b.addSegment("smoke", 0, 0, true)
	c := newCachedLister(testLister(b, 0, 0), time.Minute, 10000)
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		segments, err := ListTopics(ctx, c, []string{"smoke"})
		if err != nil || len(segments) != 1 {
			t.Fatalf("%d segments, %v", len(segments), err)
		}
	}
	if b.lists.Load() != 1 || b.gets.Load() != 1 {
		t.Fatalf("lists %d gets %d, want 1 and 1", b.lists.Load(), b.gets.Load())
	}
	empty, err := ListTopics(ctx, c, []string{"orders"})
	if err != nil || len(empty) != 0 {
		t.Fatalf("%v %v", empty, err)
	}
	if _, err := ListTopics(ctx, c, []string{"orders"}); err != nil || b.lists.Load() != 2 {
		t.Fatalf("empty topic not cached: lists %d, %v", b.lists.Load(), err)
	}
	if segments, _ := ListTopics(ctx, c, []string{"smoke", "busy"}); len(segments) != 2001 {
		t.Fatalf("join listing returned %d segments", len(segments))
	}
	if got := b.lists.Load(); got != 6 {
		t.Fatalf("lists %d, want 4 pages more for busy only", got)
	}

	small := newCachedLister(testLister(b, 0, 0), time.Minute, 10)
	for i := 0; i < 2; i++ {
		if _, err := ListTopics(ctx, small, []string{"busy"}); err != nil {
			t.Fatal(err)
		}
	}
	if got := b.lists.Load(); got != 14 {
		t.Fatalf("topic larger than max_entries was cached: lists %d", got)
	}
}

func BenchmarkListTopicsWith2000SegmentsInTheBucket(b *testing.B) {
	bucket := newFakeBucket()
	fillBusyBucket(bucket, 2000)
	for i := 0; i < 4; i++ {
		bucket.addSegment("smoke", 0, int64(i*10), true)
	}
	bucket.getDelay = time.Millisecond
	ctx := context.Background()
	run := func(b *testing.B, list func(l *s3Lister) error, fresh bool) {
		l := testLister(bucket, 0, 0)
		if err := list(l); err != nil {
			b.Fatal(err)
		}
		startGets := bucket.gets.Load()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if fresh {
				l = testLister(bucket, 0, 0)
			}
			if err := list(l); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(bucket.gets.Load()-startGets)/float64(b.N), "footer_gets/op")
	}
	smoke := func(l *s3Lister) error { _, err := l.ListTopics(ctx, []string{"smoke"}); return err }
	all := func(l *s3Lister) error { _, err := l.ListCompleted(ctx); return err }
	b.Run("one topic", func(b *testing.B) { run(b, smoke, false) })
	b.Run("whole bucket cold", func(b *testing.B) { run(b, all, true) })
	b.Run("whole bucket warm", func(b *testing.B) { run(b, all, false) })
}
