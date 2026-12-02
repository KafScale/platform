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
	"errors"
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
	getErr      func(key string) error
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
		out.Contents = append(out.Contents, types.Object{Key: aws.String(key), Size: aws.Int64(int64(len(obj.data))), LastModified: aws.Time(obj.modified), ETag: aws.String(fmt.Sprintf("%q", fmt.Sprintf("%x", obj.data)))})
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
	if b.getErr != nil {
		if err := b.getErr(aws.ToString(in.Key)); err != nil {
			return nil, err
		}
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
	b.addSegment("smoke-eu", 0, 0, true)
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
		if segment.ETag == "" || segment.SizeBytes == 0 || segment.LastModified.IsZero() {
			t.Fatalf("segment %s misses its listed version: %+v", segment.SegmentKey, segment)
		}
	}
	if got := b.gets.Load(); got != 5 {
		t.Fatalf("footer checks %d, want 5", got)
	}
	if b.lists.Load() != 2 || b.prefixes[0] != "ns/smoke/" || b.prefixes[1] != "ns/smoke@" {
		t.Fatalf("list calls %d with prefixes %v, want ns/smoke/ and ns/smoke@", b.lists.Load(), b.prefixes)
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
	if b.lists.Load() != 2 || b.gets.Load() != 1 {
		t.Fatalf("lists %d gets %d, want 2 and 1", b.lists.Load(), b.gets.Load())
	}
	empty, err := ListTopics(ctx, c, []string{"orders"})
	if err != nil || len(empty) != 0 {
		t.Fatalf("%v %v", empty, err)
	}
	if _, err := ListTopics(ctx, c, []string{"orders"}); err != nil || b.lists.Load() != 4 {
		t.Fatalf("empty topic not cached: lists %d, %v", b.lists.Load(), err)
	}
	if segments, _ := ListTopics(ctx, c, []string{"smoke", "busy"}); len(segments) != 2001 {
		t.Fatalf("join listing returned %d segments", len(segments))
	}
	if got := b.lists.Load(); got != 9 {
		t.Fatalf("lists %d, want 5 calls more for busy only", got)
	}

	small := newCachedLister(testLister(b, 0, 0), time.Minute, 10)
	for i := 0; i < 2; i++ {
		if _, err := ListTopics(ctx, small, []string{"busy"}); err != nil {
			t.Fatal(err)
		}
	}
	if got := b.lists.Load(); got != 19 {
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

func TestQueriesOnTopicsSharingANamePrefixKeepEachOthersCache(t *testing.T) {
	b := newFakeBucket()
	for _, topic := range []string{"orders", "orders-eu", "orders_v2", "orders@3"} {
		for i := 0; i < 3; i++ {
			b.addSegment(topic, 0, int64(i*10), true)
		}
	}
	l := testLister(b, 0, 0)
	ctx := context.Background()

	for _, topic := range []string{"orders-eu", "orders", "orders-eu", "orders", "orders_v2", "orders-eu"} {
		segments, err := l.ListTopics(ctx, []string{topic})
		if err != nil {
			t.Fatal(err)
		}
		want := 3
		if topic == "orders" {
			want = 6
		}
		if len(segments) != want {
			t.Fatalf("topic %s listed %d segments, want %d", topic, len(segments), want)
		}
		for _, segment := range segments {
			if segment.Topic != topic {
				t.Fatalf("query for %s listed a segment of %s", topic, segment.Topic)
			}
		}
	}
	if got := b.gets.Load(); got != 12 {
		t.Fatalf("footer checks %d, want 12, one per segment", got)
	}
	if got := l.verified.len(); got != 12 {
		t.Fatalf("verified cache keeps %d entries, want 12", got)
	}
	for _, prefix := range b.prefixes {
		if !strings.HasSuffix(prefix, "/") && !strings.HasSuffix(prefix, "@") {
			t.Fatalf("listed prefix %q does not end at a topic boundary", prefix)
		}
	}
}

func TestQueryForATopicOnlyPrunesItsOwnCachedSegments(t *testing.T) {
	b := newFakeBucket()
	gone := b.addSegment("orders", 0, 0, true)
	b.addSegment("orders", 0, 10, true)
	b.addSegment("orders-eu", 0, 0, true)
	l := testLister(b, 0, 0)
	ctx := context.Background()
	if _, err := l.ListCompleted(ctx); err != nil {
		t.Fatal(err)
	}
	b.remove(gone)
	if _, err := l.ListTopics(ctx, []string{"orders"}); err != nil {
		t.Fatal(err)
	}
	if got := l.verified.len(); got != 2 {
		t.Fatalf("verified cache keeps %d entries, want 2", got)
	}
	before := b.gets.Load()
	if _, err := l.ListTopics(ctx, []string{"orders-eu"}); err != nil {
		t.Fatal(err)
	}
	if got := b.gets.Load() - before; got != 0 {
		t.Fatalf("orders-eu needed %d footer checks, want 0", got)
	}
}

func timeIndexLister(b *fakeBucket) *s3Lister {
	l := testLister(b, 0, 0)
	l.timeIndex = newTimeIndexReader(b, "bucket", ".kfst")
	return l
}

func TestUnreadableTimeIndexFootersAreNotReadAgainOnEveryListing(t *testing.T) {
	b := newFakeBucket()
	b.addSegment("orders", 0, 0, true)
	b.addSegment("orders", 0, 10, true)
	b.addSegment("orders", 0, 20, true)
	good := "ns/orders/0/segment-%020d.kfst"
	b.put(fmt.Sprintf(good, 0), encodeTimeIndexFooter(1, 2, 0, 9))
	b.put(fmt.Sprintf(good, 10), []byte("not a footer, but long enough to hold forty bytes of data"))
	l := timeIndexLister(b)
	ctx := context.Background()

	segments, err := l.ListTopics(ctx, []string{"orders"})
	if err != nil || len(segments) != 3 {
		t.Fatalf("%d segments, %v", len(segments), err)
	}
	if got := b.gets.Load(); got != 6 {
		t.Fatalf("first listing made %d reads, want 3 footers and 3 time index reads", got)
	}
	if segments[0].MinTimestamp == nil || *segments[0].MinTimestamp != 1 {
		t.Fatalf("time index not applied: %+v", segments[0])
	}
	for i := 0; i < 3; i++ {
		if segments, err = l.ListTopics(ctx, []string{"orders"}); err != nil || len(segments) != 3 {
			t.Fatalf("%d segments, %v", len(segments), err)
		}
	}
	if got := b.gets.Load(); got != 6 {
		t.Fatalf("later listings made %d more reads, want 0", got-6)
	}
	if segments[0].MinTimestamp == nil || *segments[0].MinTimestamp != 1 {
		t.Fatalf("cached time index not applied: %+v", segments[0])
	}
	if segments[1].MinTimestamp != nil || segments[2].MinTimestamp != nil {
		t.Fatalf("segments without a readable time index carry timestamps")
	}
}

func TestTimeIndexReadsThatFailTemporarilyAreRetried(t *testing.T) {
	b := newFakeBucket()
	b.addSegment("orders", 0, 0, true)
	b.put("ns/orders/0/segment-00000000000000000000.kfst", encodeTimeIndexFooter(5, 6, 0, 9))
	var failing atomic.Bool
	failing.Store(true)
	b.getErr = func(key string) error {
		if strings.HasSuffix(key, ".kfst") && failing.Load() {
			return errors.New("connection reset")
		}
		return nil
	}
	l := timeIndexLister(b)
	ctx := context.Background()
	segments, err := l.ListTopics(ctx, []string{"orders"})
	if err != nil || len(segments) != 1 || segments[0].MinTimestamp != nil {
		t.Fatalf("%v %v", segments, err)
	}
	failing.Store(false)
	segments, err = l.ListTopics(ctx, []string{"orders"})
	if err != nil || len(segments) != 1 || segments[0].MinTimestamp == nil || *segments[0].MinTimestamp != 5 {
		t.Fatalf("time index not read after the failure cleared: %v %v", segments, err)
	}
	if got := b.gets.Load(); got != 3 {
		t.Fatalf("reads %d, want 1 footer and 2 time index reads", got)
	}
}

func TestCachedListerBoundsEmptyTopicEntriesAndDropsThemAfterTheTTL(t *testing.T) {
	b := newFakeBucket()
	const bound = 4
	c := newCachedLister(testLister(b, 0, 0), 30*time.Millisecond, bound)
	ctx := context.Background()
	for i := 0; i < 12; i++ {
		topic := fmt.Sprintf("empty-%d", i)
		segments, err := ListTopics(ctx, c, []string{topic})
		if err != nil || len(segments) != 0 {
			t.Fatalf("topic %s: %v %v", topic, segments, err)
		}
	}
	c.mu.Lock()
	if got := len(c.topics); got > bound {
		c.mu.Unlock()
		t.Fatalf("cached %d empty topics, want at most %d", got, bound)
	}
	if c.topicSize != 0 {
		c.mu.Unlock()
		t.Fatalf("topicSize %d after empty listings, want 0", c.topicSize)
	}
	c.mu.Unlock()

	time.Sleep(80 * time.Millisecond)
	if segments, err := ListTopics(ctx, c, []string{"later"}); err != nil || len(segments) != 0 {
		t.Fatalf("listing after the TTL: %v %v", segments, err)
	}
	c.mu.Lock()
	if len(c.topics) != 1 {
		c.mu.Unlock()
		t.Fatalf("after the TTL the cache has %d topics, want only the one just listed", len(c.topics))
	}
	if _, ok := c.topics["later"]; !ok {
		c.mu.Unlock()
		t.Fatalf("wanted later kept, have %v", c.topics)
	}
	if c.topicSize != 0 {
		c.mu.Unlock()
		t.Fatalf("topicSize %d after expiry, want 0", c.topicSize)
	}
	c.mu.Unlock()

	mixed := newCachedLister(testLister(b, 0, 0), time.Minute, bound)
	for i := 0; i < 2; i++ {
		b.addSegment(fmt.Sprintf("busy-%d", i), 0, 0, true)
		b.addSegment(fmt.Sprintf("busy-%d", i), 0, 10, true)
	}
	for _, topic := range []string{"busy-0", "busy-1", "empty-a", "empty-b", "empty-c", "empty-d", "busy-0"} {
		if _, err := ListTopics(ctx, mixed, []string{topic}); err != nil {
			t.Fatal(err)
		}
	}
	mixed.mu.Lock()
	defer mixed.mu.Unlock()
	if got := len(mixed.topics); got > bound {
		t.Fatalf("mixed cache has %d topics, want at most %d", got, bound)
	}
	if mixed.topicSize > bound {
		t.Fatalf("mixed topicSize %d, want at most %d", mixed.topicSize, bound)
	}
	accounted := 0
	for _, entry := range mixed.topics {
		accounted += len(entry.segments)
	}
	if accounted != mixed.topicSize {
		t.Fatalf("topicSize %d does not match cached segments %d", mixed.topicSize, accounted)
	}
}
