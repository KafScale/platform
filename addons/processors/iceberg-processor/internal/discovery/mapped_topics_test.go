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

package discovery

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sort"
	"strings"
	"sync"
	"testing"

	processorconfig "github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/config"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type fakeS3 struct {
	mu       sync.Mutex
	objects  map[string]string
	prefixes []string
	gets     map[string]int
	listErr  error
	getErr   map[string]error
}

func newFakeS3() *fakeS3 {
	return &fakeS3{objects: map[string]string{}, gets: map[string]int{}, getErr: map[string]error{}}
}

func (f *fakeS3) putSegment(topic string, partition int, base int, complete bool) {
	dir := topic + "/" + string(rune('0'+partition)) + "/"
	name := "segment-" + strings.Repeat("0", 19) + string(rune('0'+base))
	tail := "xxxx"
	if complete {
		tail = segmentFooterMagic
	}
	f.objects["ns/"+dir+name+".kfs"] = "body" + tail
	f.objects["ns/"+dir+name+".index"] = "index"
}

func (f *fakeS3) ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listErr != nil {
		return nil, f.listErr
	}
	f.prefixes = append(f.prefixes, aws.ToString(in.Prefix))
	keys := make([]string, 0, len(f.objects))
	for key := range f.objects {
		if strings.HasPrefix(key, aws.ToString(in.Prefix)) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	out := &s3.ListObjectsV2Output{}
	for _, key := range keys {
		out.Contents = append(out.Contents, types.Object{Key: aws.String(key)})
	}
	return out, nil
}

func (f *fakeS3) GetObject(ctx context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := aws.ToString(in.Key)
	f.gets[key]++
	if err := f.getErr[key]; err != nil {
		return nil, err
	}
	body := f.objects[key]
	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader([]byte(body[len(body)-4:])))}, nil
}

func (f *fakeS3) totalGets() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	total := 0
	for _, n := range f.gets {
		total += n
	}
	return total
}

func newTestLister(client *fakeS3, topics ...string) *s3Lister {
	want := map[string]bool{}
	for _, topic := range topics {
		want[topic] = true
	}
	return &s3Lister{client: client, bucket: "bucket", prefix: "ns/", topics: want, verified: newVerifiedSegments(100)}
}

func segmentTopics(segments []SegmentRef) []string {
	out := make([]string, 0, len(segments))
	for _, segment := range segments {
		out = append(out, segment.StorageTopic)
	}
	return out
}

func TestListCompletedListsOnlyMappedTopics(t *testing.T) {
	client := newFakeS3()
	for base := 0; base < 5; base++ {
		client.putSegment("big", 0, base, true)
	}
	client.putSegment("orders", 0, 0, true)
	client.putSegment("orders@2", 0, 0, true)
	client.putSegment("payments", 0, 0, true)
	client.objects["ns/orders/notes.txt"] = "text"
	client.putSegment("orders@draft", 0, 0, true)
	client.objects["ns/orders/1/segment-"+strings.Repeat("0", 19)+"0.kfs"] = "bodyEND!"
	lister := newTestLister(client, "orders", "payments")

	segments, err := lister.ListCompleted(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(segmentTopics(segments), ","); got != "payments,orders@2" && got != "orders@2,payments" {
		t.Fatalf("unexpected segments %s", got)
	}
	want := []string{"ns/orders/", "ns/orders@", "ns/payments/", "ns/payments@"}
	if strings.Join(client.prefixes, ",") != strings.Join(want, ",") {
		t.Fatalf("listed %v, want %v", client.prefixes, want)
	}
	for key := range client.gets {
		if strings.Contains(key, "/big/") {
			t.Fatalf("read the footer of an unmapped topic: %s", key)
		}
	}
}

func TestListCompletedWithoutMappingsListsEverything(t *testing.T) {
	client := newFakeS3()
	client.putSegment("big", 0, 0, true)
	client.putSegment("orders", 0, 0, true)
	segments, err := newTestLister(client).ListCompleted(context.Background())
	if err != nil || len(segments) != 2 {
		t.Fatalf("segments %v err %v", segmentTopics(segments), err)
	}
	if len(client.prefixes) != 1 || client.prefixes[0] != "ns/" {
		t.Fatalf("listed %v", client.prefixes)
	}
}

func TestListCompletedRemembersVerifiedFooters(t *testing.T) {
	client := newFakeS3()
	for base := 0; base < 4; base++ {
		client.putSegment("orders", 0, base, true)
	}
	lister := newTestLister(client, "orders", "payments")
	ctx := context.Background()

	if _, err := lister.ListCompleted(ctx); err != nil {
		t.Fatal(err)
	}
	if got := client.totalGets(); got != 4 {
		t.Fatalf("first poll read %d footers", got)
	}
	if _, err := lister.ListCompleted(ctx); err != nil {
		t.Fatal(err)
	}
	if got := client.totalGets(); got != 4 {
		t.Fatalf("second poll read %d more footers", got-4)
	}

	client.putSegment("payments", 0, 0, true)
	segments, err := lister.ListCompleted(ctx)
	if err != nil || len(segments) != 5 {
		t.Fatalf("segments %d err %v", len(segments), err)
	}
	if got := client.totalGets(); got != 5 {
		t.Fatalf("new topic cost %d footer reads", got-4)
	}
}

func TestListCompletedRechecksUnfinishedSegments(t *testing.T) {
	client := newFakeS3()
	client.putSegment("orders", 0, 0, false)
	lister := newTestLister(client, "orders")
	ctx := context.Background()

	segments, err := lister.ListCompleted(ctx)
	if err != nil || len(segments) != 0 {
		t.Fatalf("segments %d err %v", len(segments), err)
	}
	client.putSegment("orders", 0, 0, true)
	segments, err = lister.ListCompleted(ctx)
	if err != nil || len(segments) != 1 {
		t.Fatalf("segments %d err %v", len(segments), err)
	}
	if got := client.totalGets(); got != 2 {
		t.Fatalf("footer reads %d", got)
	}
}

func TestListCompletedDoesNotRememberFooterErrors(t *testing.T) {
	client := newFakeS3()
	client.putSegment("orders", 0, 0, true)
	key := "ns/orders/0/segment-" + strings.Repeat("0", 19) + "0.kfs"
	client.getErr[key] = errors.New("read failed")
	lister := newTestLister(client, "orders")
	ctx := context.Background()

	segments, err := lister.ListCompleted(ctx)
	if err != nil || len(segments) != 0 {
		t.Fatalf("segments %d err %v", len(segments), err)
	}
	delete(client.getErr, key)
	segments, err = lister.ListCompleted(ctx)
	if err != nil || len(segments) != 1 {
		t.Fatalf("segments %d err %v", len(segments), err)
	}
}

func TestListCompletedForgetsDeletedSegments(t *testing.T) {
	client := newFakeS3()
	client.putSegment("orders", 0, 0, true)
	client.putSegment("orders", 0, 1, true)
	lister := newTestLister(client, "orders")
	ctx := context.Background()

	if _, err := lister.ListCompleted(ctx); err != nil {
		t.Fatal(err)
	}
	gone := "ns/orders/0/segment-" + strings.Repeat("0", 19) + "1"
	delete(client.objects, gone+".kfs")
	delete(client.objects, gone+".index")
	if _, err := lister.ListCompleted(ctx); err != nil {
		t.Fatal(err)
	}
	if lister.verified.has(gone + ".kfs") {
		t.Fatal("deleted segment is still remembered")
	}
	if len(lister.verified.keys) != 1 {
		t.Fatalf("remembered %d segments", len(lister.verified.keys))
	}
}

func TestVerifiedSegmentsStopsAtItsLimit(t *testing.T) {
	cache := newVerifiedSegments(2)
	cache.add("a")
	cache.add("b")
	cache.add("c")
	if !cache.has("a") || !cache.has("b") || cache.has("c") {
		t.Fatalf("unexpected contents %v", cache.keys)
	}
}

func TestListCompletedAppliesPartitionFilterToMappedTopics(t *testing.T) {
	client := newFakeS3()
	client.putSegment("orders", 0, 0, true)
	client.putSegment("orders", 1, 0, true)
	client.putSegment("payments", 0, 0, true)
	lister := newTestLister(client, "orders")
	filter := map[string]map[int32]struct{}{"orders": {1: {}}, "payments": {0: {}}}

	segments, err := lister.listCompleted(context.Background(), filter)
	if err != nil || len(segments) != 1 || segments[0].Partition != 1 || segments[0].Topic != "orders" {
		t.Fatalf("segments %+v err %v", segments, err)
	}
}

func TestListCompletedReturnsListErrors(t *testing.T) {
	client := newFakeS3()
	client.listErr = errors.New("list failed")
	if _, err := newTestLister(client, "orders").ListCompleted(context.Background()); err == nil {
		t.Fatal("expected a list error")
	}
}

func TestMappedTopics(t *testing.T) {
	got := mappedTopics([]processorconfig.Mapping{{Topic: "orders"}, {Topic: ""}, {Topic: "payments"}})
	if len(got) != 2 || !got["orders"] || !got["payments"] {
		t.Fatalf("unexpected topics %v", got)
	}
}

func TestNewS3ListerUsesMappedTopics(t *testing.T) {
	lister, err := newS3Lister(processorconfig.Config{
		S3:       processorconfig.S3Config{Bucket: "bucket", Namespace: "ns", Endpoint: "http://127.0.0.1:1", Region: "us-east-1", PathStyle: true},
		Mappings: []processorconfig.Mapping{{Topic: "orders"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !lister.topics["orders"] || lister.verified == nil || lister.prefix != "ns/" {
		t.Fatalf("unexpected lister %+v", lister)
	}
}
