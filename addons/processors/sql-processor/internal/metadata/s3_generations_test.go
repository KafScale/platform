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

package metadata

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type fakeList struct{ keys []string }

func (f fakeList) ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	prefix := aws.ToString(in.Prefix)
	seen := map[string]bool{}
	out := &s3.ListObjectsV2Output{}
	for _, key := range f.keys {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		rest := strings.TrimPrefix(key, prefix)
		i := strings.Index(rest, "/")
		if i < 0 {
			continue
		}
		common := prefix + rest[:i+1]
		if !seen[common] {
			seen[common] = true
			out.CommonPrefixes = append(out.CommonPrefixes, types.CommonPrefix{Prefix: aws.String(common)})
		}
	}
	return out, nil
}

type staticGenerations map[string]int64

func (g staticGenerations) Generations(context.Context) (map[string]int64, error) { return g, nil }

var bucketKeys = []string{
	"ns/orders/0/segment-00000000000000000000.kfs",
	"ns/orders@1/0/segment-00000000000000000000.kfs",
	"ns/orders@1/1/segment-00000000000000000000.kfs",
	"ns/cli-events/0/segment-00000000000000000000.kfs",
	"ns/cli-events@1/2/segment-00000000000000000000.kfs",
	"ns/dropped/0/segment-00000000000000000000.kfs",
	"ns/user@example/0/segment-00000000000000000000.kfs",
}

func TestS3ResolverListsTopicsNotGenerationFolders(t *testing.T) {
	r := &S3Resolver{client: fakeList{keys: bucketKeys}, bucket: "b", prefix: "ns/"}
	snap, err := r.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := []Topic{
		{Name: "cli-events", Partitions: []int32{2}},
		{Name: "dropped", Partitions: []int32{0}},
		{Name: "orders", Partitions: []int32{0, 1}},
		{Name: "user@example", Partitions: []int32{0}},
	}
	if !reflect.DeepEqual(snap.Topics, want) {
		t.Fatalf("snapshot = %+v, want %+v", snap.Topics, want)
	}
	topics, err := r.Topics(context.Background())
	if err != nil || !reflect.DeepEqual(topics, []string{"cli-events", "dropped", "orders", "user@example"}) {
		t.Fatalf("topics = %v err = %v", topics, err)
	}
	parts, err := r.Partitions(context.Background(), "orders")
	if err != nil || !reflect.DeepEqual(parts, []int32{0, 1}) {
		t.Fatalf("partitions = %v err = %v", parts, err)
	}
	if _, err := r.Partitions(context.Background(), "orders@1"); err == nil {
		t.Fatal("a generation folder must not resolve as a topic")
	}
}

func TestS3ResolverHidesDeletedTopicsWithEtcdGenerations(t *testing.T) {
	r := (&S3Resolver{client: fakeList{keys: bucketKeys}, bucket: "b", prefix: "ns/"}).
		WithGenerations(staticGenerations{"orders": 1, "cli-events": 2, "dropped": 1})
	topics, err := r.Topics(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(topics, []string{"orders", "user@example"}) {
		t.Fatalf("topics = %v, want deleted cli-events and dropped hidden", topics)
	}
	if _, err := r.Partitions(context.Background(), "dropped"); err == nil {
		t.Fatal("a deleted topic must not resolve")
	}
}

func TestSplitGeneration(t *testing.T) {
	cases := map[string]struct {
		topic      string
		generation int64
	}{
		"orders":       {"orders", 0},
		"orders@3":     {"orders", 3},
		"a@b@12":       {"a@b", 12},
		"user@example": {"user@example", 0},
		"orders@":      {"orders@", 0},
		"@5":           {"@5", 0},
		"orders@0":     {"orders", 0},
		"orders@01":    {"orders", 1},
	}
	for in, want := range cases {
		topic, generation := SplitGeneration(in)
		if topic != want.topic || generation != want.generation {
			t.Errorf("SplitGeneration(%q) = %q, %d; want %q, %d", in, topic, generation, want.topic, want.generation)
		}
	}
}
