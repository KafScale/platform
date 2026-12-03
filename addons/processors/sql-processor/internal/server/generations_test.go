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

package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/config"
	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/discovery"
)

type staticGenerations struct {
	generations map[string]int64
	err         error
}

func (s staticGenerations) Generations(ctx context.Context) (map[string]int64, error) {
	return s.generations, s.err
}

func withGenerations(srv *Server, source generationSource) *Server {
	srv.generations = source
	srv.generationsInit = true
	return srv
}

func TestSelectReadsCurrentGenerationFromEtcd(t *testing.T) {
	cases := []struct {
		name        string
		generations map[string]int64
		want        []string
	}{
		{"never deleted", map[string]int64{}, []string{"0"}},
		{"re-created", map[string]int64{"orders": 1}, []string{"1"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			values := selectValues(t, withGenerations(generationTestServer(), staticGenerations{generations: tc.generations}))
			if len(values) != len(tc.want) || (len(values) == 1 && values[0] != tc.want[0]) {
				t.Fatalf("got %v, want %v", values, tc.want)
			}
		})
	}
}

func TestListCurrentSegmentsErrors(t *testing.T) {
	srv := withGenerations(generationTestServer(), staticGenerations{err: errors.New("etcd down")})
	if _, err := srv.listCurrentSegments(context.Background(), srv.lister, false); err == nil {
		t.Fatal("expected generation error")
	}
	srv = New(config.Config{}, nil)
	srv.generationsInit = true
	srv.generationsErr = errors.New("dial failed")
	if _, err := srv.listCurrentSegments(context.Background(), &mockLister{}, false); err != nil {
		t.Fatalf("cached initialization failure should be retried: %v", err)
	}
	if _, err := srv.listCurrentSegments(context.Background(), &errLister{}, false); err == nil {
		t.Fatal("expected list error")
	}
	if got := storageGeneration(discovery.SegmentRef{Topic: "orders", StorageTopic: "orders@x"}); got != 0 {
		t.Fatalf("generation %d", got)
	}
}

type errLister struct{}

func (errLister) ListCompleted(ctx context.Context) ([]discovery.SegmentRef, error) {
	return nil, errors.New("list failed")
}

func TestGetGenerationsUsesEtcdOnlyWhenConfigured(t *testing.T) {
	srv := New(config.Config{}, nil)
	if source, err := srv.getGenerations(); source != nil || err != nil {
		t.Fatalf("expected no source, got %v %v", source, err)
	}
	srv = New(config.Config{Metadata: config.MetaConfig{Etcd: config.EtcdConfig{Endpoints: []string{"127.0.0.1:1"}}}}, nil)
	source, err := srv.getGenerations()
	if err != nil || source == nil {
		t.Fatalf("expected etcd source, got %v %v", source, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := source.Generations(ctx); err == nil {
		t.Fatal("expected error from cancelled context")
	}
	if again, _ := srv.getGenerations(); again != source {
		t.Fatal("expected cached source")
	}
}

func TestGetGenerationsRetriesClientInitialization(t *testing.T) {
	srv := New(config.Config{Metadata: config.MetaConfig{Etcd: config.EtcdConfig{Endpoints: []string{"127.0.0.1:1"}}}}, nil)
	srv.generationsInit = true
	srv.generationsErr = errors.New("transient initialization failure")
	source, err := srv.getGenerations()
	if err != nil || source == nil {
		t.Fatalf("initialization did not recover: %v", err)
	}
	defer source.(*etcdGenerations).client.Close()
	if again, err := srv.getGenerations(); err != nil || again != source {
		t.Fatal("healthy client was not cached")
	}
}

type topicRecordingLister struct {
	asked [][]string
}

func (l *topicRecordingLister) ListCompleted(ctx context.Context) ([]discovery.SegmentRef, error) {
	return nil, errors.New("listed the whole bucket")
}

func (l *topicRecordingLister) ListTopics(ctx context.Context, topics []string) ([]discovery.SegmentRef, error) {
	l.asked = append(l.asked, append([]string(nil), topics...))
	var out []discovery.SegmentRef
	for _, topic := range topics {
		out = append(out, discovery.SegmentRef{Topic: topic, StorageTopic: topic, SegmentKey: topic + "/0/segment-00000000000000000000.kfs"})
	}
	return out, nil
}

func TestListCurrentSegmentsAsksOnlyForTheQueriedTopics(t *testing.T) {
	srv := withGenerations(New(config.Config{}, nil), nil)
	lister := &topicRecordingLister{}
	segments, err := srv.listCurrentSegments(context.Background(), lister, false, "orders", "payments")
	if err != nil {
		t.Fatal(err)
	}
	if len(segments) != 2 || len(lister.asked) != 1 || len(lister.asked[0]) != 2 || lister.asked[0][0] != "orders" || lister.asked[0][1] != "payments" {
		t.Fatalf("segments %+v, asked %v", segments, lister.asked)
	}
	if _, err := srv.listCurrentSegments(context.Background(), lister, false, "orders", ""); err != nil || len(lister.asked[1]) != 1 {
		t.Fatalf("empty join topic was passed on: %v %v", lister.asked, err)
	}
}

func TestListCurrentSegmentsIgnoresANewerGenerationWithNoFooter(t *testing.T) {
	modified := time.Unix(1_800_000_000, 0).UTC()
	timestamp := time.Now().UnixMilli() - 1000
	seed := func(client *fakeS3, storage string, offset int64, complete bool) {
		key := fmt.Sprintf("ns/%s/0/segment-%020d.kfs", storage, offset)
		data := buildSegment(buildBatch(offset, timestamp, []recordSpec{{key: []byte(fmt.Sprint(offset)), value: []byte(`{"n":1}`)}}))
		if !complete {
			copy(data[len(data)-4:], "ABC!")
		}
		index := fmt.Sprintf("ns/%s/0/segment-%020d.index", storage, offset)
		etag := fmt.Sprintf(`"etag-%d"`, offset)
		client.objects[key] = fakeS3Object{data: data, modified: modified, etag: etag}
		client.objects[index] = fakeS3Object{data: []byte("IDX"), modified: modified, etag: `"index"`}
	}

	t.Run("footerless newer generation", func(t *testing.T) {
		client := newFakeS3()
		seed(client, "orders@1", 0, true)
		seed(client, "orders@2", 10, false)
		srv := newListedReadTestServer(client, 0)
		rows, err := runSelect(t, srv, "SELECT count(*) FROM orders LAST 24h;")
		if err != nil || len(rows) != 1 || string(rows[0][0]) != "1" {
			t.Fatalf("expected the complete older generation, got %q %v", rows, err)
		}
		total, _, _, _ := client.stats()
		newer := "ns/orders@2/0/segment-00000000000000000010.kfs"
		older := "ns/orders@1/0/segment-00000000000000000000.kfs"
		if total != 3 || client.rangedCalls() != 2 || client.calls[newer] != 1 || client.calls[older] != 2 {
			t.Fatalf("got %d object GETs of which %d ranged, calls %v, want a footer check of each generation and one download of the older one", total, client.rangedCalls(), client.calls)
		}
	})

	t.Run("complete newer generation", func(t *testing.T) {
		client := newFakeS3()
		seed(client, "orders@1", 0, true)
		seed(client, "orders@2", 10, true)
		srv := newListedReadTestServer(client, 0)
		rows, err := runSelect(t, srv, "SELECT count(*) FROM orders LAST 24h;")
		if err != nil || len(rows) != 1 || string(rows[0][0]) != "1" {
			t.Fatalf("expected only the newer complete generation, got %q %v", rows, err)
		}
		total, _, _, _ := client.stats()
		newer := "ns/orders@2/0/segment-00000000000000000010.kfs"
		older := "ns/orders@1/0/segment-00000000000000000000.kfs"
		if total != 2 || client.rangedCalls() != 1 || client.calls[newer] != 2 || client.calls[older] != 0 {
			t.Fatalf("got %d object GETs of which %d ranged, calls %v, want one footer check and one download of the newer generation", total, client.rangedCalls(), client.calls)
		}
	})

	t.Run("newer generation with a complete segment and a newer footerless one", func(t *testing.T) {
		client := newFakeS3()
		seed(client, "orders@1", 0, true)
		seed(client, "orders@2", 10, true)
		seed(client, "orders@2", 20, false)
		srv := newListedReadTestServer(client, 0)
		rows, err := runSelect(t, srv, "SELECT count(*) FROM orders LAST 24h;")
		if err != nil || len(rows) != 1 || string(rows[0][0]) != "1" {
			t.Fatalf("expected the complete newer generation, got %q %v", rows, err)
		}
		total, _, _, _ := client.stats()
		newer := "ns/orders@2/0/segment-00000000000000000020.kfs"
		complete := "ns/orders@2/0/segment-00000000000000000010.kfs"
		older := "ns/orders@1/0/segment-00000000000000000000.kfs"
		if client.rangedCalls() != 2 || client.calls[newer] != 2 || client.calls[complete] != 2 || client.calls[older] != 0 {
			t.Fatalf("got %d object GETs of which %d ranged, calls %v, want ranged checks and downloads only of the newer generation", total, client.rangedCalls(), client.calls)
		}
	})

	t.Run("footer read errors on every segment of the newer generation", func(t *testing.T) {
		client := newFakeS3()
		seed(client, "orders@1", 0, true)
		seed(client, "orders@2", 10, true)
		seed(client, "orders@2", 20, true)
		client.getErr = func(key string, ranged bool) error {
			if ranged && strings.Contains(key, "/orders@2/") {
				return errors.New("backend unavailable")
			}
			return nil
		}
		srv := newListedReadTestServer(client, 0)
		rows, err := runSelect(t, srv, "SELECT count(*) FROM orders LAST 24h;")
		if err == nil || !strings.Contains(err.Error(), "backend unavailable") {
			t.Fatalf("expected the footer read error, got %q %v", rows, err)
		}
		older := "ns/orders@1/0/segment-00000000000000000000.kfs"
		if client.rangedCalls() != 2 || client.calls[older] != 0 {
			t.Fatalf("got %d ranged GETs, calls %v, want two failed footer checks of the newer generation and no fallback download", client.rangedCalls(), client.calls)
		}
	})

	t.Run("footer read error mixed with a missing footer", func(t *testing.T) {
		client := newFakeS3()
		seed(client, "orders@1", 0, true)
		seed(client, "orders@2", 10, true)
		seed(client, "orders@2", 20, false)
		complete := "ns/orders@2/0/segment-00000000000000000010.kfs"
		client.getErr = func(key string, ranged bool) error {
			if ranged && key == complete {
				return errors.New("backend unavailable")
			}
			return nil
		}
		srv := newListedReadTestServer(client, 0)
		rows, err := runSelect(t, srv, "SELECT count(*) FROM orders LAST 24h;")
		if err == nil || !strings.Contains(err.Error(), "backend unavailable") {
			t.Fatalf("expected the footer read error, got %q %v", rows, err)
		}
		older := "ns/orders@1/0/segment-00000000000000000000.kfs"
		if client.rangedCalls() != 2 || client.calls[older] != 0 {
			t.Fatalf("got %d ranged GETs, calls %v, want a miss and an error in the newer generation and no fallback download", client.rangedCalls(), client.calls)
		}
	})
}

func TestSelectOnDeletedTopicWithOldSegmentsFails(t *testing.T) {
	srv := withGenerations(generationTestServer(), staticGenerations{generations: map[string]int64{"orders": 3}})
	srv.resolver, srv.resolverInit = &mockResolver{}, true
	err := selectError(t, srv, "SELECT _offset FROM orders SCAN FULL;")
	if err == nil || !strings.Contains(err.Error(), `unknown topic "orders"`) {
		t.Fatalf("got %v", err)
	}
}

func TestSelectOnRecreatedTopicWithoutNewDataReturnsNoRows(t *testing.T) {
	srv := withGenerations(generationTestServer(), staticGenerations{generations: map[string]int64{"orders": 3}})
	srv.resolver, srv.resolverInit = &mockResolver{topics: []string{"orders"}}, true
	if values := selectValues(t, srv); len(values) != 0 {
		t.Fatalf("got %v", values)
	}
}
