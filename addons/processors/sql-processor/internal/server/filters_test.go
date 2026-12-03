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
	"strings"
	"testing"
	"time"

	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/config"
	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/decoder"
	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/discovery"
	kafsql "github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/sql"
)

func filterTestServer(topic string) *Server {
	now := time.Now().UTC().UnixMilli()
	segments := []discovery.SegmentRef{{Topic: topic, StorageTopic: topic, SegmentKey: "seg-1", IndexKey: "idx-1"}}
	records := []decoder.Record{
		{Topic: topic, Offset: 1, Timestamp: now - 3000, Key: []byte("a")},
		{Topic: topic, Offset: 2, Timestamp: now - 2000, Key: []byte("Order 7")},
		{Topic: topic, Offset: 3, Timestamp: now - 1000, Key: []byte("c")},
	}
	return newTestServer(&mockLister{segments: segments}, &mockDecoder{records: map[string][]decoder.Record{"seg-1": records}})
}

func selectOffsets(t *testing.T, srv *Server, query string) []string {
	t.Helper()
	parsed, err := kafsql.Parse(query)
	if err != nil {
		t.Fatal(err)
	}
	backend, frontend, cleanup := newPipeBackend(t)
	defer cleanup()
	errCh := make(chan error, 1)
	go func() {
		_, err := srv.handleSelect(context.Background(), backend, parsed, nil)
		errCh <- err
	}()
	rows := collectRows(t, frontend)
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
	values := make([]string, 0, len(rows))
	for _, row := range rows {
		values = append(values, string(row[0]))
	}
	return values
}

func selectError(t *testing.T, srv *Server, query string) error {
	t.Helper()
	parsed, err := kafsql.Parse(query)
	if err != nil {
		t.Fatal(err)
	}
	backend, _, cleanup := newPipeBackend(t)
	defer cleanup()
	_, err = srv.handleSelect(context.Background(), backend, parsed, nil)
	return err
}

func equalStrings(got []string, want ...string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func TestSelectQuotedTopicReturnsRows(t *testing.T) {
	for _, query := range []string{
		`SELECT _offset FROM "c-zstd" LAST 24h;`,
		`SELECT _offset FROM c-zstd LAST 24h;`,
	} {
		if got := selectOffsets(t, filterTestServer("c-zstd"), query); !equalStrings(got, "1", "2", "3") {
			t.Fatalf("%s: got %v", query, got)
		}
	}
}

func TestSelectQuotedTopicKeepsCase(t *testing.T) {
	if got := selectOffsets(t, filterTestServer("Orders"), `SELECT _offset FROM "Orders" LAST 24h;`); !equalStrings(got, "1", "2", "3") {
		t.Fatalf("got %v", got)
	}
}

func TestSelectOnMissingTopicFails(t *testing.T) {
	srv := newTestServer(&mockLister{}, &mockDecoder{})
	for _, query := range []string{
		`SELECT count(*) FROM nosuchtopic LAST 24h;`,
		`SELECT _offset FROM "nosuchtopic" LAST 24h;`,
	} {
		err := selectError(t, srv, query)
		if err == nil || !strings.Contains(err.Error(), `unknown topic "nosuchtopic"`) {
			t.Fatalf("%s: got %v", query, err)
		}
	}
}

func TestSelectOnKnownEmptyTopicReturnsNoRows(t *testing.T) {
	srv := newTestServer(&mockLister{}, &mockDecoder{})
	srv.cfg.Metadata.Topics = []config.TopicConfig{{Name: "empty", Partitions: []int32{0}}}
	if got := selectOffsets(t, srv, `SELECT _offset FROM empty LAST 24h;`); len(got) != 0 {
		t.Fatalf("got %v", got)
	}
}

type failingResolver struct{}

func (failingResolver) Topics(ctx context.Context) ([]string, error) {
	return nil, errors.New("metadata unavailable")
}

func (failingResolver) Partitions(ctx context.Context, topic string) ([]int32, error) {
	return nil, errors.New("metadata unavailable")
}

func TestSelectOnTopicWithoutSegmentsReportsResolverFailure(t *testing.T) {
	srv := newTestServer(&mockLister{}, &mockDecoder{})
	srv.resolver, srv.resolverInit = failingResolver{}, true
	if err := selectError(t, srv, `SELECT _offset FROM orders LAST 24h;`); err == nil || !strings.Contains(err.Error(), "metadata unavailable") {
		t.Fatalf("got %v", err)
	}
	srv = newTestServer(&mockLister{}, &mockDecoder{})
	srv.resolverInit, srv.resolverErr = true, errors.New("resolver init failed")
	if err := selectError(t, srv, `SELECT _offset FROM orders LAST 24h;`); err == nil || !strings.Contains(err.Error(), "resolver init failed") {
		t.Fatalf("got %v", err)
	}
}

func TestSelectFiltersOnKey(t *testing.T) {
	srv := filterTestServer("orders")
	if got := selectOffsets(t, srv, `SELECT _offset FROM orders WHERE _key = 'Order 7' LAST 24h;`); !equalStrings(got, "2") {
		t.Fatalf("got %v", got)
	}
	if got := selectOffsets(t, srv, `SELECT _offset FROM orders WHERE _key = 'nothing' LAST 24h;`); len(got) != 0 {
		t.Fatalf("got %v", got)
	}
}

func TestSelectFiltersOnTimestamp(t *testing.T) {
	srv := filterTestServer("orders")
	now := time.Now().UTC().UnixMilli()
	query := `SELECT _offset FROM orders WHERE _ts >= ` + itoa64(now-2500) + ` AND _ts < ` + itoa64(now-1500) + `;`
	if got := selectOffsets(t, srv, query); !equalStrings(got, "2") {
		t.Fatalf("got %v", got)
	}
	if got := selectOffsets(t, srv, `SELECT _offset FROM orders WHERE _ts > `+itoa64(now-2500)+`;`); !equalStrings(got, "2", "3") {
		t.Fatalf("got %v", got)
	}
	if got := selectOffsets(t, srv, `SELECT _offset FROM orders WHERE _ts <= `+itoa64(now-2500)+`;`); !equalStrings(got, "1") {
		t.Fatalf("got %v", got)
	}
}

func TestAggregateFiltersOnKeyAndTimestamp(t *testing.T) {
	srv := filterTestServer("orders")
	now := time.Now().UTC().UnixMilli()
	if got := selectOffsets(t, srv, `SELECT count(*) FROM orders WHERE _key = 'Order 7' LAST 24h;`); !equalStrings(got, "1") {
		t.Fatalf("got %v", got)
	}
	if got := selectOffsets(t, srv, `SELECT count(*) FROM orders WHERE _ts BETWEEN `+itoa64(now-3500)+` AND `+itoa64(now-1500)+`;`); !equalStrings(got, "2") {
		t.Fatalf("got %v", got)
	}
}

func TestJoinRejectsKeyAndTimestampFilters(t *testing.T) {
	srv := filterTestServer("orders")
	for _, where := range []string{`_key = 'a'`, `_ts >= 1`, `_ts <= 5`} {
		err := selectError(t, srv, `SELECT o._key FROM orders o JOIN payments p ON o._key = p._key WHERE `+where+` WITHIN 1h LAST 1h;`)
		if err == nil || !strings.Contains(err.Error(), "join does not support") {
			t.Fatalf("%s: got %v", where, err)
		}
	}
}

func TestRecordMatches(t *testing.T) {
	key := "k"
	other := "x"
	min, max := int64(10), int64(20)
	record := decoder.Record{Offset: 5, Timestamp: 15, Key: []byte("k")}
	cases := []struct {
		name   string
		parsed kafsql.Query
		min    *int64
		max    *int64
		want   bool
	}{
		{"no filters", kafsql.Query{}, nil, nil, true},
		{"below time min", kafsql.Query{}, &max, nil, false},
		{"above time max", kafsql.Query{}, nil, &min, false},
		{"inside window", kafsql.Query{}, &min, &max, true},
		{"below offset min", kafsql.Query{OffsetMin: &max}, nil, nil, false},
		{"within offset max", kafsql.Query{OffsetMax: &min}, nil, nil, true},
		{"above offset max strict", kafsql.Query{OffsetMax: ptr64(4)}, nil, nil, false},
		{"key equal", kafsql.Query{Key: &key}, nil, nil, true},
		{"key different", kafsql.Query{Key: &other}, nil, nil, false},
	}
	for _, tc := range cases {
		if got := recordMatches(tc.parsed, record, tc.min, tc.max); got != tc.want {
			t.Fatalf("%s: got %v want %v", tc.name, got, tc.want)
		}
	}
}

func ptr64(v int64) *int64 { return &v }

func TestSelectOnUnquotedMixedCaseTopicSuggestsQuoting(t *testing.T) {
	srv := newTestServer(&mockLister{}, &mockDecoder{})
	srv.resolver, srv.resolverInit = &mockResolver{topics: []string{"Orders"}}, true
	err := selectError(t, srv, `SELECT _offset FROM Orders LAST 24h;`)
	if err == nil || !strings.Contains(err.Error(), `unknown topic "orders"`) || !strings.Contains(err.Error(), "quote the name to keep its case") {
		t.Fatalf("got %v", err)
	}
	if got := selectOffsets(t, filterTestServer("Orders"), `SELECT _offset FROM "Orders" LAST 24h;`); !equalStrings(got, "1", "2", "3") {
		t.Fatalf("got %v", got)
	}
}
