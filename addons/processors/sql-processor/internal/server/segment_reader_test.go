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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/jackc/pgproto3/v2"

	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/config"
	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/decoder"
	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/discovery"
	kafsql "github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/sql"
)

type fakeS3Object struct {
	data     []byte
	modified time.Time
	etag     string
}

type fakeS3 struct {
	mu          sync.Mutex
	objects     map[string]fakeS3Object
	latency     func(key string) time.Duration
	block       chan struct{}
	blockFor    map[string]bool
	started     chan string
	calls       map[string]int
	total       int
	inflight    int
	maxInflight int
	canceled    int
	ranged      int
	lists       int
	getErr      func(key string, ranged bool) error
}

func newFakeS3() *fakeS3 {
	return &fakeS3{objects: map[string]fakeS3Object{}, calls: map[string]int{}}
}

func (f *fakeS3) GetObject(ctx context.Context, params *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	key := aws.ToString(params.Key)
	f.mu.Lock()
	f.calls[key]++
	f.total++
	tail := 0
	if r := aws.ToString(params.Range); strings.HasPrefix(r, "bytes=-") {
		tail, _ = strconv.Atoi(strings.TrimPrefix(r, "bytes=-"))
		f.ranged++
	}
	f.inflight++
	if f.inflight > f.maxInflight {
		f.maxInflight = f.inflight
	}
	latency := time.Duration(0)
	if f.latency != nil {
		latency = f.latency(key)
	}
	block, started := f.block, f.started
	if f.blockFor != nil && !f.blockFor[key] {
		block = nil
	}
	object, ok := f.objects[key]
	getErr := f.getErr
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.inflight--
		f.mu.Unlock()
	}()
	if started != nil {
		started <- key
	}
	if getErr != nil {
		if err := getErr(key, tail > 0); err != nil {
			return nil, err
		}
	}
	if !ok {
		return nil, &types.NoSuchKey{}
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return nil, f.cancel(ctx)
		}
	}
	if latency > 0 {
		timer := time.NewTimer(latency)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return nil, f.cancel(ctx)
		}
	}
	data := object.data
	if tail > 0 && tail < len(data) {
		data = data[len(data)-tail:]
	}
	return &s3.GetObjectOutput{
		Body:          io.NopCloser(bytes.NewReader(data)),
		ContentLength: aws.Int64(int64(len(data))),
		ETag:          aws.String(object.etag),
		LastModified:  aws.Time(object.modified),
	}, nil
}

func (f *fakeS3) ListObjectsV2(_ context.Context, in *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lists++
	prefix := aws.ToString(in.Prefix)
	keys := make([]string, 0, len(f.objects))
	for key := range f.objects {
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
		object := f.objects[key]
		out.Contents = append(out.Contents, types.Object{Key: aws.String(key), Size: aws.Int64(int64(len(object.data))), LastModified: aws.Time(object.modified), ETag: aws.String(object.etag)})
	}
	if end < len(keys) {
		out.IsTruncated = aws.Bool(true)
		out.NextContinuationToken = aws.String(strconv.Itoa(end))
	}
	return out, nil
}

func (f *fakeS3) addIndexes(refs []discovery.SegmentRef) {
	for _, ref := range refs {
		f.objects[ref.IndexKey] = fakeS3Object{data: []byte("IDX"), modified: ref.LastModified, etag: `"index"`}
	}
}

func (f *fakeS3) rangedCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ranged
}

func (f *fakeS3) cancel(ctx context.Context) error {
	f.mu.Lock()
	f.canceled++
	f.mu.Unlock()
	return ctx.Err()
}

func (f *fakeS3) stats() (total, maxInflight, inflight, canceled int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.total, f.maxInflight, f.inflight, f.canceled
}

func (f *fakeS3) addSegments(t *testing.T, n int, timestamp int64) []discovery.SegmentRef {
	t.Helper()
	modified := time.Unix(1_800_000_000, 0).UTC()
	refs := make([]discovery.SegmentRef, 0, n)
	for i := 0; i < n; i++ {
		partition := int32(i % 4)
		key := fmt.Sprintf("ns/orders/%d/segment-%020d.kfs", partition, i)
		data := buildSegment(buildBatch(int64(i), timestamp, []recordSpec{{key: []byte(fmt.Sprint(i)), value: []byte(`{"n":1}`)}}))
		etag := fmt.Sprintf(`"etag-%d"`, i)
		f.objects[key] = fakeS3Object{data: data, modified: modified, etag: etag}
		refs = append(refs, discovery.SegmentRef{
			Topic:        "orders",
			StorageTopic: "orders",
			Partition:    partition,
			BaseOffset:   int64(i),
			SegmentKey:   key,
			IndexKey:     fmt.Sprintf("ns/orders/%d/segment-%020d.index", partition, i),
			SizeBytes:    int64(len(data)),
			LastModified: modified,
			ETag:         etag,
		})
	}
	return refs
}

func newReadTestServer(lister discovery.Lister, client decoder.GetObjectAPI, concurrency int, cacheBytes int64) *Server {
	cfg := config.Config{
		S3: config.S3Config{Bucket: "test-bucket"},
		Query: config.QueryConfig{
			DefaultLimit:     100000,
			MaxUnbounded:     100000,
			RequireTimeBound: true,
			ReadConcurrency:  concurrency,
		},
		SegmentCache: config.SegmentCacheConfig{MaxBytes: cacheBytes, MaxSegmentBytes: cacheBytes},
	}
	srv := New(cfg, nil)
	srv.lister = lister
	srv.listerInit = true
	srv.decoder = decoder.NewS3(client, cfg)
	srv.decoderInit = true
	return srv
}

func newListedReadTestServer(client *fakeS3, concurrency int) *Server {
	srv := newReadTestServer(nil, client, concurrency, 256<<20)
	srv.cfg.S3.Namespace = "ns"
	srv.cfg.DiscoveryCache = config.DiscoveryCacheConfig{TTLSeconds: 60, MaxEntries: 10000, VerifiedMaxEntries: 100000, CheckConcurrency: 16}
	srv.lister = discovery.NewWithClient(srv.cfg, client)
	return srv
}

func runSelect(t *testing.T, srv *Server, query string) ([][][]byte, error) {
	t.Helper()
	parsed, err := kafsql.Parse(query)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	backend, frontend, cleanup := newPipeBackend(t)
	defer cleanup()
	errCh := make(chan error, 1)
	go func() {
		_, err := srv.handleSelect(context.Background(), backend, parsed, nil)
		if err != nil {
			cleanup()
		}
		errCh <- err
	}()
	rows := make([][][]byte, 0)
	for {
		msg, err := frontend.Receive()
		if err != nil {
			return rows, <-errCh
		}
		switch m := msg.(type) {
		case *pgproto3.DataRow:
			row := make([][]byte, len(m.Values))
			for i, value := range m.Values {
				row[i] = append([]byte(nil), value...)
			}
			rows = append(rows, row)
		case *pgproto3.CommandComplete:
			return rows, <-errCh
		}
	}
}

func TestParallelSegmentReadsStayWithinTheConcurrencyBound(t *testing.T) {
	client := newFakeS3()
	client.latency = func(string) time.Duration { return 5 * time.Millisecond }
	segments := client.addSegments(t, 64, time.Now().UnixMilli()-1000)
	srv := newReadTestServer(&mockLister{segments: segments}, client, 4, 0)

	rows, err := runSelect(t, srv, "SELECT count(*) FROM orders LAST 1h;")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || string(rows[0][0]) != "64" {
		t.Fatalf("count rows %q", rows)
	}
	total, maxInflight, inflight, _ := client.stats()
	if total != 64 {
		t.Fatalf("S3 calls %d, want one per segment", total)
	}
	for key, n := range client.calls {
		if n != 1 {
			t.Fatalf("segment %s read %d times", key, n)
		}
	}
	if maxInflight != 4 {
		t.Fatalf("max concurrent reads %d, want the bound of 4", maxInflight)
	}
	if inflight != 0 {
		t.Fatalf("%d reads still running after the query", inflight)
	}
}

func TestColdCountOverListedSegmentsReadsEachSegmentOnce(t *testing.T) {
	client := newFakeS3()
	client.latency = func(string) time.Duration { return 65 * time.Millisecond }
	segments := client.addSegments(t, 500, time.Now().UnixMilli()-1000)
	client.addIndexes(segments)
	srv := newListedReadTestServer(client, 0)

	start := time.Now()
	rows, err := runSelect(t, srv, "SELECT count(*) FROM orders LAST 24h;")
	cold := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || string(rows[0][0]) != "500" {
		t.Fatalf("count rows %q", rows)
	}
	if cold >= 8*time.Second {
		t.Fatalf("cold count took %s, want under 8s", cold)
	}
	total, maxInflight, _, _ := client.stats()
	if total != 500 || client.rangedCalls() != 0 || maxInflight > defaultReadConcurrency {
		t.Fatalf("cold run: %d object GETs of which %d ranged, %d at once, want 500, 0 and at most %d", total, client.rangedCalls(), maxInflight, defaultReadConcurrency)
	}
	for key, n := range client.calls {
		if n != 1 {
			t.Fatalf("segment %s read %d times", key, n)
		}
	}

	start = time.Now()
	rows, err = runSelect(t, srv, "SELECT count(*) FROM orders LAST 24h;")
	warm := time.Since(start)
	if err != nil || len(rows) != 1 || string(rows[0][0]) != "500" {
		t.Fatalf("warm count %q %v", rows, err)
	}
	if total, _, _, _ := client.stats(); total != 500 {
		t.Fatalf("warm run read again: %d object GETs in total", total)
	}
	if warm >= cold {
		t.Fatalf("warm run %s is not faster than the cold run %s", warm, cold)
	}

	listed, err := discovery.ListTopics(context.Background(), srv.lister, []string{"orders"})
	if err != nil || len(listed) != 500 {
		t.Fatalf("strict listing after the scan: %d segments, %v", len(listed), err)
	}
	if total, _, _, _ := client.stats(); total != 500 {
		t.Fatalf("strict listing after the scan read %d footers, want none", total-500)
	}
}

func TestScanRejectsADownloadedSegmentWithoutFooter(t *testing.T) {
	client := newFakeS3()
	segments := client.addSegments(t, 3, time.Now().UnixMilli()-1000)
	client.addIndexes(segments)
	damaged := client.objects[segments[1].SegmentKey]
	copy(damaged.data[len(damaged.data)-4:], "ABC!")
	client.objects[segments[1].SegmentKey] = damaged
	srv := newListedReadTestServer(client, 0)

	rows, err := runSelect(t, srv, "SELECT count(*) FROM orders LAST 24h;")
	if err != nil || len(rows) != 1 || string(rows[0][0]) != "2" {
		t.Fatalf("count with one segment lacking a footer: %q %v", rows, err)
	}
	if total, _, _, _ := client.stats(); total != 3 || client.rangedCalls() != 0 {
		t.Fatalf("%d GETs of which %d ranged, want 3 full downloads", total, client.rangedCalls())
	}
	if client.calls[segments[1].SegmentKey] != 1 {
		t.Fatalf("damaged segment read %d times", client.calls[segments[1].SegmentKey])
	}

	rows, err = runSelect(t, srv, "SELECT count(*) FROM orders LAST 24h;")
	if err != nil || len(rows) != 1 || string(rows[0][0]) != "2" {
		t.Fatalf("second count: %q %v", rows, err)
	}
	if total, _, _, _ := client.stats(); total != 3 {
		t.Fatalf("second query read the rejected segment again within the listing cache TTL: %d GETs", total)
	}

	listed, err := discovery.ListTopics(context.Background(), srv.lister, []string{"orders"})
	if err != nil || len(listed) != 2 {
		t.Fatalf("strict listing: %d segments, %v", len(listed), err)
	}
	if client.rangedCalls() != 1 || client.calls[segments[1].SegmentKey] != 2 {
		t.Fatalf("strict listing made %d footer reads, want only the rejected segment checked again", client.rangedCalls())
	}

	healed := client.objects[segments[1].SegmentKey]
	copy(healed.data[len(healed.data)-4:], "END!")
	healed.modified = healed.modified.Add(time.Second)
	client.objects[segments[1].SegmentKey] = healed
	srv = newListedReadTestServer(client, 0)
	rows, err = runSelect(t, srv, "SELECT count(*) FROM orders LAST 24h;")
	if err != nil || len(rows) != 1 || string(rows[0][0]) != "3" {
		t.Fatalf("count after the segment was completed: %q %v", rows, err)
	}
}

func TestParallelReadsKeepSegmentOrder(t *testing.T) {
	client := newFakeS3()
	client.latency = func(key string) time.Duration {
		sum := 0
		for _, c := range key {
			sum += int(c)
		}
		return time.Duration(sum%5) * time.Millisecond
	}
	segments := client.addSegments(t, 40, time.Now().UnixMilli()-1000)
	srv := newReadTestServer(&mockLister{segments: segments}, client, 8, 0)

	rows, err := runSelect(t, srv, "SELECT _offset FROM orders LAST 1h;")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 40 {
		t.Fatalf("got %d rows, want 40", len(rows))
	}
	for i, row := range rows {
		if string(row[0]) != fmt.Sprint(i) {
			t.Fatalf("row %d has offset %s, want segment order", i, row[0])
		}
	}

	before, _, _, _ := client.stats()
	rows, err = runSelect(t, srv, "SELECT _offset FROM orders LAST 1h LIMIT 3;")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 || string(rows[0][0]) != "0" || string(rows[2][0]) != "2" {
		t.Fatalf("limit rows %q", rows)
	}
	after, _, inflight, _ := client.stats()
	if after-before > 3+8 {
		t.Fatalf("LIMIT 3 started %d reads, want at most %d", after-before, 3+8)
	}
	if inflight != 0 {
		t.Fatalf("%d reads still running after LIMIT", inflight)
	}
}

func TestSegmentReadErrorStopsTheRemainingReads(t *testing.T) {
	client := newFakeS3()
	segments := client.addSegments(t, 50, time.Now().UnixMilli()-1000)
	delete(client.objects, segments[1].SegmentKey)
	client.block = make(chan struct{})
	client.blockFor = map[string]bool{}
	for _, segment := range segments[2:] {
		client.blockFor[segment.SegmentKey] = true
	}
	client.started = make(chan string, len(segments))
	dec := decoder.NewS3(client, config.Config{S3: config.S3Config{Bucket: "test-bucket"}})

	_, err := scanSegments(context.Background(), dec, segments, 4, nil, nil, func(discovery.SegmentRef, []decoder.Record) (bool, error) {
		return true, nil
	})
	var missing *types.NoSuchKey
	if !errors.As(err, &missing) {
		t.Fatalf("got %v, want the missing segment error", err)
	}
	total, maxInflight, inflight, canceled := client.stats()
	if total != 3 || maxInflight > 2 {
		t.Fatalf("%d reads started, %d at once, want 3 and at most 2", total, maxInflight)
	}
	if inflight != 0 || canceled != 1 {
		t.Fatalf("after the error %d reads still run and %d were canceled, want 0 and 1", inflight, canceled)
	}
}

func TestContextCancellationStopsSegmentReads(t *testing.T) {
	client := newFakeS3()
	segments := client.addSegments(t, 100, time.Now().UnixMilli()-1000)
	client.block = make(chan struct{})
	client.blockFor = map[string]bool{}
	for _, segment := range segments[1:] {
		client.blockFor[segment.SegmentKey] = true
	}
	client.started = make(chan string, len(segments))
	dec := decoder.NewS3(client, config.Config{S3: config.S3Config{Bucket: "test-bucket"}})

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, err := scanSegments(ctx, dec, segments, 6, nil, nil, func(discovery.SegmentRef, []decoder.Record) (bool, error) {
			return true, nil
		})
		errCh <- err
	}()
	for i := 0; i < 3; i++ {
		select {
		case <-client.started:
		case <-time.After(5 * time.Second):
			t.Fatal("reads did not start")
		}
	}
	cancel()
	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("scan did not stop after cancel")
	}
	total, maxInflight, inflight, canceled := client.stats()
	if total != 3 || maxInflight != 2 {
		t.Fatalf("%d reads started, %d at once, want 3 and 2", total, maxInflight)
	}
	if inflight != 0 || canceled != 2 {
		t.Fatalf("after cancel %d reads still run and %d were canceled, want 0 and 2", inflight, canceled)
	}
}

type retainSpy struct {
	mockDecoder
	retained map[string]map[string]struct{}
}

func (r *retainSpy) RetainSegments(topic string, keys map[string]struct{}) {
	if r.retained == nil {
		r.retained = map[string]map[string]struct{}{}
	}
	r.retained[topic] = keys
}

func TestQueriesDropCachedSegmentsThatTheListingNoLongerShows(t *testing.T) {
	client := newFakeS3()
	segments := client.addSegments(t, 3, time.Now().UnixMilli()-1000)
	spy := &retainSpy{}
	srv := newTestServer(&mockLister{segments: segments[1:]}, spy)
	if _, err := runSelect(t, srv, "SELECT count(*) FROM orders LAST 1h;"); err != nil {
		t.Fatal(err)
	}
	keys := spy.retained["orders"]
	if len(keys) != 2 {
		t.Fatalf("retained %v, want the two listed segments", keys)
	}
	if _, ok := keys[segments[0].SegmentKey]; ok {
		t.Fatalf("deleted segment %s was kept", segments[0].SegmentKey)
	}
}

type gateDecoder struct {
	mu        sync.Mutex
	gates     map[string]chan struct{}
	started   int
	active    int
	maxActive int
	notify    chan struct{}
}

func newGateDecoder() *gateDecoder {
	return &gateDecoder{gates: map[string]chan struct{}{}, notify: make(chan struct{}, 1024)}
}

func (g *gateDecoder) gate(key string) chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	ch := make(chan struct{})
	g.gates[key] = ch
	return ch
}

func (g *gateDecoder) Decode(ctx context.Context, segmentKey, indexKey string, topic string, partition int32) ([]decoder.Record, error) {
	g.mu.Lock()
	g.started++
	g.active++
	g.maxActive = max(g.maxActive, g.active)
	gate := g.gates[segmentKey]
	g.mu.Unlock()
	select {
	case g.notify <- struct{}{}:
	default:
	}
	defer func() {
		g.mu.Lock()
		g.active--
		g.mu.Unlock()
	}()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	} else {
		runtime.Gosched()
	}
	return []decoder.Record{{Topic: topic, Offset: 1}}, nil
}

func (g *gateDecoder) counts() (started, active, maxActive int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.started, g.active, g.maxActive
}

func (g *gateDecoder) waitStarted(t *testing.T, want int) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		if started, _, _ := g.counts(); started >= want {
			return
		}
		select {
		case <-g.notify:
		case <-deadline:
			started, _, _ := g.counts()
			t.Fatalf("only %d reads started, want %d", started, want)
		}
	}
}

func namedSegments(prefix string, n int) []discovery.SegmentRef {
	out := make([]discovery.SegmentRef, n)
	for i := range out {
		out[i] = discovery.SegmentRef{Topic: "orders", SegmentKey: fmt.Sprintf("%s-%d", prefix, i), BaseOffset: int64(i)}
	}
	return out
}

func noopVisit(discovery.SegmentRef, []decoder.Record) (bool, error) { return true, nil }

func TestReadWindowStartsAtOneAndDoublesUpToTheConcurrency(t *testing.T) {
	dec := newGateDecoder()
	segments := namedSegments("seg", 40)
	gates := make([]chan struct{}, len(segments))
	for i, segment := range segments {
		gates[i] = dec.gate(segment.SegmentKey)
	}
	wantStarted := []int{1, 3, 6, 11, 12}
	maxStarted := []int{1, 3, 6, 11, 12, 13}
	errCh := make(chan error, 1)
	go func() {
		_, err := scanSegments(context.Background(), dec, segments, 8, nil, nil, func(segment discovery.SegmentRef, _ []decoder.Record) (bool, error) {
			stage := int(segment.BaseOffset)
			if stage < len(maxStarted) {
				if started, _, _ := dec.counts(); started > maxStarted[stage] {
					return false, fmt.Errorf("after segment %d %d reads had started, want at most %d", stage, started, maxStarted[stage])
				}
			}
			return true, nil
		})
		errCh <- err
	}()
	for stage, want := range wantStarted {
		dec.waitStarted(t, want)
		close(gates[stage])
	}
	for i := len(wantStarted); i < len(gates); i++ {
		close(gates[i])
	}
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
	if _, _, maxActive := dec.counts(); maxActive > 8 {
		t.Fatalf("%d reads at once, want at most 8", maxActive)
	}
}

func TestLimitSatisfiedByTheFirstSegmentReadsOnlyThatSegment(t *testing.T) {
	client := newFakeS3()
	segments := client.addSegments(t, 50, time.Now().UnixMilli()-1000)
	srv := newReadTestServer(&mockLister{segments: segments}, client, 16, 0)

	rows, err := runSelect(t, srv, "SELECT _offset FROM orders LAST 1h LIMIT 1;")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || string(rows[0][0]) != "0" {
		t.Fatalf("rows %q", rows)
	}
	if total, _, inflight, _ := client.stats(); total > 2 || inflight != 0 {
		t.Fatalf("LIMIT 1 issued %d GETs with %d still running, want at most 2", total, inflight)
	}
}

func TestSharedReadAheadLimitHoldsAcrossConcurrentQueries(t *testing.T) {
	limiter := newReadLimiter(1)
	dec := newGateDecoder()
	scans := map[string][]discovery.SegmentRef{"a": namedSegments("a", 20), "b": namedSegments("b", 20)}
	gates := map[string][]chan struct{}{}
	for name, segments := range scans {
		for i, segment := range segments {
			ch := dec.gate(segment.SegmentKey)
			if i == 0 {
				close(ch)
			}
			gates[name] = append(gates[name], ch)
		}
	}
	var wg sync.WaitGroup
	errs := make(chan error, len(scans))
	for _, segments := range scans {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := scanSegments(context.Background(), dec, segments, 8, limiter, nil, noopVisit)
			errs <- err
		}()
	}
	dec.waitStarted(t, 5)
	if used := len(limiter.slots); used != 1 {
		t.Fatalf("%d read-ahead slots in use, want exactly the 1 slot there is", used)
	}
	if _, active, _ := dec.counts(); active > 3 {
		t.Fatalf("%d reads running, want 2 needed segments and 1 read-ahead", active)
	}
	for _, chans := range gates {
		for i := 1; i < len(chans); i++ {
			close(chans[i])
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, _, maxActive := dec.counts(); maxActive > 3 {
		t.Fatalf("%d reads at once across both queries, want at most 3", maxActive)
	}
	if peak := limiter.peak.Load(); peak != 1 {
		t.Fatalf("read-ahead slots peaked at %d, want 1", peak)
	}
	if used := len(limiter.slots); used != 0 {
		t.Fatalf("%d read-ahead slots leaked", used)
	}
}

func TestSharedReadAheadLimitHoldsForManyConcurrentQueries(t *testing.T) {
	const limit, queries = 3, 6
	limiter := newReadLimiter(limit)
	dec := newGateDecoder()
	var wg sync.WaitGroup
	errs := make(chan error, queries)
	for q := 0; q < queries; q++ {
		segments := namedSegments(fmt.Sprintf("q%d", q), 80)
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := scanSegments(context.Background(), dec, segments, 8, limiter, nil, noopVisit)
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if peak := limiter.peak.Load(); peak > limit {
		t.Fatalf("read-ahead slots peaked at %d, limit %d", peak, limit)
	}
	if _, _, maxActive := dec.counts(); maxActive > limit+queries {
		t.Fatalf("%d reads at once, want at most %d", maxActive, limit+queries)
	}
	if used := len(limiter.slots); used != 0 {
		t.Fatalf("%d read-ahead slots leaked", used)
	}
}

func TestQueryProgressesWhenEveryReadAheadSlotIsTaken(t *testing.T) {
	limiter := newReadLimiter(3)
	for i := 0; i < 3; i++ {
		if !limiter.tryAcquire() {
			t.Fatal("could not take a slot")
		}
	}
	dec := newGateDecoder()
	segments := namedSegments("seg", 25)
	var order []int64
	scanned, err := scanSegments(context.Background(), dec, segments, 8, limiter, nil, func(segment discovery.SegmentRef, _ []decoder.Record) (bool, error) {
		order = append(order, segment.BaseOffset)
		return true, nil
	})
	if err != nil || scanned != 25 {
		t.Fatalf("scanned %d segments: %v", scanned, err)
	}
	for i, offset := range order {
		if offset != int64(i) {
			t.Fatalf("segment %d visited at position %d", offset, i)
		}
	}
	if _, _, maxActive := dec.counts(); maxActive != 1 {
		t.Fatalf("%d reads at once without a free slot, want 1", maxActive)
	}
	if used := len(limiter.slots); used != 3 {
		t.Fatalf("%d slots held after the scan, want the 3 taken before it", used)
	}
}

func TestReadAheadSlotsAreReleasedWhenAScanStopsEarly(t *testing.T) {
	limiter := newReadLimiter(8)
	dec := newGateDecoder()
	segments := namedSegments("seg", 30)
	for _, segment := range segments[2:] {
		dec.gate(segment.SegmentKey)
	}
	errCh := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		_, err := scanSegments(ctx, dec, segments, 8, limiter, nil, noopVisit)
		errCh <- err
	}()
	dec.waitStarted(t, 6)
	cancel()
	if err := <-errCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	if used := len(limiter.slots); used != 0 {
		t.Fatalf("%d read-ahead slots still held after the scan stopped", used)
	}
}
