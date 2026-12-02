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
	"context"
	"sync"
	"testing"
	"time"
)

func TestScanListingDefersFootersAndReportedFootersAreRemembered(t *testing.T) {
	b := newFakeBucket()
	for i := 0; i < 6; i++ {
		b.addSegment("orders", int32(i%2), int64(i*10), true)
	}
	l := testLister(b, 0, 0)
	ctx := context.Background()

	segments, err := l.ListTopicsForScan(ctx, []string{"orders"})
	if err != nil || len(segments) != 6 {
		t.Fatalf("scan listing: %d segments, %v", len(segments), err)
	}
	if got := b.gets.Load(); got != 0 {
		t.Fatalf("scan listing read %d footers, want none", got)
	}
	for _, segment := range segments {
		if !segment.Unverified {
			t.Fatalf("segment %s listed as verified before its footer was seen", segment.SegmentKey)
		}
	}

	for _, segment := range segments[:5] {
		l.ReportFooter(segment, true)
	}
	again, err := l.ListTopicsForScan(ctx, []string{"orders"})
	if err != nil || len(again) != 6 {
		t.Fatalf("second scan listing: %d segments, %v", len(again), err)
	}
	unverified := 0
	for _, segment := range again {
		if segment.Unverified {
			unverified++
		}
	}
	if unverified != 1 || b.gets.Load() != 0 {
		t.Fatalf("%d unverified and %d footer reads after reporting 5, want 1 and 0", unverified, b.gets.Load())
	}

	strict, err := l.ListTopics(ctx, []string{"orders"})
	if err != nil || len(strict) != 6 {
		t.Fatalf("strict listing: %d segments, %v", len(strict), err)
	}
	if got := b.gets.Load(); got != 1 {
		t.Fatalf("strict listing read %d footers, want only the one never seen", got)
	}
	for _, segment := range strict {
		if segment.Unverified {
			t.Fatalf("strict listing returned unverified segment %s", segment.SegmentKey)
		}
	}
}

func TestStrictListingStillRejectsASegmentWithoutFooter(t *testing.T) {
	b := newFakeBucket()
	b.addSegment("orders", 0, 0, true)
	b.addSegment("orders", 0, 10, false)
	l := testLister(b, 0, 0)
	ctx := context.Background()

	scan, err := l.ListTopicsForScan(ctx, []string{"orders"})
	if err != nil || len(scan) != 2 {
		t.Fatalf("scan listing: %d segments, %v", len(scan), err)
	}
	l.ReportFooter(scan[1], false)
	strict, err := l.ListTopics(ctx, []string{"orders"})
	if err != nil || len(strict) != 1 || strict[0].BaseOffset != 0 {
		t.Fatalf("strict listing: %v %v", strict, err)
	}
	if l.verified.len() != 2 {
		t.Fatalf("verified cache holds %d entries", l.verified.len())
	}
	if entry, ok := l.verified.get(scan[1].SegmentKey, verifiedID{size: scan[1].SizeBytes, modified: scan[1].LastModified}); !ok || entry.footerChecked {
		t.Fatalf("segment without footer was remembered as verified: %+v", entry)
	}
}

func TestReportedFooterIsDroppedWhenTheObjectChanges(t *testing.T) {
	b := newFakeBucket()
	key := b.addSegment("orders", 0, 0, true)
	l := testLister(b, 0, 0)
	ctx := context.Background()
	scan, _ := l.ListTopicsForScan(ctx, []string{"orders"})
	l.ReportFooter(scan[0], true)
	b.put(key, []byte("KAFS replaced body ABC!"))
	scan, err := l.ListTopicsForScan(ctx, []string{"orders"})
	if err != nil || len(scan) != 1 || !scan[0].Unverified {
		t.Fatalf("replaced segment must be unverified again: %v %v", scan, err)
	}
	strict, _ := l.ListTopics(ctx, []string{"orders"})
	if len(strict) != 0 {
		t.Fatalf("replaced segment without footer was listed: %v", strict)
	}
}

func TestCachedListerKeepsUnverifiedSegmentsOutOfStrictListings(t *testing.T) {
	b := newFakeBucket()
	b.addSegment("orders", 0, 0, true)
	b.addSegment("orders", 0, 10, false)
	cached := newCachedLister(testLister(b, 0, 0), time.Minute, 100)
	ctx := context.Background()

	scan, err := cached.ListTopicsForScan(ctx, []string{"orders"})
	if err != nil || len(scan) != 2 || b.gets.Load() != 0 {
		t.Fatalf("scan listing: %d segments, %d footer reads, %v", len(scan), b.gets.Load(), err)
	}
	lists := b.lists.Load()
	if again, _ := cached.ListTopicsForScan(ctx, []string{"orders"}); len(again) != 2 || b.lists.Load() != lists {
		t.Fatalf("second scan listing missed the cache")
	}
	strict, err := cached.ListTopics(ctx, []string{"orders"})
	if err != nil || len(strict) != 1 {
		t.Fatalf("strict listing served unverified segments from the cache: %v %v", strict, err)
	}
	if got := b.gets.Load(); got != 2 {
		t.Fatalf("strict listing read %d footers, want 2", got)
	}
	if rescan, _ := cached.ListTopicsForScan(ctx, []string{"orders"}); len(rescan) != 1 || rescan[0].Unverified {
		t.Fatalf("scan listing after a strict listing: %v", rescan)
	}
}

func TestCachedListerDropsASegmentWhoseFooterFailed(t *testing.T) {
	b := newFakeBucket()
	b.addSegment("orders", 0, 0, true)
	b.addSegment("orders", 0, 10, false)
	cached := newCachedLister(testLister(b, 0, 0), time.Minute, 100)
	ctx := context.Background()

	scan, _ := cached.ListTopicsForScan(ctx, []string{"orders"})
	cached.ReportFooter(scan[1], false)
	cached.ReportFooter(scan[0], true)
	next, err := cached.ListTopicsForScan(ctx, []string{"orders"})
	if err != nil || len(next) != 1 || next[0].BaseOffset != 0 {
		t.Fatalf("segment without footer still listed from the cache: %v %v", next, err)
	}
	if cached.topicSize != 1 {
		t.Fatalf("cache size %d, want 1", cached.topicSize)
	}
}

func TestManifestListerPassesScanListingAndFooterReportsToItsFallback(t *testing.T) {
	b := newFakeBucket()
	b.addSegment("orders", 0, 0, true)
	base := testLister(b, 0, 0)
	m := newManifestLister(b, "bucket", "ns/", "", time.Minute, base)
	ctx := context.Background()

	scan, err := ListTopicsForScan(ctx, m, []string{"orders"})
	if err != nil || len(scan) != 1 || !scan[0].Unverified {
		t.Fatalf("scan listing through the manifest lister: %v %v", scan, err)
	}
	ReportFooter(m, scan[0], true)
	if entry, ok := base.verified.get(scan[0].SegmentKey, verifiedID{size: scan[0].SizeBytes, modified: scan[0].LastModified}); !ok || !entry.footerChecked {
		t.Fatalf("footer report did not reach the fallback lister: %+v", entry)
	}
}

func TestVerifiedCacheUpdateIsSafeForConcurrentReports(t *testing.T) {
	b := newFakeBucket()
	for i := 0; i < 32; i++ {
		b.addSegment("orders", 0, int64(i), true)
	}
	l := testLister(b, 0, 0)
	ctx := context.Background()
	segments, err := l.ListTopicsForScan(ctx, []string{"orders"})
	if err != nil || len(segments) != 32 {
		t.Fatalf("scan listing: %d segments, %v", len(segments), err)
	}
	var wg sync.WaitGroup
	for n := 0; n < 8; n++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 64; i++ {
				l.ReportFooter(segments[i%len(segments)], true)
				if _, err := l.ListTopicsForScan(ctx, []string{"orders"}); err != nil {
					t.Errorf("scan listing: %v", err)
					return
				}
				if _, err := l.ListTopics(ctx, []string{"orders"}); err != nil {
					t.Errorf("strict listing: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if l.verified.len() != 32 {
		t.Fatalf("verified cache holds %d entries, want 32", l.verified.len())
	}
}
