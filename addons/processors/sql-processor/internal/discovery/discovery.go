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
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/config"
	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/metrics"
)

const segmentFooterMagic = "END!"

type SegmentRef struct {
	Topic        string
	StorageTopic string
	Partition    int32
	BaseOffset   int64
	SegmentKey   string
	IndexKey     string
	SizeBytes    int64
	LastModified time.Time
	ETag         string
	MinOffset    *int64
	MaxOffset    *int64
	MinTimestamp *int64
	MaxTimestamp *int64
	Unverified   bool
}

type Lister interface {
	ListCompleted(ctx context.Context) ([]SegmentRef, error)
}

type TopicLister interface {
	ListTopics(ctx context.Context, topics []string) ([]SegmentRef, error)
}

func ListTopics(ctx context.Context, lister Lister, topics []string) ([]SegmentRef, error) {
	topics = slices.DeleteFunc(slices.Clone(topics), func(topic string) bool { return topic == "" })
	if len(topics) == 0 {
		return lister.ListCompleted(ctx)
	}
	if topicLister, ok := lister.(TopicLister); ok {
		return topicLister.ListTopics(ctx, topics)
	}
	segments, err := lister.ListCompleted(ctx)
	if err != nil {
		return nil, err
	}
	return filterTopics(segments, topics), nil
}

type ScanLister interface {
	ListTopicsForScan(ctx context.Context, topics []string) ([]SegmentRef, error)
}

type FooterReporter interface {
	ReportFooter(segment SegmentRef, ok bool)
}

func ListTopicsForScan(ctx context.Context, lister Lister, topics []string) ([]SegmentRef, error) {
	topics = slices.DeleteFunc(slices.Clone(topics), func(topic string) bool { return topic == "" })
	if len(topics) == 0 {
		return lister.ListCompleted(ctx)
	}
	if scanLister, ok := lister.(ScanLister); ok {
		return scanLister.ListTopicsForScan(ctx, topics)
	}
	return ListTopics(ctx, lister, topics)
}

func ReportFooter(lister Lister, segment SegmentRef, ok bool) {
	if reporter, found := lister.(FooterReporter); found {
		reporter.ReportFooter(segment, ok)
	}
}

type FooterVerifier interface {
	VerifyFooter(ctx context.Context, segment SegmentRef) (bool, error)
}

func VerifyFooter(ctx context.Context, lister Lister, segment SegmentRef) (bool, error) {
	if verifier, found := lister.(FooterVerifier); found {
		return verifier.VerifyFooter(ctx, segment)
	}
	listed, err := ListTopics(ctx, lister, []string{segment.Topic})
	if err != nil {
		return false, err
	}
	for _, listedSegment := range listed {
		if listedSegment.SegmentKey == segment.SegmentKey {
			return !listedSegment.Unverified, nil
		}
	}
	return false, nil
}

func filterTopics(segments []SegmentRef, topics []string) []SegmentRef {
	want := topicSet(topics)
	out := segments[:0:0]
	for _, segment := range segments {
		if want[segment.Topic] {
			out = append(out, segment)
		}
	}
	return out
}

func topicSet(topics []string) map[string]bool {
	out := make(map[string]bool, len(topics))
	for _, topic := range topics {
		out[topic] = true
	}
	return out
}

func New(cfg config.Config) (Lister, error) {
	client, err := newS3Client(cfg)
	if err != nil {
		return nil, err
	}
	return NewWithClient(cfg, client), nil
}

type S3Client interface {
	s3ListGetter
}

func NewWithClient(cfg config.Config, client S3Client) Lister {
	base := &s3Lister{
		client:      client,
		bucket:      cfg.S3.Bucket,
		prefix:      normalizePrefix(cfg.S3.Namespace),
		verified:    newVerifiedSegments(cfg.DiscoveryCache.VerifiedMaxEntries),
		concurrency: cfg.DiscoveryCache.CheckConcurrency,
	}
	if cfg.TimeIndex.Enabled {
		base.timeIndex = newTimeIndexReader(client, cfg.S3.Bucket, cfg.TimeIndex.KeySuffix)
	}
	var lister Lister = base
	if cfg.Manifest.Enabled {
		lister = newManifestLister(client, cfg.S3.Bucket, base.prefix, cfg.Manifest.Key, time.Duration(cfg.Manifest.TTLSeconds)*time.Second, base)
	}
	if cfg.DiscoveryCache.TTLSeconds <= 0 {
		return lister
	}
	return newCachedLister(lister, time.Duration(cfg.DiscoveryCache.TTLSeconds)*time.Second, cfg.DiscoveryCache.MaxEntries)
}

func newS3Client(cfg config.Config) (*s3.Client, error) {
	loadOptions := []func(*awsconfig.LoadOptions) error{}
	if cfg.S3.Region != "" {
		loadOptions = append(loadOptions, awsconfig.WithRegion(cfg.S3.Region))
	}
	if cfg.S3.Endpoint != "" {
		resolver := aws.EndpointResolverWithOptionsFunc(func(service, region string, _ ...interface{}) (aws.Endpoint, error) {
			if service == s3.ServiceID {
				return aws.Endpoint{URL: cfg.S3.Endpoint, SigningRegion: region}, nil
			}
			return aws.Endpoint{}, &aws.EndpointNotFoundError{}
		})
		loadOptions = append(loadOptions, awsconfig.WithEndpointResolverWithOptions(resolver))
	}

	awsCfg, err := awsconfig.LoadDefaultConfig(context.Background(), loadOptions...)
	if err != nil {
		return nil, fmt.Errorf("load aws config: %w", err)
	}

	client := s3.NewFromConfig(awsCfg, func(opts *s3.Options) {
		if cfg.S3.PathStyle {
			opts.UsePathStyle = true
		}
		opts.ContinueHeaderThresholdBytes = -1
	})
	return client, nil
}

type s3ListGetter interface {
	s3.ListObjectsV2APIClient
	s3Getter
}

type s3Lister struct {
	client      s3ListGetter
	bucket      string
	prefix      string
	timeIndex   *timeIndexReader
	verified    *verifiedSegments
	concurrency int
}

func (l *s3Lister) ListCompleted(ctx context.Context) ([]SegmentRef, error) {
	return l.list(ctx, []string{l.prefix}, nil, false)
}

func (l *s3Lister) ListTopics(ctx context.Context, topics []string) ([]SegmentRef, error) {
	return l.listTopics(ctx, topics, false)
}

func (l *s3Lister) ListTopicsForScan(ctx context.Context, topics []string) ([]SegmentRef, error) {
	return l.listTopics(ctx, topics, true)
}

func (l *s3Lister) ReportFooter(segment SegmentRef, ok bool) {
	if !ok {
		return
	}
	id := verifiedID{size: segment.SizeBytes, modified: segment.LastModified}
	l.verified.update(segment.SegmentKey, id, func(entry *verifiedEntry) {
		entry.footerChecked = true
	})
}

func (l *s3Lister) VerifyFooter(ctx context.Context, segment SegmentRef) (bool, error) {
	id := verifiedID{size: segment.SizeBytes, modified: segment.LastModified}
	if entry, found := l.verified.get(segment.SegmentKey, id); found && entry.footerChecked {
		return true, nil
	}
	complete, err := l.hasFooterMagic(ctx, segment.SegmentKey)
	if err != nil || !complete {
		return false, err
	}
	l.verified.update(segment.SegmentKey, id, func(entry *verifiedEntry) {
		entry.footerChecked = true
	})
	return true, nil
}

func (l *s3Lister) listTopics(ctx context.Context, topics []string, deferFooter bool) ([]SegmentRef, error) {
	want := topicSet(topics)
	prefixes := make([]string, 0, len(want))
	for topic := range want {
		if topic == "" || strings.Contains(topic, "/") {
			continue
		}
		prefixes = append(prefixes, l.prefix+topic+"/", l.prefix+topic+"@")
	}
	sort.Strings(prefixes)
	return l.list(ctx, prefixes, want, deferFooter)
}

func (l *s3Lister) list(ctx context.Context, prefixes []string, want map[string]bool, deferFooter bool) ([]SegmentRef, error) {
	entries := make(map[segmentKey]*segmentEntry)
	for _, prefix := range prefixes {
		if err := l.collect(ctx, prefix, want, entries); err != nil {
			return nil, err
		}
	}

	candidates := make([]SegmentRef, 0, len(entries))
	listed := make(map[string]bool, len(entries))
	for key, entry := range entries {
		if entry.kfsKey == "" || entry.indexKey == "" {
			continue
		}
		listed[entry.kfsKey] = true
		candidates = append(candidates, SegmentRef{
			Topic:        topicName(key.topic),
			StorageTopic: key.topic,
			Partition:    key.partition,
			BaseOffset:   key.baseOffset,
			SegmentKey:   entry.kfsKey,
			IndexKey:     entry.indexKey,
			SizeBytes:    entry.kfsSize,
			LastModified: entry.kfsModified,
			ETag:         entry.kfsETag,
			MinOffset:    int64Ptr(key.baseOffset),
		})
	}
	l.verified.prune(prefixes, listed)

	complete := make([]bool, len(candidates))
	runBounded(ctx, len(candidates), l.workers(), func(i int) {
		complete[i] = l.verify(ctx, &candidates[i], deferFooter)
	})
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	segments := candidates[:0]
	for i, segment := range candidates {
		if complete[i] {
			segments = append(segments, segment)
		}
	}

	sort.Slice(segments, func(i, j int) bool {
		if segments[i].StorageTopic != segments[j].StorageTopic {
			return segments[i].StorageTopic < segments[j].StorageTopic
		}
		if segments[i].Partition != segments[j].Partition {
			return segments[i].Partition < segments[j].Partition
		}
		return segments[i].BaseOffset < segments[j].BaseOffset
	})

	for i := range segments {
		next := findNextSegment(segments, i)
		if next == nil {
			continue
		}
		if next.BaseOffset > 0 {
			max := next.BaseOffset - 1
			segments[i].MaxOffset = &max
		}
	}

	return segments, nil
}

func (l *s3Lister) collect(ctx context.Context, prefix string, want map[string]bool, entries map[segmentKey]*segmentEntry) error {
	input := &s3.ListObjectsV2Input{
		Bucket: aws.String(l.bucket),
		Prefix: aws.String(prefix),
	}
	paginator := s3.NewListObjectsV2Paginator(l.client, input)
	for paginator.HasMorePages() {
		start := time.Now()
		metrics.S3Requests.WithLabelValues("list").Inc()
		page, err := paginator.NextPage(ctx)
		metrics.ObserveDuration(metrics.S3Duration.WithLabelValues("list"), time.Since(start))
		if err != nil {
			metrics.S3Errors.WithLabelValues("list").Inc()
			return fmt.Errorf("list objects: %w", err)
		}

		for _, obj := range page.Contents {
			key := aws.ToString(obj.Key)
			parsed, kind, ok := parseSegmentKey(l.prefix, key)
			if !ok {
				continue
			}
			if want != nil && !want[topicName(parsed.topic)] {
				continue
			}
			entry := entries[parsed]
			if entry == nil {
				entry = &segmentEntry{}
				entries[parsed] = entry
			}
			if kind == "kfs" {
				entry.kfsKey = key
				entry.kfsSize = aws.ToInt64(obj.Size)
				entry.kfsModified = aws.ToTime(obj.LastModified)
				entry.kfsETag = aws.ToString(obj.ETag)
			} else {
				entry.indexKey = key
			}
		}
	}
	return nil
}

func (l *s3Lister) workers() int {
	if l.concurrency > 0 {
		return l.concurrency
	}
	return defaultCheckConcurrency
}

func (l *s3Lister) verify(ctx context.Context, segment *SegmentRef, deferFooter bool) bool {
	id := verifiedID{size: segment.SizeBytes, modified: segment.LastModified}
	entry, ok := l.verified.get(segment.SegmentKey, id)
	if !ok {
		entry = verifiedEntry{key: segment.SegmentKey, id: id}
	}
	footerOK := entry.footerChecked
	if !footerOK {
		if deferFooter {
			segment.Unverified = true
		} else {
			complete, err := l.hasFooterMagic(ctx, segment.SegmentKey)
			if err != nil || !complete {
				return false
			}
			footerOK = true
		}
	}
	var fetched *timeIndexFooter
	noTimeIndex := false
	if l.timeIndex != nil && entry.timeIndex == nil && !entry.noTimeIndex {
		footer, err := l.timeIndex.footerFor(ctx, segment.SegmentKey)
		switch {
		case err == nil:
			fetched = &footer
		case isPermanentTimeIndexError(err):
			noTimeIndex = true
		}
	}
	entry = l.verified.update(segment.SegmentKey, id, func(updated *verifiedEntry) {
		if footerOK {
			updated.footerChecked = true
		}
		if fetched != nil {
			updated.timeIndex = fetched
		}
		if noTimeIndex {
			updated.noTimeIndex = true
		}
	})
	if entry.timeIndex != nil {
		applyTimeIndexFooter(segment, *entry.timeIndex)
	}
	return true
}

func (l *s3Lister) hasFooterMagic(ctx context.Context, key string) (bool, error) {
	start := time.Now()
	metrics.S3Requests.WithLabelValues("get_range").Inc()
	resp, err := l.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(l.bucket),
		Key:    aws.String(key),
		Range:  aws.String("bytes=-4"),
	})
	if err != nil {
		metrics.S3Errors.WithLabelValues("get_range").Inc()
		metrics.ObserveDuration(metrics.S3Duration.WithLabelValues("get_range"), time.Since(start))
		return false, err
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(resp.Body)
	metrics.ObserveDuration(metrics.S3Duration.WithLabelValues("get_range"), time.Since(start))
	if err != nil {
		metrics.S3Errors.WithLabelValues("get_range").Inc()
		return false, err
	}
	metrics.S3Bytes.Add(float64(len(data)))
	if len(data) < len(segmentFooterMagic) {
		return false, nil
	}
	return bytes.Equal(data[len(data)-len(segmentFooterMagic):], []byte(segmentFooterMagic)), nil
}

type segmentKey struct {
	topic      string
	partition  int32
	baseOffset int64
}

type segmentEntry struct {
	kfsKey      string
	indexKey    string
	kfsSize     int64
	kfsModified time.Time
	kfsETag     string
}

type cachedLister struct {
	inner      Lister
	ttl        time.Duration
	maxEntries int
	mu         sync.Mutex
	expiresAt  time.Time
	segments   []SegmentRef
	topics     map[string]*topicCacheEntry
	topicSize  int
}

type topicCacheEntry struct {
	segments   []SegmentRef
	expiresAt  time.Time
	unverified bool
}

func newCachedLister(inner Lister, ttl time.Duration, maxEntries int) *cachedLister {
	return &cachedLister{
		inner:      inner,
		ttl:        ttl,
		maxEntries: maxEntries,
	}
}

func (c *cachedLister) ListCompleted(ctx context.Context) ([]SegmentRef, error) {
	now := time.Now()
	c.mu.Lock()
	if len(c.segments) > 0 && now.Before(c.expiresAt) {
		metrics.DiscoveryCacheHits.Inc()
		cached := cloneSegments(c.segments)
		c.mu.Unlock()
		return cached, nil
	}
	c.mu.Unlock()

	metrics.DiscoveryCacheMisses.Inc()
	segments, err := c.inner.ListCompleted(ctx)
	if err != nil {
		return nil, err
	}

	if c.maxEntries > 0 && len(segments) > c.maxEntries {
		return segments, nil
	}

	c.mu.Lock()
	c.segments = cloneSegments(segments)
	c.expiresAt = now.Add(c.ttl)
	c.mu.Unlock()
	return segments, nil
}

func (c *cachedLister) ListTopics(ctx context.Context, topics []string) ([]SegmentRef, error) {
	return c.listTopics(ctx, topics, false)
}

func (c *cachedLister) ListTopicsForScan(ctx context.Context, topics []string) ([]SegmentRef, error) {
	return c.listTopics(ctx, topics, true)
}

func (c *cachedLister) VerifyFooter(ctx context.Context, segment SegmentRef) (bool, error) {
	return VerifyFooter(ctx, c.inner, segment)
}

func (c *cachedLister) ReportFooter(segment SegmentRef, ok bool) {
	ReportFooter(c.inner, segment, ok)
	if ok {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry, found := c.topics[segment.Topic]; found {
		kept := slices.DeleteFunc(slices.Clone(entry.segments), func(s SegmentRef) bool { return s.SegmentKey == segment.SegmentKey })
		c.topicSize -= len(entry.segments) - len(kept)
		entry.segments = kept
	}
}

func (c *cachedLister) listTopics(ctx context.Context, topics []string, forScan bool) ([]SegmentRef, error) {
	now := time.Now()
	want := topicSet(topics)
	var out, full []SegmentRef
	var missing []string
	c.mu.Lock()
	c.expireTopics(now)
	if len(c.segments) > 0 && now.Before(c.expiresAt) {
		full = c.segments
	}
	for topic := range want {
		if entry, ok := c.topics[topic]; ok && now.Before(entry.expiresAt) && (forScan || !entry.unverified) {
			out = append(out, cloneSegments(entry.segments)...)
			continue
		}
		missing = append(missing, topic)
	}
	if full != nil && len(missing) > 0 {
		out = append(out, cloneSegments(filterTopics(full, missing))...)
		missing = nil
	}
	c.mu.Unlock()
	if len(missing) == 0 {
		metrics.DiscoveryCacheHits.Inc()
		sortSegments(out)
		return out, nil
	}

	metrics.DiscoveryCacheMisses.Inc()
	sort.Strings(missing)
	var listed []SegmentRef
	var err error
	if forScan {
		listed, err = ListTopicsForScan(ctx, c.inner, missing)
	} else {
		listed, err = ListTopics(ctx, c.inner, missing)
	}
	if err != nil {
		return nil, err
	}
	byTopic := make(map[string][]SegmentRef, len(missing))
	for _, segment := range listed {
		byTopic[segment.Topic] = append(byTopic[segment.Topic], segment)
	}
	c.mu.Lock()
	for _, topic := range missing {
		c.storeTopic(topic, cloneSegments(byTopic[topic]), now.Add(c.ttl), now)
	}
	c.mu.Unlock()
	out = append(out, listed...)
	sortSegments(out)
	return out, nil
}

func (c *cachedLister) expireTopics(now time.Time) {
	for name, entry := range c.topics {
		if !now.Before(entry.expiresAt) {
			c.topicSize -= len(entry.segments)
			delete(c.topics, name)
		}
	}
}

func (c *cachedLister) evictOldestTopic() {
	oldest := ""
	for name, entry := range c.topics {
		if oldest == "" || entry.expiresAt.Before(c.topics[oldest].expiresAt) {
			oldest = name
		}
	}
	if oldest == "" {
		return
	}
	c.topicSize -= len(c.topics[oldest].segments)
	delete(c.topics, oldest)
}

func (c *cachedLister) storeTopic(topic string, segments []SegmentRef, expiresAt, now time.Time) {
	if c.topics == nil {
		c.topics = make(map[string]*topicCacheEntry)
	}
	c.expireTopics(now)
	_, exists := c.topics[topic]
	if old, ok := c.topics[topic]; ok {
		c.topicSize -= len(old.segments)
		delete(c.topics, topic)
	}
	if c.maxEntries > 0 && len(segments) > c.maxEntries {
		return
	}
	if c.maxEntries > 0 && !exists {
		for len(c.topics) >= c.maxEntries {
			c.evictOldestTopic()
		}
	}
	for c.maxEntries > 0 && c.topicSize+len(segments) > c.maxEntries {
		if len(c.topics) == 0 {
			break
		}
		c.evictOldestTopic()
	}
	unverified := slices.ContainsFunc(segments, func(s SegmentRef) bool { return s.Unverified })
	c.topics[topic] = &topicCacheEntry{segments: segments, expiresAt: expiresAt, unverified: unverified}
	c.topicSize += len(segments)
}

func sortSegments(segments []SegmentRef) {
	sort.SliceStable(segments, func(i, j int) bool {
		if segments[i].StorageTopic != segments[j].StorageTopic {
			return segments[i].StorageTopic < segments[j].StorageTopic
		}
		if segments[i].Partition != segments[j].Partition {
			return segments[i].Partition < segments[j].Partition
		}
		return segments[i].BaseOffset < segments[j].BaseOffset
	})
}

func cloneSegments(segments []SegmentRef) []SegmentRef {
	out := make([]SegmentRef, len(segments))
	for i, seg := range segments {
		out[i] = seg
		if seg.MinOffset != nil {
			min := *seg.MinOffset
			out[i].MinOffset = &min
		}
		if seg.MaxOffset != nil {
			max := *seg.MaxOffset
			out[i].MaxOffset = &max
		}
		if seg.MinTimestamp != nil {
			min := *seg.MinTimestamp
			out[i].MinTimestamp = &min
		}
		if seg.MaxTimestamp != nil {
			max := *seg.MaxTimestamp
			out[i].MaxTimestamp = &max
		}
	}
	return out
}

func findNextSegment(segments []SegmentRef, index int) *SegmentRef {
	current := segments[index]
	nextIndex := index + 1
	if nextIndex >= len(segments) {
		return nil
	}
	if segments[nextIndex].Topic != current.Topic || segments[nextIndex].Partition != current.Partition {
		return nil
	}
	return &segments[nextIndex]
}

func int64Ptr(value int64) *int64 {
	return &value
}

func parseSegmentKey(prefix, key string) (segmentKey, string, bool) {
	trimmed := strings.TrimPrefix(key, prefix)
	parts := strings.Split(trimmed, "/")
	if len(parts) < 3 {
		return segmentKey{}, "", false
	}
	topic := parts[0]
	partition, err := strconv.ParseInt(parts[1], 10, 32)
	if err != nil {
		return segmentKey{}, "", false
	}
	filename := parts[2]

	switch {
	case strings.HasPrefix(filename, "segment-") && strings.HasSuffix(filename, ".kfs"):
		base, ok := parseBaseOffset(filename, "segment-", ".kfs")
		if !ok {
			return segmentKey{}, "", false
		}
		return segmentKey{topic: topic, partition: int32(partition), baseOffset: base}, "kfs", true
	case strings.HasPrefix(filename, "segment-") && strings.HasSuffix(filename, ".index"):
		base, ok := parseBaseOffset(filename, "segment-", ".index")
		if !ok {
			return segmentKey{}, "", false
		}
		return segmentKey{topic: topic, partition: int32(partition), baseOffset: base}, "index", true
	default:
		return segmentKey{}, "", false
	}
}

func parseBaseOffset(filename, prefix, suffix string) (int64, bool) {
	value := strings.TrimSuffix(strings.TrimPrefix(filename, prefix), suffix)
	if value == "" {
		return 0, false
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, false
	}
	return parsed, true
}

func normalizePrefix(prefix string) string {
	clean := strings.Trim(prefix, "/")
	if clean == "" {
		return ""
	}
	return clean + "/"
}

func topicName(storageTopic string) string {
	i := strings.LastIndexByte(storageTopic, '@')
	if i <= 0 || i == len(storageTopic)-1 {
		return storageTopic
	}
	for _, c := range storageTopic[i+1:] {
		if c < '0' || c > '9' {
			return storageTopic
		}
	}
	return storageTopic[:i]
}

func (s SegmentRef) CheckpointTopic() string {
	if s.StorageTopic != "" {
		return s.StorageTopic
	}
	return s.Topic
}
