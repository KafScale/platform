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
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	processorconfig "github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/config"
	"github.com/KafScale/platform/v2/pkg/metadata"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const maxVerifiedSegments = 500000

const segmentFooterMagic = "END!"
const metadataSnapshotKey = "/kafscale/metadata/snapshot"

// SegmentRef identifies a completed segment and its index.
type SegmentRef struct {
	Topic        string
	StorageTopic string
	Partition    int32
	BaseOffset   int64
	SegmentKey   string
	IndexKey     string
}

// Lister discovers completed segments for topics/partitions.
type Lister interface {
	ListCompleted(ctx context.Context) ([]SegmentRef, error)
}

// New builds an S3-backed lister.
func New(cfg processorconfig.Config) (Lister, error) {
	mode := strings.ToLower(cfg.Discovery.Mode)
	if mode == "" {
		mode = "auto"
	}

	s3Lister, err := newS3Lister(cfg)
	if err != nil {
		return nil, err
	}

	switch mode {
	case "s3":
		return s3Lister, nil
	case "etcd":
		return newEtcdLister(cfg, s3Lister, true)
	case "auto":
		if len(cfg.Etcd.Endpoints) == 0 {
			return s3Lister, nil
		}
		return newEtcdLister(cfg, s3Lister, false)
	default:
		return nil, fmt.Errorf("unsupported discovery.mode %q", cfg.Discovery.Mode)
	}
}

func newS3Lister(cfg processorconfig.Config) (*s3Lister, error) {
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
	})

	return &s3Lister{
		client:   client,
		bucket:   cfg.S3.Bucket,
		prefix:   normalizePrefix(cfg.S3.Namespace),
		topics:   mappedTopics(cfg.Mappings),
		verified: newVerifiedSegments(maxVerifiedSegments),
	}, nil
}

func mappedTopics(mappings []processorconfig.Mapping) map[string]bool {
	topics := make(map[string]bool, len(mappings))
	for _, mapping := range mappings {
		if mapping.Topic != "" {
			topics[mapping.Topic] = true
		}
	}
	return topics
}

type s3API interface {
	s3.ListObjectsV2APIClient
	GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error)
}

type s3Lister struct {
	client   s3API
	bucket   string
	prefix   string
	topics   map[string]bool
	verified *verifiedSegments
}

type verifiedID struct {
	key      string
	size     int64
	modified int64
}

type verifiedSegments struct {
	mu   sync.Mutex
	max  int
	keys map[verifiedID]struct{}
}

func newVerifiedSegments(max int) *verifiedSegments {
	return &verifiedSegments{max: max, keys: make(map[verifiedID]struct{})}
}

func (v *verifiedSegments) has(id verifiedID) bool {
	if v == nil {
		return false
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	_, ok := v.keys[id]
	return ok
}

func (v *verifiedSegments) add(id verifiedID) {
	if v == nil {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if _, ok := v.keys[id]; !ok && len(v.keys) >= v.max {
		for old := range v.keys {
			delete(v.keys, old)
			break
		}
	}
	v.keys[id] = struct{}{}
}

func (v *verifiedSegments) retain(live map[verifiedID]struct{}) {
	if v == nil {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	for id := range v.keys {
		if _, ok := live[id]; !ok {
			delete(v.keys, id)
		}
	}
}

func (l *s3Lister) listPrefixes() []string {
	if len(l.topics) == 0 {
		return []string{l.prefix}
	}
	names := make([]string, 0, len(l.topics))
	for name := range l.topics {
		names = append(names, name)
	}
	sort.Strings(names)
	prefixes := make([]string, 0, 2*len(names))
	for _, name := range names {
		prefixes = append(prefixes, l.prefix+name+"/", l.prefix+name+"@")
	}
	return prefixes
}

func (l *s3Lister) wantsTopic(name string) bool {
	return len(l.topics) == 0 || l.topics[name]
}

func (l *s3Lister) footerVerified(ctx context.Context, id verifiedID) (bool, error) {
	if l.verified.has(id) {
		return true, nil
	}
	ok, err := l.hasFooterMagic(ctx, id.key)
	if err == nil && ok {
		l.verified.add(id)
	}
	return ok, err
}

func (l *s3Lister) ListCompleted(ctx context.Context) ([]SegmentRef, error) {
	return l.listCompleted(ctx, nil)
}

func (l *s3Lister) listCompleted(ctx context.Context, filter map[string]map[int32]struct{}) ([]SegmentRef, error) {
	entries := make(map[segmentKey]*segmentEntry)
	for _, listPrefix := range l.listPrefixes() {
		paginator := s3.NewListObjectsV2Paginator(l.client, &s3.ListObjectsV2Input{
			Bucket: aws.String(l.bucket),
			Prefix: aws.String(listPrefix),
		})
		for paginator.HasMorePages() {
			page, err := paginator.NextPage(ctx)
			if err != nil {
				return nil, fmt.Errorf("list objects: %w", err)
			}

			for _, obj := range page.Contents {
				key := aws.ToString(obj.Key)
				parsed, kind, ok := parseSegmentKey(l.prefix, key)
				if !ok {
					continue
				}
				name := topicName(parsed.topic)
				if !l.wantsTopic(name) {
					continue
				}
				if filter != nil && !filterAllows(filter, name, parsed.partition) {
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
					entry.kfsModified = aws.ToTime(obj.LastModified).UnixNano()
				} else {
					entry.indexKey = key
				}
			}
		}
	}

	segments := make([]SegmentRef, 0, len(entries))
	live := make(map[verifiedID]struct{}, len(entries))
	for key, entry := range entries {
		if entry.kfsKey == "" || entry.indexKey == "" {
			continue
		}
		id := verifiedID{key: entry.kfsKey, size: entry.kfsSize, modified: entry.kfsModified}
		live[id] = struct{}{}

		ok, err := l.footerVerified(ctx, id)
		if err != nil || !ok {
			continue
		}

		segments = append(segments, newSegmentRef(key, entry))
	}
	l.verified.retain(live)

	sort.Slice(segments, func(i, j int) bool {
		if segments[i].StorageTopic != segments[j].StorageTopic {
			return segments[i].StorageTopic < segments[j].StorageTopic
		}
		if segments[i].Partition != segments[j].Partition {
			return segments[i].Partition < segments[j].Partition
		}
		return segments[i].BaseOffset < segments[j].BaseOffset
	})

	return latestSegments(segments), nil
}

// Without etcd, only the newest generation visible in S3 can be identified.
func latestSegments(segments []SegmentRef) []SegmentRef {
	latest := make(map[string]int64)
	for _, segment := range segments {
		generation := segmentGeneration(segment)
		if generation > latest[segment.Topic] {
			latest[segment.Topic] = generation
		}
	}
	return filterGenerations(segments, latest)
}

func segmentGeneration(segment SegmentRef) int64 {
	_, suffix, found := strings.Cut(strings.TrimPrefix(segment.CheckpointTopic(), segment.Topic), "@")
	if !found {
		return 0
	}
	generation, _ := strconv.ParseInt(suffix, 10, 64)
	return generation
}

func filterGenerations(segments []SegmentRef, current map[string]int64) []SegmentRef {
	out := make([]SegmentRef, 0, len(segments))
	for _, segment := range segments {
		if segmentGeneration(segment) == current[segment.Topic] {
			out = append(out, segment)
		}
	}
	return out
}

func (l *s3Lister) hasFooterMagic(ctx context.Context, key string) (bool, error) {
	resp, err := l.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(l.bucket),
		Key:    aws.String(key),
		Range:  aws.String("bytes=-4"),
	})
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return false, err
	}
	if len(data) < len(segmentFooterMagic) {
		return false, nil
	}
	return bytes.Equal(data[len(data)-len(segmentFooterMagic):], []byte(segmentFooterMagic)), nil
}

type etcdLister struct {
	s3     *s3Lister
	client *clientv3.Client
	strict bool
}

func newEtcdLister(cfg processorconfig.Config, s3Lister *s3Lister, strict bool) (Lister, error) {
	if len(cfg.Etcd.Endpoints) == 0 {
		return nil, fmt.Errorf("etcd.endpoints is required for discovery.mode=etcd")
	}

	client, err := clientv3.New(metadata.EtcdClientConfig(clientv3.Config{
		Endpoints:   cfg.Etcd.Endpoints,
		Username:    cfg.Etcd.Username,
		Password:    cfg.Etcd.Password,
		DialTimeout: 5 * time.Second,
	}))
	if err != nil {
		return nil, err
	}

	return &etcdLister{client: client, s3: s3Lister, strict: strict}, nil
}

func (l *etcdLister) ListCompleted(ctx context.Context) ([]SegmentRef, error) {
	filter, ok, err := l.topicPartitions(ctx)
	if err != nil && l.strict {
		return nil, err
	}
	if !ok && l.strict {
		return nil, fmt.Errorf("metadata snapshot not found in etcd")
	}
	segments, err := l.s3.listCompleted(ctx, filter)
	if err != nil {
		return nil, err
	}
	return l.currentSegments(ctx, segments)
}

func (l *etcdLister) currentSegments(ctx context.Context, segments []SegmentRef) ([]SegmentRef, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	resp, err := l.client.Get(ctx, metadata.TopicGenerationPrefix, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}
	current := make(map[string]int64, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		generation, err := strconv.ParseInt(string(kv.Value), 10, 64)
		if err != nil {
			return nil, err
		}
		current[strings.TrimPrefix(string(kv.Key), metadata.TopicGenerationPrefix)] = generation
	}
	return filterGenerations(segments, current), nil
}

func (l *etcdLister) topicPartitions(ctx context.Context) (map[string]map[int32]struct{}, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	resp, err := l.client.Get(ctx, metadataSnapshotKey)
	if err != nil {
		return nil, false, err
	}
	if len(resp.Kvs) == 0 {
		return nil, false, nil
	}

	var snapshot metadata.ClusterMetadata
	if err := json.Unmarshal(resp.Kvs[0].Value, &snapshot); err != nil {
		return nil, false, err
	}

	return buildTopicPartitionFilter(snapshot), true, nil
}

func buildTopicPartitionFilter(snapshot metadata.ClusterMetadata) map[string]map[int32]struct{} {
	filter := make(map[string]map[int32]struct{})
	for _, topic := range snapshot.Topics {
		if topic.ErrorCode != 0 {
			continue
		}
		if topic.Topic == nil || *topic.Topic == "" {
			continue
		}
		partitions := make(map[int32]struct{}, len(topic.Partitions))
		for _, partition := range topic.Partitions {
			if partition.ErrorCode != 0 {
				continue
			}
			partitions[partition.Partition] = struct{}{}
		}
		if len(partitions) == 0 {
			continue
		}
		filter[*topic.Topic] = partitions
	}
	return filter
}

func filterAllows(filter map[string]map[int32]struct{}, topic string, partition int32) bool {
	partitions, ok := filter[topic]
	if !ok {
		return false
	}
	_, ok = partitions[partition]
	return ok
}

type segmentKey struct {
	topic      string
	partition  int32
	baseOffset int64
}

type segmentEntry struct {
	kfsKey      string
	kfsSize     int64
	kfsModified int64
	indexKey    string
}

func normalizePrefix(namespace string) string {
	trimmed := strings.Trim(namespace, "/")
	if trimmed == "" {
		return ""
	}
	return trimmed + "/"
}

func parseSegmentKey(prefix, key string) (segmentKey, string, bool) {
	if prefix != "" {
		if !strings.HasPrefix(key, prefix) {
			return segmentKey{}, "", false
		}
		key = strings.TrimPrefix(key, prefix)
	}

	parts := strings.Split(key, "/")
	if len(parts) != 3 {
		return segmentKey{}, "", false
	}
	topic := parts[0]
	if topic == "" {
		return segmentKey{}, "", false
	}

	partitionID, err := strconv.ParseInt(parts[1], 10, 32)
	if err != nil {
		return segmentKey{}, "", false
	}

	baseOffset, kind, ok := parseSegmentFile(parts[2])
	if !ok {
		return segmentKey{}, "", false
	}

	return segmentKey{
		topic:      topic,
		partition:  int32(partitionID),
		baseOffset: baseOffset,
	}, kind, true
}

func parseSegmentFile(filename string) (int64, string, bool) {
	if !strings.HasPrefix(filename, "segment-") {
		return 0, "", false
	}

	var baseStr string
	var kind string
	switch {
	case strings.HasSuffix(filename, ".kfs"):
		baseStr = strings.TrimSuffix(strings.TrimPrefix(filename, "segment-"), ".kfs")
		kind = "kfs"
	case strings.HasSuffix(filename, ".index"):
		baseStr = strings.TrimSuffix(strings.TrimPrefix(filename, "segment-"), ".index")
		kind = "index"
	default:
		return 0, "", false
	}

	if baseStr == "" {
		return 0, "", false
	}
	baseOffset, err := strconv.ParseInt(baseStr, 10, 64)
	if err != nil {
		return 0, "", false
	}

	return baseOffset, kind, true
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

func newSegmentRef(key segmentKey, entry *segmentEntry) SegmentRef {
	return SegmentRef{
		Topic:        topicName(key.topic),
		StorageTopic: key.topic,
		Partition:    key.partition,
		BaseOffset:   key.baseOffset,
		SegmentKey:   entry.kfsKey,
		IndexKey:     entry.indexKey,
	}
}
