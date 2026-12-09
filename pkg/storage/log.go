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

package storage

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/KafScale/platform/v2/pkg/cache"
	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

// PartitionLogConfig configures per-partition log behavior.
type PartitionLogConfig struct {
	Buffer            WriteBufferConfig
	Segment           SegmentWriterConfig
	ReadAheadSegments int
	CacheEnabled      bool
	Logger            *slog.Logger
}

// PartitionLogOptions adds lease fencing without changing the published config.
type PartitionLogOptions struct {
	PartitionLogConfig
	TimeIndexIntervalBatches int32
	// CheckOwnership fences handles retained across a lease handoff.
	CheckOwnership func() error
	// CommitOffsets publishes durable offsets while readers wait. It must not call this log.
	CommitOffsets        func(context.Context, *SegmentArtifact) error
	OnReleaseFlushFailed func(error)
	OnFenced             func()
}

// PartitionLog coordinates buffering, segment serialization, S3 uploads, and caching.
type PartitionLog struct {
	namespace    string
	topic        string
	partition    int32
	s3           S3Client
	cache        *cache.SegmentCache
	cfg          PartitionLogOptions
	buffer       *WriteBuffer
	nextOffset   int64
	onFlush      func(context.Context, *SegmentArtifact)
	onS3Op       func(string, time.Duration, error)
	segments     []segmentRange
	indexEntries map[int64][]*IndexEntry
	timeIndexes  map[int64][]TimeIndexEntry
	prefetchMu   sync.Mutex
	appendMu     ctxMutex
	producers    producerStates
	mu           sync.Mutex
	s3sem        *semaphore.Weighted
	flushTimer   *time.Timer
	timerGen     uint64
	flushFails   int
	closed       atomic.Bool

	uploadConflict atomic.Pointer[partitionLogFailure]
}

type ctxMutex chan struct{}

func newCtxMutex() ctxMutex { return make(ctxMutex, 1) }

func (m ctxMutex) Lock() { m <- struct{}{} }

func (m ctxMutex) Unlock() { <-m }

func (m ctxMutex) LockContext(ctx context.Context) error {
	select {
	case m <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Immutable terminal failure shared with readers that retained this handle.
type partitionLogFailure struct{ err error }

type segmentRange struct {
	baseOffset int64
	lastOffset int64
	size       int64
}

// ErrOffsetOutOfRange is returned when the requested offset is outside persisted data.
var ErrOffsetOutOfRange = errors.New("offset out of range")
var ErrObjectStorage = errors.New("object storage request failed")

// ErrLogFenced marks a terminal handle; create and restore a new log to continue.
var ErrLogFenced = errors.New("partition log requires reload")

// ErrAppendOutcomeUnknown means records reached S3 but their offset publication
// could not be confirmed. It must not be treated as a pre-write rejection.
var ErrAppendOutcomeUnknown = errors.New("append outcome is unknown")

// NewPartitionLog constructs a log for a topic partition.
func NewPartitionLog(namespace string, topic string, partition int32, startOffset int64, s3Client S3Client, cache *cache.SegmentCache, cfg PartitionLogConfig, onFlush func(context.Context, *SegmentArtifact), onS3Op func(string, time.Duration, error), sem *semaphore.Weighted) *PartitionLog {
	return NewPartitionLogWithOptions(namespace, topic, partition, startOffset, s3Client, cache, PartitionLogOptions{PartitionLogConfig: cfg}, onFlush, onS3Op, sem)
}

// NewPartitionLogWithOptions constructs a log with lease fencing and offset commits.
func NewPartitionLogWithOptions(namespace string, topic string, partition int32, startOffset int64, s3Client S3Client, cache *cache.SegmentCache, cfg PartitionLogOptions, onFlush func(context.Context, *SegmentArtifact), onS3Op func(string, time.Duration, error), sem *semaphore.Weighted) *PartitionLog {
	if namespace == "" {
		namespace = "default"
	}
	pl := &PartitionLog{
		namespace:    namespace,
		producers:    make(producerStates),
		topic:        topic,
		partition:    partition,
		s3:           s3Client,
		cache:        cache,
		cfg:          cfg,
		buffer:       NewWriteBuffer(cfg.Buffer),
		nextOffset:   startOffset,
		onFlush:      onFlush,
		onS3Op:       onS3Op,
		segments:     make([]segmentRange, 0),
		indexEntries: make(map[int64][]*IndexEntry),
		timeIndexes:  make(map[int64][]TimeIndexEntry),
		s3sem:        sem,
		appendMu:     newCtxMutex(),
	}
	return pl
}

func (l *PartitionLog) logger() *slog.Logger {
	if l.cfg.Logger != nil {
		return l.cfg.Logger
	}
	return slog.Default()
}

// acquireS3 blocks until a semaphore token is available or ctx is cancelled.
// If no semaphore is configured, it returns immediately.
func (l *PartitionLog) acquireS3(ctx context.Context) error {
	if l.s3sem == nil {
		return nil
	}
	return l.s3sem.Acquire(ctx, 1)
}

func (l *PartitionLog) tryAcquireS3() bool {
	if l.s3sem == nil {
		return true
	}
	return l.s3sem.TryAcquire(1)
}

func (l *PartitionLog) releaseS3() {
	if l.s3sem != nil {
		l.s3sem.Release(1)
	}
}

const (
	flushTimerTimeout  = 30 * time.Second
	maxFlushRetryDelay = 30 * time.Second
)

const (
	restoreConcurrency      = 16
	restoreProgressInterval = 5 * time.Second
)

type restoredSegment struct {
	producers   producerStates
	segment     segmentRange
	entries     []*IndexEntry
	timeEntries []TimeIndexEntry
}

// RestoreFromS3 rebuilds segment ranges from objects already stored in S3.
func (l *PartitionLog) RestoreFromS3(ctx context.Context) (lastOffset int64, restoreErr error) {
	l.appendMu.Lock()
	defer l.appendMu.Unlock()
	started := time.Now()
	logger := l.logger().With("topic", l.topic, "partition", l.partition)
	logger.Info("partition restore started")
	var completed atomic.Int64
	total := 0
	defer func() {
		if restoreErr != nil {
			logger.Error("partition restore failed", "segments", total, "processed", completed.Load(), "duration", time.Since(started), "error", restoreErr)
		}
	}()
	if err := l.acquireS3(ctx); err != nil {
		return -1, err
	}
	objects, err := l.s3.ListSegments(ctx, l.segmentPrefix())
	l.releaseS3()
	if err != nil {
		return -1, err
	}
	candidates := make([]S3Object, 0, len(objects))
	for _, obj := range objects {
		if _, ok := parseSegmentBaseOffset(obj.Key); ok && obj.Size >= segmentFooterLen {
			candidates = append(candidates, obj)
		}
	}
	total = len(candidates)
	logger.Info("partition restore listed segments", "segments", total)
	results := make([]*restoredSegment, total)
	group, groupCtx := errgroup.WithContext(ctx)
	workers := min(restoreConcurrency, total)
	for worker := 0; worker < workers; worker++ {
		group.Go(func() error {
			for i := worker; i < total; i += workers {
				if err := groupCtx.Err(); err != nil {
					return err
				}
				result, err := l.restoreSegment(groupCtx, candidates[i])
				if err != nil {
					return fmt.Errorf("restore segment %s: %w", candidates[i].Key, err)
				}
				results[i] = result
				completed.Add(1)
			}
			return nil
		})
	}
	finished := make(chan error, 1)
	go func() { finished <- group.Wait() }()
	ticker := time.NewTicker(restoreProgressInterval)
	defer ticker.Stop()
waiting:
	for {
		select {
		case err := <-finished:
			if err != nil {
				return -1, err
			}
			break waiting
		case <-ticker.C:
			logger.Info("partition restore progress", "segments", total, "processed", completed.Load(), "duration", time.Since(started))
		}
	}
	if err := ctx.Err(); err != nil {
		return -1, err
	}
	segments := make([]segmentRange, 0, total)
	indexByBase := make(map[int64][]*IndexEntry, total)
	timeByBase := make(map[int64][]TimeIndexEntry, total)
	for _, result := range results {
		if result != nil {
			segments = append(segments, result.segment)
			indexByBase[result.segment.baseOffset] = result.entries
			timeByBase[result.segment.baseOffset] = result.timeEntries
		}
	}
	sort.Slice(segments, func(i, j int) bool {
		return segments[i].baseOffset < segments[j].baseOffset
	})
	for i := 1; i < len(segments); i++ {
		if segments[i-1].lastOffset >= segments[i].baseOffset {
			return -1, fmt.Errorf("overlapping segments at offsets %d and %d", segments[i-1].baseOffset, segments[i].baseOffset)
		}
	}
	sort.Slice(results, func(i, j int) bool { return results[i].segment.baseOffset < results[j].segment.baseOffset })
	producers := make(producerStates)
	for _, result := range results {
		for id, state := range result.producers {
			for _, batch := range state.batches {
				producers.add(id, state.epoch, batch)
			}
		}
	}
	last := int64(-1)
	l.producers = producers
	if len(segments) > 0 {
		last = segments[len(segments)-1].lastOffset
		l.mu.Lock()
		l.segments = segments
		l.indexEntries = indexByBase
		l.timeIndexes = timeByBase
		if last >= l.nextOffset {
			l.nextOffset = last + 1
		}
		l.mu.Unlock()
	}
	logger.Info("partition restore completed", "segments", total, "restored", len(segments), "skipped", total-len(segments), "last_offset", last, "duration", time.Since(started))
	return last, nil
}

func (l *PartitionLog) restoreSegment(ctx context.Context, obj S3Object) (*restoredSegment, error) {
	base, _ := parseSegmentBaseOffset(obj.Key)
	rng := &ByteRange{Start: obj.Size - segmentFooterLen, End: obj.Size - 1}
	if err := l.acquireS3(ctx); err != nil {
		return nil, err
	}
	requestCtx, latency := s3RequestTimer(ctx)
	footerBytes, err := l.s3.DownloadSegment(requestCtx, obj.Key, rng)
	l.releaseS3()
	if l.onS3Op != nil {
		l.onS3Op("download_segment_footer", latency(), err)
	}
	if err != nil {
		return nil, err
	}
	lastOffset, err := parseSegmentFooter(footerBytes)
	if err != nil {
		return nil, err
	}
	entries, timeEntries, producers, err := l.restoreSegmentState(ctx, obj, base, lastOffset)
	if err != nil {
		return nil, err
	}
	return &restoredSegment{segment: segmentRange{baseOffset: base, lastOffset: lastOffset, size: obj.Size}, entries: entries, timeEntries: timeEntries, producers: producers}, nil
}

// AppendBatch appends one batch through the atomic record-set path.
func (l *PartitionLog) AppendBatch(ctx context.Context, batch RecordBatch) (*AppendResult, error) {
	return l.AppendBatches(ctx, []RecordBatch{batch}, false)
}

// AppendBatches stages a partition's complete Produce record set as one write.
// A failed build or upload leaves the live buffer and offsets unchanged. An
// immutable segment may still exist after failure; a fenced handle must be
// replaced and restored before further reads or writes.
// forceFlush makes the whole set durable before returning; otherwise the normal
// buffer thresholds apply. Concurrent readers see only previously accepted data.
func (l *PartitionLog) AppendBatches(ctx context.Context, batches []RecordBatch, forceFlush bool) (*AppendResult, error) {
	if len(batches) == 0 {
		return nil, fmt.Errorf("no batches to append")
	}
	result, _, err := l.appendBatches(ctx, batches, forceFlush, false)
	return result, err
}

// DrainAndRelease waits for the active append, then releases ownership before
// another append can start. The caller must block new lease acquisitions first.
func (l *PartitionLog) DrainAndRelease(release func()) {
	l.DrainAndReleaseContext(context.Background(), release)
}

func (l *PartitionLog) DrainAndReleaseContext(ctx context.Context, release func()) {
	if err := l.appendMu.LockContext(ctx); err != nil {
		return
	}
	defer l.appendMu.Unlock()
	if l.bufferedSize() > 0 {
		l.flushBeforeRelease(ctx)
	}
	if ctx.Err() != nil {
		return
	}
	l.mu.Lock()
	l.stopFlushTimerLocked()
	l.mu.Unlock()
	release()
}

var (
	releaseFlushAttempts = 3
	releaseFlushBackoff  = 2 * time.Second
	releaseFlushDeadline = 10 * time.Second
)

func waitContext(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func (l *PartitionLog) flushBeforeRelease(parent context.Context) {
	ctx, cancel := context.WithTimeout(parent, releaseFlushDeadline)
	defer cancel()
	delay := releaseFlushBackoff
	var err error
	for attempt := 1; attempt <= releaseFlushAttempts; attempt++ {
		_, _, err = l.appendLocked(ctx, nil, true, false)
		if err == nil {
			return
		}
		l.logger().Warn("flush before release failed", "topic", l.topic, "partition", l.partition, "attempt", attempt, "error", err)
		if attempt == releaseFlushAttempts || l.CheckOwnership() != nil || !waitContext(ctx, delay) {
			break
		}
		delay *= 2
	}
	if parent.Err() != nil {
		l.logger().Warn("flush before release was cancelled, the partition keeps its lease for the shutdown flush", "topic", l.topic, "partition", l.partition)
		return
	}
	l.logger().Error("buffered records were not flushed before releasing the partition", "topic", l.topic, "partition", l.partition, "error", err)
	if l.cfg.OnReleaseFlushFailed != nil {
		l.cfg.OnReleaseFlushFailed(err)
	}
}

func (l *PartitionLog) bufferedSize() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buffer.Size()
}

func (l *PartitionLog) Close() {
	l.closed.Store(true)
	go func() {
		l.mu.Lock()
		l.stopFlushTimerLocked()
		l.mu.Unlock()
	}()
}

// appendBatches also accepts an empty set for an explicit Flush.
func (l *PartitionLog) appendBatches(ctx context.Context, batches []RecordBatch, forceFlush, idempotent bool) (*AppendResult, bool, error) {
	if err := l.appendMu.LockContext(ctx); err != nil {
		return nil, false, err
	}
	defer l.appendMu.Unlock()
	return l.appendLocked(ctx, batches, forceFlush, idempotent)
}

func (l *PartitionLog) appendLocked(ctx context.Context, batches []RecordBatch, forceFlush, idempotent bool) (*AppendResult, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if err := l.CheckOwnership(); err != nil {
		return nil, false, err
	}
	if l.closed.Load() {
		return nil, false, ErrLogFenced
	}
	l.mu.Lock()
	baseOffset := l.nextOffset
	nextOffset := baseOffset
	staged := l.buffer.clone()
	l.mu.Unlock()
	var producerUpdates producerStates
	if idempotent {
		var duplicate *AppendResult
		var err error
		producerUpdates, duplicate, err = l.stageProducerState(batches, baseOffset)
		if err != nil {
			return nil, false, err
		}
		if duplicate != nil {
			return duplicate, true, nil
		}
	}
	decompressor := kgo.DefaultDecompressor()
	for _, batch := range batches {
		if len(batch.Bytes) < recordBatchHeaderMinSize || batch.LastOffsetDelta < 0 {
			return nil, false, fmt.Errorf("invalid record batch")
		}
		batch.Bytes = append([]byte(nil), batch.Bytes...)
		PatchRecordBatchBaseOffset(&batch, nextOffset)
		nextOffset += int64(batch.LastOffsetDelta) + 1
		verified := normalizeBatchTimestamps(batch, decompressor)
		staged.appendWithVerifiedTimestamps(batch, verified)
	}
	result := &AppendResult{BaseOffset: baseOffset, LastOffset: nextOffset - 1}
	if !forceFlush && !staged.ShouldFlush(time.Now()) {
		l.mu.Lock()
		l.buffer, l.nextOffset = staged, nextOffset
		l.armFlushTimerLocked()
		l.mu.Unlock()
		return result, false, nil
	}
	verifiedTimestamps := !staged.unverifiedTimestamps
	stagedBatches := staged.Drain()
	if len(stagedBatches) == 0 {
		return result, false, nil
	}
	artifact, err := buildSegment(l.cfg.Segment, stagedBatches, time.Now(), l.cfg.TimeIndexIntervalBatches, verifiedTimestamps)
	if err != nil {
		return nil, false, fmt.Errorf("build segment: %w", err)
	}
	if err := l.uploadStaged(ctx, artifact); err != nil {
		failure := fmt.Errorf("%w: %w", ErrObjectStorage, err)
		var uncertain *segmentUploadError
		if !idempotent && errors.As(err, &uncertain) && !errors.Is(err, ErrPreconditionFailed) && !errors.Is(err, ErrConditionalConflict) {
			// The PUT may still complete. A later conditional retry determines
			// whether this offset was occupied; never delete an uncertain claim.
			return nil, false, failure
		}
		// A conflicting claim or a failed sidecar write leaves an immutable
		// segment that a new owner may already be restoring. Cleanup must not
		// delete that segment or index, even after a lease handoff.
		failure = fmt.Errorf("%w: %w", ErrLogFenced, failure)
		l.uploadConflict.Store(&partitionLogFailure{err: failure})
		return nil, false, failure
	}
	if err := l.CheckOwnership(); err != nil {
		return nil, false, fmt.Errorf("%w: %w", ErrAppendOutcomeUnknown, err)
	}
	// A Fetch that sees committed offsets must also see the matching local
	// segment ranges. Hold the read-state lock through offset publication.
	l.mu.Lock()
	if l.cfg.CommitOffsets != nil {
		if err := l.cfg.CommitOffsets(ctx, artifact); err != nil {
			failure := fmt.Errorf("%w: %w: %w", ErrAppendOutcomeUnknown, ErrLogFenced, err)
			l.uploadConflict.Store(&partitionLogFailure{err: failure})
			l.mu.Unlock()
			return nil, false, failure
		}
	}
	l.buffer, l.nextOffset = staged, nextOffset
	l.flushFails = 0
	l.stopFlushTimerLocked()
	for id, state := range producerUpdates {
		l.producers[id] = state
	}
	l.segments = append(l.segments, segmentRange{baseOffset: artifact.BaseOffset, lastOffset: artifact.LastOffset, size: int64(len(artifact.SegmentBytes))})
	l.indexEntries[artifact.BaseOffset] = artifact.RelativeIndex
	l.timeIndexes[artifact.BaseOffset] = artifact.TimeIndex
	lastSegIdx := len(l.segments) - 1
	l.mu.Unlock()
	if l.cache != nil && l.cfg.CacheEnabled {
		l.cache.SetSegment(l.cacheTopicKey(), l.partition, artifact.BaseOffset, artifact.SegmentBytes)
	}
	if l.onFlush != nil {
		l.onFlush(ctx, artifact)
	}
	l.startPrefetch(ctx, lastSegIdx)
	return result, false, nil
}

// BufferedHighWatermark returns the in-memory high-watermark: one past the last
// offset this log has assigned (whether that offset is in a flushed segment or
// still in the write buffer). It is NOT durable. The flushed/durable
// high-watermark is the metadata store's NextOffset, advanced only on flush.
//
// In flush-disabled / acks=0 mode no flush fires for the buffered tail, so the
// durable watermark lags. The fetch handler uses this value, gated on
// flushOnAck=false, to make acknowledged-but-buffered records consumable while
// the process lives. These records are LOST on restart: the buffer is in-memory
// and RestoreFromS3 rebuilds from segments only. This is a read-after-ack
// visibility helper for the non-default config, not a durability guarantee.
func (l *PartitionLog) BufferedHighWatermark() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.nextOffset
}

// EarliestOffset returns the lowest offset available in the log.
func (l *PartitionLog) EarliestOffset() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.segments) == 0 {
		return 0
	}
	return l.segments[0].baseOffset
}

func (l *PartitionLog) flushDelayLocked() time.Duration {
	delay := l.cfg.Buffer.FlushInterval
	for i := 0; i < l.flushFails && delay < maxFlushRetryDelay; i++ {
		delay = min(delay*2, maxFlushRetryDelay)
	}
	return delay
}

func (l *PartitionLog) armFlushTimerLocked() {
	if l.cfg.Buffer.FlushInterval <= 0 || l.flushTimer != nil || l.closed.Load() {
		return
	}
	gen := l.timerGen
	l.flushTimer = time.AfterFunc(l.flushDelayLocked(), func() { l.flushBuffered(gen) })
}

func (l *PartitionLog) stopFlushTimerLocked() {
	if l.flushTimer != nil {
		l.flushTimer.Stop()
		l.flushTimer = nil
	}
	l.timerGen++
}

func (l *PartitionLog) flushBuffered(gen uint64) {
	l.mu.Lock()
	if l.closed.Load() || gen != l.timerGen {
		l.mu.Unlock()
		return
	}
	l.flushTimer = nil
	l.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), flushTimerTimeout)
	defer cancel()
	err := l.Flush(ctx)
	if err == nil {
		return
	}
	l.logger().Warn("scheduled flush failed", "topic", l.topic, "partition", l.partition, "error", err)
	if errors.Is(err, ErrLogFenced) {
		if l.cfg.OnFenced != nil {
			l.cfg.OnFenced()
		}
		return
	}
	if l.CheckOwnership() != nil {
		return
	}
	l.mu.Lock()
	if l.buffer.Size() > 0 {
		l.flushFails++
		l.armFlushTimerLocked()
	}
	l.mu.Unlock()
}

// Flush persists the current buffer through the atomic record-set path.
// A terminal upload failure fences the handle without deleting durable objects.
func (l *PartitionLog) Flush(ctx context.Context) error {
	_, _, err := l.appendBatches(ctx, nil, true, false)
	return err
}

type segmentUploadError struct{ error }

func (e *segmentUploadError) Unwrap() error { return e.error }

// uploadStaged claims the immutable segment before writing its index. A writer
// that loses the segment claim must never modify the winning writer's index.
func (l *PartitionLog) uploadStaged(ctx context.Context, artifact *SegmentArtifact) error {
	for _, upload := range []struct {
		op   string
		key  string
		body []byte
		put  func(context.Context, string, []byte) error
	}{
		{"upload_segment", l.segmentKey(artifact.BaseOffset), artifact.SegmentBytes, l.s3.UploadSegment},
		{"upload_index", l.indexKey(artifact.BaseOffset), artifact.IndexBytes, l.s3.UploadIndex},
	} {
		if err := l.acquireS3(ctx); err != nil {
			if upload.op == "upload_segment" {
				return &segmentUploadError{err}
			}
			return err
		}
		requestCtx, latency := s3RequestTimer(ctx)
		err := upload.put(requestCtx, upload.key, upload.body)
		l.releaseS3()
		if l.onS3Op != nil {
			l.onS3Op(upload.op, latency(), err)
		}
		if err != nil {
			if upload.op == "upload_segment" {
				return &segmentUploadError{err}
			}
			return err
		}
	}
	return nil
}

func (l *PartitionLog) segmentKey(baseOffset int64) string {
	return path.Join(l.namespace, l.topic, fmt.Sprintf("%d", l.partition), fmt.Sprintf("segment-%020d.kfs", baseOffset))
}

func (l *PartitionLog) indexKey(baseOffset int64) string {
	return path.Join(l.namespace, l.topic, fmt.Sprintf("%d", l.partition), fmt.Sprintf("segment-%020d.index", baseOffset))
}

func (l *PartitionLog) segmentPrefix() string {
	return path.Join(l.namespace, l.topic, fmt.Sprintf("%d", l.partition)) + "/"
}

func (l *PartitionLog) cacheTopicKey() string {
	return path.Join(l.namespace, l.topic)
}

func parseSegmentBaseOffset(key string) (int64, bool) {
	name := path.Base(key)
	if !strings.HasPrefix(name, "segment-") || !strings.HasSuffix(name, ".kfs") {
		return 0, false
	}
	raw := strings.TrimSuffix(strings.TrimPrefix(name, "segment-"), ".kfs")
	if raw == "" {
		return 0, false
	}
	base, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, false
	}
	return base, true
}

// AppendResult contains offsets for a flushed batch.
type AppendResult struct {
	BaseOffset int64
	LastOffset int64
}

// Read loads the segment containing the requested offset.
// When the requested offset falls in a gap (e.g. after an orphaned segment was
// skipped during restore), Read snaps forward to the next available segment.
func (l *PartitionLog) Read(ctx context.Context, offset int64, maxBytes int32) ([]byte, error) {
	return l.readWithTimeIndex(ctx, offset, maxBytes, false)
}

func (l *PartitionLog) readWithTimeIndex(ctx context.Context, offset int64, maxBytes int32, useTimeIndex bool) ([]byte, error) {
	if err := l.CheckOwnership(); err != nil {
		return nil, err
	}
	l.mu.Lock()
	var seg segmentRange
	found := false
	var entries []*IndexEntry
	segIdx := sort.Search(len(l.segments), func(i int) bool { return l.segments[i].lastOffset >= offset })
	if segIdx < len(l.segments) {
		seg = l.segments[segIdx]
		found = true
		offset = max(offset, seg.baseOffset)
		entries = l.indexEntries[seg.baseOffset]
		if useTimeIndex && len(l.timeIndexes[seg.baseOffset]) > 0 {
			entries = timeIndexReadEntries(l.timeIndexes[seg.baseOffset], offset)
		}
	}

	if !found {
		// Staged flushes leave accepted data in the live buffer until commit.
		body := l.buffer.RecordsFrom(offset, maxBytes)
		l.mu.Unlock()
		if len(body) > 0 {
			return body, nil
		}
		return nil, ErrOffsetOutOfRange
	}
	l.mu.Unlock()
	rangeMaxBytes := maxBytes
	if useTimeIndex {
		rangeMaxBytes = 1
	}

	var data []byte
	ok := false
	if l.cache != nil && l.cfg.CacheEnabled {
		data, ok = l.cache.GetSegment(l.cacheTopicKey(), l.partition, seg.baseOffset)
	}
	rangeReadUsed := false
	if !ok {
		if err := l.acquireS3(ctx); err != nil {
			return nil, err
		}
		if rangeRead, rng := l.segmentRangeForOffset(seg, entries, offset, rangeMaxBytes); rangeRead {
			requestCtx, latency := s3RequestTimer(ctx)
			bytes, err := l.s3.DownloadSegment(requestCtx, l.segmentKey(seg.baseOffset), rng)
			l.releaseS3()
			if l.onS3Op != nil {
				l.onS3Op("download_segment_range", latency(), err)
			}
			if err != nil {
				return nil, err
			}
			data = bytes
			rangeReadUsed = true
		} else {
			requestCtx, latency := s3RequestTimer(ctx)
			bytes, err := l.s3.DownloadSegment(requestCtx, l.segmentKey(seg.baseOffset), nil)
			l.releaseS3()
			if l.onS3Op != nil {
				l.onS3Op("download_segment", latency(), err)
			}
			if err != nil {
				return nil, err
			}
			data = bytes
			if l.cache != nil && l.cfg.CacheEnabled {
				l.cache.SetSegment(l.cacheTopicKey(), l.partition, seg.baseOffset, data)
			}
		}
	}
	l.startPrefetch(ctx, segIdx+1)

	if ok {
		body, err := l.sliceCachedSegmentWithRange(seg, entries, offset, maxBytes, rangeMaxBytes, data)
		if err != nil {
			return nil, err
		}
		return body, nil
	}
	if rangeReadUsed {
		return limitRecordBatchesFromOffset(data, offset, maxBytes), nil
	}
	body, err := l.sliceCachedSegmentWithRange(seg, entries, offset, maxBytes, rangeMaxBytes, data)
	if err != nil {
		return nil, err
	}
	return body, nil
}

func (l *PartitionLog) startPrefetch(ctx context.Context, nextIndex int) {
	if l.cfg.ReadAheadSegments <= 0 || nextIndex < 0 || l.cache == nil || !l.cfg.CacheEnabled {
		return
	}
	l.prefetchMu.Lock()
	defer l.prefetchMu.Unlock()

	l.mu.Lock()
	segsLen := len(l.segments)
	// Collect the segments we need to prefetch while holding the lock.
	var toFetch []segmentRange
	for i := 0; i < l.cfg.ReadAheadSegments; i++ {
		idx := nextIndex + i
		if idx >= segsLen {
			break
		}
		seg := l.segments[idx]
		if _, ok := l.cache.GetSegment(l.cacheTopicKey(), l.partition, seg.baseOffset); ok {
			continue
		}
		toFetch = append(toFetch, seg)
	}
	l.mu.Unlock()

	for _, seg := range toFetch {
		go func(seg segmentRange) {
			if !l.tryAcquireS3() {
				return // semaphore full, skip prefetch
			}
			defer l.releaseS3()
			data, err := l.s3.DownloadSegment(ctx, l.segmentKey(seg.baseOffset), nil)
			if err != nil {
				return
			}
			l.cache.SetSegment(l.cacheTopicKey(), l.partition, seg.baseOffset, data)
		}(seg)
	}
}

func (l *PartitionLog) sliceCachedSegmentWithRange(seg segmentRange, entries []*IndexEntry, offset int64, maxBytes, rangeMaxBytes int32, data []byte) ([]byte, error) {
	if len(entries) == 0 {
		return append([]byte(nil), limitRecordBatchesFromOffset(segmentBody(data), offset, maxBytes)...), nil
	}
	start, end := l.computeSegmentRange(seg, entries, offset, rangeMaxBytes)
	if start < 0 || end < start {
		return nil, ErrOffsetOutOfRange
	}
	if end >= int64(len(data)) {
		end = int64(len(data)) - 1
	}
	return append([]byte(nil), limitRecordBatchesFromOffset(data[start:end+1], offset, maxBytes)...), nil
}

func sliceFullSegmentData(data []byte, maxBytes int32) []byte {
	return append([]byte(nil), limitRecordBatches(segmentBody(data), maxBytes)...)
}

func segmentBody(data []byte) []byte {
	const headerLen = 32
	start := headerLen
	if start > len(data) {
		start = len(data)
	}
	end := len(data)
	if len(data) > segmentFooterLen {
		end = len(data) - segmentFooterLen
	}
	if end < start {
		end = len(data)
	}
	return data[start:end]
}

func (l *PartitionLog) segmentRangeForOffset(seg segmentRange, entries []*IndexEntry, offset int64, maxBytes int32) (bool, *ByteRange) {
	if seg.size <= 0 || len(entries) == 0 {
		return false, nil
	}
	start, end := l.computeSegmentRange(seg, entries, offset, maxBytes)
	if start < 0 || end < start {
		return false, nil
	}
	return true, &ByteRange{Start: start, End: end}
}

func (l *PartitionLog) computeSegmentRange(seg segmentRange, entries []*IndexEntry, offset int64, maxBytes int32) (int64, int64) {
	if seg.size <= segmentFooterLen {
		return -1, -1
	}
	entry := findIndexEntry(entries, offset)
	start := int64(entry.Position)
	endLimit := seg.size - segmentFooterLen
	if endLimit <= start {
		return -1, -1
	}
	end := endLimit - 1
	// Index entries are batch boundaries. Round the download up to one before
	// the next boundary, then apply the byte budget to complete batches.
	for _, next := range entries {
		position := int64(next.Position)
		if position > start && (maxBytes <= 0 || position-start >= int64(maxBytes)) {
			end = min(end, position-1)
			break
		}
	}
	return start, end
}

func findIndexEntry(entries []*IndexEntry, offset int64) *IndexEntry {
	if len(entries) == 0 {
		return &IndexEntry{Offset: 0, Position: 0}
	}
	lo := 0
	hi := len(entries) - 1
	if offset <= entries[0].Offset {
		return entries[0]
	}
	if offset >= entries[hi].Offset {
		return entries[hi]
	}
	for lo <= hi {
		mid := (lo + hi) / 2
		if entries[mid].Offset == offset {
			return entries[mid]
		}
		if entries[mid].Offset < offset {
			if mid+1 <= hi && entries[mid+1].Offset > offset {
				return entries[mid]
			}
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	return entries[0]
}

// limitRecordBatches preserves the first batch even when it exceeds the budget.
// Later batches must fit whole; a partial batch is never sent to a consumer.
func limitRecordBatches(data []byte, maxBytes int32) []byte {
	return limitRecordBatchesFromOffset(data, 0, maxBytes)
}

func limitRecordBatchesFromOffset(data []byte, offset int64, maxBytes int32) []byte {
	start, end := 0, 0
	for len(data)-end >= batchFrameHeaderLen {
		size := int64(binary.BigEndian.Uint32(data[end+8:end+12])) + batchFrameHeaderLen
		if size < recordBatchHeaderLen || size > int64(len(data)-end) {
			break
		}
		next := end + int(size)
		base := int64(binary.BigEndian.Uint64(data[end : end+8]))
		delta := int64(int32(binary.BigEndian.Uint32(data[end+23 : end+27])))
		if end == start && base+delta < offset {
			start, end = next, next
			continue
		}
		if end > start && (maxBytes <= 0 || next-start > int(maxBytes)) {
			break
		}
		end = next
	}
	return data[start:end]
}

// CheckOwnership rejects handles fenced by lease loss or a terminal upload failure.
func (l *PartitionLog) CheckOwnership() error {
	if l.cfg.CheckOwnership != nil {
		if err := l.cfg.CheckOwnership(); err != nil {
			return err
		}
	}
	if failure := l.uploadConflict.Load(); failure != nil {
		return failure.err
	}
	return nil
}
