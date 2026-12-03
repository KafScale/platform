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
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type toggleUploadS3 struct {
	*MemoryS3Client
	fail      atomic.Bool
	conflict  atomic.Bool
	failFirst atomic.Int32
	attempts  atomic.Int32
}

func (s *toggleUploadS3) UploadSegment(ctx context.Context, key string, body []byte) error {
	s.attempts.Add(1)
	if s.failFirst.Add(-1) >= 0 {
		return errors.New("simulated S3 upload failure")
	}
	if s.conflict.Load() {
		return ErrPreconditionFailed
	}
	if s.fail.Load() {
		return errors.New("simulated S3 upload failure")
	}
	return s.MemoryS3Client.UploadSegment(ctx, key, body)
}

func flushTimerLog(t *testing.T, s3 S3Client, interval time.Duration, onFlush func(context.Context, *SegmentArtifact), check func() error) *PartitionLog {
	t.Helper()
	return flushTimerLogWithOptions(t, s3, interval, onFlush, check, nil)
}

func flushTimerLogWithOptions(t *testing.T, s3 S3Client, interval time.Duration, onFlush func(context.Context, *SegmentArtifact), check func() error, onFenced func()) *PartitionLog {
	t.Helper()
	log := NewPartitionLogWithOptions("default", "orders", 0, 0, s3, nil, PartitionLogOptions{
		PartitionLogConfig: PartitionLogConfig{
			Buffer:  WriteBufferConfig{MaxBytes: 1 << 20, FlushInterval: interval},
			Segment: SegmentWriterConfig{IndexIntervalMessages: 1},
		},
		CheckOwnership: check,
		OnFenced:       onFenced,
	}, onFlush, nil, nil)
	t.Cleanup(log.Close)
	return log
}

func appendUnflushed(t *testing.T, log *PartitionLog, count int) {
	t.Helper()
	for i := 0; i < count; i++ {
		batch, err := NewRecordBatchFromBytes(makeBatchBytes(0, 0, 1, byte(i)))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := log.AppendBatches(context.Background(), []RecordBatch{batch}, false); err != nil {
			t.Fatal(err)
		}
	}
}

func timerArmed(log *PartitionLog) bool {
	log.mu.Lock()
	defer log.mu.Unlock()
	return log.flushTimer != nil
}

func TestPartitionLogFlushesBufferedRecordsOnInterval(t *testing.T) {
	s3 := NewMemoryS3Client()
	flushed := make(chan *SegmentArtifact, 4)
	log := flushTimerLog(t, s3, 10*time.Millisecond, func(_ context.Context, artifact *SegmentArtifact) { flushed <- artifact }, nil)
	appendUnflushed(t, log, 3)
	select {
	case artifact := <-flushed:
		if artifact.BaseOffset != 0 || artifact.LastOffset != 2 {
			t.Fatalf("unexpected flushed range %d to %d", artifact.BaseOffset, artifact.LastOffset)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("buffered records were not flushed on the interval")
	}
	objects, err := s3.ListSegments(context.Background(), log.segmentPrefix())
	if err != nil {
		t.Fatal(err)
	}
	segments := 0
	for _, object := range objects {
		if _, ok := parseSegmentBaseOffset(object.Key); ok {
			segments++
		}
	}
	if segments != 1 {
		t.Fatalf("expected one flushed segment, got %d", segments)
	}
	if log.buffer.Size() != 0 {
		t.Fatal("buffer was not drained")
	}
}

func TestPartitionLogDoesNotArmFlushTimerWithoutInterval(t *testing.T) {
	log := flushTimerLog(t, NewMemoryS3Client(), 0, nil, nil)
	appendUnflushed(t, log, 1)
	if timerArmed(log) {
		t.Fatal("timer armed without a flush interval")
	}
}

func TestPartitionLogArmsOneFlushTimerForManyAppends(t *testing.T) {
	log := flushTimerLog(t, NewMemoryS3Client(), time.Hour, nil, nil)
	appendUnflushed(t, log, 1)
	log.mu.Lock()
	first := log.flushTimer
	log.mu.Unlock()
	appendUnflushed(t, log, 2)
	log.mu.Lock()
	second := log.flushTimer
	log.mu.Unlock()
	if first == nil || first != second {
		t.Fatal("expected a single armed timer")
	}
}

func TestPartitionLogForcedFlushDoesNotArmFlushTimer(t *testing.T) {
	log := flushTimerLog(t, NewMemoryS3Client(), time.Hour, nil, nil)
	batch, err := NewRecordBatchFromBytes(makeBatchBytes(0, 0, 1, 1))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := log.AppendBatches(context.Background(), []RecordBatch{batch}, true); err != nil {
		t.Fatal(err)
	}
	if timerArmed(log) {
		t.Fatal("timer armed after a forced flush")
	}
}

func TestPartitionLogFlushTimerRetriesAfterUploadFailure(t *testing.T) {
	s3 := &toggleUploadS3{MemoryS3Client: NewMemoryS3Client()}
	log := flushTimerLog(t, s3, time.Hour, nil, nil)
	appendUnflushed(t, log, 2)
	s3.fail.Store(true)
	log.flushBuffered(timerGeneration(log))
	if !timerArmed(log) {
		t.Fatal("timer not re-armed after a failed flush")
	}
	if log.buffer.Size() == 0 {
		t.Fatal("failed flush lost buffered records")
	}
	s3.fail.Store(false)
	log.flushBuffered(timerGeneration(log))
	if timerArmed(log) {
		t.Fatal("timer armed after a successful flush")
	}
	if log.buffer.Size() != 0 {
		t.Fatal("successful flush left records buffered")
	}
}

func TestPartitionLogFlushTimerStopsWhenOwnershipIsLost(t *testing.T) {
	var lost atomic.Bool
	check := func() error {
		if lost.Load() {
			return errors.New("not the owner")
		}
		return nil
	}
	log := flushTimerLog(t, NewMemoryS3Client(), time.Hour, nil, check)
	appendUnflushed(t, log, 1)
	lost.Store(true)
	log.flushBuffered(timerGeneration(log))
	if timerArmed(log) {
		t.Fatal("timer re-armed after ownership was lost")
	}
}

func TestPartitionLogFlushTimerSkipsRetryWhenBufferIsEmpty(t *testing.T) {
	var calls atomic.Int32
	check := func() error {
		if calls.Add(1) == 1 {
			return errors.New("transient ownership error")
		}
		return nil
	}
	log := flushTimerLog(t, NewMemoryS3Client(), time.Hour, nil, check)
	log.flushBuffered(timerGeneration(log))
	if timerArmed(log) {
		t.Fatal("timer armed with nothing buffered")
	}
}

func TestPartitionLogFlushTimerOnEmptyBufferIsNoop(t *testing.T) {
	log := flushTimerLog(t, NewMemoryS3Client(), time.Hour, nil, nil)
	log.flushBuffered(timerGeneration(log))
	if timerArmed(log) {
		t.Fatal("timer armed with nothing buffered")
	}
}

func waitTimerStopped(t *testing.T, log *PartitionLog) {
	t.Helper()
	deadline := time.After(10 * time.Second)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for timerArmed(log) {
		select {
		case <-deadline:
			t.Fatal("timer still armed after Close")
		case <-tick.C:
		}
	}
}

func fastReleaseRetries(t *testing.T) {
	t.Helper()
	original := releaseFlushBackoff
	releaseFlushBackoff = time.Millisecond
	t.Cleanup(func() { releaseFlushBackoff = original })
}

func timerGeneration(log *PartitionLog) uint64 {
	log.mu.Lock()
	defer log.mu.Unlock()
	return log.timerGen
}

func TestPartitionLogScheduledFlushNotifiesWhenFenced(t *testing.T) {
	s3 := &toggleUploadS3{MemoryS3Client: NewMemoryS3Client()}
	var fenced atomic.Int32
	log := flushTimerLogWithOptions(t, s3, time.Hour, nil, nil, func() { fenced.Add(1) })
	appendUnflushed(t, log, 1)
	s3.conflict.Store(true)
	log.flushBuffered(timerGeneration(log))
	if fenced.Load() != 1 {
		t.Fatalf("expected one OnFenced call, got %d", fenced.Load())
	}
	if timerArmed(log) {
		t.Fatal("timer re-armed on a fenced handle")
	}
	if err := log.CheckOwnership(); !errors.Is(err, ErrLogFenced) {
		t.Fatalf("expected a fenced handle, got %v", err)
	}
}

func TestPartitionLogScheduledFlushFencedWithoutCallback(t *testing.T) {
	s3 := &toggleUploadS3{MemoryS3Client: NewMemoryS3Client()}
	log := flushTimerLog(t, s3, time.Hour, nil, nil)
	appendUnflushed(t, log, 1)
	s3.conflict.Store(true)
	log.flushBuffered(timerGeneration(log))
	if timerArmed(log) {
		t.Fatal("timer re-armed on a fenced handle")
	}
}

func TestPartitionLogCloseStopsTimerAndDisablesFlush(t *testing.T) {
	s3 := NewMemoryS3Client()
	log := flushTimerLog(t, s3, time.Hour, nil, nil)
	appendUnflushed(t, log, 1)
	gen := timerGeneration(log)
	log.Close()
	waitTimerStopped(t, log)
	log.flushBuffered(gen)
	if log.buffer.Size() == 0 {
		t.Fatal("closed log flushed its buffer")
	}
	if timerArmed(log) {
		t.Fatal("closed log armed a timer")
	}
}

func TestPartitionLogStaleTimerDoesNotFlush(t *testing.T) {
	log := flushTimerLog(t, NewMemoryS3Client(), time.Hour, nil, nil)
	appendUnflushed(t, log, 1)
	stale := timerGeneration(log)
	log.mu.Lock()
	log.stopFlushTimerLocked()
	log.mu.Unlock()
	log.flushBuffered(stale)
	if log.buffer.Size() == 0 {
		t.Fatal("stale timer flushed the buffer")
	}
}

func TestPartitionLogForcedFlushCancelsPendingTimer(t *testing.T) {
	log := flushTimerLog(t, NewMemoryS3Client(), time.Hour, nil, nil)
	appendUnflushed(t, log, 1)
	armedGen := timerGeneration(log)
	if err := log.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if timerArmed(log) {
		t.Fatal("pending timer survived a flush that emptied the buffer")
	}
	if timerGeneration(log) == armedGen {
		t.Fatal("timer generation did not change")
	}
	appendUnflushed(t, log, 1)
	log.flushBuffered(armedGen)
	if log.buffer.Size() == 0 {
		t.Fatal("old timer flushed newer records")
	}
}

func TestPartitionLogFlushRetryBacksOff(t *testing.T) {
	log := flushTimerLog(t, NewMemoryS3Client(), 500*time.Millisecond, nil, nil)
	want := []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second}
	for fails, expected := range want {
		log.mu.Lock()
		log.flushFails = fails
		got := log.flushDelayLocked()
		log.mu.Unlock()
		if got != expected {
			t.Fatalf("after %d failures expected %v, got %v", fails, expected, got)
		}
	}
	long := flushTimerLog(t, NewMemoryS3Client(), time.Minute, nil, nil)
	long.mu.Lock()
	long.flushFails = 3
	got := long.flushDelayLocked()
	long.mu.Unlock()
	if got != time.Minute {
		t.Fatalf("interval above the cap was changed to %v", got)
	}
}

func TestPartitionLogFlushFailuresGrowAndReset(t *testing.T) {
	s3 := &toggleUploadS3{MemoryS3Client: NewMemoryS3Client()}
	log := flushTimerLog(t, s3, time.Hour, nil, nil)
	appendUnflushed(t, log, 1)
	s3.fail.Store(true)
	log.flushBuffered(timerGeneration(log))
	log.flushBuffered(timerGeneration(log))
	log.mu.Lock()
	fails := log.flushFails
	log.mu.Unlock()
	if fails != 2 {
		t.Fatalf("expected 2 failures, got %d", fails)
	}
	s3.fail.Store(false)
	log.flushBuffered(timerGeneration(log))
	log.mu.Lock()
	fails = log.flushFails
	log.mu.Unlock()
	if fails != 0 {
		t.Fatalf("failure count not reset, got %d", fails)
	}
}

func TestDrainAndReleaseFlushesBufferedTailBeforeRelease(t *testing.T) {
	s3 := NewMemoryS3Client()
	log := flushTimerLog(t, s3, time.Hour, nil, nil)
	appendUnflushed(t, log, 3)
	var segmentsAtRelease int
	released := 0
	log.DrainAndRelease(func() {
		released++
		objects, err := s3.ListSegments(context.Background(), log.segmentPrefix())
		if err != nil {
			t.Fatal(err)
		}
		for _, object := range objects {
			if _, ok := parseSegmentBaseOffset(object.Key); ok {
				segmentsAtRelease++
			}
		}
	})
	if released != 1 || segmentsAtRelease != 1 {
		t.Fatalf("released %d times with %d segments", released, segmentsAtRelease)
	}
	if log.buffer.Size() != 0 || timerArmed(log) {
		t.Fatal("buffer or timer left after release")
	}
}

func TestDrainAndReleaseRetriesThenReleasesAndReportsFailure(t *testing.T) {
	fastReleaseRetries(t)
	s3 := &toggleUploadS3{MemoryS3Client: NewMemoryS3Client()}
	log := flushTimerLog(t, s3, time.Hour, nil, nil)
	var reported []error
	log.cfg.OnReleaseFlushFailed = func(err error) { reported = append(reported, err) }
	appendUnflushed(t, log, 1)
	s3.fail.Store(true)
	s3.attempts.Store(0)
	released := 0
	log.DrainAndRelease(func() { released++ })
	if released != 1 {
		t.Fatalf("release ran %d times", released)
	}
	if s3.attempts.Load() != int32(releaseFlushAttempts) {
		t.Fatalf("expected %d flush attempts, got %d", releaseFlushAttempts, s3.attempts.Load())
	}
	if len(reported) != 1 || reported[0] == nil {
		t.Fatalf("expected one failure report, got %v", reported)
	}
}

func TestDrainAndReleaseWithoutFailureCallback(t *testing.T) {
	fastReleaseRetries(t)
	s3 := &toggleUploadS3{MemoryS3Client: NewMemoryS3Client()}
	log := flushTimerLog(t, s3, time.Hour, nil, nil)
	appendUnflushed(t, log, 1)
	s3.fail.Store(true)
	released := 0
	log.DrainAndRelease(func() { released++ })
	if released != 1 {
		t.Fatalf("release ran %d times", released)
	}
}

func TestDrainAndReleaseSucceedsWhenALaterAttemptWorks(t *testing.T) {
	fastReleaseRetries(t)
	s3 := &toggleUploadS3{MemoryS3Client: NewMemoryS3Client()}
	log := flushTimerLog(t, s3, time.Hour, nil, nil)
	failures := 0
	log.cfg.OnReleaseFlushFailed = func(error) { failures++ }
	appendUnflushed(t, log, 2)
	s3.failFirst.Store(2)
	s3.attempts.Store(0)
	released := 0
	log.DrainAndRelease(func() { released++ })
	if released != 1 || failures != 0 {
		t.Fatalf("released %d times with %d reported failures", released, failures)
	}
	if s3.attempts.Load() != 3 || log.buffer.Size() != 0 {
		t.Fatalf("attempts %d, buffered %d", s3.attempts.Load(), log.buffer.Size())
	}
}

func TestDrainAndReleaseStopsRetryingOnceOwnershipIsLost(t *testing.T) {
	fastReleaseRetries(t)
	s3 := &toggleUploadS3{MemoryS3Client: NewMemoryS3Client()}
	var calls atomic.Int32
	check := func() error {
		if calls.Add(1) > 1 {
			return errors.New("not the owner")
		}
		return nil
	}
	log := flushTimerLog(t, s3, time.Hour, nil, check)
	reported := 0
	log.cfg.OnReleaseFlushFailed = func(error) { reported++ }
	appendUnflushed(t, log, 1)
	s3.fail.Store(true)
	calls.Store(0)
	s3.attempts.Store(0)
	log.DrainAndRelease(func() {})
	if s3.attempts.Load() != 1 || reported != 1 {
		t.Fatalf("attempts %d, reports %d", s3.attempts.Load(), reported)
	}
}

func TestCloseDoesNotWaitForTheLogLock(t *testing.T) {
	log := flushTimerLog(t, NewMemoryS3Client(), time.Hour, nil, nil)
	appendUnflushed(t, log, 1)
	log.mu.Lock()
	returned := make(chan struct{})
	go func() {
		log.Close()
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(10 * time.Second):
		log.mu.Unlock()
		t.Fatal("Close waited for the log lock")
	}
	log.mu.Unlock()
	waitTimerStopped(t, log)
}

func TestDrainAndReleaseWithEmptyBufferJustReleases(t *testing.T) {
	log := flushTimerLog(t, NewMemoryS3Client(), time.Hour, nil, nil)
	released := 0
	log.DrainAndRelease(func() { released++ })
	if released != 1 {
		t.Fatalf("release ran %d times", released)
	}
}

func TestPartitionLogConcurrentAppendsAndTimerFlushes(t *testing.T) {
	s3 := NewMemoryS3Client()
	var flushedRecords atomic.Int64
	log := flushTimerLog(t, s3, time.Millisecond, func(_ context.Context, artifact *SegmentArtifact) {
		flushedRecords.Add(artifact.LastOffset - artifact.BaseOffset + 1)
	}, nil)
	const writers, perWriter = 4, 50
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			appendUnflushed(t, log, perWriter)
		}()
	}
	wg.Wait()
	deadline := time.After(10 * time.Second)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for flushedRecords.Load() != writers*perWriter {
		select {
		case <-deadline:
			t.Fatalf("flushed %d of %d records", flushedRecords.Load(), writers*perWriter)
		case <-tick.C:
		}
	}
	if log.BufferedHighWatermark() != writers*perWriter {
		t.Fatalf("unexpected high watermark %d", log.BufferedHighWatermark())
	}
}

type hangingUploadS3 struct {
	*MemoryS3Client
	attempts atomic.Int32
	onUpload func()
}

func (s *hangingUploadS3) UploadSegment(ctx context.Context, key string, body []byte) error {
	s.attempts.Add(1)
	if s.onUpload != nil {
		s.onUpload()
	}
	<-ctx.Done()
	return ctx.Err()
}

func releaseRetrySettings(t *testing.T, attempts int, backoff, deadline time.Duration) {
	t.Helper()
	originalAttempts, originalBackoff, originalDeadline := releaseFlushAttempts, releaseFlushBackoff, releaseFlushDeadline
	releaseFlushAttempts, releaseFlushBackoff, releaseFlushDeadline = attempts, backoff, deadline
	t.Cleanup(func() {
		releaseFlushAttempts, releaseFlushBackoff, releaseFlushDeadline = originalAttempts, originalBackoff, originalDeadline
	})
}

func TestFlushGivesUpWhileWaitingForThePartitionLock(t *testing.T) {
	log := flushTimerLog(t, NewMemoryS3Client(), time.Hour, nil, nil)
	log.appendMu.Lock()
	defer log.appendMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- log.Flush(ctx) }()
	select {
	case err := <-result:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Flush kept waiting for the lock after its deadline")
	}
}

func TestAppendGivesUpWhileWaitingForThePartitionLock(t *testing.T) {
	log := flushTimerLog(t, NewMemoryS3Client(), time.Hour, nil, nil)
	log.appendMu.Lock()
	defer log.appendMu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	batch, err := NewRecordBatchFromBytes(makeBatchBytes(0, 0, 1, 1))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := log.AppendBatches(ctx, []RecordBatch{batch}, false); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}

func TestDrainAndReleaseStopsAtItsOverallDeadline(t *testing.T) {
	releaseRetrySettings(t, 50, time.Millisecond, 30*time.Millisecond)
	s3 := &hangingUploadS3{MemoryS3Client: NewMemoryS3Client()}
	log := flushTimerLog(t, s3, time.Hour, nil, nil)
	reported := 0
	log.cfg.OnReleaseFlushFailed = func(error) { reported++ }
	appendUnflushed(t, log, 1)
	released := 0
	log.DrainAndRelease(func() { released++ })
	if released != 1 || reported != 1 {
		t.Fatalf("released %d times, reported %d", released, reported)
	}
	if s3.attempts.Load() != 1 {
		t.Fatalf("expected the deadline to end the first attempt, got %d attempts", s3.attempts.Load())
	}
}

func TestDrainAndReleaseBackoffStopsAtTheDeadline(t *testing.T) {
	releaseRetrySettings(t, 50, time.Hour, 30*time.Millisecond)
	s3 := &toggleUploadS3{MemoryS3Client: NewMemoryS3Client()}
	log := flushTimerLog(t, s3, time.Hour, nil, nil)
	appendUnflushed(t, log, 1)
	s3.fail.Store(true)
	s3.attempts.Store(0)
	released := make(chan struct{})
	go log.DrainAndRelease(func() { close(released) })
	select {
	case <-released:
	case <-time.After(10 * time.Second):
		t.Fatal("the backoff wait ignored the overall deadline")
	}
	if s3.attempts.Load() != 1 {
		t.Fatalf("got %d attempts", s3.attempts.Load())
	}
}

func TestDrainAndReleaseStopsWhenCancelled(t *testing.T) {
	releaseRetrySettings(t, 3, time.Millisecond, time.Minute)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s3 := &hangingUploadS3{MemoryS3Client: NewMemoryS3Client(), onUpload: cancel}
	log := flushTimerLog(t, s3, time.Hour, nil, nil)
	reported := 0
	log.cfg.OnReleaseFlushFailed = func(error) { reported++ }
	appendUnflushed(t, log, 1)
	released := 0
	log.DrainAndReleaseContext(ctx, func() { released++ })
	if released != 0 || reported != 0 || s3.attempts.Load() != 1 {
		t.Fatalf("released %d times, reported %d, attempts %d", released, reported, s3.attempts.Load())
	}
	if log.bufferedSize() == 0 {
		t.Fatal("a cancelled handover dropped the buffered records")
	}
}

func TestDrainAndReleaseWithACancelledContextKeepsTheLeaseAndTheBuffer(t *testing.T) {
	s3 := &toggleUploadS3{MemoryS3Client: NewMemoryS3Client()}
	log := flushTimerLog(t, s3, time.Hour, nil, nil)
	appendUnflushed(t, log, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s3.attempts.Store(0)
	released := 0
	log.DrainAndReleaseContext(ctx, func() { released++ })
	if released != 0 || s3.attempts.Load() != 0 || log.bufferedSize() == 0 {
		t.Fatalf("released %d times, attempts %d, buffered %d", released, s3.attempts.Load(), log.bufferedSize())
	}
	if err := log.Flush(context.Background()); err != nil {
		t.Fatalf("flush after the cancelled handover: %v", err)
	}
	if log.bufferedSize() != 0 || s3.attempts.Load() != 1 {
		t.Fatalf("buffered %d, attempts %d", log.bufferedSize(), s3.attempts.Load())
	}
}

func TestDrainAndReleaseCancelledWhileWaitingForTheLockDoesNotRelease(t *testing.T) {
	log := flushTimerLog(t, NewMemoryS3Client(), time.Hour, nil, nil)
	log.appendMu.Lock()
	defer log.appendMu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	released := 0
	log.DrainAndReleaseContext(ctx, func() { released++ })
	if released != 0 {
		t.Fatalf("release ran %d times", released)
	}
}

func TestClosedLogRejectsAppendsAndFlushes(t *testing.T) {
	log := flushTimerLog(t, NewMemoryS3Client(), time.Hour, nil, nil)
	log.Close()
	batch, err := NewRecordBatchFromBytes(makeBatchBytes(0, 0, 1, 1))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := log.AppendBatches(context.Background(), []RecordBatch{batch}, false); !errors.Is(err, ErrLogFenced) {
		t.Fatalf("append on a closed log: %v", err)
	}
	if err := log.Flush(context.Background()); !errors.Is(err, ErrLogFenced) {
		t.Fatalf("flush on a closed log: %v", err)
	}
	if log.buffer.Size() != 0 {
		t.Fatal("a closed log buffered a record")
	}
}

var (
	_ func(*PartitionLog, func())                  = (*PartitionLog).DrainAndRelease
	_ func(*PartitionLog, context.Context, func()) = (*PartitionLog).DrainAndReleaseContext
)

func TestDrainAndReleaseKeepsItsV220Signature(t *testing.T) {
	s3 := NewMemoryS3Client()
	log := flushTimerLog(t, s3, time.Hour, nil, nil)
	appendUnflushed(t, log, 1)
	drain := log.DrainAndRelease
	released := 0
	drain(func() { released++ })
	if released != 1 || log.bufferedSize() != 0 {
		t.Fatalf("released %d times, buffered %d", released, log.bufferedSize())
	}
}
