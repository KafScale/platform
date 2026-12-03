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
	"sync/atomic"
	"testing"
	"time"
)

type toggleUploadS3 struct {
	*MemoryS3Client
	fail atomic.Bool
}

func (s *toggleUploadS3) UploadSegment(ctx context.Context, key string, body []byte) error {
	if s.fail.Load() {
		return errors.New("simulated S3 upload failure")
	}
	return s.MemoryS3Client.UploadSegment(ctx, key, body)
}

func flushTimerLog(t *testing.T, s3 S3Client, interval time.Duration, onFlush func(context.Context, *SegmentArtifact), check func() error) *PartitionLog {
	t.Helper()
	log := NewPartitionLogWithOptions("default", "orders", 0, 0, s3, nil, PartitionLogOptions{
		PartitionLogConfig: PartitionLogConfig{
			Buffer:  WriteBufferConfig{MaxBytes: 1 << 20, FlushInterval: interval},
			Segment: SegmentWriterConfig{IndexIntervalMessages: 1},
		},
		CheckOwnership: check,
	}, onFlush, nil, nil)
	t.Cleanup(func() {
		log.mu.Lock()
		defer log.mu.Unlock()
		if log.flushTimer != nil {
			log.flushTimer.Stop()
		}
	})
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
	log.flushBuffered()
	if !timerArmed(log) {
		t.Fatal("timer not re-armed after a failed flush")
	}
	if log.buffer.Size() == 0 {
		t.Fatal("failed flush lost buffered records")
	}
	s3.fail.Store(false)
	log.flushBuffered()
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
			return ErrLogFenced
		}
		return nil
	}
	log := flushTimerLog(t, NewMemoryS3Client(), time.Hour, nil, check)
	appendUnflushed(t, log, 1)
	lost.Store(true)
	log.flushBuffered()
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
	log.flushBuffered()
	if timerArmed(log) {
		t.Fatal("timer armed with nothing buffered")
	}
}

func TestPartitionLogFlushTimerOnEmptyBufferIsNoop(t *testing.T) {
	log := flushTimerLog(t, NewMemoryS3Client(), time.Hour, nil, nil)
	log.flushBuffered()
	if timerArmed(log) {
		t.Fatal("timer armed with nothing buffered")
	}
}
