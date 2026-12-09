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

package storage

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
)

func (l *PartitionLog) restoreSegmentIndex(ctx context.Context, obj S3Object, base, last int64) ([]*IndexEntry, error) {
	entries, _, _, err := l.restoreSegmentState(ctx, obj, base, last)
	return entries, err
}

func (l *PartitionLog) restoreSegmentState(ctx context.Context, obj S3Object, base, last int64) ([]*IndexEntry, []TimeIndexEntry, producerStates, error) {
	if err := l.acquireS3(ctx); err != nil {
		return nil, nil, nil, err
	}
	requestCtx, latency := s3RequestTimer(ctx)
	data, err := l.s3.DownloadSegment(requestCtx, obj.Key, nil)
	l.releaseS3()
	if l.onS3Op != nil {
		l.onS3Op("download_segment_rebuild_index", latency(), err)
	}
	if err != nil {
		return nil, nil, nil, err
	}
	return rebuildSegmentStateWithTimeInterval(data, base, last, l.cfg.Segment.IndexIntervalMessages, l.cfg.TimeIndexIntervalBatches)
}

// rebuildSegmentIndex validates the complete winning segment before using its
// offsets. The derived index stays local so a delayed writer can finish its
// sidecar without racing a recovery PUT.
func rebuildSegmentIndex(data []byte, base, last int64, interval int32) ([]*IndexEntry, error) {
	entries, _, _, err := rebuildSegmentState(data, base, last, interval)
	return entries, err
}

func rebuildSegmentState(data []byte, base, last int64, interval int32) ([]*IndexEntry, []TimeIndexEntry, producerStates, error) {
	return rebuildSegmentStateWithTimeInterval(data, base, last, interval, 0)
}

func rebuildSegmentStateWithTimeInterval(data []byte, base, last int64, interval, timeInterval int32) ([]*IndexEntry, []TimeIndexEntry, producerStates, error) {
	if len(data) < segmentHeaderLen+segmentFooterLen || base < 0 || last < base || last == math.MaxInt64 {
		return nil, nil, nil, fmt.Errorf("invalid segment bounds")
	}
	if _, err := parseSegmentHeaderCreatedAt(data[:segmentHeaderLen]); err != nil {
		return nil, nil, nil, err
	}
	if binary.BigEndian.Uint16(data[4:6]) != 1 || int64(binary.BigEndian.Uint64(data[8:16])) != base {
		return nil, nil, nil, fmt.Errorf("segment header does not match its key")
	}
	footer := data[len(data)-segmentFooterLen:]
	gotLast, err := parseSegmentFooter(footer)
	if err != nil {
		return nil, nil, nil, err
	}
	if gotLast != last {
		return nil, nil, nil, fmt.Errorf("segment footer changed during restore")
	}
	body := data[segmentHeaderLen : len(data)-segmentFooterLen]
	if crc32.Checksum(body, crcTable) != binary.BigEndian.Uint32(footer[:4]) {
		return nil, nil, nil, fmt.Errorf("segment checksum mismatch")
	}
	verified := binary.BigEndian.Uint16(data[6:8])&segmentFlagVerifiedTimestamps != 0
	index := NewIndexBuilder(interval)
	timeIndex := newTimeIndexBuilder(timeInterval)
	producers := make(producerStates)
	next := base
	for position := 0; position < len(body); {
		if len(body)-position < batchFrameHeaderLen {
			return nil, nil, nil, fmt.Errorf("truncated record batch frame")
		}
		frameLen := uint64(binary.BigEndian.Uint32(body[position+8:position+12])) + batchFrameHeaderLen
		if frameLen > uint64(len(body)-position) {
			return nil, nil, nil, fmt.Errorf("record batch exceeds segment bounds")
		}
		if frameLen < recordBatchHeaderMinSize {
			return nil, nil, nil, fmt.Errorf("record batch too small")
		}
		batchBytes := body[position : position+int(frameLen)]
		batch := RecordBatch{
			BaseOffset:      int64(binary.BigEndian.Uint64(batchBytes[:8])),
			LastOffsetDelta: int32(binary.BigEndian.Uint32(batchBytes[23:27])),
			MessageCount:    int32(binary.BigEndian.Uint32(batchBytes[57:61])),
			Bytes:           batchBytes,
		}
		if batch.BaseOffset != next || batch.LastOffsetDelta < 0 || int64(batch.LastOffsetDelta) > last-next {
			return nil, nil, nil, fmt.Errorf("record batch offsets do not match segment bounds")
		}
		if batch.Bytes[16] == 2 && binary.BigEndian.Uint16(batch.Bytes[21:23])&0x30 != 0 {
			return nil, nil, nil, fmt.Errorf("transactional/control batches are unsupported")
		}
		producers.recoverBatch(batch)
		index.MaybeAdd(batch.BaseOffset, int32(segmentHeaderLen+position), batch.MessageCount)
		if verified {
			timeIndex.addTimestamp(batch, int32(segmentHeaderLen+position), int64(binary.BigEndian.Uint64(batch.Bytes[35:43])))
		} else {
			timeIndex.add(batch, int32(segmentHeaderLen+position))
		}
		next += int64(batch.LastOffsetDelta) + 1
		position += int(frameLen)
	}
	if next != last+1 {
		return nil, nil, nil, fmt.Errorf("segment does not contain its advertised last offset")
	}
	return index.Entries(), timeIndex.entries, producers, nil
}
