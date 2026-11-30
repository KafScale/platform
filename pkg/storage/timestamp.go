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
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

// OffsetForTimestamp returns the first available record with timestamp >= target.
// The scan includes persisted segments and accepted records still in the buffer.
// A lookup captures the current log end so concurrent appends cannot prolong it.
func (l *PartitionLog) OffsetForTimestamp(ctx context.Context, target int64) (int64, int64, error) {
	if err := ctx.Err(); err != nil {
		return -1, -1, err
	}
	if err := l.CheckOwnership(); err != nil {
		return -1, -1, err
	}
	end := l.BufferedHighWatermark()
	offset := l.EarliestOffset()
	decompressor := kgo.DefaultDecompressor()
	for offset < end {
		offset = l.timestampReadOffset(offset, target)
		if offset >= end {
			break
		}
		if err := ctx.Err(); err != nil {
			return -1, -1, err
		}
		data, err := l.readWithTimeIndex(ctx, offset, 1, true)
		if errors.Is(err, ErrOffsetOutOfRange) {
			return -1, -1, nil
		}
		if err != nil {
			return -1, -1, err
		}
		previous := offset
		for len(data) > 0 {
			if err := ctx.Err(); err != nil {
				return -1, -1, err
			}
			if len(data) < recordBatchHeaderLen {
				return -1, -1, fmt.Errorf("truncated timestamp lookup batch")
			}
			size := int64(binary.BigEndian.Uint32(data[8:12])) + batchFrameHeaderLen
			if size < recordBatchHeaderLen || size > int64(len(data)) {
				return -1, -1, fmt.Errorf("invalid timestamp lookup batch length %d", size)
			}
			batch := data[:int(size)]
			base := int64(binary.BigEndian.Uint64(batch[:8]))
			lastDelta := int32(binary.BigEndian.Uint32(batch[23:27]))
			next := base + int64(lastDelta) + 1
			if lastDelta < 0 || next <= offset {
				return -1, -1, fmt.Errorf("timestamp lookup batch does not advance offset")
			}
			found, timestamp, err := batchOffsetForTimestamp(batch, offset, end, target, decompressor)
			if err != nil {
				return -1, -1, err
			}
			if found >= 0 {
				return found, timestamp, nil
			}
			offset = next
			data = data[int(size):]
			if offset >= end {
				break
			}
		}
		if offset <= previous {
			return -1, -1, fmt.Errorf("timestamp lookup made no progress")
		}
	}
	return -1, -1, nil
}

func batchOffsetForTimestamp(batch []byte, start, end, target int64, decompressor kgo.Decompressor) (int64, int64, error) {
	attributes := int16(binary.BigEndian.Uint16(batch[21:23]))
	maxTimestamp := int64(binary.BigEndian.Uint64(batch[35:43]))
	if maxTimestamp < target {
		return -1, -1, nil
	}
	records, err := decompressor.Decompress(batch[recordBatchHeaderLen:], kgo.CompressionCodecType(attributes&7))
	if err != nil {
		return -1, -1, fmt.Errorf("timestamp lookup decompress: %w", err)
	}
	reader := bytes.NewReader(records)
	base := int64(binary.BigEndian.Uint64(batch[:8]))
	firstTimestamp := int64(binary.BigEndian.Uint64(batch[27:35]))
	count := int32(binary.BigEndian.Uint32(batch[57:61]))
	if count < 0 {
		return -1, -1, fmt.Errorf("invalid timestamp lookup record count")
	}
	for i := int32(0); i < count; i++ {
		delta, offsetDelta, err := scanRecord(reader)
		if err != nil {
			return -1, -1, fmt.Errorf("timestamp lookup record: %w", err)
		}
		timestamp := firstTimestamp + delta
		if attributes&8 != 0 {
			timestamp = maxTimestamp
		}
		offset := base + int64(offsetDelta)
		if offset >= start && offset < end && timestamp >= target {
			return offset, timestamp, nil
		}
	}
	return -1, -1, nil
}
