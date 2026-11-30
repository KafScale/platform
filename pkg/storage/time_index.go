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
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"sort"
)

const timeIndexMagic = "TIDX"
const timeIndexHeaderLen = 16
const timeIndexEntryLen = 20

// TimeIndexEntry maps a cumulative maximum timestamp to a batch boundary.
// MaxTimestamp is nondecreasing even when producer timestamps arrive out of order.
type TimeIndexEntry struct {
	MaxTimestamp int64
	Offset       int64
	Position     int32
}

func appendTimeIndexEntry(entries []TimeIndexEntry, batch RecordBatch, position int32) []TimeIndexEntry {
	timestamp := int64(binary.BigEndian.Uint64(batch.Bytes[35:43]))
	if len(entries) > 0 {
		timestamp = max(timestamp, entries[len(entries)-1].MaxTimestamp)
	}
	return append(entries, TimeIndexEntry{MaxTimestamp: timestamp, Offset: batch.BaseOffset, Position: position})
}

// The original v1 offset index remains an unchanged prefix. Older readers ignore
// this optional trailer; new readers accept legacy indexes without a trailer.
func appendTimeIndex(data []byte, entries []TimeIndexEntry, segmentCRC uint32) []byte {
	start := len(data)
	data = append(data, make([]byte, timeIndexHeaderLen+len(entries)*timeIndexEntryLen+4)...)
	trailer := data[start:]
	copy(trailer, timeIndexMagic)
	binary.BigEndian.PutUint16(trailer[4:6], 1)
	binary.BigEndian.PutUint32(trailer[8:12], uint32(len(entries)))
	binary.BigEndian.PutUint32(trailer[12:16], segmentCRC)
	for i, entry := range entries {
		row := trailer[timeIndexHeaderLen+i*timeIndexEntryLen:]
		binary.BigEndian.PutUint64(row[:8], uint64(entry.MaxTimestamp))
		binary.BigEndian.PutUint64(row[8:16], uint64(entry.Offset))
		binary.BigEndian.PutUint32(row[16:20], uint32(entry.Position))
	}
	binary.BigEndian.PutUint32(trailer[len(trailer)-4:], crc32.Checksum(trailer[:len(trailer)-4], crcTable))
	return data
}

func parseTimeIndex(data []byte, segmentCRC uint32) ([]TimeIndexEntry, error) {
	_, offsets, err := parseIndexMetadata(data)
	if err != nil {
		return nil, err
	}
	trailer := data[indexHeaderLen+len(offsets)*indexEntryLen:]
	if len(trailer) == 0 {
		return nil, nil
	}
	if len(trailer) < timeIndexHeaderLen+4 || string(trailer[:4]) != timeIndexMagic {
		return nil, fmt.Errorf("invalid time index header")
	}
	if binary.BigEndian.Uint16(trailer[4:6]) != 1 {
		return nil, fmt.Errorf("unsupported time index version")
	}
	count := uint64(binary.BigEndian.Uint32(trailer[8:12]))
	if uint64(len(trailer)) != timeIndexHeaderLen+count*timeIndexEntryLen+4 {
		return nil, fmt.Errorf("invalid time index length")
	}
	if binary.BigEndian.Uint32(trailer[12:16]) != segmentCRC {
		return nil, fmt.Errorf("time index segment checksum mismatch")
	}
	if crc32.Checksum(trailer[:len(trailer)-4], crcTable) != binary.BigEndian.Uint32(trailer[len(trailer)-4:]) {
		return nil, fmt.Errorf("time index checksum mismatch")
	}
	entries := make([]TimeIndexEntry, int(count))
	for i := range entries {
		row := trailer[timeIndexHeaderLen+i*timeIndexEntryLen:]
		entry := TimeIndexEntry{MaxTimestamp: int64(binary.BigEndian.Uint64(row[:8])), Offset: int64(binary.BigEndian.Uint64(row[8:16])), Position: int32(binary.BigEndian.Uint32(row[16:20]))}
		if entry.Offset < 0 || entry.Position < segmentHeaderLen || (i > 0 && (entry.MaxTimestamp < entries[i-1].MaxTimestamp || entry.Offset <= entries[i-1].Offset || entry.Position <= entries[i-1].Position)) {
			return nil, fmt.Errorf("invalid time index ordering")
		}
		entries[i] = entry
	}
	return entries, nil
}

func equalTimeIndexes(a, b []TimeIndexEntry) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// timestampReadOffset skips segments whose maxima are too old, then binary
// searches the first candidate batch. An absent index falls back to a scan.
func (l *PartitionLog) timestampReadOffset(offset, target int64) int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, segment := range l.segments {
		if segment.lastOffset < offset {
			continue
		}
		entries := l.timeIndexes[segment.baseOffset]
		if len(entries) == 0 {
			return offset
		}
		i := sort.Search(len(entries), func(i int) bool { return entries[i].MaxTimestamp >= target })
		if i < len(entries) {
			return max(offset, entries[i].Offset)
		}
		offset = segment.lastOffset + 1
	}
	return offset
}

// Dense batch boundaries allow timestamp reads to fetch one candidate batch,
// independently of the configured sparse offset-index interval.
func timeIndexReadEntries(entries []TimeIndexEntry, offset int64) []*IndexEntry {
	i := sort.Search(len(entries), func(i int) bool { return entries[i].Offset > offset }) - 1
	if i < 0 {
		i = 0
	}
	end := min(i+2, len(entries))
	result := make([]*IndexEntry, 0, end-i)
	for _, entry := range entries[i:end] {
		result = append(result, &IndexEntry{Offset: entry.Offset, Position: entry.Position})
	}
	return result
}
