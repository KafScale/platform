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

package decoder

import (
	"container/list"
	"strings"
	"sync"
	"time"

	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/metrics"
)

type SegmentVersion struct {
	Size     int64
	Modified time.Time
	ETag     string
}

func (v SegmentVersion) known() bool {
	return v.Size > 0 && (!v.Modified.IsZero() || v.ETag != "")
}

func (v SegmentVersion) equal(other SegmentVersion) bool {
	return v.Size == other.Size && v.Modified.Equal(other.Modified) && normalizeETag(v.ETag) == normalizeETag(other.ETag)
}

func (v SegmentVersion) matchesObject(object SegmentVersion) bool {
	if v.Size != object.Size {
		return false
	}
	if v.ETag != "" && object.ETag != "" && normalizeETag(v.ETag) != normalizeETag(object.ETag) {
		return false
	}
	if !v.Modified.IsZero() && !object.Modified.IsZero() && !v.Modified.Truncate(time.Second).Equal(object.Modified.Truncate(time.Second)) {
		return false
	}
	return true
}

func normalizeETag(tag string) string {
	return strings.ToLower(strings.Trim(tag, `"`))
}

type cachedSegment struct {
	key     string
	topic   string
	version SegmentVersion
	data    []byte
}

type segmentCache struct {
	mu              sync.Mutex
	maxBytes        int64
	maxSegmentBytes int64
	size            int64
	order           *list.List
	entries         map[string]*list.Element
}

func newSegmentCache(maxBytes, maxSegmentBytes int64) *segmentCache {
	if maxBytes <= 0 {
		return nil
	}
	if maxSegmentBytes <= 0 || maxSegmentBytes > maxBytes {
		maxSegmentBytes = maxBytes
	}
	return &segmentCache{
		maxBytes:        maxBytes,
		maxSegmentBytes: maxSegmentBytes,
		order:           list.New(),
		entries:         make(map[string]*list.Element),
	}
}

func (c *segmentCache) get(key string, version SegmentVersion) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.entries[key]
	if !ok {
		return nil, false
	}
	entry := elem.Value.(*cachedSegment)
	if !entry.version.equal(version) {
		c.removeLocked(elem)
		return nil, false
	}
	c.order.MoveToFront(elem)
	return entry.data, true
}

func (c *segmentCache) put(key, topic string, version SegmentVersion, data []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.entries[key]; ok {
		c.removeLocked(elem)
	}
	if int64(len(data)) > c.maxSegmentBytes {
		return
	}
	if cap(data) > len(data) {
		trimmed := make([]byte, len(data))
		copy(trimmed, data)
		data = trimmed
	}
	c.entries[key] = c.order.PushFront(&cachedSegment{key: key, topic: topic, version: version, data: data})
	c.size += int64(len(data))
	for c.size > c.maxBytes {
		c.removeLocked(c.order.Back())
	}
	metrics.SegmentCacheBytes.Set(float64(c.size))
}

func (c *segmentCache) remove(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.entries[key]; ok {
		c.removeLocked(elem)
	}
}

func (c *segmentCache) retain(topic string, keys map[string]struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, elem := range c.entries {
		if elem.Value.(*cachedSegment).topic != topic {
			continue
		}
		if _, ok := keys[key]; !ok {
			c.removeLocked(elem)
		}
	}
}

func (c *segmentCache) bytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.size
}

func (c *segmentCache) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

func (c *segmentCache) removeLocked(elem *list.Element) {
	entry := elem.Value.(*cachedSegment)
	c.order.Remove(elem)
	delete(c.entries, entry.key)
	c.size -= int64(len(entry.data))
	metrics.SegmentCacheBytes.Set(float64(c.size))
}
