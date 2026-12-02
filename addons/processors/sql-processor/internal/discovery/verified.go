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
	"container/list"
	"context"
	"strings"
	"sync"
	"time"
)

const (
	defaultVerifiedMaxEntries = 100000
	defaultCheckConcurrency   = 16
)

type verifiedID struct {
	size     int64
	modified time.Time
}

type verifiedEntry struct {
	key       string
	id        verifiedID
	timeIndex *timeIndexFooter

	noTimeIndex   bool
	footerChecked bool
}

type verifiedSegments struct {
	mu         sync.Mutex
	maxEntries int
	order      *list.List
	entries    map[string]*list.Element
}

func newVerifiedSegments(maxEntries int) *verifiedSegments {
	if maxEntries == 0 {
		maxEntries = defaultVerifiedMaxEntries
	}
	return &verifiedSegments{maxEntries: maxEntries, order: list.New(), entries: make(map[string]*list.Element)}
}

func (v *verifiedSegments) get(key string, id verifiedID) (verifiedEntry, bool) {
	if v == nil || v.maxEntries < 0 {
		return verifiedEntry{}, false
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	el, ok := v.entries[key]
	if !ok {
		return verifiedEntry{}, false
	}
	entry := el.Value.(*verifiedEntry)
	if entry.id.size != id.size || !entry.id.modified.Equal(id.modified) {
		v.order.Remove(el)
		delete(v.entries, key)
		return verifiedEntry{}, false
	}
	v.order.MoveToFront(el)
	return *entry, true
}

func (v *verifiedSegments) update(key string, id verifiedID, fn func(*verifiedEntry)) verifiedEntry {
	entry := verifiedEntry{key: key, id: id}
	if v == nil || v.maxEntries < 0 {
		fn(&entry)
		return entry
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if el, ok := v.entries[key]; ok {
		current := el.Value.(*verifiedEntry)
		if current.id.size == id.size && current.id.modified.Equal(id.modified) {
			entry = *current
		} else {
			v.order.Remove(el)
			delete(v.entries, key)
		}
	}
	fn(&entry)
	v.putLocked(entry)
	return entry
}

func (v *verifiedSegments) put(entry verifiedEntry) {
	if v == nil || v.maxEntries < 0 {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	v.putLocked(entry)
}

func (v *verifiedSegments) putLocked(entry verifiedEntry) {
	if el, ok := v.entries[entry.key]; ok {
		*el.Value.(*verifiedEntry) = entry
		v.order.MoveToFront(el)
		return
	}
	stored := entry
	v.entries[entry.key] = v.order.PushFront(&stored)
	for v.order.Len() > v.maxEntries {
		oldest := v.order.Back()
		v.order.Remove(oldest)
		delete(v.entries, oldest.Value.(*verifiedEntry).key)
	}
}

func (v *verifiedSegments) prune(prefixes []string, listed map[string]bool) {
	if v == nil || v.maxEntries < 0 {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	for key, el := range v.entries {
		if listed[key] {
			continue
		}
		for _, prefix := range prefixes {
			if strings.HasPrefix(key, prefix) {
				v.order.Remove(el)
				delete(v.entries, key)
				break
			}
		}
	}
}

func (v *verifiedSegments) len() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.entries)
}

func runBounded(ctx context.Context, n, workers int, fn func(i int)) {
	if workers < 1 {
		workers = 1
	}
	workers = min(workers, n)
	next := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				fn(i)
			}
		}()
	}
	for i := 0; i < n; i++ {
		if ctx.Err() != nil {
			break
		}
		next <- i
	}
	close(next)
	wg.Wait()
}
