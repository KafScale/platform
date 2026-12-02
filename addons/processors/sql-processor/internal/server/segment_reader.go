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

package server

import (
	"context"
	"sync"

	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/decoder"
	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/discovery"
)

const defaultReadConcurrency = 16

type segmentVisitor func(segment discovery.SegmentRef, records []decoder.Record) (bool, error)

type segmentResult struct {
	records []decoder.Record
	err     error
}

func (s *Server) readConcurrency() int {
	if s.cfg.Query.ReadConcurrency > 0 {
		return s.cfg.Query.ReadConcurrency
	}
	return defaultReadConcurrency
}

func decodeSegmentRef(ctx context.Context, dec decoder.Decoder, segment discovery.SegmentRef) ([]decoder.Record, error) {
	if sd, ok := dec.(decoder.SegmentDecoder); ok {
		return sd.DecodeSegment(ctx, decoder.Segment{
			Key:       segment.SegmentKey,
			Topic:     segment.Topic,
			Partition: segment.Partition,
			Version: decoder.SegmentVersion{
				Size:     segment.SizeBytes,
				Modified: segment.LastModified,
				ETag:     segment.ETag,
			},
		})
	}
	return dec.Decode(ctx, segment.SegmentKey, segment.IndexKey, segment.Topic, segment.Partition)
}

func scanSegments(ctx context.Context, dec decoder.Decoder, segments []discovery.SegmentRef, concurrency int, visit segmentVisitor) (int, error) {
	if concurrency < 1 {
		concurrency = 1
	}
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	results := make([]chan segmentResult, len(segments))
	defer func() {
		cancel()
		wg.Wait()
	}()
	launched := 0
	start := func() {
		ch := make(chan segmentResult, 1)
		results[launched] = ch
		segment := segments[launched]
		launched++
		wg.Add(1)
		go func() {
			defer wg.Done()
			records, err := decodeSegmentRef(ctx, dec, segment)
			ch <- segmentResult{records: records, err: err}
		}()
	}
	window := 1
	scanned := 0
	for i, segment := range segments {
		if err := ctx.Err(); err != nil {
			return scanned, err
		}
		if launched == i {
			start()
		}
		for launched < len(segments) && launched < i+window {
			start()
		}
		var result segmentResult
		select {
		case result = <-results[i]:
		case <-ctx.Done():
			return scanned, ctx.Err()
		}
		results[i] = nil
		scanned++
		if window < concurrency {
			window = min(window*2, concurrency)
		}
		if result.err != nil {
			return scanned, result.err
		}
		more, err := visit(segment, result.records)
		if err != nil || !more {
			return scanned, err
		}
	}
	return scanned, nil
}

func (s *Server) retainCachedSegments(dec decoder.Decoder, topics []string, segments []discovery.SegmentRef) {
	retainer, ok := dec.(decoder.SegmentRetainer)
	if !ok {
		return
	}
	live := make(map[string]map[string]struct{}, len(topics))
	for _, topic := range topics {
		if topic != "" {
			live[topic] = map[string]struct{}{}
		}
	}
	for _, segment := range segments {
		if keys, ok := live[segment.Topic]; ok {
			keys[segment.SegmentKey] = struct{}{}
		}
	}
	for topic, keys := range live {
		retainer.RetainSegments(topic, keys)
	}
}
