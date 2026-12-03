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
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/discovery"
	procmetadata "github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/metadata"
)

const topicGenerationPrefix = procmetadata.TopicGenerationPrefix

type generationSource interface {
	Generations(ctx context.Context) (map[string]int64, error)
}

type etcdGenerations struct {
	client *clientv3.Client
}

func (e *etcdGenerations) Generations(ctx context.Context) (map[string]int64, error) {
	return procmetadata.ReadGenerations(ctx, e.client)
}

func (s *Server) getGenerations() (generationSource, error) {
	s.generationsMu.Lock()
	defer s.generationsMu.Unlock()
	if s.generationsInit && s.generationsErr == nil {
		return s.generations, s.generationsErr
	}
	s.generationsInit = true
	if len(s.cfg.Metadata.Etcd.Endpoints) == 0 {
		s.generationsErr = nil
		return nil, nil
	}
	client, err := clientv3.New(procmetadata.EtcdClientConfig(clientv3.Config{Endpoints: s.cfg.Metadata.Etcd.Endpoints, Username: s.cfg.Metadata.Etcd.Username, Password: s.cfg.Metadata.Etcd.Password, DialTimeout: 5 * time.Second}))
	if err != nil {
		s.generationsErr = err
		return nil, err
	}
	s.generationsErr = nil
	s.generations = &etcdGenerations{client: client}
	return s.generations, nil
}

func (s *Server) listCurrentSegments(ctx context.Context, lister discovery.Lister, forScan bool, topics ...string) ([]discovery.SegmentRef, error) {
	list := discovery.ListTopics
	if forScan {
		list = discovery.ListTopicsForScan
	}
	segments, err := list(ctx, lister, topics)
	if err != nil {
		return nil, err
	}
	source, err := s.getGenerations()
	if err != nil {
		return nil, err
	}
	var current map[string]int64
	if source != nil {
		current, err = source.Generations(ctx)
		if err != nil {
			return nil, err
		}
	} else {
		current, err = latestVerifiedGenerations(ctx, lister, segments)
		if err != nil {
			return nil, err
		}
	}
	out := segments[:0:0]
	for _, segment := range segments {
		if storageGeneration(segment) == current[segment.Topic] {
			out = append(out, segment)
		}
	}
	if err := s.requireKnownTopics(ctx, out, topics); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Server) requireKnownTopics(ctx context.Context, segments []discovery.SegmentRef, topics []string) error {
	withData := make(map[string]bool, len(segments))
	for _, segment := range segments {
		withData[segment.Topic] = true
	}
	var known map[string]bool
	for _, topic := range topics {
		if topic == "" || withData[topic] {
			continue
		}
		if known == nil {
			resolver, err := s.getResolver()
			if err != nil {
				return err
			}
			names, err := resolver.Topics(ctx)
			if err != nil {
				return err
			}
			known = make(map[string]bool, len(names))
			for _, name := range names {
				known[name] = true
			}
		}
		if !known[topic] {
			return fmt.Errorf("unknown topic %q: unquoted names are lowercased, so quote the name to keep its case", topic)
		}
	}
	return nil
}

func latestGenerations(segments []discovery.SegmentRef) map[string]int64 {
	out := make(map[string]int64)
	for _, segment := range segments {
		if generation := storageGeneration(segment); generation > out[segment.Topic] {
			out[segment.Topic] = generation
		}
	}
	return out
}

func latestVerifiedGenerations(ctx context.Context, lister discovery.Lister, segments []discovery.SegmentRef) (map[string]int64, error) {
	var verified []discovery.SegmentRef
	for _, segment := range segments {
		if !segment.Unverified {
			verified = append(verified, segment)
		}
	}
	current := latestGenerations(verified)
	highest := latestGenerations(segments)
	for topic, generation := range highest {
		if generation <= current[topic] {
			continue
		}
		if err := resolveUnverifiedGenerations(ctx, lister, segments, topic, generation, current); err != nil {
			return nil, err
		}
	}
	return current, nil
}

func resolveUnverifiedGenerations(ctx context.Context, lister discovery.Lister, segments []discovery.SegmentRef, topic string, highest int64, current map[string]int64) error {
	byGeneration := map[int64][]discovery.SegmentRef{}
	for _, segment := range segments {
		if segment.Topic != topic || !segment.Unverified {
			continue
		}
		generation := storageGeneration(segment)
		if generation > current[topic] {
			byGeneration[generation] = append(byGeneration[generation], segment)
		}
	}
	for generation := highest; generation > current[topic]; generation-- {
		group := byGeneration[generation]
		if len(group) == 0 {
			continue
		}
		sort.Slice(group, func(i, j int) bool { return group[i].BaseOffset > group[j].BaseOffset })
		var lastErr error
		for _, segment := range group {
			ok, err := discovery.VerifyFooter(ctx, lister, segment)
			if err != nil {
				lastErr = err
				continue
			}
			if ok {
				current[topic] = generation
				return nil
			}
		}
		if lastErr != nil {
			return lastErr
		}
	}
	return nil
}

func storageGeneration(segment discovery.SegmentRef) int64 {
	suffix := strings.TrimPrefix(segment.CheckpointTopic(), segment.Topic)
	if !strings.HasPrefix(suffix, "@") {
		return 0
	}
	generation, err := strconv.ParseInt(suffix[1:], 10, 64)
	if err != nil {
		return 0
	}
	return generation
}
