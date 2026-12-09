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

package main

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/pkg/metadata"
	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func rawFetch(t *testing.T, p *proxy, version int16) (*kmsg.FetchResponse, []byte) {
	t.Helper()
	server, client := net.Pipe()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); p.handleConnection(ctx, server) }()
	defer func() { _ = client.Close(); <-done }()
	_ = client.SetDeadline(time.Now().Add(20 * time.Second))
	req := kmsg.NewPtrFetchRequest()
	req.Version = version
	req.MaxWaitMillis = 100
	req.MinBytes = 1
	req.MaxBytes = 1 << 20
	req.SessionID = 0
	req.SessionEpoch = -1
	topic := kmsg.NewFetchRequestTopic()
	topic.Topic = "orders"
	topic.TopicID = metadata.TopicIDForName("orders")
	part := kmsg.NewFetchRequestTopicPartition()
	part.Partition = 0
	part.PartitionMaxBytes = 1 << 20
	topic.Partitions = append(topic.Partitions, part)
	req.Topics = append(req.Topics, topic)
	if _, err := client.Write(kmsg.NewRequestFormatter(kmsg.FormatterClientID("spec")).AppendRequest(nil, req, 31)); err != nil {
		t.Fatal(err)
	}
	frame, err := protocol.ReadFrame(client)
	if err != nil {
		t.Fatal(err)
	}
	body, ok := protocol.SkipResponseHeader(protocol.APIKeyFetch, version, frame.Payload)
	if !ok {
		t.Fatal("bad response header")
	}
	resp := kmsg.NewPtrFetchResponse()
	resp.SetVersion(version)
	if err := resp.ReadFrom(body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	return resp, frame.Payload
}

func closingBackend(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			_ = conn.Close()
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return ln.Addr().String()
}

func TestProxyBuiltFetchErrorPartitionsNeverCarryRequestTimedOut(t *testing.T) {
	cases := []struct {
		name string
		prep func(t *testing.T, p *proxy)
	}{
		{"broker unreachable", func(t *testing.T, p *proxy) {
			addr := closedBackendAddr(t)
			p.backends = []string{addr}
			p.store = produceTestStore(t, "orders", addr)
		}},
		{"broker closes the connection", func(t *testing.T, p *proxy) {
			addr := closingBackend(t)
			p.backends = []string{addr}
			p.store = produceTestStore(t, "orders", addr)
		}},
		{"proxy not ready", func(t *testing.T, p *proxy) {
			p.backends = []string{closedBackendAddr(t)}
			p.setReady(false)
		}},
	}
	for _, tc := range cases {
		for version := int16(4); version <= 13; version++ {
			t.Run(fmt.Sprintf("%s/v%d", tc.name, version), func(t *testing.T) {
				p := lfsTestProxy(nil, time.Minute)
				p.setReady(true)
				tc.prep(t, p)
				resp, _ := rawFetch(t, p, version)
				if len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 1 {
					t.Fatalf("response shape: %+v", resp)
				}
				part := resp.Topics[0].Partitions[0]
				if part.RecordBatches == nil || len(part.RecordBatches) != 0 {
					t.Fatalf("Fetch error records must be non-null and empty: %+v", part)
				}
				if part.ErrorCode == protocol.REQUEST_TIMED_OUT {
					t.Fatalf("the Java consumer throws IllegalStateException on code 7 in a fetch partition: %+v", part)
				}
				if part.ErrorCode != protocol.NOT_LEADER_OR_FOLLOWER {
					t.Fatalf("error code %d, want NOT_LEADER_OR_FOLLOWER (%d)", part.ErrorCode, protocol.NOT_LEADER_OR_FOLLOWER)
				}
				if part.HighWatermark != -1 || part.LastStableOffset != -1 || part.LogStartOffset != -1 {
					t.Fatalf("offsets: %+v", part)
				}
				if part.CurrentLeader.LeaderID != -1 || part.PreferredReadReplica != -1 {
					t.Fatalf("hints: %+v", part)
				}
			})
		}
	}
}
