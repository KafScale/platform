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

package main

import (
	"bytes"
	"context"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/pkg/authn"

	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func metadataBackendDownProxy(t *testing.T) *proxy {
	t.Helper()
	p := lfsTestProxy(nil, time.Minute)
	p.setReady(true)
	addr := closedBackendAddr(t)
	p.backends = []string{addr}
	p.store = produceTestStore(t, "orders", addr)
	return p
}

func missingTopicMetadata(t *testing.T, version int16) []byte {
	t.Helper()
	req := kmsg.NewPtrMetadataRequest()
	req.Version = version
	req.Topics = []kmsg.MetadataRequestTopic{{Topic: kmsg.StringPtr("missing")}}
	return kmsg.NewRequestFormatter(kmsg.FormatterClientID("client")).AppendRequest(nil, req, 7)[4:]
}

func TestMetadataAnswersRetriableErrorWhenEveryBackendFails(t *testing.T) {
	p := metadataBackendDownProxy(t)
	client := dialListener(t, p)
	for range 2 {
		req := kmsg.NewPtrMetadataRequest()
		req.Version = 9
		req.Topics = []kmsg.MetadataRequestTopic{{Topic: kmsg.StringPtr("missing")}}
		resp, ok := client.roundTrip(req).(*kmsg.MetadataResponse)
		if !ok {
			t.Fatal("not a metadata response")
		}
		if len(resp.Topics) != 1 || resp.Topics[0].ErrorCode != protocol.REQUEST_TIMED_OUT {
			t.Fatalf("topics: %+v", resp.Topics)
		}
	}
}

func TestMetadataClosesConnectionWhenRequestCannotBeDecoded(t *testing.T) {
	p := metadataBackendDownProxy(t)
	client := dialListener(t, p)
	payload := missingTopicMetadata(t, 9)
	if err := protocol.WriteFrame(client.conn, payload[:len(payload)-4]); err != nil {
		t.Fatal(err)
	}
	client.expectClosed()
}

func checkAdvertisedBroker(t *testing.T, resp *kmsg.MetadataResponse, p *proxy) {
	t.Helper()
	if len(resp.Brokers) != 1 || resp.Brokers[0].NodeID != 0 || resp.Brokers[0].Host != p.advertisedHost || resp.Brokers[0].Port != p.advertisedPort || resp.ControllerID != 0 {
		t.Fatalf("brokers: %+v controller: %d", resp.Brokers, resp.ControllerID)
	}
}

func metadataRequest(version int16, topics []kmsg.MetadataRequestTopic) *kmsg.MetadataRequest {
	req := kmsg.NewPtrMetadataRequest()
	req.Version = version
	req.Topics = topics
	return req
}

func metadataFrame(t *testing.T, req *kmsg.MetadataRequest) ([]byte, *protocol.RequestHeader, []byte) {
	t.Helper()
	payload := kmsg.NewRequestFormatter().AppendRequest(nil, req, 5)
	header, body, err := protocol.ParseRequestHeader(payload[4:])
	if err != nil {
		t.Fatal(err)
	}
	return payload, header, body
}

func TestMetadataRetriableAnswerListsAdvertisedBroker(t *testing.T) {
	for _, version := range []int16{1, 9} {
		p := metadataBackendDownProxy(t)
		p.advertisedHost, p.advertisedPort = "entry", 29092
		client := dialListener(t, p)
		resp := client.roundTrip(metadataRequest(version, []kmsg.MetadataRequestTopic{{Topic: kmsg.StringPtr("missing")}})).(*kmsg.MetadataResponse)
		checkAdvertisedBroker(t, resp, p)
		if len(resp.Topics) != 1 || resp.Topics[0].ErrorCode != protocol.REQUEST_TIMED_OUT {
			t.Fatalf("v%d topics: %+v", version, resp.Topics)
		}
	}
}

func TestMetadataWithoutTopicListHasNoRetriableAnswer(t *testing.T) {
	p := &proxy{advertisedHost: "entry", advertisedPort: 29092}
	for _, version := range []int16{1, 9} {
		for _, topics := range [][]kmsg.MetadataRequestTopic{nil, {}} {
			_, header, body := metadataFrame(t, metadataRequest(version, topics))
			if _, ok, err := p.buildNotReadyResponse(header, body); ok || err != nil {
				t.Fatalf("v%d: ok=%t err=%v, want no answer", version, ok, err)
			}
		}
	}
	_, header, body := metadataFrame(t, metadataRequest(9, []kmsg.MetadataRequestTopic{{Topic: kmsg.StringPtr("orders")}}))
	if _, ok, err := p.buildNotReadyResponse(header, body); !ok || err != nil {
		t.Fatalf("named topic: ok=%t err=%v", ok, err)
	}
}

type switchBackend struct {
	ln net.Listener
	up atomic.Bool
}

func newSwitchBackend(t *testing.T) *switchBackend {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b := &switchBackend{ln: ln}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			if !b.up.Load() {
				_ = conn.Close()
				continue
			}
			go serveMetadataBroker(conn)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return b
}

func serveMetadataBroker(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	for {
		frame, err := protocol.ReadFrame(conn)
		if err != nil {
			return
		}
		h, req, err := protocol.ParseRequest(frame.Payload)
		if err != nil {
			return
		}
		metaReq, ok := req.(*kmsg.MetadataRequest)
		if !ok {
			return
		}
		resp := kmsg.NewPtrMetadataResponse()
		resp.Version = h.APIVersion
		resp.Brokers = []kmsg.MetadataResponseBroker{{NodeID: 3, Host: "internal", Port: 9092}}
		for _, topic := range metaReq.Topics {
			result := kmsg.NewMetadataResponseTopic()
			result.Topic = topic.Topic
			result.Partitions = []kmsg.MetadataResponseTopicPartition{{Partition: 0, Leader: 3}}
			resp.Topics = append(resp.Topics, result)
		}
		if err := protocol.WriteFrame(conn, protocol.EncodeResponse(h.CorrelationID, h.APIVersion, resp)); err != nil {
			return
		}
	}
}

func TestMetadataRecoversOnSameConnectionWhenBackendReturns(t *testing.T) {
	backend := newSwitchBackend(t)
	addr := backend.ln.Addr().String()
	p := lfsTestProxy(nil, time.Minute)
	p.setReady(true)
	p.backends = []string{addr}
	p.store = produceTestStore(t, "orders", addr)
	p.advertisedHost, p.advertisedPort = "entry", 29092
	client := dialListener(t, p)
	resp := client.roundTrip(metadataRequest(9, []kmsg.MetadataRequestTopic{{Topic: kmsg.StringPtr("missing")}})).(*kmsg.MetadataResponse)
	if len(resp.Topics) != 1 || resp.Topics[0].ErrorCode != protocol.REQUEST_TIMED_OUT {
		t.Fatalf("down: %+v", resp.Topics)
	}
	backend.up.Store(true)
	resp = client.roundTrip(metadataRequest(9, []kmsg.MetadataRequestTopic{{Topic: kmsg.StringPtr("missing")}})).(*kmsg.MetadataResponse)
	if len(resp.Topics) != 1 || resp.Topics[0].ErrorCode != protocol.NONE || len(resp.Topics[0].Partitions) != 1 {
		t.Fatalf("up: %+v", resp.Topics)
	}
	checkAdvertisedBroker(t, resp, p)
}

func identityBackend(t *testing.T, challenge []byte, garbageResponse bool) string {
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
			go func() {
				defer func() { _ = conn.Close() }()
				if challenge != nil {
					if _, err := conn.Write(challenge); err != nil {
						return
					}
					buf := make([]byte, 4096)
					if _, err := conn.Read(buf); err != nil {
						return
					}
					if _, err := conn.Write([]byte{1}); err != nil {
						return
					}
				}
				if garbageResponse {
					_, _ = protocol.ReadFrame(conn)
					_, _ = conn.Write([]byte{0, 0, 0, 3, 1, 2, 3})
				}
				buf := make([]byte, 1)
				_, _ = conn.Read(buf)
			}()
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return ln.Addr().String()
}

func writeKeyFile(t *testing.T, size int) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(path, bytes.Repeat([]byte("k"), size), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestMetadataIdentityPathFailureClasses(t *testing.T) {
	goodKey := writeKeyFile(t, 32)
	badChallenge := make([]byte, len("KSAUTH01")+32)
	goodChallenge := append([]byte("KSAUTH01"), make([]byte, 32)...)
	cases := []struct {
		name      string
		backend   func(t *testing.T) string
		keyFile   string
		principal bool
		retriable bool
	}{
		{name: "broker unreachable", backend: closedBackendAddr, keyFile: goodKey, principal: true, retriable: true},
		{name: "missing key file", backend: func(t *testing.T) string { return identityBackend(t, nil, false) }, keyFile: filepath.Join(t.TempDir(), "absent"), principal: true},
		{name: "short key", backend: func(t *testing.T) string { return identityBackend(t, nil, false) }, keyFile: writeKeyFile(t, 8), principal: true},
		{name: "no principal", backend: func(t *testing.T) string { return identityBackend(t, nil, false) }, keyFile: goodKey},
		{name: "bad challenge", backend: func(t *testing.T) string { return identityBackend(t, badChallenge, false) }, keyFile: goodKey, principal: true},
		{name: "garbage metadata response", backend: func(t *testing.T) string { return identityBackend(t, goodChallenge, true) }, keyFile: goodKey, principal: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			addr := tc.backend(t)
			p := lfsTestProxy(nil, time.Minute)
			p.setReady(true)
			p.backends = []string{addr}
			p.store = produceTestStore(t, "orders", addr)
			p.security = &proxySecurity{keyFile: tc.keyFile}
			p.advertisedHost, p.advertisedPort = "entry", 29092
			ctx := context.Background()
			if tc.principal {
				ctx = authn.WithPrincipal(ctx, "alice")
			}
			payload, header, _ := metadataFrame(t, metadataRequest(9, []kmsg.MetadataRequestTopic{{Topic: kmsg.StringPtr("orders")}}))
			pool := newConnPool(time.Second)
			defer pool.Close()
			pool.dial = p.dialBackend
			_, err := p.brokerMetadata(ctx, header, payload, pool)
			if err == nil {
				t.Fatal("expected failure")
			}
			if got := metadataBackendUnreachable(err); got != tc.retriable {
				t.Fatalf("retriable = %t, want %t: %v", got, tc.retriable, err)
			}
		})
	}
}
