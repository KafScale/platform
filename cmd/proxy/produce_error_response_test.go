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
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"os"
	"os/exec"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/pkg/metadata"
	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type wireReader struct {
	t   *testing.T
	b   []byte
	off int
}

func (r *wireReader) take(n int) []byte {
	r.t.Helper()
	if r.off+n > len(r.b) {
		r.t.Fatalf("response too short: need %d bytes at offset %d, have %d", n, r.off, len(r.b))
	}
	out := r.b[r.off : r.off+n]
	r.off += n
	return out
}

func (r *wireReader) int16() int16 { return int16(binary.BigEndian.Uint16(r.take(2))) }
func (r *wireReader) int32() int32 { return int32(binary.BigEndian.Uint32(r.take(4))) }
func (r *wireReader) int64() int64 { return int64(binary.BigEndian.Uint64(r.take(8))) }

func (r *wireReader) uvarint() uint64 {
	r.t.Helper()
	v, n := binary.Uvarint(r.b[r.off:])
	if n <= 0 {
		r.t.Fatalf("bad uvarint at offset %d", r.off)
	}
	r.off += n
	return v
}

func (r *wireReader) arrayLen(flexible bool) int {
	if flexible {
		return int(r.uvarint()) - 1
	}
	return int(r.int32())
}

func (r *wireReader) str(flexible bool) string {
	if flexible {
		return string(r.take(int(r.uvarint()) - 1))
	}
	return string(r.take(int(r.int16())))
}

func (r *wireReader) nullableStr(flexible bool) *string {
	var n int
	if flexible {
		n = int(r.uvarint()) - 1
	} else {
		n = int(r.int16())
	}
	if n < 0 {
		return nil
	}
	s := string(r.take(n))
	return &s
}

func (r *wireReader) noTags(where string) {
	r.t.Helper()
	if n := r.uvarint(); n != 0 {
		r.t.Fatalf("%s carries %d tagged fields, want none", where, n)
	}
}

type specPartition struct {
	partition      int32
	errorCode      int16
	baseOffset     int64
	logAppendTime  int64
	logStartOffset int64
	recordErrors   int
	errorMessage   *string
}

func decodeProduceResponseBySpec(t *testing.T, version int16, frame []byte) (int32, []specPartition, int32) {
	t.Helper()
	flexible := version >= 9
	r := &wireReader{t: t, b: frame}
	correlationID := r.int32()
	if flexible {
		r.noTags("response header")
	}
	var parts []specPartition
	topics := r.arrayLen(flexible)
	for i := 0; i < topics; i++ {
		_ = r.str(flexible)
		count := r.arrayLen(flexible)
		for j := 0; j < count; j++ {
			p := specPartition{logAppendTime: -1, logStartOffset: -1}
			p.partition = r.int32()
			p.errorCode = r.int16()
			p.baseOffset = r.int64()
			if version >= 2 {
				p.logAppendTime = r.int64()
			}
			if version >= 5 {
				p.logStartOffset = r.int64()
			}
			if version >= 8 {
				p.recordErrors = r.arrayLen(flexible)
				for k := 0; k < p.recordErrors; k++ {
					_ = r.int32()
					_ = r.nullableStr(flexible)
					if flexible {
						r.noTags("record error")
					}
				}
				p.errorMessage = r.nullableStr(flexible)
			}
			if flexible {
				r.noTags("partition response")
			}
			parts = append(parts, p)
		}
		if flexible {
			r.noTags("topic response")
		}
	}
	throttle := int32(-1)
	if version >= 1 {
		throttle = r.int32()
	}
	if flexible {
		r.noTags("produce response")
	}
	if r.off != len(frame) {
		t.Fatalf("v%d response has %d trailing bytes", version, len(frame)-r.off)
	}
	return correlationID, parts, throttle
}

type produceBackend struct {
	addr     string
	produces atomic.Int32
	records  atomic.Int32
}

func startProduceBackend(t *testing.T, topic string, dropFirst int32) *produceBackend {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b := &produceBackend{addr: ln.Addr().String()}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var conns []net.Conn
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { _ = conn.Close() }()
				for {
					frame, err := protocol.ReadFrame(conn)
					if err != nil {
						return
					}
					header, request, err := protocol.ParseRequest(frame.Payload)
					if err != nil {
						return
					}
					var resp kmsg.Response
					switch req := request.(type) {
					case *kmsg.InitProducerIDRequest:
						r := kmsg.NewPtrInitProducerIDResponse()
						r.ProducerID, r.ProducerEpoch = 7, 0
						resp = r
					case *kmsg.ProduceRequest:
						if b.produces.Add(1) <= dropFirst {
							return
						}
						r := kmsg.NewPtrProduceResponse()
						for _, tp := range req.Topics {
							rt := kmsg.NewProduceResponseTopic()
							rt.Topic = tp.Topic
							for _, part := range tp.Partitions {
								var batch kmsg.RecordBatch
								if err := batch.ReadFrom(part.Records); err == nil {
									b.records.Add(batch.NumRecords)
								}
								rp := kmsg.NewProduceResponseTopicPartition()
								rp.Partition = part.Partition
								rp.BaseOffset = int64(b.produces.Load())
								rt.Partitions = append(rt.Partitions, rp)
							}
							r.Topics = append(r.Topics, rt)
						}
						resp = r
					default:
						return
					}
					if err := protocol.WriteFrame(conn, protocol.EncodeResponse(header.CorrelationID, header.APIVersion, resp)); err != nil {
						return
					}
				}
			}()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		mu.Lock()
		for _, c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
		wg.Wait()
	})
	return b
}

func produceTestStore(t *testing.T, topic string, brokerAddr string) metadata.Store {
	t.Helper()
	return metadata.NewInMemoryStore(metadata.ClusterMetadata{
		Brokers: []protocol.MetadataBroker{brokerAt(t, 1, brokerAddr)},
		Topics: []protocol.MetadataTopic{{
			Topic:      kmsg.StringPtr(topic),
			TopicID:    metadata.TopicIDForName(topic),
			Partitions: []protocol.MetadataPartition{{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}}},
		}},
	})
}

func serveProxy(t *testing.T, p *proxy) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	host, portText, _ := net.SplitHostPort(ln.Addr().String())
	port, _ := strconv.Atoi(portText)
	p.advertisedHost, p.advertisedPort = host, int32(port)
	p.apiVersions = generateProxyApiVersions()
	p.setReady(true)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func() { defer wg.Done(); p.handleConnection(ctx, conn) }()
		}
	}()
	t.Cleanup(func() { cancel(); _ = ln.Close(); wg.Wait() })
	return ln.Addr().String()
}

func rawProduce(t *testing.T, p *proxy, version int16) []byte {
	t.Helper()
	server, client := net.Pipe()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); p.handleConnection(ctx, server) }()
	defer func() { _ = client.Close(); <-done }()
	_ = client.SetDeadline(time.Now().Add(10 * time.Second))
	req := kmsg.NewPtrProduceRequest()
	req.Version = version
	req.Acks = -1
	req.TimeoutMillis = 5000
	topic := kmsg.NewProduceRequestTopic()
	topic.Topic = "orders"
	for _, id := range []int32{0, 2} {
		part := kmsg.NewProduceRequestTopicPartition()
		part.Partition = id
		part.Records = []byte{0}
		topic.Partitions = append(topic.Partitions, part)
	}
	req.Topics = append(req.Topics, topic)
	if _, err := client.Write(kmsg.NewRequestFormatter(kmsg.FormatterClientID("spec")).AppendRequest(nil, req, 21)); err != nil {
		t.Fatal(err)
	}
	frame, err := protocol.ReadFrame(client)
	if err != nil {
		t.Fatal(err)
	}
	return frame.Payload
}

func TestProxyProduceErrorResponsesMatchTheKafkaLayoutForEveryVersion(t *testing.T) {
	cases := []struct {
		name string
		code int16
		prep func(t *testing.T, p *proxy)
	}{
		{"broker unreachable", protocol.NOT_LEADER_OR_FOLLOWER, func(t *testing.T, p *proxy) { p.backends = []string{closedBackendAddr(t)} }},
		{"broker dropped the request", protocol.REQUEST_TIMED_OUT, func(t *testing.T, p *proxy) {
			p.backends = []string{startProduceBackend(t, "orders", 1<<30).addr}
		}},
		{"proxy not ready", protocol.REQUEST_TIMED_OUT, func(t *testing.T, p *proxy) {
			p.backends = []string{closedBackendAddr(t)}
			p.setReady(false)
		}},
	}
	for _, tc := range cases {
		for version := int16(0); version <= 9; version++ {
			t.Run(fmt.Sprintf("%s/v%d", tc.name, version), func(t *testing.T) {
				p := lfsTestProxy(nil, time.Minute)
				p.setReady(true)
				tc.prep(t, p)
				frame := rawProduce(t, p, version)
				correlationID, parts, throttle := decodeProduceResponseBySpec(t, version, frame)
				if correlationID != 21 {
					t.Fatalf("correlation id %d", correlationID)
				}
				if version >= 1 && throttle != 0 {
					t.Fatalf("throttle_time_ms %d", throttle)
				}
				if len(parts) != 2 {
					t.Fatalf("got %d partitions, want 2", len(parts))
				}
				for i, part := range parts {
					want := specPartition{partition: []int32{0, 2}[i], errorCode: tc.code, baseOffset: -1, logAppendTime: -1, logStartOffset: -1}
					if part != want {
						t.Fatalf("partition %d: got %+v, want %+v", i, part, want)
					}
				}
				resp := kmsg.NewPtrProduceResponse()
				resp.SetVersion(version)
				body, ok := protocol.SkipResponseHeader(protocol.APIKeyProduce, version, frame)
				if !ok {
					t.Fatal("bad header")
				}
				if err := resp.ReadFrom(body); err != nil {
					t.Fatalf("kmsg decode: %v", err)
				}
				for _, part := range resp.Topics[0].Partitions {
					if part.CurrentLeader.LeaderID != -1 || part.CurrentLeader.LeaderEpoch != -1 || part.UnknownTags.Len() != 0 {
						t.Fatalf("leader hint written: %+v", part.CurrentLeader)
					}
				}
			})
		}
	}
}

func TestProxyProduceErrorPartitionHasNoLeaderTagAtV9AndV10(t *testing.T) {
	resp := &kmsg.ProduceResponse{}
	addErrorForAllPartitions(resp, makeProduceRequest(map[string][]int32{"warmup": {2}}), protocol.REQUEST_TIMED_OUT)
	want := []byte{0x02, 0x07, 'w', 'a', 'r', 'm', 'u', 'p', 0x02, 0, 0, 0, 2, 0, 7}
	want = append(want, bytes.Repeat([]byte{0xff}, 24)...)
	want = append(want, 0x01, 0x00, 0x00, 0x00, 0, 0, 0, 0, 0x00)
	for _, version := range []int16{9, 10} {
		resp.Version = version
		if got := resp.AppendTo(nil); !bytes.Equal(got, want) {
			t.Fatalf("v%d body\n got %x\nwant %x", version, got, want)
		}
	}
}

func TestProxyFetchErrorPartitionsUseKafkaDefaults(t *testing.T) {
	req := kmsg.NewPtrFetchRequest()
	topic := kmsg.NewFetchRequestTopic()
	topic.Topic = "orders"
	topic.Partitions = []kmsg.FetchRequestTopicPartition{{Partition: 3}}
	req.Topics = append(req.Topics, topic)
	for version := int16(4); version <= 13; version++ {
		resp := &kmsg.FetchResponse{Version: version}
		addFetchErrorForAllPartitions(resp, req, protocol.NOT_LEADER_OR_FOLLOWER)
		decoded := kmsg.NewPtrFetchResponse()
		decoded.SetVersion(version)
		if err := decoded.ReadFrom(resp.AppendTo(nil)); err != nil {
			t.Fatalf("v%d: %v", version, err)
		}
		part := decoded.Topics[0].Partitions[0]
		def := kmsg.NewFetchResponseTopicPartition()
		if part.ErrorCode != protocol.NOT_LEADER_OR_FOLLOWER || part.HighWatermark != -1 || part.LastStableOffset != -1 || part.LogStartOffset != -1 {
			t.Fatalf("v%d offsets: %+v", version, part)
		}
		if part.PreferredReadReplica != -1 || !reflect.DeepEqual(part.CurrentLeader, def.CurrentLeader) || !reflect.DeepEqual(part.DivergingEpoch, def.DivergingEpoch) || !reflect.DeepEqual(part.SnapshotID, def.SnapshotID) || part.UnknownTags.Len() != 0 {
			t.Fatalf("v%d writes a hint the proxy does not know: %+v", version, part)
		}
	}
}

func TestFranzGoProducerRetriesThroughTheProxyWhenABrokerDropsAProduce(t *testing.T) {
	backend := startProduceBackend(t, "orders", 1)
	p := lfsTestProxy(produceTestStore(t, "orders", backend.addr), time.Minute)
	addr := serveProxy(t, p)
	client, err := kgo.NewClient(
		kgo.SeedBrokers(addr), kgo.MetadataMinAge(10*time.Millisecond),
		kgo.DefaultProduceTopic("orders"),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.NoCompression()),
		kgo.RecordDeliveryTimeout(20*time.Second),
		kgo.RetryBackoffFn(func(int) time.Duration { return 10 * time.Millisecond }),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	result := client.ProduceSync(ctx, &kgo.Record{Key: []byte("k"), Value: []byte("v")})
	if err := result.FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}
	if got := backend.produces.Load(); got < 2 {
		t.Fatalf("broker saw %d produce requests, want the dropped one and a retry", got)
	}
	if got := backend.records.Load(); got != 1 {
		t.Fatalf("broker stored %d records, want 1", got)
	}
}

func TestKcatProducerSurvivesProxyProduceErrors(t *testing.T) {
	if os.Getenv("KAFSCALE_E2E") != "1" {
		t.Skip("set KAFSCALE_E2E=1 to run kcat against the proxy")
	}
	kcat, err := exec.LookPath("kcat")
	if err != nil {
		t.Skip("kcat is not installed")
	}
	backend := startProduceBackend(t, "orders", 1)
	p := lfsTestProxy(produceTestStore(t, "orders", backend.addr), time.Minute)
	addr := serveProxy(t, p)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, kcat, "-P", "-b", addr, "-t", "orders", "-p", "0", "-X", "acks=all", "-X", "message.timeout.ms=30000", "-X", "retry.backoff.ms=10")
	var input strings.Builder
	for i := 0; i < 50; i++ {
		fmt.Fprintf(&input, "record-%d\n", i)
	}
	cmd.Stdin = strings.NewReader(input.String())
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("kcat failed: %v\n%s", err, out)
	}
	if got := backend.produces.Load(); got < 2 {
		t.Fatalf("broker saw %d produce requests, want the dropped one and a retry", got)
	}
	if got := backend.records.Load(); got != 50 {
		t.Fatalf("broker stored %d records, want 50", got)
	}
}
