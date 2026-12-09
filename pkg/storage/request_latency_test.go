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
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strconv"
	"testing"
	"time"
)

func TestS3RequestLatencyExcludesBodyTransfer(t *testing.T) {
	ctx, latency := s3RequestTimer(context.Background())
	trace := httptrace.ContextClientTrace(ctx)
	time.Sleep(30 * time.Millisecond)
	trace.WroteRequest(httptrace.WroteRequestInfo{})
	trace.GotFirstResponseByte()
	measured := latency()
	time.Sleep(30 * time.Millisecond)
	if got := latency(); got != measured {
		t.Fatalf("download time changed latency: %s to %s", measured, got)
	}
	if measured >= 30*time.Millisecond {
		t.Fatalf("upload time included: %s", measured)
	}
	trace.GetConn("retry.example:443")
	if latency() < 60*time.Millisecond {
		t.Fatal("failed retry did not fall back to elapsed time")
	}
	trace.WroteRequest(httptrace.WroteRequestInfo{})
	trace.GotFirstResponseByte()
	if latency() >= 30*time.Millisecond {
		t.Fatal("retry retained earlier transfer time")
	}
}

func TestS3RequestLatencyWithoutTrace(t *testing.T) {
	_, latency := s3RequestTimer(context.Background())
	if latency() <= 0 {
		t.Fatal("untraced operation did not use elapsed time")
	}
}

func TestS3RequestLatencyWithAWSDownload(t *testing.T) {
	const transfer = 100 * time.Millisecond
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "2")
		_, _ = w.Write([]byte("a"))
		w.(http.Flusher).Flush()
		time.Sleep(transfer)
		_, _ = w.Write([]byte("b"))
	}))
	defer server.Close()
	client, err := NewS3Client(context.Background(), S3Config{Bucket: "test", Region: "us-east-1", Endpoint: server.URL, ForcePathStyle: true, AccessKeyID: "test", SecretAccessKey: "test"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, latency := s3RequestTimer(context.Background())
	started := time.Now()
	body, err := client.DownloadSegment(ctx, "segment", nil)
	elapsed := time.Since(started)
	if err != nil || string(body) != "ab" {
		t.Fatalf("body %q, err %v", body, err)
	}
	if elapsed-latency() < transfer*9/10 {
		t.Fatalf("body transfer included: elapsed %s, latency %s", elapsed, latency())
	}
}

func TestS3RequestLatencyWithAWSLargeUpload(t *testing.T) {
	const transfer = 200 * time.Millisecond
	expectHeader := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		expectHeader <- r.Header.Get("Expect")
		var first [1]byte
		if _, err := io.ReadFull(r.Body, first[:]); err != nil {
			t.Error(err)
			return
		}
		time.Sleep(transfer)
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			t.Error(err)
			return
		}
		w.Header().Set("ETag", `"segment"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	client, err := NewS3Client(context.Background(), S3Config{Bucket: "test", Region: "us-east-1", Endpoint: server.URL, ForcePathStyle: true, AccessKeyID: "test", SecretAccessKey: "test"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, latency := s3RequestTimer(context.Background())
	started := time.Now()
	err = client.UploadSegment(ctx, "segment", bytes.Repeat([]byte("x"), 8<<20))
	elapsed := time.Since(started)
	if err != nil {
		t.Fatal(err)
	}
	expect := <-expectHeader
	if elapsed-latency() < transfer/2 {
		t.Fatalf("upload body transfer included: elapsed %s, latency %s, Expect=%q", elapsed, latency(), expect)
	}
	if expect != "" {
		t.Fatalf("unexpected interim-response header: Expect=%q", expect)
	}
}

func TestRestoreIndexRequestLatencyWithAWSDownload(t *testing.T) {
	const transfer = 100 * time.Millisecond
	artifact := indexRepairFixture(t)
	body := artifact.SegmentBytes
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		_, _ = w.Write(body[:1])
		w.(http.Flusher).Flush()
		time.Sleep(transfer)
		_, _ = w.Write(body[1:])
	}))
	defer server.Close()
	client, err := NewS3Client(context.Background(), S3Config{Bucket: "test", Region: "us-east-1", Endpoint: server.URL, ForcePathStyle: true, AccessKeyID: "test", SecretAccessKey: "test"})
	if err != nil {
		t.Fatal(err)
	}
	var measured time.Duration
	log := NewPartitionLog("default", "orders", 0, 5, client, nil, PartitionLogConfig{Segment: SegmentWriterConfig{IndexIntervalMessages: 1}}, nil, func(op string, latency time.Duration, err error) {
		if op != "download_segment_rebuild_index" || err != nil {
			t.Errorf("unexpected callback: %s %v", op, err)
		}
		measured = latency
	}, nil)
	started := time.Now()
	entries, _, _, err := log.restoreSegmentState(context.Background(), S3Object{Key: "segment", Size: int64(len(body))}, 5, 7)
	if err != nil || len(entries) == 0 {
		t.Fatalf("entries %v, err %v", entries, err)
	}
	if measured <= 0 || time.Since(started)-measured < transfer*9/10 {
		t.Fatalf("rebuild transfer included in latency: %s", measured)
	}
}
