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
	"context"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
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
