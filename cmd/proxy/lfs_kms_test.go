// Copyright 2025-2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/KafScale/platform/v2/pkg/lfs"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func TestLFSUploadsUseKMSKey(t *testing.T) {
	small := []byte("small payload")
	large := bytes.Repeat([]byte("x"), int(minMultipartChunkSize)+1)
	for _, key := range []string{"", "arn:aws:kms:us-east-1:111122223333:key/example"} {
		fs3 := newFakeS3()
		u := &s3Uploader{bucket: "bucket", region: "us-east-1", chunkSize: minMultipartChunkSize, kmsKeyARN: key, api: fs3}
		ctx := context.Background()
		if _, _, _, err := u.Upload(ctx, "upload-small", small, lfs.ChecksumSHA256); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := u.Upload(ctx, "upload-large", large, lfs.ChecksumSHA256); err != nil {
			t.Fatal(err)
		}
		if _, _, _, _, err := u.UploadStream(ctx, "stream-small", bytes.NewReader(small), 0, lfs.ChecksumSHA256); err != nil {
			t.Fatal(err)
		}
		if _, _, _, _, err := u.UploadStream(ctx, "stream-large", bytes.NewReader(large), 0, lfs.ChecksumSHA256); err != nil {
			t.Fatal(err)
		}
		if _, err := u.StartMultipartUpload(ctx, "session", "application/octet-stream"); err != nil {
			t.Fatal(err)
		}
		if len(fs3.putInputs) != 2 || len(fs3.createInputs) != 3 {
			t.Fatalf("puts %d, multipart creates %d", len(fs3.putInputs), len(fs3.createInputs))
		}
		check := func(name string, sse types.ServerSideEncryption, kmsKey *string) {
			t.Helper()
			if key == "" {
				if sse != "" || kmsKey != nil {
					t.Fatalf("%s without a key: %q %v", name, sse, kmsKey)
				}
				return
			}
			if sse != types.ServerSideEncryptionAwsKms || aws.ToString(kmsKey) != key {
				t.Fatalf("%s: %q %q", name, sse, aws.ToString(kmsKey))
			}
		}
		for _, input := range fs3.putInputs {
			check(aws.ToString(input.Key), input.ServerSideEncryption, input.SSEKMSKeyId)
		}
		for _, input := range fs3.createInputs {
			check(aws.ToString(input.Key), input.ServerSideEncryption, input.SSEKMSKeyId)
		}
	}
}

func TestInitLFSModuleReadsKMSKey(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer server.Close()
	for _, tc := range []struct{ env, want string }{
		{"", ""},
		{" \n", ""},
		{" arn:aws:kms:us-east-1:111122223333:key/example\n", "arn:aws:kms:us-east-1:111122223333:key/example"},
	} {
		t.Setenv("KAFSCALE_LFS_PROXY_S3_BUCKET", "test-kms-bucket")
		t.Setenv("KAFSCALE_LFS_PROXY_S3_REGION", "us-east-1")
		t.Setenv("KAFSCALE_LFS_PROXY_S3_ENDPOINT", server.URL)
		t.Setenv("KAFSCALE_LFS_PROXY_S3_KMS_ARN", tc.env)
		t.Setenv("KAFSCALE_LFS_PROXY_S3_ENSURE_BUCKET", "false")
		t.Setenv("KAFSCALE_LFS_TRACKER_ENABLED", "false")
		ctx, cancel := context.WithCancel(context.Background())
		module, err := initLFSModule(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		if module.s3Uploader.kmsKeyARN != tc.want {
			cancel()
			t.Fatalf("env %q: key %q, want %q", tc.env, module.s3Uploader.kmsKeyARN, tc.want)
		}
		cancel()
	}
}
