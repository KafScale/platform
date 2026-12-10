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

package storage

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestNewS3ClientDisablesExpectContinue(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	client, err := NewS3Client(context.Background(), S3Config{Bucket: "b", Region: "us-east-1", Endpoint: "http://127.0.0.1:9"})
	if err != nil {
		t.Fatal(err)
	}
	awsClient, ok := client.(*awsS3Client)
	if !ok {
		t.Fatalf("client is %T", client)
	}
	api, ok := awsClient.api.(*s3.Client)
	if !ok {
		t.Fatalf("api is %T", awsClient.api)
	}
	if got := api.Options().ContinueHeaderThresholdBytes; got != -1 {
		t.Fatalf("threshold = %d, want -1", got)
	}
}
