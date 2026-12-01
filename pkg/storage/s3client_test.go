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
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

type fakeS3 struct {
	putInputs    []*s3.PutObjectInput
	putBodies    [][]byte
	getInput     *s3.GetObjectInput
	getData      []byte
	getETag      *string
	getModified  *time.Time
	deleteKey    *string
	putErr       error
	deleteErr    error
	getErr       error
	getErrs      []error
	putErrs      []error
	headErr      error
	createErr    error
	listErr      error
	createCalled bool
}

func (f *fakeS3) PutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	f.putInputs = append(f.putInputs, params)
	body, err := io.ReadAll(params.Body)
	if err != nil {
		return nil, err
	}
	f.putBodies = append(f.putBodies, body)
	if len(f.putErrs) > 0 {
		err := f.putErrs[0]
		f.putErrs = f.putErrs[1:]
		return &s3.PutObjectOutput{}, err
	}
	return &s3.PutObjectOutput{}, f.putErr
}

func (f *fakeS3) GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	f.getInput = params
	if len(f.getErrs) > 0 {
		err := f.getErrs[0]
		f.getErrs = f.getErrs[1:]
		if err != nil {
			return nil, err
		}
	}
	if f.getErr != nil {
		return nil, f.getErr
	}
	return &s3.GetObjectOutput{
		Body:         io.NopCloser(bytes.NewReader(f.getData)),
		ETag:         f.getETag,
		LastModified: f.getModified,
	}, nil
}

func (f *fakeS3) DeleteObject(ctx context.Context, params *s3.DeleteObjectInput, optFns ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
	f.deleteKey = params.Key
	return &s3.DeleteObjectOutput{}, f.deleteErr
}

func (f *fakeS3) HeadBucket(ctx context.Context, params *s3.HeadBucketInput, optFns ...func(*s3.Options)) (*s3.HeadBucketOutput, error) {
	return &s3.HeadBucketOutput{}, f.headErr
}

func (f *fakeS3) CreateBucket(ctx context.Context, params *s3.CreateBucketInput, optFns ...func(*s3.Options)) (*s3.CreateBucketOutput, error) {
	f.createCalled = true
	return &s3.CreateBucketOutput{}, f.createErr
}

func (f *fakeS3) ListObjectsV2(ctx context.Context, params *s3.ListObjectsV2Input, optFns ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	return &s3.ListObjectsV2Output{}, f.listErr
}

func TestAWSS3Client_Upload(t *testing.T) {
	api := &fakeS3{}
	client := newAWSClientWithAPI("test-bucket", "us-east-1", "arn:kms", api)

	err := client.UploadSegment(context.Background(), "topic/0/segment-0", []byte("payload"))
	if err != nil {
		t.Fatalf("UploadSegment: %v", err)
	}
	if len(api.putInputs) != 1 {
		t.Fatalf("expected 1 put input got %d", len(api.putInputs))
	}
	input := api.putInputs[0]
	if aws.ToString(input.IfNoneMatch) != "*" {
		t.Fatal("segment upload must be conditional")
	}
	if *input.Bucket != "test-bucket" || *input.Key != "topic/0/segment-0" {
		t.Fatalf("bucket/key mismatch: %#v", input)
	}
	if input.ServerSideEncryption == "" || input.SSEKMSKeyId == nil || *input.SSEKMSKeyId != "arn:kms" {
		t.Fatalf("expected kms encryption: %#v", input)
	}
}

func TestAWSS3Client_Download(t *testing.T) {
	api := &fakeS3{getData: []byte("hello")}
	client := newAWSClientWithAPI("test-bucket", "us-east-1", "", api)

	rng := &ByteRange{Start: 0, End: 10}
	data, err := client.DownloadSegment(context.Background(), "topic/segment", rng)
	if err != nil {
		t.Fatalf("DownloadSegment: %v", err)
	}
	if string(data) != "hello" {
		t.Fatalf("unexpected data: %s", data)
	}
	if api.getInput == nil || api.getInput.Range == nil || *api.getInput.Range != "bytes=0-10" {
		t.Fatalf("range header missing: %#v", api.getInput)
	}
	if *api.getInput.Bucket != "test-bucket" {
		t.Fatalf("bucket mismatch: %s", aws.ToString(api.getInput.Bucket))
	}
}

func TestAWSS3Client_DownloadNoRange(t *testing.T) {
	api := &fakeS3{getData: []byte("fulldata")}
	client := newAWSClientWithAPI("test-bucket", "us-east-1", "", api)

	data, err := client.DownloadSegment(context.Background(), "key", nil)
	if err != nil {
		t.Fatalf("DownloadSegment: %v", err)
	}
	if string(data) != "fulldata" {
		t.Fatalf("unexpected data: %s", data)
	}
	if api.getInput.Range != nil {
		t.Fatal("expected nil range header")
	}
}

func TestAWSS3Client_DownloadError(t *testing.T) {
	api := &fakeS3{getErr: errors.New("access denied")}
	client := newAWSClientWithAPI("test-bucket", "us-east-1", "", api)

	_, err := client.DownloadSegment(context.Background(), "key", nil)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestAWSS3Client_DownloadIndex(t *testing.T) {
	api := &fakeS3{getData: []byte("index-data")}
	client := newAWSClientWithAPI("test-bucket", "us-east-1", "", api)

	data, err := client.DownloadIndex(context.Background(), "topic/index")
	if err != nil {
		t.Fatalf("DownloadIndex: %v", err)
	}
	if string(data) != "index-data" {
		t.Fatalf("unexpected data: %s", data)
	}
}

func TestAWSS3Client_DownloadIndexNotFound(t *testing.T) {
	api := &fakeS3{getErr: &fakeAPIError{code: "NoSuchKey"}}
	client := newAWSClientWithAPI("test-bucket", "us-east-1", "", api)

	_, err := client.DownloadIndex(context.Background(), "missing")
	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got: %v", err)
	}
}

func TestAWSS3Client_UploadIndex(t *testing.T) {
	api := &fakeS3{}
	client := newAWSClientWithAPI("test-bucket", "us-east-1", "", api)

	err := client.UploadIndex(context.Background(), "index/key", []byte("idx"))
	if err != nil {
		t.Fatalf("UploadIndex: %v", err)
	}
	if len(api.putInputs) != 1 {
		t.Fatalf("expected 1 put, got %d", len(api.putInputs))
	}
}

func TestAWSS3Client_UploadNoKMS(t *testing.T) {
	api := &fakeS3{}
	client := newAWSClientWithAPI("test-bucket", "us-east-1", "", api)

	err := client.UploadSegment(context.Background(), "key", []byte("data"))
	if err != nil {
		t.Fatalf("UploadSegment: %v", err)
	}
	if api.putInputs[0].SSEKMSKeyId != nil {
		t.Fatal("expected no KMS key when empty")
	}
}

func TestAWSS3Client_DeleteSegment(t *testing.T) {
	api := &fakeS3{}
	client := newAWSClientWithAPI("test-bucket", "us-east-1", "", api)

	if err := client.DeleteSegment(context.Background(), "topic/0/segment-0"); err != nil {
		t.Fatalf("DeleteSegment: %v", err)
	}
	if api.deleteKey == nil || *api.deleteKey != "topic/0/segment-0" {
		t.Fatalf("unexpected delete key: %v", api.deleteKey)
	}
}

func TestAWSS3Client_EnsureBucket(t *testing.T) {
	api := &fakeS3{}
	client := newAWSClientWithAPI("test-bucket", "us-east-1", "", api)

	err := client.EnsureBucket(context.Background())
	if err != nil {
		t.Fatalf("EnsureBucket: %v", err)
	}
}

func TestAWSS3Client_EnsureBucketAlreadyExists(t *testing.T) {
	api := &fakeS3{
		headErr:   &fakeAPIError{code: "NotFound"},
		createErr: &fakeAPIError{code: "BucketAlreadyOwnedByYou"},
	}
	client := newAWSClientWithAPI("test-bucket", "us-east-1", "", api)

	err := client.EnsureBucket(context.Background())
	if err != nil {
		t.Fatalf("EnsureBucket: %v", err)
	}
}

func TestBucketLocationConfig(t *testing.T) {
	c := &awsS3Client{region: "us-east-1"}
	if c.bucketLocationConfig() != nil {
		t.Fatal("us-east-1 should return nil config")
	}
	c2 := &awsS3Client{region: ""}
	if c2.bucketLocationConfig() != nil {
		t.Fatal("empty region should return nil config")
	}
	c3 := &awsS3Client{region: "eu-west-1"}
	cfg := c3.bucketLocationConfig()
	if cfg == nil {
		t.Fatal("non-us-east-1 should return config")
	}
}

func TestIsNotFoundErr(t *testing.T) {
	if isNotFoundErr(nil) {
		t.Fatal("nil should not be not-found")
	}
	if !isNotFoundErr(&fakeAPIError{code: "NoSuchKey"}) {
		t.Fatal("NoSuchKey should be not-found")
	}
	if !isNotFoundErr(&fakeAPIError{code: "NotFound"}) {
		t.Fatal("NotFound should be not-found")
	}
	if isNotFoundErr(errors.New("random error")) {
		t.Fatal("random error should not be not-found")
	}
}

func TestIsBucketMissingErr(t *testing.T) {
	if isBucketMissingErr(nil) {
		t.Fatal("nil should not be bucket-missing")
	}
	if !isBucketMissingErr(&fakeAPIError{code: "NoSuchBucket"}) {
		t.Fatal("NoSuchBucket should be bucket-missing")
	}
	if !isBucketMissingErr(&fakeAPIError{code: "NotFound"}) {
		t.Fatal("NotFound should be bucket-missing")
	}
	if isBucketMissingErr(errors.New("random error")) {
		t.Fatal("random error should not be bucket-missing")
	}
}

func TestByteRangeHeaderValue(t *testing.T) {
	br := &ByteRange{Start: 10, End: 20}
	val := br.headerValue()
	if val == nil || *val != "bytes=10-20" {
		t.Fatalf("expected bytes=10-20, got %v", val)
	}

	var nilBR *ByteRange
	if nilBR.headerValue() != nil {
		t.Fatal("nil ByteRange should return nil header")
	}
}

func TestNewS3ClientValidation(t *testing.T) {
	_, err := NewS3Client(context.Background(), S3Config{Bucket: "", Region: "us-east-1"})
	if err == nil {
		t.Fatal("expected error for empty bucket")
	}
	_, err = NewS3Client(context.Background(), S3Config{Bucket: "b", Region: ""})
	if err == nil {
		t.Fatal("expected error for empty region")
	}
}

// fakeAPIError implements smithy.APIError
type fakeAPIError struct {
	code string
}

func (e *fakeAPIError) Error() string                 { return e.code }
func (e *fakeAPIError) ErrorCode() string             { return e.code }
func (e *fakeAPIError) ErrorMessage() string          { return e.code }
func (e *fakeAPIError) ErrorFault() smithy.ErrorFault { return smithy.FaultUnknown }

func TestMemoryS3Client_EnsureBucket(t *testing.T) {
	m := NewMemoryS3Client()
	err := m.EnsureBucket(context.Background())
	if err != nil {
		t.Fatalf("EnsureBucket: %v", err)
	}
}

func TestMemoryS3Client_UploadAndDownload(t *testing.T) {
	m := NewMemoryS3Client()
	_ = m.UploadIndex(context.Background(), "idx/key", []byte("index"))

	data, err := m.DownloadIndex(context.Background(), "idx/key")
	if err != nil {
		t.Fatalf("DownloadIndex: %v", err)
	}
	if string(data) != "index" {
		t.Fatalf("unexpected index data: %s", data)
	}

	_, err = m.DownloadIndex(context.Background(), "missing")
	if err == nil {
		t.Fatal("expected error for missing index")
	}
}

func TestMemoryS3Client_DownloadSegmentRange(t *testing.T) {
	m := NewMemoryS3Client()
	_ = m.UploadSegment(context.Background(), "seg", []byte("0123456789"))

	// Full download
	data, err := m.DownloadSegment(context.Background(), "seg", nil)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "0123456789" {
		t.Fatalf("expected full data, got %s", data)
	}

	// Range download
	data, err = m.DownloadSegment(context.Background(), "seg", &ByteRange{Start: 2, End: 5})
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "2345" {
		t.Fatalf("expected '2345', got '%s'", data)
	}

	// Not found
	_, err = m.DownloadSegment(context.Background(), "missing", nil)
	if err == nil {
		t.Fatal("expected error for missing segment")
	}
}

func TestMemoryS3Client_ListSegments(t *testing.T) {
	m := NewMemoryS3Client()
	_ = m.UploadSegment(context.Background(), "topic/0/seg-0", []byte("a"))
	_ = m.UploadSegment(context.Background(), "topic/0/seg-1", []byte("bb"))
	_ = m.UploadSegment(context.Background(), "topic/1/seg-0", []byte("ccc"))

	objs, err := m.ListSegments(context.Background(), "topic/0/")
	if err != nil {
		t.Fatal(err)
	}
	if len(objs) != 2 {
		t.Fatalf("expected 2 objects, got %d", len(objs))
	}

	// Non-matching prefix
	objs, err = m.ListSegments(context.Background(), "other/")
	if err != nil {
		t.Fatal(err)
	}
	if len(objs) != 0 {
		t.Fatalf("expected 0 objects, got %d", len(objs))
	}
}

func TestMemoryS3Client_DeleteSegmentAndIndex(t *testing.T) {
	m := NewMemoryS3Client()
	_ = m.UploadSegment(context.Background(), "topic/0/seg-0", []byte("a"))
	_ = m.UploadIndex(context.Background(), "topic/0/seg-0.index", []byte("idx"))

	if err := m.DeleteSegment(context.Background(), "topic/0/seg-0"); err != nil {
		t.Fatalf("DeleteSegment: %v", err)
	}
	if err := m.DeleteIndex(context.Background(), "topic/0/seg-0.index"); err != nil {
		t.Fatalf("DeleteIndex: %v", err)
	}
	if _, err := m.DownloadSegment(context.Background(), "topic/0/seg-0", nil); err == nil {
		t.Fatal("expected deleted segment to be missing")
	}
	if _, err := m.DownloadIndex(context.Background(), "topic/0/seg-0.index"); err == nil {
		t.Fatal("expected deleted index to be missing")
	}
}

func TestAWSS3ClientCheckBucket(t *testing.T) {
	ctx := context.Background()
	ok := &awsS3Client{bucket: "b", api: &fakeS3{}}
	if err := ok.CheckBucket(ctx); err != nil {
		t.Fatalf("CheckBucket: %v", err)
	}
	missing := &fakeS3{headErr: &fakeAPIError{code: "NoSuchBucket"}}
	c := &awsS3Client{bucket: "b", api: missing}
	if err := c.CheckBucket(ctx); err == nil || !strings.Contains(err.Error(), "bucket b does not exist") {
		t.Fatalf("expected missing bucket error, got %v", err)
	}
	if missing.createCalled {
		t.Fatal("CheckBucket created the bucket")
	}
	denied := &awsS3Client{bucket: "b", api: &fakeS3{headErr: &fakeAPIError{code: "Forbidden"}}}
	if err := denied.CheckBucket(ctx); err == nil || !strings.Contains(err.Error(), "head bucket b") {
		t.Fatalf("expected head error, got %v", err)
	}
}

func TestAWSUploadIndexIfAbsent(t *testing.T) {
	api := &fakeS3{}
	client := newAWSClientWithAPI("test-bucket", "us-east-1", "", api).(ConditionalIndexWriter)
	if err := client.UploadIndexIfAbsent(context.Background(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if got := aws.ToString(api.putInputs[0].IfNoneMatch); got != "*" {
		t.Fatalf("IfNoneMatch %q", got)
	}
	for code, want := range map[string]error{"PreconditionFailed": ErrPreconditionFailed, "ConditionalRequestConflict": ErrConditionalConflict} {
		api.putErr = &fakeAPIError{code: code}
		if err := client.UploadIndexIfAbsent(context.Background(), "k", []byte("v")); !errors.Is(err, want) {
			t.Fatalf("%s gave %v", code, err)
		}
	}
	for status, want := range map[int]error{http.StatusPreconditionFailed: ErrPreconditionFailed, http.StatusConflict: ErrConditionalConflict} {
		api.putErr = &awshttp.ResponseError{ResponseError: &smithyhttp.ResponseError{Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status}}, Err: errors.New("status")}}
		if err := client.UploadIndexIfAbsent(context.Background(), "k", []byte("v")); !errors.Is(err, want) {
			t.Fatalf("status %d gave %v", status, err)
		}
	}
	api.putErr = errors.New("connection reset")
	if err := client.UploadIndexIfAbsent(context.Background(), "k", []byte("v")); err == nil || errors.Is(err, ErrPreconditionFailed) || errors.Is(err, ErrConditionalConflict) {
		t.Fatalf("network error gave %v", err)
	}
}

func TestAWSUploadIndexDoesNotOverwrite(t *testing.T) {
	api := &fakeS3{}
	client := newAWSClientWithAPI("test-bucket", "us-east-1", "", api)
	if err := client.UploadIndex(context.Background(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if got := aws.ToString(api.putInputs[0].IfNoneMatch); got != "*" {
		t.Fatalf("index write IfNoneMatch = %q, want *", got)
	}
	api.putErr = &fakeAPIError{code: "PreconditionFailed"}
	api.getData = []byte("other")
	if err := client.UploadIndex(context.Background(), "k", []byte("v")); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("existing index gave %v, want ErrPreconditionFailed", err)
	}
	api.getData = []byte("v")
	if err := client.UploadIndex(context.Background(), "k", []byte("v")); err != nil {
		t.Fatalf("a retried write that finds its own bytes must succeed, got %v", err)
	}
	oldBackoff := indexVerifyBackoff
	t.Cleanup(func() { indexVerifyBackoff = oldBackoff })
	indexVerifyBackoff = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
	api.getErrs = []error{errors.New("slow down")}
	if err := client.UploadIndex(context.Background(), "k", []byte("v")); err != nil {
		t.Fatalf("GET failing once and then returning the same bytes gave %v", err)
	}
	api.putErr = &fakeAPIError{code: "ConditionalRequestConflict"}
	if err := client.UploadIndex(context.Background(), "k", []byte("v")); err != nil {
		t.Fatalf("409 followed by the same bytes gave %v", err)
	}
	api.getData = []byte("other")
	if err := client.UploadIndex(context.Background(), "k", []byte("v")); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("409 followed by other bytes gave %v, want ErrPreconditionFailed", err)
	}
	api.putErr = nil
	api.putErrs = []error{&fakeAPIError{code: "PreconditionFailed"}}
	api.getErrs = []error{&fakeAPIError{code: "NoSuchKey"}}
	puts := len(api.putInputs)
	if err := client.UploadIndex(context.Background(), "k", []byte("v")); err != nil {
		t.Fatalf("412 then 404 must retry the conditional put once, got %v", err)
	}
	if got := len(api.putInputs) - puts; got != 2 {
		t.Fatalf("puts = %d, want 2", got)
	}
	api.putErr = &fakeAPIError{code: "PreconditionFailed"}
	api.getErr = errors.New("get denied")
	if err := client.UploadIndex(context.Background(), "k", []byte("v")); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("unreadable existing index gave %v, want ErrPreconditionFailed", err)
	}
	api.getErr = nil
	m := NewMemoryS3Client()
	if err := m.UploadIndex(context.Background(), "k", []byte("a")); err != nil {
		t.Fatal(err)
	}
	if err := m.UploadIndex(context.Background(), "k", []byte("a")); err != nil {
		t.Fatalf("memory retry with the same bytes gave %v", err)
	}
	if err := m.UploadIndex(context.Background(), "k", []byte("b")); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("memory second index write gave %v", err)
	}
	if data, _ := m.DownloadIndex(context.Background(), "k"); string(data) != "a" {
		t.Fatalf("memory index overwritten with %s", data)
	}
}

func TestAWSObjectLockedByBucketPolicyHasItsOwnError(t *testing.T) {
	api := &fakeS3{}
	client := newAWSClientWithAPI("test-bucket", "us-east-1", "", api)
	api.putErr = &fakeAPIError{code: "ObjectLockedByBucketPolicy"}
	for name, put := range map[string]func() error{
		"segment": func() error { return client.UploadSegment(context.Background(), "k", []byte("v")) },
		"index":   func() error { return client.UploadIndex(context.Background(), "k", []byte("v")) },
	} {
		err := put()
		if !errors.Is(err, ErrObjectLocked) || errors.Is(err, ErrConditionUnsupported) || errors.Is(err, ErrPreconditionFailed) {
			t.Fatalf("%s put gave %v, want only ErrObjectLocked", name, err)
		}
	}
	api.deleteErr = &fakeAPIError{code: "ObjectLockedByBucketPolicy"}
	if err := client.DeleteSegment(context.Background(), "k"); !errors.Is(err, ErrObjectLocked) {
		t.Fatalf("delete gave %v, want ErrObjectLocked", err)
	}
	api.deleteErr = &fakeAPIError{code: "AccessDenied"}
	if err := client.DeleteIndex(context.Background(), "k"); err == nil || errors.Is(err, ErrObjectLocked) {
		t.Fatalf("AccessDenied delete gave %v", err)
	}
}

func TestAWSConditionalPutUnsupported(t *testing.T) {
	api := &fakeS3{}
	client := newAWSClientWithAPI("test-bucket", "us-east-1", "", api)
	for _, code := range []string{"NotImplemented", "InvalidArgument", "InvalidRequest"} {
		api.putErr = &fakeAPIError{code: code}
		err := client.UploadSegment(context.Background(), "k", []byte("v"))
		if !errors.Is(err, ErrConditionUnsupported) {
			t.Fatalf("%s gave %v", code, err)
		}
		if code == "NotImplemented" {
			if errors.Is(err, ErrConditionRejected) {
				t.Fatalf("%s also mapped to ErrConditionRejected: %v", code, err)
			}
		} else if !errors.Is(err, ErrConditionRejected) {
			t.Fatalf("%s gave %v, want ErrConditionRejected", code, err)
		}
		if err := client.UploadIndex(context.Background(), "k", []byte("v")); !errors.Is(err, ErrConditionUnsupported) {
			t.Fatalf("index put with %s gave %v", code, err)
		}
	}
	api.putErr = &awshttp.ResponseError{ResponseError: &smithyhttp.ResponseError{Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusNotImplemented}}, Err: errors.New("status")}}
	if err := client.UploadSegment(context.Background(), "k", []byte("v")); !errors.Is(err, ErrConditionUnsupported) || errors.Is(err, ErrConditionRejected) {
		t.Fatalf("status 501 gave %v", err)
	}
	api.putErr = &awshttp.ResponseError{ResponseError: &smithyhttp.ResponseError{Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusServiceUnavailable}}, Err: errors.New("status")}}
	if err := client.UploadSegment(context.Background(), "k", []byte("v")); err == nil || errors.Is(err, ErrConditionUnsupported) {
		t.Fatalf("status 503 gave %v", err)
	}
}

func TestMemoryUploadIndexIfAbsent(t *testing.T) {
	m := NewMemoryS3Client()
	ctx := context.Background()
	if err := m.UploadIndexIfAbsent(ctx, "k", []byte("a")); err != nil {
		t.Fatal(err)
	}
	if err := m.UploadIndexIfAbsent(ctx, "k", []byte("b")); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("second put %v", err)
	}
	if data, _ := m.DownloadIndex(ctx, "k"); string(data) != "a" {
		t.Fatalf("overwritten with %s", data)
	}
}

func TestAWSUploadIndexIfMatch(t *testing.T) {
	ctx := context.Background()
	modified := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	api := &fakeS3{getData: []byte("v"), getETag: aws.String(`"abc"`), getModified: &modified}
	client := newAWSClientWithAPI("test-bucket", "us-east-1", "", api).(ConditionalIndexReplacer)
	obj, err := client.DownloadIndexObject(ctx, "k")
	if err != nil || string(obj.Body) != "v" || obj.ETag != `"abc"` || !obj.LastModified.Equal(modified) {
		t.Fatalf("object %+v %v", obj, err)
	}
	if err := client.UploadIndexIfMatch(ctx, "k", []byte("w"), obj.ETag); err != nil {
		t.Fatal(err)
	}
	put := api.putInputs[len(api.putInputs)-1]
	if aws.ToString(put.IfMatch) != `"abc"` || put.IfNoneMatch != nil {
		t.Fatalf("IfMatch %q IfNoneMatch %v", aws.ToString(put.IfMatch), put.IfNoneMatch)
	}
	if err := client.UploadIndexIfMatch(ctx, "k", []byte("w"), ""); err == nil {
		t.Fatal("empty ETag accepted")
	}
	api.putErr = &fakeAPIError{code: "PreconditionFailed"}
	if err := client.UploadIndexIfMatch(ctx, "k", []byte("w"), `"abc"`); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("stale ETag gave %v", err)
	}
	api.getErr = &fakeAPIError{code: "NoSuchKey"}
	if _, err := client.DownloadIndexObject(ctx, "k"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing object gave %v", err)
	}
}

func TestMemoryUploadIndexIfMatch(t *testing.T) {
	m := NewMemoryS3Client()
	ctx := context.Background()
	if err := m.UploadIndexIfMatch(ctx, "k", []byte("a"), `"x"`); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("missing key gave %v", err)
	}
	if err := m.UploadIndexIfAbsent(ctx, "k", []byte("a")); err != nil {
		t.Fatal(err)
	}
	obj, err := m.DownloadIndexObject(ctx, "k")
	if err != nil || obj.ETag == "" || obj.LastModified.IsZero() {
		t.Fatalf("object %+v %v", obj, err)
	}
	if err := m.UploadIndexIfMatch(ctx, "k", []byte("b"), `"stale"`); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("stale ETag gave %v", err)
	}
	if err := m.UploadIndexIfMatch(ctx, "k", []byte("b"), obj.ETag); err != nil {
		t.Fatal(err)
	}
	if err := m.UploadIndexIfMatch(ctx, "k", []byte("c"), obj.ETag); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("reused ETag gave %v", err)
	}
	if err := m.DeleteIndex(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.DownloadIndexObject(ctx, "k"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted key gave %v", err)
	}
}

func TestAWSS3ClientPutSendsFullBody(t *testing.T) {
	api := &fakeS3{}
	client := newAWSClientWithAPI("test-bucket", "us-east-1", "", api)
	payload := bytes.Repeat([]byte("k"), 4096)
	if err := client.UploadSegment(context.Background(), "topic/0/segment-0.kfs", payload); err != nil {
		t.Fatalf("UploadSegment: %v", err)
	}
	if len(api.putBodies) != 1 || !bytes.Equal(api.putBodies[0], payload) {
		t.Fatalf("expected one put with %d bytes, got %d puts", len(payload), len(api.putBodies))
	}
}

func TestAWSS3ClientPutMissingBucketDoesNotCreateOrRetry(t *testing.T) {
	for _, code := range []string{"NoSuchBucket", "NotFound"} {
		t.Run(code, func(t *testing.T) {
			api := &fakeS3{putErr: &fakeAPIError{code: code}}
			client := newAWSClientWithAPI("missing-bucket", "us-east-1", "", api)
			uploads := map[string]func() error{
				"segment": func() error { return client.UploadSegment(context.Background(), "t/0/s.kfs", []byte("payload")) },
				"index":   func() error { return client.UploadIndex(context.Background(), "t/0/s.index", []byte("payload")) },
			}
			for name, upload := range uploads {
				api.putInputs, api.putBodies = nil, nil
				err := upload()
				if err == nil || !strings.Contains(err.Error(), "bucket missing-bucket does not exist") {
					t.Fatalf("%s: expected missing bucket error, got %v", name, err)
				}
				if len(api.putInputs) != 1 {
					t.Fatalf("%s: expected exactly one put, got %d", name, len(api.putInputs))
				}
				if api.createCalled {
					t.Fatalf("%s: upload must not create the bucket", name)
				}
			}
		})
	}
}

func TestAWSS3ClientConditionalPutMissingBucket(t *testing.T) {
	api := &fakeS3{putErr: &fakeAPIError{code: "NoSuchBucket"}}
	client := newAWSClientWithAPI("missing-bucket", "us-east-1", "", api)
	err := client.UploadSegment(context.Background(), "t/0/s.kfs", []byte("payload"))
	if errors.Is(err, ErrPreconditionFailed) || errors.Is(err, ErrConditionUnsupported) {
		t.Fatalf("missing bucket must not look like a conditional write failure: %v", err)
	}
}

func TestAWSS3ClientListSegmentsMissingBucketDoesNotCreate(t *testing.T) {
	api := &fakeS3{listErr: &fakeAPIError{code: "NoSuchBucket"}}
	client := newAWSClientWithAPI("missing-bucket", "us-east-1", "", api)
	objects, err := client.ListSegments(context.Background(), "default/orders/")
	if err == nil || !strings.Contains(err.Error(), "bucket missing-bucket does not exist") {
		t.Fatalf("expected missing bucket error, got %v", err)
	}
	if objects != nil {
		t.Fatalf("expected no objects, got %v", objects)
	}
	if api.createCalled {
		t.Fatal("listing must not create the bucket")
	}
}

func TestNewS3ClientUsesCredentialsDir(t *testing.T) {
	dir := t.TempDir()
	for name, value := range map[string]string{"AWS_ACCESS_KEY_ID": "dir-ak", "AWS_SECRET_ACCESS_KEY": "dir-sk", "AWS_SESSION_TOKEN": "dir-token"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	var auth, token string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth, token = r.Header.Get("Authorization"), r.Header.Get("X-Amz-Security-Token")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	client, err := NewS3Client(context.Background(), S3Config{Bucket: "b", Region: "us-east-1", Endpoint: srv.URL, ForcePathStyle: true, AccessKeyID: "static-ak", SecretAccessKey: "static-sk", CredentialsDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.EnsureBucket(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(auth, "Credential=dir-ak/") || token != "dir-token" {
		t.Fatalf("request signed with auth=%q token=%q, want the credentials dir", auth, token)
	}
	if _, err := NewS3Client(context.Background(), S3Config{Bucket: "b", Region: "us-east-1", CredentialsDir: t.TempDir()}); err == nil {
		t.Fatal("an empty credentials dir must fail at startup")
	}
}

func TestAWSUploadUnconditionalSendsNoCondition(t *testing.T) {
	api := &fakeS3{}
	var client S3Client = newAWSClientWithAPI("test-bucket", "us-east-1", "", api)
	w, ok := client.(UnconditionalWriter)
	if !ok {
		t.Fatal("AWS client must implement UnconditionalWriter")
	}
	if err := w.UploadUnconditional(context.Background(), "k", []byte("ok")); err != nil {
		t.Fatal(err)
	}
	if in := api.putInputs[0]; in.IfNoneMatch != nil || in.IfMatch != nil {
		t.Fatalf("unconditional put sent IfNoneMatch=%v IfMatch=%v", aws.ToString(in.IfNoneMatch), aws.ToString(in.IfMatch))
	}
}
