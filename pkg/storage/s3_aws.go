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
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/KafScale/platform/v2/internal/s3env"
	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

type awsS3API interface {
	PutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	DeleteObject(ctx context.Context, params *s3.DeleteObjectInput, optFns ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
	HeadBucket(ctx context.Context, params *s3.HeadBucketInput, optFns ...func(*s3.Options)) (*s3.HeadBucketOutput, error)
	CreateBucket(ctx context.Context, params *s3.CreateBucketInput, optFns ...func(*s3.Options)) (*s3.CreateBucketOutput, error)
	ListObjectsV2(ctx context.Context, params *s3.ListObjectsV2Input, optFns ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
}

type awsS3Client struct {
	bucket string
	region string
	api    awsS3API
	kmsKey string
}

// NewS3Client returns an AWS-backed S3 client.
func NewS3Client(ctx context.Context, cfg S3Config) (S3Client, error) {
	if cfg.Bucket == "" {
		return nil, errors.New("s3 bucket required")
	}
	if cfg.Region == "" {
		return nil, errors.New("s3 region required")
	}

	loadOpts := []func(*config.LoadOptions) error{
		config.WithRegion(cfg.Region),
	}
	switch {
	case cfg.CredentialsDir != "":
		provider, err := s3env.FileCredentials(ctx, cfg.CredentialsDir)
		if err != nil {
			return nil, fmt.Errorf("load s3 credentials: %w", err)
		}
		loadOpts = append(loadOpts, config.WithCredentialsProvider(provider))
	case cfg.AccessKeyID != "" && cfg.SecretAccessKey != "":
		loadOpts = append(loadOpts, config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(cfg.AccessKeyID, cfg.SecretAccessKey, cfg.SessionToken)))
	}
	awsCfg, err := config.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return nil, fmt.Errorf("load aws config: %w", err)
	}

	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.Endpoint)
		}
		o.UsePathStyle = cfg.ForcePathStyle
		o.ContinueHeaderThresholdBytes = -1
		if cfg.MaxConnections > 0 {
			o.HTTPClient = awshttp.NewBuildableClient().WithTransportOptions(func(t *http.Transport) {
				t.MaxIdleConnsPerHost = cfg.MaxConnections
				t.MaxConnsPerHost = cfg.MaxConnections
			})
		}
	})

	return newAWSClientWithAPI(cfg.Bucket, cfg.Region, cfg.KMSKeyARN, client), nil
}

func newAWSClientWithAPI(bucket, region, kmsKey string, api awsS3API) S3Client {
	return &awsS3Client{
		bucket: bucket,
		region: region,
		api:    api,
		kmsKey: kmsKey,
	}
}

func (c *awsS3Client) EnsureBucket(ctx context.Context) error {
	if err := c.headBucket(ctx); err == nil {
		return nil
	} else if !errors.Is(err, errBucketMissing) {
		return err
	}

	input := &s3.CreateBucketInput{
		Bucket: aws.String(c.bucket),
	}
	if cfg := c.bucketLocationConfig(); cfg != nil {
		input.CreateBucketConfiguration = cfg
	}
	_, err := c.api.CreateBucket(ctx, input)
	if err != nil {
		var apiErr smithy.APIError
		if errors.As(err, &apiErr) {
			switch apiErr.ErrorCode() {
			case "BucketAlreadyOwnedByYou", "BucketAlreadyExists":
				return nil
			}
		}
		return fmt.Errorf("create bucket %s: %w", c.bucket, err)
	}
	return nil
}

var errBucketMissing = errors.New("bucket missing")

func (c *awsS3Client) CheckBucket(ctx context.Context) error {
	if err := c.headBucket(ctx); err != nil {
		if errors.Is(err, errBucketMissing) {
			return fmt.Errorf("bucket %s does not exist", c.bucket)
		}
		return err
	}
	return nil
}

func (c *awsS3Client) headBucket(ctx context.Context) error {
	_, err := c.api.HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(c.bucket),
	})
	if err == nil {
		return nil
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		if apiErr.ErrorCode() == "NotFound" || apiErr.ErrorCode() == "NoSuchBucket" {
			return errBucketMissing
		}
	}
	return fmt.Errorf("head bucket %s: %w", c.bucket, err)
}

func (c *awsS3Client) bucketLocationConfig() *types.CreateBucketConfiguration {
	if c.region == "" || c.region == "us-east-1" {
		return nil
	}
	constraint := types.BucketLocationConstraint(c.region)
	return &types.CreateBucketConfiguration{LocationConstraint: constraint}
}

func (c *awsS3Client) UploadSegment(ctx context.Context, key string, body []byte) error {
	return c.put(ctx, key, body, true, "")
}

var indexVerifyBackoff = []time.Duration{100 * time.Millisecond, 200 * time.Millisecond}

func (c *awsS3Client) UploadIndex(ctx context.Context, key string, body []byte) error {
	err := c.put(ctx, key, body, true, "")
	if !errors.Is(err, ErrPreconditionFailed) && !errors.Is(err, ErrConditionalConflict) {
		return err
	}
	retried := false
	for i := 0; i <= len(indexVerifyBackoff); i++ {
		existing, getErr := c.DownloadIndexObject(ctx, key)
		switch {
		case getErr == nil && bytes.Equal(existing.Body, body):
			return nil
		case getErr == nil:
			return fmt.Errorf("put object %s: index holds other bytes: %w", key, ErrPreconditionFailed)
		case errors.Is(getErr, ErrNotFound) && !retried:
			retried = true
			err = c.put(ctx, key, body, true, "")
			if err == nil {
				return nil
			}
			if !errors.Is(err, ErrPreconditionFailed) && !errors.Is(err, ErrConditionalConflict) {
				return err
			}
		}
		if i < len(indexVerifyBackoff) {
			select {
			case <-ctx.Done():
				return fmt.Errorf("put object %s: %w: %w", key, err, ctx.Err())
			case <-time.After(indexVerifyBackoff[i]):
			}
		}
	}
	return err
}

func (c *awsS3Client) UploadUnconditional(ctx context.Context, key string, body []byte) error {
	return c.put(ctx, key, body, false, "")
}

func (c *awsS3Client) DeleteSegment(ctx context.Context, key string) error {
	return c.deleteObject(ctx, key)
}

func (c *awsS3Client) DeleteIndex(ctx context.Context, key string) error {
	return c.deleteObject(ctx, key)
}

func (c *awsS3Client) UploadIndexIfAbsent(ctx context.Context, key string, body []byte) error {
	return c.put(ctx, key, body, true, "")
}

func (c *awsS3Client) UploadIndexIfMatch(ctx context.Context, key string, body []byte, etag string) error {
	if etag == "" {
		return fmt.Errorf("put object %s: empty ETag for a conditional replace", key)
	}
	return c.put(ctx, key, body, false, etag)
}

func (c *awsS3Client) DownloadIndexObject(ctx context.Context, key string) (IndexObject, error) {
	resp, err := c.api.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		if isNotFoundErr(err) {
			return IndexObject{}, fmt.Errorf("get object %s: %w", key, ErrNotFound)
		}
		return IndexObject{}, fmt.Errorf("get object %s: %w", key, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return IndexObject{}, fmt.Errorf("read body %s: %w", key, err)
	}
	obj := IndexObject{Body: data, ETag: aws.ToString(resp.ETag)}
	if resp.LastModified != nil {
		obj.LastModified = *resp.LastModified
	}
	return obj, nil
}

func (c *awsS3Client) put(ctx context.Context, key string, body []byte, ifAbsent bool, ifMatch string) error {
	input := &s3.PutObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
		Body:   bytes.NewReader(body),
	}
	if ifAbsent {
		input.IfNoneMatch = aws.String("*")
	}
	if ifMatch != "" {
		input.IfMatch = aws.String(ifMatch)
	}
	conditional := ifAbsent || ifMatch != ""
	if c.kmsKey != "" {
		input.ServerSideEncryption = types.ServerSideEncryptionAwsKms
		input.SSEKMSKeyId = aws.String(c.kmsKey)
	}
	_, err := c.api.PutObject(ctx, input)
	if err != nil {
		if isObjectLockedErr(err) {
			return fmt.Errorf("put object %s: %w: %w", key, ErrObjectLocked, err)
		}
		if cond := conditionalErr(err); conditional && cond != nil {
			return fmt.Errorf("put object %s: %w: %w", key, cond, err)
		}
		if isBucketMissingErr(err) {
			return fmt.Errorf("put object %s: bucket %s does not exist: %w", key, c.bucket, err)
		}
		return fmt.Errorf("put object %s: %w", key, err)
	}
	return nil
}

func (c *awsS3Client) deleteObject(ctx context.Context, key string) error {
	_, err := c.api.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		if isObjectLockedErr(err) {
			return fmt.Errorf("delete object %s: %w: %w", key, ErrObjectLocked, err)
		}
		return fmt.Errorf("delete object %s: %w", key, err)
	}
	return nil
}

func isObjectLockedErr(err error) bool {
	var apiErr smithy.APIError
	return errors.As(err, &apiErr) && apiErr.ErrorCode() == "ObjectLockedByBucketPolicy"
}

func isNotFoundErr(err error) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NoSuchKey", "NotFound":
			return true
		}
	}
	var respErr *awshttp.ResponseError
	if errors.As(err, &respErr) && respErr.HTTPStatusCode() == http.StatusNotFound {
		return true
	}
	return false
}

func conditionalErr(err error) error {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "PreconditionFailed":
			return ErrPreconditionFailed
		case "ConditionalRequestConflict":
			return ErrConditionalConflict
		case "NotImplemented":
			return ErrConditionUnsupported
		case "InvalidArgument", "InvalidRequest":
			return ErrConditionRejected
		}
	}
	var respErr *awshttp.ResponseError
	if errors.As(err, &respErr) {
		switch respErr.HTTPStatusCode() {
		case http.StatusPreconditionFailed:
			return ErrPreconditionFailed
		case http.StatusConflict:
			return ErrConditionalConflict
		case http.StatusNotImplemented:
			return ErrConditionUnsupported
		}
	}
	return nil
}

func isBucketMissingErr(err error) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NotFound", "NoSuchBucket":
			return true
		}
	}
	return false
}

func (c *awsS3Client) DownloadSegment(ctx context.Context, key string, rng *ByteRange) ([]byte, error) {
	input := &s3.GetObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	}
	if header := rng.headerValue(); header != nil {
		input.Range = header
	}
	resp, err := c.api.GetObject(ctx, input)
	if err != nil {
		return nil, fmt.Errorf("get object %s: %w", key, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read body %s: %w", key, err)
	}
	return data, nil
}

func (c *awsS3Client) DownloadIndex(ctx context.Context, key string) ([]byte, error) {
	input := &s3.GetObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	}
	resp, err := c.api.GetObject(ctx, input)
	if err != nil {
		if isNotFoundErr(err) {
			return nil, fmt.Errorf("get object %s: %w", key, ErrNotFound)
		}
		return nil, fmt.Errorf("get object %s: %w", key, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read body %s: %w", key, err)
	}
	return data, nil
}

func (c *awsS3Client) ListSegments(ctx context.Context, prefix string) ([]S3Object, error) {
	paginator := s3.NewListObjectsV2Paginator(c.api, &s3.ListObjectsV2Input{
		Bucket: aws.String(c.bucket),
		Prefix: aws.String(prefix),
	})
	out := make([]S3Object, 0)
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			if isBucketMissingErr(err) {
				return nil, fmt.Errorf("list objects %s: bucket %s does not exist: %w", prefix, c.bucket, err)
			}
			return nil, fmt.Errorf("list objects %s: %w", prefix, err)
		}
		for _, obj := range page.Contents {
			if obj.Key == nil {
				continue
			}
			size := int64(0)
			if obj.Size != nil {
				size = *obj.Size
			}
			out = append(out, S3Object{
				Key:  *obj.Key,
				Size: size,
			})
		}
	}
	return out, nil
}
