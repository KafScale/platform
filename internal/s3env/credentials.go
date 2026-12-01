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

package s3env

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

const (
	KafscaleAccessKey    = "KAFSCALE_S3_ACCESS_KEY"
	KafscaleSecretKey    = "KAFSCALE_S3_SECRET_KEY"
	KafscaleSessionToken = "KAFSCALE_S3_SESSION_TOKEN"
	AWSAccessKey         = "AWS_ACCESS_KEY_ID"
	AWSSecretKey         = "AWS_SECRET_ACCESS_KEY"
	AWSSessionToken      = "AWS_SESSION_TOKEN"

	CredentialsRefresh = time.Minute
)

func SelectCredentials(lookup func(string) (string, bool)) (accessKey, secretKey, sessionToken string) {
	value := func(key string) string {
		val, _ := lookup(key)
		return Trim(val)
	}
	kafscaleToken := func() string {
		if _, ok := lookup(KafscaleSessionToken); ok {
			return value(KafscaleSessionToken)
		}
		return value(AWSSessionToken)
	}
	switch {
	case value(KafscaleAccessKey) != "" && value(KafscaleSecretKey) != "":
		return value(KafscaleAccessKey), value(KafscaleSecretKey), kafscaleToken()
	case value(AWSAccessKey) != "" && value(AWSSecretKey) != "":
		return value(AWSAccessKey), value(AWSSecretKey), value(AWSSessionToken)
	default:
		return firstNonBlank(value(KafscaleAccessKey), value(AWSAccessKey)), firstNonBlank(value(KafscaleSecretKey), value(AWSSecretKey)), kafscaleToken()
	}
}

func firstNonBlank(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

type fileProvider struct {
	dir     string
	now     func() time.Time
	refresh time.Duration
	logf    func(format string, args ...any)

	mu       sync.Mutex
	lastGood *aws.Credentials
	warned   bool
}

func (p *fileProvider) read() (aws.Credentials, error) {
	dir := p.dir
	if resolved, err := filepath.EvalSymlinks(filepath.Join(p.dir, "..data")); err == nil {
		dir = resolved
	}
	values := map[string]string{}
	for _, key := range []string{KafscaleAccessKey, KafscaleSecretKey, KafscaleSessionToken, AWSAccessKey, AWSSecretKey, AWSSessionToken} {
		if raw, err := os.ReadFile(filepath.Join(dir, key)); err == nil {
			values[key] = string(raw)
		}
	}
	accessKey, secretKey, sessionToken := SelectCredentials(func(key string) (string, bool) {
		v, ok := values[key]
		return v, ok
	})
	if accessKey == "" || secretKey == "" {
		return aws.Credentials{}, fmt.Errorf("no S3 access key and secret key in %s; expected files %s and %s or %s and %s", p.dir, AWSAccessKey, AWSSecretKey, KafscaleAccessKey, KafscaleSecretKey)
	}
	return aws.Credentials{
		AccessKeyID:     accessKey,
		SecretAccessKey: secretKey,
		SessionToken:    sessionToken,
		Source:          "KafscaleCredentialsDir",
		CanExpire:       true,
		Expires:         p.now().Add(p.refresh),
	}, nil
}

func (p *fileProvider) Retrieve(context.Context) (aws.Credentials, error) {
	creds, err := p.read()
	p.mu.Lock()
	defer p.mu.Unlock()
	if err == nil {
		p.lastGood = &creds
		p.warned = false
		return creds, nil
	}
	if p.lastGood == nil {
		return aws.Credentials{}, err
	}
	if !p.warned {
		p.warned = true
		if p.logf != nil {
			p.logf("s3 credentials: reloading from %s failed, keeping the last good credentials: %v", p.dir, err)
		}
	}
	kept := *p.lastGood
	kept.Expires = p.now().Add(p.refresh)
	return kept, nil
}

func FileCredentials(ctx context.Context, dir string) (aws.CredentialsProvider, error) {
	if dir == "" {
		return nil, errors.New("credentials directory is empty")
	}
	cache := aws.NewCredentialsCache(&fileProvider{dir: dir, now: time.Now, refresh: CredentialsRefresh, logf: log.Printf}, func(o *aws.CredentialsCacheOptions) {
		o.ExpiryWindow = 0
	})
	if _, err := cache.Retrieve(ctx); err != nil {
		return nil, err
	}
	return cache, nil
}
