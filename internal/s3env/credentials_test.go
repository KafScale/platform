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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

func writeCreds(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, value := range files {
		tmp := filepath.Join(dir, "."+name)
		if err := os.WriteFile(tmp, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tmp, filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestFileCredentialsReadStandardAWSNamesWithSessionToken(t *testing.T) {
	dir := t.TempDir()
	writeCreds(t, dir, map[string]string{AWSAccessKey: "ak\n", AWSSecretKey: "sk", AWSSessionToken: "tok"})
	provider, err := FileCredentials(context.Background(), dir)
	if err != nil {
		t.Fatal(err)
	}
	creds, err := provider.Retrieve(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if creds.AccessKeyID != "ak" || creds.SecretAccessKey != "sk" || creds.SessionToken != "tok" {
		t.Fatalf("credentials = %q %q %q", creds.AccessKeyID, creds.SecretAccessKey, creds.SessionToken)
	}
}

func TestFileCredentialsPickUpRotatedSecretWithoutRestart(t *testing.T) {
	dir := t.TempDir()
	writeCreds(t, dir, map[string]string{KafscaleAccessKey: "old-ak", KafscaleSecretKey: "old-sk"})
	cache := aws.NewCredentialsCache(&fileProvider{dir: dir, now: time.Now, refresh: 20 * time.Millisecond}, func(o *aws.CredentialsCacheOptions) {
		o.ExpiryWindow = 0
	})
	first, err := cache.Retrieve(context.Background())
	if err != nil || first.AccessKeyID != "old-ak" {
		t.Fatalf("first = %q, %v", first.AccessKeyID, err)
	}
	writeCreds(t, dir, map[string]string{KafscaleAccessKey: "new-ak", KafscaleSecretKey: "new-sk", KafscaleSessionToken: "new-tok"})
	deadline := time.Now().Add(5 * time.Second)
	for {
		got, err := cache.Retrieve(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if got.AccessKeyID == "new-ak" {
			if got.SecretAccessKey != "new-sk" || got.SessionToken != "new-tok" {
				t.Fatalf("rotated credentials = %q %q", got.SecretAccessKey, got.SessionToken)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("rotated credentials were never read")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestFileCredentialsRefreshWithinAMinute(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	writeCreds(t, dir, map[string]string{AWSAccessKey: "ak", AWSSecretKey: "sk"})
	creds, err := (&fileProvider{dir: dir, now: func() time.Time { return now }, refresh: CredentialsRefresh}).Retrieve(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !creds.CanExpire || creds.Expires.Sub(now) > time.Minute {
		t.Fatalf("credentials must expire within a minute so rotation is picked up, got %v", creds.Expires)
	}
}

func TestFileCredentialsMissingKeys(t *testing.T) {
	dir := t.TempDir()
	writeCreds(t, dir, map[string]string{AWSAccessKey: "ak"})
	_, err := FileCredentials(context.Background(), dir)
	if err == nil || !strings.Contains(err.Error(), AWSSecretKey) || strings.Contains(err.Error(), "ak\"") {
		t.Fatalf("err = %v", err)
	}
	if _, err := FileCredentials(context.Background(), ""); err == nil {
		t.Fatal("empty directory must fail")
	}
}

func TestSelectCredentialsPrecedence(t *testing.T) {
	for _, tc := range []struct {
		name    string
		env     map[string]string
		ak, tok string
	}{
		{name: "kafscale pair wins", env: map[string]string{KafscaleAccessKey: "k", KafscaleSecretKey: "s", AWSAccessKey: "a", AWSSecretKey: "b", AWSSessionToken: "t"}, ak: "k", tok: "t"},
		{name: "explicit empty kafscale token", env: map[string]string{KafscaleAccessKey: "k", KafscaleSecretKey: "s", KafscaleSessionToken: "", AWSSessionToken: "t"}, ak: "k", tok: ""},
		{name: "aws pair", env: map[string]string{AWSAccessKey: "a", AWSSecretKey: "b", AWSSessionToken: "t"}, ak: "a", tok: "t"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ak, _, tok := SelectCredentials(func(k string) (string, bool) { v, ok := tc.env[k]; return v, ok })
			if ak != tc.ak || tok != tc.tok {
				t.Fatalf("got %q %q", ak, tok)
			}
		})
	}
}

func TestFileCredentialsReadThroughResolvedDataDir(t *testing.T) {
	dir := t.TempDir()
	current := filepath.Join(dir, "..2026_12_01_new")
	if err := os.Mkdir(current, 0o700); err != nil {
		t.Fatal(err)
	}
	writeCreds(t, current, map[string]string{AWSAccessKey: "new-ak", AWSSecretKey: "new-sk"})
	if err := os.Symlink(filepath.Base(current), filepath.Join(dir, "..data")); err != nil {
		t.Fatal(err)
	}
	writeCreds(t, dir, map[string]string{AWSAccessKey: "stale-ak", AWSSecretKey: "stale-sk"})
	creds, err := (&fileProvider{dir: dir, now: time.Now, refresh: CredentialsRefresh}).Retrieve(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if creds.AccessKeyID != "new-ak" || creds.SecretAccessKey != "new-sk" {
		t.Fatalf("credentials = %q %q, want both keys from the resolved ..data directory", creds.AccessKeyID, creds.SecretAccessKey)
	}
}

func TestFileCredentialsKeepLastGoodOnFailedRefresh(t *testing.T) {
	dir := t.TempDir()
	writeCreds(t, dir, map[string]string{AWSAccessKey: "key-id-1234", AWSSecretKey: "secret-5678"})
	var logs []string
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	p := &fileProvider{dir: dir, now: func() time.Time { return now }, refresh: CredentialsRefresh, logf: func(format string, args ...any) {
		logs = append(logs, fmt.Sprintf(format, args...))
	}}
	if _, err := p.Retrieve(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, AWSSecretKey)); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		now = now.Add(time.Minute)
		creds, err := p.Retrieve(context.Background())
		if err != nil || creds.AccessKeyID != "key-id-1234" || creds.SecretAccessKey != "secret-5678" {
			t.Fatalf("refresh %d: %q %v, want the last good credentials", i, creds.AccessKeyID, err)
		}
		if !creds.Expires.Equal(now.Add(CredentialsRefresh)) {
			t.Fatalf("kept credentials expire at %v", creds.Expires)
		}
	}
	if len(logs) != 1 {
		t.Fatalf("logs = %q, want exactly one line", logs)
	}
	if strings.Contains(logs[0], "key-id-1234") || strings.Contains(logs[0], "secret-5678") {
		t.Fatalf("log leaks a credential: %q", logs[0])
	}
}
