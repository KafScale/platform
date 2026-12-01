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

package checkpoint

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"path/filepath"
	"testing"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
)

func startEmbeddedEtcd(t *testing.T) *clientv3.Client {
	t.Helper()
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LogLevel = "error"
	cfg.LogOutputs = []string{filepath.Join(cfg.Dir, "etcd.log")}
	local := url.URL{Scheme: "http", Host: "127.0.0.1:0"}
	cfg.ListenClientUrls = []url.URL{local}
	cfg.AdvertiseClientUrls = []url.URL{local}
	cfg.ListenPeerUrls = []url.URL{local}
	cfg.AdvertisePeerUrls = []url.URL{local}
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)
	e, err := embed.StartEtcd(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.Close)
	<-e.Server.ReadyNotify()
	client, err := clientv3.New(clientv3.Config{Endpoints: []string{"http://" + e.Clients[0].Addr().String()}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func newTestEtcdStore(t *testing.T) *etcdStore {
	t.Helper()
	return &etcdStore{client: startEmbeddedEtcd(t), prefix: "processors", leaseTTLSeconds: 30}
}

func leaseOwner(t *testing.T, s *etcdStore, lease Lease) (string, int64) {
	t.Helper()
	resp, err := s.client.Get(context.Background(), s.leaseKey(lease.Topic, lease.Partition))
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Kvs) == 0 {
		return "", 0
	}
	var state leaseState
	if err := json.Unmarshal(resp.Kvs[0].Value, &state); err != nil {
		t.Fatal(err)
	}
	return state.OwnerID, resp.Kvs[0].Lease
}

func TestClaimLeaseReturnsErrLeaseHeld(t *testing.T) {
	s := newTestEtcdStore(t)
	ctx := context.Background()
	if _, err := s.ClaimLease(ctx, "orders", 0, "a"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimLease(ctx, "orders", 0, "b"); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("err = %v", err)
	}
}

func TestStaleReleaseKeepsNewHolderKey(t *testing.T) {
	s := newTestEtcdStore(t)
	ctx := context.Background()
	stale, err := s.ClaimLease(ctx, "orders", 0, "a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.client.Revoke(ctx, clientv3.LeaseID(stale.LeaseID)); err != nil {
		t.Fatal(err)
	}
	current, err := s.ClaimLease(ctx, "orders", 0, "b")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ReleaseLease(ctx, stale); err != nil {
		t.Fatal(err)
	}
	if owner, id := leaseOwner(t, s, current); owner != "b" || id != current.LeaseID {
		t.Fatalf("owner %q lease %d after stale release", owner, id)
	}
	if err := s.ReleaseLease(ctx, current); err != nil {
		t.Fatal(err)
	}
	if owner, _ := leaseOwner(t, s, current); owner != "" {
		t.Fatalf("key kept after release by holder: %q", owner)
	}
}

func TestStaleRenewDoesNotOverwriteNewHolder(t *testing.T) {
	s := newTestEtcdStore(t)
	ctx := context.Background()
	stale, err := s.ClaimLease(ctx, "orders", 0, "a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.client.Delete(ctx, s.leaseKey("orders", 0)); err != nil {
		t.Fatal(err)
	}
	current, err := s.ClaimLease(ctx, "orders", 0, "b")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RenewLease(ctx, stale); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("stale renew err = %v", err)
	}
	if owner, id := leaseOwner(t, s, current); owner != "b" || id != current.LeaseID {
		t.Fatalf("owner %q lease %d after stale renew", owner, id)
	}
	if err := s.RenewLease(ctx, current); err != nil {
		t.Fatalf("holder renew: %v", err)
	}
}

func TestStaleCommitOffsetIsRejected(t *testing.T) {
	s := newTestEtcdStore(t)
	ctx := context.Background()
	stale, err := s.ClaimLease(ctx, "orders", 0, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CommitOffset(ctx, stale, OffsetState{Topic: "orders", Offset: 5}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.client.Revoke(ctx, clientv3.LeaseID(stale.LeaseID)); err != nil {
		t.Fatal(err)
	}
	current, err := s.ClaimLease(ctx, "orders", 0, "b")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CommitOffset(ctx, stale, OffsetState{Topic: "orders", Offset: 9}); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("stale commit err = %v", err)
	}
	state, err := s.LoadOffset(ctx, "orders", 0)
	if err != nil || state.Offset != 5 {
		t.Fatalf("offset %d err %v", state.Offset, err)
	}
	if err := s.CommitOffset(ctx, current, OffsetState{Topic: "orders", Offset: 9}); err != nil {
		t.Fatal(err)
	}
}
