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

package operator

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	"github.com/KafScale/platform/v2/pkg/storage"
)

func TestVerifySnapshotS3AccessSkipPreflight(t *testing.T) {
	t.Setenv(operatorEtcdSnapshotSkipPreflightEnv, "1")
	scheme := testScheme(t)
	cluster := &kafscalev1.KafscaleCluster{}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster).Build()
	r := &ClusterReconciler{
		Client: c,
		Scheme: scheme,
	}

	if err := r.verifySnapshotS3Access(context.Background(), cluster, EtcdResolution{Managed: true}); err != nil {
		t.Fatalf("expected skip preflight to bypass snapshot checks: %v", err)
	}
}

type probeRecordingS3 struct {
	*storage.MemoryS3Client
	uploads   []string
	deletes   []string
	ensures   int
	uploadErr error
	deleteErr error
}

func (p *probeRecordingS3) UploadUnconditional(ctx context.Context, key string, body []byte) error {
	p.uploads = append(p.uploads, key)
	if p.uploadErr != nil {
		return p.uploadErr
	}
	return p.MemoryS3Client.UploadUnconditional(ctx, key, body)
}

func (p *probeRecordingS3) UploadIndex(ctx context.Context, key string, body []byte) error {
	return fmt.Errorf("index %s: %w", key, storage.ErrConditionUnsupported)
}

func (p *probeRecordingS3) UploadSegment(ctx context.Context, key string, body []byte) error {
	return errors.New("snapshot access probe must not use conditional segment uploads")
}

func (p *probeRecordingS3) DeleteIndex(ctx context.Context, key string) error {
	p.deletes = append(p.deletes, key)
	if p.deleteErr != nil {
		return p.deleteErr
	}
	return p.MemoryS3Client.DeleteIndex(ctx, key)
}

func (p *probeRecordingS3) EnsureBucket(ctx context.Context) error {
	p.ensures++
	return nil
}

type snapshotAccessHarness struct {
	r       *ClusterReconciler
	s3      *probeRecordingS3
	configs []storage.S3Config
	now     time.Time
	cluster *kafscalev1.KafscaleCluster
	secret  *corev1.Secret
}

func newSnapshotAccessHarness(t *testing.T) *snapshotAccessHarness {
	t.Helper()
	for _, key := range []string{operatorEtcdSnapshotSkipPreflightEnv, operatorEtcdSnapshotBucketEnv, operatorEtcdSnapshotPrefixEnv, operatorEtcdSnapshotEndpointEnv, operatorEtcdSnapshotCreateBucketEnv} {
		t.Setenv(key, "")
	}
	cluster := testCluster("demo", nil)
	cluster.Spec.S3.Endpoint = "https://account.r2.cloudflarestorage.com"
	cluster.Spec.S3.CredentialsSecretRef = "s3-creds"
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "s3-creds", Namespace: "default"},
		Data:       map[string][]byte{"AWS_ACCESS_KEY_ID": []byte("ak"), "AWS_SECRET_ACCESS_KEY": []byte("sk")},
	}
	scheme := testScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(cluster).WithObjects(cluster, secret).Build()
	h := &snapshotAccessHarness{
		s3:      &probeRecordingS3{MemoryS3Client: storage.NewMemoryS3Client()},
		now:     time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC),
		cluster: cluster,
		secret:  secret,
	}
	h.r = &ClusterReconciler{
		Client: c,
		Scheme: scheme,
		snapshotAccess: &snapshotAccessCache{
			now: func() time.Time { return h.now },
			newClient: func(_ context.Context, cfg storage.S3Config) (storage.S3Client, error) {
				h.configs = append(h.configs, cfg)
				return h.s3, nil
			},
		},
	}
	return h
}

func (h *snapshotAccessHarness) verify(t *testing.T) error {
	t.Helper()
	return h.r.verifySnapshotS3Access(context.Background(), h.cluster, EtcdResolution{Managed: true})
}

func TestVerifySnapshotS3AccessUsesClusterBucketAndDeletesUniqueProbe(t *testing.T) {
	h := newSnapshotAccessHarness(t)
	if err := h.verify(t); err != nil {
		t.Fatalf("verify: %v", err)
	}
	if len(h.configs) != 1 {
		t.Fatalf("expected one S3 client, got %d", len(h.configs))
	}
	cfg := h.configs[0]
	if cfg.Bucket != "bucket" || cfg.Endpoint != h.cluster.Spec.S3.Endpoint || !cfg.ForcePathStyle || cfg.AccessKeyID != "ak" || cfg.SecretAccessKey != "sk" {
		t.Fatalf("snapshot check must use the cluster S3 target, got bucket=%q endpoint=%q pathStyle=%v", cfg.Bucket, cfg.Endpoint, cfg.ForcePathStyle)
	}
	wantKey := regexp.MustCompile(`^_kafscale/etcd-snapshots/default/demo/health/access-probe-[a-z2-7]{26}\.txt$`)
	if len(h.s3.uploads) != 1 || !wantKey.MatchString(h.s3.uploads[0]) {
		t.Fatalf("probe uploads = %v, want one key matching %s", h.s3.uploads, wantKey)
	}
	if len(h.s3.deletes) != 1 || h.s3.deletes[0] != h.s3.uploads[0] {
		t.Fatalf("probe deletes = %v, want [%s]", h.s3.deletes, h.s3.uploads[0])
	}
	if objects, _ := h.s3.ListSegments(context.Background(), "_kafscale/"); len(objects) != 0 {
		t.Fatalf("probe objects left behind: %v", objects)
	}
	if h.s3.ensures != 0 {
		t.Fatal("snapshot check must not create buckets unless KAFSCALE_OPERATOR_ETCD_SNAPSHOT_CREATE_BUCKET=1")
	}
	cond := meta.FindStatusCondition(h.cluster.Status.Conditions, "EtcdSnapshotAccess")
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != "SnapshotAccessOK" {
		t.Fatalf("unexpected condition %+v", cond)
	}
}

func TestVerifySnapshotS3AccessChecksAtMostOncePerInterval(t *testing.T) {
	h := newSnapshotAccessHarness(t)
	for i := 0; i < 3; i++ {
		if err := h.verify(t); err != nil {
			t.Fatalf("verify %d: %v", i, err)
		}
		h.now = h.now.Add(time.Minute)
	}
	if len(h.s3.uploads) != 1 {
		t.Fatalf("expected one probe inside the interval, got %d", len(h.s3.uploads))
	}
	h.now = time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC).Add(snapshotAccessCheckInterval)
	if err := h.verify(t); err != nil {
		t.Fatalf("verify after interval: %v", err)
	}
	if len(h.s3.uploads) != 2 || h.s3.uploads[0] == h.s3.uploads[1] {
		t.Fatalf("expected a second probe on a new key after the interval, got %v", h.s3.uploads)
	}
}

func TestVerifySnapshotS3AccessRechecksWhenTargetChanges(t *testing.T) {
	h := newSnapshotAccessHarness(t)
	if err := h.verify(t); err != nil {
		t.Fatal(err)
	}
	t.Setenv(operatorEtcdSnapshotBucketEnv, "separate-snapshots")
	if err := h.verify(t); err != nil {
		t.Fatal(err)
	}
	if len(h.configs) != 2 || h.configs[1].Bucket != "separate-snapshots" {
		t.Fatalf("bucket change must trigger a new check, got %d checks", len(h.configs))
	}
	h.secret.Data["AWS_SECRET_ACCESS_KEY"] = []byte("rotated")
	if err := h.r.Client.Update(context.Background(), h.secret); err != nil {
		t.Fatal(err)
	}
	if err := h.verify(t); err != nil {
		t.Fatal(err)
	}
	if len(h.configs) != 3 || h.configs[2].SecretAccessKey != "rotated" {
		t.Fatalf("credential rotation must trigger a new check, got %d checks", len(h.configs))
	}
	t.Setenv(operatorEtcdSnapshotCreateBucketEnv, "1")
	if err := h.verify(t); err != nil {
		t.Fatal(err)
	}
	if len(h.configs) != 4 || h.s3.ensures != 1 {
		t.Fatalf("enabling bucket creation must trigger a new check with EnsureBucket, got %d checks and %d ensures", len(h.configs), h.s3.ensures)
	}
}

func TestVerifySnapshotS3AccessFailureIsNotCached(t *testing.T) {
	h := newSnapshotAccessHarness(t)
	h.s3.uploadErr = errors.New("AccessDenied")
	if err := h.verify(t); err == nil {
		t.Fatal("expected probe failure")
	}
	cond := meta.FindStatusCondition(h.cluster.Status.Conditions, "EtcdSnapshotAccess")
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "SnapshotAccessFailed" {
		t.Fatalf("unexpected condition %+v", cond)
	}
	if len(h.s3.deletes) != 0 {
		t.Fatalf("nothing to delete after a failed probe, got %v", h.s3.deletes)
	}
	h.s3.uploadErr = nil
	if err := h.verify(t); err != nil {
		t.Fatalf("verify after recovery: %v", err)
	}
	if len(h.s3.uploads) != 2 {
		t.Fatalf("a failed check must be retried on the next reconcile, got %d uploads", len(h.s3.uploads))
	}
	h.s3.uploadErr = errors.New("AccessDenied")
	if err := h.verify(t); err != nil {
		t.Fatalf("a fresh success must be reused inside the interval: %v", err)
	}
}

func TestVerifySnapshotS3AccessDeleteFailureStillPasses(t *testing.T) {
	h := newSnapshotAccessHarness(t)
	h.s3.deleteErr = errors.New("AccessDenied")
	if err := h.verify(t); err != nil {
		t.Fatalf("delete failure must not fail the check: %v", err)
	}
	h.now = h.now.Add(time.Minute)
	if err := h.verify(t); err != nil {
		t.Fatal(err)
	}
	if len(h.s3.uploads) != 1 {
		t.Fatalf("success with a failed delete must still be cached, got %d uploads", len(h.s3.uploads))
	}
}

func TestVerifySnapshotS3AccessSecretErrorsAreNotCached(t *testing.T) {
	h := newSnapshotAccessHarness(t)
	if err := h.verify(t); err != nil {
		t.Fatal(err)
	}
	if err := h.r.Client.Delete(context.Background(), h.secret); err != nil {
		t.Fatal(err)
	}
	if err := h.verify(t); err == nil || !strings.Contains(err.Error(), "s3-creds not found") {
		t.Fatalf("expected missing secret error, got %v", err)
	}
	if _, ok := h.r.snapshotAccess.entries["default/demo"]; ok {
		t.Fatal("failed check must drop the cached success")
	}
}

func TestVerifySnapshotS3AccessClientErrorAndEnsureError(t *testing.T) {
	h := newSnapshotAccessHarness(t)
	h.r.snapshotAccess.newClient = func(context.Context, storage.S3Config) (storage.S3Client, error) {
		return nil, errors.New("bad endpoint")
	}
	if err := h.verify(t); err == nil || err.Error() != "bad endpoint" {
		t.Fatalf("expected client error, got %v", err)
	}
	t.Setenv(operatorEtcdSnapshotCreateBucketEnv, "1")
	h.r.snapshotAccess.newClient = func(context.Context, storage.S3Config) (storage.S3Client, error) {
		return failingEnsureS3{h.s3}, nil
	}
	if err := h.verify(t); err == nil || err.Error() != "create failed" {
		t.Fatalf("expected ensure error, got %v", err)
	}
	if len(h.s3.uploads) != 0 {
		t.Fatalf("no probe after a failed bucket create, got %v", h.s3.uploads)
	}
}

type failingEnsureS3 struct{ *probeRecordingS3 }

func (failingEnsureS3) EnsureBucket(context.Context) error { return errors.New("create failed") }

func TestVerifySnapshotS3AccessMissingBucket(t *testing.T) {
	h := newSnapshotAccessHarness(t)
	h.cluster.Spec.S3.Bucket = ""
	if err := h.verify(t); err == nil || !strings.Contains(err.Error(), "not configured") {
		t.Fatalf("expected missing bucket error, got %v", err)
	}
	if len(h.configs) != 0 {
		t.Fatal("no S3 client without a bucket")
	}
}

func TestClusterReconcileForgetsDeletedClusterSnapshotAccess(t *testing.T) {
	h := newSnapshotAccessHarness(t)
	if err := h.verify(t); err != nil {
		t.Fatal(err)
	}
	if err := h.r.Client.Delete(context.Background(), h.cluster); err != nil {
		t.Fatal(err)
	}
	if _, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "demo"}}); err != nil {
		t.Fatal(err)
	}
	if _, ok := h.r.snapshotAccess.entries["default/demo"]; ok {
		t.Fatal("deleted cluster must be dropped from the snapshot access cache")
	}
}

func TestVerifySnapshotS3AccessNotManagedForgetsCache(t *testing.T) {
	h := newSnapshotAccessHarness(t)
	if err := h.verify(t); err != nil {
		t.Fatal(err)
	}
	if err := h.r.verifySnapshotS3Access(context.Background(), h.cluster, EtcdResolution{Managed: false}); err != nil {
		t.Fatal(err)
	}
	if _, ok := h.r.snapshotAccess.entries["default/demo"]; ok {
		t.Fatal("unmanaged etcd must drop the cached success")
	}
}

func TestSnapshotAccessCacheNilProbesEveryTime(t *testing.T) {
	var c *snapshotAccessCache
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	c.record("default/demo", "fp", now)
	if c.fresh("default/demo", "fp", now) {
		t.Fatal("a nil cache must never report a fresh check")
	}
	c.forget("default/demo")
	if c.clock().IsZero() {
		t.Fatal("a nil cache must fall back to the wall clock")
	}
}

func TestVerifySnapshotS3AccessRechecksWhenClusterChanges(t *testing.T) {
	h := newSnapshotAccessHarness(t)
	if err := h.verify(t); err != nil {
		t.Fatal(err)
	}
	h.cluster.Annotations = map[string]string{"example.com/recheck": "1"}
	if err := h.verify(t); err != nil {
		t.Fatal(err)
	}
	if err := h.verify(t); err != nil {
		t.Fatal(err)
	}
	h.cluster.Generation++
	if err := h.verify(t); err != nil {
		t.Fatal(err)
	}
	if len(h.s3.uploads) != 3 {
		t.Fatalf("annotation and generation changes must each trigger one check, got %d", len(h.s3.uploads))
	}
}

func TestVerifySnapshotS3AccessCachedSuccessRestoresCondition(t *testing.T) {
	h := newSnapshotAccessHarness(t)
	if err := h.verify(t); err != nil {
		t.Fatal(err)
	}
	meta.SetStatusCondition(&h.cluster.Status.Conditions, metav1.Condition{
		Type:   "EtcdSnapshotAccess",
		Status: metav1.ConditionFalse,
		Reason: "SnapshotAccessFailed",
	})
	if err := h.verify(t); err != nil {
		t.Fatal(err)
	}
	if len(h.s3.uploads) != 1 {
		t.Fatalf("cached success must not probe again, got %d", len(h.s3.uploads))
	}
	cond := meta.FindStatusCondition(h.cluster.Status.Conditions, "EtcdSnapshotAccess")
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != "SnapshotAccessOK" {
		t.Fatalf("cached success must report access, got %+v", cond)
	}
}

func TestAnnotationsFingerprintIsOrderIndependent(t *testing.T) {
	a := annotationsFingerprint(map[string]string{"a": "1", "b": "2"})
	b := annotationsFingerprint(map[string]string{"b": "2", "a": "1"})
	if a != b {
		t.Fatal("fingerprint must not depend on map order")
	}
	if annotationsFingerprint(map[string]string{"a": "1=b"}) == annotationsFingerprint(map[string]string{"a=1": "b"}) {
		t.Fatal("fingerprint must separate keys from values")
	}
	if annotationsFingerprint(nil) != "" {
		t.Fatal("no annotations must give an empty fingerprint")
	}
}

func TestVerifySnapshotS3AccessUsesClusterKMSKey(t *testing.T) {
	h := newSnapshotAccessHarness(t)
	if err := h.verify(t); err != nil {
		t.Fatal(err)
	}
	h.cluster.Spec.S3.KMSKeyARN = " arn:aws:kms:eu-west-1:111122223333:key/abc "
	if err := h.verify(t); err != nil {
		t.Fatal(err)
	}
	if len(h.configs) != 2 || h.configs[0].KMSKeyARN != "" || h.configs[1].KMSKeyARN != "arn:aws:kms:eu-west-1:111122223333:key/abc" {
		t.Fatalf("probe must use the cluster KMS key and recheck when it changes, got %+v", h.configs)
	}
}

func TestVerifySnapshotS3AccessIgnoresAKeptProbeAndCanSkipDelete(t *testing.T) {
	h := newSnapshotAccessHarness(t)
	t.Setenv(s3ProbeSkipDeleteEnv, "true")
	kept := "_kafscale/etcd-snapshots/default/demo/health/access-probe.txt"
	if err := h.s3.MemoryS3Client.UploadIndex(context.Background(), kept, []byte("locked")); err != nil {
		t.Fatal(err)
	}
	if err := h.verify(t); err != nil {
		t.Fatalf("an object kept by a lock must not fail the check: %v", err)
	}
	if len(h.s3.deletes) != 0 {
		t.Fatalf("probe deletes = %v with %s=true", h.s3.deletes, s3ProbeSkipDeleteEnv)
	}
	if len(h.s3.uploads) != 1 || h.s3.uploads[0] == kept {
		t.Fatalf("probe uploads = %v, want one new key", h.s3.uploads)
	}
}

func TestVerifySnapshotS3AccessWorksWhenConditionalWritesAreRejected(t *testing.T) {
	h := newSnapshotAccessHarness(t)
	if err := h.verify(t); err != nil {
		t.Fatalf("a backend that rejects If-None-Match must still pass the snapshot access check: %v", err)
	}
	cond := meta.FindStatusCondition(h.cluster.Status.Conditions, "EtcdSnapshotAccess")
	if cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatalf("unexpected condition %+v", cond)
	}
}
