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
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	"github.com/KafScale/platform/v2/internal/s3env"
	"github.com/KafScale/platform/v2/pkg/storage"
)

const (
	operatorEtcdSnapshotSkipPreflightEnv = "KAFSCALE_OPERATOR_ETCD_SNAPSHOT_SKIP_PREFLIGHT"
	s3AccessKeyEnv                       = "KAFSCALE_S3_ACCESS_KEY"
	s3SecretKeyEnv                       = "KAFSCALE_S3_SECRET_KEY"
	s3SessionTokenEnv                    = "KAFSCALE_S3_SESSION_TOKEN"
	awsAccessKeyEnv                      = "AWS_ACCESS_KEY_ID"
	awsSecretKeyEnv                      = "AWS_SECRET_ACCESS_KEY"
	awsSessionTokenEnv                   = "AWS_SESSION_TOKEN"
	s3ProbePrefixEnv                     = "KAFSCALE_S3_PROBE_PREFIX"
	s3ProbeSkipDeleteEnv                 = "KAFSCALE_S3_PROBE_SKIP_DELETE"
)

const (
	snapshotAccessCheckInterval = 10 * time.Minute
	snapshotAccessProbeName     = "access-probe.txt"
)

type snapshotAccessCache struct {
	mu        sync.Mutex
	entries   map[string]snapshotAccessEntry
	now       func() time.Time
	newClient func(context.Context, storage.S3Config) (storage.S3Client, error)
}

type snapshotAccessEntry struct {
	fingerprint string
	checkedAt   time.Time
}

func (c *snapshotAccessCache) clock() time.Time {
	if c == nil || c.now == nil {
		return time.Now()
	}
	return c.now()
}

func (c *snapshotAccessCache) client(ctx context.Context, cfg storage.S3Config) (storage.S3Client, error) {
	if c == nil || c.newClient == nil {
		return storage.NewS3Client(ctx, cfg)
	}
	return c.newClient(ctx, cfg)
}

func (c *snapshotAccessCache) fresh(clusterKey, fingerprint string, now time.Time) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[clusterKey]
	return ok && entry.fingerprint == fingerprint && now.Sub(entry.checkedAt) < snapshotAccessCheckInterval
}

func (c *snapshotAccessCache) record(clusterKey, fingerprint string, now time.Time) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = make(map[string]snapshotAccessEntry)
	}
	c.entries[clusterKey] = snapshotAccessEntry{fingerprint: fingerprint, checkedAt: now}
}

func (c *snapshotAccessCache) forget(clusterKey string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, clusterKey)
}

func snapshotAccessProbeKey(cluster *kafscalev1.KafscaleCluster) string {
	return path.Join(snapshotPrefix(cluster), "health", snapshotAccessProbeName)
}

func uniqueProbeKey(base string) string {
	ext := path.Ext(base)
	return strings.TrimSuffix(base, ext) + "-" + strings.ToLower(rand.Text()) + ext
}

func (r *ClusterReconciler) verifySnapshotS3Access(ctx context.Context, cluster *kafscalev1.KafscaleCluster, resolution EtcdResolution) error {
	clusterKey := cluster.Namespace + "/" + cluster.Name
	now := r.snapshotAccess.clock()
	if !resolution.Managed {
		r.snapshotAccess.forget(clusterKey)
		operatorEtcdSnapshotAccessOK.WithLabelValues(clusterKey).Set(0)
		meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{
			Type:               "EtcdSnapshotAccess",
			Status:             metav1.ConditionFalse,
			Reason:             "SnapshotNotManaged",
			Message:            "Etcd snapshots are managed externally.",
			LastTransitionTime: metav1.NewTime(now),
		})
		_ = r.Client.Status().Update(ctx, cluster)
		return nil
	}
	if parseBoolEnv(operatorEtcdSnapshotSkipPreflightEnv) {
		return nil
	}

	fail := func(err error) error {
		r.snapshotAccess.forget(clusterKey)
		r.recordSnapshotAccessFailure(ctx, cluster, clusterKey, err)
		return err
	}
	bucket := snapshotBucket(cluster)
	if bucket == "" {
		return fail(fmt.Errorf("snapshot bucket is not configured"))
	}

	endpoint := s3env.Trim(os.Getenv(operatorEtcdSnapshotEndpointEnv))
	if endpoint == "" {
		endpoint = s3env.Trim(cluster.Spec.S3.Endpoint)
	}
	cfg := storage.S3Config{
		Bucket:         bucket,
		Region:         cluster.Spec.S3.Region,
		Endpoint:       endpoint,
		ForcePathStyle: endpoint != "",
		KMSKeyARN:      s3env.Trim(cluster.Spec.S3.KMSKeyARN),
	}
	secretVersion, err := r.loadS3CredentialsVersion(ctx, cluster, &cfg)
	if err != nil {
		return fail(err)
	}
	createBucket := parseBoolEnv(operatorEtcdSnapshotCreateBucketEnv)
	probeKey := snapshotAccessProbeKey(cluster)
	fingerprint := strings.Join([]string{
		bucket, probeKey, endpoint, cfg.Region, cfg.KMSKeyARN, cluster.Spec.S3.CredentialsSecretRef, secretVersion, boolToString(createBucket),
		strconv.FormatInt(cluster.Generation, 10), annotationsFingerprint(cluster.Annotations),
	}, "\x00")
	if r.snapshotAccess.fresh(clusterKey, fingerprint, now) {
		r.markSnapshotAccessOK(ctx, cluster, clusterKey, now)
		return nil
	}

	checkCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	client, err := r.snapshotAccess.client(checkCtx, cfg)
	if err != nil {
		return fail(err)
	}
	if createBucket {
		if err := client.EnsureBucket(checkCtx); err != nil {
			return fail(err)
		}
	}
	objectKey := uniqueProbeKey(probeKey)
	if err := client.UploadIndex(checkCtx, objectKey, []byte("ok")); err != nil {
		return fail(err)
	}
	if !parseBoolEnv(s3ProbeSkipDeleteEnv) {
		if err := client.DeleteIndex(checkCtx, objectKey); err != nil {
			ctrl.LoggerFrom(ctx).Info("could not delete etcd snapshot access probe; it stays in the bucket",
				"cluster", clusterKey, "bucket", bucket, "key", objectKey, "objectLocked", errors.Is(err, storage.ErrObjectLocked), "error", err.Error())
		}
	}
	r.snapshotAccess.record(clusterKey, fingerprint, now)
	r.markSnapshotAccessOK(ctx, cluster, clusterKey, now)
	return nil
}

func (r *ClusterReconciler) markSnapshotAccessOK(ctx context.Context, cluster *kafscalev1.KafscaleCluster, clusterKey string, now time.Time) {
	operatorEtcdSnapshotAccessOK.WithLabelValues(clusterKey).Set(1)
	changed := meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{
		Type:               "EtcdSnapshotAccess",
		Status:             metav1.ConditionTrue,
		Reason:             "SnapshotAccessOK",
		Message:            "Snapshot bucket is writable.",
		LastTransitionTime: metav1.NewTime(now),
	})
	if changed {
		_ = r.Client.Status().Update(ctx, cluster)
	}
}

func annotationsFingerprint(annotations map[string]string) string {
	if len(annotations) == 0 {
		return ""
	}
	encoded, _ := json.Marshal(annotations)
	return string(encoded)
}

func (r *ClusterReconciler) loadS3Credentials(ctx context.Context, cluster *kafscalev1.KafscaleCluster, cfg *storage.S3Config) error {
	_, err := r.loadS3CredentialsVersion(ctx, cluster, cfg)
	return err
}

func (r *ClusterReconciler) loadS3CredentialsVersion(ctx context.Context, cluster *kafscalev1.KafscaleCluster, cfg *storage.S3Config) (string, error) {
	if s3env.Trim(cluster.Spec.S3.CredentialsSecretRef) == "" {
		return "", nil
	}
	secret := &corev1.Secret{}
	key := client.ObjectKey{Namespace: cluster.Namespace, Name: cluster.Spec.S3.CredentialsSecretRef}
	if err := r.Client.Get(ctx, key, secret); err != nil {
		if apierrors.IsNotFound(err) {
			return "", fmt.Errorf("s3 credentials secret %s not found", cluster.Spec.S3.CredentialsSecretRef)
		}
		return "", err
	}
	cfg.AccessKeyID, cfg.SecretAccessKey, cfg.SessionToken = selectSnapshotS3Credentials(func(key string) (string, bool) {
		val, ok := secret.Data[key]
		return string(val), ok
	})
	return secret.ResourceVersion, nil
}

func selectSnapshotS3Credentials(lookup func(string) (string, bool)) (accessKey, secretKey, sessionToken string) {
	value := func(key string) string {
		val, _ := lookup(key)
		return s3env.Trim(val)
	}
	kafscaleToken := func() string {
		if _, ok := lookup(s3SessionTokenEnv); ok {
			return value(s3SessionTokenEnv)
		}
		return value(awsSessionTokenEnv)
	}
	switch {
	case value(s3AccessKeyEnv) != "" && value(s3SecretKeyEnv) != "":
		return value(s3AccessKeyEnv), value(s3SecretKeyEnv), kafscaleToken()
	case value(awsAccessKeyEnv) != "" && value(awsSecretKeyEnv) != "":
		return value(awsAccessKeyEnv), value(awsSecretKeyEnv), value(awsSessionTokenEnv)
	default:
		return firstNonBlank(value(s3AccessKeyEnv), value(awsAccessKeyEnv)), firstNonBlank(value(s3SecretKeyEnv), value(awsSecretKeyEnv)), kafscaleToken()
	}
}

func firstSecretValue(secret *corev1.Secret, keys ...string) string {
	for _, key := range keys {
		if val, ok := secret.Data[key]; ok {
			trimmed := s3env.Trim(string(val))
			if trimmed != "" {
				return trimmed
			}
		}
	}
	return ""
}

func firstNonBlank(values ...string) string {
	for _, val := range values {
		if val != "" {
			return val
		}
	}
	return ""
}

func (r *ClusterReconciler) recordSnapshotAccessFailure(ctx context.Context, cluster *kafscalev1.KafscaleCluster, clusterKey string, err error) {
	operatorEtcdSnapshotAccessOK.WithLabelValues(clusterKey).Set(0)
	meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{
		Type:               "EtcdSnapshotAccess",
		Status:             metav1.ConditionFalse,
		Reason:             "SnapshotAccessFailed",
		Message:            fmt.Sprintf("Snapshot bucket access failed: %v", err),
		LastTransitionTime: metav1.NewTime(time.Now()),
	})
	_ = r.Client.Status().Update(ctx, cluster)
}
