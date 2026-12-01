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
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func snapshotWorkloads(t *testing.T, kmsKeyARN string) (corev1.Container, []corev1.Container) {
	t.Helper()
	t.Setenv(operatorEtcdEndpointsEnv, "")
	cluster := testCluster("demo", nil)
	cluster.Spec.S3.Bucket = "data-bucket"
	cluster.Spec.S3.Endpoint = "https://account.r2.cloudflarestorage.com"
	cluster.Spec.S3.KMSKeyARN = kmsKeyARN
	scheme := testScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster).Build()
	if _, err := EnsureEtcd(context.Background(), c, scheme, cluster); err != nil {
		t.Fatalf("EnsureEtcd: %v", err)
	}
	cron := &batchv1.CronJob{}
	assertFound(t, c, cron, cluster.Namespace, cluster.Name+"-etcd-snapshot")
	sts := &appsv1.StatefulSet{}
	assertFound(t, c, sts, cluster.Namespace, cluster.Name+"-etcd")
	return cron.Spec.JobTemplate.Spec.Template.Spec.Containers[0], sts.Spec.Template.Spec.InitContainers
}

func TestEtcdSnapshotsDefaultToClusterBucket(t *testing.T) {
	for _, key := range []string{operatorEtcdSnapshotBucketEnv, operatorEtcdSnapshotPrefixEnv, operatorEtcdSnapshotEndpointEnv} {
		t.Setenv(key, "")
	}
	upload, initContainers := snapshotWorkloads(t, "")
	want := map[string]string{
		"SNAPSHOT_BUCKET":  "data-bucket",
		"SNAPSHOT_PREFIX":  "_kafscale/etcd-snapshots/default/demo",
		"AWS_ENDPOINT_URL": "https://account.r2.cloudflarestorage.com",
	}
	for _, container := range initContainers {
		if container.Name != "snapshot-download" {
			continue
		}
		if got := envValue(container.Env, "LEGACY_SNAPSHOT_BUCKET"); got != "kafscale-etcd-default-demo" {
			t.Errorf("LEGACY_SNAPSHOT_BUCKET = %q", got)
		}
		if got := envValue(container.Env, "LEGACY_SNAPSHOT_PREFIX"); got != "etcd-snapshots" {
			t.Errorf("LEGACY_SNAPSHOT_PREFIX = %q", got)
		}
	}
	containers := append([]corev1.Container{upload}, initContainers...)
	checked := 0
	for _, container := range containers {
		if envValue(container.Env, "SNAPSHOT_BUCKET") == "" {
			continue
		}
		checked++
		for key, value := range want {
			if got := envValue(container.Env, key); got != value {
				t.Errorf("%s %s = %q, want %q", container.Name, key, got, value)
			}
		}
	}
	if checked < 2 {
		t.Fatalf("expected the upload and restore containers to carry the snapshot target, checked %d", checked)
	}
}

func TestEtcdSnapshotProtectSharedBucketSkipsVersioning(t *testing.T) {
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash is required to run the snapshot scripts")
	}
	for _, key := range []string{operatorEtcdSnapshotBucketEnv, operatorEtcdSnapshotPrefixEnv, operatorEtcdSnapshotEndpointEnv, operatorEtcdSnapshotCreateBucketEnv} {
		t.Setenv(key, "")
	}
	t.Setenv(operatorEtcdSnapshotProtectBucketEnv, "1")
	for _, bucket := range []string{"", " data-bucket "} {
		t.Setenv(operatorEtcdSnapshotBucketEnv, bucket)
		upload, _ := snapshotWorkloads(t, "")
		if got := envValue(upload.Env, "VERSION_BUCKET"); got != "0" {
			t.Fatalf("VERSION_BUCKET = %q for the data bucket", got)
		}
		out, calls, err := runUploadScript(t, bash, upload, "AccessDenied", "")
		if err != nil {
			t.Fatalf("upload: %v\n%s", err, out)
		}
		if strings.Contains(calls, "put-bucket-versioning") {
			t.Fatalf("versioning must stay off on the data bucket:\n%s", calls)
		}
		if !strings.Contains(out, "snapshot bucket has the same name as spec.s3.bucket; leaving bucket versioning off") {
			t.Fatalf("skip not logged:\n%s", out)
		}
		if !strings.Contains(calls, "put-public-access-block --bucket data-bucket") || !strings.Contains(calls, "s3 cp") {
			t.Fatalf("public access block and upload must still run:\n%s", calls)
		}
	}
}

func TestEtcdSnapshotProtectSeparateBucketVersioning(t *testing.T) {
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash is required to run the snapshot scripts")
	}
	for _, key := range []string{operatorEtcdSnapshotPrefixEnv, operatorEtcdSnapshotEndpointEnv, operatorEtcdSnapshotCreateBucketEnv} {
		t.Setenv(key, "")
	}
	t.Setenv(operatorEtcdSnapshotBucketEnv, "snapshot-bucket")
	t.Setenv(operatorEtcdSnapshotProtectBucketEnv, "1")
	upload, initContainers := snapshotWorkloads(t, "")
	found := false
	for _, container := range initContainers {
		if container.Name != "snapshot-download" {
			continue
		}
		found = true
		if got := envValue(container.Env, "LEGACY_SNAPSHOT_BUCKET"); got != "" {
			t.Fatalf("a bucket override must disable the old-location fallback, got %q", got)
		}
	}
	if !found {
		t.Fatal("snapshot-download init container not found")
	}
	if got := envValue(upload.Env, "VERSION_BUCKET"); got != "1" {
		t.Fatalf("VERSION_BUCKET = %q for a separate bucket", got)
	}
	cases := []struct {
		name          string
		versioning    string
		publicAccess  string
		wantErr       bool
		wantOutput    string
		wantUploaded  bool
		wantNoMessage string
	}{
		{name: "aws supports both", wantUploaded: true, wantNoMessage: "unsupported"},
		{name: "r2 not implemented", versioning: "NotImplemented", publicAccess: "NotImplemented", wantOutput: "bucket versioning unsupported by endpoint; continuing", wantUploaded: true},
		{name: "access denied fails", versioning: "AccessDenied", wantErr: true, wantOutput: "AccessDenied"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, calls, err := runUploadScript(t, bash, upload, tc.versioning, tc.publicAccess)
			if tc.wantErr != (err != nil) {
				t.Fatalf("err = %v, want error %v\n%s", err, tc.wantErr, out)
			}
			if tc.wantOutput != "" && !strings.Contains(out, tc.wantOutput) {
				t.Fatalf("output missing %q:\n%s", tc.wantOutput, out)
			}
			if tc.wantNoMessage != "" && strings.Contains(out, tc.wantNoMessage) {
				t.Fatalf("unexpected %q in output:\n%s", tc.wantNoMessage, out)
			}
			uploaded := strings.Contains(calls, "s3 cp")
			if uploaded != tc.wantUploaded {
				t.Fatalf("snapshot uploaded = %v, want %v\ncalls:\n%s", uploaded, tc.wantUploaded, calls)
			}
			if !strings.Contains(calls, "put-bucket-versioning --bucket snapshot-bucket") {
				t.Fatalf("versioning was not requested:\n%s", calls)
			}
		})
	}
}

func TestEtcdSnapshotUploadKMS(t *testing.T) {
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash is required to run the snapshot scripts")
	}
	for _, key := range []string{operatorEtcdSnapshotBucketEnv, operatorEtcdSnapshotPrefixEnv, operatorEtcdSnapshotEndpointEnv, operatorEtcdSnapshotCreateBucketEnv, operatorEtcdSnapshotProtectBucketEnv} {
		t.Setenv(key, "")
	}
	key := "arn:aws:kms:eu-west-1:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab"
	for _, tc := range []struct {
		name, arn, want string
	}{
		{name: "set", arn: " " + key + " ", want: "--sse aws:kms --sse-kms-key-id " + key},
		{name: "unset"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upload, _ := snapshotWorkloads(t, tc.arn)
			out, calls, err := runUploadScript(t, bash, upload, "", "")
			if err != nil {
				t.Fatalf("upload: %v\n%s", err, out)
			}
			copies := 0
			for _, line := range strings.Split(calls, "\n") {
				if !strings.Contains(line, "s3 cp") {
					continue
				}
				copies++
				if tc.want == "" && strings.Contains(line, "--sse") {
					t.Fatalf("no SSE without a KMS key: %s", line)
				}
				if tc.want != "" && !strings.Contains(line, tc.want) {
					t.Fatalf("upload missing %q: %s", tc.want, line)
				}
			}
			if copies != 2 {
				t.Fatalf("expected snapshot and checksum uploads, got %d:\n%s", copies, calls)
			}
		})
	}
}

func runUploadScript(t *testing.T, bash string, container corev1.Container, versioningErr, publicAccessErr string) (string, string, error) {
	t.Helper()
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	if err := os.Mkdir(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	record := filepath.Join(dir, "aws.calls")
	fakeAWS := "#!/bin/sh\n" +
		"echo \"$*\" >> \"$KAFSCALE_TEST_AWS_RECORD\"\n" +
		"fail() { [ -n \"$1\" ] || exit 0; echo \"An error occurred ($1) when calling the operation\" >&2; exit 254; }\n" +
		"case \"$*\" in\n" +
		"  *put-bucket-versioning*) fail \"$KAFSCALE_TEST_VERSIONING_ERR\" ;;\n" +
		"  *put-public-access-block*) fail \"$KAFSCALE_TEST_PUBLIC_ACCESS_ERR\" ;;\n" +
		"esac\n"
	if err := os.WriteFile(filepath.Join(bin, "aws"), []byte(fakeAWS), 0o755); err != nil {
		t.Fatal(err)
	}
	snapshots := filepath.Join(dir, "snapshots")
	if err := os.Mkdir(snapshots, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(snapshots, "etcd-snapshot.db"), []byte("snapshot"), 0o644); err != nil {
		t.Fatal(err)
	}
	script := strings.ReplaceAll(container.Command[2], "/snapshots/", snapshots+"/")
	env := []string{
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
		"KAFSCALE_TEST_AWS_RECORD=" + record,
		"KAFSCALE_TEST_VERSIONING_ERR=" + versioningErr,
		"KAFSCALE_TEST_PUBLIC_ACCESS_ERR=" + publicAccessErr,
		"HOME=" + dir,
	}
	for _, e := range container.Env {
		if e.Name != "HOME" && e.ValueFrom == nil {
			env = append(env, e.Name+"="+e.Value)
		}
	}
	cmd := exec.Command(bash, "-c", script)
	cmd.Env = env
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	calls, readErr := os.ReadFile(record)
	if readErr != nil {
		t.Fatalf("aws was not called: %v\n%s", readErr, out)
	}
	return string(out), string(calls), err
}
