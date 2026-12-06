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

package chart

import (
	corev1 "k8s.io/api/core/v1"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/yaml"
)

func renderConsoleLFS(t *testing.T, args ...string) (appsv1.Deployment, string) {
	t.Helper()
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm is required")
	}
	chart := filepath.Join("..", "..", "deploy", "helm", "kafscale")
	base := []string{"install", "ks", chart, "--dry-run=client", "--namespace", "kafscale", "--set", "console.enabled=true", "--set", "console.lfs.enabled=true", "--set", "console.lfs.s3.bucket=lfs"}
	output, err := exec.Command("helm", append(base, args...)...).CombinedOutput()
	if err != nil {
		t.Fatal(err, string(output))
	}
	manifest, notes, _ := strings.Cut(string(output), "NOTES:")
	var deployment appsv1.Deployment
	for _, doc := range strings.Split(manifest, "\n---\n") {
		if strings.Contains(doc, "# Source: kafscale/templates/console-deployment.yaml") {
			if err := yaml.Unmarshal([]byte(doc), &deployment); err != nil {
				t.Fatal(err)
			}
		}
	}
	if deployment.Name == "" {
		t.Fatal("no console Deployment rendered")
	}
	return deployment, notes
}

func TestConsoleLFSCredentialsSecret(t *testing.T) {
	const secret = "lfs-creds"
	d, notes := renderConsoleLFS(t, "--set", "console.lfs.s3.credentialsSecret="+secret, "--set", "console.lfs.s3.accessKey=ignored")
	spec := d.Spec.Template.Spec
	c := spec.Containers[0]
	env := map[string]string{}
	for _, e := range c.Env {
		env[e.Name] = e.Value
	}
	if _, ok := env["KAFSCALE_CONSOLE_LFS_S3_ACCESS_KEY"]; ok {
		t.Fatal("plain accessKey must be ignored when credentialsSecret is set")
	}
	dir := env["KAFSCALE_CONSOLE_LFS_S3_CREDENTIALS_DIR"]
	if len(c.EnvFrom) != 1 || c.EnvFrom[0].SecretRef == nil || c.EnvFrom[0].SecretRef.Name != secret {
		t.Fatalf("envFrom = %+v, want the whole Secret so AWS_SESSION_TOKEN reaches the console", c.EnvFrom)
	}
	var credentialMount corev1.VolumeMount
	for _, mount := range c.VolumeMounts {
		if mount.Name == "lfs-s3-credentials" {
			credentialMount = mount
		}
	}
	if credentialMount.MountPath != dir || !credentialMount.ReadOnly || credentialMount.SubPath != "" || dir == "" {
		t.Fatalf("mounts = %+v, dir = %q", c.VolumeMounts, dir)
	}
	var credentialVolume corev1.Volume
	for _, volume := range spec.Volumes {
		if volume.Name == credentialMount.Name {
			credentialVolume = volume
		}
	}
	if credentialVolume.Secret == nil || credentialVolume.Secret.SecretName != secret {
		t.Fatalf("volumes = %+v", spec.Volumes)
	}
	if d.Spec.Template.Annotations["kafscale.io/s3-credentials-checksum"] != "unavailable" {
		t.Fatalf("annotations = %v", d.Spec.Template.Annotations)
	}
	if strings.Contains(notes, "deprecated") {
		t.Fatalf("no deprecation warning expected with credentialsSecret:\n%s", notes)
	}
}

func TestConsoleLFSPlainKeysAreDeprecated(t *testing.T) {
	d, notes := renderConsoleLFS(t, "--set", "console.lfs.s3.accessKey=legacy-ak", "--set", "console.lfs.s3.secretKey=legacy-sk")
	found := false
	for _, e := range d.Spec.Template.Spec.Containers[0].Env {
		if e.Name == "KAFSCALE_CONSOLE_LFS_S3_ACCESS_KEY" && e.Value == "legacy-ak" {
			found = true
		}
	}
	if !found {
		t.Fatal("plain keys must keep working while deprecated")
	}
	if !strings.Contains(notes, "console.lfs.s3.accessKey and console.lfs.s3.secretKey are deprecated") {
		t.Fatalf("NOTES has no deprecation warning:\n%s", notes)
	}
}
