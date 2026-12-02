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
	"os/exec"
	"path/filepath"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/yaml"
)

func TestSchemaRegistryS3CredentialsMatchRotationDocs(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm is required")
	}
	chart := filepath.Join("..", "..", "deploy", "helm", "kafscale")
	const secret = "sr-s3-creds"
	data, err := exec.Command("helm", "template", "rot", chart, "--show-only", "templates/schema-registry-deployment.yaml",
		"--set", "schemaRegistry.enabled=true", "--set", "schemaRegistry.etcdEndpoints[0]=http://etcd:2379",
		"--set", "schemaRegistry.s3.bucket=b", "--set", "schemaRegistry.s3.credentialsSecret="+secret).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template: %v %s", err, data)
	}
	var d appsv1.Deployment
	if err := yaml.Unmarshal(data, &d); err != nil {
		t.Fatal(err)
	}
	if d.Kind != "Deployment" || d.Labels["app.kubernetes.io/component"] != "schema-registry" || d.Labels["app.kubernetes.io/instance"] != "rot" {
		t.Fatalf("schema registry Deployment labels changed: kind=%q labels=%v", d.Kind, d.Labels)
	}
	spec := d.Spec.Template.Spec
	if len(spec.Containers) != 1 {
		t.Fatalf("containers = %d", len(spec.Containers))
	}
	c := spec.Containers[0]
	for _, e := range c.Env {
		if e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil && e.ValueFrom.SecretKeyRef.Name == secret {
			t.Errorf("%s picks one key from %s; the whole Secret must be loaded so AWS_SESSION_TOKEN reaches the registry", e.Name, secret)
		}
	}
	if len(c.EnvFrom) != 1 || c.EnvFrom[0].SecretRef == nil || c.EnvFrom[0].SecretRef.Name != secret {
		t.Fatalf("envFrom = %+v, want the whole Secret %s", c.EnvFrom, secret)
	}
	dir := ""
	for _, e := range c.Env {
		if e.Name == "KAFSCALE_S3_CREDENTIALS_DIR" {
			dir = e.Value
		}
	}
	mounted := false
	for _, m := range c.VolumeMounts {
		if m.Name == "s3-credentials" && m.MountPath == dir && m.ReadOnly && m.SubPath == "" {
			mounted = true
		}
	}
	if dir == "" || !mounted {
		t.Fatalf("credentials dir %q must be a read-only mount without subPath so rotated keys are read without a restart, mounts %+v", dir, c.VolumeMounts)
	}
	found := false
	for _, v := range spec.Volumes {
		if v.Name == "s3-credentials" && v.Secret != nil && v.Secret.SecretName == secret {
			found = true
		}
	}
	if !found {
		t.Fatalf("volumes = %+v", spec.Volumes)
	}
	if v := d.Spec.Template.Annotations["kafscale.io/s3-credentials-checksum"]; v != "unavailable" {
		t.Errorf("kafscale.io/s3-credentials-checksum = %q, want \"unavailable\" under helm template so a Secret change rolls the pods on upgrade", v)
	}

}

func TestSchemaRegistryWithoutCredentialsSecretHasNoMount(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm is required")
	}
	chart := filepath.Join("..", "..", "deploy", "helm", "kafscale")
	data, err := exec.Command("helm", "template", "rot", chart, "--show-only", "templates/schema-registry-deployment.yaml",
		"--set", "schemaRegistry.enabled=true", "--set", "schemaRegistry.etcdEndpoints[0]=http://etcd:2379",
		"--set", "schemaRegistry.s3.bucket=b", "--set", "schemaRegistry.podAnnotations.team=data").CombinedOutput()
	if err != nil {
		t.Fatalf("helm template: %v %s", err, data)
	}
	var d appsv1.Deployment
	if err := yaml.Unmarshal(data, &d); err != nil {
		t.Fatal(err)
	}
	spec := d.Spec.Template.Spec
	if len(spec.Volumes) != 0 || len(spec.Containers[0].EnvFrom) != 0 || len(spec.Containers[0].VolumeMounts) != 0 {
		t.Fatalf("no credentialsSecret must add no Secret wiring: %+v", spec)
	}
	if d.Spec.Template.Annotations["team"] != "data" || d.Spec.Template.Annotations["kafscale.io/s3-credentials-checksum"] != "" {
		t.Fatalf("annotations = %v", d.Spec.Template.Annotations)
	}
}
