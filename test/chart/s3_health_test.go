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
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/yaml"
)

func TestS3HealthValuesReachOperator(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm is required")
	}
	out, err := exec.Command("helm", "template", "health", "../../deploy/helm/kafscale", "--set", "operator.s3Health.windowSeconds=120,operator.s3Health.latencyWarnMs=800,operator.s3Health.latencyCritMs=5000,operator.s3Health.errorRateWarn=0.3,operator.s3Health.errorRateCrit=0.7").CombinedOutput()
	if err != nil {
		t.Fatalf("helm: %v: %s", err, out)
	}
	want := map[string]string{"KAFSCALE_S3_HEALTH_WINDOW_SEC": "120", "KAFSCALE_S3_LATENCY_WARN_MS": "800", "KAFSCALE_S3_LATENCY_CRIT_MS": "5000", "KAFSCALE_S3_ERROR_RATE_WARN": "0.3", "KAFSCALE_S3_ERROR_RATE_CRIT": "0.7"}
	for _, doc := range strings.Split(string(out), "\n---") {
		var deployment appsv1.Deployment
		if err := yaml.Unmarshal([]byte(doc), &deployment); err != nil {
			t.Fatal(err)
		}
		if deployment.Kind != "Deployment" || !strings.HasSuffix(deployment.Name, "-operator") {
			continue
		}
		for _, container := range deployment.Spec.Template.Spec.Containers {
			for _, env := range container.Env {
				if value, ok := want[env.Name]; ok {
					if env.Value != value {
						t.Fatalf("%s=%q, want %q", env.Name, env.Value, value)
					}
					delete(want, env.Name)
				}
			}
		}
	}
	if len(want) != 0 {
		t.Fatalf("missing operator env: %v", want)
	}
}
