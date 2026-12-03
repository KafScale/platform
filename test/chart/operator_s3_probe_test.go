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
	"path/filepath"
	"testing"
)

func TestOperatorS3ProbeValues(t *testing.T) {
	chart := filepath.Join("..", "..", "deploy", "helm", "kafscale")
	names := []string{"KAFSCALE_S3_PROBE_PREFIX", "KAFSCALE_S3_PROBE_SKIP_DELETE"}
	if env := envMap(renderOperatorDeployment(t, chart), names...); len(env) != 0 {
		t.Fatalf("probe settings must be unset by default, got %v", env)
	}
	env := envMap(renderOperatorDeployment(t, chart, "--set", "operator.s3Probe.prefix=allowed/probes/", "--set", "operator.s3Probe.skipDelete=true"), names...)
	if env["KAFSCALE_S3_PROBE_PREFIX"] != "allowed/probes/" || env["KAFSCALE_S3_PROBE_SKIP_DELETE"] != "true" {
		t.Fatalf("probe env = %v", env)
	}
}

func TestOperatorBrokerTerminationGraceEnv(t *testing.T) {
	chart := filepath.Join("..", "..", "deploy", "helm", "kafscale")
	const name = "KAFSCALE_OPERATOR_BROKER_TERMINATION_GRACE_SECONDS"
	if got := envMap(renderOperatorDeployment(t, chart), name)[name]; got != "60" {
		t.Fatalf("default grace period env = %q, want 60", got)
	}
	got := envMap(renderOperatorDeployment(t, chart, "--set", "operator.brokerTerminationGracePeriodSeconds=120"), name)[name]
	if got != "120" {
		t.Fatalf("grace period env = %q, want 120", got)
	}
}
