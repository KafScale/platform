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

//go:build e2e

package e2e

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/KafScale/platform/v2/pkg/authn"
)

func testProxyTLSHelmAdmission(t *testing.T, ctx context.Context) {
	t.Helper()
	requireBinaries(t, "kubectl", "helm")
	major, minor := kubeServerVersion(t, ctx)
	if major < 1 || (major == 1 && minor < 30) {
		t.Fatalf("proxy TLS admission needs Kubernetes 1.30 or later, got %d.%d", major, minor)
	}

	ns := "pq-vap-e2e"
	release := "pqvap"
	_ = execCommand(ctx, "kubectl", "delete", "namespace", ns, "--ignore-not-found", "--wait=true")
	runCmdGetOutput(t, ctx, "kubectl", "create", "namespace", ns)
	vapName := ns + "-" + release + "-proxy-tls"
	t.Cleanup(func() {
		_ = execCommand(ctx, "kubectl", "delete", "namespace", ns, "--ignore-not-found")
		_ = execCommand(ctx, "kubectl", "delete", "validatingadmissionpolicy", vapName+"-dep", vapName+"-floor", "--ignore-not-found")
		_ = execCommand(ctx, "kubectl", "delete", "validatingadmissionpolicybinding", vapName+"-dep", vapName+"-floor", "--ignore-not-found")
	})

	chart := filepath.Join(repoRoot(t), "deploy", "helm", "kafscale")
	rendered := runCmdGetOutput(t, ctx, "helm", "template", release, chart,
		"--namespace", ns,
		"--show-only", "templates/proxy-tls-admission.yaml",
		"--show-only", "templates/proxy-deployment.yaml",
		"--set", "proxy.enabled=true",
		"--set", "proxy.replicaCount=0",
		"--set", "proxy.security.tlsSecretRef=tls",
		"--set", "proxy.security.identitySecretRef=identity",
		"--set", "proxy.tls.pq.profile="+authn.TLSProfileStrict,
		"--api-versions", "admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy",
	)
	manifest := filepath.Join(t.TempDir(), "proxy-tls.yaml")
	if err := os.WriteFile(manifest, []byte(rendered), 0o600); err != nil {
		t.Fatal(err)
	}
	runCmdGetOutput(t, ctx, "kubectl", "apply", "-n", ns, "-f", manifest)

	deploy := release + "-kafscale-proxy"
	out, err := exec.CommandContext(ctx, "kubectl", "-n", ns, "set", "env", "deployment/"+deploy, authn.TLSProfileEnv+"="+authn.TLSProfileHybridCNSA).CombinedOutput()
	message := string(out)
	if err != nil {
		message += err.Error()
	}
	if err == nil {
		t.Fatalf("kubectl set env downgrade was accepted:\n%s", out)
	}
	if !strings.Contains(message, "denied") && !strings.Contains(strings.ToLower(message), "validatingadmission") && !strings.Contains(message, "cannot be weaker") {
		t.Fatalf("downgrade failed for an unexpected reason:\n%s", out)
	}
}

func kubeServerVersion(t *testing.T, ctx context.Context) (int, int) {
	t.Helper()
	raw := string(runCmdGetOutput(t, ctx, "kubectl", "get", "--raw", "/version"))
	return jsonIntField(raw, "major"), jsonIntField(raw, "minor")
}

func jsonIntField(raw, key string) int {
	for _, part := range strings.Split(strings.Trim(raw, "{}\n"), ",") {
		part = strings.TrimSpace(part)
		prefix := `"` + key + `":`
		if !strings.HasPrefix(part, prefix) {
			continue
		}
		value := strings.Trim(strings.TrimPrefix(part, prefix), ` "`)
		value = strings.TrimRight(value, "+")
		n, _ := strconv.Atoi(value)
		return n
	}
	return 0
}
