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
	"time"

	"github.com/KafScale/platform/v2/pkg/authn"
)

type proxyTLSKind struct {
	t       *testing.T
	ctx     context.Context
	ns      string
	release string
	chart   string
	common  []string
}

func (k *proxyTLSKind) deployment() string { return k.release + "-kafscale-proxy" }

func (k *proxyTLSKind) service() string { return k.deployment() }

func (k *proxyTLSKind) floor() string { return k.ns + "." + k.release }

func (k *proxyTLSKind) asMasters(args ...string) string {
	k.t.Helper()
	return k.must("kubectl", append([]string{"--as=kubernetes-admin", "--as-group=system:masters"}, args...)...)
}

func (k *proxyTLSKind) asOperator(args ...string) string {
	k.t.Helper()
	return k.must("kubectl", append([]string{"--as=system:serviceaccount:" + k.ns + ":" + k.release + "-kafscale"}, args...)...)
}

func (k *proxyTLSKind) clearFloorAllow() {
	k.t.Helper()
	k.asMasters("annotate", "clusterproxytlsfloor", k.floor(), "kafscale.io/pq-allow-downgrade-")
}

func (k *proxyTLSKind) annotateFloor() {
	k.t.Helper()
	k.asMasters("annotate", "clusterproxytlsfloor", k.floor(), "kafscale.io/pq-allow-downgrade=true", "--overwrite")
}

func (k *proxyTLSKind) lowerAndDeleteFloor() {
	k.t.Helper()
	k.annotateFloor()
	k.asMasters("patch", "clusterproxytlsfloor", k.floor(), "--type", "merge", "-p", `{"spec":{"profile":""}}`)
	k.asMasters("delete", "clusterproxytlsfloor", k.floor())
}

func (k *proxyTLSKind) uninstallKeepingFloor() {
	k.t.Helper()
	k.annotateFloor()
	defer k.clearFloorAllow()
	k.must("kubectl", "-n", k.ns, "annotate", "service", k.service(), "kafscale.io/pq-allow-downgrade=true")
	k.must("helm", "uninstall", k.release, "--namespace", k.ns)
}

func (k *proxyTLSKind) weakerProxyPod(name, profile string) string {
	k.t.Helper()
	manifest := `apiVersion: v1
kind: Pod
metadata:
  name: ` + name + `
  namespace: ` + k.ns + `
  labels:
    app.kubernetes.io/instance: ` + k.release + `
    app.kubernetes.io/component: proxy
spec:
  containers:
    - name: proxy
      image: ghcr.io/kafscale/kafscale-proxy:v2.2.0
      env:
        - name: ` + authn.TLSProfileEnv + `
          value: "` + profile + `"
`
	path := filepath.Join(k.t.TempDir(), name+".yaml")
	if err := os.WriteFile(path, []byte(manifest), 0o600); err != nil {
		k.t.Fatal(err)
	}
	return path
}

func (k *proxyTLSKind) policy(suffix string) string {
	return k.ns + "-" + k.release + "-" + suffix
}

func (k *proxyTLSKind) run(name string, args ...string) (string, error) {
	cmd := exec.CommandContext(k.ctx, name, args...)
	applyKubeconfigEnv(cmd)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func (k *proxyTLSKind) must(name string, args ...string) string {
	k.t.Helper()
	out, err := k.run(name, args...)
	if err != nil {
		k.t.Fatalf("%s %s failed: %v\n%s", name, strings.Join(args, " "), err, truncateOutput(out))
	}
	return out
}

func (k *proxyTLSKind) kubectl(args ...string) (string, error) {
	return k.run("kubectl", append([]string{"-n", k.ns}, args...)...)
}

func (k *proxyTLSKind) helmArgs(verb string, values ...string) []string {
	args := []string{verb, k.release, k.chart, "--namespace", k.ns}
	args = append(args, k.common...)
	for _, value := range values {
		args = append(args, "--set", value)
	}
	return args
}

func (k *proxyTLSKind) helm(verb string, values ...string) (string, error) {
	return k.run("helm", k.helmArgs(verb, values...)...)
}

func (k *proxyTLSKind) mustHelm(verb string, values ...string) {
	k.t.Helper()
	out, err := k.helm(verb, values...)
	if err != nil {
		k.t.Fatalf("helm %s %v failed: %v\n%s", verb, values, err, truncateOutput(out))
	}
}

func (k *proxyTLSKind) denied(label, out string, err error, want ...string) {
	k.t.Helper()
	if err == nil {
		k.t.Fatalf("%s was accepted:\n%s", label, truncateOutput(out))
	}
	for _, bad := range []string{"fails to evaluate", "resulted in error", "no params found", "no such key"} {
		if strings.Contains(out, bad) {
			k.t.Fatalf("%s failed on an admission policy error:\n%s", label, truncateOutput(out))
		}
	}
	for _, text := range want {
		if strings.Contains(out, text) {
			return
		}
	}
	k.t.Fatalf("%s failed for an unexpected reason, wanted one of %v:\n%s", label, want, truncateOutput(out))
}

func (k *proxyTLSKind) deniedByPolicy(label string, name string, args ...string) {
	k.t.Helper()
	out, err := k.run(name, args...)
	k.denied(label, out, err, "denied request")
}

func (k *proxyTLSKind) template(file string, values ...string) string {
	k.t.Helper()
	args := k.helmArgs("template", values...)
	args = append(args, "--api-versions", "admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy", "--show-only", file)
	out := k.must("helm", args...)
	path := filepath.Join(k.t.TempDir(), filepath.Base(file))
	if err := os.WriteFile(path, []byte(out), 0o600); err != nil {
		k.t.Fatal(err)
	}
	return path
}

func (k *proxyTLSKind) state() (floor, floorAllow, deployProfile, deployAllow string) {
	k.t.Helper()
	floor = strings.TrimSpace(k.must("kubectl", "-n", k.ns, "get", "clusterproxytlsfloor", k.floor(), "-o", "jsonpath={.spec.profile}/{.spec.requirePQ}"))
	floorAllow = strings.TrimSpace(k.must("kubectl", "-n", k.ns, "get", "clusterproxytlsfloor", k.floor(), "-o", `jsonpath={.metadata.annotations.kafscale\.io/pq-allow-downgrade}`))
	deployProfile = strings.TrimSpace(k.must("kubectl", "-n", k.ns, "get", "deployment", k.deployment(), "-o", `jsonpath={range .spec.template.spec.containers[0].env[?(@.name=="KAFSCALE_PROXY_TLS_PROFILE")]}{.value}{end}`))
	deployAllow = strings.TrimSpace(k.must("kubectl", "-n", k.ns, "get", "deployment", k.deployment(), "-o", `jsonpath={.metadata.annotations.kafscale\.io/pq-allow-downgrade}`))
	return
}

func (k *proxyTLSKind) expectState(label, floor, floorAllow, deployProfile, deployAllow string) {
	k.t.Helper()
	gotFloor, gotFloorAllow, gotProfile, gotAllow := k.state()
	if gotFloor != floor || gotFloorAllow != floorAllow || gotProfile != deployProfile || gotAllow != deployAllow {
		k.t.Fatalf("%s: floor=%q floorAllow=%q profile=%q allow=%q, want floor=%q floorAllow=%q profile=%q allow=%q", label, gotFloor, gotFloorAllow, gotProfile, gotAllow, floor, floorAllow, deployProfile, deployAllow)
	}
}

func (k *proxyTLSKind) cleanup(ctx context.Context) {
	selector := "app.kubernetes.io/instance=" + k.release
	_ = execCommand(ctx, "kubectl", "delete", "validatingadmissionpolicybinding", "-l", selector, "--ignore-not-found")
	_ = execCommand(ctx, "kubectl", "delete", "validatingadmissionpolicy", "-l", selector, "--ignore-not-found")
	_ = execCommand(ctx, "helm", "uninstall", k.release, "--namespace", k.ns, "--ignore-not-found")
	_ = execCommand(ctx, "kubectl", "delete", "clusterproxytlsfloors.kafscale.io", "-l", "app.kubernetes.io/component=proxy-tls-floor", "--ignore-not-found")
	_ = execCommand(ctx, "kubectl", "delete", "namespace", k.ns, "--ignore-not-found", "--wait=true", "--timeout=120s")
	_ = execCommand(ctx, "kubectl", "delete", "crd", "clusterproxytlsfloors.kafscale.io", "--ignore-not-found")
}

func testProxyTLSHelmAdmission(t *testing.T, ctx context.Context, operatorImage string) {
	t.Helper()
	requireBinaries(t, "kubectl", "helm")
	major, minor := kubeServerVersion(t, ctx)
	if major < 1 || (major == 1 && minor < 30) {
		t.Fatalf("proxy TLS admission needs Kubernetes 1.30 or later, got %d.%d", major, minor)
	}

	k := &proxyTLSKind{
		t:       t,
		ctx:     ctx,
		ns:      "pq-vap-e2e",
		release: "pqvap",
		chart:   filepath.Join(repoRoot(t), "deploy", "helm", "kafscale"),
	}
	k.common = []string{
		"--set", "proxy.enabled=true",
		"--set", "proxy.replicaCount=0",
		"--set", "operator.replicaCount=0",
		"--set", "console.replicaCount=0",
		"--set", "proxy.security.tlsSecretRef=tls",
		"--set", "proxy.security.identitySecretRef=identity",
		// ClusterIP skips the load balancer address path: kind has no LB controller. Unit tests and envtest cover that path.
		"--set", "proxy.service.type=ClusterIP",
		"--set", "operator.proxyTLSFloorGuard.enabled=true",
		"--set", "operator.image.repository=" + operatorImage[:strings.LastIndex(operatorImage, ":")],
		"--set", "operator.image.tag=" + operatorImage[strings.LastIndex(operatorImage, ":")+1:],
		"--set", "operator.image.pullPolicy=IfNotPresent",
	}
	k.cleanup(ctx)
	t.Cleanup(func() { k.cleanup(context.Background()) })
	k.must("kubectl", "create", "namespace", k.ns)

	strict := "proxy.tls.pq.profile=" + authn.TLSProfileStrict
	hybrid := "proxy.tls.pq.profile=" + authn.TLSProfileHybridCNSA
	allow := "proxy.tls.pq.allowDowngrade=true"

	k.mustHelm("install", hybrid)
	waitForValidatingAdmissionPolicy(t, ctx, k.policy("proxy-tls-dep"))
	waitForValidatingAdmissionPolicy(t, ctx, k.policy("proxy-tls-floor"))
	waitForValidatingAdmissionPolicy(t, ctx, k.policy("operator-tls-floor"))
	k.expectState("install", authn.TLSProfileHybridCNSA+"/false", "", authn.TLSProfileHybridCNSA, "")
	k.mustHelm("upgrade", strict)
	k.expectState("raise", authn.TLSProfileStrict+"/false", "", authn.TLSProfileStrict, "")
	waitForProxyTLSDowngradeDeny(t, ctx, k.ns, k.deployment())

	t.Run("kubectl edits", func(t *testing.T) {
		k.t = t
		k.deniedByPolicy("kubectl set env", "kubectl", "-n", k.ns, "set", "env", "deployment/"+k.deployment(), authn.TLSProfileEnv+"="+authn.TLSProfileHybridCNSA)
		k.deniedByPolicy("kubectl set env to empty", "kubectl", "-n", k.ns, "set", "env", "deployment/"+k.deployment(), authn.TLSProfileEnv+"=")
		k.deniedByPolicy("kubectl set env remove", "kubectl", "-n", k.ns, "set", "env", "deployment/"+k.deployment(), authn.TLSProfileEnv+"-")
		k.deniedByPolicy("kubectl set image", "kubectl", "-n", k.ns, "set", "image", "deployment/"+k.deployment(), "proxy=ghcr.io/kafscale/kafscale-proxy:v1.0.0")
		k.deniedByPolicy("duplicate env", "kubectl", "-n", k.ns, "patch", "deployment", k.deployment(), "--type", "json", "-p",
			`[{"op":"add","path":"/spec/template/spec/containers/0/env/-","value":{"name":"`+authn.TLSProfileEnv+`","value":""}}]`)
		k.deniedByPolicy("kubectl edit style replace", "kubectl", "-n", k.ns, "patch", "deployment", k.deployment(), "--type", "strategic", "-p",
			`{"spec":{"template":{"spec":{"containers":[{"name":"proxy","env":[{"name":"`+authn.TLSProfileEnv+`","value":"`+authn.TLSProfileHybridCNSA+`"}]}]}}}}`)
		k.deniedByPolicy("command override", "kubectl", "-n", k.ns, "patch", "deployment", k.deployment(), "--type", "json", "-p",
			`[{"op":"add","path":"/spec/template/spec/containers/0/command","value":["/bin/sh","-c","KAFSCALE_PROXY_TLS_PROFILE= exec /usr/local/bin/kafscale-proxy"]}]`)
		k.deniedByPolicy("args override", "kubectl", "-n", k.ns, "patch", "deployment", k.deployment(), "--type", "json", "-p",
			`[{"op":"add","path":"/spec/template/spec/containers/0/args","value":["--help"]}]`)
		k.deniedByPolicy("full object writer with image and annotation", "kubectl", "-n", k.ns, "patch", "deployment", k.deployment(), "--type", "strategic", "-p",
			`{"metadata":{"annotations":{"kafscale.io/proxy-image":"ghcr.io/kafscale/kafscale-proxy:v1.0.0"}},"spec":{"template":{"spec":{"containers":[{"name":"proxy","image":"ghcr.io/kafscale/kafscale-proxy:v1.0.0"}]}}}}`)
		k.must("kubectl", "-n", k.ns, "annotate", "deployment", k.deployment(), "kafscale.io/pq-allow-downgrade=true")
		k.deniedByPolicy("weaker env with only the Deployment annotation", "kubectl", "-n", k.ns, "set", "env", "deployment/"+k.deployment(), authn.TLSProfileEnv+"=")
		k.deniedByPolicy("command override with only the Deployment annotation", "kubectl", "-n", k.ns, "patch", "deployment", k.deployment(), "--type", "json", "-p",
			`[{"op":"add","path":"/spec/template/spec/containers/0/command","value":["/bin/sh"]}]`)
		k.must("kubectl", "-n", k.ns, "annotate", "deployment", k.deployment(), "kafscale.io/pq-allow-downgrade-")
		k.expectState("after edits", authn.TLSProfileStrict+"/false", "", authn.TLSProfileStrict, "")
	})

	t.Run("floor", func(t *testing.T) {
		k.t = t
		k.deniedByPolicy("floor edit", "kubectl", "-n", k.ns, "patch", "clusterproxytlsfloor", k.floor(), "--type", "merge", "-p", `{"spec":{"profile":"`+authn.TLSProfileHybridCNSA+`"}}`)
		k.deniedByPolicy("floor requirePQ edit", "kubectl", "-n", k.ns, "patch", "clusterproxytlsfloor", k.floor(), "--type", "merge", "-p", `{"spec":{"requirePQ":false,"profile":""}}`)
		k.deniedByPolicy("floor delete", "kubectl", "-n", k.ns, "delete", "clusterproxytlsfloor", k.floor())
		k.expectState("after floor attempts", authn.TLSProfileStrict+"/false", "", authn.TLSProfileStrict, "")
	})

	t.Run("helm paths", func(t *testing.T) {
		k.t = t
		out, err := k.helm("upgrade", hybrid)
		k.denied("helm upgrade with lower values", out, err, "would lower the policy")
		out, err = k.helm("upgrade", hybrid, "proxy.tls.pq.requirePQ=false", "--dry-run=server")
		k.denied("helm upgrade server dry run with lower values", out, err, "would lower the policy", "denied request")
		out, err = k.run("helm", "rollback", k.release, "1", "--namespace", k.ns)
		k.denied("helm rollback to a weaker revision", out, err, "denied request")
		k.expectState("after helm attempts", authn.TLSProfileStrict+"/false", "", authn.TLSProfileStrict, "")
		out, err = k.helm("upgrade", hybrid, "fullnameOverride=other")
		k.denied("helm upgrade with a rename and lower values", out, err, "would lower the policy")
		out, err = k.helm("upgrade", "fullnameOverride=other")
		k.denied("helm upgrade with a rename and the policy off", out, err, "would lower the policy")
		renamedLower := k.template("templates/proxy-deployment.yaml", hybrid, "fullnameOverride=other")
		k.must("kubectl", "-n", k.ns, "apply", "-f", renamedLower)
		k.deniedByPolicy("a weaker Pod with the release labels after a renamed Deployment", "kubectl", "-n", k.ns, "apply", "--dry-run=server", "-f", k.weakerProxyPod("weaker-renamed", authn.TLSProfileHybridCNSA))
		k.must("kubectl", "-n", k.ns, "delete", "deployment", "other-proxy")
		renamedOff := k.template("templates/proxy-deployment.yaml", "fullnameOverride=other")
		k.must("kubectl", "-n", k.ns, "apply", "-f", renamedOff)
		k.deniedByPolicy("a weaker Pod with the release labels after a renamed Deployment with the policy off", "kubectl", "-n", k.ns, "apply", "--dry-run=server", "-f", k.weakerProxyPod("weaker-renamed-off", ""))
		k.must("kubectl", "-n", k.ns, "delete", "deployment", "other-proxy")
		renamedSame := k.template("templates/proxy-deployment.yaml", strict, "fullnameOverride=other")
		k.must("kubectl", "-n", k.ns, "apply", "-f", renamedSame)
		k.must("kubectl", "-n", k.ns, "delete", "deployment", "other-proxy")
		k.expectState("after rename attempts", authn.TLSProfileStrict+"/false", "", authn.TLSProfileStrict, "")
		k.mustHelm("upgrade", strict)
	})

	t.Run("allowed downgrade and full disable", func(t *testing.T) {
		k.t = t
		k.mustHelm("upgrade", hybrid, allow)
		k.expectState("annotated downgrade", authn.TLSProfileHybridCNSA+"/false", "true", authn.TLSProfileHybridCNSA, "true")
		k.mustHelm("upgrade", hybrid)
		k.clearFloorAllow()
		k.expectState("annotation cleared", authn.TLSProfileHybridCNSA+"/false", "", authn.TLSProfileHybridCNSA, "")
		out, err := k.helm("upgrade")
		k.denied("full disable without the annotation", out, err, "would lower the policy")
		k.annotateFloor()
		k.mustHelm("upgrade", allow)
		k.expectState("full disable", "/false", "true", "", "true")
		k.mustHelm("upgrade")
		k.clearFloorAllow()
		gotFloor, _, gotProfile, gotAllow := k.state()
		if gotFloor != "/false" || gotProfile != "" || gotAllow != "" {
			t.Fatalf("plain upgrade after a full disable left a stuck state: floor=%q profile=%q allow=%q", gotFloor, gotProfile, gotAllow)
		}
		k.mustHelm("upgrade", strict)
		k.expectState("re-enable", authn.TLSProfileStrict+"/false", "", authn.TLSProfileStrict, "")
		waitForProxyTLSDowngradeDeny(t, ctx, k.ns, k.deployment())
	})

	t.Run("operator floor objects", func(t *testing.T) {
		k.t = t
		if out, err := k.run("kubectl", "auth", "can-i", "get", "clusterproxytlsfloors.kafscale.io", "--as=system:serviceaccount:"+k.ns+":"+k.release+"-kafscale"); err != nil {
			t.Fatalf("the operator service account cannot get ClusterProxyTLSFloor objects: %v\n%s", err, out)
		}
		name := k.ns + ".tenant.demo"
		manifest := `apiVersion: kafscale.io/v1
kind: ClusterProxyTLSFloor
metadata:
  name: ` + name + `
  labels:
    app: kafscale-proxy-tls-floor
    cluster: demo
    kafscale.io/cluster-namespace: tenant
    kafscale.io/operator-release: ` + k.ns + "." + k.release + `
  annotations:
    kafscale.io/cluster: demo
    kafscale.io/cluster-namespace: tenant
spec:
  namespace: ` + k.ns + `
  profile: ` + authn.TLSProfileStrict + `
  requirePQ: false
  image: ghcr.io/kafscale/kafscale-lfs-proxy:v2
  ports:
    - "9092"
    - "8080"
    - "9095"
  services:
    - demo-lfs-proxy
    - demo-lfs-proxy-metrics
  secrets:
    - tls
    - identity
  serviceType: LoadBalancer
`
		path := filepath.Join(t.TempDir(), "operator-floor.yaml")
		if err := os.WriteFile(path, []byte(manifest), 0o600); err != nil {
			t.Fatal(err)
		}
		lower := `{"spec":{"profile":""}}`
		k.asOperator("apply", "-f", path)
		k.deniedByPolicy("operator floor edit", "kubectl", "patch", "clusterproxytlsfloor", name, "--type", "merge", "-p", `{"spec":{"profile":"`+authn.TLSProfileHybridCNSA+`"}}`)
		k.deniedByPolicy("operator floor label removal", "kubectl", "label", "clusterproxytlsfloor", name, "app-")
		k.deniedByPolicy("operator floor delete", "kubectl", "delete", "clusterproxytlsfloor", name)
		k.asOperator("annotate", "clusterproxytlsfloor", name, "kafscale.io/pq-allow-downgrade=true")
		k.asOperator("patch", "clusterproxytlsfloor", name, "--type", "merge", "-p", lower)
		k.asOperator("delete", "clusterproxytlsfloor", name)
	})

	t.Run("broker namespace", func(t *testing.T) {
		k.t = t
		k.brokerNamespace(t)
	})
	t.Run("uninstall and reinstall", func(t *testing.T) {
		k.t = t
		k.uninstallKeepingFloor()
		if out, err := k.kubectl("get", "clusterproxytlsfloor", k.floor()); err != nil {
			t.Fatalf("uninstall removed the floor:\n%s", out)
		}
		out, err := k.helm("install", hybrid)
		k.denied("reinstall with a lower profile", out, err, "would lower the policy")
		k.mustHelm("install", strict)
		k.expectState("reinstall", authn.TLSProfileStrict+"/false", "", authn.TLSProfileStrict, "")
		waitForProxyTLSDowngradeDeny(t, ctx, k.ns, k.deployment())
		k.uninstallKeepingFloor()
		k.lowerAndDeleteFloor()
		out, err = k.helm("install", strict)
		k.denied("install with a binding and no floor", out, err, "exists but the ClusterProxyTLSFloor")
		k.must("kubectl", "delete", "validatingadmissionpolicybinding", k.policy("proxy-tls-dep"), k.policy("proxy-tls-floor"))
		waitForUnguardedDeployments(t, ctx, k.ns)
		k.mustHelm("install", strict)
		k.expectState("install after the recovery", authn.TLSProfileStrict+"/false", "", authn.TLSProfileStrict, "")
		waitForProxyTLSDowngradeDeny(t, ctx, k.ns, k.deployment())
	})

	t.Run("gitops style apply and recreate", func(t *testing.T) {
		k.t = t
		lower := k.template("templates/proxy-deployment.yaml", hybrid)
		same := k.template("templates/proxy-deployment.yaml", strict)
		k.deniedByPolicy("gitops apply of lower values over the live object", "kubectl", "-n", k.ns, "apply", "-f", lower)
		k.must("kubectl", "-n", k.ns, "delete", "deployment", k.deployment())
		k.deniedByPolicy("recreate with lower values", "kubectl", "-n", k.ns, "apply", "-f", lower)
		k.deniedByPolicy("recreate with lower values using create", "kubectl", "-n", k.ns, "create", "-f", lower)
		k.must("kubectl", "-n", k.ns, "apply", "-f", same)
		k.deniedByPolicy("gitops apply of lower values after recreate", "kubectl", "-n", k.ns, "apply", "-f", lower)
		swapped := strings.ReplaceAll(readFileString(t, same), ` image: "ghcr.io/kafscale/kafscale-proxy:`, ` image: "ghcr.io/kafscale/kafscale-proxy-other:`)
		swappedPath := filepath.Join(t.TempDir(), "swapped.yaml")
		if err := os.WriteFile(swappedPath, []byte(swapped), 0o600); err != nil {
			t.Fatal(err)
		}
		k.must("kubectl", "-n", k.ns, "delete", "deployment", k.deployment())
		k.deniedByPolicy("recreate with another image", "kubectl", "-n", k.ns, "apply", "-f", swappedPath)
		k.must("kubectl", "-n", k.ns, "apply", "-f", same)
	})

}

func waitForUnguardedDeployments(t *testing.T, ctx context.Context, ns string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var last string
	for time.Now().Before(deadline) {
		cmd := exec.CommandContext(ctx, "kubectl", "-n", ns, "create", "deployment", "pq-probe", "--image=registry.k8s.io/pause:3.10", "--dry-run=server")
		applyKubeconfigEnv(cmd)
		out, err := cmd.CombinedOutput()
		last = string(out)
		if err == nil {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for the removed binding to stop denying Deployments:\n%s", last)
}

func readFileString(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func waitForProxyTLSDowngradeDeny(t *testing.T, ctx context.Context, ns, deploy string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	var last string
	for time.Now().Before(deadline) {
		cmd := exec.CommandContext(ctx, "kubectl", "-n", ns, "set", "env", "deployment/"+deploy, authn.TLSProfileEnv+"="+authn.TLSProfileHybridCNSA, "--dry-run=server")
		applyKubeconfigEnv(cmd)
		out, err := cmd.CombinedOutput()
		last = string(out)
		if err != nil {
			last += err.Error()
		}
		if err != nil && strings.Contains(last, "denied request") {
			return
		}
		if strings.Contains(last, "fails to evaluate") || strings.Contains(last, "resulted in error") {
			t.Fatalf("admission policy expression failed:\n%s", last)
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for admission to deny a dry-run downgrade:\n%s", last)
}

func waitForValidatingAdmissionPolicy(t *testing.T, ctx context.Context, name string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	var last string
	for time.Now().Before(deadline) {
		cmd := exec.CommandContext(ctx, "kubectl", "get", "validatingadmissionpolicy", name, "-o", "json")
		applyKubeconfigEnv(cmd)
		raw, err := cmd.CombinedOutput()
		last = string(raw)
		if err == nil && strings.Contains(last, `"typeChecking"`) {
			if strings.Contains(last, `"expressionWarnings"`) && !strings.Contains(last, `"expressionWarnings":[]`) && !strings.Contains(last, `"expressionWarnings": []`) {
				t.Fatalf("validating admission policy %s has type-check warnings:\n%s", name, last)
			}
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for validating admission policy %s type checking:\n%s", name, last)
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
