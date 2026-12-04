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
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/pkg/authn"
	"k8s.io/apimachinery/pkg/util/wait"
)

const kindTenantUser = "tenant-dev"

func (k *proxyTLSKind) asTenant(args ...string) (string, error) {
	return k.run("kubectl", append([]string{"--as=" + kindTenantUser}, args...)...)
}

func (k *proxyTLSKind) asUser(user string, args ...string) (string, error) {
	return k.run("kubectl", append([]string{"--as=" + user}, args...)...)
}

func (k *proxyTLSKind) tenantDenied(label, want string, args ...string) {
	k.t.Helper()
	out, err := k.asTenant(args...)
	k.denied(label, out, err, want)
}

func (k *proxyTLSKind) applyManifest(as func(args ...string) (string, error), name, manifest string) (string, error) {
	path := filepath.Join(k.t.TempDir(), name+".yaml")
	if err := os.WriteFile(path, []byte(manifest), 0o600); err != nil {
		k.t.Fatal(err)
	}
	return as("apply", "-f", path)
}

func (k *proxyTLSKind) asOperatorRun(args ...string) (string, error) {
	return k.run("kubectl", append([]string{"--as=system:serviceaccount:" + k.ns + ":" + k.release + "-kafscale"}, args...)...)
}

func kindNetworkPolicy(namespace, name, selector string) string {
	return `apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: ` + name + `
  namespace: ` + namespace + `
spec:
  podSelector: ` + selector + `
  ingress:
    - {}
`
}

func kindKeyWorkload(namespace, kind, name string) string {
	head := `apiVersion: v1
kind: Pod
metadata:
  name: ` + name + `
  namespace: ` + namespace + `
spec:
`
	indent := ""
	if kind != "Pod" {
		head = `apiVersion: apps/v1
kind: ` + kind + `
metadata:
  name: ` + name + `
  namespace: ` + namespace + `
spec:
  replicas: 1
  serviceName: ` + name + `
  selector:
    matchLabels:
      app: ` + name + `
  template:
    metadata:
      labels:
        app: ` + name + `
        cluster: demo
    spec:
`
		if kind == "Deployment" {
			head = strings.Replace(head, "  serviceName: "+name+"\n", "", 1)
			head = strings.Replace(head, "        cluster: demo\n", "", 1)
		}
		if name == "demo-broker" {
			head = strings.ReplaceAll(head, "app: "+name, "app: kafscale-broker")
		}
		indent = "    "
	}
	body := `containers:
  - name: main
    image: registry.k8s.io/pause:3.10
    imagePullPolicy: IfNotPresent
volumes:
  - name: identity
    secret:
      secretName: identity
`
	lines := strings.Split(strings.TrimSuffix(body, "\n"), "\n")
	for i, line := range lines {
		lines[i] = "  " + indent + line
	}
	return head + strings.Join(lines, "\n") + "\n"
}

func (k *proxyTLSKind) brokerNamespace(t *testing.T) {
	tenant := k.ns + "-tenant"
	name := k.ns + "." + tenant + ".demo"
	t.Cleanup(func() {
		_, _ = k.asOperatorRun("annotate", "clusterproxytlsfloor", name, "kafscale.io/pq-allow-downgrade=true", "--overwrite")
		_, _ = k.asOperatorRun("patch", "clusterproxytlsfloor", name, "--type", "merge", "-p", `{"spec":{"profile":""}}`)
		_, _ = k.asOperatorRun("delete", "clusterproxytlsfloor", name, "--ignore-not-found")
		_, _ = k.run("kubectl", "delete", "namespace", tenant, "--ignore-not-found", "--wait=false")
	})
	k.asMasters("create", "namespace", tenant)
	k.asMasters("-n", tenant, "create", "secret", "generic", "identity", "--from-literal=key=value")
	k.asMasters("-n", tenant, "create", "rolebinding", "tenant-edit", "--clusterrole=edit", "--user="+kindTenantUser)
	k.asMasters("-n", tenant, "create", "role", "tenant-debug", "--verb=patch,update", "--resource=pods/ephemeralcontainers")
	k.asMasters("-n", tenant, "create", "rolebinding", "tenant-debug", "--role=tenant-debug", "--user="+kindTenantUser)
	k.asMasters("-n", tenant, "create", "rolebinding", "operator-edit", "--clusterrole=edit", "--serviceaccount="+k.ns+":"+k.release+"-kafscale")
	k.asMasters("-n", tenant, "create", "rolebinding", "job-edit", "--clusterrole=edit", "--serviceaccount=kube-system:job-controller")

	floor := `apiVersion: kafscale.io/v1
kind: ClusterProxyTLSFloor
metadata:
  name: ` + name + `
  labels:
    app: kafscale-proxy-tls-floor
    cluster: demo
    kafscale.io/cluster-namespace: ` + tenant + `
    kafscale.io/operator-release: ` + k.ns + "." + k.release + `
  annotations:
    kafscale.io/cluster: demo
    kafscale.io/cluster-namespace: ` + tenant + `
    kafscale.io/identity-secret: identity
spec:
  namespace: ` + k.ns + `
  profile: ` + authn.TLSProfileStrict + `
  requirePQ: false
  image: ghcr.io/kafscale/kafscale-lfs-proxy:v2
  ports:
    - "9092"
  services:
    - demo-lfs-proxy
    - demo-lfs-proxy-metrics
  secrets:
    - identity
  serviceType: ClusterIP
`
	if out, err := k.applyManifest(k.asOperatorRun, "floor", floor); err != nil {
		t.Fatalf("the operator floor was refused: %v\n%s", err, truncateOutput(out))
	}
	brokers := `{"matchLabels": {"app": "kafscale-broker", "cluster": "demo"}}`
	var last string
	err := wait.PollUntilContextTimeout(k.ctx, 250*time.Millisecond, 60*time.Second, true, func(context.Context) (bool, error) {
		out, err := k.applyManifest(func(args ...string) (string, error) {
			return k.asTenant(append(args, "--dry-run=server")...)
		}, "probe", kindNetworkPolicy(tenant, "probe", brokers))
		last = out
		return err != nil && strings.Contains(out, "denied request"), nil
	})
	if err != nil {
		t.Fatalf("the broker NetworkPolicy guard never became active:\n%s", truncateOutput(last))
	}

	if out, err := k.applyManifest(k.asOperatorRun, "broker", kindKeyWorkload(tenant, "StatefulSet", "demo-broker")); err != nil {
		t.Fatalf("the operator could not write the broker StatefulSet: %v\n%s", err, truncateOutput(out))
	}
	k.must("kubectl", "-n", tenant, "rollout", "status", "statefulset/demo-broker", "--timeout=180s")
	if out, err := k.applyManifest(k.asOperatorRun, "operator-np", kindNetworkPolicy(tenant, "demo-broker-kafka", brokers)); err != nil {
		t.Fatalf("the operator could not write its NetworkPolicy: %v\n%s", err, truncateOutput(out))
	}

	npDenial := "only the KafScale operator, a cluster admin, or a trusted subject may write a NetworkPolicy"
	for label, selector := range map[string]string{"the broker labels": brokers, "every pod": "{}", "an In expression": `{"matchExpressions": [{"key": "app", "operator": "In", "values": ["kafscale-broker"]}]}`} {
		out, err := k.applyManifest(k.asTenant, "open", kindNetworkPolicy(tenant, "open", selector))
		k.denied("a tenant NetworkPolicy selecting "+label, out, err, npDenial)
	}
	k.tenantDenied("a tenant deleting the operator NetworkPolicy", npDenial, "-n", tenant, "delete", "networkpolicy", "demo-broker-kafka")
	if out, err := k.applyManifest(k.asTenant, "web", kindNetworkPolicy(tenant, "web", `{"matchLabels": {"app": "web"}}`)); err != nil {
		t.Fatalf("an unrelated tenant NetworkPolicy was refused: %v\n%s", err, truncateOutput(out))
	}

	podDenial := "only the broker StatefulSet and the proxy may run pods"
	out, err := k.applyManifest(k.asTenant, "key-pod", kindKeyWorkload(tenant, "Pod", "key-pod"))
	k.denied("a tenant Pod mounting the forwarding key", out, err, podDenial)
	asJob := func(args ...string) (string, error) {
		return k.asUser("system:serviceaccount:kube-system:job-controller", args...)
	}
	out, err = k.applyManifest(asJob, "job-key", kindKeyWorkload(tenant, "Pod", "job-key"))
	k.denied("the Job controller creating a Pod that mounts the forwarding key", out, err, podDenial)
	out, err = k.applyManifest(asJob, "job-np", kindNetworkPolicy(tenant, "job-open", brokers))
	k.denied("the Job controller writing a NetworkPolicy that selects brokers", out, err, npDenial)
	k.tenantDenied("a tenant debug container on a broker Pod", podDenial, "-n", tenant, "debug", "demo-broker-0", "--image=busybox:1.36", "--profile=general")
	k.tenantDenied("a tenant exec into a broker Pod", "exec, attach and port-forward", "-n", tenant, "exec", "demo-broker-0", "--", "/pause")
	k.tenantDenied("a tenant attach to a broker Pod", "exec, attach and port-forward", "-n", tenant, "attach", "demo-broker-0")
	k.tenantDenied("a tenant scaling the broker StatefulSet by patch", "only the KafScale operator, a cluster admin, or a trusted subject may write the broker StatefulSet", "-n", tenant, "patch", "statefulset", "demo-broker", "--type", "merge", "-p", `{"spec":{"template":{"metadata":{"annotations":{"x":"y"}}}}}`)

	if out, err := k.applyManifest(k.asTenant, "rogue", kindKeyWorkload(tenant, "Deployment", "rogue")); err != nil {
		t.Fatalf("the tenant Deployment itself is admitted: %v\n%s", err, truncateOutput(out))
	}
	k.must("kubectl", "-n", tenant, "wait", "--for=condition=ReplicaFailure", "deployment/rogue", "--timeout=120s")
	if out := k.must("kubectl", "-n", tenant, "get", "pods", "-l", "app=rogue", "-o", "name"); strings.TrimSpace(out) != "" {
		t.Fatalf("a Pod of a tenant workload got the forwarding key:\n%s", out)
	}
}
