// Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
// Licensed under the Apache License, Version 2.0 (the "License").

//go:build e2e

package chart

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	"github.com/KafScale/platform/v2/pkg/authn"
	"github.com/KafScale/platform/v2/pkg/operator"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/wait"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"
)

const (
	admissionNamespace    = "pq-admission"
	admissionRelease      = "pq"
	allowAnnotation       = "kafscale.io/pq-allow-downgrade"
	allowExternalIPsLabel = "kafscale.io/allow-external-ips"
	floorName             = admissionNamespace + "." + admissionRelease
)

var (
	floorGVK = schema.GroupVersionKind{Group: "kafscale.io", Version: "v1", Kind: "ClusterProxyTLSFloor"}
	chartDir = filepath.Join("..", "..", "deploy", "helm", "kafscale")
	crdDir   = filepath.Join("..", "..", "pkg", "operator", "crds")
)

type pqCluster struct {
	t          *testing.T
	cfg        *rest.Config
	c          client.Client
	kubeconfig string
}

func requirePQEnv(t *testing.T) {
	t.Helper()
	if os.Getenv("KAFSCALE_E2E_AUTH") != "1" || os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("set KAFSCALE_E2E_AUTH=1 and KUBEBUILDER_ASSETS to Kubernetes 1.35 envtest assets")
	}
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm is required")
	}
}

func startPQCluster(t *testing.T, crds ...string) *pqCluster {
	t.Helper()
	requirePQEnv(t)
	env := &envtest.Environment{CRDDirectoryPaths: crds, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	c, err := client.New(cfg, client.Options{Scheme: pqScheme()})
	if err != nil {
		t.Fatal(err)
	}
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(kubeconfig, env.KubeConfig, 0o600); err != nil {
		t.Fatal(err)
	}
	return &pqCluster{t: t, cfg: cfg, c: c, kubeconfig: kubeconfig}
}

func (p *pqCluster) as(user string) client.Client {
	p.t.Helper()
	cfg := rest.CopyConfig(p.cfg)
	cfg.Impersonate = rest.ImpersonationConfig{UserName: user, Groups: []string{"system:masters"}}
	c, err := client.New(cfg, client.Options{Scheme: pqScheme()})
	if err != nil {
		p.t.Fatal(err)
	}
	return c
}

func pqScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = kafscalev1.AddToScheme(scheme)
	return scheme
}

func (p *pqCluster) namespace(name string) *unstructured.Unstructured {
	p.t.Helper()
	ns := &unstructured.Unstructured{}
	ns.SetGroupVersionKind(schema.GroupVersionKind{Version: "v1", Kind: "Namespace"})
	ns.SetName(name)
	ns.SetLabels(map[string]string{"kubernetes.io/metadata.name": name})
	if err := p.c.Create(context.Background(), ns); err != nil {
		p.t.Fatal(err)
	}
	return ns
}

func (p *pqCluster) get(gvk schema.GroupVersionKind, namespace, name string) *unstructured.Unstructured {
	p.t.Helper()
	live := &unstructured.Unstructured{}
	live.SetGroupVersionKind(gvk)
	if err := p.c.Get(context.Background(), client.ObjectKey{Namespace: namespace, Name: name}, live); err != nil {
		p.t.Fatal(err)
	}
	return live
}

func (p *pqCluster) floor() *unstructured.Unstructured {
	p.t.Helper()
	return p.get(floorGVK, "", floorName)
}

func (p *pqCluster) setFloor(mutate func(floor *unstructured.Unstructured), opts ...client.UpdateOption) error {
	live := p.floor()
	mutate(live)
	return p.c.Update(context.Background(), live, opts...)
}

func (p *pqCluster) annotateFloor() error {
	return p.setFloor(func(floor *unstructured.Unstructured) {
		annotations := floor.GetAnnotations()
		if annotations == nil {
			annotations = map[string]string{}
		}
		annotations[allowAnnotation] = "true"
		floor.SetAnnotations(annotations)
	})
}

func (p *pqCluster) apply(docs []*unstructured.Unstructured) error {
	return applyDocs(context.Background(), p.c, docs)
}

func (p *pqCluster) waitForAdmissionPolicies() {
	p.t.Helper()
	var last string
	err := wait.PollUntilContextTimeout(context.Background(), 250*time.Millisecond, 60*time.Second, true, func(context.Context) (bool, error) {
		list := &unstructured.UnstructuredList{}
		list.SetGroupVersionKind(schema.GroupVersionKind{Group: "admissionregistration.k8s.io", Version: "v1", Kind: "ValidatingAdmissionPolicyList"})
		if err := p.c.List(context.Background(), list); err != nil {
			last = err.Error()
			return false, nil
		}
		if len(list.Items) == 0 {
			last = "no validating admission policies"
			return false, nil
		}
		for i := range list.Items {
			policy := &list.Items[i]
			_, found, _ := unstructured.NestedMap(policy.Object, "status", "typeChecking")
			if !found {
				last = policy.GetName() + " has no typeChecking"
				return false, nil
			}
			warnings, _, _ := unstructured.NestedSlice(policy.Object, "status", "typeChecking", "expressionWarnings")
			if len(warnings) > 0 {
				p.t.Fatalf("validating admission policy %s has type-check warnings: %v", policy.GetName(), warnings)
			}
		}
		return true, nil
	})
	if err != nil {
		p.t.Fatal("timed out waiting for validating admission policy type checking:", last)
	}
}

func (p *pqCluster) activate(probe func() error) {
	p.t.Helper()
	p.waitForAdmissionPolicies()
	var last error
	err := wait.PollUntilContextTimeout(context.Background(), 250*time.Millisecond, 60*time.Second, true, func(context.Context) (bool, error) {
		last = probe()
		return last != nil && policyDenied(last), nil
	})
	if err != nil {
		p.t.Fatal("the admission policy never became active", last)
	}
}

func policyDenied(err error) bool {
	message := err.Error()
	return strings.Contains(message, "denied request") || strings.Contains(message, "ValidatingAdmissionPolicy")
}

func assertDenied(t *testing.T, name string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s was admitted", name)
	}
	message := err.Error()
	if strings.Contains(message, "fails to evaluate") || strings.Contains(message, "resulted in error") || strings.Contains(message, "no params found") {
		t.Fatalf("%s failed on a policy error: %v", name, err)
	}
	if !policyDenied(err) {
		t.Fatalf("%s failed for an unexpected reason: %v", name, err)
	}
}

func assertDeniedWith(t *testing.T, name string, err error, want string) {
	t.Helper()
	assertDenied(t, name, err)
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("%s was denied for another reason, want %q: %v", name, want, err)
	}
}

func assertAdmitted(t *testing.T, name string, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s must be admitted: %v", name, err)
	}
}

func renderDocs(t *testing.T, showOnly string, extra ...string) []*unstructured.Unstructured {
	t.Helper()
	args := append([]string{"template", admissionRelease, chartDir, "--namespace", admissionNamespace, "--show-only", showOnly,
		"--set", "proxy.enabled=true", "--set", "proxy.replicaCount=0",
		"--set", "proxy.security.tlsSecretRef=tls", "--set", "proxy.security.identitySecretRef=identity",
		"--api-versions", "admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy"}, extra...)
	out, err := exec.Command("helm", args...).CombinedOutput()
	if err != nil {
		t.Fatal(err, string(out))
	}
	var docs []*unstructured.Unstructured
	for _, raw := range strings.Split(string(out), "\n---\n") {
		obj := &unstructured.Unstructured{}
		if err := yaml.Unmarshal([]byte(raw), &obj.Object); err != nil {
			t.Fatal(err)
		}
		if len(obj.Object) > 0 {
			docs = append(docs, obj)
		}
	}
	return docs
}

func applyDocs(ctx context.Context, c client.Client, docs []*unstructured.Unstructured) error {
	for _, doc := range docs {
		doc = doc.DeepCopy()
		doc.SetNamespace(namespaceFor(doc))
		existing := &unstructured.Unstructured{}
		existing.SetGroupVersionKind(doc.GroupVersionKind())
		err := c.Get(ctx, client.ObjectKeyFromObject(doc), existing)
		switch {
		case apierrors.IsNotFound(err):
			if err := c.Create(ctx, doc); err != nil {
				return err
			}
		case err != nil:
			return err
		default:
			doc.SetResourceVersion(existing.GetResourceVersion())
			if err := c.Update(ctx, doc); err != nil {
				return err
			}
		}
	}
	return nil
}

func namespaceFor(doc *unstructured.Unstructured) string {
	switch doc.GetKind() {
	case "ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding", "ClusterProxyTLSFloor", "CustomResourceDefinition", "ClusterRole", "ClusterRoleBinding":
		return ""
	}
	return admissionNamespace
}

func setContainerField(t *testing.T, obj *unstructured.Unstructured, path []string, mutate func(container map[string]any)) {
	t.Helper()
	containers, _, err := unstructured.NestedSlice(obj.Object, append(path, "containers")...)
	if err != nil || len(containers) == 0 {
		t.Fatal("object has no containers", err)
	}
	mutate(containers[0].(map[string]any))
	if err := unstructured.SetNestedSlice(obj.Object, containers, append(path, "containers")...); err != nil {
		t.Fatal(err)
	}
}

func envWith(env []any, name, value string) []any {
	out := make([]any, 0, len(env)+1)
	replaced := false
	for _, entry := range env {
		item := entry.(map[string]any)
		if item["name"] == name {
			out = append(out, map[string]any{"name": name, "value": value})
			replaced = true
			continue
		}
		out = append(out, entry)
	}
	if !replaced {
		out = append(out, map[string]any{"name": name, "value": value})
	}
	return out
}

func podFromTemplate(t *testing.T, template *unstructured.Unstructured, name string, labels map[string]string) *unstructured.Unstructured {
	t.Helper()
	spec, found, err := unstructured.NestedMap(template.Object, "spec", "template", "spec")
	if err != nil || !found {
		t.Fatal("template has no pod spec", err)
	}
	pod := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "Pod", "spec": spec}}
	pod.SetName(name)
	pod.SetNamespace(template.GetNamespace())
	pod.SetLabels(labels)
	return pod
}

func podSpec(pod *unstructured.Unstructured) map[string]any {
	return pod.Object["spec"].(map[string]any)
}

func mutateProxyContainer(pod *unstructured.Unstructured, mutate func(container map[string]any)) {
	mutate(podSpec(pod)["containers"].([]any)[0].(map[string]any))
}

func podVariants(base *unstructured.Unstructured, image, profileEnv string) map[string]*unstructured.Unstructured {
	variant := func(name string, mutate func(pod *unstructured.Unstructured)) *unstructured.Unstructured {
		pod := base.DeepCopy()
		pod.SetName(name)
		mutate(pod)
		return pod
	}
	return map[string]*unstructured.Unstructured{
		"a weaker bare Pod": variant("weaker", func(pod *unstructured.Unstructured) {
			mutateProxyContainer(pod, func(container map[string]any) {
				env, _, _ := unstructured.NestedSlice(container, "env")
				container["env"] = envWith(env, profileEnv, "")
			})
		}),
		"a Pod with a sidecar": variant("sidecar", func(pod *unstructured.Unstructured) {
			podSpec(pod)["containers"] = append(podSpec(pod)["containers"].([]any), map[string]any{"name": "tls-terminator", "image": "busybox:1.36"})
		}),
		"a Pod with an init container": variant("init", func(pod *unstructured.Unstructured) {
			podSpec(pod)["initContainers"] = []any{map[string]any{"name": "copy", "image": image}}
		}),
		"a Pod with another image": variant("image", func(pod *unstructured.Unstructured) {
			mutateProxyContainer(pod, func(container map[string]any) { container["image"] = "ghcr.io/kafscale/kafscale-proxy:v1.0.0" })
		}),
		"a Pod with a command": variant("command", func(pod *unstructured.Unstructured) {
			mutateProxyContainer(pod, func(container map[string]any) { container["command"] = []any{"/bin/sh"} })
		}),
		"a Pod with args": variant("args", func(pod *unstructured.Unstructured) {
			mutateProxyContainer(pod, func(container map[string]any) { container["args"] = []any{"--help"} })
		}),
		"a Pod with a foreign mount": variant("mount", func(pod *unstructured.Unstructured) {
			podSpec(pod)["volumes"] = append(podSpec(pod)["volumes"].([]any), map[string]any{"name": "bin", "emptyDir": map[string]any{}})
			mutateProxyContainer(pod, func(container map[string]any) {
				mounts, _, _ := unstructured.NestedSlice(container, "volumeMounts")
				container["volumeMounts"] = append(mounts, map[string]any{"name": "bin", "mountPath": "/usr/local/bin"})
			})
		}),
		"a Pod with a duplicate profile": variant("duplicate", func(pod *unstructured.Unstructured) {
			mutateProxyContainer(pod, func(container map[string]any) {
				env, _, _ := unstructured.NestedSlice(container, "env")
				container["env"] = append(env, map[string]any{"name": profileEnv, "value": ""})
			})
		}),
	}
}

func requestEphemeral(ctx context.Context, c client.Client, key client.ObjectKey) error {
	pod := &unstructured.Unstructured{}
	pod.SetGroupVersionKind(schema.GroupVersionKind{Version: "v1", Kind: "Pod"})
	if err := c.Get(ctx, key, pod); err != nil {
		return err
	}
	target, _ := podSpec(pod)["containers"].([]any)[0].(map[string]any)["name"].(string)
	podSpec(pod)["ephemeralContainers"] = []any{map[string]any{"name": "debugger", "image": "busybox:1.36", "targetContainerName": target}}
	return c.SubResource("ephemeralcontainers").Update(ctx, pod)
}

func serviceObject(namespace, name string, selector map[string]string, port any) *unstructured.Unstructured {
	svc := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "Service"}}
	svc.SetName(name)
	svc.SetNamespace(namespace)
	sel := map[string]any{}
	for k, v := range selector {
		sel[k] = v
	}
	_ = unstructured.SetNestedField(svc.Object, sel, "spec", "selector")
	_ = unstructured.SetNestedSlice(svc.Object, []any{map[string]any{"name": "kafka", "port": int64(9092), "targetPort": port, "protocol": "TCP"}}, "spec", "ports")
	return svc
}

func endpointSlice(namespace, name, service string) *unstructured.Unstructured {
	slice := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice", "addressType": "IPv4"}}
	slice.SetName(name)
	slice.SetNamespace(namespace)
	slice.SetLabels(map[string]string{"kubernetes.io/service-name": service})
	slice.Object["endpoints"] = []any{map[string]any{"addresses": []any{"10.0.0.9"}}}
	slice.Object["ports"] = []any{map[string]any{"name": "kafka", "port": int64(9092)}}
	return slice
}

func floorOf(name, namespace, profile string) *unstructured.Unstructured {
	floor := &unstructured.Unstructured{}
	floor.SetGroupVersionKind(floorGVK)
	floor.SetName(name)
	_ = unstructured.SetNestedField(floor.Object, namespace, "spec", "namespace")
	_ = unstructured.SetNestedField(floor.Object, profile, "spec", "profile")
	_ = unstructured.SetNestedField(floor.Object, false, "spec", "requirePQ")
	return floor
}

func profileName(strict bool) string {
	if strict {
		return authn.TLSProfileStrict
	}
	return authn.TLSProfileHybridCNSA
}

func withExternalIPs(svc *unstructured.Unstructured) *unstructured.Unstructured {
	_ = unstructured.SetNestedStringSlice(svc.Object, []string{"10.1.1.1"}, "spec", "externalIPs")
	return svc
}

func statusWrite(ctx context.Context, c client.Client, name string) error {
	svc := &unstructured.Unstructured{}
	svc.SetGroupVersionKind(schema.GroupVersionKind{Version: "v1", Kind: "Service"})
	if err := c.Get(ctx, client.ObjectKey{Namespace: admissionNamespace, Name: name}, svc); err != nil {
		return err
	}
	_ = unstructured.SetNestedSlice(svc.Object, []any{map[string]any{"ip": "10.2.2.2"}}, "status", "loadBalancer", "ingress")
	return c.Status().Update(ctx, svc)
}

func brokerDeployment(namespace, name string) *unstructured.Unstructured {
	d := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "apps/v1", "kind": "Deployment"}}
	d.SetName(name)
	d.SetNamespace(namespace)
	labels := map[string]any{"app": name}
	_ = unstructured.SetNestedField(d.Object, int64(1), "spec", "replicas")
	_ = unstructured.SetNestedField(d.Object, labels, "spec", "selector", "matchLabels")
	_ = unstructured.SetNestedField(d.Object, labels, "spec", "template", "metadata", "labels")
	_ = unstructured.SetNestedSlice(d.Object, []any{map[string]any{"name": "broker", "image": "busybox:1.36"}}, "spec", "template", "spec", "containers")
	return d
}

func brokerStatefulSet(namespace, name string) *unstructured.Unstructured {
	s := brokerDeployment(namespace, name)
	s.SetKind("StatefulSet")
	_ = unstructured.SetNestedField(s.Object, name, "spec", "serviceName")
	return s
}

func renderDocsAllowEmpty(t *testing.T, showOnly string, extra ...string) []*unstructured.Unstructured {
	t.Helper()
	args := append([]string{"template", admissionRelease, chartDir, "--namespace", admissionNamespace, "--show-only", showOnly,
		"--set", "proxy.enabled=true", "--set", "proxy.replicaCount=0",
		"--set", "proxy.security.tlsSecretRef=tls", "--set", "proxy.security.identitySecretRef=identity",
		"--api-versions", "admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy"}, extra...)
	out, err := exec.Command("helm", args...).CombinedOutput()
	if err != nil {
		if strings.Contains(string(out), "could not find template") {
			return nil
		}
		t.Fatal(err, string(out))
	}
	var docs []*unstructured.Unstructured
	for _, raw := range strings.Split(string(out), "\n---\n") {
		obj := &unstructured.Unstructured{}
		if err := yaml.Unmarshal([]byte(raw), &obj.Object); err != nil {
			t.Fatal(err)
		}
		if obj.GetKind() != "" {
			docs = append(docs, obj)
		}
	}
	return docs
}

func (p *pqCluster) floorJobOptions(extra ...string) operator.FloorJobOptions {
	p.t.Helper()
	for _, doc := range renderDocs(p.t, "templates/proxy-tls-floor-job.yaml", extra...) {
		if doc.GetKind() != "Job" {
			continue
		}
		containers, _, _ := unstructured.NestedSlice(doc.Object, "spec", "template", "spec", "containers")
		rawArgs, _, _ := unstructured.NestedStringSlice(containers[0].(map[string]any), "args")
		if len(rawArgs) == 0 || rawArgs[0] != "proxy-tls-floor" {
			p.t.Fatal("the Job does not run the floor command", rawArgs)
		}
		opts, err := operator.ParseFloorJobArgs(rawArgs[1:])
		if err != nil {
			p.t.Fatal(err)
		}
		if opts.FloorName != "" && opts.WaitForAddresses != 2*time.Minute {
			p.t.Fatal("the chart must pass the bounded address wait", opts.WaitForAddresses)
		}
		opts.WaitForAddresses = 0
		return opts
	}
	p.t.Fatal("the render has no floor Job")
	return operator.FloorJobOptions{}
}

func (p *pqCluster) floorJob(extra ...string) error {
	p.t.Helper()
	return operator.RunProxyTLSFloorJob(context.Background(), p.c, p.floorJobOptions(extra...))
}

func (p *pqCluster) installFloorCRD() {
	p.t.Helper()
	if err := operator.RunProxyTLSFloorJob(context.Background(), p.c, operator.FloorJobOptions{}); err != nil {
		p.t.Fatal(err)
	}
}
