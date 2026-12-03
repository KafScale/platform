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

	"github.com/KafScale/platform/v2/pkg/authn"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

const allowAnnotation = "kafscale.io/pq-allow-downgrade"

func assertDenied(t *testing.T, name string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s was admitted", name)
	}
	message := err.Error()
	if strings.Contains(message, "fails to evaluate") || strings.Contains(message, "resulted in error") || strings.Contains(message, "no params found") {
		t.Fatalf("%s failed on a policy error: %v", name, err)
	}
	if !strings.Contains(message, "denied request") && !strings.Contains(message, "ValidatingAdmissionPolicy") {
		t.Fatalf("%s failed for an unexpected reason: %v", name, err)
	}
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

func podVariants(t *testing.T, base *unstructured.Unstructured, image string) map[string]*unstructured.Unstructured {
	t.Helper()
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
				container["env"] = envWith(env, "KAFSCALE_PROXY_TLS_PROFILE", "")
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
				container["env"] = append(env, map[string]any{"name": "KAFSCALE_PROXY_TLS_PROFILE", "value": ""})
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

func annotateObject(ctx context.Context, c client.Client, obj *unstructured.Unstructured) error {
	live := &unstructured.Unstructured{}
	live.SetGroupVersionKind(obj.GroupVersionKind())
	if err := c.Get(ctx, client.ObjectKeyFromObject(obj), live); err != nil {
		return err
	}
	annotations := live.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations[allowAnnotation] = "true"
	live.SetAnnotations(annotations)
	return c.Update(ctx, live)
}

func operatorPod(name, cluster, image string, env []any, mutate func(spec map[string]any)) *unstructured.Unstructured {
	pod := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "Pod"}}
	pod.SetName(name)
	pod.SetNamespace(admissionNamespace)
	pod.SetLabels(map[string]string{"app": "kafscale-lfs-proxy", "cluster": cluster})
	spec := map[string]any{
		"containers": []any{map[string]any{
			"name": "lfs-proxy", "image": image, "env": env,
			"volumeMounts": []any{map[string]any{"name": "tmp", "mountPath": "/tmp"}},
		}},
		"volumes": []any{map[string]any{"name": "tmp", "emptyDir": map[string]any{}}},
	}
	if mutate != nil {
		mutate(spec)
	}
	pod.Object["spec"] = spec
	return pod
}

func TestOperatorProxyPQAdmission(t *testing.T) {
	if os.Getenv("KAFSCALE_E2E_AUTH") != "1" || os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("set KAFSCALE_E2E_AUTH=1 and KUBEBUILDER_ASSETS to Kubernetes 1.35 envtest assets")
	}
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm is required")
	}
	env := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "deploy", "helm", "kafscale", "crds")}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	c, err := client.New(cfg, client.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	namespace := &unstructured.Unstructured{}
	namespace.SetGroupVersionKind(schema.GroupVersionKind{Version: "v1", Kind: "Namespace"})
	namespace.SetName(admissionNamespace)
	namespace.SetLabels(map[string]string{"kubernetes.io/metadata.name": admissionNamespace})
	if err := c.Create(ctx, namespace); err != nil {
		t.Fatal(err)
	}

	strict := []string{"--set", "proxy.tls.pq.profile=" + authn.TLSProfileStrict}
	var policies []*unstructured.Unstructured
	policies = append(policies, renderDocs(t, "templates/proxy-tls-admission.yaml", strict...)...)
	policies = append(policies, renderDocs(t, "templates/operator-tls-floor-guard.yaml")...)
	if err := applyDocs(ctx, c, policies); err != nil {
		t.Fatal(err)
	}
	floorGVK := schema.GroupVersionKind{Group: "kafscale.io", Version: "v1", Kind: "ClusterProxyTLSFloor"}
	const operatorImage = "ghcr.io/kafscale/kafscale-lfs-proxy:v2"
	newFloor := func(cluster, profile string) *unstructured.Unstructured {
		floor := &unstructured.Unstructured{}
		floor.SetGroupVersionKind(floorGVK)
		floor.SetName("kafscale-" + cluster + "-proxy-tls-floor")
		floor.SetNamespace(admissionNamespace)
		floor.SetLabels(map[string]string{"app": "kafscale-proxy-tls-floor", "cluster": cluster})
		floor.SetAnnotations(map[string]string{"kafscale.io/cluster": cluster})
		_ = unstructured.SetNestedField(floor.Object, profile, "spec", "profile")
		_ = unstructured.SetNestedField(floor.Object, false, "spec", "requirePQ")
		_ = unstructured.SetNestedField(floor.Object, operatorImage, "spec", "image")
		_ = unstructured.SetNestedStringSlice(floor.Object, []string{"9092", "8080", "9095"}, "spec", "ports")
		return floor
	}
	demo := newFloor("demo", authn.TLSProfileHybridCNSA)
	if err := c.Create(ctx, demo); err != nil {
		t.Fatal(err)
	}
	liveFloor := func() *unstructured.Unstructured {
		live := &unstructured.Unstructured{}
		live.SetGroupVersionKind(floorGVK)
		if err := c.Get(ctx, client.ObjectKeyFromObject(demo), live); err != nil {
			t.Fatal(err)
		}
		return live
	}
	setProfile := func(profile string, annotated bool) error {
		live := liveFloor()
		_ = unstructured.SetNestedField(live.Object, profile, "spec", "profile")
		annotations := map[string]string{"kafscale.io/cluster": "demo"}
		if annotated {
			annotations[allowAnnotation] = "true"
		}
		live.SetAnnotations(annotations)
		return c.Update(ctx, live)
	}
	var lowered error
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		lowered = setProfile("", false)
		if lowered != nil || time.Now().After(deadline) {
			break
		}
		if err := setProfile(authn.TLSProfileHybridCNSA, false); err != nil {
			t.Fatal(err)
		}
	}
	assertDenied(t, "lowering an operator floor by a non-operator user", lowered)
	assertDenied(t, "annotating and lowering an operator floor in one update", setProfile("", true))
	unlabelled := liveFloor()
	unlabelled.SetLabels(map[string]string{"cluster": "demo"})
	assertDenied(t, "unlabelling an operator floor", c.Update(ctx, unlabelled))
	assertDenied(t, "deleting an unannotated operator floor", c.Delete(ctx, liveFloor()))
	if err := setProfile(authn.TLSProfileStrict, false); err != nil {
		t.Fatal("raising an operator floor must be admitted", err)
	}
	if live := liveFloor(); live.GetLabels()["app"] != "kafscale-proxy-tls-floor" {
		t.Fatal("the floor lost its label")
	}

	strictEnv := []any{map[string]any{"name": "KAFSCALE_PROXY_TLS_PROFILE", "value": authn.TLSProfileStrict}, map[string]any{"name": "KAFSCALE_PROXY_TLS_REQUIRE_PQ", "value": "false"}}
	weakEnv := []any{map[string]any{"name": "KAFSCALE_PROXY_TLS_PROFILE", "value": ""}, map[string]any{"name": "KAFSCALE_PROXY_TLS_REQUIRE_PQ", "value": "false"}}
	legit := operatorPod("demo-lfs-proxy-0", "demo", operatorImage, strictEnv, nil)
	if err := c.Create(ctx, legit.DeepCopy()); err != nil {
		t.Fatal("a Pod with the operator pod template must pass", err)
	}
	cases := map[string]*unstructured.Unstructured{
		"a weaker bare operator Pod":         operatorPod("weaker", "demo", operatorImage, weakEnv, nil),
		"an operator Pod with another image": operatorPod("image", "demo", "ghcr.io/kafscale/kafscale-lfs-proxy:v1", strictEnv, nil),
		"an operator Pod with a sidecar": operatorPod("sidecar", "demo", operatorImage, strictEnv, func(spec map[string]any) {
			spec["containers"] = append(spec["containers"].([]any), map[string]any{"name": "side", "image": "busybox:1.36"})
		}),
		"an operator Pod with an init container": operatorPod("init", "demo", operatorImage, strictEnv, func(spec map[string]any) {
			spec["initContainers"] = []any{map[string]any{"name": "copy", "image": operatorImage}}
		}),
		"an operator Pod with a command": operatorPod("command", "demo", operatorImage, strictEnv, func(spec map[string]any) {
			spec["containers"].([]any)[0].(map[string]any)["command"] = []any{"/bin/sh"}
		}),
		"an operator Pod with a foreign mount": operatorPod("mount", "demo", operatorImage, strictEnv, func(spec map[string]any) {
			container := spec["containers"].([]any)[0].(map[string]any)
			container["volumeMounts"] = append(container["volumeMounts"].([]any), map[string]any{"name": "tmp", "mountPath": "/usr/local/bin"})
		}),
	}
	for name, pod := range cases {
		assertDenied(t, name, c.Create(ctx, pod))
	}
	if err := c.Create(ctx, operatorPod("elsewhere-lfs-proxy-0", "elsewhere", "busybox:1.36", weakEnv, nil)); err != nil {
		t.Fatal("a Pod of a cluster without a floor must not be matched", err)
	}
	assertDenied(t, "an ephemeral container on an operator Pod", requestEphemeral(ctx, c, client.ObjectKeyFromObject(legit)))

	selector := map[string]string{"app": "kafscale-lfs-proxy", "cluster": "demo"}
	service := serviceObject(admissionNamespace, "demo-lfs-proxy", selector, int64(9092))
	if err := c.Create(ctx, service.DeepCopy()); err != nil {
		t.Fatal("the operator Service must pass", err)
	}
	liveService := func() *unstructured.Unstructured {
		live := &unstructured.Unstructured{}
		live.SetGroupVersionKind(service.GroupVersionKind())
		if err := c.Get(ctx, client.ObjectKeyFromObject(service), live); err != nil {
			t.Fatal(err)
		}
		return live
	}
	assertDenied(t, "a second Service selecting the operator proxy", c.Create(ctx, serviceObject(admissionNamespace, "demo-extra", selector, int64(9092))))
	assertDenied(t, "a Service with the operator metrics name and another selector", c.Create(ctx, serviceObject(admissionNamespace, "demo-lfs-proxy-metrics", map[string]string{"app": "elsewhere"}, int64(9095))))
	if err := c.Create(ctx, serviceObject(admissionNamespace, "elsewhere-lfs-proxy", map[string]string{"app": "kafscale-lfs-proxy", "cluster": "elsewhere"}, int64(9092))); err != nil {
		t.Fatal("a Service of a cluster without a floor must not be matched", err)
	}
	moved := liveService()
	_ = unstructured.SetNestedField(moved.Object, map[string]any{"app": "elsewhere"}, "spec", "selector")
	assertDenied(t, "an operator Service selector change", c.Update(ctx, moved))
	repointed := liveService()
	ports, _, _ := unstructured.NestedSlice(repointed.Object, "spec", "ports")
	ports[0].(map[string]any)["targetPort"] = int64(7777)
	_ = unstructured.SetNestedSlice(repointed.Object, ports, "spec", "ports")
	assertDenied(t, "an operator Service target port change", c.Update(ctx, repointed))
	assertDenied(t, "deleting the operator Service", c.Delete(ctx, liveService()))

	if err := setProfile(authn.TLSProfileStrict, true); err != nil {
		t.Fatal("annotating an operator floor must be admitted", err)
	}
	if err := c.Create(ctx, operatorPod("weaker-allowed", "demo", operatorImage, weakEnv, nil)); err != nil {
		t.Fatal("a weaker Pod must be admitted while the floor carries the annotation", err)
	}
	assertDenied(t, "an ephemeral container with only the floor annotation", requestEphemeral(ctx, c, client.ObjectKeyFromObject(legit)))
	if err := annotateObject(ctx, c, legit); err != nil {
		t.Fatal(err)
	}
	if err := requestEphemeral(ctx, c, client.ObjectKeyFromObject(legit)); err != nil {
		t.Fatal("an ephemeral container must be admitted with both annotations", err)
	}
	assertDenied(t, "deleting the operator Service with only the floor annotation", c.Delete(ctx, liveService()))
	if err := annotateObject(ctx, c, service); err != nil {
		t.Fatal(err)
	}
	moved = liveService()
	_ = unstructured.SetNestedField(moved.Object, map[string]any{"app": "elsewhere"}, "spec", "selector")
	if err := c.Update(ctx, moved); err != nil {
		t.Fatal("a selector change must be admitted with both annotations", err)
	}
	if err := setProfile("", true); err != nil {
		t.Fatal("lowering an annotated operator floor must be admitted, which is the second step", err)
	}
	if err := c.Delete(ctx, liveFloor()); err != nil {
		t.Fatal("deleting an annotated operator floor must be admitted", err)
	}

	late := newFloor("late", authn.TLSProfileStrict)
	if err := c.Create(ctx, late); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(ctx, serviceObject(admissionNamespace, "late-lfs-proxy", map[string]string{"app": "kafscale-lfs-proxy", "cluster": "late"}, int64(9092))); err != nil {
		t.Fatal(err)
	}
	assertDenied(t, "deleting a floor in a live namespace", c.Delete(ctx, late.DeepCopy()))
	collector := rest.CopyConfig(cfg)
	collector.Impersonate = rest.ImpersonationConfig{UserName: "system:serviceaccount:kube-system:generic-garbage-collector", Groups: []string{"system:masters"}}
	collectorClient, err := client.New(collector, client.Options{})
	if err != nil {
		t.Fatal(err)
	}
	lateService := serviceObject(admissionNamespace, "late-lfs-proxy", nil, nil)
	if err := collectorClient.Delete(ctx, lateService); err != nil {
		t.Fatal("the garbage collector must be able to delete an operator Service", err)
	}
	if err := c.Create(ctx, serviceObject(admissionNamespace, "late-lfs-proxy", map[string]string{"app": "kafscale-lfs-proxy", "cluster": "late"}, int64(9092))); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, namespace); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		if err := c.Get(ctx, client.ObjectKeyFromObject(namespace), namespace); err != nil {
			t.Fatal(err)
		}
		if namespace.GetDeletionTimestamp() != nil || time.Now().After(deadline) {
			break
		}
	}
	if err := c.Delete(ctx, late.DeepCopy()); err != nil {
		t.Fatal("deleting a floor must be admitted once its namespace is terminating", err)
	}
	if err := c.Delete(ctx, serviceObject(admissionNamespace, "late-lfs-proxy", nil, nil)); err != nil {
		t.Fatal("deleting an operator Service must be admitted once its namespace is terminating", err)
	}
}
