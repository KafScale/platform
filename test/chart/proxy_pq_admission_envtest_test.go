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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"
)

const (
	admissionNamespace = "pq-admission"
	admissionRelease   = "pq"
)

func renderDocs(t *testing.T, showOnly string, extra ...string) []*unstructured.Unstructured {
	t.Helper()
	chart := filepath.Join("..", "..", "deploy", "helm", "kafscale")
	args := append([]string{"template", admissionRelease, chart, "--namespace", admissionNamespace, "--show-only", showOnly,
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
	case "ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding":
		return ""
	}
	return admissionNamespace
}

func containerEnv(t *testing.T, deployment *unstructured.Unstructured) []any {
	t.Helper()
	containers, _, err := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "containers")
	if err != nil || len(containers) == 0 {
		t.Fatal("deployment has no containers", err)
	}
	env, _, _ := unstructured.NestedSlice(containers[0].(map[string]any), "env")
	return env
}

func setContainerField(t *testing.T, deployment *unstructured.Unstructured, mutate func(container map[string]any)) {
	t.Helper()
	containers, _, err := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "containers")
	if err != nil {
		t.Fatal(err)
	}
	mutate(containers[0].(map[string]any))
	if err := unstructured.SetNestedSlice(deployment.Object, containers, "spec", "template", "spec", "containers"); err != nil {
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

func TestProxyPQAdmissionBypasses(t *testing.T) {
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
	admission := renderDocs(t, "templates/proxy-tls-admission.yaml", strict...)
	if err := applyDocs(ctx, c, admission); err != nil {
		t.Fatal(err)
	}
	deployment := renderDocs(t, "templates/proxy-deployment.yaml", strict...)[0]
	deployment.SetNamespace(admissionNamespace)

	var created *unstructured.Unstructured
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		created = deployment.DeepCopy()
		err = c.Create(ctx, created)
		if err == nil || time.Now().After(deadline) || !strings.Contains(err.Error(), "ValidatingAdmissionPolicy") {
			break
		}
	}
	if err != nil {
		t.Fatal("the rendered Deployment must pass its own admission policy", err)
	}

	denied := func(name string, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s was admitted", name)
		}
		if strings.Contains(err.Error(), "fails to evaluate") || strings.Contains(err.Error(), "resulted in error") || strings.Contains(err.Error(), "no params found") {
			t.Fatalf("%s failed on a policy error: %v", name, err)
		}
		if !strings.Contains(err.Error(), "denied request") && !strings.Contains(err.Error(), "ValidatingAdmissionPolicy") {
			t.Fatalf("%s failed for an unexpected reason: %v", name, err)
		}
	}
	update := func(mutate func(*unstructured.Unstructured)) error {
		live := &unstructured.Unstructured{}
		live.SetGroupVersionKind(deployment.GroupVersionKind())
		if err := c.Get(ctx, client.ObjectKeyFromObject(deployment), live); err != nil {
			t.Fatal(err)
		}
		mutate(live)
		return c.Update(ctx, live)
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		err = update(func(d *unstructured.Unstructured) {
			setContainerField(t, d, func(container map[string]any) {
				env, _, _ := unstructured.NestedSlice(container, "env")
				container["env"] = envWith(env, authn.TLSProfileEnv, authn.TLSProfileHybridCNSA)
			})
		})
		if err != nil || time.Now().After(deadline) {
			break
		}
		_ = update(func(d *unstructured.Unstructured) {
			setContainerField(t, d, func(container map[string]any) {
				env, _, _ := unstructured.NestedSlice(container, "env")
				container["env"] = envWith(env, authn.TLSProfileEnv, authn.TLSProfileStrict)
			})
		})
	}
	denied("set env to a weaker profile", err)

	denied("a duplicate env entry", update(func(d *unstructured.Unstructured) {
		setContainerField(t, d, func(container map[string]any) {
			env, _, _ := unstructured.NestedSlice(container, "env")
			container["env"] = append(env, map[string]any{"name": authn.TLSProfileEnv, "value": ""})
		})
	}))
	denied("removing the profile", update(func(d *unstructured.Unstructured) {
		setContainerField(t, d, func(container map[string]any) {
			env, _, _ := unstructured.NestedSlice(container, "env")
			kept := make([]any, 0, len(env))
			for _, entry := range env {
				if entry.(map[string]any)["name"] != authn.TLSProfileEnv {
					kept = append(kept, entry)
				}
			}
			container["env"] = kept
		})
	}))
	denied("an image swap", update(func(d *unstructured.Unstructured) {
		setContainerField(t, d, func(container map[string]any) {
			container["image"] = "ghcr.io/kafscale/kafscale-proxy:v1.0.0"
		})
	}))

	if err := c.Delete(ctx, created); err != nil {
		t.Fatal(err)
	}
	weakened := deployment.DeepCopy()
	weakened.SetResourceVersion("")
	setContainerField(t, weakened, func(container map[string]any) {
		env, _, _ := unstructured.NestedSlice(container, "env")
		container["env"] = envWith(env, authn.TLSProfileEnv, "")
	})
	denied("a weaker recreate", c.Create(ctx, weakened))
	stripped := weakened.DeepCopy()
	stripped.SetLabels(map[string]string{})
	denied("a weaker recreate without labels", c.Create(ctx, stripped))
	swapped := deployment.DeepCopy()
	setContainerField(t, swapped, func(container map[string]any) {
		container["image"] = "ghcr.io/kafscale/kafscale-proxy:v1.0.0"
	})
	denied("a recreate with another image", c.Create(ctx, swapped))
	if err := c.Create(ctx, deployment.DeepCopy()); err != nil {
		t.Fatal("the chart Deployment must be admitted again after a delete", err)
	}

	denied("a command override", update(func(d *unstructured.Unstructured) {
		setContainerField(t, d, func(container map[string]any) {
			container["command"] = []any{"/bin/sh", "-c", "KAFSCALE_PROXY_TLS_PROFILE= exec /usr/local/bin/kafscale-proxy"}
		})
	}))
	denied("an args override", update(func(d *unstructured.Unstructured) {
		setContainerField(t, d, func(container map[string]any) {
			container["args"] = []any{"--help"}
		})
	}))
	denied("an image and annotation set together", update(func(d *unstructured.Unstructured) {
		d.SetAnnotations(map[string]string{"kafscale.io/proxy-image": "ghcr.io/kafscale/kafscale-proxy:v1.0.0"})
		setContainerField(t, d, func(container map[string]any) {
			container["image"] = "ghcr.io/kafscale/kafscale-proxy:v1.0.0"
		})
	}))
	denied("only the Deployment allow annotation with a weaker env", update(func(d *unstructured.Unstructured) {
		d.SetAnnotations(map[string]string{"kafscale.io/pq-allow-downgrade": "true"})
		setContainerField(t, d, func(container map[string]any) {
			env, _, _ := unstructured.NestedSlice(container, "env")
			container["env"] = envWith(env, authn.TLSProfileEnv, "")
		})
	}))
	denied("only the Deployment allow annotation with a command override", update(func(d *unstructured.Unstructured) {
		d.SetAnnotations(map[string]string{"kafscale.io/pq-allow-downgrade": "true"})
		setContainerField(t, d, func(container map[string]any) {
			container["command"] = []any{"/bin/sh"}
		})
	}))

	renamed := renderDocs(t, "templates/proxy-deployment.yaml", append(strict, "--set", "fullnameOverride=other", "--set", "proxy.tls.pq.profile="+authn.TLSProfileHybridCNSA)...)[0]
	renamed.SetNamespace(admissionNamespace)
	denied("a renamed weaker Deployment", c.Create(ctx, renamed))
	renamedPlain := renderDocs(t, "templates/proxy-deployment.yaml", "--set", "fullnameOverride=other")[0]
	renamedPlain.SetNamespace(admissionNamespace)
	denied("a renamed Deployment with the policy off", c.Create(ctx, renamedPlain))
	renamedSame := renderDocs(t, "templates/proxy-deployment.yaml", append(strict, "--set", "fullnameOverride=other")...)[0]
	renamedSame.SetNamespace(admissionNamespace)
	if err := c.Create(ctx, renamedSame); err != nil {
		t.Fatal("a renamed Deployment at the floor must be admitted", err)
	}
	if err := c.Delete(ctx, renamedSame); err != nil {
		t.Fatal(err)
	}
	renamedFloor := renderDocs(t, "templates/proxy-tls-admission.yaml", append(strict, "--set", "fullnameOverride=other")...)
	for _, doc := range renamedFloor {
		if doc.GetKind() == "ProxyTLSFloor" && doc.GetName() != "pq-proxy-tls-floor" {
			t.Fatal("the floor name must not depend on fullnameOverride", doc.GetName())
		}
	}

	floor := &unstructured.Unstructured{}
	floor.SetGroupVersionKind(schema.GroupVersionKind{Group: "kafscale.io", Version: "v1", Kind: "ProxyTLSFloor"})
	floorKey := client.ObjectKey{Namespace: admissionNamespace, Name: "pq-proxy-tls-floor"}
	if err := c.Get(ctx, floorKey, floor); err != nil {
		t.Fatal(err)
	}
	lowered := floor.DeepCopy()
	if err := unstructured.SetNestedField(lowered.Object, authn.TLSProfileHybridCNSA, "spec", "profile"); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		err = c.Update(ctx, lowered.DeepCopy())
		if err != nil || time.Now().After(deadline) {
			break
		}
		if err := c.Get(ctx, floorKey, floor); err != nil {
			t.Fatal(err)
		}
		_ = unstructured.SetNestedField(floor.Object, authn.TLSProfileStrict, "spec", "profile")
		_ = c.Update(ctx, floor)
		lowered = floor.DeepCopy()
		_ = unstructured.SetNestedField(lowered.Object, authn.TLSProfileHybridCNSA, "spec", "profile")
	}
	denied("lowering the floor", err)
	if err := c.Get(ctx, floorKey, floor); err != nil {
		t.Fatal(err)
	}
	denied("deleting the floor", c.Delete(ctx, floor))
	second := floor.DeepCopy()
	second.SetName("other-proxy-tls-floor")
	second.SetResourceVersion("")
	second.SetUID("")
	unstructured.RemoveNestedField(second.Object, "metadata", "creationTimestamp")
	unstructured.RemoveNestedField(second.Object, "metadata", "generation")
	unstructured.RemoveNestedField(second.Object, "metadata", "uid")
	denied("creating a second floor for the release", c.Create(ctx, second))

	weakerValues := renderDocs(t, "templates/proxy-tls-admission.yaml", "--set", "proxy.tls.pq.profile="+authn.TLSProfileHybridCNSA)
	var weakerFloor *unstructured.Unstructured
	for _, doc := range weakerValues {
		if doc.GetKind() == "ProxyTLSFloor" {
			weakerFloor = doc
		}
	}
	denied("a lower values helm upgrade applied to the floor", applyDocs(ctx, c, []*unstructured.Unstructured{weakerFloor}))

	allowedDeployment := renderDocs(t, "templates/proxy-deployment.yaml", "--set", "proxy.tls.pq.profile="+authn.TLSProfileHybridCNSA, "--set", "proxy.tls.pq.allowDowngrade=true")[0]
	denied("the annotated Deployment before the floor is annotated", applyDocs(ctx, c, []*unstructured.Unstructured{allowedDeployment}))
	if err := c.Get(ctx, floorKey, floor); err != nil {
		t.Fatal(err)
	}
	floor.SetAnnotations(map[string]string{"kafscale.io/pq-allow-downgrade": "true", "helm.sh/resource-policy": "keep"})
	if err := c.Update(ctx, floor); err != nil {
		t.Fatal("a floor writer must be able to annotate the floor", err)
	}
	allowed := renderDocs(t, "templates/proxy-tls-admission.yaml", "--set", "proxy.tls.pq.profile="+authn.TLSProfileHybridCNSA, "--set", "proxy.tls.pq.allowDowngrade=true")
	if err := applyDocs(ctx, c, allowed); err != nil {
		t.Fatal("the annotated downgrade must be admitted", err)
	}
	if err := applyDocs(ctx, c, []*unstructured.Unstructured{allowedDeployment}); err != nil {
		t.Fatal("the annotated Deployment downgrade must be admitted", err)
	}
	disabled := renderDocs(t, "templates/proxy-tls-admission.yaml", "--set", "proxy.tls.pq.allowDowngrade=true")
	if err := applyDocs(ctx, c, disabled); err != nil {
		t.Fatal("a full disable with the annotation must be admitted", err)
	}
	disabledDeployment := renderDocs(t, "templates/proxy-deployment.yaml", "--set", "proxy.tls.pq.allowDowngrade=true")[0]
	if err := applyDocs(ctx, c, []*unstructured.Unstructured{disabledDeployment}); err != nil {
		t.Fatal("a full disable of the Deployment with the annotation must be admitted", err)
	}
	plain := renderDocs(t, "templates/proxy-deployment.yaml")[0]
	if err := applyDocs(ctx, c, []*unstructured.Unstructured{plain}); err != nil {
		t.Fatal("after a full disable the plain chart Deployment must not be stuck", err)
	}

	guard := renderDocs(t, "templates/operator-tls-floor-guard.yaml")
	if err := applyDocs(ctx, c, guard); err != nil {
		t.Fatal(err)
	}
	configMap := func(profile string, annotations map[string]string) *unstructured.Unstructured {
		cm := &unstructured.Unstructured{}
		cm.SetGroupVersionKind(schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"})
		cm.SetNamespace(admissionNamespace)
		cm.SetName("kafscale-demo-proxy-tls-floor")
		cm.SetLabels(map[string]string{"app": "kafscale-proxy-tls-floor"})
		cm.SetAnnotations(annotations)
		_ = unstructured.SetNestedStringMap(cm.Object, map[string]string{"profile": profile, "requirePQ": "false"}, "data")
		return cm
	}
	operatorFloor := configMap(authn.TLSProfileHybridCNSA, nil)
	if err := c.Create(ctx, operatorFloor); err != nil {
		t.Fatal(err)
	}
	liveFloor := func() *unstructured.Unstructured {
		live := &unstructured.Unstructured{}
		live.SetGroupVersionKind(operatorFloor.GroupVersionKind())
		if err := c.Get(ctx, client.ObjectKeyFromObject(operatorFloor), live); err != nil {
			t.Fatal(err)
		}
		return live
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		live := liveFloor()
		_ = unstructured.SetNestedField(live.Object, "", "data", "profile")
		err = c.Update(ctx, live)
		if err != nil || time.Now().After(deadline) {
			break
		}
		live = liveFloor()
		_ = unstructured.SetNestedField(live.Object, authn.TLSProfileHybridCNSA, "data", "profile")
		_ = c.Update(ctx, live)
	}
	denied("lowering an operator floor ConfigMap", err)
	live := liveFloor()
	live.SetLabels(map[string]string{})
	denied("unlabelling an operator floor ConfigMap", c.Update(ctx, live))
	live = liveFloor()
	unstructured.RemoveNestedField(live.Object, "data")
	denied("emptying an operator floor ConfigMap", c.Update(ctx, live))
	denied("deleting an operator floor ConfigMap", c.Delete(ctx, liveFloor()))
	live = liveFloor()
	_ = unstructured.SetNestedField(live.Object, authn.TLSProfileStrict, "data", "profile")
	if err := c.Update(ctx, live); err != nil {
		t.Fatal("raising an operator floor must be admitted", err)
	}
	live = liveFloor()
	_ = unstructured.SetNestedField(live.Object, "", "data", "profile")
	live.SetAnnotations(map[string]string{"kafscale.io/pq-allow-downgrade": "true"})
	denied("an annotated lowering by a namespace editor", c.Update(ctx, live))
	live = liveFloor()
	live.SetAnnotations(map[string]string{"kafscale.io/pq-allow-downgrade": "true"})
	if err := c.Update(ctx, live); err != nil {
		t.Fatal("annotating the operator floor must be admitted", err)
	}
	denied("deleting an annotated operator floor as an editor", c.Delete(ctx, liveFloor()))
	live = liveFloor()
	_ = unstructured.SetNestedField(live.Object, "", "data", "profile")
	denied("lowering an annotated operator floor as an editor", c.Update(ctx, live))
	operatorCfg := rest.CopyConfig(cfg)
	operatorCfg.Impersonate = rest.ImpersonationConfig{UserName: "system:serviceaccount:" + admissionNamespace + ":pq-kafscale", Groups: []string{"system:masters"}}
	operatorClient, err := client.New(operatorCfg, client.Options{})
	if err != nil {
		t.Fatal(err)
	}
	live = liveFloor()
	_ = unstructured.SetNestedField(live.Object, "", "data", "profile")
	if err := operatorClient.Update(ctx, live); err != nil {
		t.Fatal("an annotated lowering by the operator must be admitted", err)
	}
	if err := operatorClient.Delete(ctx, liveFloor()); err != nil {
		t.Fatal("deleting an annotated operator floor as the operator must be admitted", err)
	}
}
