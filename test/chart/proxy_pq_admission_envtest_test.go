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

	spec := func(d *unstructured.Unstructured) map[string]any {
		return d.Object["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	}
	denied("an init container", update(func(d *unstructured.Unstructured) {
		spec(d)["initContainers"] = []any{map[string]any{"name": "copy", "image": "ghcr.io/kafscale/kafscale-proxy:v2.2.0", "command": []any{"cp", "/usr/local/bin/kafscale-proxy", "/bin-copy/"}}}
	}))
	denied("an extra container", update(func(d *unstructured.Unstructured) {
		spec(d)["containers"] = append(spec(d)["containers"].([]any), map[string]any{"name": "side", "image": "busybox:1.36"})
	}))
	denied("a mount over the binary path", update(func(d *unstructured.Unstructured) {
		spec(d)["volumes"] = append(spec(d)["volumes"].([]any), map[string]any{"name": "bin", "emptyDir": map[string]any{}})
		setContainerField(t, d, func(container map[string]any) {
			mounts, _, _ := unstructured.NestedSlice(container, "volumeMounts")
			container["volumeMounts"] = append(mounts, map[string]any{"name": "bin", "mountPath": "/usr/local/bin"})
		})
	}))
	denied("an init container with only the Deployment allow annotation", update(func(d *unstructured.Unstructured) {
		d.SetAnnotations(map[string]string{"kafscale.io/pq-allow-downgrade": "true"})
		spec(d)["initContainers"] = []any{map[string]any{"name": "copy", "image": "busybox:1.36"}}
	}))

	floorGVK := schema.GroupVersionKind{Group: "kafscale.io", Version: "v1", Kind: "ClusterProxyTLSFloor"}
	floorObject := func() *unstructured.Unstructured {
		live := &unstructured.Unstructured{}
		live.SetGroupVersionKind(floorGVK)
		if err := c.Get(ctx, client.ObjectKey{Namespace: admissionNamespace, Name: "pq-proxy-tls-floor"}, live); err != nil {
			t.Fatal(err)
		}
		return live
	}
	setFloorImage := func(image string) {
		t.Helper()
		live := floorObject()
		if err := unstructured.SetNestedField(live.Object, image, "spec", "image"); err != nil {
			t.Fatal(err)
		}
		if err := c.Update(ctx, live); err != nil {
			t.Fatal("a floor writer must be able to patch only the image", err)
		}
	}
	originalImage, _, _ := unstructured.NestedString(floorObject().Object, "spec", "image")
	upgraded := renderDocs(t, "templates/proxy-deployment.yaml", append(strict, "--set", "proxy.image.tag=v9.9.9")...)[0]
	upgraded.SetNamespace(admissionNamespace)
	upgradedContainers, _, _ := unstructured.NestedSlice(upgraded.Object, "spec", "template", "spec", "containers")
	upgradedImage := upgradedContainers[0].(map[string]any)["image"].(string)
	if upgradedImage == originalImage || !strings.HasSuffix(upgradedImage, ":v9.9.9") {
		t.Fatal("the upgrade render must carry a new image", upgradedImage, originalImage)
	}
	denied("a chart image upgrade before the floor image is patched", applyDocs(ctx, c, []*unstructured.Unstructured{upgraded}))
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(kubeconfig, env.KubeConfig, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, gvk := range []schema.GroupVersionKind{
		{Group: "apps", Version: "v1", Kind: "DeploymentList"},
		{Group: "kafscale.io", Version: "v1", Kind: "ProxyTLSFloorList"},
		{Group: "admissionregistration.k8s.io", Version: "v1", Kind: "ValidatingAdmissionPolicyList"},
		{Group: "admissionregistration.k8s.io", Version: "v1", Kind: "ValidatingAdmissionPolicyBindingList"},
	} {
		list := &unstructured.UnstructuredList{}
		list.SetGroupVersionKind(gvk)
		if err := c.List(ctx, list); err != nil {
			t.Fatal(err)
		}
		for i := range list.Items {
			item := &list.Items[i]
			labels := item.GetLabels()
			if labels == nil {
				labels = map[string]string{}
			}
			labels["app.kubernetes.io/managed-by"] = "Helm"
			item.SetLabels(labels)
			annotations := item.GetAnnotations()
			if annotations == nil {
				annotations = map[string]string{}
			}
			annotations["meta.helm.sh/release-name"] = admissionRelease
			annotations["meta.helm.sh/release-namespace"] = admissionNamespace
			item.SetAnnotations(annotations)
			if err := c.Update(ctx, item); err != nil {
				t.Fatal("adopting", item.GetName(), err)
			}
		}
	}
	liveRender := func(extra ...string) (string, error) {
		chart := filepath.Join("..", "..", "deploy", "helm", "kafscale")
		args := append([]string{"template", admissionRelease, chart, "--namespace", admissionNamespace, "--dry-run=server", "--kubeconfig", kubeconfig, "--show-only", "templates/proxy-deployment.yaml",
			"--set", "proxy.enabled=true", "--set", "proxy.replicaCount=0",
			"--set", "proxy.security.tlsSecretRef=tls", "--set", "proxy.security.identitySecretRef=identity"}, extra...)
		out, err := exec.Command("helm", args...).CombinedOutput()
		return string(out), err
	}
	if out, err := liveRender(strict...); err != nil {
		t.Fatal("the unchanged image must render against the live floor", err, out)
	}
	wantPatch := "kubectl -n " + admissionNamespace + " patch clusterproxytlsfloor pq-proxy-tls-floor --type merge -p '{\"spec\":{\"image\":\"" + upgradedImage + "\"}}'"
	out, err := liveRender(append(strict, "--set", "proxy.image.tag=v9.9.9")...)
	if err == nil || !strings.Contains(out, wantPatch) {
		t.Fatal("an image change before the floor patch must fail early and print the patch command", err, out)
	}
	if out, err := liveRender(append(strict, "--set", "proxy.image.tag=v9.9.9", "--set", "proxy.tls.pq.allowDowngrade=true")...); err != nil {
		t.Fatal("the downgrade bypass must skip the image check", err, out)
	}
	setFloorImage(upgradedImage)
	if out, err := liveRender(append(strict, "--set", "proxy.image.tag=v9.9.9")...); err != nil {
		t.Fatal("the patched floor image must render", err, out)
	}
	if err := applyDocs(ctx, c, []*unstructured.Unstructured{upgraded}); err != nil {
		t.Fatal("a chart image upgrade after the floor image is patched must be admitted with every check on", err)
	}
	denied("a weaker env after the image upgrade", update(func(d *unstructured.Unstructured) {
		setContainerField(t, d, func(container map[string]any) {
			env, _, _ := unstructured.NestedSlice(container, "env")
			container["env"] = envWith(env, authn.TLSProfileEnv, "")
		})
	}))
	denied("a command override after the image upgrade", update(func(d *unstructured.Unstructured) {
		setContainerField(t, d, func(container map[string]any) {
			container["command"] = []any{"/bin/sh"}
		})
	}))
	setFloorImage(originalImage)
	if err := applyDocs(ctx, c, []*unstructured.Unstructured{deployment.DeepCopy()}); err != nil {
		t.Fatal("a rollback to the original image after patching the floor image must be admitted", err)
	}

	renamed := renderDocs(t, "templates/proxy-deployment.yaml", append(strict, "--set", "fullnameOverride=other", "--set", "proxy.tls.pq.profile="+authn.TLSProfileHybridCNSA)...)[0]
	renamed.SetNamespace(admissionNamespace)
	denied("a renamed weaker Deployment", c.Create(ctx, renamed))
	templateOnly := renamed.DeepCopy()
	templateOnly.SetLabels(map[string]string{})
	denied("a renamed weaker Deployment with only pod template labels", c.Create(ctx, templateOnly))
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
		if doc.GetKind() == "ClusterProxyTLSFloor" && doc.GetName() != "pq-proxy-tls-floor" {
			t.Fatal("the floor name must not depend on fullnameOverride", doc.GetName())
		}
	}

	floor := &unstructured.Unstructured{}
	floor.SetGroupVersionKind(schema.GroupVersionKind{Group: "kafscale.io", Version: "v1", Kind: "ClusterProxyTLSFloor"})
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

	proxyLabels := map[string]string{"app.kubernetes.io/name": "kafscale-proxy", "app.kubernetes.io/instance": admissionRelease, "app.kubernetes.io/component": "proxy"}
	podBase := podFromTemplate(t, deployment, "proxy-legit", proxyLabels)
	if err := c.Create(ctx, podBase.DeepCopy()); err != nil {
		t.Fatal("a Pod with the chart's pod template must pass its own policy", err)
	}
	for name, pod := range podVariants(t, podBase, originalImage) {
		denied(name, c.Create(ctx, pod))
	}
	unlabelled := podBase.DeepCopy()
	unlabelled.SetName("unrelated")
	unlabelled.SetLabels(map[string]string{"app": "other"})
	mutateProxyContainer(unlabelled, func(container map[string]any) { container["image"] = "busybox:1.36" })
	if err := c.Create(ctx, unlabelled); err != nil {
		t.Fatal("a Pod without the proxy labels must not be matched", err)
	}
	livePod := func() *unstructured.Unstructured {
		live := &unstructured.Unstructured{}
		live.SetGroupVersionKind(podBase.GroupVersionKind())
		if err := c.Get(ctx, client.ObjectKeyFromObject(podBase), live); err != nil {
			t.Fatal(err)
		}
		return live
	}
	labelled := livePod()
	labelled.SetLabels(map[string]string{"app.kubernetes.io/name": "kafscale-proxy", "app.kubernetes.io/instance": admissionRelease, "app.kubernetes.io/component": "proxy", "extra": "label"})
	if err := c.Update(ctx, labelled); err != nil {
		t.Fatal("a metadata update of a conforming Pod must be admitted", err)
	}
	denied("a Pod image update", func() error {
		live := livePod()
		mutateProxyContainer(live, func(container map[string]any) { container["image"] = "ghcr.io/kafscale/kafscale-proxy:v1.0.0" })
		return c.Update(ctx, live)
	}())
	denied("an ephemeral container (kubectl debug)", requestEphemeral(ctx, c, client.ObjectKeyFromObject(podBase)))

	rogueService := serviceObject(admissionNamespace, "pq-kafscale-proxy", map[string]string{"app": "elsewhere"}, "kafka")
	denied("a Service with the proxy name and another selector", c.Create(ctx, rogueService))
	secondService := serviceObject(admissionNamespace, "second-proxy", proxyLabels, "kafka")
	denied("a second Service selecting the proxy pods", c.Create(ctx, secondService))
	chartService := renderDocs(t, "templates/proxy-service.yaml", strict...)[0]
	chartService.SetNamespace(admissionNamespace)
	if err := c.Create(ctx, chartService.DeepCopy()); err != nil {
		t.Fatal("the chart Service must pass its own policy", err)
	}
	liveService := func() *unstructured.Unstructured {
		live := &unstructured.Unstructured{}
		live.SetGroupVersionKind(chartService.GroupVersionKind())
		if err := c.Get(ctx, client.ObjectKeyFromObject(chartService), live); err != nil {
			t.Fatal(err)
		}
		return live
	}
	denied("a proxy Service selector change", func() error {
		live := liveService()
		_ = unstructured.SetNestedField(live.Object, map[string]any{"app": "elsewhere"}, "spec", "selector")
		return c.Update(ctx, live)
	}())
	denied("a proxy Service with no selector", func() error {
		live := liveService()
		unstructured.RemoveNestedField(live.Object, "spec", "selector")
		return c.Update(ctx, live)
	}())
	for _, target := range []any{int64(9092), "other"} {
		denied("a proxy Service target port change", func() error {
			live := liveService()
			ports, _, _ := unstructured.NestedSlice(live.Object, "spec", "ports")
			ports[0].(map[string]any)["targetPort"] = target
			_ = unstructured.SetNestedSlice(live.Object, ports, "spec", "ports")
			return c.Update(ctx, live)
		}())
	}
	relabelled := liveService()
	relabelled.SetLabels(map[string]string{"extra": "label"})
	if err := c.Update(ctx, relabelled); err != nil {
		t.Fatal("a metadata update of the proxy Service must be admitted", err)
	}
	denied("deleting the proxy Service", c.Delete(ctx, liveService()))

	weakerValues := renderDocs(t, "templates/proxy-tls-admission.yaml", "--set", "proxy.tls.pq.profile="+authn.TLSProfileHybridCNSA)
	var weakerFloor *unstructured.Unstructured
	for _, doc := range weakerValues {
		if doc.GetKind() == "ClusterProxyTLSFloor" {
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
	weakPod := podVariants(t, podBase, originalImage)["a weaker bare Pod"]
	if err := c.Create(ctx, weakPod); err != nil {
		t.Fatal("a weaker Pod must be admitted while the floor carries the annotation", err)
	}
	denied("an ephemeral container with only the floor annotation", requestEphemeral(ctx, c, client.ObjectKeyFromObject(podBase)))
	if err := annotateObject(ctx, c, podBase); err != nil {
		t.Fatal(err)
	}
	if err := requestEphemeral(ctx, c, client.ObjectKeyFromObject(podBase)); err != nil {
		t.Fatal("an ephemeral container must be admitted with both annotations", err)
	}
	denied("deleting the proxy Service with only the floor annotation", c.Delete(ctx, liveService()))
	if err := annotateObject(ctx, c, chartService); err != nil {
		t.Fatal(err)
	}
	moved := liveService()
	_ = unstructured.SetNestedField(moved.Object, map[string]any{"app": "elsewhere"}, "spec", "selector")
	if err := c.Update(ctx, moved); err != nil {
		t.Fatal("a selector change must be admitted with both annotations", err)
	}
	if err := c.Delete(ctx, liveService()); err != nil {
		t.Fatal("deleting the proxy Service must be admitted with both annotations", err)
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

	restored := renderDocs(t, "templates/proxy-tls-admission.yaml", strict...)
	if err := applyDocs(ctx, c, restored); err != nil {
		t.Fatal(err)
	}
	denied("deleting the unannotated floor in a live namespace", c.Delete(ctx, floorObject()))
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
	if err := c.Delete(ctx, floorObject()); err != nil {
		t.Fatal("deleting the floor must be admitted once its namespace is terminating", err)
	}
	out, err = liveRender(strict...)
	if err == nil || !strings.Contains(out, "exists but the ClusterProxyTLSFloor pq-proxy-tls-floor does not") || strings.Contains(out, "delete the bindings") {
		t.Fatal("a binding without its floor must fail the render without advising to delete the bindings", err, out)
	}
}
