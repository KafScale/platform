// Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
// Licensed under the Apache License, Version 2.0 (the "License").

//go:build e2e

package chart

import (
	"context"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/pkg/authn"
	"github.com/KafScale/platform/v2/pkg/operator"
	"github.com/go-logr/logr/funcr"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

const upgradeNamespace = admissionNamespace

func previousChart(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	archive := exec.Command("git", "archive", "v2.2.0", "deploy/helm/kafscale")
	archive.Dir = filepath.Join("..", "..")
	data, err := archive.Output()
	if err != nil {
		t.Skip("the v2.2.0 tag is not available in this checkout", err)
	}
	extract := exec.Command("tar", "-x", "-C", dir)
	extract.Stdin = strings.NewReader(string(data))
	if out, err := extract.CombinedOutput(); err != nil {
		t.Fatal(err, string(out))
	}
	return filepath.Join(dir, "deploy", "helm", "kafscale")
}

func helmUpgrade(t *testing.T, p *pqCluster, chart string, extra ...string) (string, error) {
	t.Helper()
	return helmUpgradeWith(t, p, chart, []string{"--no-hooks"}, extra...)
}

func helmUpgradeWith(t *testing.T, p *pqCluster, chart string, flags []string, extra ...string) (string, error) {
	t.Helper()
	args := append(append([]string{"upgrade", "--install", admissionRelease, chart, "--namespace", upgradeNamespace, "--kubeconfig", p.kubeconfig}, flags...), []string{
		"--set", "proxy.enabled=true", "--set", "proxy.replicaCount=0",
		"--set", "proxy.security.tlsSecretRef=tls", "--set", "proxy.security.identitySecretRef=identity"}...)
	args = append(args, extra...)
	out, err := exec.Command("helm", args...).CombinedOutput()
	return string(out), err
}

func listKind(t *testing.T, p *pqCluster, gvk schema.GroupVersionKind) []unstructured.Unstructured {
	t.Helper()
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(gvk)
	if err := p.c.List(context.Background(), list); err != nil {
		if apierrors.IsNotFound(err) || strings.Contains(err.Error(), "no matches for kind") {
			return nil
		}
		t.Fatal(err)
	}
	return list.Items
}

func TestProxyPQUpgradeWithDefaultValues(t *testing.T) {
	p := startPQCluster(t)
	ctx := context.Background()
	p.namespace(upgradeNamespace)
	p.namespace("brokers")
	old := previousChart(t)
	if out, err := helmUpgradeWith(t, p, old, nil); err != nil {
		t.Fatal("the 2.2.0 install must work", err, out)
	}
	if out, err := helmUpgradeWith(t, p, chartDir, nil); err != nil {
		t.Fatal("a plain helm upgrade from v2.2.0 with the guard off must succeed", err, out)
	}
	verifyGuardUpgradeAccess(t, p)
	if got := startupLog(p); !strings.Contains(got, "has no spec.lfsProxy.allowSharedNamespace, spec.lfsProxy.namespace, spec.proxy") || !strings.Contains(got, "--field-manager=kafscale-crd-upgrade") {
		t.Fatal("with the guard off the v2.2.0 CRD stays and the operator warns with the apply command", got)
	}
	for _, kind := range []string{"ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding"} {
		gvk := schema.GroupVersionKind{Group: "admissionregistration.k8s.io", Version: "v1", Kind: kind}
		for _, item := range listKind(t, p, gvk) {
			if strings.Contains(item.GetName(), "proxy") || strings.Contains(item.GetName(), "operator") {
				t.Fatal("a default upgrade must create no admission policy", item.GetName())
			}
		}
	}
	if floors := listKind(t, p, floorGVK); len(floors) != 0 {
		t.Fatal("a default upgrade must create no floor", len(floors))
	}
	crd := &unstructured.Unstructured{}
	crd.SetGroupVersionKind(schema.GroupVersionKind{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"})
	if err := p.c.Get(ctx, client.ObjectKey{Name: "clusterproxytlsfloors.kafscale.io"}, crd); !apierrors.IsNotFound(err) {
		t.Fatal("a default upgrade must not install the opt-in ClusterProxyTLSFloor CRD", err)
	}
	operator := p.get(deploymentGVK, upgradeNamespace, "pq-kafscale-operator")
	for _, entry := range containerEnvOf(t, operator) {
		if name, _ := entry.(map[string]any)["name"].(string); name == "KAFSCALE_PROXY_TLS_GUARD" {
			t.Fatal("the operator guard must be off by default")
		}
	}
	live := p.get(deploymentGVK, upgradeNamespace, "pq-kafscale-proxy")
	setContainerField(t, live, []string{"spec", "template", "spec"}, func(c map[string]any) {
		env, _, _ := unstructured.NestedSlice(c, "env")
		c["env"] = envWith(env, authn.TLSProfileEnv, "")
	})
	assertAdmitted(t, "a proxy change nothing guards", p.c.Update(ctx, live))
	exerciseBrokerScaling(t, p, "brokers", "upgrade-other")
	exerciseBrokerScaling(t, p, upgradeNamespace, "upgrade-same")
	assertAdmitted(t, "a proxy replica change", scaleTo(ctx, p.c, deploymentGVK, upgradeNamespace, "pq-kafscale-proxy", 0))
	if out, err := helmUpgradeWith(t, p, chartDir, nil); err != nil {
		t.Fatal("a repeated upgrade must succeed", err, out)
	}
}

func verifyGuardUpgradeAccess(t *testing.T, p *pqCluster) {
	t.Helper()
	cfg := rest.CopyConfig(p.cfg)
	cfg.Impersonate = rest.ImpersonationConfig{UserName: "system:serviceaccount:" + upgradeNamespace + ":pq-kafscale"}
	cacheOptions := operator.SecretCacheOptions()
	cacheOptions.ReaderFailOnMissingInformer = true
	manager, err := ctrl.NewManager(cfg, ctrl.Options{Client: operator.SecretClientOptions(), Cache: cacheOptions, Scheme: pqScheme(), Metrics: metricsserver.Options{BindAddress: "0"}, HealthProbeBindAddress: "0"})
	if err != nil {
		t.Fatal(err)
	}
	c := manager.GetClient()
	ctx := context.Background()
	objects := []client.Object{
		&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "upgrade-guard-probe", Namespace: upgradeNamespace}},
		&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "upgrade-guard-reader", Namespace: upgradeNamespace}, RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "pq-kafscale-console-proxy-reader"}, Subjects: []rbacv1.Subject{{Kind: "ServiceAccount", Namespace: upgradeNamespace, Name: "pq-kafscale-console"}}},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "upgrade-guard-reviewer"}, RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "pq-kafscale-console-token-review"}, Subjects: []rbacv1.Subject{{Kind: "ServiceAccount", Namespace: upgradeNamespace, Name: "upgrade-guard-probe"}}},
	}
	for _, obj := range objects {
		if err := wait.PollUntilContextTimeout(ctx, 50*time.Millisecond, 10*time.Second, true, func(ctx context.Context) (bool, error) {
			err := c.Get(ctx, client.ObjectKeyFromObject(obj), obj)
			if apierrors.IsForbidden(err) {
				return false, nil
			}
			if apierrors.IsNotFound(err) {
				return true, nil
			}
			return false, err
		}); err != nil {
			t.Fatal("the plain upgrade must provide Guard read access without an informer", err)
		}
		if err := c.Create(ctx, obj); err != nil {
			t.Fatal("the plain upgrade must provide Guard provisioning rights", err)
		}
		if err := c.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
			t.Fatal("a newly provisioned object must be immediately readable", err)
		}
	}
	for _, list := range []client.ObjectList{&corev1.ServiceAccountList{}, &rbacv1.RoleBindingList{}, &rbacv1.ClusterRoleBindingList{}} {
		if err := c.List(ctx, list); err != nil {
			t.Fatal("the plain upgrade must provide Guard cleanup reads without an informer", err)
		}
	}
}

type crdHook struct {
	mu   sync.Mutex
	runs int
	errs []error
}

func (h *crdHook) record(err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.runs++
	if err != nil {
		h.errs = append(h.errs, err)
	}
}

func (h *crdHook) ranCleanly(t *testing.T) {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.runs == 0 || len(h.errs) != 0 {
		t.Fatal("the hook Job must run as its own service account without errors", h.runs, h.errs)
	}
}

func (p *pqCluster) runHookJob(t *testing.T, name string, run func(context.Context, client.Client, []string) error) *crdHook {
	t.Helper()
	hookClient := p.asPlain("system:serviceaccount:" + upgradeNamespace + ":" + name)
	hook := &crdHook{}
	seen := map[types.UID]bool{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = wait.PollUntilContextCancel(ctx, 100*time.Millisecond, true, func(ctx context.Context) (bool, error) {
			job := &batchv1.Job{}
			if err := p.c.Get(ctx, client.ObjectKey{Namespace: upgradeNamespace, Name: name}, job); err != nil || seen[job.UID] {
				return false, nil
			}
			seen[job.UID] = true
			err := fmt.Errorf("the hook Job runs as %s", job.Spec.Template.Spec.ServiceAccountName)
			if job.Spec.Template.Spec.ServiceAccountName == name {
				err = run(ctx, hookClient, job.Spec.Template.Spec.Containers[0].Args)
			}
			hook.record(err)
			now := metav1.Now()
			job.Status.StartTime = &now
			job.Status.CompletionTime = &now
			job.Status.Succeeded = 1
			job.Status.Conditions = []batchv1.JobCondition{
				{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue, LastProbeTime: now, LastTransitionTime: now},
				{Type: batchv1.JobComplete, Status: corev1.ConditionTrue, LastProbeTime: now, LastTransitionTime: now},
			}
			if err := p.c.Status().Update(ctx, job); err != nil {
				hook.record(err)
			}
			return false, nil
		})
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return hook
}

func managedBy(t *testing.T, p *pqCluster, name, manager string) bool {
	t.Helper()
	crd := &unstructured.Unstructured{}
	crd.SetGroupVersionKind(schema.GroupVersionKind{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"})
	if err := p.c.Get(context.Background(), client.ObjectKey{Name: name}, crd); err != nil {
		t.Fatal(err)
	}
	for _, entry := range crd.GetManagedFields() {
		if entry.Manager == manager {
			return true
		}
	}
	return false
}

func TestProxyPQUpgradeHookFailsOnAnIncomparableCRD(t *testing.T) {
	p := startPQCluster(t)
	ctx := context.Background()
	p.namespace(upgradeNamespace)
	if out, err := helmUpgradeWith(t, p, previousChart(t), nil); err != nil {
		t.Fatal("the 2.2.0 install must work", err, out)
	}
	crd := &unstructured.Unstructured{}
	crd.SetGroupVersionKind(schema.GroupVersionKind{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"})
	key := client.ObjectKey{Name: "kafscaleclusters.kafscale.io"}
	editSpec := func(edit func(properties map[string]any)) {
		t.Helper()
		if err := p.c.Get(ctx, key, crd); err != nil {
			t.Fatal(err)
		}
		versions, _, _ := unstructured.NestedSlice(crd.Object, "spec", "versions")
		for _, entry := range versions {
			edit(entry.(map[string]any)["schema"].(map[string]any)["openAPIV3Schema"].(map[string]any)["properties"].(map[string]any)["spec"].(map[string]any)["properties"].(map[string]any))
		}
		_ = unstructured.SetNestedSlice(crd.Object, versions, "spec", "versions")
		if err := p.c.Update(ctx, crd); err != nil {
			t.Fatal(err)
		}
	}
	editSpec(func(properties map[string]any) { properties["custom"] = map[string]any{"type": "string"} })
	hasField := func(field string) bool {
		t.Helper()
		if err := p.c.Get(ctx, key, crd); err != nil {
			t.Fatal(err)
		}
		versions, _, _ := unstructured.NestedSlice(crd.Object, "spec", "versions")
		_, found, _ := unstructured.NestedMap(versions[0].(map[string]any), "schema", "openAPIV3Schema", "properties", "spec", "properties", field)
		return found
	}
	err := operator.RunProxyTLSFloorJob(ctx, p.c, operator.FloorJobOptions{ApplyClusterCRD: true, Timeout: time.Minute})
	if err == nil || !strings.Contains(err.Error(), "spec.proxy") || !strings.Contains(err.Error(), "remove the extra fields or versions, or add the missing fields") {
		t.Fatal("a 2.2.0 CRD with a custom field must fail the hook with the remediation", err)
	}
	if hasField("proxy") || !hasField("custom") {
		t.Fatal("a failed hook must leave the CRD as it was")
	}
	editSpec(func(properties map[string]any) { delete(properties, "custom") })
	if err := operator.RunProxyTLSFloorJob(ctx, p.c, operator.FloorJobOptions{ApplyClusterCRD: true, Timeout: time.Minute}); err != nil {
		t.Fatal("after the remediation the hook succeeds", err)
	}
	if !hasField("proxy") {
		t.Fatal("the hook must add spec.proxy")
	}
}

func assertNotDowngraded(t *testing.T, p *pqCluster) {
	t.Helper()
	ctx := context.Background()
	crd := &unstructured.Unstructured{}
	crd.SetGroupVersionKind(schema.GroupVersionKind{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"})
	key := client.ObjectKey{Name: "kafscaleclusters.kafscale.io"}
	if err := p.c.Get(ctx, key, crd); err != nil {
		t.Fatal(err)
	}
	versions, _, _ := unstructured.NestedSlice(crd.Object, "spec", "versions")
	for _, entry := range versions {
		properties := entry.(map[string]any)["schema"].(map[string]any)["openAPIV3Schema"].(map[string]any)["properties"].(map[string]any)["spec"].(map[string]any)["properties"].(map[string]any)
		properties["future"] = map[string]any{"type": "string"}
	}
	_ = unstructured.SetNestedSlice(crd.Object, versions, "spec", "versions")
	if err := p.c.Update(ctx, crd); err != nil {
		t.Fatal(err)
	}
	if err := operator.RunProxyTLSFloorJob(ctx, p.c, operator.FloorJobOptions{ApplyClusterCRD: true, Timeout: time.Minute}); err != nil {
		t.Fatal(err)
	}
	if err := p.c.Get(ctx, key, crd); err != nil {
		t.Fatal(err)
	}
	versions, _, _ = unstructured.NestedSlice(crd.Object, "spec", "versions")
	if _, found, _ := unstructured.NestedMap(versions[0].(map[string]any), "schema", "openAPIV3Schema", "properties", "spec", "properties", "future"); !found {
		t.Fatal("an older chart must not downgrade a newer CRD")
	}
}

func TestProxyPQUpgradeWithTheGuardAndNoHooksWarns(t *testing.T) {
	p := startPQCluster(t)
	ctx := context.Background()
	p.namespace(upgradeNamespace)
	if out, err := helmUpgradeWith(t, p, previousChart(t), nil); err != nil {
		t.Fatal("the 2.2.0 install must work", err, out)
	}
	if out, err := helmUpgradeWith(t, p, chartDir, []string{"--no-hooks"}, "--set", "operator.proxyTLSFloorGuard.enabled=true"); err != nil {
		t.Fatal("a guard upgrade without hooks must succeed", err, out)
	}
	if got := startupLog(p); !strings.Contains(got, "has no spec.lfsProxy.allowSharedNamespace, spec.lfsProxy.namespace, spec.proxy") {
		t.Fatal("without the hook the CRD stays old and the operator warns", got)
	}
	foreign := policyFromRelease(t, p)
	foreign.SetName("other-ns-" + admissionRelease + "-operator-proxy-net")
	foreign.SetResourceVersion("")
	foreign.SetUID("")
	foreign.SetCreationTimestamp(metav1.Time{})
	foreign.SetManagedFields(nil)
	ann := foreign.GetAnnotations()
	if ann == nil {
		ann = map[string]string{}
	}
	ann["meta.helm.sh/release-namespace"] = "other-ns"
	foreign.SetAnnotations(ann)
	if err := p.c.Create(ctx, foreign); err != nil {
		t.Fatal(err)
	}
	guard := []string{"--set", "operator.proxyTLSFloorGuard.enabled=true"}
	out, err := helmUpgradeWith(t, p, chartDir, nil, guard...)
	if err == nil || !strings.Contains(out, "refers to the ClusterProxyTLSFloor kind, but the cluster does not serve it") || !strings.Contains(out, "in namespace "+upgradeNamespace) || !strings.Contains(out, "kubectl delete validatingadmissionpolicy ") || strings.Contains(out, foreign.GetName()) || strings.Contains(out, "-l app.kubernetes.io/instance=") {
		t.Fatal("a hooked upgrade over policies without their floor kind must stop with this release's cleanup commands, and must not name another namespace's policy", err, out)
	}
	floorCRD := &unstructured.Unstructured{}
	floorCRD.SetGroupVersionKind(schema.GroupVersionKind{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"})
	if err := p.c.Get(ctx, client.ObjectKey{Name: "clusterproxytlsfloors.kafscale.io"}, floorCRD); !apierrors.IsNotFound(err) {
		t.Fatal("the refused upgrade must not create the floor CRD", err)
	}
	if err := deleteReleasePolicies(ctx, p, upgradeNamespace); err != nil {
		t.Fatal(err)
	}
	hook := p.runHookJob(t, admissionRelease+"-kafscale-proxy-tls-floor", runGuardHook)
	if out, err := helmUpgradeWith(t, p, chartDir, nil, guard...); err != nil {
		t.Fatal("after the cleanup a guard upgrade with hooks must succeed, even when another namespace has a same-named release", err, out)
	}
	hook.ranCleanly(t)
	if err := p.c.Get(ctx, client.ObjectKey{Name: foreign.GetName()}, foreign); err != nil {
		t.Fatal("a policy from another namespace must be left in place", err)
	}
	var last error
	if err := wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 60*time.Second, true, func(ctx context.Context) (bool, error) {
		last = relabelService(ctx, p, "pq-kafscale-console")
		if last != nil && !strings.Contains(last.Error(), "paramKind") {
			return false, last
		}
		return last == nil, nil
	}); err != nil {
		t.Fatal("the new policies must resolve the floor kind once the API server serves it", last)
	}
}

func policyFromRelease(t *testing.T, p *pqCluster) *unstructured.Unstructured {
	t.Helper()
	list := &unstructured.UnstructuredList{}
	list.SetAPIVersion("admissionregistration.k8s.io/v1")
	list.SetKind("ValidatingAdmissionPolicyList")
	if err := p.c.List(context.Background(), list, client.MatchingLabels{"app.kubernetes.io/instance": admissionRelease}); err != nil {
		t.Fatal(err)
	}
	for i := range list.Items {
		kind, _, _ := unstructured.NestedString(list.Items[i].Object, "spec", "paramKind", "kind")
		if kind == "ClusterProxyTLSFloor" && list.Items[i].GetAnnotations()["meta.helm.sh/release-namespace"] == upgradeNamespace {
			return list.Items[i].DeepCopy()
		}
	}
	t.Fatal("the --no-hooks upgrade must leave a policy of this release")
	return nil
}

func deleteReleasePolicies(ctx context.Context, p *pqCluster, namespace string) error {
	for _, kind := range []string{"ValidatingAdmissionPolicyBinding", "ValidatingAdmissionPolicy"} {
		list := &unstructured.UnstructuredList{}
		list.SetAPIVersion("admissionregistration.k8s.io/v1")
		list.SetKind(kind + "List")
		if err := p.c.List(ctx, list, client.MatchingLabels{"app.kubernetes.io/instance": admissionRelease}); err != nil {
			return err
		}
		for i := range list.Items {
			if list.Items[i].GetAnnotations()["meta.helm.sh/release-namespace"] != namespace {
				continue
			}
			if err := p.c.Delete(ctx, &list.Items[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

func runGuardHook(ctx context.Context, c client.Client, args []string) error {
	if len(args) == 0 || args[0] != "proxy-tls-floor" {
		return fmt.Errorf("unexpected hook Job arguments %v", args)
	}
	opts, err := operator.ParseFloorJobArgs(args[1:])
	if err != nil {
		return err
	}
	if !opts.ApplyClusterCRD {
		return fmt.Errorf("the guard hook must apply the KafScale CRDs %v", args)
	}
	return operator.RunProxyTLSFloorJob(ctx, c, opts)
}

func relabelService(ctx context.Context, p *pqCluster, name string) error {
	svc := &corev1.Service{}
	if err := p.c.Get(ctx, client.ObjectKey{Namespace: upgradeNamespace, Name: name}, svc); err != nil {
		return err
	}
	if svc.Labels == nil {
		svc.Labels = map[string]string{}
	}
	svc.Labels["kafscale.io/upgrade-check"] = "true"
	return p.c.Update(ctx, svc)
}

func TestProxyPQUpgradeEnablesTheGuardAndTheCRDs(t *testing.T) {
	p := startPQCluster(t)
	ctx := context.Background()
	p.namespace(upgradeNamespace)
	if out, err := helmUpgradeWith(t, p, previousChart(t), nil); err != nil {
		t.Fatal("the 2.2.0 install must work", err, out)
	}
	guard := []string{"--set", "operator.proxyTLSFloorGuard.enabled=true"}
	hook := p.runHookJob(t, admissionRelease+"-kafscale-proxy-tls-floor", runGuardHook)
	if out, err := helmUpgradeWith(t, p, chartDir, nil, guard...); err != nil {
		t.Fatal("a guard upgrade with hooks must succeed", err, out)
	}
	hook.ranCleanly(t)
	if got := startupLog(p); got != "" {
		t.Fatal("the guard hook applied the CRDs, so the operator is silent", got)
	}
	for _, name := range []string{"kafscaleclusters.kafscale.io", "kafscaletopics.kafscale.io"} {
		if !managedBy(t, p, name, "kafscale-crd-upgrade") {
			t.Fatal("the guard hook applies the CRD with the documented field manager", name)
		}
	}
	accepted := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kafscale.io/v1", "kind": "KafscaleCluster",
		"metadata": map[string]any{"name": "pq-check", "namespace": upgradeNamespace},
		"spec": map[string]any{
			"brokers":  map[string]any{},
			"s3":       map[string]any{"bucket": "bucket", "region": "us-east-1"},
			"security": map[string]any{"tlsSecretRef": "tls"},
			"proxy":    map[string]any{"tls": map[string]any{"pq": map[string]any{"requirePQ": true}}},
		},
	}}
	if err := p.c.Create(ctx, accepted, client.DryRunAll, client.FieldValidation("Strict")); err != nil {
		t.Fatal("after the guard upgrade spec.proxy.tls.pq.requirePQ is accepted under strict field validation", err)
	}
	if require, _, _ := unstructured.NestedBool(accepted.Object, "spec", "proxy", "tls", "pq", "requirePQ"); !require {
		t.Fatal("the API server keeps requirePQ", accepted.Object["spec"])
	}
	assertNotDowngraded(t, p)
	if out, err := helmUpgradeWith(t, p, chartDir, nil, guard...); err != nil {
		t.Fatal("a repeated guard upgrade must succeed and keep the newer CRD", err, out)
	}
	hook.ranCleanly(t)
}

func startupLog(p *pqCluster) string {
	var lines []string
	operator.RunProxyStartupChecks(context.Background(), p.c, funcr.New(func(prefix, args string) { lines = append(lines, args) }, funcr.Options{}))
	return strings.Join(lines, "\n")
}

func containerEnvOf(t *testing.T, deployment *unstructured.Unstructured) []any {
	t.Helper()
	containers, _, err := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "containers")
	if err != nil || len(containers) == 0 {
		t.Fatal("deployment has no containers", err)
	}
	env, _, _ := unstructured.NestedSlice(containers[0].(map[string]any), "env")
	return env
}

func TestProxyPQUpgradeWithOptIn(t *testing.T) {
	p := startPQCluster(t)
	ctx := context.Background()
	p.namespace(upgradeNamespace)
	old := previousChart(t)
	if out, err := helmUpgrade(t, p, old); err != nil {
		t.Fatal("the 2.2.0 install must work", err, out)
	}

	strict := []string{"--set", "proxy.tls.pq.profile=" + authn.TLSProfileStrict}
	hybrid := []string{"--set", "proxy.tls.pq.profile=" + authn.TLSProfileHybridCNSA}
	if err := p.floorJob(strict...); err != nil {
		t.Fatal("the pre-upgrade Job must install the CRD and create the floor", err)
	}
	if out, err := helmUpgrade(t, p, chartDir, strict...); err != nil {
		t.Fatal("an opt-in upgrade must succeed", err, out)
	}
	floor := p.floor()
	if profile, _, _ := unstructured.NestedString(floor.Object, "spec", "profile"); profile != authn.TLSProfileStrict {
		t.Fatal("the floor must hold the level", profile)
	}
	version := floor.GetResourceVersion()
	if err := p.floorJob(strict...); err != nil {
		t.Fatal("a repeated Job must be idempotent", err)
	}
	if p.floor().GetResourceVersion() != version {
		t.Fatal("a repeated Job must not write the floor")
	}
	if len(listKind(t, p, schema.GroupVersionKind{Group: "admissionregistration.k8s.io", Version: "v1", Kind: "ValidatingAdmissionPolicy"})) == 0 {
		t.Fatal("an opt-in upgrade must install the policies")
	}
	if out, err := helmUpgrade(t, p, chartDir, strict...); err != nil {
		t.Fatal("a repeated opt-in upgrade must be idempotent", err, out)
	}
	if err := p.floorJob(hybrid...); err == nil {
		t.Fatal("lowering through the Job must be refused")
	}
	bump := append(append([]string{}, strict...), "--set", "proxy.image.tag=v9.9.9")
	if err := p.floorJob(bump...); err != nil {
		t.Fatal("moving to the chart image needs no consent", err)
	}
	if image, _, _ := unstructured.NestedString(p.floor().Object, "spec", "image"); !strings.HasSuffix(image, ":v9.9.9") {
		t.Fatal("the floor image must follow the chart", image)
	}
	if _, ok := p.floor().GetAnnotations()[allowAnnotation]; ok {
		t.Fatal("the Job must leave no allow annotation")
	}
	other := p.floorJobOptions(bump...)
	other.Image = "registry.example.com/other/proxy:v1"
	if err := operator.RunProxyTLSFloorJob(ctx, p.c, other); err == nil || !strings.Contains(err.Error(), "proxy.guard.allowedImages") {
		t.Fatal("an image outside the chart and the allowed list needs consent, and the error must say how", err)
	}
	other.AllowedImages = []string{other.Image}
	if err := operator.RunProxyTLSFloorJob(ctx, p.c, other); err != nil {
		t.Fatal("an allowed image needs no consent", err)
	}
}
