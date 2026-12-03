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

package operator

import (
	"context"
	"errors"
	"strings"
	"testing"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func guardScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := testScheme(t)
	if err := rbacv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return scheme
}

func guardReconciler(t *testing.T, cluster *kafscalev1.KafscaleCluster, funcs *interceptor.Funcs, objs ...client.Object) (client.Client, *events.FakeRecorder, *ClusterReconciler) {
	t.Helper()
	scheme := guardScheme(t)
	acl := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "acl", Namespace: cluster.Namespace}, Data: map[string][]byte{"acl.json": []byte(`{"default_policy":"deny"}`)}}
	all := append([]client.Object{cluster.DeepCopy(), acl}, objs...)
	if ns := proxyNamespace(cluster); ns != cluster.Namespace {
		all = append(all, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "acl", Namespace: ns}, Data: acl.Data})
	}
	builder := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(cluster).WithObjects(all...)
	if funcs != nil {
		builder = builder.WithInterceptorFuncs(*funcs)
	}
	c := builder.Build()
	recorder := events.NewFakeRecorder(20)
	return c, recorder, &ClusterReconciler{Client: c, Scheme: scheme, Recorder: recorder}
}

func liveFloor(t *testing.T, c client.Client, cluster *kafscalev1.KafscaleCluster) *unstructured.Unstructured {
	t.Helper()
	floor := newProxyTLSFloor(cluster)
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(floor), floor); err != nil {
		t.Fatal(err)
	}
	return floor
}

func legacyFloor(cluster *kafscalev1.KafscaleCluster, profile string) *unstructured.Unstructured {
	legacy := &unstructured.Unstructured{}
	legacy.SetGroupVersionKind(legacyProxyTLSFloorGVK)
	legacy.SetNamespace(cluster.Namespace)
	legacy.SetName(legacyProxyTLSFloorName(cluster))
	_ = unstructured.SetNestedField(legacy.Object, profile, "spec", "profile")
	_ = unstructured.SetNestedField(legacy.Object, false, "spec", "requirePQ")
	return legacy
}

func drain(recorder *events.FakeRecorder) string {
	var out []string
	for {
		select {
		case event := <-recorder.Events:
			out = append(out, event)
		default:
			return strings.Join(out, "\n")
		}
	}
}

func TestProxyTLSGuardIsOptIn(t *testing.T) {
	ctx := context.Background()
	cluster := testCluster("pq", nil)
	cluster.Spec.LfsProxy.Enabled = true
	c, _, r := guardReconciler(t, cluster, nil)
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(newProxyTLSFloor(cluster)), newProxyTLSFloor(cluster)); !apierrors.IsNotFound(err) {
		t.Fatal("a cluster without a policy must not get a floor while the guard is off", err)
	}
	if proxyTLSGuardEnabled() {
		t.Fatal("the guard must default to off")
	}
	t.Setenv(proxyTLSGuardEnv, "true")
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	floor := liveFloor(t, c, cluster)
	if floor.GetName() != "default.kafscale-pq-proxy-tls-floor" || floor.GetNamespace() != "" {
		t.Fatal("the floor is cluster scoped and named after the proxy namespace", floor.GetName(), floor.GetNamespace())
	}
	if namespace, _, _ := unstructured.NestedString(floor.Object, "spec", "namespace"); namespace != "default" {
		t.Fatal("spec.namespace missing", namespace)
	}
	if profile, _, _ := unstructured.NestedString(floor.Object, "spec", "profile"); profile != "" {
		t.Fatal("a guarded cluster without a policy gets an empty floor", profile)
	}
	services, _, _ := unstructured.NestedStringSlice(floor.Object, "spec", "services")
	ports, _, _ := unstructured.NestedStringSlice(floor.Object, "spec", "ports")
	if len(services) != 2 || len(ports) == 0 || floor.GetLabels()["app"] != proxyTLSFloorApp || floor.GetAnnotations()["kafscale.io/cluster"] != "pq" {
		t.Fatal("the floor carries the services, ports and operator labels", services, ports, floor.GetLabels())
	}
}

func TestProxyTLSFloorCRDMissing(t *testing.T) {
	ctx := context.Background()
	noMatch := &meta.NoKindMatchError{GroupKind: schema.GroupKind{Group: "kafscale.io", Kind: "ClusterProxyTLSFloor"}}
	funcs := &interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		if obj.GetObjectKind().GroupVersionKind().Kind == "ClusterProxyTLSFloor" {
			return noMatch
		}
		return c.Create(ctx, obj, opts...)
	}, Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if obj.GetObjectKind().GroupVersionKind().Kind == "ClusterProxyTLSFloor" || obj.GetObjectKind().GroupVersionKind().Kind == "ProxyTLSFloor" {
			return noMatch
		}
		return c.Get(ctx, key, obj, opts...)
	}}
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster := testCluster("pq", nil)
	cluster.Spec.LfsProxy.Enabled = true
	_, _, r := guardReconciler(t, cluster, funcs)
	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{}, "image"); err != nil {
		t.Fatal("a missing CRD must not fail a cluster without a policy", err)
	}
	err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, "image")
	if err == nil || !strings.Contains(err.Error(), "CRD is not installed") {
		t.Fatal("an enforced policy needs the CRD", err)
	}
	if floor, err := r.loadProxyTLSFloor(ctx, cluster); err != nil || floor != nil {
		t.Fatal("a missing CRD means no floor", floor, err)
	}
	t.Setenv(proxyTLSGuardEnv, "")
	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, "image"); err != nil {
		t.Fatal("with the guard off a missing CRD must not fail a policy", err)
	}
}

func TestProxyTLSFloorMigratesLegacyFloorsWithoutLowering(t *testing.T) {
	ctx := context.Background()
	cluster := pqCluster(authn.TLSProfileHybridCNSA, false)
	c, recorder, r := guardReconciler(t, cluster, nil, legacyFloor(cluster, authn.TLSProfileStrict).DeepCopy())
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	_, env := proxyEnv(t, c, cluster)
	if envValue(env, authn.TLSProfileEnv) != authn.TLSProfileStrict {
		t.Fatal("a legacy namespaced floor must keep the level", env)
	}
	if floorPolicy(t, c, cluster).Profile != authn.TLSProfileStrict {
		t.Fatal("the cluster scoped floor must be created at the legacy level")
	}
	if !strings.Contains(drain(recorder), proxyTLSDowngradeBlockedReason) {
		t.Fatal("the refused downgrade must be reported")
	}
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal("a second reconcile must be idempotent", err)
	}
	if floorPolicy(t, c, cluster).Profile != authn.TLSProfileStrict {
		t.Fatal("a repeated migration must not lower")
	}

	configMapCluster := pqCluster(authn.TLSProfileHybridCNSA, false)
	configMapCluster.Name = "cm"
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: legacyProxyTLSFloorName(configMapCluster), Namespace: configMapCluster.Namespace, Labels: map[string]string{"app": proxyTLSFloorApp}},
		Data:       map[string]string{"profile": authn.TLSProfileStrict, "requirePQ": "true"},
	}
	c, _, r = guardReconciler(t, configMapCluster, nil, cm)
	if err := r.reconcileLfsProxyDeployment(ctx, configMapCluster, nil); err != nil {
		t.Fatal(err)
	}
	if policy := floorPolicy(t, c, configMapCluster); policy.Profile != authn.TLSProfileStrict || !policy.RequirePQ {
		t.Fatal("a legacy ConfigMap floor must keep the level", policy)
	}

	broken := legacyFloor(cluster, "bogus")
	_, _, r = guardReconciler(t, cluster, nil, broken)
	if _, err := r.legacyProxyTLSFloorPolicy(ctx, cluster); err == nil {
		t.Fatal("an unreadable legacy floor must fail closed")
	}
	badConfigMap := cm.DeepCopy()
	badConfigMap.Name = legacyProxyTLSFloorName(cluster)
	badConfigMap.Namespace = cluster.Namespace
	badConfigMap.Data = map[string]string{"profile": "bogus"}
	_, _, r = guardReconciler(t, cluster, nil, badConfigMap)
	if _, err := r.legacyProxyTLSFloorPolicy(ctx, cluster); err == nil {
		t.Fatal("an unreadable legacy ConfigMap must fail closed")
	}
	boom := errors.New("boom")
	for _, kind := range []string{"ProxyTLSFloor", "ConfigMap"} {
		kind := kind
		_, _, r = guardReconciler(t, cluster, &interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if obj.GetObjectKind().GroupVersionKind().Kind == kind || (kind == "ConfigMap" && isConfigMap(obj)) {
				return boom
			}
			return c.Get(ctx, key, obj, opts...)
		}})
		if _, err := r.legacyProxyTLSFloorPolicy(ctx, cluster); !errors.Is(err, boom) {
			t.Fatal("a read error must surface", kind, err)
		}
	}
}

func isConfigMap(obj client.Object) bool {
	_, ok := obj.(*corev1.ConfigMap)
	return ok
}

func TestProxyImageDowngradeGate(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster := pqCluster(authn.TLSProfileStrict, false)
	c, recorder, r := guardReconciler(t, cluster, nil)
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	held := lfsProxyImage
	if image, _, _ := unstructured.NestedString(liveFloor(t, c, cluster).Object, "spec", "image"); image != held {
		t.Fatal("the floor holds the built-in image", image)
	}
	drain(recorder)

	cluster.Spec.LfsProxy.Image = "example.com/other/proxy:1"
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	deployment, _ := proxyEnv(t, c, cluster)
	if deployment.Spec.Template.Spec.Containers[0].Image != held {
		t.Fatal("an image outside the allowlist must not be applied", deployment.Spec.Template.Spec.Containers[0].Image)
	}
	if got := drain(recorder); !strings.Contains(got, proxyImageBlockedReason) {
		t.Fatal("the refused image must emit an Event", got)
	}
	condition := meta.FindStatusCondition(cluster.Status.Conditions, proxyTLSDowngradeBlockedCondition)
	_ = condition
	decision, err := r.settleProxyTLS(ctx, cluster, nil, "")
	if err != nil || !decision.imageBlocked || decision.image != held {
		t.Fatal("the decision must keep the held image", decision, err)
	}
	r.recordProxyTLS(ctx, cluster, nil, "", decision, "")
	if meta.FindStatusCondition(cluster.Status.Conditions, proxyTLSDowngradeBlockedCondition).Status != metav1.ConditionTrue {
		t.Fatal("a refused image must set the blocked condition")
	}
	r.recordProxyTLS(ctx, cluster, nil, "", decision, "")
	if got := drain(recorder); strings.Contains(got, proxyImageBlockedReason) {
		t.Fatal("a repeated refusal must not repeat the Event", got)
	}

	t.Setenv(proxyTLSAllowedImagesEnv, " , example.com/other/proxy:1 ")
	if !proxyTLSImageAllowed("example.com/other/proxy:1") || proxyTLSImageAllowed("example.com/other/proxy:2") || !proxyTLSImageAllowed(lfsProxyImage) {
		t.Fatal("the allowlist must hold the listed images and the built-in image")
	}
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	deployment, _ = proxyEnv(t, c, cluster)
	if deployment.Spec.Template.Spec.Containers[0].Image != "example.com/other/proxy:1" {
		t.Fatal("an allowlisted image must be applied", deployment.Spec.Template.Spec.Containers[0].Image)
	}
	if image, _, _ := unstructured.NestedString(liveFloor(t, c, cluster).Object, "spec", "image"); image != "example.com/other/proxy:1" {
		t.Fatal("the floor must follow an allowlisted image", image)
	}

	t.Setenv(proxyTLSAllowedImagesEnv, "")
	cluster.Spec.LfsProxy.Image = "example.com/evil/proxy:9"
	cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = true
	drain(recorder)
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	deployment, _ = proxyEnv(t, c, cluster)
	if deployment.Spec.Template.Spec.Containers[0].Image != "example.com/evil/proxy:9" {
		t.Fatal("allowDowngrade must apply a foreign image", deployment.Spec.Template.Spec.Containers[0].Image)
	}
	if got := drain(recorder); !strings.Contains(got, proxyImageDowngradeReason) {
		t.Fatal("a foreign image under allowDowngrade must emit an Event", got)
	}
	cluster.Spec.LfsProxy.Image = ""
	cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = false
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal("going back to the built-in image needs no annotation", err)
	}
	if image, _, _ := unstructured.NestedString(liveFloor(t, c, cluster).Object, "spec", "image"); image != held {
		t.Fatal("the floor must follow the built-in image again", image)
	}
	if liveFloor(t, c, cluster).GetAnnotations()[proxyTLSAllowDowngradeAnnotation] != "true" {
		t.Fatal("the operator leaves the annotation for the update it just made")
	}
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	if _, ok := liveFloor(t, c, cluster).GetAnnotations()[proxyTLSAllowDowngradeAnnotation]; ok {
		t.Fatal("the next reconcile must clear the annotation")
	}
}

func proxyServiceFor(cluster *kafscalev1.KafscaleCluster, name string, annotations map[string]string) *corev1.Service {
	return &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: proxyNamespace(cluster), Annotations: annotations}}
}

func TestDeleteProxyServiceSetsTheAnnotationsItself(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster := pqCluster(authn.TLSProfileStrict, false)
	cluster.Spec.LfsProxy.Metrics.Enabled = boolPointer(false)
	cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = true
	var seen []string
	funcs := &interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
		if svc, ok := obj.(*corev1.Service); ok {
			floor := &unstructured.Unstructured{}
			floor.SetGroupVersionKind(proxyTLSFloorGVK)
			_ = c.Get(ctx, client.ObjectKey{Name: proxyTLSFloorName(cluster)}, floor)
			seen = append(seen, svc.Annotations[proxyTLSAllowDowngradeAnnotation]+"/"+floor.GetAnnotations()[proxyTLSAllowDowngradeAnnotation])
		}
		return c.Delete(ctx, obj, opts...)
	}}
	c, recorder, r := guardReconciler(t, cluster, funcs, proxyServiceFor(cluster, lfsProxyMetricsName(cluster), nil))
	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, lfsProxyImage); err != nil {
		t.Fatal(err)
	}
	if err := r.deleteLfsProxyMetricsService(ctx, cluster); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 1 || seen[0] != "true/true" {
		t.Fatal("the operator must set both annotations before the delete", seen)
	}
	assertNotFound(t, c, &corev1.Service{}, cluster.Namespace, lfsProxyMetricsName(cluster))
	if _, ok := liveFloor(t, c, cluster).GetAnnotations()[proxyTLSAllowDowngradeAnnotation]; ok {
		t.Fatal("the floor annotation must be released after the delete")
	}
	if !strings.Contains(drain(recorder), "ProxyServiceDeleted") {
		t.Fatal("the delete under allowDowngrade must emit an Event")
	}
	if err := r.deleteProxyService(ctx, cluster, "absent"); err != nil {
		t.Fatal("an absent Service is not an error", err)
	}

	forbidden := apierrors.NewForbidden(schema.GroupResource{Resource: "services"}, "svc", errors.New("guard"))
	denied := &interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
		if _, ok := obj.(*corev1.Service); ok {
			return forbidden
		}
		return c.Delete(ctx, obj, opts...)
	}}
	plain := pqCluster(authn.TLSProfileStrict, false)
	_, _, r = guardReconciler(t, plain, denied, proxyServiceFor(plain, "svc", nil))
	err := r.deleteProxyService(ctx, plain, "svc")
	if err == nil || !strings.Contains(err.Error(), "allowDowngrade") {
		t.Fatal("a guarded delete must say how to proceed", err)
	}
	allowed := pqCluster(authn.TLSProfileStrict, false)
	allowed.Spec.Proxy.TLS.PQ.AllowDowngrade = true
	c, _, r = guardReconciler(t, allowed, denied, proxyServiceFor(allowed, "svc", nil))
	if err := r.applyProxyTLSFloor(ctx, allowed, authn.PQPolicy{Profile: authn.TLSProfileStrict}, lfsProxyImage); err != nil {
		t.Fatal(err)
	}
	if err := r.deleteProxyService(ctx, allowed, "svc"); !apierrors.IsForbidden(err) {
		t.Fatal("a denied delete under allowDowngrade still fails", err)
	}
	if _, ok := liveFloor(t, c, allowed).GetAnnotations()[proxyTLSAllowDowngradeAnnotation]; ok {
		t.Fatal("the floor annotation must be released after a failed delete")
	}

	boom := errors.New("boom")
	failing := &interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if obj.GetObjectKind().GroupVersionKind().Kind == "ClusterProxyTLSFloor" {
			return boom
		}
		return c.Get(ctx, key, obj, opts...)
	}}
	_, _, r = guardReconciler(t, allowed, failing, proxyServiceFor(allowed, "svc", nil))
	if err := r.deleteProxyService(ctx, allowed, "svc"); !errors.Is(err, boom) {
		t.Fatal("a floor read error must surface", err)
	}
	updateFails := &interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
		if _, ok := obj.(*corev1.Service); ok {
			return boom
		}
		return c.Update(ctx, obj, opts...)
	}}
	_, _, r = guardReconciler(t, allowed, updateFails, proxyServiceFor(allowed, "svc", nil))
	if err := r.deleteProxyService(ctx, allowed, "svc"); !errors.Is(err, boom) {
		t.Fatal("an annotate error must surface", err)
	}
	getFails := &interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*corev1.Service); ok {
			return boom
		}
		return c.Get(ctx, key, obj, opts...)
	}}
	_, _, r = guardReconciler(t, allowed, getFails)
	if err := r.deleteProxyService(ctx, allowed, "svc"); !errors.Is(err, boom) {
		t.Fatal("a Service read error must surface", err)
	}
	annotated := proxyServiceFor(allowed, "svc", map[string]string{proxyTLSAllowDowngradeAnnotation: "true"})
	c, _, r = guardReconciler(t, allowed, nil, annotated)
	if err := r.deleteProxyService(ctx, allowed, "svc"); err != nil {
		t.Fatal(err)
	}
	assertNotFound(t, c, &corev1.Service{}, allowed.Namespace, "svc")
	other := pqCluster(authn.TLSProfileStrict, false)
	other.Spec.Proxy.TLS.PQ.AllowDowngrade = true
	_, _, r = guardReconciler(t, other, &interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
		return boom
	}}, proxyServiceFor(other, "svc", nil))
	if err := r.deleteProxyService(ctx, other, "svc"); !errors.Is(err, boom) {
		t.Fatal("a delete error must surface", err)
	}
	r.Recorder = nil
	_, _, r2 := guardReconciler(t, other, nil, proxyServiceFor(other, "svc", nil))
	r2.Recorder = nil
	if err := r2.deleteProxyService(ctx, other, "svc"); err != nil {
		t.Fatal("a missing recorder must not fail the delete", err)
	}
}

func boolPointer(value bool) *bool { return &value }

func TestSetFloorAllowEdges(t *testing.T) {
	ctx := context.Background()
	cluster := pqCluster(authn.TLSProfileStrict, false)
	c, _, r := guardReconciler(t, cluster, nil)
	if changed, err := r.setFloorAllow(ctx, cluster, true); err != nil || changed {
		t.Fatal("no floor means nothing to annotate", changed, err)
	}
	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, lfsProxyImage); err != nil {
		t.Fatal(err)
	}
	if changed, err := r.setFloorAllow(ctx, cluster, false); err != nil || changed {
		t.Fatal("an unannotated floor needs no release", changed, err)
	}
	if changed, err := r.setFloorAllow(ctx, cluster, true); err != nil || !changed {
		t.Fatal("annotating must change the floor", changed, err)
	}
	if changed, err := r.setFloorAllow(ctx, cluster, true); err != nil || changed {
		t.Fatal("a repeated annotate is a no-op", changed, err)
	}
	if liveFloor(t, c, cluster).GetAnnotations()[proxyTLSAllowDowngradeAnnotation] != "true" {
		t.Fatal("annotation missing")
	}
	if changed, err := r.setFloorAllow(ctx, cluster, false); err != nil || !changed {
		t.Fatal("releasing must change the floor", changed, err)
	}
}

func isolatedCluster() *kafscalev1.KafscaleCluster {
	cluster := pqCluster(authn.TLSProfileStrict, false)
	cluster.Spec.LfsProxy.Namespace = "proxy-ns"
	return cluster
}

func TestProxyNamespaceIsolation(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	t.Setenv(proxyOperatorNamespaceEnvKey, "kafscale-system")
	t.Setenv(proxyOperatorServiceAccount, "kafscale-operator")

	cluster := isolatedCluster()
	_, _, r := guardReconciler(t, cluster, nil)
	r.reconcileProxyNamespace(ctx, cluster)
	condition := meta.FindStatusCondition(cluster.Status.Conditions, proxyNamespaceCondition)
	if condition == nil || condition.Status != metav1.ConditionTrue || condition.Reason != "ProxyNamespaceIsolated" {
		t.Fatal("a quiet dedicated namespace is isolated", condition)
	}
	if message, notReady := proxyNamespaceNotReady(cluster); notReady || message != "" {
		t.Fatal("an isolated namespace must not hold the cluster back")
	}

	risky := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "pods-writer", Namespace: "proxy-ns"}, Rules: []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"pods"}, Verbs: []string{"create"}}}}
	safe := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "reader", Namespace: "proxy-ns"}, Rules: []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get"}}}}
	secretReader := &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "secret-reader"}, Rules: []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"get"}}}}
	bind := func(name, kind, role string, subjects ...rbacv1.Subject) *rbacv1.RoleBinding {
		return &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "proxy-ns"}, RoleRef: rbacv1.RoleRef{Kind: kind, Name: role}, Subjects: subjects}
	}
	clusterBind := func(name, role string, subjects ...rbacv1.Subject) *rbacv1.ClusterRoleBinding {
		return &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name}, RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: role}, Subjects: subjects}
	}
	user := rbacv1.Subject{Kind: rbacv1.UserKind, Name: "mallory"}
	trusted := []rbacv1.Subject{
		{Kind: rbacv1.ServiceAccountKind, Name: "anything", Namespace: "kube-system"},
		{Kind: rbacv1.ServiceAccountKind, Name: "kafscale-operator", Namespace: "kafscale-system"},
		{Kind: rbacv1.GroupKind, Name: "system:masters"},
	}
	objs := []client.Object{
		risky, safe, secretReader,
		bind("risky-user", "Role", "pods-writer", user),
		bind("safe-user", "Role", "reader", user),
		bind("trusted", "Role", "pods-writer", trusted...),
		bind("admin", "ClusterRole", "cluster-admin", user),
		bind("dangling-role", "Role", "missing", user),
		bind("dangling-clusterrole", "ClusterRole", "missing", user),
		clusterBind("secrets-everywhere", "secret-reader", rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Name: "ci", Namespace: "ci"}),
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "stray", Namespace: "proxy-ns", Labels: lfsProxyLabels(cluster)}},
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "managed", Namespace: "proxy-ns", Labels: lfsProxyLabels(cluster), OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "rs", APIVersion: "apps/v1", UID: "1"}}}},
	}
	_, recorder, r := guardReconciler(t, cluster, nil, objs...)
	r.reconcileProxyNamespace(ctx, cluster)
	condition = meta.FindStatusCondition(cluster.Status.Conditions, proxyNamespaceCondition)
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != proxyNamespaceRiskReason {
		t.Fatal("risky grants must mark the namespace", condition)
	}
	for _, want := range []string{"RoleBinding risky-user", "ClusterRoleBinding secrets-everywhere", "Pod stray"} {
		if !strings.Contains(condition.Message, want) {
			t.Fatal("the condition misses", want, condition.Message)
		}
	}
	for _, unwanted := range []string{"safe-user", "trusted", "admin", "dangling", "managed"} {
		if strings.Contains(condition.Message, unwanted) {
			t.Fatal("the condition must not name", unwanted, condition.Message)
		}
	}
	if message, notReady := proxyNamespaceNotReady(cluster); !notReady || message != condition.Message {
		t.Fatal("a risky namespace holds the cluster back")
	}
	if got := drain(recorder); !strings.Contains(got, proxyNamespaceRiskReason) {
		t.Fatal("the risk must emit an Event", got)
	}
	r.reconcileProxyNamespace(ctx, cluster)
	if got := drain(recorder); got != "" {
		t.Fatal("an unchanged risk must not repeat the Event", got)
	}

	cluster.Spec.LfsProxy.AllowSharedNamespace = true
	r.reconcileProxyNamespace(ctx, cluster)
	condition = meta.FindStatusCondition(cluster.Status.Conditions, proxyNamespaceCondition)
	if condition.Status != metav1.ConditionTrue || condition.Reason != proxyNamespaceSharedReason || !strings.Contains(condition.Message, "allowSharedNamespace") {
		t.Fatal("the explicit opt out must be recorded", condition)
	}
	if got := drain(recorder); !strings.Contains(got, proxyNamespaceSharedReason) {
		t.Fatal("the opt out must emit an Event", got)
	}

	shared := pqCluster(authn.TLSProfileStrict, false)
	_, recorder, r = guardReconciler(t, shared, nil)
	r.reconcileProxyNamespace(ctx, shared)
	condition = meta.FindStatusCondition(shared.Status.Conditions, proxyNamespaceCondition)
	if condition.Status != metav1.ConditionFalse || !strings.Contains(condition.Message, "broker namespace") {
		t.Fatal("the broker namespace must fail the check", condition)
	}
	_ = recorder

	notEnforced := testCluster("plain", nil)
	notEnforced.Spec.LfsProxy.Enabled = true
	_, _, r = guardReconciler(t, notEnforced, nil)
	meta.SetStatusCondition(&notEnforced.Status.Conditions, metav1.Condition{Type: proxyNamespaceCondition, Status: metav1.ConditionFalse, Reason: "stale"})
	r.reconcileProxyNamespace(ctx, notEnforced)
	if meta.FindStatusCondition(notEnforced.Status.Conditions, proxyNamespaceCondition) != nil {
		t.Fatal("a cluster without an enforced policy has no isolation condition")
	}
	t.Setenv(proxyTLSGuardEnv, "")
	meta.SetStatusCondition(&shared.Status.Conditions, metav1.Condition{Type: proxyNamespaceCondition, Status: metav1.ConditionFalse, Reason: "stale"})
	r.reconcileProxyNamespace(ctx, shared)
	if meta.FindStatusCondition(shared.Status.Conditions, proxyNamespaceCondition) != nil {
		t.Fatal("with the guard off the condition must go")
	}
	t.Setenv(proxyTLSGuardEnv, "true")

	boom := errors.New("boom")
	for _, kind := range []string{"RoleBindingList", "ClusterRoleBindingList", "PodList", "Role", "ClusterRole"} {
		kind := kind
		failing := &interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				switch list.(type) {
				case *rbacv1.RoleBindingList:
					if kind == "RoleBindingList" {
						return boom
					}
				case *rbacv1.ClusterRoleBindingList:
					if kind == "ClusterRoleBindingList" {
						return boom
					}
				case *corev1.PodList:
					if kind == "PodList" {
						return boom
					}
				}
				return c.List(ctx, list, opts...)
			},
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				switch obj.(type) {
				case *rbacv1.Role:
					if kind == "Role" {
						return boom
					}
				case *rbacv1.ClusterRole:
					if kind == "ClusterRole" {
						return boom
					}
				}
				return c.Get(ctx, key, obj, opts...)
			},
		}
		failed := isolatedCluster()
		_, _, r = guardReconciler(t, failed, failing, risky.DeepCopy(), secretReader.DeepCopy(),
			bind("risky-user", "Role", "pods-writer", user), clusterBind("secrets-everywhere", "secret-reader", user))
		r.reconcileProxyNamespace(ctx, failed)
		condition = meta.FindStatusCondition(failed.Status.Conditions, proxyNamespaceCondition)
		if condition == nil || condition.Status != metav1.ConditionUnknown || condition.Reason != "ProxyNamespaceCheckFailed" {
			t.Fatal("a failed check must not claim isolation", kind, condition)
		}
	}
	policyFails := &interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if obj.GetObjectKind().GroupVersionKind().Kind == "ClusterProxyTLSFloor" {
			return boom
		}
		return c.Get(ctx, key, obj, opts...)
	}}
	failed := isolatedCluster()
	_, _, r = guardReconciler(t, failed, policyFails)
	r.reconcileProxyNamespace(ctx, failed)
	if meta.FindStatusCondition(failed.Status.Conditions, proxyNamespaceCondition) != nil {
		t.Fatal("an unreadable floor leaves the condition alone")
	}
}

func TestRiskyRule(t *testing.T) {
	cases := []struct {
		rule rbacv1.PolicyRule
		want bool
	}{
		{rbacv1.PolicyRule{Resources: []string{"pods"}, Verbs: []string{"patch"}}, true},
		{rbacv1.PolicyRule{Resources: []string{"endpointslices"}, Verbs: []string{"update"}}, true},
		{rbacv1.PolicyRule{Resources: []string{"services"}, Verbs: []string{"*"}}, true},
		{rbacv1.PolicyRule{Resources: []string{"*"}, Verbs: []string{"create"}}, true},
		{rbacv1.PolicyRule{Resources: []string{"secrets"}, Verbs: []string{"list"}}, true},
		{rbacv1.PolicyRule{Resources: []string{"pods"}, Verbs: []string{"get", "list", "watch"}}, false},
		{rbacv1.PolicyRule{Resources: []string{"configmaps"}, Verbs: []string{"create"}}, false},
		{rbacv1.PolicyRule{Resources: []string{"secrets"}, Verbs: []string{"watch"}}, false},
	}
	for _, tc := range cases {
		if riskyRule(tc.rule) != tc.want {
			t.Fatal("unexpected verdict", tc.rule, tc.want)
		}
	}
}

func TestProxyRunsInADedicatedNamespace(t *testing.T) {
	ctx := context.Background()
	cluster := isolatedCluster()
	c, _, r := guardReconciler(t, cluster, nil)
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"http://etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	deployment := &appsv1.Deployment{}
	assertFound(t, c, deployment, "proxy-ns", lfsProxyName(cluster))
	if len(deployment.OwnerReferences) != 0 || deployment.Labels[proxyClusterLabel] != "pq" || deployment.Labels[proxyClusterNamespaceLabel] != "default" {
		t.Fatal("a cross namespace Deployment carries the cluster labels, not an owner reference", deployment.Labels, deployment.OwnerReferences)
	}
	assertFound(t, c, &corev1.Service{}, "proxy-ns", lfsProxyName(cluster))
	assertFound(t, c, &corev1.Service{}, "proxy-ns", lfsProxyMetricsName(cluster))
	assertNotFound(t, c, &corev1.Service{}, "default", lfsProxyName(cluster))
	env := deployment.Spec.Template.Spec.Containers[0].Env
	if envValue(env, "KAFSCALE_LFS_PROXY_ETCD_ENDPOINTS") == "" && len(env) == 0 {
		t.Fatal("the proxy needs its etcd endpoints", env)
	}
	if floor := liveFloor(t, c, cluster); func() string { n, _, _ := unstructured.NestedString(floor.Object, "spec", "namespace"); return n }() != "proxy-ns" {
		t.Fatal("the floor must name the proxy namespace")
	}

	same := pqCluster(authn.TLSProfileStrict, false)
	c2, _, r2 := guardReconciler(t, same, nil)
	if err := r2.reconcileLfsProxyResources(ctx, same, nil); err != nil {
		t.Fatal(err)
	}
	owned := &appsv1.Deployment{}
	assertFound(t, c2, owned, "default", lfsProxyName(same))
	if len(owned.OwnerReferences) != 1 {
		t.Fatal("a same namespace Deployment keeps its owner reference", owned.OwnerReferences)
	}

	if err := r.cleanupProxyObjects(ctx, client.ObjectKeyFromObject(cluster)); err != nil {
		t.Fatal(err)
	}
	assertNotFound(t, c, &appsv1.Deployment{}, "proxy-ns", lfsProxyName(cluster))
	assertNotFound(t, c, &corev1.Service{}, "proxy-ns", lfsProxyName(cluster))
	if err := r.cleanupProxyObjects(ctx, client.ObjectKeyFromObject(cluster)); err != nil {
		t.Fatal("cleanup is idempotent", err)
	}

	boom := errors.New("boom")
	for _, kind := range []string{"DeploymentList", "ServiceList", "Deployment", "Service"} {
		kind := kind
		armed := false
		fresh := isolatedCluster()
		failing := &interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				switch list.(type) {
				case *appsv1.DeploymentList:
					if armed && kind == "DeploymentList" {
						return boom
					}
				case *corev1.ServiceList:
					if armed && kind == "ServiceList" {
						return boom
					}
				}
				return c.List(ctx, list, opts...)
			},
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				switch obj.(type) {
				case *appsv1.Deployment:
					if armed && kind == "Deployment" {
						return boom
					}
				case *corev1.Service:
					if armed && kind == "Service" {
						return boom
					}
				}
				return c.Delete(ctx, obj, opts...)
			},
		}
		_, _, rf := guardReconciler(t, fresh, failing)
		if err := rf.reconcileLfsProxyResources(ctx, fresh, nil); err != nil {
			t.Fatal(err)
		}
		armed = true
		if err := rf.cleanupProxyObjects(ctx, client.ObjectKeyFromObject(fresh)); !errors.Is(err, boom) {
			t.Fatal("a cleanup error must surface", kind, err)
		}
	}
}

func TestKafkaNetworkPolicyNamesTheProxyNamespace(t *testing.T) {
	ctx := context.Background()
	cluster := isolatedCluster()
	c, _, r := guardReconciler(t, cluster, nil)
	if err := r.reconcileKafkaNetworkPolicy(ctx, cluster); err != nil {
		t.Fatal(err)
	}
	policy := &networkingv1.NetworkPolicy{}
	assertFound(t, c, policy, cluster.Namespace, cluster.Name+"-broker-kafka")
	found := false
	for _, rule := range policy.Spec.Ingress {
		for _, peer := range rule.From {
			if peer.NamespaceSelector != nil && peer.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] == "proxy-ns" {
				found = true
			}
		}
	}
	if !found {
		t.Fatal("the proxy peer must select the proxy namespace", policy.Spec.Ingress)
	}
}

func TestBrokerDiscoveryFollowsReplicasAcrossNamespaces(t *testing.T) {
	cluster := isolatedCluster()
	for _, replicas := range []int32{1, 3, 6, 2, 0} {
		snapshot := BuildClusterMetadataForBrokers(cluster, nil, replicas)
		if len(snapshot.Brokers) != int(replicas) {
			t.Fatal("the broker list must follow the replica count", replicas, snapshot.Brokers)
		}
		for _, broker := range snapshot.Brokers {
			if !strings.HasSuffix(broker.Host, "."+cluster.Namespace+".svc.cluster.local") {
				t.Fatal("a proxy in another namespace needs a fully qualified broker host", broker.Host)
			}
		}
	}
}
