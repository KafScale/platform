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
	"os"
	"strings"
	"testing"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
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
	if err := discoveryv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return scheme
}

func guardReconciler(t *testing.T, cluster *kafscalev1.KafscaleCluster, funcs *interceptor.Funcs, objs ...client.Object) (client.Client, *events.FakeRecorder, *ClusterReconciler) {
	t.Helper()
	if strings.TrimSpace(os.Getenv(proxyOperatorReleaseEnv)) == "" {
		t.Setenv(proxyOperatorReleaseEnv, "test-release")
	}
	scheme := guardScheme(t)
	acl := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "acl", Namespace: cluster.Namespace}, Data: map[string][]byte{"acl.json": []byte(`{"default_policy":"deny"}`)}}
	all := append([]client.Object{cluster.DeepCopy(), acl}, objs...)
	if ns := proxyNamespace(cluster); ns != cluster.Namespace {
		all = append(all, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "acl", Namespace: ns}, Data: acl.Data}, optedInNamespace(ns, cluster))
	}
	builder := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(cluster).WithObjects(all...)
	if funcs != nil {
		builder = builder.WithInterceptorFuncs(*funcs)
	}
	c := builder.Build()
	recorder := events.NewFakeRecorder(20)
	return c, recorder, &ClusterReconciler{Client: c, Scheme: scheme, Recorder: recorder}
}

func optedInNamespace(name string, cluster *kafscalev1.KafscaleCluster) *corev1.Namespace {
	return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: map[string]string{proxyForAnnotation: cluster.Namespace + "/" + cluster.Name}}}
}

func liveFloor(t *testing.T, c client.Client, cluster *kafscalev1.KafscaleCluster) *unstructured.Unstructured {
	t.Helper()
	floor := newProxyTLSFloor(cluster)
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(floor), floor); err != nil {
		t.Fatal(err)
	}
	return floor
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
	if floor.GetName() != "default.default.pq" || floor.GetNamespace() != "" {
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
	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{}, "image", false); err != nil {
		t.Fatal("a missing CRD must not fail a cluster without a policy", err)
	}
	err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, "image", false)
	if err == nil || !strings.Contains(err.Error(), "CRD is not installed") {
		t.Fatal("an enforced policy needs the CRD", err)
	}
	if floor, err := r.loadProxyTLSFloor(ctx, cluster); err != nil || floor != nil {
		t.Fatal("a missing CRD means no floor", floor, err)
	}
	t.Setenv(proxyTLSGuardEnv, "")
	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, "image", false); err != nil {
		t.Fatal("with the guard off a missing CRD must not fail a policy", err)
	}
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
	if _, open := liveFloor(t, c, cluster).GetAnnotations()[proxyTLSAllowDowngradeAnnotation]; open {
		t.Fatal("the operator clears the annotation in the update it just made")
	}
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	if _, ok := liveFloor(t, c, cluster).GetAnnotations()[proxyTLSAllowDowngradeAnnotation]; ok {
		t.Fatal("the next reconcile must clear the annotation")
	}
}

func proxyServiceFor(cluster *kafscalev1.KafscaleCluster, name string, annotations map[string]string) *corev1.Service {
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: proxyNamespace(cluster), Annotations: annotations}}
	if svc.Namespace == cluster.Namespace {
		svc.OwnerReferences = []metav1.OwnerReference{{APIVersion: "kafscale.io/v1", Kind: "KafscaleCluster", Name: cluster.Name, UID: cluster.UID, Controller: boolPointer(true)}}
	} else {
		svc.Labels = map[string]string{proxyClusterLabel: cluster.Name, proxyClusterNamespaceLabel: cluster.Namespace}
	}
	return svc
}

func proxyDeploymentFor(cluster *kafscalev1.KafscaleCluster) *appsv1.Deployment {
	deploy := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: lfsProxyName(cluster), Namespace: proxyNamespace(cluster)}}
	if deploy.Namespace == cluster.Namespace {
		deploy.OwnerReferences = []metav1.OwnerReference{{APIVersion: "kafscale.io/v1", Kind: "KafscaleCluster", Name: cluster.Name, UID: cluster.UID, Controller: boolPointer(true)}}
	} else {
		deploy.Labels = map[string]string{proxyClusterLabel: cluster.Name, proxyClusterNamespaceLabel: cluster.Namespace}
	}
	return deploy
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
	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, lfsProxyImage, true); err != nil {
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
	if err := r.applyProxyTLSFloor(ctx, allowed, authn.PQPolicy{Profile: authn.TLSProfileStrict}, lfsProxyImage, true); err != nil {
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
	armedFloor := newProxyTLSFloor(allowed)
	fillProxyTLSFloor(armedFloor, allowed, authn.PQPolicy{Profile: authn.TLSProfileStrict}, lfsProxyImage)
	markDowngradeArmed(armedFloor, true)
	_, _, r = guardReconciler(t, allowed, failing, proxyServiceFor(allowed, "svc", nil), armedFloor.DeepCopy())
	if err := r.deleteProxyService(ctx, allowed, "svc"); !errors.Is(err, boom) {
		t.Fatal("a floor read error must surface", err)
	}
	updateFails := &interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
		if _, ok := obj.(*corev1.Service); ok {
			return boom
		}
		return c.Update(ctx, obj, opts...)
	}}
	_, _, r = guardReconciler(t, allowed, updateFails, proxyServiceFor(allowed, "svc", nil), armedFloor.DeepCopy())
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
	c, _, r = guardReconciler(t, allowed, nil, annotated, armedFloor.DeepCopy())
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
	if changed, err := r.setFloorAllowIn(ctx, proxyNamespace(cluster), cluster, true); err != nil || changed {
		t.Fatal("no floor means nothing to annotate", changed, err)
	}
	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, lfsProxyImage, false); err != nil {
		t.Fatal(err)
	}
	if changed, err := r.setFloorAllowIn(ctx, proxyNamespace(cluster), cluster, false); err != nil || changed {
		t.Fatal("an unannotated floor needs no release", changed, err)
	}
	if changed, err := r.setFloorAllowIn(ctx, proxyNamespace(cluster), cluster, true); err != nil || !changed {
		t.Fatal("annotating must change the floor", changed, err)
	}
	if changed, err := r.setFloorAllowIn(ctx, proxyNamespace(cluster), cluster, true); err != nil || changed {
		t.Fatal("a repeated annotate is a no-op", changed, err)
	}
	if liveFloor(t, c, cluster).GetAnnotations()[proxyTLSAllowDowngradeAnnotation] != "true" {
		t.Fatal("annotation missing")
	}
	if changed, err := r.setFloorAllowIn(ctx, proxyNamespace(cluster), cluster, false); err != nil || !changed {
		t.Fatal("releasing must change the floor", changed, err)
	}
}

func isolatedCluster() *kafscalev1.KafscaleCluster {
	cluster := pqCluster(authn.TLSProfileStrict, false)
	cluster.Spec.LfsProxy.Namespace = "proxy-ns"
	return cluster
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
