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
	"k8s.io/apimachinery/pkg/types"
	"os"
	"strings"
	"testing"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func plainReconciler(t *testing.T, cluster *kafscalev1.KafscaleCluster, funcs *interceptor.Funcs, objs ...client.Object) (client.Client, *events.FakeRecorder, *ClusterReconciler) {
	t.Helper()
	if strings.TrimSpace(os.Getenv(proxyOperatorReleaseEnv)) == "" {
		t.Setenv(proxyOperatorReleaseEnv, "test-release")
	}
	scheme := guardScheme(t)
	all := append([]client.Object{cluster.DeepCopy()}, objs...)
	for _, ns := range []string{cluster.Namespace, proxyNamespace(cluster)} {
		all = append(all, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "acl", Namespace: ns}, Data: map[string][]byte{"acl.json": []byte(`{"default_policy":"deny"}`)}})
		if cluster.Namespace == proxyNamespace(cluster) {
			break
		}
	}
	builder := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(cluster).WithObjects(all...)
	if funcs != nil {
		builder = builder.WithInterceptorFuncs(*funcs)
	}
	c := builder.Build()
	recorder := events.NewFakeRecorder(50)
	return c, recorder, &ClusterReconciler{Client: c, Scheme: scheme, Recorder: recorder}
}

func namespaceObject(name string, annotations map[string]string) *corev1.Namespace {
	return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: annotations}}
}

func dedicated(name, clusterNamespace, proxyNS string) *kafscalev1.KafscaleCluster {
	cluster := pqCluster(authn.TLSProfileStrict, false)
	cluster.Name = name
	cluster.Namespace = clusterNamespace
	cluster.UID = types.UID("uid-" + clusterNamespace + "-" + name)
	cluster.Spec.LfsProxy.Namespace = proxyNS
	return cluster
}

func proxyObjects(t *testing.T, c client.Client, ns string) (deployments, services int) {
	t.Helper()
	d := &appsv1.DeploymentList{}
	s := &corev1.ServiceList{}
	if err := c.List(context.Background(), d, client.InNamespace(ns)); err != nil {
		t.Fatal(err)
	}
	if err := c.List(context.Background(), s, client.InNamespace(ns)); err != nil {
		t.Fatal(err)
	}
	return len(d.Items), len(s.Items)
}

func TestProxyNamespaceNeedsTheAdministratorOptIn(t *testing.T) {
	ctx := context.Background()
	mine := "tenant/demo"
	cases := map[string]*corev1.Namespace{
		"no annotation":            namespaceObject("victim", nil),
		"another cluster":          namespaceObject("victim", map[string]string{proxyForAnnotation: "tenant/other"}),
		"same name other ns":       namespaceObject("victim", map[string]string{proxyForAnnotation: "other/demo"}),
		"namespace is terminating": {ObjectMeta: metav1.ObjectMeta{Name: "victim", Annotations: map[string]string{proxyForAnnotation: mine}, DeletionTimestamp: &metav1.Time{Time: metav1.Now().Time}, Finalizers: []string{"kubernetes"}}},
		"namespace does not exist": nil,
	}
	for _, guard := range []string{"", "true"} {
		t.Setenv(proxyTLSGuardEnv, guard)
		for name, ns := range cases {
			cluster := dedicated("demo", "tenant", "victim")
			var objs []client.Object
			if ns != nil {
				objs = append(objs, ns)
			}
			c, recorder, r := plainReconciler(t, cluster, nil, objs...)
			if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
				t.Fatal(name, err)
			}
			if d, s := proxyObjects(t, c, "victim"); d != 0 || s != 0 {
				t.Fatal("nothing may be written into a namespace without the opt-in", name, d, s)
			}
			condition := meta.FindStatusCondition(cluster.Status.Conditions, proxyNamespaceCondition)
			if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != proxyNamespaceDeniedReason || !strings.Contains(condition.Message, proxyForAnnotation+"="+mine) {
				t.Fatal("the refusal must be a condition", name, condition)
			}
			if message, notReady := proxyNamespaceNotReady(cluster); !notReady || message == "" {
				t.Fatal("a refused namespace holds the cluster not ready", name)
			}
			if got := drain(recorder); !strings.Contains(got, proxyNamespaceDeniedReason) {
				t.Fatal("the refusal must emit an Event", name, got)
			}
			if floors, _ := r.clusterFloors(ctx, cluster); len(floors) != 0 {
				t.Fatal("no floor either", name)
			}
		}
	}
	t.Setenv(proxyTLSGuardEnv, "")

	cluster := dedicated("demo", "tenant", "victim")
	c, _, r := plainReconciler(t, cluster, nil, namespaceObject("victim", map[string]string{proxyForAnnotation: mine}))
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	if d, s := proxyObjects(t, c, "victim"); d != 1 || s != 2 {
		t.Fatal("the opted in namespace gets the proxy", d, s)
	}
	if meta.FindStatusCondition(cluster.Status.Conditions, proxyNamespaceCondition) != nil {
		t.Fatal("with the guard off an allowed namespace has no condition")
	}

	boom := errors.New("boom")
	failing := &interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*corev1.Namespace); ok {
			return boom
		}
		return cl.Get(ctx, key, obj, opts...)
	}}
	broken := dedicated("demo", "tenant", "victim")
	c, _, r = plainReconciler(t, broken, failing)
	if err := r.reconcileLfsProxyResources(ctx, broken, nil); err != nil {
		t.Fatal(err)
	}
	if d, _ := proxyObjects(t, c, "victim"); d != 0 {
		t.Fatal("an unreadable Namespace must not allow writes")
	}
	if condition := meta.FindStatusCondition(broken.Status.Conditions, proxyNamespaceCondition); condition == nil || condition.Status != metav1.ConditionUnknown {
		t.Fatal("an unreadable Namespace is Unknown, not allowed", condition)
	}
}

func TestSameNameClustersNeverShareAFloorOrOverwriteEachOther(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	victim := dedicated("demo", "team-a", "shared-px")
	attacker := dedicated("demo", "team-b", "shared-px")
	if proxyTLSFloorName(victim) == proxyTLSFloorName(attacker) {
		t.Fatal("two clusters with the same name in different namespaces need distinct floors")
	}
	if proxyTLSFloorName(victim) != "shared-px.team-a.demo" {
		t.Fatal(proxyTLSFloorName(victim))
	}
	ns := namespaceObject("shared-px", map[string]string{proxyForAnnotation: "team-a/demo"})
	c, _, r := plainReconciler(t, victim, nil, ns, attacker.DeepCopy())
	victim.Spec.LfsProxy.AllowSharedNamespace = true
	if err := r.reconcileLfsProxyResources(ctx, victim, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	deploy := &appsv1.Deployment{}
	assertFound(t, c, deploy, "shared-px", "demo-lfs-proxy")
	before := deploy.ResourceVersion
	victimFloor := liveFloor(t, c, victim)
	attacker.Spec.Proxy.TLS.PQ.AllowDowngrade = true
	attacker.Spec.LfsProxy.Image = "attacker/img"
	attacker.Spec.Proxy.TLS.PQ.Profile = ""
	attacker.Spec.LfsProxy.AllowSharedNamespace = true
	r.Recorder = events.NewFakeRecorder(20)
	if err := r.reconcileLfsProxyResources(ctx, attacker, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	assertFound(t, c, deploy, "shared-px", "demo-lfs-proxy")
	if deploy.ResourceVersion != before || deploy.Spec.Template.Spec.Containers[0].Image == "attacker/img" {
		t.Fatal("the attacker must not overwrite the victim proxy")
	}
	after := liveFloor(t, c, victim)
	if after.GetResourceVersion() != victimFloor.GetResourceVersion() {
		t.Fatal("the attacker must not touch the victim floor")
	}
	if err := r.cleanupProxyObjects(ctx, client.ObjectKeyFromObject(attacker)); err != nil {
		t.Fatal(err)
	}
	assertFound(t, c, &appsv1.Deployment{}, "shared-px", "demo-lfs-proxy")
	assertFound(t, c, &corev1.Service{}, "shared-px", "demo-lfs-proxy")
	if err := r.finalizeProxy(ctx, attacker); err != nil {
		t.Fatal(err)
	}
	assertFound(t, c, &appsv1.Deployment{}, "shared-px", "demo-lfs-proxy")
	attacker.Finalizers = []string{proxyCleanupFinalizer}
	if err := r.finalizeProxy(ctx, attacker); err != nil {
		t.Fatal(err)
	}
	assertFound(t, c, &appsv1.Deployment{}, "shared-px", "demo-lfs-proxy")
}

func TestForeignProxyObjectsAreNeverAdopted(t *testing.T) {
	ctx := context.Background()
	other := map[string]string{proxyClusterLabel: "demo", proxyClusterNamespaceLabel: "elsewhere"}
	mine := map[string]string{proxyClusterLabel: "demo", proxyClusterNamespaceLabel: "tenant"}
	controlledBy := func(name, uid string) []metav1.OwnerReference {
		controller := true
		return []metav1.OwnerReference{{APIVersion: "kafscale.io/v1", Kind: "KafscaleCluster", Name: name, UID: types.UID(uid), Controller: &controller}}
	}
	type tc struct {
		guard  string
		same   bool
		labels map[string]string
		owners []metav1.OwnerReference
		kind   string
		adopt  bool
	}
	cases := map[string]tc{
		"other namespace without labels":      {kind: "Deployment"},
		"other namespace with foreign labels": {labels: other, kind: "Deployment"},
		"other namespace service no labels":   {kind: "Service"},
		"other namespace service foreign":     {labels: other, kind: "Service"},
		"other namespace own labels":          {labels: mine, kind: "Deployment", adopt: true},
		"other namespace own service labels":  {labels: mine, kind: "Service", adopt: true},
		"same namespace foreign controller":   {same: true, owners: controlledBy("someone", "other-uid"), kind: "Deployment"},
		"same namespace foreign service":      {same: true, owners: controlledBy("someone", "other-uid"), kind: "Service"},
		"same namespace no owner, guard on":   {same: true, guard: "true", kind: "Service"},
		"same namespace no owner, guard off":  {same: true, kind: "Service", adopt: true},
		"same namespace own controller":       {same: true, owners: controlledBy("demo", "uid-tenant-demo"), kind: "Service", adopt: true},
	}
	for name, c := range cases {
		t.Setenv(proxyTLSGuardEnv, c.guard)
		proxyNS := "victim"
		if c.same {
			proxyNS = ""
		}
		cluster := dedicated("demo", "tenant", proxyNS)
		cluster.Spec.LfsProxy.AllowSharedNamespace = true
		ns := cluster.Namespace
		if !c.same {
			ns = "victim"
		}
		var seeded client.Object
		meta := metav1.ObjectMeta{Name: "demo-lfs-proxy", Namespace: ns, Labels: c.labels, OwnerReferences: c.owners}
		if c.kind == "Deployment" {
			seeded = &appsv1.Deployment{ObjectMeta: meta}
		} else {
			seeded = &corev1.Service{ObjectMeta: meta}
		}
		objs := []client.Object{seeded}
		if !c.same {
			objs = append(objs, namespaceObject("victim", map[string]string{proxyForAnnotation: "tenant/demo"}))
		}
		cl, recorder, r := plainReconciler(t, cluster, nil, objs...)
		if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
			t.Fatal(name, err)
		}
		live := seeded.DeepCopyObject().(client.Object)
		if err := cl.Get(ctx, client.ObjectKeyFromObject(seeded), live); err != nil {
			t.Fatal(name, err)
		}
		condition := conditionOf(cluster, proxyNamespaceCondition)
		if c.adopt {
			if live.GetResourceVersion() == seeded.GetResourceVersion() {
				t.Fatal("an owned or adoptable object must be reconciled", name)
			}
			if condition != nil && condition.Reason == proxyObjectForeignReason {
				t.Fatal("no refusal expected", name, condition)
			}
			continue
		}
		if live.GetResourceVersion() != "" && live.GetResourceVersion() != seeded.GetResourceVersion() {
			t.Fatal("a foreign object must not be written", name)
		}
		if condition == nil || condition.Reason != proxyObjectForeignReason || condition.Status != metav1.ConditionFalse {
			t.Fatal("a foreign object must set the condition", name, condition)
		}
		if got := drain(recorder); !strings.Contains(got, proxyObjectForeignReason) {
			t.Fatal("a foreign object must emit an Event", name, got)
		}
		if floors, _ := r.clusterFloors(ctx, cluster); len(floors) != 0 {
			t.Fatal("a refused object must not move the floor", name)
		}
		if _, notReady := proxyNamespaceNotReady(cluster); !notReady {
			t.Fatal("a refused object holds the cluster not ready", name)
		}
	}
}

func conditionOf(cluster *kafscalev1.KafscaleCluster, name string) *metav1.Condition {
	return meta.FindStatusCondition(cluster.Status.Conditions, name)
}

func TestDisablingTheProxyOnlyDeletesOwnedObjects(t *testing.T) {
	ctx := context.Background()
	cluster := dedicated("demo", "tenant", "victim")
	cluster.Spec.LfsProxy.Enabled = false
	foreignDeploy := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "demo-lfs-proxy", Namespace: "victim"}}
	foreignSvc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "demo-lfs-proxy", Namespace: "victim"}}
	c, _, r := plainReconciler(t, cluster, nil, namespaceObject("victim", map[string]string{proxyForAnnotation: "tenant/demo"}), foreignDeploy, foreignSvc)
	if err := r.reconcileLfsProxyResources(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	assertFound(t, c, &appsv1.Deployment{}, "victim", "demo-lfs-proxy")
	assertFound(t, c, &corev1.Service{}, "victim", "demo-lfs-proxy")

	denied := dedicated("demo", "tenant", "victim")
	denied.Spec.LfsProxy.Enabled = false
	c, _, r = plainReconciler(t, denied, nil, namespaceObject("victim", nil), proxyDeploymentFor(denied), proxyServiceFor(denied, "demo-lfs-proxy", nil))
	if err := r.reconcileLfsProxyResources(ctx, denied, nil); err != nil {
		t.Fatal(err)
	}
	assertFound(t, c, &appsv1.Deployment{}, "victim", "demo-lfs-proxy")
	assertFound(t, c, &corev1.Service{}, "victim", "demo-lfs-proxy")

	owned := dedicated("demo", "tenant", "victim")
	owned.Spec.LfsProxy.Enabled = false
	c, _, r = plainReconciler(t, owned, nil, namespaceObject("victim", map[string]string{proxyForAnnotation: "tenant/demo"}), proxyDeploymentFor(owned), proxyServiceFor(owned, "demo-lfs-proxy", nil))
	if err := r.reconcileLfsProxyResources(ctx, owned, nil); err != nil {
		t.Fatal(err)
	}
	assertNotFound(t, c, &appsv1.Deployment{}, "victim", "demo-lfs-proxy")
	assertNotFound(t, c, &corev1.Service{}, "victim", "demo-lfs-proxy")

	boom := errors.New("boom")
	for _, kind := range []string{"Namespace", "Deployment", "Service"} {
		failing := &interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if kindOf(obj) == kind || (kind == "Namespace" && isNamespace(obj)) {
				return boom
			}
			return cl.Get(ctx, key, obj, opts...)
		}}
		failed := dedicated("demo", "tenant", "victim")
		failed.Spec.LfsProxy.Enabled = false
		_, _, r = plainReconciler(t, failed, failing, namespaceObject("victim", map[string]string{proxyForAnnotation: "tenant/demo"}), proxyDeploymentFor(failed), proxyServiceFor(failed, "demo-lfs-proxy", nil))
		if err := r.deleteLfsProxyResources(ctx, failed); !errors.Is(err, boom) {
			t.Fatal("a read error must surface", kind, err)
		}
	}
}

func isNamespace(obj client.Object) bool {
	_, ok := obj.(*corev1.Namespace)
	return ok
}

func TestDeleteProxyServiceSkipsForeignAndUnallowedServices(t *testing.T) {
	ctx := context.Background()
	cluster := dedicated("demo", "tenant", "victim")
	foreign := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "demo-lfs-proxy-metrics", Namespace: "victim"}}
	c, _, r := plainReconciler(t, cluster, nil, namespaceObject("victim", map[string]string{proxyForAnnotation: "tenant/demo"}), foreign)
	if err := r.deleteProxyService(ctx, cluster, "demo-lfs-proxy-metrics"); err != nil {
		t.Fatal(err)
	}
	assertFound(t, c, &corev1.Service{}, "victim", "demo-lfs-proxy-metrics")
	if err := r.deleteProxyService(ctx, cluster, "absent"); err != nil {
		t.Fatal(err)
	}
}

var _ = rbacv1.UserKind
var _ = discoveryv1.AddToScheme
var _ unstructured.Unstructured
