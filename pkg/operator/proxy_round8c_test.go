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
	"github.com/go-logr/logr/funcr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func failOn(boom error, verb, kind string) *interceptor.Funcs {
	match := func(obj any) bool { return strings.HasSuffix(typeName(obj), kind) }
	return &interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if verb == "get" && match(obj) {
				return boom
			}
			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if verb == "list" && match(list) {
				return boom
			}
			return c.List(ctx, list, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if verb == "update" && match(obj) {
				return boom
			}
			return c.Update(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if verb == "patch" && match(obj) {
				return boom
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if verb == "delete" && match(obj) {
				return boom
			}
			return c.Delete(ctx, obj, opts...)
		},
	}
}

func controllerRefTo(cluster *kafscalev1.KafscaleCluster) []metav1.OwnerReference {
	return []metav1.OwnerReference{{APIVersion: "kafscale.io/v1", Kind: "KafscaleCluster", Name: cluster.Name, UID: cluster.UID, Controller: ptr.To(true)}}
}

func TestMovingTheProxyRemovesTheOldOneUnderTheTwoStepRelease(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	for _, allow := range []bool{false, true} {
		var log []string
		recording := &interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				switch o := obj.(type) {
				case *unstructured.Unstructured:
					if strings.Contains(o.GetName(), "px1") {
						log = append(log, "floor:"+o.GetAnnotations()[proxyTLSAllowDowngradeAnnotation])
					}
				case *corev1.Service:
					if o.Namespace == "px1" {
						log = append(log, "service:"+o.Annotations[proxyTLSAllowDowngradeAnnotation])
					}
				}
				return c.Update(ctx, obj, opts...)
			},
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if _, ok := obj.(*corev1.Service); ok && obj.GetNamespace() == "px1" {
					log = append(log, "delete:"+obj.GetName())
				}
				return c.Delete(ctx, obj, opts...)
			},
		}
		cluster, ns1 := gateCluster("px1")
		cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = allow
		ns2 := namespaceObject("px2", map[string]string{proxyForAnnotation: "tenant/demo"})
		acl := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "acl", Namespace: "px2"}, Data: map[string][]byte{"acl.json": []byte(`{"default_policy":"deny"}`)}}
		c, _, r := plainReconciler(t, cluster, recording, ns1, ns2, acl)
		if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
			t.Fatal(err)
		}
		if !controllerutilHas(cluster) {
			t.Fatal("a dedicated proxy namespace needs the cleanup finalizer")
		}
		log = nil
		cluster.Spec.LfsProxy.Namespace = "px2"
		if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
			t.Fatal(err)
		}
		if d, s := proxyObjects(t, c, "px1"); d != 0 || s != 0 {
			t.Fatal("the old proxy must go", d, s)
		}
		if d, s := proxyObjects(t, c, "px2"); d != 1 || s != 2 {
			t.Fatal("the new proxy must exist", d, s)
		}
		want := "floor:true,service:true,delete:demo-lfs-proxy,floor:,service:true,delete:demo-lfs-proxy-metrics"
		got := strings.Join(log, ",")
		if !strings.HasPrefix(got, "floor:true,service:true,delete:") {
			t.Fatal("the floor allow annotation must precede the Service annotation and the delete", got, want)
		}
		floor := newProxyTLSFloorIn("px1", cluster)
		err := c.Get(ctx, client.ObjectKeyFromObject(floor), floor)
		if !apierrors.IsNotFound(err) {
			t.Fatal("the old floor is lowered and deleted once the new floor holds the same policy", allow, err)
		}
		moved := newProxyTLSFloorIn("px2", cluster)
		if err := c.Get(ctx, client.ObjectKeyFromObject(moved), moved); err != nil {
			t.Fatal("the new floor must exist", err)
		}
		if profile, _, _ := unstructured.NestedString(moved.Object, "spec", "profile"); profile != cluster.Spec.Proxy.TLS.PQ.Profile {
			t.Fatal("the new floor must carry the policy", profile)
		}
	}
}

func controllerutilHas(cluster *kafscalev1.KafscaleCluster) bool {
	for _, f := range cluster.Finalizers {
		if f == proxyCleanupFinalizer {
			return true
		}
	}
	return false
}

func TestMovingBackToTheClusterNamespaceKeepsForeignObjects(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster, ns := gateCluster("px")
	owned := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "demo-lfs-proxy", Namespace: "tenant", OwnerReferences: controllerRefTo(cluster)}}
	foreign := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "demo-lfs-proxy", Namespace: "tenant"}}
	ownedSvc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "demo-lfs-proxy-metrics", Namespace: "tenant", OwnerReferences: controllerRefTo(cluster), Labels: map[string]string{proxyClusterLabel: "demo"}}}
	c, _, r := plainReconciler(t, cluster, nil, ns, owned, foreign, ownedSvc)
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	assertNotFound(t, c, &appsv1.Deployment{}, "tenant", "demo-lfs-proxy")
	assertNotFound(t, c, &corev1.Service{}, "tenant", "demo-lfs-proxy-metrics")
	assertFound(t, c, &corev1.Service{}, "tenant", "demo-lfs-proxy")

	boom := errors.New("boom")
	for name, funcs := range map[string]*interceptor.Funcs{
		"get":    failOn(boom, "get", "Deployment"),
		"delete": failOn(boom, "delete", "Deployment"),
	} {
		cl, _ := gateCluster("px")
		_, _, r2 := plainReconciler(t, cl, nil, ns.DeepCopy(), &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "demo-lfs-proxy", Namespace: "tenant", OwnerReferences: controllerRefTo(cl)}})
		wrapReconciler(t, r2, funcs)
		if err := r2.removeProxyOutside(ctx, cl, "px"); !errors.Is(err, boom) {
			t.Fatal(name, err)
		}
	}
}

func TestRemoveProxyOutsideSurfacesEveryFailure(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	boom := errors.New("boom")
	for name, tc := range map[string]struct {
		funcs *interceptor.Funcs
		allow bool
	}{
		"list services":     {failOn(boom, "list", "ServiceList"), false},
		"list deployments":  {failOn(boom, "list", "DeploymentList"), false},
		"delete service":    {failOn(boom, "delete", "Service"), false},
		"delete deployment": {failOn(boom, "delete", "Deployment"), false},
		"list floors":       {failOn(boom, "list", "UnstructuredList"), true},
		"lower the floor":   {failOn(boom, "update", "Unstructured"), true},
		"delete the floor":  {failOn(boom, "delete", "Unstructured"), true},
	} {
		cluster, ns := gateCluster("px")
		_, _, r := plainReconciler(t, cluster, nil, ns)
		if err := r.reconcileLfsProxyResources(context.Background(), cluster, []string{"etcd:2379"}); err != nil {
			t.Fatal(name, err)
		}
		cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = tc.allow
		setBrokerCondition(cluster, metav1.ConditionTrue)
		wrapReconciler(t, r, tc.funcs)
		if err := r.removeProxyOutside(ctx, cluster, ""); !errors.Is(err, boom) {
			t.Fatal(name, err)
		}
	}
}

func TestLowerAndDeleteFloorSteps(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	boom := errors.New("boom")
	notFound := apierrors.NewNotFound(schema.GroupResource{Group: "kafscale.io", Resource: "clusterproxytlsfloors"}, "x")
	calls := 0
	secondUpdate := &interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
		calls++
		if calls == 2 {
			return boom
		}
		return c.Update(ctx, obj, opts...)
	}}
	for name, tc := range map[string]struct {
		funcs *interceptor.Funcs
		err   error
	}{
		"first update":  {failOn(boom, "update", "Unstructured"), boom},
		"second update": {secondUpdate, boom},
		"delete":        {failOn(boom, "delete", "Unstructured"), boom},
		"gone already":  {failOn(notFound, "delete", "Unstructured"), nil},
		"clean":         {nil, nil},
	} {
		calls = 0
		cluster, ns := gateCluster("px")
		c, _, r := plainReconciler(t, cluster, nil, ns)
		if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
			t.Fatal(name, err)
		}
		floor := liveFloor(t, c, cluster)
		if tc.funcs != nil {
			wrapReconciler(t, r, tc.funcs)
		}
		if err := r.lowerAndDeleteFloor(ctx, floor); !errors.Is(err, tc.err) {
			t.Fatal(name, err)
		}
	}
}

func TestDeleteServiceObjectBranches(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	boom := errors.New("boom")
	forbidden := apierrors.NewForbidden(schema.GroupResource{Resource: "services"}, "x", errors.New("guard"))
	notFound := apierrors.NewNotFound(schema.GroupResource{Resource: "services"}, "x")
	for name, tc := range map[string]struct {
		funcs *interceptor.Funcs
		relax bool
		want  string
		err   error
	}{
		"relax, floor update fails":   {failOn(boom, "update", "Unstructured"), true, "", boom},
		"relax, service update fails": {failOn(boom, "update", "Service"), true, "", boom},
		"relax, delete fails":         {failOn(boom, "delete", "Service"), true, "", boom},
		"relax, forbidden":            {failOn(forbidden, "delete", "Service"), true, "", forbidden},
		"relax, already gone":         {failOn(notFound, "delete", "Service"), true, "", nil},
		"strict, forbidden explains":  {failOn(forbidden, "delete", "Service"), false, "allowDowngrade", forbidden},
		"strict, other error":         {failOn(boom, "delete", "Service"), false, "", boom},
		"relax, clean":                {nil, true, "", nil},
		"strict, clean":               {nil, false, "", nil},
	} {
		cluster, ns := gateCluster("px")
		cluster.Spec.LfsProxy.AllowSharedNamespace = true
		c, recorder, r := plainReconciler(t, cluster, nil, ns)
		if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
			t.Fatal(name, err)
		}
		svc := &corev1.Service{}
		assertFound(t, c, svc, "px", "demo-lfs-proxy")
		if tc.funcs != nil {
			wrapReconciler(t, r, tc.funcs)
		}
		err := r.deleteServiceObject(ctx, cluster, svc, tc.relax)
		if !errors.Is(err, tc.err) {
			t.Fatal(name, err)
		}
		if tc.want != "" && !strings.Contains(err.Error(), tc.want) {
			t.Fatal(name, err)
		}
		_ = recorder
	}
}

func TestFinalizerLifecycle(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("boom")
	t.Setenv(proxyTLSGuardEnv, "")
	same := pqCluster("pq-strict", false)
	same.Namespace = "tenant"
	same.UID = "u1"
	_, _, r := plainReconciler(t, same, nil)
	if err := r.settleProxyPlacement(ctx, same); err != nil || controllerutilHas(same) {
		t.Fatal("a same namespace proxy with the guard off needs no finalizer", err)
	}
	t.Setenv(proxyTLSGuardEnv, "true")
	if err := r.settleProxyPlacement(ctx, same); err != nil || !controllerutilHas(same) {
		t.Fatal("the guard makes the cleanup necessary", err)
	}
	off, ns := gateCluster("px")
	off.Spec.LfsProxy.Enabled = false
	_, _, r = plainReconciler(t, off, nil, ns)
	if err := r.settleProxyPlacement(ctx, off); err != nil || controllerutilHas(off) {
		t.Fatal("a disabled proxy needs no finalizer", err)
	}
	failing, ns := gateCluster("px")
	_, _, r = plainReconciler(t, failing, failOn(boom, "patch", "KafscaleCluster"), ns)
	if err := r.settleProxyPlacement(ctx, failing); !errors.Is(err, boom) {
		t.Fatal(err)
	}

	cluster, ns := gateCluster("px")
	cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = true
	c, _, r := plainReconciler(t, cluster, nil, ns)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)}
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	if err := r.finalizeProxy(ctx, &kafscalev1.KafscaleCluster{}); err != nil {
		t.Fatal("no finalizer, nothing to do", err)
	}
	stored := &kafscalev1.KafscaleCluster{}
	assertFound(t, c, stored, "tenant", "demo")
	if err := c.Delete(ctx, stored); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	assertNotFound(t, c, &kafscalev1.KafscaleCluster{}, "tenant", "demo")
	if d, s := proxyObjects(t, c, "px"); d != 0 || s != 0 {
		t.Fatal("deleting the cluster removes its proxy", d, s)
	}
	floors, err := r.clusterFloors(ctx, cluster)
	if err != nil || len(floors) != 0 {
		t.Fatal("under allowDowngrade the floor goes with the cluster", floors, err)
	}

	again, ns := gateCluster("px")
	c, _, r = plainReconciler(t, again, nil, ns)
	if err := r.reconcileLfsProxyResources(ctx, again, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	stored = &kafscalev1.KafscaleCluster{}
	assertFound(t, c, stored, "tenant", "demo")
	if err := c.Delete(ctx, stored); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if floors, _ := r.clusterFloors(ctx, again); len(floors) != 1 {
		t.Fatal("without allowDowngrade the floor outlives the cluster", floors)
	}

	stuck, ns := gateCluster("px")
	_, _, r = plainReconciler(t, stuck, nil, ns)
	if err := r.reconcileLfsProxyResources(ctx, stuck, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	wrapReconciler(t, r, failOn(boom, "list", "ServiceList"))
	if err := r.finalizeProxy(ctx, stuck); !errors.Is(err, boom) || !controllerutilHas(stuck) {
		t.Fatal("a failed cleanup keeps the finalizer", err)
	}
	wrapReconciler(t, r, failOn(boom, "patch", "KafscaleCluster"))
	if err := r.finalizeProxy(ctx, stuck); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	_, _, fresh := plainReconciler(t, stuck, nil, ns)
	if _, err := fresh.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Namespace: "tenant", Name: "gone"}}); err != nil {
		t.Fatal("a vanished cluster is cleaned by label", err)
	}
	wrapReconciler(t, r, failOn(boom, "get", "KafscaleCluster"))
	if _, err := r.Reconcile(ctx, req); !errors.Is(err, boom) {
		t.Fatal(err)
	}
}

func TestStartupChecksWarnAboutTheOperatorNamespace(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("boom")
	var lines []string
	log := funcr.New(func(prefix, args string) { lines = append(lines, args) }, funcr.Options{})
	run := func(funcs *interceptor.Funcs, objs ...client.Object) string {
		lines = nil
		scheme := guardScheme(t)
		builder := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...)
		if funcs != nil {
			builder = builder.WithInterceptorFuncs(*funcs)
		}
		RunProxyStartupChecks(ctx, builder.Build(), log)
		return strings.Join(lines, "\n")
	}
	t.Setenv(proxyTLSGuardEnv, "")
	if got := run(nil, everyoneEdits()...); got != "" {
		t.Fatal("guard off, silent", got)
	}
	if got := run(nil, previousClusterCRD()); !strings.Contains(got, "WARNING") || !strings.Contains(got, "spec.proxy") {
		t.Fatal("an outdated CRD is logged at start with the guard off", got)
	}
	t.Setenv(proxyTLSGuardEnv, "true")
	t.Setenv(proxyOperatorNamespaceEnvKey, "")
	if got := run(nil, clusterCRDWith(true)); got != "" {
		t.Fatal("no operator namespace and a current CRD, silent", got)
	}
	t.Setenv(proxyOperatorNamespaceEnvKey, "px")
	if got := run(nil, clusterCRDWith(true)); got != "" {
		t.Fatal("a quiet namespace and a current CRD are silent", got)
	}
	if got := run(nil, append(everyoneEdits(), clusterCRDWith(true))...); !strings.Contains(got, "WARNING") || !strings.Contains(got, "system:authenticated") {
		t.Fatal(got)
	}
	if got := run(failOn(boom, "list", "RoleBindingList")); !strings.Contains(got, "could not check") {
		t.Fatal(got)
	}
	if got := run(nil, clusterCRDWith(false)); !strings.Contains(got, "no spec.lfsProxy.namespace") {
		t.Fatal(got)
	}
	if got := run(&interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if u, ok := obj.(*unstructured.Unstructured); ok && u.GroupVersionKind() == floorCRDGVK {
			return boom
		}
		return c.Get(ctx, key, obj, opts...)
	}}, clusterCRDWith(true)); !strings.Contains(got, "could not read the KafscaleCluster CRD") {
		t.Fatal(got)
	}
	t.Setenv(proxyOperatorNamespaceEnvKey, " px ")
	if operatorNamespaceFromEnv() != "px" {
		t.Fatal("the namespace is trimmed")
	}
}
