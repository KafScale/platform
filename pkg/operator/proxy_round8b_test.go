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
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/yaml"
)

func gateCluster(proxyNS string) (*kafscalev1.KafscaleCluster, *corev1.Namespace) {
	cluster := dedicated("demo", "tenant", proxyNS)
	return cluster, namespaceObject(proxyNS, map[string]string{proxyForAnnotation: "tenant/demo"})
}

func clusterCRDWith(field bool) *unstructured.Unstructured {
	crd := &unstructured.Unstructured{}
	_ = yaml.Unmarshal(kafscaleClusterCRD, &crd.Object)
	crd.SetGroupVersionKind(floorCRDGVK)
	_ = unstructured.SetNestedSlice(crd.Object, []any{map[string]any{"type": "Established", "status": "True"}}, "status", "conditions")
	if !field {
		for _, schema := range fixtureSchemas(crd) {
			delete(schemaAt(schema, "spec", "lfsProxy"), "namespace")
		}
	}
	return crd
}

func fixtureSchemas(crd *unstructured.Unstructured) []map[string]any {
	versions, _ := crd.Object["spec"].(map[string]any)["versions"].([]any)
	var schemas []map[string]any
	for _, entry := range versions {
		schemas = append(schemas, entry.(map[string]any)["schema"].(map[string]any)["openAPIV3Schema"].(map[string]any))
	}
	return schemas
}

func schemaAt(schema map[string]any, path ...string) map[string]any {
	for _, name := range path {
		properties, _ := schema["properties"].(map[string]any)
		schema, _ = properties[name].(map[string]any)
	}
	properties, _ := schema["properties"].(map[string]any)
	return properties
}

func everyoneEdits() []client.Object {
	return []client.Object{
		&rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "w", Namespace: "px"}, Rules: []rbacv1.PolicyRule{{Resources: []string{"pods"}, Verbs: []string{"create"}}}},
		&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "everyone", Namespace: "px"}, RoleRef: rbacv1.RoleRef{Kind: "Role", Name: "w"}, Subjects: []rbacv1.Subject{{Kind: rbacv1.GroupKind, Name: "system:authenticated"}}},
	}
}

func TestProxyGateHoldsTheProxyBackUnlessIsolated(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	t.Setenv(proxyOperatorNamespaceEnvKey, "kafscale-system")
	t.Setenv(proxyOperatorServiceAccount, "kafscale-operator")

	cluster, ns := gateCluster("px")
	c, recorder, r := plainReconciler(t, cluster, nil, ns)
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	condition := conditionOf(cluster, proxyNamespaceCondition)
	if condition == nil || condition.Status != metav1.ConditionTrue || condition.Reason != "ProxyNamespaceIsolated" {
		t.Fatal("a quiet dedicated namespace is isolated", condition)
	}
	if d, s := proxyObjects(t, c, "px"); d != 1 || s != 2 {
		t.Fatal(d, s)
	}
	if _, notReady := proxyNamespaceNotReady(cluster); notReady {
		t.Fatal("an isolated namespace must not hold the cluster back")
	}
	if got := drain(recorder); got != "" {
		t.Fatal("a passing check emits no Event", got)
	}

	open, ns := gateCluster("px")
	c, recorder, r = plainReconciler(t, open, nil, append(everyoneEdits(), ns)...)
	if err := r.reconcileLfsProxyResources(ctx, open, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	condition = conditionOf(open, proxyNamespaceCondition)
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != proxyNamespaceRiskReason || !strings.Contains(condition.Message, "system:authenticated") {
		t.Fatal("a namespace open to all authenticated users is not isolated", condition)
	}
	if d, s := proxyObjects(t, c, "px"); d != 0 || s != 0 {
		t.Fatal("no proxy may be created while the namespace is not isolated", d, s)
	}
	if got := drain(recorder); !strings.Contains(got, proxyNamespaceRiskReason) {
		t.Fatal(got)
	}
	if err := r.reconcileLfsProxyResources(ctx, open, nil); err != nil {
		t.Fatal(err)
	}
	if got := drain(recorder); got != "" {
		t.Fatal("an unchanged risk must not repeat the Event", got)
	}
	open.Spec.LfsProxy.AllowSharedNamespace = true
	if err := r.reconcileLfsProxyResources(ctx, open, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	condition = conditionOf(open, proxyNamespaceCondition)
	if condition.Status != metav1.ConditionFalse || condition.Reason != proxyNamespaceSharedReason || !strings.Contains(condition.Message, "allowSharedNamespace") {
		t.Fatal("the opt out is recorded as not isolated, with its own reason", condition)
	}
	if _, notReady := proxyNamespaceNotReady(open); notReady {
		t.Fatal("an accepted shared namespace does not hold the cluster back")
	}
	if d, _ := proxyObjects(t, c, "px"); d != 1 {
		t.Fatal("an accepted shared namespace gets the proxy")
	}
	if got := drain(recorder); !strings.Contains(got, proxyNamespaceSharedReason) {
		t.Fatal(got)
	}
}

func TestProxyGateConditions(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	boom := errors.New("boom")
	cluster, ns := gateCluster("px")

	outdated := func(field bool) []client.Object { return []client.Object{ns, clusterCRDWith(field)} }
	for name, tc := range map[string]struct {
		objs   []client.Object
		funcs  *interceptor.Funcs
		status metav1.ConditionStatus
		reason string
		writes bool
	}{
		"current CRD":   {objs: outdated(true), status: metav1.ConditionTrue, reason: "ProxyNamespaceIsolated", writes: true},
		"outdated CRD":  {objs: outdated(false), status: metav1.ConditionFalse, reason: proxyCRDOutdatedReason},
		"no CRD object": {objs: []client.Object{ns}, status: metav1.ConditionTrue, reason: "ProxyNamespaceIsolated", writes: true},
		"external IPs in an unlabelled namespace": {objs: []client.Object{ns, externalService("other", "x", "198.51.100.9")}, status: metav1.ConditionFalse, reason: proxyExternalIPReason},
		"external IPs in a labelled namespace":    {objs: []client.Object{ns, labelledNamespace("other"), externalService("other", "x", "198.51.100.9")}, status: metav1.ConditionTrue, reason: "ProxyNamespaceIsolated", writes: true},
		"floor list fails":                        {objs: []client.Object{ns}, funcs: &interceptor.Funcs{List: failList(boom, "UnstructuredList")}, status: metav1.ConditionUnknown, reason: proxyCheckFailedReason},
		"slice list fails":                        {objs: []client.Object{ns}, funcs: &interceptor.Funcs{List: failList(boom, "EndpointSliceList")}, status: metav1.ConditionUnknown, reason: proxyCheckFailedReason},
		"binding list fails":                      {objs: []client.Object{ns}, funcs: &interceptor.Funcs{List: failList(boom, "RoleBindingList")}, status: metav1.ConditionUnknown, reason: proxyCheckFailedReason},
		"CRD read fails": {objs: []client.Object{ns}, funcs: &interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if u, ok := obj.(*unstructured.Unstructured); ok && u.GroupVersionKind() == floorCRDGVK {
				return boom
			}
			return cl.Get(ctx, key, obj, opts...)
		}}, status: metav1.ConditionUnknown, reason: proxyCheckFailedReason},
	} {
		live := cluster.DeepCopy()
		live.Status = kafscalev1.KafscaleClusterStatus{}
		c, _, r := plainReconciler(t, live, tc.funcs, tc.objs...)
		if err := r.reconcileLfsProxyResources(ctx, live, []string{"etcd:2379"}); err != nil {
			t.Fatal(name, err)
		}
		condition := conditionOf(live, proxyNamespaceCondition)
		if condition == nil || condition.Status != tc.status || condition.Reason != tc.reason {
			t.Fatal(name, condition)
		}
		if d, _ := proxyObjects(t, c, "px"); (d == 1) != tc.writes {
			t.Fatal("writes must follow the gate", name, d)
		}
		if tc.status == metav1.ConditionUnknown {
			if _, notReady := proxyNamespaceNotReady(live); !notReady {
				t.Fatal("Unknown holds the cluster not ready", name)
			}
		}
	}

	t.Setenv(proxyTLSGuardEnv, "")
	stale := cluster.DeepCopy()
	meta.SetStatusCondition(&stale.Status.Conditions, metav1.Condition{Type: proxyNamespaceCondition, Status: metav1.ConditionFalse, Reason: "stale"})
	_, _, r := plainReconciler(t, stale, nil, ns)
	if err := r.reconcileLfsProxyResources(ctx, stale, nil); err != nil {
		t.Fatal(err)
	}
	if conditionOf(stale, proxyNamespaceCondition) != nil {
		t.Fatal("with the guard off the condition goes")
	}
	t.Setenv(proxyTLSGuardEnv, "true")
	plain := cluster.DeepCopy()
	plain.Spec.Proxy.TLS.PQ = kafscalev1.ProxyTLSPQSpec{}
	meta.SetStatusCondition(&plain.Status.Conditions, metav1.Condition{Type: proxyNamespaceCondition, Status: metav1.ConditionFalse, Reason: "stale"})
	_, _, r = plainReconciler(t, plain, nil, ns)
	if err := r.reconcileLfsProxyResources(ctx, plain, nil); err != nil {
		t.Fatal(err)
	}
	if conditionOf(plain, proxyNamespaceCondition) != nil {
		t.Fatal("a cluster without an enforced policy has no isolation condition")
	}
	disabled := cluster.DeepCopy()
	disabled.Spec.LfsProxy.Enabled = false
	meta.SetStatusCondition(&disabled.Status.Conditions, metav1.Condition{Type: proxyNamespaceCondition, Status: metav1.ConditionFalse, Reason: "stale"})
	_, _, r = plainReconciler(t, disabled, nil, ns)
	if err := r.reconcileLfsProxyResources(ctx, disabled, nil); err != nil {
		t.Fatal(err)
	}
	if conditionOf(disabled, proxyNamespaceCondition) != nil {
		t.Fatal("a disabled proxy has no isolation condition")
	}
}

func failList(boom error, kind string) func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
	return func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if strings.HasSuffix(typeName(list), kind) || (kind == "UnstructuredList" && strings.Contains(typeName(list), "UnstructuredList")) {
			return boom
		}
		return c.List(ctx, list, opts...)
	}
}

func TestProxyNamespaceNotReadyTable(t *testing.T) {
	cluster := &kafscalev1.KafscaleCluster{}
	if _, notReady := proxyNamespaceNotReady(cluster); notReady {
		t.Fatal("no condition, ready")
	}
	for _, tc := range []struct {
		status   metav1.ConditionStatus
		reason   string
		notReady bool
	}{
		{metav1.ConditionTrue, "ProxyNamespaceIsolated", false},
		{metav1.ConditionUnknown, proxyCheckFailedReason, true},
		{metav1.ConditionFalse, proxyNamespaceRiskReason, true},
		{metav1.ConditionFalse, proxyNamespaceDeniedReason, true},
		{metav1.ConditionFalse, proxyObjectForeignReason, true},
		{metav1.ConditionFalse, proxyCRDOutdatedReason, true},
		{metav1.ConditionFalse, proxyNamespaceSharedReason, false},
	} {
		cluster.Status.Conditions = []metav1.Condition{{Type: proxyNamespaceCondition, Status: tc.status, Reason: tc.reason, Message: "m"}}
		if _, notReady := proxyNamespaceNotReady(cluster); notReady != tc.notReady {
			t.Fatal(tc.status, tc.reason)
		}
	}
}

func TestSweepDeletesEndpointSlicesTheControllersDoNotManage(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster, ns := gateCluster("px")
	slice := func(name, svc, manager string) *discoveryv1.EndpointSlice {
		return &discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "px", Labels: map[string]string{endpointSliceServiceLabel: svc, endpointSliceManagedBy: manager}}}
	}
	c, recorder, r := plainReconciler(t, cluster, nil, ns, slice("manual", "demo-lfs-proxy", "attacker"), slice("manual-metrics", "demo-lfs-proxy-metrics", ""), slice("managed", "demo-lfs-proxy", "endpointslice-controller.k8s.io"), slice("broker", "demo-broker", "attacker"))
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	for _, gone := range []string{"manual", "manual-metrics"} {
		assertNotFound(t, c, &discoveryv1.EndpointSlice{}, "px", gone)
	}
	for _, kept := range []string{"managed", "broker"} {
		assertFound(t, c, &discoveryv1.EndpointSlice{}, "px", kept)
	}
	if got := drain(recorder); !strings.Contains(got, "ProxyEndpointSliceDeleted") {
		t.Fatal("a swept slice must emit an Event", got)
	}
	if condition := conditionOf(cluster, proxyNamespaceCondition); condition == nil || condition.Status != metav1.ConditionTrue {
		t.Fatal("after the sweep the namespace is isolated", condition)
	}
	boom := errors.New("boom")
	failing := &interceptor.Funcs{Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
		if _, ok := obj.(*discoveryv1.EndpointSlice); ok {
			return boom
		}
		return cl.Delete(ctx, obj, opts...)
	}}
	broken, ns2 := gateCluster("px")
	c, _, r = plainReconciler(t, broken, failing, ns2, slice("manual", "demo-lfs-proxy", "attacker"))
	if err := r.reconcileLfsProxyResources(ctx, broken, nil); err != nil {
		t.Fatal(err)
	}
	if condition := conditionOf(broken, proxyNamespaceCondition); condition == nil || condition.Status != metav1.ConditionUnknown {
		t.Fatal("a failed sweep must not claim isolation", condition)
	}
	if d, _ := proxyObjects(t, c, "px"); d != 0 {
		t.Fatal("no proxy while the sweep fails")
	}
}

func TestProtectedIPsFollowTheProxyServices(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster, ns := gateCluster("px")
	cluster.Spec.LfsProxy.AllowSharedNamespace = true
	c, _, r := plainReconciler(t, cluster, nil, ns)
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	floorIPs := func() string {
		ips, _, _ := unstructured.NestedStringSlice(liveFloor(t, c, cluster).Object, "spec", "protectedIPs")
		return strings.Join(ips, ",")
	}
	if floorIPs() != "" {
		t.Fatal("services without addresses protect nothing", floorIPs())
	}
	svc := &corev1.Service{}
	assertFound(t, c, svc, "px", "demo-lfs-proxy")
	svc.Spec.ClusterIPs = []string{"10.96.0.9", "10.96.0.9", "None", ""}
	if err := c.Update(ctx, svc); err != nil {
		t.Fatal(err)
	}
	svc.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{IP: "203.0.113.9"}, {Hostname: "lb.example.com"}}
	if err := c.Status().Update(ctx, svc); err != nil {
		t.Fatal(err)
	}
	metrics := &corev1.Service{}
	assertFound(t, c, metrics, "px", "demo-lfs-proxy-metrics")
	metrics.Spec.ClusterIPs = []string{"10.96.0.10"}
	if err := c.Update(ctx, metrics); err != nil {
		t.Fatal(err)
	}
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	if floorIPs() != "10.96.0.10,10.96.0.9,203.0.113.9" {
		t.Fatal("the floor lists the cluster and load balancer addresses of both Services", floorIPs())
	}
	before := liveFloor(t, c, cluster).GetResourceVersion()
	if err := r.syncProxyProtectedIPs(ctx, cluster); err != nil {
		t.Fatal(err)
	}
	if liveFloor(t, c, cluster).GetResourceVersion() != before {
		t.Fatal("an unchanged list must not write")
	}
	if err := r.Client.Delete(ctx, metrics); err != nil {
		t.Fatal(err)
	}
	if err := r.syncProxyProtectedIPs(ctx, cluster); err != nil || floorIPs() != "10.96.0.9,203.0.113.9" {
		t.Fatal("a removed Service drops its addresses", floorIPs(), err)
	}

	noFloor, _ := gateCluster("px")
	_, _, r2 := plainReconciler(t, noFloor, nil)
	if err := r2.syncProxyProtectedIPs(ctx, noFloor); err != nil {
		t.Fatal("no floor, nothing to record", err)
	}

	boom := errors.New("boom")
	for name, funcs := range map[string]*interceptor.Funcs{
		"service get": {Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Service); ok {
				return boom
			}
			return cl.Get(ctx, key, obj, opts...)
		}},
		"floor update": {Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if _, ok := obj.(*unstructured.Unstructured); ok {
				return boom
			}
			return cl.Update(ctx, obj, opts...)
		}},
	} {
		failing, ns3 := gateCluster("px")
		_, _, r3 := plainReconciler(t, failing, nil, ns3)
		failing.Spec.LfsProxy.AllowSharedNamespace = true
		if err := r3.reconcileLfsProxyResources(ctx, failing, []string{"etcd:2379"}); err != nil {
			t.Fatal(err)
		}
		live := &corev1.Service{}
		assertFound(t, r3.Client, live, "px", "demo-lfs-proxy")
		live.Spec.ClusterIPs = []string{"10.1.1.1"}
		if err := r3.Client.Update(ctx, live); err != nil {
			t.Fatal(err)
		}
		_ = funcs
		wrapped := *funcs
		wrapReconciler(t, r3, &wrapped)
		if err := r3.syncProxyProtectedIPs(ctx, failing); !errors.Is(err, boom) {
			t.Fatal(name, err)
		}
	}
}

func wrapReconciler(t *testing.T, r *ClusterReconciler, funcs *interceptor.Funcs) {
	t.Helper()
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), *funcs)
}
