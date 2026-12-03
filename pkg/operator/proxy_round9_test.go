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
	"time"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func externalService(namespace, name string, ips ...string) *corev1.Service {
	return &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}, Spec: corev1.ServiceSpec{ExternalIPs: ips}}
}

func labelledNamespace(name string) *corev1.Namespace {
	return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{allowExternalIPsLabel: "true"}}}
}

func TestExternalIPRisksTable(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("boom")
	build := func(funcs interceptor.Funcs, objs ...client.Object) client.Client {
		return fake.NewClientBuilder().WithScheme(guardScheme(t)).WithObjects(objs...).WithInterceptorFuncs(funcs).Build()
	}
	plain := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "a", Name: "plain"}}
	for name, tc := range map[string]struct {
		objs      []client.Object
		protected []string
		want      int
		contains  string
	}{
		"no external IPs":                  {objs: []client.Object{plain}},
		"unlabelled namespace":             {objs: []client.Object{externalService("a", "x", "1.1.1.1")}, want: 1, contains: "without the label"},
		"namespace object missing":         {objs: []client.Object{externalService("ghost", "x", "1.1.1.1")}, want: 1},
		"labelled namespace":               {objs: []client.Object{labelledNamespace("a"), externalService("a", "x", "1.1.1.1")}},
		"labelled but a protected IP":      {objs: []client.Object{labelledNamespace("a"), externalService("a", "x", "10.96.0.7")}, protected: []string{"10.96.0.7"}, want: 1, contains: "address of a proxy Service"},
		"labelled false":                   {objs: []client.Object{&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "a", Labels: map[string]string{allowExternalIPsLabel: "false"}}}, externalService("a", "x", "1.1.1.1")}, want: 1},
		"two services share one namespace": {objs: []client.Object{externalService("a", "x", "1.1.1.1"), externalService("a", "y", "1.1.1.2")}, want: 2},
	} {
		risks, err := ExternalIPRisks(ctx, build(interceptor.Funcs{}, tc.objs...), tc.protected)
		if err != nil || len(risks) != tc.want || (tc.contains != "" && !strings.Contains(risks[0], tc.contains)) {
			t.Fatal(name, risks, err)
		}
	}
	listFails := interceptor.Funcs{List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error { return boom }}
	if _, err := ExternalIPRisks(ctx, build(listFails), nil); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	getFails := interceptor.Funcs{Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
		return boom
	}}
	if _, err := ExternalIPRisks(ctx, build(getFails, externalService("a", "x", "1.1.1.1")), nil); !errors.Is(err, boom) {
		t.Fatal(err)
	}
}

func TestCollectProxyAddressesStates(t *testing.T) {
	ctx := context.Background()
	service := func(name string, kind corev1.ServiceType, ips []string, ingress ...corev1.LoadBalancerIngress) *corev1.Service {
		return &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Namespace: "proxy", Name: name},
			Spec:       corev1.ServiceSpec{Type: kind, ClusterIPs: ips},
			Status:     corev1.ServiceStatus{LoadBalancer: corev1.LoadBalancerStatus{Ingress: ingress}},
		}
	}
	scheme := guardScheme(t)
	read := func(objs ...client.Object) proxyAddresses {
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
		found, err := collectProxyAddresses(ctx, c, "proxy", []string{"a", "b"})
		if err != nil {
			t.Fatal(err)
		}
		return found
	}
	if found := read(); !found.Missing || len(found.IPs) != 0 {
		t.Fatal("no Service yet", found)
	}
	if found := read(service("a", corev1.ServiceTypeClusterIP, nil), service("b", corev1.ServiceTypeClusterIP, []string{"10.0.0.2"})); !found.Waiting || found.Missing {
		t.Fatal("a Service without a ClusterIP is waiting", found)
	}
	if found := read(service("a", corev1.ServiceTypeLoadBalancer, []string{"10.0.0.1"}), service("b", corev1.ServiceTypeClusterIP, []string{"10.0.0.2"})); !found.Waiting {
		t.Fatal("a load balancer without an ingress is waiting", found)
	}
	if found := read(service("a", corev1.ServiceTypeLoadBalancer, []string{"10.0.0.1"}, corev1.LoadBalancerIngress{Hostname: "lb.example.com"}), service("b", corev1.ServiceTypeClusterIP, []string{"10.0.0.2", "None"})); found.Waiting || found.Missing || strings.Join(found.IPs, ",") != "10.0.0.1,10.0.0.2" {
		t.Fatal("a hostname ingress is an address", found)
	}
	if found := read(service("a", corev1.ServiceTypeLoadBalancer, []string{"10.0.0.1", "10.0.0.1"}, corev1.LoadBalancerIngress{IP: "203.0.113.5"}), service("b", corev1.ServiceTypeClusterIP, []string{"10.0.0.2"})); found.Waiting || strings.Join(found.IPs, ",") != "10.0.0.1,10.0.0.2,203.0.113.5" {
		t.Fatal(found)
	}
	boom := errors.New("boom")
	failing := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
		return boom
	}}).Build()
	if _, err := collectProxyAddresses(ctx, failing, "proxy", []string{"a"}); !errors.Is(err, boom) {
		t.Fatal(err)
	}
}

func TestWaitForProxyAddressesIsBounded(t *testing.T) {
	ctx := context.Background()
	scheme := guardScheme(t)
	balancer := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "proxy", Name: "a"}, Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeLoadBalancer, ClusterIPs: []string{"10.0.0.1"}}}
	idle := fake.NewClientBuilder().WithScheme(scheme).WithObjects(balancer).Build()
	if found, err := waitForProxyAddresses(ctx, idle, "proxy", []string{"a"}, 0); err != nil || !found.Waiting {
		t.Fatal("no limit reads once", found, err)
	}
	if found, err := waitForProxyAddresses(ctx, idle, "proxy", []string{"a"}, 700*time.Millisecond); err != nil || !found.Waiting {
		t.Fatal("the wait ends at the limit without an error", found, err)
	}
	reads := 0
	arrives := fake.NewClientBuilder().WithScheme(scheme).WithObjects(balancer).WithInterceptorFuncs(interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if err := c.Get(ctx, key, obj, opts...); err != nil {
			return err
		}
		if svc, ok := obj.(*corev1.Service); ok {
			reads++
			if reads > 1 {
				svc.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{IP: "203.0.113.5"}}
			}
		}
		return nil
	}}).Build()
	found, err := waitForProxyAddresses(ctx, arrives, "proxy", []string{"a"}, 10*time.Second)
	if err != nil || found.Waiting || strings.Join(found.IPs, ",") != "10.0.0.1,203.0.113.5" {
		t.Fatal("the wait ends when the address arrives", found, err)
	}
	if found, err := waitForProxyAddresses(ctx, fake.NewClientBuilder().WithScheme(scheme).Build(), "proxy", []string{"a"}, 5*time.Second); err != nil || !found.Missing {
		t.Fatal("a Service that does not exist is not waited for", found, err)
	}
	boom := errors.New("boom")
	failing := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
		return boom
	}}).Build()
	if _, err := waitForProxyAddresses(ctx, failing, "proxy", []string{"a"}, 5*time.Second); !errors.Is(err, boom) {
		t.Fatal(err)
	}
}

func TestLiveClusterNamespaces(t *testing.T) {
	ctx := context.Background()
	scheme := guardScheme(t)
	one := &kafscalev1.KafscaleCluster{ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: "brokers"}}
	two := &kafscalev1.KafscaleCluster{ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "brokers"}}
	three := &kafscalev1.KafscaleCluster{ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: "other"}}
	got, err := liveClusterNamespaces(ctx, fake.NewClientBuilder().WithScheme(scheme).WithObjects(one, two, three).Build())
	if err != nil || strings.Join(got, ",") != "brokers,other" {
		t.Fatal(got, err)
	}
	noKind := interceptor.Funcs{List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
		return &meta.NoKindMatchError{GroupKind: schema.GroupKind{Group: "kafscale.io", Kind: "KafscaleCluster"}}
	}}
	if got, err := liveClusterNamespaces(ctx, fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(noKind).Build()); err != nil || got != nil {
		t.Fatal("a cluster without the CRD has no broker namespaces", got, err)
	}
	boom := errors.New("boom")
	failing := interceptor.Funcs{List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error { return boom }}
	if _, err := liveClusterNamespaces(ctx, fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(failing).Build()); !errors.Is(err, boom) {
		t.Fatal(err)
	}
}

func TestFreshInstallJobThenAnEarlyClaim(t *testing.T) {
	ctx := context.Background()
	opts := baseJob()
	opts.WaitForAddresses = time.Second
	c := floorJobClient(t, interceptor.Funcs{})
	if err := RunProxyTLSFloorJob(ctx, c, opts); err != nil {
		t.Fatal("the pre-install run has no Service and nothing to wait for", err)
	}
	if ips, _, _ := unstructured.NestedStringSlice(jobFloor(t, c, opts.FloorName).Object, "spec", "protectedIPs"); len(ips) != 0 {
		t.Fatal("a fresh install protects no address yet", ips)
	}
	claim := externalService("tenant", "claim", "10.96.0.7")
	if err := c.Create(ctx, claim); err != nil {
		t.Fatal(err)
	}
	service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "proxy", Name: "rel-proxy"}, Spec: corev1.ServiceSpec{ClusterIPs: []string{"10.96.0.7"}}}
	if err := c.Create(ctx, service); err != nil {
		t.Fatal(err)
	}
	err := RunProxyTLSFloorJob(ctx, c, opts)
	if err == nil || !strings.Contains(err.Error(), "tenant/claim") {
		t.Fatal("the post-install run must report a Service that claimed the address early", err)
	}
	if ips, _, _ := unstructured.NestedStringSlice(jobFloor(t, c, opts.FloorName).Object, "spec", "protectedIPs"); strings.Join(ips, ",") != "10.96.0.7" {
		t.Fatal("the post-install run records the ClusterIP", ips)
	}
	if err := c.Delete(ctx, claim); err != nil {
		t.Fatal(err)
	}
	if err := RunProxyTLSFloorJob(ctx, c, opts); err != nil {
		t.Fatal(err)
	}
}

func TestJobReportsExistingExternalIPServices(t *testing.T) {
	ctx := context.Background()
	opts := baseJob()
	c := floorJobClient(t, interceptor.Funcs{}, externalService("tenant", "old", "198.51.100.9"))
	err := RunProxyTLSFloorJob(ctx, c, opts)
	if err == nil || !strings.Contains(err.Error(), "tenant/old") || !strings.Contains(err.Error(), allowExternalIPsLabel) {
		t.Fatal("a Service that existed before the floor fails the Job", err)
	}
	labelled := floorJobClient(t, interceptor.Funcs{}, labelledNamespace("tenant"), externalService("tenant", "old", "198.51.100.9"))
	if err := RunProxyTLSFloorJob(ctx, labelled, opts); err != nil {
		t.Fatal("an administrator can label the namespace", err)
	}
	guardOnly := FloorJobOptions{OperatorNamespace: "kafscale"}
	if err := RunProxyTLSFloorJob(ctx, c, guardOnly); err == nil {
		t.Fatal("the operator guard sweeps too")
	}
	if err := RunProxyTLSFloorJob(ctx, c, FloorJobOptions{}); err != nil {
		t.Fatal("the CRD only run checks nothing else", err)
	}
	boom := errors.New("boom")
	listFails := interceptor.Funcs{List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, o ...client.ListOption) error {
		if _, ok := list.(*corev1.ServiceList); ok {
			return boom
		}
		return cl.List(ctx, list, o...)
	}}
	if err := RunProxyTLSFloorJob(ctx, floorJobClient(t, listFails), opts); !errors.Is(err, boom) {
		t.Fatal(err)
	}
}

func TestJobWritesNoSecretNamesWhenTheProxyNamespaceHoldsACluster(t *testing.T) {
	ctx := context.Background()
	opts := baseJob()
	cluster := &kafscalev1.KafscaleCluster{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "proxy"}}
	c := floorJobClient(t, interceptor.Funcs{}, cluster)
	err := RunProxyTLSFloorJob(ctx, c, opts)
	if err == nil || !strings.Contains(err.Error(), "broker namespace") {
		t.Fatal("the Job reports the broker namespace risk", err)
	}
	opts.AllowSharedNamespace = true
	if err := RunProxyTLSFloorJob(ctx, c, opts); err != nil {
		t.Fatal(err)
	}
	if secrets, _, _ := unstructured.NestedStringSlice(jobFloor(t, c, opts.FloorName).Object, "spec", "secrets"); len(secrets) != 0 {
		t.Fatal("broker Pods mount shared Secrets, so the floor must not name any", secrets)
	}
	elsewhere := floorJobClient(t, interceptor.Funcs{}, &kafscalev1.KafscaleCluster{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "brokers"}})
	if err := RunProxyTLSFloorJob(ctx, elsewhere, baseJob()); err != nil {
		t.Fatal(err)
	}
	if secrets, _, _ := unstructured.NestedStringSlice(jobFloor(t, elsewhere, baseJob().FloorName).Object, "spec", "secrets"); strings.Join(secrets, ",") != "tls" {
		t.Fatal("a dedicated namespace keeps the Secret names", secrets)
	}
	boom := errors.New("boom")
	listFails := interceptor.Funcs{List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, o ...client.ListOption) error {
		if _, ok := list.(*kafscalev1.KafscaleClusterList); ok {
			return boom
		}
		return cl.List(ctx, list, o...)
	}}
	if err := RunProxyTLSFloorJob(ctx, floorJobClient(t, listFails), baseJob()); !errors.Is(err, boom) {
		t.Fatal(err)
	}
}

func TestOperatorRequeuesUntilTheProxyAddressesAreRecorded(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster, ns := gateCluster("px")
	c, _, r := plainReconciler(t, cluster, nil, ns)
	live := cluster.DeepCopy()
	if err := r.reconcileLfsProxyResources(ctx, live, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	key := client.ObjectKeyFromObject(cluster)
	if got := r.requeueDelay(key, time.Hour); got != time.Hour {
		if got != proxyAddressRequeue {
			t.Fatal(got)
		}
	}
	svc := &corev1.Service{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: "px", Name: lfsProxyName(cluster)}, svc); err != nil {
		t.Fatal(err)
	}
	svc.Spec.Type = corev1.ServiceTypeLoadBalancer
	svc.Spec.ClusterIPs = []string{"10.0.0.9"}
	if err := c.Update(ctx, svc); err != nil {
		t.Fatal(err)
	}
	metrics := &corev1.Service{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: "px", Name: lfsProxyMetricsName(cluster)}, metrics); err == nil {
		metrics.Spec.ClusterIPs = []string{"10.0.0.10"}
		if err := c.Update(ctx, metrics); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.syncProxyProtectedIPs(ctx, live); err != nil {
		t.Fatal(err)
	}
	if got := r.requeueDelay(key, time.Hour); got != proxyAddressRequeue {
		t.Fatal("a load balancer without its address requeues soon", got)
	}
	if got := r.requeueDelay(key, time.Second); got != time.Second {
		t.Fatal("a shorter delay is kept", got)
	}
	svc.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{IP: "203.0.113.5"}}
	if err := c.Status().Update(ctx, svc); err != nil {
		t.Fatal(err)
	}
	if err := r.syncProxyProtectedIPs(ctx, live); err != nil {
		t.Fatal(err)
	}
	if got := r.requeueDelay(key, time.Hour); got != time.Hour {
		t.Fatal("the requeue stops once the address is recorded", got)
	}
	floor, err := r.loadProxyTLSFloor(ctx, live)
	if err != nil || floor == nil {
		t.Fatal(floor, err)
	}
	if ips, _, _ := unstructured.NestedStringSlice(floor.Object, "spec", "protectedIPs"); !contains(ips, "203.0.113.5") || !contains(ips, "10.0.0.9") {
		t.Fatal("the floor records the load balancer address", ips)
	}
}

func TestParseWaitAddressesFlag(t *testing.T) {
	opts, err := ParseFloorJobArgs([]string{"--wait-addresses=90s"})
	if err != nil || opts.WaitForAddresses != 90*time.Second {
		t.Fatal(opts.WaitForAddresses, err)
	}
}

func TestIsolationConditionSurfacesAServiceListError(t *testing.T) {
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster, ns := gateCluster("px")
	boom := errors.New("boom")
	_, _, r := plainReconciler(t, cluster, &interceptor.Funcs{List: failList(boom, "ServiceList")}, ns)
	condition, set, ok := r.isolationCondition(context.Background(), cluster.DeepCopy())
	if !set || ok || condition.Status != metav1.ConditionUnknown || condition.Reason != proxyCheckFailedReason {
		t.Fatal(condition, set, ok)
	}
}

func TestJobWarnsButSucceedsWhenALoadBalancerStaysPending(t *testing.T) {
	opts := baseJob()
	opts.WaitForAddresses = 600 * time.Millisecond
	pending := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "proxy", Name: "rel-proxy"}, Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeLoadBalancer, ClusterIPs: []string{"10.96.0.7"}}}
	c := floorJobClient(t, interceptor.Funcs{}, pending)
	if err := RunProxyTLSFloorJob(context.Background(), c, opts); err != nil {
		t.Fatal(err)
	}
	if ips, _, _ := unstructured.NestedStringSlice(jobFloor(t, c, opts.FloorName).Object, "spec", "protectedIPs"); strings.Join(ips, ",") != "10.96.0.7" {
		t.Fatal("the known address is recorded, the label rule covers the rest", ips)
	}
}

func TestClusterReconcilerStaysComparable(t *testing.T) {
	a, b := &ClusterReconciler{}, &ClusterReconciler{}
	if *a != *b {
		t.Fatal("zero reconcilers differ")
	}
	key := client.ObjectKey{Namespace: "ns", Name: "c"}
	markAddressPending(a, key)
	if !addressIsPending(a, key) || addressIsPending(b, key) {
		t.Fatal("pending state must be per reconciler")
	}
	clearAddressPending(a, key)
	if addressIsPending(a, key) {
		t.Fatal("pending state not cleared")
	}
}

func TestIsolationConditionSurfacesASecondFloorListError(t *testing.T) {
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster, ns := gateCluster("px")
	boom := errors.New("floor list boom")
	calls := 0
	list := failList(boom, "UnstructuredList")
	funcs := &interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
		if strings.Contains(typeName(l), "UnstructuredList") {
			calls++
			if calls == 1 {
				return c.List(ctx, l, opts...)
			}
		}
		return list(ctx, c, l, opts...)
	}}
	_, _, r := plainReconciler(t, cluster, funcs, ns)
	condition, set, ok := r.isolationCondition(context.Background(), cluster.DeepCopy())
	if !set || ok || condition.Status != metav1.ConditionUnknown || condition.Reason != proxyCheckFailedReason || condition.Message != boom.Error() || calls < 2 {
		t.Fatal(condition, set, ok, calls)
	}
}

func TestNotReadyRequeueDelay(t *testing.T) {
	for _, tc := range []struct{ in, want time.Duration }{
		{0, proxyNotReadyRequeue},
		{-time.Second, proxyNotReadyRequeue},
		{time.Minute, time.Minute},
		{time.Hour, time.Hour},
		{proxyAddressRequeue, proxyAddressRequeue},
		{proxyNotReadyRequeue, proxyNotReadyRequeue},
	} {
		if got := notReadyRequeueDelay(tc.in); got != tc.want {
			t.Fatal(tc.in, got, tc.want)
		}
	}
}
