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

package console

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func guardReplicaFixture(t *testing.T, servers ...*httptest.Server) *kubeGuardClientLister {
	t.Helper()
	controlled := true
	cluster := guardFixture(healthyConditions(), "pq-strict", true, "px")
	cluster.UID = types.UID("cluster")
	labels := map[string]string{"app": "kafscale-lfs-proxy", "cluster": "demo"}
	deployment := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "demo-lfs-proxy", Namespace: "px", UID: types.UID("deployment"), Labels: map[string]string{"kafscale.io/cluster": "demo", "kafscale.io/cluster-namespace": "tenant"}}, Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}}}}
	objects := []runtime.Object{deployment}
	for i, server := range servers {
		host, portText, err := net.SplitHostPort(strings.TrimPrefix(server.URL, "http://"))
		if err != nil {
			t.Fatal(err)
		}
		port, _ := strconv.Atoi(portText)
		name := fmt.Sprintf("proxy-%d", i)
		rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "demo-lfs-proxy-" + name, Namespace: "px", UID: types.UID(name), Labels: labels, OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: deployment.Name, UID: deployment.UID, Controller: &controlled}}}, Spec: appsv1.ReplicaSetSpec{Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: corev1.PodSpec{ServiceAccountName: "proxy-guard", Containers: []corev1.Container{{Name: "proxy", Image: "trusted", Ports: []corev1.ContainerPort{{Name: "health", ContainerPort: int32(port)}}}}}}}}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "px", Labels: labels, OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: &controlled}}}, Spec: *rs.Spec.Template.Spec.DeepCopy(), Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: host}}
		objects = append(objects, rs, pod)
		if i == 0 {
			unowned := pod.DeepCopy()
			unowned.Name = "unowned"
			unowned.OwnerReferences = nil
			unrelated := pod.DeepCopy()
			unrelated.Name = "unrelated"
			unrelated.Namespace = "unrelated"
			tampered := pod.DeepCopy()
			tampered.Name = "tampered"
			tampered.OwnerReferences[0].UID = types.UID("unrelated")
			tampered.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "MALICIOUS", Value: "true"}}
			objects = append(objects, unowned, unrelated, tampered)
		}
	}
	client := fake.NewClientset(objects...)
	client.PrependReactor("list", "pods", func(action clienttesting.Action) (bool, runtime.Object, error) {
		if action.GetNamespace() != "px" {
			t.Errorf("unscoped Pod discovery: %s", action.GetNamespace())
		}
		return false, nil, nil
	})
	return &kubeGuardClientLister{client: client, isolation: ctrlfake.NewClientBuilder().WithScheme(scheme.Scheme).Build(), httpClient: &http.Client{Timeout: guardReplicaTimeout}, options: GuardClientOptions{Clusters: fakeLister{clusters: []kafscalev1.KafscaleCluster{*cluster}}}, readToken: func() ([]byte, error) { return []byte("guard-audience-token"), nil }}
}

func TestKubeGuardClientsMergeReplicasAndReportFailures(t *testing.T) {
	calls := atomic.Int32{}
	live := newIPv4Server(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/tls/clients" || r.Header.Get("Authorization") != "Bearer guard-audience-token" {
			t.Error("incorrect guard request")
		}
		_ = json.NewEncoder(w).Encode(authn.TLSClientSnapshot{Rejecting: true, Profile: "pq-strict", Clients: []authn.WeakTLSClient{{IP: "192.0.2.1", Reason: "not_strict_ready", Count: 3, LastSeen: time.Now()}}})
	}))
	defer live.Close()
	failed := newIPv4Server(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "forbidden", http.StatusForbidden) }))
	defer failed.Close()
	lister := guardReplicaFixture(t, live, live, failed)
	got, err := lister.ListClients(context.Background())
	if err != nil || !got.Available || len(got.Clients) != 2 || len(got.Proxies) != 3 || len(got.UnavailableProxies) != 1 {
		t.Fatal(got, err)
	}
	if calls.Load() != 2 || got.Clients[0].Proxy == got.Clients[1].Proxy || got.UnavailableProxies[0] != "px/proxy-2" {
		t.Fatal(got, calls.Load())
	}
	if _, err := lister.ListClients(context.Background()); err != nil || calls.Load() != 2 {
		t.Fatal("cache was not used", err, calls.Load())
	}
}

func TestSlowGuardReplicaDoesNotHideHealthyReplicas(t *testing.T) {
	slow := newIPv4Server(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer slow.Close()
	live := newIPv4Server(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(authn.TLSClientSnapshot{Clients: []authn.WeakTLSClient{{IP: "192.0.2.2"}}})
	}))
	defer live.Close()
	lister := guardReplicaFixture(t, slow, live, live)
	start := time.Now()
	got, err := lister.ListClients(context.Background())
	if err != nil || len(got.Clients) != 2 || len(got.UnavailableProxies) != 1 || time.Since(start) > guardReplicaTimeout+time.Second {
		t.Fatal(got, err, time.Since(start))
	}
}

func TestGuardRuntimeUsesReplicasInsteadOfDesiredSpec(t *testing.T) {
	cluster := guardFixture(healthyConditions(), "pq-strict", true, "px")
	for _, tc := range []struct {
		name      string
		proxies   []GuardProxy
		state     string
		rejecting *bool
	}{
		{"strict spec but logging process", []GuardProxy{{Cluster: "tenant/demo", Available: true, Rejecting: false}}, guardStateNoPolicy, ptr.To(false)},
		{"strict process", []GuardProxy{{Cluster: "tenant/demo", Available: true, Rejecting: true}}, guardStateProtected, ptr.To(true)},
		{"mixed rollout", []GuardProxy{{Cluster: "tenant/demo", Available: true, Rejecting: true}, {Cluster: "tenant/demo", Available: true}}, guardStateDegraded, nil},
		{"unavailable replica", []GuardProxy{{Cluster: "tenant/demo", Available: false}}, guardStateDegraded, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := guardOverview(true, []kafscalev1.KafscaleCluster{*cluster}, GuardClients{Available: true, Proxies: tc.proxies})
			policy := got.Clusters[0].Policy
			if got.State != tc.state || !reflect.DeepEqual(policy.Rejecting, tc.rejecting) {
				t.Fatal(got, policy)
			}
		})
	}
}

func TestGuardClientsRequireLoginAndReadOnly(t *testing.T) {
	for _, tc := range []struct {
		method         string
		login, enabled bool
		code           int
	}{
		{"GET", false, true, 401}, {"GET", false, false, 503}, {"POST", true, true, 405}, {"GET", true, true, 200},
	} {
		opts := ServerOptions{}
		if tc.enabled {
			opts.Auth = AuthConfig{Username: "demo", Password: "secret"}
		}
		mux, err := NewMux(opts)
		if err != nil {
			t.Fatal(err)
		}
		srv := newIPv4Server(t, mux)
		req, _ := http.NewRequest(tc.method, srv.URL+"/ui/api/guard/clients", nil)
		if tc.login {
			req.AddCookie(loginForTest(t, srv.Client(), srv.URL, "demo", "secret"))
		}
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		srv.Close()
		if resp.StatusCode != tc.code {
			t.Fatalf("%+v: %d", tc, resp.StatusCode)
		}
	}
}

func TestGuardLoggingModesAndNoPolicySummary(t *testing.T) {
	for _, profile := range []string{"", "hybrid-cnsa", "pq-strict"} {
		cluster := guardFixture(healthyConditions(), profile, true, "tenant-proxy")
		got := guardClusterFor(true, cluster)
		if got.Policy.Rejecting != nil {
			t.Fatal(got)
		}
		if profile == "" {
			for _, check := range got.Checks {
				if check.Type == guardPolicyCondition && check.Summary != "No proxy TLS policy is set." {
					t.Fatal(check)
				}
			}
		}
	}
}

func TestGuardClientDiscoveryPaginatesPastSpoofedPods(t *testing.T) {
	live := newIPv4Server(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(authn.TLSClientSnapshot{Clients: []authn.WeakTLSClient{{IP: "192.0.2.1", Reason: "not_strict_ready"}}})
	}))
	defer live.Close()
	lister := guardReplicaFixture(t, live)
	pod, err := lister.client.CoreV1().Pods("px").Get(context.Background(), "proxy-0", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pages := 0
	lister.client.(*fake.Clientset).PrependReactor("list", "pods", func(action clienttesting.Action) (bool, runtime.Object, error) {
		pages++
		options := action.(clienttesting.ListActionImpl).GetListOptions()
		if options.Continue == "next" {
			return true, &corev1.PodList{Items: []corev1.Pod{*pod}}, nil
		}
		list := &corev1.PodList{ListMeta: metav1.ListMeta{Continue: "next"}}
		for i := 0; i < 100; i++ {
			list.Items = append(list.Items, corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("spoof-%d", i), Namespace: "px", Labels: pod.Labels}})
		}
		return true, list, nil
	})
	got, err := lister.ListClients(context.Background())
	if err != nil || pages != 2 || len(got.Clients) != 1 || len(got.UnavailableProxies) != 0 {
		t.Fatal(got, err, pages)
	}
}

func TestGuardEmptySpecDoesNotHideAnAppliedFloorPolicy(t *testing.T) {
	cluster := guardFixture(healthyConditions(), "", true, "px")
	for i := range cluster.Status.Conditions {
		if cluster.Status.Conditions[i].Type == guardPolicyCondition {
			cluster.Status.Conditions[i].Message = `proxy TLS policy is profile "pq-strict" require_pq=true`
		}
	}
	got := guardOverview(true, []kafscalev1.KafscaleCluster{*cluster}, GuardClients{Available: true, Proxies: []GuardProxy{{Cluster: "tenant/demo", Available: true, Rejecting: true}}})
	if got.State != guardStateProtected {
		t.Fatal(got)
	}
	for _, check := range got.Clusters[0].Checks {
		if check.Type == guardPolicyCondition && check.Summary == "No proxy TLS policy is set." {
			t.Fatal(check)
		}
	}
}

func TestSharedNamespaceForgedOwnershipReceivesNoToken(t *testing.T) {
	calls := atomic.Int32{}
	server := newIPv4Server(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	defer server.Close()
	for _, mode := range []string{"cluster namespace", "accepted shared namespace", "unsafe live permissions", "unreadable live permissions", "standalone"} {
		t.Run(mode, func(t *testing.T) {
			lister := guardReplicaFixture(t, server)
			cluster := lister.options.Clusters.(fakeLister).clusters[0]
			switch mode {
			case "cluster namespace":
				cluster.Namespace = "px"
				dep, err := lister.client.AppsV1().Deployments("px").Get(context.Background(), "demo-lfs-proxy", metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				dep.OwnerReferences = []metav1.OwnerReference{{APIVersion: "kafscale.io/v1", Kind: "KafscaleCluster", Name: cluster.Name, UID: cluster.UID, Controller: ptr.To(true)}}
				if _, err := lister.client.AppsV1().Deployments("px").Update(context.Background(), dep, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			case "accepted shared namespace":
				cluster.Spec.LfsProxy.AllowSharedNamespace = true
			case "unsafe live permissions":
				reader := lister.isolation.(ctrlclient.Client)
				for _, obj := range []ctrlclient.Object{
					&rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "tenant-writer", Namespace: "px"}, Rules: []rbacv1.PolicyRule{{APIGroups: []string{"apps"}, Resources: []string{"deployments"}, Verbs: []string{"create"}}}},
					&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "tenant-writer", Namespace: "px"}, RoleRef: rbacv1.RoleRef{Kind: "Role", Name: "tenant-writer"}, Subjects: []rbacv1.Subject{{Kind: "User", Name: "tenant"}}},
				} {
					if err := reader.Create(context.Background(), obj); err != nil {
						t.Fatal(err)
					}
				}
			case "unreadable live permissions":
				lister.isolation = nil
			case "standalone":
				lister.options = GuardClientOptions{StandaloneNamespace: "px", StandaloneDeployment: "demo-lfs-proxy", StandaloneInstance: "demo"}
			}
			if mode != "standalone" {
				lister.options.Clusters = fakeLister{clusters: []kafscalev1.KafscaleCluster{cluster}}
			}
			result, err := lister.ListClients(context.Background())
			if err != nil || len(result.UnavailableProxies) != 1 || calls.Load() != 0 {
				t.Fatal(result, err, calls.Load())
			}
		})
	}
}

type blockingGuardClusters struct {
	calls   atomic.Int32
	started chan struct{}
	release chan struct{}
}

func (b *blockingGuardClusters) ListClusters(context.Context) ([]kafscalev1.KafscaleCluster, error) {
	if b.calls.Add(1) == 1 {
		close(b.started)
	}
	<-b.release
	return nil, fmt.Errorf("discovery forbidden")
}

func TestGuardCollectionSharesAndCachesFailure(t *testing.T) {
	source := &blockingGuardClusters{started: make(chan struct{}), release: make(chan struct{})}
	lister := guardReplicaFixture(t)
	lister.options.Clusters = source
	ctx, cancel := context.WithCancel(context.Background())
	first := make(chan error, 1)
	go func() { _, err := lister.ListClients(ctx); first <- err }()
	<-source.started
	cancel()
	if err := <-first; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	results := make(chan error, 8)
	for i := 0; i < cap(results); i++ {
		go func() { _, err := lister.ListClients(context.Background()); results <- err }()
	}
	close(source.release)
	for i := 0; i < cap(results); i++ {
		if err := <-results; err == nil || err.Error() != "discovery forbidden" {
			t.Fatal(err)
		}
	}
	if _, err := lister.ListClients(context.Background()); err == nil || source.calls.Load() != 1 {
		t.Fatal("failure was not shared and cached", source.calls.Load(), err)
	}
}

func guardStandaloneFixture(t *testing.T, server *httptest.Server) *kubeGuardClientLister {
	t.Helper()
	lister := guardReplicaFixture(t, server)
	ctx := context.Background()
	labels := map[string]string{"app.kubernetes.io/component": "proxy", "app.kubernetes.io/instance": "guard"}
	deployment, err := lister.client.AppsV1().Deployments("px").Get(ctx, "demo-lfs-proxy", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	deployment.Spec.Template.Labels = labels
	if _, err := lister.client.AppsV1().Deployments("px").Update(ctx, deployment, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	sets, err := lister.client.AppsV1().ReplicaSets("px").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, rs := range sets.Items {
		rs.Labels, rs.Spec.Template.Labels = labels, labels
		if _, err := lister.client.AppsV1().ReplicaSets("px").Update(ctx, &rs, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	pods, err := lister.client.CoreV1().Pods("px").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, pod := range pods.Items {
		pod.Labels = labels
		if _, err := lister.client.CoreV1().Pods("px").Update(ctx, &pod, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	lister.options = GuardClientOptions{StandaloneNamespace: "px", StandaloneClusterNamespace: "release", StandaloneDeployment: "demo-lfs-proxy", StandaloneInstance: "guard"}
	return lister
}

func TestGuardCollectionRechecksLiveRBACWithoutOperatorReconcile(t *testing.T) {
	for _, standalone := range []bool{false, true} {
		for _, clusterWide := range []bool{false, true} {
			t.Run(fmt.Sprintf("standalone=%v/cluster-binding=%v", standalone, clusterWide), func(t *testing.T) {
				calls := atomic.Int32{}
				server := newIPv4Server(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					calls.Add(1)
					_ = json.NewEncoder(w).Encode(authn.TLSClientSnapshot{Clients: []authn.WeakTLSClient{}})
				}))
				defer server.Close()
				lister := guardReplicaFixture(t, server)
				if standalone {
					lister = guardStandaloneFixture(t, server)
				} else {
					cluster := lister.options.Clusters.(fakeLister).clusters[0]
					cluster.Status.Conditions = nil
					lister.options.Clusters = fakeLister{clusters: []kafscalev1.KafscaleCluster{cluster}}
				}
				ctx := context.Background()
				before, err := lister.ListClients(ctx)
				if err != nil || len(before.UnavailableProxies) != 0 || calls.Load() != 1 {
					t.Fatal(before, err, calls.Load())
				}
				reader := lister.isolation.(ctrlclient.Client)
				rules := []rbacv1.PolicyRule{{APIGroups: []string{"apps"}, Resources: []string{"deployments"}, Verbs: []string{"create"}}}
				var role, binding ctrlclient.Object
				if clusterWide {
					role = &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "new-tenant-role"}, Rules: rules}
					binding = &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "new-tenant-grant"}, RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: "new-tenant-role"}, Subjects: []rbacv1.Subject{{Kind: "User", Name: "tenant"}}}
				} else {
					role = &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "new-tenant-role", Namespace: "px"}, Rules: rules}
					binding = &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "new-tenant-grant", Namespace: "px"}, RoleRef: rbacv1.RoleRef{Kind: "Role", Name: "new-tenant-role"}, Subjects: []rbacv1.Subject{{Kind: "User", Name: "tenant"}}}
				}
				for _, obj := range []ctrlclient.Object{role, binding} {
					if err := reader.Create(ctx, obj); err != nil {
						t.Fatal(err)
					}
				}
				lister.at = time.Time{}
				blocked, err := lister.ListClients(ctx)
				if err != nil || len(blocked.Proxies) != 1 || !blocked.Proxies[0].NamespaceUnverified || calls.Load() != 1 {
					t.Fatal("stale operator/chart state allowed token disclosure", blocked, err, calls.Load())
				}
				if err := reader.Delete(ctx, binding); err != nil {
					t.Fatal(err)
				}
				lister.at = time.Time{}
				restored, err := lister.ListClients(ctx)
				if err != nil || len(restored.UnavailableProxies) != 0 || calls.Load() != 2 {
					t.Fatal(restored, err, calls.Load())
				}
			})
		}
	}
}

func TestGuardCollectionFailsClosedWhenLiveRBACCannotBeRead(t *testing.T) {
	for _, operation := range []string{"list", "get"} {
		t.Run(operation, func(t *testing.T) {
			calls := atomic.Int32{}
			server := newIPv4Server(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
			defer server.Close()
			lister := guardReplicaFixture(t, server)
			lister.isolation = ctrlfake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "reader", Namespace: "px"}, RoleRef: rbacv1.RoleRef{Kind: "Role", Name: "reader"}, Subjects: []rbacv1.Subject{{Kind: "User", Name: "reader"}}}).WithInterceptorFuncs(interceptor.Funcs{
				List: func(ctx context.Context, c ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
					if operation == "list" {
						return errors.New("RBAC list forbidden")
					}
					return c.List(ctx, list, opts...)
				},
				Get: func(ctx context.Context, c ctrlclient.WithWatch, key ctrlclient.ObjectKey, obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
					return errors.New("RBAC get forbidden")
				},
			}).Build()
			result, err := lister.ListClients(context.Background())
			if err != nil || len(result.Proxies) != 1 || !result.Proxies[0].NamespaceUnverified || calls.Load() != 0 {
				t.Fatal(result, err, calls.Load())
			}
		})
	}
}

func TestGuardLiveIsolationUsesConfiguredTrust(t *testing.T) {
	calls := atomic.Int32{}
	server := newIPv4Server(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_ = json.NewEncoder(w).Encode(authn.TLSClientSnapshot{Clients: []authn.WeakTLSClient{}})
	}))
	defer server.Close()
	lister := guardReplicaFixture(t, server)
	lister.options.OperatorUser = "system:serviceaccount:release:operator"
	lister.options.TrustedSubjects = []string{"release-maintainer"}
	lister.isolation = ctrlfake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "workload-manager"}, Rules: []rbacv1.PolicyRule{{APIGroups: []string{"apps"}, Resources: []string{"deployments"}, Verbs: []string{"create", "update"}}}},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "operator"}, RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: "workload-manager"}, Subjects: []rbacv1.Subject{{Kind: "ServiceAccount", Namespace: "release", Name: "operator"}}},
		&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "maintainer", Namespace: "px"}, RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: "workload-manager"}, Subjects: []rbacv1.Subject{{Kind: "User", Name: "release-maintainer"}}},
	).Build()
	if result, err := lister.ListClients(context.Background()); err != nil || len(result.UnavailableProxies) != 0 || calls.Load() != 1 {
		t.Fatal(result, err, calls.Load())
	}
}

func TestOwnedUnverifiedReplicaPreventsProtectedOverview(t *testing.T) {
	for _, mismatch := range []string{"sidecar", "changed container"} {
		t.Run(mismatch, func(t *testing.T) {
			verifiedCalls, unverifiedCalls := atomic.Int32{}, atomic.Int32{}
			verified := newIPv4Server(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				verifiedCalls.Add(1)
				if r.Header.Get("Authorization") != "Bearer guard-audience-token" {
					t.Error("verified proxy received no bearer token")
				}
				_ = json.NewEncoder(w).Encode(authn.TLSClientSnapshot{Rejecting: true, Profile: "pq-strict", Clients: []authn.WeakTLSClient{}})
			}))
			defer verified.Close()
			unverified := newIPv4Server(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				unverifiedCalls.Add(1)
				_ = json.NewEncoder(w).Encode(authn.TLSClientSnapshot{Rejecting: true, Profile: "pq-strict", Clients: []authn.WeakTLSClient{}})
			}))
			defer unverified.Close()
			lister := guardReplicaFixture(t, verified, unverified)
			ctx := context.Background()
			pod, err := lister.client.CoreV1().Pods("px").Get(ctx, "proxy-1", metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if mismatch == "sidecar" {
				pod.Spec.Containers = append(pod.Spec.Containers, corev1.Container{Name: "injected", Image: "unverified"})
			} else {
				pod.Spec.Containers[0].Image = "altered"
			}
			if _, err := lister.client.CoreV1().Pods("px").Update(ctx, pod, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			snapshot, err := lister.ListClients(ctx)
			if err != nil || len(snapshot.Proxies) != 2 || len(snapshot.UnavailableProxies) != 1 || snapshot.UnavailableProxies[0] != "px/proxy-1" || verifiedCalls.Load() != 1 || unverifiedCalls.Load() != 0 {
				t.Fatal(snapshot, err, verifiedCalls.Load(), unverifiedCalls.Load())
			}
			bad := snapshot.Proxies[1]
			if bad.Proxy != "px/proxy-1" || bad.Available || !bad.TemplateUnverified {
				t.Fatal(bad)
			}
			cluster := lister.options.Clusters.(fakeLister).clusters[0]
			overview := guardOverview(true, []kafscalev1.KafscaleCluster{cluster}, snapshot)
			if overview.State != guardStateDegraded || overview.Clusters[0].Reason != "ProxyRuntimeUnavailable" || overview.Clusters[0].Policy.Rejecting != nil {
				t.Fatal("an owned unverified replica produced a false all-clear", overview)
			}
		})
	}
}
