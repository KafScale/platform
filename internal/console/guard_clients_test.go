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
	"github.com/KafScale/platform/v2/pkg/operator"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/util/flowcontrol"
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
		{"isolation timeout", []GuardProxy{{Cluster: "tenant/demo", IsolationCheckFailed: true, IsolationCheckTimedOut: true}}, guardStateDegraded, nil},
		{"isolation unavailable", []GuardProxy{{Cluster: "tenant/demo", IsolationCheckFailed: true}}, guardStateDegraded, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := guardOverview(true, []kafscalev1.KafscaleCluster{*cluster}, GuardClients{Available: true, Proxies: tc.proxies})
			policy := got.Clusters[0].Policy
			if got.State != tc.state || !reflect.DeepEqual(policy.Rejecting, tc.rejecting) {
				t.Fatal(got, policy)
			}
			if tc.name == "isolation timeout" && got.Clusters[0].Headline != "Isolation check timed out" {
				t.Fatal(got)
			}
			if tc.name == "isolation unavailable" && got.Clusters[0].Headline != "Isolation check unavailable" {
				t.Fatal(got)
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
	for _, operation := range []string{"bindings", "clusterbindings", "roles", "clusterroles", "timeout"} {
		t.Run(operation, func(t *testing.T) {
			calls := atomic.Int32{}
			server := newIPv4Server(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
			defer server.Close()
			lister := guardReplicaFixture(t, server)
			kind := "Role"
			if operation == "clusterroles" {
				kind = "ClusterRole"
			}
			lister.isolation = ctrlfake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "reader", Namespace: "px"}, RoleRef: rbacv1.RoleRef{Kind: kind, Name: "reader"}, Subjects: []rbacv1.Subject{{Kind: "User", Name: "reader"}}}).WithInterceptorFuncs(interceptor.Funcs{
				List: func(ctx context.Context, c ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
					_, roles := list.(*rbacv1.RoleList)
					_, clusterRoles := list.(*rbacv1.ClusterRoleList)
					_, clusterBindings := list.(*rbacv1.ClusterRoleBindingList)
					if operation == "timeout" {
						return context.DeadlineExceeded
					}
					if operation == "bindings" || operation == "clusterbindings" && clusterBindings || operation == "roles" && roles || operation == "clusterroles" && clusterRoles {
						return errors.New("RBAC list forbidden")
					}
					return c.List(ctx, list, opts...)
				},
			}).Build()
			result, err := lister.ListClients(context.Background())
			if err != nil || len(result.Proxies) != 1 || !result.Proxies[0].IsolationCheckFailed || result.Proxies[0].IsolationCheckTimedOut != (operation == "timeout") || result.Proxies[0].NamespaceUnverified || calls.Load() != 0 {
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

func TestGuardCollectionFitsDefaultRateLimitWithManyBindings(t *testing.T) {
	clusterRoles := &rbacv1.ClusterRoleList{TypeMeta: metav1.TypeMeta{APIVersion: rbacv1.SchemeGroupVersion.String(), Kind: "ClusterRoleList"}}
	clusterBindings := &rbacv1.ClusterRoleBindingList{TypeMeta: metav1.TypeMeta{APIVersion: rbacv1.SchemeGroupVersion.String(), Kind: "ClusterRoleBindingList"}}
	roles := &rbacv1.RoleList{TypeMeta: metav1.TypeMeta{APIVersion: rbacv1.SchemeGroupVersion.String(), Kind: "RoleList"}}
	bindings := &rbacv1.RoleBindingList{TypeMeta: metav1.TypeMeta{APIVersion: rbacv1.SchemeGroupVersion.String(), Kind: "RoleBindingList"}}
	for i := 0; i < 78; i++ {
		clusterRoles.Items = append(clusterRoles.Items, rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("reader-%d", i)}})
		if i < 63 {
			clusterBindings.Items = append(clusterBindings.Items, rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("grant-%d", i)}, RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: fmt.Sprintf("reader-%d", i)}, Subjects: []rbacv1.Subject{{Kind: "User", Name: "auditor"}}})
		}
		if i < 14 {
			name := fmt.Sprintf("local-%d", i)
			roles.Items = append(roles.Items, rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "px"}})
			bindings.Items = append(bindings.Items, rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "px"}, RoleRef: rbacv1.RoleRef{Kind: "Role", Name: name}, Subjects: []rbacv1.Subject{{Kind: "User", Name: "auditor"}}})
		}
	}
	base := "/apis/rbac.authorization.k8s.io/v1/"
	responses := map[string]any{base + "clusterroles": clusterRoles, base + "clusterrolebindings": clusterBindings, base + "namespaces/px/roles": roles, base + "namespaces/px/rolebindings": bindings}
	lists, gets, calls := atomic.Int32{}, atomic.Int32{}, atomic.Int32{}
	api := newIPv4Server(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if response, found := responses[r.URL.Path]; found {
			lists.Add(1)
			_ = json.NewEncoder(w).Encode(response)
			return
		}
		gets.Add(1)
		name := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
		if strings.Contains(r.URL.Path, "/clusterroles/") {
			_ = json.NewEncoder(w).Encode(rbacv1.ClusterRole{TypeMeta: metav1.TypeMeta{APIVersion: rbacv1.SchemeGroupVersion.String(), Kind: "ClusterRole"}, ObjectMeta: metav1.ObjectMeta{Name: name}})
		} else {
			_ = json.NewEncoder(w).Encode(rbacv1.Role{TypeMeta: metav1.TypeMeta{APIVersion: rbacv1.SchemeGroupVersion.String(), Kind: "Role"}, ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "px"}})
		}
	}))
	defer api.Close()
	live := newIPv4Server(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_ = json.NewEncoder(w).Encode(authn.TLSClientSnapshot{Clients: []authn.WeakTLSClient{{IP: "192.0.2.1", Reason: "not_strict_ready"}}})
	}))
	defer live.Close()
	lister := guardReplicaFixture(t, live)
	clusters := lister.options.Clusters.(fakeLister).clusters
	second := clusters[0].DeepCopy()
	second.Name = "starting"
	lister.options.Clusters = fakeLister{clusters: append(clusters, *second)}
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{rbacv1.SchemeGroupVersion})
	for _, kind := range []string{"Role", "RoleBinding"} {
		mapper.Add(rbacv1.SchemeGroupVersion.WithKind(kind), meta.RESTScopeNamespace)
	}
	for _, kind := range []string{"ClusterRole", "ClusterRoleBinding"} {
		mapper.Add(rbacv1.SchemeGroupVersion.WithKind(kind), meta.RESTScopeRoot)
	}
	reader, err := ctrlclient.New(&rest.Config{Host: api.URL, QPS: 5, Burst: 10, Timeout: guardReplicaTimeout}, ctrlclient.Options{Scheme: scheme.Scheme, Mapper: mapper})
	if err != nil {
		t.Fatal(err)
	}
	lister.isolation = reader
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, err := lister.collectClients(ctx)
	if err != nil || len(result.Clients) != 1 || calls.Load() != 1 || lists.Load() != 4 || gets.Load() != 0 || len(result.UnavailableProxies) != 1 || result.UnavailableProxies[0] != "px/starting-lfs-proxy" {
		t.Fatal("RBAC batching failed under the default API rate limit", result, err, lists.Load(), gets.Load(), calls.Load())
	}
}

func TestGuardCollectionRechecksChangedRoleRules(t *testing.T) {
	calls := atomic.Int32{}
	live := newIPv4Server(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_ = json.NewEncoder(w).Encode(authn.TLSClientSnapshot{Clients: []authn.WeakTLSClient{}})
	}))
	defer live.Close()
	lister := guardReplicaFixture(t, live)
	reader := lister.isolation.(ctrlclient.Client)
	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "tenant", Namespace: "px"}}
	binding := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "tenant", Namespace: "px"}, RoleRef: rbacv1.RoleRef{Kind: "Role", Name: role.Name}, Subjects: []rbacv1.Subject{{Kind: "User", Name: "tenant"}}}
	ctx := context.Background()
	for _, obj := range []ctrlclient.Object{role, binding} {
		if err := reader.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	for i, rules := range [][]rbacv1.PolicyRule{nil, {{Resources: []string{"pods"}, Verbs: []string{"create"}}}, nil} {
		role.Rules = rules
		if err := reader.Update(ctx, role); err != nil {
			t.Fatal(err)
		}
		lister.at = time.Time{}
		result, err := lister.ListClients(ctx)
		blocked := i == 1
		if err != nil || (len(result.UnavailableProxies) != 0) != blocked || calls.Load() != int32((i+2)/2) {
			t.Fatal("role rules were reused across refreshes", i, result, err, calls.Load())
		}
	}
}

func TestGuardIsolationIgnoresDanglingRolesAndPreservesDirectReads(t *testing.T) {
	ctx := context.Background()
	service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "existing", Namespace: "px"}}
	raw := ctrlfake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(service,
		&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "dangling", Namespace: "px"}, RoleRef: rbacv1.RoleRef{Kind: "Role", Name: "missing"}},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "dangling"}, RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: "missing"}},
	).Build()
	reader := newGuardIsolationReader(raw)
	if err := reader.check(ctx, operator.IsolationScope{Namespace: "px"}); err != nil {
		t.Fatal("dangling bindings grant no permissions", err)
	}
	var found corev1.Service
	if err := reader.Get(ctx, ctrlclient.ObjectKeyFromObject(service), &found); err != nil || found.Name != service.Name {
		t.Fatal("non-RBAC reads were changed", found, err)
	}
}

func TestGuardIsolationBatchesAcrossNamespacesWithoutSharingLocalRoles(t *testing.T) {
	ctx := context.Background()
	objects := []ctrlclient.Object{
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "reader"}},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "reader"}, RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: "reader"}},
	}
	for _, ns := range []string{"safe", "unsafe"} {
		role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "same-name", Namespace: ns}}
		if ns == "unsafe" {
			role.Rules = []rbacv1.PolicyRule{{Resources: []string{"pods"}, Verbs: []string{"create"}}}
		}
		objects = append(objects, role, &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "grant", Namespace: ns}, RoleRef: rbacv1.RoleRef{Kind: "Role", Name: role.Name}, Subjects: []rbacv1.Subject{{Kind: "User", Name: "tenant"}}})
	}
	lists := map[string]int{}
	raw := ctrlfake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(objects...).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, c ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
			options := (&ctrlclient.ListOptions{}).ApplyOptions(opts)
			lists[fmt.Sprintf("%T/%s", list, options.Namespace)]++
			return c.List(ctx, list, opts...)
		},
	}).Build()
	reader := newGuardIsolationReader(raw)
	if err := reader.check(ctx, operator.IsolationScope{Namespace: "safe"}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := reader.check(ctx, operator.IsolationScope{Namespace: "unsafe"}); !errors.Is(err, errGuardIsolation) {
			t.Fatal("another namespace's safe role hid unsafe permissions", err)
		}
	}
	for _, key := range []string{"*v1.ClusterRoleList/", "*v1.ClusterRoleBindingList/", "*v1.RoleList/safe", "*v1.RoleList/unsafe", "*v1.RoleBindingList/safe", "*v1.RoleBindingList/unsafe"} {
		if lists[key] != 1 {
			t.Fatal("RBAC list was repeated or skipped", key, lists)
		}
	}
}

func TestGuardCollectionClassifiesWrappedTimeouts(t *testing.T) {
	limiter := flowcontrol.NewTokenBucketRateLimiter(0.01, 1)
	if !limiter.TryAccept() {
		t.Fatal("limiter did not start with one token")
	}
	ctx, cancel := context.WithTimeout(context.Background(), guardListTimeout)
	defer cancel()
	waitErr := limiter.Wait(ctx)
	if waitErr == nil || ctx.Err() != nil {
		t.Fatal("expected an immediate limiter wait failure before the deadline", waitErr, ctx.Err())
	}
	for _, tc := range []struct {
		name    string
		err     error
		timeout bool
	}{
		{"limiter deadline", fmt.Errorf("client rate limiter Wait returned an error: %w", waitErr), true},
		{"wrapped network timeout", fmt.Errorf("request: %w", &net.DNSError{Err: "timeout", IsTimeout: true}), true},
		{"API timeout", apierrors.NewTimeoutError("API overloaded", 1), true},
		{"limiter burst error", errors.New("client rate limiter Wait returned an error: rate: Wait(n=1) exceeds limiter's burst 0"), false},
		{"canceled", context.Canceled, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := atomic.Int32{}
			live := newIPv4Server(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
			defer live.Close()
			lister := guardReplicaFixture(t, live)
			lister.isolation = ctrlfake.NewClientBuilder().WithScheme(scheme.Scheme).WithInterceptorFuncs(interceptor.Funcs{List: func(context.Context, ctrlclient.WithWatch, ctrlclient.ObjectList, ...ctrlclient.ListOption) error {
				return tc.err
			}}).Build()
			result, err := lister.ListClients(context.Background())
			if err != nil || len(result.Proxies) != 1 || !result.Proxies[0].IsolationCheckFailed || result.Proxies[0].IsolationCheckTimedOut != tc.timeout || calls.Load() != 0 {
				t.Fatal("wrong timeout classification or token forwarding", result, err, calls.Load())
			}
		})
	}
	if guardIsolationTimedOut(nil) {
		t.Fatal("nil is not a timeout")
	}
}

func TestGuardRBACListCanUseCollectionBudget(t *testing.T) {
	group := metav1.APIGroup{Name: rbacv1.GroupName, Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: rbacv1.SchemeGroupVersion.String(), Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: rbacv1.SchemeGroupVersion.String(), Version: "v1"}}
	api := newIPv4Server(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		var body any
		switch r.URL.Path {
		case "/api":
			body = &metav1.APIVersions{TypeMeta: metav1.TypeMeta{Kind: "APIVersions", APIVersion: "v1"}, Versions: []string{"v1"}}
		case "/api/v1":
			body = &metav1.APIResourceList{GroupVersion: "v1"}
		case "/apis":
			body = &metav1.APIGroupList{TypeMeta: metav1.TypeMeta{Kind: "APIGroupList", APIVersion: "v1"}, Groups: []metav1.APIGroup{group}}
		case "/apis/" + rbacv1.GroupName:
			body = &group
		case "/apis/" + rbacv1.SchemeGroupVersion.String():
			body = &metav1.APIResourceList{GroupVersion: rbacv1.SchemeGroupVersion.String(), APIResources: []metav1.APIResource{{Name: "clusterroles", Kind: "ClusterRole", Verbs: metav1.Verbs{"get", "list"}}}}
		case "/apis/" + rbacv1.SchemeGroupVersion.String() + "/clusterroles":
			select {
			case <-time.After(guardReplicaTimeout + 150*time.Millisecond):
			case <-r.Context().Done():
				return
			}
			body = &rbacv1.ClusterRoleList{TypeMeta: metav1.TypeMeta{APIVersion: rbacv1.SchemeGroupVersion.String(), Kind: "ClusterRoleList"}, Items: []rbacv1.ClusterRole{{ObjectMeta: metav1.ObjectMeta{Name: "large-list-entry"}}}}
		case "/apis/apps/v1/namespaces/px/deployments/slow":
			select {
			case <-time.After(guardReplicaTimeout + 150*time.Millisecond):
			case <-r.Context().Done():
				return
			}
			body = &appsv1.Deployment{TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"}, ObjectMeta: metav1.ObjectMeta{Name: "slow", Namespace: "px"}}
		default:
			t.Errorf("unexpected API request %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(body)
	}))
	defer api.Close()
	loaded, err := NewKubeGuardClientLister(&rest.Config{Host: api.URL})
	if err != nil {
		t.Fatal(err)
	}
	lister := loaded.(*kubeGuardClientLister)
	ctx, cancel := context.WithTimeout(context.Background(), guardListTimeout)
	defer cancel()
	var roles rbacv1.ClusterRoleList
	if err := lister.isolation.List(ctx, &roles); err != nil || len(roles.Items) != 1 {
		t.Fatal("a valid RBAC list was cut off by the replica timeout", roles, err)
	}
	if _, err := lister.client.AppsV1().Deployments("px").Get(ctx, "slow", metav1.GetOptions{}); err == nil || !guardIsolationTimedOut(err) {
		t.Fatal("proxy discovery must retain its short request timeout", err)
	}
}

func TestGuardOffReportsRetainedTLSWithoutClaimingKeyProtection(t *testing.T) {
	cluster := guardFixture(nil, "pq-strict", true, "px")
	for _, tc := range []struct {
		name      string
		proxies   []GuardProxy
		state     string
		rejecting *bool
	}{
		{"verified strict", []GuardProxy{{Cluster: "tenant/demo", Available: true, Rejecting: true, Profile: "pq-strict"}}, guardStateRetained, ptr.To(true)},
		{"mixed", []GuardProxy{{Cluster: "tenant/demo", Available: true, Rejecting: true}, {Cluster: "tenant/demo", Available: true}}, guardStateDegraded, nil},
		{"partially unavailable", []GuardProxy{{Cluster: "tenant/demo", Available: true, Rejecting: true}, {Cluster: "tenant/demo"}}, guardStateDegraded, nil},
		{"logging", []GuardProxy{{Cluster: "tenant/demo", Available: true}}, guardStateOff, ptr.To(false)},
		{"unavailable", []GuardProxy{{Cluster: "tenant/demo"}}, guardStateOff, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := guardOverview(false, []kafscalev1.KafscaleCluster{*cluster}, GuardClients{Available: true, Proxies: tc.proxies})
			if result.State != tc.state || !reflect.DeepEqual(result.Clusters[0].Policy.Rejecting, tc.rejecting) || !strings.Contains(result.Summary, "protection is not verified") {
				t.Fatal(result)
			}
			if result.State == guardStateProtected || result.Headline == "Not quantum protected" {
				t.Fatal("guard setting hid the retained runtime state", result)
			}
		})
	}
}

func TestGuardOverviewDoesNotHideOffClusterBehindRetained(t *testing.T) {
	for _, retainedName := range []string{"a", "z"} {
		retained := guardFixture(nil, "pq-strict", true, "px")
		retained.Name = retainedName
		off := retained.DeepCopy()
		off.Name = "m"
		result := guardOverview(false, []kafscalev1.KafscaleCluster{*retained, *off}, GuardClients{Available: true, Proxies: []GuardProxy{
			{Cluster: "tenant/" + retainedName, Available: true, Rejecting: true},
			{Cluster: "tenant/m", Available: true},
		}})
		if result.State != guardStateOff || result.Cluster != "tenant/m" {
			t.Fatal("retained cluster hid the logging cluster", result)
		}
	}
}
