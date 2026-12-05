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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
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
	return &kubeGuardClientLister{client: client, httpClient: &http.Client{Timeout: guardReplicaTimeout}, options: GuardClientOptions{Clusters: fakeLister{clusters: []kafscalev1.KafscaleCluster{*cluster}}}, readToken: func() ([]byte, error) { return []byte("guard-audience-token"), nil }}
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
