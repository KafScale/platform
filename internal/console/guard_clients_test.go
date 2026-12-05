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
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/pkg/authn"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
)

func TestKubeGuardClientsMergeReplicasAndReportFailures(t *testing.T) {
	at := time.Now().UTC()
	srv := newIPv4Server(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/api/v1/pods":
			pods := corev1.PodList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PodList"}}
			if r.URL.Query().Get("labelSelector") == "app=kafscale-lfs-proxy" {
				for _, name := range []string{"proxy-a", "proxy-b", "proxy-c"} {
					pods.Items = append(pods.Items, corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "px"}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Ports: []corev1.ContainerPort{{Name: "health", ContainerPort: 9080}}}}}, Status: corev1.PodStatus{Phase: corev1.PodRunning}})
				}
			}
			_ = json.NewEncoder(w).Encode(pods)
		case strings.Contains(r.URL.Path, "proxy-c:"):
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		case strings.HasSuffix(r.URL.Path, "/proxy/tls/clients"):
			_ = json.NewEncoder(w).Encode([]authn.WeakTLSClient{{IP: "192.0.2.1", Listener: "kafka", Reason: "classical_kex", Groups: "[X25519]", Count: 3, FirstSeen: at, LastSeen: at}})
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	lister, err := NewKubeGuardClientLister(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	got, err := lister.ListClients(context.Background())
	if err != nil || !got.Available || len(got.Clients) != 2 || len(got.UnavailableProxies) != 1 {
		t.Fatal(got, err)
	}
	if got.Clients[0].IP != "192.0.2.1" || got.Clients[0].Proxy == got.Clients[1].Proxy || got.UnavailableProxies[0] != "px/proxy-c" {
		t.Fatal(got)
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
		if got.Policy.Rejecting != (profile == "pq-strict") {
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
