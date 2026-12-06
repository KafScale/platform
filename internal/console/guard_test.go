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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
)

var guardEpoch = time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)

func guardCondition(kind string, status metav1.ConditionStatus, reason string, age time.Duration) metav1.Condition {
	return metav1.Condition{Type: kind, Status: status, Reason: reason, Message: "operator message for " + reason, LastTransitionTime: metav1.NewTime(guardEpoch.Add(-age))}
}

func healthyConditions() []metav1.Condition {
	return []metav1.Condition{
		guardCondition(guardBrokerCondition, metav1.ConditionTrue, guardBrokerCondition, time.Hour),
		guardCondition(guardProxyCondition, metav1.ConditionTrue, guardProxyCondition, 2*time.Hour),
		guardCondition(guardPolicyCondition, metav1.ConditionFalse, guardAppliedReason, 3*time.Hour),
		guardCondition(guardCRDCondition, metav1.ConditionTrue, guardCRDCondition, 4*time.Hour),
	}
}

func guardFixture(conditions []metav1.Condition, profile string, proxy bool, proxyNamespace string) *kafscalev1.KafscaleCluster {
	cluster := &kafscalev1.KafscaleCluster{ObjectMeta: metav1.ObjectMeta{Namespace: "tenant", Name: "demo"}}
	cluster.Spec.Proxy.TLS.PQ.Profile = profile
	cluster.Spec.LfsProxy.Enabled = proxy
	cluster.Spec.LfsProxy.Namespace = proxyNamespace
	cluster.Status.Conditions = conditions
	return cluster
}

func replaceCondition(conditions []metav1.Condition, replacement metav1.Condition) []metav1.Condition {
	out := append([]metav1.Condition(nil), conditions...)
	for i := range out {
		if out[i].Type == replacement.Type {
			out[i] = replacement
		}
	}
	return out
}

func dropCondition(conditions []metav1.Condition, kind string) []metav1.Condition {
	var out []metav1.Condition
	for _, condition := range conditions {
		if condition.Type != kind {
			out = append(out, condition)
		}
	}
	return out
}

func TestGuardReasonsMapToStates(t *testing.T) {
	for _, tc := range []struct {
		kind   string
		status metav1.ConditionStatus
		reason string
		want   string
	}{
		{guardBrokerCondition, metav1.ConditionFalse, "BrokerNamespaceNotIsolated", guardStateAtRisk},
		{guardBrokerCondition, metav1.ConditionFalse, "ForwardingKeyRotationRequired", guardStateAtRisk},
		{guardBrokerCondition, metav1.ConditionFalse, "ForwardingKeyMismatch", guardStateAtRisk},
		{guardBrokerCondition, metav1.ConditionFalse, "ForwardingKeyHistoryFull", guardStateAtRisk},
		{guardBrokerCondition, metav1.ConditionFalse, "ForwardingKeyHistoryDamaged", guardStateAtRisk},
		{guardProxyCondition, metav1.ConditionFalse, "ProxyNamespaceNotIsolated", guardStateAtRisk},
		{guardBrokerCondition, metav1.ConditionFalse, "BrokerNetworkPolicyNotOwned", guardStateDegraded},
		{guardBrokerCondition, metav1.ConditionUnknown, "ProxyNamespaceCheckFailed", guardStateDegraded},
		{guardProxyCondition, metav1.ConditionUnknown, "ProxyNamespaceCheckFailed", guardStateDegraded},
		{guardProxyCondition, metav1.ConditionFalse, "ProxyNamespaceNotAllowed", guardStateDegraded},
		{guardProxyCondition, metav1.ConditionFalse, "ProxyNamespaceSharedAccepted", guardStateDegraded},
		{guardProxyCondition, metav1.ConditionFalse, "ProxyObjectForeign", guardStateDegraded},
		{guardProxyCondition, metav1.ConditionFalse, "ExternalIPsPresent", guardStateDegraded},
		{guardProxyCondition, metav1.ConditionFalse, "KafscaleClusterCRDOutdated", guardStateDegraded},
		{guardPolicyCondition, metav1.ConditionFalse, "ProxyTLSPolicyHeldBack", guardStateDegraded},
		{guardPolicyCondition, metav1.ConditionFalse, "ProxyTLSAllowDowngradeLeftOn", guardStateDegraded},
		{guardPolicyCondition, metav1.ConditionTrue, "ProxyTLSPolicyDowngradeBlocked", guardStateDegraded},
		{guardPolicyCondition, metav1.ConditionUnknown, "Anything", guardStateDegraded},
		{guardCRDCondition, metav1.ConditionFalse, "KafscaleClusterCRDOutdated", guardStateDegraded},
		{guardCRDCondition, metav1.ConditionUnknown, "KafscaleClusterCRDCheckFailed", guardStateDegraded},
		{guardBrokerCondition, metav1.ConditionFalse, "SomethingNew", guardStateDegraded},
	} {
		t.Run(tc.kind+"/"+tc.reason+"/"+string(tc.status), func(t *testing.T) {
			conditions := replaceCondition(healthyConditions(), guardCondition(tc.kind, tc.status, tc.reason, 5*time.Minute))
			got := guardClusterFor(true, guardFixture(conditions, "pq-strict", true, "tenant-proxy"))
			if got.State != tc.want || got.Reason != tc.reason || got.Headline != guardHeadlines[tc.want] {
				t.Fatalf("got %s %s %q, want %s %s", got.State, got.Reason, got.Headline, tc.want, tc.reason)
			}
			if got.Since != guardEpoch.Add(-5*time.Minute).Format(time.RFC3339) || got.Summary == "" || got.DocsURL == "" {
				t.Fatalf("a failing state needs since, summary and a fix link: %+v", got)
			}
		})
	}
}

func TestGuardEveryKnownReasonHasTextAndLink(t *testing.T) {
	for reason, info := range guardReasons {
		if info.summary == "" || !strings.HasPrefix(info.docs, guardDocsBase) {
			t.Fatalf("%s: %+v", reason, info)
		}
	}
	for reason := range guardAtRiskReasons {
		if _, ok := guardReasons[reason]; !ok {
			t.Fatalf("%s has no text", reason)
		}
	}
}

func TestGuardStates(t *testing.T) {
	dedicated := "tenant-proxy"
	for _, tc := range []struct {
		name       string
		enabled    bool
		conditions []metav1.Condition
		profile    string
		proxy      bool
		namespace  string
		state      string
		reason     string
		since      time.Duration
	}{
		{"off ignores risks", false, replaceCondition(healthyConditions(), guardCondition(guardBrokerCondition, metav1.ConditionFalse, "ForwardingKeyMismatch", 0)), "pq-strict", true, dedicated, guardStateOff, "", 0},
		{"protected", true, healthyConditions(), "pq-strict", true, dedicated, guardStateProtected, "", time.Hour},
		{"protected without a broker check in a shared namespace", true, dropCondition(healthyConditions(), guardBrokerCondition), "pq-strict", true, "", guardStateProtected, "", 2 * time.Hour},
		{"protected without a CRD condition", true, dropCondition(healthyConditions(), guardCRDCondition), "pq-strict", true, dedicated, guardStateProtected, "", time.Hour},
		{"no policy", true, []metav1.Condition{guardCondition(guardPolicyCondition, metav1.ConditionFalse, guardAppliedReason, time.Minute), guardCondition(guardCRDCondition, metav1.ConditionTrue, guardCRDCondition, time.Hour)}, "", true, dedicated, guardStateNoPolicy, "", time.Minute},
		{"no policy and no conditions", true, nil, "", false, "", guardStateNoPolicy, "", 0},
		{"policy but no proxy", true, dropCondition(dropCondition(healthyConditions(), guardProxyCondition), guardBrokerCondition), "pq-strict", false, dedicated, guardStateNoPolicy, "", 4 * time.Hour},
		{"empty desired policy does not claim rejection", true, healthyConditions(), "", true, dedicated, guardStateNoPolicy, "", time.Hour},
		{"a policy kept by the floor needs every check", true, dropCondition(healthyConditions(), guardBrokerCondition), "", true, dedicated, guardStateDegraded, guardPendingReason, 0},
		{"proxy check missing", true, dropCondition(healthyConditions(), guardProxyCondition), "pq-strict", true, dedicated, guardStateDegraded, guardPendingReason, 0},
		{"policy check missing", true, dropCondition(healthyConditions(), guardPolicyCondition), "pq-strict", true, dedicated, guardStateDegraded, guardPendingReason, 0},
		{"broker check missing with a dedicated namespace", true, dropCondition(healthyConditions(), guardBrokerCondition), "pq-strict", true, dedicated, guardStateDegraded, guardPendingReason, 0},
		{"red beats amber", true, replaceCondition(replaceCondition(healthyConditions(), guardCondition(guardCRDCondition, metav1.ConditionFalse, "KafscaleClusterCRDOutdated", 0)), guardCondition(guardProxyCondition, metav1.ConditionFalse, "ProxyNamespaceNotIsolated", time.Minute)), "pq-strict", true, dedicated, guardStateAtRisk, "ProxyNamespaceNotIsolated", time.Minute},
		{"amber beats blue", true, []metav1.Condition{guardCondition(guardCRDCondition, metav1.ConditionFalse, "KafscaleClusterCRDOutdated", time.Hour)}, "", true, dedicated, guardStateDegraded, "KafscaleClusterCRDOutdated", time.Hour},
		{"first failing check wins within a severity", true, replaceCondition(replaceCondition(healthyConditions(), guardCondition(guardBrokerCondition, metav1.ConditionFalse, "ForwardingKeyHistoryFull", time.Hour)), guardCondition(guardProxyCondition, metav1.ConditionFalse, "ProxyNamespaceNotIsolated", time.Minute)), "pq-strict", true, dedicated, guardStateAtRisk, "ForwardingKeyHistoryFull", time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := guardClusterFor(tc.enabled, guardFixture(tc.conditions, tc.profile, tc.proxy, tc.namespace))
			if got.State != tc.state || got.Reason != tc.reason {
				t.Fatalf("got %s %s, want %s %s", got.State, got.Reason, tc.state, tc.reason)
			}
			if want := ""; tc.since != 0 {
				want = guardEpoch.Add(-tc.since).Format(time.RFC3339)
				if got.Since != want {
					t.Fatalf("since %q, want %q", got.Since, want)
				}
			} else if got.Since != "" {
				t.Fatalf("since %q, want none", got.Since)
			}
			if got.Headline != guardHeadlines[tc.state] || got.Summary == "" || got.Checks == nil {
				t.Fatalf("incomplete: %+v", got)
			}
			if tc.state == guardStateOff && len(got.Checks) != 0 {
				t.Fatal("an off guard lists no checks")
			}
		})
	}
}

func TestGuardRequirePQAloneIsAPolicy(t *testing.T) {
	cluster := guardFixture(dropCondition(healthyConditions(), guardProxyCondition), "", true, "tenant-proxy")
	cluster.Spec.Proxy.TLS.PQ.RequirePQ = true
	if got := guardClusterFor(true, cluster); got.State != guardStateDegraded || got.Reason != guardPendingReason || !got.Policy.RequirePQ {
		t.Fatalf("%+v", got)
	}
}

func TestGuardChecksCarryMessagesOnlyWhenNotTrue(t *testing.T) {
	conditions := replaceCondition(healthyConditions(), guardCondition(guardCRDCondition, metav1.ConditionFalse, "KafscaleClusterCRDOutdated", time.Hour))
	got := guardClusterFor(true, guardFixture(conditions, "pq-strict", true, "tenant-proxy"))
	if len(got.Checks) != 4 {
		t.Fatal(got.Checks)
	}
	for _, check := range got.Checks {
		failing := check.Type == guardCRDCondition
		if (check.Message != "") != failing || (check.DocsURL != "") != failing || check.Summary == "" || check.Since == "" {
			t.Fatalf("%+v", check)
		}
	}
	if got.Policy.Profile != "pq-strict" {
		t.Fatal(got.Policy)
	}
	fallback := guardCheckFor(guardCondition(guardBrokerCondition, metav1.ConditionFalse, "SomethingNew", 0), 0)
	if fallback.Summary != "The operator reports SomethingNew." || fallback.DocsURL != guardDocsIsolate {
		t.Fatalf("%+v", fallback)
	}
	if guardSince(metav1.Time{}) != "" {
		t.Fatal("a zero time has no since")
	}
}

func TestGuardOverviewPicksTheWorstCluster(t *testing.T) {
	good := guardFixture(healthyConditions(), "pq-strict", true, "tenant-proxy")
	good.Name = "a-good"
	noPolicy := guardFixture(nil, "", false, "")
	noPolicy.Name = "b-nopolicy"
	amber := guardFixture(replaceCondition(healthyConditions(), guardCondition(guardCRDCondition, metav1.ConditionFalse, "KafscaleClusterCRDOutdated", time.Hour)), "pq-strict", true, "tenant-proxy")
	amber.Name = "c-amber"
	red := guardFixture(replaceCondition(healthyConditions(), guardCondition(guardBrokerCondition, metav1.ConditionFalse, "ForwardingKeyRotationRequired", time.Minute)), "pq-strict", true, "tenant-proxy")
	red.Name = "d-red"

	got := guardOverview(true, []kafscalev1.KafscaleCluster{*red, *amber, *noPolicy, *good})
	if got.State != guardStateAtRisk || got.Cluster != "tenant/d-red" || got.Reason != "ForwardingKeyRotationRequired" || got.Since == "" || got.DocsURL == "" || !got.Available || !got.GuardEnabled {
		t.Fatalf("%+v", got)
	}
	if len(got.Clusters) != 4 || got.Clusters[0].Name != "a-good" || got.Clusters[3].Name != "d-red" {
		t.Fatalf("clusters are sorted by name: %+v", got.Clusters)
	}
	if got := guardOverview(true, []kafscalev1.KafscaleCluster{*good, *noPolicy}); got.State != guardStateNoPolicy || got.Cluster != "tenant/b-nopolicy" {
		t.Fatalf("%+v", got)
	}
	if got := guardOverview(true, []kafscalev1.KafscaleCluster{*good}); got.State != guardStateProtected || got.Headline != "Protected" {
		t.Fatalf("%+v", got)
	}
	if got := guardOverview(false, []kafscalev1.KafscaleCluster{*good, *red}); got.State != guardStateOff || got.GuardEnabled {
		t.Fatalf("old conditions must not imply rejection when the guard flag is off: %+v", got)
	}
	if got := guardOverview(false, []kafscalev1.KafscaleCluster{*noPolicy}); got.State != guardStateOff || got.GuardEnabled {
		t.Fatalf("%+v", got)
	}
	crdOnly := guardFixture([]metav1.Condition{guardCondition(guardCRDCondition, metav1.ConditionFalse, "KafscaleClusterCRDOutdated", time.Hour), guardCondition(guardPolicyCondition, metav1.ConditionFalse, guardAppliedReason, time.Hour)}, "", true, "")
	if got := guardOverview(false, []kafscalev1.KafscaleCluster{*crdOnly}); got.State != guardStateOff {
		t.Fatalf("the CRD and policy conditions are set with the guard off too: %+v", got)
	}
	empty := guardOverview(true, nil)
	if empty.State != guardStateNoCluster || empty.Reason != guardNoClustersReason || empty.Headline != "No cluster found" || empty.Clusters == nil || empty.DocsURL != "" {
		t.Fatalf("%+v", empty)
	}
	if off := guardOverview(false, nil); off.State != guardStateOff || off.Headline != "Not quantum protected" || off.DocsURL == "" {
		t.Fatalf("%+v", off)
	}
}

type fakeLister struct {
	clusters []kafscalev1.KafscaleCluster
	err      error
}

func (f fakeLister) ListClusters(context.Context) ([]kafscalev1.KafscaleCluster, error) {
	return f.clusters, f.err
}

func guardCall(t *testing.T, opts ServerOptions, method string, login bool) *http.Response {
	t.Helper()
	opts.Auth = AuthConfig{Username: "demo", Password: "secret"}
	mux, err := NewMux(opts)
	if err != nil {
		t.Fatal(err)
	}
	srv := newIPv4Server(t, mux)
	t.Cleanup(srv.Close)
	req, err := http.NewRequest(method, srv.URL+"/ui/api/guard", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	if login {
		req.AddCookie(loginForTest(t, srv.Client(), srv.URL, "demo", "secret"))
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func TestGuardHandler(t *testing.T) {
	var logs bytes.Buffer
	damaged := guardCondition(guardBrokerCondition, metav1.ConditionFalse, "ForwardingKeyHistoryDamaged", time.Minute)
	damaged.Message = "the forwarding key history kafscale-key-history-0a1b2c3d4e5f6a7b8c9d of this cluster in the operator namespace is missing or damaged, so the operator cannot tell whether the current key was exposed; an administrator must rotate the forwarding key and reset the history"
	red := guardFixture(replaceCondition(healthyConditions(), damaged), "pq-strict", true, "tenant-proxy")
	full := guardCondition(guardBrokerCondition, metav1.ConditionFalse, "ForwardingKeyHistoryFull", time.Minute)
	full.Message = "the forwarding key history kafscale-key-history-0a1b2c3d4e5f6a7b8c9d of this cluster holds more than 32 exposed keys; an administrator must rotate the forwarding key and reset the history"
	fullCluster := guardFixture(replaceCondition(healthyConditions(), full), "pq-strict", true, "tenant-proxy")
	fullCluster.Name = "full"
	t.Run("methods other than GET", func(t *testing.T) {
		for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
			if resp := guardCall(t, ServerOptions{Guard: GuardOptions{Enabled: true, Clusters: fakeLister{}}}, method, true); resp.StatusCode != http.StatusMethodNotAllowed {
				t.Fatalf("%s: %d", method, resp.StatusCode)
			}
		}
	})
	t.Run("needs the login", func(t *testing.T) {
		if resp := guardCall(t, ServerOptions{Guard: GuardOptions{Enabled: true, Clusters: fakeLister{clusters: []kafscalev1.KafscaleCluster{*red}}}}, http.MethodGet, false); resp.StatusCode != http.StatusUnauthorized {
			t.Fatal(resp.StatusCode)
		}
	})
	t.Run("no cluster access", func(t *testing.T) {
		resp := guardCall(t, ServerOptions{Guard: GuardOptions{Enabled: true}}, http.MethodGet, true)
		var got guardResponse
		if err := json.NewDecoder(resp.Body).Decode(&got); err != nil || resp.StatusCode != http.StatusOK || got.Available || !got.GuardEnabled || got.Clusters == nil || got.State != "" {
			t.Fatal(resp.StatusCode, got, err)
		}
	})
	t.Run("list failure", func(t *testing.T) {
		resp := guardCall(t, ServerOptions{Logger: log.New(&logs, "", 0), Guard: GuardOptions{Enabled: true, Clusters: fakeLister{err: errors.New("forbidden: hidden detail")}}}, http.MethodGet, true)
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusBadGateway || strings.Contains(string(body), "hidden detail") || !strings.Contains(logs.String(), "hidden detail") {
			t.Fatal(resp.StatusCode, string(body), logs.String())
		}
	})
	t.Run("overview", func(t *testing.T) {
		resp := guardCall(t, ServerOptions{Guard: GuardOptions{Enabled: true, Clusters: fakeLister{clusters: []kafscalev1.KafscaleCluster{*red, *fullCluster}}}}, http.MethodGet, true)
		if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "application/json" {
			t.Fatal(resp.StatusCode, resp.Header)
		}
		raw, _ := io.ReadAll(resp.Body)
		var got guardResponse
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatal(err)
		}
		if !got.Available || got.State != guardStateAtRisk || got.Reason != "ForwardingKeyHistoryDamaged" || got.Cluster != "tenant/demo" || len(got.Clusters) != 2 || len(got.Clusters[0].Checks) != 4 || got.Clusters[0].Checks[0].Message != damaged.Message || got.Clusters[1].Checks[0].Message != full.Message {
			t.Fatalf("%+v", got)
		}
		body := strings.ToLower(string(raw))
		if keyLike := regexp.MustCompile(`[0-9a-f]{32,}|[a-z0-9+/]{60,}={0,2}`); keyLike.MatchString(body) {
			t.Fatalf("the response must not hold key data or a fingerprint: %s", keyLike.FindString(body))
		}
		for _, word := range []string{"fingerprint", "hmac-key", "\"data\"", "\"key\""} {
			if strings.Contains(body, word) {
				t.Fatalf("the response must not mention %q: %s", word, body)
			}
		}
	})
}

func TestKubeGuardLister(t *testing.T) {
	var path string
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.Method + " " + r.URL.Path
		if r.URL.Query().Get("fail") != "" || strings.Contains(r.Header.Get("Authorization"), "deny") {
			http.Error(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403}`, http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"apiVersion":"kafscale.io/v1","kind":"KafscaleClusterList","items":[{"apiVersion":"kafscale.io/v1","kind":"KafscaleCluster","metadata":{"name":"demo","namespace":"tenant"},"spec":{"proxy":{"tls":{"pq":{"profile":"pq-strict"}}},"lfsProxy":{"enabled":true}},"status":{"conditions":[{"type":"ProxyNamespaceIsolated","status":"True","reason":"ProxyNamespaceIsolated","lastTransitionTime":"2026-12-04T09:00:00Z"}]}}]}`)
	}))
	defer api.Close()

	lister, err := NewKubeGuardLister(&rest.Config{Host: api.URL})
	if err != nil {
		t.Fatal(err)
	}
	clusters, err := lister.ListClusters(context.Background())
	if err != nil || path != "GET /apis/kafscale.io/v1/kafscaleclusters" {
		t.Fatal(path, err)
	}
	if len(clusters) != 1 || clusters[0].Name != "demo" || clusters[0].Spec.Proxy.TLS.PQ.Profile != "pq-strict" || len(clusters[0].Status.Conditions) != 1 {
		t.Fatalf("%+v", clusters)
	}

	denied, err := NewKubeGuardLister(&rest.Config{Host: api.URL, BearerToken: "deny"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := denied.ListClusters(context.Background()); err == nil {
		t.Fatal("a refused list is an error")
	}
	if _, err := NewKubeGuardLister(&rest.Config{Host: "://bad"}); err == nil {
		t.Fatal("a bad host is an error")
	}
}

func TestGuardStaleConditionsArePending(t *testing.T) {
	stale := healthyConditions()
	for i := range stale {
		stale[i].ObservedGeneration = 3
	}
	cluster := guardFixture(stale, "pq-strict", true, "tenant-proxy")
	cluster.Generation = 3
	if got := guardClusterFor(true, cluster); got.State != guardStateProtected {
		t.Fatalf("current conditions: %+v", got)
	}
	cluster.Generation = 4
	got := guardClusterFor(true, cluster)
	if got.State != guardStateDegraded || got.Reason != guardPendingReason || got.Since != "" || got.DocsURL == "" || !got.Checks[0].Pending || got.Checks[0].Severity != guardStateDegraded {
		t.Fatalf("a check of an older generation is pending: %+v", got)
	}
	cluster.Status.Conditions = replaceCondition(stale, guardCondition(guardProxyCondition, metav1.ConditionFalse, "ProxyNamespaceNotIsolated", time.Minute))
	if got := guardClusterFor(true, cluster); got.State != guardStateAtRisk || got.Reason != "ProxyNamespaceNotIsolated" {
		t.Fatalf("a stale check never hides a risk: %+v", got)
	}
}

func TestGuardProxyDisabledSummary(t *testing.T) {
	got := guardClusterFor(true, guardFixture(nil, "pq-strict", false, ""))
	if got.State != guardStateNoPolicy || got.Summary != "The proxy is not enabled, so no policy is in force." {
		t.Fatalf("%+v", got)
	}
	if got := guardClusterFor(true, guardFixture(nil, "", true, "")); got.Summary == "The proxy is not enabled, so no policy is in force." {
		t.Fatalf("%+v", got)
	}
}

func TestGuardProfileIsTrimmed(t *testing.T) {
	got := guardClusterFor(true, guardFixture(dropCondition(healthyConditions(), guardProxyCondition), "  ", true, "tenant-proxy"))
	if got.State != guardStateNoPolicy || got.Policy.Profile != "" {
		t.Fatalf("a blank profile is no policy: %+v", got)
	}
	if got := guardClusterFor(true, guardFixture(healthyConditions(), " pq-strict ", true, "tenant-proxy")); got.Policy.Profile != "pq-strict" {
		t.Fatalf("%+v", got)
	}
}

func TestGuardMessagesAreCapped(t *testing.T) {
	long := guardCondition(guardCRDCondition, metav1.ConditionFalse, "KafscaleClusterCRDOutdated", 0)
	long.Message = strings.Repeat("ü", 600)
	got := guardCheckFor(long, 0)
	if len([]rune(got.Message)) != guardMessageLimit || !strings.HasSuffix(got.Message, "...") {
		t.Fatal(len([]rune(got.Message)))
	}
	short := strings.Repeat("a", guardMessageLimit)
	if guardMessage(short) != short {
		t.Fatal("a message at the limit is kept")
	}
}

type countingLister struct {
	calls int
	err   error
}

func (c *countingLister) ListClusters(context.Context) ([]kafscalev1.KafscaleCluster, error) {
	c.calls++
	if c.err != nil {
		return nil, c.err
	}
	return []kafscalev1.KafscaleCluster{{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprint(c.calls)}}}, nil
}

func TestGuardListCache(t *testing.T) {
	now := guardEpoch
	source := &countingLister{}
	cache := newGuardListCache(source, func() time.Time { return now })
	ctx := context.Background()
	list := func() string {
		t.Helper()
		clusters, err := cache.ListClusters(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return clusters[0].Name
	}
	first, second := list(), list()
	if first != "1" || second != "1" {
		t.Fatal("a second list within the cache time is served from the cache")
	}
	now = now.Add(guardCacheTTL - time.Millisecond)
	if list() != "1" || source.calls != 1 {
		t.Fatal(source.calls)
	}
	now = now.Add(time.Millisecond)
	if list() != "2" {
		t.Fatal("the cache expires after 5 seconds")
	}
	source.err = errors.New("down")
	now = now.Add(guardCacheTTL)
	if _, err := cache.ListClusters(ctx); err == nil {
		t.Fatal("an error is returned")
	}
	if _, err := cache.ListClusters(ctx); err == nil || source.calls != 4 {
		t.Fatal("an error is not cached", source.calls)
	}
}

func TestGuardProxyDisabledIgnoresTheLeftoverPolicyCondition(t *testing.T) {
	leftover := guardCondition(guardPolicyCondition, metav1.ConditionFalse, guardAppliedReason, time.Hour)
	leftover.ObservedGeneration = 7
	crd := guardCondition(guardCRDCondition, metav1.ConditionTrue, guardCRDCondition, time.Hour)
	crd.ObservedGeneration = 8
	cluster := guardFixture([]metav1.Condition{leftover, crd}, "pq-strict", false, "")
	cluster.Generation = 8
	got := guardClusterFor(true, cluster)
	if got.State != guardStateNoPolicy || got.Summary != "The proxy is not enabled, so no policy is in force." || len(got.Checks) != 1 || got.Checks[0].Type != guardCRDCondition {
		t.Fatalf("%+v", got)
	}
	cluster.Spec.LfsProxy.Enabled = true
	if got := guardClusterFor(true, cluster); got.Reason != guardPendingReason || len(got.Checks) != 2 {
		t.Fatalf("with the proxy enabled the stale condition is pending: %+v", got)
	}
}

func TestGuardAccessFailuresHaveActionableChecks(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		for _, reason := range []string{"ProvisioningFailed", "CleanupFailed"} {
			condition := guardCondition(guardAccessCondition, metav1.ConditionFalse, reason, time.Hour)
			condition.Message = "rolebindings is forbidden: operator needs permission"
			cluster := guardFixture(append(healthyConditions(), condition), "pq-strict", true, "px")
			got := guardOverview(enabled, []kafscalev1.KafscaleCluster{*cluster}, GuardClients{})
			found := false
			for _, check := range got.Clusters[0].Checks {
				if check.Type == guardAccessCondition {
					found = true
					if check.Status != "False" || check.Reason != reason || check.Message != condition.Message || check.DocsURL != guardDocsAccess || !strings.Contains(check.Summary, "permissions") {
						t.Fatal(check)
					}
				}
			}
			if !found || (enabled && (got.Clusters[0].Reason != reason || got.Clusters[0].Headline != "Client access needs attention")) {
				t.Fatal(got)
			}
		}
	}
}

func TestGuardNamespacePlacementAndExceptionComeFromSpec(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		cluster := guardFixture(healthyConditions(), "pq-strict", true, " px ")
		cluster.Spec.LfsProxy.AllowSharedNamespace = true
		got := guardClusterFor(enabled, cluster)
		if !got.AllowSharedNamespace || got.ProxyNamespace != "px" {
			t.Fatal("healthy operator conditions hid the configured exception", got)
		}
		cluster.Spec.LfsProxy.Namespace = ""
		cluster.Spec.LfsProxy.AllowSharedNamespace = false
		got = guardClusterFor(enabled, cluster)
		if got.AllowSharedNamespace || got.ProxyNamespace != cluster.Namespace {
			t.Fatal("implicit shared namespace was not exposed", got)
		}
		cluster.Spec.LfsProxy.Enabled = false
		cluster.Spec.LfsProxy.AllowSharedNamespace = true
		got = guardClusterFor(enabled, cluster)
		if !got.AllowSharedNamespace || got.ProxyNamespace != "" {
			t.Fatal("disabled proxy reported as running or hid the latent exception", got)
		}
	}
}
