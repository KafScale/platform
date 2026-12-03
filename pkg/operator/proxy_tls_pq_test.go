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
	"strings"
	"testing"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func pqCluster(profile string, requirePQ bool) *kafscalev1.KafscaleCluster {
	cluster := testCluster("pq", nil)
	cluster.Spec.LfsProxy.Enabled = true
	cluster.Spec.Security = kafscalev1.KafkaSecuritySpec{IdentitySecretRef: "identity", ACLSecretRef: "acl", TLSSecretRef: "tls"}
	cluster.Spec.Proxy.TLS.PQ = kafscalev1.ProxyTLSPQSpec{Profile: profile, RequirePQ: requirePQ}
	return cluster
}

func proxyEnv(t *testing.T, c client.Client, cluster *kafscalev1.KafscaleCluster) (*appsv1.Deployment, []corev1.EnvVar) {
	t.Helper()
	deployment := &appsv1.Deployment{}
	assertFound(t, c, deployment, cluster.Namespace, lfsProxyName(cluster))
	return deployment, deployment.Spec.Template.Spec.Containers[0].Env
}

func hasEnv(env []corev1.EnvVar, name string) bool {
	for _, entry := range env {
		if entry.Name == name {
			return true
		}
	}
	return false
}

func nextEvent(t *testing.T, recorder *events.FakeRecorder) string {
	t.Helper()
	select {
	case event := <-recorder.Events:
		return event
	default:
		t.Fatal("no event recorded")
		return ""
	}
}

func TestProxyTLSPolicyReconcileRestoresManualEdits(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "acl", Namespace: "default"}, Data: map[string][]byte{"acl.json": []byte(`{"default_policy":"deny"}`)}}).Build()
	recorder := events.NewFakeRecorder(10)
	r := &ClusterReconciler{Client: c, Scheme: scheme, Recorder: recorder}
	cluster := pqCluster(authn.TLSProfileStrict, true)
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	deployment, env := proxyEnv(t, c, cluster)
	if envValue(env, authn.TLSProfileEnv) != authn.TLSProfileStrict || envValue(env, authn.TLSRequirePQEnv) != "true" {
		t.Fatal("policy not rendered", env)
	}
	if len(recorder.Events) != 0 {
		t.Fatal("event recorded on create")
	}
	container := &deployment.Spec.Template.Spec.Containers[0]
	edited := container.Env[:0]
	for _, entry := range container.Env {
		switch entry.Name {
		case authn.TLSProfileEnv:
		case authn.TLSRequirePQEnv:
			entry.Value = "false"
			edited = append(edited, entry)
		default:
			edited = append(edited, entry)
		}
	}
	container.Env = edited
	if err := c.Update(ctx, deployment); err != nil {
		t.Fatal(err)
	}
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	_, env = proxyEnv(t, c, cluster)
	if envValue(env, authn.TLSProfileEnv) != authn.TLSProfileStrict || envValue(env, authn.TLSRequirePQEnv) != "true" {
		t.Fatal("reconcile did not restore the policy", env)
	}
	if event := nextEvent(t, recorder); !strings.Contains(event, "Normal "+proxyTLSRestoreReason) {
		t.Fatal(event)
	}
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil || len(recorder.Events) != 0 {
		t.Fatal("unchanged policy reported", err)
	}

	cluster.Spec.Proxy.TLS.PQ = kafscalev1.ProxyTLSPQSpec{Profile: authn.TLSProfileHybridCNSA, AllowDowngrade: true}
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	if event := nextEvent(t, recorder); !strings.Contains(event, "Warning "+proxyTLSDowngradeReason) || !strings.Contains(event, "allowDowngrade back to false") {
		t.Fatal(event)
	}
	cluster.Spec.Proxy.TLS.PQ = kafscalev1.ProxyTLSPQSpec{}
	r.Recorder = nil
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	_, env = proxyEnv(t, c, cluster)
	if hasEnv(env, authn.TLSProfileEnv) || hasEnv(env, authn.TLSRequirePQEnv) {
		t.Fatal("default policy rendered PQ env", env)
	}
	cluster.Spec.Proxy.TLS.PQ = kafscalev1.ProxyTLSPQSpec{RequirePQ: true}
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
}

func TestProxyTLSPolicyValidation(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	r := &ClusterReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).Build(), Scheme: scheme}
	invalid := pqCluster("cnsa2", false)
	if _, err := proxyTLSPolicy(invalid); err == nil {
		t.Fatal("invalid profile accepted")
	}
	if err := r.reconcileLfsProxyDeployment(ctx, invalid, nil); err == nil {
		t.Fatal("invalid profile accepted")
	}
	noTLS := pqCluster(authn.TLSProfileHybridCNSA, false)
	noTLS.Spec.Security = kafscalev1.KafkaSecuritySpec{}
	if err := r.reconcileLfsProxyDeployment(ctx, noTLS, nil); err == nil || !strings.Contains(err.Error(), "tlsSecretRef") {
		t.Fatal("PQ policy accepted without a TLS listener", err)
	}
	if got := proxyTLSEnvPolicy([]corev1.EnvVar{{Name: authn.TLSProfileEnv, Value: "bogus"}}); got.Enforced() {
		t.Fatal("invalid env parsed as a policy", got)
	}
	for _, tc := range []struct {
		next, current authn.PQPolicy
		weaker        bool
	}{
		{authn.PQPolicy{Profile: authn.TLSProfileHybridCNSA}, authn.PQPolicy{Profile: authn.TLSProfileStrict}, true},
		{authn.PQPolicy{}, authn.PQPolicy{Profile: authn.TLSProfileHybridCNSA}, true},
		{authn.PQPolicy{Profile: authn.TLSProfileStrict}, authn.PQPolicy{Profile: authn.TLSProfileStrict, RequirePQ: true}, true},
		{authn.PQPolicy{Profile: authn.TLSProfileStrict}, authn.PQPolicy{Profile: authn.TLSProfileHybridCNSA}, false},
		{authn.PQPolicy{RequirePQ: true}, authn.PQPolicy{}, false},
	} {
		if proxyTLSWeaker(tc.next, tc.current) != tc.weaker {
			t.Fatal(tc)
		}
	}
}
