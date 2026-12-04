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

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func rotationFixture(t *testing.T, funcs *interceptor.Funcs, objs ...client.Object) (client.Client, *ClusterReconciler, func() *metav1.Condition) {
	t.Helper()
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster, ns := gateCluster("px")
	cluster.Status.Conditions = []metav1.Condition{{Type: proxyNamespaceCondition, Status: metav1.ConditionTrue, Reason: "ProxyNamespaceIsolated"}}
	key := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "identity", Namespace: "tenant"}, Data: map[string][]byte{"key": []byte("first")}}
	c, _, r := plainReconciler(t, cluster, funcs, append([]client.Object{ns, key}, objs...)...)
	return c, r, func() *metav1.Condition {
		r.syncBrokerNamespaceCondition(context.Background(), cluster)
		return conditionOf(cluster, brokerNamespaceCondition)
	}
}

func secretReader() (*rbacv1.Role, *rbacv1.RoleBinding) {
	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "secret-reader", Namespace: "tenant"}, Rules: []rbacv1.PolicyRule{{Resources: []string{"secrets"}, Verbs: []string{"get"}}}}
	binding := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "dev-secrets", Namespace: "tenant"}, RoleRef: rbacv1.RoleRef{Kind: "Role", Name: "secret-reader"}, Subjects: []rbacv1.Subject{{Kind: rbacv1.UserKind, Name: "dev"}}}
	return role, binding
}

func strayPolicy() *networkingv1.NetworkPolicy {
	return &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: "open-brokers", Namespace: "tenant"}, Spec: networkingv1.NetworkPolicySpec{PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "kafscale-broker"}}}}
}

func rotate(t *testing.T, c client.Client, mutate func(secret *corev1.Secret)) {
	t.Helper()
	secret := &corev1.Secret{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "tenant", Name: "identity"}, secret); err != nil {
		t.Fatal(err)
	}
	mutate(secret)
	if err := c.Update(context.Background(), secret); err != nil {
		t.Fatal(err)
	}
}

func TestBrokerNamespaceRequiresKeyRotationAfterExposure(t *testing.T) {
	ctx := context.Background()
	role, binding := secretReader()
	policy := strayPolicy()
	c, _, sync := rotationFixture(t, nil, role, binding)
	if condition := sync(); condition.Reason != brokerNamespaceRiskReason || !strings.Contains(condition.Message, "RoleBinding dev-secrets") {
		t.Fatal("a subject that can read the key is a risk", condition)
	}
	if err := c.Delete(ctx, binding); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(ctx, policy); err != nil {
		t.Fatal(err)
	}
	first := sync()
	if first.Status != metav1.ConditionFalse || first.Reason != brokerKeyRotationReason || !strings.Contains(first.Message, "rotate the forwarding key") || !strings.Contains(first.Message, "NetworkPolicy open-brokers") {
		t.Fatal("removing the subject must require a rotation", first)
	}
	marked := keyFingerprintPattern.FindStringSubmatch(first.Message)
	if marked == nil || marked[1] == "none" {
		t.Fatal("the condition must record the key it saw", first.Message)
	}
	rotate(t, c, func(secret *corev1.Secret) { secret.Labels = map[string]string{"touched": "true"} })
	if again := sync(); again.Reason != brokerKeyRotationReason || !strings.Contains(again.Message, marked[0]) {
		t.Fatal("a metadata change is not a rotation", again)
	}
	rotate(t, c, func(secret *corev1.Secret) { secret.Data["key"] = []byte("second") })
	if after := sync(); after.Status != metav1.ConditionFalse || after.Reason != brokerPolicyRiskReason || strings.Contains(after.Message, "rotate") {
		t.Fatal("a new key ends the rotation and leaves the policy finding", after)
	}
	if err := c.Delete(ctx, policy); err != nil {
		t.Fatal(err)
	}
	if done := sync(); done.Status != metav1.ConditionTrue {
		t.Fatal("a stray NetworkPolicy alone does not require a rotation", done)
	}
}

func TestBrokerNamespaceRotationSurvivesDeletingTheKey(t *testing.T) {
	ctx := context.Background()
	role, binding := secretReader()
	c, _, sync := rotationFixture(t, nil, role, binding)
	if condition := sync(); condition.Reason != brokerNamespaceRiskReason {
		t.Fatal(condition)
	}
	if err := c.Delete(ctx, binding); err != nil {
		t.Fatal(err)
	}
	pending := sync()
	if pending.Reason != brokerKeyRotationReason {
		t.Fatal(pending)
	}
	secret := &corev1.Secret{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: "tenant", Name: "identity"}, secret); err != nil {
		t.Fatal(err)
	}
	copied := secret.DeepCopy()
	if err := c.Delete(ctx, secret); err != nil {
		t.Fatal(err)
	}
	if kept := sync(); kept.Reason != brokerKeyRotationReason || kept.Message != pending.Message {
		t.Fatal("deleting the Secret is not a rotation", kept)
	}
	copied.ResourceVersion = ""
	if err := c.Create(ctx, copied); err != nil {
		t.Fatal(err)
	}
	if kept := sync(); kept.Reason != brokerKeyRotationReason || kept.Message != pending.Message {
		t.Fatal("restoring the same key is not a rotation", kept)
	}
	rotate(t, c, func(secret *corev1.Secret) { secret.Data["key"] = []byte("second") })
	if done := sync(); done.Status != metav1.ConditionTrue {
		t.Fatal("a new key ends the rotation", done)
	}
}

func TestBrokerNamespaceRotationWithoutAKeyYet(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster, ns := gateCluster("px")
	cluster.Status.Conditions = []metav1.Condition{{Type: proxyNamespaceCondition, Status: metav1.ConditionTrue, Reason: "ProxyNamespaceIsolated"}}
	c, _, r := plainReconciler(t, cluster, nil, ns)
	exposed := &metav1.Condition{Type: brokerNamespaceCondition, Status: metav1.ConditionFalse, Reason: brokerNamespaceRiskReason}
	pending, _ := r.brokerNamespaceState(ctx, cluster, exposed)
	if pending.Reason != brokerKeyRotationReason || !strings.Contains(pending.Message, "[key fingerprint none]") {
		t.Fatal("a missing Secret still has to be replaced by a new key", pending)
	}
	if err := c.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "identity", Namespace: "tenant"}, Data: map[string][]byte{"key": []byte("new")}}); err != nil {
		t.Fatal(err)
	}
	if done, _ := r.brokerNamespaceState(ctx, cluster, &pending); done.Status != metav1.ConditionTrue {
		t.Fatal("a created key ends the rotation", done)
	}
}

func TestBrokerNamespaceRotationFailsClosed(t *testing.T) {
	boom := errors.New("boom")
	failing := false
	funcs := &interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*rbacv1.RoleBindingList); ok && failing {
				return boom
			}
			return c.List(ctx, list, opts...)
		},
	}
	role, binding := secretReader()
	c, r, sync := rotationFixture(t, funcs, role, binding)
	if condition := sync(); condition.Reason != brokerNamespaceRiskReason {
		t.Fatal(condition)
	}
	failing = true
	if kept := sync(); kept.Reason != brokerNamespaceRiskReason {
		t.Fatal("a failed check must keep an exposure", kept)
	}
	failing = false
	if err := c.Delete(context.Background(), binding); err != nil {
		t.Fatal(err)
	}
	pending := sync()
	failing = true
	if kept := sync(); kept.Reason != brokerKeyRotationReason || kept.Message != pending.Message {
		t.Fatal("a failed check must keep a pending rotation", kept)
	}
	failing = false
	wrapReconciler(t, r, failOn(boom, "get", "Secret"))
	if kept := sync(); kept.Reason != brokerKeyRotationReason || kept.Message != pending.Message {
		t.Fatal("an unreadable key must keep a pending rotation", kept)
	}
}

func TestBrokerNamespaceRotationEdges(t *testing.T) {
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster, ns := gateCluster("px")
	_, _, r := plainReconciler(t, cluster, nil, ns, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "identity", Namespace: "tenant"}, Data: map[string][]byte{"key": []byte("first")}})
	ctx := context.Background()
	tampered := &metav1.Condition{Type: brokerNamespaceCondition, Status: metav1.ConditionFalse, Reason: brokerKeyRotationReason, Message: "edited"}
	condition, fresh := r.brokerNamespaceState(ctx, cluster, tampered)
	if !fresh || condition.Reason != brokerKeyRotationReason || keyFingerprintPattern.FindStringSubmatch(condition.Message) == nil {
		t.Fatal("a rotation message without a fingerprint stays pending on the current key", condition)
	}
	noKey := cluster.DeepCopy()
	noKey.Spec.Security.IdentitySecretRef = ""
	exposed := &metav1.Condition{Type: brokerNamespaceCondition, Status: metav1.ConditionFalse, Reason: brokerNamespaceRiskReason}
	if condition, _ := r.brokerNamespaceState(ctx, noKey, exposed); condition.Status != metav1.ConditionTrue {
		t.Fatal("without a forwarding key there is nothing to rotate", condition)
	}
	unknown := &metav1.Condition{Type: brokerNamespaceCondition, Status: metav1.ConditionUnknown, Reason: proxyCheckFailedReason}
	if condition, _ := r.brokerNamespaceState(ctx, cluster, unknown); condition.Status != metav1.ConditionTrue {
		t.Fatal("a failed check is not an exposure", condition)
	}
}

func TestIdentityFingerprint(t *testing.T) {
	ctx := context.Background()
	cluster, _ := gateCluster("px")
	fingerprint := func(data map[string][]byte) string {
		t.Helper()
		_, _, r := plainReconciler(t, cluster, nil, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "identity", Namespace: "tenant"}, Data: data})
		got, err := identityFingerprint(ctx, r.Client, cluster)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	a := fingerprint(map[string][]byte{"ab": []byte("c"), "x": []byte("y")})
	if len(a) != 16 || a != fingerprint(map[string][]byte{"x": []byte("y"), "ab": []byte("c")}) {
		t.Fatal("the fingerprint must be stable", a)
	}
	if a == fingerprint(map[string][]byte{"a": []byte("bc"), "x": []byte("y")}) {
		t.Fatal("keys and values must not run together")
	}
	_, _, r := plainReconciler(t, cluster, nil)
	if got, err := identityFingerprint(ctx, r.Client, cluster); err != nil || got != "none" {
		t.Fatal("a missing Secret has no fingerprint", got, err)
	}
	_, _, failing := plainReconciler(t, cluster, failOn(errors.New("boom"), "get", "Secret"))
	if _, err := identityFingerprint(ctx, failing.Client, cluster); err == nil {
		t.Fatal("a read failure must surface")
	}
}
