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
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

const historyNamespace = "kafscale-system"

type rotationCase struct {
	t       *testing.T
	c       client.Client
	r       *ClusterReconciler
	cluster *kafscalev1.KafscaleCluster
}

func rotationFixture(t *testing.T, funcs *interceptor.Funcs, objs ...client.Object) *rotationCase {
	t.Helper()
	t.Setenv(proxyTLSGuardEnv, "true")
	t.Setenv(proxyOperatorNamespaceEnvKey, historyNamespace)
	cluster, ns := gateCluster("px")
	cluster.Status.Conditions = []metav1.Condition{{Type: proxyNamespaceCondition, Status: metav1.ConditionTrue, Reason: "ProxyNamespaceIsolated"}}
	base := []client.Object{ns, identitySecret("tenant", "first"), identitySecret("px", "first")}
	for _, obj := range objs {
		if obj.GetNamespace() == "px" && obj.GetName() == "identity" {
			base = base[:2]
		}
	}
	c, _, r := plainReconciler(t, cluster, funcs, append(base, objs...)...)
	return &rotationCase{t: t, c: c, r: r, cluster: cluster}
}

func identitySecret(namespace, key string) *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "identity", Namespace: namespace}, Data: map[string][]byte{"key": []byte(key)}}
}

func (rc *rotationCase) sync() *metav1.Condition {
	rc.r.syncBrokerNamespaceCondition(context.Background(), rc.cluster)
	return conditionOf(rc.cluster, brokerNamespaceCondition)
}

func (rc *rotationCase) expect(reason, why string) *metav1.Condition {
	rc.t.Helper()
	condition := rc.sync()
	if condition == nil || condition.Reason != reason || (reason == brokerNamespaceCondition) != (condition.Status == metav1.ConditionTrue) {
		rc.t.Fatal(why, condition)
	}
	return condition
}

func (rc *rotationCase) history() []string {
	rc.t.Helper()
	secret := &corev1.Secret{}
	if err := rc.c.Get(context.Background(), client.ObjectKey{Namespace: historyNamespace, Name: keyHistoryName(rc.cluster)}, secret); err != nil {
		rc.t.Fatal(err)
	}
	if len(secret.Data[keyHistoryHMACEntry]) < 32 || len(secret.OwnerReferences) != 0 || secret.Annotations[proxyClusterLabel] != "tenant/demo" {
		rc.t.Fatal("the history needs an operator-held HMAC key and no owner", secret)
	}
	index := &corev1.Secret{}
	if err := rc.c.Get(context.Background(), client.ObjectKey{Namespace: historyNamespace, Name: keyHistoryIndex}, index); err != nil || string(index.Data[keyHistoryEntry(rc.cluster)]) != "tenant/demo" {
		rc.t.Fatal("the index must list the cluster", index, err)
	}
	return strings.Split(string(secret.Data[keyHistoryList]), ",")
}

func (rc *rotationCase) setKey(namespace, key string) {
	rc.t.Helper()
	secret := &corev1.Secret{}
	if err := rc.c.Get(context.Background(), client.ObjectKey{Namespace: namespace, Name: "identity"}, secret); err != nil {
		rc.t.Fatal(err)
	}
	secret.Data["key"] = []byte(key)
	if err := rc.c.Update(context.Background(), secret); err != nil {
		rc.t.Fatal(err)
	}
}

func (rc *rotationCase) rotate(key string) {
	rc.t.Helper()
	rc.setKey("tenant", key)
	rc.setKey("px", key)
}

func (rc *rotationCase) do(err error) {
	rc.t.Helper()
	if err != nil {
		rc.t.Fatal(err)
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

func TestBrokerNamespaceRequiresKeyRotationAfterExposure(t *testing.T) {
	ctx := context.Background()
	role, binding := secretReader()
	policy := strayPolicy()
	rc := rotationFixture(t, nil, role, binding)
	if condition := rc.expect(brokerNamespaceRiskReason, "a subject that can read the key is a risk"); !strings.Contains(condition.Message, "RoleBinding dev-secrets") {
		t.Fatal(condition)
	}
	if reason, _, notReady := isolationNotReady(rc.cluster); !notReady || reason != brokerNamespaceRiskReason {
		t.Fatal("Ready must carry the real reason", reason)
	}
	if seen := rc.history(); len(seen) != 1 || len(seen[0]) != 64 {
		t.Fatal("the exposed key must be recorded while the exposure lasts", seen)
	}
	rc.do(rc.c.Delete(ctx, binding))
	rc.do(rc.c.Create(ctx, policy))
	pending := rc.expect(brokerKeyRotationReason, "removing the subject must require a rotation")
	if !strings.Contains(pending.Message, "write a new key to it and to its copy in the namespace px") || !strings.Contains(pending.Message, "NetworkPolicy open-brokers") || strings.Contains(pending.Message, "fingerprint") {
		t.Fatal(pending)
	}
	if reason, _, _ := isolationNotReady(rc.cluster); reason != brokerKeyRotationReason {
		t.Fatal("Ready must carry the rotation reason", reason)
	}
	secret := &corev1.Secret{}
	rc.do(rc.c.Get(ctx, client.ObjectKey{Namespace: "tenant", Name: "identity"}, secret))
	secret.Labels = map[string]string{"touched": "true"}
	secret.Data["other"] = []byte("unrelated")
	rc.do(rc.c.Update(ctx, secret))
	rc.expect(brokerKeyRotationReason, "metadata or another entry is not a rotation")
	rc.rotate("second")
	if after := rc.expect(brokerPolicyRiskReason, "a new key ends the rotation and leaves the policy finding"); strings.Contains(after.Message, "new key") {
		t.Fatal(after)
	}
	if reason, _, _ := isolationNotReady(rc.cluster); reason != brokerPolicyRiskReason {
		t.Fatal("Ready must carry the policy reason", reason)
	}
	rc.do(rc.c.Delete(ctx, policy))
	rc.expect(brokerNamespaceCondition, "a new key and no finding is isolated")
	if _, _, notReady := isolationNotReady(rc.cluster); notReady {
		t.Fatal("an isolated cluster is ready")
	}
}

func TestBrokerNamespaceRotationSurvivesDeletingAndRestoringTheKey(t *testing.T) {
	ctx := context.Background()
	role, binding := secretReader()
	rc := rotationFixture(t, nil, role, binding)
	rc.expect(brokerNamespaceRiskReason, "exposed")
	old := identitySecret("tenant", "first")
	rc.do(rc.c.Delete(ctx, old))
	rc.expect(brokerNamespaceRiskReason, "still exposed without a Secret")
	if seen := rc.history(); len(seen) != 1 {
		t.Fatal("a missing key is never recorded", seen)
	}
	rc.do(rc.c.Delete(ctx, binding))
	if missing := rc.expect(brokerKeyRotationReason, "deleting the Secret is not a rotation"); !strings.Contains(missing.Message, "has no key") {
		t.Fatal(missing)
	}
	rc.do(rc.c.Create(ctx, identitySecret("tenant", "first")))
	rc.expect(brokerKeyRotationReason, "restoring the exposed key is not a rotation")
	rc.rotate("second")
	rc.expect(brokerNamespaceCondition, "a new key ends the rotation")
	rc.rotate("first")
	rc.expect(brokerKeyRotationReason, "restoring an older exposed key after a rotation is flagged again")
	rc.rotate("second")
	rc.expect(brokerNamespaceCondition, "the new key again")
	binding.ResourceVersion = ""
	rc.do(rc.c.Create(ctx, binding))
	rc.expect(brokerNamespaceRiskReason, "a second exposure")
	if seen := rc.history(); len(seen) != 2 {
		t.Fatal("every exposed key is kept", seen)
	}
	rc.do(rc.c.Delete(ctx, binding))
	rc.expect(brokerKeyRotationReason, "the second key must be rotated too")
	rc.rotate("first")
	rc.expect(brokerKeyRotationReason, "and the first key stays flagged")
}

func TestBrokerNamespaceExposureWithoutAKeyArmsNothing(t *testing.T) {
	ctx := context.Background()
	role, binding := secretReader()
	rc := rotationFixture(t, nil, role, binding)
	rc.do(rc.c.Delete(ctx, identitySecret("tenant", "first")))
	rc.expect(brokerNamespaceRiskReason, "exposed")
	rc.do(rc.c.Delete(ctx, binding))
	rc.expect(brokerNamespaceCondition, "with no key during the exposure there is nothing to rotate")
	if err := rc.c.Get(ctx, client.ObjectKey{Namespace: historyNamespace, Name: keyHistoryName(rc.cluster)}, &corev1.Secret{}); err == nil {
		t.Fatal("nothing must be written for a missing key")
	}
	noKey := rc.cluster.DeepCopy()
	noKey.Spec.Security.IdentitySecretRef = ""
	if condition, err := rc.r.brokerNamespaceState(ctx, noKey); err != nil || condition.Status != metav1.ConditionTrue {
		t.Fatal("without a forwarding key there is nothing to rotate", condition, err)
	}
}

func TestBrokerNamespaceRotationIgnoresAStatusRewrite(t *testing.T) {
	ctx := context.Background()
	role, binding := secretReader()
	rc := rotationFixture(t, nil, role, binding)
	rc.expect(brokerNamespaceRiskReason, "exposed")
	rc.do(rc.c.Delete(ctx, binding))
	rc.expect(brokerKeyRotationReason, "pending")
	rc.cluster.Status.Conditions = []metav1.Condition{{Type: proxyNamespaceCondition, Status: metav1.ConditionTrue, Reason: "ProxyNamespaceIsolated"}, {Type: brokerNamespaceCondition, Status: metav1.ConditionTrue, Reason: brokerNamespaceCondition}}
	rc.expect(brokerKeyRotationReason, "a status rewritten to True must not clear the rotation")
}

func TestBrokerNamespaceRotationSurvivesRecreateAndProxyMoves(t *testing.T) {
	ctx := context.Background()
	role, binding := secretReader()
	rc := rotationFixture(t, nil, role, binding)
	rc.expect(brokerNamespaceRiskReason, "exposed")
	rc.do(rc.c.Delete(ctx, binding))
	rc.expect(brokerKeyRotationReason, "pending")
	recreated, _ := gateCluster("px")
	recreated.UID = "recreated"
	recreated.Status.Conditions = []metav1.Condition{{Type: proxyNamespaceCondition, Status: metav1.ConditionTrue, Reason: "ProxyNamespaceIsolated"}}
	rc.cluster = recreated
	rc.expect(brokerKeyRotationReason, "a recreated cluster keeps the history")
	shared := rc.cluster.DeepCopy()
	shared.Spec.LfsProxy.Namespace = ""
	rc.r.syncBrokerNamespaceCondition(ctx, shared)
	if conditionOf(shared, brokerNamespaceCondition) != nil {
		t.Fatal("a shared proxy has no broker namespace condition")
	}
	t.Setenv(proxyTLSGuardEnv, "false")
	if rc.sync() != nil {
		t.Fatal("the guard off removes the condition")
	}
	t.Setenv(proxyTLSGuardEnv, "true")
	rc.expect(brokerKeyRotationReason, "moving the proxy or turning the guard off and on keeps the history")
}

func TestRiskyRulesCoverDeleteAndStatus(t *testing.T) {
	for _, rule := range []rbacv1.PolicyRule{
		{APIGroups: []string{"kafscale.io"}, Resources: []string{"kafscaleclusters/status"}, Verbs: []string{"patch"}},
		{APIGroups: []string{"kafscale.io"}, Resources: []string{"kafscaleclusters"}, Verbs: []string{"delete"}},
		{Resources: []string{"secrets"}, Verbs: []string{"delete"}, ResourceNames: []string{"identity"}},
		{Resources: []string{"secrets"}, Verbs: []string{"deletecollection"}},
		{Resources: []string{"namespaces"}, Verbs: []string{"patch"}},
		{Resources: []string{"namespaces"}, Verbs: []string{"update"}},
		{Resources: []string{"namespaces"}, Verbs: []string{"delete"}},
		{Resources: []string{"namespaces/status"}, Verbs: []string{"update"}},
		{Resources: []string{"namespaces/finalize"}, Verbs: []string{"patch"}},
		{Resources: []string{"namespaces/*"}, Verbs: []string{"update"}},
		{Resources: []string{"*/status"}, Verbs: []string{"patch"}},
	} {
		if !riskyRule(rule) {
			t.Fatal("this rule can clear or bypass the history", rule)
		}
	}
	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "status-writer", Namespace: "tenant"}, Rules: []rbacv1.PolicyRule{{APIGroups: []string{"kafscale.io"}, Resources: []string{"kafscaleclusters/status"}, Verbs: []string{"patch"}}}}
	binding := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "dev-status", Namespace: "tenant"}, RoleRef: rbacv1.RoleRef{Kind: "Role", Name: "status-writer"}, Subjects: []rbacv1.Subject{{Kind: rbacv1.UserKind, Name: "dev"}}}
	rc := rotationFixture(t, nil, role, binding)
	rc.expect(brokerNamespaceRiskReason, "a status writer is an exposure")
}

func TestBrokerNamespaceRecordsAProxyNamespaceExposure(t *testing.T) {
	rc := rotationFixture(t, nil, identitySecret("px", "first"))
	rc.cluster.Status.Conditions[0] = metav1.Condition{Type: proxyNamespaceCondition, Status: metav1.ConditionFalse, Reason: proxyNamespaceRiskReason}
	rc.expect(brokerKeyRotationReason, "a readable proxy copy of the current key needs a rotation")
	if reason, _, _ := isolationNotReady(rc.cluster); reason != proxyNamespaceRiskReason {
		t.Fatal("the proxy namespace finding comes first", reason)
	}
	rc.cluster.Status.Conditions[0] = metav1.Condition{Type: proxyNamespaceCondition, Status: metav1.ConditionTrue, Reason: "ProxyNamespaceIsolated"}
	rc.expect(brokerKeyRotationReason, "the proxy copy stays exposed after access is removed")
	rc.setKey("tenant", "second")
	if mismatch := rc.expect(brokerKeyMismatchReason, "only one copy is rotated"); !strings.Contains(mismatch.Message, "holds a different key than the one in tenant") {
		t.Fatal(mismatch)
	}
	rc.setKey("px", "second")
	rc.expect(brokerNamespaceCondition, "both copies rotated")
}

func TestBrokerNamespaceRotationFailsClosed(t *testing.T) {
	boom := errors.New("boom")
	failing := ""
	funcs := &interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*rbacv1.RoleBindingList); ok && failing == "list" {
				return boom
			}
			return c.List(ctx, list, opts...)
		},
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Secret); ok && failing == key.Namespace+"/"+key.Name {
				return boom
			}
			return c.Get(ctx, key, obj, opts...)
		},
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if failing == "create" {
				return boom
			}
			return c.Create(ctx, obj, opts...)
		},
	}
	role, binding := secretReader()
	rc := rotationFixture(t, funcs, role, binding)
	for _, step := range []string{"list", historyNamespace + "/" + keyHistoryIndex, historyNamespace + "/" + keyHistoryName(rc.cluster), "tenant/identity", "px/identity", "create"} {
		failing = step
		if condition := rc.sync(); condition.Status == metav1.ConditionTrue || step != "list" && condition.Reason != brokerNamespaceRiskReason {
			t.Fatal("a live exposure survives later check failures", step, condition)
		}
	}
	failing = ""
	rc.expect(brokerNamespaceRiskReason, "exposed")
	rc.do(rc.c.Delete(context.Background(), binding))
	pending := rc.expect(brokerKeyRotationReason, "pending")
	for _, step := range []string{"list", historyNamespace + "/" + keyHistoryIndex} {
		failing = step
		if kept := rc.sync(); kept.Reason != brokerKeyRotationReason || kept.Message != pending.Message {
			t.Fatal("a failed check keeps a False finding", step, kept)
		}
	}
	failing = ""
	t.Setenv(proxyOperatorNamespaceEnvKey, "")
	if _, err := rc.r.brokerNamespaceState(context.Background(), rc.cluster); err == nil || !strings.Contains(err.Error(), "POD_NAMESPACE is not set") {
		t.Fatal("the history needs the operator namespace", err)
	}
}
