// Copyright 2025-2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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
	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

type downgradeFlow struct {
	t       *testing.T
	c       client.Client
	r       *ClusterReconciler
	cluster *kafscalev1.KafscaleCluster
}

func newDowngradeFlow(t *testing.T, c client.Client, r *ClusterReconciler) *downgradeFlow {
	t.Helper()
	t.Setenv(proxyTLSGuardEnv, "true")
	t.Setenv(proxyOperatorNamespaceEnvKey, historyNamespace)
	cluster := dedicated("demo", "tenant", "px")
	cluster.Spec.Proxy.TLS.PQ = kafscalev1.ProxyTLSPQSpec{Profile: authn.TLSProfileStrict, RequirePQ: true}
	objs := []client.Object{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant"}},
		optedInNamespace("px", cluster),
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: historyNamespace}},
	}
	for _, ns := range []string{"tenant", "px"} {
		objs = append(objs,
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "acl", Namespace: ns}, Data: map[string][]byte{"acl.json": []byte(`{"default_policy":"deny"}`)}},
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "tls", Namespace: ns}, Data: map[string][]byte{"tls.crt": []byte("c"), "tls.key": []byte("k")}},
			identitySecret(ns, "first"),
		)
	}
	objs = append(objs, cluster)
	for _, obj := range objs {
		if err := c.Create(context.Background(), obj); err != nil {
			t.Fatal(err)
		}
	}
	return &downgradeFlow{t: t, c: c, r: r, cluster: cluster}
}

func (f *downgradeFlow) reconcile() {
	f.t.Helper()
	ctx := context.Background()
	live := &kafscalev1.KafscaleCluster{}
	if err := f.c.Get(ctx, client.ObjectKeyFromObject(f.cluster), live); err != nil {
		f.t.Fatal(err)
	}
	if err := f.r.reconcileLfsProxyResources(ctx, live, []string{"http://etcd:2379"}); err != nil {
		f.t.Fatal(err)
	}
	if err := f.c.Status().Update(ctx, live); err != nil {
		f.t.Fatal(err)
	}
	f.cluster = live
}

func (f *downgradeFlow) profile() string {
	f.t.Helper()
	deployment := &appsv1.Deployment{}
	if err := f.c.Get(context.Background(), client.ObjectKey{Namespace: "px", Name: lfsProxyName(f.cluster)}, deployment); err != nil {
		f.t.Fatal(err)
	}
	env := deployment.Spec.Template.Spec.Containers[0].Env
	return envValue(env, authn.TLSProfileEnv) + "/" + envValue(env, authn.TLSRequirePQEnv)
}

func (f *downgradeFlow) expect(why, profile, broker string, blocked bool) {
	f.t.Helper()
	condition := conditionOf(f.cluster, brokerNamespaceCondition)
	if got := f.profile(); got != profile {
		f.t.Fatalf("%s: the proxy runs %q, want %q", why, got, profile)
	}
	if condition == nil || condition.Reason != broker {
		f.t.Fatalf("%s: %s is %v, want %s", why, brokerNamespaceCondition, condition, broker)
	}
	held := conditionOf(f.cluster, proxyTLSDowngradeBlockedCondition)
	if held == nil || (held.Status == metav1.ConditionTrue) != blocked {
		f.t.Fatalf("%s: %s is %v", why, proxyTLSDowngradeBlockedCondition, held)
	}
	if blocked && !strings.Contains(held.Message, "a subject that is not a cluster admin may have written it") {
		f.t.Fatalf("%s: %s", why, held.Message)
	}
}

func (f *downgradeFlow) grant(on bool) {
	f.t.Helper()
	ctx := context.Background()
	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "everything", Namespace: "tenant"}, Rules: []rbacv1.PolicyRule{{APIGroups: []string{"*"}, Resources: []string{"*"}, Verbs: []string{"*"}}}}
	binding := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "tenant"}, RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "everything"}, Subjects: []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: "dev"}}}
	for _, obj := range []client.Object{role, binding} {
		var err error
		if on {
			err = f.c.Create(ctx, obj)
		} else {
			err = f.c.Delete(ctx, obj)
		}
		if err != nil {
			f.t.Fatal(err)
		}
	}
}

func (f *downgradeFlow) setKey(key string) {
	f.t.Helper()
	for _, ns := range []string{"tenant", "px"} {
		secret := &corev1.Secret{}
		if err := f.c.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: "identity"}, secret); err != nil {
			f.t.Fatal(err)
		}
		secret.Data["key"] = []byte(key)
		if err := f.c.Update(context.Background(), secret); err != nil {
			f.t.Fatal(err)
		}
	}
}

func (f *downgradeFlow) lowerSpec() {
	f.t.Helper()
	live := &kafscalev1.KafscaleCluster{}
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(f.cluster), live); err != nil {
		f.t.Fatal(err)
	}
	live.Spec.Proxy.TLS.PQ = kafscalev1.ProxyTLSPQSpec{AllowDowngrade: true}
	if err := f.c.Update(context.Background(), live); err != nil {
		f.t.Fatal(err)
	}
}

func runDowngradeAfterAccessRemoval(t *testing.T, c client.Client, r *ClusterReconciler) {
	f := newDowngradeFlow(t, c, r)
	f.reconcile()
	f.reconcile()
	f.expect("an isolated cluster", "pq-strict/true", brokerNamespaceCondition, false)
	f.grant(true)
	f.reconcile()
	f.expect("a tenant with access", "pq-strict/true", brokerNamespaceRiskReason, false)
	f.lowerSpec()
	f.reconcile()
	f.expect("a downgrade written while the tenant has access", "pq-strict/true", brokerNamespaceRiskReason, true)
	f.grant(false)
	f.reconcile()
	f.reconcile()
	f.expect("the access is removed", "pq-strict/true", brokerKeyRotationReason, true)
	if proxy := conditionOf(f.cluster, proxyNamespaceCondition); proxy == nil || proxy.Status != metav1.ConditionTrue {
		t.Fatal("the proxy namespace stays checked while the policy is held", proxy)
	}
	f.setKey("second")
	f.reconcile()
	f.reconcile()
	if got := f.profile(); got != "/" {
		t.Fatalf("after the rotation the admin checked downgrade is applied, the proxy runs %q", got)
	}
	if conditionOf(f.cluster, proxyNamespaceCondition) != nil {
		t.Fatal("with no policy in force the proxy namespace is not checked")
	}
	if broker := conditionOf(f.cluster, brokerNamespaceCondition); broker == nil || broker.Status != metav1.ConditionTrue {
		t.Fatal("the key history keeps the broker check after the policy is gone", broker)
	}
	f.grant(true)
	f.reconcile()
	if broker := conditionOf(f.cluster, brokerNamespaceCondition); broker == nil || broker.Reason != brokerNamespaceRiskReason {
		t.Fatal("a new exposure is still seen with no policy in force", broker)
	}
	f.grant(false)
	f.reconcile()
	if broker := conditionOf(f.cluster, brokerNamespaceCondition); broker == nil || broker.Reason != brokerKeyRotationReason {
		t.Fatal("the rotation request stays after the access and the policy are gone", broker)
	}
}

func TestADowngradeWrittenWhileATenantHadAccessWaitsForTheRotation(t *testing.T) {
	scheme := guardScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&kafscalev1.KafscaleCluster{}).Build()
	runDowngradeAfterAccessRemoval(t, c, &ClusterReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(500)})
}

func crdWithProxyDefault(set func(spec map[string]any)) *unstructured.Unstructured {
	crd := clusterCRDWith(true)
	for _, schema := range fixtureSchemas(crd) {
		properties, _ := schema["properties"].(map[string]any)
		set(properties["spec"].(map[string]any))
	}
	return crd
}

func TestAProxyDefaultInTheCRDHoldsThePolicy(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster, ns := gateCluster("px")
	for name, crd := range map[string]*unstructured.Unstructured{
		"a field default": crdWithProxyDefault(func(spec map[string]any) {
			schemaAt(spec, "proxy", "tls", "pq")["allowDowngrade"].(map[string]any)["default"] = true
		}),
		"a default for the whole proxy": crdWithProxyDefault(func(spec map[string]any) {
			spec["default"] = map[string]any{"proxy": map[string]any{}}
		}),
	} {
		live := cluster.DeepCopy()
		c, _, r := plainReconciler(t, live, nil, ns, crd)
		if err := r.reconcileLfsProxyResources(ctx, live, []string{"etcd:2379"}); err != nil {
			t.Fatal(name, err)
		}
		condition := conditionOf(live, proxyNamespaceCondition)
		if condition == nil || condition.Reason != proxyCRDOutdatedReason || !strings.Contains(condition.Message, "sets a default under spec.proxy") {
			t.Fatal(name, condition)
		}
		if d, _ := proxyObjects(t, c, "px"); d != 0 {
			t.Fatal(name, "the operator writes nothing while the CRD sets a default under spec.proxy")
		}
	}
	other := crdWithProxyDefault(func(spec map[string]any) {
		spec["default"] = map[string]any{"brokers": map[string]any{}}
	})
	if crdDefaultsProxy(other) || crdDefaultsProxy(clusterCRDWith(true)) {
		t.Fatal("defaults outside spec.proxy do not count")
	}
	if !schemaHasDefault([]any{map[string]any{"default": 1}}) || schemaHasDefault([]any{"x"}) {
		t.Fatal("lists are searched too")
	}
}

func TestDowngradeDistrustAndKeyHistoryKept(t *testing.T) {
	ctx := context.Background()
	cluster := dedicated("demo", "tenant", "px")
	cluster.Status.Conditions = []metav1.Condition{{Type: brokerNamespaceCondition, Status: metav1.ConditionFalse, Reason: brokerKeyRotationReason}}
	t.Setenv(proxyTLSGuardEnv, "false")
	if _, distrusted := downgradeDistrust(cluster); distrusted {
		t.Fatal("without the guard nothing is held")
	}
	t.Setenv(proxyTLSGuardEnv, "true")
	if reason, distrusted := downgradeDistrust(cluster); !distrusted || reason != brokerKeyRotationReason {
		t.Fatal(reason)
	}
	cluster.Status.Conditions[0].Status = metav1.ConditionTrue
	if _, distrusted := downgradeDistrust(cluster); distrusted {
		t.Fatal("an isolated cluster is trusted")
	}
	c, _, _ := plainReconciler(t, cluster, failOn(errors.New("boom"), "get", "Secret"))
	t.Setenv(proxyOperatorNamespaceEnvKey, "")
	if keyHistoryKept(ctx, c, cluster) {
		t.Fatal("without an operator namespace there is no history")
	}
	t.Setenv(proxyOperatorNamespaceEnvKey, historyNamespace)
	if !keyHistoryKept(ctx, c, cluster) {
		t.Fatal("a history that cannot be read counts as kept, so the last finding stays")
	}
}

func TestAnUntrustedDowngradeWithoutARecorder(t *testing.T) {
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster := dedicated("demo", "tenant", "px")
	cluster.Spec.Proxy.TLS.PQ = kafscalev1.ProxyTLSPQSpec{AllowDowngrade: true}
	cluster.Status.Conditions = []metav1.Condition{{Type: brokerNamespaceCondition, Status: metav1.ConditionFalse, Reason: brokerNamespaceRiskReason}}
	r := &ClusterReconciler{}
	held := authn.PQPolicy{Profile: authn.TLSProfileStrict}
	r.reportProxyTLSEvents(context.Background(), cluster, nil, "", held, true, controllerutil.OperationResultNone)
	r.setProxyTLSDowngradeCondition(cluster, proxyTLSDecision{policy: held, blocked: true})
	if condition := conditionOf(cluster, proxyTLSDowngradeBlockedCondition); condition == nil || !strings.Contains(condition.Message, `keeps profile "pq-strict"`) {
		t.Fatal(condition)
	}
}
