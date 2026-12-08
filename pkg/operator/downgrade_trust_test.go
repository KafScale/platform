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
	"os"
	"strings"
	"testing"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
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
	if strings.TrimSpace(os.Getenv(proxyOperatorReleaseEnv)) == "" {
		t.Setenv(proxyOperatorReleaseEnv, "test-release")
	}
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
	if blocked && f.cluster.Spec.Proxy.TLS.PQ.AllowDowngrade && !strings.Contains(held.Message, "Set allowDowngrade to false, then set it to true again") {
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

func (f *downgradeFlow) armed() bool {
	f.t.Helper()
	armed, err := f.r.downgradeArmed(context.Background(), f.cluster)
	if err != nil {
		f.t.Fatal(err)
	}
	return armed
}

func (f *downgradeFlow) setAllow(allow bool) {
	f.t.Helper()
	live := &kafscalev1.KafscaleCluster{}
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(f.cluster), live); err != nil {
		f.t.Fatal(err)
	}
	live.Spec.Proxy.TLS.PQ.AllowDowngrade = allow
	if err := f.c.Update(context.Background(), live); err != nil {
		f.t.Fatal(err)
	}
	f.reconcile()
}

func setBrokerCondition(cluster *kafscalev1.KafscaleCluster, status metav1.ConditionStatus) {
	meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{Type: brokerNamespaceCondition, Status: status, Reason: brokerNamespaceRiskReason})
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
	if f.armed() {
		t.Fatal("a downgrade held for distrust disarms the floor")
	}
	f.setKey("second")
	f.reconcile()
	f.reconcile()
	f.expect("after the rotation the downgrade stays held until an admin sets allowDowngrade again", "pq-strict/true", brokerNamespaceCondition, true)
	if held := conditionOf(f.cluster, proxyTLSDowngradeBlockedCondition); !strings.Contains(held.Message, "has not been seen false") || f.armed() {
		t.Fatal("the floor stays disarmed", held.Message)
	}
	f.setAllow(false)
	f.expect("allowDowngrade false refuses the weaker spec", "pq-strict/true", brokerNamespaceCondition, true)
	if !f.armed() {
		t.Fatal("allowDowngrade seen false arms the floor")
	}
	f.setAllow(true)
	f.reconcile()
	if got := f.profile(); got != "/" || f.armed() {
		t.Fatalf("after an admin sets allowDowngrade again the downgrade is applied once, the proxy runs %q", got)
	}
	if held := conditionOf(f.cluster, proxyTLSDowngradeBlockedCondition); held == nil || held.Reason != proxyTLSAllowLeftOnReason || !strings.Contains(held.Message, "still true") {
		t.Fatal("allowDowngrade left on is reported", held)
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
	if _, distrusted := downgradeDistrust(cluster, proxyTLSGuardEnabled()); distrusted {
		t.Fatal("without the guard nothing is held")
	}
	t.Setenv(proxyTLSGuardEnv, "true")
	if reason, distrusted := downgradeDistrust(cluster, proxyTLSGuardEnabled()); !distrusted || reason != brokerKeyRotationReason {
		t.Fatal(reason)
	}
	cluster.Status.Conditions[0].Status = metav1.ConditionTrue
	if _, distrusted := downgradeDistrust(cluster, proxyTLSGuardEnabled()); distrusted {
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
	r.reportProxyTLSEvents(context.Background(), cluster, nil, "", held, lfsProxyImage, true, controllerutil.OperationResultNone)
	r.setProxyTLSDowngradeCondition(cluster, proxyTLSDecision{policy: held, blocked: true})
	if condition := conditionOf(cluster, proxyTLSDowngradeBlockedCondition); condition == nil || !strings.Contains(condition.Message, `spec.proxy.tls.pq.profile "" (applied "pq-strict")`) {
		t.Fatal(condition)
	}
}

func TestAnUntrustedAllowDowngradeKeepsTheImageTheServiceAndTheFloors(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster, ns := gateCluster("px")
	cluster.Spec.Proxy.TLS.PQ = kafscalev1.ProxyTLSPQSpec{Profile: authn.TLSProfileStrict}
	c, _, r := plainReconciler(t, cluster, nil, ns)
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = true
	cluster.Spec.LfsProxy.Image = "registry.example/other:1"
	setBrokerCondition(cluster, metav1.ConditionFalse)
	decision, err := r.settleProxyTLS(ctx, cluster, nil, "")
	if err != nil || !decision.imageBlocked || decision.imageChanged || decision.image != lfsProxyImage {
		t.Fatal("an untrusted allowDowngrade keeps the image", decision, err)
	}
	if armed, err := r.downgradeArmed(ctx, cluster); err != nil || armed {
		t.Fatal("a held image change disarms the floor", armed, err)
	}
	setBrokerCondition(cluster, metav1.ConditionTrue)
	decision, err = r.settleProxyTLS(ctx, cluster, nil, "")
	if err != nil || !decision.imageBlocked {
		t.Fatal("a disarmed floor keeps the image after the condition turns True", decision, err)
	}
	r.setProxyTLSDowngradeCondition(cluster, decision)
	if condition := conditionOf(cluster, proxyTLSDowngradeBlockedCondition); condition == nil || condition.Status != metav1.ConditionTrue || !strings.Contains(condition.Message, "registry.example/other:1") {
		t.Fatal(condition)
	}
	if err := r.deleteProxyService(ctx, cluster, lfsProxyName(cluster)); err != nil {
		t.Fatal(err)
	}
	if svc := (&corev1.Service{}); c.Get(ctx, client.ObjectKey{Namespace: "px", Name: lfsProxyName(cluster)}, svc) == nil && svc.Annotations[proxyTLSAllowDowngradeAnnotation] == "true" {
		t.Fatal("a held downgrade does not relax the Service")
	}
	if err := r.removeProxyOutside(ctx, cluster, ""); err != nil {
		t.Fatal(err)
	}
	if floor, err := r.loadProxyTLSFloor(ctx, cluster); err != nil || floor == nil {
		t.Fatal("a held downgrade keeps the floor", err)
	}
	if err := r.removeFloorsOutside(ctx, cluster, "elsewhere"); err != nil {
		t.Fatal(err)
	}
	if floor, err := r.loadProxyTLSFloor(ctx, cluster); err != nil || floor == nil {
		t.Fatal("a held downgrade keeps a stronger floor on a move", err)
	}
	cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = false
	if _, err := r.settleProxyTLS(ctx, cluster, nil, ""); err != nil {
		t.Fatal(err)
	}
	cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = true
	decision, err = r.settleProxyTLS(ctx, cluster, nil, "")
	if err != nil || !decision.imageChanged || decision.imageBlocked {
		t.Fatal("after allowDowngrade was seen false and set again the image is applied", decision, err)
	}
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	setBrokerCondition(cluster, metav1.ConditionTrue)
	boom := errors.New("boom")
	wrapReconciler(t, r, failOn(boom, "list", "UnstructuredList"))
	if _, err := r.settleProxyTLS(ctx, cluster, nil, ""); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	if err := r.removeFloorsOutside(ctx, cluster, "elsewhere"); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	wrapReconciler(t, r, failOn(boom, "get", "Unstructured"))
	if err := r.removeFloorsOutside(ctx, cluster, "elsewhere"); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	if err := r.deleteProxyService(ctx, cluster, lfsProxyName(cluster)); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	if err := r.removeProxyOutside(ctx, cluster, ""); !errors.Is(err, boom) {
		t.Fatal(err)
	}
}

func TestDowngradeTrustNeedsAnArmedFloor(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster, ns := gateCluster("px")
	cluster.Spec.Proxy.TLS.PQ = kafscalev1.ProxyTLSPQSpec{Profile: authn.TLSProfileStrict}
	c, _, r := plainReconciler(t, cluster, nil, ns)
	if trusted, err := r.downgradeTrusted(ctx, cluster); err != nil || trusted {
		t.Fatal("without allowDowngrade nothing is trusted", trusted, err)
	}
	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, lfsProxyImage, false); err != nil {
		t.Fatal(err)
	}
	cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = true
	if trusted, _ := r.downgradeTrusted(ctx, cluster); trusted {
		t.Fatal("a floor that never saw allowDowngrade false is not armed")
	}
	deleting := cluster.DeepCopy()
	deleting.DeletionTimestamp = &metav1.Time{}
	if trusted, _ := r.downgradeTrusted(ctx, deleting); !trusted {
		t.Fatal("an admitted delete of the cluster removes its floors")
	}
	t.Setenv(proxyTLSGuardEnv, "false")
	if !downgradeTrustedWith(cluster, false, false) {
		t.Fatal("without a guarded floor allowDowngrade alone decides")
	}
	t.Setenv(proxyTLSGuardEnv, "true")
	other := newProxyTLSFloorIn("old", cluster)
	fillProxyTLSFloor(other, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, lfsProxyImage)
	markDowngradeArmed(other, true)
	if err := c.Create(ctx, other); err != nil {
		t.Fatal(err)
	}
	if armed, _ := r.downgradeArmed(ctx, cluster); armed {
		t.Fatal("the floor of the current namespace decides")
	}
	moved := cluster.DeepCopy()
	moved.Spec.LfsProxy.Namespace = "new"
	if armed, _ := r.downgradeArmed(ctx, moved); armed {
		t.Fatal("a floor whose name does not match its namespace does not carry consent")
	}
	cluster.Spec.Proxy.TLS.PQ.Profile = "bogus"
	if _, err := r.settleProxyTLS(ctx, cluster, nil, ""); err == nil {
		t.Fatal("an invalid profile fails")
	}
	cluster.Spec.Proxy.TLS.PQ.Profile = authn.TLSProfileStrict
	boom := errors.New("boom")
	lists := 0
	wrapReconciler(t, r, &interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if _, ok := list.(*unstructured.UnstructuredList); ok {
			if lists++; lists == 2 {
				return boom
			}
		}
		return c.List(ctx, list, opts...)
	}})
	if _, err := r.settleProxyTLS(ctx, cluster, nil, ""); !errors.Is(err, boom) {
		t.Fatal("a floor read error after the policy is resolved surfaces", err)
	}
}

func TestAForeignFloorDoesNotArmADowngrade(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	t.Setenv(proxyOperatorReleaseEnv, "default.kafscale")
	cluster, ns := gateCluster("px")
	cluster.Spec.Proxy.TLS.PQ = kafscalev1.ProxyTLSPQSpec{Profile: authn.TLSProfileStrict, AllowDowngrade: true}
	c, _, r := plainReconciler(t, cluster, nil, ns)

	plant := func(name, image string, release bool) *unstructured.Unstructured {
		t.Helper()
		floor := newProxyTLSFloor(cluster)
		if name != "" {
			floor.SetName(name)
		}
		fillProxyTLSFloor(floor, cluster, authn.PQPolicy{Profile: authn.TLSProfileHybridCNSA}, image)
		markDowngradeArmed(floor, true)
		if !release {
			labels := floor.GetLabels()
			delete(labels, proxyOperatorReleaseLabel)
			floor.SetLabels(labels)
		}
		if err := c.Create(ctx, floor); err != nil {
			t.Fatal(err)
		}
		return floor
	}

	foreign := plant("px.tenant.demo.foreign", "registry.example/other:1", false)
	if armed, err := r.downgradeArmed(ctx, cluster); err != nil || armed {
		t.Fatal("a foreign armed floor does not arm the cluster when the own floor is missing", armed, err)
	}
	if trusted, _ := r.downgradeTrusted(ctx, cluster); trusted {
		t.Fatal("a planted floor must not make a downgrade trusted")
	}
	policy, image, err := r.proxyTLSFloorPolicy(ctx, cluster)
	if err != nil || policy != (authn.PQPolicy{}) || image != "" {
		t.Fatal("a floor without the release label is ignored for policy and image", policy, image, err)
	}
	if err := c.Delete(ctx, foreign); err != nil {
		t.Fatal(err)
	}

	own := plant("", "registry.example/other:1", false)
	if armed, err := r.downgradeArmed(ctx, cluster); err != nil || armed {
		t.Fatal("the own floor without the release label is not armed", armed, err)
	}
	policy, image, err = r.proxyTLSFloorPolicy(ctx, cluster)
	if err != nil || policy != (authn.PQPolicy{}) || image != "" {
		t.Fatal("the own floor without the release label is ignored for policy and image", policy, image, err)
	}
	if err := c.Delete(ctx, own); err != nil {
		t.Fatal(err)
	}

	labelled := plant("px.tenant.demo.foreign", "registry.example/other:1", true)
	if armed, err := r.downgradeArmed(ctx, cluster); err != nil || armed {
		t.Fatal("another release floor does not arm the cluster when the own floor is missing", armed, err)
	}
	policy, image, err = r.proxyTLSFloorPolicy(ctx, cluster)
	if err != nil || policy.Profile != authn.TLSProfileHybridCNSA || image != "" {
		t.Fatal("a release floor that is not the own floor may hold the policy, not the image", policy, image, err)
	}
	if err := c.Delete(ctx, labelled); err != nil {
		t.Fatal(err)
	}

	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, lfsProxyImage, true); err != nil {
		t.Fatal(err)
	}
	if armed, err := r.downgradeArmed(ctx, cluster); err != nil || !armed {
		t.Fatal("the own release floor can be armed", armed, err)
	}
	t.Setenv(proxyOperatorReleaseEnv, "")
	unlabelled := newProxyTLSFloorIn("other", cluster)
	if !operatorReleaseFloor(unlabelled) {
		t.Fatal("without a release env the operator cannot tell floors apart")
	}
}

func TestHeldProxyTLSChangesNamesTheFields(t *testing.T) {
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster := dedicated("demo", "tenant", "px")
	applied := authn.PQPolicy{Profile: authn.TLSProfileStrict, RequirePQ: true}
	cluster.Spec.Proxy.TLS.PQ = kafscalev1.ProxyTLSPQSpec{Profile: authn.TLSProfileHybridCNSA}
	cluster.Spec.LfsProxy.Image = "registry.example/other:1"
	got := heldProxyTLSChanges(cluster, applied, lfsProxyImage)
	for _, want := range []string{
		`spec.proxy.tls.pq.profile "hybrid-cnsa" (applied "pq-strict")`,
		`spec.proxy.tls.pq.requirePQ false (applied true)`,
		`spec.lfsProxy.image "registry.example/other:1" (applied "` + lfsProxyImage + `")`,
	} {
		if !strings.Contains(got, want) {
			t.Fatal(got, "missing", want)
		}
	}
	if strings.Contains(strings.ToLower(got), "secret") {
		t.Fatal("the message must not name secrets", got)
	}
	cluster.Spec.Proxy.TLS.PQ = kafscalev1.ProxyTLSPQSpec{Profile: applied.Profile, RequirePQ: true}
	cluster.Spec.LfsProxy.Image = lfsProxyImage
	if got := heldProxyTLSChanges(cluster, applied, lfsProxyImage); got != "the spec is weaker than the applied proxy TLS policy" {
		t.Fatal(got)
	}

	cluster.Spec.LfsProxy.Image = "registry.example/other:1"
	r := &ClusterReconciler{}
	r.setProxyTLSDowngradeCondition(cluster, proxyTLSDecision{policy: applied, image: lfsProxyImage, imageBlocked: true})
	condition := conditionOf(cluster, proxyTLSDowngradeBlockedCondition)
	if condition == nil || condition.Status != metav1.ConditionTrue || condition.Reason != proxyTLSDowngradeBlockedReason {
		t.Fatal(condition)
	}
	if !strings.Contains(condition.Message, `spec.lfsProxy.image "registry.example/other:1" (applied "`+lfsProxyImage+`")`) || !strings.Contains(condition.Message, "changes others wrote") {
		t.Fatal("a held image change must be visible before an admin sets allowDowngrade", condition.Message)
	}
	if strings.Contains(condition.Message, "spec.proxy.tls.pq.profile") || strings.Contains(strings.ToLower(condition.Message), "secret") {
		t.Fatal("the message must list only the fields that differ, and never secrets", condition.Message)
	}
}

func TestHeldProxyTLSMessagesStayShort(t *testing.T) {
	t.Setenv(proxyTLSGuardEnv, "true")
	guidance := "Set allowDowngrade to false, then set it to true again"
	longImage := "registry.example/" + strings.Repeat("x", 40000) + ":1"
	appliedImage := "registry.example/" + strings.Repeat("y", 40000) + ":9"
	cluster := dedicated("demo", "tenant", "px")
	cluster.Spec.Proxy.TLS.PQ = kafscalev1.ProxyTLSPQSpec{Profile: authn.TLSProfileHybridCNSA, AllowDowngrade: true}
	cluster.Spec.LfsProxy.Image = longImage
	applied := authn.PQPolicy{Profile: authn.TLSProfileStrict, RequirePQ: true}
	setBrokerCondition(cluster, metav1.ConditionFalse)
	cluster.Status.Conditions[0].Reason = brokerKeyRotationReason

	assertShort := func(name, message string) {
		t.Helper()
		if len([]rune(message)) > heldProxyTLSMessageLimit {
			t.Fatalf("%s is %d runes, want at most %d: %q", name, len([]rune(message)), heldProxyTLSMessageLimit, message)
		}
		if !strings.Contains(message, guidance) && !strings.Contains(message, "including changes others wrote") {
			t.Fatalf("%s lost the guidance: %q", name, message)
		}
		if strings.Contains(message, strings.Repeat("x", 200)) || strings.Contains(message, strings.Repeat("y", 200)) {
			t.Fatalf("%s did not shorten the image: %q", name, message)
		}
		if !strings.Contains(message, "...") {
			t.Fatalf("%s must end a long image with ...: %q", name, message)
		}
	}

	distrusted := heldDowngradeMessage(cluster, applied, appliedImage)
	assertShort("a distrusted hold", distrusted)
	if !strings.Contains(distrusted, brokerKeyRotationReason) || !strings.HasSuffix(distrusted, guidance) {
		t.Fatal("the distrust guidance must be intact at the end", distrusted)
	}

	cluster.Status.Conditions[0].Status = metav1.ConditionTrue
	armed := heldDowngradeMessage(cluster, applied, appliedImage)
	assertShort("a hold waiting for allowDowngrade", armed)
	if !strings.HasSuffix(armed, guidance) {
		t.Fatal("the toggle guidance must be intact at the end", armed)
	}

	r := &ClusterReconciler{Recorder: events.NewFakeRecorder(4)}
	r.setProxyTLSDowngradeCondition(cluster, proxyTLSDecision{policy: applied, image: appliedImage, blocked: true, imageBlocked: true})
	condition := conditionOf(cluster, proxyTLSDowngradeBlockedCondition)
	if condition == nil {
		t.Fatal("missing condition")
	}
	assertShort("the blocked condition", condition.Message)
	if !strings.HasSuffix(condition.Message, guidance) {
		t.Fatal(condition.Message)
	}

	cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = false
	r.setProxyTLSDowngradeCondition(cluster, proxyTLSDecision{policy: applied, image: appliedImage, imageBlocked: true})
	condition = conditionOf(cluster, proxyTLSDowngradeBlockedCondition)
	assertShort("the condition while allowDowngrade is false", condition.Message)
	if !strings.Contains(condition.Message, "including changes others wrote") || !strings.HasSuffix(condition.Message, "including changes others wrote") {
		t.Fatal(condition.Message)
	}

	recorder := r.Recorder.(*events.FakeRecorder)
	r.reportProxyTLSEvents(context.Background(), cluster, nil, "", applied, appliedImage, true, controllerutil.OperationResultNone)
	cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = true
	r.reportProxyTLSEvents(context.Background(), cluster, nil, "", applied, appliedImage, true, controllerutil.OperationResultNone)
	if got := drain(recorder); !strings.Contains(got, guidance) || strings.Contains(got, strings.Repeat("x", 200)) {
		t.Fatal("the Warning event must stay short and keep the guidance", got)
	}
	r.reportProxyImageEvents(context.Background(), cluster, proxyTLSDecision{image: appliedImage, imageBlocked: true}, true)
	got := drain(recorder)
	if !strings.Contains(got, "last applied image") || strings.Contains(got, strings.Repeat("x", 200)) || strings.Contains(got, strings.Repeat("y", 200)) {
		t.Fatal("the image-blocked event must shorten the image", got)
	}
	if ev := got; len([]rune(ev)) > heldProxyTLSMessageLimit {
		t.Fatalf("the image-blocked event is %d runes: %q", len([]rune(ev)), ev)
	}

	short := heldProxyTLSChanges(cluster, applied, lfsProxyImage)
	if !strings.Contains(short, `spec.lfsProxy.image "registry.example/`+strings.Repeat("x", 80)) || !strings.HasSuffix(shortenHeldValue(longImage), "...") || len([]rune(shortenHeldValue(longImage))) != heldProxyTLSValueLimit {
		t.Fatal("a long image is cut to 100 characters", shortenHeldValue(longImage), short)
	}
	if shortenHeldValue("short") != "short" {
		t.Fatal("a short value is left alone")
	}
}

func TestRetainedStrictFloorRequiresArmedConsentWithGuardOff(t *testing.T) {
	ctx := context.Background()
	for _, marker := range []string{"true", ""} {
		t.Run("guard-marker="+marker, func(t *testing.T) {
			t.Setenv(proxyTLSGuardEnv, "true")
			cluster := dedicated("retained", "tenant", "px")
			c, _, r := plainReconciler(t, cluster, nil)
			if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, lfsProxyImage, false); err != nil {
				t.Fatal(err)
			}
			floor := liveFloor(t, c, cluster)
			if marker == "" {
				annotations := floor.GetAnnotations()
				delete(annotations, proxyTLSGuardAnnotation)
				floor.SetAnnotations(annotations)
				if err := c.Update(ctx, floor); err != nil {
					t.Fatal(err)
				}
			}
			t.Setenv(proxyTLSGuardEnv, "false")
			cluster.Spec.Proxy.TLS.PQ.Profile = authn.TLSProfileHybridCNSA
			cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = true
			for range 2 {
				if err := r.prepareProxyTLSConsent(ctx, cluster); err != nil {
					t.Fatal(err)
				}
				if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
					t.Fatal(err)
				}
				if floorPolicy(t, c, cluster).Profile != authn.TLSProfileStrict {
					t.Fatal("an unarmed edit lowered the retained strict floor")
				}
				if trusted, err := r.downgradeTrusted(ctx, cluster); err != nil || trusted {
					t.Fatal("guard off bypassed armed consent", trusted, err)
				}
			}
			cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = false
			if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
				t.Fatal(err)
			}
			if armed, err := r.downgradeArmed(ctx, cluster); err != nil || !armed {
				t.Fatal("retained consent was not armed", armed, err)
			}
			cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = true
			if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
				t.Fatal(err)
			}
			if floorPolicy(t, c, cluster).Profile != authn.TLSProfileHybridCNSA {
				t.Fatal("armed approval did not lower the floor")
			}
			if err := r.finishProxyTLSDowngrade(ctx, cluster); err != nil {
				t.Fatal(err)
			}
			armed, pending, _, err := r.downgradeState(ctx, cluster)
			if err != nil || armed || pending {
				t.Fatal("retained consent was not consumed", armed, pending, err)
			}
		})
	}
}

func TestRetainedStrictFloorInPreviousNamespaceRequiresConsent(t *testing.T) {
	t.Setenv(proxyOperatorReleaseEnv, "test-release")
	t.Setenv(proxyTLSGuardEnv, "false")
	ctx := context.Background()
	cluster := dedicated("moved", "tenant", "px")
	current := newProxyTLSFloor(cluster)
	fillProxyTLSFloor(current, cluster, authn.PQPolicy{Profile: authn.TLSProfileHybridCNSA}, lfsProxyImage)
	old := newProxyTLSFloorIn("old-px", cluster)
	fillProxyTLSFloor(old, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, lfsProxyImage)
	_, _, r := plainReconciler(t, cluster, nil, current, old)
	cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = true
	if trusted, err := r.downgradeTrusted(ctx, cluster); err != nil || trusted {
		t.Fatal("an old namespace floor lost its consent requirement", trusted, err)
	}
	cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = false
	if err := r.prepareProxyTLSConsent(ctx, cluster); err != nil {
		t.Fatal(err)
	}
	if armed, err := r.downgradeArmed(ctx, cluster); err != nil || !armed {
		t.Fatal("retained policy could not arm the current floor", armed, err)
	}
}

func TestRetainedConsentReadErrorsPreventApproval(t *testing.T) {
	t.Setenv(proxyTLSGuardEnv, "false")
	ctx := context.Background()
	boom := errors.New("retained floor lookup unavailable")
	fail := false
	cluster := dedicated("lookup", "tenant", "px")
	_, _, r := plainReconciler(t, cluster, &interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if fail && list.GetObjectKind().GroupVersionKind() == proxyTLSFloorListGVK {
			return boom
		}
		return c.List(ctx, list, opts...)
	}})
	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{Profile: authn.TLSProfileHybridCNSA}, lfsProxyImage, false); err != nil {
		t.Fatal(err)
	}
	fail = true
	cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = true
	if trusted, err := r.downgradeTrusted(ctx, cluster); !errors.Is(err, boom) || trusted {
		t.Fatal("an unreadable retained policy allowed approval", trusted, err)
	}
	if err := r.prepareProxyTLSConsent(ctx, cluster); !errors.Is(err, boom) {
		t.Fatal("an unreadable retained policy prepared approval", err)
	}
}

func TestRetainedPodPolicyRequiresConsentForObservationFloor(t *testing.T) {
	t.Setenv(proxyTLSGuardEnv, "false")
	t.Setenv(proxyOperatorReleaseEnv, "test-release")
	t.Setenv(proxyTLSPodPolicyEnv, "retained-pod")
	cluster := dedicated("observe", "tenant", "px")
	floor := newProxyTLSFloor(cluster)
	fillProxyTLSFloor(floor, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, lfsProxyImage)
	annotations := floor.GetAnnotations()
	annotations[proxyTLSGuardAnnotation] = "false"
	floor.SetAnnotations(annotations)
	policy := &unstructured.Unstructured{}
	policy.SetAPIVersion("admissionregistration.k8s.io/v1")
	policy.SetKind("ValidatingAdmissionPolicy")
	policy.SetName("retained-pod")
	c, _, r := plainReconciler(t, cluster, nil, floor, policy)
	cluster.Spec.Proxy.TLS.PQ.Profile = authn.TLSProfileHybridCNSA
	cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = true
	if err := r.reconcileLfsProxyDeployment(context.Background(), cluster, nil); err != nil {
		t.Fatal(err)
	}
	if floorPolicy(t, c, cluster).Profile != authn.TLSProfileStrict {
		t.Fatal("an observation marker bypassed retained admission consent")
	}
}
