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
	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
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

func pqReconciler(t *testing.T, cluster *kafscalev1.KafscaleCluster) (client.Client, *events.FakeRecorder, *ClusterReconciler) {
	t.Helper()
	scheme := testScheme(t)
	acl := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "acl", Namespace: cluster.Namespace}, Data: map[string][]byte{"acl.json": []byte(`{"default_policy":"deny"}`)}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(cluster).WithObjects(cluster.DeepCopy(), acl).Build()
	recorder := events.NewFakeRecorder(10)
	return c, recorder, &ClusterReconciler{Client: c, Scheme: scheme, Recorder: recorder}
}

func floorPolicy(t *testing.T, c client.Client, cluster *kafscalev1.KafscaleCluster) authn.PQPolicy {
	t.Helper()
	floor := newProxyTLSFloor(cluster)
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(floor), floor); err != nil {
		t.Fatal(err)
	}
	policy, err := proxyTLSFloorSpecPolicy(floor)
	if err != nil {
		t.Fatal(err)
	}
	if floor.GetOwnerReferences() != nil {
		t.Fatal("the floor must not be owned by the cluster")
	}
	return policy
}

func TestProxyTLSPolicyReconcileRestoresManualEdits(t *testing.T) {
	ctx := context.Background()
	cluster := pqCluster(authn.TLSProfileStrict, true)
	c, recorder, r := pqReconciler(t, cluster)
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	deployment, env := proxyEnv(t, c, cluster)
	if envValue(env, authn.TLSProfileEnv) != authn.TLSProfileStrict || envValue(env, authn.TLSRequirePQEnv) != "true" {
		t.Fatal("policy not rendered", env)
	}
	if deployment.Annotations[proxyTLSPolicyAnnotation] != proxyTLSPolicyAnnotationValue(authn.PQPolicy{Profile: authn.TLSProfileStrict, RequirePQ: true}) {
		t.Fatal("policy annotation missing", deployment.Annotations)
	}
	if floorPolicy(t, c, cluster).Profile != authn.TLSProfileStrict {
		t.Fatal("floor not written")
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
	if event := nextEvent(t, recorder); !strings.Contains(event, "Warning "+proxyTLSRestoreReason) {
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
	if floorPolicy(t, c, cluster).Profile != authn.TLSProfileHybridCNSA {
		t.Fatal("floor not lowered after an allowed downgrade")
	}
	floor := newProxyTLSFloor(cluster)
	if err := c.Get(ctx, client.ObjectKeyFromObject(floor), floor); err != nil {
		t.Fatal(err)
	}
	if _, open := floor.GetAnnotations()[proxyTLSAllowDowngradeAnnotation]; open || floor.GetLabels()["app"] != proxyTLSFloorApp {
		t.Fatal("a lowered floor must carry the label and no open allow annotation", floor.GetAnnotations(), floor.GetLabels())
	}
	if image, _, _ := unstructured.NestedString(floor.Object, "spec", "image"); image != lfsProxyImage {
		t.Fatal("floor image missing", image)
	}
	if ports, _, _ := unstructured.NestedStringSlice(floor.Object, "spec", "ports"); len(ports) == 0 {
		t.Fatal("floor ports missing")
	}
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(floor), floor); err != nil {
		t.Fatal(err)
	}
	if _, ok := floor.GetAnnotations()[proxyTLSAllowDowngradeAnnotation]; ok {
		t.Fatal("allow annotation kept after the floor was lowered")
	}
}

func TestProxyTLSPolicyRefusesDowngrade(t *testing.T) {
	ctx := context.Background()
	cluster := pqCluster(authn.TLSProfileStrict, true)
	c, recorder, r := pqReconciler(t, cluster)
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	cluster.Spec.Proxy.TLS.PQ = kafscalev1.ProxyTLSPQSpec{Profile: authn.TLSProfileHybridCNSA}
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	_, env := proxyEnv(t, c, cluster)
	if envValue(env, authn.TLSProfileEnv) != authn.TLSProfileStrict || envValue(env, authn.TLSRequirePQEnv) != "true" {
		t.Fatal("weaker spec applied without allowDowngrade", env)
	}
	if floorPolicy(t, c, cluster).Profile != authn.TLSProfileStrict {
		t.Fatal("floor lowered without allowDowngrade")
	}
	if event := nextEvent(t, recorder); !strings.Contains(event, "Warning "+proxyTLSDowngradeBlockedReason) {
		t.Fatal(event)
	}
	cond := meta.FindStatusCondition(cluster.Status.Conditions, proxyTLSDowngradeBlockedCondition)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != proxyTLSDowngradeBlockedReason {
		t.Fatal("blocked condition not set", cond)
	}
	for range 3 {
		if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
			t.Fatal(err)
		}
	}
	if len(recorder.Events) != 0 {
		t.Fatal("blocked event repeated while the condition stayed true", len(recorder.Events))
	}
}

func TestProxyTLSPolicyFloorSurvivesRecreate(t *testing.T) {
	ctx := context.Background()
	cluster := pqCluster(authn.TLSProfileStrict, true)
	c, recorder, r := pqReconciler(t, cluster)
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	deployment, _ := proxyEnv(t, c, cluster)
	if err := c.Delete(ctx, deployment); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, cluster); err != nil {
		t.Fatal(err)
	}
	weaker := pqCluster("", false)
	enabled := true
	weaker.Spec.LfsProxy.HTTP.Enabled = &enabled
	if err := c.Create(ctx, weaker); err != nil {
		t.Fatal(err)
	}
	if err := r.reconcileLfsProxyDeployment(ctx, weaker, nil); err != nil {
		t.Fatal(err)
	}
	_, env := proxyEnv(t, c, weaker)
	if envValue(env, authn.TLSProfileEnv) != authn.TLSProfileStrict || envValue(env, authn.TLSRequirePQEnv) != "true" {
		t.Fatal("recreate dropped the floor", env)
	}
	if envValue(env, "KAFSCALE_LFS_PROXY_HTTP_TLS_ENABLED") != "true" {
		t.Fatal("held policy applied without LFS HTTP TLS, the proxy would refuse to start", env)
	}
	if event := nextEvent(t, recorder); !strings.Contains(event, "Warning "+proxyTLSDowngradeBlockedReason) {
		t.Fatal(event)
	}
	cond := meta.FindStatusCondition(weaker.Status.Conditions, proxyTLSDowngradeBlockedCondition)
	if cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatal("blocked condition missing after recreate", cond)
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
		if tc.next.WeakerThan(tc.current) != tc.weaker {
			t.Fatal(tc)
		}
	}
}

func TestProxyTLSPolicyHelpers(t *testing.T) {
	ctx := context.Background()
	long := func(tail string) *kafscalev1.KafscaleCluster {
		return &kafscalev1.KafscaleCluster{ObjectMeta: metav1.ObjectMeta{Name: strings.Repeat("n", 80) + tail}}
	}
	first, second := proxyTLSFloorName(long("a")), proxyTLSFloorName(long("b"))
	if len(first) > 253 || strings.HasSuffix(first, "-") || first == second {
		t.Fatal("long cluster names share or overflow the floor name", first, second)
	}
	if label := proxyTLSFloorLabel(long("a")); len(label) > 63 || label == proxyTLSFloorLabel(long("b")) || len(validation.IsValidLabelValue(label)) != 0 {
		t.Fatal("invalid floor label", label)
	}
	if proxyTLSFloorName(pqCluster("", false)) != pqCluster("", false).Namespace+"."+pqCluster("", false).Namespace+".pq" {
		t.Fatal("short floor names must not change")
	}
	for _, value := range []string{"", "no-equals", "profile=pq-strict,other=1", "profile=cnsa2,requirePQ=false"} {
		if _, ok := parseProxyTLSPolicyAnnotation(value); ok {
			t.Fatal("accepted", value)
		}
	}
	policy, ok := parseProxyTLSPolicyAnnotation("profile=hybrid-cnsa,requirePQ=true")
	if !ok || policy.Profile != authn.TLSProfileHybridCNSA || !policy.RequirePQ {
		t.Fatal(policy, ok)
	}

	scheme := testScheme(t)
	cluster := pqCluster(authn.TLSProfileStrict, true)
	c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(_ context.Context, _ client.WithWatch, _ client.ObjectKey, _ client.Object, _ ...client.GetOption) error {
			return errors.New("get failed")
		},
		List: func(_ context.Context, _ client.WithWatch, _ client.ObjectList, _ ...client.ListOption) error {
			return errors.New("list failed")
		},
	}).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme}
	if _, _, err := r.proxyTLSFloorPolicy(ctx, cluster); err == nil {
		t.Fatal("floor get error ignored")
	}
	if _, _, _, err := r.resolveProxyTLSPolicy(ctx, cluster, nil, "", false); err == nil {
		t.Fatal("resolve ignored floor get error")
	}

	broken := newProxyTLSFloor(cluster)
	fillProxyTLSFloor(broken, cluster, authn.PQPolicy{}, "img")
	_ = unstructured.SetNestedField(broken.Object, "cnsa2", "spec", "profile")
	_ = unstructured.SetNestedField(broken.Object, true, "spec", "requirePQ")
	c = fake.NewClientBuilder().WithScheme(scheme).WithObjects(broken).Build()
	r = &ClusterReconciler{Client: c, Scheme: scheme}
	if _, _, err := r.proxyTLSFloorPolicy(ctx, cluster); err == nil {
		t.Fatal("invalid floor accepted")
	}
}

func TestProxyTLSLiveAndSettleHelpers(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	cluster := pqCluster(authn.TLSProfileStrict, true)
	key := metav1.ObjectMeta{Name: "live", Namespace: cluster.Namespace}

	failing := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(_ context.Context, _ client.WithWatch, _ client.ObjectKey, _ client.Object, _ ...client.GetOption) error {
			return errors.New("get failed")
		},
	}).Build()
	r := &ClusterReconciler{Client: failing, Scheme: scheme}
	if _, _, err := r.loadLiveProxyTLS(ctx, &appsv1.Deployment{ObjectMeta: key}); err == nil {
		t.Fatal("deployment get error ignored")
	}
	if _, err := r.settleProxyTLS(ctx, cluster, nil, ""); err == nil {
		t.Fatal("settle ignored resolve error")
	}

	empty := &appsv1.Deployment{ObjectMeta: key}
	r = &ClusterReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(empty.DeepCopy()).Build(), Scheme: scheme}
	env, ann, err := r.loadLiveProxyTLS(ctx, &appsv1.Deployment{ObjectMeta: key})
	if err != nil || env != nil || ann != "" {
		t.Fatal(env, ann, err)
	}

	running := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, Annotations: map[string]string{proxyTLSPolicyAnnotation: "profile=pq-strict,requirePQ=true"}}}
	running.Spec.Template.Spec.Containers = []corev1.Container{{Name: "proxy", Env: []corev1.EnvVar{{Name: "A", Value: "1"}}}}
	r = &ClusterReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(running).Build(), Scheme: scheme}
	env, ann, err = r.loadLiveProxyTLS(ctx, &appsv1.Deployment{ObjectMeta: key})
	if err != nil || len(env) != 1 || ann != "profile=pq-strict,requirePQ=true" {
		t.Fatal(env, ann, err)
	}

	missing := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "gone", Namespace: key.Namespace, Labels: map[string]string{"x": "y"}}}
	if _, _, err := r.loadLiveProxyTLS(ctx, missing); err != nil || missing.Name != "gone" || len(missing.Labels) != 0 {
		t.Fatal("missing deployment must be reset to its key", missing, err)
	}

	cluster = pqCluster(authn.TLSProfileStrict, true)
	c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ client.WithWatch, _ client.Object, _ ...client.CreateOption) error {
			return errors.New("create failed")
		},
	}).Build()
	r = &ClusterReconciler{Client: c, Scheme: scheme}
	if _, err := r.settleProxyTLS(ctx, cluster, nil, ""); err == nil {
		t.Fatal("settle ignored floor write error")
	}
}

func TestProxyTLSFloorTwoStepLowering(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	cluster := pqCluster(authn.TLSProfileStrict, true)
	var writes []string
	c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			profile, _, _ := unstructured.NestedString(obj.(*unstructured.Unstructured).Object, "spec", "profile")
			writes = append(writes, profile+"/"+obj.GetAnnotations()[proxyTLSAllowDowngradeAnnotation])
			return cl.Update(ctx, obj, opts...)
		},
	}).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme}
	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict, RequirePQ: true}, lfsProxyImage, false); err != nil {
		t.Fatal(err)
	}
	if len(writes) != 0 {
		t.Fatal("create must not update", writes)
	}
	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict, RequirePQ: true}, lfsProxyImage, false); err != nil || len(writes) != 0 {
		t.Fatal("an unchanged floor must not be written", err, writes)
	}
	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{Profile: authn.TLSProfileHybridCNSA}, lfsProxyImage, false); err != nil {
		t.Fatal(err)
	}
	if len(writes) != 2 || writes[0] != "pq-strict/true" || writes[1] != "hybrid-cnsa/" {
		t.Fatal("lowering must annotate first, then lower and clear the annotation in one write", writes)
	}
	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{Profile: authn.TLSProfileHybridCNSA}, lfsProxyImage, false); err != nil || len(writes) != 2 {
		t.Fatal("nothing is left to clear on the next apply", err, writes)
	}
	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, lfsProxyImage, false); err != nil || len(writes) != 3 {
		t.Fatal("raising must be a single write", err, writes)
	}
}

func TestProxyTLSFloorEdgeCases(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	cluster := pqCluster("", false)

	r := &ClusterReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).Build(), Scheme: scheme}
	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{}, lfsProxyImage, false); err != nil {
		t.Fatal(err)
	}
	if floor, err := r.loadProxyTLSFloor(ctx, cluster); err != nil || floor != nil {
		t.Fatal("an empty policy must not create a floor", floor, err)
	}

	noKind := &meta.NoKindMatchError{GroupKind: proxyTLSFloorGVK.GroupKind()}
	missing := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return noKind
		},
		Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
			return noKind
		},
	}).Build()
	r = &ClusterReconciler{Client: missing, Scheme: scheme}
	if policy, _, err := r.proxyTLSFloorPolicy(ctx, cluster); err != nil || policy.Enforced() {
		t.Fatal("a missing CRD must read as no floor", policy, err)
	}
	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{}, lfsProxyImage, false); err != nil {
		t.Fatal("an empty policy needs no CRD", err)
	}
	if err := r.applyProxyTLSFloor(ctx, pqCluster(authn.TLSProfileStrict, true), authn.PQPolicy{Profile: authn.TLSProfileStrict}, lfsProxyImage, false); err != nil {
		t.Fatal("with the guard off a policy needs no CRD", err)
	}
	t.Setenv(proxyTLSGuardEnv, "true")
	if err := r.applyProxyTLSFloor(ctx, pqCluster(authn.TLSProfileStrict, true), authn.PQPolicy{Profile: authn.TLSProfileStrict}, lfsProxyImage, false); err == nil || !strings.Contains(err.Error(), "not installed") {
		t.Fatal("a policy without the CRD must say how to fix it", err)
	}

	failing := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return errors.New("get failed")
		},
	}).Build()
	r = &ClusterReconciler{Client: failing, Scheme: scheme}
	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{}, lfsProxyImage, false); err == nil {
		t.Fatal("floor get error ignored")
	}

	stored := newProxyTLSFloor(cluster)
	_ = unstructured.SetNestedField(stored.Object, "cnsa2", "spec", "profile")
	_ = unstructured.SetNestedField(stored.Object, false, "spec", "requirePQ")
	r = &ClusterReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(stored).Build(), Scheme: scheme}
	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{}, lfsProxyImage, false); err == nil {
		t.Fatal("an invalid stored floor must be refused")
	}

	strong := newProxyTLSFloor(cluster)
	_ = unstructured.SetNestedField(strong.Object, authn.TLSProfileStrict, "spec", "profile")
	_ = unstructured.SetNestedField(strong.Object, true, "spec", "requirePQ")
	updateFails := func(failAt int) *ClusterReconciler {
		calls := 0
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(strong.DeepCopy()).WithInterceptorFuncs(interceptor.Funcs{
			Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				calls++
				if calls == failAt {
					return errors.New("update failed")
				}
				return cl.Update(ctx, obj, opts...)
			},
		}).Build()
		return &ClusterReconciler{Client: c, Scheme: scheme}
	}
	for _, failAt := range []int{1, 2} {
		if err := updateFails(failAt).applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{}, lfsProxyImage, false); err == nil {
			t.Fatal("update error ignored", failAt)
		}
	}
}

func TestLFSProxyFloorFields(t *testing.T) {
	cluster := pqCluster(authn.TLSProfileStrict, true)
	if got := lfsProxyImageFor(cluster); got != lfsProxyImage {
		t.Fatal(got)
	}
	cluster.Spec.LfsProxy.Image = " ghcr.io/example/proxy:v1 "
	if got := lfsProxyImageFor(cluster); got != "ghcr.io/example/proxy:v1" {
		t.Fatal(got)
	}
	port, httpPort, metricsPort := int32(9192), int32(8181), int32(9199)
	enabled, disabled := true, false
	cluster.Spec.LfsProxy.Service.Port = &port
	cluster.Spec.LfsProxy.HTTP.Enabled = &enabled
	cluster.Spec.LfsProxy.HTTP.Port = &httpPort
	cluster.Spec.LfsProxy.Metrics.Port = &metricsPort
	if got := strings.Join(lfsProxyTargetPorts(cluster), ","); got != "9192,8181,9199" {
		t.Fatal(got)
	}
	cluster.Spec.LfsProxy.HTTP.Enabled = &disabled
	cluster.Spec.LfsProxy.Metrics.Enabled = &disabled
	if got := strings.Join(lfsProxyTargetPorts(cluster), ","); got != "9192" {
		t.Fatal(got)
	}
}
