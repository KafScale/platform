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
	cm := &corev1.ConfigMap{}
	assertFound(t, c, cm, cluster.Namespace, proxyTLSFloorName(cluster))
	policy, err := authn.ParsePQPolicy(cm.Data["profile"], cm.Data["requirePQ"])
	if err != nil {
		t.Fatal(err)
	}
	if cm.OwnerReferences != nil {
		t.Fatal("floor ConfigMap must not be owned by the cluster")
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
	floor := &corev1.ConfigMap{}
	assertFound(t, c, floor, cluster.Namespace, proxyTLSFloorName(cluster))
	if floor.Annotations[proxyTLSAllowDowngradeAnnotation] != "true" || floor.Labels["app"] != proxyTLSFloorApp {
		t.Fatal("lowered floor missing the allow annotation or label", floor.Annotations, floor.Labels)
	}
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	assertFound(t, c, floor, cluster.Namespace, proxyTLSFloorName(cluster))
	if _, ok := floor.Annotations[proxyTLSAllowDowngradeAnnotation]; ok {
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
		if proxyTLSWeaker(tc.next, tc.current) != tc.weaker {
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
	if len(first) > 63 || strings.HasSuffix(first, "-") || first == second {
		t.Fatal("long cluster names share or overflow the floor name", first, second)
	}
	if label := proxyTLSFloorLabel(long("a")); len(label) > 63 || label == proxyTLSFloorLabel(long("b")) || len(validation.IsValidLabelValue(label)) != 0 {
		t.Fatal("invalid floor label", label)
	}
	if proxyTLSFloorName(pqCluster("", false)) != "kafscale-pq-proxy-tls-floor" {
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
	}).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme}
	if _, err := r.proxyTLSFloorPolicy(ctx, cluster); err == nil {
		t.Fatal("floor get error ignored")
	}
	if _, _, err := r.resolveProxyTLSPolicy(ctx, cluster, nil, ""); err == nil {
		t.Fatal("resolve ignored floor get error")
	}

	broken := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: proxyTLSFloorName(cluster), Namespace: cluster.Namespace}, Data: map[string]string{"profile": "cnsa2", "requirePQ": "true"}}
	c = fake.NewClientBuilder().WithScheme(scheme).WithObjects(broken).Build()
	r = &ClusterReconciler{Client: c, Scheme: scheme}
	if _, err := r.proxyTLSFloorPolicy(ctx, cluster); err == nil {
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
	if _, _, err := r.settleProxyTLS(ctx, cluster, nil, ""); err == nil {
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
	if _, _, err := r.settleProxyTLS(ctx, cluster, nil, ""); err == nil {
		t.Fatal("settle ignored floor write error")
	}
}
