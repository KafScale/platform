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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestSharedNamespaceHoldsThePolicyBackVisibly(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster := pqCluster("", false)
	proxyNS := namespaceObject("px", map[string]string{proxyForAnnotation: cluster.Namespace + "/" + cluster.Name})
	acl := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "acl", Namespace: "px"}, Data: map[string][]byte{"acl.json": []byte(`{"default_policy":"deny"}`)}}
	c, _, r := plainReconciler(t, cluster, nil, proxyNS, acl)
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	old := newProxyTLSFloorIn(cluster.Namespace, cluster)
	if err := c.Get(ctx, client.ObjectKeyFromObject(old), old); err != nil {
		t.Fatal("the guard writes an inactive floor for the shared proxy", err)
	}
	if applied := conditionOf(cluster, proxyTLSDowngradeBlockedCondition); applied == nil || applied.Reason != "ProxyTLSPolicyApplied" {
		t.Fatal("no policy is applied as no policy", applied)
	}
	cluster.Spec.Proxy.TLS.PQ = kafscalev1.ProxyTLSPQSpec{Profile: authn.TLSProfileStrict, RequirePQ: true}
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	gate := conditionOf(cluster, proxyNamespaceCondition)
	if gate == nil || gate.Status != metav1.ConditionFalse {
		t.Fatal("a shared namespace must not pass the gate", gate)
	}
	held := conditionOf(cluster, proxyTLSDowngradeBlockedCondition)
	if held == nil || held.Status != metav1.ConditionFalse || held.Reason != proxyTLSHeldBackReason {
		t.Fatal("the policy condition must not claim the policy is applied", held)
	}
	for _, want := range []string{`profile "` + authn.TLSProfileStrict + `" require_pq=true is not applied`, proxyNamespaceCondition, gate.Reason, gate.Message} {
		if !strings.Contains(held.Message, want) {
			t.Fatal("the held back message must name", want, held.Message)
		}
	}
	cluster.Spec.LfsProxy.Namespace = "px"
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	if applied := conditionOf(cluster, proxyTLSDowngradeBlockedCondition); applied == nil || applied.Reason != "ProxyTLSPolicyApplied" || !strings.Contains(applied.Message, `profile "`+authn.TLSProfileStrict+`" require_pq=true`) {
		t.Fatal("a dedicated namespace applies the policy", applied)
	}
	if gate := conditionOf(cluster, proxyNamespaceCondition); gate == nil || gate.Status != metav1.ConditionTrue {
		t.Fatal("the dedicated namespace passes the gate", gate)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(old), old); !apierrors.IsNotFound(err) {
		t.Fatal("the inactive floor of the shared namespace must go after the move", err)
	}
	moved := newProxyTLSFloorIn("px", cluster)
	if err := c.Get(ctx, client.ObjectKeyFromObject(moved), moved); err != nil {
		t.Fatal(err)
	}
	if policy, err := proxyTLSFloorSpecPolicy(moved); err != nil || policy != (authn.PQPolicy{Profile: authn.TLSProfileStrict, RequirePQ: true}) {
		t.Fatal("the new floor must hold the policy", policy, err)
	}
}

func TestStageBInTheDocumentedOrder(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster := pqCluster("", false)
	proxyNS := namespaceObject("px", map[string]string{proxyForAnnotation: cluster.Namespace + "/" + cluster.Name})
	acl := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "acl", Namespace: "px"}, Data: map[string][]byte{"acl.json": []byte(`{"default_policy":"deny"}`)}}
	c, _, r := plainReconciler(t, cluster, nil, proxyNS, acl)
	reconcile := func() {
		t.Helper()
		if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
			t.Fatal(err)
		}
	}
	reconcile()
	if applied := conditionOf(cluster, proxyTLSDowngradeBlockedCondition); applied == nil || applied.Reason != "ProxyTLSPolicyApplied" || !strings.Contains(applied.Message, `profile "" require_pq=false`) {
		t.Fatal("with the guard on and no policy set, the shared proxy keeps running with no policy", applied)
	}
	if gate := conditionOf(cluster, proxyNamespaceCondition); gate != nil {
		t.Fatal("without a policy the namespace check does not run yet", gate)
	}
	old := newProxyTLSFloorIn(cluster.Namespace, cluster)
	if err := c.Get(ctx, client.ObjectKeyFromObject(old), old); err != nil {
		t.Fatal("the guard writes an inactive floor for the shared proxy", err)
	}
	cluster.Spec.LfsProxy.Namespace = "px"
	reconcile()
	if applied := conditionOf(cluster, proxyTLSDowngradeBlockedCondition); applied == nil || applied.Reason != "ProxyTLSPolicyApplied" {
		t.Fatal("the moved proxy runs with no policy yet", applied)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(old), old); !apierrors.IsNotFound(err) {
		t.Fatal("the inactive floor of the shared namespace goes with the move", err)
	}
	cluster.Spec.Proxy.TLS.PQ = kafscalev1.ProxyTLSPQSpec{Profile: authn.TLSProfileStrict, RequirePQ: true}
	reconcile()
	if gate := conditionOf(cluster, proxyNamespaceCondition); gate == nil || gate.Status != metav1.ConditionTrue {
		t.Fatal("the dedicated namespace passes the gate", gate)
	}
	if applied := conditionOf(cluster, proxyTLSDowngradeBlockedCondition); applied == nil || applied.Reason != "ProxyTLSPolicyApplied" || !strings.Contains(applied.Message, `profile "`+authn.TLSProfileStrict+`" require_pq=true`) {
		t.Fatal("the policy set after the move is applied", applied)
	}
	moved := newProxyTLSFloorIn("px", cluster)
	if err := c.Get(ctx, client.ObjectKeyFromObject(moved), moved); err != nil {
		t.Fatal(err)
	}
	if policy, err := proxyTLSFloorSpecPolicy(moved); err != nil || policy != (authn.PQPolicy{Profile: authn.TLSProfileStrict, RequirePQ: true}) {
		t.Fatal("the new floor holds the policy", policy, err)
	}
}

func TestHoldBackWithoutAGateCondition(t *testing.T) {
	cluster := pqCluster(authn.TLSProfileStrict, false)
	holdBackProxyTLSCondition(cluster)
	if held := conditionOf(cluster, proxyTLSDowngradeBlockedCondition); held == nil || held.Reason != proxyTLSHeldBackReason {
		t.Fatal(held)
	}
}

func TestGuardOffKeepsStrictProxyRollable(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster := dedicated("demo", "tenant", "px")
	cluster.Spec.Proxy.TLS.PQ.RequirePQ = true
	c, _, r := plainReconciler(t, cluster, nil)
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	floor := liveFloor(t, c, cluster)
	annotations := floor.GetAnnotations()
	delete(annotations, proxyTLSGuardAnnotation)
	floor.SetAnnotations(annotations)
	if err := c.Update(ctx, floor); err != nil {
		t.Fatal(err)
	}
	t.Setenv(proxyTLSGuardEnv, "false")
	image := "ghcr.io/kafscale/kafscale-proxy:v2.3.1"
	t.Setenv(proxyTLSAllowedImagesEnv, image)
	cluster.Spec.LfsProxy.Image = image
	cluster.Spec.Security.TLSSecretRef = "tls-rotated"
	replicas := int32(3)
	cluster.Spec.LfsProxy.Replicas = &replicas
	for _, recreate := range []bool{false, true} {
		deployment := &appsv1.Deployment{}
		key := client.ObjectKey{Namespace: "px", Name: lfsProxyName(cluster)}
		if recreate {
			if err := c.Get(ctx, key, deployment); err != nil {
				t.Fatal(err)
			}
			if err := c.Delete(ctx, deployment); err != nil {
				t.Fatal(err)
			}
		}
		if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(ctx, key, deployment); err != nil {
			t.Fatal(err)
		}
		container := deployment.Spec.Template.Spec.Containers[0]
		if envValue(container.Env, authn.TLSGuardEnv) != "true" || envValue(container.Env, authn.TLSProfileEnv) != authn.TLSProfileStrict || container.Image != image || *deployment.Spec.Replicas != replicas {
			t.Fatal("retained strict floor produced an unrollable proxy", recreate, deployment.Spec.Template)
		}
		if floorPolicy(t, c, cluster).Profile != authn.TLSProfileStrict {
			t.Fatal("guard off lowered the floor")
		}
	}
}

func TestObservationFloorRetainsGuardOnlyAfterEnablement(t *testing.T) {
	t.Setenv(proxyTLSGuardEnv, "false")
	cluster := dedicated("observe", "tenant", "px")
	c, _, r := plainReconciler(t, cluster, nil)
	for range 2 {
		if err := r.reconcileLfsProxyDeployment(context.Background(), cluster, nil); err != nil {
			t.Fatal(err)
		}
		var deployment appsv1.Deployment
		if err := c.Get(context.Background(), client.ObjectKey{Namespace: "px", Name: lfsProxyName(cluster)}, &deployment); err != nil {
			t.Fatal(err)
		}
		if envValue(deployment.Spec.Template.Spec.Containers[0].Env, authn.TLSGuardEnv) != "" {
			t.Fatal("an observation floor enabled rejection without the guard")
		}
	}
	for _, enabled := range []string{"true", "false"} {
		t.Setenv(proxyTLSGuardEnv, enabled)
		if err := r.reconcileLfsProxyDeployment(context.Background(), cluster, nil); err != nil {
			t.Fatal(err)
		}
		var deployment appsv1.Deployment
		if err := c.Get(context.Background(), client.ObjectKey{Namespace: "px", Name: lfsProxyName(cluster)}, &deployment); err != nil {
			t.Fatal(err)
		}
		if envValue(deployment.Spec.Template.Spec.Containers[0].Env, authn.TLSGuardEnv) != "true" {
			t.Fatal("guard enablement was not retained", enabled)
		}
	}
}

func TestRetainedGuardReadFailuresPreventUnsafeWrites(t *testing.T) {
	t.Setenv(proxyTLSGuardEnv, "false")
	boom := errors.New("floor read denied")
	cluster := dedicated("demo", "tenant", "px")
	calls := 0
	c, _, r := plainReconciler(t, cluster, &interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if list.GetObjectKind().GroupVersionKind() == proxyTLSFloorListGVK {
			calls++
			if calls == 4 {
				return boom
			}
		}
		return c.List(ctx, list, opts...)
	}})
	if err := r.reconcileLfsProxyDeployment(context.Background(), cluster, nil); !errors.Is(err, boom) {
		t.Fatal("floor read failure was ignored", err, calls)
	}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "px", Name: lfsProxyName(cluster)}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
		t.Fatal("unsafe template was written", err)
	}
	floor := newProxyTLSFloor(cluster)
	fillProxyTLSFloor(floor, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, lfsProxyImage)
	_ = unstructured.SetNestedField(floor.Object, "invalid", "spec", "profile")
	_, _, r = plainReconciler(t, cluster, nil, floor)
	if _, err := r.retainedProxyTLSGuard(context.Background(), cluster); err == nil {
		t.Fatal("invalid retained policy accepted")
	}
}

func TestGuardOffRaisesRetainedHybridFloorWithoutFailedRollout(t *testing.T) {
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster := dedicated("raise", "tenant", "px")
	cluster.Spec.Proxy.TLS.PQ.Profile = authn.TLSProfileHybridCNSA
	c, _, r := plainReconciler(t, cluster, nil)
	if err := r.reconcileLfsProxyDeployment(context.Background(), cluster, nil); err != nil {
		t.Fatal(err)
	}
	t.Setenv(proxyTLSGuardEnv, "false")
	cluster.Spec.Proxy.TLS.PQ.Profile = authn.TLSProfileStrict
	if err := r.reconcileLfsProxyDeployment(context.Background(), cluster, nil); err != nil {
		t.Fatal(err)
	}
	var deployment appsv1.Deployment
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "px", Name: lfsProxyName(cluster)}, &deployment); err != nil {
		t.Fatal(err)
	}
	if envValue(deployment.Spec.Template.Spec.Containers[0].Env, authn.TLSGuardEnv) != "true" {
		t.Fatal("first strict template dropped the retained guard")
	}
}

func TestRetainedPodPolicyRead(t *testing.T) {
	for _, tc := range []struct {
		name       string
		policyName string
		present    bool
		failure    error
		want       bool
	}{
		{name: "unconfigured"},
		{name: "absent", policyName: "retained-pod"},
		{name: "retained", policyName: "retained-pod", present: true, want: true},
		{name: "denied", policyName: "retained-pod", failure: errors.New("policy read denied")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(proxyTLSGuardEnv, "false")
			t.Setenv(proxyTLSPodPolicyEnv, tc.policyName)
			cluster := dedicated("new", "tenant", "px")
			var objects []client.Object
			if tc.present {
				policy := &unstructured.Unstructured{}
				policy.SetAPIVersion("admissionregistration.k8s.io/v1")
				policy.SetKind("ValidatingAdmissionPolicy")
				policy.SetName(tc.policyName)
				objects = append(objects, policy)
			}
			_, _, r := plainReconciler(t, cluster, &interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if obj.GetObjectKind().GroupVersionKind().Kind == "ValidatingAdmissionPolicy" && tc.failure != nil {
					return tc.failure
				}
				return c.Get(ctx, key, obj, opts...)
			}}, objects...)
			got, err := r.retainedProxyTLSGuard(context.Background(), cluster)
			if got != tc.want || !errors.Is(err, tc.failure) {
				t.Fatal(got, err)
			}
		})
	}
}
