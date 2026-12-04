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
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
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
