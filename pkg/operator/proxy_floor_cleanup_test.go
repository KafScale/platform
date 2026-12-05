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
	"testing"

	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestMovingTheProxyRemovesFloorsTheNewFloorCovers(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	for name, tc := range map[string]struct {
		before, after authn.PQPolicy
		want          authn.PQPolicy
	}{
		"an inactive old floor":                   {before: authn.PQPolicy{}, after: authn.PQPolicy{Profile: authn.TLSProfileStrict}, want: authn.PQPolicy{Profile: authn.TLSProfileStrict}},
		"an old floor with the same policy":       {before: authn.PQPolicy{Profile: authn.TLSProfileStrict}, after: authn.PQPolicy{Profile: authn.TLSProfileStrict}, want: authn.PQPolicy{Profile: authn.TLSProfileStrict}},
		"a stronger old floor carried to the new": {before: authn.PQPolicy{Profile: authn.TLSProfileStrict, RequirePQ: true}, after: authn.PQPolicy{Profile: authn.TLSProfileStrict}, want: authn.PQPolicy{Profile: authn.TLSProfileStrict, RequirePQ: true}},
	} {
		cluster, ns1 := gateCluster("px1")
		cluster.Spec.Proxy.TLS.PQ.Profile = tc.before.Profile
		cluster.Spec.Proxy.TLS.PQ.RequirePQ = tc.before.RequirePQ
		ns2 := namespaceObject("px2", map[string]string{proxyForAnnotation: "tenant/demo"})
		acl := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "acl", Namespace: "px2"}, Data: map[string][]byte{"acl.json": []byte(`{"default_policy":"deny"}`)}}
		c, _, r := plainReconciler(t, cluster, nil, ns1, ns2, acl)
		if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
			t.Fatal(name, err)
		}
		old := newProxyTLSFloorIn("px1", cluster)
		if err := c.Get(ctx, client.ObjectKeyFromObject(old), old); err != nil {
			t.Fatal(name, "the first floor must exist", err)
		}
		cluster.Spec.LfsProxy.Namespace = "px2"
		cluster.Spec.Proxy.TLS.PQ.Profile = tc.after.Profile
		cluster.Spec.Proxy.TLS.PQ.RequirePQ = tc.after.RequirePQ
		if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
			t.Fatal(name, err)
		}
		if err := c.Get(ctx, client.ObjectKeyFromObject(old), old); !apierrors.IsNotFound(err) {
			t.Fatal(name, "the old floor must go without allowDowngrade", err)
		}
		moved := newProxyTLSFloorIn("px2", cluster)
		if err := c.Get(ctx, client.ObjectKeyFromObject(moved), moved); err != nil {
			t.Fatal(name, err)
		}
		if policy, err := proxyTLSFloorSpecPolicy(moved); err != nil || policy != tc.want {
			t.Fatal(name, "the new floor must hold the strongest policy", policy, err)
		}
	}
}

func TestRemoveFloorsOutsideKeepsAStrongerFloor(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster, ns := gateCluster("px1")
	c, _, r := plainReconciler(t, cluster, nil, ns)
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	old := newProxyTLSFloorIn("px1", cluster)
	if err := r.removeFloorsOutside(ctx, cluster, "px3"); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(old), old); err != nil {
		t.Fatal("an active floor that no kept floor covers must stay without allowDowngrade", err)
	}
	if err := r.removeFloorsOutside(ctx, cluster, "px1"); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(old), old); err != nil {
		t.Fatal("the floor of the kept namespace must stay", err)
	}
	_ = unstructured.SetNestedField(old.Object, "", "spec", "profile")
	if err := c.Update(ctx, old); err != nil {
		t.Fatal(err)
	}
	if err := r.removeFloorsOutside(ctx, cluster, "px3"); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(old), old); !apierrors.IsNotFound(err) {
		t.Fatal("a floor that enforces nothing must go", err)
	}
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = true
	setBrokerCondition(cluster, metav1.ConditionFalse)
	if err := r.removeFloorsOutside(ctx, cluster, "px3"); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(old), old); err != nil {
		t.Fatal("allowDowngrade does not release an active floor while the broker namespace is not isolated", err)
	}
	setBrokerCondition(cluster, metav1.ConditionTrue)
	if err := r.removeFloorsOutside(ctx, cluster, "px3"); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(old), old); !apierrors.IsNotFound(err) {
		t.Fatal("allowDowngrade releases an active floor", err)
	}
}

func TestRemoveFloorsOutsideSurfacesFailures(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	boom := errors.New("boom")
	cluster, ns := gateCluster("px1")
	c, _, r := plainReconciler(t, cluster, nil, ns)
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	old := newProxyTLSFloorIn("px1", cluster)
	if err := c.Get(ctx, client.ObjectKeyFromObject(old), old); err != nil {
		t.Fatal(err)
	}
	_ = unstructured.SetNestedField(old.Object, "bogus", "spec", "profile")
	if err := c.Update(ctx, old); err != nil {
		t.Fatal(err)
	}
	if err := r.removeFloorsOutside(ctx, cluster, "px3"); err == nil {
		t.Fatal("a floor with an unknown profile must fail the cleanup")
	}
	wrapReconciler(t, r, failOn(boom, "list", "UnstructuredList"))
	if err := r.removeFloorsOutside(ctx, cluster, "px3"); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	moved, ns2 := gateCluster("px2")
	afterDeployment := &interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if _, ok := list.(*unstructured.UnstructuredList); ok {
			if err := c.Get(ctx, client.ObjectKey{Namespace: "px2", Name: lfsProxyName(moved)}, &appsv1.Deployment{}); err == nil {
				return boom
			}
		}
		return c.List(ctx, list, opts...)
	}}
	_, _, r2 := plainReconciler(t, moved, afterDeployment, ns2)
	if err := r2.writeLfsProxy(ctx, moved, []string{"etcd:2379"}); !errors.Is(err, boom) {
		t.Fatal("the proxy write must surface a floor cleanup failure", err)
	}
}
