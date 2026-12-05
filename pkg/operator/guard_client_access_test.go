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
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestGuardClientAccessStaysInManagedProxyNamespace(t *testing.T) {
	t.Setenv(authn.GuardConsoleUserEnv, "system:serviceaccount:release:console")
	t.Setenv("KAFSCALE_GUARD_READER_ROLE", "console-reader")
	t.Setenv("KAFSCALE_GUARD_REVIEW_ROLE", "proxy-reviewer")
	cluster := dedicated("demo", "tenant", "px")
	c, _, r := plainReconciler(t, cluster, nil)
	ctx := context.Background()
	if err := r.reconcileGuardClientAccess(ctx, cluster); err != nil {
		t.Fatal(err)
	}
	var binding rbacv1.RoleBinding
	if err := c.Get(ctx, client.ObjectKey{Namespace: "px", Name: proxyGuardAccount(cluster) + "-reader"}, &binding); err != nil {
		t.Fatal(err)
	}
	if binding.RoleRef.Name != "console-reader" || len(binding.Subjects) != 1 || binding.Subjects[0].Namespace != "release" || binding.Subjects[0].Name != "console" {
		t.Fatal(binding)
	}
	var review rbacv1.ClusterRoleBinding
	if err := c.Get(ctx, client.ObjectKey{Name: "px." + proxyGuardAccount(cluster)}, &review); err != nil {
		t.Fatal(err)
	}
	if review.RoleRef.Name != "proxy-reviewer" || len(review.Subjects) != 1 || review.Subjects[0].Namespace != "px" || review.Subjects[0].Name != proxyGuardAccount(cluster) {
		t.Fatal(review)
	}
	cluster.Spec.LfsProxy.Namespace = "px-new"
	if err := r.reconcileGuardClientAccess(ctx, cluster); err != nil {
		t.Fatal(err)
	}
	if err := r.removeGuardAccessOutside(ctx, cluster, "px-new"); err != nil {
		t.Fatal(err)
	}
	var bindings rbacv1.RoleBindingList
	var reviews rbacv1.ClusterRoleBindingList
	var accounts corev1.ServiceAccountList
	for _, list := range []client.ObjectList{&bindings, &reviews, &accounts} {
		if err := c.List(ctx, list); err != nil {
			t.Fatal(err)
		}
	}
	if len(bindings.Items) != 1 || bindings.Items[0].Namespace != "px-new" || len(reviews.Items) != 1 || reviews.Items[0].Subjects[0].Namespace != "px-new" || len(accounts.Items) != 1 || accounts.Items[0].Namespace != "px-new" {
		t.Fatal(bindings, reviews, accounts)
	}
	if err := r.removeGuardAccessOutside(ctx, cluster, ""); err != nil {
		t.Fatal(err)
	}
	if err := c.List(ctx, &reviews); err != nil || len(reviews.Items) != 0 {
		t.Fatal(reviews, err)
	}
}

func TestGuardClientAccessFailuresPropagate(t *testing.T) {
	t.Setenv(authn.GuardConsoleUserEnv, "system:serviceaccount:release:console")
	t.Setenv("KAFSCALE_GUARD_READER_ROLE", "console-reader")
	t.Setenv("KAFSCALE_GUARD_REVIEW_ROLE", "proxy-reviewer")
	boom := errors.New("authorization denied")
	cluster := dedicated("demo", "tenant", "px")
	t.Run("provisioning denied", func(t *testing.T) {
		_, _, r := plainReconciler(t, cluster, &interceptor.Funcs{Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error { return boom }})
		if err := r.reconcileGuardClientAccess(context.Background(), cluster); !errors.Is(err, boom) {
			t.Fatal(err)
		}
	})
	t.Run("foreign service account", func(t *testing.T) {
		foreign := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: proxyGuardAccount(cluster), Namespace: "px"}}
		_, _, r := plainReconciler(t, cluster, nil, foreign)
		var foreignErr *foreignProxyObjectError
		if err := r.reconcileGuardClientAccess(context.Background(), cluster); !errors.As(err, &foreignErr) {
			t.Fatal("foreign service account was adopted", err)
		}
	})
	t.Run("cleanup list denied", func(t *testing.T) {
		_, _, r := plainReconciler(t, cluster, &interceptor.Funcs{List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error { return boom }})
		if err := r.removeProxyOutside(context.Background(), cluster, "px-new"); !errors.Is(err, boom) {
			t.Fatal(err)
		}
	})
	t.Run("cleanup delete denied", func(t *testing.T) {
		fail := false
		c, _, r := plainReconciler(t, cluster, &interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if fail {
				return boom
			}
			return c.Delete(ctx, obj, opts...)
		}})
		if err := r.reconcileGuardClientAccess(context.Background(), cluster); err != nil {
			t.Fatal(err)
		}
		fail = true
		if err := r.removeGuardAccessOutside(context.Background(), cluster, ""); !errors.Is(err, boom) {
			t.Fatal(err)
		}
		var bindings rbacv1.RoleBindingList
		if err := c.List(context.Background(), &bindings); err != nil || len(bindings.Items) != 1 {
			t.Fatal("cleanup continued after denied deletion", bindings, err)
		}
	})
}
