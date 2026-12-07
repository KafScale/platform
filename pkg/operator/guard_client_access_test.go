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
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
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

func TestGuardAccessFailureDoesNotBlockProxyRollout(t *testing.T) {
	t.Setenv(authn.GuardConsoleUserEnv, "system:serviceaccount:release:console")
	t.Setenv("KAFSCALE_GUARD_READER_ROLE", "console-reader")
	t.Setenv("KAFSCALE_GUARD_REVIEW_ROLE", "proxy-reviewer")
	for _, denied := range []bool{true, false} {
		cluster := dedicated("demo", "tenant", "px")
		cluster.Spec.Proxy.TLS.PQ.Profile = ""
		c, _, r := plainReconciler(t, cluster, &interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, ok := obj.(*corev1.ServiceAccount); ok && denied {
				return apierrors.NewForbidden(schema.GroupResource{Resource: "serviceaccounts"}, obj.GetName(), errors.New("custom RBAC"))
			}
			return c.Create(ctx, obj, opts...)
		}})
		if err := r.writeLfsProxy(context.Background(), cluster, nil); err != nil {
			t.Fatal("optional visibility blocked rollout", err)
		}
		var deployment appsv1.Deployment
		if err := c.Get(context.Background(), client.ObjectKey{Namespace: "px", Name: "demo-lfs-proxy"}, &deployment); err != nil {
			t.Fatal(err)
		}
		condition := meta.FindStatusCondition(cluster.Status.Conditions, guardClientAccessCondition)
		if condition == nil || (condition.Status == metav1.ConditionFalse) != denied || (deployment.Spec.Template.Spec.ServiceAccountName == "") != denied {
			t.Fatal(condition, deployment.Spec.Template.Spec.ServiceAccountName)
		}
	}
}

func TestGuardCleanupFailureIsOptionalAndRecovers(t *testing.T) {
	t.Setenv(authn.GuardConsoleUserEnv, "system:serviceaccount:release:console")
	t.Setenv("KAFSCALE_GUARD_READER_ROLE", "console-reader")
	t.Setenv("KAFSCALE_GUARD_REVIEW_ROLE", "proxy-reviewer")
	cluster := dedicated("demo", "tenant", "px")
	denied := true
	_, _, r := plainReconciler(t, cluster, &interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if _, ok := list.(*corev1.ServiceAccountList); ok && denied {
			return errors.New("forbidden")
		}
		return c.List(ctx, list, opts...)
	}})
	if err := r.removeProxyOutside(context.Background(), cluster, "px"); err != nil {
		t.Fatal(err)
	}
	r.syncGuardClientAccess(context.Background(), cluster)
	condition := meta.FindStatusCondition(cluster.Status.Conditions, guardClientAccessCondition)
	if condition == nil || condition.Reason != "CleanupFailed" {
		t.Fatal(condition)
	}
	denied = false
	r.cleanupGuardClientAccess(context.Background(), cluster, "px")
	r.syncGuardClientAccess(context.Background(), cluster)
	if condition := meta.FindStatusCondition(cluster.Status.Conditions, guardClientAccessCondition); condition == nil || condition.Status != metav1.ConditionTrue {
		t.Fatal(condition)
	}
	t.Setenv(authn.GuardConsoleUserEnv, "")
	if err := r.reconcileGuardClientAccess(context.Background(), cluster); err != nil {
		t.Fatal(err)
	}
	r.syncGuardClientAccess(context.Background(), cluster)
	if condition := meta.FindStatusCondition(cluster.Status.Conditions, guardClientAccessCondition); condition != nil {
		t.Fatal(condition)
	}
}

func TestGuardProvisioningOutageDoesNotRollExistingProxy(t *testing.T) {
	t.Setenv(authn.GuardConsoleUserEnv, "system:serviceaccount:release:console")
	t.Setenv("KAFSCALE_GUARD_READER_ROLE", "console-reader")
	t.Setenv("KAFSCALE_GUARD_REVIEW_ROLE", "proxy-reviewer")
	for _, outage := range []string{"account read", "binding read", "cleanup"} {
		t.Run(outage, func(t *testing.T) {
			cluster := dedicated("demo", "tenant", "px")
			cluster.Spec.Proxy.TLS.PQ.Profile = ""
			failing := false
			c, _, r := plainReconciler(t, cluster, &interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				_, account := obj.(*corev1.ServiceAccount)
				_, binding := obj.(*rbacv1.RoleBinding)
				if failing && ((outage == "account read" && account) || (outage == "binding read" && binding)) {
					return errors.New("temporary API failure")
				}
				return c.Get(ctx, key, obj, opts...)
			}})
			ctx := context.Background()
			if err := r.writeLfsProxy(ctx, cluster, nil); err != nil {
				t.Fatal(err)
			}
			var before appsv1.Deployment
			key := client.ObjectKey{Namespace: "px", Name: "demo-lfs-proxy"}
			if err := c.Get(ctx, key, &before); err != nil {
				t.Fatal(err)
			}
			failing = true
			if outage == "cleanup" {
				guardAccessFailure(ctx, cluster, "CleanupFailed", errors.New("temporary cleanup failure"))
			}
			if err := r.writeLfsProxy(ctx, cluster, nil); err != nil {
				t.Fatal(err)
			}
			condition := meta.FindStatusCondition(cluster.Status.Conditions, guardClientAccessCondition)
			if condition == nil || condition.Status != metav1.ConditionFalse {
				t.Fatal(condition)
			}
			failing = false
			r.cleanupGuardClientAccess(ctx, cluster, "px")
			if err := r.writeLfsProxy(ctx, cluster, nil); err != nil {
				t.Fatal(err)
			}
			var after appsv1.Deployment
			if err := c.Get(ctx, key, &after); err != nil {
				t.Fatal(err)
			}
			if before.ResourceVersion != after.ResourceVersion || !reflect.DeepEqual(before.Spec.Template, after.Spec.Template) || after.Spec.Template.Spec.ServiceAccountName != proxyGuardAccount(cluster) {
				t.Fatal("provisioning outage/recovery changed the proxy deployment", before.ResourceVersion, after.ResourceVersion)
			}
		})
	}
}

func TestGuardAccountFallbackDoesNotAdoptForeignOrMissingAccount(t *testing.T) {
	t.Setenv(authn.GuardConsoleUserEnv, "system:serviceaccount:release:console")
	t.Setenv("KAFSCALE_GUARD_READER_ROLE", "console-reader")
	t.Setenv("KAFSCALE_GUARD_REVIEW_ROLE", "proxy-reviewer")
	for _, existing := range []bool{false, true} {
		cluster := dedicated("demo", "tenant", "px")
		c, _, r := plainReconciler(t, cluster, nil)
		if existing {
			if err := c.Create(context.Background(), &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: proxyGuardAccount(cluster), Namespace: "px"}}); err != nil {
				t.Fatal(err)
			}
		}
		if got := r.guardProxyServiceAccount(context.Background(), cluster, proxyGuardAccount(cluster)); got != "" {
			t.Fatal(existing, got)
		}
	}
}

func TestGuardAccessCreationRaceVerifiesOwnership(t *testing.T) {
	t.Setenv(authn.GuardConsoleUserEnv, "system:serviceaccount:release:console")
	t.Setenv("KAFSCALE_GUARD_READER_ROLE", "console-reader")
	t.Setenv("KAFSCALE_GUARD_REVIEW_ROLE", "proxy-reviewer")
	for _, target := range []client.Object{&corev1.ServiceAccount{}, &rbacv1.RoleBinding{}, &rbacv1.ClusterRoleBinding{}} {
		for _, foreign := range []bool{false, true} {
			t.Run(fmt.Sprintf("%T/foreign=%v", target, foreign), func(t *testing.T) {
				cluster := dedicated("demo", "tenant", "px")
				raced := false
				_, _, r := plainReconciler(t, cluster, &interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if reflect.TypeOf(obj) != reflect.TypeOf(target) {
						return c.Get(ctx, key, obj, opts...)
					}
					fresh := target.DeepCopyObject().(client.Object)
					if err := c.Get(ctx, key, fresh, opts...); err != nil {
						return err
					}
					data, err := json.Marshal(fresh)
					if err != nil {
						return err
					}
					return json.Unmarshal(data, obj)
				}, Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if !raced && reflect.TypeOf(obj) == reflect.TypeOf(target) {
						raced = true
						other := obj.DeepCopyObject().(client.Object)
						if foreign {
							other.SetLabels(nil)
						}
						if err := c.Create(ctx, other, opts...); err != nil {
							return err
						}
					}
					return c.Create(ctx, obj, opts...)
				}})
				r.syncGuardClientAccess(context.Background(), cluster)
				condition := meta.FindStatusCondition(cluster.Status.Conditions, guardClientAccessCondition)
				if !raced || condition == nil {
					t.Fatal("race did not run", condition)
				}
				if foreign {
					if condition.Status != metav1.ConditionFalse || condition.Reason != "ProvisioningFailed" || !strings.Contains(condition.Message, "refuses to adopt") {
						t.Fatal("foreign object was accepted after a creation race", condition)
					}
				} else if condition.Status != metav1.ConditionTrue || condition.Reason != "AccessConfigured" {
					t.Fatal("an owned object creation race must recover in the same reconcile", condition)
				}
			})
		}
	}
}
