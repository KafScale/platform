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
	"os"
	"strings"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	"github.com/KafScale/platform/v2/pkg/authn"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const guardClientAccessCondition = "GuardClientAccessReady"

func (r *ClusterReconciler) guardProxyServiceAccount(ctx context.Context, cluster *kafscalev1.KafscaleCluster, previous string) string {
	if _, configured := guardConsoleSubject(); !configured {
		return ""
	}
	name := proxyGuardAccount(cluster)
	if condition := meta.FindStatusCondition(cluster.Status.Conditions, guardClientAccessCondition); condition != nil && condition.Status == metav1.ConditionTrue && condition.ObservedGeneration == cluster.Generation {
		return name
	}
	if previous != name {
		return ""
	}
	account := &corev1.ServiceAccount{}
	err := r.Client.Get(ctx, client.ObjectKey{Namespace: proxyNamespace(cluster), Name: name}, account)
	if apierrors.IsNotFound(err) || (err == nil && r.adoptable(cluster, account) != nil) {
		return ""
	}
	return previous
}

func guardAccessFailure(ctx context.Context, cluster *kafscalev1.KafscaleCluster, reason string, err error) {
	ctrl.LoggerFrom(ctx).Error(err, "guard client visibility is unavailable", "cluster", client.ObjectKeyFromObject(cluster))
	setClusterCondition(&cluster.Status.Conditions, metav1.Condition{Type: guardClientAccessCondition, Status: metav1.ConditionFalse, ObservedGeneration: cluster.Generation, Reason: reason, Message: "Guard client access could not be configured; proxy reconciliation continues: " + err.Error()})
}

func (r *ClusterReconciler) syncGuardClientAccess(ctx context.Context, cluster *kafscalev1.KafscaleCluster) {
	if _, configured := guardConsoleSubject(); !configured {
		meta.RemoveStatusCondition(&cluster.Status.Conditions, guardClientAccessCondition)
		return
	}
	if err := r.reconcileGuardClientAccess(ctx, cluster); err != nil {
		guardAccessFailure(ctx, cluster, "ProvisioningFailed", err)
		return
	}
	if condition := meta.FindStatusCondition(cluster.Status.Conditions, guardClientAccessCondition); condition != nil && condition.Reason == "CleanupFailed" {
		return
	}
	setClusterCondition(&cluster.Status.Conditions, metav1.Condition{Type: guardClientAccessCondition, Status: metav1.ConditionTrue, ObservedGeneration: cluster.Generation, Reason: "AccessConfigured", Message: "Guard client access is configured"})
}

func (r *ClusterReconciler) cleanupGuardClientAccess(ctx context.Context, cluster *kafscalev1.KafscaleCluster, keep string) {
	if err := r.removeGuardAccessOutside(ctx, cluster, keep); err != nil {
		guardAccessFailure(ctx, cluster, "CleanupFailed", err)
	} else if condition := meta.FindStatusCondition(cluster.Status.Conditions, guardClientAccessCondition); condition != nil && condition.Reason == "CleanupFailed" {
		meta.RemoveStatusCondition(&cluster.Status.Conditions, guardClientAccessCondition)
	}
}

func proxyGuardAccount(cluster *kafscalev1.KafscaleCluster) string {
	return shortenWithHash("", lfsProxyName(cluster), "-guard", 63)
}

func guardConsoleSubject() (rbacv1.Subject, bool) {
	parts := strings.Split(os.Getenv(authn.GuardConsoleUserEnv), ":")
	if len(parts) != 4 || parts[0] != "system" || parts[1] != "serviceaccount" || parts[2] == "" || parts[3] == "" || os.Getenv("KAFSCALE_GUARD_READER_ROLE") == "" || os.Getenv("KAFSCALE_GUARD_REVIEW_ROLE") == "" {
		return rbacv1.Subject{}, false
	}
	return rbacv1.Subject{Kind: "ServiceAccount", Namespace: parts[2], Name: parts[3]}, true
}

func (r *ClusterReconciler) reconcileGuardClientAccess(ctx context.Context, cluster *kafscalev1.KafscaleCluster) error {
	console, configured := guardConsoleSubject()
	if !configured {
		return nil
	}
	ns, name := proxyNamespace(cluster), proxyGuardAccount(cluster)
	objects := []client.Object{
		&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}},
		&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name + "-reader", Namespace: ns}},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: ns + "." + name}},
	}
	for _, template := range objects {
		err := retry.OnError(retry.DefaultRetry, apierrors.IsAlreadyExists, func() error {
			obj := template.DeepCopyObject().(client.Object)
			_, err := controllerutil.CreateOrUpdate(ctx, r.Client, obj, func() error {
				if err := r.adoptable(cluster, obj); err != nil {
					return err
				}
				obj.SetLabels(map[string]string{proxyClusterLabel: cluster.Name, proxyClusterNamespaceLabel: cluster.Namespace, "app": "kafscale-guard-access"})
				switch v := obj.(type) {
				case *rbacv1.RoleBinding:
					v.RoleRef = rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: os.Getenv("KAFSCALE_GUARD_READER_ROLE")}
					v.Subjects = []rbacv1.Subject{console}
				case *rbacv1.ClusterRoleBinding:
					v.RoleRef = rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: os.Getenv("KAFSCALE_GUARD_REVIEW_ROLE")}
					v.Subjects = []rbacv1.Subject{{Kind: "ServiceAccount", Namespace: ns, Name: name}}
				}
				return r.ownProxyObject(cluster, obj)
			})
			return err
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *ClusterReconciler) removeGuardAccessOutside(ctx context.Context, cluster *kafscalev1.KafscaleCluster, keep string) error {
	if _, configured := guardConsoleSubject(); !configured {
		return nil
	}
	selector := client.MatchingLabels{proxyClusterLabel: cluster.Name, proxyClusterNamespaceLabel: cluster.Namespace, "app": "kafscale-guard-access"}
	accounts := &corev1.ServiceAccountList{}
	bindings := &rbacv1.RoleBindingList{}
	reviews := &rbacv1.ClusterRoleBindingList{}
	for _, list := range []client.ObjectList{accounts, bindings, reviews} {
		if err := r.Client.List(ctx, list, selector); err != nil {
			return err
		}
	}
	var stale []client.Object
	for i := range accounts.Items {
		if accounts.Items[i].Namespace != keep {
			stale = append(stale, &accounts.Items[i])
		}
	}
	for i := range bindings.Items {
		if bindings.Items[i].Namespace != keep {
			stale = append(stale, &bindings.Items[i])
		}
	}
	for i := range reviews.Items {
		v := &reviews.Items[i]
		if len(v.Subjects) != 1 || v.Subjects[0].Namespace != keep {
			stale = append(stale, v)
		}
	}
	for _, obj := range stale {
		if err := client.IgnoreNotFound(r.Client.Delete(ctx, obj)); err != nil {
			return err
		}
	}
	return nil
}
