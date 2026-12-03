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
	"fmt"
	"os"
	"sort"
	"strings"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	proxyNamespaceCondition      = "ProxyNamespaceIsolated"
	proxyNamespaceRiskReason     = "ProxyNamespaceNotIsolated"
	proxyNamespaceSharedReason   = "ProxyNamespaceSharedAccepted"
	proxyClusterLabel            = "kafscale.io/cluster"
	proxyClusterNamespaceLabel   = "kafscale.io/cluster-namespace"
	proxyOperatorServiceAccount  = "POD_SERVICE_ACCOUNT"
	proxyOperatorNamespaceEnvKey = "POD_NAMESPACE"
)

func (r *ClusterReconciler) ownProxyObject(cluster *kafscalev1.KafscaleCluster, obj client.Object) error {
	if obj.GetNamespace() == cluster.Namespace {
		return controllerutil.SetControllerReference(cluster, obj, r.Scheme)
	}
	labels := obj.GetLabels()
	if labels == nil {
		labels = map[string]string{}
	}
	labels[proxyClusterLabel] = cluster.Name
	labels[proxyClusterNamespaceLabel] = cluster.Namespace
	obj.SetLabels(labels)
	return nil
}

func (r *ClusterReconciler) cleanupProxyObjects(ctx context.Context, key client.ObjectKey) error {
	selector := client.MatchingLabels{proxyClusterLabel: key.Name, proxyClusterNamespaceLabel: key.Namespace}
	deployments := &appsv1.DeploymentList{}
	if err := r.Client.List(ctx, deployments, selector); err != nil {
		return err
	}
	for i := range deployments.Items {
		if err := r.Client.Delete(ctx, &deployments.Items[i]); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	services := &corev1.ServiceList{}
	if err := r.Client.List(ctx, services, selector); err != nil {
		return err
	}
	for i := range services.Items {
		if err := r.Client.Delete(ctx, &services.Items[i]); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func (r *ClusterReconciler) setFloorAllow(ctx context.Context, cluster *kafscalev1.KafscaleCluster, allow bool) (bool, error) {
	floor, err := r.loadProxyTLSFloor(ctx, cluster)
	if err != nil || floor == nil {
		return false, err
	}
	annotations := floor.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	if (annotations[proxyTLSAllowDowngradeAnnotation] == "true") == allow {
		return false, nil
	}
	if allow {
		annotations[proxyTLSAllowDowngradeAnnotation] = "true"
	} else {
		delete(annotations, proxyTLSAllowDowngradeAnnotation)
	}
	floor.SetAnnotations(annotations)
	return true, r.Client.Update(ctx, floor)
}

func (r *ClusterReconciler) deleteProxyService(ctx context.Context, cluster *kafscalev1.KafscaleCluster, name string) error {
	svc := &corev1.Service{}
	key := client.ObjectKey{Namespace: proxyNamespace(cluster), Name: name}
	if err := r.Client.Get(ctx, key, svc); err != nil {
		return client.IgnoreNotFound(err)
	}
	relaxed := false
	if cluster.Spec.Proxy.TLS.PQ.AllowDowngrade {
		var err error
		relaxed, err = r.setFloorAllow(ctx, cluster, true)
		if err != nil {
			return err
		}
		if svc.Annotations[proxyTLSAllowDowngradeAnnotation] != "true" {
			if svc.Annotations == nil {
				svc.Annotations = map[string]string{}
			}
			svc.Annotations[proxyTLSAllowDowngradeAnnotation] = "true"
			if err := r.Client.Update(ctx, svc); err != nil {
				return err
			}
		}
	}
	err := r.Client.Delete(ctx, svc)
	if relaxed {
		if _, releaseErr := r.setFloorAllow(ctx, cluster, false); releaseErr != nil && err == nil {
			err = releaseErr
		}
	}
	if err != nil && !apierrors.IsNotFound(err) {
		if apierrors.IsForbidden(err) && !cluster.Spec.Proxy.TLS.PQ.AllowDowngrade {
			return fmt.Errorf("the proxy TLS guard denied deleting Service %s; set spec.proxy.tls.pq.allowDowngrade to true so the operator sets the two allow annotations, then set it back to false: %w", name, err)
		}
		return err
	}
	if cluster.Spec.Proxy.TLS.PQ.AllowDowngrade && r.Recorder != nil {
		r.Recorder.Eventf(cluster, nil, corev1.EventTypeWarning, "ProxyServiceDeleted", "Delete", "proxy Service %s deleted under allowDowngrade; set spec.proxy.tls.pq.allowDowngrade back to false", name)
	}
	return nil
}

func riskyRule(rule rbacv1.PolicyRule) bool {
	has := func(values []string, wanted ...string) bool {
		for _, value := range values {
			if value == "*" {
				return true
			}
			for _, w := range wanted {
				if value == w {
					return true
				}
			}
		}
		return false
	}
	write := has(rule.Verbs, "create", "update", "patch") && has(rule.Resources, "pods", "services", "endpoints", "endpointslices")
	read := has(rule.Verbs, "get", "list") && has(rule.Resources, "secrets")
	return write || read
}

func (r *ClusterReconciler) trustedProxyNamespaceSubject(subject rbacv1.Subject) bool {
	full := subject.Name
	if subject.Kind == rbacv1.ServiceAccountKind {
		full = fmt.Sprintf("system:serviceaccount:%s:%s", subject.Namespace, subject.Name)
		if subject.Namespace == "kube-system" {
			return true
		}
		operator := fmt.Sprintf("system:serviceaccount:%s:%s", os.Getenv(proxyOperatorNamespaceEnvKey), os.Getenv(proxyOperatorServiceAccount))
		if full == operator {
			return true
		}
	}
	return subject.Kind != rbacv1.ServiceAccountKind && strings.HasPrefix(full, "system:")
}

func (r *ClusterReconciler) proxyNamespaceRisks(ctx context.Context, cluster *kafscalev1.KafscaleCluster) ([]string, error) {
	ns := proxyNamespace(cluster)
	var risks []string
	if ns == cluster.Namespace {
		risks = append(risks, fmt.Sprintf("the proxy runs in the broker namespace %s; set spec.lfsProxy.namespace to a dedicated namespace", ns))
	}
	type binding struct {
		kind, name string
		namespace  string
		ref        rbacv1.RoleRef
		subjects   []rbacv1.Subject
	}
	var bindings []binding
	roleBindings := &rbacv1.RoleBindingList{}
	if err := r.Client.List(ctx, roleBindings, client.InNamespace(ns)); err != nil {
		return nil, err
	}
	for _, rb := range roleBindings.Items {
		bindings = append(bindings, binding{"RoleBinding", rb.Name, rb.Namespace, rb.RoleRef, rb.Subjects})
	}
	clusterBindings := &rbacv1.ClusterRoleBindingList{}
	if err := r.Client.List(ctx, clusterBindings); err != nil {
		return nil, err
	}
	for _, crb := range clusterBindings.Items {
		bindings = append(bindings, binding{"ClusterRoleBinding", crb.Name, "", crb.RoleRef, crb.Subjects})
	}
	for _, b := range bindings {
		if b.ref.Name == "cluster-admin" {
			continue
		}
		var rules []rbacv1.PolicyRule
		if b.ref.Kind == "Role" {
			role := &rbacv1.Role{}
			if err := r.Client.Get(ctx, client.ObjectKey{Namespace: ns, Name: b.ref.Name}, role); err != nil {
				if apierrors.IsNotFound(err) {
					continue
				}
				return nil, err
			}
			rules = role.Rules
		} else {
			role := &rbacv1.ClusterRole{}
			if err := r.Client.Get(ctx, client.ObjectKey{Name: b.ref.Name}, role); err != nil {
				if apierrors.IsNotFound(err) {
					continue
				}
				return nil, err
			}
			rules = role.Rules
		}
		risky := false
		for _, rule := range rules {
			if riskyRule(rule) {
				risky = true
				break
			}
		}
		if !risky {
			continue
		}
		for _, subject := range b.subjects {
			if !r.trustedProxyNamespaceSubject(subject) {
				risks = append(risks, fmt.Sprintf("%s %s grants %s to %s %s", b.kind, b.name, b.ref.Name, subject.Kind, subject.Name))
			}
		}
	}
	pods := &corev1.PodList{}
	if err := r.Client.List(ctx, pods, client.InNamespace(ns), client.MatchingLabels(lfsProxyLabels(cluster))); err != nil {
		return nil, err
	}
	for _, pod := range pods.Items {
		owned := false
		for _, ref := range pod.OwnerReferences {
			if ref.Kind == "ReplicaSet" {
				owned = true
			}
		}
		if !owned {
			risks = append(risks, fmt.Sprintf("Pod %s carries the proxy labels but no ReplicaSet manages it", pod.Name))
		}
	}
	sort.Strings(risks)
	return risks, nil
}

func (r *ClusterReconciler) reconcileProxyNamespace(ctx context.Context, cluster *kafscalev1.KafscaleCluster) {
	if !proxyTLSGuardEnabled() {
		meta.RemoveStatusCondition(&cluster.Status.Conditions, proxyNamespaceCondition)
		return
	}
	policy, _, err := r.proxyTLSFloorPolicy(ctx, cluster)
	if err != nil {
		return
	}
	if spec, specErr := proxyTLSPolicy(cluster); specErr == nil {
		policy = strongestProxyTLSPolicy(policy, spec)
	}
	if !policy.Enforced() {
		meta.RemoveStatusCondition(&cluster.Status.Conditions, proxyNamespaceCondition)
		return
	}
	logger := ctrl.LoggerFrom(ctx).WithValues("cluster", cluster.Name, "namespace", proxyNamespace(cluster))
	condition := metav1.Condition{Type: proxyNamespaceCondition, ObservedGeneration: cluster.Generation, LastTransitionTime: metav1.Now()}
	risks, err := r.proxyNamespaceRisks(ctx, cluster)
	switch {
	case err != nil:
		logger.Error(err, "could not check the proxy namespace isolation")
		condition.Status = metav1.ConditionUnknown
		condition.Reason = "ProxyNamespaceCheckFailed"
		condition.Message = err.Error()
	case len(risks) == 0:
		condition.Status = metav1.ConditionTrue
		condition.Reason = "ProxyNamespaceIsolated"
		condition.Message = "no non-admin subject can create or update pods, services, endpoints or endpointslices, or read secrets in the proxy namespace"
	case cluster.Spec.LfsProxy.AllowSharedNamespace:
		condition.Status = metav1.ConditionTrue
		condition.Reason = proxyNamespaceSharedReason
		condition.Message = "spec.lfsProxy.allowSharedNamespace accepts: " + strings.Join(risks, "; ")
		logger.Info("WARNING: the proxy namespace is not isolated and spec.lfsProxy.allowSharedNamespace accepts that", "risks", risks)
	default:
		condition.Status = metav1.ConditionFalse
		condition.Reason = proxyNamespaceRiskReason
		condition.Message = strings.Join(risks, "; ")
		logger.Info("WARNING: the proxy namespace is not isolated", "risks", risks)
	}
	previous := meta.FindStatusCondition(cluster.Status.Conditions, proxyNamespaceCondition)
	changed := previous == nil || previous.Status != condition.Status || previous.Message != condition.Message
	meta.SetStatusCondition(&cluster.Status.Conditions, condition)
	if changed && r.Recorder != nil && (condition.Status == metav1.ConditionFalse || condition.Reason == proxyNamespaceSharedReason) {
		r.Recorder.Eventf(cluster, nil, corev1.EventTypeWarning, condition.Reason, "Reconcile", "%s", condition.Message)
	}
}

func proxyNamespaceNotReady(cluster *kafscalev1.KafscaleCluster) (string, bool) {
	condition := meta.FindStatusCondition(cluster.Status.Conditions, proxyNamespaceCondition)
	if condition != nil && condition.Status == metav1.ConditionFalse {
		return condition.Message, true
	}
	return "", false
}
