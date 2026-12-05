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
	"strings"
	"sync"
	"time"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	proxyNamespaceCondition      = "ProxyNamespaceIsolated"
	proxyNamespaceRiskReason     = "ProxyNamespaceNotIsolated"
	proxyNamespaceSharedReason   = "ProxyNamespaceSharedAccepted"
	proxyNamespaceDeniedReason   = "ProxyNamespaceNotAllowed"
	proxyObjectForeignReason     = "ProxyObjectForeign"
	proxyCRDOutdatedReason       = "KafscaleClusterCRDOutdated"
	proxyCheckFailedReason       = "ProxyNamespaceCheckFailed"
	proxyClusterLabel            = "kafscale.io/cluster"
	proxyClusterNamespaceLabel   = "kafscale.io/cluster-namespace"
	proxyForAnnotation           = "kafscale.io/proxy-for"
	proxyCleanupFinalizer        = "kafscale.io/proxy-cleanup"
	proxyOperatorServiceAccount  = "POD_SERVICE_ACCOUNT"
	proxyOperatorNamespaceEnvKey = "POD_NAMESPACE"
)

type foreignProxyObjectError struct {
	kind, namespace, name string
}

func (e *foreignProxyObjectError) Error() string {
	return fmt.Sprintf("%s %s/%s exists and this cluster does not own it, so the operator refuses to adopt it", e.kind, e.namespace, e.name)
}

func proxyObjectKind(obj client.Object) string {
	switch obj.(type) {
	case *appsv1.Deployment:
		return "Deployment"
	case *corev1.Service:
		return "Service"
	}
	return "object"
}

func (r *ClusterReconciler) adoptable(cluster *kafscalev1.KafscaleCluster, obj client.Object) error {
	if obj.GetResourceVersion() == "" {
		return nil
	}
	foreign := &foreignProxyObjectError{kind: proxyObjectKind(obj), namespace: obj.GetNamespace(), name: obj.GetName()}
	if obj.GetNamespace() == cluster.Namespace {
		ref := metav1.GetControllerOf(obj)
		if ref != nil && ref.UID != cluster.UID {
			return foreign
		}
		if ref == nil && proxyTLSGuardEnabled() {
			return foreign
		}
		return nil
	}
	labels := obj.GetLabels()
	if labels[proxyClusterLabel] != cluster.Name || labels[proxyClusterNamespaceLabel] != cluster.Namespace {
		return foreign
	}
	return nil
}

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

func (r *ClusterReconciler) preflightProxyObjects(ctx context.Context, cluster *kafscalev1.KafscaleCluster) error {
	ns := proxyNamespace(cluster)
	deploy := &appsv1.Deployment{}
	if err := r.Client.Get(ctx, client.ObjectKey{Namespace: ns, Name: lfsProxyName(cluster)}, deploy); err == nil {
		if err := r.adoptable(cluster, deploy); err != nil {
			return err
		}
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	for _, name := range lfsProxyServiceNames(cluster) {
		svc := &corev1.Service{}
		if err := r.Client.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, svc); err == nil {
			if err := r.adoptable(cluster, svc); err != nil {
				return err
			}
		} else if !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func (r *ClusterReconciler) proxyNamespaceAllowed(ctx context.Context, cluster *kafscalev1.KafscaleCluster) (bool, error) {
	ns := proxyNamespace(cluster)
	if ns == cluster.Namespace {
		return true, nil
	}
	namespace := &corev1.Namespace{}
	if err := r.Client.Get(ctx, client.ObjectKey{Name: ns}, namespace); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	return namespace.DeletionTimestamp.IsZero() && namespace.Annotations[proxyForAnnotation] == cluster.Namespace+"/"+cluster.Name, nil
}

func (r *ClusterReconciler) setFloorAllowIn(ctx context.Context, namespace string, cluster *kafscalev1.KafscaleCluster, allow bool) (bool, error) {
	floor, err := r.loadProxyTLSFloorIn(ctx, namespace, cluster)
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
	allowed, err := r.proxyNamespaceAllowed(ctx, cluster)
	if err != nil || !allowed {
		return err
	}
	svc := &corev1.Service{}
	if err := r.Client.Get(ctx, client.ObjectKey{Namespace: proxyNamespace(cluster), Name: name}, svc); err != nil {
		return client.IgnoreNotFound(err)
	}
	if r.adoptable(cluster, svc) != nil {
		return nil
	}
	trusted, err := r.downgradeTrusted(ctx, cluster)
	if err != nil {
		return err
	}
	return r.deleteServiceObject(ctx, cluster, svc, trusted)
}

func (r *ClusterReconciler) deleteServiceObject(ctx context.Context, cluster *kafscalev1.KafscaleCluster, svc *corev1.Service, relax bool) error {
	relaxed := false
	if relax {
		if err := r.beginProxyTLSRemoval(ctx, cluster, svc.Namespace); err != nil {
			return err
		}
		var err error
		relaxed, err = r.setFloorAllowIn(ctx, svc.Namespace, cluster, true)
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
		if _, releaseErr := r.setFloorAllowIn(ctx, svc.Namespace, cluster, false); releaseErr != nil && err == nil {
			err = releaseErr
		}
	}
	if err != nil && !apierrors.IsNotFound(err) {
		if apierrors.IsForbidden(err) && !relax {
			return fmt.Errorf("the proxy TLS guard denied deleting Service %s; set spec.proxy.tls.pq.allowDowngrade to true so the operator sets the two allow annotations, then set it back to false: %w", svc.Name, err)
		}
		return err
	}
	if relax && r.Recorder != nil {
		r.Recorder.Eventf(cluster, nil, corev1.EventTypeWarning, "ProxyServiceDeleted", "Delete", "proxy Service %s deleted under allowDowngrade or cleanup", svc.Name)
	}
	return nil
}

func (r *ClusterReconciler) lowerAndDeleteFloor(ctx context.Context, floor *unstructured.Unstructured) error {
	annotations := floor.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations[proxyTLSAllowDowngradeAnnotation] = "true"
	floor.SetAnnotations(annotations)
	if err := r.Client.Update(ctx, floor); err != nil {
		return err
	}
	_ = unstructured.SetNestedField(floor.Object, "", "spec", "profile")
	_ = unstructured.SetNestedField(floor.Object, false, "spec", "requirePQ")
	if err := r.Client.Update(ctx, floor); err != nil {
		return err
	}
	return client.IgnoreNotFound(r.Client.Delete(ctx, floor))
}

func (r *ClusterReconciler) deleteOwnedProxyObjects(ctx context.Context, cluster *kafscalev1.KafscaleCluster, objs []client.Object) error {
	for _, obj := range objs {
		if err := r.Client.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return err
		}
		if ref := metav1.GetControllerOf(obj); obj.GetNamespace() == cluster.Namespace && (ref == nil || ref.UID != cluster.UID) {
			continue
		}
		if svc, ok := obj.(*corev1.Service); ok {
			if err := r.deleteServiceObject(ctx, cluster, svc, true); err != nil {
				return err
			}
			continue
		}
		if err := r.Client.Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func (r *ClusterReconciler) removeProxyOutside(ctx context.Context, cluster *kafscalev1.KafscaleCluster, keep string) error {
	selector := client.MatchingLabels{proxyClusterLabel: cluster.Name, proxyClusterNamespaceLabel: cluster.Namespace}
	services := &corev1.ServiceList{}
	if err := r.Client.List(ctx, services, selector); err != nil {
		return err
	}
	for i := range services.Items {
		if svc := &services.Items[i]; svc.Namespace != keep {
			if err := r.deleteServiceObject(ctx, cluster, svc, true); err != nil {
				return err
			}
		}
	}
	deployments := &appsv1.DeploymentList{}
	if err := r.Client.List(ctx, deployments, selector); err != nil {
		return err
	}
	for i := range deployments.Items {
		if deploy := &deployments.Items[i]; deploy.Namespace != keep {
			if err := r.Client.Delete(ctx, deploy); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}
	if keep != cluster.Namespace {
		var local []client.Object
		for _, name := range lfsProxyServiceNames(cluster) {
			local = append(local, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: cluster.Namespace, Name: name}})
		}
		local = append(local, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: cluster.Namespace, Name: lfsProxyName(cluster)}})
		if err := r.deleteOwnedProxyObjects(ctx, cluster, local); err != nil {
			return err
		}
	}
	trusted, err := r.downgradeTrusted(ctx, cluster)
	if err != nil || !trusted {
		return err
	}
	// Keep the old trust root until settleProxyTLS copies its consent to the
	// destination floor. writeLfsProxy removes it after the Deployment succeeds.
	if keep != "" {
		floor, err := r.loadProxyTLSFloorIn(ctx, keep, cluster)
		if err != nil || floor == nil {
			return err
		}
	}
	return r.removeFloorsOutside(ctx, cluster, keep)
}

func (r *ClusterReconciler) removeFloorsOutside(ctx context.Context, cluster *kafscalev1.KafscaleCluster, keep string) error {
	trusted, err := r.downgradeTrusted(ctx, cluster)
	if err != nil {
		return err
	}
	floors, err := r.clusterFloors(ctx, cluster)
	if err != nil {
		return err
	}
	var kept authn.PQPolicy
	var stale []*unstructured.Unstructured
	var policies []authn.PQPolicy
	for _, floor := range floors {
		policy, err := proxyTLSFloorSpecPolicy(floor)
		if err != nil {
			return err
		}
		if namespace, _, _ := unstructured.NestedString(floor.Object, "spec", "namespace"); namespace == keep {
			kept = strongestProxyTLSPolicy(kept, policy)
			continue
		}
		stale = append(stale, floor)
		policies = append(policies, policy)
	}
	for i, floor := range stale {
		if !trusted && kept.WeakerThan(policies[i]) {
			continue
		}
		if err := r.lowerAndDeleteFloor(ctx, floor); err != nil {
			return err
		}
	}
	return nil
}

func (r *ClusterReconciler) cleanupProxyObjects(ctx context.Context, key client.ObjectKey) error {
	return r.removeProxyOutside(ctx, &kafscalev1.KafscaleCluster{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}}, "")
}

func (r *ClusterReconciler) finalizeProxy(ctx context.Context, cluster *kafscalev1.KafscaleCluster) error {
	if !controllerutil.ContainsFinalizer(cluster, proxyCleanupFinalizer) {
		return nil
	}
	if err := r.removeProxyOutside(ctx, cluster, ""); err != nil {
		return err
	}
	patch := client.MergeFrom(cluster.DeepCopy())
	controllerutil.RemoveFinalizer(cluster, proxyCleanupFinalizer)
	return client.IgnoreNotFound(r.Client.Patch(ctx, cluster, patch))
}

func (r *ClusterReconciler) settleProxyPlacement(ctx context.Context, cluster *kafscalev1.KafscaleCluster) error {
	ns := proxyNamespace(cluster)
	if cluster.Spec.LfsProxy.Enabled && (ns != cluster.Namespace || proxyTLSGuardEnabled()) && !controllerutil.ContainsFinalizer(cluster, proxyCleanupFinalizer) {
		updated := cluster.DeepCopy()
		controllerutil.AddFinalizer(updated, proxyCleanupFinalizer)
		if err := r.Client.Patch(ctx, updated, client.MergeFrom(cluster)); err != nil {
			return err
		}
		cluster.Finalizers = updated.Finalizers
		cluster.ResourceVersion = updated.ResourceVersion
	}
	return r.removeProxyOutside(ctx, cluster, ns)
}

func (r *ClusterReconciler) refuseForeign(cluster *kafscalev1.KafscaleCluster, foreign *foreignProxyObjectError) {
	r.setProxyNamespaceCondition(cluster, metav1.Condition{Status: metav1.ConditionFalse, Reason: proxyObjectForeignReason, Message: foreign.Error()})
}

func trustedProxyScope(cluster *kafscalev1.KafscaleCluster) IsolationScope {
	scope := IsolationScope{
		Namespace:       proxyNamespace(cluster),
		OperatorUser:    operatorUserFromEnv(),
		TrustedSubjects: trustedSubjectsFromEnv(),
		Deployment:      lfsProxyName(cluster),
		PodLabels:       lfsProxyLabels(cluster),
		Services:        lfsProxyServiceNames(cluster),
	}
	if scope.Namespace == cluster.Namespace {
		scope.BrokerNamespaces = []string{cluster.Namespace}
	}
	return scope
}

func (r *ClusterReconciler) sweepProxyEndpointSlices(ctx context.Context, cluster *kafscalev1.KafscaleCluster) error {
	foreign, err := ForeignEndpointSlices(ctx, r.Client, proxyNamespace(cluster), lfsProxyServiceNames(cluster))
	if err != nil {
		return err
	}
	for i := range foreign {
		if err := r.Client.Delete(ctx, &foreign[i]); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		if r.Recorder != nil {
			r.Recorder.Eventf(cluster, nil, corev1.EventTypeWarning, "ProxyEndpointSliceDeleted", "Sweep", "deleted EndpointSlice %s of a proxy Service, which the Kubernetes endpoint controllers do not manage", foreign[i].Name)
		}
	}
	return nil
}

func (r *ClusterReconciler) kafscaleClusterCRDCurrent(ctx context.Context) (bool, bool, error) {
	crd := &unstructured.Unstructured{}
	crd.SetGroupVersionKind(floorCRDGVK)
	if err := r.Client.Get(ctx, client.ObjectKey{Name: kafscaleClusterCRDName}, crd); err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return true, false, nil
		}
		return false, false, err
	}
	return crdServesProxyNamespace(crd), crdDefaultsProxy(crd), nil
}

func crdDefaultsProxy(crd *unstructured.Unstructured) bool {
	versions, _, _ := unstructured.NestedSlice(crd.Object, "spec", "versions")
	for _, entry := range versions {
		version, _ := entry.(map[string]any)
		spec, _, _ := unstructured.NestedMap(version, "schema", "openAPIV3Schema", "properties", "spec")
		properties, _ := spec["properties"].(map[string]any)
		if proxy, ok := properties["proxy"].(map[string]any); ok && (schemaHasDefault(proxy) || defaultSetsProxy(spec["default"])) {
			return true
		}
	}
	return false
}

func defaultSetsProxy(value any) bool {
	defaults, _ := value.(map[string]any)
	_, found := defaults["proxy"]
	return found
}

func schemaHasDefault(node any) bool {
	switch typed := node.(type) {
	case map[string]any:
		if _, found := typed["default"]; found {
			return true
		}
		for _, child := range typed {
			if schemaHasDefault(child) {
				return true
			}
		}
	case []any:
		for _, child := range typed {
			if schemaHasDefault(child) {
				return true
			}
		}
	}
	return false
}

func crdServesProxyNamespace(crd *unstructured.Unstructured) bool {
	versions, _, _ := unstructured.NestedSlice(crd.Object, "spec", "versions")
	for _, entry := range versions {
		version, _ := entry.(map[string]any)
		if _, found, _ := unstructured.NestedMap(version, "schema", "openAPIV3Schema", "properties", "spec", "properties", "lfsProxy", "properties", "namespace"); found {
			return true
		}
	}
	return false
}

func (r *ClusterReconciler) isolationCondition(ctx context.Context, cluster *kafscalev1.KafscaleCluster) (metav1.Condition, bool, bool) {
	if !proxyTLSGuardEnabled() {
		return metav1.Condition{}, false, true
	}
	policy, _, err := r.proxyTLSFloorPolicy(ctx, cluster)
	if err != nil {
		return metav1.Condition{Status: metav1.ConditionUnknown, Reason: proxyCheckFailedReason, Message: err.Error()}, true, false
	}
	if spec, specErr := proxyTLSPolicy(cluster); specErr == nil {
		policy = strongestProxyTLSPolicy(policy, spec)
	}
	if !policy.Enforced() {
		return metav1.Condition{}, false, true
	}
	if err := r.sweepProxyEndpointSlices(ctx, cluster); err != nil {
		return metav1.Condition{Status: metav1.ConditionUnknown, Reason: proxyCheckFailedReason, Message: err.Error()}, true, false
	}
	current, defaulted, err := r.kafscaleClusterCRDCurrent(ctx)
	if err != nil {
		return metav1.Condition{Status: metav1.ConditionUnknown, Reason: proxyCheckFailedReason, Message: err.Error()}, true, false
	}
	if defaulted {
		return metav1.Condition{Status: metav1.ConditionFalse, Reason: proxyCRDOutdatedReason, Message: "the served KafscaleCluster CRD sets a default under spec.proxy, which can change the proxy TLS policy of a stored cluster without any write; the operator keeps the applied policy until the CRDs of this release are applied with " + crdApplyCommand}, true, false
	}
	if !current {
		return metav1.Condition{Status: metav1.ConditionFalse, Reason: proxyCRDOutdatedReason, Message: "the served KafscaleCluster CRD has no spec.lfsProxy.namespace, so the field would be pruned; run the chart hook Job to apply the current CRD"}, true, false
	}
	floors, err := r.clusterFloors(ctx, cluster)
	if err != nil {
		return metav1.Condition{Status: metav1.ConditionUnknown, Reason: proxyCheckFailedReason, Message: err.Error()}, true, false
	}
	var protected []string
	for _, floor := range floors {
		ips, _, _ := unstructured.NestedStringSlice(floor.Object, "spec", "protectedIPs")
		protected = append(protected, ips...)
	}
	external, err := ExternalIPRisks(ctx, r.Client, protected)
	switch {
	case err != nil:
		return metav1.Condition{Status: metav1.ConditionUnknown, Reason: proxyCheckFailedReason, Message: err.Error()}, true, false
	case len(external) > 0:
		return metav1.Condition{Status: metav1.ConditionFalse, Reason: proxyExternalIPReason, Message: strings.Join(external, "; ") + "; remove spec.externalIPs, or label the Namespace " + allowExternalIPsLabel + "=true"}, true, false
	}
	risks, err := NamespaceRisks(ctx, r.Client, trustedProxyScope(cluster))
	switch {
	case err != nil:
		return metav1.Condition{Status: metav1.ConditionUnknown, Reason: proxyCheckFailedReason, Message: err.Error()}, true, false
	case len(risks) == 0:
		return metav1.Condition{Status: metav1.ConditionTrue, Reason: "ProxyNamespaceIsolated", Message: "no non-admin subject can write pods, workloads, services, endpoints or endpointslices, run exec in them, or read secrets in the proxy namespace"}, true, true
	case cluster.Spec.LfsProxy.AllowSharedNamespace:
		return metav1.Condition{Status: metav1.ConditionFalse, Reason: proxyNamespaceSharedReason, Message: "spec.lfsProxy.allowSharedNamespace accepts: " + strings.Join(risks, "; ")}, true, true
	}
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: proxyNamespaceRiskReason, Message: strings.Join(risks, "; ")}, true, false
}

func (r *ClusterReconciler) setProxyNamespaceCondition(cluster *kafscalev1.KafscaleCluster, condition metav1.Condition) {
	condition.Type = proxyNamespaceCondition
	condition.ObservedGeneration = cluster.Generation
	condition.LastTransitionTime = metav1.Now()
	previous := meta.FindStatusCondition(cluster.Status.Conditions, proxyNamespaceCondition)
	changed := previous == nil || previous.Status != condition.Status || previous.Message != condition.Message
	meta.SetStatusCondition(&cluster.Status.Conditions, condition)
	if changed && r.Recorder != nil && condition.Status != metav1.ConditionTrue {
		r.Recorder.Eventf(cluster, nil, corev1.EventTypeWarning, condition.Reason, "Reconcile", "%s", condition.Message)
	}
}

func (r *ClusterReconciler) proxyNamespaceGate(ctx context.Context, cluster *kafscalev1.KafscaleCluster) bool {
	logger := ctrl.LoggerFrom(ctx).WithValues("cluster", cluster.Name, "namespace", proxyNamespace(cluster))
	allowed, err := r.proxyNamespaceAllowed(ctx, cluster)
	var condition metav1.Condition
	var set, ok bool
	switch {
	case err != nil:
		condition, set, ok = metav1.Condition{Status: metav1.ConditionUnknown, Reason: proxyCheckFailedReason, Message: err.Error()}, true, false
	case !allowed:
		condition, set, ok = metav1.Condition{Status: metav1.ConditionFalse, Reason: proxyNamespaceDeniedReason, Message: fmt.Sprintf("the namespace %s carries no annotation %s=%s/%s, so the operator writes nothing there; an administrator must annotate the Namespace", proxyNamespace(cluster), proxyForAnnotation, cluster.Namespace, cluster.Name)}, true, false
	default:
		condition, set, ok = r.isolationCondition(ctx, cluster)
	}
	if !set {
		meta.RemoveStatusCondition(&cluster.Status.Conditions, proxyNamespaceCondition)
		r.syncBrokerNamespaceCondition(ctx, cluster)
		return true
	}
	if condition.Status != metav1.ConditionTrue {
		logger.Info("WARNING: the proxy namespace check did not pass", "reason", condition.Reason, "message", condition.Message)
	}
	r.setProxyNamespaceCondition(cluster, condition)
	r.syncBrokerNamespaceCondition(ctx, cluster)
	return ok
}

func (r *ClusterReconciler) syncProxyProtectedIPs(ctx context.Context, cluster *kafscalev1.KafscaleCluster) error {
	key := client.ObjectKeyFromObject(cluster)
	floor, err := r.loadProxyTLSFloor(ctx, cluster)
	if err != nil || floor == nil {
		return err
	}
	found, err := collectProxyAddresses(ctx, r.Client, proxyNamespace(cluster), lfsProxyServiceNames(cluster))
	if err != nil {
		return err
	}
	if found.Missing || found.Waiting {
		markAddressPending(r, key)
	} else {
		clearAddressPending(r, key)
	}
	ips := found.IPs
	if ips == nil {
		ips = []string{}
	}
	current, _, _ := unstructured.NestedStringSlice(floor.Object, "spec", "protectedIPs")
	if len(current) == len(ips) && (len(ips) == 0 || strings.Join(current, ",") == strings.Join(ips, ",")) {
		return nil
	}
	_ = unstructured.SetNestedStringSlice(floor.Object, ips, "spec", "protectedIPs")
	return r.Client.Update(ctx, floor)
}

func notReadyRequeueDelay(delay time.Duration) time.Duration {
	if delay <= 0 {
		return proxyNotReadyRequeue
	}
	return delay
}

func (r *ClusterReconciler) requeueDelay(key client.ObjectKey, base time.Duration) time.Duration {
	if addressIsPending(r, key) && (base <= 0 || base > proxyAddressRequeue) {
		return proxyAddressRequeue
	}
	return base
}

func proxyNamespaceNotReady(cluster *kafscalev1.KafscaleCluster) (string, bool) {
	condition := meta.FindStatusCondition(cluster.Status.Conditions, proxyNamespaceCondition)
	if condition == nil || condition.Status == metav1.ConditionTrue || condition.Reason == proxyNamespaceSharedReason {
		return "", false
	}
	return condition.Message, true
}

type addressPendingKey struct {
	owner *ClusterReconciler
	key   client.ObjectKey
}

var addressPendingState sync.Map

func markAddressPending(r *ClusterReconciler, key client.ObjectKey) {
	addressPendingState.Store(addressPendingKey{owner: r, key: key}, true)
}

func clearAddressPending(r *ClusterReconciler, key client.ObjectKey) {
	addressPendingState.Delete(addressPendingKey{owner: r, key: key})
}

func addressIsPending(r *ClusterReconciler, key client.ObjectKey) bool {
	_, ok := addressPendingState.Load(addressPendingKey{owner: r, key: key})
	return ok
}
