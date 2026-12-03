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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	proxyTLSDowngradeReason           = "ProxyTLSDowngrade"
	proxyTLSRestoreReason             = "ProxyTLSPolicyRestored"
	proxyTLSDowngradeBlockedReason    = "ProxyTLSPolicyDowngradeBlocked"
	proxyTLSDowngradeBlockedCondition = "ProxyTLSPolicyDowngradeBlocked"
	proxyTLSPolicyAnnotation          = "kafscale.io/proxy-tls-policy"
	proxyTLSAllowDowngradeAnnotation  = "kafscale.io/pq-allow-downgrade"
	proxyTLSFloorApp                  = "kafscale-proxy-tls-floor"
)

var proxyTLSFloorGVK = schema.GroupVersionKind{Group: "kafscale.io", Version: "v1", Kind: "ProxyTLSFloor"}

func proxyTLSPolicy(cluster *kafscalev1.KafscaleCluster) (authn.PQPolicy, error) {
	spec := cluster.Spec.Proxy.TLS.PQ
	policy, err := authn.ParsePQPolicy(spec.Profile, strconv.FormatBool(spec.RequirePQ))
	if err != nil {
		return authn.PQPolicy{}, err
	}
	if policy.Enforced() && cluster.Spec.LfsProxy.Enabled && cluster.Spec.Security.TLSSecretRef == "" {
		return authn.PQPolicy{}, errors.New("spec.proxy.tls.pq requires spec.security.tlsSecretRef, because the proxy needs a TLS listener to apply it to")
	}
	return policy, nil
}

func proxyTLSRank(policy authn.PQPolicy) int {
	switch policy.Profile {
	case authn.TLSProfileStrict:
		return 2
	case authn.TLSProfileHybridCNSA:
		return 1
	}
	return 0
}

func proxyTLSWeaker(next, current authn.PQPolicy) bool {
	return proxyTLSRank(next) < proxyTLSRank(current) || (current.RequirePQ && !next.RequirePQ)
}

func strongestProxyTLSPolicy(policies ...authn.PQPolicy) authn.PQPolicy {
	var best authn.PQPolicy
	for _, policy := range policies {
		if proxyTLSRank(policy) > proxyTLSRank(best) {
			best.Profile = policy.Profile
		}
		if policy.RequirePQ {
			best.RequirePQ = true
		}
	}
	return best
}

func proxyTLSEnvPolicy(env []corev1.EnvVar) authn.PQPolicy {
	var profile, requirePQ string
	for _, entry := range env {
		switch entry.Name {
		case authn.TLSProfileEnv:
			profile = entry.Value
		case authn.TLSRequirePQEnv:
			requirePQ = entry.Value
		}
	}
	policy, err := authn.ParsePQPolicy(profile, requirePQ)
	if err != nil {
		return authn.PQPolicy{}
	}
	return policy
}

func applyProxyTLSPolicy(container *corev1.Container, policy authn.PQPolicy) {
	env := container.Env[:0]
	for _, entry := range container.Env {
		if entry.Name != authn.TLSProfileEnv && entry.Name != authn.TLSRequirePQEnv {
			env = append(env, entry)
		}
	}
	container.Env = env
	if !policy.Enforced() {
		return
	}
	container.Env = append(container.Env,
		corev1.EnvVar{Name: authn.TLSProfileEnv, Value: policy.Profile},
		corev1.EnvVar{Name: authn.TLSRequirePQEnv, Value: strconv.FormatBool(policy.RequirePQ)},
	)
}

func applyLFSHTTPTLS(container *corev1.Container, policy authn.PQPolicy) {
	if !policy.Enforced() {
		return
	}
	container.Env = append(container.Env,
		corev1.EnvVar{Name: "KAFSCALE_LFS_PROXY_HTTP_TLS_ENABLED", Value: "true"},
		corev1.EnvVar{Name: "KAFSCALE_LFS_PROXY_HTTP_TLS_CERT_FILE", Value: kafkaSecurityPath + "/tls/tls.crt"},
		corev1.EnvVar{Name: "KAFSCALE_LFS_PROXY_HTTP_TLS_KEY_FILE", Value: kafkaSecurityPath + "/tls/tls.key"},
	)
}

func shortenWithHash(prefix, name, suffix string, limit int) string {
	full := prefix + name + suffix
	if len(full) <= limit {
		return full
	}
	sum := sha256.Sum256([]byte(name))
	tag := "-" + hex.EncodeToString(sum[:4])
	keep := limit - len(suffix) - len(tag)
	head := strings.TrimRight(prefix+name, "-.")
	if len(head) > keep {
		head = strings.TrimRight(head[:keep], "-.")
	}
	return head + tag + suffix
}

func proxyTLSFloorName(cluster *kafscalev1.KafscaleCluster) string {
	return shortenWithHash("kafscale-", cluster.Name, "-proxy-tls-floor", 63)
}

func proxyTLSFloorLabel(cluster *kafscalev1.KafscaleCluster) string {
	return shortenWithHash("", cluster.Name, "", 63)
}

func proxyTLSPolicyAnnotationValue(policy authn.PQPolicy) string {
	return "profile=" + policy.Profile + ",requirePQ=" + strconv.FormatBool(policy.RequirePQ)
}

func parseProxyTLSPolicyAnnotation(value string) (authn.PQPolicy, bool) {
	if value == "" {
		return authn.PQPolicy{}, false
	}
	var profile, requirePQ string
	for _, part := range strings.Split(value, ",") {
		key, val, ok := strings.Cut(part, "=")
		if !ok {
			return authn.PQPolicy{}, false
		}
		switch key {
		case "profile":
			profile = val
		case "requirePQ":
			requirePQ = val
		default:
			return authn.PQPolicy{}, false
		}
	}
	policy, err := authn.ParsePQPolicy(profile, requirePQ)
	if err != nil {
		return authn.PQPolicy{}, false
	}
	return policy, true
}

func newProxyTLSFloor(cluster *kafscalev1.KafscaleCluster) *unstructured.Unstructured {
	floor := &unstructured.Unstructured{}
	floor.SetGroupVersionKind(proxyTLSFloorGVK)
	floor.SetName(proxyTLSFloorName(cluster))
	floor.SetNamespace(cluster.Namespace)
	return floor
}

func (r *ClusterReconciler) loadProxyTLSFloor(ctx context.Context, cluster *kafscalev1.KafscaleCluster) (*unstructured.Unstructured, error) {
	floor := newProxyTLSFloor(cluster)
	err := r.Client.Get(ctx, client.ObjectKeyFromObject(floor), floor)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return floor, nil
}

func proxyTLSFloorSpecPolicy(floor *unstructured.Unstructured) (authn.PQPolicy, error) {
	profile, _, _ := unstructured.NestedString(floor.Object, "spec", "profile")
	requirePQ, _, _ := unstructured.NestedBool(floor.Object, "spec", "requirePQ")
	return authn.ParsePQPolicy(profile, strconv.FormatBool(requirePQ))
}

func (r *ClusterReconciler) proxyTLSFloorPolicy(ctx context.Context, cluster *kafscalev1.KafscaleCluster) (authn.PQPolicy, error) {
	floor, err := r.loadProxyTLSFloor(ctx, cluster)
	if err != nil || floor == nil {
		return authn.PQPolicy{}, err
	}
	return proxyTLSFloorSpecPolicy(floor)
}

func lfsProxyImageFor(cluster *kafscalev1.KafscaleCluster) string {
	if image := strings.TrimSpace(cluster.Spec.LfsProxy.Image); image != "" {
		return image
	}
	return lfsProxyImage
}

func lfsProxyTargetPorts(cluster *kafscalev1.KafscaleCluster) []string {
	spec := cluster.Spec.LfsProxy
	ports := []string{strconv.Itoa(int(lfsProxyPort(spec)))}
	if lfsProxyHTTPEnabled(spec) {
		ports = append(ports, strconv.Itoa(int(lfsProxyHTTPPort(spec))))
	}
	if lfsProxyMetricsEnabled(spec) {
		ports = append(ports, strconv.Itoa(int(lfsProxyMetricsPort(spec))))
	}
	return ports
}

func (r *ClusterReconciler) applyProxyTLSFloor(ctx context.Context, cluster *kafscalev1.KafscaleCluster, policy authn.PQPolicy) error {
	floor, err := r.loadProxyTLSFloor(ctx, cluster)
	if err != nil {
		return err
	}
	if floor == nil {
		if !policy.Enforced() {
			return nil
		}
		floor = newProxyTLSFloor(cluster)
		fillProxyTLSFloor(floor, cluster, policy)
		if err := r.Client.Create(ctx, floor); err != nil {
			if meta.IsNoMatchError(err) {
				return fmt.Errorf("the ProxyTLSFloor CRD is missing; apply deploy/helm/kafscale/crds/proxytlsfloors.yaml first: %w", err)
			}
			return err
		}
		return nil
	}
	stored, err := proxyTLSFloorSpecPolicy(floor)
	if err != nil {
		return err
	}
	annotations := floor.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	weaker := proxyTLSWeaker(policy, stored)
	if weaker && annotations[proxyTLSAllowDowngradeAnnotation] != "true" {
		annotations[proxyTLSAllowDowngradeAnnotation] = "true"
		floor.SetAnnotations(annotations)
		if err := r.Client.Update(ctx, floor); err != nil {
			return err
		}
	}
	before := floor.DeepCopy()
	fillProxyTLSFloor(floor, cluster, policy)
	annotations = floor.GetAnnotations()
	if !weaker {
		delete(annotations, proxyTLSAllowDowngradeAnnotation)
	}
	floor.SetAnnotations(annotations)
	if equality.Semantic.DeepEqual(before.Object, floor.Object) {
		return nil
	}
	return r.Client.Update(ctx, floor)
}

func fillProxyTLSFloor(floor *unstructured.Unstructured, cluster *kafscalev1.KafscaleCluster, policy authn.PQPolicy) {
	labels := floor.GetLabels()
	if labels == nil {
		labels = map[string]string{}
	}
	labels["app"] = proxyTLSFloorApp
	labels["cluster"] = proxyTLSFloorLabel(cluster)
	floor.SetLabels(labels)
	annotations := floor.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations["kafscale.io/cluster"] = cluster.Name
	floor.SetAnnotations(annotations)
	_ = unstructured.SetNestedField(floor.Object, policy.Profile, "spec", "profile")
	_ = unstructured.SetNestedField(floor.Object, policy.RequirePQ, "spec", "requirePQ")
	_ = unstructured.SetNestedField(floor.Object, lfsProxyImageFor(cluster), "spec", "image")
	_ = unstructured.SetNestedStringSlice(floor.Object, lfsProxyTargetPorts(cluster), "spec", "ports")
}

func (r *ClusterReconciler) resolveProxyTLSPolicy(ctx context.Context, cluster *kafscalev1.KafscaleCluster, liveEnv []corev1.EnvVar, liveAnn string) (authn.PQPolicy, bool, error) {
	spec, err := proxyTLSPolicy(cluster)
	if err != nil {
		return authn.PQPolicy{}, false, err
	}
	floor, err := r.proxyTLSFloorPolicy(ctx, cluster)
	if err != nil {
		return authn.PQPolicy{}, false, err
	}
	held := strongestProxyTLSPolicy(floor, proxyTLSEnvPolicy(liveEnv))
	if parsed, ok := parseProxyTLSPolicyAnnotation(liveAnn); ok {
		held = strongestProxyTLSPolicy(held, parsed)
	}
	if proxyTLSWeaker(spec, held) && !cluster.Spec.Proxy.TLS.PQ.AllowDowngrade {
		return held, true, nil
	}
	return spec, false, nil
}

func (r *ClusterReconciler) reportProxyTLSEvents(ctx context.Context, cluster *kafscalev1.KafscaleCluster, beforeEnv []corev1.EnvVar, beforeAnn string, applied authn.PQPolicy, blocked bool, result controllerutil.OperationResult) {
	logger := ctrl.LoggerFrom(ctx).WithValues("cluster", cluster.Name, "profile", applied.Profile, "require_pq", applied.RequirePQ)
	if blocked {
		logger.Info("WARNING: proxy TLS post-quantum policy downgrade refused; set spec.proxy.tls.pq.allowDowngrade to apply the weaker spec")
		if r.Recorder != nil {
			r.Recorder.Eventf(cluster, nil, corev1.EventTypeWarning, proxyTLSDowngradeBlockedReason, "Blocked", "proxy TLS policy downgrade to profile %q require_pq=%t was refused; the last applied policy was kept. Set spec.proxy.tls.pq.allowDowngrade to true to apply it, then set it back to false", cluster.Spec.Proxy.TLS.PQ.Profile, cluster.Spec.Proxy.TLS.PQ.RequirePQ)
		}
	}
	if r.Recorder == nil || result != controllerutil.OperationResultUpdated {
		return
	}
	beforeEnvPolicy := proxyTLSEnvPolicy(beforeEnv)
	beforeAnnPolicy, hasAnn := parseProxyTLSPolicyAnnotation(beforeAnn)
	if hasAnn && beforeEnvPolicy != beforeAnnPolicy {
		eventType := corev1.EventTypeNormal
		if proxyTLSWeaker(beforeEnvPolicy, beforeAnnPolicy) {
			eventType = corev1.EventTypeWarning
		}
		logger.Info("proxy TLS post-quantum policy restored after a Deployment edit")
		r.Recorder.Eventf(cluster, nil, eventType, proxyTLSRestoreReason, "Reconcile", "proxy TLS policy restored to profile %q require_pq=%t after a Deployment edit", applied.Profile, applied.RequirePQ)
	}
	if hasAnn && proxyTLSWeaker(applied, beforeAnnPolicy) && cluster.Spec.Proxy.TLS.PQ.AllowDowngrade {
		logger.Info("WARNING: proxy TLS post-quantum policy downgraded; set spec.proxy.tls.pq.allowDowngrade back to false")
		r.Recorder.Eventf(cluster, nil, corev1.EventTypeWarning, proxyTLSDowngradeReason, "Downgrade", "proxy TLS policy downgraded from profile %q require_pq=%t to profile %q require_pq=%t; set spec.proxy.tls.pq.allowDowngrade back to false", beforeAnnPolicy.Profile, beforeAnnPolicy.RequirePQ, applied.Profile, applied.RequirePQ)
	}
}

func (r *ClusterReconciler) setProxyTLSDowngradeCondition(cluster *kafscalev1.KafscaleCluster, blocked bool, applied authn.PQPolicy) {
	condition := metav1.Condition{
		Type:               proxyTLSDowngradeBlockedCondition,
		ObservedGeneration: cluster.Generation,
		LastTransitionTime: metav1.Now(),
	}
	if blocked {
		condition.Status = metav1.ConditionTrue
		condition.Reason = proxyTLSDowngradeBlockedReason
		condition.Message = fmt.Sprintf("spec.proxy.tls.pq is weaker than the last applied policy (profile %q require_pq=%t); set allowDowngrade to apply it", applied.Profile, applied.RequirePQ)
	} else {
		condition.Status = metav1.ConditionFalse
		condition.Reason = "ProxyTLSPolicyApplied"
		condition.Message = fmt.Sprintf("proxy TLS policy is profile %q require_pq=%t", applied.Profile, applied.RequirePQ)
	}
	meta.SetStatusCondition(&cluster.Status.Conditions, condition)
}

func (r *ClusterReconciler) loadLiveProxyTLS(ctx context.Context, deploy *appsv1.Deployment) ([]corev1.EnvVar, string, error) {
	key := client.ObjectKeyFromObject(deploy)
	if err := r.Client.Get(ctx, key, deploy); err != nil {
		if !apierrors.IsNotFound(err) {
			return nil, "", err
		}
		*deploy = appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}}
		return nil, "", nil
	}
	if len(deploy.Spec.Template.Spec.Containers) == 0 {
		return nil, "", nil
	}
	return append([]corev1.EnvVar(nil), deploy.Spec.Template.Spec.Containers[0].Env...), deploy.Annotations[proxyTLSPolicyAnnotation], nil
}

func (r *ClusterReconciler) settleProxyTLS(ctx context.Context, cluster *kafscalev1.KafscaleCluster, liveEnv []corev1.EnvVar, liveAnn string) (authn.PQPolicy, bool, error) {
	applied, blocked, err := r.resolveProxyTLSPolicy(ctx, cluster, liveEnv, liveAnn)
	if err != nil {
		return authn.PQPolicy{}, false, err
	}
	if !blocked {
		if err := r.applyProxyTLSFloor(ctx, cluster, applied); err != nil {
			return authn.PQPolicy{}, false, err
		}
	}
	return applied, blocked, nil
}

func stampProxyTLS(deploy *appsv1.Deployment, applied authn.PQPolicy, lfsHTTP bool) {
	if deploy.Annotations == nil {
		deploy.Annotations = map[string]string{}
	}
	deploy.Annotations[proxyTLSPolicyAnnotation] = proxyTLSPolicyAnnotationValue(applied)
	container := &deploy.Spec.Template.Spec.Containers[0]
	applyProxyTLSPolicy(container, applied)
	if lfsHTTP {
		applyLFSHTTPTLS(container, applied)
	}
}

func (r *ClusterReconciler) recordProxyTLS(ctx context.Context, cluster *kafscalev1.KafscaleCluster, liveEnv []corev1.EnvVar, liveAnn string, applied authn.PQPolicy, blocked bool, result controllerutil.OperationResult) {
	previous := meta.FindStatusCondition(cluster.Status.Conditions, proxyTLSDowngradeBlockedCondition)
	newlyBlocked := blocked && (previous == nil || previous.Status != metav1.ConditionTrue)
	r.reportProxyTLSEvents(ctx, cluster, liveEnv, liveAnn, applied, newlyBlocked, result)
	r.setProxyTLSDowngradeCondition(cluster, blocked, applied)
}
