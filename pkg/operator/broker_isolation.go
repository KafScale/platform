// Copyright 2025-2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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
	"crypto/hmac"
	"fmt"
	"sort"
	"strings"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	brokerNamespaceCondition      = "BrokerNamespaceIsolated"
	brokerNamespaceRiskReason     = "BrokerNamespaceNotIsolated"
	brokerPolicyRiskReason        = "BrokerNetworkPolicyNotOwned"
	brokerKeyRotationReason       = "ForwardingKeyRotationRequired"
	brokerKeyMismatchReason       = "ForwardingKeyMismatch"
	brokerHistoryFullReason       = "ForwardingKeyHistoryFull"
	brokerHistoryDamagedReason    = "ForwardingKeyHistoryDamaged"
	proxyIdentitySecretAnnotation = "kafscale.io/identity-secret"
)

var statefulSetPodLabels = []string{"controller-revision-hash", "statefulset.kubernetes.io/pod-name", "apps.kubernetes.io/pod-index"}

func brokerStatefulSetName(cluster *kafscalev1.KafscaleCluster) string {
	return cluster.Name + "-broker"
}

func selectsBrokerPods(selector metav1.LabelSelector, cluster string) bool {
	known := map[string]string{"app": "kafscale-broker", "cluster": cluster}
	for key, value := range selector.MatchLabels {
		if contains(statefulSetPodLabels, key) {
			continue
		}
		if have, ok := known[key]; !ok || have != value {
			return false
		}
	}
	for _, requirement := range selector.MatchExpressions {
		if contains(statefulSetPodLabels, requirement.Key) {
			if requirement.Operator == metav1.LabelSelectorOpDoesNotExist {
				return false
			}
			continue
		}
		value, ok := known[requirement.Key]
		matched := ok && contains(requirement.Values, value)
		switch requirement.Operator {
		case metav1.LabelSelectorOpIn:
			if !matched {
				return false
			}
		case metav1.LabelSelectorOpNotIn:
			if matched {
				return false
			}
		case metav1.LabelSelectorOpExists:
			if !ok {
				return false
			}
		default:
			if ok {
				return false
			}
		}
	}
	return true
}

func envUsesSecret(env []corev1.EnvVar, envFrom []corev1.EnvFromSource, secret string) bool {
	for _, entry := range env {
		if entry.ValueFrom != nil && entry.ValueFrom.SecretKeyRef != nil && entry.ValueFrom.SecretKeyRef.Name == secret {
			return true
		}
	}
	for _, entry := range envFrom {
		if entry.SecretRef != nil && entry.SecretRef.Name == secret {
			return true
		}
	}
	return false
}

func podUsesSecret(spec *corev1.PodSpec, secret string) bool {
	for _, volume := range spec.Volumes {
		if volume.Secret != nil && volume.Secret.SecretName == secret {
			return true
		}
		if volume.Projected != nil {
			for _, source := range volume.Projected.Sources {
				if source.Secret != nil && source.Secret.Name == secret {
					return true
				}
			}
		}
	}
	for _, container := range append(append([]corev1.Container{}, spec.InitContainers...), spec.Containers...) {
		if envUsesSecret(container.Env, container.EnvFrom, secret) {
			return true
		}
	}
	for _, container := range spec.EphemeralContainers {
		if envUsesSecret(container.Env, container.EnvFrom, secret) {
			return true
		}
	}
	return false
}

func strayBrokerPolicyRisks(ctx context.Context, c client.Reader, cluster *kafscalev1.KafscaleCluster) ([]string, error) {
	policies := &networkingv1.NetworkPolicyList{}
	if err := c.List(ctx, policies, client.InNamespace(cluster.Namespace)); err != nil {
		return nil, err
	}
	var risks []string
	for i := range policies.Items {
		policy := &policies.Items[i]
		if policy.Name == cluster.Name+"-broker-kafka" && metav1.IsControlledBy(policy, cluster) {
			continue
		}
		if selectsBrokerPods(policy.Spec.PodSelector, cluster.Name) {
			risks = append(risks, fmt.Sprintf("NetworkPolicy %s selects the broker pods and the operator does not own it", policy.Name))
		}
	}
	return risks, nil
}

func strayKeyPodRisks(ctx context.Context, c client.Reader, cluster *kafscalev1.KafscaleCluster) ([]string, error) {
	secret := cluster.Spec.Security.IdentitySecretRef
	if secret == "" {
		return nil, nil
	}
	pods := &corev1.PodList{}
	if err := c.List(ctx, pods, client.InNamespace(cluster.Namespace)); err != nil {
		return nil, err
	}
	var risks []string
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !podUsesSecret(&pod.Spec, secret) {
			continue
		}
		if owner := metav1.GetControllerOf(pod); owner != nil && owner.Kind == "StatefulSet" && owner.Name == brokerStatefulSetName(cluster) {
			continue
		}
		risks = append(risks, fmt.Sprintf("Pod %s uses the forwarding key Secret %s but the broker StatefulSet does not manage it", pod.Name, secret))
	}
	return risks, nil
}

func brokerNamespaceRisks(ctx context.Context, c client.Reader, cluster *kafscalev1.KafscaleCluster) ([]string, []string, error) {
	exposures, err := NamespaceRisks(ctx, c, IsolationScope{Namespace: cluster.Namespace, OperatorUser: operatorUserFromEnv(), TrustedSubjects: trustedSubjectsFromEnv()})
	if err != nil {
		return nil, nil, err
	}
	pods, err := strayKeyPodRisks(ctx, c, cluster)
	if err != nil {
		return nil, nil, err
	}
	policies, err := strayBrokerPolicyRisks(ctx, c, cluster)
	if err != nil {
		return nil, nil, err
	}
	exposures = append(exposures, pods...)
	sort.Strings(exposures)
	sort.Strings(policies)
	return exposures, policies, nil
}

func identityKey(ctx context.Context, c client.Reader, namespace, name string) ([]byte, error) {
	secret := &corev1.Secret{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, secret); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return secret.Data["key"], nil
}

func rotationMessage(cluster *kafscalev1.KafscaleCluster, missing bool) string {
	secret := cluster.Spec.Security.IdentitySecretRef
	if missing {
		return fmt.Sprintf("the forwarding key Secret %s has no key, and an earlier key was readable by a subject or Pod that no longer has access; write a new key to it and to its copy in the namespace %s", secret, proxyNamespace(cluster))
	}
	return fmt.Sprintf("the forwarding key in Secret %s was readable by a subject or Pod that no longer has access, and it may have kept a copy; write a new key to it and to its copy in the namespace %s, and remove the workloads that subject created", secret, proxyNamespace(cluster))
}

func (r *ClusterReconciler) brokerNamespaceState(ctx context.Context, cluster *kafscalev1.KafscaleCluster) (metav1.Condition, error) {
	condition := metav1.Condition{Type: brokerNamespaceCondition, Status: metav1.ConditionFalse}
	exposures, policies, err := brokerNamespaceRisks(ctx, r.isolationReader(), cluster)
	if err != nil {
		return condition, err
	}
	proxy := meta.FindStatusCondition(cluster.Status.Conditions, proxyNamespaceCondition)
	proxyExposed := proxy != nil && proxy.Reason == proxyNamespaceRiskReason
	pendingKey := unsavedKeysKey{owner: r, cluster: cluster.Namespace + "/" + cluster.Name}
	var pending pendingKeys
	if stored, ok := unsavedKeys.Load(pendingKey); ok {
		pending = stored.(pendingKeys)
	}
	failedCondition := func(err error) (metav1.Condition, error) {
		if len(exposures) > 0 {
			condition.Reason = brokerNamespaceRiskReason
			condition.Message = strings.Join(append(exposures, policies...), "; ") + "; could not save/check key history: " + err.Error()
		}
		return condition, err
	}
	fail := func(err error) (metav1.Condition, error) {
		pending.recheck = pending.recheck || len(exposures) > 0 || proxyExposed
		if !pending.empty() {
			unsavedKeys.Store(pendingKey, pending)
		}
		return failedCondition(err)
	}
	var key, proxyKey []byte
	allowed := false
	if name := cluster.Spec.Security.IdentitySecretRef; name != "" {
		if key, err = identityKey(ctx, r.Client, cluster.Namespace, name); err != nil {
			return fail(err)
		}
		if len(exposures) > 0 || pending.recheck {
			pending.add(key)
		}
		if allowed, err = r.proxyNamespaceAllowed(ctx, cluster); err != nil {
			return fail(err)
		}
		if allowed {
			if proxyKey, err = identityKey(ctx, r.Client, proxyNamespace(cluster), name); err != nil {
				return fail(err)
			}
		}
	}
	if proxyExposed || pending.recheck {
		pending.add(proxyKey)
	}
	pending.recheck = false
	history, err := recordKeys(ctx, r.Client, cluster, pending)
	if err == nil && history.state != historyDamaged || pending.empty() {
		unsavedKeys.Delete(pendingKey)
	} else {
		unsavedKeys.Store(pendingKey, pending)
	}
	if err != nil {
		return failedCondition(err)
	}
	current := history.fingerprint(key)
	switch {
	case len(exposures) > 0:
		condition.Reason, condition.Message = brokerNamespaceRiskReason, strings.Join(append(exposures, policies...), "; ")
	case history.state == historyDamaged:
		condition.Reason, condition.Message = brokerHistoryDamagedReason, fmt.Sprintf("the forwarding key history %s of this cluster in the operator namespace is missing or damaged, so the operator cannot tell whether the current key was exposed; an administrator must rotate the forwarding key and reset the history", keyHistoryName(cluster))
	case history.state == historyFull:
		condition.Reason, condition.Message = brokerHistoryFullReason, fmt.Sprintf("the forwarding key history %s of this cluster holds more than %d exposed keys; an administrator must rotate the forwarding key and reset the history", keyHistoryName(cluster), keyHistoryCap)
	case len(history.seen) > 0 && (current == "" || contains(history.seen, current)):
		condition.Reason, condition.Message = brokerKeyRotationReason, strings.Join(append([]string{rotationMessage(cluster, current == "")}, policies...), "; ")
	case proxy != nil && proxy.Status == metav1.ConditionTrue && len(key) > 0 && (len(proxyKey) > 0 || allowed && len(history.seen) > 0) && !hmac.Equal(key, proxyKey):
		condition.Reason, condition.Message = brokerKeyMismatchReason, strings.Join(append([]string{fmt.Sprintf("the forwarding key Secret %s in the namespace %s is missing, has no key or holds a different key than the one in %s; write the same key to both", cluster.Spec.Security.IdentitySecretRef, proxyNamespace(cluster), cluster.Namespace)}, policies...), "; ")
	case len(policies) > 0:
		condition.Reason, condition.Message = brokerPolicyRiskReason, strings.Join(policies, "; ")
	default:
		condition.Status, condition.Reason, condition.Message = metav1.ConditionTrue, brokerNamespaceCondition, "no non-admin subject can read or delete secrets, delete or write the cluster and its status, or write pods, workloads, services or network policies in the cluster namespace, no other pod references the identity Secret, no other NetworkPolicy selects the broker pods, and the forwarding key was never readable by a subject or Pod that lost access"
	}
	return condition, nil
}

func (r *ClusterReconciler) syncBrokerNamespaceCondition(ctx context.Context, cluster *kafscalev1.KafscaleCluster) {
	if !proxyTLSGuardEnabled() || proxyNamespace(cluster) == cluster.Namespace || meta.FindStatusCondition(cluster.Status.Conditions, proxyNamespaceCondition) == nil && !keyHistoryKept(ctx, r.Client, cluster) {
		meta.RemoveStatusCondition(&cluster.Status.Conditions, brokerNamespaceCondition)
		return
	}
	previous := meta.FindStatusCondition(cluster.Status.Conditions, brokerNamespaceCondition)
	condition, err := r.brokerNamespaceState(ctx, cluster)
	if err != nil {
		if condition.Reason != brokerNamespaceRiskReason && previous != nil && previous.Status == metav1.ConditionFalse {
			ctrl.LoggerFrom(ctx).Info("WARNING: the broker namespace check failed; the last finding is kept", "cluster", cluster.Name, "error", err.Error())
			return
		}
		if condition.Reason != brokerNamespaceRiskReason {
			condition.Status, condition.Reason, condition.Message = metav1.ConditionUnknown, proxyCheckFailedReason, err.Error()
		}
	}
	condition.ObservedGeneration = cluster.Generation
	condition.LastTransitionTime = metav1.Now()
	changed := previous == nil || previous.Status != condition.Status || previous.Message != condition.Message
	meta.SetStatusCondition(&cluster.Status.Conditions, condition)
	if condition.Status == metav1.ConditionTrue {
		return
	}
	ctrl.LoggerFrom(ctx).Info("WARNING: the broker namespace check did not pass", "cluster", cluster.Name, "namespace", cluster.Namespace, "reason", condition.Reason, "message", condition.Message)
	if changed && r.Recorder != nil {
		r.Recorder.Eventf(cluster, nil, corev1.EventTypeWarning, condition.Reason, "Reconcile", "%s", condition.Message)
	}
}

func isolationNotReady(cluster *kafscalev1.KafscaleCluster) (string, string, bool) {
	if message, notReady := proxyNamespaceNotReady(cluster); notReady {
		return proxyNamespaceRiskReason, message, true
	}
	if condition := meta.FindStatusCondition(cluster.Status.Conditions, brokerNamespaceCondition); condition != nil && condition.Status != metav1.ConditionTrue {
		return condition.Reason, condition.Message, true
	}
	return "", "", false
}

func keyHistoryKept(ctx context.Context, c client.Reader, cluster *kafscalev1.KafscaleCluster) bool {
	namespace := operatorNamespaceFromEnv()
	if namespace == "" {
		return false
	}
	history, _, err := readKeyHistory(ctx, c, namespace, cluster)
	return err != nil || history.state != historyEmpty
}

func downgradeDistrust(cluster *kafscalev1.KafscaleCluster) (string, bool) {
	if !proxyTLSGuardEnabled() {
		return "", false
	}
	condition := meta.FindStatusCondition(cluster.Status.Conditions, brokerNamespaceCondition)
	if condition == nil || condition.Status == metav1.ConditionTrue {
		return "", false
	}
	return condition.Reason, true
}
