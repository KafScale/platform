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
	"fmt"
	"sort"
	"strings"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	brokerNamespaceCondition      = "BrokerNamespaceIsolated"
	brokerNamespaceRiskReason     = "BrokerNamespaceNotIsolated"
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

func brokerNamespaceRisks(ctx context.Context, c client.Reader, cluster *kafscalev1.KafscaleCluster) ([]string, error) {
	risks, err := NamespaceRisks(ctx, c, IsolationScope{Namespace: cluster.Namespace, OperatorUser: operatorUserFromEnv(), TrustedSubjects: trustedSubjectsFromEnv()})
	if err != nil {
		return nil, err
	}
	for _, check := range []func(context.Context, client.Reader, *kafscalev1.KafscaleCluster) ([]string, error){strayBrokerPolicyRisks, strayKeyPodRisks} {
		found, err := check(ctx, c, cluster)
		if err != nil {
			return nil, err
		}
		risks = append(risks, found...)
	}
	sort.Strings(risks)
	return risks, nil
}

func (r *ClusterReconciler) syncBrokerNamespaceCondition(ctx context.Context, cluster *kafscalev1.KafscaleCluster) {
	if !proxyTLSGuardEnabled() || proxyNamespace(cluster) == cluster.Namespace || meta.FindStatusCondition(cluster.Status.Conditions, proxyNamespaceCondition) == nil {
		meta.RemoveStatusCondition(&cluster.Status.Conditions, brokerNamespaceCondition)
		return
	}
	risks, err := brokerNamespaceRisks(ctx, r.Client, cluster)
	condition := metav1.Condition{Type: brokerNamespaceCondition, Status: metav1.ConditionTrue, Reason: brokerNamespaceCondition, Message: "no non-admin subject can read secrets or write pods, workloads, services or network policies in the cluster namespace, no other pod uses the forwarding key, and no other NetworkPolicy selects the broker pods"}
	switch {
	case err != nil:
		condition.Status, condition.Reason, condition.Message = metav1.ConditionUnknown, proxyCheckFailedReason, err.Error()
	case len(risks) > 0:
		condition.Status, condition.Reason, condition.Message = metav1.ConditionFalse, brokerNamespaceRiskReason, strings.Join(risks, "; ")
	}
	condition.ObservedGeneration = cluster.Generation
	condition.LastTransitionTime = metav1.Now()
	previous := meta.FindStatusCondition(cluster.Status.Conditions, brokerNamespaceCondition)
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
		return brokerNamespaceRiskReason, condition.Message, true
	}
	return "", "", false
}
