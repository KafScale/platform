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
	"slices"
	"sort"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	proxyTrustedSubjectsEnv   = "KAFSCALE_PROXY_TRUSTED_SUBJECTS"
	endpointSliceServiceLabel = "kubernetes.io/service-name"
	endpointSliceManagedBy    = "endpointslice.kubernetes.io/managed-by"
)

var trustedUsers = []string{"system:kube-controller-manager", "system:kube-scheduler", "system:kube-proxy", "kube-apiserver-kubelet-client"}
var trustedGroups = []string{"system:masters"}
var trustedSliceManagers = []string{"endpointslice-controller.k8s.io", "endpointslicemirroring-controller.k8s.io"}

type IsolationScope struct {
	Namespace        string
	OperatorUser     string
	TrustedSubjects  []string
	BrokerNamespaces []string
	Deployment       string
	PodLabels        map[string]string
	Services         []string
}

func operatorUserFromEnv() string {
	name := os.Getenv(proxyOperatorServiceAccount)
	if name == "" {
		return ""
	}
	return fmt.Sprintf("system:serviceaccount:%s:%s", os.Getenv(proxyOperatorNamespaceEnvKey), name)
}

func trustedSubjectsFromEnv() []string {
	return splitList(os.Getenv(proxyTrustedSubjectsEnv))
}

func splitList(value string) []string {
	var out []string
	for _, part := range strings.Split(value, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

func contains(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

func trustedSubject(subject rbacv1.Subject, scope IsolationScope) bool {
	switch subject.Kind {
	case rbacv1.ServiceAccountKind:
		full := fmt.Sprintf("system:serviceaccount:%s:%s", subject.Namespace, subject.Name)
		return subject.Namespace == "kube-system" || (scope.OperatorUser != "" && full == scope.OperatorUser) || contains(scope.TrustedSubjects, full)
	case rbacv1.UserKind:
		return contains(trustedUsers, subject.Name) || contains(scope.TrustedSubjects, subject.Name)
	case rbacv1.GroupKind:
		return contains(trustedGroups, subject.Name) || contains(scope.TrustedSubjects, subject.Name)
	}
	return false
}

func ruleResource(resources []string, name string) bool {
	group, sub, hasSub := strings.Cut(name, "/")
	for _, resource := range resources {
		switch {
		case resource == "*" || resource == name:
			return true
		case hasSub && (resource == group+"/*" || resource == "*/"+sub):
			return true
		}
	}
	return false
}

func ruleVerb(verbs []string, wanted ...string) bool {
	for _, verb := range verbs {
		if verb == "*" || contains(wanted, verb) {
			return true
		}
	}
	return false
}

var riskyWriteResources = []string{"pods", "pods/exec", "pods/attach", "pods/ephemeralcontainers", "services", "services/status", "endpoints", "endpointslices", "deployments", "replicasets", "statefulsets", "daemonsets", "jobs", "cronjobs", "serviceaccounts/token", "secrets", "networkpolicies", "kafscaleclusters", "kafscaleclusters/status"}

var impersonatedResources = []string{"users", "groups", "serviceaccounts", "uids", "userextras/*"}

var boundResources = []string{"roles", "clusterroles"}

var admissionResources = []string{"validatingadmissionpolicies", "validatingadmissionpolicybindings", "mutatingadmissionpolicies", "mutatingadmissionpolicybindings", "validatingwebhookconfigurations", "mutatingwebhookconfigurations", "clusterproxytlsfloors"}

var riskyGrants = []struct {
	verbs, resources []string
}{
	{[]string{"bind", "escalate"}, boundResources},
	{[]string{"create", "update", "patch"}, riskyWriteResources},
	{[]string{"get", "list", "watch"}, []string{"secrets"}},
	{[]string{"delete", "deletecollection"}, []string{"secrets", "kafscaleclusters"}},
	{[]string{"update", "patch", "delete", "deletecollection"}, []string{"namespaces"}},
	{[]string{"update", "patch"}, []string{"namespaces/status", "namespaces/finalize"}},
	{[]string{"get"}, []string{"pods/exec", "pods/attach"}},
	{[]string{"get", "create"}, []string{"nodes/proxy"}},
	{[]string{"create", "update", "patch", "delete", "deletecollection"}, admissionResources},
	{[]string{"update", "patch"}, []string{"certificatesigningrequests/approval"}},
	{[]string{"approve"}, []string{"signers"}},
}

func ruleCovers(rule rbacv1.PolicyRule, resources []string) bool {
	for _, resource := range resources {
		if ruleResource(rule.Resources, resource) {
			return true
		}
	}
	return false
}

func riskyRule(rule rbacv1.PolicyRule) bool {
	if contains(rule.Verbs, "*") {
		return true
	}
	if ruleVerb(rule.Verbs, "impersonate") && (ruleCovers(rule, impersonatedResources) || slices.ContainsFunc(rule.Resources, func(resource string) bool { return strings.HasPrefix(resource, "userextras/") })) {
		return true
	}
	for _, grant := range riskyGrants {
		if ruleVerb(rule.Verbs, grant.verbs...) && ruleCovers(rule, grant.resources) {
			return true
		}
	}
	return false
}

func grantsEverything(rules []rbacv1.PolicyRule) bool {
	for _, rule := range rules {
		if contains(rule.APIGroups, "*") && contains(rule.Resources, "*") && contains(rule.Verbs, "*") && len(rule.ResourceNames) == 0 {
			return true
		}
	}
	return false
}

func bindingRisks(ctx context.Context, c client.Reader, scope IsolationScope) ([]string, error) {
	type binding struct {
		kind, name  string
		clusterWide bool
		ref         rbacv1.RoleRef
		subjects    []rbacv1.Subject
	}
	var bindings []binding
	roleBindings := &rbacv1.RoleBindingList{}
	if err := c.List(ctx, roleBindings, client.InNamespace(scope.Namespace)); err != nil {
		return nil, err
	}
	for _, rb := range roleBindings.Items {
		bindings = append(bindings, binding{"RoleBinding", rb.Name, false, rb.RoleRef, rb.Subjects})
	}
	clusterBindings := &rbacv1.ClusterRoleBindingList{}
	if err := c.List(ctx, clusterBindings); err != nil {
		return nil, err
	}
	for _, crb := range clusterBindings.Items {
		bindings = append(bindings, binding{"ClusterRoleBinding", crb.Name, true, crb.RoleRef, crb.Subjects})
	}
	var risks []string
	for _, b := range bindings {
		if b.clusterWide && b.ref.Name == "cluster-admin" {
			continue
		}
		rules, err := roleRules(ctx, c, scope.Namespace, b.ref)
		if err != nil {
			return nil, err
		}
		if b.clusterWide && grantsEverything(rules) {
			continue
		}
		risky := b.ref.Name == "cluster-admin"
		for _, rule := range rules {
			risky = risky || riskyRule(rule)
		}
		if !risky {
			continue
		}
		for _, subject := range b.subjects {
			if !trustedSubject(subject, scope) {
				risks = append(risks, fmt.Sprintf("%s %s grants %s to %s %s", b.kind, b.name, b.ref.Name, subject.Kind, subject.Name))
			}
		}
	}
	return risks, nil
}

func roleRules(ctx context.Context, c client.Reader, namespace string, ref rbacv1.RoleRef) ([]rbacv1.PolicyRule, error) {
	if ref.Kind == "Role" {
		role := &rbacv1.Role{}
		err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: ref.Name}, role)
		return role.Rules, client.IgnoreNotFound(err)
	}
	role := &rbacv1.ClusterRole{}
	err := c.Get(ctx, client.ObjectKey{Name: ref.Name}, role)
	return role.Rules, client.IgnoreNotFound(err)
}

func labelsMatch(selector, labels map[string]string) bool {
	if len(selector) == 0 {
		return false
	}
	for key, value := range selector {
		if labels[key] != value {
			return false
		}
	}
	return true
}

func podManagedByProxy(ctx context.Context, c client.Reader, pod *corev1.Pod, deployment *appsv1.Deployment) (bool, error) {
	ref := metav1.GetControllerOf(pod)
	if ref == nil || ref.Kind != "ReplicaSet" {
		return false, nil
	}
	rs := &appsv1.ReplicaSet{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: pod.Namespace, Name: ref.Name}, rs); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	owner := metav1.GetControllerOf(rs)
	return rs.UID == ref.UID && owner != nil && owner.Kind == "Deployment" && owner.Name == deployment.Name && owner.UID == deployment.UID, nil
}

func strayPodRisks(ctx context.Context, c client.Reader, scope IsolationScope) ([]string, error) {
	pods := &corev1.PodList{}
	if err := c.List(ctx, pods, client.InNamespace(scope.Namespace)); err != nil {
		return nil, err
	}
	deployment := &appsv1.Deployment{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: scope.Namespace, Name: scope.Deployment}, deployment); err != nil && !apierrors.IsNotFound(err) {
		return nil, err
	}
	var risks []string
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !labelsMatch(scope.PodLabels, pod.Labels) {
			continue
		}
		managed, err := podManagedByProxy(ctx, c, pod, deployment)
		if err != nil {
			return nil, err
		}
		if !managed {
			risks = append(risks, fmt.Sprintf("Pod %s carries the proxy labels but the proxy Deployment %s does not manage it", pod.Name, scope.Deployment))
		}
	}
	return risks, nil
}

func strayServiceRisks(ctx context.Context, c client.Reader, scope IsolationScope) ([]string, error) {
	services := &corev1.ServiceList{}
	if err := c.List(ctx, services, client.InNamespace(scope.Namespace)); err != nil {
		return nil, err
	}
	var risks []string
	for _, svc := range services.Items {
		if contains(scope.Services, svc.Name) {
			continue
		}
		if len(svc.Spec.Selector) > 0 && labelsMatch(svc.Spec.Selector, scope.PodLabels) {
			risks = append(risks, fmt.Sprintf("Service %s selects the proxy pods", svc.Name))
		}
	}
	return risks, nil
}

func ForeignEndpointSlices(ctx context.Context, c client.Reader, namespace string, services []string) ([]discoveryv1.EndpointSlice, error) {
	slices := &discoveryv1.EndpointSliceList{}
	if err := c.List(ctx, slices, client.InNamespace(namespace)); err != nil {
		return nil, err
	}
	var foreign []discoveryv1.EndpointSlice
	for _, slice := range slices.Items {
		if contains(services, slice.Labels[endpointSliceServiceLabel]) && !contains(trustedSliceManagers, slice.Labels[endpointSliceManagedBy]) {
			foreign = append(foreign, slice)
		}
	}
	return foreign, nil
}

func foreignSliceRisks(ctx context.Context, c client.Reader, scope IsolationScope) ([]string, error) {
	foreign, err := ForeignEndpointSlices(ctx, c, scope.Namespace, scope.Services)
	if err != nil {
		return nil, err
	}
	var risks []string
	for _, slice := range foreign {
		risks = append(risks, fmt.Sprintf("EndpointSlice %s for Service %s is not managed by the Kubernetes endpoint controllers", slice.Name, slice.Labels[endpointSliceServiceLabel]))
	}
	return risks, nil
}

func NamespaceRisks(ctx context.Context, c client.Reader, scope IsolationScope) ([]string, error) {
	var risks []string
	if contains(scope.BrokerNamespaces, scope.Namespace) {
		risks = append(risks, fmt.Sprintf("the namespace %s is also a broker namespace; use a dedicated namespace", scope.Namespace))
	}
	checks := []func(context.Context, client.Reader, IsolationScope) ([]string, error){bindingRisks}
	if scope.Deployment != "" {
		checks = append(checks, strayPodRisks, strayServiceRisks, foreignSliceRisks)
	}
	for _, check := range checks {
		found, err := check(ctx, c, scope)
		if err != nil {
			return nil, err
		}
		risks = append(risks, found...)
	}
	sort.Strings(risks)
	return risks, nil
}
