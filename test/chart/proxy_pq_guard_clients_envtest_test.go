//go:build e2e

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

package chart

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/pkg/authn"
	"github.com/KafScale/platform/v2/pkg/operator"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestProxyPQGuardClientRBAC(t *testing.T) {
	p := startPQCluster(t)
	p.namespace(admissionNamespace)
	p.namespace("unrelated")
	if err := p.apply(renderDocs(t, "templates/console-rbac.yaml")); err != nil {
		t.Fatal(err)
	}
	kube, err := kubernetes.NewForConfig(p.cfg)
	if err != nil {
		t.Fatal(err)
	}
	console := "system:serviceaccount:" + admissionNamespace + ":pq-kafscale-console"
	proxy := "system:serviceaccount:" + admissionNamespace + ":pq-kafscale-proxy-guard"
	allowed := func(user, namespace, group, resource, verb string) bool {
		attributes := &authorizationv1.ResourceAttributes{Namespace: namespace, Group: group, Resource: resource, Verb: verb}
		if parts := strings.SplitN(resource, "/", 2); len(parts) == 2 {
			attributes.Resource, attributes.Subresource = parts[0], parts[1]
		}
		result, err := kube.AuthorizationV1().SubjectAccessReviews().Create(context.Background(), &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{User: user, Groups: []string{"system:authenticated"}, ResourceAttributes: attributes}}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return result.Status.Allowed
	}
	if err := wait.PollUntilContextTimeout(context.Background(), 50*time.Millisecond, 10*time.Second, true, func(context.Context) (bool, error) {
		return allowed(console, admissionNamespace, "", "pods", "list") && allowed(console, admissionNamespace, "rbac.authorization.k8s.io", "rolebindings", "list") && allowed(console, "", "rbac.authorization.k8s.io", "clusterrolebindings", "list") && allowed(proxy, "", "authentication.k8s.io", "tokenreviews", "create"), nil
	}); err != nil {
		t.Fatal(err)
	}
	if allowed(console, "unrelated", "", "pods", "list") || allowed(console, admissionNamespace, "", "pods/proxy", "get") || allowed(console, "", "authentication.k8s.io", "tokenreviews", "create") {
		t.Fatal("console has out-of-scope privileges")
	}
	if !allowed(console, admissionNamespace, "rbac.authorization.k8s.io", "rolebindings", "list") || !allowed(console, "", "rbac.authorization.k8s.io", "clusterrolebindings", "list") || allowed(console, "unrelated", "rbac.authorization.k8s.io", "roles", "get") || allowed(console, admissionNamespace, "rbac.authorization.k8s.io", "rolebindings", "create") || allowed(console, admissionNamespace, "", "secrets", "get") {
		t.Fatal("live isolation checks must read RBAC metadata without write or Secret access")
	}
	consoleConfig := rest.CopyConfig(p.cfg)
	consoleConfig.Impersonate = rest.ImpersonationConfig{UserName: console}
	consoleReader, err := client.New(consoleConfig, client.Options{})
	if err != nil {
		t.Fatal(err)
	}
	scope := operator.IsolationScope{Namespace: admissionNamespace}
	if risks, err := operator.NamespaceRisks(context.Background(), consoleReader, scope); err != nil || len(risks) != 0 {
		t.Fatal("console could not verify current isolation", risks, err)
	}
	if _, err := kube.RbacV1().Roles(admissionNamespace).Create(context.Background(), &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "new-tenant-role"}, Rules: []rbacv1.PolicyRule{{APIGroups: []string{"apps"}, Resources: []string{"deployments"}, Verbs: []string{"create"}}}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := kube.RbacV1().RoleBindings(admissionNamespace).Create(context.Background(), &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "new-tenant-grant"}, RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "new-tenant-role"}, Subjects: []rbacv1.Subject{{Kind: "User", Name: "tenant"}}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if risks, err := operator.NamespaceRisks(context.Background(), consoleReader, scope); err != nil || len(risks) == 0 {
		t.Fatal("console missed a live permission change", risks, err)
	}
	if err := kube.RbacV1().RoleBindings(admissionNamespace).Delete(context.Background(), "new-tenant-grant", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if !allowed(proxy, "", "authentication.k8s.io", "tokenreviews", "create") || allowed(proxy, admissionNamespace, "", "secrets", "get") {
		t.Fatal("proxy reviewer role is incorrect")
	}
	token, err := kube.CoreV1().ServiceAccounts(admissionNamespace).CreateToken(context.Background(), "pq-kafscale-console", &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{Audiences: []string{authn.GuardAudience}}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	reviewerConfig := rest.CopyConfig(p.cfg)
	reviewerConfig.Impersonate = rest.ImpersonationConfig{UserName: proxy}
	reviewer, err := kubernetes.NewForConfig(reviewerConfig)
	if err != nil {
		t.Fatal(err)
	}
	review, err := reviewer.AuthenticationV1().TokenReviews().Create(context.Background(), &authenticationv1.TokenReview{Spec: authenticationv1.TokenReviewSpec{Token: token.Status.Token, Audiences: []string{authn.GuardAudience}}}, metav1.CreateOptions{})
	if err != nil || !review.Status.Authenticated || review.Status.User.Username != console {
		t.Fatal(review, err)
	}
	audienceConfig := rest.AnonymousClientConfig(p.cfg)
	audienceConfig.BearerToken = token.Status.Token
	audienceClient, err := kubernetes.NewForConfig(audienceConfig)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := audienceClient.CoreV1().Pods(admissionNamespace).List(context.Background(), metav1.ListOptions{}); !apierrors.IsUnauthorized(err) {
		t.Fatal("guard token must not authenticate to the Kubernetes API", err)
	}
	for _, template := range []string{"templates/serviceaccount.yaml", "templates/clusterrole.yaml", "templates/clusterrolebinding.yaml"} {
		if err := p.apply(renderDocs(t, template)); err != nil {
			t.Fatal(err)
		}
	}
	operatorConfig := rest.CopyConfig(p.cfg)
	operatorConfig.Impersonate = rest.ImpersonationConfig{UserName: "system:serviceaccount:" + admissionNamespace + ":pq-kafscale"}
	manager, err := kubernetes.NewForConfig(operatorConfig)
	if err != nil {
		t.Fatal(err)
	}
	p.namespace("managed")
	if err := wait.PollUntilContextTimeout(context.Background(), 50*time.Millisecond, 10*time.Second, true, func(context.Context) (bool, error) {
		return allowed("system:serviceaccount:"+admissionNamespace+":pq-kafscale", "managed", "", "serviceaccounts", "create"), nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.CoreV1().ServiceAccounts("managed").Create(context.Background(), &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "managed-guard"}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.RbacV1().RoleBindings("managed").Create(context.Background(), &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "managed-reader"}, RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "pq-kafscale-console-proxy-reader"}, Subjects: []rbacv1.Subject{{Kind: "ServiceAccount", Namespace: admissionNamespace, Name: "pq-kafscale-console"}}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.RbacV1().ClusterRoleBindings().Create(context.Background(), &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "managed-reviewer"}, RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "pq-kafscale-console-token-review"}, Subjects: []rbacv1.Subject{{Kind: "ServiceAccount", Namespace: "managed", Name: "managed-guard"}}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.RbacV1().ClusterRoleBindings().Create(context.Background(), &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "forbidden-admin"}, RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "cluster-admin"}, Subjects: []rbacv1.Subject{{Kind: "ServiceAccount", Namespace: "managed", Name: "managed-guard"}}}, metav1.CreateOptions{}); !apierrors.IsForbidden(err) {
		t.Fatal("operator may bind only its named guard roles", err)
	}

}

func TestProxyPQGuardLegacyPodUpdate(t *testing.T) {
	p := startPQCluster(t)
	p.namespace(admissionNamespace)
	strict := []string{"--set", "proxy.tls.pq.profile=pq-strict", "--set", "operator.proxyTLSFloorGuard.enabled=true"}
	deployment := renderDocs(t, "templates/proxy-deployment.yaml", strict...)[0]
	pod := podFromTemplate(t, deployment, "legacy", map[string]string{"app.kubernetes.io/instance": admissionRelease, "app.kubernetes.io/component": "proxy"})
	mutateProxyContainer(pod, func(c map[string]any) {
		env, _, _ := unstructured.NestedSlice(c, "env")
		var kept []any
		for _, v := range env {
			if v.(map[string]any)["name"] != authn.TLSGuardEnv {
				kept = append(kept, v)
			}
		}
		c["env"] = kept
	})
	assertAdmitted(t, "legacy Pod before guard admission", p.c.Create(context.Background(), pod))
	if err := p.floorJob(strict...); err != nil {
		t.Fatal(err)
	}
	if err := p.apply(renderDocs(t, "templates/proxy-tls-admission.yaml", strict...)); err != nil {
		t.Fatal(err)
	}
	denied := pod.DeepCopy()
	denied.SetResourceVersion("")
	denied.SetUID("")
	denied.SetName("new-missing-guard")
	p.activate(func() error { return p.c.Create(context.Background(), denied.DeepCopy()) })
	live := p.get(podGVK, admissionNamespace, "legacy")
	labels := live.GetLabels()
	labels["qa"] = "metadata-update"
	live.SetLabels(labels)
	assertAdmitted(t, "metadata update of a legacy strict Pod", p.c.Update(context.Background(), live))
	candidate := renderDocs(t, "templates/proxy-deployment.yaml", strict...)[0]
	setContainerField(t, candidate, []string{"spec", "template", "spec"}, func(c map[string]any) {
		env, _, _ := unstructured.NestedSlice(c, "env")
		c["env"] = envWith(env, authn.TLSGuardEnv, "false")
	})
	if err := p.c.Create(context.Background(), candidate); err == nil || !strings.Contains(err.Error(), "KAFSCALE_PROXY_TLS_GUARD") {
		t.Fatal("guard can be disabled on a new Deployment", err)
	}
}
