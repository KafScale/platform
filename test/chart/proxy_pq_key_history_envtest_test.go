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

//go:build e2e

package chart

import (
	"context"
	"sort"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestOperatorKeyHistoryAdmission(t *testing.T) {
	p := startPQCluster(t, crdDir)
	ctx := context.Background()
	p.namespace(admissionNamespace)
	p.namespace("other")
	p.grantNamespace(admissionNamespace, "tenant-admin")
	p.grantNamespace("other", "tenant-admin")
	tenant := p.asPlain("tenant-admin")
	operator := p.as(operatorUser)
	if err := p.apply(renderDocs(t, "templates/operator-tls-floor-guard.yaml", "--set", "operator.proxyTLSFloorGuard.enabled=true")); err != nil {
		t.Fatal(err)
	}
	secret := func(namespace, name string) *corev1.Secret {
		return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}, Data: map[string][]byte{"hmac-key": []byte("k")}}
	}
	denial := "only the operator service account " + operatorUser + " and cluster admins may write the forwarding key history"
	p.activate(func() error {
		return tenant.Create(ctx, secret(admissionNamespace, "kafscale-key-history"), client.DryRunAll)
	})
	assertDeniedWith(t, "a tenant writing the history index", tenant.Create(ctx, secret(admissionNamespace, "kafscale-key-history")), denial)
	generated := secret(admissionNamespace, "")
	generated.GenerateName = "kafscale-key-history-"
	assertDenied(t, "a tenant writing a generated history name", tenant.Create(ctx, generated))
	assertAdmitted(t, "the operator writing a cluster history", operator.Create(ctx, secret(admissionNamespace, "kafscale-key-history-abc")))
	live := &corev1.Secret{}
	if err := p.c.Get(ctx, client.ObjectKey{Namespace: admissionNamespace, Name: "kafscale-key-history-abc"}, live); err != nil {
		t.Fatal(err)
	}
	live.Data = map[string][]byte{}
	assertDeniedWith(t, "a tenant removing the HMAC key", tenant.Update(ctx, live.DeepCopy()), denial)
	assertDeniedWith(t, "a tenant deleting a cluster history", tenant.Delete(ctx, live.DeepCopy()), denial)
	assertAdmitted(t, "a tenant writing another Secret", tenant.Create(ctx, secret(admissionNamespace, "app-config")))
	assertAdmitted(t, "a history name in another namespace is not protected", tenant.Create(ctx, secret("other", "kafscale-key-history")))
	assertAdmitted(t, "a cluster admin resetting a cluster history", p.c.Delete(ctx, live))

	assertAdmitted(t, "the operator writing another cluster history", operator.Create(ctx, secret(admissionNamespace, "kafscale-key-history-def")))
	controller := p.asPlain("system:serviceaccount:kube-system:namespace-controller")
	kept := secret(admissionNamespace, "kafscale-key-history-def")
	assertDeniedWith(t, "the namespace controller outside a namespace deletion", controller.Delete(ctx, kept.DeepCopy()), denial)
	if err := p.c.Delete(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: admissionNamespace}}); err != nil {
		t.Fatal(err)
	}
	var last error
	if err := wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		last = controller.Delete(ctx, kept.DeepCopy())
		return last == nil, nil
	}); err != nil {
		t.Fatal("the namespace controller must delete the history while the namespace is deleted", last)
	}
}

func TestOperatorNamespaceAdmission(t *testing.T) {
	p := startPQCluster(t, crdDir)
	ctx := context.Background()
	p.namespace(admissionNamespace)
	p.namespace("victim")
	p.namespace("opted")
	for _, ns := range []string{"victim", "opted", admissionNamespace} {
		p.grantNamespace(ns, "tenant-admin")
	}
	tenant := p.asPlain("tenant-admin")
	if err := p.apply(renderDocs(t, "templates/operator-tls-floor-guard.yaml", "--set", "operator.proxyTLSFloorGuard.enabled=true")); err != nil {
		t.Fatal(err)
	}
	annotate := func(c client.Client, name, value string, opts ...client.UpdateOption) error {
		ns := &corev1.Namespace{}
		if err := p.c.Get(ctx, client.ObjectKey{Name: name}, ns); err != nil {
			return err
		}
		if ns.Annotations == nil {
			ns.Annotations = map[string]string{}
		}
		if value == "" {
			delete(ns.Annotations, "kafscale.io/proxy-for")
		} else {
			ns.Annotations["kafscale.io/proxy-for"] = value
		}
		return c.Update(ctx, ns, opts...)
	}
	denial := "only a cluster admin may set, change or remove the annotation kafscale.io/proxy-for"
	p.activate(func() error { return annotate(tenant, "victim", "tenant/demo", client.DryRunAll) })
	assertDeniedWith(t, "a namespaced Role annotating its own Namespace", annotate(tenant, "victim", "tenant/demo"), denial)
	labelled := &corev1.Namespace{}
	if err := p.c.Get(ctx, client.ObjectKey{Name: "victim"}, labelled); err != nil {
		t.Fatal(err)
	}
	labelled.Labels["team"] = "a"
	assertAdmitted(t, "other Namespace changes by a namespaced Role", tenant.Update(ctx, labelled))
	assertAdmitted(t, "a cluster admin opting a namespace in", annotate(p.c, "opted", "tenant/demo"))
	assertDeniedWith(t, "a namespaced Role changing the annotation", annotate(tenant, "opted", "tenant/other"), denial)
	assertDeniedWith(t, "a namespaced Role removing the annotation", annotate(tenant, "opted", ""), denial)
	assertAdmitted(t, "a cluster admin removing the annotation", annotate(p.c, "opted", ""))
	creator := &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "namespace-creator"}, Rules: []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"namespaces"}, Verbs: []string{"create"}}}}
	creatorBinding := &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "namespace-creator"}, RoleRef: rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "namespace-creator"}, Subjects: []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: "rbac.authorization.k8s.io", Name: "creator"}}}
	for _, obj := range []client.Object{creator, creatorBinding} {
		if err := p.c.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	assertDeniedWith(t, "a namespace creator setting the annotation", p.asPlain("creator").Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "fresh", Annotations: map[string]string{"kafscale.io/proxy-for": "tenant/demo"}}}), denial)
	assertAdmitted(t, "a namespace creator without the annotation", p.asPlain("creator").Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "fresh"}}))
	assertDeniedWith(t, "a namespaced Role deleting the operator namespace", tenant.Delete(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: admissionNamespace}}), "only a cluster admin may delete the operator namespace")
	assertAdmitted(t, "a namespaced Role deleting another namespace", tenant.Delete(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "victim"}}))
	assertAdmitted(t, "a cluster admin deleting the operator namespace", p.c.Delete(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: admissionNamespace}}))
	if err := p.asPlain("system:serviceaccount:kube-system:namespace-controller").Delete(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: admissionNamespace}}); err != nil && strings.Contains(err.Error(), "only a cluster admin") {
		t.Fatal("the namespace controller must finish a deletion an admin started", err)
	}
}

func TestOperatorNamespaceSubresourceAdmission(t *testing.T) {
	p := startPQCluster(t, crdDir)
	ctx := context.Background()
	p.namespace(admissionNamespace)
	for name, resource := range map[string]string{"status-writer": "namespaces/status", "finalizer": "namespaces/finalize"} {
		p.namespace(name)
		role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "subresource", Namespace: name}, Rules: []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{resource}, Verbs: []string{"update", "patch"}}}}
		binding := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "subresource", Namespace: name}, RoleRef: rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "Role", Name: "subresource"}, Subjects: []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: "rbac.authorization.k8s.io", Name: name}}}
		for _, obj := range []client.Object{role, binding} {
			if err := p.c.Create(ctx, obj); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := p.apply(renderDocs(t, "templates/operator-tls-floor-guard.yaml", "--set", "operator.proxyTLSFloorGuard.enabled=true")); err != nil {
		t.Fatal(err)
	}
	clientset := func(user string) kubernetes.Interface {
		return kubernetes.NewForConfigOrDie(p.plainConfig(user))
	}
	current := func(name string) *corev1.Namespace {
		ns, err := clientset("").CoreV1().Namespaces().Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return ns
	}
	annotated := func(name, value string) *corev1.Namespace {
		ns := current(name)
		ns.Annotations = map[string]string{"kafscale.io/proxy-for": value}
		return ns
	}
	status := clientset("status-writer").CoreV1().Namespaces()
	finalize := clientset("finalizer").CoreV1().Namespaces()
	denial := "only a cluster admin may set, change or remove the annotation kafscale.io/proxy-for"
	p.activate(func() error {
		_, err := status.UpdateStatus(ctx, annotated("status-writer", "tenant/demo"), metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}})
		return err
	})
	_, err := status.UpdateStatus(ctx, annotated("status-writer", "tenant/demo"), metav1.UpdateOptions{})
	assertDeniedWith(t, "setting the annotation through namespaces/status", err, denial)
	_, err = finalize.Finalize(ctx, annotated("finalizer", "tenant/demo"), metav1.UpdateOptions{})
	assertDeniedWith(t, "setting the annotation through namespaces/finalize", err, denial)
	_, err = status.UpdateStatus(ctx, current("status-writer"), metav1.UpdateOptions{})
	assertAdmitted(t, "a status update that keeps the annotation", err)
	_, err = finalize.Finalize(ctx, current("finalizer"), metav1.UpdateOptions{})
	assertAdmitted(t, "a finalize update that keeps the annotation", err)

	p.namespace("opted")
	if _, err := clientset("").CoreV1().Namespaces().Update(ctx, annotated("opted", "tenant/demo"), metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := p.c.Delete(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "opted"}}); err != nil {
		t.Fatal(err)
	}
	done := current("opted")
	done.Spec.Finalizers = nil
	_, err = clientset("system:serviceaccount:kube-system:namespace-controller").CoreV1().Namespaces().Finalize(ctx, done, metav1.UpdateOptions{})
	assertAdmitted(t, "the namespace controller finalizing an opted-in namespace", err)

	resources, err := clientset("").Discovery().ServerResourcesForGroupVersion("v1")
	if err != nil {
		t.Fatal(err)
	}
	var namespaced []string
	for _, resource := range resources.APIResources {
		if strings.HasPrefix(resource.Name, "namespaces") {
			namespaced = append(namespaced, resource.Name)
		}
	}
	sort.Strings(namespaced)
	if strings.Join(namespaced, ",") != "namespaces,namespaces/finalize,namespaces/status" {
		t.Fatal("the policy must cover every Namespace write path", namespaced)
	}
}
