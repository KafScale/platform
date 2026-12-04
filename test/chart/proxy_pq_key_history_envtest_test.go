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
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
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
