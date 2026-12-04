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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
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
