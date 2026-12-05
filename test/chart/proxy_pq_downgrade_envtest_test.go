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

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func downgradeCluster(name string, pq kafscalev1.ProxyTLSPQSpec) *kafscalev1.KafscaleCluster {
	return &kafscalev1.KafscaleCluster{
		ObjectMeta: metav1.ObjectMeta{Namespace: admissionNamespace, Name: name},
		Spec: kafscalev1.KafscaleClusterSpec{
			S3:       kafscalev1.S3Spec{Bucket: "bucket", Region: "us-east-1"},
			Security: kafscalev1.KafkaSecuritySpec{TLSSecretRef: "tls"},
			Proxy:    kafscalev1.ProxySpec{TLS: kafscalev1.ProxyTLSSpec{PQ: pq}},
		},
	}
}

func TestOperatorPQDowngradeAdmission(t *testing.T) {
	p := startPQCluster(t, crdDir)
	ctx := context.Background()
	p.namespace(admissionNamespace)
	p.grantNamespace(admissionNamespace, "tenant-admin")
	tenant := p.asPlain("tenant-admin")
	if err := p.apply(renderDocs(t, "templates/operator-tls-floor-guard.yaml", "--set", "operator.proxyTLSFloorGuard.enabled=true")); err != nil {
		t.Fatal(err)
	}
	strict := kafscalev1.ProxyTLSPQSpec{Profile: "pq-strict", RequirePQ: true}
	allowed := kafscalev1.ProxyTLSPQSpec{Profile: "pq-strict", RequirePQ: true, AllowDowngrade: true}
	createDenial := "only a cluster admin may create a KafscaleCluster with spec.proxy.tls.pq.allowDowngrade true"
	lowerDenial := "only a cluster admin may lower spec.proxy.tls.pq"
	deleteDenial := "only a cluster admin may delete a KafscaleCluster whose spec.proxy.tls.pq.allowDowngrade is true"
	p.activate(func() error {
		return tenant.Create(ctx, downgradeCluster("probe", allowed), client.DryRunAll)
	})
	assertDeniedWith(t, "a tenant creating a cluster with allowDowngrade", tenant.Create(ctx, downgradeCluster("tenant", allowed)), createDenial)
	assertAdmitted(t, "a tenant creating a cluster without allowDowngrade", tenant.Create(ctx, downgradeCluster("tenant", strict)))
	assertAdmitted(t, "a cluster admin creating a cluster with allowDowngrade", p.c.Create(ctx, downgradeCluster("admin", allowed)))
	assertAdmitted(t, "a tenant clearing allowDowngrade", tenant.Patch(ctx, downgradeCluster("admin", allowed), client.RawPatch(types.MergePatchType, []byte(`{"spec":{"proxy":{"tls":{"pq":{"allowDowngrade":false}}}}}`))))

	edit := func(c client.Client, name string, change func(*kafscalev1.ProxyTLSPQSpec)) error {
		live := &kafscalev1.KafscaleCluster{}
		if err := p.c.Get(ctx, client.ObjectKey{Namespace: admissionNamespace, Name: name}, live); err != nil {
			return err
		}
		change(&live.Spec.Proxy.TLS.PQ)
		return c.Update(ctx, live)
	}
	merge := func(c client.Client, name, body string) error {
		return c.Patch(ctx, downgradeCluster(name, strict), client.RawPatch(types.MergePatchType, []byte(body)))
	}
	issuePatch := `{"spec":{"proxy":{"tls":{"pq":{"allowDowngrade":true,"profile":"","requirePQ":false}}}}}`
	assertDeniedWith(t, "the merge patch from the issue", merge(tenant, "tenant", issuePatch), lowerDenial)
	assertDeniedWith(t, "a tenant setting only allowDowngrade", edit(tenant, "tenant", func(pq *kafscalev1.ProxyTLSPQSpec) { pq.AllowDowngrade = true }), lowerDenial)
	apply := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kafscale.io/v1", "kind": "KafscaleCluster",
		"metadata": map[string]any{"namespace": admissionNamespace, "name": "tenant"},
		"spec":     map[string]any{"proxy": map[string]any{"tls": map[string]any{"pq": map[string]any{"allowDowngrade": true, "profile": "hybrid-cnsa", "requirePQ": true}}}},
	}}
	assertDeniedWith(t, "a tenant lowering through server-side apply", tenant.Patch(ctx, apply, client.Apply, client.FieldOwner("tenant"), client.ForceOwnership), lowerDenial)
	alpha := &unstructured.Unstructured{}
	alpha.SetAPIVersion("kafscale.io/v1alpha1")
	alpha.SetKind("KafscaleCluster")
	alpha.SetNamespace(admissionNamespace)
	alpha.SetName("tenant")
	assertDeniedWith(t, "a tenant lowering through v1alpha1", tenant.Patch(ctx, alpha, client.RawPatch(types.MergePatchType, []byte(issuePatch))), lowerDenial)

	assertAdmitted(t, "a cluster admin allowing a downgrade", edit(p.c, "tenant", func(pq *kafscalev1.ProxyTLSPQSpec) { pq.AllowDowngrade = true }))
	for name, change := range map[string]func(*kafscalev1.ProxyTLSPQSpec){
		"pq-strict to hybrid-cnsa": func(pq *kafscalev1.ProxyTLSPQSpec) { pq.Profile = "hybrid-cnsa" },
		"pq-strict to no profile":  func(pq *kafscalev1.ProxyTLSPQSpec) { pq.Profile = "" },
		"requirePQ true to false":  func(pq *kafscalev1.ProxyTLSPQSpec) { pq.RequirePQ = false },
		"removing the policy":      func(pq *kafscalev1.ProxyTLSPQSpec) { *pq = kafscalev1.ProxyTLSPQSpec{AllowDowngrade: true} },
	} {
		assertDeniedWith(t, "a tenant lowering "+name, edit(tenant, "tenant", change), lowerDenial)
	}
	assertDeniedWith(t, "a tenant replacing spec.proxy with a JSON patch", tenant.Patch(ctx, downgradeCluster("tenant", strict), client.RawPatch(types.JSONPatchType, []byte(`[{"op":"replace","path":"/spec/proxy","value":{"tls":{"pq":{"allowDowngrade":true}}}}]`))), lowerDenial)
	assertDeniedWith(t, "a tenant deleting a cluster with allowDowngrade", tenant.Delete(ctx, downgradeCluster("tenant", strict)), deleteDenial)
	assertAdmitted(t, "a cluster admin lowering the policy", edit(p.c, "tenant", func(pq *kafscalev1.ProxyTLSPQSpec) { pq.Profile = "hybrid-cnsa" }))
	specDenial := "while spec.proxy.tls.pq.allowDowngrade is true, only a cluster admin may change the spec of a KafscaleCluster"
	for name, body := range map[string]string{
		"changing the proxy image":      `{"spec":{"lfsProxy":{"image":"registry.example/other:1"}}}`,
		"disabling LFS":                 `{"spec":{"lfsProxy":{"enabled":false}}}`,
		"disabling metrics":             `{"spec":{"lfsProxy":{"metrics":{"enabled":false}}}}`,
		"moving the proxy namespace":    `{"spec":{"lfsProxy":{"namespace":"elsewhere"}}}`,
		"changing the brokers":          `{"spec":{"brokers":{"replicas":2}}}`,
		"raising and clearing together": `{"spec":{"proxy":{"tls":{"pq":{"profile":"pq-strict","requirePQ":true,"allowDowngrade":false}}}}}`,
		"raising the policy":            `{"spec":{"proxy":{"tls":{"pq":{"profile":"pq-strict","requirePQ":true}}}}}`,
	} {
		assertDeniedWith(t, "a tenant "+name+" while allowDowngrade is true", merge(tenant, "tenant", body), specDenial)
	}
	assertAdmitted(t, "a cluster admin changing the image while allowDowngrade is true", merge(p.c, "tenant", `{"spec":{"lfsProxy":{"image":"registry.example/other:1"}}}`))
	assertAdmitted(t, "a tenant writing the spec unchanged", edit(tenant, "tenant", func(*kafscalev1.ProxyTLSPQSpec) {}))
	assertAdmitted(t, "a tenant clearing allowDowngrade alone", merge(tenant, "tenant", `{"spec":{"proxy":{"tls":{"pq":{"allowDowngrade":false}}}}}`))
	assertAdmitted(t, "a tenant change that keeps the policy", merge(tenant, "tenant", `{"spec":{"brokers":{"replicas":2}}}`))
	assertAdmitted(t, "a tenant raising the policy", edit(tenant, "tenant", func(pq *kafscalev1.ProxyTLSPQSpec) { pq.Profile = "pq-strict" }))
	assertAdmitted(t, "a tenant deleting a cluster without allowDowngrade", tenant.Delete(ctx, downgradeCluster("tenant", strict)))

	assertAdmitted(t, "a cluster admin allowing a downgrade again", edit(p.c, "admin", func(pq *kafscalev1.ProxyTLSPQSpec) { pq.AllowDowngrade = true }))
	controller := p.asPlain("system:serviceaccount:kube-system:namespace-controller")
	assertDeniedWith(t, "the namespace controller outside a namespace deletion", controller.Delete(ctx, downgradeCluster("admin", strict)), deleteDenial)
	if err := p.c.Delete(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: admissionNamespace}}); err != nil {
		t.Fatal(err)
	}
	var last error
	if err := wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		last = controller.Delete(ctx, downgradeCluster("admin", strict))
		return last == nil, nil
	}); err != nil {
		t.Fatal("the namespace controller must delete the cluster while the namespace is deleted", last)
	}
}
