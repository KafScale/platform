// Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
// Licensed under the Apache License, Version 2.0 (the "License").

//go:build e2e

package chart

import (
	"context"
	"testing"

	"github.com/KafScale/platform/v2/pkg/authn"
	"github.com/KafScale/platform/v2/pkg/operator"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var (
	crdGVK    = schema.GroupVersionKind{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"}
	secretGVK = schema.GroupVersionKind{Version: "v1", Kind: "Secret"}
)

func (p *pqCluster) asServiceAccount(namespace, name string) client.Client {
	p.t.Helper()
	cfg := rest.CopyConfig(p.cfg)
	cfg.Impersonate = rest.ImpersonationConfig{
		UserName: "system:serviceaccount:" + namespace + ":" + name,
		Groups:   []string{"system:serviceaccounts", "system:serviceaccounts:" + namespace, "system:authenticated"},
	}
	c, err := client.New(cfg, client.Options{Scheme: pqScheme()})
	if err != nil {
		p.t.Fatal(err)
	}
	return c
}

func TestProxyPQHookServiceAccountRights(t *testing.T) {
	p := startPQCluster(t)
	ctx := context.Background()
	p.namespace(admissionNamespace)
	strict := []string{"--set", "proxy.tls.pq.profile=" + authn.TLSProfileStrict}
	var rbac []*unstructured.Unstructured
	var jobName string
	for _, doc := range renderDocs(t, "templates/proxy-tls-floor-job.yaml", strict...) {
		switch doc.GetKind() {
		case "ServiceAccount":
			jobName = doc.GetName()
			rbac = append(rbac, doc)
		case "ClusterRole", "ClusterRoleBinding":
			rbac = append(rbac, doc)
		}
	}
	if jobName == "" {
		t.Fatal("the render has no hook service account")
	}
	if err := p.apply(rbac); err != nil {
		t.Fatal(err)
	}
	hook := p.asServiceAccount(admissionNamespace, jobName)
	opts := p.floorJobOptions(strict...)

	assertAdmitted(t, "the hook install", operator.RunProxyTLSFloorJob(ctx, hook, opts))
	live := p.floor()
	if live.GetName() != floorName {
		t.Fatal("the hook must create the floor of this release", live.GetName())
	}
	assertAdmitted(t, "the hook repeat", operator.RunProxyTLSFloorJob(ctx, hook, opts))

	if err := p.apply(renderDocs(t, "templates/proxy-tls-admission.yaml", strict...)); err != nil {
		t.Fatal(err)
	}
	p.activate(func() error {
		return p.setFloor(func(f *unstructured.Unstructured) { f.SetLabels(map[string]string{"probe": "x"}) }, client.DryRunAll)
	})
	assertAdmitted(t, "the hook upgrade with the policies active", operator.RunProxyTLSFloorJob(ctx, hook, opts))

	forbidden := func(name string, err error) {
		t.Helper()
		if err == nil || !apierrors.IsForbidden(err) {
			t.Fatalf("%s must be forbidden by RBAC: %v", name, err)
		}
	}
	forbidden("deleting the floor", hook.Delete(ctx, p.floor()))
	foreign := floorOf("other.floor", "other", authn.TLSProfileStrict)
	assertAdmitted(t, "an administrator creating another floor", p.c.Create(ctx, foreign))
	forbidden("updating a floor of another name", hook.Update(ctx, p.get(floorGVK, "", "other.floor")))
	secret := &unstructured.Unstructured{}
	secret.SetGroupVersionKind(secretGVK)
	forbidden("reading Secrets", hook.Get(ctx, client.ObjectKey{Namespace: admissionNamespace, Name: "tls"}, secret))
	crd := &unstructured.Unstructured{}
	crd.SetGroupVersionKind(crdGVK)
	forbidden("deleting the floor CRD", func() error {
		crd.SetName("clusterproxytlsfloors.kafscale.io")
		return hook.Delete(ctx, crd)
	}())
	forbidden("changing another CRD", hook.Update(ctx, func() *unstructured.Unstructured {
		other := &unstructured.Unstructured{}
		other.SetGroupVersionKind(crdGVK)
		other.SetName("kafscaleclusters.kafscale.io")
		return other
	}()))
	forbidden("creating Pods", hook.Create(ctx, barePod(admissionNamespace, "from-hook", nil, nil)))

	p.grantFloorWrites("rights-only")
	rightsOnly := p.asUser("rights-only")
	live = p.floor()
	live.SetAnnotations(map[string]string{"x": "y"})
	assertDeniedWith(t, "a user with floor rights that is not a writer", rightsOnly.Update(ctx, live), "a cluster admin and proxy.guard.trustedSubjects may write")

	p.bindClusterRole("kubeadm:cluster-admins", "cluster-admin", "Group", "kubeadm:cluster-admins")
	kubeadmAdmin := p.asConfig(p.memberConfig("kubernetes-admin", "kubeadm:cluster-admins", "system:authenticated"))
	live = p.floor()
	annotations := live.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations[allowAnnotation] = "true"
	live.SetAnnotations(annotations)
	assertAdmitted(t, "the kubeadm cluster admin annotating the Helm floor", kubeadmAdmin.Update(ctx, live))
}

func (p *pqCluster) asUser(name string) client.Client {
	p.t.Helper()
	cfg := rest.CopyConfig(p.cfg)
	cfg.Impersonate = rest.ImpersonationConfig{UserName: name}
	c, err := client.New(cfg, client.Options{Scheme: pqScheme()})
	if err != nil {
		p.t.Fatal(err)
	}
	return c
}

func (p *pqCluster) grantFloorWrites(user string) {
	p.t.Helper()
	role := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole",
		"metadata": map[string]any{"name": user},
		"rules":    []any{map[string]any{"apiGroups": []any{"kafscale.io"}, "resources": []any{"clusterproxytlsfloors"}, "verbs": []any{"get", "update", "create", "delete"}}},
	}}
	binding := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRoleBinding",
		"metadata": map[string]any{"name": user},
		"roleRef":  map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": user},
		"subjects": []any{map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "User", "name": user}},
	}}
	if err := p.apply([]*unstructured.Unstructured{role, binding}); err != nil {
		p.t.Fatal(err)
	}
}
