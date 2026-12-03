// Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
// Licensed under the Apache License, Version 2.0 (the "License").

//go:build e2e

package chart

import (
	"context"
	"strings"
	"testing"

	"github.com/KafScale/platform/v2/pkg/authn"
	"github.com/KafScale/platform/v2/pkg/operator"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var namespaceGVK = schema.GroupVersionKind{Version: "v1", Kind: "Namespace"}

func TestProxyPQJobReportsExistingExternalIPServices(t *testing.T) {
	p := startPQCluster(t)
	ctx := context.Background()
	p.namespace(admissionNamespace)
	p.namespace("legacy")
	strict := []string{"--set", "proxy.tls.pq.profile=" + authn.TLSProfileStrict}
	assertAdmitted(t, "a Service with externalIPs before any floor", p.c.Create(ctx, withExternalIPs(serviceObject("legacy", "old", map[string]string{"app": "x"}, int64(9092)))))
	err := p.floorJob(strict...)
	if err == nil || !strings.Contains(err.Error(), "legacy/old") || !strings.Contains(err.Error(), allowExternalIPsLabel) {
		t.Fatal("the Job must report a Service that existed before the floor", err)
	}
	legacy := p.get(namespaceGVK, "", "legacy")
	legacy.SetLabels(map[string]string{"kubernetes.io/metadata.name": "legacy", allowExternalIPsLabel: "true"})
	assertAdmitted(t, "an administrator labelling the namespace", p.c.Update(ctx, legacy))
	assertAdmitted(t, "the Job after the label", p.floorJob(strict...))
}

func TestProxyPQSharedNamespaceNeverBlocksBrokerPods(t *testing.T) {
	p := startPQCluster(t, crdDir)
	ctx := context.Background()
	p.namespace(admissionNamespace)
	strict := []string{"--set", "proxy.tls.pq.profile=" + authn.TLSProfileStrict}
	cluster := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kafscale.io/v1", "kind": "KafscaleCluster",
		"metadata": map[string]any{"name": "demo", "namespace": admissionNamespace},
		"spec": map[string]any{
			"brokers": map[string]any{"replicas": int64(1)},
			"s3":      map[string]any{"bucket": "b", "region": "r"},
			"etcd":    map[string]any{"endpoints": []any{"http://etcd:2379"}},
		},
	}}
	assertAdmitted(t, "a KafscaleCluster in the proxy namespace", p.c.Create(ctx, cluster))
	opts := p.floorJobOptions(strict...)
	err := operator.RunProxyTLSFloorJob(ctx, p.c, opts)
	if err == nil || !strings.Contains(err.Error(), "broker namespace") {
		t.Fatal("the Job must report that the proxy namespace holds a cluster", err)
	}
	opts.AllowSharedNamespace = true
	assertAdmitted(t, "the Job with the accepted risk", operator.RunProxyTLSFloorJob(ctx, p.c, opts))
	if secrets, _, _ := unstructured.NestedStringSlice(p.floor().Object, "spec", "secrets"); len(secrets) != 0 {
		t.Fatal("the floor must name no Secret when brokers share the namespace", secrets)
	}
	assertAdmitted(t, "the proxy policies", p.apply(renderDocs(t, "templates/proxy-tls-admission.yaml", strict...)))
	p.activate(func() error {
		return p.setFloor(func(f *unstructured.Unstructured) { f.SetLabels(map[string]string{"probe": "x"}) })
	}, func() {
		if err := p.setFloor(func(f *unstructured.Unstructured) { f.SetLabels(nil) }); err != nil {
			t.Fatal(err)
		}
	})
	for name, pod := range secretUsers(admissionNamespace, "tls") {
		assertAdmitted(t, "a broker Pod with "+name+" while the floor is active", p.c.Create(ctx, pod))
	}
}
