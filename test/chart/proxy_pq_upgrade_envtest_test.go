// Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
// Licensed under the Apache License, Version 2.0 (the "License").

//go:build e2e

package chart

import (
	"context"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/KafScale/platform/v2/pkg/authn"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const upgradeNamespace = admissionNamespace

func previousChart(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	archive := exec.Command("git", "archive", "v2.2.0", "deploy/helm/kafscale")
	archive.Dir = filepath.Join("..", "..")
	data, err := archive.Output()
	if err != nil {
		t.Skip("the v2.2.0 tag is not available in this checkout", err)
	}
	extract := exec.Command("tar", "-x", "-C", dir)
	extract.Stdin = strings.NewReader(string(data))
	if out, err := extract.CombinedOutput(); err != nil {
		t.Fatal(err, string(out))
	}
	return filepath.Join(dir, "deploy", "helm", "kafscale")
}

func helmUpgrade(t *testing.T, p *pqCluster, chart string, extra ...string) (string, error) {
	t.Helper()
	return helmUpgradeWith(t, p, chart, []string{"--no-hooks"}, extra...)
}

func helmUpgradeWith(t *testing.T, p *pqCluster, chart string, flags []string, extra ...string) (string, error) {
	t.Helper()
	args := append(append([]string{"upgrade", "--install", admissionRelease, chart, "--namespace", upgradeNamespace, "--kubeconfig", p.kubeconfig}, flags...), []string{
		"--set", "proxy.enabled=true", "--set", "proxy.replicaCount=0",
		"--set", "proxy.security.tlsSecretRef=tls", "--set", "proxy.security.identitySecretRef=identity"}...)
	args = append(args, extra...)
	out, err := exec.Command("helm", args...).CombinedOutput()
	return string(out), err
}

func listKind(t *testing.T, p *pqCluster, gvk schema.GroupVersionKind) []unstructured.Unstructured {
	t.Helper()
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(gvk)
	if err := p.c.List(context.Background(), list); err != nil {
		if apierrors.IsNotFound(err) || strings.Contains(err.Error(), "no matches for kind") {
			return nil
		}
		t.Fatal(err)
	}
	return list.Items
}

func TestProxyPQUpgradeWithDefaultValues(t *testing.T) {
	p := startPQCluster(t)
	ctx := context.Background()
	p.namespace(upgradeNamespace)
	p.namespace("brokers")
	old := previousChart(t)
	if out, err := helmUpgradeWith(t, p, old, nil); err != nil {
		t.Fatal("the 2.2.0 install must work", err, out)
	}
	proxy := p.get(deploymentGVK, upgradeNamespace, "pq-kafscale-proxy")
	weaker := proxy.DeepCopy()
	if out, err := helmUpgradeWith(t, p, chartDir, nil); err != nil {
		t.Fatal("a plain helm upgrade with default values must succeed", err, out)
	}
	for _, kind := range []string{"ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding"} {
		gvk := schema.GroupVersionKind{Group: "admissionregistration.k8s.io", Version: "v1", Kind: kind}
		for _, item := range listKind(t, p, gvk) {
			if strings.Contains(item.GetName(), "proxy") || strings.Contains(item.GetName(), "operator") {
				t.Fatal("a default upgrade must create no admission policy", item.GetName())
			}
		}
	}
	if floors := listKind(t, p, floorGVK); len(floors) != 0 {
		t.Fatal("a default upgrade must create no floor", len(floors))
	}
	crd := &unstructured.Unstructured{}
	crd.SetGroupVersionKind(schema.GroupVersionKind{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"})
	if err := p.c.Get(ctx, client.ObjectKey{Name: "clusterproxytlsfloors.kafscale.io"}, crd); !apierrors.IsNotFound(err) {
		t.Fatal("a default upgrade must not install the opt-in ClusterProxyTLSFloor CRD", err)
	}
	operator := p.get(deploymentGVK, upgradeNamespace, "pq-kafscale-operator")
	for _, entry := range containerEnvOf(t, operator) {
		if name, _ := entry.(map[string]any)["name"].(string); name == "KAFSCALE_PROXY_TLS_GUARD" {
			t.Fatal("the operator guard must be off by default")
		}
	}
	live := p.get(deploymentGVK, upgradeNamespace, "pq-kafscale-proxy")
	setContainerField(t, live, []string{"spec", "template", "spec"}, func(c map[string]any) {
		env, _, _ := unstructured.NestedSlice(c, "env")
		c["env"] = envWith(env, authn.TLSProfileEnv, "")
	})
	assertAdmitted(t, "a proxy change nothing guards", p.c.Update(ctx, live))
	_ = weaker
	exerciseBrokerScaling(t, p, "brokers", "upgrade-other")
	exerciseBrokerScaling(t, p, upgradeNamespace, "upgrade-same")
	assertAdmitted(t, "a proxy replica change", scaleTo(ctx, p.c, deploymentGVK, upgradeNamespace, "pq-kafscale-proxy", 0))
	if out, err := helmUpgradeWith(t, p, chartDir, nil); err != nil {
		t.Fatal("a repeated upgrade must succeed", err, out)
	}
}

func containerEnvOf(t *testing.T, deployment *unstructured.Unstructured) []any {
	t.Helper()
	containers, _, err := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "containers")
	if err != nil || len(containers) == 0 {
		t.Fatal("deployment has no containers", err)
	}
	env, _, _ := unstructured.NestedSlice(containers[0].(map[string]any), "env")
	return env
}

func TestProxyPQUpgradeWithOptIn(t *testing.T) {
	p := startPQCluster(t, filepath.Join("testdata", "legacy-proxytlsfloors-crd.yaml"))
	ctx := context.Background()
	p.namespace(upgradeNamespace)
	old := previousChart(t)
	if out, err := helmUpgrade(t, p, old); err != nil {
		t.Fatal("the 2.2.0 install must work", err, out)
	}
	legacy := &unstructured.Unstructured{}
	legacy.SetGroupVersionKind(legacyGVK)
	legacy.SetNamespace(upgradeNamespace)
	legacy.SetName("pq-proxy-tls-floor")
	_ = unstructured.SetNestedField(legacy.Object, authn.TLSProfileStrict, "spec", "profile")
	_ = unstructured.SetNestedField(legacy.Object, false, "spec", "requirePQ")
	if err := p.c.Create(ctx, legacy); err != nil {
		t.Fatal(err)
	}

	strict := []string{"--set", "proxy.tls.pq.profile=" + authn.TLSProfileStrict}
	hybrid := []string{"--set", "proxy.tls.pq.profile=" + authn.TLSProfileHybridCNSA}
	if err := p.floorJob(hybrid...); err == nil || !strings.Contains(err.Error(), "never lowers") {
		t.Fatal("the floor Job must not migrate below the legacy floor", err)
	}
	out, err := helmUpgrade(t, p, chartDir, hybrid...)
	if err == nil {
		t.Fatal("an opt-in upgrade below the legacy floor must fail the render", out)
	}
	if len(listKind(t, p, floorGVK)) != 0 {
		t.Fatal("nothing may be created by a refused migration")
	}
	if err := p.floorJob(strict...); err != nil {
		t.Fatal("the pre-upgrade Job must install the CRD and migrate the floor at the legacy level", err)
	}
	if out, err := helmUpgrade(t, p, chartDir, strict...); err != nil {
		t.Fatal("an opt-in upgrade at the legacy level must succeed", err, out)
	}
	floor := p.floor()
	if profile, _, _ := unstructured.NestedString(floor.Object, "spec", "profile"); profile != authn.TLSProfileStrict {
		t.Fatal("the migrated floor must keep the level", profile)
	}
	version := floor.GetResourceVersion()
	if err := p.floorJob(strict...); err != nil {
		t.Fatal("a repeated Job must be idempotent", err)
	}
	if p.floor().GetResourceVersion() != version {
		t.Fatal("a repeated Job must not write the floor")
	}
	if len(listKind(t, p, schema.GroupVersionKind{Group: "admissionregistration.k8s.io", Version: "v1", Kind: "ValidatingAdmissionPolicy"})) == 0 {
		t.Fatal("an opt-in upgrade must install the policies")
	}
	if out, err := helmUpgrade(t, p, chartDir, strict...); err != nil {
		t.Fatal("a repeated opt-in upgrade must be idempotent", err, out)
	}
	if err := p.floorJob(hybrid...); err == nil {
		t.Fatal("lowering through the Job must be refused")
	}
	bump := append(append([]string{}, strict...), "--set", "proxy.image.tag=v9.9.9")
	if err := p.floorJob(bump...); err == nil || !strings.Contains(err.Error(), "kubectl annotate") {
		t.Fatal("an image change needs the annotation, and the error must say how", err)
	}
	if err := p.floorJob(append(append([]string{}, bump...), "--set", "proxy.tls.pq.allowDowngrade=true")...); err != nil {
		t.Fatal("an image change under allowDowngrade must be applied", err)
	}
	if p.floor().GetAnnotations()[allowAnnotation] != "true" {
		t.Fatal("allowDowngrade must annotate the floor")
	}
	if err := p.floorJob(bump...); err != nil {
		t.Fatal("the next Job must clear the annotation", err)
	}
	if _, ok := p.floor().GetAnnotations()[allowAnnotation]; ok {
		t.Fatal("the annotation must be cleared")
	}
	if image, _, _ := unstructured.NestedString(p.floor().Object, "spec", "image"); !strings.HasSuffix(image, ":v9.9.9") {
		t.Fatal("the floor image must follow the chart", image)
	}
}
