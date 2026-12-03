// Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
// Licensed under the Apache License, Version 2.0 (the "License").

//go:build e2e

package chart

import (
	"context"
	"testing"

	"github.com/KafScale/platform/v2/pkg/authn"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func scaleTo(ctx context.Context, c client.Client, gvk schema.GroupVersionKind, namespace, name string, replicas int64) error {
	target := &unstructured.Unstructured{}
	target.SetGroupVersionKind(gvk)
	target.SetNamespace(namespace)
	target.SetName(name)
	scale := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "autoscaling/v1", "kind": "Scale"}}
	scale.SetNamespace(namespace)
	scale.SetName(name)
	_ = unstructured.SetNestedField(scale.Object, replicas, "spec", "replicas")
	return c.SubResource("scale").Update(ctx, target, client.WithSubResourceBody(scale))
}

func updateReplicas(ctx context.Context, c client.Client, gvk schema.GroupVersionKind, namespace, name string, replicas int64) error {
	live := &unstructured.Unstructured{}
	live.SetGroupVersionKind(gvk)
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, live); err != nil {
		return err
	}
	_ = unstructured.SetNestedField(live.Object, replicas, "spec", "replicas")
	return c.Update(ctx, live)
}

var statefulSetGVK = schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "StatefulSet"}

func exerciseBrokerScaling(t *testing.T, p *pqCluster, brokerNamespace, state string) {
	t.Helper()
	ctx := context.Background()
	sts := brokerStatefulSet(brokerNamespace, "broker-"+state)
	assertAdmitted(t, state+": a broker StatefulSet", p.c.Create(ctx, sts))
	deployment := brokerDeployment(brokerNamespace, "console-"+state)
	assertAdmitted(t, state+": a Deployment next to the brokers", p.c.Create(ctx, deployment))
	for _, replicas := range []int64{3, 5, 2, 0, 1} {
		assertAdmitted(t, state+": a broker StatefulSet update", updateReplicas(ctx, p.c, statefulSetGVK, brokerNamespace, sts.GetName(), replicas))
		assertAdmitted(t, state+": a broker StatefulSet /scale", scaleTo(ctx, p.c, statefulSetGVK, brokerNamespace, sts.GetName(), replicas))
		assertAdmitted(t, state+": a Deployment update", updateReplicas(ctx, p.c, deploymentGVK, brokerNamespace, deployment.GetName(), replicas))
		assertAdmitted(t, state+": a Deployment /scale", scaleTo(ctx, p.c, deploymentGVK, brokerNamespace, deployment.GetName(), replicas))
	}
	service := serviceObject(brokerNamespace, "broker-"+state, map[string]string{"app": "broker"}, int64(9092))
	assertAdmitted(t, state+": a broker Service", p.c.Create(ctx, service))
	slice := endpointSlice(brokerNamespace, "broker-"+state, "broker-"+state)
	assertAdmitted(t, state+": a broker EndpointSlice by the controller", p.as(trustedEndpointController).Create(ctx, slice))
	for _, address := range []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"} {
		live := p.get(schema.GroupVersionKind{Group: "discovery.k8s.io", Version: "v1", Kind: "EndpointSlice"}, brokerNamespace, slice.GetName())
		_ = unstructured.SetNestedSlice(live.Object, []any{map[string]any{"addresses": []any{address}}}, "endpoints")
		assertAdmitted(t, state+": a broker EndpointSlice update by the controller", p.as(trustedEndpointController).Update(ctx, live))
		live = p.get(schema.GroupVersionKind{Group: "discovery.k8s.io", Version: "v1", Kind: "EndpointSlice"}, brokerNamespace, slice.GetName())
		_ = unstructured.SetNestedSlice(live.Object, []any{map[string]any{"addresses": []any{address}}}, "endpoints")
		assertAdmitted(t, state+": a broker EndpointSlice update by a user", p.c.Update(ctx, live))
	}
	assertAdmitted(t, state+": deleting the broker EndpointSlice", p.c.Delete(ctx, slice))
	assertAdmitted(t, state+": deleting the broker Service", p.c.Delete(ctx, service))
	assertAdmitted(t, state+": a broker Pod", p.c.Create(ctx, func() *unstructured.Unstructured {
		pod := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "Pod"}}
		pod.SetName("broker-pod-" + state)
		pod.SetNamespace(brokerNamespace)
		pod.SetLabels(map[string]string{"app": "broker"})
		_ = unstructured.SetNestedSlice(pod.Object, []any{map[string]any{"name": "broker", "image": "busybox:1.36"}}, "spec", "containers")
		return pod
	}()))
}

func TestProxyPQBrokerScalingIsNeverBlocked(t *testing.T) {
	p := startPQCluster(t, floorCRDPath)
	ctx := context.Background()
	p.namespace(admissionNamespace)
	p.namespace("brokers")
	strict := []string{"--set", "proxy.tls.pq.profile=" + authn.TLSProfileStrict}
	admission := renderDocs(t, "templates/proxy-tls-admission.yaml", strict...)
	guard := renderDocs(t, "templates/operator-tls-floor-guard.yaml", "--set", "operator.proxyTLSFloorGuard.enabled=true")
	var withoutFloor []*unstructured.Unstructured
	for _, doc := range admission {
		if doc.GetKind() != "ClusterProxyTLSFloor" {
			withoutFloor = append(withoutFloor, doc)
		}
	}
	proxyDeployment := renderDocs(t, "templates/proxy-deployment.yaml", strict...)[0]
	assertAdmitted(t, "the proxy Deployment of an existing install", p.c.Create(ctx, proxyDeployment.DeepCopy()))
	if err := p.apply(withoutFloor); err != nil {
		t.Fatal(err)
	}
	if err := p.apply(guard); err != nil {
		t.Fatal(err)
	}
	probe := operatorPod("probe", "probe", operatorImage, nil, nil)
	p.activate(func() error { return p.c.Create(ctx, probe.DeepCopy()) }, func() { _ = p.c.Delete(ctx, probe.DeepCopy()) })

	exerciseBrokerScaling(t, p, "brokers", "missing-other")
	exerciseBrokerScaling(t, p, admissionNamespace, "missing-same")
	assertAdmitted(t, "a proxy replica change through /scale while the floor is missing", func() error {
		return scaleTo(ctx, p.c, deploymentGVK, admissionNamespace, proxyDeployment.GetName(), 0)
	}())

	if err := p.apply(admission); err != nil {
		t.Fatal(err)
	}
	if err := p.c.Create(ctx, operatorFloor("demo", authn.TLSProfileStrict)); err == nil {
		t.Fatal("a floor written by a user must be denied by the operator guard")
	}
	assertAdmitted(t, "an operator floor", p.as(operatorUser).Create(ctx, operatorFloor("demo", authn.TLSProfileStrict)))
	exerciseBrokerScaling(t, p, "brokers", "active-other")
	exerciseBrokerScaling(t, p, admissionNamespace, "active-same")

	for _, replicas := range []int64{2, 4, 1, 0} {
		assertAdmitted(t, "a proxy replica change through /scale", scaleTo(ctx, p.c, deploymentGVK, admissionNamespace, proxyDeployment.GetName(), replicas))
		assertAdmitted(t, "a proxy replica change through an update", updateReplicas(ctx, p.c, deploymentGVK, admissionNamespace, proxyDeployment.GetName(), replicas))
	}
	assertDenied(t, "a proxy Deployment env change is still denied", func() error {
		live := p.get(deploymentGVK, admissionNamespace, proxyDeployment.GetName())
		setContainerField(t, live, []string{"spec", "template", "spec"}, func(c map[string]any) { c["image"] = "ghcr.io/kafscale/kafscale-proxy:v1.0.0" })
		return p.c.Update(ctx, live)
	}())
}

func TestProxyPQDefaultInstallDeniesNothing(t *testing.T) {
	p := startPQCluster(t)
	ctx := context.Background()
	p.namespace(admissionNamespace)
	p.namespace("brokers")
	for _, show := range []string{"templates/proxy-tls-admission.yaml", "templates/operator-tls-floor-guard.yaml"} {
		for _, doc := range renderDocsAllowEmpty(t, show) {
			t.Fatal("a default render must create no policy", doc.GetKind(), doc.GetName())
		}
	}
	exerciseBrokerScaling(t, p, "brokers", "default-other")
	exerciseBrokerScaling(t, p, admissionNamespace, "default-same")
	deployment := renderDocs(t, "templates/proxy-deployment.yaml")[0]
	assertAdmitted(t, "a default proxy Deployment", p.c.Create(ctx, deployment))
	assertAdmitted(t, "a proxy weaker than any policy", updateReplicas(ctx, p.c, deploymentGVK, admissionNamespace, deployment.GetName(), 0))
}
