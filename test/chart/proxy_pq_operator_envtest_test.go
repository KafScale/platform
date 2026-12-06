// Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
// Licensed under the Apache License, Version 2.0 (the "License").

//go:build e2e

package chart

import (
	"context"
	"strings"
	"testing"

	"github.com/KafScale/platform/v2/pkg/authn"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	operatorUser    = "system:serviceaccount:" + admissionNamespace + ":pq-kafscale"
	operatorImage   = "ghcr.io/kafscale/kafscale-lfs-proxy:v2"
	collectorUser   = "system:serviceaccount:kube-system:generic-garbage-collector"
	operatorRelease = admissionNamespace + "." + admissionRelease
	clusterNS       = "tenant"
)

func operatorFloorName(cluster string) string {
	return admissionNamespace + "." + clusterNS + "." + cluster
}

func operatorFloor(cluster, profile string) *unstructured.Unstructured {
	floor := floorOf(operatorFloorName(cluster), admissionNamespace, profile)
	floor.SetLabels(map[string]string{"app": "kafscale-proxy-tls-floor", "cluster": cluster, "kafscale.io/cluster-namespace": clusterNS, "kafscale.io/operator-release": operatorRelease})
	floor.SetAnnotations(map[string]string{"kafscale.io/cluster": cluster, "kafscale.io/cluster-namespace": clusterNS})
	_ = unstructured.SetNestedField(floor.Object, operatorImage, "spec", "image")
	_ = unstructured.SetNestedStringSlice(floor.Object, []string{"9092", "8080", "9095"}, "spec", "ports")
	_ = unstructured.SetNestedStringSlice(floor.Object, []string{cluster + "-lfs-proxy", cluster + "-lfs-proxy-metrics"}, "spec", "services")
	_ = unstructured.SetNestedStringSlice(floor.Object, []string{"tls", "identity"}, "spec", "secrets")
	_ = unstructured.SetNestedField(floor.Object, "LoadBalancer", "spec", "serviceType")
	return floor
}

func operatorPod(name, cluster, image string, env []any, mutate func(spec map[string]any)) *unstructured.Unstructured {
	pod := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "Pod"}}
	pod.SetName(name)
	pod.SetNamespace(admissionNamespace)
	pod.SetLabels(map[string]string{"app": "kafscale-lfs-proxy", "cluster": cluster})
	spec := map[string]any{
		"containers": []any{map[string]any{
			"name": "lfs-proxy", "image": image, "env": env,
			"volumeMounts": []any{map[string]any{"name": "tmp", "mountPath": "/tmp"}},
		}},
		"volumes": []any{map[string]any{"name": "tmp", "emptyDir": map[string]any{}}},
	}
	if mutate != nil {
		mutate(spec)
	}
	pod.Object["spec"] = spec
	return pod
}

func operatorService(name, cluster string, selector map[string]string, port any) *unstructured.Unstructured {
	svc := serviceObject(admissionNamespace, name, selector, port)
	svc.SetLabels(map[string]string{"app": "kafscale-lfs-proxy", "cluster": cluster})
	if !strings.HasSuffix(name, "-metrics") {
		_ = unstructured.SetNestedField(svc.Object, "LoadBalancer", "spec", "type")
	}
	return svc
}

func barePod(namespace, name string, labels map[string]string, mutate func(spec map[string]any)) *unstructured.Unstructured {
	pod := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "Pod"}}
	pod.SetName(name)
	pod.SetNamespace(namespace)
	pod.SetLabels(labels)
	spec := map[string]any{"containers": []any{map[string]any{"name": "main", "image": "busybox:1.36"}}}
	if mutate != nil {
		mutate(spec)
	}
	pod.Object["spec"] = spec
	return pod
}

func secretUsers(namespace string, secret string) map[string]*unstructured.Unstructured {
	main := func(spec map[string]any) map[string]any { return spec["containers"].([]any)[0].(map[string]any) }
	ref := map[string]any{"secretKeyRef": map[string]any{"name": secret, "key": "k"}}
	return map[string]*unstructured.Unstructured{
		"a Pod mounting the Secret": barePod(namespace, "mount-secret", map[string]string{"app": "x"}, func(spec map[string]any) {
			spec["volumes"] = []any{map[string]any{"name": "s", "secret": map[string]any{"secretName": secret}}}
		}),
		"a Pod projecting the Secret": barePod(namespace, "project-secret", map[string]string{"app": "x"}, func(spec map[string]any) {
			spec["volumes"] = []any{map[string]any{"name": "s", "projected": map[string]any{"sources": []any{map[string]any{"secret": map[string]any{"name": secret}}}}}}
		}),
		"a Pod with the Secret in an env var": barePod(namespace, "env-secret", map[string]string{"app": "x"}, func(spec map[string]any) {
			main(spec)["env"] = []any{map[string]any{"name": "X", "valueFrom": ref}}
		}),
		"a Pod with the Secret in envFrom": barePod(namespace, "envfrom-secret", map[string]string{"app": "x"}, func(spec map[string]any) {
			main(spec)["envFrom"] = []any{map[string]any{"secretRef": map[string]any{"name": secret}}}
		}),
		"a Pod with the Secret in an init container": barePod(namespace, "init-secret", map[string]string{"app": "x"}, func(spec map[string]any) {
			spec["initContainers"] = []any{map[string]any{"name": "init", "image": "busybox:1.36", "env": []any{map[string]any{"name": "X", "valueFrom": ref}}}}
		}),
	}
}

func (p *pqCluster) connect(namespace, pod, subresource string) error {
	p.t.Helper()
	cs, err := kubernetes.NewForConfig(p.cfg)
	if err != nil {
		p.t.Fatal(err)
	}
	request := cs.CoreV1().RESTClient().Post().Resource("pods").Namespace(namespace).Name(pod).SubResource(subresource)
	if subresource == "attach" {
		request.VersionedParams(&corev1.PodAttachOptions{Stdout: true}, scheme.ParameterCodec)
	} else {
		request.VersionedParams(&corev1.PodExecOptions{Command: []string{"id"}, Stdout: true}, scheme.ParameterCodec)
	}
	return request.Do(context.Background()).Error()
}

func (p *pqCluster) requestEphemeralWithSecret(namespace, name, secret string) error {
	pod := p.get(podGVK, namespace, name)
	podSpec(pod)["ephemeralContainers"] = []any{map[string]any{"name": "debugger", "image": "busybox:1.36", "env": []any{map[string]any{"name": "X", "valueFrom": map[string]any{"secretKeyRef": map[string]any{"name": secret, "key": "k"}}}}}}
	return p.c.SubResource("ephemeralcontainers").Update(context.Background(), pod)
}

func TestOperatorProxyPQAdmission(t *testing.T) {
	p := startPQCluster(t, crdDir)
	ctx := context.Background()
	p.namespace(admissionNamespace)
	p.namespace("other")
	operator := p.as(operatorUser)
	if err := p.apply(renderDocs(t, "templates/operator-tls-floor-guard.yaml", "--set", "operator.proxyTLSFloorGuard.enabled=true")); err != nil {
		t.Fatal(err)
	}

	demo := operatorFloor("demo", authn.TLSProfileHybridCNSA)
	p.activate(func() error { return p.c.Create(ctx, demo.DeepCopy(), client.DryRunAll) })
	assertDeniedWith(t, "a floor written by a user", p.c.Create(ctx, demo.DeepCopy()), "only the operator service account")
	assertAdmitted(t, "a floor written by the operator", operator.Create(ctx, demo.DeepCopy()))
	assertAdmitted(t, "an unlabelled floor of another writer", p.c.Create(ctx, floorOf(admissionNamespace+".mine", admissionNamespace, authn.TLSProfileStrict)))
	foreignRelease := operatorFloor("foreign", authn.TLSProfileStrict)
	foreignRelease.SetLabels(map[string]string{"app": "kafscale-proxy-tls-floor", "cluster": "foreign", "kafscale.io/cluster-namespace": clusterNS, "kafscale.io/operator-release": "kube-system.other"})
	assertAdmitted(t, "a floor of another operator release is outside this release's guard", p.c.Create(ctx, foreignRelease))

	live := func() *unstructured.Unstructured { return p.get(floorGVK, "", operatorFloorName("demo")) }
	setProfile := func(c client.Client, profile string, annotated bool) error {
		f := live()
		_ = unstructured.SetNestedField(f.Object, profile, "spec", "profile")
		annotations := map[string]string{"kafscale.io/cluster": "demo", "kafscale.io/cluster-namespace": clusterNS}
		if annotated {
			annotations[allowAnnotation] = "true"
		}
		f.SetAnnotations(annotations)
		return c.Update(ctx, f)
	}
	assertDenied(t, "lowering an operator floor by a user", setProfile(p.c, "", false))
	assertDenied(t, "lowering an operator floor by the operator without the annotation", setProfile(operator, "", false))
	assertDenied(t, "annotating and lowering in one update", setProfile(operator, "", true))
	unlabelled := live()
	unlabelled.SetLabels(map[string]string{"cluster": "demo"})
	assertDenied(t, "unlabelling an operator floor", operator.Update(ctx, unlabelled))
	assertDenied(t, "deleting an unannotated operator floor", operator.Delete(ctx, live()))
	retargeted := live()
	_ = unstructured.SetNestedStringSlice(retargeted.Object, []string{"9092", "7777"}, "spec", "ports")
	assertDenied(t, "changing the ports without the annotation", operator.Update(ctx, retargeted))
	unsecured := live()
	_ = unstructured.SetNestedStringSlice(unsecured.Object, []string{}, "spec", "secrets")
	assertDenied(t, "dropping the protected Secrets without the annotation", operator.Update(ctx, unsecured))
	annotated := live()
	_ = unstructured.SetNestedStringMap(annotated.Object, map[string]string{"service.beta.kubernetes.io/x": "y"}, "spec", "serviceAnnotations")
	assertDenied(t, "changing the Service annotations without the annotation", operator.Update(ctx, annotated))
	addresses := live()
	_ = unstructured.SetNestedStringSlice(addresses.Object, []string{"10.96.0.10"}, "spec", "protectedIPs")
	assertAdmitted(t, "recording the protected addresses needs no annotation", operator.Update(ctx, addresses))
	assertAdmitted(t, "raising an operator floor", setProfile(operator, authn.TLSProfileStrict, false))

	strictEnv := []any{map[string]any{"name": authn.TLSGuardEnv, "value": "true"}, map[string]any{"name": authn.TLSProfileEnv, "value": authn.TLSProfileStrict}, map[string]any{"name": "KAFSCALE_PROXY_TLS_REQUIRE_PQ", "value": "false"}}
	weakEnv := []any{map[string]any{"name": authn.TLSProfileEnv, "value": ""}, map[string]any{"name": "KAFSCALE_PROXY_TLS_REQUIRE_PQ", "value": "false"}}
	legit := operatorPod("demo-lfs-proxy-0", "demo", operatorImage, strictEnv, nil)
	assertAdmitted(t, "the operator pod template", p.c.Create(ctx, legit.DeepCopy()))
	cases := map[string]*unstructured.Unstructured{
		"a weaker bare operator Pod":          operatorPod("weaker", "demo", operatorImage, weakEnv, nil),
		"an operator Pod disabling the guard": operatorPod("guard-off", "demo", operatorImage, append([]any{map[string]any{"name": authn.TLSGuardEnv, "value": "false"}}, strictEnv[1:]...), nil),
		"an operator Pod with another image":  operatorPod("image", "demo", "ghcr.io/kafscale/kafscale-lfs-proxy:v1", strictEnv, nil),
		"an operator Pod with a sidecar": operatorPod("sidecar", "demo", operatorImage, strictEnv, func(spec map[string]any) {
			spec["containers"] = append(spec["containers"].([]any), map[string]any{"name": "side", "image": "busybox:1.36"})
		}),
		"an operator Pod with an init container": operatorPod("init", "demo", operatorImage, strictEnv, func(spec map[string]any) {
			spec["initContainers"] = []any{map[string]any{"name": "copy", "image": operatorImage}}
		}),
		"an operator Pod with a command": operatorPod("command", "demo", operatorImage, strictEnv, func(spec map[string]any) {
			spec["containers"].([]any)[0].(map[string]any)["command"] = []any{"/bin/sh"}
		}),
		"an operator Pod with a foreign mount": operatorPod("mount", "demo", operatorImage, strictEnv, func(spec map[string]any) {
			container := spec["containers"].([]any)[0].(map[string]any)
			container["volumeMounts"] = append(container["volumeMounts"].([]any), map[string]any{"name": "tmp", "mountPath": "/usr/local/bin"})
		}),
	}
	for name, pod := range cases {
		assertDenied(t, name, p.c.Create(ctx, pod))
	}
	assertAdmitted(t, "a Pod of a cluster whose floor is another one", p.c.Create(ctx, operatorPod("elsewhere-lfs-proxy-0", "elsewhere", "busybox:1.36", weakEnv, nil)))
	assertAdmitted(t, "an unrelated Pod", p.c.Create(ctx, func() *unstructured.Unstructured {
		pod := operatorPod("unrelated", "demo", "busybox:1.36", weakEnv, nil)
		pod.SetLabels(map[string]string{"app": "broker"})
		return pod
	}()))
	assertDenied(t, "an ephemeral container on an operator Pod", requestEphemeral(ctx, p.c, client.ObjectKey{Namespace: admissionNamespace, Name: "demo-lfs-proxy-0"}))

	for name, pod := range secretUsers(admissionNamespace, "tls") {
		assertDeniedWith(t, name, p.c.Create(ctx, pod), "only the proxy pods may use the Secrets")
	}
	assertAdmitted(t, "a Pod using another Secret", p.c.Create(ctx, secretUsers(admissionNamespace, "unrelated-secret")["a Pod mounting the Secret"]))
	assertAdmitted(t, "a Pod using the Secret name in another namespace", p.c.Create(ctx, secretUsers("other", "tls")["a Pod mounting the Secret"]))
	assertAdmitted(t, "a Pod without Secrets", p.c.Create(ctx, barePod(admissionNamespace, "no-secrets", map[string]string{"app": "x"}, nil)))
	assertDeniedWith(t, "an ephemeral container reading the Secret", p.requestEphemeralWithSecret(admissionNamespace, "no-secrets", "identity"), "only the proxy pods may use the Secrets")
	assertAdmitted(t, "an ephemeral container with another Secret", p.requestEphemeralWithSecret(admissionNamespace, "no-secrets", "unrelated-secret"))

	assertAdmitted(t, "a proxy-named Pod for exec", p.c.Create(ctx, operatorPod("demo-lfs-proxy-abc-12345", "demo", operatorImage, strictEnv, nil)))
	for _, sub := range []string{"exec", "attach"} {
		assertDeniedWith(t, sub+" into a proxy Pod", p.connect(admissionNamespace, "demo-lfs-proxy-abc-12345", sub), "exec and attach are not allowed")
		if err := p.connect(admissionNamespace, "unrelated", sub); err == nil || policyDenied(err) {
			t.Fatal(sub+" into another Pod must pass admission", err)
		}
		if err := p.connect("other", "elsewhere-lfs-proxy-0", sub); err != nil && policyDenied(err) {
			t.Fatal(sub+" in another namespace must pass admission", err)
		}
	}

	selector := map[string]string{"app": "kafscale-lfs-proxy", "cluster": "demo"}
	service := operatorService("demo-lfs-proxy", "demo", selector, int64(9092))
	assertDeniedWith(t, "the proxy Service created by a user", p.c.Create(ctx, service.DeepCopy()), "only the operator service account")
	assertDenied(t, "a label-less squat of the proxy Service name", p.c.Create(ctx, serviceObject(admissionNamespace, "demo-lfs-proxy", map[string]string{"app": "x"}, int64(9092))))
	assertAdmitted(t, "the operator Service", operator.Create(ctx, service.DeepCopy()))
	metrics := operatorService("demo-lfs-proxy-metrics", "demo", selector, int64(9095))
	assertAdmitted(t, "the operator metrics Service", operator.Create(ctx, metrics.DeepCopy()))
	mutate := func(name string, change func(*unstructured.Unstructured)) error {
		s := p.get(serviceGVK, admissionNamespace, name)
		change(s)
		return p.c.Update(ctx, s)
	}
	assertDenied(t, "a second Service selecting the operator proxy", p.c.Create(ctx, serviceObject(admissionNamespace, "demo-extra", selector, int64(9092))))
	assertDenied(t, "the metrics Service as a load balancer", mutate("demo-lfs-proxy-metrics", func(s *unstructured.Unstructured) {
		_ = unstructured.SetNestedField(s.Object, "LoadBalancer", "spec", "type")
	}))
	assertDenied(t, "a selector change", mutate("demo-lfs-proxy", func(s *unstructured.Unstructured) {
		_ = unstructured.SetNestedField(s.Object, map[string]any{"app": "elsewhere"}, "spec", "selector")
	}))
	assertDenied(t, "a selector change after the labels were removed", mutate("demo-lfs-proxy", func(s *unstructured.Unstructured) {
		s.SetLabels(map[string]string{})
		_ = unstructured.SetNestedField(s.Object, map[string]any{"app": "elsewhere"}, "spec", "selector")
	}))
	assertDenied(t, "a type change after the labels were removed", mutate("demo-lfs-proxy", func(s *unstructured.Unstructured) {
		s.SetLabels(map[string]string{})
		_ = unstructured.SetNestedField(s.Object, "ClusterIP", "spec", "type")
	}))
	assertDenied(t, "a target port change", mutate("demo-lfs-proxy", func(s *unstructured.Unstructured) {
		ports, _, _ := unstructured.NestedSlice(s.Object, "spec", "ports")
		ports[0].(map[string]any)["targetPort"] = int64(7777)
		_ = unstructured.SetNestedSlice(s.Object, ports, "spec", "ports")
	}))
	assertDenied(t, "externalIPs on the operator Service", mutate("demo-lfs-proxy", func(s *unstructured.Unstructured) {
		_ = unstructured.SetNestedStringSlice(s.Object, []string{"10.1.1.1"}, "spec", "externalIPs")
	}))
	for name, annotation := range map[string]string{
		"a cloud TLS annotation":                          "service.beta.kubernetes.io/aws-load-balancer-ssl-cert",
		"a provider annotation the denylist did not know": "service.beta.kubernetes.io/azure-load-balancer-internal",
		"an arbitrary annotation":                         "example.com/anything",
	} {
		assertDenied(t, name, mutate("demo-lfs-proxy", func(s *unstructured.Unstructured) { s.SetAnnotations(map[string]string{annotation: "x"}) }))
	}
	assertAdmitted(t, "the Helm and kubectl bookkeeping annotations", mutate("demo-lfs-proxy", func(s *unstructured.Unstructured) {
		s.SetAnnotations(map[string]string{"kubectl.kubernetes.io/last-applied-configuration": "{}", "meta.helm.sh/release-name": "x", "meta.helm.sh/release-namespace": "y"})
	}))
	assertAdmitted(t, "an annotation on the metrics Service", mutate("demo-lfs-proxy-metrics", func(s *unstructured.Unstructured) {
		s.SetAnnotations(map[string]string{"prometheus.io/scrape": "true"})
	}))
	assertDenied(t, "deleting the operator Service", p.c.Delete(ctx, p.get(serviceGVK, admissionNamespace, "demo-lfs-proxy")))
	assertDenied(t, "a status write by a user", statusWrite(ctx, p.c, "demo-lfs-proxy"))
	assertAdmitted(t, "a status write by the service controller", statusWrite(ctx, p.as(trustedServiceController), "demo-lfs-proxy"))

	assertDenied(t, "a manual EndpointSlice for the operator Service", p.c.Create(ctx, endpointSlice(admissionNamespace, "manual", "demo-lfs-proxy")))
	assertDenied(t, "a manual EndpointSlice for the metrics Service", p.c.Create(ctx, endpointSlice(admissionNamespace, "manual-metrics", "demo-lfs-proxy-metrics")))
	assertDenied(t, "a manual EndpointSlice of an unrelated proxy named Service", p.c.Create(ctx, endpointSlice("other", "manual", "x-lfs-proxy")))
	assertAdmitted(t, "an EndpointSlice by the endpointslice controller", p.as(trustedEndpointController).Create(ctx, endpointSlice(admissionNamespace, "managed", "demo-lfs-proxy")))
	assertAdmitted(t, "an EndpointSlice of a broker", p.c.Create(ctx, endpointSlice(admissionNamespace, "broker", "demo-broker")))

	address := live()
	_ = unstructured.SetNestedStringSlice(address.Object, []string{"10.96.0.10", "203.0.113.7"}, "spec", "protectedIPs")
	assertAdmitted(t, "recording more protected addresses", operator.Update(ctx, address))
	assertDeniedWith(t, "externalIPs naming another address in an unlabelled namespace", p.c.Create(ctx, withExternalIPs(serviceObject("other", "unlabelled-ips", map[string]string{"app": "x"}, int64(9092)))), allowExternalIPsLabel)
	otherNamespace := p.get(namespaceGVK, "", "other")
	otherNamespace.SetLabels(map[string]string{"kubernetes.io/metadata.name": "other", allowExternalIPsLabel: "true"})
	assertAdmitted(t, "an administrator labelling a namespace", p.c.Update(ctx, otherNamespace))
	assertDeniedWith(t, "externalIPs naming a protected address in a labelled namespace", p.c.Create(ctx, func() *unstructured.Unstructured {
		svc := serviceObject("other", "intercept", map[string]string{"app": "x"}, int64(9092))
		_ = unstructured.SetNestedStringSlice(svc.Object, []string{"203.0.113.7"}, "spec", "externalIPs")
		return svc
	}()), "externalIP")
	assertAdmitted(t, "externalIPs naming another address in a labelled namespace", p.c.Create(ctx, withExternalIPs(serviceObject("other", "elsewhere-ips", map[string]string{"app": "x"}, int64(9092)))))
	assertAdmitted(t, "a Service in another namespace for the status probe", p.c.Create(ctx, serviceObject("other", "lb", map[string]string{"app": "x"}, int64(9092))))
	protectedStatus := func(c client.Client, ip string) error {
		svc := p.get(serviceGVK, "other", "lb")
		_ = unstructured.SetNestedField(svc.Object, "LoadBalancer", "spec", "type")
		if err := p.c.Update(ctx, svc); err != nil {
			return err
		}
		svc = p.get(serviceGVK, "other", "lb")
		_ = unstructured.SetNestedSlice(svc.Object, []any{map[string]any{"ip": ip}}, "status", "loadBalancer", "ingress")
		return c.Status().Update(ctx, svc)
	}
	assertDenied(t, "a protected address in the load balancer status by a user", protectedStatus(p.c, "203.0.113.7"))
	assertAdmitted(t, "an unprotected address in the load balancer status by a user", protectedStatus(p.c, "198.51.100.1"))
	assertAdmitted(t, "a protected address in the load balancer status by the service controller", protectedStatus(p.as(trustedServiceController), "203.0.113.7"))

	assertDenied(t, "a labelled Service in an unannotated namespace", p.c.Create(ctx, func() *unstructured.Unstructured {
		svc := serviceObject("other", "labelled", map[string]string{"app": "x"}, int64(9092))
		svc.SetLabels(map[string]string{"kafscale.io/cluster": "demo", "kafscale.io/cluster-namespace": clusterNS})
		return svc
	}()))
	assertAdmitted(t, "a Service labelled with its own namespace", p.c.Create(ctx, func() *unstructured.Unstructured {
		svc := serviceObject("other", "own", map[string]string{"app": "x"}, int64(9092))
		svc.SetLabels(map[string]string{"kafscale.io/cluster": "demo", "kafscale.io/cluster-namespace": "other"})
		return svc
	}()))
	ns := p.get(schema.GroupVersionKind{Version: "v1", Kind: "Namespace"}, "", admissionNamespace)
	ns.SetAnnotations(map[string]string{"kafscale.io/proxy-for": clusterNS + "/demo"})
	if err := p.c.Update(ctx, ns); err != nil {
		t.Fatal(err)
	}
	assertAdmitted(t, "a labelled Service in the namespace the administrator opted in", p.c.Create(ctx, func() *unstructured.Unstructured {
		svc := serviceObject(admissionNamespace, "labelled-annotated", map[string]string{"app": "x"}, int64(9092))
		svc.SetLabels(map[string]string{"kafscale.io/cluster": "demo", "kafscale.io/cluster-namespace": clusterNS})
		return svc
	}()))
	assertDenied(t, "a Service labelled for another cluster in that namespace", p.c.Create(ctx, func() *unstructured.Unstructured {
		svc := serviceObject(admissionNamespace, "labelled-other", map[string]string{"app": "x"}, int64(9092))
		svc.SetLabels(map[string]string{"kafscale.io/cluster": "victim", "kafscale.io/cluster-namespace": clusterNS})
		return svc
	}()))

	assertAdmitted(t, "annotating an operator floor", setProfile(operator, authn.TLSProfileStrict, true))
	assertDenied(t, "a weaker Pod while the floor only carries the annotation", p.c.Create(ctx, operatorPod("weaker-annotated", "demo", operatorImage, weakEnv, nil)))
	assertDenied(t, "an ephemeral container with only the floor annotation", requestEphemeral(ctx, p.c, client.ObjectKey{Namespace: admissionNamespace, Name: "demo-lfs-proxy-0"}))
	assertDenied(t, "deleting the operator Service with only the floor annotation", p.c.Delete(ctx, p.get(serviceGVK, admissionNamespace, "demo-lfs-proxy")))
	assertDenied(t, "deleting an annotated floor that is not lowered", operator.Delete(ctx, live()))
	annotatedService := p.get(serviceGVK, admissionNamespace, "demo-lfs-proxy")
	annotatedService.SetAnnotations(map[string]string{allowAnnotation: "true"})
	assertAdmitted(t, "annotating the Service", p.c.Update(ctx, annotatedService))
	assertDenied(t, "a selector change by a Service editor with both annotations", mutate("demo-lfs-proxy", func(s *unstructured.Unstructured) {
		_ = unstructured.SetNestedField(s.Object, map[string]any{"app": "elsewhere"}, "spec", "selector")
	}))
	assertDenied(t, "a status-bearing externalIPs change by a Service editor with both annotations", mutate("demo-lfs-proxy", func(s *unstructured.Unstructured) {
		_ = unstructured.SetNestedStringSlice(s.Object, []string{"10.1.1.1"}, "spec", "externalIPs")
	}))
	operatorSvc := p.get(serviceGVK, admissionNamespace, "demo-lfs-proxy")
	_ = unstructured.SetNestedField(operatorSvc.Object, map[string]any{"app": "elsewhere"}, "spec", "selector")
	assertAdmitted(t, "a selector change by the operator with both annotations", operator.Update(ctx, operatorSvc))
	assertAdmitted(t, "lowering an annotated operator floor", setProfile(operator, "", true))
	assertAdmitted(t, "a weaker Pod once the floor is lowered", p.c.Create(ctx, operatorPod("weaker-allowed", "demo", operatorImage, weakEnv, nil)))
	assertAdmitted(t, "an ephemeral container once the floor is lowered", requestEphemeral(ctx, p.c, client.ObjectKey{Namespace: admissionNamespace, Name: "demo-lfs-proxy-0"}))
	assertAdmitted(t, "deleting a lowered and annotated operator floor", operator.Delete(ctx, live()))

	err := p.c.Create(ctx, operatorPod("late-lfs-proxy-0", "late", operatorImage, strictEnv, nil))
	if err == nil || !strings.Contains(err.Error(), "no params found") {
		t.Fatal("an operator Pod must be denied while its floor is missing", err)
	}
	assertAdmitted(t, "an unrelated Pod while the floor is missing", p.c.Create(ctx, func() *unstructured.Unstructured {
		pod := operatorPod("unrelated-late", "late", "busybox:1.36", weakEnv, nil)
		pod.SetLabels(map[string]string{"app": "broker"})
		return pod
	}()))
	assertAdmitted(t, "an unrelated Service while the floor is missing", p.c.Create(ctx, serviceObject(admissionNamespace, "unrelated-svc", map[string]string{"app": "broker"}, int64(9092))))
	assertAdmitted(t, "a broker Deployment while the floor is missing", p.c.Create(ctx, brokerDeployment(admissionNamespace, "broker")))
	assertDenied(t, "a manual EndpointSlice while the floor is missing", p.c.Create(ctx, endpointSlice(admissionNamespace, "manual-late", "late-lfs-proxy")))
	assertDenied(t, "a manual Endpoints object while the floor is missing", p.c.Create(ctx, func() *unstructured.Unstructured {
		eps := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "Endpoints"}}
		eps.SetName("late-lfs-proxy")
		eps.SetNamespace(admissionNamespace)
		eps.Object["subsets"] = []any{map[string]any{"addresses": []any{map[string]any{"ip": "10.0.0.9"}}, "ports": []any{map[string]any{"port": int64(9092)}}}}
		return eps
	}()))
	assertAdmitted(t, "a proxy Service while the floor is missing, where nothing can be enforced", p.c.Create(ctx, operatorService("late-lfs-proxy", "late", map[string]string{"app": "kafscale-lfs-proxy", "cluster": "late"}, int64(9092))))
	assertAdmitted(t, "deleting that Service", p.c.Delete(ctx, operatorService("late-lfs-proxy", "late", nil, nil)))

	late := operatorFloor("late", authn.TLSProfileStrict)
	assertAdmitted(t, "a second operator floor", operator.Create(ctx, late.DeepCopy()))
	assertAdmitted(t, "the late Service", operator.Create(ctx, operatorService("late-lfs-proxy", "late", map[string]string{"app": "kafscale-lfs-proxy", "cluster": "late"}, int64(9092))))
	assertDenied(t, "deleting the Service of a floor", p.c.Delete(ctx, operatorService("late-lfs-proxy", "late", nil, nil)))
	owned := p.get(serviceGVK, admissionNamespace, "late-lfs-proxy")
	_ = unstructured.SetNestedSlice(owned.Object, []any{map[string]any{"apiVersion": "kafscale.io/v1alpha1", "kind": "KafscaleCluster", "name": "late", "uid": "11111111-1111-1111-1111-111111111111", "controller": true}}, "metadata", "ownerReferences")
	assertDenied(t, "adding an owner by a user", p.c.Update(ctx, owned))
	assertDenied(t, "the garbage collector deleting an unowned Service", p.as(collectorUser).Delete(ctx, operatorService("late-lfs-proxy", "late", nil, nil)))
}
