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
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var (
	deploymentGVK = schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}
	serviceGVK    = schema.GroupVersionKind{Version: "v1", Kind: "Service"}
	podGVK        = schema.GroupVersionKind{Version: "v1", Kind: "Pod"}
)

const (
	trustedEndpointController = "system:serviceaccount:kube-system:endpointslice-controller"
	trustedServiceController  = "system:serviceaccount:kube-system:service-controller"
	proxyImage                = "ghcr.io/kafscale/kafscale-proxy:v2.2.0"
)

func TestProxyPQAdmissionDeployment(t *testing.T) {
	p := startPQCluster(t)
	ctx := context.Background()
	p.namespace(admissionNamespace)
	strict := []string{"--set", "proxy.tls.pq.profile=" + authn.TLSProfileStrict}
	if err := p.floorJob(strict...); err != nil {
		t.Fatal(err)
	}
	if err := p.apply(renderDocs(t, "templates/proxy-tls-admission.yaml", strict...)); err != nil {
		t.Fatal(err)
	}
	floor := p.floor()
	if namespace, _, _ := unstructured.NestedString(floor.Object, "spec", "namespace"); namespace != admissionNamespace {
		t.Fatal("the floor must name the proxy namespace", namespace)
	}
	if floor.GetNamespace() != "" {
		t.Fatal("the floor must be cluster scoped")
	}
	p.activate(func() error {
		return p.setFloor(func(f *unstructured.Unstructured) { f.SetLabels(map[string]string{"x": "y"}) })
	}, func() {
		_ = p.setFloor(func(f *unstructured.Unstructured) { f.SetLabels(floor.GetLabels()) })
	})

	deployment := renderDocs(t, "templates/proxy-deployment.yaml", strict...)[0]
	deployment.SetNamespace(admissionNamespace)
	created := deployment.DeepCopy()
	assertAdmitted(t, "the rendered Deployment", p.c.Create(ctx, created))

	update := func(mutate func(*unstructured.Unstructured)) error {
		live := p.get(deploymentGVK, admissionNamespace, deployment.GetName())
		mutate(live)
		return p.c.Update(ctx, live)
	}
	container := func(mutate func(map[string]any)) func(*unstructured.Unstructured) {
		return func(d *unstructured.Unstructured) {
			setContainerField(t, d, []string{"spec", "template", "spec"}, mutate)
		}
	}
	envMutate := func(mutate func(env []any) []any) func(*unstructured.Unstructured) {
		return container(func(c map[string]any) {
			env, _, _ := unstructured.NestedSlice(c, "env")
			c["env"] = mutate(env)
		})
	}
	spec := func(d *unstructured.Unstructured) map[string]any {
		return d.Object["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	}
	assertDenied(t, "a weaker profile", update(envMutate(func(env []any) []any { return envWith(env, authn.TLSProfileEnv, authn.TLSProfileHybridCNSA) })))
	assertDenied(t, "a duplicate profile", update(envMutate(func(env []any) []any {
		return append(env, map[string]any{"name": authn.TLSProfileEnv, "value": ""})
	})))
	assertDenied(t, "a removed profile", update(envMutate(func(env []any) []any {
		kept := make([]any, 0, len(env))
		for _, entry := range env {
			if entry.(map[string]any)["name"] != authn.TLSProfileEnv {
				kept = append(kept, entry)
			}
		}
		return kept
	})))
	assertDenied(t, "an image swap", update(container(func(c map[string]any) { c["image"] = "ghcr.io/kafscale/kafscale-proxy:v1.0.0" })))
	assertDenied(t, "a command", update(container(func(c map[string]any) { c["command"] = []any{"/bin/sh"} })))
	assertDenied(t, "args", update(container(func(c map[string]any) { c["args"] = []any{"--help"} })))
	assertDenied(t, "an init container", update(func(d *unstructured.Unstructured) {
		spec(d)["initContainers"] = []any{map[string]any{"name": "copy", "image": proxyImage}}
	}))
	assertDenied(t, "a sidecar", update(func(d *unstructured.Unstructured) {
		spec(d)["containers"] = append(spec(d)["containers"].([]any), map[string]any{"name": "side", "image": "busybox:1.36"})
	}))
	assertDenied(t, "a mount over the binary", update(func(d *unstructured.Unstructured) {
		spec(d)["volumes"] = append(spec(d)["volumes"].([]any), map[string]any{"name": "bin", "emptyDir": map[string]any{}})
		setContainerField(t, d, []string{"spec", "template", "spec"}, func(c map[string]any) {
			mounts, _, _ := unstructured.NestedSlice(c, "volumeMounts")
			c["volumeMounts"] = append(mounts, map[string]any{"name": "bin", "mountPath": "/usr/local/bin"})
		})
	}))
	assertDenied(t, "the Deployment annotation alone with a weaker profile", update(func(d *unstructured.Unstructured) {
		d.SetAnnotations(map[string]string{allowAnnotation: "true"})
		envMutate(func(env []any) []any { return envWith(env, authn.TLSProfileEnv, "") })(d)
	}))
	assertDenied(t, "the Deployment annotation alone with a command", update(func(d *unstructured.Unstructured) {
		d.SetAnnotations(map[string]string{allowAnnotation: "true"})
		container(func(c map[string]any) { c["command"] = []any{"/bin/sh"} })(d)
	}))

	assertAdmitted(t, "a replica change through the Deployment", update(func(d *unstructured.Unstructured) {
		_ = unstructured.SetNestedField(d.Object, int64(0), "spec", "replicas")
	}))

	assertAdmitted(t, "deleting the Deployment", p.c.Delete(ctx, created))
	weaker := deployment.DeepCopy()
	setContainerField(t, weaker, []string{"spec", "template", "spec"}, func(c map[string]any) {
		env, _, _ := unstructured.NestedSlice(c, "env")
		c["env"] = envWith(env, authn.TLSProfileEnv, "")
	})
	assertDenied(t, "a weaker recreate", p.c.Create(ctx, weaker.DeepCopy()))
	stripped := weaker.DeepCopy()
	stripped.SetLabels(map[string]string{})
	assertDenied(t, "a weaker recreate without labels", p.c.Create(ctx, stripped))
	unlabelledTemplate := deployment.DeepCopy()
	_ = unstructured.SetNestedField(unlabelledTemplate.Object, map[string]any{"app": "x"}, "spec", "template", "metadata", "labels")
	_ = unstructured.SetNestedField(unlabelledTemplate.Object, map[string]any{"app": "x"}, "spec", "selector", "matchLabels")
	assertDeniedWith(t, "a recreate with stripped pod template labels", p.c.Create(ctx, unlabelledTemplate), "pod template must keep the labels")
	assertAdmitted(t, "the chart Deployment again", p.c.Create(ctx, deployment.DeepCopy()))

	proxyLabels := map[string]string{"app.kubernetes.io/instance": admissionRelease, "app.kubernetes.io/component": "proxy"}
	renamedLower := renderDocs(t, "templates/proxy-deployment.yaml", "--set", "proxy.tls.pq.profile="+authn.TLSProfileHybridCNSA, "--set", "fullnameOverride=other")[0]
	renamedLower.SetNamespace(admissionNamespace)
	assertAdmitted(t, "a renamed Deployment with lower values", p.c.Create(ctx, renamedLower.DeepCopy()))
	assertDenied(t, "a weaker Pod with the release labels after a renamed Deployment", p.c.Create(ctx, podFromTemplate(t, renamedLower, "weaker-renamed", proxyLabels)))
	assertAdmitted(t, "deleting the renamed Deployment", p.c.Delete(ctx, renamedLower))
	renamedOff := renderDocs(t, "templates/proxy-deployment.yaml", "--set", "fullnameOverride=other")[0]
	renamedOff.SetNamespace(admissionNamespace)
	assertAdmitted(t, "a renamed Deployment with the policy off", p.c.Create(ctx, renamedOff.DeepCopy()))
	assertDenied(t, "a weaker Pod with the release labels after a renamed Deployment with the policy off", p.c.Create(ctx, podFromTemplate(t, renamedOff, "weaker-renamed-off", proxyLabels)))
	assertAdmitted(t, "deleting the renamed Deployment with the policy off", p.c.Delete(ctx, renamedOff))

	other := weaker.DeepCopy()
	other.SetNamespace("other")
	p.namespace("other")
	assertAdmitted(t, "a Deployment with the proxy name in another namespace", p.c.Create(ctx, other))

	upgraded := renderDocs(t, "templates/proxy-deployment.yaml", append(strict, "--set", "proxy.image.tag=v9.9.9")...)[0]
	upgraded.SetNamespace(admissionNamespace)
	assertDenied(t, "a chart image upgrade before the floor image is patched", applyDocs(ctx, p.c, []*unstructured.Unstructured{upgraded}))
	assertDenied(t, "changing the floor image without the annotation", p.setFloor(func(f *unstructured.Unstructured) {
		_ = unstructured.SetNestedField(f.Object, "ghcr.io/kafscale/kafscale-proxy:v9.9.9", "spec", "image")
	}))
	assertAdmitted(t, "annotating the floor", p.annotateFloor())
	assertAdmitted(t, "patching the floor image under the annotation", p.setFloor(func(f *unstructured.Unstructured) {
		_ = unstructured.SetNestedField(f.Object, "ghcr.io/kafscale/kafscale-proxy:v9.9.9", "spec", "image")
	}))
	assertAdmitted(t, "the upgraded Deployment after the floor image was patched", applyDocs(ctx, p.c, []*unstructured.Unstructured{upgraded}))
}

func TestProxyPQAdmissionPodsServicesAndFloor(t *testing.T) {
	p := startPQCluster(t)
	ctx := context.Background()
	p.namespace(admissionNamespace)
	p.namespace("other")
	strict := []string{"--set", "proxy.tls.pq.profile=" + authn.TLSProfileStrict}
	if err := p.floorJob(strict...); err != nil {
		t.Fatal(err)
	}
	if err := p.apply(renderDocs(t, "templates/proxy-tls-admission.yaml", strict...)); err != nil {
		t.Fatal(err)
	}
	original := p.floor()
	p.activate(func() error {
		return p.setFloor(func(f *unstructured.Unstructured) { f.SetLabels(map[string]string{"x": "y"}) })
	}, func() {
		_ = p.setFloor(func(f *unstructured.Unstructured) { f.SetLabels(original.GetLabels()) })
	})
	deployment := renderDocs(t, "templates/proxy-deployment.yaml", strict...)[0]
	deployment.SetNamespace(admissionNamespace)
	labels := map[string]string{"app.kubernetes.io/instance": admissionRelease, "app.kubernetes.io/component": "proxy", "app.kubernetes.io/name": "kafscale-proxy"}

	legit := podFromTemplate(t, deployment, "legit", labels)
	assertAdmitted(t, "a Pod with the chart pod template", p.c.Create(ctx, legit.DeepCopy()))
	for name, pod := range podVariants(legit, proxyImage, authn.TLSProfileEnv) {
		assertDenied(t, name, p.c.Create(ctx, pod))
	}
	elsewhere := podFromTemplate(t, deployment, "elsewhere", labels)
	elsewhere.SetNamespace("other")
	mutateProxyContainer(elsewhere, func(c map[string]any) {
		env, _, _ := unstructured.NestedSlice(c, "env")
		c["env"] = envWith(env, authn.TLSProfileEnv, "")
	})
	assertAdmitted(t, "a Pod with proxy labels in another namespace", p.c.Create(ctx, elsewhere))

	plain := barePod(admissionNamespace, "plain", map[string]string{"app": "x"}, nil)
	assertAdmitted(t, "an unlabelled Pod", p.c.Create(ctx, plain))
	for name, pod := range secretUsers(admissionNamespace, "tls") {
		assertDeniedWith(t, name, p.c.Create(ctx, pod), "only the proxy pods may use the Secrets")
	}
	assertAdmitted(t, "a Pod using another Secret", p.c.Create(ctx, secretUsers(admissionNamespace, "unrelated-secret")["a Pod mounting the Secret"]))
	assertAdmitted(t, "a Pod using the Secret name in another namespace", p.c.Create(ctx, secretUsers("other", "identity")["a Pod mounting the Secret"]))
	assertDeniedWith(t, "an ephemeral container reading the Secret", p.requestEphemeralWithSecret(admissionNamespace, "plain", "identity"), "only the proxy pods may use the Secrets")
	named := podFromTemplate(t, deployment, "pq-kafscale-proxy-abc-12345", labels)
	assertAdmitted(t, "a Pod named like a proxy replica", p.c.Create(ctx, named))
	for _, sub := range []string{"exec", "attach"} {
		assertDeniedWith(t, sub+" into a proxy Pod", p.connect(admissionNamespace, "pq-kafscale-proxy-abc-12345", sub), "exec and attach are not allowed")
		if err := p.connect(admissionNamespace, "plain", sub); err == nil || policyDenied(err) {
			t.Fatal(sub+" into another Pod must pass admission", err)
		}
	}
	relabelled := p.get(podGVK, admissionNamespace, "plain")
	relabelled.SetLabels(labels)
	assertDenied(t, "adding the proxy labels to a weaker Pod", p.c.Update(ctx, relabelled))
	unlabelled := p.get(podGVK, admissionNamespace, "legit")
	unlabelled.SetLabels(map[string]string{"app": "x"})
	assertDenied(t, "removing the proxy labels from a proxy Pod", p.c.Update(ctx, unlabelled))
	assertDenied(t, "an ephemeral container on a proxy Pod", requestEphemeral(ctx, p.c, client.ObjectKey{Namespace: admissionNamespace, Name: "legit"}))
	assertAdmitted(t, "an ephemeral container on another Pod", requestEphemeral(ctx, p.c, client.ObjectKey{Namespace: admissionNamespace, Name: "plain"}))

	services := renderDocs(t, "templates/proxy-service.yaml", strict...)
	if len(services) != 1 {
		t.Fatal("expected one proxy Service", len(services))
	}
	service := services[0]
	service.SetNamespace(admissionNamespace)
	assertAdmitted(t, "the chart Service", p.c.Create(ctx, service.DeepCopy()))
	mutateService := func(mutate func(*unstructured.Unstructured)) error {
		live := p.get(serviceGVK, admissionNamespace, service.GetName())
		mutate(live)
		return p.c.Update(ctx, live)
	}
	assertDenied(t, "a Service type change", mutateService(func(s *unstructured.Unstructured) {
		_ = unstructured.SetNestedField(s.Object, "ClusterIP", "spec", "type")
	}))
	assertDenied(t, "externalIPs on the proxy Service", mutateService(func(s *unstructured.Unstructured) {
		_ = unstructured.SetNestedStringSlice(s.Object, []string{"10.1.1.1"}, "spec", "externalIPs")
	}))
	assertDenied(t, "an externalName on the proxy Service", mutateService(func(s *unstructured.Unstructured) {
		_ = unstructured.SetNestedField(s.Object, "evil.example.com", "spec", "externalName")
	}))
	for name, annotation := range map[string]string{
		"a cloud load balancer TLS annotation":            "service.beta.kubernetes.io/aws-load-balancer-ssl-cert",
		"a provider annotation the denylist did not know": "service.beta.kubernetes.io/azure-load-balancer-internal",
		"an arbitrary annotation":                         "example.com/anything",
	} {
		assertDenied(t, name, mutateService(func(s *unstructured.Unstructured) { s.SetAnnotations(map[string]string{annotation: "x"}) }))
	}
	assertAdmitted(t, "the Helm and kubectl bookkeeping annotations", mutateService(func(s *unstructured.Unstructured) {
		s.SetAnnotations(map[string]string{"kubectl.kubernetes.io/last-applied-configuration": "{}", "meta.helm.sh/release-name": "pq", "meta.helm.sh/release-namespace": admissionNamespace})
	}))
	assertAdmitted(t, "removing them again", mutateService(func(s *unstructured.Unstructured) { s.SetAnnotations(nil) }))
	assertDenied(t, "an owner reference change", mutateService(func(s *unstructured.Unstructured) {
		_ = unstructured.SetNestedSlice(s.Object, []any{map[string]any{"apiVersion": "v1", "kind": "ConfigMap", "name": "x", "uid": "u"}}, "metadata", "ownerReferences")
	}))
	assertDenied(t, "a selector change", mutateService(func(s *unstructured.Unstructured) {
		_ = unstructured.SetNestedField(s.Object, map[string]any{"app": "elsewhere"}, "spec", "selector")
	}))
	assertDenied(t, "a second Service selecting the proxy Pods", p.c.Create(ctx, serviceObject(admissionNamespace, "extra", map[string]string{"app.kubernetes.io/instance": admissionRelease, "app.kubernetes.io/component": "proxy"}, int64(9092))))
	assertDenied(t, "externalIPs on any Service in the proxy namespace", p.c.Create(ctx, withExternalIPs(serviceObject(admissionNamespace, "ips", map[string]string{"app": "x"}, int64(9092)))))
	assertDeniedWith(t, "externalIPs on a Service in an unlabelled namespace", p.c.Create(ctx, withExternalIPs(serviceObject("other", "ips", map[string]string{"app": "x"}, int64(9092)))), allowExternalIPsLabel)
	assertAdmitted(t, "an unrelated Service", p.c.Create(ctx, serviceObject(admissionNamespace, "unrelated", map[string]string{"app": "x"}, int64(9092))))
	assertDenied(t, "deleting the proxy Service", p.c.Delete(ctx, p.get(serviceGVK, admissionNamespace, service.GetName())))
	assertDenied(t, "a status write by a user", statusWrite(ctx, p.c, service.GetName()))
	assertAdmitted(t, "a status write by the service controller", statusWrite(ctx, p.as(trustedServiceController), service.GetName()))

	proxyClusterIP, _, _ := unstructured.NestedString(p.get(serviceGVK, admissionNamespace, service.GetName()).Object, "spec", "clusterIP")
	if proxyClusterIP == "" {
		t.Fatal("the proxy Service must have a ClusterIP")
	}
	if early, _, _ := unstructured.NestedStringSlice(p.floor().Object, "spec", "protectedIPs"); len(early) != 0 {
		t.Fatal("the pre-install Job ran before the Service existed, so no address is protected yet", early)
	}
	assertDeniedWith(t, "an early claim of the proxy ClusterIP before any post hook ran", p.c.Create(ctx, func() *unstructured.Unstructured {
		svc := serviceObject("other", "early-claim", map[string]string{"app": "x"}, int64(9092))
		_ = unstructured.SetNestedStringSlice(svc.Object, []string{proxyClusterIP}, "spec", "externalIPs")
		return svc
	}()), allowExternalIPsLabel)
	record := p.floorJobOptions(strict...)
	record.AllowSharedNamespace = true
	if err := operator.RunProxyTLSFloorJob(ctx, p.c, record); err != nil {
		t.Fatal("the Job records the Service addresses", err)
	}
	protected, _, _ := unstructured.NestedStringSlice(p.floor().Object, "spec", "protectedIPs")
	if len(protected) == 0 {
		t.Fatal("the floor must list the proxy Service addresses", p.floor().Object["spec"])
	}
	otherNamespace := p.get(schema.GroupVersionKind{Version: "v1", Kind: "Namespace"}, "", "other")
	otherNamespace.SetLabels(map[string]string{"kubernetes.io/metadata.name": "other", allowExternalIPsLabel: "true"})
	assertAdmitted(t, "an administrator labelling a namespace", p.c.Update(ctx, otherNamespace))
	assertAdmitted(t, "externalIPs on a Service in a labelled namespace", p.c.Create(ctx, withExternalIPs(serviceObject("other", "ips", map[string]string{"app": "x"}, int64(9092)))))
	assertDeniedWith(t, "externalIPs naming a protected address in a labelled namespace", p.c.Create(ctx, func() *unstructured.Unstructured {
		svc := serviceObject("other", "intercept", map[string]string{"app": "x"}, int64(9092))
		_ = unstructured.SetNestedStringSlice(svc.Object, []string{protected[0]}, "spec", "externalIPs")
		return svc
	}()), "externalIP")
	assertDenied(t, "a manual EndpointSlice for the proxy Service", p.c.Create(ctx, endpointSlice(admissionNamespace, "manual", service.GetName())))
	assertAdmitted(t, "an EndpointSlice by the endpointslice controller", p.as(trustedEndpointController).Create(ctx, endpointSlice(admissionNamespace, "managed", service.GetName())))
	assertAdmitted(t, "an EndpointSlice of another Service", p.c.Create(ctx, endpointSlice(admissionNamespace, "broker", "broker")))
	assertAdmitted(t, "a proxy-named EndpointSlice in another namespace", p.c.Create(ctx, endpointSlice("other", "manual", service.GetName())))

	assertDeniedWith(t, "lowering the floor without the annotation", p.setFloor(func(f *unstructured.Unstructured) {
		_ = unstructured.SetNestedField(f.Object, "", "spec", "profile")
	}), "cannot be lowered")
	assertDenied(t, "deleting the unannotated floor", p.c.Delete(ctx, p.floor()))
	assertDenied(t, "changing the floor ports without the annotation", p.setFloor(func(f *unstructured.Unstructured) {
		_ = unstructured.SetNestedStringSlice(f.Object, []string{"kafka", "extra"}, "spec", "ports")
	}))
	if err := p.setFloor(func(f *unstructured.Unstructured) {
		_ = unstructured.SetNestedField(f.Object, "other", "spec", "namespace")
	}); err == nil || !strings.Contains(err.Error(), "spec.namespace is immutable") {
		t.Fatal("the floor namespace must be immutable", err)
	}
	assertDenied(t, "a label change on the floor", p.setFloor(func(f *unstructured.Unstructured) { f.SetLabels(map[string]string{"x": "y"}) }))
	assertDenied(t, "dropping the protected Secrets", p.setFloor(func(f *unstructured.Unstructured) {
		_ = unstructured.SetNestedStringSlice(f.Object, []string{}, "spec", "secrets")
	}))
	assertDenied(t, "changing the Service annotations", p.setFloor(func(f *unstructured.Unstructured) {
		_ = unstructured.SetNestedStringMap(f.Object, map[string]string{"service.beta.kubernetes.io/x": "y"}, "spec", "serviceAnnotations")
	}))
	assertDenied(t, "an annotation add together with a lowering", p.setFloor(func(f *unstructured.Unstructured) {
		f.SetAnnotations(map[string]string{allowAnnotation: "true", "helm.sh/resource-policy": "keep"})
		_ = unstructured.SetNestedField(f.Object, "", "spec", "profile")
	}))
	assertAdmitted(t, "raising the floor", p.setFloor(func(f *unstructured.Unstructured) {
		_ = unstructured.SetNestedField(f.Object, authn.TLSProfileStrict, "spec", "profile")
	}))

	assertAdmitted(t, "annotating the floor", p.annotateFloor())
	assertDenied(t, "deleting a floor that is annotated but not lowered", p.c.Delete(ctx, p.floor()))
	assertDenied(t, "an ephemeral container with only the floor annotation", requestEphemeral(ctx, p.c, client.ObjectKey{Namespace: admissionNamespace, Name: "legit"}))
	assertDenied(t, "deleting the proxy Service with only the floor annotation", p.c.Delete(ctx, p.get(serviceGVK, admissionNamespace, service.GetName())))
	assertDenied(t, "a weaker Pod while the floor only carries the annotation", p.c.Create(ctx, podVariants(legit, proxyImage, authn.TLSProfileEnv)["a weaker bare Pod"]))
	assertAdmitted(t, "annotating the Service", mutateService(func(s *unstructured.Unstructured) {
		s.SetAnnotations(map[string]string{allowAnnotation: "true"})
	}))
	assertAdmitted(t, "a Service type change with both annotations", mutateService(func(s *unstructured.Unstructured) {
		_ = unstructured.SetNestedField(s.Object, "ClusterIP", "spec", "type")
	}))
	assertAdmitted(t, "deleting the proxy Service with both annotations", p.c.Delete(ctx, p.get(serviceGVK, admissionNamespace, service.GetName())))
	assertAdmitted(t, "lowering the annotated floor", p.setFloor(func(f *unstructured.Unstructured) {
		_ = unstructured.SetNestedField(f.Object, "", "spec", "profile")
	}))
	assertAdmitted(t, "a weaker Pod once the floor is lowered", p.c.Create(ctx, podVariants(legit, proxyImage, authn.TLSProfileEnv)["a weaker bare Pod"]))
	assertAdmitted(t, "an ephemeral container on a lowered floor", requestEphemeral(ctx, p.c, client.ObjectKey{Namespace: admissionNamespace, Name: "legit"}))
	assertAdmitted(t, "deleting the floor after it was lowered", p.c.Delete(ctx, p.floor()))
	if err := p.c.Create(ctx, deployment.DeepCopy()); err == nil || !strings.Contains(err.Error(), "no params found") {
		t.Fatal("a proxy Deployment must be denied while the floor is missing", err)
	}
	assertAdmitted(t, "an unrelated Deployment while the floor is missing", p.c.Create(ctx, brokerDeployment(admissionNamespace, "broker")))
	assertDenied(t, "a manual EndpointSlice while the floor is missing", p.c.Create(ctx, endpointSlice(admissionNamespace, "manual-late", service.GetName())))
}
