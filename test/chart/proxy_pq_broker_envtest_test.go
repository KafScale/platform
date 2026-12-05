// Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
// Licensed under the Apache License, Version 2.0 (the "License").

//go:build e2e

package chart

import (
	"context"
	"testing"

	"github.com/KafScale/platform/v2/pkg/authn"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	tenantUser        = "tenant-dev"
	statefulSetUser   = "system:serviceaccount:kube-system:statefulset-controller"
	replicaSetUser    = "system:serviceaccount:kube-system:replicaset-controller"
	jobControllerUser = "system:serviceaccount:kube-system:job-controller"
	brokerDenial      = "only the broker StatefulSet and the proxy may run pods"
	brokerNPDenial    = "only the KafScale operator, a cluster admin, or a trusted subject may write a NetworkPolicy"
	brokerSTSDenial   = "only the KafScale operator, a cluster admin, or a trusted subject may write the broker StatefulSet"
	brokerExecDenial  = "exec, attach and port-forward into the broker pods"
)

func (p *pqCluster) plainConfig(user string) *rest.Config {
	cfg := rest.CopyConfig(p.cfg)
	cfg.Impersonate = rest.ImpersonationConfig{UserName: user}
	return cfg
}

func (p *pqCluster) memberConfig(user string, groups ...string) *rest.Config {
	cfg := p.plainConfig(user)
	cfg.Impersonate.Groups = groups
	return cfg
}

func (p *pqCluster) asPlain(user string) client.Client {
	p.t.Helper()
	return p.asConfig(p.plainConfig(user))
}

func (p *pqCluster) asConfig(cfg *rest.Config) client.Client {
	p.t.Helper()
	c, err := client.New(cfg, client.Options{Scheme: pqScheme()})
	if err != nil {
		p.t.Fatal(err)
	}
	return c
}

func (p *pqCluster) grantNamespace(namespace string, users ...string) {
	p.t.Helper()
	role := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role", "rules": []any{map[string]any{"apiGroups": []any{"*"}, "resources": []any{"*"}, "verbs": []any{"*"}}}}}
	role.SetName("everything")
	role.SetNamespace(namespace)
	subjects := []any{}
	for _, user := range users {
		subjects = append(subjects, map[string]any{"kind": "User", "name": user, "apiGroup": "rbac.authorization.k8s.io"})
	}
	binding := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding", "subjects": subjects, "roleRef": map[string]any{"kind": "Role", "name": "everything", "apiGroup": "rbac.authorization.k8s.io"}}}
	binding.SetName("everything")
	binding.SetNamespace(namespace)
	for _, obj := range []*unstructured.Unstructured{role, binding} {
		if err := p.c.Create(context.Background(), obj); err != nil {
			p.t.Fatal(err)
		}
	}
}

func (p *pqCluster) connectAs(user, namespace, pod, subresource string) error {
	p.t.Helper()
	cfg := p.plainConfig(user)
	if user == "" {
		cfg = p.cfg
	}
	return p.connectWith(cfg, namespace, pod, subresource)
}

func (p *pqCluster) connectWith(cfg *rest.Config, namespace, pod, subresource string) error {
	p.t.Helper()
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		p.t.Fatal(err)
	}
	request := cs.CoreV1().RESTClient().Post().Resource("pods").Namespace(namespace).Name(pod).SubResource(subresource)
	if subresource == "exec" {
		request.VersionedParams(&corev1.PodExecOptions{Command: []string{"id"}, Stdout: true}, scheme.ParameterCodec)
	}
	return request.Do(context.Background()).Error()
}

func brokerNetworkPolicy(namespace, name string, selector map[string]any) *unstructured.Unstructured {
	np := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy"}}
	np.SetName(name)
	np.SetNamespace(namespace)
	_ = unstructured.SetNestedField(np.Object, selector, "spec", "podSelector")
	_ = unstructured.SetNestedSlice(np.Object, []any{map[string]any{}}, "spec", "ingress")
	return np
}

func (p *pqCluster) bindClusterRole(name, role, kind, subject string) {
	p.t.Helper()
	binding := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRoleBinding", "subjects": []any{map[string]any{"kind": kind, "name": subject, "apiGroup": "rbac.authorization.k8s.io"}}, "roleRef": map[string]any{"kind": "ClusterRole", "name": role, "apiGroup": "rbac.authorization.k8s.io"}}}
	binding.SetName(name)
	if err := p.c.Create(context.Background(), binding); err != nil {
		p.t.Fatal(err)
	}
}

func ownedBy(pod *unstructured.Unstructured, kind, name string) *unstructured.Unstructured {
	_ = unstructured.SetNestedSlice(pod.Object, []any{map[string]any{"apiVersion": "apps/v1", "kind": kind, "name": name, "uid": "22222222-2222-2222-2222-222222222222", "controller": true}}, "metadata", "ownerReferences")
	return pod
}

func keyVolume(secret string) func(spec map[string]any) {
	return func(spec map[string]any) {
		spec["volumes"] = []any{map[string]any{"name": "identity", "secret": map[string]any{"secretName": secret}}}
	}
}

func TestOperatorProxyPQBrokerNamespace(t *testing.T) {
	p := startPQCluster(t, crdDir)
	ctx := context.Background()
	p.namespace(admissionNamespace)
	p.namespace(clusterNS)
	p.namespace("other")
	p.grantNamespace(clusterNS, tenantUser, operatorUser, statefulSetUser, replicaSetUser, jobControllerUser)
	p.grantNamespace("other", tenantUser)
	if err := p.apply(renderDocs(t, "templates/operator-tls-floor-guard.yaml", "--set", "operator.proxyTLSFloorGuard.enabled=true")); err != nil {
		t.Fatal(err)
	}
	dev := p.asPlain(tenantUser)
	operator := p.asPlain(operatorUser)
	statefulSets := p.asPlain(statefulSetUser)
	replicaSets := p.asPlain(replicaSetUser)
	brokers := map[string]any{"matchLabels": map[string]any{"app": "kafscale-broker", "cluster": "demo"}}

	floor := operatorFloor("demo", authn.TLSProfileStrict)
	floor.SetAnnotations(map[string]string{"kafscale.io/cluster": "demo", "kafscale.io/cluster-namespace": clusterNS, "kafscale.io/identity-secret": "identity"})
	assertAdmitted(t, "the operator floor naming the forwarding key", p.as(operatorUser).Create(ctx, floor))
	idle := operatorFloor("idle", "")
	idle.SetAnnotations(map[string]string{"kafscale.io/cluster": "idle", "kafscale.io/cluster-namespace": clusterNS, "kafscale.io/identity-secret": "idle-identity"})
	assertAdmitted(t, "an inactive operator floor", p.as(operatorUser).Create(ctx, idle))
	shared := operatorFloor("shared", authn.TLSProfileStrict)
	shared.SetName(clusterNS + "." + clusterNS + ".shared")
	_ = unstructured.SetNestedField(shared.Object, clusterNS, "spec", "namespace")
	_ = unstructured.SetNestedStringSlice(shared.Object, []string{}, "spec", "secrets")
	shared.SetAnnotations(map[string]string{"kafscale.io/cluster": "shared", "kafscale.io/cluster-namespace": clusterNS, "kafscale.io/identity-secret": "shared-identity"})
	assertAdmitted(t, "an operator floor whose proxy shares the cluster namespace", p.as(operatorUser).Create(ctx, shared))
	p.activate(func() error {
		return dev.Create(ctx, brokerNetworkPolicy(clusterNS, "probe", brokers), client.DryRunAll)
	})

	deniedPolicies := map[string]map[string]any{
		"the broker labels":             brokers,
		"every pod":                     {},
		"an In expression":              {"matchExpressions": []any{map[string]any{"key": "app", "operator": "In", "values": []any{"kafscale-broker", "web"}}}},
		"one broker pod":                {"matchLabels": map[string]any{"statefulset.kubernetes.io/pod-name": "demo-broker-0"}},
		"a NotIn expression on another": {"matchExpressions": []any{map[string]any{"key": "app", "operator": "NotIn", "values": []any{"web"}}}},
	}
	for name, selector := range deniedPolicies {
		assertDeniedWith(t, "a tenant NetworkPolicy selecting "+name, dev.Create(ctx, brokerNetworkPolicy(clusterNS, "open", selector)), brokerNPDenial)
	}
	admittedPolicies := map[string]map[string]any{
		"another app":               {"matchLabels": map[string]any{"app": "web"}},
		"another cluster":           {"matchLabels": map[string]any{"app": "kafscale-broker", "cluster": "other"}},
		"a NotIn on the brokers":    {"matchExpressions": []any{map[string]any{"key": "app", "operator": "NotIn", "values": []any{"kafscale-broker"}}}},
		"a missing app label":       {"matchExpressions": []any{map[string]any{"key": "app", "operator": "DoesNotExist"}}},
		"a label brokers never set": {"matchExpressions": []any{map[string]any{"key": "team", "operator": "Exists"}}},
	}
	i := 0
	for name, selector := range admittedPolicies {
		i++
		assertAdmitted(t, "a tenant NetworkPolicy selecting "+name, dev.Create(ctx, brokerNetworkPolicy(clusterNS, "web-"+string(rune('a'+i)), selector)))
	}
	operatorPolicy := brokerNetworkPolicy(clusterNS, "demo-broker-kafka", brokers)
	assertAdmitted(t, "the operator NetworkPolicy", operator.Create(ctx, operatorPolicy))
	live := p.get(operatorPolicy.GroupVersionKind(), clusterNS, "demo-broker-kafka")
	_ = unstructured.SetNestedSlice(live.Object, []any{map[string]any{}, map[string]any{}}, "spec", "ingress")
	assertDeniedWith(t, "a tenant widening the operator NetworkPolicy", dev.Update(ctx, live.DeepCopy()), brokerNPDenial)
	assertDeniedWith(t, "a tenant deleting the operator NetworkPolicy", dev.Delete(ctx, live.DeepCopy()), brokerNPDenial)
	assertAdmitted(t, "the operator updating its NetworkPolicy", operator.Update(ctx, live.DeepCopy()))
	assertAdmitted(t, "a tenant NetworkPolicy selecting brokers in another namespace", dev.Create(ctx, brokerNetworkPolicy("other", "open", brokers)))
	assertAdmitted(t, "an admin NetworkPolicy selecting brokers", p.c.Create(ctx, brokerNetworkPolicy(clusterNS, "admin-open", brokers)))

	for name, pod := range secretUsers(clusterNS, "identity") {
		assertDeniedWith(t, "a tenant "+name, dev.Create(ctx, pod.DeepCopy()), brokerDenial)
		assertAdmitted(t, "an admin "+name, p.c.Create(ctx, pod.DeepCopy()))
	}
	for name, pod := range secretUsers("other", "identity") {
		assertAdmitted(t, "a tenant "+name+" in another namespace", dev.Create(ctx, pod))
	}
	assertAdmitted(t, "a tenant Pod with another Secret", dev.Create(ctx, barePod(clusterNS, "other-secret", nil, keyVolume("tls"))))
	assertAdmitted(t, "a tenant Pod with the key of a cluster whose floor is inactive", dev.Create(ctx, barePod(clusterNS, "idle-key", nil, keyVolume("idle-identity"))))

	brokerLabels := map[string]string{"app": "kafscale-broker", "cluster": "demo"}
	assertAdmitted(t, "the StatefulSet controller creating a broker Pod", statefulSets.Create(ctx, ownedBy(barePod(clusterNS, "demo-broker-0", brokerLabels, keyVolume("identity")), "StatefulSet", "demo-broker")))
	assertDeniedWith(t, "the StatefulSet controller creating a key Pod for another StatefulSet", statefulSets.Create(ctx, ownedBy(barePod(clusterNS, "rogue-0", brokerLabels, keyVolume("identity")), "StatefulSet", "rogue")), brokerDenial)
	assertDeniedWith(t, "a tenant forging a broker Pod", dev.Create(ctx, ownedBy(barePod(clusterNS, "demo-broker-1", brokerLabels, keyVolume("identity")), "StatefulSet", "demo-broker")), brokerDenial)
	assertDeniedWith(t, "the ReplicaSet controller creating a key Pod for a tenant workload", replicaSets.Create(ctx, ownedBy(barePod(clusterNS, "rogue-abc12", map[string]string{"app": "rogue"}, keyVolume("identity")), "ReplicaSet", "rogue-abc")), brokerDenial)
	assertDeniedWith(t, "the ReplicaSet controller creating a key Pod that only looks like the proxy", replicaSets.Create(ctx, ownedBy(barePod(clusterNS, "demo-lfs-proxy-x", map[string]string{"app": "kafscale-lfs-proxy", "cluster": "demo"}, keyVolume("identity")), "ReplicaSet", "demo-lfs-proxy-7d9f")), brokerDenial)
	strictEnv := []any{map[string]any{"name": authn.TLSGuardEnv, "value": "true"}, map[string]any{"name": authn.TLSProfileEnv, "value": authn.TLSProfileStrict}, map[string]any{"name": "KAFSCALE_PROXY_TLS_REQUIRE_PQ", "value": "false"}}
	sharedProxy := operatorPod("shared-lfs-proxy-5c6d-x2k4p", "shared", operatorImage, strictEnv, func(spec map[string]any) {
		spec["volumes"] = append(spec["volumes"].([]any), map[string]any{"name": "identity", "secret": map[string]any{"secretName": "shared-identity"}})
		container := spec["containers"].([]any)[0].(map[string]any)
		container["volumeMounts"] = append(container["volumeMounts"].([]any), map[string]any{"name": "identity", "mountPath": "/etc/kafscale/security/identity"})
	})
	sharedProxy.SetNamespace(clusterNS)
	assertAdmitted(t, "the ReplicaSet controller creating a proxy Pod in a shared namespace", replicaSets.Create(ctx, ownedBy(sharedProxy.DeepCopy(), "ReplicaSet", "shared-lfs-proxy-5c6d")))
	sharedProxy.SetName("shared-lfs-proxy-x")
	assertDeniedWith(t, "a tenant creating a proxy Pod in a shared namespace", dev.Create(ctx, ownedBy(sharedProxy.DeepCopy(), "ReplicaSet", "shared-lfs-proxy-5c6d")), brokerDenial)
	assertDeniedWith(t, "a tenant ephemeral container on a broker Pod", requestEphemeral(ctx, dev, client.ObjectKey{Namespace: clusterNS, Name: "demo-broker-0"}), brokerDenial)
	relabelled := p.get(podGVK, clusterNS, "demo-broker-0")
	relabelled.SetLabels(map[string]string{"app": "kafscale-broker", "cluster": "demo", "debug": "true"})
	assertDeniedWith(t, "a tenant updating a broker Pod", dev.Update(ctx, relabelled.DeepCopy()), brokerDenial)
	assertAdmitted(t, "a controller updating a broker Pod", statefulSets.Update(ctx, relabelled.DeepCopy()))

	assertDeniedWith(t, "a tenant creating the broker StatefulSet", dev.Create(ctx, brokerStatefulSet(clusterNS, "demo-broker")), brokerSTSDenial)
	assertAdmitted(t, "the operator creating the broker StatefulSet", operator.Create(ctx, brokerStatefulSet(clusterNS, "demo-broker")))
	sts := p.get(brokerStatefulSet(clusterNS, "demo-broker").GroupVersionKind(), clusterNS, "demo-broker")
	setContainerField(t, sts, []string{"spec", "template", "spec"}, func(container map[string]any) {
		container["envFrom"] = []any{map[string]any{"secretRef": map[string]any{"name": "identity"}}}
	})
	assertDeniedWith(t, "a tenant updating the broker StatefulSet", dev.Update(ctx, sts.DeepCopy()), brokerSTSDenial)
	assertAdmitted(t, "the operator updating the broker StatefulSet", operator.Update(ctx, sts.DeepCopy()))
	assertAdmitted(t, "a tenant StatefulSet with another name", dev.Create(ctx, brokerStatefulSet(clusterNS, "web")))

	jobs := p.asPlain(jobControllerUser)
	assertDeniedWith(t, "the Job controller creating a key Pod", jobs.Create(ctx, ownedBy(barePod(clusterNS, "job-key", map[string]string{"app": "job"}, keyVolume("identity")), "Job", "load")), brokerDenial)
	assertDeniedWith(t, "the Job controller updating a broker Pod", jobs.Update(ctx, p.get(podGVK, clusterNS, "demo-broker-0")), brokerDenial)
	assertDeniedWith(t, "the Job controller writing a NetworkPolicy that selects brokers", jobs.Create(ctx, brokerNetworkPolicy(clusterNS, "job-open", brokers)), brokerNPDenial)
	assertDeniedWith(t, "the Job controller updating the broker StatefulSet", jobs.Update(ctx, p.get(brokerStatefulSet(clusterNS, "demo-broker").GroupVersionKind(), clusterNS, "demo-broker")), brokerSTSDenial)

	for _, sub := range []string{"exec", "attach", "portforward"} {
		assertDeniedWith(t, "a tenant "+sub+" into a broker Pod", p.connectAs(tenantUser, clusterNS, "demo-broker-0", sub), brokerExecDenial)
		if err := p.connectAs("", clusterNS, "demo-broker-0", sub); err != nil && policyDenied(err) {
			t.Fatal("an admin "+sub+" must pass admission", err)
		}
		if err := p.connectAs(tenantUser, clusterNS, "other-secret", sub); err != nil && policyDenied(err) {
			t.Fatal("a tenant "+sub+" into another Pod must pass admission", err)
		}
	}

	p.bindClusterRole("kubeadm:cluster-admins", "cluster-admin", "Group", "kubeadm:cluster-admins")
	opsRole := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole", "rules": []any{
		map[string]any{"apiGroups": []any{"", "apps", "networking.k8s.io"}, "resources": []any{"pods", "pods/exec", "pods/attach", "pods/portforward", "statefulsets", "networkpolicies"}, "verbs": []any{"*"}},
	}}}
	opsRole.SetName("workload-operator")
	if err := p.c.Create(ctx, opsRole); err != nil {
		t.Fatal(err)
	}
	p.bindClusterRole("workload-operators", "workload-operator", "User", "ops-lead")
	kubeadmAdmin := p.memberConfig("kubernetes-admin", "kubeadm:cluster-admins", "system:authenticated")
	clusterAdmin := p.asConfig(kubeadmAdmin)
	assertAdmitted(t, "the kubeadm cluster admin writing a NetworkPolicy that selects brokers", clusterAdmin.Create(ctx, brokerNetworkPolicy(clusterNS, "kubeadm-open", brokers)))
	assertAdmitted(t, "the kubeadm cluster admin creating a key Pod", clusterAdmin.Create(ctx, barePod(clusterNS, "kubeadm-key", nil, keyVolume("identity"))))
	restarted := p.get(brokerStatefulSet(clusterNS, "demo-broker").GroupVersionKind(), clusterNS, "demo-broker")
	restart := func(sts *unstructured.Unstructured, at string) *unstructured.Unstructured {
		_ = unstructured.SetNestedStringMap(sts.Object, map[string]string{"kubectl.kubernetes.io/restartedAt": at}, "spec", "template", "metadata", "annotations")
		return sts
	}
	assertDeniedWith(t, "a tenant restarting the broker StatefulSet", dev.Update(ctx, restart(restarted.DeepCopy(), "2026-12-04T11:00:00Z")), brokerSTSDenial)
	assertDeniedWith(t, "a cluster wide workload operator restarting the broker StatefulSet", p.asConfig(p.memberConfig("ops-lead")).Update(ctx, restart(restarted.DeepCopy(), "2026-12-04T11:30:00Z")), brokerSTSDenial)
	assertAdmitted(t, "the kubeadm cluster admin restarting the broker StatefulSet", clusterAdmin.Update(ctx, restart(restarted.DeepCopy(), "2026-12-04T12:00:00Z")))
	opsLead := p.memberConfig("ops-lead", "system:authenticated")
	assertDeniedWith(t, "a cluster wide workload operator creating a key Pod", p.asConfig(opsLead).Create(ctx, barePod(clusterNS, "ops-key", nil, keyVolume("identity"))), brokerDenial)
	for _, sub := range []string{"exec", "attach", "portforward"} {
		if err := p.connectWith(kubeadmAdmin, clusterNS, "demo-broker-0", sub); err != nil && policyDenied(err) {
			t.Fatal("the kubeadm cluster admin "+sub+" must pass admission", err)
		}
		assertDeniedWith(t, "a cluster wide workload operator "+sub+" into a broker Pod", p.connectWith(opsLead, clusterNS, "demo-broker-0", sub), brokerExecDenial)
	}
}
