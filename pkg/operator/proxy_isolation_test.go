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

package operator

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func isoClient(t *testing.T, funcs *interceptor.Funcs, objs ...client.Object) client.Client {
	t.Helper()
	builder := fake.NewClientBuilder().WithScheme(guardScheme(t)).WithObjects(objs...)
	if funcs != nil {
		builder = builder.WithInterceptorFuncs(*funcs)
	}
	return builder.Build()
}

func TestTrustedSubjectTable(t *testing.T) {
	scope := IsolationScope{
		OperatorUser:    "system:serviceaccount:kafscale-system:kafscale-operator",
		TrustedSubjects: []string{"system:serviceaccount:ci:deployer", "bob", "ops-group"},
	}
	user := func(name string) rbacv1.Subject { return rbacv1.Subject{Kind: rbacv1.UserKind, Name: name} }
	group := func(name string) rbacv1.Subject { return rbacv1.Subject{Kind: rbacv1.GroupKind, Name: name} }
	sa := func(ns, name string) rbacv1.Subject {
		return rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: ns, Name: name}
	}
	cases := []struct {
		name    string
		subject rbacv1.Subject
		want    bool
	}{
		{"controller manager", user("system:kube-controller-manager"), true},
		{"scheduler", user("system:kube-scheduler"), true},
		{"kube-proxy", user("system:kube-proxy"), true},
		{"API server kubelet client", user("kube-apiserver-kubelet-client"), true},
		{"API server kubelet client as a group", group("kube-apiserver-kubelet-client"), false},
		{"anonymous user", user("system:anonymous"), false},
		{"authenticated as a user", user("system:authenticated"), false},
		{"masters as a user", user("system:masters"), false},
		{"authenticated group", group("system:authenticated"), false},
		{"unauthenticated group", group("system:unauthenticated"), false},
		{"all service accounts", group("system:serviceaccounts"), false},
		{"service accounts of a namespace", group("system:serviceaccounts:team"), false},
		{"kube-proxy as a group", group("system:kube-proxy"), false},
		{"masters group", group("system:masters"), true},
		{"extra group", group("ops-group"), true},
		{"extra user", user("bob"), true},
		{"other user", user("mallory"), false},
		{"kube-system account", sa("kube-system", "anything"), true},
		{"operator account", sa("kafscale-system", "kafscale-operator"), true},
		{"operator name elsewhere", sa("other", "kafscale-operator"), false},
		{"extra account", sa("ci", "deployer"), true},
		{"other account", sa("ci", "other"), false},
		{"unknown kind", rbacv1.Subject{Kind: "Weird", Name: "system:masters"}, false},
	}
	for _, tc := range cases {
		if got := trustedSubject(tc.subject, scope); got != tc.want {
			t.Fatal(tc.name, "trusted =", got)
		}
	}
	if trustedSubject(sa("any", "kafscale-operator"), IsolationScope{}) {
		t.Fatal("without a known operator account nothing matches the operator rule")
	}
}

func TestRiskyRuleTable(t *testing.T) {
	rule := func(verbs string, resources ...string) rbacv1.PolicyRule {
		return rbacv1.PolicyRule{Verbs: strings.Split(verbs, ","), Resources: resources}
	}
	risky := []rbacv1.PolicyRule{
		rule("create", "pods"), rule("patch", "pods"), rule("update", "endpointslices"), rule("*", "services"),
		rule("create", "*"), rule("create", "deployments"), rule("update", "replicasets"), rule("create", "statefulsets"),
		rule("patch", "daemonsets"), rule("create", "jobs"), rule("update", "cronjobs"), rule("create", "pods/exec"),
		rule("create", "pods/attach"), rule("get", "pods/exec"), rule("get", "pods/attach"), rule("update", "pods/ephemeralcontainers"),
		rule("create", "serviceaccounts/token"), rule("create", "secrets"), rule("patch", "secrets"), rule("get", "secrets"),
		rule("list", "secrets"), rule("watch", "secrets"), rule("update", "services/status"), rule("create", "endpoints"),
		rule("create", "pods/*"), rule("create", "*/exec"), rule("*", "pods/exec"),
		rule("impersonate", "users"), rule("bind", "clusterroles"), rule("escalate", "roles"), rule("bind", "*"),
		rule("impersonate", "groups"), rule("impersonate", "serviceaccounts"), rule("impersonate", "uids"),
		rule("impersonate", "userextras/scopes"), rule("impersonate", "userextras/*"), rule("impersonate", "*"),
		rule("*", "*"), rule("*", "users"), rule("*", "roles"), rule("*", "clusterroles"),
		rule("patch", "*/status"), rule("*", "configmaps"),
		rule("*", "nodes/proxy"), rule("get", "nodes/proxy"), rule("create", "nodes/proxy"), rule("*", "nodes/*"),
		rule("get", "nodes/*"), rule("create", "*/proxy"), rule("get", "*"),
		rule("*", "nodes/log", "nodes/metrics", "nodes/proxy", "nodes/stats", "nodes/configz", "nodes/healthz", "nodes/pods"),
	}
	for _, resource := range []string{"validatingadmissionpolicies", "validatingadmissionpolicybindings", "mutatingadmissionpolicies", "mutatingadmissionpolicybindings", "validatingwebhookconfigurations", "mutatingwebhookconfigurations", "clusterproxytlsfloors"} {
		for _, verb := range []string{"*", "create", "update", "patch", "delete", "deletecollection"} {
			risky = append(risky, rule(verb, resource))
		}
	}
	for _, verb := range []string{"*", "update", "patch"} {
		risky = append(risky, rule(verb, "certificatesigningrequests/approval"))
	}
	risky = append(risky, rule("*", "signers"), rule("approve", "signers"), rule("*", "certificatesigningrequests"))
	for _, r := range risky {
		if !riskyRule(r) {
			t.Fatal("must be risky", r)
		}
	}
	safe := []rbacv1.PolicyRule{
		rule("get,list,watch", "pods"), rule("create", "configmaps"), rule("get", "pods/log"), rule("delete", "pods"),
		rule("update", "deployments/scale"), rule("get", "services"), rule("create", "events"), rule("create", "pods/portforward"),
		rule("get", "configmaps,secretsx"),
		rule("get", "nodes/log", "nodes/metrics", "nodes/stats", "nodes/configz", "nodes/healthz", "nodes/pods"),
		rule("list,watch", "nodes/proxy"), rule("get,list,watch", "validatingadmissionpolicies", "mutatingwebhookconfigurations", "clusterproxytlsfloors"),
		rule("create,get,list", "certificatesigningrequests"), rule("get", "certificatesigningrequests/approval"), rule("sign", "signers"),
		rule("impersonate", "configmaps"), rule("bind", "nodes"), rule("escalate", "pods/log"),
	}
	for _, r := range safe {
		if riskyRule(r) {
			t.Fatal("must not be risky", r)
		}
	}
}

func TestIsolationEnv(t *testing.T) {
	t.Setenv(proxyOperatorNamespaceEnvKey, "ns")
	t.Setenv(proxyOperatorServiceAccount, "")
	if operatorUserFromEnv() != "" {
		t.Fatal("no service account, no operator user")
	}
	t.Setenv(proxyOperatorServiceAccount, "op")
	if operatorUserFromEnv() != "system:serviceaccount:ns:op" {
		t.Fatal(operatorUserFromEnv())
	}
	t.Setenv(proxyTrustedSubjectsEnv, " a, ,b ")
	if got := trustedSubjectsFromEnv(); strings.Join(got, "|") != "a|b" {
		t.Fatal(got)
	}
}

func proxyDeployUID(uid string) *appsv1.Deployment {
	return &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "proxy", Namespace: "px", UID: types.UID(uid)}}
}

func ownerRef(kind, name, uid string) []metav1.OwnerReference {
	controller := true
	return []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: kind, Name: name, UID: types.UID(uid), Controller: &controller}}
}

func proxyScope() IsolationScope {
	return IsolationScope{Namespace: "px", Deployment: "proxy", PodLabels: map[string]string{"app": "p"}, Services: []string{"proxy-svc"}}
}

func TestNamespaceRisksOfRoleBindings(t *testing.T) {
	ctx := context.Background()
	scope := IsolationScope{Namespace: "px"}
	mallory := rbacv1.Subject{Kind: rbacv1.UserKind, Name: "mallory"}
	if risks, err := NamespaceRisks(ctx, isoClient(t, nil), scope); err != nil || len(risks) != 0 {
		t.Fatal("a quiet namespace is isolated", risks, err)
	}
	roleBinding := func(name, kind, role string, subjects ...rbacv1.Subject) *rbacv1.RoleBinding {
		return &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "px"}, RoleRef: rbacv1.RoleRef{Kind: kind, Name: role}, Subjects: subjects}
	}
	objs := []client.Object{
		&rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "pods-writer", Namespace: "px"}, Rules: []rbacv1.PolicyRule{{Resources: []string{"pods"}, Verbs: []string{"create"}}}},
		&rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "reader", Namespace: "px"}, Rules: []rbacv1.PolicyRule{{Resources: []string{"configmaps"}, Verbs: []string{"get"}}}},
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "secret-reader"}, Rules: []rbacv1.PolicyRule{{Resources: []string{"secrets"}, Verbs: []string{"get"}}}},
		roleBinding("risky-user", "Role", "pods-writer", mallory),
		roleBinding("safe-user", "Role", "reader", mallory),
		roleBinding("trusted", "Role", "pods-writer", rbacv1.Subject{Kind: rbacv1.GroupKind, Name: "system:masters"}),
		roleBinding("everyone-edits", "Role", "pods-writer", rbacv1.Subject{Kind: rbacv1.GroupKind, Name: "system:authenticated"}),
		roleBinding("tenant-admin", "ClusterRole", "cluster-admin", mallory),
		roleBinding("dangling-role", "Role", "missing", mallory),
		roleBinding("dangling-clusterrole", "ClusterRole", "missing", mallory),
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "secrets-everywhere"}, RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: "secret-reader"}, Subjects: []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: "ci", Namespace: "ci"}}},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "platform-admin"}, RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: "cluster-admin"}, Subjects: []rbacv1.Subject{mallory}},
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "system:kubelet-api-admin"}, Rules: []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"nodes/log", "nodes/metrics", "nodes/proxy", "nodes/stats", "nodes/configz", "nodes/healthz", "nodes/pods"}, Verbs: []string{"*"}}}},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "kubeadm:apiserver-kubelet-client"}, RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: "system:kubelet-api-admin"}, Subjects: []rbacv1.Subject{{Kind: rbacv1.UserKind, Name: "kube-apiserver-kubelet-client"}}},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "node-metrics"}, RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: "system:kubelet-api-admin"}, Subjects: []rbacv1.Subject{mallory}},
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "impersonator"}, Rules: []rbacv1.PolicyRule{{Resources: []string{"users", "groups"}, Verbs: []string{"impersonate"}}}},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "impersonate-everyone"}, RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: "impersonator"}, Subjects: []rbacv1.Subject{mallory}},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "kubelet-client-impersonates"}, RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: "impersonator"}, Subjects: []rbacv1.Subject{{Kind: rbacv1.GroupKind, Name: "kube-apiserver-kubelet-client"}}},
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "superuser"}, Rules: []rbacv1.PolicyRule{{APIGroups: []string{"*"}, Resources: []string{"*"}, Verbs: []string{"*"}}, {NonResourceURLs: []string{"*"}, Verbs: []string{"*"}}}},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "superusers"}, RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: "superuser"}, Subjects: []rbacv1.Subject{mallory}},
		roleBinding("superuser-here", "ClusterRole", "superuser", mallory),
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "named-everything"}, Rules: []rbacv1.PolicyRule{{APIGroups: []string{"*"}, Resources: []string{"*"}, Verbs: []string{"*"}, ResourceNames: []string{"one"}}}},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "named-everywhere"}, RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: "named-everything"}, Subjects: []rbacv1.Subject{mallory}},
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "core-everything"}, Rules: []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"*"}, Verbs: []string{"*"}}}},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "core-everywhere"}, RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: "core-everything"}, Subjects: []rbacv1.Subject{mallory}},
	}
	risks, err := NamespaceRisks(ctx, isoClient(t, nil, objs...), scope)
	if err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(risks, "\n")
	for _, want := range []string{"RoleBinding risky-user", "RoleBinding everyone-edits grants pods-writer to Group system:authenticated", "RoleBinding tenant-admin grants cluster-admin", "ClusterRoleBinding secrets-everywhere", "ClusterRoleBinding impersonate-everyone grants impersonator to User mallory", "ClusterRoleBinding kubelet-client-impersonates grants impersonator to Group kube-apiserver-kubelet-client", "ClusterRoleBinding node-metrics grants system:kubelet-api-admin to User mallory", "RoleBinding superuser-here grants superuser", "ClusterRoleBinding named-everywhere", "ClusterRoleBinding core-everywhere"} {
		if !strings.Contains(joined, want) {
			t.Fatal("missing", want, joined)
		}
	}
	for _, unwanted := range []string{"safe-user", "RoleBinding trusted", "dangling", "platform-admin", "kubeadm:apiserver-kubelet-client", "ClusterRoleBinding superusers"} {
		if strings.Contains(joined, unwanted) {
			t.Fatal("must not name", unwanted, joined)
		}
	}
	scope.BrokerNamespaces = []string{"px"}
	risks, _ = NamespaceRisks(ctx, isoClient(t, nil), scope)
	if len(risks) != 1 || !strings.Contains(risks[0], "broker namespace") {
		t.Fatal(risks)
	}
}

func TestNamespaceRisksOfPodsServicesAndSlices(t *testing.T) {
	ctx := context.Background()
	scope := proxyScope()
	labels := map[string]string{"app": "p"}
	replicaSet := func(uid string, owner []metav1.OwnerReference) *appsv1.ReplicaSet {
		return &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "rs", Namespace: "px", UID: types.UID(uid), OwnerReferences: owner}}
	}
	pod := func(name string, labels map[string]string, owner []metav1.OwnerReference) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "px", Labels: labels, OwnerReferences: owner}}
	}
	managed := pod("managed", labels, ownerRef("ReplicaSet", "rs", "rs-1"))
	healthy := []client.Object{proxyDeployUID("dep-1"), replicaSet("rs-1", ownerRef("Deployment", "proxy", "dep-1")), managed}
	if risks, err := NamespaceRisks(ctx, isoClient(t, nil, healthy...), scope); err != nil || len(risks) != 0 {
		t.Fatal("a Pod managed by the proxy Deployment is fine", risks, err)
	}
	cases := map[string][]client.Object{
		"no owner":               {proxyDeployUID("dep-1"), pod("stray", labels, nil)},
		"owner is not a set":     {proxyDeployUID("dep-1"), pod("stray", labels, ownerRef("StatefulSet", "rs", "x"))},
		"set does not exist":     {proxyDeployUID("dep-1"), pod("stray", labels, ownerRef("ReplicaSet", "rs", "rs-1"))},
		"set uid differs":        {proxyDeployUID("dep-1"), replicaSet("rs-2", ownerRef("Deployment", "proxy", "dep-1")), pod("stray", labels, ownerRef("ReplicaSet", "rs", "rs-1"))},
		"set has no owner":       {proxyDeployUID("dep-1"), replicaSet("rs-1", nil), pod("stray", labels, ownerRef("ReplicaSet", "rs", "rs-1"))},
		"set of another deploy":  {proxyDeployUID("dep-1"), replicaSet("rs-1", ownerRef("Deployment", "other", "dep-1")), pod("stray", labels, ownerRef("ReplicaSet", "rs", "rs-1"))},
		"deployment uid differs": {proxyDeployUID("dep-1"), replicaSet("rs-1", ownerRef("Deployment", "proxy", "dep-9")), pod("stray", labels, ownerRef("ReplicaSet", "rs", "rs-1"))},
		"deployment missing":     {replicaSet("rs-1", ownerRef("Deployment", "proxy", "dep-1")), pod("stray", labels, ownerRef("ReplicaSet", "rs", "rs-1"))},
	}
	for name, objs := range cases {
		risks, err := NamespaceRisks(ctx, isoClient(t, nil, objs...), scope)
		if err != nil || len(risks) != 1 || !strings.Contains(risks[0], "Pod stray") {
			t.Fatal(name, risks, err)
		}
	}
	other := pod("other", map[string]string{"app": "q"}, nil)
	if risks, _ := NamespaceRisks(ctx, isoClient(t, nil, proxyDeployUID("dep-1"), other), scope); len(risks) != 0 {
		t.Fatal("a Pod without the proxy labels is not a proxy Pod", risks)
	}

	service := func(name string, selector map[string]string) *corev1.Service {
		return &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "px"}, Spec: corev1.ServiceSpec{Selector: selector}}
	}
	risks, _ := NamespaceRisks(ctx, isoClient(t, nil, service("hijack", map[string]string{"app": "p"}), service("proxy-svc", map[string]string{"app": "p"}), service("empty", nil), service("elsewhere", map[string]string{"app": "q"})), scope)
	if len(risks) != 1 || !strings.Contains(risks[0], "Service hijack selects the proxy pods") {
		t.Fatal("only a foreign Service that selects the proxy pods is a risk", risks)
	}

	slice := func(name, svc, manager string) *discoveryv1.EndpointSlice {
		return &discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "px", Labels: map[string]string{endpointSliceServiceLabel: svc, endpointSliceManagedBy: manager}}}
	}
	risks, _ = NamespaceRisks(ctx, isoClient(t, nil, slice("manual", "proxy-svc", "me"), slice("managed", "proxy-svc", "endpointslice-controller.k8s.io"), slice("mirrored", "proxy-svc", "endpointslicemirroring-controller.k8s.io"), slice("unrelated", "other", "me")), scope)
	if len(risks) != 1 || !strings.Contains(risks[0], "EndpointSlice manual") {
		t.Fatal("only an unmanaged slice of a proxy Service is a risk", risks)
	}
	foreign, err := ForeignEndpointSlices(ctx, isoClient(t, nil, slice("manual", "proxy-svc", "me")), "px", []string{"proxy-svc"})
	if err != nil || len(foreign) != 1 {
		t.Fatal(foreign, err)
	}

	bare := IsolationScope{Namespace: "px"}
	if risks, _ := NamespaceRisks(ctx, isoClient(t, nil, pod("stray", labels, nil), service("hijack", labels)), bare); len(risks) != 0 {
		t.Fatal("without a proxy Deployment only the bindings are checked", risks)
	}
}

func TestNamespaceRisksSurfaceReadErrors(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("boom")
	mallory := rbacv1.Subject{Kind: rbacv1.UserKind, Name: "mallory"}
	objs := []client.Object{
		&rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "w", Namespace: "px"}, Rules: []rbacv1.PolicyRule{{Resources: []string{"pods"}, Verbs: []string{"create"}}}},
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "cw"}, Rules: []rbacv1.PolicyRule{{Resources: []string{"pods"}, Verbs: []string{"create"}}}},
		&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: "px"}, RoleRef: rbacv1.RoleRef{Kind: "Role", Name: "w"}, Subjects: []rbacv1.Subject{mallory}},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "b"}, RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: "cw"}, Subjects: []rbacv1.Subject{mallory}},
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "px", Labels: map[string]string{"app": "p"}, OwnerReferences: ownerRef("ReplicaSet", "rs", "1")}},
		proxyDeployUID("d"),
	}
	lists := []client.ObjectList{&rbacv1.RoleBindingList{}, &rbacv1.ClusterRoleBindingList{}, &corev1.PodList{}, &corev1.ServiceList{}, &discoveryv1.EndpointSliceList{}}
	for _, failing := range lists {
		funcs := &interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if strings.TrimSuffix(strings.TrimPrefix(typeName(list), "*"), "List") == strings.TrimSuffix(strings.TrimPrefix(typeName(failing), "*"), "List") {
				return boom
			}
			return c.List(ctx, list, opts...)
		}}
		if _, err := NamespaceRisks(ctx, isoClient(t, funcs, objs...), proxyScope()); !errors.Is(err, boom) {
			t.Fatal("a failed list must surface", typeName(failing), err)
		}
	}
	for _, failing := range []client.Object{&rbacv1.Role{}, &rbacv1.ClusterRole{}, &appsv1.Deployment{}, &appsv1.ReplicaSet{}} {
		funcs := &interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if typeName(obj) == typeName(failing) {
				return boom
			}
			return c.Get(ctx, key, obj, opts...)
		}}
		if _, err := NamespaceRisks(ctx, isoClient(t, funcs, objs...), proxyScope()); !errors.Is(err, boom) {
			t.Fatal("a failed get must surface", typeName(failing), err)
		}
	}
}

func typeName(v any) string {
	return strings.TrimPrefix(strings.TrimPrefix(strings.Replace(strings.Replace(fmtType(v), "v1.", "", 1), "*", "", 1), "[]"), "*")
}

func fmtType(v any) string { return fmt.Sprintf("%T", v) }

func TestIsolationReaderReusesOnlyUnchangedBindings(t *testing.T) {
	ctx := context.Background()
	role := &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "writer"}, Rules: []rbacv1.PolicyRule{{Resources: []string{"pods"}, Verbs: []string{"create"}}}}
	binding := &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "grant", UID: "first"}, RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: role.Name}, Subjects: []rbacv1.Subject{{Kind: "User", Name: "ops"}}}
	gets, inventories, fullLists := 0, 0, 0
	fail, noVersion := "", false
	boom := errors.New("RBAC read denied")
	c := isoClient(t, &interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*rbacv1.ClusterRoleBinding); ok {
				gets++
				if fail == "get" {
					return boom
				}
			}
			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*rbacv1.ClusterRoleBindingList); ok {
				fullLists++
				if fail == "list" {
					return boom
				}
			}
			if metadata, ok := list.(*metav1.PartialObjectMetadataList); ok {
				inventories++
				if fail == "list" {
					return boom
				}
				if err := c.List(ctx, metadata, opts...); err != nil {
					return err
				}
				if noVersion {
					for i := range metadata.Items {
						metadata.Items[i].ResourceVersion = ""
					}
				}
				return nil
			}
			return c.List(ctx, list, opts...)
		},
	}, role, binding)
	r := &ClusterReconciler{Client: c}
	read := r.isolationReader()
	scope := IsolationScope{Namespace: "px", TrustedSubjects: []string{"ops"}}
	check := func(want int) {
		t.Helper()
		risks, err := NamespaceRisks(ctx, read, scope)
		if err != nil || len(risks) != want {
			t.Fatal("wrong live isolation result", risks, err)
		}
	}
	fail = "list"
	if _, err := NamespaceRisks(ctx, read, scope); !errors.Is(err, boom) {
		t.Fatal("an initial binding read failure was ignored", err)
	}
	fail = ""
	check(0)
	var detached rbacv1.ClusterRoleBindingList
	if err := read.List(ctx, &detached); err != nil {
		t.Fatal(err)
	}
	detached.Items[0].Subjects[0].Name = "mallory"
	check(0)
	if gets != 0 || inventories != 2 || fullLists != 2 {
		t.Fatal("unchanged bindings were downloaded again", gets, inventories, fullLists)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(binding), binding); err != nil {
		t.Fatal(err)
	}
	binding.Subjects[0].Name = "mallory"
	if err := c.Update(ctx, binding); err != nil {
		t.Fatal(err)
	}
	fail = "get"
	if _, err := NamespaceRisks(ctx, read, scope); !errors.Is(err, boom) {
		t.Fatal("a failed changed-binding read reused old permissions", err)
	}
	fail = ""
	check(1)
	before := gets
	role.Rules = nil
	if err := c.Update(ctx, role); err != nil {
		t.Fatal(err)
	}
	check(0)
	if gets != before {
		t.Fatal("a role update redownloaded an unchanged binding")
	}
	fail = "list"
	if _, err := NamespaceRisks(ctx, read, scope); !errors.Is(err, boom) {
		t.Fatal("a failed inventory reused cached permissions", err)
	}
	fail, noVersion = "", true
	check(0)
	if gets != before+1 {
		t.Fatal("unversioned metadata reused a binding", gets)
	}
	if err := c.Delete(ctx, binding); err != nil {
		t.Fatal(err)
	}
	check(0)
	if len(r.isolationBindings.objects) != 0 {
		t.Fatal("deleted binding was retained")
	}
}
