// Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
// Licensed under the Apache License, Version 2.0 (the "License").

package chart

import (
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/yaml"
)

func renderConsole(t *testing.T, show string, args ...string) []string {
	t.Helper()
	chart := filepath.Join("..", "..", "deploy", "helm", "kafscale")
	base := []string{"template", "guard", chart, "--namespace", "kafscale", "--show-only", show}
	output, err := exec.Command("helm", append(base, args...)...).CombinedOutput()
	if err != nil {
		if strings.Contains(string(output), "could not find template") {
			return nil
		}
		t.Fatal(err, string(output))
	}
	var docs []string
	for _, doc := range strings.Split(string(output), "\n---\n") {
		if strings.Contains(doc, "kind:") {
			docs = append(docs, doc)
		}
	}
	return docs
}

func TestConsoleGuardRBAC(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm is required")
	}
	if docs := renderConsole(t, "templates/console-rbac.yaml", "--set", "console.enabled=false"); len(docs) != 0 {
		t.Fatal("a disabled console has no service account or role", docs)
	}
	docs := renderConsole(t, "templates/console-rbac.yaml", "--set", "console.enabled=true")
	if len(docs) != 5 {
		t.Fatalf("want console identity, cluster read binding, and two unbound scoped roles, got %d", len(docs))
	}
	var account corev1.ServiceAccount
	var role rbacv1.ClusterRole
	var binding rbacv1.ClusterRoleBinding
	for _, doc := range docs {
		var kind struct {
			Kind     string
			Metadata struct{ Name string }
		}
		if err := yaml.Unmarshal([]byte(doc), &kind); err != nil {
			t.Fatal(err)
		}
		var target any
		switch {
		case kind.Kind == "ServiceAccount":
			target = &account
		case kind.Kind == "ClusterRole" && kind.Metadata.Name == "guard-kafscale-console":
			target = &role
		case kind.Kind == "ClusterRoleBinding":
			target = &binding
		default:
			continue
		}
		if err := yaml.Unmarshal([]byte(doc), target); err != nil {
			t.Fatal(err)
		}
	}
	wantRules := []rbacv1.PolicyRule{{APIGroups: []string{"kafscale.io"}, Resources: []string{"kafscaleclusters"}, Verbs: []string{"get", "list"}}, {APIGroups: []string{"rbac.authorization.k8s.io"}, Resources: []string{"clusterroles", "clusterrolebindings"}, Verbs: []string{"get", "list"}}}
	if !reflect.DeepEqual(role.Rules, wantRules) {
		t.Fatalf("the console reads clusters and RBAC metadata: %+v", role.Rules)
	}
	if binding.RoleRef.Name != role.Name || len(binding.Subjects) != 1 || binding.Subjects[0].Name != account.Name || binding.Subjects[0].Namespace != "kafscale" || binding.Subjects[0].Kind != "ServiceAccount" {
		t.Fatalf("%+v", binding)
	}

	withoutRBAC := renderConsole(t, "templates/console-rbac.yaml", "--set", "console.enabled=true", "--set", "rbac.create=false")
	if len(withoutRBAC) != 1 || !strings.Contains(withoutRBAC[0], "kind: ServiceAccount") {
		t.Fatal("rbac.create=false keeps only the service account", withoutRBAC)
	}

	for _, tc := range []struct {
		name string
		args []string
		want bool
	}{
		{"guard off", nil, false},
		{"guard on", []string{"--set", "operator.proxyTLSFloorGuard.enabled=true", "--set", "serviceAccount.create=true"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			deployment := renderConsole(t, "templates/console-deployment.yaml", append([]string{"--set", "console.enabled=true"}, tc.args...)...)
			var parsed appsv1.Deployment
			if err := yaml.Unmarshal([]byte(deployment[0]), &parsed); err != nil {
				t.Fatal(err)
			}
			if parsed.Spec.Template.Spec.ServiceAccountName != account.Name {
				t.Fatalf("the console runs as %q, want %q", parsed.Spec.Template.Spec.ServiceAccountName, account.Name)
			}
			got := false
			for _, env := range parsed.Spec.Template.Spec.Containers[0].Env {
				if env.Name == "KAFSCALE_PROXY_TLS_GUARD" {
					got = env.Value == "true"
				}
			}
			if got != tc.want {
				t.Fatalf("KAFSCALE_PROXY_TLS_GUARD set = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestConsoleHasNoClusterWidePodProxyAccess(t *testing.T) {
	docs := renderConsole(t, "templates/console-rbac.yaml", "--set", "console.enabled=true", "--set", "proxy.enabled=true", "--set", "proxy.namespace=proxy-ns")
	roles := map[string]rbacv1.ClusterRole{}
	for _, doc := range docs {
		var kind struct{ Kind string }
		if err := yaml.Unmarshal([]byte(doc), &kind); err != nil {
			t.Fatal(err)
		}
		if kind.Kind == "ClusterRole" {
			var role rbacv1.ClusterRole
			_ = yaml.Unmarshal([]byte(doc), &role)
			roles[role.Name] = role
			for _, rule := range role.Rules {
				for _, resource := range rule.Resources {
					if resource == "pods/proxy" {
						t.Fatal("pod proxy access must not be granted", role)
					}
				}
			}
		}
	}
	foundNamespaced := false
	for _, doc := range docs {
		var kind struct{ Kind string }
		_ = yaml.Unmarshal([]byte(doc), &kind)
		if kind.Kind == "ClusterRoleBinding" {
			var binding rbacv1.ClusterRoleBinding
			_ = yaml.Unmarshal([]byte(doc), &binding)
			for _, subject := range binding.Subjects {
				if subject.Name == "guard-kafscale-console" {
					for _, rule := range roles[binding.RoleRef.Name].Rules {
						for _, resource := range rule.Resources {
							if resource == "pods" {
								t.Fatal("cluster-wide Pod discovery", binding)
							}
						}
					}
				}
			}
		}
		if kind.Kind == "RoleBinding" {
			var binding rbacv1.RoleBinding
			_ = yaml.Unmarshal([]byte(doc), &binding)
			foundNamespaced = binding.Namespace == "proxy-ns"
		}
	}
	if !foundNamespaced {
		t.Fatal("no proxy namespace reader binding")
	}
}

func TestProxyWithCustomRBACDoesNotReferenceMissingAccount(t *testing.T) {
	for _, create := range []string{"false", "true"} {
		docs := renderConsole(t, "templates/proxy-deployment.yaml", "--set", "proxy.enabled=true", "--set", "console.enabled=true", "--set", "rbac.create="+create)
		var deployment appsv1.Deployment
		if len(docs) != 1 {
			t.Fatal(docs)
		}
		if err := yaml.Unmarshal([]byte(docs[0]), &deployment); err != nil {
			t.Fatal(err)
		}
		if (deployment.Spec.Template.Spec.ServiceAccountName == "guard-kafscale-proxy-guard") != (create == "true") {
			t.Fatal(create, deployment.Spec.Template.Spec.ServiceAccountName)
		}
	}
}

func TestStandaloneGuardCollectionRequiresIsolatedNamespace(t *testing.T) {
	for _, tc := range []struct {
		name, namespace, profile string
		guard, shared            bool
	}{
		{"dedicated guarded namespace", "px", "hybrid-cnsa", true, false},
		{"shared cluster namespace", "kafscale", "pq-strict", true, false},
		{"accepted tenant namespace", "px", "pq-strict", true, true},
		{"guard disabled", "px", "pq-strict", false, false},
		{"no floor", "px", "", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{"--set", "proxy.enabled=true", "--set", "console.enabled=true", "--set", "serviceAccount.create=true", "--set", "proxy.namespace=" + tc.namespace, "--set", "proxy.security.tlsSecretRef=tls", "--set", "proxy.security.identitySecretRef=identity", "--set", "proxy.tls.pq.profile=" + tc.profile, "--set", "operator.proxyTLSFloorGuard.enabled=" + strconv.FormatBool(tc.guard), "--set", "proxy.guard.allowSharedNamespace=" + strconv.FormatBool(tc.shared), "--kube-version", "1.35.0"}
			docs := renderConsole(t, "templates/console-deployment.yaml", args...)
			var deployment appsv1.Deployment
			if len(docs) != 1 {
				t.Fatal(docs)
			}
			if err := yaml.Unmarshal([]byte(docs[0]), &deployment); err != nil {
				t.Fatal(err)
			}
			found := false
			for _, env := range deployment.Spec.Template.Spec.Containers[0].Env {
				if env.Name == "KAFSCALE_GUARD_PROXY_ALLOW_SHARED_NAMESPACE" {
					found = true
					if env.Value != strconv.FormatBool(tc.shared) {
						t.Fatal(env.Value, tc.shared)
					}
				}
			}
			if !found {
				t.Fatal("shared namespace configuration missing")
			}
		})
	}
}
