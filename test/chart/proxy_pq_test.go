// Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
// Licensed under the Apache License, Version 2.0 (the "License").

package chart

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/yaml"
)

func TestProxyPQValuesAreRead(t *testing.T) {
	chart := filepath.Join("..", "..", "deploy", "helm", "kafscale")
	raw, err := os.ReadFile(filepath.Join(chart, "values.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var values struct {
		Proxy struct {
			TLS struct {
				PQ map[string]any `json:"pq"`
			} `json:"tls"`
		} `json:"proxy"`
	}
	if err := yaml.Unmarshal(raw, &values); err != nil {
		t.Fatal(err)
	}
	keys := make([]string, 0, len(values.Proxy.TLS.PQ))
	for key := range values.Proxy.TLS.PQ {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	if !slices.Equal(keys, []string{"allowDowngrade", "profile", "requirePQ"}) {
		t.Fatal("unexpected proxy.tls.pq keys", keys)
	}
	template, err := os.ReadFile(filepath.Join(chart, "templates", "proxy-deployment.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range keys {
		if !strings.Contains(string(template), `dig "tls" "pq" "`+key+`"`) {
			t.Errorf("proxy.tls.pq.%s is documented in values.yaml but no template reads it", key)
		}
	}
	for _, profile := range []string{authn.TLSProfileHybridCNSA, authn.TLSProfileStrict} {
		if !strings.Contains(string(template), `"`+profile+`"`) || !strings.Contains(string(raw), profile) {
			t.Errorf("profile %s is missing from the chart", profile)
		}
	}
	if !strings.Contains(strings.Join(strings.Fields(strings.ReplaceAll(string(raw), "#", " ")), " "), "AES-256 is not enforced because Go fixes the TLS 1.3 cipher suites") {
		t.Error("values.yaml does not say that AES-256 is not enforced")
	}
}

func TestProxyPQChart(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm is required")
	}
	chart := filepath.Join("..", "..", "deploy", "helm", "kafscale")
	render := func(extra ...string) (map[string]string, error) {
		args := []string{"template", "pq", chart, "--show-only", "templates/proxy-deployment.yaml", "--set", "proxy.enabled=true"}
		out, err := exec.Command("helm", append(args, extra...)...).CombinedOutput()
		if err != nil {
			return nil, &renderError{string(out)}
		}
		var deployment appsv1.Deployment
		if err := yaml.Unmarshal(out, &deployment); err != nil {
			return nil, err
		}
		env := map[string]string{}
		for _, v := range deployment.Spec.Template.Spec.Containers[0].Env {
			env[v.Name] = v.Value
		}
		return env, nil
	}
	secure := []string{"--set", "proxy.security.tlsSecretRef=tls", "--set", "proxy.security.identitySecretRef=identity"}
	env, err := render(secure...)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := env[authn.TLSProfileEnv]; ok {
		t.Fatal("default chart sets a TLS profile", env)
	}
	if _, ok := env[authn.TLSRequirePQEnv]; ok {
		t.Fatal("default chart sets require PQ", env)
	}
	for _, tc := range []struct {
		profile, require string
	}{
		{authn.TLSProfileHybridCNSA, "false"},
		{authn.TLSProfileStrict, "false"},
		{"", "true"},
		{authn.TLSProfileStrict, "true"},
	} {
		env, err := render(append(secure, "--set-string", "proxy.tls.pq.profile="+tc.profile, "--set", "proxy.tls.pq.requirePQ="+tc.require)...)
		if err != nil {
			t.Fatal(err)
		}
		if env[authn.TLSProfileEnv] != tc.profile || env[authn.TLSRequirePQEnv] != tc.require {
			t.Fatal("chart did not render the PQ policy", tc, env)
		}
		if _, err := authn.ParsePQPolicy(env[authn.TLSProfileEnv], env[authn.TLSRequirePQEnv]); err != nil {
			t.Fatal("chart rendered a policy the proxy rejects", err)
		}
	}
	if _, err := render(append(secure, "--set", "proxy.tls.pq.profile=cnsa2")...); err == nil || !strings.Contains(err.Error(), "proxy.tls.pq.profile must be") {
		t.Fatal("invalid profile accepted", err)
	}
	if _, err := render("--set", "proxy.tls.pq.requirePQ=true"); err == nil || !strings.Contains(err.Error(), "requires proxy.security.tlsSecretRef") {
		t.Fatal("PQ policy accepted without a TLS listener", err)
	}
}

type renderError struct{ output string }

func (e *renderError) Error() string { return e.output }

func TestProxyPQCRDMatchesProxyProfiles(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "deploy", "helm", "kafscale", "crds", "kafscaleclusters.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var crd struct {
		Spec struct {
			Versions []crdVersion `json:"versions"`
		} `json:"spec"`
	}
	if err := yaml.Unmarshal(data, &crd); err != nil {
		t.Fatal(err)
	}
	want := []string{"", authn.TLSProfileHybridCNSA, authn.TLSProfileStrict}
	for _, version := range crd.Spec.Versions {
		spec := dig(t, version.Schema, "openAPIV3Schema", "properties", "spec")
		pq := dig(t, spec, "properties", "proxy", "properties", "tls", "properties", "pq", "properties")
		var enum []string
		for _, value := range dig(t, pq, "profile")["enum"].([]any) {
			enum = append(enum, value.(string))
		}
		if !slices.Equal(enum, want) {
			t.Errorf("%s profile enum %v, want %v", version.Name, enum, want)
		}
		for _, key := range []string{"requirePQ", "allowDowngrade"} {
			if dig(t, pq, key)["type"] != "boolean" {
				t.Errorf("%s %s is not a boolean", version.Name, key)
			}
		}
		rules, _ := spec["x-kubernetes-validations"].([]any)
		found := false
		for _, rule := range rules {
			text, _ := rule.(map[string]any)["rule"].(string)
			if strings.Contains(text, "oldSelf") && strings.Contains(text, "allowDowngrade") && strings.Contains(text, "'"+authn.TLSProfileStrict+"'") && strings.Contains(text, "'"+authn.TLSProfileHybridCNSA+"'") {
				found = true
			}
		}
		if !found {
			t.Errorf("%s has no downgrade rule for the proxy TLS profiles", version.Name)
		}
	}
}

func dig(t *testing.T, value map[string]any, path ...string) map[string]any {
	t.Helper()
	for _, key := range path {
		next, ok := value[key].(map[string]any)
		if !ok {
			t.Fatalf("missing %s in CRD schema", key)
		}
		value = next
	}
	return value
}
