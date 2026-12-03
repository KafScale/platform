// Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
// Licensed under the Apache License, Version 2.0 (the "License").

package chart

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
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
	var templates strings.Builder
	for _, name := range []string{"proxy-deployment.yaml", "proxy-tls-admission.yaml"} {
		data, err := os.ReadFile(filepath.Join(chart, "templates", name))
		if err != nil {
			t.Fatal(err)
		}
		templates.Write(data)
	}
	rendered := templates.String()
	for _, key := range keys {
		if !strings.Contains(rendered, `dig "tls" "pq" "`+key+`"`) {
			t.Errorf("proxy.tls.pq.%s is documented in values.yaml but no template reads it", key)
		}
	}
	for _, profile := range []string{authn.TLSProfileHybridCNSA, authn.TLSProfileStrict} {
		if !strings.Contains(rendered, `"`+profile+`"`) {
			t.Errorf("profile %s is missing from the chart templates", profile)
		}
	}
	docs, err := os.ReadFile(filepath.Join("..", "..", "docs", "kafka-authentication.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(docs), "AES-256 is not enforced") || !strings.Contains(string(docs), "also counts this reason") {
		t.Error("docs missing AES-256 or hybrid-cnsa weak_suite wording")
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
		secretRule := false
		for _, rule := range rules {
			text, _ := rule.(map[string]any)["rule"].(string)
			if strings.Contains(text, "tlsSecretRef") && strings.Contains(text, "requirePQ") {
				secretRule = true
			}
		}
		if !secretRule {
			t.Errorf("%s has no tlsSecretRef rule for a pq policy", version.Name)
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

func helmTemplate(t *testing.T, extra ...string) (string, error) {
	t.Helper()
	chart := filepath.Join("..", "..", "deploy", "helm", "kafscale")
	args := append([]string{"template", "pq", chart, "--set", "proxy.enabled=true", "--set", "proxy.security.tlsSecretRef=tls", "--set", "proxy.security.identitySecretRef=identity"}, extra...)
	out, err := exec.Command("helm", args...).CombinedOutput()
	return string(out), err
}

func TestProxyPQVAPRenders(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm is required")
	}
	out, err := helmTemplate(t, "--set", "proxy.tls.pq.profile="+authn.TLSProfileStrict, "--api-versions", "admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy")
	if err != nil {
		t.Fatal(err, out)
	}
	if !strings.Contains(out, "kind: ValidatingAdmissionPolicy") || !strings.Contains(out, "kind: ValidatingAdmissionPolicyBinding") {
		t.Fatal("VAP not rendered", out)
	}
	if !strings.Contains(out, "helm.sh/resource-policy: keep") {
		t.Fatal("floor ConfigMap missing keep policy")
	}
	if strings.Contains(out, "kafscale.io/pq-allow-downgrade:") {
		t.Fatal("allow-downgrade annotation rendered by default")
	}
	var floor struct {
		Metadata struct {
			Annotations map[string]string `json:"annotations"`
		} `json:"metadata"`
		Spec struct {
			Profile   string `json:"profile"`
			RequirePQ bool   `json:"requirePQ"`
		} `json:"spec"`
	}
	seenFloor := false
	var deploymentVAP, floorVAP string
	for _, doc := range strings.Split(out, "\n---\n") {
		switch {
		case strings.Contains(doc, "kind: ValidatingAdmissionPolicy\n") && strings.Contains(doc, "-dep"):
			deploymentVAP = doc
		case strings.Contains(doc, "kind: ValidatingAdmissionPolicy\n") && strings.Contains(doc, "-floor"):
			floorVAP = doc
		case strings.Contains(doc, "kind: ProxyTLSFloor"):
			if err := yaml.Unmarshal([]byte(doc), &floor); err != nil {
				t.Fatal(err)
			}
			seenFloor = true
		}
	}
	if !seenFloor || floor.Spec.Profile != authn.TLSProfileStrict || floor.Spec.RequirePQ || floor.Metadata.Annotations["helm.sh/resource-policy"] != "keep" {
		t.Fatal("ProxyTLSFloor not rendered", floor)
	}
	if strings.Contains(out, "kind: ConfigMap\nmetadata:\n  name: pq-proxy-tls-floor") {
		t.Fatal("the floor must be a ProxyTLSFloor, not a ConfigMap")
	}
	if !strings.Contains(deploymentVAP, "kind: ProxyTLSFloor") || !strings.Contains(out, "parameterNotFoundAction: Deny") || !strings.Contains(out, "paramRef:") {
		t.Fatal("the Deployment policy must take the floor as a CRD parameter and deny when it is missing")
	}
	if !strings.Contains(deploymentVAP, "matchConditions:") || !strings.Contains(deploymentVAP, `object.metadata.name == "pq-kafscale-proxy" ||`) || !strings.Contains(deploymentVAP, `== "pq" &&`) || strings.Contains(deploymentVAP, "objectSelector") || strings.Contains(deploymentVAP, "resourceNames") {
		t.Fatal("the Deployment policy must match by name or by the release labels")
	}
	for _, want := range []string{"size(variables.profiles) <= 1", "size(variables.requires) <= 1", "oldObject", "params.spec.image", "command", "variables.deployAllow && variables.floorAllow", "initContainers", "size(object.spec.template.spec.containers) == 1", "mountPath in", "object.spec.template.metadata.labels"} {
		if !strings.Contains(deploymentVAP, want) {
			t.Fatal("Deployment policy misses", want)
		}
	}
	if !strings.Contains(floorVAP, `operations: ["CREATE", "UPDATE", "DELETE"]`) || !strings.Contains(floorVAP, `object.metadata.name == "pq-proxy-tls-floor"`) || strings.Contains(floorVAP, "resourceNames") {
		t.Fatal("floor policy must guard UPDATE and DELETE of the named floor", floorVAP)
	}
	if !strings.Contains(floorVAP, "namespaceObject.metadata.deletionTimestamp") || !strings.Contains(floorVAP, "variables.terminating") || strings.Contains(out, "delete the bindings") {
		t.Fatal("the floor may be deleted with its namespace and the recovery must not remove bindings", floorVAP)
	}
	var deployment appsv1.Deployment
	for _, doc := range strings.Split(out, "\n---\n") {
		if strings.Contains(doc, "kind: Deployment") && strings.Contains(doc, "name: pq-kafscale-proxy\n") {
			if err := yaml.Unmarshal([]byte(doc), &deployment); err != nil {
				t.Fatal(err)
			}
		}
	}
	if len(deployment.Spec.Template.Spec.Containers) == 0 || !strings.Contains(out, "image: "+strconv.Quote(deployment.Spec.Template.Spec.Containers[0].Image)) {
		t.Fatal("the floor image must equal the rendered container image")
	}
	if _, ok := deployment.Annotations["kafscale.io/proxy-image"]; ok || len(deployment.Spec.Template.Spec.Containers[0].Command) > 0 || len(deployment.Spec.Template.Spec.Containers[0].Args) > 0 {
		t.Fatal("the Deployment must not carry an image annotation, command or args", deployment.Annotations)
	}
	allowed, err := helmTemplate(t, "--set", "proxy.tls.pq.profile="+authn.TLSProfileHybridCNSA, "--set", "proxy.tls.pq.allowDowngrade=true", "--api-versions", "admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy")
	if err != nil {
		t.Fatal(err, allowed)
	}
	if !strings.Contains(allowed, "kafscale.io/pq-allow-downgrade:") {
		t.Fatal("allow-downgrade annotation not rendered", allowed)
	}
	deployment = appsv1.Deployment{}
	for _, doc := range strings.Split(allowed, "\n---\n") {
		if strings.Contains(doc, "kind: Deployment") && strings.Contains(doc, "name: pq-kafscale-proxy\n") {
			if err := yaml.Unmarshal([]byte(doc), &deployment); err != nil {
				t.Fatal(err)
			}
		}
	}
	if deployment.Annotations["kafscale.io/pq-allow-downgrade"] != "true" {
		t.Fatal("Deployment missing allow-downgrade annotation", deployment.Annotations)
	}
	disabled, err := helmTemplate(t, "--set", "proxy.tls.pq.allowDowngrade=true", "--api-versions", "admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy")
	if err != nil {
		t.Fatal(err, disabled)
	}
	if !strings.Contains(disabled, "kind: ProxyTLSFloor") || !strings.Contains(disabled, `profile: ""`) || !strings.Contains(disabled, "requirePQ: false") || !strings.Contains(disabled, "kafscale.io/pq-allow-downgrade:") {
		t.Fatal("a full disable with allowDowngrade must lower the floor to empty", disabled)
	}
	off, err := helmTemplate(t, "--api-versions", "admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy")
	if err != nil || strings.Contains(off, "kind: ProxyTLSFloor") || strings.Contains(off, "proxy-tls-dep") {
		t.Fatal("nothing should be rendered without a policy or allowDowngrade", err)
	}
}

func TestProxyTLSFloorCRD(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "deploy", "helm", "kafscale", "crds", "proxytlsfloors.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var crd struct {
		Spec struct {
			Group string `json:"group"`
			Scope string `json:"scope"`
			Names struct {
				Kind string `json:"kind"`
			} `json:"names"`
		} `json:"spec"`
	}
	if err := yaml.Unmarshal(data, &crd); err != nil {
		t.Fatal(err)
	}
	if crd.Spec.Group != "kafscale.io" || crd.Spec.Scope != "Namespaced" || crd.Spec.Names.Kind != "ProxyTLSFloor" {
		t.Fatal("unexpected ProxyTLSFloor CRD", crd)
	}
}

func TestProxyPQVAPFailsWithoutAPI(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm is required")
	}
	out, err := helmTemplate(t, "--kube-version", "1.29.0", "--set", "proxy.tls.pq.profile="+authn.TLSProfileStrict)
	if err == nil || !strings.Contains(out, "Kubernetes 1.30 or later") {
		t.Fatal("expected a 1.30 failure without the VAP API", err, out)
	}
	out, err = helmTemplate(t, "--kube-version", "1.29.0")
	if err != nil {
		t.Fatal("chart failed on 1.29 without a pq policy", err, out)
	}
	if strings.Contains(out, "kind: ValidatingAdmissionPolicy") {
		t.Fatal("VAP rendered without a pq policy")
	}
}

func TestOperatorTLSFloorGuardRenders(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm is required")
	}
	api := []string{"--api-versions", "admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy"}
	out, err := helmTemplate(t, api...)
	if err != nil {
		t.Fatal(err, out)
	}
	for _, want := range []string{"app: kafscale-proxy-tls-floor", `operations: ["UPDATE", "DELETE"]`, "validationActions: [\"Deny\"]", "helm.sh/resource-policy: keep"} {
		if !strings.Contains(out, want) {
			t.Fatal("operator floor guard misses", want)
		}
	}
	out, err = helmTemplate(t, append(api, "--set", "operator.proxyTLSFloorGuard.enabled=false")...)
	if err != nil || strings.Contains(out, "app: kafscale-proxy-tls-floor") {
		t.Fatal("the guard must be switchable", err)
	}
	out, err = helmTemplate(t, "--kube-version", "1.29.0")
	if err != nil || strings.Contains(out, "app: kafscale-proxy-tls-floor") {
		t.Fatal("the guard must be skipped before Kubernetes 1.30", err)
	}
	if !strings.Contains(mustTemplate(t, api...), "namespaceObject.metadata.deletionTimestamp") {
		t.Fatal("the guard must allow deleting the floor with its namespace")
	}
}

func mustTemplate(t *testing.T, extra ...string) string {
	t.Helper()
	out, err := helmTemplate(t, extra...)
	if err != nil {
		t.Fatal(err, out)
	}
	return out
}

func TestOperatorTLSFloorGuardRejectsDefaultServiceAccount(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm is required")
	}
	api := []string{"--api-versions", "admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy"}
	out, err := helmTemplate(t, append(append([]string{}, api...), "--set", "serviceAccount.create=false")...)
	if err == nil || !strings.Contains(out, "resolves to default") {
		t.Fatal("the guard must fail when the operator account is default", err, out)
	}
	out, err = helmTemplate(t, append(append([]string{}, api...), "--set", "serviceAccount.create=false", "--set", "serviceAccount.name=kafscale-operator")...)
	if err != nil || !strings.Contains(out, "system:serviceaccount:default:kafscale-operator") {
		t.Fatal("an explicit account must be accepted", err, out)
	}
	out, err = helmTemplate(t, append(append([]string{}, api...), "--set", "serviceAccount.create=false", "--set", "operator.proxyTLSFloorGuard.enabled=false")...)
	if err != nil || strings.Contains(out, "app: kafscale-proxy-tls-floor") {
		t.Fatal("a disabled guard must not care about the account", err, out)
	}
	out, err = helmTemplate(t, "--kube-version", "1.29.0", "--set", "serviceAccount.create=false")
	if err != nil {
		t.Fatal("no guard is rendered without the VAP API", err, out)
	}
}

func TestProxyTLSFloorNameIgnoresOverrides(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm is required")
	}
	api := []string{"--api-versions", "admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy", "--set", "proxy.tls.pq.profile=" + authn.TLSProfileStrict}
	for _, override := range [][]string{nil, {"--set", "fullnameOverride=other"}, {"--set", "nameOverride=other"}} {
		out, err := helmTemplate(t, append(append([]string{}, api...), override...)...)
		if err != nil {
			t.Fatal(err, out)
		}
		if !strings.Contains(out, "name: pq-proxy-tls-floor\n") {
			t.Fatal("the floor name must depend on the release only", override)
		}
		if !strings.Contains(out, `== "pq" &&`) || !strings.Contains(out, "app.kubernetes.io/component") {
			t.Fatal("the Deployment policy must match the release labels", override)
		}
	}
}
