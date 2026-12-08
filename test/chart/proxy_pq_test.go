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
	var deploymentVAP, floorVAP, job string
	for _, doc := range strings.Split(out, "\n---\n") {
		switch {
		case strings.Contains(doc, "kind: ValidatingAdmissionPolicy\n") && strings.Contains(doc, "-dep"):
			deploymentVAP = doc
		case strings.Contains(doc, "kind: ValidatingAdmissionPolicy\n") && strings.Contains(doc, "-floor"):
			floorVAP = doc
		case strings.Contains(doc, "kind: Job\n"):
			job = doc
		}
	}
	for _, want := range []string{"helm.sh/hook: pre-install,pre-upgrade,post-install,post-upgrade", "- proxy-tls-floor", "--floor-name=default.pq", "--namespace=default", "--profile=pq-strict", "--require-pq=false", "--ports=kafka", "--services=pq-kafscale-proxy", "--chart-image=", "--deployment=pq-kafscale-proxy", "--pod-labels=", "runAsNonRoot: true"} {
		if !strings.Contains(job, want) {
			t.Fatal("the floor Job misses", want, job)
		}
	}
	if strings.Contains(job, "--allow-downgrade") || strings.Contains(out, "kind: ClusterProxyTLSFloor\nmetadata:") {
		t.Fatal("the floor is applied by the hook Job, not rendered, and is not annotated by default")
	}
	for _, doc := range strings.Split(out, "\n---\n") {
		if strings.Contains(doc, "kind: ClusterRole\n") && strings.Contains(doc, "helm.sh/hook:") && (strings.Contains(doc, "delete") && !strings.Contains(doc, "hook-delete-policy") || strings.Contains(doc, `"delete"`)) {
			t.Fatal("the floor Job must not delete", doc)
		}
	}
	for _, want := range []string{`verbs: ["get", "update"]`, `verbs: ["create"]`, `resourceNames: ["clusterproxytlsfloors.kafscale.io"]`, `resourceNames: ["default.pq"]`, "customresourcedefinitions", "clusterproxytlsfloors", "hook-failed"} {
		if !strings.Contains(out, want) {
			t.Fatal("the floor Job RBAC misses", want)
		}
	}
	if !strings.Contains(deploymentVAP, "kind: ClusterProxyTLSFloor") || !strings.Contains(out, "parameterNotFoundAction: Deny") || !strings.Contains(out, "paramRef:") {
		t.Fatal("the Deployment policy must take the floor as a CRD parameter and deny when it is missing")
	}
	if !strings.Contains(deploymentVAP, `resourceNames: ["pq-kafscale-proxy"]`) || !strings.Contains(deploymentVAP, `object.metadata.name == "pq-kafscale-proxy"`) || strings.Contains(deploymentVAP, "objectSelector") {
		t.Fatal("the Deployment policy must match only the proxy Deployment by name, so that other Deployments never wait on the floor")
	}
	if strings.Count(out, "parameterNotFoundAction: Allow") != 3 || !strings.Contains(out, "proxy-tls-net") || !strings.Contains(out, "proxy-tls-sec") || !strings.Contains(out, "proxy-tls-exec") {
		t.Fatal("only the Service wide, Secret and exec guards, which cannot be narrowed, may allow a missing floor")
	}
	if strings.Count(out, "objectSelector:") != 2 && !strings.Contains(out, `app.kubernetes.io/component: proxy`) {
		t.Fatal("the Pod policies must select the proxy labels before they need the floor")
	}
	for _, want := range []string{"size(variables.profiles) <= 1", "size(variables.requires) <= 1", "oldObject", "params.spec.image", "command", "variables.deployAllow && variables.floorAllow", "initContainers", "size(object.spec.template.spec.containers) == 1", "mountPath in", "object.spec.template.metadata.labels"} {
		if !strings.Contains(deploymentVAP, want) {
			t.Fatal("Deployment policy misses", want)
		}
	}
	if !strings.Contains(floorVAP, `operations: ["CREATE", "UPDATE", "DELETE"]`) || !strings.Contains(floorVAP, `object.metadata.name == "default.pq"`) || strings.Contains(floorVAP, "resourceNames") {
		t.Fatal("floor policy must guard UPDATE and DELETE of the named floor", floorVAP)
	}
	if strings.Contains(floorVAP, "namespaceObject") || !strings.Contains(floorVAP, "variables.oldAllow && variables.oldRank == 0") || strings.Contains(out, "delete the bindings") {
		t.Fatal("the floor may be deleted only after it was lowered to no policy under the annotation", floorVAP)
	}
	for _, want := range []string{"pq-proxy-tls-pod", "pq-proxy-tls-eph", "pq-proxy-tls-svc", `resources: ["pods"]`, `resources: ["pods/ephemeralcontainers"]`, `resources: ["services"]`, `"/var/run/secrets/kubernetes.io/serviceaccount"`, `{"app.kubernetes.io/component": "proxy", "app.kubernetes.io/instance": "pq", "app.kubernetes.io/name": "kafscale-proxy"}`, "string(p.targetPort) in params.spec.ports", "pq-proxy-tls-eps", "externalIPsAllowed", "kafscale.io/allow-external-ips", "pq-proxy-tls-sts", "pq-proxy-tls-net", `resources: ["endpointslices"]`, `resources: ["endpoints"]`, `resources: ["services/status"]`, "externalIPs", "variables.exemptAnnotations", "pq-proxy-tls-sec", "pq-proxy-tls-exec", "variables.floorAnnotations", "params.spec.protectedIPs", "oldOwners == variables.newOwners", "variables.oldMine", "system:serviceaccount:kube-system:endpointslice-controller"} {
		if !strings.Contains(out, want) {
			t.Fatal("the Helm policies miss", want)
		}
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
	if !strings.Contains(allowed, "--allow-downgrade") {
		t.Fatal("the floor Job must annotate the floor under allowDowngrade", allowed)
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
	if !strings.Contains(disabled, "--floor-name=default.pq") || !strings.Contains(disabled, "- --profile=\n") || !strings.Contains(disabled, "--require-pq=false") || !strings.Contains(disabled, "--allow-downgrade") {
		t.Fatal("a full disable with allowDowngrade must lower the floor to empty", disabled)
	}
	off, err := helmTemplate(t, "--api-versions", "admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy")
	if err != nil || strings.Contains(off, "- proxy-tls-floor") || strings.Contains(off, "proxy-tls-dep") {
		t.Fatal("nothing should be rendered without a policy or allowDowngrade", err)
	}
}

func TestProxyTLSFloorCRD(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "pkg", "operator", "crds", "clusterproxytlsfloors.yaml"))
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
	if crd.Spec.Group != "kafscale.io" || crd.Spec.Scope != "Cluster" || crd.Spec.Names.Kind != "ClusterProxyTLSFloor" {
		t.Fatal("unexpected ClusterProxyTLSFloor CRD", crd)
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
	enabled := append(append([]string{}, api...), "--set", "operator.proxyTLSFloorGuard.enabled=true")
	out, err := helmTemplate(t, enabled...)
	if err != nil {
		t.Fatal(err, out)
	}
	for _, want := range []string{"app: kafscale-proxy-tls-floor", "kafscale.io/operator-release: \"default.pq\"", "operator-proxy-sec", "operator-proxy-exec", "operator-proxy-ns", "externalIPsAllowed", "KAFSCALE_OPERATOR_RELEASE", "KAFSCALE_PROXY_TRUSTED_SUBJECTS", `resources: ["clusterproxytlsfloors"]`, "validationActions: [\"Deny\"]", "helm.sh/resource-policy: keep", `resources: ["pods"]`, `resources: ["pods/ephemeralcontainers"]`, `resources: ["services"]`, `resources: ["services/status"]`, `resources: ["endpointslices"]`, "parameterNotFoundAction: Deny", "operator-proxy-pod", "operator-proxy-eph", "operator-proxy-svc", "operator-proxy-eps", "operator-proxy-sts", "operator-proxy-net", "operator-proxy-broker-np", "operator-proxy-broker-pod", "operator-proxy-broker-sts", "operator-proxy-broker-exec", "system:serviceaccount:kube-system:statefulset-controller", "system:serviceaccount:kube-system:replicaset-controller", `resources: ["networkpolicies"]`, `"pods/portforward"`, `"kafscale.io/identity-secret" in params.metadata.annotations`, `c.name == "lfs-proxy"`, "name: KAFSCALE_PROXY_TLS_GUARD", `request.userInfo.username == "system:serviceaccount:default:pq-kafscale"`, "system:serviceaccount:default:pq-kafscale-proxy-tls-floor", "default-pq-operator-key-history", "default-pq-operator-namespaces", "default-pq-operator-pq-downgrade", `resources: ["kafscaleclusters"]`, `resources: ["namespaces/status", "namespaces/finalize"]`, `"kafscale.io/proxy-for" in object.metadata.annotations`, `.startsWith("kafscale-key-history")`} {
		if !strings.Contains(out, want) {
			t.Fatal("operator guards miss", want)
		}
	}
	if strings.Count(out, "parameterNotFoundAction: Allow") != 9 {
		t.Fatal("only the guards that cannot be narrowed to a proxy label may allow a missing floor")
	}
	for _, doc := range strings.Split(out, "\n---\n") {
		if strings.Contains(doc, "kind: ValidatingAdmissionPolicy\n") && (strings.Contains(doc, "operator-proxy-svc\n") || strings.Contains(doc, "operator-proxy-sts\n")) && strings.Contains(doc, "objectSelector") {
			t.Fatal("the operator Service policies must not depend on a label the writer controls", doc)
		}
	}
	if strings.Count(out, `authorizer.group("*").resource("*").check("*").allowed()`) != 7 {
		t.Fatal("each broker policy, the key history policy, the namespace policy and the downgrade policy must treat a cluster wide administrator as an admin")
	}
	if strings.Contains(out, `request.userInfo.username.startsWith("system:serviceaccount:kube-system:")`) {
		t.Fatal("the broker policies must not exempt every kube-system service account")
	}
	if !strings.Contains(out, "system:serviceaccount:kube-system:generic-garbage-collector") || !strings.Contains(out, `oldObject.metadata.ownerReferences.filter(o, has(o.controller) && o.controller)[0].kind == "KafscaleCluster"`) {
		t.Fatal("the garbage collector exemption must need the cluster as the sole controller owner")
	}
	if strings.Contains(out, `resources: ["configmaps"]`) {
		t.Fatal("the operator floor is a ClusterProxyTLSFloor, not a ConfigMap")
	}
	off, err := helmTemplate(t, api...)
	if err != nil || strings.Contains(off, "app: kafscale-proxy-tls-floor") || strings.Contains(off, "kind: ValidatingAdmissionPolicy") || strings.Contains(off, "KAFSCALE_PROXY_TLS_GUARD") {
		t.Fatal("the guard is opt in and must render no policies by default", err)
	}
	out, err = helmTemplate(t, "--kube-version", "1.29.0", "--set", "operator.proxyTLSFloorGuard.enabled=true")
	if err != nil || strings.Contains(out, "app: kafscale-proxy-tls-floor\n") && strings.Contains(out, "operator-proxy-pod") {
		t.Fatal("the guard must be skipped before Kubernetes 1.30", err)
	}
	out, err = helmTemplate(t, append(append([]string{}, enabled...), "--set", "serviceAccount.create=false")...)
	if err == nil || !strings.Contains(out, "dedicated operator service account") {
		t.Fatal("the guard needs a dedicated operator service account", err, out)
	}
	out, err = helmTemplate(t, append(append([]string{}, api...), "--set", "serviceAccount.create=false")...)
	if err != nil {
		t.Fatal("a default install without the guard must render without a service account name", err, out)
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
		if !strings.Contains(out, "name: default.pq\n") {
			t.Fatal("the floor name must depend on the release only", override)
		}
		if !strings.Contains(out, `== "pq" &&`) || !strings.Contains(out, "app.kubernetes.io/component") {
			t.Fatal("the Deployment policy must match the release labels", override)
		}
	}
}

func TestDefaultRenderHasNoGuardResources(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm is required")
	}
	out, err := helmTemplate(t, "--api-versions", "admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy")
	if err != nil {
		t.Fatal(err, out)
	}
	for _, unwanted := range []string{"ValidatingAdmissionPolicy", "ClusterProxyTLSFloor", "kafscale-proxy-tls-floor", "pre-install,pre-upgrade", "KAFSCALE_PROXY_TLS_GUARD", "POD_SERVICE_ACCOUNT"} {
		if strings.Contains(out, unwanted) {
			t.Fatal("a default render must not carry the opt-in guard", unwanted)
		}
	}
}

func TestOperatorGuardRendersCRDOnlyJob(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm is required")
	}
	out, err := helmTemplate(t, "--api-versions", "admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy", "--set", "operator.proxyTLSFloorGuard.enabled=true")
	if err != nil {
		t.Fatal(err, out)
	}
	if !strings.Contains(out, "--apply-cluster-crd") || !strings.Contains(out, "--operator-namespace=default") || strings.Contains(out, "--floor-name=") || !strings.Contains(out, "helm.sh/hook: pre-install,pre-upgrade,post-install,post-upgrade") {
		t.Fatal("the operator guard needs the CRD from the hook Job and no Helm floor", out)
	}
	const scoped = "resources: [\"customresourcedefinitions\"]\n    resourceNames: [\"kafscaleclusters.kafscale.io\", \"kafscaletopics.kafscale.io\"]\n    verbs: [\"get\", \"patch\"]"
	if !strings.Contains(out, scoped) || strings.Contains(out, "resourceNames: [\"clusterproxytlsfloors.kafscale.io\",\"kafscaleclusters.kafscale.io\"]") {
		t.Fatal("the guard hook may only get and patch the two KafScale CRDs by name", out)
	}
	floorOnly, err := helmTemplate(t, "--api-versions", "admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy", "--set", "proxy.tls.pq.profile=hybrid-cnsa")
	if err != nil {
		t.Fatal(err, floorOnly)
	}
	if strings.Contains(floorOnly, scoped) || strings.Contains(floorOnly, "--apply-cluster-crd") {
		t.Fatal("a Helm floor without the operator guard leaves the KafScale CRDs alone", floorOnly)
	}
}

func TestOperatorRoleReadsNamespacesWithTheGuardOff(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm is required")
	}
	const get = "resources: [\"namespaces\"]\n    verbs: [\"get\"]"
	const list = "resources: [\"namespaces\"]\n    verbs: [\"list\"]"
	off, err := helmTemplate(t)
	if err != nil {
		t.Fatal(err, off)
	}
	if !strings.Contains(off, get) || strings.Contains(off, list) {
		t.Fatal("the operator reads the opt-in annotation of a Namespace without the guard, and lists Namespaces only with it")
	}
	if !strings.Contains(off, "resources: [\"customresourcedefinitions\"]\n    resourceNames: [\"kafscaleclusters.kafscale.io\"]\n    verbs: [\"get\"]") || strings.Count(off, "customresourcedefinitions") != 1 {
		t.Fatal("without the guard the operator only reads the KafscaleCluster CRD, to report an outdated schema")
	}
	on, err := helmTemplate(t, "--api-versions", "admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy", "--set", "operator.proxyTLSFloorGuard.enabled=true")
	if err != nil {
		t.Fatal(err, on)
	}
	if !strings.Contains(on, get) || !strings.Contains(on, list) {
		t.Fatal("the guard adds list on Namespaces")
	}
}

func TestOperatorRetainedPolicyEnvironmentWithGuardOff(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm is required")
	}
	for _, enabled := range []string{"false", "true"} {
		for _, namespace := range []string{"default", "custom"} {
			t.Run(enabled+"/"+namespace, func(t *testing.T) {
				out, err := helmTemplate(t, "--namespace", namespace, "--set", "operator.proxyTLSFloorGuard.enabled="+enabled, "--show-only", "templates/operator-deployment.yaml")
				if err != nil {
					t.Fatal(err, out)
				}
				var deployment appsv1.Deployment
				if err := yaml.Unmarshal([]byte(out), &deployment); err != nil {
					t.Fatal(err)
				}
				env := map[string]string{}
				for _, entry := range deployment.Spec.Template.Spec.Containers[0].Env {
					env[entry.Name] = entry.Value
				}
				if env["KAFSCALE_OPERATOR_RELEASE"] != namespace+".pq" || env["KAFSCALE_OPERATOR_PROXY_POD_POLICY"] != namespace+"-pq-operator-proxy-pod" {
					t.Fatal("operator cannot discover retained policy with Guard="+enabled, env)
				}
				if (env[authn.TLSGuardEnv] == "true") != (enabled == "true") {
					t.Fatal("retained policy discovery changed the Guard setting", env)
				}
			})
		}
	}
}
