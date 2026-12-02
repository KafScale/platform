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

package chart

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"
)

type processorChart struct {
	name      string
	dir       string
	guide     string
	kind      string
	image     string
	wholeKeys []string
}

func processorCharts() []processorChart {
	root := filepath.Join("..", "..", "addons", "processors")
	return []processorChart{
		{
			name:      "iceberg-processor",
			dir:       filepath.Join(root, "iceberg-processor", "deploy", "helm", "iceberg-processor"),
			guide:     filepath.Join(root, "iceberg-processor", "user-guide.md"),
			kind:      filepath.Join(root, "iceberg-processor", "deploy", "kind", "values-kind.yaml"),
			image:     "ghcr.io/kafscale/kafscale-iceberg-processor",
			wholeKeys: []string{"config.s3", "config.iceberg", "config.offsets", "config.processor", "config.discovery", "config.etcd", "config.schema"},
		},
		{
			name:  "sql-processor",
			dir:   filepath.Join(root, "sql-processor", "deploy", "helm", "sql-processor"),
			guide: filepath.Join(root, "sql-processor", "user-guide.md"),
			kind:  filepath.Join(root, "sql-processor", "deploy", "kind", "values-kind.yaml"),
			image: "ghcr.io/kafscale/kafscale-sql-processor",
		},
	}
}

func requireHelm(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm is required")
	}
}

func helmTemplateProcessor(t *testing.T, chart string, args ...string) []byte {
	t.Helper()
	cmd := append([]string{"template", "demo", chart}, args...)
	data, err := exec.Command("helm", cmd...).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template %s: %v\n%s", chart, err, data)
	}
	return data
}

type renderedProcessor struct {
	deployments []appsv1.Deployment
	services    []corev1.Service
}

func decodeProcessor(t *testing.T, data []byte) renderedProcessor {
	t.Helper()
	var out renderedProcessor
	for _, doc := range splitYAML(data) {
		var meta struct {
			Kind string `json:"kind"`
		}
		if err := yaml.Unmarshal(doc, &meta); err != nil {
			t.Fatalf("decode document: %v\n%s", err, doc)
		}
		switch meta.Kind {
		case "Deployment":
			var d appsv1.Deployment
			if err := yaml.Unmarshal(doc, &d); err != nil {
				t.Fatal(err)
			}
			out.deployments = append(out.deployments, d)
		case "Service":
			var s corev1.Service
			if err := yaml.Unmarshal(doc, &s); err != nil {
				t.Fatal(err)
			}
			out.services = append(out.services, s)
		}
	}
	return out
}

func TestProcessorChartsDefaultToReleaseImage(t *testing.T) {
	requireHelm(t)
	for _, c := range processorCharts() {
		t.Run(c.name, func(t *testing.T) {
			want := c.image + ":" + chartAppVersion(t, c.dir)
			r := decodeProcessor(t, helmTemplateProcessor(t, c.dir, "--set", "proxy.enabled=true"))
			if len(r.deployments) == 0 {
				t.Fatal("no Deployment rendered")
			}
			for _, d := range r.deployments {
				for _, ctr := range d.Spec.Template.Spec.Containers {
					if ctr.Image != want {
						t.Errorf("%s container %s image = %q, want %q", d.Name, ctr.Name, ctr.Image, want)
					}
				}
			}
			r = decodeProcessor(t, helmTemplateProcessor(t, c.dir, "--set", "image.tag=v9.9.9"))
			if got := r.deployments[0].Spec.Template.Spec.Containers[0].Image; got != c.image+":v9.9.9" {
				t.Errorf("image with tag override = %q", got)
			}
		})
	}
}

func TestSQLProcessorChartServiceExposesExecutor(t *testing.T) {
	requireHelm(t)
	chart := processorCharts()[1].dir
	if r := decodeProcessor(t, helmTemplateProcessor(t, chart)); len(r.services) != 0 {
		t.Fatalf("default render has %d Services, want none", len(r.services))
	}
	r := decodeProcessor(t, helmTemplateProcessor(t, chart, "--set", "service.enabled=true"))
	if len(r.services) != 1 {
		t.Fatalf("rendered %d Services, want 1", len(r.services))
	}
	svc := r.services[0]
	if svc.Name != "demo-sql-processor" || svc.Spec.Type != corev1.ServiceTypeClusterIP {
		t.Fatalf("Service %s type %s", svc.Name, svc.Spec.Type)
	}
	if len(svc.Spec.Ports) != 1 || svc.Spec.Ports[0].Port != 5432 || svc.Spec.Ports[0].TargetPort.String() != "pgwire" {
		t.Fatalf("Service ports = %+v", svc.Spec.Ports)
	}
	dep := r.deployments[0]
	if svc.Spec.Selector["app.kubernetes.io/instance"] != dep.Spec.Template.Labels["app.kubernetes.io/instance"] ||
		svc.Spec.Selector["app.kubernetes.io/name"] != dep.Spec.Template.Labels["app.kubernetes.io/name"] {
		t.Fatalf("Service selector %v does not match pod labels %v", svc.Spec.Selector, dep.Spec.Template.Labels)
	}
	ports := dep.Spec.Template.Spec.Containers[0].Ports
	if len(ports) != 1 || ports[0].Name != "pgwire" || ports[0].ContainerPort != 5432 {
		t.Fatalf("container ports = %+v", ports)
	}

	r = decodeProcessor(t, helmTemplateProcessor(t, chart, "--set", "service.enabled=true",
		"--set", "service.type=NodePort", "--set", "service.port=15432", "--set", "service.targetPort=6543",
		"--set", "service.annotations.example\\.com/team=data"))
	svc = r.services[0]
	if svc.Spec.Type != corev1.ServiceTypeNodePort || svc.Spec.Ports[0].Port != 15432 || svc.Annotations["example.com/team"] != "data" {
		t.Fatalf("Service overrides not applied: %+v", svc)
	}
	if got := r.deployments[0].Spec.Template.Spec.Containers[0].Ports[0].ContainerPort; got != 6543 {
		t.Fatalf("containerPort = %d, want 6543", got)
	}

}

func selects(selector, labels map[string]string) bool {
	if len(selector) == 0 {
		return false
	}
	for k, v := range selector {
		if labels[k] != v {
			return false
		}
	}
	return true
}

func TestSQLProcessorRefusesDirectServiceWithProxy(t *testing.T) {
	requireHelm(t)
	chart := processorCharts()[1].dir
	out, err := exec.Command("helm", "template", "demo", chart, "--set", "proxy.enabled=true", "--set", "service.enabled=true").CombinedOutput()
	if err == nil {
		t.Fatal("service.enabled and proxy.enabled rendered")
	}
	want := "service.enabled and proxy.enabled cannot both be true: the direct executor Service bypasses the proxy ACLs and audit log. Use the proxy Service, or turn the proxy off."
	if !strings.Contains(string(out), want) {
		t.Fatalf("error = %s", out)
	}
	guide, err := os.ReadFile(processorCharts()[1].guide)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(guide), want) {
		t.Fatal("user guide does not show the render error")
	}
}

func TestSQLProcessorProxySelectorsAreDisjoint(t *testing.T) {
	requireHelm(t)
	chart := processorCharts()[1].dir
	data := helmTemplateProcessor(t, chart, "--set", "proxy.enabled=true")
	r := decodeProcessor(t, data)
	pods := map[string]map[string]string{}
	for _, d := range r.deployments {
		pods[d.Name] = d.Spec.Template.Labels
		if !selects(d.Spec.Selector.MatchLabels, d.Spec.Template.Labels) {
			t.Fatalf("Deployment %s selector %v does not match its pods %v", d.Name, d.Spec.Selector.MatchLabels, d.Spec.Template.Labels)
		}
	}
	executor, proxy := pods["demo-sql-processor"], pods["demo-sql-processor-proxy"]
	if executor == nil || proxy == nil {
		t.Fatalf("rendered Deployments %v", pods)
	}
	if executor["app.kubernetes.io/component"] != "executor" || proxy["app.kubernetes.io/component"] != "proxy" {
		t.Fatalf("component labels executor=%v proxy=%v", executor, proxy)
	}
	svcs := map[string]corev1.Service{}
	for _, svc := range r.services {
		svcs[svc.Name] = svc
	}
	if len(svcs) != 2 {
		t.Fatalf("rendered Services %v, want the executor backend and the proxy", svcs)
	}
	backend, ok := svcs["demo-sql-processor-executor"]
	if !ok || backend.Spec.Type != corev1.ServiceTypeClusterIP {
		t.Fatalf("executor backend Service = %+v", backend)
	}
	front := svcs["demo-sql-processor-proxy"]
	if !selects(backend.Spec.Selector, executor) || selects(backend.Spec.Selector, proxy) {
		t.Fatalf("executor Service selector %v, executor %v, proxy %v", backend.Spec.Selector, executor, proxy)
	}
	if !selects(front.Spec.Selector, proxy) || selects(front.Spec.Selector, executor) {
		t.Fatalf("proxy Service selector %v, executor %v, proxy %v", front.Spec.Selector, executor, proxy)
	}
	direct := decodeProcessor(t, helmTemplateProcessor(t, chart, "--set", "service.enabled=true")).services[0]
	if !selects(direct.Spec.Selector, executor) || selects(direct.Spec.Selector, proxy) {
		t.Fatalf("direct Service selector %v matches proxy pods %v", direct.Spec.Selector, proxy)
	}
	var upstream string
	for _, d := range r.deployments {
		if d.Name == "demo-sql-processor-proxy" {
			for _, e := range d.Spec.Template.Spec.Containers[0].Env {
				if e.Name == "KAFSQL_PROXY_UPSTREAMS" {
					upstream = e.Value
				}
			}
		}
	}
	if upstream != "demo-sql-processor-executor:5432" {
		t.Fatalf("KAFSQL_PROXY_UPSTREAMS = %q", upstream)
	}
	var policy struct {
		Kind string `json:"kind"`
		Spec struct {
			PodSelector struct {
				MatchLabels map[string]string `json:"matchLabels"`
			} `json:"podSelector"`
			Ingress []struct {
				From []struct {
					PodSelector struct {
						MatchLabels map[string]string `json:"matchLabels"`
					} `json:"podSelector"`
				} `json:"from"`
			} `json:"ingress"`
		} `json:"spec"`
	}
	found := false
	for _, doc := range splitYAML(data) {
		if err := yaml.Unmarshal(doc, &policy); err != nil {
			t.Fatal(err)
		}
		if policy.Kind == "NetworkPolicy" {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("no NetworkPolicy for the executor")
	}
	if !selects(policy.Spec.PodSelector.MatchLabels, executor) || selects(policy.Spec.PodSelector.MatchLabels, proxy) {
		t.Fatalf("NetworkPolicy selects %v", policy.Spec.PodSelector.MatchLabels)
	}
	if len(policy.Spec.Ingress) != 1 || len(policy.Spec.Ingress[0].From) != 1 ||
		!selects(policy.Spec.Ingress[0].From[0].PodSelector.MatchLabels, proxy) ||
		selects(policy.Spec.Ingress[0].From[0].PodSelector.MatchLabels, executor) {
		t.Fatalf("NetworkPolicy ingress %+v", policy.Spec.Ingress)
	}
	if strings.Contains(string(helmTemplateProcessor(t, chart, "--set", "proxy.enabled=true", "--set", "proxy.networkPolicy.enabled=false")), "kind: NetworkPolicy") {
		t.Fatal("proxy.networkPolicy.enabled=false still renders a NetworkPolicy")
	}
}

func TestProcessorGuidesRolloutRenderedDeployment(t *testing.T) {
	requireHelm(t)
	rollout := regexp.MustCompile(`helm upgrade --install (\S+) (\S+) \\\n  --namespace kafscale \\\n  -f my-[a-z]+-values.yaml\nkubectl -n kafscale rollout status deployment/(\S+)\n`)
	for _, c := range processorCharts() {
		raw, err := os.ReadFile(c.guide)
		if err != nil {
			t.Fatal(err)
		}
		m := rollout.FindStringSubmatch(string(raw))
		if m == nil {
			t.Fatalf("%s has no generic install and rollout block", c.guide)
		}
		data, err := exec.Command("helm", "template", m[1], c.dir).CombinedOutput()
		if err != nil {
			t.Fatalf("helm template: %v\n%s", err, data)
		}
		r := decodeProcessor(t, data)
		if len(r.deployments) != 1 || r.deployments[0].Name != m[3] {
			t.Fatalf("%s waits for deployment/%s, chart renders %+v", c.guide, m[3], r.deployments)
		}
	}
}

func flattenValues(prefix string, v any, whole map[string]bool, out map[string]struct{}) {
	m, ok := v.(map[string]any)
	if !ok || len(m) == 0 || whole[prefix] {
		out[prefix] = struct{}{}
		return
	}
	for k, child := range m {
		key := k
		if prefix != "" {
			key = prefix + "." + k
		}
		flattenValues(key, child, whole, out)
	}
}

func chartValueKeys(t *testing.T, c processorChart) []string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(c.dir, "values.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	values := map[string]any{}
	if err := yaml.Unmarshal(raw, &values); err != nil {
		t.Fatal(err)
	}
	whole := map[string]bool{}
	for _, k := range c.wholeKeys {
		whole[k] = true
	}
	keys := map[string]struct{}{}
	flattenValues("", values, whole, keys)
	out := make([]string, 0, len(keys))
	for k := range keys {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func chartTemplates(t *testing.T, dir string) string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(dir, "templates"))
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for _, e := range entries {
		body, err := os.ReadFile(filepath.Join(dir, "templates", e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		b.Write(body)
	}
	return b.String()
}

func valueRead(templates, key string) bool {
	parts := strings.Split(key, ".")
	for i := len(parts); i > 0; i-- {
		ref := regexp.QuoteMeta(".Values." + strings.Join(parts[:i], "."))
		if i == len(parts) {
			if regexp.MustCompile(ref + `\b`).MatchString(templates) {
				return true
			}
			continue
		}
		if regexp.MustCompile(ref + `([^.A-Za-z0-9_]|$)`).MatchString(templates) {
			return true
		}
	}
	return false
}

func TestProcessorChartValuesAreReadAndDocumented(t *testing.T) {
	cellKey := regexp.MustCompile("`([A-Za-z][A-Za-z0-9_.]*)`")
	for _, c := range processorCharts() {
		t.Run(c.name, func(t *testing.T) {
			templates := chartTemplates(t, c.dir)
			guideRaw, err := os.ReadFile(c.guide)
			if err != nil {
				t.Fatal(err)
			}
			guide := string(guideRaw)
			keys := chartValueKeys(t, c)
			known := map[string]bool{}
			for _, key := range keys {
				known[key] = true
				if !valueRead(templates, key) {
					t.Errorf("values key %s is not read by any template", key)
				}
				if !strings.Contains(guide, "| `"+key+"`") && !strings.Contains(guide, "`"+key+"`,") && !strings.Contains(guide, ", `"+key+"`") {
					t.Errorf("values key %s is missing from the Helm values table in %s", key, c.guide)
				}
			}
			table := false
			for _, line := range strings.Split(guide, "\n") {
				if strings.HasPrefix(line, "| Key |") {
					table = true
					continue
				}
				if table && !strings.HasPrefix(line, "|") {
					break
				}
				if !table || strings.HasPrefix(line, "| ---") {
					continue
				}
				first := strings.SplitN(strings.TrimPrefix(line, "|"), "|", 2)[0]
				for _, m := range cellKey.FindAllStringSubmatch(first, -1) {
					key := m[1]
					if known[key] {
						continue
					}
					prefixed := false
					for _, w := range c.wholeKeys {
						if strings.HasPrefix(key, w+".") {
							prefixed = true
						}
					}
					if !prefixed {
						t.Errorf("%s documents values key %s that is not in values.yaml", c.guide, key)
					}
				}
			}
			if !table {
				t.Fatalf("%s has no Helm values table", c.guide)
			}
		})
	}
}

func TestProcessorKindValuesRenderWithSecretRefs(t *testing.T) {
	requireHelm(t)
	secrets := map[string]string{"iceberg-processor": "iceberg-s3-credentials", "sql-processor": "sql-s3-credentials"}
	for _, c := range processorCharts() {
		t.Run(c.name, func(t *testing.T) {
			raw, err := os.ReadFile(c.kind)
			if err != nil {
				t.Fatal(err)
			}
			if regexp.MustCompile(`(?i)(minioadmin|AWS_ACCESS_KEY_ID|AWS_SECRET_ACCESS_KEY|password:\s*"[^"]+")`).Match(raw) {
				t.Fatalf("%s contains an inline credential", c.kind)
			}
			r := decodeProcessor(t, helmTemplateProcessor(t, c.dir, "-f", c.kind))
			ctr := r.deployments[0].Spec.Template.Spec.Containers[0]
			if len(ctr.EnvFrom) != 1 || ctr.EnvFrom[0].SecretRef == nil || ctr.EnvFrom[0].SecretRef.Name != secrets[c.name] {
				t.Fatalf("envFrom = %+v, want Secret %s", ctr.EnvFrom, secrets[c.name])
			}
		})
	}
}

func TestProcessorDemoDocsKeepSecretsOffTheCommandLine(t *testing.T) {
	files := []string{
		filepath.Join("..", "..", "scripts", "iceberg-demo.sh"),
		filepath.Join("..", "..", "scripts", "kafsql-demo.sh"),
	}
	for _, c := range processorCharts() {
		files = append(files, c.guide)
	}
	bad := regexp.MustCompile(`--from-literal|--set[ =][^\n]*(?i:password|access_key|secret_key|key_id)=|export AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY)="\$\{MINIO`)
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if m := bad.Find(raw); m != nil {
			t.Errorf("%s passes a credential on the command line: %s", f, m)
		}
	}
}

func TestProcessorGuidesPreloadImagesWithPlatformArchive(t *testing.T) {
	for _, c := range processorCharts() {
		raw, err := os.ReadFile(c.guide)
		if err != nil {
			t.Fatal(err)
		}
		guide := string(raw)
		if strings.Contains(guide, "kind load docker-image") {
			t.Errorf("%s uses kind load docker-image, which fails on multi-arch images with the containerd image store", c.guide)
		}
		if !strings.Contains(guide, `docker pull "$image" && scripts/kind-load-image.sh "$image" kafscale-demo`) {
			t.Errorf("%s does not preload images with scripts/kind-load-image.sh", c.guide)
		}
	}
	raw, err := os.ReadFile(filepath.Join("..", "..", "addons", "processors", "iceberg-processor", "user-guide.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), "curl -fsS http://localhost:8181/v1/namespaces/demo/tables | jq -c .\n") {
		t.Error("iceberg guide lists tables without a trailing newline")
	}
}

func TestIcebergProcessorCatalogTokenFromSecret(t *testing.T) {
	requireHelm(t)
	c := processorCharts()[0]
	data := helmTemplateProcessor(t, c.dir,
		"--set", "catalogToken.secretName=r2-catalog",
		"--set", "s3.credentialsSecretRef=iceberg-s3-credentials",
		"--set", "envFromSecret=iceberg-extra-env",
		"--set", "config.iceberg.catalog.manages_locations=true")
	r := decodeProcessor(t, data)
	ctr := r.deployments[0].Spec.Template.Spec.Containers[0]
	var token *corev1.EnvVar
	for i := range ctr.Env {
		if ctr.Env[i].Name == "KAFSCALE_ICEBERG_CATALOG_TOKEN" {
			token = &ctr.Env[i]
		}
	}
	if token == nil || token.Value != "" || token.ValueFrom == nil || token.ValueFrom.SecretKeyRef == nil {
		t.Fatalf("token env = %+v", token)
	}
	if ref := token.ValueFrom.SecretKeyRef; ref.Name != "r2-catalog" || ref.Key != "token" {
		t.Fatalf("secretKeyRef = %+v", ref)
	}
	if len(ctr.EnvFrom) != 2 || ctr.EnvFrom[0].SecretRef.Name != "iceberg-s3-credentials" || ctr.EnvFrom[1].SecretRef.Name != "iceberg-extra-env" {
		t.Fatalf("envFrom = %+v", ctr.EnvFrom)
	}
	if !strings.Contains(string(data), "manages_locations: true") {
		t.Fatal("manages_locations missing from rendered config")
	}
}

func TestIcebergProcessorNoCatalogTokenEnvByDefault(t *testing.T) {
	requireHelm(t)
	r := decodeProcessor(t, helmTemplateProcessor(t, processorCharts()[0].dir))
	for _, env := range r.deployments[0].Spec.Template.Spec.Containers[0].Env {
		if env.Name == "KAFSCALE_ICEBERG_CATALOG_TOKEN" {
			t.Fatal("token env rendered without catalogToken.secretName")
		}
	}
}

func TestIcebergProcessorCatalogTokenWithExtraEnv(t *testing.T) {
	requireHelm(t)
	r := decodeProcessor(t, helmTemplateProcessor(t, processorCharts()[0].dir,
		"--set", "catalogToken.secretName=r2-catalog",
		"--set", "env[0].name=FOO",
		"--set", "env[0].value=bar"))
	got := map[string]corev1.EnvVar{}
	for _, env := range r.deployments[0].Spec.Template.Spec.Containers[0].Env {
		got[env.Name] = env
	}
	if got["FOO"].Value != "bar" {
		t.Fatalf("FOO = %+v", got["FOO"])
	}
	if ref := got["KAFSCALE_ICEBERG_CATALOG_TOKEN"].ValueFrom; ref == nil || ref.SecretKeyRef == nil || ref.SecretKeyRef.Name != "r2-catalog" {
		t.Fatalf("token env = %+v", got["KAFSCALE_ICEBERG_CATALOG_TOKEN"])
	}
}

func TestIcebergProcessorCatalogTokenRequiresKey(t *testing.T) {
	requireHelm(t)
	out, err := exec.Command("helm", "template", "demo", processorCharts()[0].dir,
		"--set", "catalogToken.secretName=r2-catalog",
		"--set", "catalogToken.secretKey=").CombinedOutput()
	if err == nil || !strings.Contains(string(out), "catalogToken.secretKey is required") {
		t.Fatalf("empty secretKey rendered: %v\n%s", err, out)
	}
}

func TestSQLProcessorTLSSecretsMountForExecutorAndProxy(t *testing.T) {
	requireHelm(t)
	c := processorCharts()[1]
	r := decodeProcessor(t, helmTemplateProcessor(t, c.dir,
		"--set", "tls.existingSecret=exec-tls",
		"--set", "proxy.enabled=true",
		"--set", "proxy.tls.existingSecret=proxy-tls",
		"--set", "env[0].name=FOO",
		"--set", "env[0].value=bar"))
	want := map[string]struct{ secret, prefix string }{
		"demo-sql-processor":       {"exec-tls", "KAFSQL_SERVER_TLS_"},
		"demo-sql-processor-proxy": {"proxy-tls", "KAFSQL_PROXY_TLS_"},
	}
	for _, d := range r.deployments {
		w, ok := want[d.Name]
		if !ok {
			continue
		}
		delete(want, d.Name)
		spec := d.Spec.Template.Spec
		var secret string
		for _, v := range spec.Volumes {
			if v.Name == "tls" && v.Secret != nil {
				secret = v.Secret.SecretName
			}
		}
		if secret != w.secret {
			t.Errorf("%s tls volume Secret = %q, want %q", d.Name, secret, w.secret)
		}
		ctr := spec.Containers[0]
		mounted := false
		for _, m := range ctr.VolumeMounts {
			if m.Name == "tls" && m.MountPath == "/etc/kafsql/tls" && m.ReadOnly {
				mounted = true
			}
		}
		if !mounted {
			t.Errorf("%s does not mount the tls volume read-only at /etc/kafsql/tls", d.Name)
		}
		env := map[string]string{}
		for _, e := range ctr.Env {
			env[e.Name] = e.Value
		}
		if env[w.prefix+"CERT_FILE"] != "/etc/kafsql/tls/tls.crt" || env[w.prefix+"KEY_FILE"] != "/etc/kafsql/tls/tls.key" {
			t.Errorf("%s tls env = %v", d.Name, env)
		}
		if d.Name == "demo-sql-processor" && env["FOO"] != "bar" {
			t.Errorf("executor lost extra env: %v", env)
		}
	}
	if len(want) != 0 {
		t.Fatalf("deployments not rendered: %v", want)
	}
}

func TestSQLProcessorNoTLSByDefault(t *testing.T) {
	requireHelm(t)
	r := decodeProcessor(t, helmTemplateProcessor(t, processorCharts()[1].dir, "--set", "proxy.enabled=true"))
	for _, d := range r.deployments {
		for _, v := range d.Spec.Template.Spec.Volumes {
			if v.Name == "tls" {
				t.Errorf("%s mounts a tls volume without tls.existingSecret", d.Name)
			}
		}
		for _, e := range d.Spec.Template.Spec.Containers[0].Env {
			if strings.Contains(e.Name, "_TLS_") {
				t.Errorf("%s sets %s without a TLS Secret", d.Name, e.Name)
			}
		}
	}
}

func TestSQLProcessorUpstreamTLSMountsTheCASecretForTheProxyOnly(t *testing.T) {
	requireHelm(t)
	c := processorCharts()[1]
	r := decodeProcessor(t, helmTemplateProcessor(t, c.dir,
		"--set", "tls.existingSecret=exec-tls",
		"--set", "proxy.enabled=true",
		"--set", "proxy.upstreamTLS.enabled=true",
		"--set", "proxy.upstreamTLS.caSecret.name=executor-ca",
		"--set", "proxy.upstreamTLS.caSecret.key=root.pem"))
	seen := map[string]bool{}
	for _, d := range r.deployments {
		spec := d.Spec.Template.Spec
		ctr := spec.Containers[0]
		env := map[string]string{}
		for _, e := range ctr.Env {
			env[e.Name] = e.Value
		}
		var volume *corev1.Volume
		for i := range spec.Volumes {
			if spec.Volumes[i].Name == "upstream-ca" {
				volume = &spec.Volumes[i]
			}
		}
		mounted := false
		for _, m := range ctr.VolumeMounts {
			if m.Name == "upstream-ca" && m.MountPath == "/etc/kafsql/upstream-ca" && m.ReadOnly {
				mounted = true
			}
		}
		if d.Name != "demo-sql-processor-proxy" {
			if volume != nil || mounted || env["KAFSQL_PROXY_UPSTREAM_TLS"] != "" || env["KAFSQL_PROXY_UPSTREAM_CA_FILE"] != "" {
				t.Errorf("%s must not get the upstream CA wiring", d.Name)
			}
			continue
		}
		seen[d.Name] = true
		if env["KAFSQL_PROXY_UPSTREAM_TLS"] != "true" {
			t.Errorf("proxy KAFSQL_PROXY_UPSTREAM_TLS = %q", env["KAFSQL_PROXY_UPSTREAM_TLS"])
		}
		if env["KAFSQL_PROXY_UPSTREAM_CA_FILE"] != "/etc/kafsql/upstream-ca/root.pem" {
			t.Errorf("proxy KAFSQL_PROXY_UPSTREAM_CA_FILE = %q", env["KAFSQL_PROXY_UPSTREAM_CA_FILE"])
		}
		if !mounted {
			t.Error("proxy does not mount the upstream CA read-only at /etc/kafsql/upstream-ca")
		}
		if volume == nil || volume.Secret == nil || volume.Secret.SecretName != "executor-ca" {
			t.Fatalf("proxy upstream-ca volume = %+v", volume)
		}
		if len(volume.Secret.Items) != 1 || volume.Secret.Items[0].Key != "root.pem" || volume.Secret.Items[0].Path != "root.pem" {
			t.Errorf("proxy upstream-ca items = %+v, want only the CA key", volume.Secret.Items)
		}
	}
	if !seen["demo-sql-processor-proxy"] {
		t.Fatal("proxy Deployment not rendered")
	}
}

func TestSQLProcessorUpstreamTLSDefaultsToTheCrtKeyAndIsOffByDefault(t *testing.T) {
	requireHelm(t)
	c := processorCharts()[1]
	off := decodeProcessor(t, helmTemplateProcessor(t, c.dir, "--set", "proxy.enabled=true"))
	for _, d := range off.deployments {
		for _, v := range d.Spec.Template.Spec.Volumes {
			if v.Name == "upstream-ca" {
				t.Errorf("%s mounts an upstream CA without proxy.upstreamTLS.enabled", d.Name)
			}
		}
		for _, e := range d.Spec.Template.Spec.Containers[0].Env {
			if strings.HasPrefix(e.Name, "KAFSQL_PROXY_UPSTREAM_") {
				t.Errorf("%s sets %s without proxy.upstreamTLS.enabled", d.Name, e.Name)
			}
		}
	}
	on := decodeProcessor(t, helmTemplateProcessor(t, c.dir,
		"--set", "tls.existingSecret=exec-tls",
		"--set", "proxy.enabled=true",
		"--set", "proxy.upstreamTLS.enabled=true",
		"--set", "proxy.upstreamTLS.caSecret.name=executor-ca"))
	for _, d := range on.deployments {
		if d.Name != "demo-sql-processor-proxy" {
			continue
		}
		for _, e := range d.Spec.Template.Spec.Containers[0].Env {
			if e.Name == "KAFSQL_PROXY_UPSTREAM_CA_FILE" && e.Value != "/etc/kafsql/upstream-ca/ca.crt" {
				t.Errorf("default CA file = %q, want /etc/kafsql/upstream-ca/ca.crt", e.Value)
			}
		}
	}
}

func TestSQLProcessorUpstreamTLSNeedsItsInputs(t *testing.T) {
	requireHelm(t)
	c := processorCharts()[1]
	cases := map[string]struct {
		args []string
		want string
	}{
		"no CA Secret name": {
			args: []string{"--set", "tls.existingSecret=exec-tls"},
			want: "proxy.upstreamTLS.caSecret.name is required",
		},
		"empty CA key": {
			args: []string{"--set", "tls.existingSecret=exec-tls", "--set", "proxy.upstreamTLS.caSecret.name=executor-ca", "--set", "proxy.upstreamTLS.caSecret.key="},
			want: "proxy.upstreamTLS.caSecret.key is required",
		},
		"executor without TLS": {
			args: []string{"--set", "proxy.upstreamTLS.caSecret.name=executor-ca"},
			want: "needs tls.existingSecret",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			args := append([]string{"template", "demo", c.dir, "--set", "proxy.enabled=true", "--set", "proxy.upstreamTLS.enabled=true"}, tc.args...)
			out, err := exec.Command("helm", args...).CombinedOutput()
			if err == nil {
				t.Fatalf("helm template must fail:\n%s", out)
			}
			if !strings.Contains(string(out), tc.want) {
				t.Fatalf("helm output = %s, want %q", out, tc.want)
			}
		})
	}
}

func icebergRendered(t *testing.T, args ...string) (appsv1.Deployment, map[string]any) {
	t.Helper()
	requireHelm(t)
	data := helmTemplateProcessor(t, processorCharts()[0].dir, args...)
	var config map[string]any
	for _, doc := range splitYAML(data) {
		var cm corev1.ConfigMap
		if err := yaml.Unmarshal(doc, &cm); err == nil && cm.Kind == "ConfigMap" {
			if err := yaml.Unmarshal([]byte(cm.Data["config.yaml"]), &config); err != nil {
				t.Fatal(err)
			}
		}
	}
	out := decodeProcessor(t, data)
	if len(out.deployments) != 1 {
		t.Fatalf("deployments = %d", len(out.deployments))
	}
	return out.deployments[0], config
}

func TestIcebergProcessorSchemaRegistryURLIsEmptyByDefault(t *testing.T) {
	_, config := icebergRendered(t)
	registry, _ := config["schema"].(map[string]any)["registry"].(map[string]any)
	if url, ok := registry["base_url"]; !ok || url != "" {
		t.Fatalf("rendered schema.registry.base_url = %v, want an empty default so mappings without columns are not sent to an example registry", url)
	}
	raw, err := os.ReadFile(filepath.Join(processorCharts()[0].dir, "config", "config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var file map[string]any
	if err := yaml.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	if url := file["schema"].(map[string]any)["registry"].(map[string]any)["base_url"]; url != "" {
		t.Fatalf("config/config.yaml schema.registry.base_url = %v, want empty", url)
	}
}

func TestIcebergProcessorRollsOnConfigChange(t *testing.T) {
	d, _ := icebergRendered(t)
	first := d.Spec.Template.Annotations["checksum/config"]
	if first == "" {
		t.Fatal("pod template has no checksum/config annotation")
	}
	changed, _ := icebergRendered(t, "--set", "config.processor.poll_interval_seconds=7")
	if changed.Spec.Template.Annotations["checksum/config"] == first {
		t.Fatal("checksum/config did not change with the rendered config")
	}
	same, _ := icebergRendered(t)
	if same.Spec.Template.Annotations["checksum/config"] != first {
		t.Fatal("checksum/config is not stable")
	}
	external, _ := icebergRendered(t, "--set", "config.existingConfigMap=mine")
	if v, ok := external.Spec.Template.Annotations["checksum/config"]; ok {
		t.Fatalf("checksum/config = %q with config.existingConfigMap, which the chart cannot see", v)
	}
}

func TestIcebergProcessorRollsOnReferencedSecretChange(t *testing.T) {
	plain, _ := icebergRendered(t)
	if v, ok := plain.Spec.Template.Annotations["checksum/secrets"]; ok {
		t.Fatalf("checksum/secrets = %q without referenced Secrets", v)
	}
	seen := map[string]string{}
	for name, args := range map[string][]string{
		"catalog token": {"--set", "catalogToken.secretName=catalog-token"},
		"s3":            {"--set", "s3.credentialsSecretRef=iceberg-s3"},
		"envFrom":       {"--set", "envFromSecret=extra"},
		"rotated s3":    {"--set", "s3.credentialsSecretRef=iceberg-s3-v2"},
	} {
		d, _ := icebergRendered(t, args...)
		sum := d.Spec.Template.Annotations["checksum/secrets"]
		if sum == "" {
			t.Fatalf("%s: no checksum/secrets annotation", name)
		}
		for other, prev := range seen {
			if prev == sum {
				t.Fatalf("%s and %s render the same checksum/secrets", name, other)
			}
		}
		seen[name] = sum
	}
}

func TestSQLProcessorChartConfigCarriesTheDiscoveryCacheKeys(t *testing.T) {
	requireHelm(t)
	c := processorCharts()[1]
	data := helmTemplateProcessor(t, c.dir)
	var rendered map[string]any
	for _, doc := range splitYAML(data) {
		var cm corev1.ConfigMap
		if err := yaml.Unmarshal(doc, &cm); err == nil && cm.Kind == "ConfigMap" && cm.Data["config.yaml"] != "" {
			if err := yaml.Unmarshal([]byte(cm.Data["config.yaml"]), &rendered); err != nil {
				t.Fatal(err)
			}
		}
	}
	cache, _ := rendered["discovery_cache"].(map[string]any)
	for key, want := range map[string]float64{"ttl_seconds": 60, "max_entries": 10000, "verified_max_entries": 100000, "check_concurrency": 16} {
		got, ok := cache[key].(float64)
		if !ok || got != want {
			t.Errorf("rendered discovery_cache.%s = %v, want %v", key, cache[key], want)
		}
	}
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(c.guide), "config", "config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var reference map[string]any
	if err := yaml.Unmarshal(raw, &reference); err != nil {
		t.Fatal(err)
	}
	for key := range reference["discovery_cache"].(map[string]any) {
		if _, ok := cache[key]; !ok {
			t.Errorf("config/config.yaml discovery_cache.%s is missing from the chart config", key)
		}
	}
}

func TestSQLProcessorChartConfigCarriesTheSegmentReadKeys(t *testing.T) {
	requireHelm(t)
	c := processorCharts()[1]
	data := helmTemplateProcessor(t, c.dir)
	var rendered map[string]any
	for _, doc := range splitYAML(data) {
		var cm corev1.ConfigMap
		if err := yaml.Unmarshal(doc, &cm); err == nil && cm.Kind == "ConfigMap" && cm.Data["config.yaml"] != "" {
			if err := yaml.Unmarshal([]byte(cm.Data["config.yaml"]), &rendered); err != nil {
				t.Fatal(err)
			}
		}
	}
	cache, _ := rendered["segment_cache"].(map[string]any)
	for key, want := range map[string]float64{"max_bytes": 268435456, "max_segment_bytes": 33554432} {
		if got, ok := cache[key].(float64); !ok || got != want {
			t.Errorf("rendered segment_cache.%s = %v, want %v", key, cache[key], want)
		}
	}
	query, _ := rendered["query"].(map[string]any)
	for key, want := range map[string]float64{"read_concurrency": 4, "max_parallel_reads": 32} {
		if got, ok := query[key].(float64); !ok || got != want {
			t.Errorf("rendered query.%s = %v, want %v", key, query[key], want)
		}
	}
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(c.guide), "config", "config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var reference map[string]any
	if err := yaml.Unmarshal(raw, &reference); err != nil {
		t.Fatal(err)
	}
	for _, section := range []string{"segment_cache", "query"} {
		got, _ := rendered[section].(map[string]any)
		for key := range reference[section].(map[string]any) {
			if _, ok := got[key]; !ok {
				t.Errorf("config/config.yaml %s.%s is missing from the chart config", section, key)
			}
		}
	}
}
