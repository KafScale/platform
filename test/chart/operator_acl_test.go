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
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/KafScale/platform/v2/pkg/acl"
)

func docsACLValues(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "docs", "operations.md"))
	if err != nil {
		t.Fatal(err)
	}
	doc := string(raw)
	marker := "Example ACL values (Helm operator):\n```yaml\n"
	start := strings.Index(doc, marker)
	if start < 0 {
		t.Fatal("docs/operations.md has no Helm operator ACL example")
	}
	body := doc[start+len(marker):]
	end := strings.Index(body, "```")
	if end < 0 {
		t.Fatal("unterminated ACL example")
	}
	path := filepath.Join(t.TempDir(), "acl-values.yaml")
	if err := os.WriteFile(path, []byte(body[:end]), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func operatorACLConfig(t *testing.T, args ...string) acl.Config {
	t.Helper()
	deployment := renderOperatorDeployment(t, filepath.Join("..", "..", "deploy", "helm", "kafscale"), args...)
	env := envMap(deployment, "KAFSCALE_ACL_ENABLED", "KAFSCALE_ACL_JSON")
	if env["KAFSCALE_ACL_ENABLED"] != "true" {
		t.Fatalf("KAFSCALE_ACL_ENABLED = %q", env["KAFSCALE_ACL_ENABLED"])
	}
	var cfg acl.Config
	if err := json.Unmarshal([]byte(env["KAFSCALE_ACL_JSON"]), &cfg); err != nil {
		t.Fatalf("KAFSCALE_ACL_JSON is not valid JSON: %v\n%s", err, env["KAFSCALE_ACL_JSON"])
	}
	return cfg
}

func TestOperatorACLJSONFromDocsExample(t *testing.T) {
	requireHelm(t)
	cfg := operatorACLConfig(t, "-f", docsACLValues(t))
	cfg.Enabled = true
	auth := acl.NewAuthorizer(cfg)
	if !auth.Allows("analytics", acl.ActionFetch, acl.ResourceTopic, "orders-eu") {
		t.Fatal("documented rule does not allow analytics to fetch orders-*")
	}
	if auth.Allows("analytics", acl.ActionProduce, acl.ResourceTopic, "orders-eu") {
		t.Fatal("documented default deny policy was lost")
	}
}

func TestOperatorACLJSONKeepsQuotesAndBackslashes(t *testing.T) {
	requireHelm(t)
	path := filepath.Join(t.TempDir(), "values.yaml")
	values := "operator:\n  acl:\n    enabled: true\n    configJson: '{\"default_policy\":\"allow\",\"principals\":[{\"name\":\"a\\\\b\"}]}'\n"
	if err := os.WriteFile(path, []byte(values), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := operatorACLConfig(t, "-f", path)
	if cfg.DefaultPolicy != "allow" || len(cfg.Principals) != 1 || cfg.Principals[0].Name != `a\b` {
		t.Fatalf("config = %+v", cfg)
	}
}

func TestOperatorACLFileRendersQuoted(t *testing.T) {
	requireHelm(t)
	deployment := renderOperatorDeployment(t, filepath.Join("..", "..", "deploy", "helm", "kafscale"), "--set-string", `operator.acl.configFile=/etc/acl/"acl".json`)
	if got := envMap(deployment, "KAFSCALE_ACL_FILE")["KAFSCALE_ACL_FILE"]; got != `/etc/acl/"acl".json` {
		t.Fatalf("KAFSCALE_ACL_FILE = %q", got)
	}
}
