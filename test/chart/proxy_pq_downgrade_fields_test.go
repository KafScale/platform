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

	"sigs.k8s.io/yaml"
)

func TestDowngradePolicyComparesEverySpecField(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("Helm is required")
	}
	out, err := helmTemplate(t, "--api-versions", "admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy", "--set", "operator.proxyTLSFloorGuard.enabled=true")
	if err != nil {
		t.Fatal(err, out)
	}
	var sameSpec string
	for _, doc := range strings.Split(out, "\n---") {
		if !strings.Contains(doc, "name: default-pq-operator-pq-downgrade\n") || !strings.Contains(doc, "kind: ValidatingAdmissionPolicy\n") {
			continue
		}
		var policy struct {
			Spec struct {
				Variables []struct {
					Name       string `json:"name"`
					Expression string `json:"expression"`
				} `json:"variables"`
				Validations []struct {
					Expression string `json:"expression"`
				} `json:"validations"`
			} `json:"spec"`
		}
		if err := yaml.Unmarshal([]byte(doc), &policy); err != nil {
			t.Fatal(err)
		}
		for _, variable := range policy.Spec.Variables {
			if variable.Name == "sameSpec" {
				sameSpec = variable.Expression
			}
		}
		used := false
		for _, validation := range policy.Spec.Validations {
			used = used || strings.Contains(validation.Expression, "!variables.oldAllow || variables.sameSpec")
		}
		if !used {
			t.Fatal("the downgrade policy must use sameSpec while allowDowngrade is true")
		}
	}
	if sameSpec == "" {
		t.Fatal("the downgrade policy has no sameSpec variable")
	}
	for _, want := range []string{"variables.newProfile == variables.oldProfile", "variables.newRequire == variables.oldRequire"} {
		if !strings.Contains(sameSpec, want) {
			t.Fatal("sameSpec must compare", want)
		}
	}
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
	keys := func(value map[string]any) []string {
		var names []string
		for name := range value {
			names = append(names, name)
		}
		slices.Sort(names)
		return names
	}
	for _, version := range crd.Spec.Versions {
		spec := dig(t, version.Schema, "openAPIV3Schema", "properties", "spec", "properties")
		for _, field := range keys(spec) {
			if field == "proxy" {
				continue
			}
			if !strings.Contains(sameSpec, "object.spec."+field+" == oldObject.spec."+field) {
				t.Errorf("%s: sameSpec does not compare spec.%s", version.Name, field)
			}
		}
		proxy := dig(t, spec, "proxy", "properties")
		tls := dig(t, proxy, "tls", "properties")
		pq := dig(t, tls, "pq", "properties")
		if got := strings.Join(keys(proxy), ",") + "/" + strings.Join(keys(tls), ",") + "/" + strings.Join(keys(pq), ","); got != "tls/pq/allowDowngrade,profile,requirePQ" {
			t.Errorf("%s: spec.proxy has fields that sameSpec does not compare: %s", version.Name, got)
		}
	}
}
