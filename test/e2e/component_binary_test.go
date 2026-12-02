// Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
// Licensed under the Apache License, Version 2.0 (the "License").

//go:build e2e

package e2e

import (
	"os/exec"
	"path/filepath"
	"testing"
)

func buildComponents(t *testing.T, components ...string) map[string]string {
	t.Helper()
	dir := t.TempDir()
	binaries := make(map[string]string, len(components))
	for _, component := range components {
		binary := filepath.Join(dir, component)
		build := exec.Command("go", "build", "-o", binary, filepath.Join(repoRoot(t), "cmd", component))
		if output, err := build.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v\n%s", component, err, output)
		}
		binaries[component] = binary
	}
	return binaries
}
