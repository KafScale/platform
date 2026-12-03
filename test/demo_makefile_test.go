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

package test

import (
	"strings"
	"testing"
)

func makeTargetBlock(t *testing.T, makefile, target string) []string {
	t.Helper()
	var block []string
	in := false
	for _, line := range strings.Split(makefile, "\n") {
		if strings.HasPrefix(line, target+":") {
			in = true
			block = append(block, line)
			continue
		}
		if !in {
			continue
		}
		if strings.HasPrefix(line, "\t") || strings.TrimSpace(line) == "" {
			block = append(block, line)
			continue
		}
		break
	}
	if len(block) == 0 {
		t.Fatalf("Makefile has no %s target", target)
	}
	return block
}

func TestDemoPlatformBootstrapKeepsOtherKindClusters(t *testing.T) {
	makefile := readRepoDoc(t, "Makefile")
	block := strings.Join(makeTargetBlock(t, makefile, "demo-platform-bootstrap"), "\n")
	if strings.Contains(block, "clean-kind-all") {
		t.Error("demo-platform-bootstrap must not run clean-kind-all, which deletes every kind cluster")
	}
	if !strings.Contains(block, "$(MAKE) clean-kind-e2e") {
		t.Error("demo-platform-bootstrap must clean only the kafscale-e2e clusters with clean-kind-e2e")
	}
	if !strings.Contains(block, "kind delete cluster --name $(KAFSCALE_KIND_CLUSTER)") {
		t.Error("demo-platform-bootstrap must delete only its own kind cluster")
	}
}

func TestOnlyExplicitTargetRunsCleanKindAll(t *testing.T) {
	makefile := readRepoDoc(t, "Makefile")
	for _, line := range strings.Split(makefile, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, ".PHONY") || strings.HasPrefix(line, "clean-kind-all:") {
			continue
		}
		if strings.Contains(line, "clean-kind-all") && !strings.HasPrefix(trimmed, "#") {
			t.Errorf("only an explicit make clean-kind-all may delete every kind cluster: %q", trimmed)
		}
	}
}
