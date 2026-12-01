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
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var releaseCharts = map[string]string{
	"deploy/helm/kafscale/Chart.yaml":                                              "2.1.0",
	"addons/processors/iceberg-processor/deploy/helm/iceberg-processor/Chart.yaml": "0.3.0",
	"addons/processors/sql-processor/deploy/helm/sql-processor/Chart.yaml":         "0.3.9",
	"addons/processors/skeleton/deploy/helm/skeleton-processor/Chart.yaml":         "1.0.0",
}

var releaseModules = []string{
	"addons/processors/iceberg-processor/go.mod",
	"addons/processors/sql-processor/go.mod",
	"addons/processors/skeleton/go.mod",
}

type releaseFixture struct {
	t      *testing.T
	dir    string
	remote string
	files  map[string]string
}

func newReleaseFixture(t *testing.T) *releaseFixture {
	t.Helper()
	t.Setenv("GIT_CONFIG_GLOBAL", "/dev/null")
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	for _, key := range []string{"GIT_AUTHOR_NAME", "GIT_COMMITTER_NAME"} {
		t.Setenv(key, "Fixture")
	}
	for _, key := range []string{"GIT_AUTHOR_EMAIL", "GIT_COMMITTER_EMAIL"} {
		t.Setenv(key, "fixture@example.invalid")
	}
	root := t.TempDir()
	f := &releaseFixture{t: t, dir: filepath.Join(root, "repo"), remote: filepath.Join(root, "remote.git"), files: make(map[string]string)}
	source := repoRoot(t)
	version := regexp.MustCompile(`(?m)^version: .*$`)
	for path, chartVersion := range releaseCharts {
		data, err := os.ReadFile(filepath.Join(source, path))
		if err != nil {
			t.Fatal(err)
		}
		f.files[path] = version.ReplaceAllString(string(data), "version: "+chartVersion)
	}
	for _, path := range append(releaseModules, "scripts/release.sh") {
		data, err := os.ReadFile(filepath.Join(source, path))
		if err != nil {
			t.Fatal(err)
		}
		f.files[path] = string(data)
	}
	f.files["docs/releases/v2.1.0.md"] = "# v2.1.0\n"
	for path, content := range f.files {
		f.write(path, content)
	}
	f.git(root, "init", "--bare", "--initial-branch=main", f.remote)
	f.git(f.dir, "init", "--initial-branch=main")
	f.git(f.dir, "add", ".")
	f.git(f.dir, "commit", "-m", "base")
	f.git(f.dir, "tag", "v2.1.0")
	f.git(f.dir, "remote", "add", "origin", f.remote)
	return f
}

func (f *releaseFixture) write(path, content string) {
	f.t.Helper()
	full := filepath.Join(f.dir, path)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		f.t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		f.t.Fatal(err)
	}
}

func (f *releaseFixture) setMainChartVersion(version string) {
	path := "deploy/helm/kafscale/Chart.yaml"
	f.write(path, regexp.MustCompile(`(?m)^version: .*$`).ReplaceAllString(f.read(path), "version: "+version))
	f.git(f.dir, "commit", "-am", "main chart version")
}

func (f *releaseFixture) read(path string) string {
	f.t.Helper()
	data, err := os.ReadFile(filepath.Join(f.dir, path))
	if err != nil {
		f.t.Fatal(err)
	}
	return string(data)
}

func (f *releaseFixture) git(dir string, args ...string) string {
	f.t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		f.t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func (f *releaseFixture) release(tag string) (string, error) {
	cmd := exec.Command("bash", "scripts/release.sh", "-tag", tag)
	cmd.Dir = f.dir
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func TestReleaseScriptVersions(t *testing.T) {
	for _, tc := range []struct {
		tag   string
		chart string
		addon map[string]string
	}{
		{"v2.1.1", "2.1.1", map[string]string{"iceberg-processor": "0.3.1", "sql-processor": "0.3.10", "skeleton-processor": "1.0.1"}},
		{"v2.2.0", "2.2.0", map[string]string{"iceberg-processor": "0.3.1", "sql-processor": "0.3.10", "skeleton-processor": "1.0.1"}},
		{"v3.0.0", "3.0.0", map[string]string{"iceberg-processor": "0.3.1", "sql-processor": "0.3.10", "skeleton-processor": "1.0.1"}},
		{"v2.10.0", "2.10.0", map[string]string{"iceberg-processor": "0.3.1", "sql-processor": "0.3.10", "skeleton-processor": "1.0.1"}},
	} {
		t.Run(tc.tag, func(t *testing.T) {
			f := newReleaseFixture(t)
			if out, err := f.release(tc.tag); err != nil {
				t.Fatalf("release: %v\n%s", err, out)
			}
			for path, before := range f.files {
				want := before
				switch {
				case strings.HasSuffix(path, "Chart.yaml"):
					version := tc.chart
					if path != "deploy/helm/kafscale/Chart.yaml" {
						version = tc.addon[filepath.Base(filepath.Dir(path))]
					}
					want = regexp.MustCompile(`(?m)^version: .*$`).ReplaceAllString(want, "version: "+version)
					want = regexp.MustCompile(`(?m)^appVersion: .*$`).ReplaceAllString(want, `appVersion: "`+tc.tag+`"`)
				case strings.HasSuffix(path, "go.mod"):
					want = regexp.MustCompile(`(github.com/KafScale/platform/v2) v[0-9]+\.[0-9]+\.[0-9]+`).ReplaceAllString(want, "${1} "+tc.tag)
				}
				if got := f.read(path); got != want {
					t.Fatalf("%s after release:\n%s\nwant:\n%s", path, got, want)
				}
			}
			if !strings.Contains(f.files["addons/processors/iceberg-processor/go.mod"], "github.com/KafScale/platform/v2 v") || !strings.Contains(f.read("addons/processors/iceberg-processor/go.mod"), "github.com/KafScale/platform/v2 "+tc.tag) {
				t.Fatal("iceberg processor go.mod was not moved to the release tag")
			}
			if _, err := os.Stat(filepath.Join(f.dir, "docs/releases", tc.tag+".md")); err != nil {
				t.Fatal(err)
			}
			if status := f.git(f.dir, "status", "--porcelain"); status != "" {
				t.Fatalf("release left uncommitted changes:\n%s", status)
			}
			if pushed, local := f.git(f.remote, "rev-parse", "prep-"+tc.tag), f.git(f.dir, "rev-parse", "HEAD"); pushed != local {
				t.Fatalf("pushed %s, local %s", pushed, local)
			}
		})
	}
}

func TestReleaseScriptRejects(t *testing.T) {
	for _, tc := range []struct {
		name, tag, message string
		setup              func(*releaseFixture)
	}{
		{"same_version", "v2.1.0", "must be newer than the current 2.1.0", nil},
		{"older_patch", "v2.0.9", "must be newer than the current 2.1.0", nil},
		{"older_major", "v1.9.9", "must be newer than the current 2.1.0", nil},
		{"bad_tag", "2.1.1", "Tag must match vX.Y.Z", nil},
		{"prerelease_tag", "v2.1.1-rc1", "Tag must match vX.Y.Z", nil},
		{"existing_notes", "v2.1.1", "Release notes already exist", func(f *releaseFixture) {
			f.write("docs/releases/v2.1.1.md", "# v2.1.1\n")
			f.git(f.dir, "add", ".")
			f.git(f.dir, "commit", "-m", "notes")
		}},
		{"bad_addon_version", "v2.1.1", "must match X.Y.Z, got: 0.3", func(f *releaseFixture) {
			path := "addons/processors/sql-processor/deploy/helm/sql-processor/Chart.yaml"
			f.write(path, regexp.MustCompile(`(?m)^version: .*$`).ReplaceAllString(f.read(path), "version: 0.3"))
			f.git(f.dir, "commit", "-am", "short version")
		}},
		{"short_main_version", "v2.1.1", "Chart version in deploy/helm/kafscale/Chart.yaml must match X.Y.Z, got: 2.1", func(f *releaseFixture) {
			f.setMainChartVersion("2.1")
		}},
		{"prerelease_main_version", "v2.1.1", "must match X.Y.Z, got: 2.1.1-rc1", func(f *releaseFixture) {
			f.setMainChartVersion("2.1.1-rc1")
		}},
		{"empty_main_version", "v2.1.1", "must match X.Y.Z, got: ", func(f *releaseFixture) {
			f.setMainChartVersion("")
		}},
		{"no_processor_charts", "v2.1.1", "No processor charts found", func(f *releaseFixture) {
			f.git(f.dir, "rm", "-q", "-r", "addons/processors/iceberg-processor/deploy", "addons/processors/sql-processor/deploy", "addons/processors/skeleton/deploy")
			f.git(f.dir, "commit", "-m", "no charts")
		}},
		{"no_processor_modules", "v2.1.1", "No processor go.mod files found", func(f *releaseFixture) {
			f.git(f.dir, "rm", "-q", "addons/processors/iceberg-processor/go.mod", "addons/processors/sql-processor/go.mod", "addons/processors/skeleton/go.mod")
			f.git(f.dir, "commit", "-m", "no modules")
		}},
		{"dirty_tree", "v2.1.1", "Working tree is dirty", func(f *releaseFixture) {
			f.write("untracked.txt", "x\n")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newReleaseFixture(t)
			if tc.setup != nil {
				tc.setup(f)
			}
			head := f.git(f.dir, "rev-parse", "HEAD")
			chartBefore := f.read("deploy/helm/kafscale/Chart.yaml")
			out, err := f.release(tc.tag)
			if err == nil || !strings.Contains(out, tc.message) {
				t.Fatalf("release %s: err=%v\n%s", tc.tag, err, out)
			}
			if branch := f.git(f.dir, "branch", "--show-current"); branch != "main" || f.git(f.dir, "rev-parse", "HEAD") != head {
				t.Fatalf("failed release moved to %s", branch)
			}
			if branches := f.git(f.dir, "branch", "--list", "prep-*"); branches != "" {
				t.Fatalf("failed release created %s", branches)
			}
			if chart := f.read("deploy/helm/kafscale/Chart.yaml"); chart != chartBefore {
				t.Fatalf("failed release changed the chart:\n%s", chart)
			}
		})
	}
}
