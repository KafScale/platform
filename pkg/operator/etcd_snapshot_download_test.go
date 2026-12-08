// Copyright 2025 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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

package operator

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestSnapshotDownloadRenderedScript(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Fatal(err)
	}
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Fatal(err)
	}
	timeout, err := exec.LookPath("timeout")
	if err != nil {
		t.Fatal(err)
	}
	const older, newer = "20261101000000.db", "20261102000000.db"
	objects := func(prefix string, copied bool) []map[string]string {
		result := []map[string]string{
			{"Key": prefix + older, "LastModified": "2026-11-01T00:00:00Z"},
			{"Key": prefix + "health/access-probe.txt", "LastModified": "2026-11-07T00:00:00Z"},
			{"Key": prefix + newer, "LastModified": "2026-11-02T00:00:00Z"},
		}
		if copied {
			result[0]["LastModified"] = "2026-11-30T00:00:01Z"
			result[2]["LastModified"] = "2026-11-30T00:00:00Z"
		}
		return result
	}
	now := time.Now().UTC()
	modified := func(age time.Duration, layout string) string { return now.Add(-age).Format(layout) }
	const cliLayout = "2006-01-02T15:04:05+00:00"
	legacy := func(entries ...string) []map[string]string {
		var result []map[string]string
		for i := 0; i < len(entries); i += 2 {
			result = append(result, map[string]string{"Key": "etcd-snapshots/" + entries[i], "LastModified": entries[i+1]})
		}
		return result
	}
	tests := []struct {
		name, prefix, want, raw     string
		objects                     []map[string]string
		missingPython, brokenPython bool
		wantError                   string
		failures, exit, calls       int
		legacy                      []map[string]string
		legacyRaw                   string
		legacyExit, legacyCalls     int
		wantBucket                  string
		noLegacyBucket              bool
	}{
		{name: "copied_older_key_has_newer_time", prefix: "snap", objects: objects("snap/", true), want: "snap/" + newer, calls: 1},
		{name: "key_order_across_years", prefix: "snap", want: "snap/20270101000000.db", calls: 1, objects: []map[string]string{
			{"Key": "snap/20261231235959.db", "LastModified": "2026-12-31T23:59:59Z"},
			{"Key": "snap/20270101000000.db", "LastModified": "2026-11-01T00:00:00Z"},
			{"Key": "snap/20260909090909.db", "LastModified": "2027-02-01T00:00:00Z"},
			{"Key": "snap/20270101000000.db.sha256", "LastModified": "2027-03-01T00:00:00Z"},
		}},
		{name: "partial_stdout_nonzero", prefix: "snap", objects: objects("snap/", false), raw: `"snap/partial.db"`, failures: 1, exit: 1, want: "snap/" + newer, calls: 2},
		{name: "partial_stdout_timeout", prefix: "snap", objects: objects("snap/", false), raw: `"snap/partial.db"`, failures: 1, exit: 124, want: "snap/" + newer, calls: 2},
		{name: "persistent_partial_failure", prefix: "snap", raw: `"snap/partial.db"`, failures: 15, exit: 1, calls: 15, wantError: "could not list snapshots successfully"},
		{name: "persistent_no_output_failure", prefix: "snap", failures: 15, exit: 1, calls: 15, wantError: "could not list snapshots successfully"},
		{name: "failures_then_empty", prefix: "snap", failures: 2, exit: 1, calls: 3, legacyCalls: 1},
		{name: "failures_then_snapshot", prefix: "snap", raw: `"snap/partial.db"`, failures: 2, exit: 1, objects: objects("snap/", false), want: "snap/" + newer, calls: 3},
		{name: "multiple_keys", prefix: "snap", raw: "snap/a.db\nsnap/b.db", calls: 1, wantError: "could not decode snapshot listing"},
		{name: "multiple_json_keys", prefix: "snap", raw: `["snap/a.db","snap/b.db"]`, calls: 1, wantError: "could not decode snapshot listing"},
		{name: "single_json_key", prefix: "snap", raw: `"snap/20261101000000.db"`, calls: 1, wantError: "could not decode snapshot listing"},
		{name: "non_string_key", prefix: "snap", raw: `[[20261101000000, "2026-11-07T00:00:00Z"]]`, calls: 1, wantError: "could not decode snapshot listing"},
		{name: "non_timestamp_keys_ignored", prefix: "snap", want: "snap/" + older, calls: 1, objects: []map[string]string{
			{"Key": "snap/" + older, "LastModified": "2026-11-01T00:00:00Z"},
			{"Key": "snap/zzz.db", "LastModified": "2026-11-07T00:00:00Z"},
			{"Key": "snap/backup.db", "LastModified": "2026-11-07T00:00:00Z"},
			{"Key": "snap/manual/20991231235959.db", "LastModified": "2026-11-07T00:00:00Z"},
			{"Key": "snap/20991231235959.db.sha256", "LastModified": "2026-11-07T00:00:00Z"},
			{"Key": "snap/2099123123595.db", "LastModified": "2026-11-07T00:00:00Z"},
			{"Key": "snap/209912312359590.db", "LastModified": "2026-11-07T00:00:00Z"},
			{"Key": "snap/x20991231235959.db", "LastModified": "2026-11-07T00:00:00Z"},
			{"Key": "snap/20991231235959.DB", "LastModified": "2026-11-07T00:00:00Z"},
		}},
		{name: "only_non_timestamp_keys", prefix: "snap", calls: 1, legacyCalls: 1, objects: []map[string]string{
			{"Key": "snap/zzz.db", "LastModified": "2026-11-07T00:00:00Z"},
			{"Key": "snap/manual/20991231235959.db", "LastModified": "2026-11-07T00:00:00Z"},
			{"Key": "snap/20261101000000.db.sha256", "LastModified": "2026-11-07T00:00:00Z"},
			{"Key": "snap/2026110100000.db", "LastModified": "2026-11-07T00:00:00Z"},
			{"Key": "snap/202611010000000.db", "LastModified": "2026-11-07T00:00:00Z"},
		}},
		{name: "missing_python", prefix: "snap", missingPython: true, wantError: "python is required to decode etcd snapshot listings"},
		{name: "broken_python", prefix: "snap", brokenPython: true, calls: 1, wantError: "could not decode snapshot listing"},
		{name: "malformed_successful_listing", prefix: "snap", raw: `{broken`, calls: 1, wantError: "could not decode snapshot listing"},
		{name: "invalid_listing_before_empty", prefix: "snap", raw: `{broken`, failures: 1, calls: 1, wantError: "could not decode snapshot listing"},
		{name: "invalid_listing_does_not_retry", prefix: "snap", raw: `{broken`, failures: 1, objects: objects("snap/", false), wantError: "could not decode snapshot listing", calls: 1},
		{name: "empty_bucket", prefix: "snap", calls: 1, legacyCalls: 1},
		{name: "no_snapshots", prefix: "snap", objects: []map[string]string{{"Key": "snap/health/check.txt", "LastModified": "2026-11-07"}}, calls: 1, legacyCalls: 1},
		{name: "literal_metacharacters", prefix: "s[nap].*+?$^(x)|'`", objects: objects("s[nap].*+?$^(x)|'`/", false), want: "s[nap].*+?$^(x)|'`/" + newer, calls: 1},
		{name: "key_whitespace_unicode", prefix: "snap", calls: 1, legacyCalls: 1, objects: []map[string]string{
			{"Key": "snap/sub dir/quote\"tab\tline\né.db", "LastModified": "2026-11-07"},
			{"Key": "snap/quote\"tab\tline\né.db", "LastModified": "2026-11-07"},
			{"Key": "snap/２０２６１１０１００００００.db", "LastModified": "2026-11-07"},
		}},
		{name: "empty_prefix", objects: objects("", false), want: newer, calls: 1},
		{name: "legacy_newest_key_direct_child", prefix: "snap", calls: 1, legacyCalls: 1, wantBucket: "old-backups", want: "etcd-snapshots/20261125000000.db", legacy: append(
			legacy("20261124000000.db", modified(time.Hour, cliLayout), "20261125000000.db", modified(2*time.Hour, cliLayout), "20261125000000.db.sha256", modified(time.Hour, cliLayout)),
			map[string]string{"Key": "etcd-snapshots/other/demo/20261129000000.db", "LastModified": modified(time.Hour, cliLayout)})},
		{name: "legacy_non_timestamp_keys_ignored", prefix: "snap", calls: 1, legacyCalls: 1, wantBucket: "old-backups", want: "etcd-snapshots/20261124000000.db", legacy: legacy(
			"20261124000000.db", modified(time.Hour, cliLayout),
			"zzz.db", modified(time.Hour, cliLayout),
			"backup.db", modified(time.Hour, cliLayout),
			"20991231235959.db.sha256", modified(time.Hour, cliLayout),
			"2099123123595.db", modified(time.Hour, cliLayout),
			"209912312359590.db", modified(time.Hour, cliLayout),
		)},
		{name: "legacy_non_timestamp_bad_time_ignored", prefix: "snap", calls: 1, legacyCalls: 1, wantBucket: "old-backups", want: "etcd-snapshots/20261124000000.db", legacyRaw: `[["etcd-snapshots/20261124000000.db", "` + modified(time.Hour, cliLayout) + `"], ["etcd-snapshots/backup.db", "yesterday"]]`},
		{name: "legacy_nested_only", prefix: "snap", calls: 1, legacyCalls: 1, legacy: []map[string]string{{"Key": "etcd-snapshots/other/demo/20261129000000.db", "LastModified": modified(time.Hour, cliLayout)}}},
		{name: "legacy_all_stale", prefix: "snap", calls: 1, legacyCalls: 1, legacy: legacy("20261101000000.db", modified(8*24*time.Hour, cliLayout), "20261102000000.db", modified(7*24*time.Hour+time.Minute, cliLayout))},
		{name: "legacy_stale_newer_key_ignored", prefix: "snap", calls: 1, legacyCalls: 1, wantBucket: "old-backups", want: "etcd-snapshots/20261101000000.db", legacy: legacy("20261101000000.db", modified(6*24*time.Hour, cliLayout), "20261102000000.db", modified(8*24*time.Hour, cliLayout))},
		{name: "legacy_time_formats", prefix: "snap", calls: 1, legacyCalls: 1, wantBucket: "old-backups", want: "etcd-snapshots/20261104000000.db", legacy: legacy(
			"20261101000000.db", modified(time.Hour, "2006-01-02T15:04:05.000000+00:00"),
			"20261102000000.db", modified(time.Hour, "2006-01-02T15:04:05Z"),
			"20261103000000.db", now.Add(-7*24*time.Hour+time.Hour).In(time.FixedZone("", 2*3600)).Format("2006-01-02T15:04:05-07:00"),
			"20261104000000.db", now.Add(-7*24*time.Hour+time.Hour).In(time.FixedZone("", -5*3600)).Format("2006-01-02T15:04:05-0700"),
			"20261105000000.db", now.Add(-7*24*time.Hour-time.Hour).In(time.FixedZone("", -5*3600)).Format("2006-01-02T15:04:05-07:00"),
		)},
		{name: "legacy_empty", prefix: "snap", calls: 1, legacyCalls: 1},
		{name: "legacy_missing_bucket", prefix: "snap", calls: 1, legacyCalls: 1, legacyExit: 254},
		{name: "legacy_undecodable", prefix: "snap", calls: 1, legacyCalls: 1, legacyRaw: "{broken"},
		{name: "legacy_bad_timestamp", prefix: "snap", calls: 1, legacyCalls: 1, legacyRaw: `[["etcd-snapshots/20261101000000.db", "yesterday"]]`},
		{name: "legacy_not_read_when_new_exists", prefix: "snap", objects: objects("snap/", false), want: "snap/" + newer, calls: 1, legacy: legacy("20261201000000.db", modified(time.Hour, cliLayout))},
		{name: "legacy_disabled_by_bucket_override", prefix: "snap", calls: 1, noLegacyBucket: true, legacy: legacy("20261124000000.db", modified(time.Hour, cliLayout))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(operatorEtcdEndpointsEnv, "")
			cluster := testCluster("snapshot-script", nil)
			scheme := testScheme(t)
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster).Build()
			if _, err := EnsureEtcd(context.Background(), c, scheme, cluster); err != nil {
				t.Fatal(err)
			}
			sts := &appsv1.StatefulSet{}
			assertFound(t, c, sts, cluster.Namespace, cluster.Name+"-etcd")
			script := ""
			for _, ic := range sts.Spec.Template.Spec.InitContainers {
				if ic.Name == "snapshot-download" {
					script = ic.Command[2]
				}
			}
			if script == "" {
				t.Fatal("snapshot-download script missing")
			}
			dir := t.TempDir()
			script = strings.ReplaceAll(script, "/var/lib/etcd", filepath.Join(dir, "data"))
			script = strings.ReplaceAll(script, "/snapshots/etcd-snapshot.db", filepath.Join(dir, "snapshot.db"))
			fixture := map[string]interface{}{"objects": tt.objects, "raw": tt.raw, "failures": tt.failures, "exit": tt.exit, "prefix": tt.prefix, "legacy": tt.legacy, "legacy_raw": tt.legacyRaw, "legacy_exit": tt.legacyExit}
			data, err := json.Marshal(fixture)
			if err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(filepath.Join(dir, "fixture.json"), data, 0600); err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(filepath.Join(dir, "aws"), []byte("#!"+python+"\n"+snapshotAWSStub), 0700); err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(filepath.Join(dir, "sleep"), []byte("#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$SNAPSHOT_STUB_DIR/sleeps\"\n"), 0700); err != nil {
				t.Fatal(err)
			}
			if tt.brokenPython {
				if err = os.WriteFile(filepath.Join(dir, "python"), []byte("#!/bin/sh\nexit 7\n"), 0700); err != nil {
					t.Fatal(err)
				}
			} else if !tt.missingPython {
				if err = os.Symlink(python, filepath.Join(dir, "python")); err != nil {
					t.Fatal(err)
				}
			}
			if err = os.Symlink(timeout, filepath.Join(dir, "timeout")); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", dir)
			t.Setenv("SNAPSHOT_STUB_DIR", dir)
			t.Setenv("SNAPSHOT_BUCKET", "backups")
			t.Setenv("SNAPSHOT_PREFIX", tt.prefix)
			if tt.noLegacyBucket {
				t.Setenv("LEGACY_SNAPSHOT_BUCKET", "")
				t.Setenv("LEGACY_SNAPSHOT_PREFIX", "")
			} else {
				t.Setenv("LEGACY_SNAPSHOT_BUCKET", "old-backups")
				t.Setenv("LEGACY_SNAPSHOT_PREFIX", "etcd-snapshots")
			}
			t.Setenv("AWS_MAX_ATTEMPTS", "1")
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			out, err := exec.CommandContext(ctx, bash, "-c", script).CombinedOutput()
			if tt.wantError != "" {
				if err == nil {
					t.Fatalf("invalid decoder/listing returned success\n%s", out)
				}
				if !strings.Contains(string(out), tt.wantError) {
					t.Fatalf("missing error %q\n%s", tt.wantError, out)
				}
				if strings.Contains(string(out), "no snapshot found in s3://backups/snap\n") {
					t.Fatalf("invalid decoder/listing treated as empty bucket\n%s", out)
				}
			} else if err != nil {
				t.Fatalf("rendered script: %v\n%s", err, out)
			}
			copied, err := os.ReadFile(filepath.Join(dir, "copied.json"))
			if tt.want == "" {
				if !os.IsNotExist(err) {
					t.Fatalf("unexpected copy %s: %v\n%s", copied, err, out)
				}
			} else {
				if err != nil {
					t.Fatalf("missing copy: %v\n%s", err, out)
				}
				var args []string
				if err = json.Unmarshal(copied, &args); err != nil {
					t.Fatal(err)
				}
				bucket := tt.wantBucket
				if bucket == "" {
					bucket = "backups"
				}
				if len(args) != 2 || args[0] != "s3://"+bucket+"/"+tt.want || args[1] != filepath.Join(dir, "snapshot.db") {
					t.Fatalf("copy args %q, want key %q", args, tt.want)
				}
			}
			legacyCount, err := os.ReadFile(filepath.Join(dir, "legacy_calls"))
			if tt.legacyCalls == 0 {
				if !os.IsNotExist(err) {
					t.Fatalf("legacy location read %s times, want 0\n%s", legacyCount, out)
				}
			} else if string(legacyCount) != fmt.Sprint(tt.legacyCalls) {
				t.Fatalf("legacy listing calls %s, want %d\n%s", legacyCount, tt.legacyCalls, out)
			}
			sleeps, err := os.ReadFile(filepath.Join(dir, "sleeps"))
			if err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
			wantSleeps := 0
			if tt.exit != 0 {
				wantSleeps = min(tt.failures, 14)
			}
			if got, want := strings.Count(string(sleeps), "\n"), wantSleeps; got != want {
				t.Fatalf("retry sleeps %d, want %d\n%s", got, want, out)
			}
			count, err := os.ReadFile(filepath.Join(dir, "calls"))
			if tt.calls == 0 && os.IsNotExist(err) {
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if string(count) != fmt.Sprint(tt.calls) {
				t.Fatalf("listing calls %s, want %d\n%s", count, tt.calls, out)
			}
		})
	}
}

const snapshotAWSStub = `import json, os, sys
from pathlib import Path
root = Path(os.environ["SNAPSHOT_STUB_DIR"])
fixture = json.loads((root / "fixture.json").read_text())
args = sys.argv[1:]
def option(name):
    return args[args.index(name) + 1]
assert option("--cli-connect-timeout") == "2"
assert option("--cli-read-timeout") == "5"
assert os.environ["AWS_MAX_ATTEMPTS"] == "1"
if "cp" in args:
    (root / "copied.json").write_text(json.dumps(args[args.index("cp")+1:]))
    sys.exit(0)
assert "list-objects-v2" in args
assert option("--delimiter") == "/"
assert option("--query") == "Contents[].[Key, LastModified]"
assert option("--output") == "json"
assert "--no-paginate" not in args and "--max-items" not in args
def direct_children(items, prefix):
    rows = [[o["Key"], o["LastModified"]] for o in (items or []) if o["Key"].startswith(prefix) and "/" not in o["Key"][len(prefix):]]
    return rows if rows else None
if option("--bucket") == "old-backups":
    assert option("--prefix") == "etcd-snapshots/"
    legacy_counter = root / "legacy_calls"
    legacy_counter.write_text(str(int(legacy_counter.read_text()) + 1 if legacy_counter.exists() else 1))
    if fixture["legacy_exit"]:
        print("An error occurred (NoSuchBucket) when calling the ListObjectsV2 operation", file=sys.stderr)
        sys.exit(fixture["legacy_exit"])
    if fixture["legacy_raw"]:
        print(fixture["legacy_raw"])
        sys.exit(0)
    print(json.dumps(direct_children(fixture["legacy"], "etcd-snapshots/")))
    sys.exit(0)
assert option("--bucket") == "backups"
prefix = fixture["prefix"] + ("/" if fixture["prefix"] else "")
assert option("--prefix") == prefix
counter = root / "calls"
count = int(counter.read_text()) + 1 if counter.exists() else 1
counter.write_text(str(count))
if count <= fixture["failures"]:
    if fixture["raw"]:
        print(fixture["raw"])
    sys.exit(fixture["exit"])
if fixture["raw"] and not fixture["failures"]:
    print(fixture["raw"])
    sys.exit(0)
print(json.dumps(direct_children(fixture["objects"], prefix)))
`
