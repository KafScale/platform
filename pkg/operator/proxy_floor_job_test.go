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

package operator

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

const floorCRDDoc = `apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: clusterproxytlsfloors.kafscale.io
spec:
  group: kafscale.io
`

func floorJobClient(t *testing.T, funcs interceptor.Funcs, objs ...client.Object) client.Client {
	t.Helper()
	return fake.NewClientBuilder().WithScheme(guardScheme(t)).WithObjects(objs...).WithInterceptorFuncs(funcs).Build()
}

func establishing(probes *int) interceptor.Funcs {
	return interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			u, ok := obj.(*unstructured.Unstructured)
			if ok && u.GroupVersionKind() == floorCRDGVK {
				if err := c.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				unstructured.RemoveNestedField(u.Object, "status")
				return unstructured.SetNestedSlice(u.Object, []any{map[string]any{"type": "Established", "status": "True"}}, "status", "conditions")
			}
			if ok && u.GroupVersionKind() == proxyTLSFloorGVK && key.Name == "kafscale-crd-probe" {
				*probes++
				if *probes == 1 {
					return &meta.NoKindMatchError{GroupKind: schema.GroupKind{Group: "kafscale.io", Kind: "ClusterProxyTLSFloor"}}
				}
				return apierrors.NewNotFound(schema.GroupResource{Group: "kafscale.io", Resource: "clusterproxytlsfloors"}, key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}
}

func jobFloor(t *testing.T, c client.Client, name string) *unstructured.Unstructured {
	t.Helper()
	floor := &unstructured.Unstructured{}
	floor.SetGroupVersionKind(proxyTLSFloorGVK)
	if err := c.Get(context.Background(), client.ObjectKey{Name: name}, floor); err != nil {
		t.Fatal(err)
	}
	return floor
}

func baseJob() FloorJobOptions {
	return FloorJobOptions{
		FloorName:   "proxy.rel",
		Instance:    "rel",
		Namespace:   "proxy",
		Profile:     "hybrid-cnsa",
		RequirePQ:   true,
		Image:       "registry/proxy:1",
		ServiceType: "ClusterIP",
		Ports:       []string{"kafka"},
		Services:    []string{"rel-proxy"},
	}
}

func TestInstallFloorCRDWaitsUntilServed(t *testing.T) {
	probes := 0
	c := floorJobClient(t, establishing(&probes))
	file := filepath.Join(t.TempDir(), "crd.yaml")
	if err := os.WriteFile(file, []byte(floorCRDDoc), 0o600); err != nil {
		t.Fatal(err)
	}
	opts := FloorJobOptions{CRDFile: file, Timeout: 10 * time.Second}
	broken := filepath.Join(t.TempDir(), "broken.yaml")
	if err := os.WriteFile(broken, []byte("kind: ConfigMap\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := RunProxyTLSFloorJob(context.Background(), c, FloorJobOptions{CRDFile: broken}); err == nil {
		t.Fatal("a file that holds no CRD must fail the job")
	}
	if err := RunProxyTLSFloorJob(context.Background(), c, opts); err != nil {
		t.Fatal(err)
	}
	if probes < 2 {
		t.Fatal("the job must wait until the new kind is served", probes)
	}
	if err := RunProxyTLSFloorJob(context.Background(), c, opts); err != nil {
		t.Fatal("a repeated run must update the CRD without failing", err)
	}
}

func TestInstallFloorCRDFailures(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	c := floorJobClient(t, interceptor.Funcs{})
	if err := RunProxyTLSFloorJob(ctx, c, FloorJobOptions{CRDFile: filepath.Join(dir, "missing.yaml")}); err == nil {
		t.Fatal("a missing CRD file must fail")
	}
	if err := installFloorCRD(ctx, c, []byte("{not: [yaml"), time.Second); err == nil || !strings.Contains(err.Error(), "decode") {
		t.Fatal("an undecodable CRD must fail", err)
	}
	if err := installFloorCRD(ctx, c, []byte("kind: ConfigMap\nmetadata:\n  name: x\n"), time.Second); err == nil || !strings.Contains(err.Error(), "CustomResourceDefinition") {
		t.Fatal("a non CRD document must fail", err)
	}
	boom := errors.New("boom")
	for name, funcs := range map[string]interceptor.Funcs{
		"get": {Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return boom
		}},
		"create": {Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error { return boom }},
	} {
		if err := installFloorCRD(ctx, floorJobClient(t, funcs), []byte(floorCRDDoc), time.Second); !errors.Is(err, boom) {
			t.Fatal(name, err)
		}
	}
	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(floorCRDGVK)
	existing.SetName("clusterproxytlsfloors.kafscale.io")
	update := interceptor.Funcs{Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error { return boom }}
	if err := installFloorCRD(ctx, floorJobClient(t, update, existing), []byte(floorCRDDoc), time.Second); !errors.Is(err, boom) {
		t.Fatal("an update failure must surface", err)
	}
	flaky := 0
	retry := interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if u, ok := obj.(*unstructured.Unstructured); ok && u.GroupVersionKind() == floorCRDGVK {
			flaky++
			if flaky == 2 {
				return boom
			}
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			unstructured.RemoveNestedField(u.Object, "status")
			return unstructured.SetNestedSlice(u.Object, []any{map[string]any{"type": "Established", "status": "True"}}, "status", "conditions")
		}
		return c.Get(ctx, key, obj, opts...)
	}}
	if err := installFloorCRD(ctx, floorJobClient(t, retry), []byte(floorCRDDoc), 5*time.Second); err != nil {
		t.Fatal("a transient read error must be retried", err)
	}
	never := floorJobClient(t, interceptor.Funcs{})
	if err := installFloorCRD(ctx, never, []byte(floorCRDDoc), 600*time.Millisecond); err == nil {
		t.Fatal("a CRD that never becomes established must time out")
	}
	missingProbe := interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if u, ok := obj.(*unstructured.Unstructured); ok && u.GroupVersionKind() == floorCRDGVK {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			unstructured.RemoveNestedField(u.Object, "status")
			return unstructured.SetNestedSlice(u.Object, []any{map[string]any{"type": "Established", "status": "True"}}, "status", "conditions")
		}
		return c.Get(ctx, key, obj, opts...)
	}}
	if err := installFloorCRD(ctx, floorJobClient(t, missingProbe), []byte(floorCRDDoc), 5*time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestApplyHelmFloorLifecycle(t *testing.T) {
	ctx := context.Background()
	c := floorJobClient(t, interceptor.Funcs{})
	opts := baseJob()
	if err := RunProxyTLSFloorJob(ctx, c, opts); err != nil {
		t.Fatal(err)
	}
	created := jobFloor(t, c, opts.FloorName)
	if profile, _, _ := unstructured.NestedString(created.Object, "spec", "profile"); profile != "hybrid-cnsa" {
		t.Fatal(profile)
	}
	if err := RunProxyTLSFloorJob(ctx, c, opts); err != nil {
		t.Fatal("a repeated run must be a no-op", err)
	}
	if jobFloor(t, c, opts.FloorName).GetResourceVersion() != created.GetResourceVersion() {
		t.Fatal("an identical run must not write")
	}

	stronger := opts
	stronger.Profile = "pq-strict"
	if err := RunProxyTLSFloorJob(ctx, c, stronger); err != nil {
		t.Fatal("raising a floor needs no annotation", err)
	}
	if profile, _, _ := unstructured.NestedString(jobFloor(t, c, opts.FloorName).Object, "spec", "profile"); profile != "pq-strict" {
		t.Fatal(profile)
	}

	lowered := opts
	err := RunProxyTLSFloorJob(ctx, c, lowered)
	if err == nil || !strings.Contains(err.Error(), "kubectl annotate clusterproxytlsfloor proxy.rel") {
		t.Fatal("lowering without the annotation must fail with the exact command", err)
	}
	if profile, _, _ := unstructured.NestedString(jobFloor(t, c, opts.FloorName).Object, "spec", "profile"); profile != "pq-strict" {
		t.Fatal("a refused run must not lower", profile)
	}

	lowered.AllowDowngrade = true
	if err := RunProxyTLSFloorJob(ctx, c, lowered); err != nil {
		t.Fatal(err)
	}
	after := jobFloor(t, c, opts.FloorName)
	if profile, _, _ := unstructured.NestedString(after.Object, "spec", "profile"); profile != "hybrid-cnsa" {
		t.Fatal("an allowed downgrade must lower", profile)
	}
	if after.GetAnnotations()[proxyTLSAllowDowngradeAnnotation] != "true" {
		t.Fatal("the annotation stays while allowDowngrade is set")
	}
	if err := RunProxyTLSFloorJob(ctx, c, opts); err != nil {
		t.Fatal(err)
	}
	if _, ok := jobFloor(t, c, opts.FloorName).GetAnnotations()[proxyTLSAllowDowngradeAnnotation]; ok {
		t.Fatal("the annotation is cleared when the downgrade is no longer allowed")
	}

	for name, mutate := range map[string]func(*FloorJobOptions){
		"image":        func(o *FloorJobOptions) { o.Image = "registry/proxy:2" },
		"ports":        func(o *FloorJobOptions) { o.Ports = []string{"kafka", "http"} },
		"services":     func(o *FloorJobOptions) { o.Services = nil },
		"service type": func(o *FloorJobOptions) { o.ServiceType = "LoadBalancer" },
		"instance":     func(o *FloorJobOptions) { o.Instance = "other" },
	} {
		changed := opts
		mutate(&changed)
		if err := RunProxyTLSFloorJob(ctx, c, changed); err == nil {
			t.Fatal("a protected change without the annotation must fail", name)
		}
		changed.AllowDowngrade = true
		if err := RunProxyTLSFloorJob(ctx, c, changed); err != nil {
			t.Fatal(name, err)
		}
		reset := opts
		reset.AllowDowngrade = true
		if err := RunProxyTLSFloorJob(ctx, c, reset); err != nil {
			t.Fatal(name, err)
		}
		if err := RunProxyTLSFloorJob(ctx, c, opts); err != nil {
			t.Fatal(name, err)
		}
	}

	weakerRequire := opts
	weakerRequire.RequirePQ = false
	if err := RunProxyTLSFloorJob(ctx, c, weakerRequire); err == nil {
		t.Fatal("dropping requirePQ without the annotation must fail")
	}
}

func TestApplyHelmFloorRejects(t *testing.T) {
	ctx := context.Background()
	c := floorJobClient(t, interceptor.Funcs{})
	bad := baseJob()
	bad.Profile = "nonsense"
	if err := RunProxyTLSFloorJob(ctx, c, bad); err == nil {
		t.Fatal("an invalid profile must fail")
	}
	noNamespace := baseJob()
	noNamespace.Namespace = ""
	if err := RunProxyTLSFloorJob(ctx, c, noNamespace); err == nil {
		t.Fatal("an empty proxy namespace must fail")
	}
	if err := RunProxyTLSFloorJob(ctx, c, FloorJobOptions{}); err != nil {
		t.Fatal("no floor and no CRD is a no-op", err)
	}
	boom := errors.New("boom")
	failGet := floorJobClient(t, interceptor.Funcs{Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
		return boom
	}})
	if err := RunProxyTLSFloorJob(ctx, failGet, baseJob()); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	failCreate := floorJobClient(t, interceptor.Funcs{Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error { return boom }})
	if err := RunProxyTLSFloorJob(ctx, failCreate, baseJob()); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	seed := floorJobClient(t, interceptor.Funcs{})
	if err := RunProxyTLSFloorJob(ctx, seed, baseJob()); err != nil {
		t.Fatal(err)
	}
	seeded := jobFloor(t, seed, "proxy.rel")
	failUpdate := floorJobClient(t, interceptor.Funcs{Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error { return boom }}, seeded.DeepCopy())
	raise := baseJob()
	raise.Profile = "pq-strict"
	if err := RunProxyTLSFloorJob(ctx, failUpdate, raise); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	lower := baseJob()
	lower.Profile = ""
	lower.AllowDowngrade = true
	if err := RunProxyTLSFloorJob(ctx, failUpdate, lower); !errors.Is(err, boom) {
		t.Fatal(err)
	}
}

func TestApplyHelmFloorMigratesTheNamespacedFloor(t *testing.T) {
	ctx := context.Background()
	opts := baseJob()
	opts.LegacyName = "rel-proxy-tls-floor"
	opts.LegacyNamespace = "proxy"
	cluster := isolatedCluster()
	legacy := legacyFloor(cluster, "pq-strict")
	legacy.SetName(opts.LegacyName)
	legacy.SetNamespace(opts.LegacyNamespace)

	c := floorJobClient(t, interceptor.Funcs{}, legacy)
	err := RunProxyTLSFloorJob(ctx, c, opts)
	if err == nil || !strings.Contains(err.Error(), "never lowers") {
		t.Fatal("a stronger namespaced floor must not be lowered by the migration", err)
	}
	opts.Profile = "pq-strict"
	if err := RunProxyTLSFloorJob(ctx, c, opts); err != nil {
		t.Fatal(err)
	}

	absent := floorJobClient(t, interceptor.Funcs{})
	if err := RunProxyTLSFloorJob(ctx, absent, opts); err != nil {
		t.Fatal("no namespaced floor means nothing to migrate", err)
	}
	noKind := floorJobClient(t, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if u, ok := obj.(*unstructured.Unstructured); ok && u.GroupVersionKind() == legacyProxyTLSFloorGVK {
			return &meta.NoKindMatchError{GroupKind: schema.GroupKind{Group: "kafscale.io", Kind: "ProxyTLSFloor"}}
		}
		return c.Get(ctx, key, obj, opts...)
	}})
	if err := RunProxyTLSFloorJob(ctx, noKind, opts); err != nil {
		t.Fatal("a cluster that never had the namespaced CRD has nothing to migrate", err)
	}
	boom := errors.New("boom")
	broken := floorJobClient(t, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if u, ok := obj.(*unstructured.Unstructured); ok && u.GroupVersionKind() == legacyProxyTLSFloorGVK {
			return boom
		}
		return c.Get(ctx, key, obj, opts...)
	}})
	if err := RunProxyTLSFloorJob(ctx, broken, opts); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	invalid := legacyFloor(cluster, "nonsense")
	invalid.SetName(opts.LegacyName)
	invalid.SetNamespace(opts.LegacyNamespace)
	if err := RunProxyTLSFloorJob(ctx, floorJobClient(t, interceptor.Funcs{}, invalid), opts); err == nil {
		t.Fatal("an unreadable namespaced floor must fail rather than lower")
	}
}

func TestParseFloorJobArgs(t *testing.T) {
	opts, err := ParseFloorJobArgs([]string{"--crd-file=/crd/x.yaml", "--floor-name=f", "--instance=rel", "--namespace=proxy", "--legacy-name=l", "--legacy-namespace=n", "--profile=pq-strict", "--require-pq", "--image=img", "--service-type=ClusterIP", "--ports=kafka, http,", "--services=a,b", "--allow-downgrade", "--timeout=3s"})
	if err != nil {
		t.Fatal(err)
	}
	if opts.CRDFile != "/crd/x.yaml" || opts.FloorName != "f" || !opts.RequirePQ || !opts.AllowDowngrade || opts.Timeout != 3*time.Second {
		t.Fatal(opts)
	}
	if strings.Join(opts.Ports, "|") != "kafka|http" || strings.Join(opts.Services, "|") != "a|b" {
		t.Fatal(opts.Ports, opts.Services)
	}
	if _, err := ParseFloorJobArgs([]string{"--unknown"}); err == nil {
		t.Fatal("an unknown flag must fail")
	}
}
