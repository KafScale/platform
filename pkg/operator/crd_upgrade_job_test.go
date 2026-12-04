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
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/yaml"
)

func topicCRD(t *testing.T) *unstructured.Unstructured {
	t.Helper()
	crd := &unstructured.Unstructured{}
	if err := yaml.Unmarshal(kafscaleTopicCRD, &crd.Object); err != nil {
		t.Fatal(err)
	}
	_ = unstructured.SetNestedSlice(crd.Object, []any{map[string]any{"type": "Established", "status": "True"}}, "status", "conditions")
	return crd
}

type applied struct {
	names []string
	err   error
}

func (a *applied) client(t *testing.T, get func(client.ObjectKey) error, objs ...client.Object) client.Client {
	t.Helper()
	return fake.NewClientBuilder().WithScheme(guardScheme(t)).WithObjects(objs...).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if get != nil {
				if err := get(key); err != nil {
					return err
				}
			}
			return c.Get(ctx, key, obj, opts...)
		},
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			options := &client.ApplyOptions{}
			options.ApplyOptions(opts)
			if options.FieldManager != crdUpgradeFieldManager || options.Force == nil || !*options.Force {
				t.Fatal("the CRDs are applied by kafscale-crd-upgrade with force", options)
			}
			data, err := yaml.Marshal(obj)
			if err != nil {
				t.Fatal(err)
			}
			crd := &unstructured.Unstructured{}
			if err := yaml.Unmarshal(data, &crd.Object); err != nil {
				t.Fatal(err)
			}
			a.names = append(a.names, crd.GetName())
			return a.err
		},
	}).Build()
}

func TestCRDUpgradeJobAppliesOlderCRDs(t *testing.T) {
	ctx := context.Background()
	var lines []string
	log := funcr.New(func(prefix, args string) { lines = append(lines, args) }, funcr.Options{})

	a := &applied{}
	if err := upgradeKafscaleCRDs(ctx, a.client(t, nil), log, time.Second); err != nil || len(a.names) != 0 || !strings.Contains(strings.Join(lines, "\n"), "Helm installs it from crds/") {
		t.Fatal("a missing CRD is left to Helm", err, a.names, lines)
	}

	a = &applied{}
	lines = nil
	if err := upgradeKafscaleCRDs(ctx, a.client(t, nil, previousClusterCRD(), topicCRD(t)), log, time.Second); err != nil || strings.Join(a.names, ",") != "kafscaleclusters.kafscale.io,kafscaletopics.kafscale.io" {
		t.Fatal("an older and an equal CRD are applied", err, a.names)
	}
	if got := strings.Join(lines, "\n"); !strings.Contains(got, "applied the CRD") {
		t.Fatal(got)
	}

	newer := clusterCRDWith(true)
	for _, schema := range fixtureSchemas(newer) {
		schemaAt(schema, "spec")["future"] = map[string]any{"type": "string"}
	}
	stamped := clusterCRDWith(true)
	stamped.SetAnnotations(map[string]string{crdSchemaAnnotation: "99"})
	for _, live := range []*unstructured.Unstructured{newer, stamped} {
		a = &applied{}
		lines = nil
		if err := upgradeKafscaleCRDs(ctx, a.client(t, nil, live, topicCRD(t)), log, time.Second); err != nil || strings.Join(a.names, ",") != "kafscaletopics.kafscale.io" {
			t.Fatal("a newer CRD is never downgraded", err, a.names)
		}
		if got := strings.Join(lines, "\n"); !strings.Contains(got, "newer than this chart") {
			t.Fatal(got)
		}
	}
}

func withExtraField(crd *unstructured.Unstructured) *unstructured.Unstructured {
	for _, schema := range fixtureSchemas(crd) {
		schemaAt(schema, "spec")["custom"] = map[string]any{"type": "string"}
	}
	return crd
}

func withExtraVersion(crd *unstructured.Unstructured) *unstructured.Unstructured {
	versions, _, _ := unstructured.NestedSlice(crd.Object, "spec", "versions")
	extra := runtime.DeepCopyJSON(versions[0].(map[string]any))
	extra["name"] = "v1beta1"
	extra["storage"] = false
	_ = unstructured.SetNestedSlice(crd.Object, append(versions, extra), "spec", "versions")
	return crd
}

func withoutSpecField(crd *unstructured.Unstructured, field string) *unstructured.Unstructured {
	for _, schema := range fixtureSchemas(crd) {
		delete(schemaAt(schema, "spec"), field)
	}
	return crd
}

func specFieldOf(crd *unstructured.Unstructured) string {
	for _, schema := range fixtureSchemas(crd) {
		for name := range schemaAt(schema, "spec") {
			return name
		}
	}
	return ""
}

func TestCRDUpgradeJobNeverReportsSuccessForAnIncomparableCRD(t *testing.T) {
	ctx := context.Background()
	var lines []string
	log := funcr.New(func(prefix, args string) { lines = append(lines, args) }, funcr.Options{})

	for name, older := range map[string]*unstructured.Unstructured{
		"an extra spec field":     withExtraField(previousClusterCRD()),
		"an extra served version": withExtraVersion(previousClusterCRD()),
	} {
		a := &applied{}
		err := upgradeKafscaleCRDs(ctx, a.client(t, nil, older, topicCRD(t)), log, time.Second)
		if err == nil || len(a.names) != 0 {
			t.Fatal(name, "must fail the hook and apply nothing", err, a.names)
		}
		for _, want := range []string{"kafscaleclusters.kafscale.io", "spec.proxy", "spec.lfsProxy.namespace", "remove the extra fields or versions, or add the missing fields"} {
			if !strings.Contains(err.Error(), want) {
				t.Fatal(name, "the failure must name", want, err)
			}
		}
	}

	stamped := previousClusterCRD()
	stamped.SetAnnotations(map[string]string{crdSchemaAnnotation: "99"})
	a := &applied{}
	if err := upgradeKafscaleCRDs(ctx, a.client(t, nil, stamped, topicCRD(t)), log, time.Second); err == nil || !strings.Contains(err.Error(), crdSchemaAnnotation) || len(a.names) != 0 {
		t.Fatal("a higher schema stamp on a CRD that lacks fields must fail the hook", err, a.names)
	}

	field := specFieldOf(topicCRD(t))
	incomparable := withExtraField(withoutSpecField(topicCRD(t), field))
	a = &applied{}
	err := upgradeKafscaleCRDs(ctx, a.client(t, nil, clusterCRDWith(true), incomparable), log, time.Second)
	if err == nil || !strings.Contains(err.Error(), "kafscaletopics.kafscale.io") || !strings.Contains(err.Error(), "spec."+field) || strings.Join(a.names, ",") != "kafscaleclusters.kafscale.io" {
		t.Fatal("an incomparable topic CRD must fail the hook and not be applied", err, a.names)
	}

	older := withoutSpecField(topicCRD(t), field)
	a = &applied{}
	if err := upgradeKafscaleCRDs(ctx, a.client(t, nil, clusterCRDWith(true), older), log, time.Second); err != nil || strings.Join(a.names, ",") != "kafscaleclusters.kafscale.io,kafscaletopics.kafscale.io" {
		t.Fatal("a topic CRD that only lacks a field is applied", err, a.names)
	}

	newerTopic := withExtraField(topicCRD(t))
	a = &applied{}
	if err := upgradeKafscaleCRDs(ctx, a.client(t, nil, clusterCRDWith(true), newerTopic), log, time.Second); err != nil || strings.Join(a.names, ",") != "kafscaleclusters.kafscale.io" {
		t.Fatal("a newer topic CRD is kept", err, a.names)
	}
}

func TestCRDUpgradeJobSurfacesFailures(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("boom")
	log := funcr.New(func(prefix, args string) {}, funcr.Options{})

	a := &applied{}
	if err := upgradeKafscaleCRDs(ctx, a.client(t, func(client.ObjectKey) error { return boom }), log, time.Second); !errors.Is(err, boom) {
		t.Fatal("a failed read stops the job", err)
	}
	a = &applied{err: boom}
	if err := upgradeKafscaleCRDs(ctx, a.client(t, nil, previousClusterCRD()), log, time.Second); !errors.Is(err, boom) {
		t.Fatal("a failed apply stops the job", err)
	}
	pending := previousClusterCRD()
	delete(pending.Object, "status")
	a = &applied{}
	if err := upgradeKafscaleCRDs(ctx, a.client(t, nil, pending), log, time.Millisecond); err == nil {
		t.Fatal("a CRD that is not established fails the job")
	}
	topics := kafscaleTopicCRD
	t.Cleanup(func() { kafscaleTopicCRD = topics })
	kafscaleTopicCRD = []byte("spec: [")
	a = &applied{}
	if err := upgradeKafscaleCRDs(ctx, a.client(t, nil), log, time.Second); err == nil || !strings.Contains(err.Error(), "decode the embedded CRD") {
		t.Fatal("a broken embedded CRD stops the job", err)
	}
}
