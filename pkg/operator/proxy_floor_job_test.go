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
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/yaml"
)

const floorCRDDoc = `apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: clusterproxytlsfloors.kafscale.io
  annotations:
    kafscale.io/crd-schema: "2"
spec:
  group: kafscale.io
`

func markEstablished(u *unstructured.Unstructured) error {
	unstructured.RemoveNestedField(u.Object, "status")
	return unstructured.SetNestedSlice(u.Object, []any{map[string]any{"type": "Established", "status": "True"}}, "status", "conditions")
}

func floorJobClient(t *testing.T, funcs interceptor.Funcs, objs ...client.Object) client.Client {
	t.Helper()
	if funcs.Get == nil {
		funcs.Get = func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if u, ok := obj.(*unstructured.Unstructured); ok && u.GroupVersionKind() == floorCRDGVK {
				return markEstablished(u)
			}
			return nil
		}
	}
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
				return markEstablished(u)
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
		FloorName:          "proxy.rel",
		Instance:           "rel",
		Namespace:          "proxy",
		Profile:            "hybrid-cnsa",
		RequirePQ:          true,
		Image:              "registry/proxy:1",
		ChartImage:         "registry/proxy:1",
		ServiceType:        "ClusterIP",
		Ports:              []string{"kafka"},
		Services:           []string{"rel-proxy"},
		Secrets:            []string{"tls"},
		ServiceAnnotations: map[string]string{"a": "b"},
	}
}

func crdWithSchema(name, version string) *unstructured.Unstructured {
	crd := &unstructured.Unstructured{}
	crd.SetGroupVersionKind(floorCRDGVK)
	crd.SetName(name)
	if version != "" {
		crd.SetAnnotations(map[string]string{crdSchemaAnnotation: version})
	}
	return crd
}

func TestInstallCRDWaitsUntilServed(t *testing.T) {
	probes := 0
	c := floorJobClient(t, establishing(&probes))
	opts := FloorJobOptions{Timeout: 10 * time.Second}
	if err := RunProxyTLSFloorJob(context.Background(), c, opts); err != nil {
		t.Fatal(err)
	}
	if probes < 2 {
		t.Fatal("the job must wait until the new kind is served", probes)
	}
	if err := RunProxyTLSFloorJob(context.Background(), c, opts); err != nil {
		t.Fatal("a repeated run must not fail", err)
	}
}

func TestInstallCRDNeverReplacesANewerSchema(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("boom")
	noUpdate := interceptor.Funcs{Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error { return boom }}
	if err := installCRD(ctx, floorJobClient(t, noUpdate, crdWithSchema("clusterproxytlsfloors.kafscale.io", "2")), []byte(floorCRDDoc), time.Second, false); err != nil {
		t.Fatal("an equal schema must be left alone", err)
	}
	if err := installCRD(ctx, floorJobClient(t, noUpdate, crdWithSchema("clusterproxytlsfloors.kafscale.io", "9")), []byte(floorCRDDoc), time.Second, false); err != nil {
		t.Fatal("a newer live schema must never be replaced by an older one", err)
	}
	for _, version := range []string{"", "1", "garbage"} {
		if err := installCRD(ctx, floorJobClient(t, noUpdate, crdWithSchema("clusterproxytlsfloors.kafscale.io", version)), []byte(floorCRDDoc), time.Second, false); !errors.Is(err, boom) {
			t.Fatal("an older or unmarked live schema must be updated", version, err)
		}
	}
	c := floorJobClient(t, interceptor.Funcs{}, crdWithSchema("clusterproxytlsfloors.kafscale.io", "1"))
	if err := installCRD(ctx, c, []byte(floorCRDDoc), 5*time.Second, false); err != nil {
		t.Fatal(err)
	}
	live := crdWithSchema("", "")
	if err := c.Get(ctx, client.ObjectKey{Name: "clusterproxytlsfloors.kafscale.io"}, live); err != nil || live.GetAnnotations()[crdSchemaAnnotation] != "2" {
		t.Fatal("the update must carry the embedded schema version", err, live.GetAnnotations())
	}
}

func TestEmbeddedCRDsCarryTheSchemaVersionAndTheGuardFields(t *testing.T) {
	for name, data := range map[string][]byte{"floor": clusterProxyTLSFloorCRD, "cluster": kafscaleClusterCRD} {
		crd := &unstructured.Unstructured{}
		if err := yaml.Unmarshal(data, &crd.Object); err != nil {
			t.Fatal(name, err)
		}
		if crdSchemaVersion(crd) < 2 {
			t.Fatal(name, "the embedded CRD needs the kafscale.io/crd-schema annotation")
		}
	}
	cluster := &unstructured.Unstructured{}
	if err := yaml.Unmarshal(kafscaleClusterCRD, &cluster.Object); err != nil {
		t.Fatal(err)
	}
	if !crdServesProxyNamespace(cluster) {
		t.Fatal("the embedded KafscaleCluster CRD must serve spec.lfsProxy.namespace")
	}
	if crdServesProxyNamespace(&unstructured.Unstructured{Object: map[string]any{}}) {
		t.Fatal("a CRD without versions does not serve the field")
	}
}

func TestInstallCRDFailures(t *testing.T) {
	ctx := context.Background()
	c := floorJobClient(t, interceptor.Funcs{})
	if err := installCRD(ctx, c, []byte("{not: [yaml"), time.Second, false); err == nil || !strings.Contains(err.Error(), "decode") {
		t.Fatal("an undecodable CRD must fail", err)
	}
	boom := errors.New("boom")
	for name, funcs := range map[string]interceptor.Funcs{
		"get": {Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return boom
		}},
		"create": {Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error { return boom }},
	} {
		if err := installCRD(ctx, floorJobClient(t, funcs), []byte(floorCRDDoc), time.Second, true); !errors.Is(err, boom) {
			t.Fatal(name, err)
		}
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
			return markEstablished(u)
		}
		return c.Get(ctx, key, obj, opts...)
	}}
	if err := installCRD(ctx, floorJobClient(t, retry), []byte(floorCRDDoc), 5*time.Second, false); err != nil {
		t.Fatal("a transient read error must be retried", err)
	}
	never := fake.NewClientBuilder().WithScheme(guardScheme(t)).Build()
	if err := installCRD(ctx, never, []byte(floorCRDDoc), 600*time.Millisecond, false); err == nil {
		t.Fatal("a CRD that never becomes established must time out")
	}
}

func TestRunJobAppliesTheKafscaleCRDsOnRequest(t *testing.T) {
	ctx := context.Background()
	var applied []string
	var failure error
	funcs := interceptor.Funcs{Apply: func(ctx context.Context, w client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
		data, err := yaml.Marshal(obj)
		if err != nil {
			return err
		}
		crd := &unstructured.Unstructured{}
		if err := yaml.Unmarshal(data, &crd.Object); err != nil {
			return err
		}
		applied = append(applied, crd.GetName())
		return failure
	}}
	c := floorJobClient(t, funcs, previousClusterCRD())
	if err := RunProxyTLSFloorJob(ctx, c, FloorJobOptions{Timeout: 10 * time.Second}); err != nil || len(applied) != 0 {
		t.Fatal("without the request the job leaves the KafScale CRDs alone", err, applied)
	}
	if err := RunProxyTLSFloorJob(ctx, c, FloorJobOptions{ApplyClusterCRD: true, Timeout: 10 * time.Second}); err != nil || strings.Join(applied, ",") != kafscaleClusterCRDName {
		t.Fatal("the guard job applies the installed KafScale CRDs and leaves a missing one to Helm", err, applied)
	}
	failure = errors.New("boom")
	if err := RunProxyTLSFloorJob(ctx, c, FloorJobOptions{ApplyClusterCRD: true, Timeout: 10 * time.Second}); !errors.Is(err, failure) {
		t.Fatal("a failure to apply the KafscaleCluster CRD must fail the job", err)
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
	secrets, _, _ := unstructured.NestedStringSlice(created.Object, "spec", "secrets")
	annotations, _, _ := unstructured.NestedStringMap(created.Object, "spec", "serviceAnnotations")
	if strings.Join(secrets, ",") != "tls" || annotations["a"] != "b" {
		t.Fatal("the floor must carry the secrets and the service annotations", secrets, annotations)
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
	if err == nil || !strings.Contains(err.Error(), "allowDowngrade") {
		t.Fatal("lowering without consent must fail and name the value", err)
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
		"ports":        func(o *FloorJobOptions) { o.Ports = []string{"kafka", "http"} },
		"services":     func(o *FloorJobOptions) { o.Services = nil },
		"service type": func(o *FloorJobOptions) { o.ServiceType = "LoadBalancer" },
		"secrets":      func(o *FloorJobOptions) { o.Secrets = []string{"tls", "acl"} },
		"annotations":  func(o *FloorJobOptions) { o.ServiceAnnotations = nil },
		"instance":     func(o *FloorJobOptions) { o.Instance = "other" },
	} {
		changed := opts
		mutate(&changed)
		if err := RunProxyTLSFloorJob(ctx, c, changed); err != nil {
			t.Fatal("the job writes a protected change itself, in one annotate and update", name, err)
		}
		if _, ok := jobFloor(t, c, opts.FloorName).GetAnnotations()[proxyTLSAllowDowngradeAnnotation]; ok {
			t.Fatal("the job must clear the annotation in the same write as the change", name)
		}
		if err := RunProxyTLSFloorJob(ctx, c, opts); err != nil {
			t.Fatal(name, err)
		}
	}

	weakerRequire := opts
	weakerRequire.RequirePQ = false
	if err := RunProxyTLSFloorJob(ctx, c, weakerRequire); err == nil {
		t.Fatal("dropping requirePQ without consent must fail")
	}
}

func TestApplyHelmFloorImageConsent(t *testing.T) {
	ctx := context.Background()
	c := floorJobClient(t, interceptor.Funcs{})
	opts := baseJob()
	if err := RunProxyTLSFloorJob(ctx, c, opts); err != nil {
		t.Fatal(err)
	}
	bump := opts
	bump.Image = "registry/proxy:2"
	bump.ChartImage = "registry/proxy:2"
	if err := RunProxyTLSFloorJob(ctx, c, bump); err != nil {
		t.Fatal("moving to the chart image is a version bump and needs no consent", err)
	}
	listed := bump
	listed.Image = "mirror/proxy:2"
	listed.AllowedImages = []string{"mirror/proxy:2"}
	if err := RunProxyTLSFloorJob(ctx, c, listed); err != nil {
		t.Fatal("an image on proxy.guard.allowedImages needs no consent", err)
	}
	foreign := listed
	foreign.Image = "attacker/proxy:1"
	foreign.AllowedImages = nil
	err := RunProxyTLSFloorJob(ctx, c, foreign)
	if err == nil || !strings.Contains(err.Error(), "allowedImages") {
		t.Fatal("another image needs consent", err)
	}
	if image, _, _ := unstructured.NestedString(jobFloor(t, c, opts.FloorName).Object, "spec", "image"); image != "mirror/proxy:2" {
		t.Fatal("a refused image must not be written", image)
	}
	foreign.AllowDowngrade = true
	if err := RunProxyTLSFloorJob(ctx, c, foreign); err != nil {
		t.Fatal(err)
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
		t.Fatal("no floor is a no-op beyond the CRD", err)
	}
	boom := errors.New("boom")
	failProbe := floorJobClient(t, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if u, ok := obj.(*unstructured.Unstructured); ok && u.GroupVersionKind() == proxyTLSFloorGVK && key.Name == "proxy.rel" {
			return boom
		}
		if err := c.Get(ctx, key, obj, opts...); err != nil {
			return err
		}
		if u, ok := obj.(*unstructured.Unstructured); ok && u.GroupVersionKind() == floorCRDGVK {
			return markEstablished(u)
		}
		return nil
	}})
	if err := RunProxyTLSFloorJob(ctx, failProbe, baseJob()); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	failCreate := floorJobClient(t, interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		if obj.GetName() == "proxy.rel" {
			return boom
		}
		return c.Create(ctx, obj, opts...)
	}})
	if err := RunProxyTLSFloorJob(ctx, failCreate, baseJob()); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	seed := floorJobClient(t, interceptor.Funcs{})
	if err := RunProxyTLSFloorJob(ctx, seed, baseJob()); err != nil {
		t.Fatal(err)
	}
	seeded := jobFloor(t, seed, "proxy.rel")
	crd := crdWithSchema("clusterproxytlsfloors.kafscale.io", "2")
	failUpdate := floorJobClient(t, interceptor.Funcs{Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error { return boom }}, seeded.DeepCopy(), crd)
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

func rbacObjects(ns string, subject rbacv1.Subject, verbs, resources []string) []client.Object {
	return []client.Object{
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "edit-like"}, Rules: []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: resources, Verbs: verbs}}},
		&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "edit", Namespace: ns}, RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: "edit-like"}, Subjects: []rbacv1.Subject{subject}},
	}
}

func TestJobChecksTheProxyAndOperatorNamespaces(t *testing.T) {
	ctx := context.Background()
	everyone := rbacv1.Subject{Kind: rbacv1.GroupKind, Name: "system:authenticated"}
	opts := baseJob()
	c := floorJobClient(t, interceptor.Funcs{}, rbacObjects("proxy", everyone, []string{"create"}, []string{"pods"})...)
	err := RunProxyTLSFloorJob(ctx, c, opts)
	if err == nil || !strings.Contains(err.Error(), "system:authenticated") || !strings.Contains(err.Error(), "allowSharedNamespace") {
		t.Fatal("the job must fail with the risks listed", err)
	}
	if _, getErr := jobFloorMaybe(c, opts.FloorName); getErr == nil {
		t.Fatal("no floor may be written into a namespace that is not isolated")
	}
	shared := opts
	shared.AllowSharedNamespace = true
	if err := RunProxyTLSFloorJob(ctx, c, shared); err != nil {
		t.Fatal("allowSharedNamespace is the logged opt-out", err)
	}
	none := opts
	none.Profile, none.RequirePQ = "", false
	other := floorJobClient(t, interceptor.Funcs{}, rbacObjects("proxy", everyone, []string{"create"}, []string{"pods"})...)
	if err := RunProxyTLSFloorJob(ctx, other, none); err != nil {
		t.Fatal("a floor without a policy has nothing to isolate", err)
	}

	operatorNS := baseJob()
	operatorNS.FloorName = ""
	operatorNS.OperatorNamespace = "kafscale-system"
	opened := floorJobClient(t, interceptor.Funcs{}, rbacObjects("kafscale-system", everyone, []string{"create"}, []string{"serviceaccounts/token"})...)
	err = RunProxyTLSFloorJob(ctx, opened, operatorNS)
	if err == nil || !strings.Contains(err.Error(), "allowSharedOperatorNamespace") {
		t.Fatal("an operator namespace that is not isolated must fail the job", err)
	}
	operatorNS.AllowSharedOperatorNamespace = true
	if err := RunProxyTLSFloorJob(ctx, opened, operatorNS); err != nil {
		t.Fatal(err)
	}
	clean := floorJobClient(t, interceptor.Funcs{})
	if err := RunProxyTLSFloorJob(ctx, clean, FloorJobOptions{OperatorNamespace: "kafscale-system"}); err != nil {
		t.Fatal(err)
	}

	boom := errors.New("boom")
	listFails := interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if _, ok := list.(*rbacv1.RoleBindingList); ok {
			return boom
		}
		return c.List(ctx, list, opts...)
	}}
	if err := RunProxyTLSFloorJob(ctx, floorJobClient(t, listFails), FloorJobOptions{OperatorNamespace: "kafscale-system"}); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	if err := RunProxyTLSFloorJob(ctx, floorJobClient(t, listFails), opts); !errors.Is(err, boom) {
		t.Fatal(err)
	}
}

func jobFloorMaybe(c client.Client, name string) (*unstructured.Unstructured, error) {
	floor := &unstructured.Unstructured{}
	floor.SetGroupVersionKind(proxyTLSFloorGVK)
	return floor, c.Get(context.Background(), client.ObjectKey{Name: name}, floor)
}

func TestJobRecordsTheProtectedIPs(t *testing.T) {
	ctx := context.Background()
	opts := baseJob()
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "rel-proxy", Namespace: "proxy"},
		Spec:       corev1.ServiceSpec{ClusterIPs: []string{"10.96.0.7", "10.96.0.7", "None"}},
		Status:     corev1.ServiceStatus{LoadBalancer: corev1.LoadBalancerStatus{Ingress: []corev1.LoadBalancerIngress{{IP: "203.0.113.5"}, {Hostname: "lb.example.com"}}}},
	}
	c := floorJobClient(t, interceptor.Funcs{}, svc)
	if err := RunProxyTLSFloorJob(ctx, c, opts); err != nil {
		t.Fatal(err)
	}
	ips, _, _ := unstructured.NestedStringSlice(jobFloor(t, c, opts.FloorName).Object, "spec", "protectedIPs")
	if strings.Join(ips, ",") != "10.96.0.7,203.0.113.5" {
		t.Fatal("the floor must protect the cluster and load balancer addresses once each", ips)
	}
	before := jobFloor(t, c, opts.FloorName).GetResourceVersion()
	if err := RunProxyTLSFloorJob(ctx, c, opts); err != nil {
		t.Fatal(err)
	}
	if jobFloor(t, c, opts.FloorName).GetResourceVersion() != before {
		t.Fatal("an unchanged address list must not write")
	}
	none := floorJobClient(t, interceptor.Funcs{})
	if err := RunProxyTLSFloorJob(ctx, none, opts); err != nil {
		t.Fatal("a Service that does not exist yet protects nothing", err)
	}

	boom := errors.New("boom")
	getFails := interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*corev1.Service); ok {
			return boom
		}
		if err := c.Get(ctx, key, obj, opts...); err != nil {
			return err
		}
		if u, ok := obj.(*unstructured.Unstructured); ok && u.GroupVersionKind() == floorCRDGVK {
			return markEstablished(u)
		}
		return nil
	}}
	if err := RunProxyTLSFloorJob(ctx, floorJobClient(t, getFails), opts); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	updateFails := interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
		return boom
	}}
	seeded := jobFloor(t, c, opts.FloorName)
	seeded.SetResourceVersion("")
	unstructured.RemoveNestedField(seeded.Object, "spec", "protectedIPs")
	if err := RunProxyTLSFloorJob(ctx, floorJobClient(t, updateFails, svc, seeded, crdWithSchema("clusterproxytlsfloors.kafscale.io", "2")), opts); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	missing := FloorJobOptions{FloorName: "gone"}
	if _, err := syncHelmProtectedIPs(ctx, floorJobClient(t, interceptor.Funcs{}), missing); err == nil {
		t.Fatal("a missing floor must surface")
	}
}

func TestParseFloorJobArgs(t *testing.T) {
	opts, err := ParseFloorJobArgs([]string{"--floor-name=f", "--instance=rel", "--namespace=proxy", "--profile=pq-strict", "--require-pq", "--image=img", "--chart-image=chart", "--allowed-images=a, b,", "--service-type=ClusterIP", "--ports=kafka, http,", "--services=a,b", "--secrets=tls,acl", "--service-annotation=k=v=w", "--service-annotation=x=y,z", "--allow-downgrade", "--apply-cluster-crd", "--allow-shared-namespace", "--deployment=d", "--pod-labels=a=b,c=d", "--broker-namespaces=b1,b2", "--operator-user=u", "--trusted-subjects=s1,s2", "--operator-namespace=op", "--allow-shared-operator-namespace", "--timeout=3s"})
	if err != nil {
		t.Fatal(err)
	}
	if opts.FloorName != "f" || !opts.RequirePQ || !opts.AllowDowngrade || !opts.ApplyClusterCRD || !opts.AllowSharedNamespace || !opts.AllowSharedOperatorNamespace || opts.Timeout != 3*time.Second || opts.ChartImage != "chart" || opts.Deployment != "d" || opts.OperatorUser != "u" || opts.OperatorNamespace != "op" {
		t.Fatal(opts)
	}
	if strings.Join(opts.Ports, "|") != "kafka|http" || strings.Join(opts.Services, "|") != "a|b" || strings.Join(opts.Secrets, "|") != "tls|acl" || strings.Join(opts.AllowedImages, "|") != "a|b" || strings.Join(opts.BrokerNamespaces, "|") != "b1|b2" || strings.Join(opts.TrustedSubjects, "|") != "s1|s2" {
		t.Fatal(opts)
	}
	if opts.ServiceAnnotations["k"] != "v=w" || opts.ServiceAnnotations["x"] != "y,z" || opts.PodLabels["a"] != "b" || opts.PodLabels["c"] != "d" {
		t.Fatal(opts.ServiceAnnotations, opts.PodLabels)
	}
	for _, bad := range [][]string{{"--unknown"}, {"--service-annotation=novalue"}, {"--service-annotation==v"}, {"--pod-labels=novalue"}} {
		if _, err := ParseFloorJobArgs(bad); err == nil {
			t.Fatal("must fail", bad)
		}
	}
	var flags repeatedFlag
	_ = flags.Set("a")
	if flags.String() != "a" {
		t.Fatal(flags.String())
	}
}

func TestEmbeddedCRDsEqualTheChartCopies(t *testing.T) {
	for name, embedded := range map[string][]byte{
		"kafscaleclusters.yaml": kafscaleClusterCRD,
		"kafscaletopics.yaml":   kafscaleTopicCRD,
	} {
		chart, err := os.ReadFile(filepath.Join("..", "..", "deploy", "helm", "kafscale", "crds", name))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(chart, embedded) {
			t.Fatalf("pkg/operator/crds/%s differs from the chart copy; run python3 hack/update_affinity_schema.py", name)
		}
	}
}
