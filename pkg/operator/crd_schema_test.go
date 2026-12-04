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
	"slices"
	"strings"
	"testing"
	"time"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	"github.com/KafScale/platform/v2/internal/testutil"
	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func previousClusterCRD() *unstructured.Unstructured {
	crd := clusterCRDWith(true)
	for _, schema := range fixtureSchemas(crd) {
		delete(schemaAt(schema, "spec"), "proxy")
		lfs := schemaAt(schema, "spec", "lfsProxy")
		delete(lfs, "namespace")
		delete(lfs, "allowSharedNamespace")
	}
	return crd
}

func embeddedCRD(t *testing.T) map[string]any {
	t.Helper()
	crd, err := embeddedClusterSchema()
	if err != nil {
		t.Fatal(err)
	}
	return crd
}

func TestCRDSchemaGapsNameTheMissingFields(t *testing.T) {
	if gaps := crdSchemaGaps(embeddedCRD(t), clusterCRDWith(true).Object); len(gaps) != 0 {
		t.Fatal("the CRD of this release has no gaps", gaps)
	}
	if gaps, want := crdSchemaGaps(embeddedCRD(t), previousClusterCRD().Object), []string{"spec.lfsProxy.allowSharedNamespace", "spec.lfsProxy.namespace", "spec.proxy"}; !slices.Equal(gaps, want) {
		t.Fatal("a v2.2.0 CRD lacks the proxy fields", gaps)
	}
	if _, err := decodeCRD([]byte("spec: [")); err == nil || !strings.Contains(err.Error(), "decode the embedded CRD") {
		t.Fatal("a broken CRD is an error", err)
	}
	wanted, err := decodeCRD([]byte(`spec:
  versions:
    - name: v1
      served: true
      schema:
        openAPIV3Schema:
          properties:
            spec:
              properties:
                listeners:
                  items:
                    properties:
                      port: {type: integer}
                labels:
                  additionalProperties:
                    properties:
                      value: {type: string}
                extra:
                  properties:
                    deep: {type: string}
    - name: v2
      served: true
    - name: v3
      served: false
`))
	if err != nil {
		t.Fatal(err)
	}
	served := map[string]any{"spec": map[string]any{"versions": []any{
		map[string]any{"name": "v1", "served": true, "schema": map[string]any{"openAPIV3Schema": map[string]any{"properties": map[string]any{"spec": map[string]any{"properties": map[string]any{
			"listeners": map[string]any{"items": map[string]any{"properties": map[string]any{}}},
			"labels":    map[string]any{},
			"extra":     map[string]any{"x-kubernetes-preserve-unknown-fields": true},
		}}}}}},
		map[string]any{"name": "v2", "served": false},
	}}}
	if gaps, want := crdSchemaGaps(wanted, served), []string{"spec.labels{}.value", "spec.listeners[].port", "version v2"}; !slices.Equal(gaps, want) {
		t.Fatal("only served versions count, and items, additionalProperties and preserved fields are compared", gaps)
	}
}

func TestCRDConditionFlagsAnOutdatedSchema(t *testing.T) {
	boom := errors.New("boom")
	var lines []string
	ctx := logr.NewContext(context.Background(), funcr.New(func(prefix, args string) { lines = append(lines, args) }, funcr.Options{}))
	cluster := dedicated("demo", "tenant", "px")
	cluster.Generation = 4
	_, recorder, r := plainReconciler(t, cluster, nil, previousClusterCRD())
	r.syncCRDCondition(ctx, cluster)
	condition := conditionOf(cluster, crdCurrentCondition)
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != proxyCRDOutdatedReason || condition.ObservedGeneration != 4 || !strings.Contains(condition.Message, "has no spec.lfsProxy.allowSharedNamespace, spec.lfsProxy.namespace, spec.proxy") || !strings.Contains(condition.Message, crdApplyCommand) {
		t.Fatal("an outdated CRD sets the condition False, names the fields and the command", condition)
	}
	if got := drain(recorder); !strings.Contains(got, "Warning "+proxyCRDOutdatedReason) || !strings.Contains(got, "spec.proxy") {
		t.Fatal("an outdated CRD emits a Warning Event", got)
	}
	if got := strings.Join(lines, "\n"); !strings.Contains(got, "WARNING: the served KafscaleCluster CRD is older than this operator") || !strings.Contains(got, "tenant/demo") {
		t.Fatal("an outdated CRD is logged", got)
	}
	lines = nil
	r.syncCRDCondition(ctx, cluster)
	if got := drain(recorder); got != "" || len(lines) != 0 {
		t.Fatal("an unchanged outdated CRD is reported once", got, lines)
	}

	_, recorder, r = plainReconciler(t, cluster, nil, clusterCRDWith(true))
	r.syncCRDCondition(ctx, cluster)
	if condition := conditionOf(cluster, crdCurrentCondition); condition == nil || condition.Status != metav1.ConditionTrue || condition.Message != crdCurrentMessage {
		t.Fatal("an applied CRD sets the condition True", condition)
	}
	if got := drain(recorder); got != "" {
		t.Fatal("a current CRD emits nothing", got)
	}

	for _, kind := range []string{"PartialObjectMetadata", "Unstructured"} {
		_, _, r = plainReconciler(t, cluster, failOn(boom, "get", kind), clusterCRDWith(true))
		r.syncCRDCondition(ctx, cluster)
		if condition := conditionOf(cluster, crdCurrentCondition); condition == nil || condition.Status != metav1.ConditionUnknown || condition.Reason != crdCheckFailedReason || !strings.Contains(condition.Message, "boom") {
			t.Fatal("a failed read sets the condition Unknown", kind, condition)
		}
	}

	embedded := embeddedClusterSchema
	t.Cleanup(func() { embeddedClusterSchema = embedded })
	embeddedClusterSchema = func() (map[string]any, error) { return nil, boom }
	_, _, r = plainReconciler(t, cluster, nil, clusterCRDWith(true))
	r.syncCRDCondition(ctx, cluster)
	if condition := conditionOf(cluster, crdCurrentCondition); condition == nil || condition.Status != metav1.ConditionUnknown {
		t.Fatal("a broken embedded CRD sets the condition Unknown", condition)
	}
	embeddedClusterSchema = embedded

	_, _, r = plainReconciler(t, cluster, nil, previousClusterCRD())
	r.Recorder = nil
	lines = nil
	r.syncCRDCondition(ctx, cluster)
	if condition := conditionOf(cluster, crdCurrentCondition); condition == nil || condition.Status != metav1.ConditionFalse || len(lines) == 0 {
		t.Fatal("without a recorder the condition and the log still report the CRD", condition, lines)
	}

	_, _, r = plainReconciler(t, cluster, nil)
	r.syncCRDCondition(ctx, cluster)
	if condition := conditionOf(cluster, crdCurrentCondition); condition != nil {
		t.Fatal("without a KafscaleCluster CRD there is nothing to compare", condition)
	}
}

type servedCRD struct {
	crd   *unstructured.Unstructured
	reads int
}

func (s *servedCRD) serve(generation int64, crd *unstructured.Unstructured) {
	crd.SetUID("crd")
	crd.SetGeneration(generation)
	s.crd = crd
}

func (s *servedCRD) funcs() interceptor.Funcs {
	return interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if key.Name != kafscaleClusterCRDName {
			return c.Get(ctx, key, obj, opts...)
		}
		switch out := obj.(type) {
		case *metav1.PartialObjectMetadata:
			out.SetName(s.crd.GetName())
			out.SetUID(s.crd.GetUID())
			out.SetGeneration(s.crd.GetGeneration())
		case *unstructured.Unstructured:
			s.reads++
			s.crd.DeepCopyInto(out)
		}
		return nil
	}}
}

func TestCRDConditionReadsTheFullCRDOncePerGeneration(t *testing.T) {
	ctx := context.Background()
	cluster := dedicated("demo", "tenant", "px")
	served := &servedCRD{}
	served.serve(1, previousClusterCRD())
	funcs := served.funcs()
	_, _, r := plainReconciler(t, cluster, &funcs)
	r.crdSchema = &crdSchemaCache{}
	r.syncCRDCondition(ctx, cluster)
	r.syncCRDCondition(ctx, cluster)
	if condition := conditionOf(cluster, crdCurrentCondition); served.reads != 1 || condition.Status != metav1.ConditionFalse {
		t.Fatal("the same generation is compared once", served.reads, condition)
	}
	served.serve(2, clusterCRDWith(true))
	r.syncCRDCondition(ctx, cluster)
	if condition := conditionOf(cluster, crdCurrentCondition); served.reads != 2 || condition.Status != metav1.ConditionTrue {
		t.Fatal("a new generation is compared again", served.reads, condition)
	}
}

func TestCRDRecheckDelay(t *testing.T) {
	cluster := &kafscalev1.KafscaleCluster{}
	if crdRecheckDelay(cluster, 0) != 0 {
		t.Fatal("no condition, no change")
	}
	for _, status := range []metav1.ConditionStatus{metav1.ConditionFalse, metav1.ConditionUnknown} {
		cluster.Status.Conditions = []metav1.Condition{{Type: crdCurrentCondition, Status: status}}
		for delay, want := range map[time.Duration]time.Duration{0: crdRecheckInterval, 30 * time.Second: 30 * time.Second, 5 * time.Minute: crdRecheckInterval} {
			if got := crdRecheckDelay(cluster, delay); got != want {
				t.Fatal(status, delay, got)
			}
		}
	}
	cluster.Status.Conditions = []metav1.Condition{{Type: crdCurrentCondition, Status: metav1.ConditionTrue}}
	if crdRecheckDelay(cluster, 5*time.Minute) != 5*time.Minute {
		t.Fatal("a current CRD keeps the delay")
	}
}

func TestOutdatedCRDTurnsCurrentOnTheRecheckWithoutASpecChange(t *testing.T) {
	endpoints := testutil.StartEmbeddedEtcd(t)
	t.Setenv(operatorEtcdEndpointsEnv, endpoints[0])
	t.Setenv(operatorEtcdSnapshotSkipPreflightEnv, "true")
	t.Setenv(operatorEtcdSilenceLogsEnv, "true")
	ctx := context.Background()
	cluster := &kafscalev1.KafscaleCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default"},
		Spec:       kafscalev1.KafscaleClusterSpec{S3: kafscalev1.S3Spec{Bucket: "bucket", Region: "us-east-1"}},
	}
	scheme := testScheme(t)
	if err := autoscalingv2.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	served := &servedCRD{}
	served.serve(1, previousClusterCRD())
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(cluster).WithObjects(cluster).WithInterceptorFuncs(served.funcs()).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme, Publisher: NewSnapshotPublisher(c), crdSchema: &crdSchemaCache{}}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "demo", Namespace: "default"}}
	result, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if result.RequeueAfter != crdRecheckInterval {
		t.Fatal("an outdated CRD is rechecked every minute", result)
	}
	stored := &kafscalev1.KafscaleCluster{}
	if err := c.Get(ctx, req.NamespacedName, stored); err != nil {
		t.Fatal(err)
	}
	if condition := conditionOf(stored, crdCurrentCondition); condition == nil || condition.Status != metav1.ConditionFalse {
		t.Fatal("the stored condition is False", stored.Status.Conditions)
	}
	generation := stored.Generation
	served.serve(2, clusterCRDWith(true))
	result, err = r.Reconcile(ctx, req)
	if err != nil || result.RequeueAfter != 0 {
		t.Fatal("a current CRD stops the recheck", result, err)
	}
	if err := c.Get(ctx, req.NamespacedName, stored); err != nil {
		t.Fatal(err)
	}
	if condition := conditionOf(stored, crdCurrentCondition); condition == nil || condition.Status != metav1.ConditionTrue || stored.Generation != generation {
		t.Fatal("the recheck turns the condition True without a spec change", stored.Status.Conditions, stored.Generation)
	}
}
