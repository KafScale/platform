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

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func previousClusterCRD() *unstructured.Unstructured {
	crd := clusterCRDWith(true)
	for _, version := range crdVersions(crd.Object) {
		delete(schemaAt(openAPISchema(version), "spec"), "proxy")
		lfs := schemaAt(openAPISchema(version), "spec", "lfsProxy")
		delete(lfs, "namespace")
		delete(lfs, "allowSharedNamespace")
	}
	return crd
}

func TestCRDSchemaGapsNameTheMissingFields(t *testing.T) {
	if gaps, err := crdSchemaGaps(clusterCRDWith(true), kafscaleClusterCRD); err != nil || len(gaps) != 0 {
		t.Fatal("the CRD of this release has no gaps", gaps, err)
	}
	gaps, err := crdSchemaGaps(previousClusterCRD(), kafscaleClusterCRD)
	if want := []string{"spec.lfsProxy.allowSharedNamespace", "spec.lfsProxy.namespace", "spec.proxy"}; err != nil || !slices.Equal(gaps, want) {
		t.Fatal("a v2.2.0 CRD lacks the proxy fields", gaps, err)
	}
	if _, err := crdSchemaGaps(clusterCRDWith(true), []byte("spec: [")); err == nil || !strings.Contains(err.Error(), "decode the embedded CRD") {
		t.Fatal("a broken embedded CRD is an error", err)
	}
	want := []byte(`spec:
  versions:
    - name: v1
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
`)
	served := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"versions": []any{map[string]any{"name": "v1", "schema": map[string]any{"openAPIV3Schema": map[string]any{"properties": map[string]any{"spec": map[string]any{"properties": map[string]any{
		"listeners": map[string]any{"items": map[string]any{"properties": map[string]any{}}},
		"labels":    map[string]any{},
		"extra":     map[string]any{"x-kubernetes-preserve-unknown-fields": true},
	}}}}}}}}}}
	gaps, err = crdSchemaGaps(served, want)
	if expected := []string{"spec.labels{}.value", "spec.listeners[].port", "version v2"}; err != nil || !slices.Equal(gaps, expected) {
		t.Fatal("items, additionalProperties and versions are compared, and preserved fields are served", gaps, err)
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
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != proxyCRDOutdatedReason || condition.ObservedGeneration != 4 || !strings.Contains(condition.Message, "has no spec.lfsProxy.allowSharedNamespace, spec.lfsProxy.namespace, spec.proxy") || !strings.Contains(condition.Message, "deploy/helm/kafscale/crds/") {
		t.Fatal("an outdated CRD sets the condition False and names the fields", condition)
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

	_, _, r = plainReconciler(t, cluster, failOn(boom, "get", "Unstructured"), clusterCRDWith(true))
	r.syncCRDCondition(ctx, cluster)
	if condition := conditionOf(cluster, crdCurrentCondition); condition == nil || condition.Status != metav1.ConditionUnknown || condition.Reason != crdCheckFailedReason || !strings.Contains(condition.Message, "boom") {
		t.Fatal("a failed read sets the condition Unknown", condition)
	}

	embedded := kafscaleClusterCRD
	t.Cleanup(func() { kafscaleClusterCRD = embedded })
	_, _, r = plainReconciler(t, cluster, nil, clusterCRDWith(true))
	kafscaleClusterCRD = []byte("spec: [")
	r.syncCRDCondition(ctx, cluster)
	if condition := conditionOf(cluster, crdCurrentCondition); condition == nil || condition.Status != metav1.ConditionUnknown || !strings.Contains(condition.Message, "decode the embedded CRD") {
		t.Fatal("a broken embedded CRD sets the condition Unknown", condition)
	}
	kafscaleClusterCRD = embedded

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

func TestReconcileReportsAnOutdatedCRD(t *testing.T) {
	cluster := dedicated("demo", "tenant", "")
	c, recorder, r := plainReconciler(t, cluster, nil, previousClusterCRD())
	_, _ = r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	stored := cluster.DeepCopy()
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(cluster), stored); err != nil {
		t.Fatal(err)
	}
	if condition := conditionOf(stored, crdCurrentCondition); condition == nil || condition.Status != metav1.ConditionFalse {
		t.Fatal("a reconcile stores the CRD condition", stored.Status.Conditions)
	}
	if got := drain(recorder); !strings.Contains(got, proxyCRDOutdatedReason) {
		t.Fatal("a reconcile emits the Warning Event", got)
	}
}
