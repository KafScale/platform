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
	"fmt"
	"maps"
	"slices"
	"strings"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"
)

const (
	crdCurrentCondition  = "KafscaleClusterCRDCurrent"
	crdCheckFailedReason = "KafscaleClusterCRDCheckFailed"
	crdCurrentMessage    = "the served KafscaleCluster CRD has every field this operator reads"
)

func crdOutdatedMessage(gaps []string) string {
	return fmt.Sprintf("the served KafscaleCluster CRD is older than this operator and has no %s, so the API server drops a value set in these fields and the operator never sees it; apply the CRDs of this release with kubectl apply --server-side --force-conflicts -f deploy/helm/kafscale/crds/ and set the fields again", strings.Join(gaps, ", "))
}

func crdSchemaGaps(served *unstructured.Unstructured, data []byte) ([]string, error) {
	desired := map[string]any{}
	if err := yaml.Unmarshal(data, &desired); err != nil {
		return nil, fmt.Errorf("decode the embedded CRD: %w", err)
	}
	have := map[string]map[string]any{}
	for _, version := range crdVersions(served.Object) {
		have[stringField(version, "name")] = openAPISchema(version)
	}
	gaps := map[string]bool{}
	for _, version := range crdVersions(desired) {
		name := stringField(version, "name")
		schema, found := have[name]
		if !found {
			gaps["version "+name] = true
			continue
		}
		schemaGaps("", openAPISchema(version), schema, gaps)
	}
	return slices.Sorted(maps.Keys(gaps)), nil
}

func crdVersions(crd map[string]any) []map[string]any {
	spec, _ := crd["spec"].(map[string]any)
	entries, _ := spec["versions"].([]any)
	versions := make([]map[string]any, 0, len(entries))
	for _, entry := range entries {
		version, _ := entry.(map[string]any)
		versions = append(versions, version)
	}
	return versions
}

func stringField(object map[string]any, key string) string {
	value, _ := object[key].(string)
	return value
}

func openAPISchema(version map[string]any) map[string]any {
	schema, _ := version["schema"].(map[string]any)
	openAPI, _ := schema["openAPIV3Schema"].(map[string]any)
	return openAPI
}

func schemaGaps(path string, want, have map[string]any, gaps map[string]bool) {
	if preserve, _ := have["x-kubernetes-preserve-unknown-fields"].(bool); preserve {
		return
	}
	for key, suffix := range map[string]string{"items": "[]", "additionalProperties": "{}"} {
		if child, ok := want[key].(map[string]any); ok {
			served, _ := have[key].(map[string]any)
			schemaGaps(path+suffix, child, served, gaps)
		}
	}
	properties, _ := want["properties"].(map[string]any)
	served, _ := have["properties"].(map[string]any)
	for name, child := range properties {
		field := strings.TrimPrefix(path+"."+name, ".")
		servedChild, found := served[name].(map[string]any)
		if !found {
			gaps[field] = true
			continue
		}
		wantChild, _ := child.(map[string]any)
		schemaGaps(field, wantChild, servedChild, gaps)
	}
}

func clusterCRDCondition(ctx context.Context, reader client.Reader) (metav1.Condition, bool) {
	condition := metav1.Condition{Type: crdCurrentCondition, Status: metav1.ConditionTrue, Reason: crdCurrentCondition, Message: crdCurrentMessage, LastTransitionTime: metav1.Now()}
	crd := &unstructured.Unstructured{}
	crd.SetGroupVersionKind(floorCRDGVK)
	err := reader.Get(ctx, client.ObjectKey{Name: kafscaleClusterCRDName}, crd)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return condition, false
	}
	var gaps []string
	if err == nil {
		gaps, err = crdSchemaGaps(crd, kafscaleClusterCRD)
	}
	switch {
	case err != nil:
		condition.Status, condition.Reason, condition.Message = metav1.ConditionUnknown, crdCheckFailedReason, "could not read the KafscaleCluster CRD: "+err.Error()
	case len(gaps) > 0:
		condition.Status, condition.Reason, condition.Message = metav1.ConditionFalse, proxyCRDOutdatedReason, crdOutdatedMessage(gaps)
	}
	return condition, true
}

func (r *ClusterReconciler) syncCRDCondition(ctx context.Context, cluster *kafscalev1.KafscaleCluster) {
	condition, found := clusterCRDCondition(ctx, r.Client)
	if !found {
		meta.RemoveStatusCondition(&cluster.Status.Conditions, crdCurrentCondition)
		return
	}
	condition.ObservedGeneration = cluster.Generation
	previous := meta.FindStatusCondition(cluster.Status.Conditions, crdCurrentCondition)
	changed := previous == nil || previous.Status != condition.Status || previous.Message != condition.Message
	meta.SetStatusCondition(&cluster.Status.Conditions, condition)
	if condition.Status != metav1.ConditionFalse || !changed {
		return
	}
	ctrl.LoggerFrom(ctx).Info("WARNING: "+condition.Message, "cluster", client.ObjectKeyFromObject(cluster).String())
	if r.Recorder != nil {
		r.Recorder.Eventf(cluster, nil, corev1.EventTypeWarning, proxyCRDOutdatedReason, "Reconcile", "%s", condition.Message)
	}
}
