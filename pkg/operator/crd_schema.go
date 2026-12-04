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
	"sync"
	"time"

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
	crdApplyCommand      = "kubectl apply --server-side --force-conflicts --field-manager=kafscale-crd-upgrade -f deploy/helm/kafscale/crds/"
	crdRecheckInterval   = time.Minute
)

var embeddedClusterSchema = sync.OnceValues(func() (map[string]any, error) {
	return decodeCRD(kafscaleClusterCRD)
})

type crdSchemaCache struct {
	mu   sync.Mutex
	key  string
	gaps []string
}

func (c *crdSchemaCache) lookup(key string) ([]string, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gaps, c.key == key
}

func (c *crdSchemaCache) store(key string, gaps []string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.key, c.gaps = key, gaps
}

func decodeCRD(data []byte) (map[string]any, error) {
	crd := map[string]any{}
	if err := yaml.Unmarshal(data, &crd); err != nil {
		return nil, fmt.Errorf("decode the embedded CRD: %w", err)
	}
	return crd, nil
}

func crdOutdatedMessage(gaps []string) string {
	return fmt.Sprintf("the served KafscaleCluster CRD is older than this operator and has no %s, so the API server drops a value set in these fields and the operator never sees it; apply the CRDs of this release with %s and set the fields again", strings.Join(gaps, ", "), crdApplyCommand)
}

func crdSchemaGaps(wanted, served map[string]any) []string {
	have := servedVersions(served)
	gaps := map[string]bool{}
	for name, schema := range servedVersions(wanted) {
		got, found := have[name]
		if !found {
			gaps["version "+name] = true
			continue
		}
		schemaGaps("", schema, got, gaps)
	}
	return slices.Sorted(maps.Keys(gaps))
}

func servedVersions(crd map[string]any) map[string]map[string]any {
	spec, _ := crd["spec"].(map[string]any)
	entries, _ := spec["versions"].([]any)
	versions := map[string]map[string]any{}
	for _, entry := range entries {
		version, _ := entry.(map[string]any)
		if served, _ := version["served"].(bool); served {
			name, _ := version["name"].(string)
			schema, _ := version["schema"].(map[string]any)
			versions[name], _ = schema["openAPIV3Schema"].(map[string]any)
		}
	}
	return versions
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

func servedClusterCRDGaps(ctx context.Context, reader client.Reader) ([]string, error) {
	embedded, err := embeddedClusterSchema()
	if err != nil {
		return nil, err
	}
	crd := &unstructured.Unstructured{}
	crd.SetGroupVersionKind(floorCRDGVK)
	if err := reader.Get(ctx, client.ObjectKey{Name: kafscaleClusterCRDName}, crd); err != nil {
		return nil, err
	}
	return crdSchemaGaps(embedded, crd.Object), nil
}

func clusterCRDCondition(ctx context.Context, reader client.Reader, cache *crdSchemaCache) (metav1.Condition, bool) {
	condition := metav1.Condition{Type: crdCurrentCondition, Status: metav1.ConditionTrue, Reason: crdCurrentCondition, Message: crdCurrentMessage, LastTransitionTime: metav1.Now()}
	served := &metav1.PartialObjectMetadata{}
	served.SetGroupVersionKind(floorCRDGVK)
	err := reader.Get(ctx, client.ObjectKey{Name: kafscaleClusterCRDName}, served)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return condition, false
	}
	var gaps []string
	if err == nil {
		key := fmt.Sprintf("%s/%d", served.UID, served.Generation)
		var hit bool
		if gaps, hit = cache.lookup(key); !hit {
			if gaps, err = servedClusterCRDGaps(ctx, reader); err == nil {
				cache.store(key, gaps)
			}
		}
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
	condition, found := clusterCRDCondition(ctx, r.Client, r.crdSchema)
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

func crdRecheckDelay(cluster *kafscalev1.KafscaleCluster, delay time.Duration) time.Duration {
	condition := meta.FindStatusCondition(cluster.Status.Conditions, crdCurrentCondition)
	if condition == nil || condition.Status == metav1.ConditionTrue || (delay > 0 && delay <= crdRecheckInterval) {
		return delay
	}
	return crdRecheckInterval
}
