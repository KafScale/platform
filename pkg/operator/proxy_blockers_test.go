// Copyright 2025-2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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
	"reflect"
	"testing"

	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
)

func TestProxyDeploymentRendersTheWholePodSpec(t *testing.T) {
	ctx := context.Background()
	cluster := pqCluster(authn.TLSProfileStrict, true)
	c, _, r := pqReconciler(t, cluster)
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	rendered := &appsv1.Deployment{}
	assertFound(t, c, rendered, cluster.Namespace, lfsProxyName(cluster))
	spec := rendered.Spec.Template.Spec
	if spec.RestartPolicy != corev1.RestartPolicyAlways || spec.DNSPolicy != corev1.DNSClusterFirst || spec.SchedulerName != corev1.DefaultSchedulerName || spec.TerminationGracePeriodSeconds == nil || *spec.TerminationGracePeriodSeconds != corev1.DefaultTerminationGracePeriodSeconds {
		t.Fatal("the API server defaults must be rendered", spec)
	}
	tampered := rendered.DeepCopy()
	tampered.Spec.Template.Spec.InitContainers = []corev1.Container{{Name: "i", Image: "busybox:1.36"}}
	tampered.Spec.Template.Spec.ServiceAccountName = "powerful"
	tampered.Spec.Template.Spec.HostNetwork = true
	tampered.Spec.Template.Spec.Volumes = append(tampered.Spec.Template.Spec.Volumes, corev1.Volume{Name: "extra", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}})
	tampered.Spec.Template.Spec.Tolerations = []corev1.Toleration{{Operator: corev1.TolerationOpExists}}
	tampered.Spec.Template.Annotations["kubectl.kubernetes.io/restartedAt"] = "now"
	if err := c.Update(ctx, tampered); err != nil {
		t.Fatal(err)
	}
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	restored := &appsv1.Deployment{}
	assertFound(t, c, restored, cluster.Namespace, lfsProxyName(cluster))
	if restored.Spec.Template.Spec.InitContainers != nil || !reflect.DeepEqual(restored.Spec.Template.Spec, spec) {
		t.Fatal("the operator must remove an added init container and every other Pod spec edit", restored.Spec.Template.Spec)
	}
	if restored.Spec.Template.Annotations["kubectl.kubernetes.io/restartedAt"] != "now" {
		t.Fatal("a rollout restart annotation must survive", restored.Spec.Template.Annotations)
	}
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	steady := &appsv1.Deployment{}
	assertFound(t, c, steady, cluster.Namespace, lfsProxyName(cluster))
	if steady.ResourceVersion != restored.ResourceVersion {
		t.Fatal("a rendered Deployment must not be updated again")
	}
}
