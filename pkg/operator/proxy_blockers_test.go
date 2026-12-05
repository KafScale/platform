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
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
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

func keyPod(name string, owner *metav1.OwnerReference, mutate func(spec *corev1.PodSpec)) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "tenant"}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "busybox:1.36"}}}}
	if owner != nil {
		pod.OwnerReferences = []metav1.OwnerReference{*owner}
	}
	if mutate != nil {
		mutate(&pod.Spec)
	}
	return pod
}

func mountKey(spec *corev1.PodSpec) {
	spec.Volumes = []corev1.Volume{{Name: "identity", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "identity"}}}}
}

func TestBrokerNamespaceIsolation(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	t.Setenv(proxyOperatorNamespaceEnvKey, "kafscale-system")
	t.Setenv(proxyOperatorServiceAccount, "kafscale-operator")
	cluster, ns := gateCluster("px")
	controller := true
	operatorPolicy := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: "demo-broker-kafka", Namespace: "tenant", OwnerReferences: []metav1.OwnerReference{{APIVersion: "kafscale.io/v1", Kind: "KafscaleCluster", Name: cluster.Name, UID: cluster.UID, Controller: &controller}}}, Spec: networkingv1.NetworkPolicySpec{PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "kafscale-broker", "cluster": "demo"}}}}
	squat := operatorPolicy.DeepCopy()
	squat.Name, squat.OwnerReferences = "open-brokers", nil
	unrelated := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "tenant"}, Spec: networkingv1.NetworkPolicySpec{PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}}}}
	broker := keyPod("demo-broker-0", &metav1.OwnerReference{APIVersion: "apps/v1", Kind: "StatefulSet", Name: "demo-broker", Controller: &controller}, mountKey)
	rogue := keyPod("rogue-proxy", &metav1.OwnerReference{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "rogue-1", Controller: &controller}, mountKey)
	plain := keyPod("plain", nil, nil)
	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "np", Namespace: "tenant"}, Rules: []rbacv1.PolicyRule{{Resources: []string{"networkpolicies"}, Verbs: []string{"create"}}}}
	binding := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "dev-np", Namespace: "tenant"}, RoleRef: rbacv1.RoleRef{Kind: "Role", Name: "np"}, Subjects: []rbacv1.Subject{{Kind: rbacv1.UserKind, Name: "dev"}}}
	c, recorder, r := plainReconciler(t, cluster, nil, ns, operatorPolicy, squat, unrelated, broker, rogue, plain, role, binding, identitySecret("tenant", "first"))
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	condition := conditionOf(cluster, brokerNamespaceCondition)
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != brokerNamespaceRiskReason {
		t.Fatal("an open cluster namespace must be reported", condition)
	}
	for _, want := range []string{"RoleBinding dev-np grants np to User dev", "NetworkPolicy open-brokers selects the broker pods", "Pod rogue-proxy uses the forwarding key Secret identity"} {
		if !strings.Contains(condition.Message, want) {
			t.Fatal("missing risk", want, condition.Message)
		}
	}
	for _, unwanted := range []string{"demo-broker-kafka", "demo-broker-0", "web", "plain"} {
		if strings.Contains(condition.Message, unwanted) {
			t.Fatal("reported an expected object", unwanted, condition.Message)
		}
	}
	if reason, message, notReady := isolationNotReady(cluster); !notReady || reason != brokerNamespaceRiskReason || message != condition.Message {
		t.Fatal("an open cluster namespace must hold Ready False", reason, message)
	}
	if conditionOf(cluster, proxyNamespaceCondition).Status != metav1.ConditionTrue {
		t.Fatal("the proxy namespace itself is isolated")
	}
	if got := drain(recorder); !strings.Contains(got, brokerNamespaceRiskReason) {
		t.Fatal("the report must emit an Event", got)
	}
	r.syncBrokerNamespaceCondition(ctx, cluster)
	if got := drain(recorder); got != "" {
		t.Fatal("an unchanged report must not emit another Event", got)
	}

	for _, obj := range []client.Object{squat, rogue, binding} {
		if err := c.Delete(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	if condition := conditionOf(cluster, brokerNamespaceCondition); condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != brokerKeyRotationReason || !strings.Contains(condition.Message, "write a new key") {
		t.Fatal("a closed cluster namespace still needs a new forwarding key", condition)
	}
	if reason, _, notReady := isolationNotReady(cluster); !notReady || reason != brokerKeyRotationReason {
		t.Fatal("a pending rotation must hold Ready False")
	}
	if got := drain(recorder); !strings.Contains(got, brokerKeyRotationReason) {
		t.Fatal("a pending rotation must emit an Event", got)
	}
	if err := c.Update(ctx, identitySecret("tenant", "rotated")); err != nil {
		t.Fatal(err)
	}
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	if condition := conditionOf(cluster, brokerNamespaceCondition); condition == nil || condition.Reason != brokerKeyMismatchReason {
		t.Fatal("a rotation without the proxy copy is not finished", condition)
	}
	if err := c.Create(ctx, identitySecret("px", "rotated")); err != nil {
		t.Fatal(err)
	}
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	if condition := conditionOf(cluster, brokerNamespaceCondition); condition == nil || condition.Status != metav1.ConditionTrue || !strings.Contains(condition.Message, "no other pod references the identity Secret") {
		t.Fatal("a closed cluster namespace with a new key is isolated", condition)
	}
	if _, _, notReady := isolationNotReady(cluster); notReady {
		t.Fatal("an isolated cluster namespace must not hold Ready")
	}

	t.Setenv(proxyTLSGuardEnv, "")
	r.syncBrokerNamespaceCondition(ctx, cluster)
	if conditionOf(cluster, brokerNamespaceCondition) != nil {
		t.Fatal("the guard off removes the condition")
	}
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster.Spec.LfsProxy.Enabled = false
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	if condition := conditionOf(cluster, brokerNamespaceCondition); condition == nil || condition.Status != metav1.ConditionTrue || conditionOf(cluster, proxyNamespaceCondition) != nil {
		t.Fatal("a disabled proxy keeps the broker condition while the key history has an entry", condition)
	}
	t.Setenv(proxyOperatorNamespaceEnvKey, "")
	if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); err != nil {
		t.Fatal(err)
	}
	if conditionOf(cluster, brokerNamespaceCondition) != nil {
		t.Fatal("a disabled proxy without key history removes the condition")
	}
}

func TestBrokerNamespaceIsolationSkipsSharedNamespacesAndReportsErrors(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	shared := pqCluster(authn.TLSProfileStrict, false)
	_, _, r := plainReconciler(t, shared, nil)
	shared.Status.Conditions = []metav1.Condition{{Type: proxyNamespaceCondition, Status: metav1.ConditionTrue, Reason: "ProxyNamespaceIsolated"}, {Type: brokerNamespaceCondition, Status: metav1.ConditionFalse, Reason: brokerNamespaceRiskReason}}
	r.syncBrokerNamespaceCondition(ctx, shared)
	if conditionOf(shared, brokerNamespaceCondition) != nil {
		t.Fatal("a shared namespace is covered by the proxy namespace check")
	}

	boom := errors.New("boom")
	for _, list := range []client.ObjectList{&rbacv1.RoleBindingList{}, &networkingv1.NetworkPolicyList{}, &corev1.PodList{}} {
		failing := list
		cluster, ns := gateCluster("px")
		_, _, r := plainReconciler(t, cluster, &interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, target client.ObjectList, opts ...client.ListOption) error {
			if reflect.TypeOf(target) == reflect.TypeOf(failing) {
				listOptions := &client.ListOptions{}
				listOptions.ApplyOptions(opts)
				if listOptions.Namespace == "tenant" {
					return boom
				}
			}
			return c.List(ctx, target, opts...)
		}}, ns)
		cluster.Status.Conditions = []metav1.Condition{{Type: proxyNamespaceCondition, Status: metav1.ConditionTrue, Reason: "ProxyNamespaceIsolated"}}
		r.syncBrokerNamespaceCondition(ctx, cluster)
		condition := conditionOf(cluster, brokerNamespaceCondition)
		if condition == nil || condition.Status != metav1.ConditionUnknown || condition.Reason != proxyCheckFailedReason || condition.Message != "boom" {
			t.Fatal("a failed check must be reported", reflect.TypeOf(failing), condition)
		}
		if reason, _, notReady := isolationNotReady(cluster); !notReady || reason != proxyCheckFailedReason {
			t.Fatal("a failed check must hold Ready False")
		}
	}

	noKey, ns := gateCluster("px")
	noKey.Spec.Security.IdentitySecretRef = ""
	_, _, r = plainReconciler(t, noKey, nil, ns, keyPod("rogue", nil, mountKey))
	if risks, err := strayKeyPodRisks(ctx, r.Client, noKey); err != nil || risks != nil {
		t.Fatal("no forwarding key, nothing to report", risks, err)
	}
}

func TestSelectsBrokerPods(t *testing.T) {
	expression := func(key string, op metav1.LabelSelectorOperator, values ...string) metav1.LabelSelector {
		return metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: key, Operator: op, Values: values}}}
	}
	for name, tc := range map[string]struct {
		selector metav1.LabelSelector
		want     bool
	}{
		"every pod":                      {metav1.LabelSelector{}, true},
		"broker labels":                  {metav1.LabelSelector{MatchLabels: map[string]string{"app": "kafscale-broker"}}, true},
		"another app":                    {metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}}, false},
		"another cluster":                {metav1.LabelSelector{MatchLabels: map[string]string{"cluster": "other"}}, false},
		"one broker pod":                 {metav1.LabelSelector{MatchLabels: map[string]string{"statefulset.kubernetes.io/pod-name": "demo-broker-0"}}, true},
		"an unknown label":               {metav1.LabelSelector{MatchLabels: map[string]string{"team": "x"}}, false},
		"In broker":                      {expression("app", metav1.LabelSelectorOpIn, "kafscale-broker", "web"), true},
		"In web":                         {expression("app", metav1.LabelSelectorOpIn, "web"), false},
		"NotIn web":                      {expression("app", metav1.LabelSelectorOpNotIn, "web"), true},
		"NotIn broker":                   {expression("app", metav1.LabelSelectorOpNotIn, "kafscale-broker"), false},
		"Exists cluster":                 {expression("cluster", metav1.LabelSelectorOpExists), true},
		"Exists team":                    {expression("team", metav1.LabelSelectorOpExists), false},
		"DoesNotExist team":              {expression("team", metav1.LabelSelectorOpDoesNotExist), true},
		"DoesNotExist app":               {expression("app", metav1.LabelSelectorOpDoesNotExist), false},
		"DoesNotExist a StatefulSet key": {expression("controller-revision-hash", metav1.LabelSelectorOpDoesNotExist), false},
		"In a StatefulSet key":           {expression("apps.kubernetes.io/pod-index", metav1.LabelSelectorOpIn, "0"), true},
	} {
		if got := selectsBrokerPods(tc.selector, "demo"); got != tc.want {
			t.Fatal(name, got)
		}
	}
}

func TestPodUsesSecret(t *testing.T) {
	ref := &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "identity"}, Key: "key"}}
	from := []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "identity"}}}}
	for name, tc := range map[string]struct {
		spec corev1.PodSpec
		want bool
	}{
		"nothing":         {corev1.PodSpec{Containers: []corev1.Container{{Env: []corev1.EnvVar{{Name: "A", Value: "1"}}, EnvFrom: []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{}}}}}, Volumes: []corev1.Volume{{Name: "p", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{{ConfigMap: &corev1.ConfigMapProjection{}}}}}}}}, false},
		"another Secret":  {corev1.PodSpec{Volumes: []corev1.Volume{{Name: "s", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "other"}}}}}, false},
		"volume":          {corev1.PodSpec{Volumes: []corev1.Volume{{Name: "s", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "identity"}}}}}, true},
		"projected":       {corev1.PodSpec{Volumes: []corev1.Volume{{Name: "p", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{{Secret: &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: "identity"}}}}}}}}}, true},
		"env":             {corev1.PodSpec{Containers: []corev1.Container{{Env: []corev1.EnvVar{{Name: "K", ValueFrom: ref}}}}}, true},
		"envFrom in init": {corev1.PodSpec{InitContainers: []corev1.Container{{EnvFrom: from}}}, true},
		"ephemeral env":   {corev1.PodSpec{EphemeralContainers: []corev1.EphemeralContainer{{EphemeralContainerCommon: corev1.EphemeralContainerCommon{Env: []corev1.EnvVar{{Name: "K", ValueFrom: ref}}}}}}, true},
		"ephemeral clean": {corev1.PodSpec{EphemeralContainers: []corev1.EphemeralContainer{{}}}, false},
	} {
		if got := podUsesSecret(&tc.spec, "identity"); got != tc.want {
			t.Fatal(name, got)
		}
	}
}

func TestOperatorFloorNamesTheForwardingKey(t *testing.T) {
	cluster := pqCluster(authn.TLSProfileStrict, false)
	floor := &unstructured.Unstructured{}
	fillProxyTLSFloor(floor, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, "image")
	if floor.GetAnnotations()[proxyIdentitySecretAnnotation] != "identity" {
		t.Fatal("the floor must name the forwarding key Secret", floor.GetAnnotations())
	}
	cluster.Spec.Security.IdentitySecretRef = ""
	fillProxyTLSFloor(floor, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, "image")
	if _, ok := floor.GetAnnotations()[proxyIdentitySecretAnnotation]; ok {
		t.Fatal("no forwarding key, no annotation", floor.GetAnnotations())
	}
}
