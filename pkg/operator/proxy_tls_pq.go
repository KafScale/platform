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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	proxyTLSDowngradeReason            = "ProxyTLSDowngrade"
	proxyTLSRestoreReason              = "ProxyTLSPolicyRestored"
	proxyTLSDowngradeBlockedReason     = "ProxyTLSPolicyDowngradeBlocked"
	proxyTLSDowngradeBlockedCondition  = "ProxyTLSPolicyDowngradeBlocked"
	proxyTLSHeldBackReason             = "ProxyTLSPolicyHeldBack"
	proxyTLSPolicyAnnotation           = "kafscale.io/proxy-tls-policy"
	proxyTLSAllowDowngradeAnnotation   = "kafscale.io/pq-allow-downgrade"
	proxyTLSDowngradeArmedAnnotation   = "kafscale.io/pq-downgrade-armed"
	proxyTLSDowngradePendingAnnotation = "kafscale.io/pq-downgrade-pending"
	heldProxyTLSValueLimit             = 100
	heldProxyTLSMessageLimit           = 480
	proxyTLSAllowLeftOnReason          = "ProxyTLSAllowDowngradeLeftOn"
	proxyTLSFloorApp                   = "kafscale-proxy-tls-floor"
	proxyTLSGuardEnv                   = "KAFSCALE_PROXY_TLS_GUARD"
	proxyTLSPodPolicyEnv               = "KAFSCALE_OPERATOR_PROXY_POD_POLICY"
	proxyTLSGuardAnnotation            = "kafscale.io/proxy-tls-guard"
	proxyTLSAllowedImagesEnv           = "KAFSCALE_PROXY_TLS_ALLOWED_IMAGES"
	proxyImageBlockedReason            = "ProxyImageDowngradeBlocked"
	proxyImageDowngradeReason          = "ProxyImageDowngrade"
	proxyOperatorReleaseEnv            = "KAFSCALE_OPERATOR_RELEASE"
	proxyOperatorReleaseLabel          = "kafscale.io/operator-release"
	proxyClusterAnnotation             = "kafscale.io/cluster"
	proxyClusterNamespaceAnnotation    = "kafscale.io/cluster-namespace"
)

var proxyTLSFloorGVK = schema.GroupVersionKind{Group: "kafscale.io", Version: "v1", Kind: "ClusterProxyTLSFloor"}
var proxyTLSFloorListGVK = schema.GroupVersionKind{Group: "kafscale.io", Version: "v1", Kind: "ClusterProxyTLSFloorList"}

func proxyTLSGuardEnabled() bool {
	return os.Getenv(proxyTLSGuardEnv) == "true"
}

func proxyNamespace(cluster *kafscalev1.KafscaleCluster) string {
	if ns := strings.TrimSpace(cluster.Spec.LfsProxy.Namespace); ns != "" {
		return ns
	}
	return cluster.Namespace
}

type proxyTLSDecision struct {
	policy       authn.PQPolicy
	blocked      bool
	image        string
	imageBlocked bool
	imageChanged bool
	guard        bool
}

func proxyTLSPolicy(cluster *kafscalev1.KafscaleCluster) (authn.PQPolicy, error) {
	spec := cluster.Spec.Proxy.TLS.PQ
	policy, err := authn.ParsePQPolicy(spec.Profile, strconv.FormatBool(spec.RequirePQ))
	if err != nil {
		return authn.PQPolicy{}, err
	}
	if policy.Enforced() && cluster.Spec.LfsProxy.Enabled && cluster.Spec.Security.TLSSecretRef == "" {
		return authn.PQPolicy{}, errors.New("spec.proxy.tls.pq requires spec.security.tlsSecretRef, because the proxy needs a TLS listener to apply it to")
	}
	return policy, nil
}

func strongestProxyTLSPolicy(policies ...authn.PQPolicy) authn.PQPolicy {
	var best authn.PQPolicy
	for _, policy := range policies {
		if policy.Strength() > best.Strength() {
			best.Profile = policy.Profile
		}
		if policy.RequirePQ {
			best.RequirePQ = true
		}
	}
	return best
}

func proxyTLSEnvPolicy(env []corev1.EnvVar) authn.PQPolicy {
	var profile, requirePQ string
	for _, entry := range env {
		switch entry.Name {
		case authn.TLSProfileEnv:
			profile = entry.Value
		case authn.TLSRequirePQEnv:
			requirePQ = entry.Value
		}
	}
	policy, err := authn.ParsePQPolicy(profile, requirePQ)
	if err != nil {
		return authn.PQPolicy{}
	}
	return policy
}

func applyProxyTLSPolicy(container *corev1.Container, policy authn.PQPolicy, guard bool) {
	env := container.Env[:0]
	for _, entry := range container.Env {
		if entry.Name != authn.TLSProfileEnv && entry.Name != authn.TLSRequirePQEnv && entry.Name != authn.TLSGuardEnv {
			env = append(env, entry)
		}
	}
	container.Env = env
	if guard {
		container.Env = append(container.Env, corev1.EnvVar{Name: authn.TLSGuardEnv, Value: "true"})
	}
	if !policy.Enforced() {
		return
	}
	container.Env = append(container.Env,
		corev1.EnvVar{Name: authn.TLSProfileEnv, Value: policy.Profile},
		corev1.EnvVar{Name: authn.TLSRequirePQEnv, Value: strconv.FormatBool(policy.RequirePQ)},
	)
}

func applyLFSHTTPTLS(container *corev1.Container, policy authn.PQPolicy) {
	if !policy.Enforced() {
		return
	}
	container.Env = append(container.Env,
		corev1.EnvVar{Name: "KAFSCALE_LFS_PROXY_HTTP_TLS_ENABLED", Value: "true"},
		corev1.EnvVar{Name: "KAFSCALE_LFS_PROXY_HTTP_TLS_CERT_FILE", Value: kafkaSecurityPath + "/tls/tls.crt"},
		corev1.EnvVar{Name: "KAFSCALE_LFS_PROXY_HTTP_TLS_KEY_FILE", Value: kafkaSecurityPath + "/tls/tls.key"},
	)
}

func shortenWithHash(prefix, name, suffix string, limit int) string {
	full := prefix + name + suffix
	if len(full) <= limit {
		return full
	}
	sum := sha256.Sum256([]byte(name))
	tag := "-" + hex.EncodeToString(sum[:4])
	keep := limit - len(suffix) - len(tag)
	head := strings.TrimRight(prefix+name, "-.")
	if len(head) > keep {
		head = strings.TrimRight(head[:keep], "-.")
	}
	return head + tag + suffix
}

func proxyTLSFloorNameIn(namespace string, cluster *kafscalev1.KafscaleCluster) string {
	return shortenWithHash(namespace+"."+cluster.Namespace+".", cluster.Name, "", 253)
}

func proxyTLSFloorName(cluster *kafscalev1.KafscaleCluster) string {
	return proxyTLSFloorNameIn(proxyNamespace(cluster), cluster)
}

func proxyTLSFloorLabel(cluster *kafscalev1.KafscaleCluster) string {
	return shortenWithHash("", cluster.Name, "", 63)
}

func proxyTLSFloorNamespaceLabel(cluster *kafscalev1.KafscaleCluster) string {
	return shortenWithHash("", cluster.Namespace, "", 63)
}

func floorBelongsTo(floor *unstructured.Unstructured, cluster *kafscalev1.KafscaleCluster) bool {
	annotations := floor.GetAnnotations()
	return annotations[proxyClusterAnnotation] == cluster.Name && annotations[proxyClusterNamespaceAnnotation] == cluster.Namespace
}

func proxyTLSPolicyAnnotationValue(policy authn.PQPolicy) string {
	return "profile=" + policy.Profile + ",requirePQ=" + strconv.FormatBool(policy.RequirePQ)
}

func parseProxyTLSPolicyAnnotation(value string) (authn.PQPolicy, bool) {
	if value == "" {
		return authn.PQPolicy{}, false
	}
	var profile, requirePQ string
	for _, part := range strings.Split(value, ",") {
		key, val, ok := strings.Cut(part, "=")
		if !ok {
			return authn.PQPolicy{}, false
		}
		switch key {
		case "profile":
			profile = val
		case "requirePQ":
			requirePQ = val
		default:
			return authn.PQPolicy{}, false
		}
	}
	policy, err := authn.ParsePQPolicy(profile, requirePQ)
	if err != nil {
		return authn.PQPolicy{}, false
	}
	return policy, true
}

func newProxyTLSFloorIn(namespace string, cluster *kafscalev1.KafscaleCluster) *unstructured.Unstructured {
	floor := &unstructured.Unstructured{}
	floor.SetGroupVersionKind(proxyTLSFloorGVK)
	floor.SetName(proxyTLSFloorNameIn(namespace, cluster))
	return floor
}

func newProxyTLSFloor(cluster *kafscalev1.KafscaleCluster) *unstructured.Unstructured {
	return newProxyTLSFloorIn(proxyNamespace(cluster), cluster)
}

func (r *ClusterReconciler) loadProxyTLSFloorIn(ctx context.Context, namespace string, cluster *kafscalev1.KafscaleCluster) (*unstructured.Unstructured, error) {
	floor := newProxyTLSFloorIn(namespace, cluster)
	err := r.Client.Get(ctx, client.ObjectKeyFromObject(floor), floor)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return floor, nil
}

func (r *ClusterReconciler) loadProxyTLSFloor(ctx context.Context, cluster *kafscalev1.KafscaleCluster) (*unstructured.Unstructured, error) {
	return r.loadProxyTLSFloorIn(ctx, proxyNamespace(cluster), cluster)
}

func (r *ClusterReconciler) clusterFloors(ctx context.Context, cluster *kafscalev1.KafscaleCluster) ([]*unstructured.Unstructured, error) {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(proxyTLSFloorListGVK)
	err := r.Client.List(ctx, list, client.MatchingLabels{"app": proxyTLSFloorApp, "cluster": proxyTLSFloorLabel(cluster), proxyClusterNamespaceLabel: proxyTLSFloorNamespaceLabel(cluster)})
	if meta.IsNoMatchError(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var floors []*unstructured.Unstructured
	for i := range list.Items {
		if floorBelongsTo(&list.Items[i], cluster) {
			floors = append(floors, &list.Items[i])
		}
	}
	return floors, nil
}

func proxyTLSFloorSpecPolicy(floor *unstructured.Unstructured) (authn.PQPolicy, error) {
	profile, _, _ := unstructured.NestedString(floor.Object, "spec", "profile")
	requirePQ, _, _ := unstructured.NestedBool(floor.Object, "spec", "requirePQ")
	return authn.ParsePQPolicy(profile, strconv.FormatBool(requirePQ))
}

func (r *ClusterReconciler) proxyTLSFloorPolicy(ctx context.Context, cluster *kafscalev1.KafscaleCluster) (authn.PQPolicy, string, error) {
	floors, err := r.clusterFloors(ctx, cluster)
	if err != nil {
		return authn.PQPolicy{}, "", err
	}
	var best authn.PQPolicy
	var image string
	for _, floor := range floors {
		if !operatorReleaseFloor(floor) {
			continue
		}
		policy, err := proxyTLSFloorSpecPolicy(floor)
		if err != nil {
			return authn.PQPolicy{}, "", err
		}
		best = strongestProxyTLSPolicy(best, policy)
		if floor.GetName() == proxyTLSFloorName(cluster) {
			image, _, _ = unstructured.NestedString(floor.Object, "spec", "image")
		}
	}
	return best, image, nil
}

func lfsProxyImageFor(cluster *kafscalev1.KafscaleCluster) string {
	if image := strings.TrimSpace(cluster.Spec.LfsProxy.Image); image != "" {
		return image
	}
	return lfsProxyImage
}

func proxyTLSImageAllowed(image string) bool {
	if image == lfsProxyImage {
		return true
	}
	for _, entry := range strings.Split(os.Getenv(proxyTLSAllowedImagesEnv), ",") {
		if entry = strings.TrimSpace(entry); entry != "" && entry == image {
			return true
		}
	}
	return false
}

func lfsProxyTargetPorts(cluster *kafscalev1.KafscaleCluster) []string {
	spec := cluster.Spec.LfsProxy
	ports := []string{strconv.Itoa(int(lfsProxyPort(spec)))}
	if lfsProxyHTTPEnabled(spec) {
		ports = append(ports, strconv.Itoa(int(lfsProxyHTTPPort(spec))))
	}
	if lfsProxyMetricsEnabled(spec) {
		ports = append(ports, strconv.Itoa(int(lfsProxyMetricsPort(spec))))
	}
	return ports
}

func lfsProxyServiceNames(cluster *kafscalev1.KafscaleCluster) []string {
	return []string{lfsProxyName(cluster), lfsProxyMetricsName(cluster)}
}

func protectedFloorFields(floor *unstructured.Unstructured) map[string]any {
	fields := map[string]any{}
	for _, key := range []string{"namespace", "image", "serviceType", "ports", "services", "secrets", "serviceAnnotations"} {
		value, _, _ := unstructured.NestedFieldNoCopy(floor.Object, "spec", key)
		fields[key] = value
	}
	fields["labels"] = floor.GetLabels()
	annotations := map[string]any{}
	for key, value := range floor.GetAnnotations() {
		if key != proxyTLSAllowDowngradeAnnotation {
			annotations[key] = value
		}
	}
	fields["annotations"] = annotations
	return fields
}

func markDowngradeArmed(floor *unstructured.Unstructured, armed bool) {
	annotations := floor.GetAnnotations()
	if armed {
		annotations[proxyTLSDowngradeArmedAnnotation] = "true"
	} else {
		delete(annotations, proxyTLSDowngradeArmedAnnotation)
	}
	floor.SetAnnotations(annotations)
}

func markDowngradeState(floor *unstructured.Unstructured, armed, pending bool) {
	markDowngradeArmed(floor, armed)
	annotations := floor.GetAnnotations()
	if pending {
		annotations[proxyTLSDowngradePendingAnnotation] = "true"
	} else {
		delete(annotations, proxyTLSDowngradePendingAnnotation)
	}
	floor.SetAnnotations(annotations)
}

func (r *ClusterReconciler) applyProxyTLSFloor(ctx context.Context, cluster *kafscalev1.KafscaleCluster, policy authn.PQPolicy, image string, armed bool) error {
	return r.applyProxyTLSFloorState(ctx, cluster, policy, image, armed, false, proxyTLSGuardEnabled())
}

func (r *ClusterReconciler) applyProxyTLSFloorState(ctx context.Context, cluster *kafscalev1.KafscaleCluster, policy authn.PQPolicy, image string, armed, pending, guard bool) error {
	floor, err := r.loadProxyTLSFloor(ctx, cluster)
	if err != nil {
		return err
	}
	if floor == nil {
		if !policy.Enforced() && !proxyTLSGuardEnabled() {
			return nil
		}
		floor = newProxyTLSFloor(cluster)
		fillProxyTLSFloor(floor, cluster, policy, image)
		annotations := floor.GetAnnotations()
		annotations[proxyTLSGuardAnnotation] = strconv.FormatBool(guard)
		floor.SetAnnotations(annotations)
		markDowngradeState(floor, armed, pending)
		if err := r.Client.Create(ctx, floor); err != nil {
			if meta.IsNoMatchError(err) {
				if !policy.Enforced() || !proxyTLSGuardEnabled() {
					return nil
				}
				return fmt.Errorf("the ClusterProxyTLSFloor CRD is not installed; enable operator.proxyTLSFloorGuard in the chart, whose hook Job installs it: %w", err)
			}
			return err
		}
		return nil
	}
	stored, err := proxyTLSFloorSpecPolicy(floor)
	if err != nil {
		return err
	}
	desired := floor.DeepCopy()
	fillProxyTLSFloor(desired, cluster, policy, image)
	if guard {
		annotations := desired.GetAnnotations()
		annotations[proxyTLSGuardAnnotation] = "true"
		desired.SetAnnotations(annotations)
	}
	markDowngradeState(desired, armed, pending)
	desiredAnnotations := desired.GetAnnotations()
	delete(desiredAnnotations, proxyTLSAllowDowngradeAnnotation)
	changing := policy.WeakerThan(stored) || !equality.Semantic.DeepEqual(protectedFloorFields(floor), protectedFloorFields(desired))
	annotations := floor.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	if changing {
		if annotations[proxyTLSAllowDowngradeAnnotation] != "true" {
			annotations[proxyTLSAllowDowngradeAnnotation] = "true"
			floor.SetAnnotations(annotations)
			if err := r.Client.Update(ctx, floor); err != nil {
				return err
			}
		}
	}
	desired.SetResourceVersion(floor.GetResourceVersion())
	desired.SetAnnotations(desiredAnnotations)
	if equality.Semantic.DeepEqual(floor.Object, desired.Object) {
		return nil
	}
	return r.Client.Update(ctx, desired)
}

func fillProxyTLSFloor(floor *unstructured.Unstructured, cluster *kafscalev1.KafscaleCluster, policy authn.PQPolicy, image string) {
	labels := floor.GetLabels()
	if labels == nil {
		labels = map[string]string{}
	}
	labels["app"] = proxyTLSFloorApp
	labels["cluster"] = proxyTLSFloorLabel(cluster)
	labels[proxyClusterNamespaceLabel] = proxyTLSFloorNamespaceLabel(cluster)
	if release := os.Getenv(proxyOperatorReleaseEnv); release != "" {
		labels[proxyOperatorReleaseLabel] = release
	}
	floor.SetLabels(labels)
	annotations := floor.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations[proxyClusterAnnotation] = cluster.Name
	annotations[proxyClusterNamespaceAnnotation] = cluster.Namespace
	if secret := strings.TrimSpace(cluster.Spec.Security.IdentitySecretRef); secret != "" {
		annotations[proxyIdentitySecretAnnotation] = secret
	} else {
		delete(annotations, proxyIdentitySecretAnnotation)
	}
	floor.SetAnnotations(annotations)
	_ = unstructured.SetNestedField(floor.Object, proxyNamespace(cluster), "spec", "namespace")
	_ = unstructured.SetNestedField(floor.Object, policy.Profile, "spec", "profile")
	_ = unstructured.SetNestedField(floor.Object, policy.RequirePQ, "spec", "requirePQ")
	_ = unstructured.SetNestedField(floor.Object, image, "spec", "image")
	_ = unstructured.SetNestedField(floor.Object, string(parseServiceType(cluster.Spec.LfsProxy.Service.Type)), "spec", "serviceType")
	_ = unstructured.SetNestedStringSlice(floor.Object, lfsProxyTargetPorts(cluster), "spec", "ports")
	_ = unstructured.SetNestedStringSlice(floor.Object, lfsProxyServiceNames(cluster), "spec", "services")
	_ = unstructured.SetNestedStringSlice(floor.Object, lfsProxySecretNames(cluster), "spec", "secrets")
	_ = unstructured.SetNestedStringMap(floor.Object, copyStringMap(cluster.Spec.LfsProxy.Service.Annotations), "spec", "serviceAnnotations")
}

func lfsProxySecretNames(cluster *kafscalev1.KafscaleCluster) []string {
	if proxyNamespace(cluster) == cluster.Namespace {
		return []string{}
	}
	refs := []string{cluster.Spec.Security.IdentitySecretRef, cluster.Spec.Security.TLSSecretRef, cluster.Spec.Security.ACLSecretRef, cluster.Spec.S3.CredentialsSecretRef, cluster.Spec.LfsProxy.HTTP.APIKeySecretRef}
	names := []string{}
	seen := map[string]bool{}
	for _, ref := range refs {
		if ref = strings.TrimSpace(ref); ref != "" && !seen[ref] {
			seen[ref] = true
			names = append(names, ref)
		}
	}
	sort.Strings(names)
	return names
}

func operatorReleaseFloor(floor *unstructured.Unstructured) bool {
	release := strings.TrimSpace(os.Getenv(proxyOperatorReleaseEnv))
	if release == "" {
		return true
	}
	return floor.GetLabels()[proxyOperatorReleaseLabel] == release
}

func (r *ClusterReconciler) downgradeState(ctx context.Context, cluster *kafscalev1.KafscaleCluster) (armed, pending, guarded bool, err error) {
	guarded = proxyTLSGuardEnabled()
	floors, err := r.proxyTLSConsentFloors(ctx, cluster)
	if err != nil {
		return false, false, guarded, err
	}
	guarded, err = r.proxyTLSConsentGuarded(ctx, cluster, floors)
	if err != nil {
		return false, false, guarded, err
	}
	for _, floor := range floors {
		armed = armed || floor.GetAnnotations()[proxyTLSDowngradeArmedAnnotation] == "true"
		pending = pending || floor.GetAnnotations()[proxyTLSDowngradePendingAnnotation] == "true"
	}
	return armed, pending, guarded, nil
}

func (r *ClusterReconciler) proxyTLSConsentGuarded(ctx context.Context, cluster *kafscalev1.KafscaleCluster, floors []*unstructured.Unstructured) (bool, error) {
	if proxyTLSGuardEnabled() {
		return true, nil
	}
	strict := false
	for _, floor := range floors {
		if strictProxyTLSFloor(floor) {
			strict = true
			if floor.GetAnnotations()[proxyTLSGuardAnnotation] != "false" {
				return true, nil
			}
		}
	}
	all, err := r.clusterFloors(ctx, cluster)
	if err != nil {
		return false, err
	}
	for _, floor := range all {
		if operatorReleaseFloor(floor) && strictProxyTLSFloor(floor) {
			strict = true
			if floor.GetAnnotations()[proxyTLSGuardAnnotation] != "false" {
				return true, nil
			}
		}
	}
	if strict {
		return r.retainedProxyTLSPodPolicy(ctx)
	}
	return false, nil
}

func strictProxyTLSFloor(floor *unstructured.Unstructured) bool {
	profile, _, _ := unstructured.NestedString(floor.Object, "spec", "profile")
	return profile == authn.TLSProfileStrict
}

func (r *ClusterReconciler) downgradeArmed(ctx context.Context, cluster *kafscalev1.KafscaleCluster) (bool, error) {
	armed, _, _, err := r.downgradeState(ctx, cluster)
	return armed, err
}

func (r *ClusterReconciler) prepareProxyTLSConsent(ctx context.Context, cluster *kafscalev1.KafscaleCluster) error {
	floors, err := r.proxyTLSConsentFloors(ctx, cluster)
	if err != nil {
		return err
	}
	guarded, err := r.proxyTLSConsentGuarded(ctx, cluster, floors)
	if err != nil {
		return err
	}
	for _, floor := range floors {
		armed := floor.GetAnnotations()[proxyTLSDowngradeArmedAnnotation] == "true"
		_, distrusted := downgradeDistrust(cluster, guarded)
		armNext := guarded && (!cluster.Spec.Proxy.TLS.PQ.AllowDowngrade || armed && !distrusted)
		pending := downgradeTrustedWith(cluster, armed, guarded) && guarded
		desired := floor.DeepCopy()
		markDowngradeState(desired, armNext, pending)
		if !equality.Semantic.DeepEqual(floor.Object, desired.Object) {
			if err := r.Client.Update(ctx, desired); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *ClusterReconciler) proxyTLSConsentFloors(ctx context.Context, cluster *kafscalev1.KafscaleCluster) ([]*unstructured.Unstructured, error) {
	floor, err := r.loadProxyTLSFloor(ctx, cluster)
	if err != nil {
		return nil, err
	}
	if floor != nil {
		if operatorReleaseFloor(floor) {
			return []*unstructured.Unstructured{floor}, nil
		}
		return nil, nil
	}
	if strings.TrimSpace(os.Getenv(proxyOperatorReleaseEnv)) == "" {
		return nil, nil
	}
	floors, err := r.clusterFloors(ctx, cluster)
	if err != nil {
		return nil, err
	}
	var owned []*unstructured.Unstructured
	for _, floor := range floors {
		ns, _, _ := unstructured.NestedString(floor.Object, "spec", "namespace")
		if operatorReleaseFloor(floor) && floor.GetName() == newProxyTLSFloorIn(ns, cluster).GetName() {
			owned = append(owned, floor)
		}
	}
	return owned, nil
}

func (r *ClusterReconciler) finishProxyTLSDowngrade(ctx context.Context, cluster *kafscalev1.KafscaleCluster) error {
	floors, err := r.proxyTLSConsentFloors(ctx, cluster)
	if err != nil {
		return err
	}
	for _, floor := range floors {
		if floor.GetAnnotations()[proxyTLSDowngradePendingAnnotation] != "true" {
			continue
		}
		markDowngradeState(floor, false, false)
		if err := r.Client.Update(ctx, floor); err != nil {
			return err
		}
	}
	return nil
}

func downgradeTrustedWith(cluster *kafscalev1.KafscaleCluster, armed, guarded bool) bool {
	_, distrusted := downgradeDistrust(cluster, guarded)
	return cluster.Spec.Proxy.TLS.PQ.AllowDowngrade && (!guarded || !distrusted && armed)
}

func (r *ClusterReconciler) downgradeTrusted(ctx context.Context, cluster *kafscalev1.KafscaleCluster) (bool, error) {
	if !cluster.Spec.Proxy.TLS.PQ.AllowDowngrade {
		return false, nil
	}
	armed, _, guarded, err := r.downgradeState(ctx, cluster)
	if err != nil {
		return false, err
	}
	return downgradeTrustedWith(cluster, armed || cluster.DeletionTimestamp != nil, guarded), nil
}

func (r *ClusterReconciler) resolveProxyTLSPolicy(ctx context.Context, cluster *kafscalev1.KafscaleCluster, liveEnv []corev1.EnvVar, liveAnn string, trusted bool) (authn.PQPolicy, bool, bool, error) {
	spec, err := proxyTLSPolicy(cluster)
	if err != nil {
		return authn.PQPolicy{}, false, false, err
	}
	floor, _, err := r.proxyTLSFloorPolicy(ctx, cluster)
	if err != nil {
		return authn.PQPolicy{}, false, false, err
	}
	held := strongestProxyTLSPolicy(floor, proxyTLSEnvPolicy(liveEnv))
	if parsed, ok := parseProxyTLSPolicyAnnotation(liveAnn); ok {
		held = strongestProxyTLSPolicy(held, parsed)
	}
	if !spec.WeakerThan(held) {
		return spec, false, false, nil
	}
	if !trusted {
		return held, true, false, nil
	}
	return spec, false, true, nil
}

func (r *ClusterReconciler) reportProxyTLSEvents(ctx context.Context, cluster *kafscalev1.KafscaleCluster, beforeEnv []corev1.EnvVar, beforeAnn string, applied authn.PQPolicy, appliedImage string, blocked bool, result controllerutil.OperationResult) {
	logger := ctrl.LoggerFrom(ctx).WithValues("cluster", cluster.Name, "profile", applied.Profile, "require_pq", applied.RequirePQ)
	if blocked {
		if cluster.Spec.Proxy.TLS.PQ.AllowDowngrade {
			message := heldDowngradeMessage(cluster, applied, appliedImage)
			logger.Info("WARNING: proxy TLS downgrade held back: " + message)
			if r.Recorder != nil {
				r.Recorder.Eventf(cluster, nil, corev1.EventTypeWarning, proxyTLSDowngradeBlockedReason, "Blocked", "%s", message)
			}
			return
		}
		logger.Info("WARNING: proxy TLS post-quantum policy downgrade refused; set spec.proxy.tls.pq.allowDowngrade to apply the weaker spec")
		if r.Recorder != nil {
			r.Recorder.Eventf(cluster, nil, corev1.EventTypeWarning, proxyTLSDowngradeBlockedReason, "Blocked", "proxy TLS policy downgrade to profile %q require_pq=%t was refused; the last applied policy was kept. Set spec.proxy.tls.pq.allowDowngrade to true to apply it, then set it back to false", cluster.Spec.Proxy.TLS.PQ.Profile, cluster.Spec.Proxy.TLS.PQ.RequirePQ)
		}
	}
	if r.Recorder == nil || result != controllerutil.OperationResultUpdated {
		return
	}
	beforeEnvPolicy := proxyTLSEnvPolicy(beforeEnv)
	beforeAnnPolicy, hasAnn := parseProxyTLSPolicyAnnotation(beforeAnn)
	if hasAnn && beforeEnvPolicy != beforeAnnPolicy {
		eventType := corev1.EventTypeNormal
		if beforeEnvPolicy.WeakerThan(beforeAnnPolicy) {
			eventType = corev1.EventTypeWarning
		}
		logger.Info("proxy TLS post-quantum policy restored after a Deployment edit")
		r.Recorder.Eventf(cluster, nil, eventType, proxyTLSRestoreReason, "Reconcile", "proxy TLS policy restored to profile %q require_pq=%t after a Deployment edit", applied.Profile, applied.RequirePQ)
	}
	if hasAnn && applied.WeakerThan(beforeAnnPolicy) && cluster.Spec.Proxy.TLS.PQ.AllowDowngrade {
		logger.Info("WARNING: proxy TLS post-quantum policy downgraded; set spec.proxy.tls.pq.allowDowngrade back to false")
		r.Recorder.Eventf(cluster, nil, corev1.EventTypeWarning, proxyTLSDowngradeReason, "Downgrade", "proxy TLS policy downgraded from profile %q require_pq=%t to profile %q require_pq=%t; set spec.proxy.tls.pq.allowDowngrade back to false", beforeAnnPolicy.Profile, beforeAnnPolicy.RequirePQ, applied.Profile, applied.RequirePQ)
	}
}

func (r *ClusterReconciler) setProxyTLSDowngradeCondition(cluster *kafscalev1.KafscaleCluster, decision proxyTLSDecision) {
	blocked, applied := decision.blocked || decision.imageBlocked, decision.policy
	condition := metav1.Condition{
		Type:               proxyTLSDowngradeBlockedCondition,
		ObservedGeneration: cluster.Generation,
		LastTransitionTime: metav1.Now(),
	}
	switch {
	case blocked && cluster.Spec.Proxy.TLS.PQ.AllowDowngrade:
		condition.Status, condition.Reason, condition.Message = metav1.ConditionTrue, proxyTLSDowngradeBlockedReason, heldDowngradeMessage(cluster, applied, decision.image)
	case blocked:
		condition.Status, condition.Reason = metav1.ConditionTrue, proxyTLSDowngradeBlockedReason
		condition.Message = fmt.Sprintf("%s; set allowDowngrade to apply them, including changes others wrote", heldProxyTLSChanges(cluster, applied, decision.image))
	case cluster.Spec.Proxy.TLS.PQ.AllowDowngrade:
		condition.Status, condition.Reason = metav1.ConditionFalse, proxyTLSAllowLeftOnReason
		condition.Message = fmt.Sprintf("proxy TLS policy is profile %q require_pq=%t, and spec.proxy.tls.pq.allowDowngrade is still true; set it back to false", applied.Profile, applied.RequirePQ)
	default:
		condition.Status = metav1.ConditionFalse
		condition.Reason = "ProxyTLSPolicyApplied"
		condition.Message = fmt.Sprintf("proxy TLS policy is profile %q require_pq=%t", applied.Profile, applied.RequirePQ)
	}
	meta.SetStatusCondition(&cluster.Status.Conditions, condition)
}

func heldDowngradeMessage(cluster *kafscalev1.KafscaleCluster, applied authn.PQPolicy, appliedImage string) string {
	head := heldProxyTLSChanges(cluster, applied, appliedImage)
	if reason, distrusted := downgradeDistrust(cluster, true); distrusted {
		return fmt.Sprintf("%s: %s is not True (%s). Set allowDowngrade to false, then set it to true again", head, brokerNamespaceCondition, reason)
	}
	return fmt.Sprintf("%s: allowDowngrade has not been seen false since this was held. Set allowDowngrade to false, then set it to true again", head)
}

func heldProxyTLSChanges(cluster *kafscalev1.KafscaleCluster, applied authn.PQPolicy, appliedImage string) string {
	var changes []string
	pq := cluster.Spec.Proxy.TLS.PQ
	if pq.Profile != applied.Profile {
		changes = append(changes, fmt.Sprintf("spec.proxy.tls.pq.profile %q (applied %q)", pq.Profile, applied.Profile))
	}
	if pq.RequirePQ != applied.RequirePQ {
		changes = append(changes, fmt.Sprintf("spec.proxy.tls.pq.requirePQ %t (applied %t)", pq.RequirePQ, applied.RequirePQ))
	}
	want := lfsProxyImageFor(cluster)
	if appliedImage != "" && want != appliedImage {
		changes = append(changes, fmt.Sprintf("spec.lfsProxy.image %q (applied %q)", shortenHeldValue(want), shortenHeldValue(appliedImage)))
	}
	if len(changes) == 0 {
		return "the spec is weaker than the applied proxy TLS policy"
	}
	return strings.Join(changes, ", ")
}

func shortenHeldValue(value string) string {
	runes := []rune(value)
	if len(runes) <= heldProxyTLSValueLimit {
		return value
	}
	return string(runes[:heldProxyTLSValueLimit-3]) + "..."
}

func holdBackProxyTLSCondition(cluster *kafscalev1.KafscaleCluster) {
	reason, message := "", ""
	if gate := meta.FindStatusCondition(cluster.Status.Conditions, proxyNamespaceCondition); gate != nil {
		reason, message = gate.Reason, gate.Message
	}
	pq := cluster.Spec.Proxy.TLS.PQ
	meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{
		Type:               proxyTLSDowngradeBlockedCondition,
		Status:             metav1.ConditionFalse,
		ObservedGeneration: cluster.Generation,
		LastTransitionTime: metav1.Now(),
		Reason:             proxyTLSHeldBackReason,
		Message:            fmt.Sprintf("proxy TLS policy profile %q require_pq=%t is not applied: the operator writes no proxy until %s is True (%s: %s)", pq.Profile, pq.RequirePQ, proxyNamespaceCondition, reason, message),
	})
}

func (r *ClusterReconciler) loadLiveProxyTLS(ctx context.Context, deploy *appsv1.Deployment) ([]corev1.EnvVar, string, error) {
	key := client.ObjectKeyFromObject(deploy)
	if err := r.Client.Get(ctx, key, deploy); err != nil {
		if !apierrors.IsNotFound(err) {
			return nil, "", err
		}
		*deploy = appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}}
		return nil, "", nil
	}
	if len(deploy.Spec.Template.Spec.Containers) == 0 {
		return nil, "", nil
	}
	return append([]corev1.EnvVar(nil), deploy.Spec.Template.Spec.Containers[0].Env...), deploy.Annotations[proxyTLSPolicyAnnotation], nil
}

func (r *ClusterReconciler) settleProxyTLS(ctx context.Context, cluster *kafscalev1.KafscaleCluster, liveEnv []corev1.EnvVar, liveAnn string) (proxyTLSDecision, error) {
	armed, _, guarded, err := r.downgradeState(ctx, cluster)
	if err != nil {
		return proxyTLSDecision{}, err
	}
	trusted := downgradeTrustedWith(cluster, armed, guarded)
	applied, blocked, _, err := r.resolveProxyTLSPolicy(ctx, cluster, liveEnv, liveAnn, trusted)
	if err != nil {
		return proxyTLSDecision{}, err
	}
	decision := proxyTLSDecision{policy: applied, blocked: blocked, image: lfsProxyImageFor(cluster)}
	decision.guard = proxyTLSGuardEnabled()
	if !decision.guard && applied.Profile == authn.TLSProfileStrict {
		decision.guard, err = r.retainedProxyTLSGuard(ctx, cluster)
		if err != nil {
			return proxyTLSDecision{}, err
		}
	}
	_, heldImage, err := r.proxyTLSFloorPolicy(ctx, cluster)
	if err != nil {
		return proxyTLSDecision{}, err
	}
	if heldImage != "" && decision.image != heldImage && (proxyTLSGuardEnabled() || applied.Enforced()) && !proxyTLSImageAllowed(decision.image) {
		if trusted {
			decision.imageChanged = true
		} else {
			decision.image = heldImage
			decision.imageBlocked = true
		}
	}
	guarded = guarded || decision.guard
	_, distrusted := downgradeDistrust(cluster, guarded)
	armNext := guarded && (!cluster.Spec.Proxy.TLS.PQ.AllowDowngrade || armed && !distrusted)
	pending := trusted && guarded
	if err := r.applyProxyTLSFloorState(ctx, cluster, applied, decision.image, armNext, pending, decision.guard); err != nil {
		return proxyTLSDecision{}, err
	}
	return decision, nil
}

func (r *ClusterReconciler) retainedProxyTLSGuard(ctx context.Context, cluster *kafscalev1.KafscaleCluster) (bool, error) {
	floors, err := r.clusterFloors(ctx, cluster)
	if err != nil {
		return false, err
	}
	for _, floor := range floors {
		if !operatorReleaseFloor(floor) || floor.GetAnnotations()[proxyTLSGuardAnnotation] == "false" {
			continue
		}
		policy, err := proxyTLSFloorSpecPolicy(floor)
		if err != nil {
			return false, err
		}
		if floor.GetAnnotations()[proxyTLSGuardAnnotation] == "true" || policy.Profile == authn.TLSProfileStrict {
			return true, nil
		}
	}
	return r.retainedProxyTLSPodPolicy(ctx)
}

func (r *ClusterReconciler) retainedProxyTLSPodPolicy(ctx context.Context) (bool, error) {
	name := strings.TrimSpace(os.Getenv(proxyTLSPodPolicyEnv))
	if name == "" {
		return false, nil
	}
	policy := &unstructured.Unstructured{}
	policy.SetAPIVersion("admissionregistration.k8s.io/v1")
	policy.SetKind("ValidatingAdmissionPolicy")
	err := r.Client.Get(ctx, client.ObjectKey{Name: name}, policy)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return false, nil
	}
	return err == nil, err
}

func stampProxyTLS(deploy *appsv1.Deployment, applied authn.PQPolicy, lfsHTTP, guard bool) {
	if deploy.Annotations == nil {
		deploy.Annotations = map[string]string{}
	}
	deploy.Annotations[proxyTLSPolicyAnnotation] = proxyTLSPolicyAnnotationValue(applied)
	container := &deploy.Spec.Template.Spec.Containers[0]
	applyProxyTLSPolicy(container, applied, guard)
	if lfsHTTP {
		applyLFSHTTPTLS(container, applied)
	}
}

func (r *ClusterReconciler) recordProxyTLS(ctx context.Context, cluster *kafscalev1.KafscaleCluster, liveEnv []corev1.EnvVar, liveAnn string, decision proxyTLSDecision, result controllerutil.OperationResult) {
	previous := meta.FindStatusCondition(cluster.Status.Conditions, proxyTLSDowngradeBlockedCondition)
	newlyBlocked := (decision.blocked || decision.imageBlocked) && (previous == nil || previous.Status != metav1.ConditionTrue)
	r.reportProxyTLSEvents(ctx, cluster, liveEnv, liveAnn, decision.policy, decision.image, decision.blocked && newlyBlocked, result)
	r.reportProxyImageEvents(ctx, cluster, decision, newlyBlocked)
	r.setProxyTLSDowngradeCondition(cluster, decision)
}

func (r *ClusterReconciler) reportProxyImageEvents(ctx context.Context, cluster *kafscalev1.KafscaleCluster, decision proxyTLSDecision, newlyBlocked bool) {
	logger := ctrl.LoggerFrom(ctx).WithValues("cluster", cluster.Name)
	if decision.imageBlocked && newlyBlocked {
		logger.Info("WARNING: proxy image change refused; set spec.proxy.tls.pq.allowDowngrade to run an image outside the built-in and allowed images", "image", shortenHeldValue(lfsProxyImageFor(cluster)))
		if r.Recorder != nil {
			r.Recorder.Eventf(cluster, nil, corev1.EventTypeWarning, proxyImageBlockedReason, "Blocked", "proxy image %q is neither the built-in image nor an allowed image, so the last applied image %q was kept. Set spec.proxy.tls.pq.allowDowngrade to true to apply it, then set it back to false", shortenHeldValue(lfsProxyImageFor(cluster)), shortenHeldValue(decision.image))
		}
	}
	if decision.imageChanged {
		logger.Info("WARNING: proxy image outside the built-in and allowed images applied under allowDowngrade", "image", decision.image)
		if r.Recorder != nil {
			r.Recorder.Eventf(cluster, nil, corev1.EventTypeWarning, proxyImageDowngradeReason, "Downgrade", "proxy image %q is neither the built-in image nor an allowed image; set spec.proxy.tls.pq.allowDowngrade back to false", decision.image)
		}
	}
}
