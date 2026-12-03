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
	"strconv"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	"github.com/KafScale/platform/v2/pkg/authn"
	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
)

const (
	proxyTLSDowngradeReason = "ProxyTLSDowngrade"
	proxyTLSRestoreReason   = "ProxyTLSPolicyRestored"
)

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

func proxyTLSRank(policy authn.PQPolicy) int {
	switch policy.Profile {
	case authn.TLSProfileStrict:
		return 2
	case authn.TLSProfileHybridCNSA:
		return 1
	}
	return 0
}

func proxyTLSWeaker(next, current authn.PQPolicy) bool {
	return proxyTLSRank(next) < proxyTLSRank(current) || (current.RequirePQ && !next.RequirePQ)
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

func applyProxyTLSPolicy(container *corev1.Container, policy authn.PQPolicy) {
	env := container.Env[:0]
	for _, entry := range container.Env {
		if entry.Name != authn.TLSProfileEnv && entry.Name != authn.TLSRequirePQEnv {
			env = append(env, entry)
		}
	}
	container.Env = env
	if !policy.Enforced() {
		return
	}
	container.Env = append(container.Env,
		corev1.EnvVar{Name: authn.TLSProfileEnv, Value: policy.Profile},
		corev1.EnvVar{Name: authn.TLSRequirePQEnv, Value: strconv.FormatBool(policy.RequirePQ)},
	)
}

func (r *ClusterReconciler) reportProxyTLSChange(ctx context.Context, cluster *kafscalev1.KafscaleCluster, current []corev1.EnvVar, next authn.PQPolicy) {
	previous := proxyTLSEnvPolicy(current)
	if previous == next {
		return
	}
	logger := ctrl.LoggerFrom(ctx).WithValues("cluster", cluster.Name, "from_profile", previous.Profile, "from_require_pq", previous.RequirePQ, "to_profile", next.Profile, "to_require_pq", next.RequirePQ)
	if proxyTLSWeaker(next, previous) {
		logger.Info("WARNING: proxy TLS post-quantum policy downgraded; set spec.proxy.tls.pq.allowDowngrade back to false", "allow_downgrade", cluster.Spec.Proxy.TLS.PQ.AllowDowngrade)
		if r.Recorder != nil {
			r.Recorder.Eventf(cluster, nil, corev1.EventTypeWarning, proxyTLSDowngradeReason, "Downgrade", "proxy TLS policy downgraded from profile %q require_pq=%t to profile %q require_pq=%t; set spec.proxy.tls.pq.allowDowngrade back to false", previous.Profile, previous.RequirePQ, next.Profile, next.RequirePQ)
		}
		return
	}
	logger.Info("proxy TLS post-quantum policy applied from the cluster spec")
	if r.Recorder != nil {
		r.Recorder.Eventf(cluster, nil, corev1.EventTypeNormal, proxyTLSRestoreReason, "Reconcile", "proxy TLS policy set to profile %q require_pq=%t from the cluster spec", next.Profile, next.RequirePQ)
	}
}
