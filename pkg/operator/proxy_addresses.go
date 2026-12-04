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
	"sort"
	"time"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	allowExternalIPsLabel = "kafscale.io/allow-external-ips"
	proxyAddressRequeue   = 5 * time.Second
	proxyNotReadyRequeue  = 30 * time.Second
	proxyExternalIPReason = "ExternalIPsPresent"
)

type proxyAddresses struct {
	IPs     []string
	Missing bool
	Waiting bool
}

func collectProxyAddresses(ctx context.Context, c client.Reader, namespace string, names []string) (proxyAddresses, error) {
	var out proxyAddresses
	seen := map[string]bool{}
	for _, name := range names {
		svc := &corev1.Service{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, svc); err != nil {
			if apierrors.IsNotFound(err) {
				out.Missing = true
				continue
			}
			return out, err
		}
		found := append([]string(nil), svc.Spec.ClusterIPs...)
		if len(svc.Spec.ClusterIPs) == 0 {
			out.Waiting = true
		}
		balanced := false
		for _, ingress := range svc.Status.LoadBalancer.Ingress {
			if ingress.IP != "" {
				found = append(found, ingress.IP)
			}
			if ingress.IP != "" || ingress.Hostname != "" {
				balanced = true
			}
		}
		if svc.Spec.Type == corev1.ServiceTypeLoadBalancer && !balanced {
			out.Waiting = true
		}
		for _, ip := range found {
			if ip != "" && ip != corev1.ClusterIPNone && !seen[ip] {
				seen[ip] = true
				out.IPs = append(out.IPs, ip)
			}
		}
	}
	sort.Strings(out.IPs)
	return out, nil
}

func ExternalIPRisks(ctx context.Context, c client.Reader, protected []string) ([]string, error) {
	list := &corev1.ServiceList{}
	if err := c.List(ctx, list); err != nil {
		return nil, err
	}
	labelled := map[string]bool{}
	var risks []string
	for _, svc := range list.Items {
		if len(svc.Spec.ExternalIPs) == 0 {
			continue
		}
		allowed, known := labelled[svc.Namespace]
		if !known {
			namespace := &corev1.Namespace{}
			if err := c.Get(ctx, client.ObjectKey{Name: svc.Namespace}, namespace); err != nil && !apierrors.IsNotFound(err) {
				return nil, err
			}
			allowed = namespace.Labels[allowExternalIPsLabel] == "true"
			labelled[svc.Namespace] = allowed
		}
		switch {
		case containsAny(svc.Spec.ExternalIPs, protected):
			risks = append(risks, fmt.Sprintf("the Service %s/%s sets an externalIP that is an address of a proxy Service", svc.Namespace, svc.Name))
		case !allowed:
			risks = append(risks, fmt.Sprintf("the Service %s/%s sets spec.externalIPs in a namespace without the label %s=true", svc.Namespace, svc.Name, allowExternalIPsLabel))
		}
	}
	sort.Strings(risks)
	return risks, nil
}

func containsAny(values, wanted []string) bool {
	for _, value := range values {
		if contains(wanted, value) {
			return true
		}
	}
	return false
}

func liveClusterNamespaces(ctx context.Context, c client.Reader) ([]string, error) {
	list := &kafscalev1.KafscaleClusterList{}
	if err := c.List(ctx, list); err != nil {
		if meta.IsNoMatchError(err) || apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	var out []string
	for _, cluster := range list.Items {
		if !contains(out, cluster.Namespace) {
			out = append(out, cluster.Namespace)
		}
	}
	sort.Strings(out)
	return out, nil
}

func waitForProxyAddresses(ctx context.Context, c client.Reader, namespace string, names []string, limit time.Duration) (proxyAddresses, error) {
	var last proxyAddresses
	poll := func(ctx context.Context) (bool, error) {
		var err error
		last, err = collectProxyAddresses(ctx, c, namespace, names)
		return err != nil || !last.Waiting || last.Missing, err
	}
	if limit <= 0 {
		_, err := poll(ctx)
		return last, err
	}
	if err := wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, limit, true, poll); err != nil && !wait.Interrupted(err) {
		return last, err
	}
	return last, nil
}
