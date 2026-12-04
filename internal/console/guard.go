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

package console

import (
	"context"
	"net/http"
	"sort"
	"strings"
	"time"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	guardStateOff         = "off"
	guardStateProtected   = "protected"
	guardStateNoPolicy    = "on_no_policy"
	guardStateDegraded    = "degraded"
	guardStateAtRisk      = "at_risk"
	guardSeverityOK       = "ok"
	guardPendingReason    = "GuardChecksPending"
	guardNoClustersReason = "NoKafscaleCluster"

	guardBrokerCondition = "BrokerNamespaceIsolated"
	guardProxyCondition  = "ProxyNamespaceIsolated"
	guardPolicyCondition = "ProxyTLSPolicyDowngradeBlocked"
	guardCRDCondition    = "KafscaleClusterCRDCurrent"
	guardHeldBackReason  = "ProxyTLSPolicyHeldBack"
	guardAppliedReason   = "ProxyTLSPolicyApplied"

	guardDocsBase    = "https://github.com/KafScale/platform/blob/main/docs/"
	guardDocsIsolate = guardDocsBase + "kafka-authentication.md#isolation-checks"
	guardDocsOptIn   = guardDocsBase + "kafka-authentication.md#opting-a-namespace-in"
	guardDocsStageA  = guardDocsBase + "upgrade/v2.2.0-to-v2.3.0.md#stage-a-software-hop-guard-off"
	guardDocsStageB  = guardDocsBase + "upgrade/v2.2.0-to-v2.3.0.md#stage-b-enable-the-guard-optional-one-way"
)

var guardHeadlines = map[string]string{
	guardStateOff:       "Not quantum protected",
	guardStateProtected: "Protected",
	guardStateNoPolicy:  "On, no policy",
	guardStateDegraded:  "Degraded",
	guardStateAtRisk:    "At risk",
}

var guardStateRank = map[string]int{
	guardStateProtected: 1,
	guardStateNoPolicy:  2,
	guardStateOff:       3,
	guardStateDegraded:  4,
	guardStateAtRisk:    5,
}

var guardSeverityRank = map[string]int{guardSeverityOK: 0, guardStateDegraded: 1, guardStateAtRisk: 2}

var guardConditionOrder = []string{guardBrokerCondition, guardProxyCondition, guardPolicyCondition, guardCRDCondition}

var guardAtRiskReasons = map[string]bool{
	"BrokerNamespaceNotIsolated":    true,
	"ProxyNamespaceNotIsolated":     true,
	"ForwardingKeyRotationRequired": true,
	"ForwardingKeyMismatch":         true,
	"ForwardingKeyHistoryFull":      true,
	"ForwardingKeyHistoryDamaged":   true,
}

type guardReasonInfo struct {
	summary string
	docs    string
}

var guardReasons = map[string]guardReasonInfo{
	"BrokerNamespaceNotIsolated":     {"Someone other than an administrator can read or change objects in the cluster namespace, so the forwarding key may be exposed.", guardDocsIsolate},
	"ProxyNamespaceNotIsolated":      {"Someone other than an administrator can change objects in the proxy namespace.", guardDocsIsolate},
	"ForwardingKeyRotationRequired":  {"The forwarding key was readable by someone who no longer has access. Write a new key to the cluster namespace and the proxy namespace.", guardDocsIsolate},
	"ForwardingKeyMismatch":          {"The forwarding key differs between the cluster namespace and the proxy namespace, or the copy in the proxy namespace is missing.", guardDocsIsolate},
	"ForwardingKeyHistoryFull":       {"More exposed keys were recorded than the operator keeps. An administrator must rotate the key and reset the history.", guardDocsIsolate},
	"ForwardingKeyHistoryDamaged":    {"The history of exposed keys is missing or damaged. An administrator must rotate the key and reset the history.", guardDocsIsolate},
	"BrokerNetworkPolicyNotOwned":    {"A NetworkPolicy that the operator does not own selects the broker pods.", guardDocsIsolate},
	"ProxyNamespaceNotAllowed":       {"The proxy namespace has no kafscale.io/proxy-for annotation for this cluster, so the operator writes nothing there.", guardDocsOptIn},
	"ProxyNamespaceSharedAccepted":   {"The proxy shares a namespace and the cluster accepts the risks that come with it.", guardDocsIsolate},
	"ProxyObjectForeign":             {"An object in the proxy namespace has the name of a proxy object but this cluster does not own it.", guardDocsOptIn},
	"ExternalIPsPresent":             {"A proxy Service has external IPs.", guardDocsStageB},
	guardHeldBackReason:              {"The proxy policy is not applied until the proxy namespace check passes.", guardDocsStageB},
	"ProxyTLSPolicyDowngradeBlocked": {"A weaker proxy policy or image was refused, and the last applied one is kept.", guardDocsStageB},
	"KafscaleClusterCRDOutdated":     {"The KafscaleCluster CRD is older than the operator. Apply the CRDs of this release.", guardDocsStageA},
	"KafscaleClusterCRDCheckFailed":  {"The operator could not read the KafscaleCluster CRD and tries again.", guardDocsStageA},
	"ProxyNamespaceCheckFailed":      {"The operator could not finish a check or save a key fingerprint yet, and tries again. The result is unknown until then.", guardDocsIsolate},
}

var guardOKText = map[string]string{
	guardBrokerCondition: "The cluster namespace is isolated and no exposed forwarding key is in use.",
	guardProxyCondition:  "The proxy namespace is isolated.",
	guardPolicyCondition: "The proxy policy is applied.",
	guardCRDCondition:    "The KafscaleCluster CRD is current.",
}

type GuardClusterLister interface {
	ListClusters(ctx context.Context) ([]kafscalev1.KafscaleCluster, error)
}

type GuardOptions struct {
	Enabled  bool
	Clusters GuardClusterLister
}

type guardCheck struct {
	Type     string `json:"type"`
	Status   string `json:"status"`
	Reason   string `json:"reason"`
	Severity string `json:"severity"`
	Summary  string `json:"summary"`
	Message  string `json:"message,omitempty"`
	Since    string `json:"since,omitempty"`
	DocsURL  string `json:"docs_url,omitempty"`
}

type guardPolicy struct {
	Profile   string `json:"profile"`
	RequirePQ bool   `json:"require_pq"`
}

type guardCluster struct {
	Namespace string       `json:"namespace"`
	Name      string       `json:"name"`
	State     string       `json:"state"`
	Headline  string       `json:"headline"`
	Reason    string       `json:"reason,omitempty"`
	Summary   string       `json:"summary"`
	Since     string       `json:"since,omitempty"`
	DocsURL   string       `json:"docs_url,omitempty"`
	Policy    guardPolicy  `json:"policy"`
	Checks    []guardCheck `json:"checks"`
}

type guardResponse struct {
	Available    bool           `json:"available"`
	GuardEnabled bool           `json:"guard_enabled"`
	State        string         `json:"state,omitempty"`
	Headline     string         `json:"headline,omitempty"`
	Cluster      string         `json:"cluster,omitempty"`
	Reason       string         `json:"reason,omitempty"`
	Summary      string         `json:"summary,omitempty"`
	Since        string         `json:"since,omitempty"`
	DocsURL      string         `json:"docs_url,omitempty"`
	Clusters     []guardCluster `json:"clusters"`
}

func guardConditionSeverity(condition metav1.Condition) string {
	switch {
	case condition.Status == metav1.ConditionUnknown:
		return guardStateDegraded
	case condition.Type == guardPolicyCondition:
		if condition.Reason == guardHeldBackReason || condition.Status == metav1.ConditionTrue {
			return guardStateDegraded
		}
		return guardSeverityOK
	case condition.Status == metav1.ConditionTrue:
		return guardSeverityOK
	case guardAtRiskReasons[condition.Reason]:
		return guardStateAtRisk
	}
	return guardStateDegraded
}

func guardSince(t metav1.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

func guardCheckFor(condition metav1.Condition) guardCheck {
	check := guardCheck{Type: condition.Type, Status: string(condition.Status), Reason: condition.Reason, Severity: guardConditionSeverity(condition), Since: guardSince(condition.LastTransitionTime)}
	if check.Severity == guardSeverityOK {
		check.Summary = guardOKText[condition.Type]
		return check
	}
	info, known := guardReasons[condition.Reason]
	if !known {
		info = guardReasonInfo{"The operator reports " + condition.Reason + ".", guardDocsIsolate}
	}
	check.Summary, check.DocsURL, check.Message = info.summary, info.docs, condition.Message
	return check
}

func guardChecks(cluster *kafscalev1.KafscaleCluster) []guardCheck {
	checks := []guardCheck{}
	for _, name := range guardConditionOrder {
		for _, condition := range cluster.Status.Conditions {
			if condition.Type == name {
				checks = append(checks, guardCheckFor(condition))
			}
		}
	}
	return checks
}

func guardPendingChecks(cluster *kafscalev1.KafscaleCluster, checks []guardCheck) bool {
	have := map[string]bool{}
	for _, check := range checks {
		have[check.Type] = true
	}
	namespace := strings.TrimSpace(cluster.Spec.LfsProxy.Namespace)
	dedicated := namespace != "" && namespace != cluster.Namespace
	return !have[guardProxyCondition] || !have[guardPolicyCondition] || (dedicated && !have[guardBrokerCondition])
}

func guardNewest(checks []guardCheck) string {
	newest := ""
	for _, check := range checks {
		if check.Since > newest {
			newest = check.Since
		}
	}
	return newest
}

func guardClusterFor(enabled bool, cluster *kafscalev1.KafscaleCluster) guardCluster {
	pq := cluster.Spec.Proxy.TLS.PQ
	result := guardCluster{Namespace: cluster.Namespace, Name: cluster.Name, Policy: guardPolicy{Profile: pq.Profile, RequirePQ: pq.RequirePQ}, Checks: []guardCheck{}}
	if !enabled {
		result.State, result.Summary, result.DocsURL = guardStateOff, "The quantum guard is not enabled, so the proxy is not protected against a forwarding key leak or a classical key exchange.", guardDocsStageB
		result.Headline = guardHeadlines[result.State]
		return result
	}
	result.Checks = guardChecks(cluster)
	var worst *guardCheck
	for i := range result.Checks {
		if guardSeverityRank[result.Checks[i].Severity] > 0 && (worst == nil || guardSeverityRank[result.Checks[i].Severity] > guardSeverityRank[worst.Severity]) {
			worst = &result.Checks[i]
		}
	}
	inForce := (pq.Profile != "" || pq.RequirePQ) && cluster.Spec.LfsProxy.Enabled
	switch {
	case worst != nil:
		result.State, result.Reason, result.Summary, result.Since, result.DocsURL = worst.Severity, worst.Reason, worst.Summary, worst.Since, worst.DocsURL
	case !inForce:
		result.State, result.Summary, result.Since, result.DocsURL = guardStateNoPolicy, "The guard is on and no quantum safe proxy policy is set yet. This is a normal step before you set a profile or requirePQ.", guardNewest(result.Checks), guardDocsStageB
	case guardPendingChecks(cluster, result.Checks):
		result.State, result.Reason, result.Summary, result.DocsURL = guardStateDegraded, guardPendingReason, "A proxy policy is set, but the operator has not reported every guard check yet.", guardDocsStageB
	default:
		result.State, result.Summary, result.Since = guardStateProtected, "The guard is on, a quantum safe proxy policy is applied and every guard check is True.", guardNewest(result.Checks)
	}
	result.Headline = guardHeadlines[result.State]
	return result
}

func guardOverview(enabled bool, clusters []kafscalev1.KafscaleCluster) guardResponse {
	response := guardResponse{Available: true, GuardEnabled: enabled, Clusters: []guardCluster{}}
	for i := range clusters {
		response.Clusters = append(response.Clusters, guardClusterFor(enabled, &clusters[i]))
	}
	sort.SliceStable(response.Clusters, func(i, j int) bool {
		a, b := response.Clusters[i], response.Clusters[j]
		return a.Namespace+"/"+a.Name < b.Namespace+"/"+b.Name
	})
	if len(response.Clusters) == 0 {
		response.State, response.Reason = guardStateNoPolicy, guardNoClustersReason
		response.Summary, response.DocsURL = "No KafscaleCluster was found.", guardDocsStageB
		if !enabled {
			response.State, response.Summary = guardStateOff, "The quantum guard is not enabled."
		}
		response.Headline = guardHeadlines[response.State]
		return response
	}
	worst := response.Clusters[0]
	for _, cluster := range response.Clusters[1:] {
		if guardStateRank[cluster.State] > guardStateRank[worst.State] {
			worst = cluster
		}
	}
	response.State, response.Headline, response.Cluster = worst.State, worst.Headline, worst.Namespace+"/"+worst.Name
	response.Reason, response.Summary, response.Since, response.DocsURL = worst.Reason, worst.Summary, worst.Since, worst.DocsURL
	return response
}

func (h *consoleHandlers) handleGuard(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if h.guard.Clusters == nil {
		writeJSON(w, guardResponse{GuardEnabled: h.guard.Enabled, Clusters: []guardCluster{}})
		return
	}
	clusters, err := h.guard.Clusters.ListClusters(r.Context())
	if err != nil {
		h.logger.Printf("guard status: listing KafscaleClusters failed: %v", err)
		http.Error(w, "guard status unavailable", http.StatusBadGateway)
		return
	}
	writeJSON(w, guardOverview(h.guard.Enabled, clusters))
}
