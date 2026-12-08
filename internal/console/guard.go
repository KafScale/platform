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
	guardStateRetained    = "retained_policy"
	guardStateProtected   = "protected"
	guardStateNoPolicy    = "on_no_policy"
	guardStateDegraded    = "degraded"
	guardStateAtRisk      = "at_risk"
	guardStateNoCluster   = "no_cluster"
	guardSeverityOK       = "ok"
	guardMessageLimit     = 512
	guardPendingReason    = "GuardChecksPending"
	guardNoClustersReason = "NoKafscaleCluster"

	guardBrokerCondition = "BrokerNamespaceIsolated"
	guardProxyCondition  = "ProxyNamespaceIsolated"
	guardPolicyCondition = "ProxyTLSPolicyDowngradeBlocked"
	guardCRDCondition    = "KafscaleClusterCRDCurrent"
	guardAccessCondition = "GuardClientAccessReady"
	guardHeldBackReason  = "ProxyTLSPolicyHeldBack"
	guardAppliedReason   = "ProxyTLSPolicyApplied"
	guardAllowLeftOn     = "ProxyTLSAllowDowngradeLeftOn"

	guardDocsBase    = "https://github.com/KafScale/platform/blob/v2.3.0/docs/"
	guardDocsIsolate = guardDocsBase + "kafka-authentication.md#isolation-checks"
	guardDocsOptIn   = guardDocsBase + "kafka-authentication.md#opting-a-namespace-in"
	guardDocsStageA  = guardDocsBase + "upgrade/v2.2.0-to-v2.3.0.md#stage-a-software-hop-guard-off"
	guardDocsStageB  = guardDocsBase + "upgrade/v2.2.0-to-v2.3.0.md#stage-b-enable-the-guard-optional-one-way"
	guardDocsAccess  = guardDocsBase + "kafka-authentication.md#guard-client-access-and-custom-rbac"
)

var guardHeadlines = map[string]string{
	guardStateOff:       "Guard setting off",
	guardStateRetained:  "TLS policy retained",
	guardStateProtected: "Protected",
	guardStateNoPolicy:  "On, no policy",
	guardStateDegraded:  "Degraded",
	guardStateAtRisk:    "At risk",
	guardStateNoCluster: "No cluster found",
}

var guardStateRank = map[string]int{
	guardStateProtected: 1,
	guardStateNoPolicy:  2,
	guardStateOff:       3,
	guardStateRetained:  2,
	guardStateDegraded:  4,
	guardStateAtRisk:    5,
}

var guardSeverityRank = map[string]int{guardSeverityOK: 0, guardStateDegraded: 1, guardStateAtRisk: 2}

var guardConditionOrder = []string{guardBrokerCondition, guardProxyCondition, guardPolicyCondition, guardCRDCondition, guardAccessCondition}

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
	"BrokerNetworkPolicyNotOwned":    {"A NetworkPolicy that the operator does not own selects the broker pods. It may open direct access to the broker pods.", guardDocsIsolate},
	"ProxyNamespaceNotAllowed":       {"The proxy namespace has no kafscale.io/proxy-for annotation for this cluster, so the operator writes nothing there.", guardDocsOptIn},
	"ProxyNamespaceSharedAccepted":   {"The proxy shares a namespace and the cluster accepts the risks that come with it.", guardDocsIsolate},
	"ProxyObjectForeign":             {"An object in the proxy namespace has the name of a proxy object but this cluster does not own it.", guardDocsOptIn},
	"ExternalIPsPresent":             {"A proxy Service has external IPs.", guardDocsStageB},
	guardHeldBackReason:              {"The proxy policy is not applied until the proxy namespace check passes.", guardDocsStageB},
	"ProxyTLSPolicyDowngradeBlocked": {"A weaker proxy policy or image was refused, and the last applied one is kept.", guardDocsStageB},
	guardAllowLeftOn:                 {"The proxy policy is applied, but allowDowngrade is still true. Set it back to false.", guardDocsStageB},
	"KafscaleClusterCRDOutdated":     {"The KafscaleCluster CRD is older than the operator. Apply the CRDs of this release.", guardDocsStageA},
	"KafscaleClusterCRDCheckFailed":  {"The operator could not read the KafscaleCluster CRD and tries again.", guardDocsStageA},
	"ProxyNamespaceCheckFailed":      {"The operator could not finish a check or save a key fingerprint yet, and tries again. The result is unknown until then.", guardDocsIsolate},
}

var guardOKText = map[string]string{
	guardBrokerCondition: "The cluster namespace is isolated and no exposed forwarding key is in use.",
	guardProxyCondition:  "The proxy namespace is isolated.",
	guardPolicyCondition: "The proxy policy is applied.",
	guardCRDCondition:    "The KafscaleCluster CRD is current.",
	guardAccessCondition: "Guard client access is configured.",
}

type GuardClusterLister interface {
	ListClusters(ctx context.Context) ([]kafscalev1.KafscaleCluster, error)
}

type GuardOptions struct {
	Enabled  bool
	Clients  GuardClientLister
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
	Pending  bool   `json:"pending,omitempty"`
}

type guardPolicy struct {
	Profile   string `json:"profile"`
	RequirePQ bool   `json:"require_pq"`
	Rejecting *bool  `json:"rejecting,omitempty"`
}

type guardCluster struct {
	ProxyNamespace       string       `json:"proxy_namespace,omitempty"`
	AllowSharedNamespace bool         `json:"allow_shared_namespace"`
	Namespace            string       `json:"namespace"`
	Name                 string       `json:"name"`
	State                string       `json:"state"`
	Headline             string       `json:"headline"`
	Reason               string       `json:"reason,omitempty"`
	Summary              string       `json:"summary"`
	Since                string       `json:"since,omitempty"`
	DocsURL              string       `json:"docs_url,omitempty"`
	Policy               guardPolicy  `json:"policy"`
	Checks               []guardCheck `json:"checks"`
}

type guardResponse struct {
	Proxies      []GuardProxy   `json:"proxies"`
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
		if condition.Reason == guardHeldBackReason || condition.Reason == guardAllowLeftOn || condition.Status == metav1.ConditionTrue {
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

func guardMessage(message string) string {
	runes := []rune(message)
	if len(runes) <= guardMessageLimit {
		return message
	}
	return string(runes[:guardMessageLimit-3]) + "..."
}

func guardCheckFor(condition metav1.Condition, generation int64) guardCheck {
	check := guardCheck{Type: condition.Type, Status: string(condition.Status), Reason: condition.Reason, Severity: guardConditionSeverity(condition), Since: guardSince(condition.LastTransitionTime)}
	if check.Severity == guardSeverityOK && condition.ObservedGeneration < generation {
		check.Severity, check.Pending, check.DocsURL = guardStateDegraded, true, guardDocsStageB
		check.Summary = "The operator has not checked the latest change of this cluster yet."
		return check
	}
	if check.Severity == guardSeverityOK {
		check.Summary = guardOKText[condition.Type]
		return check
	}
	info, known := guardReasons[condition.Reason]
	if !known {
		info = guardReasonInfo{"The operator reports " + condition.Reason + ".", guardDocsIsolate}
	}
	check.Summary, check.DocsURL, check.Message = info.summary, info.docs, guardMessage(condition.Message)
	if condition.Type == guardAccessCondition {
		check.Summary, check.DocsURL = "Guard client access provisioning failed. Check the operator's permissions and proxy service account bindings.", guardDocsAccess
		if condition.Reason == "CleanupFailed" {
			check.Summary = "Guard client access cleanup failed. Check the operator's permissions and remove stale proxy accounts and bindings."
		}
	}
	return check
}

func guardChecks(cluster *kafscalev1.KafscaleCluster) []guardCheck {
	checks := []guardCheck{}
	for _, name := range guardConditionOrder {
		for _, condition := range cluster.Status.Conditions {
			if condition.Type == name && ((name != guardPolicyCondition && name != guardAccessCondition) || cluster.Spec.LfsProxy.Enabled) {
				check := guardCheckFor(condition, cluster.Generation)
				noPolicy := cluster.Spec.Proxy.TLS.PQ.Profile == "" && !cluster.Spec.Proxy.TLS.PQ.RequirePQ
				if strings.HasPrefix(condition.Message, "proxy TLS policy is profile ") {
					noPolicy = condition.Message == `proxy TLS policy is profile "" require_pq=false`
				}
				if name == guardPolicyCondition && check.Severity == guardSeverityOK && noPolicy {
					check.Summary = "No proxy TLS policy is set."
				}
				checks = append(checks, check)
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
	profile := strings.TrimSpace(pq.Profile)
	result := guardCluster{Namespace: cluster.Namespace, Name: cluster.Name, Policy: guardPolicy{Profile: profile, RequirePQ: pq.RequirePQ}, Checks: []guardCheck{}}
	result.AllowSharedNamespace = cluster.Spec.LfsProxy.AllowSharedNamespace
	if cluster.Spec.LfsProxy.Enabled {
		result.ProxyNamespace = strings.TrimSpace(cluster.Spec.LfsProxy.Namespace)
		if result.ProxyNamespace == "" {
			result.ProxyNamespace = cluster.Namespace
		}
	}
	if !enabled {
		for _, check := range guardChecks(cluster) {
			if check.Type == guardAccessCondition {
				result.Checks = append(result.Checks, check)
			}
		}
		result.State, result.Summary, result.DocsURL = guardStateOff, "The guard setting is off. Retained admission policies and TLS floors may still apply; forwarding-key protection is not verified in this state.", guardDocsStageB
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
	isolated := guardHasCondition(cluster, guardProxyCondition)
	switch {
	case worst != nil && worst.Pending:
		result.State, result.Reason, result.Summary, result.DocsURL = guardStateDegraded, guardPendingReason, worst.Summary, worst.DocsURL
	case worst != nil:
		result.State, result.Reason, result.Summary, result.Since, result.DocsURL = worst.Severity, worst.Reason, worst.Summary, worst.Since, worst.DocsURL
	case !isolated && !cluster.Spec.LfsProxy.Enabled:
		result.State, result.Summary, result.Since, result.DocsURL = guardStateNoPolicy, "The proxy is not enabled, so no policy is in force.", guardNewest(result.Checks), guardDocsStageB
	case !isolated && profile == "" && !pq.RequirePQ:
		result.State, result.Summary, result.Since, result.DocsURL = guardStateNoPolicy, "The guard is on and no quantum safe proxy policy is set yet. This is a normal step before you set a profile or requirePQ.", guardNewest(result.Checks), guardDocsStageB
	case guardPendingChecks(cluster, result.Checks):
		result.State, result.Reason, result.Summary, result.DocsURL = guardStateDegraded, guardPendingReason, "A proxy policy is set, but the operator has not reported every guard check yet.", guardDocsStageB
	case profile != "pq-strict":
		result.State, result.Summary, result.Since, result.DocsURL = guardStateNoPolicy, "The guard is on. The proxy accepts weak TLS clients and logs warnings; only pq-strict rejects them.", guardNewest(result.Checks), guardDocsStageB
	default:
		result.State, result.Summary, result.Since = guardStateProtected, "The operator reports that guard checks passed and pq-strict is configured. Replica runtime mode must also be verified.", guardNewest(result.Checks)
	}
	result.Headline = guardHeadlines[result.State]
	if worst != nil && worst.Type == guardAccessCondition {
		result.Headline = "Client access needs attention"
	}
	if result.State == guardStateNoPolicy && cluster.Spec.LfsProxy.Enabled && (profile != "" || pq.RequirePQ) {
		result.Headline = "On, logging"
	}
	return result
}

func guardHasCondition(cluster *kafscalev1.KafscaleCluster, kind string) bool {
	for _, condition := range cluster.Status.Conditions {
		if condition.Type == kind {
			return true
		}
	}
	return false
}

func guardOverview(enabled bool, clusters []kafscalev1.KafscaleCluster, snapshots ...GuardClients) guardResponse {
	response := guardResponse{Available: true, GuardEnabled: enabled, Clusters: []guardCluster{}, Proxies: []GuardProxy{}}
	if len(snapshots) > 0 {
		response.Proxies = snapshots[0].Proxies
	}
	for i := range clusters {
		cluster := guardClusterFor(enabled, &clusters[i])
		if len(snapshots) > 0 {
			applyGuardRuntime(&cluster, snapshots[0])
		}
		response.Clusters = append(response.Clusters, cluster)
	}
	sort.SliceStable(response.Clusters, func(i, j int) bool {
		a, b := response.Clusters[i], response.Clusters[j]
		return a.Namespace+"/"+a.Name < b.Namespace+"/"+b.Name
	})
	if len(response.Clusters) == 0 {
		response.State, response.Reason, response.Summary = guardStateNoCluster, guardNoClustersReason, "No KafscaleCluster was found."
		if !enabled {
			response.State, response.Summary, response.DocsURL = guardStateOff, "The quantum guard is not enabled.", guardDocsStageB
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
	snapshot := GuardClients{}
	if h.guard.Clients != nil {
		if loaded, err := h.guard.Clients.ListClients(r.Context()); err == nil {
			snapshot = loaded
		} else {
			h.logger.Printf("guard runtime: %v", err)
		}
	}
	writeJSON(w, guardOverview(h.guard.Enabled, clusters, snapshot))
}

func applyGuardRuntime(cluster *guardCluster, snapshot GuardClients) {
	found, available, rejecting, logging := false, snapshot.Available, false, false
	checkFailed, checkTimedOut := false, false
	for _, proxy := range snapshot.Proxies {
		if proxy.Cluster != cluster.Namespace+"/"+cluster.Name {
			continue
		}
		found = true
		checkFailed = checkFailed || proxy.IsolationCheckFailed
		checkTimedOut = checkTimedOut || proxy.IsolationCheckTimedOut
		if !proxy.Available {
			available = false
			continue
		}
		if proxy.Rejecting {
			rejecting = true
		} else {
			logging = true
		}
	}
	if found && available && rejecting != logging {
		value := rejecting
		cluster.Policy.Rejecting = &value
	}
	if cluster.State == guardStateOff {
		if found && rejecting {
			cluster.State, cluster.Headline, cluster.Reason = guardStateRetained, guardHeadlines[guardStateRetained], "ProxyTLSRetained"
			cluster.Summary = "The guard setting is off, but verified proxy replicas still reject clients without ML-KEM-1024. Retained admission policies and TLS floors remain in force. Forwarding-key protection is not verified in this state."
			if !available || logging {
				cluster.State, cluster.Headline, cluster.Reason = guardStateDegraded, "Retained TLS policy needs attention", "ProxyTLSRetainedUnverified"
				cluster.Summary = "Some verified replicas still reject weak key exchanges, but other replicas are unavailable or only logging. Check the replica list and rollout. Forwarding-key protection is not verified in this state."
			}
		}
		return
	}
	if cluster.State == guardStateAtRisk || cluster.State == guardStateDegraded {
		return
	}
	if cluster.Policy.Profile == "" && !cluster.Policy.RequirePQ && !found {
		return
	}
	switch {
	case checkTimedOut:
		cluster.State, cluster.Headline, cluster.Reason, cluster.Summary = guardStateDegraded, "Isolation check timed out", "ProxyIsolationCheckTimeout", "The console could not finish the namespace isolation check in time. No client list was requested from the affected proxies."
	case checkFailed:
		cluster.State, cluster.Headline, cluster.Reason, cluster.Summary = guardStateDegraded, "Isolation check unavailable", "ProxyIsolationCheckUnavailable", "The console could not read the namespace permissions. Check console RBAC and Kubernetes API availability. No client list was requested from the affected proxies."
	case !found || !available:
		cluster.State, cluster.Headline, cluster.Reason, cluster.Summary = guardStateDegraded, "Runtime unavailable", "ProxyRuntimeUnavailable", "The operator checks passed, but the console could not verify every proxy replica's runtime mode."
	case rejecting && logging:
		cluster.State, cluster.Headline, cluster.Reason, cluster.Summary = guardStateDegraded, "Mixed proxy modes", "ProxyRuntimeMixed", "Some proxy replicas reject weak key exchanges and others only log. Check the replica list and rollout."
	case rejecting:
		cluster.State, cluster.Headline, cluster.Summary = guardStateProtected, "Protected", "Every reported proxy replica is rejecting clients without ML-KEM-1024. Classical certificates and non AES-256 suites still WARN."
	default:
		cluster.State, cluster.Headline, cluster.Summary = guardStateNoPolicy, "On, logging", "Every reported proxy replica is accepting weak clients and logging WARNs."
	}
}
