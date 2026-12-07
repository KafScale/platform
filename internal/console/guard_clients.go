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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/KafScale/platform/v2/pkg/authn"
	"github.com/KafScale/platform/v2/pkg/operator"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const guardReplicaTimeout = 2 * time.Second

var errGuardIsolation = errors.New("proxy namespace isolation is not verified")
var errGuardIsolationCheck = errors.New("proxy namespace isolation check is unavailable")

type GuardClient struct {
	authn.WeakTLSClient
	Proxy string `json:"proxy"`
}
type GuardProxy struct {
	Proxy                  string `json:"proxy"`
	Cluster                string `json:"cluster,omitempty"`
	Available              bool   `json:"available"`
	NamespaceUnverified    bool   `json:"namespace_unverified,omitempty"`
	IsolationCheckFailed   bool   `json:"isolation_check_failed,omitempty"`
	IsolationCheckTimedOut bool   `json:"isolation_check_timed_out,omitempty"`
	TemplateUnverified     bool   `json:"template_unverified,omitempty"`
	Rejecting              bool   `json:"rejecting"`
	Profile                string `json:"profile"`
	RequirePQ              bool   `json:"require_pq"`
}
type GuardClients struct {
	Available          bool          `json:"available"`
	Clients            []GuardClient `json:"clients"`
	Proxies            []GuardProxy  `json:"proxies"`
	UnavailableProxies []string      `json:"unavailable_proxies"`
}
type GuardClientLister interface {
	ListClients(context.Context) (GuardClients, error)
}
type GuardClientOptions struct {
	Clusters                                                      GuardClusterLister
	StandaloneNamespace, StandaloneDeployment, StandaloneInstance string
	TokenFile                                                     string
	StandaloneClusterNamespace, OperatorUser                      string
	StandaloneAllowSharedNamespace                                bool
	TrustedSubjects                                               []string
}
type kubeGuardClientLister struct {
	client     kubernetes.Interface
	isolation  client.Reader
	httpClient *http.Client
	options    GuardClientOptions
	readToken  func() ([]byte, error)
	mu         sync.Mutex
	at         time.Time
	cached     GuardClients
	cachedErr  error
	inflight   chan struct{}
}
type guardTarget struct {
	namespace, deployment, cluster string
	selector                       map[string]string
	clusterUID                     string
	unverified                     bool
}
type guardReplica struct {
	pod        corev1.Pod
	cluster    string
	port       int32
	unverified bool
}

func NewKubeGuardClientLister(config *rest.Config, options ...GuardClientOptions) (GuardClientLister, error) {
	copied := rest.CopyConfig(config)
	copied.Timeout = guardReplicaTimeout
	kube, err := kubernetes.NewForConfig(copied)
	if err != nil {
		return nil, err
	}
	reader, err := client.New(copied, client.Options{})
	if err != nil {
		return nil, err
	}
	opts := GuardClientOptions{TokenFile: authn.GuardTokenPath}
	if len(options) > 0 {
		opts = options[0]
		if opts.TokenFile == "" {
			opts.TokenFile = authn.GuardTokenPath
		}
	}
	l := &kubeGuardClientLister{client: kube, isolation: reader, options: opts, httpClient: &http.Client{Timeout: guardReplicaTimeout, Transport: &http.Transport{Proxy: nil, MaxConnsPerHost: 4}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	l.readToken = func() ([]byte, error) { return os.ReadFile(opts.TokenFile) }
	return l, nil
}

func (l *kubeGuardClientLister) targets(ctx context.Context) ([]guardTarget, error) {
	var targets []guardTarget
	if l.options.Clusters != nil {
		clusters, err := l.options.Clusters.ListClusters(ctx)
		if err != nil {
			return nil, err
		}
		for _, c := range clusters {
			if !c.Spec.LfsProxy.Enabled {
				continue
			}
			ns := strings.TrimSpace(c.Spec.LfsProxy.Namespace)
			if ns == "" {
				ns = c.Namespace
			}
			verified := ns != c.Namespace && !c.Spec.LfsProxy.AllowSharedNamespace
			targets = append(targets, guardTarget{namespace: ns, deployment: c.Name + "-lfs-proxy", cluster: c.Namespace + "/" + c.Name, clusterUID: string(c.UID), unverified: !verified, selector: map[string]string{"app": "kafscale-lfs-proxy", "cluster": c.Name}})
		}
	}
	if o := l.options; o.StandaloneNamespace != "" && o.StandaloneDeployment != "" && o.StandaloneInstance != "" {
		targets = append(targets, guardTarget{namespace: o.StandaloneNamespace, deployment: o.StandaloneDeployment, unverified: o.StandaloneClusterNamespace == "" || o.StandaloneNamespace == o.StandaloneClusterNamespace || o.StandaloneAllowSharedNamespace, selector: map[string]string{"app.kubernetes.io/component": "proxy", "app.kubernetes.io/instance": o.StandaloneInstance}})
	}
	return targets, nil
}

func (l *kubeGuardClientLister) replicas(ctx context.Context, target guardTarget, isolation *guardIsolationReader) ([]guardReplica, error) {
	if target.unverified {
		return nil, errGuardIsolation
	}
	if l.isolation == nil {
		return nil, errGuardIsolationCheck
	}
	if err := isolation.check(ctx, operator.IsolationScope{Namespace: target.namespace, OperatorUser: l.options.OperatorUser, TrustedSubjects: l.options.TrustedSubjects}); err != nil {
		return nil, err
	}
	dep, err := l.client.AppsV1().Deployments(target.namespace).Get(ctx, target.deployment, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if dep.UID == "" {
		return nil, fmt.Errorf("proxy Deployment has no UID")
	}
	if target.cluster != "" {
		parts := strings.SplitN(target.cluster, "/", 2)
		if target.namespace == parts[0] {
			owner := metav1.GetControllerOf(dep)
			if owner == nil || owner.Kind != "KafscaleCluster" || string(owner.UID) != target.clusterUID {
				return nil, fmt.Errorf("proxy Deployment is not owned by the cluster")
			}
		} else if dep.Labels["kafscale.io/cluster"] != parts[1] || dep.Labels["kafscale.io/cluster-namespace"] != parts[0] {
			return nil, fmt.Errorf("proxy Deployment has another cluster identity")
		}
	}
	for k, v := range target.selector {
		if dep.Spec.Template.Labels[k] != v {
			return nil, fmt.Errorf("proxy Deployment has another release or cluster selector")
		}
	}
	selector := labels.SelectorFromSet(target.selector).String()
	sets, err := l.client.AppsV1().ReplicaSets(target.namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, err
	}
	owned := map[string]*appsv1.ReplicaSet{}
	for i := range sets.Items {
		rs := &sets.Items[i]
		owner := metav1.GetControllerOf(rs)
		if owner != nil && owner.APIVersion == "apps/v1" && owner.Kind == "Deployment" && owner.Name == dep.Name && owner.UID == dep.UID {
			owned[string(rs.UID)] = rs
		}
	}
	var replicas []guardReplica
	continuation := ""
	for {
		pods, err := l.client.CoreV1().Pods(target.namespace).List(ctx, metav1.ListOptions{LabelSelector: selector, Limit: 100, Continue: continuation})
		if err != nil {
			return nil, err
		}
		for _, pod := range pods.Items {
			owner := metav1.GetControllerOf(&pod)
			if owner == nil || owner.APIVersion != "apps/v1" || owner.Kind != "ReplicaSet" {
				continue
			}
			rs := owned[string(owner.UID)]
			if rs == nil || rs.Name != owner.Name {
				continue
			}
			if !guardPodMatchesTemplate(&pod, rs) {
				replicas = append(replicas, guardReplica{pod: pod, cluster: target.cluster, unverified: true})
				continue
			}
			port := int32(0)
			for _, c := range pod.Spec.Containers {
				for _, p := range c.Ports {
					if p.Name == "health" {
						port = p.ContainerPort
					}
				}
			}
			replicas = append(replicas, guardReplica{pod: pod, cluster: target.cluster, port: port})
		}
		continuation = pods.Continue
		if continuation == "" {
			break
		}
	}
	if len(replicas) == 0 {
		return nil, fmt.Errorf("no verified proxy replicas")
	}
	return replicas, nil
}

func guardPodMatchesTemplate(pod *corev1.Pod, rs *appsv1.ReplicaSet) bool {
	if len(pod.Spec.EphemeralContainers) > 0 || !reflect.DeepEqual(pod.Spec.InitContainers, rs.Spec.Template.Spec.InitContainers) || pod.Spec.HostNetwork != rs.Spec.Template.Spec.HostNetwork || pod.Spec.HostPID != rs.Spec.Template.Spec.HostPID || pod.Spec.HostIPC != rs.Spec.Template.Spec.HostIPC || !reflect.DeepEqual(pod.Spec.SecurityContext, rs.Spec.Template.Spec.SecurityContext) || !reflect.DeepEqual(pod.Spec.HostAliases, rs.Spec.Template.Spec.HostAliases) || !reflect.DeepEqual(pod.Spec.RuntimeClassName, rs.Spec.Template.Spec.RuntimeClassName) {
		return false
	}
	expected := rs.Spec.Template.Spec.DeepCopy()
	actual := pod.Spec.DeepCopy()
	if expected.ServiceAccountName == "" {
		expected.ServiceAccountName = "default"
	}
	if actual.ServiceAccountName != expected.ServiceAccountName {
		return false
	}
	for _, v := range expected.Volumes {
		found := false
		for _, p := range actual.Volumes {
			if v.Name == p.Name && reflect.DeepEqual(v, p) {
				found = true
			}
		}
		if !found {
			return false
		}
	}
	for i := range actual.Containers {
		mounts := actual.Containers[i].VolumeMounts[:0]
		for _, m := range actual.Containers[i].VolumeMounts {
			if strings.HasPrefix(m.Name, "kube-api-access-") && m.MountPath == "/var/run/secrets/kubernetes.io/serviceaccount" && m.ReadOnly {
				continue
			}
			mounts = append(mounts, m)
		}
		actual.Containers[i].VolumeMounts = mounts
	}
	return reflect.DeepEqual(actual.Containers, expected.Containers)
}

func (l *kubeGuardClientLister) readReplica(ctx context.Context, replica guardReplica, token string) (authn.TLSClientSnapshot, error) {
	var snapshot authn.TLSClientSnapshot
	if replica.unverified {
		return snapshot, fmt.Errorf("owned proxy Pod does not match its ReplicaSet template")
	}
	if replica.pod.Status.Phase != corev1.PodRunning || net.ParseIP(replica.pod.Status.PodIP) == nil || replica.port <= 0 {
		return snapshot, fmt.Errorf("proxy is not running with a health address")
	}
	ctx, cancel := context.WithTimeout(ctx, guardReplicaTimeout)
	defer cancel()
	addr := net.JoinHostPort(replica.pod.Status.PodIP, strconv.Itoa(int(replica.port)))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/tls/clients", nil)
	if err != nil {
		return snapshot, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := l.httpClient.Do(req)
	if err != nil {
		return snapshot, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return snapshot, fmt.Errorf("proxy returned status %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, (4<<20)+1))
	if err != nil {
		return snapshot, err
	}
	if len(raw) > 4<<20 {
		return snapshot, fmt.Errorf("proxy response is too large")
	}
	var payload struct {
		Rejecting *bool                 `json:"rejecting"`
		Profile   string                `json:"profile"`
		RequirePQ bool                  `json:"require_pq"`
		Clients   []authn.WeakTLSClient `json:"clients"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return snapshot, err
	}
	if payload.Rejecting == nil || payload.Clients == nil || len(payload.Clients) > authn.MaxWeakTLSClients {
		return snapshot, fmt.Errorf("proxy response has no runtime mode or invalid clients")
	}
	return authn.TLSClientSnapshot{Rejecting: *payload.Rejecting, Profile: payload.Profile, RequirePQ: payload.RequirePQ, Clients: payload.Clients}, nil
}

func (l *kubeGuardClientLister) ListClients(ctx context.Context) (GuardClients, error) {
	l.mu.Lock()
	if !l.at.IsZero() && time.Since(l.at) < guardCacheTTL {
		result, err := l.cached, l.cachedErr
		l.mu.Unlock()
		return result, err
	}
	if l.inflight == nil {
		l.inflight = make(chan struct{})
		go func() {
			result, err := l.collectClients(context.WithoutCancel(ctx))
			l.mu.Lock()
			l.cached, l.cachedErr, l.at = result, err, time.Now()
			close(l.inflight)
			l.inflight = nil
			l.mu.Unlock()
		}()
	}
	done := l.inflight
	l.mu.Unlock()
	select {
	case <-done:
		l.mu.Lock()
		defer l.mu.Unlock()
		return l.cached, l.cachedErr
	case <-ctx.Done():
		return GuardClients{}, ctx.Err()
	}
}

func (l *kubeGuardClientLister) collectClients(ctx context.Context) (GuardClients, error) {
	result := GuardClients{Available: true, Clients: []GuardClient{}, Proxies: []GuardProxy{}, UnavailableProxies: []string{}}
	ctx, cancel := context.WithTimeout(ctx, guardListTimeout)
	defer cancel()
	targets, err := l.targets(ctx)
	if err != nil {
		return result, err
	}
	rawToken, err := l.readToken()
	if err != nil {
		return result, fmt.Errorf("guard audience token unavailable")
	}
	token := strings.TrimSpace(string(rawToken))
	if token == "" {
		return result, fmt.Errorf("guard audience token is empty")
	}
	slots := make(chan struct{}, 4)
	var wg sync.WaitGroup
	var mu sync.Mutex
	seen := map[string]bool{}
	isolation := newGuardIsolationReader(l.isolation)
	for _, target := range targets {
		replicas, err := l.replicas(ctx, target, isolation)
		if err != nil {
			mu.Lock()
			result.UnavailableProxies = append(result.UnavailableProxies, target.namespace+"/"+target.deployment)
			failedCheck := errors.Is(err, errGuardIsolationCheck)
			result.Proxies = append(result.Proxies, GuardProxy{Proxy: target.namespace + "/" + target.deployment, Cluster: target.cluster, NamespaceUnverified: errors.Is(err, errGuardIsolation), IsolationCheckFailed: failedCheck, IsolationCheckTimedOut: failedCheck && (errors.Is(err, context.DeadlineExceeded) || os.IsTimeout(err) || apierrors.IsTimeout(err))})
			mu.Unlock()
			continue
		}
		for _, replica := range replicas {
			name := replica.pod.Namespace + "/" + replica.pod.Name
			if seen[name] {
				continue
			}
			seen[name] = true
			wg.Add(1)
			go func(replica guardReplica, name string) {
				defer wg.Done()
				select {
				case slots <- struct{}{}:
					defer func() { <-slots }()
				case <-ctx.Done():
					mu.Lock()
					result.UnavailableProxies = append(result.UnavailableProxies, name)
					result.Proxies = append(result.Proxies, GuardProxy{Proxy: name, Cluster: replica.cluster, TemplateUnverified: replica.unverified})
					mu.Unlock()
					return
				}
				snapshot, err := l.readReplica(ctx, replica, token)
				mu.Lock()
				defer mu.Unlock()
				proxy := GuardProxy{Proxy: name, Cluster: replica.cluster, Available: err == nil, TemplateUnverified: replica.unverified, Rejecting: snapshot.Rejecting, Profile: snapshot.Profile, RequirePQ: snapshot.RequirePQ}
				result.Proxies = append(result.Proxies, proxy)
				if err != nil {
					result.UnavailableProxies = append(result.UnavailableProxies, name)
					return
				}
				for _, client := range snapshot.Clients {
					result.Clients = append(result.Clients, GuardClient{WeakTLSClient: client, Proxy: name})
				}
			}(replica, name)
		}
	}
	wg.Wait()
	sort.Slice(result.Clients, func(i, j int) bool {
		a, b := result.Clients[i], result.Clients[j]
		if a.LastSeen.Equal(b.LastSeen) {
			return a.Proxy+a.IP+a.Listener+a.Reason < b.Proxy+b.IP+b.Listener+b.Reason
		}
		return a.LastSeen.After(b.LastSeen)
	})
	sort.Slice(result.Proxies, func(i, j int) bool { return result.Proxies[i].Proxy < result.Proxies[j].Proxy })
	sort.Strings(result.UnavailableProxies)
	return result, nil
}

func (h *consoleHandlers) handleGuardClients(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if h.guard.Clients == nil {
		writeJSON(w, GuardClients{Clients: []GuardClient{}, Proxies: []GuardProxy{}, UnavailableProxies: []string{}})
		return
	}
	result, err := h.guard.Clients.ListClients(r.Context())
	if err != nil {
		h.logger.Printf("guard clients: %v", err)
		http.Error(w, "guard clients unavailable", http.StatusBadGateway)
		return
	}
	writeJSON(w, result)
}
