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
	"fmt"
	"io"
	"net/http"
	"sort"
	"time"

	"github.com/KafScale/platform/v2/pkg/authn"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

type GuardClient struct {
	authn.WeakTLSClient
	Proxy string `json:"proxy"`
}
type GuardClients struct {
	Available          bool          `json:"available"`
	Clients            []GuardClient `json:"clients"`
	UnavailableProxies []string      `json:"unavailable_proxies"`
}
type GuardClientLister interface {
	ListClients(context.Context) (GuardClients, error)
}
type kubeGuardClientLister struct{ client kubernetes.Interface }

func NewKubeGuardClientLister(config *rest.Config) (GuardClientLister, error) {
	copied := rest.CopyConfig(config)
	copied.Timeout = 5 * time.Second
	client, err := kubernetes.NewForConfig(copied)
	if err != nil {
		return nil, err
	}
	return &kubeGuardClientLister{client: client}, nil
}

func (l *kubeGuardClientLister) ListClients(ctx context.Context) (GuardClients, error) {
	result := GuardClients{Available: true, Clients: []GuardClient{}, UnavailableProxies: []string{}}
	ctx, cancel := context.WithTimeout(ctx, guardListTimeout)
	defer cancel()
	pods, err := l.client.CoreV1().Pods("").List(ctx, metav1.ListOptions{LabelSelector: "app=kafscale-lfs-proxy", Limit: 100})
	if err == nil {
		standalone, listErr := l.client.CoreV1().Pods("").List(ctx, metav1.ListOptions{LabelSelector: "app.kubernetes.io/component=proxy", Limit: 100})
		if listErr != nil {
			return result, listErr
		}
		pods.Items = append(pods.Items, standalone.Items...)
		if standalone.Continue != "" {
			pods.Continue = standalone.Continue
		}
	}
	if err != nil {
		return result, err
	}
	if pods.Continue != "" {
		result.UnavailableProxies = append(result.UnavailableProxies, "additional proxies beyond the 100-pod limit")
	}
	for _, pod := range pods.Items {
		name := pod.Namespace + "/" + pod.Name
		if pod.Status.Phase != corev1.PodRunning {
			result.UnavailableProxies = append(result.UnavailableProxies, name)
			continue
		}
		port := int32(0)
		for _, container := range pod.Spec.Containers {
			for _, p := range container.Ports {
				if p.Name == "health" {
					port = p.ContainerPort
				}
			}
		}
		if port == 0 {
			result.UnavailableProxies = append(result.UnavailableProxies, name)
			continue
		}
		stream, err := l.client.CoreV1().RESTClient().Get().Namespace(pod.Namespace).Resource("pods").Name(fmt.Sprintf("%s:%d", pod.Name, port)).SubResource("proxy").Suffix("tls", "clients").Stream(ctx)
		if err != nil {
			result.UnavailableProxies = append(result.UnavailableProxies, name)
			continue
		}
		raw, readErr := io.ReadAll(io.LimitReader(stream, (4<<20)+1))
		_ = stream.Close()
		var clients []authn.WeakTLSClient
		if readErr != nil || len(raw) > 4<<20 || json.Unmarshal(raw, &clients) != nil || len(clients) > authn.MaxWeakTLSClients {
			result.UnavailableProxies = append(result.UnavailableProxies, name)
			continue
		}
		for _, client := range clients {
			result.Clients = append(result.Clients, GuardClient{WeakTLSClient: client, Proxy: name})
		}
	}
	sort.SliceStable(result.Clients, func(i, j int) bool { return result.Clients[i].LastSeen.After(result.Clients[j].LastSeen) })
	return result, nil
}

func (h *consoleHandlers) handleGuardClients(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if h.guard.Clients == nil {
		writeJSON(w, GuardClients{Clients: []GuardClient{}, UnavailableProxies: []string{}})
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
