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

package authn

import (
	"net"
	"sort"
	"strings"
	"time"
)

const MaxWeakTLSClients = 1024
const WeakTLSClientTTL = 2 * time.Hour

type WeakTLSClient struct {
	IP        string    `json:"ip"`
	Subject   string    `json:"subject,omitempty"`
	Listener  string    `json:"listener"`
	Reason    string    `json:"reason"`
	Groups    string    `json:"groups"`
	Rejected  bool      `json:"rejected"`
	Count     uint64    `json:"count"`
	FirstSeen time.Time `json:"first_seen"`
	LastSeen  time.Time `json:"last_seen"`
}

func clientIP(remote string) string {
	host, _, err := net.SplitHostPort(remote)
	if err != nil {
		host = remote
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return ""
	}
	return ip.String()
}

func (o *TLSObserver) pruneClients(now time.Time) {
	for e := o.clientOrder.Front(); e != nil && now.Sub(o.clients[e.Value.(string)].LastSeen) >= WeakTLSClientTTL; e = o.clientOrder.Front() {
		key := e.Value.(string)
		o.clientOrder.Remove(e)
		delete(o.clientIndex, key)
		delete(o.clients, key)
	}
}

func (o *TLSObserver) recordClient(remote, subject, listener, reason, groups string, rejected bool) {
	ip := clientIP(remote)
	if ip == "" {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	now := o.now()
	o.pruneClients(now)
	key := strings.Join([]string{ip, listener, reason}, "\x00")
	client, found := o.clients[key]
	if !found {
		if len(o.clients) >= MaxWeakTLSClients {
			oldest := o.clientOrder.Front()
			key := oldest.Value.(string)
			o.clientOrder.Remove(oldest)
			delete(o.clientIndex, key)
			delete(o.clients, key)
		}
		o.clientIndex[key] = o.clientOrder.PushBack(key)
		client = WeakTLSClient{IP: ip, Listener: listener, Reason: reason, FirstSeen: now}
	}
	if len(subject) > 512 {
		subject = strings.Clone(subject[:512])
	}
	if len(groups) > 2048 {
		groups = strings.Clone(groups[:2048])
	}
	o.clientOrder.MoveToBack(o.clientIndex[key])
	client.Subject, client.Groups, client.Rejected = subject, groups, rejected
	client.Count++
	client.LastSeen = now
	o.clients[key] = client
}

func (o *TLSObserver) RecentClients() []WeakTLSClient {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.pruneClients(o.now())
	result := make([]WeakTLSClient, 0, len(o.clients))
	for _, client := range o.clients {
		result = append(result, client)
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].LastSeen.Equal(result[j].LastSeen) {
			return result[i].IP+result[i].Listener+result[i].Reason < result[j].IP+result[j].Listener+result[j].Reason
		}
		return result[i].LastSeen.After(result[j].LastSeen)
	})
	return result
}

const GuardAudience = "kafscale-guard"
const GuardConsoleUserEnv = "KAFSCALE_GUARD_CONSOLE_USER"
const GuardTokenPath = "/var/run/secrets/kafscale-guard/token"

type TLSClientSnapshot struct {
	Rejecting bool            `json:"rejecting"`
	Profile   string          `json:"profile"`
	RequirePQ bool            `json:"require_pq"`
	Clients   []WeakTLSClient `json:"clients"`
}

func (o *TLSObserver) ClientSnapshot() TLSClientSnapshot {
	return TLSClientSnapshot{Rejecting: o.rejecting, Profile: o.policy.Profile, RequirePQ: o.policy.RequirePQ, Clients: o.RecentClients()}
}
