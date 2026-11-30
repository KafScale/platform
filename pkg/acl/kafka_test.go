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

package acl

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

func binding(resource kmsg.ACLResourceType, name string, pattern kmsg.ACLResourcePatternType, principal string, op kmsg.ACLOperation, perm kmsg.ACLPermissionType) KafkaBinding {
	return KafkaBinding{ResourceType: resource, ResourceName: name, PatternType: pattern, Principal: principal, Host: "*", Operation: op, Permission: perm}
}

func TestKafkaBindingsDisabled(t *testing.T) {
	var nilAuthorizer *Authorizer
	if got := nilAuthorizer.KafkaBindings(); got != nil {
		t.Fatalf("nil authorizer: %v", got)
	}
	disabled := NewAuthorizer(Config{Enabled: false, Principals: []PrincipalRules{{Name: "alice", Allow: []Rule{{Action: ActionAny}}}}})
	if got := disabled.KafkaBindings(); got != nil {
		t.Fatalf("disabled authorizer: %v", got)
	}
}

func TestKafkaBindingsMapping(t *testing.T) {
	a := NewAuthorizer(Config{
		Enabled:       true,
		DefaultPolicy: "deny",
		Principals: []PrincipalRules{
			{
				Name: "alice",
				Allow: []Rule{
					{Action: ActionProduce, Resource: ResourceTopic, Name: "orders"},
					{Action: "FETCH", Resource: "Topic", Name: " logs-* "},
					{Action: ActionGroupWrite, Resource: ResourceGroup, Name: ""},
					{Action: ActionGroupRead, Resource: ResourceGroup, Name: "app"},
					{Action: ActionGroupAdmin, Resource: ResourceGroup, Name: "app"},
					{Action: ActionAdmin, Resource: ResourceCluster, Name: "cluster"},
					{Action: ActionProduce, Resource: ResourceTopic, Name: "orders"},
				},
				Deny: []Rule{{Action: ActionProduce, Resource: ResourceTopic, Name: "secret"}},
			},
			{
				Name:  "ops",
				Allow: []Rule{{Action: ActionAny, Resource: ResourceAny, Name: "*"}},
			},
			{
				Name: "nobody",
				Allow: []Rule{
					{Action: ActionAdmin, Resource: ResourceCluster, Name: "other"},
					{Action: "consume", Resource: ResourceTopic, Name: "orders"},
					{Action: ActionProduce, Resource: ResourceGroup, Name: "orders"},
				},
			},
		},
	})
	topic, group, cluster := kmsg.ACLResourceTypeTopic, kmsg.ACLResourceTypeGroup, kmsg.ACLResourceTypeCluster
	literal, prefixed := kmsg.ACLResourcePatternTypeLiteral, kmsg.ACLResourcePatternTypePrefixed
	allow, deny := kmsg.ACLPermissionTypeAllow, kmsg.ACLPermissionTypeDeny
	want := []KafkaBinding{
		binding(topic, "*", literal, "User:ops", kmsg.ACLOperationRead, allow),
		binding(topic, "*", literal, "User:ops", kmsg.ACLOperationWrite, allow),
		binding(topic, "*", literal, "User:ops", kmsg.ACLOperationDescribeConfigs, allow),
		binding(topic, "logs-", prefixed, "User:alice", kmsg.ACLOperationRead, allow),
		binding(topic, "logs-", prefixed, "User:alice", kmsg.ACLOperationDescribeConfigs, allow),
		binding(topic, "orders", literal, "User:alice", kmsg.ACLOperationWrite, allow),
		binding(topic, "secret", literal, "User:alice", kmsg.ACLOperationWrite, deny),
		binding(group, "*", literal, "User:alice", kmsg.ACLOperationRead, allow),
		binding(group, "*", literal, "User:ops", kmsg.ACLOperationRead, allow),
		binding(group, "*", literal, "User:ops", kmsg.ACLOperationDelete, allow),
		binding(group, "*", literal, "User:ops", kmsg.ACLOperationDescribe, allow),
		binding(group, "app", literal, "User:alice", kmsg.ACLOperationDelete, allow),
		binding(group, "app", literal, "User:alice", kmsg.ACLOperationDescribe, allow),
		binding(cluster, "kafka-cluster", literal, "User:alice", kmsg.ACLOperationAll, allow),
		binding(cluster, "kafka-cluster", literal, "User:ops", kmsg.ACLOperationAll, allow),
	}
	got := a.KafkaBindings()
	if len(got) != len(want) {
		t.Fatalf("got %d bindings, want %d:\n%+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("binding %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestKafkaBindingsDefaultAllow(t *testing.T) {
	a := NewAuthorizer(Config{
		Enabled:       true,
		DefaultPolicy: "allow",
		Principals:    []PrincipalRules{{Name: "guest", Deny: []Rule{{Action: ActionAdmin, Resource: ResourceCluster}}}},
	})
	got := a.KafkaBindings()
	wildcard := 0
	for _, b := range got {
		if b.Principal == "User:*" {
			wildcard++
			if b.Permission != kmsg.ACLPermissionTypeAllow || b.ResourceName != map[kmsg.ACLResourceType]string{kmsg.ACLResourceTypeTopic: "*", kmsg.ACLResourceTypeGroup: "*", kmsg.ACLResourceTypeCluster: "kafka-cluster"}[b.ResourceType] {
				t.Errorf("default allow binding %+v", b)
			}
		}
	}
	if wildcard != 7 {
		t.Fatalf("default allow must grant every mapped operation to User:*, got %d bindings: %+v", wildcard, got)
	}
	denied := binding(kmsg.ACLResourceTypeCluster, "kafka-cluster", kmsg.ACLResourcePatternTypeLiteral, "User:guest", kmsg.ACLOperationAll, kmsg.ACLPermissionTypeDeny)
	found := false
	for _, b := range got {
		found = found || b == denied
	}
	if !found {
		t.Fatalf("missing guest deny binding in %+v", got)
	}
}

func TestKafkaBindingsAnonymousPrincipal(t *testing.T) {
	a := NewAuthorizer(Config{
		Enabled: true,
		Principals: []PrincipalRules{
			{Name: " anonymous ", Allow: []Rule{{Action: ActionProduce, Resource: ResourceTopic, Name: "public"}}},
			{Name: "ANONYMOUS", Allow: []Rule{{Action: ActionProduce, Resource: ResourceTopic, Name: "loud"}}},
		},
	})
	got := a.KafkaBindings()
	want := []KafkaBinding{
		binding(kmsg.ACLResourceTypeTopic, "loud", kmsg.ACLResourcePatternTypeLiteral, "User:ANONYMOUS", kmsg.ACLOperationWrite, kmsg.ACLPermissionTypeAllow),
		binding(kmsg.ACLResourceTypeTopic, "public", kmsg.ACLResourcePatternTypeLiteral, "User:ANONYMOUS", kmsg.ACLOperationWrite, kmsg.ACLPermissionTypeAllow),
	}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("binding %d: got %+v, want %+v", i, got[i], want[i])
		}
	}
}
