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
	"cmp"
	"slices"
	"strings"

	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	kafkaClusterName   = "kafka-cluster"
	kafkaUserPrefix    = "User:"
	kafkaAnonymousUser = "User:ANONYMOUS"
	kafkaWildcard      = "*"
	kafkaWildcardHost  = "*"
)

type KafkaBinding struct {
	ResourceType kmsg.ACLResourceType
	ResourceName string
	PatternType  kmsg.ACLResourcePatternType
	Principal    string
	Host         string
	Operation    kmsg.ACLOperation
	Permission   kmsg.ACLPermissionType
}

type kafkaGrant struct {
	action    Action
	resource  Resource
	operation kmsg.ACLOperation
}

var kafkaGrants = []kafkaGrant{
	{ActionProduce, ResourceTopic, kmsg.ACLOperationWrite},
	{ActionFetch, ResourceTopic, kmsg.ACLOperationRead},
	{ActionFetch, ResourceTopic, kmsg.ACLOperationDescribeConfigs},
	{ActionGroupRead, ResourceGroup, kmsg.ACLOperationDescribe},
	{ActionGroupWrite, ResourceGroup, kmsg.ACLOperationRead},
	{ActionGroupAdmin, ResourceGroup, kmsg.ACLOperationDelete},
	{ActionAdmin, ResourceCluster, kmsg.ACLOperationAll},
}

func (a *Authorizer) KafkaBindings() []KafkaBinding {
	if a == nil || !a.enabled {
		return nil
	}
	seen := make(map[KafkaBinding]struct{})
	var bindings []KafkaBinding
	add := func(principal string, rules []Rule, permission kmsg.ACLPermissionType) {
		for _, rule := range rules {
			for _, binding := range ruleBindings(principal, rule, permission) {
				if _, ok := seen[binding]; !ok {
					seen[binding] = struct{}{}
					bindings = append(bindings, binding)
				}
			}
		}
	}
	for name, rules := range a.principals {
		add(kafkaPrincipal(name), rules.Deny, kmsg.ACLPermissionTypeDeny)
		add(kafkaPrincipal(name), rules.Allow, kmsg.ACLPermissionTypeAllow)
	}
	if a.defaultAllow {
		add(kafkaUserPrefix+kafkaWildcard, []Rule{{Action: ActionAny, Resource: ResourceAny, Name: kafkaWildcard}}, kmsg.ACLPermissionTypeAllow)
	}
	slices.SortFunc(bindings, compareKafkaBindings)
	return bindings
}

func kafkaPrincipal(name string) string {
	if name == AnonymousPrincipal {
		return kafkaAnonymousUser
	}
	return kafkaUserPrefix + name
}

func ruleBindings(principal string, rule Rule, permission kmsg.ACLPermissionType) []KafkaBinding {
	var bindings []KafkaBinding
	for _, grant := range kafkaGrants {
		if !actionMatches(rule.Action, grant.action) || !resourceMatches(rule.Resource, grant.resource) {
			continue
		}
		name, pattern, ok := kafkaPattern(grant.resource, rule.Name)
		if !ok {
			continue
		}
		bindings = append(bindings, KafkaBinding{
			ResourceType: kafkaResourceType(grant.resource),
			ResourceName: name,
			PatternType:  pattern,
			Principal:    principal,
			Host:         kafkaWildcardHost,
			Operation:    grant.operation,
			Permission:   permission,
		})
	}
	return bindings
}

func kafkaResourceType(resource Resource) kmsg.ACLResourceType {
	switch resource {
	case ResourceTopic:
		return kmsg.ACLResourceTypeTopic
	case ResourceGroup:
		return kmsg.ACLResourceTypeGroup
	default:
		return kmsg.ACLResourceTypeCluster
	}
}

func kafkaPattern(resource Resource, ruleName string) (string, kmsg.ACLResourcePatternType, bool) {
	if resource == ResourceCluster {
		return kafkaClusterName, kmsg.ACLResourcePatternTypeLiteral, nameMatches(ruleName, "cluster")
	}
	name := strings.TrimSpace(ruleName)
	switch {
	case name == "" || name == kafkaWildcard:
		return kafkaWildcard, kmsg.ACLResourcePatternTypeLiteral, true
	case strings.HasSuffix(name, kafkaWildcard):
		return strings.TrimSuffix(name, kafkaWildcard), kmsg.ACLResourcePatternTypePrefixed, true
	default:
		return name, kmsg.ACLResourcePatternTypeLiteral, true
	}
}

func compareKafkaBindings(a, b KafkaBinding) int {
	return cmp.Or(
		cmp.Compare(a.ResourceType, b.ResourceType),
		cmp.Compare(a.ResourceName, b.ResourceName),
		cmp.Compare(a.PatternType, b.PatternType),
		cmp.Compare(a.Principal, b.Principal),
		cmp.Compare(a.Host, b.Host),
		cmp.Compare(a.Operation, b.Operation),
		cmp.Compare(a.Permission, b.Permission),
	)
}
