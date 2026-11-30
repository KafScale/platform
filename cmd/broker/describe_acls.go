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

package main

import (
	"strings"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/KafScale/platform/v2/pkg/acl"
	"github.com/KafScale/platform/v2/pkg/protocol"
)

func (h *handler) handleDescribeAcls(principal string, header *protocol.RequestHeader, req *kmsg.DescribeACLsRequest) ([]byte, error) {
	resp := kmsg.NewPtrDescribeACLsResponse()
	switch {
	case !h.allowAdmin(principal):
		h.recordAuthzDeniedWithPrincipal(principal, acl.ActionAdmin, acl.ResourceCluster, "cluster")
		resp.ErrorCode = protocol.CLUSTER_AUTHORIZATION_FAILED
	case h.authorizer == nil || !h.authorizer.Enabled():
		resp.ErrorCode = protocol.SECURITY_DISABLED
		resp.ErrorMessage = kmsg.StringPtr("KafScale ACLs are disabled; set KAFSCALE_ACL_ENABLED=true")
	case !validACLFilter(req):
		resp.ErrorCode = protocol.INVALID_REQUEST
		resp.ErrorMessage = kmsg.StringPtr("DescribeAcls filter has an unknown resource type, pattern type, operation or permission type")
	default:
		resp.Resources = describeACLResources(h.authorizer.KafkaBindings(), req)
	}
	return protocol.EncodeResponse(header.CorrelationID, header.APIVersion, resp), nil
}

func validACLFilter(req *kmsg.DescribeACLsRequest) bool {
	return req.ResourceType >= kmsg.ACLResourceTypeAny && req.ResourceType <= kmsg.ACLResourceTypeUser &&
		req.ResourcePatternType >= kmsg.ACLResourcePatternTypeAny && req.ResourcePatternType <= kmsg.ACLResourcePatternTypePrefixed &&
		req.Operation >= kmsg.ACLOperationAny && req.Operation <= kmsg.ACLOperationDescribeTokens &&
		req.PermissionType >= kmsg.ACLPermissionTypeAny && req.PermissionType <= kmsg.ACLPermissionTypeAllow
}

func describeACLResources(bindings []acl.KafkaBinding, req *kmsg.DescribeACLsRequest) []kmsg.DescribeACLsResponseResource {
	var resources []kmsg.DescribeACLsResponseResource
	for _, binding := range bindings {
		if !aclFilterMatches(req, binding) {
			continue
		}
		entry := kmsg.NewDescribeACLsResponseResourceACL()
		entry.Principal = binding.Principal
		entry.Host = binding.Host
		entry.Operation = binding.Operation
		entry.PermissionType = binding.Permission
		last := len(resources) - 1
		if last >= 0 && resources[last].ResourceType == binding.ResourceType && resources[last].ResourceName == binding.ResourceName && resources[last].ResourcePatternType == binding.PatternType {
			resources[last].ACLs = append(resources[last].ACLs, entry)
			continue
		}
		resource := kmsg.NewDescribeACLsResponseResource()
		resource.ResourceType = binding.ResourceType
		resource.ResourceName = binding.ResourceName
		resource.ResourcePatternType = binding.PatternType
		resource.ACLs = []kmsg.DescribeACLsResponseResourceACL{entry}
		resources = append(resources, resource)
	}
	return resources
}

func aclFilterMatches(req *kmsg.DescribeACLsRequest, binding acl.KafkaBinding) bool {
	if req.ResourceType != kmsg.ACLResourceTypeAny && req.ResourceType != binding.ResourceType {
		return false
	}
	if !aclPatternMatches(req.ResourcePatternType, req.ResourceName, binding) {
		return false
	}
	if req.Principal != nil && *req.Principal != binding.Principal {
		return false
	}
	if req.Host != nil && *req.Host != binding.Host {
		return false
	}
	if req.Operation != kmsg.ACLOperationAny && req.Operation != binding.Operation {
		return false
	}
	return req.PermissionType == kmsg.ACLPermissionTypeAny || req.PermissionType == binding.Permission
}

func aclPatternMatches(patternType kmsg.ACLResourcePatternType, name *string, binding acl.KafkaBinding) bool {
	switch patternType {
	case kmsg.ACLResourcePatternTypeAny:
		return name == nil || *name == binding.ResourceName
	case kmsg.ACLResourcePatternTypeMatch:
		if name == nil {
			return true
		}
		switch binding.PatternType {
		case kmsg.ACLResourcePatternTypeLiteral:
			return binding.ResourceName == *name || binding.ResourceName == "*"
		case kmsg.ACLResourcePatternTypePrefixed:
			return strings.HasPrefix(*name, binding.ResourceName)
		default:
			return false
		}
	default:
		return patternType == binding.PatternType && (name == nil || *name == binding.ResourceName)
	}
}
