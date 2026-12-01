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
	"context"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/KafScale/platform/v2/pkg/acl"
	"github.com/KafScale/platform/v2/pkg/metadata"
	"github.com/KafScale/platform/v2/pkg/protocol"
)

const describeAclsTestConfig = `{"default_policy":"deny","principals":[
	{"name":"admin","allow":[{"action":"admin","resource":"cluster","name":"*"}]},
	{"name":"app","allow":[{"action":"produce","resource":"topic","name":"orders"},{"action":"fetch","resource":"topic","name":"orders-*"},{"action":"group_write","resource":"group","name":"app"}],
	 "deny":[{"action":"fetch","resource":"topic","name":"orders-secret"}]}]}`

func describeAcls(t *testing.T, h *handler, clientID string, version int16, req *kmsg.DescribeACLsRequest) *kmsg.DescribeACLsResponse {
	t.Helper()
	payload, err := h.Handle(context.Background(), &protocol.RequestHeader{APIKey: protocol.APIKeyDescribeAcls, APIVersion: version, CorrelationID: 7, ClientID: &clientID}, req)
	if err != nil {
		t.Fatalf("Handle DescribeAcls: %v", err)
	}
	return decodeKmsgResponse(t, version, payload, kmsg.NewPtrDescribeACLsResponse)
}

func anyACLFilter() *kmsg.DescribeACLsRequest {
	req := kmsg.NewPtrDescribeACLsRequest()
	req.ResourceType = kmsg.ACLResourceTypeAny
	req.ResourcePatternType = kmsg.ACLResourcePatternTypeAny
	req.Operation = kmsg.ACLOperationAny
	req.PermissionType = kmsg.ACLPermissionTypeAny
	return req
}

type aclRow struct {
	resource  kmsg.ACLResourceType
	name      string
	pattern   kmsg.ACLResourcePatternType
	principal string
	operation kmsg.ACLOperation
	perm      kmsg.ACLPermissionType
}

func aclRows(resp *kmsg.DescribeACLsResponse) []aclRow {
	var rows []aclRow
	for _, r := range resp.Resources {
		for _, a := range r.ACLs {
			rows = append(rows, aclRow{r.ResourceType, r.ResourceName, r.ResourcePatternType, a.Principal, a.Operation, a.PermissionType})
		}
	}
	return rows
}

func newDescribeAclsHandler(t *testing.T) *handler {
	t.Helper()
	t.Setenv("KAFSCALE_ACL_ENABLED", "true")
	t.Setenv("KAFSCALE_ACL_JSON", describeAclsTestConfig)
	h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
	t.Cleanup(h.coordinator.Stop)
	return h
}

func TestDescribeAclsListsKafScaleRules(t *testing.T) {
	h := newDescribeAclsHandler(t)
	resp := describeAcls(t, h, "admin", 3, anyACLFilter())
	if resp.ErrorCode != 0 {
		t.Fatalf("error %d %v", resp.ErrorCode, resp.ErrorMessage)
	}
	topic, group, cluster := kmsg.ACLResourceTypeTopic, kmsg.ACLResourceTypeGroup, kmsg.ACLResourceTypeCluster
	literal, prefixed := kmsg.ACLResourcePatternTypeLiteral, kmsg.ACLResourcePatternTypePrefixed
	allow, deny := kmsg.ACLPermissionTypeAllow, kmsg.ACLPermissionTypeDeny
	want := []aclRow{
		{topic, "orders", literal, "User:app", kmsg.ACLOperationWrite, allow},
		{topic, "orders-", prefixed, "User:app", kmsg.ACLOperationRead, allow},
		{topic, "orders-", prefixed, "User:app", kmsg.ACLOperationDescribeConfigs, allow},
		{topic, "orders-secret", literal, "User:app", kmsg.ACLOperationRead, deny},
		{topic, "orders-secret", literal, "User:app", kmsg.ACLOperationDescribeConfigs, deny},
		{group, "app", literal, "User:app", kmsg.ACLOperationRead, allow},
		{cluster, "kafka-cluster", literal, "User:admin", kmsg.ACLOperationAll, allow},
	}
	got := aclRows(resp)
	if len(got) != len(want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("row %d = %+v, want %+v", i, got[i], want[i])
		}
	}
	if len(resp.Resources) != 5 || len(resp.Resources[1].ACLs) != 2 {
		t.Fatalf("bindings must be grouped by resource pattern: %+v", resp.Resources)
	}
	for _, r := range resp.Resources {
		for _, a := range r.ACLs {
			if a.Host != "*" {
				t.Fatalf("host = %q, want *", a.Host)
			}
		}
	}
}

func TestDescribeAclsFilters(t *testing.T) {
	h := newDescribeAclsHandler(t)
	str := kmsg.StringPtr
	cases := []struct {
		name  string
		apply func(*kmsg.DescribeACLsRequest)
		want  int
	}{
		{"resource type", func(r *kmsg.DescribeACLsRequest) { r.ResourceType = kmsg.ACLResourceTypeGroup }, 1},
		{"match literal and prefix", func(r *kmsg.DescribeACLsRequest) {
			r.ResourceType, r.ResourcePatternType, r.ResourceName = kmsg.ACLResourceTypeTopic, kmsg.ACLResourcePatternTypeMatch, str("orders-secret")
		}, 4},
		{"match without name", func(r *kmsg.DescribeACLsRequest) { r.ResourcePatternType = kmsg.ACLResourcePatternTypeMatch }, 7},
		{"match unrelated name", func(r *kmsg.DescribeACLsRequest) {
			r.ResourceType, r.ResourcePatternType, r.ResourceName = kmsg.ACLResourceTypeTopic, kmsg.ACLResourcePatternTypeMatch, str("payments")
		}, 0},
		{"literal", func(r *kmsg.DescribeACLsRequest) {
			r.ResourcePatternType, r.ResourceName = kmsg.ACLResourcePatternTypeLiteral, str("orders")
		}, 1},
		{"literal without name", func(r *kmsg.DescribeACLsRequest) { r.ResourcePatternType = kmsg.ACLResourcePatternTypeLiteral }, 5},
		{"prefixed", func(r *kmsg.DescribeACLsRequest) {
			r.ResourcePatternType, r.ResourceName = kmsg.ACLResourcePatternTypePrefixed, str("orders-")
		}, 2},
		{"prefixed does not match literal name", func(r *kmsg.DescribeACLsRequest) {
			r.ResourcePatternType, r.ResourceName = kmsg.ACLResourcePatternTypePrefixed, str("orders")
		}, 0},
		{"any pattern exact name", func(r *kmsg.DescribeACLsRequest) { r.ResourceName = str("orders-") }, 2},
		{"principal", func(r *kmsg.DescribeACLsRequest) { r.Principal = str("User:admin") }, 1},
		{"unknown principal", func(r *kmsg.DescribeACLsRequest) { r.Principal = str("User:mallory") }, 0},
		{"host wildcard", func(r *kmsg.DescribeACLsRequest) { r.Host = str("*") }, 7},
		{"specific host", func(r *kmsg.DescribeACLsRequest) { r.Host = str("10.0.0.1") }, 0},
		{"operation", func(r *kmsg.DescribeACLsRequest) { r.Operation = kmsg.ACLOperationRead }, 3},
		{"permission", func(r *kmsg.DescribeACLsRequest) { r.PermissionType = kmsg.ACLPermissionTypeDeny }, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := anyACLFilter()
			tc.apply(req)
			resp := describeAcls(t, h, "admin", 3, req)
			if resp.ErrorCode != 0 {
				t.Fatalf("error %d", resp.ErrorCode)
			}
			if got := len(aclRows(resp)); got != tc.want {
				t.Fatalf("got %d rows, want %d: %+v", got, tc.want, aclRows(resp))
			}
		})
	}
}

func TestDescribeAclsVersionZeroListsLiteralBindings(t *testing.T) {
	h := newDescribeAclsHandler(t)
	req := kmsg.NewPtrDescribeACLsRequest()
	req.ResourceType = kmsg.ACLResourceTypeAny
	req.Operation = kmsg.ACLOperationAny
	req.PermissionType = kmsg.ACLPermissionTypeAny
	resp := describeAcls(t, h, "admin", 0, req)
	for _, row := range aclRows(resp) {
		if row.name == "orders-" {
			t.Fatalf("v0 has no pattern type, so prefixed bindings must not be listed: %+v", row)
		}
	}
	if got := len(aclRows(resp)); got != 5 {
		t.Fatalf("got %d rows, want 5", got)
	}
}

func TestDescribeAclsErrors(t *testing.T) {
	h := newDescribeAclsHandler(t)
	if resp := describeAcls(t, h, "app", 3, anyACLFilter()); resp.ErrorCode != protocol.CLUSTER_AUTHORIZATION_FAILED || len(resp.Resources) != 0 {
		t.Fatalf("non-admin: %+v", resp)
	}
	for _, mutate := range []func(*kmsg.DescribeACLsRequest){
		func(r *kmsg.DescribeACLsRequest) { r.ResourceType = kmsg.ACLResourceTypeUnknown },
		func(r *kmsg.DescribeACLsRequest) { r.ResourcePatternType = kmsg.ACLResourcePatternTypeUnknown },
		func(r *kmsg.DescribeACLsRequest) { r.Operation = kmsg.ACLOperationUnknown },
		func(r *kmsg.DescribeACLsRequest) { r.PermissionType = kmsg.ACLPermissionTypeUnknown },
		func(r *kmsg.DescribeACLsRequest) { r.ResourceType = kmsg.ACLResourceTypeUser + 1 },
		func(r *kmsg.DescribeACLsRequest) { r.ResourceType = -1 },
		func(r *kmsg.DescribeACLsRequest) { r.ResourcePatternType = kmsg.ACLResourcePatternTypePrefixed + 1 },
		func(r *kmsg.DescribeACLsRequest) { r.Operation = kmsg.ACLOperationDescribeTokens + 1 },
		func(r *kmsg.DescribeACLsRequest) { r.Operation = -1 },
		func(r *kmsg.DescribeACLsRequest) { r.PermissionType = kmsg.ACLPermissionTypeAllow + 1 },
	} {
		req := anyACLFilter()
		mutate(req)
		if resp := describeAcls(t, h, "admin", 3, req); resp.ErrorCode != protocol.INVALID_REQUEST || resp.ErrorMessage == nil || len(resp.Resources) != 0 {
			t.Fatalf("invalid filter: %+v", resp)
		}
	}
	for _, mutate := range []func(*kmsg.DescribeACLsRequest){
		func(r *kmsg.DescribeACLsRequest) { r.ResourceType = kmsg.ACLResourceTypeUser },
		func(r *kmsg.DescribeACLsRequest) { r.Operation = kmsg.ACLOperationDescribeTokens },
	} {
		req := anyACLFilter()
		mutate(req)
		if resp := describeAcls(t, h, "admin", 3, req); resp.ErrorCode != 0 || len(resp.Resources) != 0 {
			t.Fatalf("known filter with no bindings: %+v", resp)
		}
	}
}

func TestDescribeAclsSecurityDisabled(t *testing.T) {
	t.Setenv("KAFSCALE_ACL_ENABLED", "false")
	h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
	t.Cleanup(h.coordinator.Stop)
	resp := describeAcls(t, h, "anyone", 3, anyACLFilter())
	if resp.ErrorCode != protocol.SECURITY_DISABLED || resp.ErrorMessage == nil || len(resp.Resources) != 0 {
		t.Fatalf("disabled ACLs: %+v", resp)
	}
}

func TestDescribeAclsAdvertisedAndCounted(t *testing.T) {
	found := false
	for _, entry := range generateApiVersions() {
		if entry.ApiKey == protocol.APIKeyDescribeAcls {
			found = entry.MinVersion == 0 && entry.MaxVersion == 3
		}
	}
	if !found {
		t.Fatal("DescribeAcls v0 to v3 is not advertised")
	}
	if adminAPIName(protocol.APIKeyDescribeAcls) != "DescribeAcls" {
		t.Fatal("DescribeAcls admin metric name")
	}
}

func TestACLPatternMatchWildcard(t *testing.T) {
	name := kmsg.StringPtr("payments")
	wildcard := acl.KafkaBinding{ResourceName: "*", PatternType: kmsg.ACLResourcePatternTypeLiteral}
	if !aclPatternMatches(kmsg.ACLResourcePatternTypeMatch, name, wildcard) {
		t.Fatal("MATCH must include the literal wildcard")
	}
	if aclPatternMatches(kmsg.ACLResourcePatternTypeLiteral, name, wildcard) {
		t.Fatal("LITERAL must match the name exactly")
	}
	unknown := acl.KafkaBinding{ResourceName: "payments", PatternType: kmsg.ACLResourcePatternTypeUnknown}
	if aclPatternMatches(kmsg.ACLResourcePatternTypeMatch, name, unknown) {
		t.Fatal("MATCH must not include bindings without a known pattern type")
	}
}
