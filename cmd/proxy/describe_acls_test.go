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
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/KafScale/platform/v2/pkg/protocol"
)

func TestProxyAdvertisesDescribeAcls(t *testing.T) {
	for _, entry := range generateProxyApiVersions() {
		if entry.ApiKey == protocol.APIKeyDescribeAcls {
			if entry.MinVersion != 0 || entry.MaxVersion != 3 {
				t.Fatalf("DescribeAcls advertised %d..%d", entry.MinVersion, entry.MaxVersion)
			}
			return
		}
	}
	t.Fatal("DescribeAcls is not advertised")
}

func TestBuildNotReadyResponseDescribeAcls(t *testing.T) {
	for version := int16(0); version <= 3; version++ {
		req := kmsg.NewPtrDescribeACLsRequest()
		req.Version = version
		req.ResourceType = kmsg.ACLResourceTypeAny
		req.Operation = kmsg.ACLOperationAny
		req.PermissionType = kmsg.ACLPermissionTypeAny
		header := &protocol.RequestHeader{APIKey: protocol.APIKeyDescribeAcls, APIVersion: version, CorrelationID: 9}
		p := &proxy{}
		wire, ok, err := p.buildNotReadyResponse(header, req.AppendTo(nil))
		if err != nil || !ok {
			t.Fatalf("v%d: ok=%v err=%v", version, ok, err)
		}
		body, ok := protocol.SkipResponseHeader(protocol.APIKeyDescribeAcls, version, wire)
		if !ok {
			t.Fatalf("v%d: bad response header", version)
		}
		resp := kmsg.NewPtrDescribeACLsResponse()
		resp.Version = version
		if err := resp.ReadFrom(body); err != nil {
			t.Fatalf("v%d: decode: %v", version, err)
		}
		if resp.ErrorCode != protocol.REQUEST_TIMED_OUT {
			t.Fatalf("v%d: error %d", version, resp.ErrorCode)
		}
	}
}
