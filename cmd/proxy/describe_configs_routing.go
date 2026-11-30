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
	"fmt"
	"net"
	"strconv"

	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Broker resources must go to that broker, even though proxy metadata exposes
// a single node. Never fall back to an arbitrary broker for these resources.
func (p *proxy) handleDescribeConfigsRouting(ctx context.Context, header *protocol.RequestHeader, payload []byte, pool *connPool) ([]byte, error) {
	ctx, stopWaiting := protocol.ContextUntilClientGone(ctx)
	defer stopWaiting()

	_, parsed, err := protocol.ParseRequest(payload)
	if err != nil {
		return nil, err
	}
	req, ok := parsed.(*kmsg.DescribeConfigsRequest)
	if !ok {
		return nil, fmt.Errorf("expected DescribeConfigs request")
	}
	resp := kmsg.NewPtrDescribeConfigsResponse()
	for _, resource := range req.Resources {
		result := kmsg.NewDescribeConfigsResponseResource()
		result.ResourceType, result.ResourceName = resource.ResourceType, resource.ResourceName
		addr := ""
		if resource.ResourceType == kmsg.ConfigResourceTypeBroker {
			id, parseErr := strconv.ParseInt(resource.ResourceName, 10, 32)
			if parseErr == nil && id >= 0 {
				addr = p.brokerIDToAddr(ctx, strconv.FormatInt(id, 10))
			}
			if addr == "" {
				result.ErrorCode = protocol.INVALID_REQUEST
				message := fmt.Sprintf("Unknown or unsupported broker id %q", resource.ResourceName)
				result.ErrorMessage = &message
				resp.Resources = append(resp.Resources, result)
				continue
			}
		}
		var target string
		var conn net.Conn
		var err error
		if addr == "" {
			// Topic configs and unsupported resource types are forwarded
			// so the broker performs authorization.
			conn, target, err = p.connectBackend(ctx)
		} else {
			target = addr
			conn, err = pool.Borrow(ctx, addr)
		}
		if err != nil {
			result.ErrorCode = protocol.REQUEST_TIMED_OUT
		} else {
			sub := *req
			sub.Resources = []kmsg.DescribeConfigsRequestResource{resource}
			reply, sendErr := p.sendToOwner(ctx, header, conn, target, &sub)
			if sendErr != nil {
				p.closeConn(conn, target)
				result.ErrorCode = protocol.REQUEST_TIMED_OUT
			} else {
				pool.Return(target, conn)
				described := reply.(*kmsg.DescribeConfigsResponse)
				resp.ThrottleMillis = max(resp.ThrottleMillis, described.ThrottleMillis)
				if len(described.Resources) != 1 || described.Resources[0].ResourceType != resource.ResourceType || described.Resources[0].ResourceName != resource.ResourceName {
					result.ErrorCode = protocol.UNKNOWN_SERVER_ERROR
				} else {
					result = described.Resources[0]
				}
			}
		}
		resp.Resources = append(resp.Resources, result)
	}
	return protocol.EncodeResponse(header.CorrelationID, header.APIVersion, resp), nil
}
