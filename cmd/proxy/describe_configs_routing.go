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
	"strings"

	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type describeConfigsGroup struct {
	addr      string
	indices   []int
	resources []kmsg.DescribeConfigsRequestResource
}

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
	resp.Resources = make([]kmsg.DescribeConfigsResponseResource, len(req.Resources))
	groups := make([]describeConfigsGroup, 0)
	shared := -1
	for i, resource := range req.Resources {
		result := kmsg.NewDescribeConfigsResponseResource()
		result.ResourceType, result.ResourceName = resource.ResourceType, resource.ResourceName
		result.ErrorCode = protocol.UNKNOWN_SERVER_ERROR
		resp.Resources[i] = result
		if resource.ResourceType == kmsg.ConfigResourceTypeBroker && resource.ResourceName != "" {
			addr := ""
			id, err := strconv.ParseInt(resource.ResourceName, 10, 32)
			if err == nil && id >= 0 {
				addr = p.brokerIDToAddr(ctx, strconv.FormatInt(id, 10))
			}
			if addr == "" {
				resp.Resources[i].ErrorCode = protocol.INVALID_REQUEST
				resp.Resources[i].ErrorMessage = kmsg.StringPtr(fmt.Sprintf("Unknown broker id %q", resource.ResourceName))
				continue
			}
			groups = append(groups, describeConfigsGroup{addr: addr, indices: []int{i}, resources: []kmsg.DescribeConfigsRequestResource{resource}})
		} else {
			if shared < 0 {
				shared = len(groups)
				groups = append(groups, describeConfigsGroup{})
			}
			groups[shared].indices = append(groups[shared].indices, i)
			groups[shared].resources = append(groups[shared].resources, resource)
		}
	}
	for _, group := range groups {
		var conn net.Conn
		var target string
		reused := false
		if group.addr == "" {
			conn, target, reused, err = p.connectDescribeConfigsBackend(ctx, pool)
		} else {
			target = group.addr
			_, reused = pool.conns[target]
			conn, err = pool.Borrow(ctx, target)
		}
		if err != nil {
			for _, i := range group.indices {
				resp.Resources[i].ErrorCode = protocol.REQUEST_TIMED_OUT
			}
			continue
		}
		sub := *req
		sub.Resources = group.resources
		reply, err := p.sendToOwner(ctx, header, conn, target, &sub)
		if err != nil && reused && ctx.Err() == nil {
			p.closeConn(conn, target)
			conn, err = pool.Borrow(ctx, target)
			if err == nil {
				reply, err = p.sendToOwner(ctx, header, conn, target, &sub)
			}
		}
		if err != nil {
			if conn != nil {
				p.closeConn(conn, target)
			}
			for _, i := range group.indices {
				resp.Resources[i].ErrorCode = protocol.REQUEST_TIMED_OUT
			}
			continue
		}
		pool.Return(target, conn)
		described := reply.(*kmsg.DescribeConfigsResponse)
		resp.ThrottleMillis = max(resp.ThrottleMillis, described.ThrottleMillis)
		type resourceKey struct {
			kind kmsg.ConfigResourceType
			name string
		}
		pending := make(map[resourceKey][]int, len(group.indices))
		for _, i := range group.indices {
			key := resourceKey{req.Resources[i].ResourceType, req.Resources[i].ResourceName}
			pending[key] = append(pending[key], i)
		}
		for _, result := range described.Resources {
			key := resourceKey{result.ResourceType, result.ResourceName}
			indices := pending[key]
			if len(indices) == 0 {
				continue
			}
			i := indices[0]
			pending[key] = indices[1:]
			if result.ErrorCode == 0 && result.ResourceType == kmsg.ConfigResourceTypeBroker {
				for j := range result.Configs {
					if result.Configs[j].Name != "advertised.listeners" {
						continue
					}
					result.Configs[j].Value = p.rewriteAdvertisedListeners(result.Configs[j].Value)
					for k := range result.Configs[j].ConfigSynonyms {
						result.Configs[j].ConfigSynonyms[k].Value = p.rewriteAdvertisedListeners(result.Configs[j].ConfigSynonyms[k].Value)
					}
				}
			}
			resp.Resources[i] = result
		}
	}
	return protocol.EncodeResponse(header.CorrelationID, header.APIVersion, resp), nil
}

func (p *proxy) connectDescribeConfigsBackend(ctx context.Context, pool *connPool) (net.Conn, string, bool, error) {
	if !p.listenerRoutable(ctx) {
		return nil, "", false, errStaleRoutes
	}
	if len(pool.conns) > 0 {
		backends, err := p.currentBackends(ctx)
		if err != nil || len(backends) == 0 {
			if p.cacheFresh() {
				backends = p.cachedBackendsSnapshot()
			}
		}
		for _, addr := range backends {
			if _, ok := pool.conns[addr]; ok {
				conn, err := pool.Borrow(ctx, addr)
				return conn, addr, true, err
			}
		}
	}
	conn, addr, err := p.connectBackend(ctx)
	return conn, addr, false, err
}

func (p *proxy) rewriteAdvertisedListeners(value *string) *string {
	if value == nil || strings.TrimSpace(*value) == "" {
		return value
	}
	fallback := "PLAINTEXT"
	if p.security != nil {
		fallback = "SSL"
	}
	address := net.JoinHostPort(p.advertisedHost, strconv.Itoa(int(p.advertisedPort)))
	listeners := strings.Split(*value, ",")
	for i, listener := range listeners {
		name, _, named := strings.Cut(strings.TrimSpace(listener), "://")
		if !named || name == "" || name == "PLAINTEXT" || name == "SSL" {
			name = fallback
		}
		listeners[i] = name + "://" + address
	}
	return kmsg.StringPtr(strings.Join(listeners, ","))
}
