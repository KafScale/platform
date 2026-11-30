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
	"time"

	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func (p *proxy) backendCreateTopicsVersion(ctx context.Context, header *protocol.RequestHeader, pool *connPool) int16 {
	if p.store == nil && len(p.backends) == 0 {
		return 2
	}
	timeout := p.dialTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ctx, stop := protocol.ContextUntilClientGone(ctx)
	defer stop()
	backends, err := p.currentBackends(ctx)
	if err != nil || len(backends) == 0 {
		return -1
	}
	maximum := protocol.CreateTopicsMaxVersion
	probeHeader := *header
	probeHeader.APIVersion, probeHeader.APIKey = 0, protocol.APIKeyApiVersion
	for _, addr := range backends {
		_, reused := pool.conns[addr]
		conn, err := pool.Borrow(ctx, addr)
		if err != nil {
			return -1
		}
		request := kmsg.NewPtrApiVersionsRequest()
		response, err := p.sendToOwner(ctx, &probeHeader, conn, addr, request)
		if err != nil && reused && ctx.Err() == nil {
			p.closeConn(conn, addr)
			conn, err = pool.Borrow(ctx, addr)
			if err == nil {
				response, err = p.sendToOwner(ctx, &probeHeader, conn, addr, request)
			}
		}
		if err != nil {
			if conn != nil {
				p.closeConn(conn, addr)
			}
			return -1
		}
		pool.Return(addr, conn)
		versions := response.(*kmsg.ApiVersionsResponse)
		if versions.ErrorCode != 0 {
			return -1
		}
		found := false
		for _, api := range versions.ApiKeys {
			if api.ApiKey == protocol.APIKeyCreateTopics {
				maximum = min(maximum, api.MaxVersion)
				found = api.MinVersion <= maximum
				break
			}
		}
		if !found {
			return -1
		}
	}
	return maximum
}
