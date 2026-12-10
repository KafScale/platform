// Copyright 2025 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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
	"time"

	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func metadataBackendDownProxy(t *testing.T) *proxy {
	t.Helper()
	p := lfsTestProxy(nil, time.Minute)
	p.setReady(true)
	addr := closedBackendAddr(t)
	p.backends = []string{addr}
	p.store = produceTestStore(t, "orders", addr)
	return p
}

func missingTopicMetadata(t *testing.T, version int16) []byte {
	t.Helper()
	req := kmsg.NewPtrMetadataRequest()
	req.Version = version
	req.Topics = []kmsg.MetadataRequestTopic{{Topic: kmsg.StringPtr("missing")}}
	return kmsg.NewRequestFormatter(kmsg.FormatterClientID("client")).AppendRequest(nil, req, 7)[4:]
}

func TestMetadataAnswersRetriableErrorWhenEveryBackendFails(t *testing.T) {
	p := metadataBackendDownProxy(t)
	client := dialListener(t, p)
	for range 2 {
		req := kmsg.NewPtrMetadataRequest()
		req.Version = 9
		req.Topics = []kmsg.MetadataRequestTopic{{Topic: kmsg.StringPtr("missing")}}
		resp, ok := client.roundTrip(req).(*kmsg.MetadataResponse)
		if !ok {
			t.Fatal("not a metadata response")
		}
		if len(resp.Topics) != 1 || resp.Topics[0].ErrorCode != protocol.REQUEST_TIMED_OUT {
			t.Fatalf("topics: %+v", resp.Topics)
		}
	}
}

func TestMetadataClosesConnectionWhenRequestCannotBeDecoded(t *testing.T) {
	p := metadataBackendDownProxy(t)
	client := dialListener(t, p)
	payload := missingTopicMetadata(t, 9)
	if err := protocol.WriteFrame(client.conn, payload[:len(payload)-4]); err != nil {
		t.Fatal(err)
	}
	client.expectClosed()
}
