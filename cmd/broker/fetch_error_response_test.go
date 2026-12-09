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
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/pkg/acl"
	"github.com/KafScale/platform/v2/pkg/metadata"
	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestFetchErrorRecordSetsAreNotNull(t *testing.T) {
	for version := int16(4); version <= 13; version++ {
		for _, name := range []string{"unavailable", "authorization", "unknown ID", "partition lookup", "restore", "offset lookup", "unknown offset topic", "offset range", "ownership"} {
			t.Run(fmt.Sprintf("v%d/%s", version, name), func(t *testing.T) {
				if name == "unknown ID" && version < 13 {
					t.Skip("topic IDs require Fetch v13")
				}
				store := &fetchOffsetStore{Store: metadata.NewInMemoryStore(defaultMetadata()), available: true}
				h := newTestHandler(store)
				t.Cleanup(h.coordinator.Stop)
				req := kmsg.NewPtrFetchRequest()
				req.Version = version
				req.Topics = []kmsg.FetchRequestTopic{{Topic: "orders", TopicID: metadata.TopicIDForName("orders"), Partitions: []kmsg.FetchRequestTopicPartition{{Partition: 0, PartitionMaxBytes: 1024}}}}
				want := int16(protocol.KAFKA_STORAGE_ERROR)
				switch name {
				case "unavailable":
					h.s3Health.RecordOperation("upload", time.Millisecond, errors.New("offline"))
				case "authorization":
					h.authorizer = acl.NewAuthorizer(acl.Config{Enabled: true, DefaultPolicy: "deny"})
					want = protocol.TOPIC_AUTHORIZATION_FAILED
				case "unknown ID":
					req.Topics[0].Topic = ""
					req.Topics[0].TopicID = [16]byte{99}
					want = protocol.UNKNOWN_TOPIC_ID
				case "partition lookup":
					h.autoCreateTopics = false
					req.Topics[0].Partitions[0].Partition = 99
					want = protocol.UNKNOWN_SERVER_ERROR
				case "restore":
					h.s3 = &failingS3Client{}
				case "offset lookup", "unknown offset topic", "ownership":
					if err := produceFetchWait(h, 0); err != nil {
						t.Fatal(err)
					}
					store.fault = errors.New("offset unavailable")
					want = protocol.UNKNOWN_SERVER_ERROR
					if name == "unknown offset topic" {
						store.fault = metadata.ErrUnknownTopic
						want = protocol.UNKNOWN_TOPIC_OR_PARTITION
					}
					if name == "ownership" {
						store.fault = context.DeadlineExceeded
						want = protocol.NOT_LEADER_OR_FOLLOWER
					}
				case "offset range":
					req.Topics[0].Partitions[0].FetchOffset = 99
					want = protocol.OFFSET_OUT_OF_RANGE
				}
				raw, err := h.Handle(context.Background(), &protocol.RequestHeader{APIKey: protocol.APIKeyFetch, APIVersion: version}, req)
				if err != nil {
					t.Fatal(err)
				}
				resp := decodeKmsgResponse(t, version, raw, kmsg.NewPtrFetchResponse)
				part := resp.Topics[0].Partitions[0]
				if version <= 5 {
					want = downConvertStorageError(want)
				}
				if part.ErrorCode != want || part.RecordBatches == nil || len(part.RecordBatches) != 0 {
					t.Fatalf("got %+v, records nil=%v, want error %d and empty non-null records", part, part.RecordBatches == nil, want)
				}
			})
		}
	}
}
