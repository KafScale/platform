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
	"errors"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/pkg/broker"
	"github.com/KafScale/platform/v2/pkg/metadata"
	"github.com/KafScale/platform/v2/pkg/protocol"
)

func TestDegradedStorageAllowsProduceAndFetch(t *testing.T) {
	for _, cause := range []string{"latency", "error rate"} {
		t.Run(cause, func(t *testing.T) {
			h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
			t.Cleanup(h.coordinator.Stop)
			h.s3Health = broker.NewS3HealthMonitor(broker.S3HealthConfig{})
			if cause == "latency" {
				h.s3Health.RecordOperation("upload", time.Second, nil)
			} else {
				h.s3Health.RecordOperation("upload", time.Millisecond, nil)
				h.s3Health.RecordOperation("upload", time.Millisecond, errors.New("transient"))
			}
			if state := h.s3Health.State(); state != broker.S3StateDegraded {
				t.Fatal(state)
			}
			if err := produceFetchWait(h, 0); err != nil {
				t.Fatal(err)
			}
			h.s3Health.RecordOperation("upload", time.Second, nil)
			part := fetchAtOffset(t, h, 11, 0)
			if part.ErrorCode != protocol.NONE || len(part.RecordBatches) == 0 {
				t.Fatal(part)
			}
		})
	}
}
