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
	"bytes"
	"errors"
	"log/slog"
	"strings"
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

func TestUnavailableStorageRejectionsWarnWithoutTracing(t *testing.T) {
	var output bytes.Buffer
	h := newTestHandler(metadata.NewInMemoryStore(defaultMetadata()))
	t.Cleanup(h.coordinator.Stop)
	h.logger = slog.New(slog.NewTextHandler(&output, nil))
	h.s3Health = broker.NewS3HealthMonitor(broker.S3HealthConfig{})
	h.s3Health.RecordOperation("upload", time.Millisecond, errors.New("offline"))
	for range 3 {
		if err := produceFetchWait(h, 0); err == nil {
			t.Fatal("unavailable produce succeeded")
		}
		if part := fetchAtOffset(t, h, 11, 0); part.ErrorCode != protocol.KAFKA_STORAGE_ERROR {
			t.Fatal(part)
		}
	}
	for _, api := range []string{"Produce", "Fetch"} {
		if strings.Count(output.String(), "api="+api) != 1 {
			t.Fatalf("want one rejection WARN for %s: %s", api, output.String())
		}
	}
	if strings.Count(output.String(), "level=WARN") != 2 || strings.Count(output.String(), "s3_state=unavailable") != 2 {
		t.Fatal(output.String())
	}
	h.s3RejectLogMu.Lock()
	h.s3RejectLogLast["Produce"] = time.Now().Add(-6 * time.Second)
	h.s3RejectLogMu.Unlock()
	if err := produceFetchWait(h, 0); err == nil {
		t.Fatal("unavailable produce succeeded")
	}
	if strings.Count(output.String(), "api=Produce") != 2 {
		t.Fatalf("rejection did not log after interval: %s", output.String())
	}
}

func TestS3HealthInvalidEnvironment(t *testing.T) {
	cases := []struct{ name, value string }{
		{"KAFSCALE_S3_HEALTH_WINDOW_SEC", "0"},
		{"KAFSCALE_S3_HEALTH_WINDOW_SEC", "-1"},
		{"KAFSCALE_S3_HEALTH_WINDOW_SEC", "9223372036854775807"},
		{"KAFSCALE_S3_LATENCY_WARN_MS", "bad"},
		{"KAFSCALE_S3_LATENCY_WARN_MS", "0"},
		{"KAFSCALE_S3_LATENCY_CRIT_MS", "-1"},
		{"KAFSCALE_S3_LATENCY_CRIT_MS", "9223372036854775807"},
		{"KAFSCALE_S3_LATENCY_WARN_MS", "3000"},
		{"KAFSCALE_S3_LATENCY_CRIT_MS", "499"},
		{"KAFSCALE_S3_ERROR_RATE_WARN", "NaN"},
		{"KAFSCALE_S3_ERROR_RATE_WARN", "+Inf"},
		{"KAFSCALE_S3_ERROR_RATE_CRIT", "-Inf"},
		{"KAFSCALE_S3_ERROR_RATE_WARN", "-0.1"},
		{"KAFSCALE_S3_ERROR_RATE_WARN", "0"},
		{"KAFSCALE_S3_ERROR_RATE_CRIT", "1.1"},
		{"KAFSCALE_S3_ERROR_RATE_WARN", "0.6"},
		{"KAFSCALE_S3_ERROR_RATE_CRIT", "0.1"},
		{"KAFSCALE_S3_ERROR_RATE_CRIT", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name+"/"+tc.value, func(t *testing.T) {
			t.Setenv(tc.name, tc.value)
			var output bytes.Buffer
			cfg := s3HealthConfigFromEnv(slog.New(slog.NewTextHandler(&output, nil)))
			if cfg.Window != time.Minute || cfg.LatencyWarn != 500*time.Millisecond || cfg.LatencyCrit != 3*time.Second || cfg.ErrorWarn != 0.2 || cfg.ErrorCrit != 0.6 {
				t.Fatalf("unexpected fallback: %+v", cfg)
			}
			if strings.Count(output.String(), "level=WARN") != 1 || !strings.Contains(output.String(), tc.name) {
				t.Fatalf("want one startup warning naming %s: %s", tc.name, output.String())
			}
		})
	}
}
