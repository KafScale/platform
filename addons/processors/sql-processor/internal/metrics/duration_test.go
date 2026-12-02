// Copyright 2025, 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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

package metrics

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func bucketCounts(t *testing.T, name string, labels map[string]string) map[float64]uint64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			if !labelsMatch(metric, labels) {
				continue
			}
			out := map[float64]uint64{}
			for _, bucket := range metric.GetHistogram().GetBucket() {
				out[bucket.GetUpperBound()] = bucket.GetCumulativeCount()
			}
			return out
		}
	}
	t.Fatalf("histogram %s %v not found", name, labels)
	return nil
}

func labelsMatch(metric *dto.Metric, labels map[string]string) bool {
	found := 0
	for _, pair := range metric.GetLabel() {
		if want, ok := labels[pair.GetName()]; ok {
			if pair.GetValue() != want {
				return false
			}
			found++
		}
	}
	return found == len(labels)
}

func TestS3DurationRecordsSecondsInTheMatchingBucket(t *testing.T) {
	ObserveDuration(S3Duration.WithLabelValues("bucket_test"), 60*time.Millisecond)
	counts := bucketCounts(t, "kafsql_s3_request_duration_seconds", map[string]string{"operation": "bucket_test"})
	if counts[0.05] != 0 {
		t.Fatalf("60ms landed at or below the 0.05 bucket: %v", counts)
	}
	if counts[0.1] != 1 {
		t.Fatalf("60ms is not in the 0.1 bucket: %v", counts)
	}
	if counts[10] != 1 {
		t.Fatalf("60ms is not under the 10 bucket: %v", counts)
	}
}

func TestQueryDurationsRecordSecondsInTheMatchingBucket(t *testing.T) {
	ObserveDuration(QueryDuration.WithLabelValues("bucket_test", "success"), 20*time.Second)
	counts := bucketCounts(t, "kafsql_query_duration_seconds", map[string]string{"type": "bucket_test", "status": "success"})
	if counts[10] != 0 || counts[30] != 1 {
		t.Fatalf("20s is not in the 30 bucket: %v", counts)
	}
	before := bucketCounts(t, "kafsql_query_queue_wait_seconds", nil)
	ObserveDuration(QueryQueueWait, 300*time.Millisecond)
	after := bucketCounts(t, "kafsql_query_queue_wait_seconds", nil)
	if after[0.25] != before[0.25] || after[0.5] != before[0.5]+1 {
		t.Fatalf("300ms is not in the 0.5 bucket: before %v after %v", before, after)
	}
}

func TestDurationHistogramsUseSecondNames(t *testing.T) {
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		switch family.GetName() {
		case "kafsql_s3_request_duration_ms", "kafsql_query_duration_ms", "kafsql_query_queue_wait_ms":
			t.Fatalf("millisecond histogram %s is still registered", family.GetName())
		}
	}
}
