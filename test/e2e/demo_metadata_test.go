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

//go:build e2e

package e2e

import (
	"fmt"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
)

func TestDemoMetadataAdvertisesOneNodePerAddress(t *testing.T) {
	cluster := &kafscalev1.KafscaleCluster{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default"}}
	topics := buildDemoTopics([]string{"a", "b", "c"}, cluster.Name)
	meta := buildDemoMetadata(cluster, topics, "127.0.0.1:39092")
	if len(meta.Brokers) != 1 {
		t.Fatalf("expected one advertised broker, got %d", len(meta.Brokers))
	}
	broker := meta.Brokers[0]
	if broker.Host != "127.0.0.1" || broker.Port != 39092 {
		t.Fatalf("unexpected broker address %s:%d", broker.Host, broker.Port)
	}
	addresses := map[string]int32{}
	for _, b := range meta.Brokers {
		address := fmt.Sprintf("%s:%d", b.Host, b.Port)
		if other, dup := addresses[address]; dup {
			t.Fatalf("nodes %d and %d share address %s", other, b.NodeID, address)
		}
		addresses[address] = b.NodeID
	}
	if meta.ControllerID != broker.NodeID {
		t.Fatalf("controller %d is not the advertised broker %d", meta.ControllerID, broker.NodeID)
	}
	for _, topic := range meta.Topics {
		for _, partition := range topic.Partitions {
			if partition.Leader != broker.NodeID {
				t.Fatalf("partition %d leader %d is not the advertised broker", partition.Partition, partition.Leader)
			}
			for _, replica := range partition.Replicas {
				if replica != broker.NodeID {
					t.Fatalf("partition %d replica %d is not the advertised broker", partition.Partition, replica)
				}
			}
		}
	}
}

func TestOverrideBrokerEndpointsDefaults(t *testing.T) {
	overrideBrokerEndpoints(nil, "127.0.0.1:1")
	cluster := &kafscalev1.KafscaleCluster{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default"}}
	for _, addr := range []string{"localhost", "localhost:notaport"} {
		meta := buildDemoMetadata(cluster, nil, addr)
		if meta.Brokers[0].Port != 39092 {
			t.Fatalf("%s: port %d", addr, meta.Brokers[0].Port)
		}
	}
}
