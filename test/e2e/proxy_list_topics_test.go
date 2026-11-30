// Copyright 2026 KafScale team.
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
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestProxyListTopicsAfterCreateE2E(t *testing.T) {
	if os.Getenv("KAFSCALE_E2E") != "1" {
		t.Skip("set KAFSCALE_E2E=1")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	etcd, endpoints := startEmbeddedEtcd(t)
	t.Cleanup(etcd.Close)
	brokerAddr, proxyAddr := freeAddr(t), freeAddr(t)
	_, brokerPort, _ := net.SplitHostPort(brokerAddr)
	_, proxyPort, _ := net.SplitHostPort(proxyAddr)
	start := func(component string, settings []string) {
		t.Helper()
		path := filepath.Join(t.TempDir(), component+".log")
		log, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(ctx, "go", "run", filepath.Join(repoRoot(t), "cmd", component))
		configureProcessGroup(cmd)
		cmd.Env = os.Environ()
		for _, entry := range append([]string{"KAFSCALE_ACL_ENABLED=false", "KAFSCALE_PROXY_IDENTITY_KEY_FILE=", "KAFSCALE_PROXY_TLS_CERT_FILE=", "KAFSCALE_PROXY_TLS_KEY_FILE=", "KAFSCALE_PROXY_TLS_CLIENT_CA_FILE=", "KAFSCALE_PROXY_TLS_PRINCIPALS_FILE=", "KAFSCALE_PROXY_LFS_ENABLED=false"}, settings...) {
			key, value, _ := strings.Cut(entry, "=")
			cmd.Env = upsertEnv(cmd.Env, key, value)
		}
		cmd.Stdout, cmd.Stderr = log, log
		if err := cmd.Start(); err != nil {
			log.Close()
			t.Fatal(err)
		}
		t.Cleanup(func() {
			stopBroker(t, cmd)
			log.Close()
			if t.Failed() {
				data, _ := os.ReadFile(path)
				t.Logf("%s logs: %s", component, data)
			}
		})
	}
	start("broker", []string{"KAFSCALE_AUTO_CREATE_TOPICS=false", "KAFSCALE_AUTO_CREATE_PARTITIONS=3", "KAFSCALE_USE_MEMORY_S3=1", "KAFSCALE_BROKER_ADDR=" + brokerAddr, "KAFSCALE_BROKER_HOST=127.0.0.1", "KAFSCALE_BROKER_PORT=" + brokerPort, "KAFSCALE_METRICS_ADDR=" + freeAddr(t), "KAFSCALE_CONTROL_ADDR=" + freeAddr(t), "KAFSCALE_ETCD_ENDPOINTS=" + strings.Join(endpoints, ",")})
	waitForPortWithin(t, brokerAddr, time.Minute)
	start("proxy", []string{"KAFSCALE_PROXY_ADDR=" + proxyAddr, "KAFSCALE_PROXY_BACKENDS=" + brokerAddr, "KAFSCALE_PROXY_ADVERTISED_HOST=127.0.0.1", "KAFSCALE_PROXY_ADVERTISED_PORT=" + proxyPort, "KAFSCALE_PROXY_ETCD_ENDPOINTS=" + strings.Join(endpoints, ","), "KAFSCALE_PROXY_HEALTH_ADDR="})
	waitForPortWithin(t, proxyAddr, time.Minute)

	client, err := kgo.NewClient(kgo.SeedBrokers(proxyAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	for i := range 10 {
		topic := fmt.Sprintf("listed-%d", i)
		if i == 0 {
			topic = "orders"
			listed, err := admin.ListTopics(ctx)
			if err != nil || len(listed) != 0 {
				t.Fatalf("fresh broker topic list: %+v, %v", listed, err)
			}
		}
		// Mirroring tools probe the target before creating it with the source
		// partition count. The probe must not auto-create a one-partition topic.
		probe, err := admin.ListTopics(ctx, topic)
		if err != nil {
			t.Fatal(err)
		}
		if detail, ok := probe[topic]; !ok || !errors.Is(detail.Err, kerr.UnknownTopicOrPartition) {
			t.Fatalf("missing-topic probe: %+v", probe)
		}
		if _, err := admin.CreateTopic(ctx, 3, 1, nil, topic); err != nil {
			t.Fatal(err)
		}
		listed, err := admin.ListTopics(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !listed.Has(topic) {
			t.Fatalf("%s missing from list after create: %v", topic, listed.Names())
		}
		if got := len(listed[topic].Partitions); got != 3 {
			t.Fatalf("%s listed with %d partitions", topic, got)
		}
	}
	for _, tc := range []struct {
		name       string
		partitions int32
		replicas   int16
		want       int32
	}{
		{"default-counts", -1, -1, 3}, {"default-partitions", -1, 1, 3}, {"default-replicas", 2, -1, 2},
	} {
		result, err := admin.CreateTopic(ctx, tc.partitions, tc.replicas, map[string]*string{"retention.ms": kmsg.StringPtr("60000"), "retention.bytes": kmsg.StringPtr("10000"), "segment.bytes": kmsg.StringPtr("1048576")}, tc.name)
		if err != nil || result.NumPartitions != tc.want || result.ReplicationFactor != 1 || result.ID == (kadm.TopicID{}) || len(result.Configs) != 7 || *result.Configs["retention.ms"].Value != "60000" || *result.Configs["compression.type"].Value != "producer" {
			t.Fatalf("default creation: %+v %v", result, err)
		}
		listed, err := admin.ListTopics(ctx, tc.name)
		if err != nil || listed[tc.name].Err != nil || len(listed[tc.name].Partitions) != int(tc.want) || listed[tc.name].ID != result.ID {
			t.Fatalf("created topic metadata: %+v %v", listed, err)
		}
	}
	dry := kmsg.NewPtrCreateTopicsRequest()
	dry.Version, dry.ValidateOnly = 7, true
	dry.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: "validated-defaults", NumPartitions: -1, ReplicationFactor: -1}}
	validated, err := dry.RequestWith(ctx, client)
	if err != nil || len(validated.Topics) != 1 {
		t.Fatalf("validateOnly: %+v %v", validated, err)
	}
	result := validated.Topics[0]
	if result.ErrorCode != 0 || result.NumPartitions != 3 || result.ReplicationFactor != 1 || result.TopicID != [16]byte{} || len(result.Configs) != 7 {
		t.Fatal(result)
	}
	missing, err := admin.ListTopics(ctx, "validated-defaults")
	if err != nil || !errors.Is(missing["validated-defaults"].Err, kerr.UnknownTopicOrPartition) {
		t.Fatalf("validateOnly created a topic: %+v %v", missing, err)
	}

}
