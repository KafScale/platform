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
	"context"
	"errors"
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

func startProxyProcess(t *testing.T, ctx context.Context, settings []string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "proxy.log")
	log, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, "go", "run", filepath.Join(repoRoot(t), "cmd", "proxy"))
	configureProcessGroup(cmd)
	cmd.Env = os.Environ()
	for _, entry := range append([]string{"KAFSCALE_ACL_ENABLED=false", "KAFSCALE_PROXY_IDENTITY_KEY_FILE=", "KAFSCALE_PROXY_TLS_CERT_FILE=", "KAFSCALE_PROXY_TLS_KEY_FILE=", "KAFSCALE_PROXY_TLS_CLIENT_CA_FILE=", "KAFSCALE_PROXY_TLS_PRINCIPALS_FILE=", "KAFSCALE_PROXY_LFS_ENABLED=false", "KAFSCALE_PROXY_HEALTH_ADDR="}, settings...) {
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
			t.Logf("proxy logs: %s", data)
		}
	})
}

func TestProxyIncrementalAlterConfigsE2E(t *testing.T) {
	if os.Getenv("KAFSCALE_E2E") != "1" {
		t.Skip("set KAFSCALE_E2E=1")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	etcd, endpoints := startEmbeddedEtcd(t)
	t.Cleanup(etcd.Close)
	etcdEnv := "KAFSCALE_ETCD_ENDPOINTS=" + strings.Join(endpoints, ",")
	var brokers []string
	for i, id := range []string{"0", "1"} {
		_, _, actual := startBrokerProcess(t, ctx, newBrokerAddresses(t), []string{"KAFSCALE_BROKER_ID=" + id, "KAFSCALE_BROKER_HOST=127.0.0.1", "KAFSCALE_AUTO_CREATE_TOPICS=false", "KAFSCALE_USE_MEMORY_S3=1", etcdEnv}, endpoints, "broker-"+id+".log")
		brokers = append(brokers, actual.kafka)
		waitForPortWithin(t, brokers[i], time.Minute)
	}
	proxyAddr := freeAddr(t)
	_, proxyPort, _ := net.SplitHostPort(proxyAddr)
	startProxyProcess(t, ctx, []string{"KAFSCALE_PROXY_ADDR=" + proxyAddr, "KAFSCALE_PROXY_BACKENDS=" + strings.Join(brokers, ","), "KAFSCALE_PROXY_ADVERTISED_HOST=127.0.0.1", "KAFSCALE_PROXY_ADVERTISED_PORT=" + proxyPort, "KAFSCALE_PROXY_ETCD_ENDPOINTS=" + strings.Join(endpoints, ",")})
	waitForPortWithin(t, proxyAddr, time.Minute)

	client, err := kgo.NewClient(kgo.SeedBrokers(proxyAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	if _, err := admin.CreateTopic(ctx, 1, 1, nil, "configs"); err != nil {
		t.Fatal(err)
	}
	expectOnEveryBroker := func(name, value string, source kmsg.ConfigSource) {
		t.Helper()
		for _, addr := range brokers {
			direct, err := kgo.NewClient(kgo.SeedBrokers(addr))
			if err != nil {
				t.Fatal(err)
			}
			described, err := kadm.NewClient(direct).DescribeTopicConfigs(ctx, "configs")
			direct.Close()
			if err != nil || len(described) != 1 || described[0].Err != nil {
				t.Fatalf("describe on %s: %+v %v", addr, described, err)
			}
			found := false
			for _, config := range described[0].Configs {
				if config.Key == name {
					found = true
					if config.Value == nil || *config.Value != value || config.Source != source {
						t.Fatalf("%s on %s = %v (source %d), want %s (source %d)", name, addr, config.Value, config.Source, value, source)
					}
				}
			}
			if !found {
				t.Fatalf("%s missing on %s", name, addr)
			}
		}
	}
	alter := func(validate bool, configs ...kadm.AlterConfig) kadm.AlterConfigsResponse {
		t.Helper()
		alterFn := admin.AlterTopicConfigs
		if validate {
			alterFn = admin.ValidateAlterTopicConfigs
		}
		responses, err := alterFn(ctx, configs, "configs")
		if err != nil || len(responses) != 1 {
			t.Fatalf("alter: %+v %v", responses, err)
		}
		return responses[0]
	}

	if result := alter(false, kadm.AlterConfig{Op: kadm.SetConfig, Name: "retention.ms", Value: kmsg.StringPtr("60000")}); result.Err != nil {
		t.Fatal(result)
	}
	expectOnEveryBroker("retention.ms", "60000", kmsg.ConfigSourceDynamicTopicConfig)
	if result := alter(true, kadm.AlterConfig{Op: kadm.SetConfig, Name: "retention.bytes", Value: kmsg.StringPtr("5000")}); result.Err != nil {
		t.Fatal(result)
	}
	expectOnEveryBroker("retention.bytes", "-1", kmsg.ConfigSourceDefaultConfig)
	if result := alter(false, kadm.AlterConfig{Op: kadm.DeleteConfig, Name: "retention.ms"}); result.Err != nil {
		t.Fatal(result)
	}
	expectOnEveryBroker("retention.ms", "-1", kmsg.ConfigSourceDefaultConfig)
	for _, config := range []kadm.AlterConfig{
		{Op: kadm.SetConfig, Name: "cleanup.policy", Value: kmsg.StringPtr("compact")},
		{Op: kadm.AppendConfig, Name: "retention.ms", Value: kmsg.StringPtr("1")},
		{Op: kadm.SetConfig, Name: "max.message.bytes", Value: kmsg.StringPtr("1")},
	} {
		if result := alter(false, config); !errors.Is(result.Err, kerr.InvalidConfig) {
			t.Fatalf("op %d %s: %+v", config.Op, config.Name, result)
		}
	}
	if result := alter(false, kadm.AlterConfig{Op: kadm.SetConfig, Name: "cleanup.policy", Value: kmsg.StringPtr("delete")}); result.Err != nil {
		t.Fatal(result)
	}
	expectOnEveryBroker("cleanup.policy", "delete", kmsg.ConfigSourceDefaultConfig)
	brokerResult, err := admin.AlterBrokerConfigs(ctx, []kadm.AlterConfig{{Op: kadm.SetConfig, Name: "kafscale.s3.bucket", Value: kmsg.StringPtr("other")}}, 0)
	if err != nil || len(brokerResult) != 1 || !errors.Is(brokerResult[0].Err, kerr.InvalidConfig) || !strings.Contains(brokerResult[0].ErrMessage, "spec.s3.bucket") {
		t.Fatalf("broker config change: %+v %v", brokerResult, err)
	}

	timestamp := time.UnixMilli(1577836800000)
	record := &kgo.Record{Topic: "configs", Value: []byte("created"), Timestamp: timestamp}
	if err := client.ProduceSync(ctx, record).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if !record.Timestamp.Equal(timestamp) {
		t.Fatalf("produce callback timestamp %s, want the CreateTime %s", record.Timestamp, timestamp)
	}
}
