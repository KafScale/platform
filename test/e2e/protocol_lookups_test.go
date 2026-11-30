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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/pkg/metadata"
	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/KafScale/platform/v2/pkg/storage"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestProxyProtocolLookupsE2E(t *testing.T) {
	if os.Getenv("KAFSCALE_E2E") != "1" {
		t.Skip("set KAFSCALE_E2E=1")
	}
	t.Run("memory", func(t *testing.T) { runProxyProtocolLookups(t, true) })
	t.Run("S3", func(t *testing.T) { requireMinIO(t); runProxyProtocolLookups(t, false) })
}

func runProxyProtocolLookups(t *testing.T, memory bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	etcd, endpoints := startEmbeddedEtcd(t)
	t.Cleanup(etcd.Close)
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

	topic := fmt.Sprintf("times-%d", time.Now().UnixNano())
	s3Config := storage.S3Config{Bucket: envOrDefault("KAFSCALE_S3_BUCKET", "kafscale"), Region: envOrDefault("KAFSCALE_S3_REGION", "us-east-1"), Endpoint: minioEndpoint(), ForcePathStyle: true, AccessKeyID: envOrDefault("KAFSCALE_S3_ACCESS_KEY", "minioadmin"), SecretAccessKey: envOrDefault("KAFSCALE_S3_SECRET_KEY", "minioadmin")}
	var brokers []string
	for id := 0; id < 2; id++ {
		addr := freeAddr(t)
		brokers = append(brokers, addr)
		_, port, _ := net.SplitHostPort(addr)
		start("broker", []string{"KAFSCALE_AUTO_CREATE_TOPICS=false", "KAFSCALE_USE_MEMORY_S3=" + strconv.FormatBool(memory), "KAFSCALE_S3_BUCKET=" + s3Config.Bucket, "KAFSCALE_S3_REGION=" + s3Config.Region, "KAFSCALE_S3_ENDPOINT=" + s3Config.Endpoint, "KAFSCALE_S3_PATH_STYLE=true", "KAFSCALE_S3_ACCESS_KEY=" + s3Config.AccessKeyID, "KAFSCALE_S3_SECRET_KEY=" + s3Config.SecretAccessKey, fmt.Sprintf("KAFSCALE_BROKER_ID=%d", id), "KAFSCALE_BROKER_ADDR=" + addr, "KAFSCALE_BROKER_HOST=127.0.0.1", "KAFSCALE_BROKER_PORT=" + port, "KAFSCALE_METRICS_ADDR=" + freeAddr(t), "KAFSCALE_CONTROL_ADDR=" + freeAddr(t), "KAFSCALE_ETCD_ENDPOINTS=" + strings.Join(endpoints, ",")})
		waitForPortWithin(t, addr, time.Minute)
	}
	// In a deployment the operator publishes this cluster-wide broker list.
	snapshot := metadata.ClusterMetadata{}
	for id, addr := range brokers {
		host, portText, _ := net.SplitHostPort(addr)
		port, _ := strconv.Atoi(portText)
		snapshot.Brokers = append(snapshot.Brokers, protocol.MetadataBroker{NodeID: int32(id), Host: host, Port: int32(port)})
	}
	etcdClient, err := clientv3.New(clientv3.Config{Endpoints: endpoints, DialTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	_, err = etcdClient.Put(ctx, "/kafscale/metadata/snapshot", string(data))
	_ = etcdClient.Close()
	if err != nil {
		t.Fatal(err)
	}
	proxyAddr := freeAddr(t)
	_, proxyPort, _ := net.SplitHostPort(proxyAddr)
	start("proxy", []string{"KAFSCALE_PROXY_ADDR=" + proxyAddr, "KAFSCALE_PROXY_BACKENDS=" + strings.Join(brokers, ","), "KAFSCALE_PROXY_ADVERTISED_HOST=127.0.0.1", "KAFSCALE_PROXY_ADVERTISED_PORT=" + proxyPort, "KAFSCALE_PROXY_ETCD_ENDPOINTS=" + strings.Join(endpoints, ","), "KAFSCALE_PROXY_HEALTH_ADDR="})
	waitForPortWithin(t, proxyAddr, time.Minute)
	client, err := kgo.NewClient(kgo.SeedBrokers(proxyAddr), kgo.DisableIdempotentWrite(), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.ProducerBatchCompression(kgo.GzipCompression()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := kadm.NewClient(client).CreateTopic(ctx, 4, 1, nil, topic); err != nil {
		t.Fatal(err)
	}
	first := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
	var records []*kgo.Record
	for partition := int32(0); partition < 4; partition++ {
		for i := 0; i < 3; i++ {
			records = append(records, &kgo.Record{Topic: topic, Partition: partition, Timestamp: first.Add(time.Duration(i) * time.Second), Value: []byte(strings.Repeat("timestamp-value", 100))})
		}
	}
	if err := client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if !memory {
		s3, err := storage.NewS3Client(ctx, s3Config)
		if err != nil {
			t.Fatal(err)
		}
		objects, err := s3.ListSegments(ctx, envOrDefault("KAFSCALE_S3_NAMESPACE", "default")+"/"+topic)
		if err != nil {
			t.Fatal(err)
		}
		indexes := 0
		for _, object := range objects {
			if !strings.HasSuffix(object.Key, ".index") {
				continue
			}
			data, err := s3.DownloadIndex(ctx, object.Key)
			if err != nil || !bytes.Contains(data, []byte("TIDX")) {
				t.Fatalf("S3 time index missing in %s: %v", object.Key, err)
			}
			indexes++
		}
		if indexes < 4 {
			t.Fatalf("expected persisted indexes for all partitions, found %d", indexes)
		}
	}
	for _, tc := range []struct{ target, offset, timestamp int64 }{
		{0, 0, first.UnixMilli()}, {first.UnixMilli(), 0, first.UnixMilli()},
		{first.UnixMilli() + 500, 1, first.UnixMilli() + 1000}, {first.UnixMilli() + 2001, -1, -1},
		{4102444800000, -1, -1},
	} {
		req := kmsg.NewPtrListOffsetsRequest()
		req.Version = 4
		topic := kmsg.ListOffsetsRequestTopic{Topic: topic}
		for partition := int32(0); partition < 4; partition++ {
			topic.Partitions = append(topic.Partitions, kmsg.ListOffsetsRequestTopicPartition{Partition: partition, Timestamp: tc.target, CurrentLeaderEpoch: -1})
		}
		req.Topics = []kmsg.ListOffsetsRequestTopic{topic}
		response, err := req.RequestWith(ctx, client)
		if err != nil {
			t.Fatal(err)
		}
		if len(response.Topics) != 1 || len(response.Topics[0].Partitions) != 4 {
			t.Fatal(response)
		}
		for _, partition := range response.Topics[0].Partitions {
			if partition.ErrorCode != 0 || partition.Offset != tc.offset || partition.Timestamp != tc.timestamp {
				t.Fatalf("target %d: %+v", tc.target, partition)
			}
		}
	}
	// New connections exercise backend selection repeatedly. The resources in
	// each request also span both physical brokers and a topic.
	for i := 0; i < 6; i++ {
		conn, err := net.DialTimeout("tcp", proxyAddr, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		func() {
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
			req := kmsg.NewPtrDescribeConfigsRequest()
			req.Version = 4
			for _, id := range []string{"0", "1", "99"} {
				req.Resources = append(req.Resources, kmsg.DescribeConfigsRequestResource{ResourceType: kmsg.ConfigResourceTypeBroker, ResourceName: id, ConfigNames: []string{"broker.id"}})
			}
			req.Resources = append(req.Resources, kmsg.DescribeConfigsRequestResource{ResourceType: kmsg.ConfigResourceTypeTopic, ResourceName: topic, ConfigNames: []string{"retention.ms"}})
			payload := kmsg.NewRequestFormatter().AppendRequest(nil, req, int32(i))
			if _, err := conn.Write(payload); err != nil {
				t.Fatal(err)
			}
			frame, err := protocol.ReadFrame(conn)
			if err != nil {
				t.Fatal(err)
			}
			body, ok := protocol.SkipResponseHeader(req.Key(), 4, frame.Payload)
			if !ok {
				t.Fatal("invalid response header")
			}
			resp := kmsg.NewPtrDescribeConfigsResponse()
			resp.SetVersion(4)
			if err := resp.ReadFrom(body); err != nil {
				t.Fatal(err)
			}
			if len(resp.Resources) != 4 {
				t.Fatal(resp)
			}
			for j, resource := range resp.Resources {
				if j < 2 {
					if resource.ErrorCode != 0 || len(resource.Configs) != 1 || resource.Configs[0].Value == nil || *resource.Configs[0].Value != fmt.Sprint(j) {
						t.Fatalf("broker config: %+v, message: %v", resource, resource.ErrorMessage)
					}
				} else if j == 2 {
					if resource.ErrorCode != protocol.INVALID_REQUEST || len(resource.Configs) != 0 {
						t.Fatalf("unknown broker: %+v", resource)
					}
				} else if resource.ErrorCode != 0 {
					t.Fatalf("topic config: %+v", resource)
				}
			}
		}()
	}
}
