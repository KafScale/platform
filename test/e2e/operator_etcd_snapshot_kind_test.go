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

//go:build e2e

package e2e

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	kindEnvEnable = "KAFSCALE_E2E_KIND"
	kindNamespace = "kafscale-e2e"
)

func TestOperatorEtcdSnapshotKindE2E(t *testing.T) {
	if !parseBoolEnv("KAFSCALE_E2E") || !parseBoolEnv(kindEnvEnable) {
		t.Skipf("set KAFSCALE_E2E=1 and %s=1 to run kind integration test", kindEnvEnable)
	}

	requireBinaries(t, "docker", "kind", "kubectl", "helm")
	if _, err := kindKubeProxyMode(); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	clusterName := envOrDefault("KAFSCALE_KIND_CLUSTER", "kafscale-e2e")
	created := false
	if os.Getenv("KAFSCALE_KIND_CLUSTER") == "" {
		if parseBoolEnv("KAFSCALE_KIND_RECREATE") && kindClusterExists(ctx, clusterName) {
			deleteKindCluster(t, ctx, clusterName)
		}
		if !kindClusterExists(ctx, clusterName) {
			createKindCluster(t, ctx, clusterName)
			created = true
		}
	}
	ensureKindKubeconfig(t, ctx, clusterName)
	waitForKubeAPI(t, ctx, 5*time.Minute)
	waitForNodesReady(t, ctx, 2*time.Minute)
	t.Run("proxy-tls-admission", func(t *testing.T) {
		floorImage := envOrDefault("KAFSCALE_OPERATOR_IMAGE", "ghcr.io/kafscale/kafscale-operator:dev")
		requireImage(t, ctx, floorImage)
		loadImage(t, ctx, clusterName, floorImage)
		testProxyTLSHelmAdmission(t, ctx, floorImage)
	})
	t.Cleanup(func() {
		if created {
			_ = execCommand(ctx, "kind", "delete", "cluster", "--name", clusterName)
		}
	})

	minioImage := envOrDefault("KAFSCALE_MINIO_IMAGE", "kafscale-minio:local")
	requireImage(t, ctx, minioImage)
	loadImage(t, ctx, clusterName, minioImage)
	ensureNamespace(t, ctx, kindNamespace)
	applyMinio(t, ctx, kindNamespace, minioImage)
	waitForRollout(t, ctx, kindNamespace, "deployment/minio", 2*time.Minute)

	brokerImage := envOrDefault("KAFSCALE_BROKER_IMAGE", "ghcr.io/kafscale/kafscale-broker:dev")
	operatorImage := envOrDefault("KAFSCALE_OPERATOR_IMAGE", "ghcr.io/kafscale/kafscale-operator:dev")
	consoleImage := envOrDefault("KAFSCALE_CONSOLE_IMAGE", "ghcr.io/kafscale/kafscale-console:dev")
	e2eClientImage := envOrDefault("KAFSCALE_E2E_CLIENT_IMAGE", "ghcr.io/kafscale/kafscale-e2e-client:dev")
	etcdToolsImage := envOrDefault("KAFSCALE_ETCD_TOOLS_IMAGE", "ghcr.io/kafscale/kafscale-etcd-tools:dev")

	requireImage(t, ctx, brokerImage)
	requireImage(t, ctx, operatorImage)
	requireImage(t, ctx, consoleImage)
	requireImage(t, ctx, e2eClientImage)
	requireImage(t, ctx, etcdToolsImage)
	loadImage(t, ctx, clusterName, brokerImage)
	loadImage(t, ctx, clusterName, operatorImage)
	loadImage(t, ctx, clusterName, consoleImage)
	loadImage(t, ctx, clusterName, e2eClientImage)
	loadImage(t, ctx, clusterName, etcdToolsImage)

	chartPath := filepath.Join(repoRoot(t), "deploy", "helm", "kafscale")
	operatorRepo, operatorTag := splitImage(operatorImage)
	consoleRepo, consoleTag := splitImage(consoleImage)
	brokerRepo, brokerTag := splitImage(brokerImage)
	etcdToolsRepo, etcdToolsTag := splitImage(etcdToolsImage)
	consoleUser := "snapshot-e2e"
	consolePassword := fmt.Sprintf("snapshot-e2e-%d", time.Now().UnixNano())

	runCmdGetOutput(t, ctx, "helm", "upgrade", "--install", "kafscale", chartPath,
		"--namespace", kindNamespace,
		"--create-namespace",
		"--disable-openapi-validation",
		"--set", fmt.Sprintf("operator.image.repository=%s", operatorRepo),
		"--set", fmt.Sprintf("operator.image.tag=%s", operatorTag),
		"--set", fmt.Sprintf("console.image.repository=%s", consoleRepo),
		"--set", fmt.Sprintf("console.image.tag=%s", consoleTag),
		"--set", fmt.Sprintf("operator.brokerImage.repository=%s", brokerRepo),
		"--set", fmt.Sprintf("operator.brokerImage.tag=%s", brokerTag),
		"--set", fmt.Sprintf("operator.etcdSnapshotEtcdctlImage.repository=%s", etcdToolsRepo),
		"--set", fmt.Sprintf("operator.etcdSnapshotEtcdctlImage.tag=%s", etcdToolsTag),
		"--set", "operator.replicaCount=2",
		"--set", "console.auth.username="+consoleUser,
		"--set-string", "console.auth.password="+consolePassword,
		"--set", "operator.etcdEndpoints[0]=",
	)
	waitForCRDs(t, ctx, 2*time.Minute)

	operatorDeployment := getComponentDeployment(t, ctx, kindNamespace, "operator")
	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "set", "env", "deployment/"+operatorDeployment,
		"BROKER_IMAGE="+brokerImage,
		"KAFSCALE_OPERATOR_ETCD_ENDPOINTS=",
		"KAFSCALE_OPERATOR_ETCD_SNAPSHOT_ETCDCTL_IMAGE="+etcdToolsImage,
		"KAFSCALE_OPERATOR_ETCD_SNAPSHOT_CREATE_BUCKET=1",
		"KAFSCALE_OPERATOR_ETCD_SNAPSHOT_PROTECT_BUCKET=1",
		"KAFSCALE_OPERATOR_ETCD_SNAPSHOT_S3_ENDPOINT=http://minio."+kindNamespace+".svc.cluster.local:9000",
	)
	waitForDeploymentEnvValue(t, ctx, kindNamespace, operatorDeployment, "KAFSCALE_OPERATOR_ETCD_SNAPSHOT_ETCDCTL_IMAGE", etcdToolsImage, 2*time.Minute)
	waitForDeploymentReadyByLabel(t, ctx, kindNamespace, "app.kubernetes.io/component=operator", 2*time.Minute)

	applyS3Secret(t, ctx, kindNamespace)
	applyClusterManifest(t, ctx, kindNamespace, 3)
	if err := waitForResource(t, ctx, kindNamespace, "statefulset", "kafscale-etcd", 2*time.Minute); err != nil {
		dumpKindDebug(t, ctx, kindNamespace, operatorDeployment)
		t.Fatalf("timeout waiting for statefulset/kafscale-etcd: %v", err)
	}
	etcdReplicas := getStatefulSetReplicas(t, ctx, kindNamespace, "kafscale-etcd")
	waitForStatefulSetPodsReady(t, ctx, kindNamespace, "kafscale-etcd", etcdReplicas, 2*time.Minute)
	waitForReadyPods(t, ctx, kindNamespace, etcdMemberPodSelector(), 2*time.Minute)
	waitForServiceEndpoints(t, ctx, kindNamespace, "kafscale-etcd-client", 2*time.Minute)
	t.Log("waiting for etcd client port to accept connections")
	if err := runPortCheckPod(t, ctx, kindNamespace, e2eClientImage, "kafscale-etcd-client."+kindNamespace+".svc.cluster.local", []int{2379}); err != nil {
		t.Fatalf("etcd client port sanity: %v", err)
	}

	if err := waitForResource(t, ctx, kindNamespace, "cronjob", "kafscale-etcd-snapshot", 2*time.Minute); err != nil {
		dumpKindDebug(t, ctx, kindNamespace, operatorDeployment)
		t.Fatalf("timeout waiting for cronjob/kafscale-etcd-snapshot: %v", err)
	}
	waitForCondition(t, ctx, kindNamespace, "kafscalecluster/kafscale", "EtcdSnapshotAccess", "True", 2*time.Minute)

	if err := waitForResource(t, ctx, kindNamespace, "statefulset", "kafscale-broker", 2*time.Minute); err != nil {
		dumpKindDebug(t, ctx, kindNamespace, operatorDeployment)
		t.Fatalf("timeout waiting for statefulset/kafscale-broker: %v", err)
	}
	if err := waitForResource(t, ctx, kindNamespace, "service", "kafscale-broker-headless", 2*time.Minute); err != nil {
		dumpKindDebug(t, ctx, kindNamespace, operatorDeployment)
		t.Fatalf("timeout waiting for service/kafscale-broker-headless: %v", err)
	}
	waitForReadyPods(t, ctx, kindNamespace, "app=kafscale-broker", 2*time.Minute)
	waitForServiceEndpoints(t, ctx, kindNamespace, "kafscale-broker", 2*time.Minute)
	t.Log("testing broker port sanity (9092/9093 reachable via service DNS)")
	if err := runPortCheckPod(t, ctx, kindNamespace, e2eClientImage, "kafscale-broker."+kindNamespace+".svc.cluster.local", []int{9092, 9093}); err != nil {
		t.Fatalf("broker port sanity: %v", err)
	}
	waitForStatefulSetReadyByName(t, ctx, kindNamespace, "kafscale-broker", 2*time.Minute)
	t.Log("testing internal produce via e2e client")
	cliTopic := fmt.Sprintf("cli-%08x", rand.Uint32())
	if err := produceAfterReadiness(ctx, func(ctx context.Context) error {
		return waitForOperatorBackends(ctx, runCmdWithOutputErr, kindNamespace, "kafscale", getStatefulSetReplicas(t, ctx, kindNamespace, "kafscale-etcd"), 2*time.Minute)
	}, func(ctx context.Context) error {
		err := runE2EClient(t, ctx, kindNamespace, e2eClientImage, "produce", "kafscale-broker."+kindNamespace+".svc.cluster.local:9092", cliTopic, 1, 40)
		if err != nil {
			t.Logf("startup produce attempt failed: %v", err)
		}
		return err
	}); err != nil {
		dumpKindDebug(t, ctx, kindNamespace, operatorDeployment)
		t.Fatalf("internal produce failed: %v", err)
	}

	restoreTopic := fmt.Sprintf("restore-%08x", rand.Uint32())
	applyTopicManifest(t, ctx, kindNamespace, restoreTopic, 1)
	waitForEtcdSnapshotContains(t, ctx, kindNamespace, restoreTopic, 2*time.Minute)

	externalPort := findFreePort(t)
	t.Log("scaling brokers to 1 for external access test")
	patchClusterReplicas(t, ctx, kindNamespace, "kafscale", 1)
	// Lowering the CR minimum does not remove brokers. This test has no
	// metrics server, so emulate the HPA's scale-subresource update explicitly.
	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "wait", "hpa/kafscale-broker", "--for=jsonpath={.spec.minReplicas}=1", "--timeout=2m")
	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "scale", "statefulset/kafscale-broker", "--replicas=1")
	if err := waitForBrokerReplicas(ctx, runCmdWithStdoutErr, kindNamespace, "kafscale", 1, 2*time.Minute); err != nil {
		t.Fatal(err)
	}
	t.Logf("testing external access via port-forward (advertised 127.0.0.1:%d)", externalPort)
	patchClusterAdvertisedEndpoint(t, ctx, kindNamespace, "kafscale", "127.0.0.1", externalPort)
	if err := waitForSingleBrokerEndpoint(ctx, func() []byte { return getEtcdSnapshot(t, ctx, kindNamespace) }, "127.0.0.1", int32(externalPort), 2*time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := waitForBrokerReplicas(ctx, runCmdWithStdoutErr, kindNamespace, "kafscale", 1, 2*time.Minute); err != nil {
		t.Fatal(err)
	}
	waitForServiceEndpoints(t, ctx, kindNamespace, "kafscale-broker", 2*time.Minute)
	t.Log("waiting for broker service ports after advertised endpoint update")
	if err := runPortCheckPod(t, ctx, kindNamespace, e2eClientImage, "kafscale-broker."+kindNamespace+".svc.cluster.local", []int{9092, 9093}); err != nil {
		t.Fatalf("broker port sanity after update: %v", err)
	}
	portForwardCtx, portForwardCancel := context.WithCancel(ctx)
	portForward := startPortForward(t, portForwardCtx, kindNamespace, "svc/kafscale-broker", externalPort, 9092)
	t.Cleanup(func() {
		portForwardCancel()
		_ = portForward.Wait()
	})
	waitForLocalPort(t, fmt.Sprintf("127.0.0.1:%d", externalPort), 5*time.Second)
	t.Log("external access: running host e2e client")
	if err := runHostE2EClient(t, ctx, fmt.Sprintf("127.0.0.1:%d", externalPort), fmt.Sprintf("external-%08x", rand.Uint32()), 3); err != nil {
		dumpKindDebug(t, ctx, kindNamespace, operatorDeployment)
		t.Fatalf("external access check failed: %v", err)
	}
	t.Log("external access: host e2e client finished")
	internalHost := fmt.Sprintf("kafscale-broker.%s.svc.cluster.local", kindNamespace)
	patchClusterAdvertisedEndpoint(t, ctx, kindNamespace, "kafscale", internalHost, 9092)
	patchClusterReplicas(t, ctx, kindNamespace, "kafscale", 3)
	if err := waitForBrokerReplicas(ctx, runCmdWithStdoutErr, kindNamespace, "kafscale", 3, 2*time.Minute); err != nil {
		t.Fatal(err)
	}
	waitForServiceEndpoints(t, ctx, kindNamespace, "kafscale-broker", 2*time.Minute)

	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "delete", "job", "etcd-snapshot-manual", "--ignore-not-found=true")
	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "create", "job", "etcd-snapshot-manual", "--from=cronjob/kafscale-etcd-snapshot")
	waitForJobComplete(t, ctx, kindNamespace, "etcd-snapshot-manual", 2*time.Minute)

	listing := listSnapshotObjects(t, ctx, kindNamespace)
	t.Logf("minio snapshot objects:\n%s", string(listing))
	if !bytes.Contains(listing, []byte(".db")) {
		t.Fatalf("expected snapshot .db object in minio, got:\n%s", string(listing))
	}
	if !bytes.Contains(listing, []byte(".sha256")) {
		t.Fatalf("expected snapshot .db.sha256 object in minio, got:\n%s", string(listing))
	}

	t.Log("testing etcd restore from snapshot")
	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "scale", "deployment/"+operatorDeployment, "--replicas=0")
	waitForDeploymentReplicas(t, ctx, kindNamespace, operatorDeployment, 0, 2*time.Minute)
	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "delete", "job", "etcd-snapshot-manual", "--ignore-not-found=true")
	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "scale", "statefulset/kafscale-etcd", "--replicas=0")
	waitForStatefulSetReplicas(t, ctx, kindNamespace, "kafscale-etcd", 0, 180*time.Second)
	t.Log("checking that brokers become NotReady while etcd is unavailable")
	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "wait", "--for=condition=Ready=false", "pods", "-l", "app=kafscale-broker,cluster=kafscale", "--timeout=30s")
	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "delete", "pvc", "-l", "app=kafscale-etcd,cluster=kafscale", "--ignore-not-found=true")
	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "scale", "statefulset/kafscale-etcd", "--replicas=3")
	waitForStatefulSetPodsReady(t, ctx, kindNamespace, "kafscale-etcd", getStatefulSetReplicas(t, ctx, kindNamespace, "kafscale-etcd"), 2*time.Minute)
	waitForServiceEndpoints(t, ctx, kindNamespace, "kafscale-etcd-client", 2*time.Minute)
	waitForEtcdSnapshotContains(t, ctx, kindNamespace, restoreTopic, 2*time.Minute)
	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "scale", "deployment/"+operatorDeployment, "--replicas=2")
	waitForDeploymentReadyByLabel(t, ctx, kindNamespace, "app.kubernetes.io/component=operator", 2*time.Minute)

	waitForStatefulSetReadyByName(t, ctx, kindNamespace, "kafscale-broker", 2*time.Minute)
	if err := waitForOperatorBackends(ctx, runCmdWithOutputErr, kindNamespace, "kafscale", getStatefulSetReplicas(t, ctx, kindNamespace, "kafscale-etcd"), 2*time.Minute); err != nil {
		t.Fatal(err)
	}

	t.Log("testing broker restart durability: produce before restart, consume after restart")
	brokerAddr := fmt.Sprintf("kafscale-broker.%s.svc.cluster.local:9092", kindNamespace)
	topic := fmt.Sprintf("restart-%08x", rand.Uint32())
	messageCount := 5
	if err := runE2EClient(t, ctx, kindNamespace, e2eClientImage, "produce", brokerAddr, topic, messageCount, 40); err != nil {
		t.Fatalf("produce before restart: %v", err)
	}
	time.Sleep(600 * time.Millisecond)
	if err := runE2EClient(t, ctx, kindNamespace, e2eClientImage, "produce", brokerAddr, topic, 1, 40); err != nil {
		t.Fatalf("produce flush trigger: %v", err)
	}
	messageCount++
	waitForTopicSegments(t, ctx, kindNamespace, topic, 2*time.Minute)

	brokerPod := getPodByLabel(t, ctx, kindNamespace, "app=kafscale-broker")
	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "delete", "pod", brokerPod)
	waitForStatefulSetReadyByName(t, ctx, kindNamespace, "kafscale-broker", 2*time.Minute)
	waitForStatefulSetPodsReady(t, ctx, kindNamespace, "kafscale-etcd", getStatefulSetReplicas(t, ctx, kindNamespace, "kafscale-etcd"), 2*time.Minute)

	time.Sleep(1 * time.Second)
	if err := runE2EClient(t, ctx, kindNamespace, e2eClientImage, "consume", brokerAddr, topic, messageCount, 60); err != nil {
		t.Fatalf("consume after restart: %v", err)
	}

	t.Log("testing S3 outage handling: stop MinIO, assert produce fails, recover on restart")
	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "scale", "deployment/minio", "--replicas=0")
	waitForPodDeletion(t, ctx, kindNamespace, "app=minio", 90*time.Second)
	outageTopic := fmt.Sprintf("s3-outage-%08x", rand.Uint32())
	if err := runE2EClientExpectFailure(t, ctx, kindNamespace, e2eClientImage, "produce", brokerAddr, outageTopic, 1, 30); err != nil {
		t.Fatalf("expected produce to fail during S3 outage: %v", err)
	}
	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "scale", "deployment/minio", "--replicas=1")
	waitForDeploymentAvailable(t, ctx, kindNamespace, "deployment/minio", 2*time.Minute)
	waitForServiceEndpoints(t, ctx, kindNamespace, "minio", 2*time.Minute)
	touchClusterAnnotation(t, ctx, kindNamespace, "kafscale")
	waitForConditionStatus(t, ctx, kindNamespace, "kafscalecluster/kafscale", "EtcdSnapshotAccess", "True", 3*time.Minute)

	consoleDeployment := getComponentDeployment(t, ctx, kindNamespace, "console")
	waitForRollout(t, ctx, kindNamespace, "deployment/"+consoleDeployment, 2*time.Minute)
	consoleAddr := freeAddr(t)
	_, consolePortText, err := net.SplitHostPort(consoleAddr)
	if err != nil {
		t.Fatal(err)
	}
	consolePort, err := strconv.Atoi(consolePortText)
	if err != nil {
		t.Fatal(err)
	}
	consoleForwardCtx, consoleForwardCancel := context.WithCancel(ctx)
	consoleForward := startPortForward(t, consoleForwardCtx, kindNamespace, "deployment/"+consoleDeployment, consolePort, 8080)
	defer func() { consoleForwardCancel(); _ = consoleForward.Wait() }()
	waitForLocalPort(t, consoleAddr, 10*time.Second)
	consoleURL := "http://" + consoleAddr
	consoleSession := loginConsole(t, consoleURL, consoleUser, consolePassword)
	assertConsoleSnapshotMetrics(t, ctx, consoleURL, consoleSession)
	metricsAddr := fmt.Sprintf("kafscale-broker.%s.svc.cluster.local:9093", kindNamespace)
	if err := runE2EMetricsProbe(t, ctx, kindNamespace, e2eClientImage, metricsAddr, 90); err != nil {
		t.Fatalf("expected broker S3 health to recover after MinIO restart: %v", err)
	}
	if err := runE2EClient(t, ctx, kindNamespace, e2eClientImage, "produce", brokerAddr, outageTopic, 1, 60); err != nil {
		t.Fatalf("expected produce to recover after S3 outage: %v", err)
	}

	t.Log("testing operator HA: deleting leader pod and waiting for rollout")
	operatorPod := getPodByLabel(t, ctx, kindNamespace, "app.kubernetes.io/component=operator")
	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "delete", "pod", operatorPod)
	waitForRollout(t, ctx, kindNamespace, "deployment/"+operatorDeployment, 2*time.Minute)

	operatorPod = getPodByLabel(t, ctx, kindNamespace, "app.kubernetes.io/component=operator")
	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "delete", "pod", operatorPod)
	waitForRollout(t, ctx, kindNamespace, "deployment/"+operatorDeployment, 2*time.Minute)
	waitForConditionStatus(t, ctx, kindNamespace, "kafscalecluster/kafscale", "EtcdSnapshotAccess", "True", 2*time.Minute)
	assertConsoleSnapshotMetrics(t, ctx, consoleURL, consoleSession)

	t.Log("testing etcd HA: deleting one member and waiting for ready")
	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "delete", "pod", "kafscale-etcd-0")
	waitForStatefulSetPodsReady(t, ctx, kindNamespace, "kafscale-etcd", getStatefulSetReplicas(t, ctx, kindNamespace, "kafscale-etcd"), 180*time.Second)

	t.Log("testing etcd member loss: snapshots still run after member delete")
	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "delete", "job", "etcd-snapshot-manual", "--ignore-not-found=true")
	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "create", "job", "etcd-snapshot-manual", "--from=cronjob/kafscale-etcd-snapshot")
	waitForJobComplete(t, ctx, kindNamespace, "etcd-snapshot-manual", 2*time.Minute)

	t.Log("testing snapshot status conditions: force failure and confirm EtcdSnapshotAccess=False")
	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "scale", "deployment/minio", "--replicas=0")
	waitForPodDeletion(t, ctx, kindNamespace, "app=minio", 90*time.Second)
	touchClusterAnnotation(t, ctx, kindNamespace, "kafscale")
	waitForConditionStatus(t, ctx, kindNamespace, "kafscalecluster/kafscale", "EtcdSnapshotAccess", "False", 2*time.Minute)

	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "scale", "deployment/minio", "--replicas=1")
	waitForDeploymentAvailable(t, ctx, kindNamespace, "deployment/minio", 2*time.Minute)
	waitForServiceEndpoints(t, ctx, kindNamespace, "minio", 2*time.Minute)
	touchClusterAnnotation(t, ctx, kindNamespace, "kafscale")
	waitForConditionStatus(t, ctx, kindNamespace, "kafscalecluster/kafscale", "EtcdSnapshotAccess", "True", 3*time.Minute)

	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "delete", "job", "etcd-snapshot-manual", "--ignore-not-found=true")
	runCmdGetOutput(t, ctx, "kubectl", "-n", kindNamespace, "create", "job", "etcd-snapshot-manual", "--from=cronjob/kafscale-etcd-snapshot")
	waitForJobComplete(t, ctx, kindNamespace, "etcd-snapshot-manual", 2*time.Minute)

	postFailoverListing := listSnapshotObjects(t, ctx, kindNamespace)
	t.Logf("minio snapshot objects after failover:\n%s", string(postFailoverListing))
	if !bytes.Contains(postFailoverListing, []byte(".db")) {
		t.Fatalf("expected snapshot .db object in minio after failover, got:\n%s", string(postFailoverListing))
	}
	if !bytes.Contains(postFailoverListing, []byte(".sha256")) {
		t.Fatalf("expected snapshot .db.sha256 object in minio after failover, got:\n%s", string(postFailoverListing))
	}
}

func assertConsoleSnapshotMetrics(t *testing.T, ctx context.Context, baseURL string, session *http.Cookie) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/ui/api/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.AddCookie(session)
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("console metrics returned %s", response.Status)
	}
	scanner := bufio.NewScanner(response.Body)
	for scanner.Scan() {
		if !strings.HasPrefix(scanner.Text(), "data: ") {
			continue
		}
		var event struct{ Metrics map[string]json.RawMessage }
		if err := json.Unmarshal([]byte(strings.TrimPrefix(scanner.Text(), "data: ")), &event); err != nil {
			t.Fatal(err)
		}
		if _, ok := event.Metrics["etcd_snapshot_age_s"]; !ok {
			t.Fatalf("console did not discover snapshot metrics from two operator replicas: %s", scanner.Text())
		}
		return
	}
	t.Fatalf("console metrics stream ended without a sample: %v", scanner.Err())
}

func requireBinaries(t *testing.T, names ...string) {
	t.Helper()
	for _, name := range names {
		if _, err := exec.LookPath(name); err != nil {
			t.Fatalf("%s not found in PATH", name)
		}
	}
}

func execCommand(ctx context.Context, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	applyKubeconfigEnv(cmd)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func ensureKindKubeconfig(t *testing.T, ctx context.Context, clusterName string) {
	t.Helper()
	cfg := runCmdGetOutput(t, ctx, "kind", "get", "kubeconfig", "--name", clusterName)
	tmp, err := os.CreateTemp("", "kafscale-kind-kubeconfig-")
	if err != nil {
		t.Fatalf("create temp kubeconfig: %v", err)
	}
	if _, err := tmp.Write(cfg); err != nil {
		_ = tmp.Close()
		t.Fatalf("write kubeconfig: %v", err)
	}
	if err := tmp.Close(); err != nil {
		t.Fatalf("close kubeconfig: %v", err)
	}
	t.Setenv("KUBECONFIG", tmp.Name())
	t.Setenv("KAFSCALE_E2E_KUBECONFIG", tmp.Name())
}

func waitForKubeAPI(t *testing.T, ctx context.Context, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr string
	for {
		cmd := exec.CommandContext(ctx, "kubectl", "get", "--raw=/readyz", "--request-timeout=5s")
		applyKubeconfigEnv(cmd)
		var buf bytes.Buffer
		cmd.Stdout = &buf
		cmd.Stderr = &buf
		if err := cmd.Run(); err == nil && strings.Contains(buf.String(), "ok") {
			return
		}
		lastErr = strings.TrimSpace(buf.String())
		if time.Now().After(deadline) {
			if lastErr != "" {
				t.Fatalf("timeout waiting for kube api to be ready: %s", lastErr)
			}
			t.Fatalf("timeout waiting for kube api to be ready")
		}
		time.Sleep(2 * time.Second)
	}
}

func waitForNodesReady(t *testing.T, ctx context.Context, timeout time.Duration) {
	t.Helper()
	runCmdGetOutput(t, ctx, "kubectl", "wait", "--for=condition=Ready", "node", "--all", "--timeout="+timeout.String())
}

func waitForCRDs(t *testing.T, ctx context.Context, timeout time.Duration) {
	t.Helper()
	runCmdGetOutput(t, ctx, "kubectl", "wait", "--for=condition=Established", "crd/kafscaleclusters.kafscale.io", "--timeout="+timeout.String())
	runCmdGetOutput(t, ctx, "kubectl", "wait", "--for=condition=Established", "crd/kafscaletopics.kafscale.io", "--timeout="+timeout.String())
}

func waitForReadyPods(t *testing.T, ctx context.Context, namespace, selector string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		out, err := runCmdWithOutputErr(ctx, "kubectl", "-n", namespace, "get", "pods", "-l", selector, "-o", "name")
		if err != nil {
			if strings.Contains(string(out), "cannot list resource \"pods\"") || strings.Contains(string(out), "forbidden") {
				if waitForControllerReadyByLabel(t, ctx, namespace, selector, timeout) {
					return
				}
				t.Fatalf("pods list forbidden and no controller ready for selector %s\n%s", selector, truncateOutput(string(out)))
			}
			time.Sleep(2 * time.Second)
			continue
		}
		if strings.TrimSpace(string(out)) == "" {
			time.Sleep(2 * time.Second)
			continue
		}
		waitOut, err := runCmdWithOutputErr(ctx, "kubectl", "-n", namespace, "wait", "--for=condition=ready", "pod", "-l", selector, "--timeout="+timeout.String())
		if err == nil {
			return
		}
		if strings.Contains(string(waitOut), "NotFound") && strings.Contains(string(waitOut), "pods") {
			time.Sleep(2 * time.Second)
			continue
		}
		if strings.Contains(string(waitOut), "timed out waiting for the condition on pods/") && strings.Contains(selector, "app=kafscale-broker") {
			waitForStatefulSetReadyByName(t, ctx, namespace, "kafscale-broker", timeout)
			return
		}
		if strings.Contains(string(waitOut), "cannot list resource \"pods\"") || strings.Contains(string(waitOut), "forbidden") {
			if waitForControllerReadyByLabel(t, ctx, namespace, selector, timeout) {
				return
			}
			t.Fatalf("pods list forbidden and no controller ready for selector %s\n%s", selector, truncateOutput(string(waitOut)))
		}
		t.Fatalf("kubectl wait failed for selector %s: %v\n%s", selector, err, truncateOutput(string(waitOut)))
	}
	t.Fatalf("timed out waiting for pods with selector %s to appear", selector)
}

func waitForControllerReadyByLabel(t *testing.T, ctx context.Context, namespace, selector string, timeout time.Duration) bool {
	t.Helper()
	switch {
	case strings.Contains(selector, "app=kafscale-etcd"):
		waitForStatefulSetReadyByName(t, ctx, namespace, "kafscale-etcd", timeout)
		return true
	case strings.Contains(selector, "app=kafscale-broker"):
		waitForStatefulSetReadyByName(t, ctx, namespace, "kafscale-broker", timeout)
		return true
	case strings.Contains(selector, "app=minio"),
		strings.Contains(selector, "app.kubernetes.io/component=operator"),
		strings.Contains(selector, "app.kubernetes.io/component=console"):
		waitForDeploymentReadyByLabel(t, ctx, namespace, selector, timeout)
		return true
	default:
		return false
	}
}

func waitForStatefulSetReadyByLabel(t *testing.T, ctx context.Context, namespace, selector string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		nameOut, err := runCmdWithOutputErr(ctx, "kubectl", "-n", namespace, "get", "statefulset", "-l", selector, "-o", "jsonpath={.items[0].metadata.name}")
		if err != nil {
			time.Sleep(2 * time.Second)
			continue
		}
		name := strings.TrimSpace(string(nameOut))
		if name == "" {
			time.Sleep(2 * time.Second)
			continue
		}
		out, err := runCmdWithOutputErr(ctx, "kubectl", "-n", namespace, "get", "statefulset", name,
			"-o", "jsonpath={.status.readyReplicas} {.spec.replicas}")
		if err == nil {
			fields := strings.Fields(string(out))
			if len(fields) == 2 && fields[0] == fields[1] && fields[0] != "0" {
				return
			}
		}
		time.Sleep(2 * time.Second)
	}
	out := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "get", "statefulset", "-l", selector, "-o", "wide")
	t.Fatalf("timeout waiting for statefulset with selector %s to be ready\n%s", selector, truncateOutput(string(out)))
}

func waitForStatefulSetReadyByName(t *testing.T, ctx context.Context, namespace, name string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		out, err := runCmdWithOutputErr(ctx, "kubectl", "-n", namespace, "get", "statefulset", name,
			"-o", "jsonpath={.status.readyReplicas} {.spec.replicas}")
		if err == nil {
			fields := strings.Fields(string(out))
			if len(fields) == 2 && fields[0] == fields[1] && fields[0] != "0" {
				return
			}
		}
		time.Sleep(2 * time.Second)
	}
	describe := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "describe", "statefulset/"+name)
	t.Fatalf("timeout waiting for statefulset/%s to be ready\n%s", name, truncateOutput(string(describe)))
}

func waitForStatefulSetPodsReady(t *testing.T, ctx context.Context, namespace, name string, replicas int, timeout time.Duration) {
	t.Helper()
	for i := 0; i < replicas; i++ {
		pod := fmt.Sprintf("%s-%d", name, i)
		if err := waitForStatefulSetPodReady(ctx, runCmdWithOutputErr, namespace, pod, timeout, 2*time.Second); err != nil {
			t.Fatalf("timeout waiting for pod/%s to be Ready: %v\n%s", pod, err, statefulSetPodDiagnostics(t, ctx, namespace, name, pod))
		}
	}
}

func statefulSetPodDiagnostics(t *testing.T, ctx context.Context, namespace, name, pod string) string {
	t.Helper()
	var b strings.Builder
	section := func(title string, out []byte) {
		fmt.Fprintf(&b, "--- %s:\n%s\n", title, truncateOutput(strings.TrimRight(string(out), "\n")))
	}
	section("pods and pvcs", runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "get", "pods,pvc", "-o", "wide"))
	section("statefulset/"+name+" status", runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "get", "statefulset", name, "-o",
		`jsonpath=generation={.metadata.generation} observedGeneration={.status.observedGeneration} podManagementPolicy={.spec.podManagementPolicy} replicas={.status.replicas} readyReplicas={.status.readyReplicas} currentReplicas={.status.currentReplicas} updatedReplicas={.status.updatedReplicas} currentRevision={.status.currentRevision} updateRevision={.status.updateRevision}`))
	section("controllerrevisions", runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "get", "controllerrevisions", "-o", "wide"))
	section("pod/"+pod+" metadata", runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "get", "pod", pod, "-o",
		`jsonpath=uid={.metadata.uid} created={.metadata.creationTimestamp} revision={.metadata.labels.controller-revision-hash} node={.spec.nodeName}`))
	podYAML := string(runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "get", "pod", pod, "-o", "yaml"))
	if idx := strings.Index(podYAML, "\nstatus:"); idx >= 0 {
		podYAML = podYAML[idx+1:]
	}
	section("pod/"+pod+" status", []byte(podYAML))
	section("events", runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "get", "events", "--sort-by=.lastTimestamp"))
	for _, container := range []string{"snapshot-download", "snapshot-restore", "etcd"} {
		section(container+" logs", runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "logs", "pod/"+pod, "-c", container, "--tail=200"))
		section(container+" previous logs", runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "logs", "pod/"+pod, "-c", container, "--previous", "--tail=200"))
	}
	section("describe pod/"+pod, runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "describe", "pod/"+pod))
	return b.String()
}

func waitForStatefulSetReplicas(t *testing.T, ctx context.Context, namespace, name string, replicas int32, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		out, err := runCmdWithOutputErr(ctx, "kubectl", "-n", namespace, "get", "statefulset", name,
			"-o", "jsonpath={.status.replicas}")
		if err == nil {
			val := strings.TrimSpace(string(out))
			if val == "" && replicas == 0 {
				return
			}
			if val == fmt.Sprintf("%d", replicas) {
				return
			}
		}
		time.Sleep(2 * time.Second)
	}
	describe := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "describe", "statefulset/"+name)
	t.Fatalf("timeout waiting for statefulset/%s replicas=%d\n%s", name, replicas, truncateOutput(string(describe)))
}

func getStatefulSetReplicas(t *testing.T, ctx context.Context, namespace, name string) int {
	t.Helper()
	out := runCmdGetOutput(t, ctx, "kubectl", "-n", namespace, "get", "statefulset", name, "-o", "jsonpath={.spec.replicas}")
	raw := strings.TrimSpace(string(out))
	if raw == "" {
		t.Fatalf("statefulset/%s replicas not found", name)
	}
	replicas, err := strconv.Atoi(raw)
	if err != nil {
		t.Fatalf("parse statefulset/%s replicas=%q: %v", name, raw, err)
	}
	return replicas
}

func waitForDeploymentReplicas(t *testing.T, ctx context.Context, namespace, name string, replicas int32, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		out, err := runCmdWithOutputErr(ctx, "kubectl", "-n", namespace, "get", "deployment", name,
			"-o", "jsonpath={.status.replicas}")
		if err == nil {
			val := strings.TrimSpace(string(out))
			if val == "" && replicas == 0 {
				return
			}
			if val == fmt.Sprintf("%d", replicas) {
				return
			}
		}
		time.Sleep(2 * time.Second)
	}
	describe := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "describe", "deployment/"+name)
	t.Fatalf("timeout waiting for deployment/%s replicas=%d\n%s", name, replicas, truncateOutput(string(describe)))
}

func waitForJobComplete(t *testing.T, ctx context.Context, namespace, name string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		out, err := runCmdWithOutputErr(ctx, "kubectl", "-n", namespace, "get", "job", name, "-o", "jsonpath={.status.succeeded}")
		if err == nil && strings.TrimSpace(string(out)) == "1" {
			return
		}
		time.Sleep(2 * time.Second)
	}
	describe := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "describe", "job/"+name)
	t.Fatalf("timeout waiting for job/%s to complete\n%s", name, truncateOutput(string(describe)))
}

func waitForDeploymentReadyByLabel(t *testing.T, ctx context.Context, namespace, selector string, timeout time.Duration) {
	t.Helper()
	nameOut, err := runCmdWithOutputErr(ctx, "kubectl", "-n", namespace, "get", "deployment", "-l", selector, "-o", "jsonpath={.items[0].metadata.name}")
	if err != nil || strings.TrimSpace(string(nameOut)) == "" {
		t.Fatalf("failed to resolve deployment for selector %s: %v\n%s", selector, err, truncateOutput(string(nameOut)))
	}
	name := strings.TrimSpace(string(nameOut))
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		out, err := runCmdWithOutputErr(ctx, "kubectl", "-n", namespace, "get", "deployment", name,
			"-o", "jsonpath={.status.availableReplicas} {.spec.replicas}")
		if err == nil {
			fields := strings.Fields(string(out))
			if len(fields) == 2 && fields[0] == fields[1] && fields[0] != "0" {
				return
			}
		}
		time.Sleep(2 * time.Second)
	}
	describe := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "describe", "deployment/"+name)
	t.Fatalf("timeout waiting for deployment/%s to be ready\n%s", name, truncateOutput(string(describe)))
}

func waitForDeploymentEnvValue(t *testing.T, ctx context.Context, namespace, name, envKey, expected string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	jsonPath := fmt.Sprintf("{.spec.template.spec.containers[0].env[?(@.name==\"%s\")].value}", envKey)
	for time.Now().Before(deadline) {
		out, err := runCmdWithOutputErr(ctx, "kubectl", "-n", namespace, "get", "deployment", name, "-o", "jsonpath="+jsonPath)
		if err == nil && strings.TrimSpace(string(out)) == expected {
			return
		}
		time.Sleep(2 * time.Second)
	}
	describe := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "describe", "deployment/"+name)
	t.Fatalf("timeout waiting for deployment/%s env %s=%s\n%s", name, envKey, expected, truncateOutput(string(describe)))
}

func runCmdWithOutputErr(ctx context.Context, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	applyKubeconfigEnv(cmd)
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	return buf.Bytes(), err
}

// Machine-readable output must not include successful kubectl diagnostics.
func runCmdWithStdoutErr(ctx context.Context, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	applyKubeconfigEnv(cmd)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return out, fmt.Errorf("%w: %s", err, strings.TrimSpace(stderr.String()))
	}
	return out, nil
}

func listSnapshotObjects(t *testing.T, ctx context.Context, namespace string) []byte {
	t.Helper()
	podName := fmt.Sprintf("s3-list-%d", time.Now().UnixNano())
	prefix := fmt.Sprintf("_kafscale/etcd-snapshots/%s/kafscale/", namespace)
	if err := execCommand(ctx, "kubectl", "-n", namespace, "run", podName, "--restart=Never",
		"--image=amazon/aws-cli:2.15.0",
		"--env", "AWS_ACCESS_KEY_ID=minioadmin",
		"--env", "AWS_SECRET_ACCESS_KEY=minioadmin",
		"--env", "AWS_DEFAULT_REGION=us-east-1",
		"--env", "AWS_EC2_METADATA_DISABLED=true",
		"--command", "--", "sh", "-c",
		"aws --endpoint-url http://minio."+namespace+".svc.cluster.local:9000 s3api list-objects-v2 --bucket kafscale-snapshots --prefix "+prefix+" --query 'Contents[].Key' --output text"); err != nil {
		t.Fatalf("start s3 list pod: %v", err)
	}
	runCmdGetOutput(t, ctx, "kubectl", "-n", namespace, "wait", "--for=jsonpath={.status.phase}=Succeeded", "pod/"+podName, "--timeout=60s")
	listing := runCmdGetOutput(t, ctx, "kubectl", "-n", namespace, "logs", "pod/"+podName)
	runCmdGetOutput(t, ctx, "kubectl", "-n", namespace, "delete", "pod", podName, "--ignore-not-found=true")
	return listing
}

func listTopicObjects(t *testing.T, ctx context.Context, namespace, topic string) []byte {
	t.Helper()
	podName := fmt.Sprintf("s3-list-topic-%d", time.Now().UnixNano())
	prefix := fmt.Sprintf("%s/%s/0/", namespace, topic)
	if err := execCommand(ctx, "kubectl", "-n", namespace, "run", podName, "--restart=Never",
		"--image=amazon/aws-cli:2.15.0",
		"--env", "AWS_ACCESS_KEY_ID=minioadmin",
		"--env", "AWS_SECRET_ACCESS_KEY=minioadmin",
		"--env", "AWS_DEFAULT_REGION=us-east-1",
		"--env", "AWS_EC2_METADATA_DISABLED=true",
		"--command", "--", "sh", "-c",
		"aws --endpoint-url http://minio."+namespace+".svc.cluster.local:9000 s3api list-objects-v2 --bucket kafscale-snapshots --prefix "+prefix+" --query 'Contents[].Key' --output text"); err != nil {
		t.Fatalf("start s3 topic list pod: %v", err)
	}
	runCmdGetOutput(t, ctx, "kubectl", "-n", namespace, "wait", "--for=jsonpath={.status.phase}=Succeeded", "pod/"+podName, "--timeout=60s")
	listing := runCmdGetOutput(t, ctx, "kubectl", "-n", namespace, "logs", "pod/"+podName)
	runCmdGetOutput(t, ctx, "kubectl", "-n", namespace, "delete", "pod", podName, "--ignore-not-found=true")
	return listing
}

func waitForTopicSegments(t *testing.T, ctx context.Context, namespace, topic string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		listing := listTopicObjects(t, ctx, namespace, topic)
		if bytes.Contains(listing, []byte(".kfs")) {
			return
		}
		time.Sleep(2 * time.Second)
	}
	listing := listTopicObjects(t, ctx, namespace, topic)
	t.Fatalf("timeout waiting for topic segments in S3 for %s\n%s", topic, string(listing))
}

func runE2EClient(t *testing.T, ctx context.Context, namespace, image, mode, brokerAddr, topic string, count int, timeoutSec int) error {
	t.Helper()
	podName := fmt.Sprintf("kafscale-e2e-%s-%d", mode, time.Now().UnixNano())
	args := []string{
		"-n", namespace,
		"run", podName,
		"--restart=Never",
		"--image", image,
		"--env", "KAFSCALE_E2E_MODE=" + mode,
		"--env", "KAFSCALE_E2E_BROKER_ADDR=" + brokerAddr,
		"--env", "KAFSCALE_E2E_TOPIC=" + topic,
		"--env", fmt.Sprintf("KAFSCALE_E2E_COUNT=%d", count),
		"--env", fmt.Sprintf("KAFSCALE_E2E_TIMEOUT_SEC=%d", timeoutSec),
	}
	if mode == "consume" {
		args = append(args, "--env", "KAFSCALE_E2E_PARTITION=0", "--env", "KAFSCALE_E2E_OFFSET=0")
	}
	if err := execCommand(ctx, "kubectl", args...); err != nil {
		return fmt.Errorf("start e2e client pod: %w", err)
	}
	if err := waitForPodPhase(ctx, namespace, podName, "Succeeded", 90*time.Second); err != nil {
		logs := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "logs", "pod/"+podName)
		_ = execCommand(ctx, "kubectl", "-n", namespace, "delete", "pod", podName, "--ignore-not-found=true")
		return fmt.Errorf("e2e client pod failed: %w\nlogs:\n%s", err, string(logs))
	}
	_ = execCommand(ctx, "kubectl", "-n", namespace, "delete", "pod", podName, "--ignore-not-found=true")
	return nil
}

func runE2EMetricsProbe(t *testing.T, ctx context.Context, namespace, image, metricsAddr string, timeoutSec int) error {
	t.Helper()
	podName := fmt.Sprintf("kafscale-e2e-metrics-%d", time.Now().UnixNano())
	args := []string{
		"-n", namespace,
		"run", podName,
		"--restart=Never",
		"--image", image,
		"--env", "KAFSCALE_E2E_MODE=metrics",
		"--env", "KAFSCALE_E2E_METRICS_ADDR=" + metricsAddr,
		"--env", fmt.Sprintf("KAFSCALE_E2E_METRICS_TIMEOUT_SEC=%d", timeoutSec),
	}
	if err := execCommand(ctx, "kubectl", args...); err != nil {
		return fmt.Errorf("start e2e metrics pod: %w", err)
	}
	if err := waitForPodPhase(ctx, namespace, podName, "Succeeded", time.Duration(timeoutSec+30)*time.Second); err != nil {
		logs := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "logs", "pod/"+podName)
		_ = execCommand(ctx, "kubectl", "-n", namespace, "delete", "pod", podName, "--ignore-not-found=true")
		return fmt.Errorf("e2e metrics pod failed: %w\nlogs:\n%s", err, string(logs))
	}
	_ = execCommand(ctx, "kubectl", "-n", namespace, "delete", "pod", podName, "--ignore-not-found=true")
	return nil
}

func runE2EClientExpectFailure(t *testing.T, ctx context.Context, namespace, image, mode, brokerAddr, topic string, count int, timeoutSec int) error {
	t.Helper()
	podName := fmt.Sprintf("kafscale-e2e-%s-%d", mode, time.Now().UnixNano())
	args := []string{
		"-n", namespace,
		"run", podName,
		"--restart=Never",
		"--image", image,
		"--env", "KAFSCALE_E2E_MODE=" + mode,
		"--env", "KAFSCALE_E2E_BROKER_ADDR=" + brokerAddr,
		"--env", "KAFSCALE_E2E_TOPIC=" + topic,
		"--env", fmt.Sprintf("KAFSCALE_E2E_COUNT=%d", count),
		"--env", fmt.Sprintf("KAFSCALE_E2E_TIMEOUT_SEC=%d", timeoutSec),
	}
	if err := execCommand(ctx, "kubectl", args...); err != nil {
		return fmt.Errorf("start e2e client pod: %w", err)
	}
	if err := waitForPodPhase(ctx, namespace, podName, "Failed", 90*time.Second); err != nil {
		logs := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "logs", "pod/"+podName)
		_ = execCommand(ctx, "kubectl", "-n", namespace, "delete", "pod", podName, "--ignore-not-found=true")
		return fmt.Errorf("expected failure but pod did not fail: %w\nlogs:\n%s", err, string(logs))
	}
	_ = execCommand(ctx, "kubectl", "-n", namespace, "delete", "pod", podName, "--ignore-not-found=true")
	return nil
}

func waitForPodPhase(ctx context.Context, namespace, podName, phase string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		out, err := exec.CommandContext(ctx, "kubectl", "-n", namespace, "get", "pod", podName, "-o", "jsonpath={.status.phase}").Output()
		if err == nil && strings.TrimSpace(string(out)) == phase {
			return nil
		}
		time.Sleep(300 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for pod %s phase %s", podName, phase)
}

func waitForServiceEndpoints(t *testing.T, ctx context.Context, namespace, service string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		out := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "get", "endpoints", service, "-o", "jsonpath={.subsets[*].addresses[*].ip}")
		if strings.TrimSpace(string(out)) != "" {
			return
		}
		time.Sleep(300 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for service endpoints for %s", service)
}

func touchClusterAnnotation(t *testing.T, ctx context.Context, namespace, name string) {
	t.Helper()
	key := "kafscale.io/reconcile-at"
	value := fmt.Sprintf("%d", time.Now().UnixNano())
	runCmdGetOutput(t, ctx, "kubectl", "-n", namespace, "annotate", "kafscalecluster/"+name, key+"="+value, "--overwrite")
}

func waitForPodDeletion(t *testing.T, ctx context.Context, namespace, selector string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		out := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "get", "pods", "-l", selector, "-o", "name")
		if strings.TrimSpace(string(out)) == "" {
			return
		}
		time.Sleep(300 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for pods with selector %s to be deleted", selector)
}
func serviceEndpointIPs(t *testing.T, ctx context.Context, namespace, service string) []string {
	t.Helper()
	out := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "get", "endpointslices",
		"-l", "kubernetes.io/service-name="+service, "-o", "json")
	var payload struct {
		Items []struct {
			Endpoints []struct {
				Addresses  []string `json:"addresses"`
				Conditions struct {
					Ready       *bool `json:"ready"`
					Terminating *bool `json:"terminating"`
				} `json:"conditions"`
			} `json:"endpoints"`
		} `json:"items"`
	}
	if err := json.Unmarshal(out, &payload); err != nil {
		t.Logf("parse endpointslices for %s: %v", service, err)
		return nil
	}
	seen := map[string]struct{}{}
	var ips []string
	for _, item := range payload.Items {
		for _, ep := range item.Endpoints {
			if ep.Conditions.Terminating != nil && *ep.Conditions.Terminating {
				continue
			}
			if ep.Conditions.Ready != nil && !*ep.Conditions.Ready {
				continue
			}
			for _, raw := range ep.Addresses {
				parsed := net.ParseIP(raw)
				if parsed == nil {
					continue
				}
				ip := parsed.String()
				if _, ok := seen[ip]; ok {
					continue
				}
				seen[ip] = struct{}{}
				ips = append(ips, ip)
			}
		}
	}
	return ips
}

func runPortCheckPod(t *testing.T, ctx context.Context, namespace, image, host string, ports []int) error {
	t.Helper()
	podName := fmt.Sprintf("kafscale-portcheck-%d", time.Now().UnixNano())
	var addrs []string
	for _, port := range ports {
		addrs = append(addrs, fmt.Sprintf("%s:%d", host, port))
	}
	if err := execCommand(ctx, "kubectl", "-n", namespace, "run", podName, "--restart=Never",
		"--image", image,
		"--env", "KAFSCALE_E2E_MODE=probe",
		"--env", "KAFSCALE_E2E_ADDRS="+strings.Join(addrs, ","),
		"--env", "KAFSCALE_E2E_PROBE_RETRIES=30",
		"--env", "KAFSCALE_E2E_PROBE_SLEEP_MS=500"); err != nil {
		return fmt.Errorf("start port check pod: %w", err)
	}
	if err := execCommand(ctx, "kubectl", "-n", namespace, "wait", "--for=jsonpath={.status.phase}=Succeeded", "pod/"+podName, "--timeout=120s"); err != nil {
		describe := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "describe", "pod/"+podName)
		logs := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "logs", "pod/"+podName)
		events := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "get", "events",
			"--field-selector=involvedObject.name="+podName, "--sort-by=.lastTimestamp")
		svc := strings.Split(host, ".")[0]
		slices := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "get", "endpointslices",
			"-l", "kubernetes.io/service-name="+svc, "-o", "yaml")
		ips := serviceEndpointIPs(t, ctx, namespace, svc)
		_ = execCommand(ctx, "kubectl", "-n", namespace, "delete", "pod", podName, "--ignore-not-found=true")
		return fmt.Errorf("port check of %s failed: %w\npod status:\n%s\nevents:\n%s\nendpointslice ips %s: %s\nendpointslices/%s:\n%s\nlogs:\n%s",
			host, err, truncateOutput(string(describe)), truncateOutput(string(events)), svc, strings.Join(ips, ","), svc, truncateOutput(string(slices)), truncateOutput(string(logs)))
	}
	_ = execCommand(ctx, "kubectl", "-n", namespace, "delete", "pod", podName, "--ignore-not-found=true")
	return nil
}

func ensureNamespace(t *testing.T, ctx context.Context, namespace string) {
	t.Helper()
	manifest := runCmdWithOutput(t, ctx, "kubectl", "create", "namespace", namespace, "--dry-run=client", "-o", "yaml")
	runCmdWithInput(t, ctx, "kubectl", string(manifest), "apply", "-f", "-")
}

func applyMinio(t *testing.T, ctx context.Context, namespace, image string) {
	t.Helper()
	manifest := fmt.Sprintf(`
apiVersion: apps/v1
kind: Deployment
metadata:
  name: minio
  namespace: %s
spec:
  replicas: 1
  selector:
    matchLabels:
      app: minio
  template:
    metadata:
      labels:
        app: minio
    spec:
      containers:
        - name: minio
          image: %s
          args: ["server", "/data", "--console-address", ":9001"]
          env:
            - name: MINIO_ROOT_USER
              value: minioadmin
            - name: MINIO_ROOT_PASSWORD
              value: minioadmin
          ports:
            - containerPort: 9000
---
apiVersion: v1
kind: Service
metadata:
  name: minio
  namespace: %s
spec:
  selector:
    app: minio
  ports:
    - name: api
      port: 9000
      targetPort: 9000
`, namespace, image, namespace)
	runCmdWithInput(t, ctx, "kubectl", manifest, "apply", "-f", "-")
}

func applyS3Secret(t *testing.T, ctx context.Context, namespace string) {
	t.Helper()
	manifest := fmt.Sprintf(`
apiVersion: v1
kind: Secret
metadata:
  name: kafscale-s3-credentials
  namespace: %s
type: Opaque
stringData:
  KAFSCALE_S3_ACCESS_KEY: minioadmin
  KAFSCALE_S3_SECRET_KEY: minioadmin
`, namespace)
	runCmdWithInput(t, ctx, "kubectl", manifest, "apply", "-f", "-")
}

func applyClusterManifest(t *testing.T, ctx context.Context, namespace string, replicas int32) {
	t.Helper()
	manifest := fmt.Sprintf(`
apiVersion: kafscale.io/v1
kind: KafscaleCluster
metadata:
  name: kafscale
  namespace: %s
spec:
  brokers:
    replicas: %d
  s3:
    bucket: kafscale-snapshots
    region: us-east-1
    endpoint: http://minio.%s.svc.cluster.local:9000
    credentialsSecretRef: kafscale-s3-credentials
  etcd:
    endpoints: []
`, namespace, replicas, namespace)
	runCmdWithInput(t, ctx, "kubectl", manifest, "apply", "-f", "-")
}

func applyTopicManifest(t *testing.T, ctx context.Context, namespace, name string, partitions int32) {
	t.Helper()
	manifest := fmt.Sprintf(`
apiVersion: kafscale.io/v1
kind: KafscaleTopic
metadata:
  name: %s
  namespace: %s
spec:
  clusterRef: kafscale
  partitions: %d
`, name, namespace, partitions)
	runCmdWithInput(t, ctx, "kubectl", manifest, "apply", "-f", "-")
}

func patchClusterAdvertisedEndpoint(t *testing.T, ctx context.Context, namespace, name, host string, port int) {
	t.Helper()
	patch := fmt.Sprintf(`{"spec":{"brokers":{"advertisedHost":"%s","advertisedPort":%d}}}`, host, port)
	runCmdGetOutput(t, ctx, "kubectl", "-n", namespace, "patch", "kafscalecluster/"+name, "--type=merge", "-p", patch)
}

func patchClusterReplicas(t *testing.T, ctx context.Context, namespace, name string, replicas int32) {
	t.Helper()
	patch := fmt.Sprintf(`{"spec":{"brokers":{"replicas":%d}}}`, replicas)
	runCmdGetOutput(t, ctx, "kubectl", "-n", namespace, "patch", "kafscalecluster/"+name, "--type=merge", "-p", patch)
}

func startPortForward(t *testing.T, ctx context.Context, namespace, target string, localPort, remotePort int) *exec.Cmd {
	t.Helper()
	cmd := exec.CommandContext(ctx, "kubectl", "-n", namespace, "port-forward", target, fmt.Sprintf("%d:%d", localPort, remotePort))
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	if err := cmd.Start(); err != nil {
		t.Fatalf("start port-forward: %v", err)
	}
	return cmd
}

func waitForLocalPort(t *testing.T, addr string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for local port %s", addr)
}

func findFreePort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("find free port: %v", err)
	}
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port
}

func runHostE2EClient(t *testing.T, ctx context.Context, brokerAddr, topic string, count int) error {
	t.Helper()
	runCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokerAddr),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		return fmt.Errorf("create host client: %w", err)
	}
	defer client.Close()
	for i := 0; i < count; i++ {
		msg := fmt.Sprintf("external-%d", i)
		if err := client.ProduceSync(runCtx, &kgo.Record{Topic: topic, Value: []byte(msg)}).FirstErr(); err != nil {
			if runCtx.Err() != nil {
				return fmt.Errorf("produce timed out: %w", runCtx.Err())
			}
			return fmt.Errorf("produce failed: %w", err)
		}
	}
	return nil
}

func runKafkaCliProducer(t *testing.T, ctx context.Context, namespace, image, brokerAddr, topic, message string) error {
	t.Helper()
	podName := fmt.Sprintf("kafscale-kafka-cli-%d", time.Now().UnixNano())
	cliCmd := envOrDefault("KAFSCALE_KAFKA_CLI_CMD", "/usr/bin/kafka-console-producer")
	script := fmt.Sprintf("printf '%%s\\n' %q | %s --bootstrap-server %s --topic %s --producer-property enable.idempotence=false", message, cliCmd, brokerAddr, topic)
	if err := execCommand(ctx, "kubectl", "-n", namespace, "run", podName, "--restart=Never",
		"--image", image,
		"--command", "--", "sh", "-c", script); err != nil {
		return fmt.Errorf("start kafka cli pod: %w", err)
	}
	if err := waitForPodPhase(ctx, namespace, podName, "Succeeded", 60*time.Second); err != nil {
		logs := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "logs", "pod/"+podName)
		_ = execCommand(ctx, "kubectl", "-n", namespace, "delete", "pod", podName, "--ignore-not-found=true")
		return fmt.Errorf("kafka cli pod failed: %w\nlogs:\n%s", err, string(logs))
	}
	_ = execCommand(ctx, "kubectl", "-n", namespace, "delete", "pod", podName, "--ignore-not-found=true")
	return nil
}

func runCmdWithInput(t *testing.T, ctx context.Context, name, input string, args ...string) {
	t.Helper()
	if name == "kubectl" {
		for _, arg := range args {
			if arg == "--validate=false" || strings.HasPrefix(arg, "--validate=") {
				goto run
			}
		}
		for _, arg := range args {
			if arg == "apply" {
				args = append(args, "--validate=false")
				break
			}
		}
	}
run:
	cmd := exec.CommandContext(ctx, name, args...)
	applyKubeconfigEnv(cmd)
	cmd.Stdin = strings.NewReader(input)
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	if err := cmd.Run(); err != nil {
		t.Fatalf("command %s %s failed: %v\n%s", name, strings.Join(args, " "), err, truncateOutput(buf.String()))
	}
}

func waitForRollout(t *testing.T, ctx context.Context, namespace, resource string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		out := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "rollout", "status", resource, "--watch=false")
		if strings.Contains(string(out), "successfully rolled out") {
			return
		}
		time.Sleep(2 * time.Second)
	}
	describe := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "describe", resource)
	pods := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "get", "pods", "-o", "wide")
	t.Fatalf("timeout waiting for rollout of %s\n%s\n%s", resource, truncateOutput(string(describe)), truncateOutput(string(pods)))
}

func waitForDeploymentAvailable(t *testing.T, ctx context.Context, namespace, deployment string, timeout time.Duration) {
	t.Helper()
	_ = runCmdGetOutput(t, ctx, "kubectl", "-n", namespace, "wait", "--for=condition=Available", deployment, "--timeout="+timeout.String())
}

func waitForReadyPodCount(t *testing.T, ctx context.Context, namespace, selector string, minReady int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		out := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "get", "pods", "-l", selector,
			"-o", "jsonpath={range .items[*]}{range .status.conditions[?(@.type==\"Ready\")]}{.status}{\"\\n\"}{end}{end}")
		ready := 0
		for _, line := range strings.Split(string(out), "\n") {
			if strings.TrimSpace(line) == "True" {
				ready++
			}
		}
		if ready >= minReady {
			return
		}
		time.Sleep(2 * time.Second)
	}
	pods := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "get", "pods", "-l", selector, "-o", "wide")
	t.Fatalf("timeout waiting for ready pods (%s)\n%s", selector, truncateOutput(string(pods)))
}

func waitForResource(t *testing.T, ctx context.Context, namespace, resource, name string, timeout time.Duration) error {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		out := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "get", resource, name, "-o", "name", "--ignore-not-found")
		if strings.TrimSpace(string(out)) != "" {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out after %s", timeout)
		}
		time.Sleep(2 * time.Second)
	}
}

func runCmdWithOutput(t *testing.T, ctx context.Context, name string, args ...string) []byte {
	t.Helper()
	cmd := exec.CommandContext(ctx, name, args...)
	applyKubeconfigEnv(cmd)
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	_ = cmd.Run()
	return buf.Bytes()
}

func waitForCondition(t *testing.T, ctx context.Context, namespace, resource, condition, status string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	jsonPath := fmt.Sprintf("{.status.conditions[?(@.type==\"%s\")].status}", condition)
	for {
		out := runCmdGetOutput(t, ctx, "kubectl", "-n", namespace, "get", resource, "-o", "jsonpath="+jsonPath)
		if strings.TrimSpace(string(out)) == status {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s condition %s=%s (got %s)", resource, condition, status, strings.TrimSpace(string(out)))
		}
		time.Sleep(2 * time.Second)
	}
}

func waitForConditionStatus(t *testing.T, ctx context.Context, namespace, resource, condition, status string, timeout time.Duration) {
	t.Helper()
	if status == "True" {
		_ = runCmdGetOutput(t, ctx, "kubectl", "-n", namespace, "wait", "--for=condition="+condition, resource, "--timeout="+timeout.String())
		return
	}
	jsonPath := fmt.Sprintf("{.status.conditions[?(@.type==\"%s\")].status}=%s", condition, status)
	_ = runCmdGetOutput(t, ctx, "kubectl", "-n", namespace, "wait", "--for=jsonpath="+jsonPath, resource, "--timeout="+timeout.String())
}

func waitForEtcdSnapshotContains(t *testing.T, ctx context.Context, namespace, needle string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		out := getEtcdSnapshot(t, ctx, namespace)
		if bytes.Contains(out, []byte(needle)) {
			return
		}
		time.Sleep(2 * time.Second)
	}
	t.Fatalf("timed out waiting for etcd snapshot to contain %q", needle)
}

func getEtcdSnapshot(t *testing.T, ctx context.Context, namespace string) []byte {
	t.Helper()
	pod := "kafscale-etcd-0"
	if out, err := runCmdWithOutputErr(ctx, "kubectl", "-n", namespace, "get", "pod", pod, "-o", "name"); err != nil || strings.TrimSpace(string(out)) == "" {
		pod = getPodByLabel(t, ctx, namespace, etcdMemberPodSelector())
	}
	out, err := readEtcdSnapshot(ctx, runCmdWithStdoutErr, namespace, "kafscale", pod)
	if err != nil {
		t.Fatalf("read etcd metadata snapshot: %v\n%s", err, out)
	}
	return out
}

func splitImage(image string) (string, string) {
	parts := strings.Split(image, ":")
	if len(parts) < 2 {
		return image, "latest"
	}
	return strings.Join(parts[:len(parts)-1], ":"), parts[len(parts)-1]
}

func requireImage(t *testing.T, ctx context.Context, image string) {
	t.Helper()
	if !dockerImageExists(ctx, image) {
		t.Fatalf("docker image %s not found; run `make docker-build docker-build-minio` or set KAFSCALE_*_IMAGE envs", image)
	}
}

func requireImageOrPull(t *testing.T, ctx context.Context, image string) {
	t.Helper()
	if dockerImageExists(ctx, image) {
		return
	}
	t.Logf("docker image %s not found; pulling...", image)
	if err := execCommand(ctx, "docker", "pull", image); err != nil {
		t.Fatalf("docker image %s not found and pull failed", image)
	}
}

func dockerImageExists(ctx context.Context, image string) bool {
	cmd := exec.CommandContext(ctx, "docker", "image", "inspect", "--format", "{{.Id}}", image)
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	return cmd.Run() == nil
}

func loadImage(t *testing.T, ctx context.Context, clusterName, image string) {
	t.Helper()
	runCmdGetOutput(t, ctx, "kind", "load", "docker-image", image, "--name", clusterName)
}

func kindClusterExists(ctx context.Context, name string) bool {
	cmd := exec.CommandContext(ctx, "kind", "get", "clusters")
	out, err := cmd.Output()
	if err != nil {
		return false
	}
	for _, line := range strings.Split(string(out), "\n") {
		if strings.TrimSpace(line) == name {
			return true
		}
	}
	return false
}

func getComponentDeployment(t *testing.T, ctx context.Context, namespace, component string) string {
	t.Helper()
	out := runCmdGetOutput(t, ctx, "kubectl", "-n", namespace, "get", "deployments",
		"-l", "app.kubernetes.io/component="+component,
		"-o", "jsonpath={.items[0].metadata.name}",
	)
	name := strings.TrimSpace(string(out))
	if name == "" {
		t.Fatalf("unable to resolve %s deployment", component)
	}
	return name
}

func getPodByLabel(t *testing.T, ctx context.Context, namespace, selector string) string {
	t.Helper()
	out := runCmdGetOutput(t, ctx, "kubectl", "-n", namespace, "get", "pods",
		"-l", selector,
		"-o", "jsonpath={.items[0].metadata.name}",
	)
	name := strings.TrimSpace(string(out))
	if name == "" {
		t.Fatalf("unable to resolve pod for %s", selector)
	}
	return name
}

func dumpKindDebug(t *testing.T, ctx context.Context, namespace, operatorDeployment string) {
	t.Helper()
	t.Log("dumping operator debug state")
	clusterOut := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "get", "kafscalecluster", "kafscale", "-o", "yaml")
	t.Logf("kafscalecluster:\n%s", string(clusterOut))
	cronOut := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "get", "cronjob", "-o", "wide")
	t.Logf("cronjobs:\n%s", string(cronOut))
	deployOut := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "get", "deployment", operatorDeployment, "-o", "yaml")
	t.Logf("operator deployment:\n%s", string(deployOut))
	logsOut := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "logs", "deployment/"+operatorDeployment, "--tail=200")
	t.Logf("operator logs:\n%s", string(logsOut))
	eventsOut := runCmdWithOutput(t, ctx, "kubectl", "-n", namespace, "get", "events", "--sort-by=.lastTimestamp")
	t.Logf("events:\n%s", string(eventsOut))
}

func deleteKindCluster(t *testing.T, ctx context.Context, clusterName string) {
	t.Helper()
	deleteCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := execCommand(deleteCtx, "kind", "delete", "cluster", "--name", clusterName); err != nil {
		clusters := runCmdWithOutput(t, ctx, "kind", "get", "clusters")
		containers := runCmdWithOutput(t, ctx, "docker", "ps", "-a", "--filter", "label=io.x-k8s.kind.cluster="+clusterName)
		t.Fatalf("kind delete cluster failed: %v\nkind clusters:\n%s\ndocker containers:\n%s", err, string(clusters), string(containers))
	}
}
