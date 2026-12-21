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

package operator

import (
	"context"
	"fmt"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
)

func TestBrokerContainerAdvertisedEndpoint(t *testing.T) {
	port := int32(19092)
	replicas := int32(1)
	cluster := &kafscalev1.KafscaleCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default"},
		Spec: kafscalev1.KafscaleClusterSpec{
			Brokers: kafscalev1.BrokerSpec{
				AdvertisedHost: "kafka.example.com",
				AdvertisedPort: &port,
				Replicas:       &replicas,
			},
			S3: kafscalev1.S3Spec{
				Bucket:               "bucket",
				Region:               "us-east-1",
				CredentialsSecretRef: "creds",
			},
		},
	}
	r := &ClusterReconciler{}
	container := r.brokerContainer(cluster, []string{"http://etcd:2379"})
	if got := envValue(container.Env, "KAFSCALE_BROKER_HOST"); got != "kafka.example.com" {
		t.Fatalf("expected advertised host, got %q", got)
	}
	if got := envValue(container.Env, "KAFSCALE_BROKER_PORT"); got != fmt.Sprintf("%d", port) {
		t.Fatalf("expected advertised port, got %q", got)
	}
}

func TestReconcileBrokerHeadlessService(t *testing.T) {
	cluster := &kafscalev1.KafscaleCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default"},
		Spec: kafscalev1.KafscaleClusterSpec{
			Brokers: kafscalev1.BrokerSpec{},
			S3: kafscalev1.S3Spec{
				Bucket:               "bucket",
				Region:               "us-east-1",
				CredentialsSecretRef: "creds",
			},
		},
	}
	scheme := testScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme}

	if err := r.reconcileBrokerHeadlessService(context.Background(), cluster); err != nil {
		t.Fatalf("reconcile broker headless service: %v", err)
	}

	svc := &corev1.Service{}
	assertFound(t, c, svc, cluster.Namespace, brokerHeadlessServiceName(cluster))
	if svc.Spec.ClusterIP != corev1.ClusterIPNone {
		t.Fatalf("expected headless service, got ClusterIP %q", svc.Spec.ClusterIP)
	}
}

func TestReconcileBrokerServiceExternalAccess(t *testing.T) {
	portKafka := int32(30092)
	portMetrics := int32(30093)
	cluster := &kafscalev1.KafscaleCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default"},
		Spec: kafscalev1.KafscaleClusterSpec{
			Brokers: kafscalev1.BrokerSpec{
				Service: kafscalev1.BrokerServiceSpec{
					Type:                     string(corev1.ServiceTypeLoadBalancer),
					Annotations:              map[string]string{"cloud.example.com/lb": "external"},
					LoadBalancerIP:           "203.0.113.10",
					LoadBalancerSourceRanges: []string{"203.0.113.0/24"},
					ExternalTrafficPolicy:    string(corev1.ServiceExternalTrafficPolicyTypeLocal),
					KafkaNodePort:            &portKafka,
					MetricsNodePort:          &portMetrics,
				},
			},
			S3: kafscalev1.S3Spec{
				Bucket:               "bucket",
				Region:               "us-east-1",
				CredentialsSecretRef: "creds",
			},
		},
	}
	scheme := testScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme}

	if err := r.reconcileBrokerService(context.Background(), cluster); err != nil {
		t.Fatalf("reconcile broker service: %v", err)
	}

	svc := &corev1.Service{}
	assertFound(t, c, svc, cluster.Namespace, cluster.Name+"-broker")
	if svc.Spec.Type != corev1.ServiceTypeLoadBalancer {
		t.Fatalf("expected service type LoadBalancer, got %s", svc.Spec.Type)
	}
	if got := svc.Annotations["cloud.example.com/lb"]; got != "external" {
		t.Fatalf("expected annotation, got %q", got)
	}
	if got := svc.Spec.LoadBalancerIP; got != "203.0.113.10" { //nolint:staticcheck // Verify legacy Service IP compatibility.
		t.Fatalf("expected load balancer IP, got %q", got)
	}
	if len(svc.Spec.LoadBalancerSourceRanges) != 1 || svc.Spec.LoadBalancerSourceRanges[0] != "203.0.113.0/24" {
		t.Fatalf("unexpected load balancer source ranges: %v", svc.Spec.LoadBalancerSourceRanges)
	}
	if svc.Spec.ExternalTrafficPolicy != corev1.ServiceExternalTrafficPolicyTypeLocal {
		t.Fatalf("expected external traffic policy Local, got %q", svc.Spec.ExternalTrafficPolicy)
	}
	if len(svc.Spec.Ports) != 2 {
		t.Fatalf("expected 2 service ports, got %d", len(svc.Spec.Ports))
	}
	if svc.Spec.Ports[0].NodePort != portKafka {
		t.Fatalf("expected kafka node port %d, got %d", portKafka, svc.Spec.Ports[0].NodePort)
	}
	if svc.Spec.Ports[1].NodePort != portMetrics {
		t.Fatalf("expected metrics node port %d, got %d", portMetrics, svc.Spec.Ports[1].NodePort)
	}
}

func TestReconcileLfsProxyDeployment(t *testing.T) {
	enabled := true
	portKafka := int32(19092)
	portHTTP := int32(18080)
	portMetrics := int32(19095)
	portHealth := int32(19094)
	maxBlob := int64(1048576)
	chunkSize := int64(262144)
	cluster := &kafscalev1.KafscaleCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default"},
		Spec: kafscalev1.KafscaleClusterSpec{
			Brokers: kafscalev1.BrokerSpec{},
			S3: kafscalev1.S3Spec{
				Bucket:               "bucket",
				Region:               "us-east-1",
				Endpoint:             "http://minio.local",
				CredentialsSecretRef: "creds",
			},
			LfsProxy: kafscalev1.LfsProxySpec{
				Enabled:        true,
				AdvertisedHost: "proxy.example.com",
				AdvertisedPort: &portKafka,
				Service: kafscalev1.LfsProxyServiceSpec{
					Port: &portKafka,
				},
				HTTP: kafscalev1.LfsProxyHTTPSpec{
					Enabled:         &enabled,
					Port:            &portHTTP,
					APIKeySecretRef: "lfs-api",
					APIKeySecretKey: "token",
				},
				Metrics: kafscalev1.LfsProxyMetricsSpec{
					Enabled: &enabled,
					Port:    &portMetrics,
				},
				Health: kafscalev1.LfsProxyHealthSpec{
					Enabled: &enabled,
					Port:    &portHealth,
				},
				S3: kafscalev1.LfsProxyS3Spec{
					Namespace:    "lfs-ns",
					MaxBlobSize:  &maxBlob,
					ChunkSize:    &chunkSize,
					EnsureBucket: &enabled,
				},
			},
		},
	}
	scheme := testScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme}

	if err := r.reconcileLfsProxyDeployment(context.Background(), cluster, []string{"http://etcd:2379"}); err != nil {
		t.Fatalf("reconcile lfs proxy deployment: %v", err)
	}

	deploy := &appsv1.Deployment{}
	assertFound(t, c, deploy, cluster.Namespace, lfsProxyName(cluster))
	if len(deploy.Spec.Template.Spec.Containers) != 1 {
		t.Fatalf("expected 1 container, got %d", len(deploy.Spec.Template.Spec.Containers))
	}
	container := deploy.Spec.Template.Spec.Containers[0]
	if got := envValue(container.Env, "KAFSCALE_LFS_PROXY_ADDR"); got != ":19092" {
		t.Fatalf("expected proxy addr, got %q", got)
	}
	if got := envValue(container.Env, "KAFSCALE_LFS_PROXY_S3_BUCKET"); got != "bucket" {
		t.Fatalf("expected bucket env, got %q", got)
	}
	if got := envValue(container.Env, "KAFSCALE_LFS_PROXY_S3_REGION"); got != "us-east-1" {
		t.Fatalf("expected region env, got %q", got)
	}
	if got := envValue(container.Env, "KAFSCALE_LFS_PROXY_HTTP_ADDR"); got != ":18080" {
		t.Fatalf("expected http addr, got %q", got)
	}
	var apiKeyEnv *corev1.EnvVar
	for i := range container.Env {
		if container.Env[i].Name == "KAFSCALE_LFS_PROXY_HTTP_API_KEY" {
			apiKeyEnv = &container.Env[i]
			break
		}
	}
	if apiKeyEnv == nil || apiKeyEnv.ValueFrom == nil || apiKeyEnv.ValueFrom.SecretKeyRef == nil {
		t.Fatalf("expected api key secret ref")
	}
	if apiKeyEnv.ValueFrom.SecretKeyRef.Name != "lfs-api" || apiKeyEnv.ValueFrom.SecretKeyRef.Key != "token" {
		t.Fatalf("unexpected api key secret ref: %v", apiKeyEnv.ValueFrom.SecretKeyRef)
	}
}

func TestReconcileLfsProxyService(t *testing.T) {
	enabled := true
	portKafka := int32(19092)
	portHTTP := int32(18080)
	cluster := &kafscalev1.KafscaleCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default"},
		Spec: kafscalev1.KafscaleClusterSpec{
			Brokers: kafscalev1.BrokerSpec{},
			S3:      kafscalev1.S3Spec{Bucket: "bucket", Region: "us-east-1", CredentialsSecretRef: "creds"},
			LfsProxy: kafscalev1.LfsProxySpec{
				Enabled: true,
				Service: kafscalev1.LfsProxyServiceSpec{
					Type:        string(corev1.ServiceTypeLoadBalancer),
					Annotations: map[string]string{"cloud.example.com/lb": "external"},
					Port:        &portKafka,
				},
				HTTP: kafscalev1.LfsProxyHTTPSpec{Enabled: &enabled, Port: &portHTTP},
			},
		},
	}
	scheme := testScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme}

	if err := r.reconcileLfsProxyService(context.Background(), cluster); err != nil {
		t.Fatalf("reconcile lfs proxy service: %v", err)
	}

	svc := &corev1.Service{}
	assertFound(t, c, svc, cluster.Namespace, lfsProxyName(cluster))
	if svc.Spec.Type != corev1.ServiceTypeLoadBalancer {
		t.Fatalf("expected service type LoadBalancer, got %s", svc.Spec.Type)
	}
	if len(svc.Spec.Ports) != 2 {
		t.Fatalf("expected 2 service ports, got %d", len(svc.Spec.Ports))
	}
}

func TestServiceParsingHelpers(t *testing.T) {
	if got := parseServiceType("LoadBalancer"); got != corev1.ServiceTypeLoadBalancer {
		t.Fatalf("expected LoadBalancer, got %q", got)
	}
	if got := parseServiceType("NodePort"); got != corev1.ServiceTypeNodePort {
		t.Fatalf("expected NodePort, got %q", got)
	}
	if got := parseServiceType("ClusterIP"); got != corev1.ServiceTypeClusterIP {
		t.Fatalf("expected ClusterIP, got %q", got)
	}
	if got := parseServiceType("unknown"); got != "" {
		t.Fatalf("expected empty service type, got %q", got)
	}
	if got := parseExternalTrafficPolicy("Local"); got != corev1.ServiceExternalTrafficPolicyTypeLocal {
		t.Fatalf("expected Local, got %q", got)
	}
	if got := parseExternalTrafficPolicy("Cluster"); got != corev1.ServiceExternalTrafficPolicyTypeCluster {
		t.Fatalf("expected Cluster, got %q", got)
	}
	if got := parseExternalTrafficPolicy("unknown"); got != "" {
		t.Fatalf("expected empty external traffic policy, got %q", got)
	}
}

func TestReconcileBrokerReadiness(t *testing.T) {
	ctx := context.Background()
	cluster := &kafscalev1.KafscaleCluster{ObjectMeta: metav1.ObjectMeta{Name: "ready", Namespace: "default"}}
	scheme := testScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster).Build()
	r := &ClusterReconciler{Client: c, Scheme: scheme}
	for _, upgrading := range []bool{false, true} {
		if err := r.reconcileBrokerDeployment(ctx, cluster, []string{"http://etcd:2379"}); err != nil {
			t.Fatal(err)
		}
		var sts appsv1.StatefulSet
		if err := c.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: "ready-broker"}, &sts); err != nil {
			t.Fatal(err)
		}
		container := sts.Spec.Template.Spec.Containers[0]
		probe := container.ReadinessProbe
		if probe == nil || probe.HTTPGet == nil || probe.HTTPGet.Path != "/readyz" || probe.HTTPGet.Port.StrVal != "metrics" || probe.TimeoutSeconds != 2 || probe.PeriodSeconds != 5 || probe.FailureThreshold != 3 {
			t.Fatalf("upgrade=%v readiness=%+v", upgrading, probe)
		}
		if container.LivenessProbe != nil {
			t.Fatal("dependency failure must not restart the broker")
		}
		if !upgrading {
			sts.Spec.Template.Spec.Containers[0].ReadinessProbe = nil
			if err := c.Update(ctx, &sts); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestBrokerTerminationGraceSeconds(t *testing.T) {
	cases := map[string]int64{"": 60, "abc": 60, "0": 60, "-5": 60, "30": 60, "31": 31, "90": 90, " 120 ": 120}
	for value, want := range cases {
		t.Setenv(operatorBrokerTerminationGraceEnv, value)
		if got := brokerTerminationGraceSeconds(); got != want {
			t.Fatalf("value %q gave %d, want %d", value, got, want)
		}
		if flush := brokerShutdownFlushSeconds(); flush != want-brokerShutdownReserveSeconds || flush < 1 {
			t.Fatalf("value %q gave flush budget %d", value, flush)
		}
	}
}

func TestReconcileBrokerSetsTerminationGracePeriod(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		env   string
		grace int64
		flush string
	}{
		{"", 60, "30"},
		{"90", 90, "60"},
	} {
		t.Setenv(operatorBrokerTerminationGraceEnv, tc.env)
		cluster := &kafscalev1.KafscaleCluster{ObjectMeta: metav1.ObjectMeta{Name: "grace", Namespace: "default"}}
		scheme := testScheme(t)
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster).Build()
		r := &ClusterReconciler{Client: c, Scheme: scheme}
		if err := r.reconcileBrokerDeployment(ctx, cluster, []string{"http://etcd:2379"}); err != nil {
			t.Fatal(err)
		}
		var sts appsv1.StatefulSet
		if err := c.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: "grace-broker"}, &sts); err != nil {
			t.Fatal(err)
		}
		if g := sts.Spec.Template.Spec.TerminationGracePeriodSeconds; g == nil || *g != tc.grace {
			t.Fatalf("env %q: grace period %v, want %d", tc.env, g, tc.grace)
		}
		flush := ""
		for _, env := range sts.Spec.Template.Spec.Containers[0].Env {
			if env.Name == brokerShutdownFlushEnv {
				flush = env.Value
			}
		}
		if flush != tc.flush {
			t.Fatalf("env %q: flush budget %q, want %q", tc.env, flush, tc.flush)
		}
	}
}
