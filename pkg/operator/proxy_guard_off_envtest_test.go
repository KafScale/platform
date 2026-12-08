//go:build e2e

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

package operator

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func TestProxyGuardOffRolloutAPI(t *testing.T) {
	if os.Getenv("KAFSCALE_E2E_AUTH") != "1" {
		t.Skip("set KAFSCALE_E2E_AUTH=1 with Kubernetes envtest assets")
	}
	t.Setenv(proxyTLSGuardEnv, "true")
	t.Setenv(proxyOperatorReleaseEnv, "default.qa")
	t.Setenv(proxyTLSPodPolicyEnv, "default-qa-operator-proxy-pod")
	t.Setenv(authn.GuardConsoleUserEnv, "")
	env := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "deploy", "helm", "kafscale", "crds")}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	scheme := guardScheme(t)
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := RunProxyTLSFloorJob(ctx, c, FloorJobOptions{Timeout: time.Minute}); err != nil {
		t.Fatal(err)
	}
	for _, ns := range []string{"tenant", "px"} {
		namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}
		if ns == "px" {
			namespace.Annotations = map[string]string{proxyForAnnotation: "tenant/rollout"}
		}
		if err := c.Create(ctx, namespace); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "px"}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "acl", Namespace: "px"}, Data: map[string][]byte{"acl.json": []byte(`{"default_policy":"deny"}`)}}); err != nil {
		t.Fatal(err)
	}
	cluster := dedicated("rollout", "tenant", "px")
	cluster.UID = ""
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatal(err)
	}
	r := &ClusterReconciler{Client: c, Scheme: scheme}
	if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
		t.Fatal(err)
	}
	chart := filepath.Join("..", "..", "deploy", "helm", "kafscale")
	output, err := exec.Command("helm", "template", "qa", chart, "--namespace", "default", "--set", "operator.proxyTLSFloorGuard.enabled=true", "--set", "proxy.guard.allowedImages[0]=ghcr.io/kafscale/kafscale-proxy:v2.3.1", "--show-only", "templates/operator-tls-floor-guard.yaml", "--show-only", "templates/serviceaccount.yaml", "--show-only", "templates/clusterrole.yaml", "--show-only", "templates/clusterrolebinding.yaml").CombinedOutput()
	if err != nil {
		t.Fatal(err, string(output))
	}
	decoder := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(output), 4096)
	for {
		obj := &unstructured.Unstructured{}
		if err := decoder.Decode(obj); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		if obj.GetKind() != "" {
			if obj.GetKind() == "ServiceAccount" {
				obj.SetNamespace("default")
			}
			if err := c.Create(ctx, obj); err != nil {
				t.Fatal(err)
			}
		}
	}
	deployment := &appsv1.Deployment{}
	key := client.ObjectKey{Namespace: "px", Name: lfsProxyName(cluster)}
	if err := c.Get(ctx, key, deployment); err != nil {
		t.Fatal(err)
	}
	bad := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "missing-guard", Namespace: "px", Labels: deployment.Spec.Template.Labels}, Spec: *deployment.Spec.Template.Spec.DeepCopy()}
	envVars := bad.Spec.Containers[0].Env[:0]
	for _, entry := range bad.Spec.Containers[0].Env {
		if entry.Name != authn.TLSGuardEnv {
			envVars = append(envVars, entry)
		}
	}
	bad.Spec.Containers[0].Env = envVars
	if err := wait.PollUntilContextTimeout(ctx, 50*time.Millisecond, 20*time.Second, true, func(ctx context.Context) (bool, error) {
		err := c.Create(ctx, bad.DeepCopy(), client.DryRunAll)
		return err != nil && strings.Contains(err.Error(), "pq-strict requires KAFSCALE_PROXY_TLS_GUARD=true"), nil
	}); err != nil {
		t.Fatal("the retained strict admission policy did not activate", err)
	}
	operatorConfig := rest.CopyConfig(cfg)
	operatorConfig.Impersonate = rest.ImpersonationConfig{UserName: "system:serviceaccount:default:qa-kafscale", Groups: []string{"system:serviceaccounts", "system:serviceaccounts:default", "system:authenticated"}}
	operatorClient, err := client.New(operatorConfig, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	if err := wait.PollUntilContextTimeout(ctx, 50*time.Millisecond, 10*time.Second, true, func(ctx context.Context) (bool, error) {
		err := operatorClient.Get(ctx, client.ObjectKeyFromObject(newProxyTLSFloor(cluster)), newProxyTLSFloor(cluster))
		if apierrors.IsForbidden(err) {
			return false, nil
		}
		return err == nil, err
	}); err != nil {
		t.Fatal(err)
	}
	r.Client = operatorClient
	t.Setenv(proxyTLSGuardEnv, "false")
	t.Setenv(proxyOperatorReleaseEnv, "")
	t.Setenv(proxyTLSPodPolicyEnv, "")
	offOutput, err := exec.Command("helm", "template", "qa", chart, "--namespace", "default", "--set", "operator.proxyTLSFloorGuard.enabled=false", "--show-only", "templates/operator-deployment.yaml").CombinedOutput()
	if err != nil {
		t.Fatal(err, string(offOutput))
	}
	var offOperator appsv1.Deployment
	if err := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(offOutput), 4096).Decode(&offOperator); err != nil {
		t.Fatal(err)
	}
	for _, entry := range offOperator.Spec.Template.Spec.Containers[0].Env {
		if entry.Name == proxyOperatorReleaseEnv || entry.Name == proxyTLSPodPolicyEnv {
			t.Setenv(entry.Name, entry.Value)
		}
	}
	image := "ghcr.io/kafscale/kafscale-proxy:v2.3.1"
	t.Setenv(proxyTLSAllowedImagesEnv, image)
	cluster.Spec.LfsProxy.Image = image
	cluster.Spec.Security.TLSSecretRef = "tls-rotated"
	for _, name := range []string{"updated", "recreated"} {
		if name == "recreated" {
			if err := c.Delete(ctx, deployment); err != nil {
				t.Fatal(err)
			}
		}
		if err := r.reconcileLfsProxyDeployment(ctx, cluster, nil); err != nil {
			t.Fatal("guard-off proxy update was denied", err)
		}
		if err := c.Get(ctx, key, deployment); err != nil {
			t.Fatal(err)
		}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "px", Labels: deployment.Spec.Template.Labels}, Spec: *deployment.Spec.Template.Spec.DeepCopy()}
		if err := c.Create(ctx, pod); err != nil {
			t.Fatal("retained policy denied the new proxy Pod", err)
		}
	}
	fresh := dedicated("fresh", "tenant", "fresh-px")
	fresh.UID = ""
	for _, obj := range []client.Object{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "fresh-px", Annotations: map[string]string{proxyForAnnotation: "tenant/fresh"}}},
		&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "fresh-px"}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "acl", Namespace: "fresh-px"}, Data: map[string][]byte{"acl.json": []byte(`{"default_policy":"deny"}`)}},
		fresh,
	} {
		if err := c.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.reconcileLfsProxyDeployment(ctx, fresh, nil); err != nil {
		t.Fatal("new strict cluster could not reconcile with retained admission", err)
	}
	var freshDeployment appsv1.Deployment
	if err := c.Get(ctx, client.ObjectKey{Namespace: "fresh-px", Name: lfsProxyName(fresh)}, &freshDeployment); err != nil {
		t.Fatal(err)
	}
	freshPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "first", Namespace: "fresh-px", Labels: freshDeployment.Spec.Template.Labels}, Spec: *freshDeployment.Spec.Template.Spec.DeepCopy()}
	if err := c.Create(ctx, freshPod); err != nil {
		t.Fatal("retained policy denied the first Pod of a new strict cluster", err)
	}

	for _, obj := range []client.Object{
		&rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "cluster-owner", Namespace: "tenant"}, Rules: []rbacv1.PolicyRule{{APIGroups: []string{"kafscale.io"}, Resources: []string{"kafscaleclusters"}, Verbs: []string{"get", "update"}}}},
		&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "cluster-owner", Namespace: "tenant"}, RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "cluster-owner"}, Subjects: []rbacv1.Subject{{Kind: "User", APIGroup: rbacv1.GroupName, Name: "tenant-owner"}}},
	} {
		if err := c.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	tenantConfig := rest.CopyConfig(cfg)
	tenantConfig.Impersonate = rest.ImpersonationConfig{UserName: "tenant-owner", Groups: []string{"system:authenticated"}}
	tenant, err := client.New(tenantConfig, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	if err := wait.PollUntilContextTimeout(ctx, 50*time.Millisecond, 10*time.Second, true, func(ctx context.Context) (bool, error) {
		err := tenant.Get(ctx, client.ObjectKeyFromObject(fresh), fresh)
		if apierrors.IsForbidden(err) {
			return false, nil
		}
		return err == nil, err
	}); err != nil {
		t.Fatal(err)
	}
	fresh.Spec.Proxy.TLS.PQ.Profile = "hybrid-cnsa"
	fresh.Spec.Proxy.TLS.PQ.AllowDowngrade = true
	if err := tenant.Update(ctx, fresh); err == nil || !strings.Contains(err.Error(), "only a cluster admin may lower spec.proxy.tls.pq") {
		t.Fatal("tenant could lower a retained strict policy with Guard off", err)
	}
	if floorPolicy(t, c, fresh).Profile != authn.TLSProfileStrict {
		t.Fatal("tenant downgrade changed the retained floor")
	}

}
