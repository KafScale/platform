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
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestProxyTLSPolicyAPI(t *testing.T) {
	if os.Getenv("KAFSCALE_E2E_AUTH") != "1" {
		t.Skip("set KAFSCALE_E2E_AUTH=1 with Kubernetes 1.35 envtest assets")
	}
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Fatal("KUBEBUILDER_ASSETS is required")
	}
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
	scheme := testScheme(t)
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	if err := RunProxyTLSFloorJob(ctx, c, FloorJobOptions{Timeout: time.Minute}); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "acl", Namespace: "default"}, Data: map[string][]byte{"acl.json": []byte(`{"default_policy":"deny"}`)}}); err != nil {
		t.Fatal(err)
	}

	cluster := pqCluster(authn.TLSProfileStrict, true)
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatal(err)
	}
	// Verify the API server preserves the generation used by the Guard view.
	cluster.Status.Conditions = []metav1.Condition{{Type: "KafscaleClusterCRDCurrent", Status: metav1.ConditionTrue, Reason: "Current", Message: "current", ObservedGeneration: cluster.Generation, LastTransitionTime: metav1.Now()}}
	if err := c.Status().Update(ctx, cluster); err != nil {
		t.Fatal(err)
	}
	var roundTrip kafscalev1.KafscaleCluster
	if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), &roundTrip); err != nil {
		t.Fatal(err)
	}
	if len(roundTrip.Status.Conditions) != 1 || roundTrip.Status.Conditions[0].ObservedGeneration != cluster.Generation || cluster.Generation < 1 {
		t.Fatal("observedGeneration was pruned", roundTrip.Status.Conditions)
	}
	update := func(change func(*kafscalev1.ProxyTLSPQSpec)) error {
		return retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var stored kafscalev1.KafscaleCluster
			if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), &stored); err != nil {
				return err
			}
			change(&stored.Spec.Proxy.TLS.PQ)
			return c.Update(ctx, &stored)
		})
	}
	for name, change := range map[string]func(*kafscalev1.ProxyTLSPQSpec){
		"pq-strict to hybrid-cnsa": func(pq *kafscalev1.ProxyTLSPQSpec) { pq.Profile = authn.TLSProfileHybridCNSA },
		"pq-strict to none":        func(pq *kafscalev1.ProxyTLSPQSpec) { pq.Profile = "" },
		"requirePQ to false":       func(pq *kafscalev1.ProxyTLSPQSpec) { pq.RequirePQ = false },
		"remove the policy":        func(pq *kafscalev1.ProxyTLSPQSpec) { *pq = kafscalev1.ProxyTLSPQSpec{} },
	} {
		if err := update(change); err == nil || !strings.Contains(err.Error(), "allowDowngrade") {
			t.Fatalf("%s accepted without allowDowngrade: %v", name, err)
		}
	}
	if err := update(func(pq *kafscalev1.ProxyTLSPQSpec) { pq.Profile = "cnsa2" }); err == nil {
		t.Fatal("unknown profile accepted")
	}

	r := &ClusterReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
	manager, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}, HealthProbeBindAddress: "0"})
	if err != nil {
		t.Fatal(err)
	}
	if err := ctrl.NewControllerManagedBy(manager).Named("proxy-tls-pq-api-test").For(&kafscalev1.KafscaleCluster{}).Owns(&appsv1.Deployment{}).Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (ctrl.Result, error) {
		var cluster kafscalev1.KafscaleCluster
		if err := c.Get(ctx, req.NamespacedName, &cluster); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		if err := r.reconcileLfsProxyDeployment(ctx, &cluster, nil); err != nil {
			return ctrl.Result{}, err
		}
		if err := c.Status().Update(ctx, &cluster); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	})); err != nil {
		t.Fatal(err)
	}
	watchCtx, cancelWatch := context.WithCancel(context.Background())
	managerDone := make(chan error, 1)
	go func() { managerDone <- manager.Start(watchCtx) }()
	t.Cleanup(func() {
		cancelWatch()
		if err := <-managerDone; err != nil {
			t.Error(err)
		}
	})
	waitForPolicy := func(profile, requirePQ string) {
		t.Helper()
		waitUntil(t, "proxy Deployment policy "+profile+" "+requirePQ, func() bool {
			deployment := &appsv1.Deployment{}
			if err := c.Get(ctx, client.ObjectKey{Namespace: "default", Name: lfsProxyName(cluster)}, deployment); err != nil {
				return false
			}
			env := deployment.Spec.Template.Spec.Containers[0].Env
			return envValue(env, authn.TLSProfileEnv) == profile && envValue(env, authn.TLSRequirePQEnv) == requirePQ
		})
	}
	waitForPolicy(authn.TLSProfileStrict, "true")

	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		deployment := &appsv1.Deployment{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: "default", Name: lfsProxyName(cluster)}, deployment); err != nil {
			return err
		}
		container := &deployment.Spec.Template.Spec.Containers[0]
		for i := range container.Env {
			switch container.Env[i].Name {
			case authn.TLSProfileEnv:
				container.Env[i].Value = ""
			case authn.TLSRequirePQEnv:
				container.Env[i].Value = "false"
			}
		}
		deployment.Spec.Template.Spec.InitContainers = []corev1.Container{{Name: "i", Image: "busybox:1.36"}}
		return c.Update(ctx, deployment)
	}); err != nil {
		t.Fatal(err)
	}
	waitForPolicy(authn.TLSProfileStrict, "true")
	waitUntil(t, "the added init container removed", func() bool {
		deployment := &appsv1.Deployment{}
		return c.Get(ctx, client.ObjectKey{Namespace: "default", Name: lfsProxyName(cluster)}, deployment) == nil && len(deployment.Spec.Template.Spec.InitContainers) == 0
	})

	if err := update(func(pq *kafscalev1.ProxyTLSPQSpec) {
		*pq = kafscalev1.ProxyTLSPQSpec{Profile: authn.TLSProfileHybridCNSA, AllowDowngrade: true}
	}); err != nil {
		t.Fatal("downgrade with allowDowngrade rejected", err)
	}
	waitForPolicy(authn.TLSProfileHybridCNSA, "false")
	if err := update(func(pq *kafscalev1.ProxyTLSPQSpec) { pq.AllowDowngrade = false }); err != nil {
		t.Fatal(err)
	}
	if err := update(func(pq *kafscalev1.ProxyTLSPQSpec) { pq.Profile = authn.TLSProfileStrict }); err != nil {
		t.Fatal("upgrade rejected", err)
	}
	waitForPolicy(authn.TLSProfileStrict, "false")

	noTLS := pqCluster(authn.TLSProfileHybridCNSA, false)
	noTLS.Name = "pq-notls"
	noTLS.Spec.Security.TLSSecretRef = ""
	if err := c.Create(ctx, noTLS); err == nil || !strings.Contains(err.Error(), "tlsSecretRef") {
		t.Fatal("policy without tlsSecretRef accepted", err)
	}

	if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), cluster); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, cluster); err != nil {
		t.Fatal(err)
	}
	deployment := &appsv1.Deployment{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: "default", Name: lfsProxyName(cluster)}, deployment); err == nil {
		_ = c.Delete(ctx, deployment)
	}
	recreated := pqCluster("", false)
	if err := c.Create(ctx, recreated); err != nil {
		t.Fatal(err)
	}
	waitForPolicy(authn.TLSProfileStrict, "false")
	waitUntil(t, "blocked condition after recreate", func() bool {
		var stored kafscalev1.KafscaleCluster
		if err := c.Get(ctx, client.ObjectKeyFromObject(recreated), &stored); err != nil {
			return false
		}
		cond := meta.FindStatusCondition(stored.Status.Conditions, proxyTLSDowngradeBlockedCondition)
		return cond != nil && cond.Status == metav1.ConditionTrue
	})
}

func waitUntil(t *testing.T, what string, done func() bool) {
	t.Helper()
	err := wait.PollUntilContextTimeout(context.Background(), 20*time.Millisecond, 10*time.Second, true, func(context.Context) (bool, error) {
		return done(), nil
	})
	if err != nil {
		t.Fatal("timed out waiting for", what)
	}
}
