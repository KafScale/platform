// Copyright 2025-2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func TestADowngradeWrittenWhileATenantHadAccessWaitsForTheRotationAPI(t *testing.T) {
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
	scheme := guardScheme(t)
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(proxyTLSGuardEnv, "true")
	if err := RunProxyTLSFloorJob(context.Background(), c, FloorJobOptions{Timeout: time.Minute}); err != nil {
		t.Fatal(err)
	}
	runDowngradeAfterAccessRemoval(t, c, &ClusterReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(500)})
}

// Run combined resource changes against a real API, then retry with a fresh
// reconciler to prove authorization lives in the floor rather than in memory.
func TestDowngradeRetryAPI(t *testing.T) {
	if os.Getenv("KAFSCALE_E2E_AUTH") != "1" || os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("set KAFSCALE_E2E_AUTH=1 with Kubernetes 1.35 envtest assets")
	}
	for _, name := range []string{"metrics", "namespace", "metrics-only", "lfs-only"} {
		move := name == "namespace"
		onlyRemoval := name == "metrics-only" || name == "lfs-only"
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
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
			c, err := client.NewWithWatch(cfg, client.Options{Scheme: scheme})
			if err != nil {
				t.Fatal(err)
			}
			r := &ClusterReconciler{Client: c, Scheme: scheme}
			if err := RunProxyTLSFloorJob(ctx, c, FloorJobOptions{Timeout: time.Minute}); err != nil {
				t.Fatal(err)
			}
			f := newDowngradeFlow(t, c, r)
			f.reconcile()
			f.reconcile()
			cluster := f.cluster
			if !onlyRemoval {
				cluster.Spec.Proxy.TLS.PQ.Profile = authn.TLSProfileHybridCNSA
			}
			if name == "lfs-only" {
				cluster.Spec.LfsProxy.Enabled = false
			}
			cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = true
			disabled := false
			cluster.Spec.LfsProxy.Metrics.Enabled = &disabled
			if move {
				cluster.Spec.LfsProxy.Namespace = "px-next"
				if err := c.Create(ctx, optedInNamespace("px-next", cluster)); err != nil {
					t.Fatal(err)
				}
				for _, secret := range []string{"acl", "tls", "identity"} {
					obj := &corev1.Secret{}
					if err := c.Get(ctx, client.ObjectKey{Namespace: "px", Name: secret}, obj); err != nil {
						t.Fatal(err)
					}
					obj.Namespace = "px-next"
					obj.ResourceVersion = ""
					obj.UID = ""
					if err := c.Create(ctx, obj); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := c.Update(ctx, cluster); err != nil {
				t.Fatal(err)
			}
			boom := errors.New("injected API write failure")
			funcs := failOn(boom, "delete", "Service")
			if move {
				funcs = &interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if _, ok := obj.(*appsv1.Deployment); ok {
						return boom
					}
					return c.Create(ctx, obj, opts...)
				}}
			}
			r.Client = interceptor.NewClient(c, *funcs)
			if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"http://etcd:2379"}); !errors.Is(err, boom) {
				t.Fatalf("expected injected failure: %v", err)
			}
			floor, err := r.loadProxyTLSFloor(ctx, cluster)
			if err != nil || floor == nil || floor.GetAnnotations()[proxyTLSDowngradePendingAnnotation] != "true" {
				t.Fatal("pending consent missing", floor, err)
			}
			f.r = &ClusterReconciler{Client: c, Scheme: scheme}
			f.reconcile()
			deployment := &appsv1.Deployment{}
			key := client.ObjectKey{Namespace: proxyNamespace(cluster), Name: lfsProxyName(cluster)}
			if name == "lfs-only" {
				if err := c.Get(ctx, key, deployment); !apierrors.IsNotFound(err) {
					t.Fatal("Deployment remains", err)
				}
			} else {
				if err := c.Get(ctx, key, deployment); err != nil {
					t.Fatal(err)
				}
				want := authn.TLSProfileHybridCNSA
				if onlyRemoval {
					want = authn.TLSProfileStrict
				}
				if proxyTLSEnvPolicy(deployment.Spec.Template.Spec.Containers[0].Env).Profile != want {
					t.Fatal("wrong policy after restart")
				}
			}
			floor, err = f.r.loadProxyTLSFloor(ctx, cluster)
			if err != nil || floor == nil || floor.GetAnnotations()[proxyTLSDowngradeArmedAnnotation] != "" || floor.GetAnnotations()[proxyTLSDowngradePendingAnnotation] != "" {
				t.Fatal("consent was not consumed", floor, err)
			}
			floors, err := f.r.clusterFloors(ctx, cluster)
			if err != nil || len(floors) != 1 {
				t.Fatal("old floor remains", len(floors), err)
			}
			// The successful retry must also finish the metrics Service removal.
			services := &corev1.ServiceList{}
			if err := c.List(ctx, services, client.InNamespace(proxyNamespace(cluster)), client.MatchingLabels(lfsProxyLabels(cluster))); err != nil {
				t.Fatal(err)
			}
			for _, svc := range services.Items {
				if svc.Name == lfsProxyMetricsName(cluster) {
					t.Fatal("metrics Service remains")
				}
			}
			if onlyRemoval {
				cluster = f.cluster
				cluster.Spec.LfsProxy.Enabled = true
				cluster.Spec.Proxy.TLS.PQ.Profile = authn.TLSProfileHybridCNSA
				if err := c.Update(ctx, cluster); err != nil {
					t.Fatal(err)
				}
				f.reconcile()
				if err := c.Get(ctx, key, deployment); err != nil {
					t.Fatal(err)
				}
				if proxyTLSEnvPolicy(deployment.Spec.Template.Spec.Containers[0].Env).Profile != authn.TLSProfileStrict {
					t.Fatal("subsequent downgrade reused consumed consent")
				}
			}
		})
	}
}
