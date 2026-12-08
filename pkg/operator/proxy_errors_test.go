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
	"errors"
	"testing"

	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func kindOf(obj client.Object) string {
	if u, ok := obj.(*unstructured.Unstructured); ok {
		return u.GetKind()
	}
	switch obj.(type) {
	case *appsv1.Deployment:
		return "Deployment"
	case *corev1.Service:
		return "Service"
	}
	return ""
}

func TestProxyReconcileErrorsSurface(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	boom := errors.New("boom")
	cases := map[string]func(op string, obj client.Object, floorGets *int) bool{
		"create deployment": func(op string, obj client.Object, _ *int) bool { return op == "create" && kindOf(obj) == "Deployment" },
		"create service":    func(op string, obj client.Object, _ *int) bool { return op == "create" && kindOf(obj) == "Service" },
		"get floor": func(op string, obj client.Object, _ *int) bool {
			return op == "get" && kindOf(obj) == "ClusterProxyTLSFloor"
		},
		"get floor again": func(op string, obj client.Object, n *int) bool {
			if op == "get" && kindOf(obj) == "ClusterProxyTLSFloor" {
				*n++
				return *n >= 2
			}
			return false
		},
	}
	for name, fail := range cases {
		floorGets := 0
		cluster := pqCluster(authn.TLSProfileStrict, false)
		cluster.Spec.LfsProxy.AllowSharedNamespace = true
		funcs := &interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if fail("get", obj, &floorGets) {
					return boom
				}
				return c.Get(ctx, key, obj, opts...)
			},
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if fail("create", obj, &floorGets) {
					return boom
				}
				return c.Create(ctx, obj, opts...)
			},
		}
		_, _, r := guardReconciler(t, cluster, funcs)
		if err := r.reconcileLfsProxyResources(ctx, cluster, []string{"etcd:2379"}); !errors.Is(err, boom) {
			t.Fatal(name, err)
		}
	}
}

func TestProxyDeleteErrorsSurface(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("boom")
	for _, kind := range []string{"Deployment", "Service"} {
		cluster := pqCluster(authn.TLSProfileStrict, false)
		cluster.Spec.LfsProxy.Enabled = false
		funcs := &interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if kindOf(obj) == kind {
				return boom
			}
			return c.Delete(ctx, obj, opts...)
		}}
		_, _, r := guardReconciler(t, cluster, funcs, proxyServiceFor(cluster, lfsProxyMetricsName(cluster), nil), proxyServiceFor(cluster, lfsProxyName(cluster), nil), proxyDeploymentFor(cluster))
		if err := r.reconcileLfsProxyResources(ctx, cluster, nil); !errors.Is(err, boom) {
			t.Fatal(kind, err)
		}
	}
	cluster := pqCluster(authn.TLSProfileStrict, false)
	cluster.Spec.LfsProxy.Enabled = false
	failing := &interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
		if kindOf(obj) == "Service" && obj.GetName() == lfsProxyName(cluster) {
			return boom
		}
		return c.Delete(ctx, obj, opts...)
	}}
	_, _, r := guardReconciler(t, cluster, failing, proxyServiceFor(cluster, lfsProxyName(cluster), nil))
	if err := r.deleteLfsProxyResources(ctx, cluster); !errors.Is(err, boom) {
		t.Fatal("a failing delete of the proxy Service must surface", err)
	}
}

func TestDeleteProxyServiceReleaseFailureSurfaces(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	boom := errors.New("boom")
	cluster := pqCluster(authn.TLSProfileStrict, false)
	cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = true
	deleted := false
	funcs := &interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			err := c.Delete(ctx, obj, opts...)
			deleted = deleted || kindOf(obj) == "Service"
			return err
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if deleted && kindOf(obj) == "ClusterProxyTLSFloor" {
				return boom
			}
			return c.Update(ctx, obj, opts...)
		},
	}
	c, _, r := guardReconciler(t, cluster, funcs, proxyServiceFor(cluster, lfsProxyMetricsName(cluster), nil))
	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, lfsProxyImage, true); err != nil {
		t.Fatal(err)
	}
	if err := r.deleteLfsProxyMetricsService(ctx, cluster); !errors.Is(err, boom) {
		t.Fatal("a failure to release the floor annotation must surface", err)
	}
	assertNotFound(t, c, &corev1.Service{}, cluster.Namespace, lfsProxyMetricsName(cluster))
}

func TestSetFloorAllowIsIdempotent(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	cluster := pqCluster(authn.TLSProfileStrict, false)
	c, _, r := guardReconciler(t, cluster, nil)
	if err := r.applyProxyTLSFloor(ctx, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, lfsProxyImage, false); err != nil {
		t.Fatal(err)
	}
	bare := liveFloor(t, c, cluster)
	bare.SetAnnotations(nil)
	if err := c.Update(ctx, bare); err != nil {
		t.Fatal(err)
	}
	if changed, err := r.setFloorAllowIn(ctx, proxyNamespace(cluster), cluster, false); err != nil || changed {
		t.Fatal("a floor without the annotation needs no release", changed, err)
	}
	if changed, err := r.setFloorAllowIn(ctx, proxyNamespace(cluster), cluster, true); err != nil || !changed {
		t.Fatal(changed, err)
	}
	if changed, err := r.setFloorAllowIn(ctx, proxyNamespace(cluster), cluster, true); err != nil || changed {
		t.Fatal("a floor that already carries the annotation needs no second write", changed, err)
	}
}

func TestProxyPreflightReadErrorSurfaces(t *testing.T) {
	boom := errors.New("boom")
	for _, kind := range []string{"Deployment", "Service"} {
		cluster := pqCluster(authn.TLSProfileStrict, false)
		funcs := &interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if kindOf(obj) == kind {
				return boom
			}
			return c.Get(ctx, key, obj, opts...)
		}}
		_, _, r := guardReconciler(t, cluster, funcs)
		if err := r.reconcileLfsProxyResources(context.Background(), cluster, []string{"etcd:2379"}); !errors.Is(err, boom) {
			t.Fatal(kind, err)
		}
	}
}

func TestProxyTLSConsentReadErrorsPreserveAuthorization(t *testing.T) {
	for _, operation := range []string{"prepare", "finish"} {
		for _, read := range []string{"get", "list"} {
			t.Run(operation+"/"+read, func(t *testing.T) {
				ctx := context.Background()
				t.Setenv(proxyTLSGuardEnv, "true")
				cluster, ns := gateCluster("px")
				cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = true
				c, _, r := plainReconciler(t, cluster, nil, ns)
				if err := r.applyProxyTLSFloorState(ctx, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, lfsProxyImage, true, true, true); err != nil {
					t.Fatal(err)
				}
				floor, err := r.loadProxyTLSFloor(ctx, cluster)
				if err != nil || floor == nil {
					t.Fatal("missing floor", err)
				}
				key := client.ObjectKeyFromObject(floor)
				if read == "list" {
					cluster.Spec.LfsProxy.Namespace = "px-next"
				}
				boom := errors.New("consent read failed")
				kind := "Unstructured"
				if read == "list" {
					kind = "UnstructuredList"
				}
				wrapReconciler(t, r, failOn(boom, read, kind))
				if operation == "prepare" {
					err = r.prepareProxyTLSConsent(ctx, cluster)
				} else {
					err = r.finishProxyTLSDowngrade(ctx, cluster)
				}
				if !errors.Is(err, boom) {
					t.Fatalf("consent read error was lost: %v", err)
				}
				if err := c.Get(ctx, key, floor); err != nil {
					t.Fatal(err)
				}
				if floor.GetAnnotations()[proxyTLSDowngradeArmedAnnotation] != "true" || floor.GetAnnotations()[proxyTLSDowngradePendingAnnotation] != "true" {
					t.Fatal("read failure changed persisted consent", floor.GetAnnotations())
				}
			})
		}
	}
}
