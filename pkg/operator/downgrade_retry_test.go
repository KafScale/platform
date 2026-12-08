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
	"testing"

	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestDowngradeConsentSurvivesPartialReconcile(t *testing.T) {
	for _, scenario := range []string{"policy", "image", "namespace", "metrics"} {
		for _, restart := range []bool{false, true} {
			name := scenario + "/retry"
			if restart {
				name = scenario + "/restart"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				t.Setenv(proxyTLSGuardEnv, "true")
				cluster, ns := gateCluster("px")
				c, _, r := plainReconciler(t, cluster, nil, ns)
				if err := r.writeLfsProxy(ctx, cluster, []string{"etcd:2379"}); err != nil {
					t.Fatal(err)
				}
				cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = true
				setBrokerCondition(cluster, metav1.ConditionTrue)
				if scenario == "image" {
					cluster.Spec.LfsProxy.Image = "registry.example/other:1"
				} else {
					cluster.Spec.Proxy.TLS.PQ.Profile = authn.TLSProfileHybridCNSA
				}
				if scenario == "namespace" {
					cluster.Spec.LfsProxy.Namespace = "px-next"
					if err := c.Create(ctx, namespaceObject("px-next", map[string]string{proxyForAnnotation: "tenant/demo"})); err != nil {
						t.Fatal(err)
					}
					if err := c.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "acl", Namespace: "px-next"}, Data: map[string][]byte{"acl.json": []byte(`{"default_policy":"deny"}`)}}); err != nil {
						t.Fatal(err)
					}
				}
				if scenario == "namespace" {
					if err := r.removeProxyOutside(ctx, cluster, proxyNamespace(cluster)); err != nil {
						t.Fatal(err)
					}
				}
				verb, kind := "update", "Deployment"
				if scenario == "namespace" {
					verb = "create"
				}
				if scenario == "metrics" {
					disabled := false
					cluster.Spec.LfsProxy.Metrics.Enabled = &disabled
					verb, kind = "delete", "Service"
				}
				boom := errors.New("injected write failure")
				funcs := failOn(boom, verb, kind)
				if scenario == "namespace" {
					funcs.Create = func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
						if _, ok := obj.(*appsv1.Deployment); ok {
							return boom
						}
						return c.Create(ctx, obj, opts...)
					}
				}
				wrapReconciler(t, r, funcs)
				if err := r.writeLfsProxy(ctx, cluster, []string{"etcd:2379"}); !errors.Is(err, boom) {
					t.Fatalf("expected injected error: %v", err)
				}
				floor, err := r.loadProxyTLSFloor(ctx, cluster)
				if err != nil || floor == nil {
					t.Fatal("missing floor", err)
				}
				if floor.GetAnnotations()[proxyTLSDowngradeArmedAnnotation] != "true" || floor.GetAnnotations()[proxyTLSDowngradePendingAnnotation] != "true" {
					t.Fatalf("consent lost after failure: %v", floor.GetAnnotations())
				}
				if restart {
					r = &ClusterReconciler{Client: c, Scheme: r.Scheme}
				} else {
					r.Client = c
				}
				if err := r.writeLfsProxy(ctx, cluster, []string{"etcd:2379"}); err != nil {
					t.Fatal(err)
				}
				deploy := &appsv1.Deployment{}
				if err := c.Get(ctx, client.ObjectKey{Namespace: proxyNamespace(cluster), Name: lfsProxyName(cluster)}, deploy); err != nil {
					t.Fatal(err)
				}
				if scenario == "image" {
					if deploy.Spec.Template.Spec.Containers[0].Image != cluster.Spec.LfsProxy.Image {
						t.Fatal("image was not retried")
					}
				} else if proxyTLSEnvPolicy(deploy.Spec.Template.Spec.Containers[0].Env).Profile != authn.TLSProfileHybridCNSA {
					t.Fatal("policy was not retried")
				}
				floor, err = r.loadProxyTLSFloor(ctx, cluster)
				if err != nil || floor == nil {
					t.Fatal(err)
				}
				if floor.GetAnnotations()[proxyTLSDowngradeArmedAnnotation] != "" || floor.GetAnnotations()[proxyTLSDowngradePendingAnnotation] != "" {
					t.Fatalf("successful reconcile did not consume consent: %v", floor.GetAnnotations())
				}
				if scenario == "namespace" {
					floors, err := r.clusterFloors(ctx, cluster)
					if err != nil || len(floors) != 1 {
						t.Fatal("old floor remains", len(floors), err)
					}
				}
				if scenario == "metrics" {
					err := c.Get(ctx, client.ObjectKey{Namespace: proxyNamespace(cluster), Name: lfsProxyMetricsName(cluster)}, &corev1.Service{})
					if !apierrors.IsNotFound(err) {
						t.Fatal("metrics Service remains", err)
					}
				}
			})
		}
	}
}

func TestResourceOnlyRemovalConsumesDowngradeConsent(t *testing.T) {
	for _, scenario := range []string{"metrics", "lfs", "namespace", "unchanged"} {
		for _, failure := range []string{"none", "pending", "resources", "finish"} {
			for _, later := range []string{"policy", "image"} {
				t.Run(scenario+"/"+failure+"/"+later, func(t *testing.T) {
					ctx := context.Background()
					t.Setenv(proxyTLSGuardEnv, "true")
					cluster, ns := gateCluster("px")
					c, _, r := plainReconciler(t, cluster, nil, ns)
					if err := r.writeLfsProxy(ctx, cluster, []string{"etcd:2379"}); err != nil {
						t.Fatal(err)
					}
					setBrokerCondition(cluster, metav1.ConditionTrue)
					cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = true
					disabled := false
					switch scenario {
					case "metrics":
						cluster.Spec.LfsProxy.Metrics.Enabled = &disabled
					case "lfs":
						cluster.Spec.LfsProxy.Enabled = false
					case "namespace":
						cluster.Spec.LfsProxy.Namespace = "px-next"
						if err := c.Create(ctx, namespaceObject("px-next", map[string]string{proxyForAnnotation: "tenant/demo"})); err != nil {
							t.Fatal(err)
						}
						if err := c.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "acl", Namespace: "px-next"}, Data: map[string][]byte{"acl.json": []byte(`{"default_policy":"deny"}`)}}); err != nil {
							t.Fatal(err)
						}
					}
					reconcile := func() error {
						if scenario == "lfs" {
							return r.deleteLfsProxyResources(ctx, cluster)
						}
						if scenario == "namespace" {
							if err := r.removeProxyOutside(ctx, cluster, proxyNamespace(cluster)); err != nil {
								return err
							}
						}
						return r.writeLfsProxy(ctx, cluster, []string{"etcd:2379"})
					}
					if failure != "none" {
						boom := errors.New("injected reconcile failure")
						funcs := &interceptor.Funcs{}
						if failure == "resources" {
							switch scenario {
							case "metrics":
								funcs = failOn(boom, "delete", "Service")
							case "lfs":
								funcs = failOn(boom, "delete", "Deployment")
							case "namespace":
								funcs.Create = func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
									if _, ok := obj.(*appsv1.Deployment); ok {
										return boom
									}
									return c.Create(ctx, obj, opts...)
								}
							case "unchanged":
								replicas := int32(3)
								cluster.Spec.LfsProxy.Replicas = &replicas
								funcs = failOn(boom, "update", "Deployment")
							}
						} else {
							shouldFail := func(obj client.Object) bool {
								floor, ok := obj.(*unstructured.Unstructured)
								if !ok {
									return false
								}
								pending := floor.GetAnnotations()[proxyTLSDowngradePendingAnnotation] == "true"
								return failure == "pending" && pending || failure == "finish" && !pending && floor.GetAnnotations()[proxyTLSDowngradeArmedAnnotation] != "true"
							}
							funcs.Update = func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
								if shouldFail(obj) {
									return boom
								}
								return c.Update(ctx, obj, opts...)
							}
							funcs.Create = func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
								if shouldFail(obj) {
									return boom
								}
								return c.Create(ctx, obj, opts...)
							}
						}
						wrapReconciler(t, r, funcs)
						if err := reconcile(); !errors.Is(err, boom) {
							t.Fatalf("expected failure: %v", err)
						}
						armed, pending, _, err := r.downgradeState(ctx, cluster)
						if err != nil || !armed {
							t.Fatal("failure consumed consent", armed, err)
						}
						if pending != (failure != "pending") {
							t.Fatal("pending state does not match completed writes", pending)
						}
						r = &ClusterReconciler{Client: c, Scheme: r.Scheme}
					}
					if err := reconcile(); err != nil {
						t.Fatal(err)
					}
					armed, pending, _, err := r.downgradeState(ctx, cluster)
					if err != nil || armed || pending {
						t.Fatal("successful reconcile left consent armed", armed, pending, err)
					}
					if scenario == "metrics" || scenario == "lfs" {
						if err := c.Get(ctx, client.ObjectKey{Namespace: proxyNamespace(cluster), Name: lfsProxyMetricsName(cluster)}, &corev1.Service{}); !apierrors.IsNotFound(err) {
							t.Fatal("metrics Service remains", err)
						}
					}
					if scenario == "lfs" {
						if err := c.Get(ctx, client.ObjectKey{Namespace: "px", Name: lfsProxyName(cluster)}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
							t.Fatal("proxy Deployment remains", err)
						}
						if err := c.Get(ctx, client.ObjectKey{Namespace: "px", Name: lfsProxyName(cluster)}, &corev1.Service{}); !apierrors.IsNotFound(err) {
							t.Fatal("proxy Service remains", err)
						}
					}
					if scenario == "namespace" {
						floors, err := r.clusterFloors(ctx, cluster)
						if err != nil || len(floors) != 1 {
							t.Fatal("old floor remains", len(floors), err)
						}
					}
					cluster.Spec.LfsProxy.Enabled = true
					if later == "policy" {
						cluster.Spec.Proxy.TLS.PQ.Profile = authn.TLSProfileHybridCNSA
					} else {
						cluster.Spec.LfsProxy.Image = "registry.example/other:2"
					}
					if err := r.writeLfsProxy(ctx, cluster, []string{"etcd:2379"}); err != nil {
						t.Fatal(err)
					}
					deploy := &appsv1.Deployment{}
					if err := c.Get(ctx, client.ObjectKey{Namespace: proxyNamespace(cluster), Name: lfsProxyName(cluster)}, deploy); err != nil {
						t.Fatal(err)
					}
					if proxyTLSEnvPolicy(deploy.Spec.Template.Spec.Containers[0].Env).Profile != authn.TLSProfileStrict || deploy.Spec.Template.Spec.Containers[0].Image != lfsProxyImage {
						t.Fatal("later downgrade was applied without a fresh toggle")
					}
				})
			}
		}
	}
}

func TestGuardOffReconcileDoesNotRewriteConsent(t *testing.T) {
	for _, disabled := range []bool{false, true} {
		name := "proxy-enabled"
		if disabled {
			name = "proxy-disabled"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			t.Setenv(proxyTLSGuardEnv, "false")
			cluster, ns := gateCluster("px")
			cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = true
			_, _, r := plainReconciler(t, cluster, nil, ns)
			if err := r.writeLfsProxy(ctx, cluster, []string{"etcd:2379"}); err != nil {
				t.Fatal(err)
			}
			reconcile := func() error { return r.writeLfsProxy(ctx, cluster, []string{"etcd:2379"}) }
			if disabled {
				cluster.Spec.LfsProxy.Enabled = false
				reconcile = func() error { return r.deleteLfsProxyResources(ctx, cluster) }
				if err := reconcile(); err != nil {
					t.Fatal(err)
				}
			}
			writes := 0
			wrapReconciler(t, r, &interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if floor, ok := obj.(*unstructured.Unstructured); ok && floor.GetKind() == proxyTLSFloorGVK.Kind {
					writes++
				}
				return c.Update(ctx, obj, opts...)
			}})
			for range 2 {
				if err := reconcile(); err != nil {
					t.Fatal(err)
				}
			}
			if writes != 0 {
				t.Fatalf("guard-off reconciles rewrote the floor %d times", writes)
			}
			floor, err := r.loadProxyTLSFloor(ctx, cluster)
			if err != nil || floor == nil {
				t.Fatal("missing floor", err)
			}
			if floor.GetAnnotations()[proxyTLSDowngradePendingAnnotation] != "" {
				t.Fatal("guard-off reconcile left pending consent")
			}
		})
	}
}

func TestGuardOffConsentDoesNotSurviveEnablement(t *testing.T) {
	for _, disabled := range []bool{false, true} {
		name := "proxy-enabled"
		if disabled {
			name = "proxy-disabled"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			t.Setenv(proxyTLSGuardEnv, "false")
			cluster, ns := gateCluster("px")
			c, _, r := plainReconciler(t, cluster, nil, ns)
			if err := r.writeLfsProxy(ctx, cluster, []string{"etcd:2379"}); err != nil {
				t.Fatal(err)
			}
			reconcile := func() error { return r.writeLfsProxy(ctx, cluster, []string{"etcd:2379"}) }
			if disabled {
				cluster.Spec.LfsProxy.Enabled = false
				reconcile = func() error { return r.deleteLfsProxyResources(ctx, cluster) }
			}
			for _, allow := range []bool{false, true} {
				cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = allow
				if err := reconcile(); err != nil {
					t.Fatal(err)
				}
				armed, pending, _, err := r.downgradeState(ctx, cluster)
				if err != nil || armed || pending {
					t.Fatal("guard-off reconcile retained consent", armed, pending, err)
				}
			}
			t.Setenv(proxyTLSGuardEnv, "true")
			setBrokerCondition(cluster, metav1.ConditionTrue)
			cluster.Spec.LfsProxy.Enabled = true
			cluster.Spec.Proxy.TLS.PQ.Profile = authn.TLSProfileHybridCNSA
			cluster.Spec.LfsProxy.Image = "registry.example/other:2"
			if err := r.writeLfsProxy(ctx, cluster, []string{"etcd:2379"}); err != nil {
				t.Fatal(err)
			}
			deployment := &appsv1.Deployment{}
			key := client.ObjectKey{Namespace: proxyNamespace(cluster), Name: lfsProxyName(cluster)}
			if err := c.Get(ctx, key, deployment); err != nil {
				t.Fatal(err)
			}
			if proxyTLSEnvPolicy(deployment.Spec.Template.Spec.Containers[0].Env).Profile != authn.TLSProfileStrict || deployment.Spec.Template.Spec.Containers[0].Image != lfsProxyImage {
				t.Fatal("guard enablement trusted approval recorded while the guard was off")
			}
			cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = false
			if err := r.writeLfsProxy(ctx, cluster, []string{"etcd:2379"}); err != nil {
				t.Fatal(err)
			}
			cluster.Spec.Proxy.TLS.PQ.AllowDowngrade = true
			if err := r.writeLfsProxy(ctx, cluster, []string{"etcd:2379"}); err != nil {
				t.Fatal(err)
			}
			if err := c.Get(ctx, key, deployment); err != nil {
				t.Fatal(err)
			}
			if proxyTLSEnvPolicy(deployment.Spec.Template.Spec.Containers[0].Env).Profile != authn.TLSProfileHybridCNSA || deployment.Spec.Template.Spec.Containers[0].Image != cluster.Spec.LfsProxy.Image {
				t.Fatal("fresh guard-on consent did not apply the change")
			}
		})
	}
}
