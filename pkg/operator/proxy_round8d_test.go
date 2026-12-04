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
	"time"

	"github.com/KafScale/platform/v2/pkg/authn"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestFloorFieldsFollowTheClusterAndTheOperatorRelease(t *testing.T) {
	t.Setenv(proxyOperatorReleaseEnv, "default.kafscale")
	cluster, _ := gateCluster("px")
	cluster.Spec.Security.IdentitySecretRef = "identity"
	cluster.Spec.Security.TLSSecretRef = "tls"
	cluster.Spec.Security.ACLSecretRef = "acl"
	cluster.Spec.S3.CredentialsSecretRef = "s3"
	cluster.Spec.LfsProxy.Service.Annotations = map[string]string{"service.beta.kubernetes.io/x": "y"}
	floor := newProxyTLSFloor(cluster)
	fillProxyTLSFloor(floor, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, "img")
	if floor.GetLabels()[proxyOperatorReleaseLabel] != "default.kafscale" || floor.GetLabels()[proxyClusterNamespaceLabel] != "tenant" {
		t.Fatal("the floor carries the operator release and the cluster namespace", floor.GetLabels())
	}
	secrets, _, _ := unstructured.NestedStringSlice(floor.Object, "spec", "secrets")
	if len(secrets) != 4 || secrets[0] != "acl" {
		t.Fatal("a dedicated proxy namespace protects the Secrets the proxy mounts", secrets)
	}
	annotations, _, _ := unstructured.NestedStringMap(floor.Object, "spec", "serviceAnnotations")
	if annotations["service.beta.kubernetes.io/x"] != "y" {
		t.Fatal(annotations)
	}
	shared := cluster.DeepCopy()
	shared.Spec.LfsProxy.Namespace = ""
	if names := lfsProxySecretNames(shared); len(names) != 0 {
		t.Fatal("a shared namespace holds the broker Secrets, so the floor must not protect them", names)
	}
}

func TestFloorHelpersHandleMissingData(t *testing.T) {
	if proxyObjectKind(&corev1.Pod{}) != "object" {
		t.Fatal("unknown kinds are named object")
	}
	if labelsMatch(nil, map[string]string{"a": "b"}) {
		t.Fatal("an empty selector matches nothing")
	}
	if got := floorProtected(&unstructured.Unstructured{Object: map[string]any{}}); len(got["serviceAnnotations"].(map[string]string)) != 0 {
		t.Fatal(got)
	}
}

func TestClusterFloorsIgnoreAMissingKind(t *testing.T) {
	cluster, ns := gateCluster("px")
	noKind := &interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if _, ok := list.(*unstructured.UnstructuredList); ok {
			return &meta.NoKindMatchError{GroupKind: schema.GroupKind{Group: "kafscale.io", Kind: "ClusterProxyTLSFloor"}}
		}
		return c.List(ctx, list, opts...)
	}}
	_, _, r := plainReconciler(t, cluster, noKind, ns)
	floors, err := r.clusterFloors(context.Background(), cluster)
	if err != nil || len(floors) != 0 {
		t.Fatal("a cluster without the floor kind has no floors", floors, err)
	}
}

func TestSettleProxyTLSSurfacesTheSecondFloorRead(t *testing.T) {
	t.Setenv(proxyTLSGuardEnv, "true")
	boom := errors.New("boom")
	cluster, ns := gateCluster("px")
	calls := 0
	funcs := &interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if _, ok := list.(*unstructured.UnstructuredList); ok {
			calls++
			if calls == 2 {
				return boom
			}
		}
		return c.List(ctx, list, opts...)
	}}
	_, _, r := plainReconciler(t, cluster, funcs, ns)
	if _, err := r.settleProxyTLS(context.Background(), cluster, nil, ""); !errors.Is(err, boom) {
		t.Fatal(err)
	}
}

func TestDeleteProxyServiceSurfacesTheNamespaceCheck(t *testing.T) {
	boom := errors.New("boom")
	cluster, ns := gateCluster("px")
	_, _, r := plainReconciler(t, cluster, failOn(boom, "get", "Namespace"), ns)
	if err := r.deleteProxyService(context.Background(), cluster, "demo-lfs-proxy"); !errors.Is(err, boom) {
		t.Fatal(err)
	}
}

func TestLowerAndDeleteFloorWithoutAnnotations(t *testing.T) {
	ctx := context.Background()
	cluster, ns := gateCluster("px")
	floor := newProxyTLSFloor(cluster)
	fillProxyTLSFloor(floor, cluster, authn.PQPolicy{Profile: authn.TLSProfileStrict}, "img")
	floor.SetAnnotations(nil)
	_, _, r := plainReconciler(t, cluster, nil, ns)
	if err := r.Client.Create(ctx, floor); err != nil {
		t.Fatal(err)
	}
	live := newProxyTLSFloor(cluster)
	if err := r.Client.Get(ctx, client.ObjectKeyFromObject(live), live); err != nil {
		t.Fatal(err)
	}
	live.SetAnnotations(nil)
	if err := r.lowerAndDeleteFloor(ctx, live); err != nil {
		t.Fatal(err)
	}
}

func TestMovingOutOfTheClusterNamespaceSurfacesAFailedServiceDelete(t *testing.T) {
	ctx := context.Background()
	t.Setenv(proxyTLSGuardEnv, "true")
	boom := errors.New("boom")
	cluster, ns := gateCluster("px")
	owned := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "demo-lfs-proxy", Namespace: "tenant", OwnerReferences: controllerRefTo(cluster)}}
	_, _, r := plainReconciler(t, cluster, nil, ns, owned)
	wrapReconciler(t, r, failOn(boom, "delete", "Service"))
	if err := r.removeProxyOutside(ctx, cluster, "px"); !errors.Is(err, boom) {
		t.Fatal(err)
	}
}

func TestRunJobSurfacesAFloorCRDFailure(t *testing.T) {
	boom := errors.New("boom")
	c := floorJobClient(t, interceptor.Funcs{Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error { return boom }})
	if err := RunProxyTLSFloorJob(context.Background(), c, FloorJobOptions{Timeout: time.Second}); !errors.Is(err, boom) {
		t.Fatal(err)
	}
}
