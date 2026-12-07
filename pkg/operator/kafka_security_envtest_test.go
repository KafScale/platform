//go:build e2e

// Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
// Licensed under the Apache License, Version 2.0 (the "License").

package operator

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	"github.com/KafScale/platform/v2/pkg/authn"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestKafkaSecurityAPI(t *testing.T) {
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
	if err := rbacv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	cluster := testCluster("auth-api", nil)
	cluster.Spec.Security = kafscalev1.KafkaSecuritySpec{IdentitySecretRef: "identity", ACLSecretRef: "acl", TLSSecretRef: "tls", MaxHandshakes: 3, MaxHandshakesPerIP: 2, HandshakeTimeoutMS: 500, HandshakeQueueMS: 20, ProxyPodSelector: map[string]string{"app.kubernetes.io/component": "proxy"}}
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatal(err)
	}
	var stored kafscalev1.KafscaleCluster
	key := client.ObjectKeyFromObject(cluster)
	if err := c.Get(ctx, key, &stored); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(stored.Spec.Security, cluster.Spec.Security) {
		t.Fatal("API pruned security configuration", stored.Spec.Security)
	}
	copied := stored.DeepCopy()
	copied.Spec.Security.ProxyPodSelector["app.kubernetes.io/component"] = "changed"
	if stored.Spec.Security.ProxyPodSelector["app.kubernetes.io/component"] != "proxy" {
		t.Fatal("deep copy shared security selector")
	}
	aclSecret := &corev1.Secret{}
	aclSecret.Name = "acl"
	aclSecret.Namespace = "default"
	aclSecret.Data = map[string][]byte{"acl.json": []byte(`{"default_policy":"deny"}`)}
	if err := c.Create(ctx, aclSecret); err != nil {
		t.Fatal(err)
	}

	r := &ClusterReconciler{Client: c, Scheme: scheme}
	for _, err := range []error{r.reconcileKafkaNetworkPolicy(ctx, &stored), r.reconcileBrokerDeployment(ctx, &stored, nil), r.reconcileLfsProxyDeployment(ctx, &stored, nil)} {
		if err != nil {
			t.Fatal(err)
		}
	}
	sts := &appsv1.StatefulSet{}
	assertFound(t, c, sts, "default", "auth-api-broker")
	if len(sts.Spec.Template.Spec.Volumes) != 2 {
		t.Fatal("broker Secrets not stored")
	}
	deployment := &appsv1.Deployment{}
	assertFound(t, c, deployment, "default", lfsProxyName(&stored))
	if len(deployment.Spec.Template.Spec.Volumes) != 4 {
		t.Fatal("proxy Secrets not stored")
	}
	policy := &networkingv1.NetworkPolicy{}
	assertFound(t, c, policy, "default", "auth-api-broker-kafka")
	if len(policy.Spec.Ingress[0].From) != 2 {
		t.Fatal("proxy policy not stored")
	}
	// Secret contents remain in Secrets, not environment values or the CRD.
	secret := &corev1.Secret{}
	secret.Name = "identity"
	secret.Namespace = "default"
	secret.Data = map[string][]byte{"key": make([]byte, 32)}
	secret.Annotations = map[string]string{"kubectl.kubernetes.io/last-applied-configuration": `{"data":{"key":"sensitive"}}`}
	if err := c.Create(ctx, secret); err != nil {
		t.Fatal(err)
	}
	secret.Data["key"][0] = 1
	if err := c.Update(ctx, secret); err != nil {
		t.Fatal(err)
	}
	if envValue(sts.Spec.Template.Spec.Containers[0].Env, "KAFSCALE_PROXY_IDENTITY_KEY_FILE") == "" {
		t.Fatal("missing identity file reference")
	}
	// Exercise a real Secret watch and the production mapper. The test controller
	// reconciles only workloads, avoiding unrelated S3/etcd provisioning in envtest.
	cacheOptions := SecretCacheOptions()
	cacheOptions.ReaderFailOnMissingInformer = true
	manager, err := ctrl.NewManager(cfg, ctrl.Options{Client: SecretClientOptions(), Cache: cacheOptions, Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}, HealthProbeBindAddress: "0"})
	if err != nil {
		t.Fatal(err)
	}
	if err := ctrl.NewControllerManagedBy(manager).Named("acl-rollout-api-test-"+string(stored.UID)).For(&kafscalev1.KafscaleCluster{}).WatchesMetadata(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(r.clustersForACLSecret)).Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (ctrl.Result, error) {
		var cluster kafscalev1.KafscaleCluster
		if err := c.Get(ctx, req.NamespacedName, &cluster); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		if err := r.reconcileBrokerDeployment(ctx, &cluster, nil); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, r.reconcileLfsProxyDeployment(ctx, &cluster, nil)
	})); err != nil {
		t.Fatal(err)
	}
	// Register the metadata informer before starting the manager. Otherwise the
	// sync barrier can finish before the controller's sources create any informers.
	metadata := &metav1.PartialObjectMetadata{}
	metadata.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
	if _, err := manager.GetCache().GetInformer(ctx, metadata); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.GetCache().GetInformer(ctx, &appsv1.Deployment{}); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.GetCache().GetInformer(ctx, &corev1.Service{}); err != nil {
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
	if !manager.GetCache().WaitForCacheSync(watchCtx) {
		t.Fatal("cache did not synchronize")
	}
	// Metadata events must not populate a second, full Secret cache, including
	// after a typed read through the manager's client.
	var directSecret corev1.Secret
	if err := manager.GetClient().Get(ctx, client.ObjectKeyFromObject(secret), &directSecret); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(directSecret.Data, secret.Data) {
		t.Fatal("direct Secret read lost data")
	}
	var notCached *cache.ErrResourceNotCached
	if err := manager.GetCache().Get(ctx, client.ObjectKeyFromObject(secret), &corev1.Secret{}); !errors.As(err, &notCached) {
		t.Fatalf("full Secret unexpectedly cached: %v", err)
	}
	if err := manager.GetCache().Get(ctx, client.ObjectKeyFromObject(secret), metadata); err != nil {
		t.Fatal(err)
	}
	if metadata.Name != secret.Name || metadata.Namespace != secret.Namespace || metadata.ResourceVersion == "" || len(metadata.Annotations) != 0 {
		t.Fatal("Secret metadata cache retained sensitive annotations or lost routing metadata")
	}
	oldChecksum := sts.Spec.Template.Annotations[aclChecksumAnnotation]
	aclSecret.Data["acl.json"] = []byte(`{"default_policy":"deny","principals":[]}`)
	if err := c.Update(ctx, aclSecret); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(10 * time.Second); ; {
		if err := c.Get(ctx, client.ObjectKeyFromObject(sts), sts); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(ctx, client.ObjectKeyFromObject(deployment), deployment); err != nil {
			t.Fatal(err)
		}
		checksum := sts.Spec.Template.Annotations[aclChecksumAnnotation]
		if checksum != "" && checksum != oldChecksum && deployment.Spec.Template.Annotations[aclChecksumAnnotation] == checksum {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("ACL Secret watch did not roll both workloads")
		}
		time.Sleep(20 * time.Millisecond)
	}

	t.Setenv(authn.GuardConsoleUserEnv, "system:serviceaccount:default:console")
	t.Setenv("KAFSCALE_GUARD_READER_ROLE", "console-reader")
	t.Setenv("KAFSCALE_GUARD_REVIEW_ROLE", "proxy-reviewer")
	guard := &ClusterReconciler{Client: manager.GetClient(), Scheme: scheme}
	for range 2 {
		guard.syncGuardClientAccess(ctx, &stored)
		condition := meta.FindStatusCondition(stored.Status.Conditions, guardClientAccessCondition)
		if condition == nil || condition.Status != metav1.ConditionTrue {
			t.Fatal("guard provisioning requires no account or binding informer", condition)
		}
	}
	role := &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "guard-upgrade-no-access"}, Rules: []rbacv1.PolicyRule{
		{APIGroups: []string{"apps"}, Resources: []string{"deployments"}, Verbs: []string{"get", "list", "update"}},
		{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"get"}},
	}}
	if err := c.Create(ctx, role); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(ctx, &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: role.Name}, RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: role.Name}, Subjects: []rbacv1.Subject{{Kind: "User", Name: role.Name}}}); err != nil {
		t.Fatal(err)
	}
	restricted := rest.CopyConfig(cfg)
	restricted.Impersonate = rest.ImpersonationConfig{UserName: role.Name}
	options := SecretClientOptions()
	options.Scheme, options.Cache.Reader = scheme, manager.GetCache()
	reader, err := client.New(restricted, options)
	if err != nil {
		t.Fatal(err)
	}
	for _, obj := range []client.Object{&corev1.ServiceAccount{}, &rbacv1.RoleBinding{}, &rbacv1.ClusterRoleBinding{}} {
		if err := reader.Get(ctx, client.ObjectKey{Namespace: "default", Name: "missing"}, obj); !apierrors.IsForbidden(err) {
			t.Fatalf("missing Guard read rights must return Forbidden without an informer: %T %v", obj, err)
		}
	}
	for _, list := range []client.ObjectList{&corev1.ServiceAccountList{}, &rbacv1.RoleBindingList{}, &rbacv1.ClusterRoleBindingList{}} {
		if err := reader.List(ctx, list); !apierrors.IsForbidden(err) {
			t.Fatalf("missing Guard list rights must return Forbidden without an informer: %T %v", list, err)
		}
	}
	guard.Client = reader
	guard.syncGuardClientAccess(ctx, &stored)
	condition := meta.FindStatusCondition(stored.Status.Conditions, guardClientAccessCondition)
	if condition == nil || condition.Status != metav1.ConditionFalse || !strings.Contains(condition.Message, "forbidden") {
		t.Fatal("missing read rights were not reported", condition)
	}
	replicas := int32(3)
	stored.Spec.LfsProxy.Replicas = &replicas
	if err := guard.reconcileLfsProxyDeployment(ctx, &stored, nil); err != nil {
		t.Fatal("missing Guard read rights blocked proxy rollout", err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(deployment), deployment); err != nil {
		t.Fatal(err)
	}
	if *deployment.Spec.Replicas != replicas {
		t.Fatal("proxy update was not written", deployment.Spec.Replicas)
	}
	role.Rules = append(role.Rules,
		rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"serviceaccounts"}, Verbs: []string{"get", "list"}},
		rbacv1.PolicyRule{APIGroups: []string{rbacv1.GroupName}, Resources: []string{"rolebindings", "clusterrolebindings"}, Verbs: []string{"get", "list"}},
	)
	if err := c.Update(ctx, role); err != nil {
		t.Fatal(err)
	}
	if err := wait.PollUntilContextTimeout(ctx, 50*time.Millisecond, 10*time.Second, true, func(ctx context.Context) (bool, error) {
		guard.syncGuardClientAccess(ctx, &stored)
		condition := meta.FindStatusCondition(stored.Status.Conditions, guardClientAccessCondition)
		return condition != nil && condition.Status == metav1.ConditionTrue, nil
	}); err != nil {
		t.Fatal("restoring read access to pre-provisioned objects did not recover Guard visibility", err)
	}
	role.Rules = append(role.Rules,
		rbacv1.PolicyRule{APIGroups: []string{"discovery.k8s.io"}, Resources: []string{"endpointslices"}, Verbs: []string{"list"}},
		rbacv1.PolicyRule{APIGroups: []string{"apiextensions.k8s.io"}, Resources: []string{"customresourcedefinitions"}, Verbs: []string{"get"}},
	)
	if err := c.Update(ctx, role); err != nil {
		t.Fatal(err)
	}
	t.Setenv(proxyTLSGuardEnv, "true")
	for _, kind := range []string{"Role", "ClusterRole"} {
		t.Run("isolation-denied-"+kind, func(t *testing.T) {
			namespace := "guard-denied-" + strings.ToLower(kind)
			if err := c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}); err != nil {
				t.Fatal(err)
			}
			binding := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "probe", Namespace: namespace}, RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: kind, Name: "probe"}, Subjects: []rbacv1.Subject{{Kind: "User", Name: "tenant"}}}
			if err := c.Create(ctx, binding); err != nil {
				t.Fatal(err)
			}
			isolated := stored.DeepCopy()
			isolated.Spec.LfsProxy.Namespace = namespace
			isolated.Spec.Proxy.TLS.PQ.Profile = authn.TLSProfileStrict
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			condition, checked, allowed := guard.isolationCondition(ctx, isolated)
			if !checked || allowed || condition.Status != metav1.ConditionUnknown || condition.Reason != proxyCheckFailedReason || !strings.Contains(condition.Message, "forbidden") || !strings.Contains(condition.Message, strings.ToLower(kind)+"s.rbac.authorization.k8s.io") {
				t.Fatal("denied role reads must fail closed with ProxyCheckFailed", condition, checked, allowed)
			}
		})
	}

}
