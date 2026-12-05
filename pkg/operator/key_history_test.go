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
	"fmt"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

type writeFault struct {
	err   func() error
	times int
}

func historyWrites(fault *writeFault) *interceptor.Funcs {
	fail := func(obj client.Object) error {
		if fault.times == 0 || obj.GetNamespace() != historyNamespace {
			return nil
		}
		fault.times--
		return fault.err()
	}
	return &interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if err := fail(obj); err != nil {
				return err
			}
			return c.Create(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if err := fail(obj); err != nil {
				return err
			}
			return c.Update(ctx, obj, opts...)
		},
	}
}

func pendingOf(keys ...string) pendingKeys {
	var pending pendingKeys
	for _, key := range keys {
		pending.add([]byte(key))
	}
	return pending
}

func conflict() error {
	return apierrors.NewConflict(schema.GroupResource{Resource: "secrets"}, keyHistoryIndex, errors.New("changed"))
}

func tooLarge() error {
	return apierrors.NewRequestEntityTooLargeError("limit is 1048576")
}

func TestKeyHistoryRetriesConflicts(t *testing.T) {
	fault := &writeFault{err: conflict, times: 2}
	role, binding := secretReader()
	rc := rotationFixture(t, historyWrites(fault), role, binding)
	rc.expect(brokerNamespaceRiskReason, "a conflict is retried")
	if seen := rc.history(); len(seen) != 1 {
		t.Fatal(seen)
	}
	fault.err, fault.times = func() error {
		return apierrors.NewAlreadyExists(schema.GroupResource{Resource: "secrets"}, keyHistoryIndex)
	}, 1
	rc.rotate("second")
	rc.expect(brokerNamespaceRiskReason, "an AlreadyExists is retried")
	if seen := rc.history(); len(seen) != 2 {
		t.Fatal(seen)
	}
}

func TestKeyHistoryFailedWriteNeverTurnsTrue(t *testing.T) {
	for name, cause := range map[string]func() error{"conflict": conflict, "too large": tooLarge} {
		t.Run(name, func(t *testing.T) {
			fault := &writeFault{err: cause, times: 1000}
			role, binding := secretReader()
			rc := rotationFixture(t, historyWrites(fault), role, binding)
			if condition := rc.sync(); condition.Status != metav1.ConditionFalse || condition.Reason != brokerNamespaceRiskReason {
				t.Fatal("a failed history write must preserve the live exposure", condition)
			}
			rc.do(rc.c.Delete(context.Background(), binding))
			for range 3 {
				if condition := rc.sync(); condition.Status == metav1.ConditionTrue {
					t.Fatal("an unsaved exposed key must block True", condition)
				}
			}
			rc.rotate("second")
			if condition := rc.sync(); condition.Status == metav1.ConditionTrue {
				t.Fatal("still unsaved", condition)
			}
			fault.times = 0
			rc.expect(brokerNamespaceCondition, "once the store works the unsaved key is written, and the second key was never exposed")
			rc.rotate("first")
			rc.expect(brokerKeyRotationReason, "the key that failed to save is in the history")
		})
	}
}

func TestKeyHistoryCapIsPerCluster(t *testing.T) {
	ctx := context.Background()
	role, binding := secretReader()
	rc := rotationFixture(t, nil, role, binding)
	for i := range keyHistoryCap {
		rc.rotate(fmt.Sprintf("key-%d", i))
		rc.expect(brokerNamespaceRiskReason, "exposed")
	}
	if seen := rc.history(); len(seen) != keyHistoryCap {
		t.Fatal(len(seen))
	}
	rc.rotate("one-too-many")
	rc.expect(brokerNamespaceRiskReason, "exposed")
	secret := &corev1.Secret{}
	rc.do(rc.c.Get(ctx, client.ObjectKey{Namespace: historyNamespace, Name: keyHistoryName(rc.cluster)}, secret))
	if string(secret.Data[keyHistoryFull]) != "true" || len(secret.Data[keyHistoryList]) != 0 || len(secret.Data[keyHistoryHMACEntry]) < 32 {
		t.Fatal("a full history is a small marker", secret.Data)
	}
	rc.rotate("after-full")
	rc.expect(brokerNamespaceRiskReason, "still exposed")
	rc.do(rc.c.Delete(ctx, binding))
	rc.rotate("fresh")
	if full := rc.expect(brokerHistoryFullReason, "a full history stays False until an administrator resets it"); !strings.Contains(full.Message, keyHistoryName(rc.cluster)) {
		t.Fatal(full)
	}
	other, _ := gateCluster("px2")
	other.Name = "other"
	history, err := recordKeys(ctx, rc.c, other, pendingOf("theirs"))
	if err != nil || history.state != historyKept || len(history.seen) != 1 {
		t.Fatal("another cluster keeps its own history", history, err)
	}
	rc.do(rc.c.Delete(ctx, secret))
	index := &corev1.Secret{}
	rc.do(rc.c.Get(ctx, client.ObjectKey{Namespace: historyNamespace, Name: keyHistoryIndex}, index))
	delete(index.Data, keyHistoryEntry(rc.cluster))
	rc.do(rc.c.Update(ctx, index))
	rc.expect(brokerNamespaceCondition, "an administrator reset clears the history of this cluster only")
	if history, err := recordKeys(ctx, rc.c, other, pendingKeys{}); err != nil || history.state != historyKept {
		t.Fatal("the reset leaves the other cluster", history, err)
	}
}

func TestKeyHistoryDamagedFailsClosed(t *testing.T) {
	ctx := context.Background()
	role, binding := secretReader()
	rc := rotationFixture(t, nil, role, binding)
	rc.expect(brokerNamespaceRiskReason, "exposed")
	rc.do(rc.c.Delete(ctx, binding))
	rc.expect(brokerKeyRotationReason, "pending")
	name := client.ObjectKey{Namespace: historyNamespace, Name: keyHistoryName(rc.cluster)}
	secret := &corev1.Secret{}
	rc.do(rc.c.Get(ctx, name, secret))
	saved := secret.DeepCopy()
	delete(secret.Data, keyHistoryHMACEntry)
	rc.do(rc.c.Update(ctx, secret))
	rc.rotate("second")
	if damaged := rc.expect(brokerHistoryDamagedReason, "a missing HMAC key fails closed"); !strings.Contains(damaged.Message, "missing or damaged") {
		t.Fatal(damaged)
	}
	rc.expect(brokerHistoryDamagedReason, "and stays closed")
	rc.do(rc.c.Get(ctx, name, secret))
	secret.Data = map[string][]byte{keyHistoryHMACEntry: saved.Data[keyHistoryHMACEntry]}
	rc.do(rc.c.Update(ctx, secret))
	rc.expect(brokerHistoryDamagedReason, "a history without fingerprints is damaged")
	rc.do(rc.c.Delete(ctx, secret))
	rc.expect(brokerHistoryDamagedReason, "a deleted history of a listed cluster fails closed")
	binding.ResourceVersion = ""
	rc.do(rc.c.Create(ctx, binding))
	rc.expect(brokerNamespaceRiskReason, "an exposure while damaged is reported")
	rc.do(rc.c.Delete(ctx, binding))
	rc.expect(brokerHistoryDamagedReason, "the exposed key cannot be written into a damaged history")
	index := &corev1.Secret{}
	rc.do(rc.c.Get(ctx, client.ObjectKey{Namespace: historyNamespace, Name: keyHistoryIndex}, index))
	delete(index.Data, keyHistoryEntry(rc.cluster))
	rc.do(rc.c.Update(ctx, index))
	rc.expect(brokerKeyRotationReason, "after the reset the key exposed while damaged is written")
	rc.rotate("third")
	rc.expect(brokerNamespaceCondition, "a new key ends it")
}

func TestKeyHistoryIndexRepairAndGates(t *testing.T) {
	ctx := context.Background()
	role, binding := secretReader()
	rc := rotationFixture(t, nil, role, binding, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: historyNamespace, Name: keyHistoryIndex}})
	rc.expect(brokerNamespaceRiskReason, "an index without data is filled")
	rc.history()
	rc.do(rc.c.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: historyNamespace, Name: keyHistoryIndex}}))
	rc.do(rc.c.Delete(ctx, binding))
	rc.expect(brokerKeyRotationReason, "deleting only the index forgets nothing")
	rc.history()

	t.Setenv(proxyOperatorNamespaceEnvKey, "")
	if _, err := recordKeys(ctx, rc.c, rc.cluster, pendingKeys{}); err == nil || !strings.Contains(err.Error(), "POD_NAMESPACE is not set") {
		t.Fatal("the history needs the operator namespace", err)
	}
	if pending := pendingOf("a", "a", ""); len(pending.digests) != 1 || pending.empty() || !(&pendingKeys{}).empty() {
		t.Fatal("keys are deduplicated and empty keys skipped", pending)
	}
}

func TestKeyHistoryIndexReadFailure(t *testing.T) {
	reads := 0
	funcs := &interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if key.Name == keyHistoryIndex {
			reads++
			if reads == 2 {
				return errors.New("boom")
			}
		}
		return c.Get(ctx, key, obj, opts...)
	}}
	role, binding := secretReader()
	rc := rotationFixture(t, funcs, role, binding)
	rc.expect(brokerNamespaceRiskReason, "a failed index write does not change the result, the history is saved")
	secret := &corev1.Secret{}
	rc.do(rc.c.Get(context.Background(), client.ObjectKey{Namespace: historyNamespace, Name: keyHistoryName(rc.cluster)}, secret))
	rc.do(rc.c.Delete(context.Background(), binding))
	rc.expect(brokerKeyRotationReason, "the saved history still requires a rotation, and the next check adds the index entry")
	rc.history()
}

func (rc *rotationCase) optIn(allowed bool) {
	rc.t.Helper()
	ns := &corev1.Namespace{}
	rc.do(rc.c.Get(context.Background(), client.ObjectKey{Name: "px"}, ns))
	ns.Annotations = nil
	reason := proxyNamespaceDeniedReason
	if allowed {
		ns.Annotations, reason = map[string]string{proxyForAnnotation: "tenant/demo"}, "ProxyNamespaceIsolated"
	}
	rc.do(rc.c.Update(context.Background(), ns))
	status := metav1.ConditionFalse
	if allowed {
		status = metav1.ConditionTrue
	}
	rc.cluster.Status.Conditions[0] = metav1.Condition{Type: proxyNamespaceCondition, Status: status, Reason: reason}
}

func TestKeyHistoryRecordsWhileTheProxyNamespaceIsNotOptedIn(t *testing.T) {
	ctx := context.Background()
	role, binding := secretReader()
	rc := rotationFixture(t, nil, role, binding)
	rc.optIn(false)
	rc.expect(brokerNamespaceRiskReason, "exposed while the proxy namespace is not opted in")
	if seen := rc.history(); len(seen) != 1 {
		t.Fatal("the cluster namespace key is recorded whatever the proxy namespace state", seen)
	}
	rc.do(rc.c.Delete(ctx, binding))
	rc.expect(brokerKeyRotationReason, "access removed while not opted in")
	rc.optIn(true)
	rc.expect(brokerKeyRotationReason, "opting in later keeps the rotation")
	rc.rotate("second")
	rc.expect(brokerNamespaceCondition, "a new key ends it")
}

func TestKeyHistoryNeverReadsAnUnoptedProxyCopy(t *testing.T) {
	reads := 0
	funcs := &interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if key.Namespace == "px" && key.Name == "identity" {
			reads++
		}
		return c.Get(ctx, key, obj, opts...)
	}}
	rc := rotationFixture(t, funcs, identitySecret("px", "guess"))
	rc.optIn(false)
	rc.expect(brokerNamespaceCondition, "a same-named Secret in an unannotated namespace is never compared")
	if reads != 0 {
		t.Fatal("the unannotated copy must not be read", reads)
	}
	rc.optIn(true)
	rc.expect(brokerKeyMismatchReason, "an opted-in copy is compared")
	if reads == 0 {
		t.Fatal("the opted-in copy is read")
	}
	wrapReconciler(t, rc.r, failOn(errors.New("boom"), "get", "Namespace"))
	if _, err := rc.r.brokerNamespaceState(context.Background(), rc.cluster); err == nil {
		t.Fatal("an unreadable proxy namespace fails the check")
	}
}

func TestKeyHistoryChecksTheClusterAnnotation(t *testing.T) {
	ctx := context.Background()
	role, binding := secretReader()
	rc := rotationFixture(t, nil, role, binding)
	rc.expect(brokerNamespaceRiskReason, "exposed")
	rc.do(rc.c.Delete(ctx, binding))
	secret := &corev1.Secret{}
	rc.do(rc.c.Get(ctx, client.ObjectKey{Namespace: historyNamespace, Name: keyHistoryName(rc.cluster)}, secret))
	secret.Annotations[proxyClusterLabel] = "tenant/other"
	rc.do(rc.c.Update(ctx, secret))
	rc.rotate("second")
	rc.expect(brokerHistoryDamagedReason, "a history that names another cluster is damaged")
}

func TestNamespaceWritersAreFlagged(t *testing.T) {
	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "ns-writer", Namespace: "tenant"}, Rules: []rbacv1.PolicyRule{{Resources: []string{"namespaces"}, Verbs: []string{"get", "patch"}}}}
	binding := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "dev-ns", Namespace: "tenant"}, RoleRef: rbacv1.RoleRef{Kind: "Role", Name: "ns-writer"}, Subjects: []rbacv1.Subject{{Kind: rbacv1.UserKind, Name: "dev"}}}
	rc := rotationFixture(t, nil, role, binding)
	if condition := rc.expect(brokerNamespaceRiskReason, "a namespaced Role that can patch its own Namespace is a risk"); !strings.Contains(condition.Message, "RoleBinding dev-ns") {
		t.Fatal(condition)
	}
	reader := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "ns-reader", Namespace: "tenant"}, Rules: []rbacv1.PolicyRule{{Resources: []string{"namespaces"}, Verbs: []string{"get", "list", "watch"}}}}
	if riskyRule(reader.Rules[0]) {
		t.Fatal("reading the Namespace is not a risk")
	}
}

func TestNoKeyComparisonWhileTheProxyNamespaceIsNotIsolated(t *testing.T) {
	rc := rotationFixture(t, nil, identitySecret("px", "guess"))
	rc.cluster.Status.Conditions[0] = metav1.Condition{Type: proxyNamespaceCondition, Status: metav1.ConditionFalse, Reason: proxyNamespaceRiskReason}
	rc.expect(brokerNamespaceCondition, "a proxy namespace that is not isolated gives no comparison signal")
	rc.cluster.Status.Conditions[0] = metav1.Condition{Type: proxyNamespaceCondition, Status: metav1.ConditionUnknown, Reason: proxyCheckFailedReason}
	rc.expect(brokerNamespaceCondition, "nor does an unknown one")
	rc.cluster.Status.Conditions[0] = metav1.Condition{Type: proxyNamespaceCondition, Status: metav1.ConditionTrue, Reason: "ProxyNamespaceIsolated"}
	rc.expect(brokerKeyMismatchReason, "an isolated proxy namespace is compared")
}

func (rc *rotationCase) pending() (pendingKeys, bool) {
	stored, ok := unsavedKeys.Load(unsavedKeysKey{owner: rc.r, cluster: "tenant/demo"})
	if !ok {
		return pendingKeys{}, false
	}
	return stored.(pendingKeys), true
}

func (rc *rotationCase) resetHistory() {
	rc.t.Helper()
	ctx := context.Background()
	rc.do(client.IgnoreNotFound(rc.c.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: historyNamespace, Name: keyHistoryName(rc.cluster)}})))
	index := &corev1.Secret{}
	rc.do(rc.c.Get(ctx, client.ObjectKey{Namespace: historyNamespace, Name: keyHistoryIndex}, index))
	delete(index.Data, keyHistoryEntry(rc.cluster))
	rc.do(rc.c.Update(ctx, index))
}

func (rc *rotationCase) exposeManyKeys(why string) {
	rc.t.Helper()
	for i := range 3 * keyHistoryCap {
		rc.setKey("tenant", strings.Repeat("large", 20000)+fmt.Sprint(i))
		if condition := rc.sync(); condition.Status == metav1.ConditionTrue {
			rc.t.Fatal(why, condition)
		}
		pending, _ := rc.pending()
		if len(pending.digests) > keyHistoryCap || (i >= keyHistoryCap) != pending.full {
			rc.t.Fatal("the pending queue is bounded and then marked full", i, len(pending.digests), pending.full)
		}
	}
}

func TestPendingKeysStayBoundedWhileWritesFail(t *testing.T) {
	fault := &writeFault{err: tooLarge, times: 1 << 30}
	role, binding := secretReader()
	rc := rotationFixture(t, historyWrites(fault), role, binding)
	rc.exposeManyKeys("an unsaved exposed key never gives True")
	rc.do(rc.c.Delete(context.Background(), binding))
	rc.rotate("fresh")
	for range 3 {
		if condition := rc.sync(); condition.Status == metav1.ConditionTrue {
			t.Fatal("an overflowed queue never gives True while writes fail", condition)
		}
	}
	fault.times = 0
	rc.expect(brokerHistoryFullReason, "the overflow is written as a full history")
	if _, ok := rc.pending(); ok {
		t.Fatal("a written overflow leaves the queue")
	}
	rc.rotate("fresher")
	rc.expect(brokerHistoryFullReason, "a rotation alone does not clear a full history")
	rc.resetHistory()
	rc.expect(brokerNamespaceCondition, "an administrator rotation and reset clear it")
}

func TestPendingKeysStayBoundedWhileTheHistoryIsDamaged(t *testing.T) {
	ctx := context.Background()
	role, binding := secretReader()
	rc := rotationFixture(t, nil, role, binding)
	rc.expect(brokerNamespaceRiskReason, "exposed")
	secret := &corev1.Secret{}
	rc.do(rc.c.Get(ctx, client.ObjectKey{Namespace: historyNamespace, Name: keyHistoryName(rc.cluster)}, secret))
	delete(secret.Data, keyHistoryHMACEntry)
	rc.do(rc.c.Update(ctx, secret))
	rc.exposeManyKeys("a damaged history never gives True")
	rc.do(rc.c.Delete(ctx, binding))
	rc.rotate("fresh")
	rc.expect(brokerHistoryDamagedReason, "still damaged")
	rc.resetHistory()
	rc.expect(brokerHistoryFullReason, "after the reset the overflow is written as a full history")
	rc.rotate("fresher")
	rc.resetHistory()
	rc.expect(brokerNamespaceCondition, "a second rotation and reset clear it")
}

func TestAReadFailureKeepsTheExposure(t *testing.T) {
	for name, target := range map[string]client.ObjectKey{
		"broker key":      {Namespace: "tenant", Name: "identity"},
		"proxy namespace": {Name: "px"},
		"proxy copy":      {Namespace: "px", Name: "identity"},
	} {
		t.Run(name, func(t *testing.T) {
			failing := false
			funcs := &interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if failing && key == target {
					return errors.New("boom")
				}
				return c.Get(ctx, key, obj, opts...)
			}}
			role, binding := secretReader()
			rc := rotationFixture(t, funcs, role, binding)
			failing = true
			if condition := rc.sync(); condition.Status != metav1.ConditionFalse || condition.Reason != brokerNamespaceRiskReason {
				t.Fatal("a failed read is not True", condition)
			}
			rc.do(rc.c.Delete(context.Background(), binding))
			failing = false
			rc.expect(brokerKeyRotationReason, "the exposure seen before the failed read is recorded")
			rc.rotate("second")
			rc.expect(brokerNamespaceCondition, "a new key ends it")
		})
	}
}

func TestAReadFailureOfAnExposedProxyCopyKeepsTheExposure(t *testing.T) {
	failing := true
	funcs := &interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if failing && key.Namespace == "px" && key.Name == "identity" {
			return errors.New("boom")
		}
		return c.Get(ctx, key, obj, opts...)
	}}
	rc := rotationFixture(t, funcs)
	rc.cluster.Status.Conditions[0] = metav1.Condition{Type: proxyNamespaceCondition, Status: metav1.ConditionFalse, Reason: proxyNamespaceRiskReason}
	if condition := rc.sync(); condition.Status != metav1.ConditionUnknown {
		t.Fatal("a failed read is not True", condition)
	}
	rc.cluster.Status.Conditions[0] = metav1.Condition{Type: proxyNamespaceCondition, Status: metav1.ConditionTrue, Reason: "ProxyNamespaceIsolated"}
	failing = false
	rc.expect(brokerKeyRotationReason, "the proxy copy exposed before the failed read is recorded")
}

func TestAReadFailureWithoutAnExposureKeepsNothing(t *testing.T) {
	funcs := &interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if key.Namespace == "tenant" && key.Name == "identity" {
			return errors.New("boom")
		}
		return c.Get(ctx, key, obj, opts...)
	}}
	rc := rotationFixture(t, funcs)
	if condition := rc.sync(); condition.Status != metav1.ConditionUnknown {
		t.Fatal(condition)
	}
	if _, ok := rc.pending(); ok {
		t.Fatal("nothing was exposed, so nothing is pending")
	}
}

func TestAMissingProxyCopyIsNotARotation(t *testing.T) {
	ctx := context.Background()
	role, binding := secretReader()
	rc := rotationFixture(t, nil, role, binding)
	rc.expect(brokerNamespaceRiskReason, "exposed")
	rc.do(rc.c.Delete(ctx, binding))
	rc.setKey("tenant", "second")
	rc.do(rc.c.Delete(ctx, identitySecret("px", "first")))
	if missing := rc.expect(brokerKeyMismatchReason, "a missing proxy copy does not finish the rotation"); !strings.Contains(missing.Message, "is missing, has no key") {
		t.Fatal(missing)
	}
	rc.do(rc.c.Create(ctx, identitySecret("px", "")))
	rc.expect(brokerKeyMismatchReason, "nor does an empty one")
	rc.setKey("px", "second")
	rc.expect(brokerNamespaceCondition, "both copies hold the new key")
}

func TestAMissingProxyCopyWithoutARotationIsIsolated(t *testing.T) {
	rc := rotationFixture(t, nil)
	rc.do(rc.c.Delete(context.Background(), identitySecret("px", "first")))
	rc.expect(brokerNamespaceCondition, "with no exposed key there is no rotation to finish")
}
