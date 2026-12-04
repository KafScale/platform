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
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"sync"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	keyHistoryIndex     = "kafscale-key-history"
	keyHistoryHMACEntry = "hmac-key"
	keyHistoryList      = "fingerprints"
	keyHistoryFull      = "full"
	keyHistoryCap       = 32
)

type keyHistoryState int

const (
	historyEmpty keyHistoryState = iota
	historyKept
	historyFull
	historyDamaged
)

type keyHistory struct {
	state   keyHistoryState
	listed  bool
	hmacKey []byte
	seen    []string
}

type unsavedKeysKey struct {
	owner   *ClusterReconciler
	cluster string
}

type pendingKeys struct {
	digests [][sha256.Size]byte
	full    bool
	recheck bool
}

var unsavedKeys sync.Map

func (p *pendingKeys) add(key []byte) {
	if len(key) == 0 || p.full {
		return
	}
	digest := sha256.Sum256(key)
	if slices.Contains(p.digests, digest) {
		return
	}
	if len(p.digests) == keyHistoryCap {
		p.full, p.digests = true, nil
		return
	}
	p.digests = append(p.digests, digest)
}

func (p *pendingKeys) empty() bool {
	return !p.full && !p.recheck && len(p.digests) == 0
}

func keyHistoryEntry(cluster *kafscalev1.KafscaleCluster) string {
	sum := sha256.Sum256([]byte(cluster.Namespace + "/" + cluster.Name))
	return hex.EncodeToString(sum[:])[:20]
}

func keyHistoryName(cluster *kafscalev1.KafscaleCluster) string {
	return keyHistoryIndex + "-" + keyHistoryEntry(cluster)
}

func readKeyHistory(ctx context.Context, c client.Reader, namespace string, cluster *kafscalev1.KafscaleCluster) (*keyHistory, *corev1.Secret, error) {
	index := &corev1.Secret{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: keyHistoryIndex}, index); err != nil && !apierrors.IsNotFound(err) {
		return nil, nil, err
	}
	_, listed := index.Data[keyHistoryEntry(cluster)]
	history := &keyHistory{listed: listed}
	secret := &corev1.Secret{}
	err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: keyHistoryName(cluster)}, secret)
	switch {
	case apierrors.IsNotFound(err):
		if listed {
			history.state = historyDamaged
		}
		return history, nil, nil
	case err != nil:
		return nil, nil, err
	}
	history.hmacKey = secret.Data[keyHistoryHMACEntry]
	switch {
	case secret.Annotations[proxyClusterLabel] != cluster.Namespace+"/"+cluster.Name || len(history.hmacKey) < 32:
		history.state = historyDamaged
	case string(secret.Data[keyHistoryFull]) == "true":
		history.state = historyFull
	case len(secret.Data[keyHistoryList]) == 0:
		history.state = historyDamaged
	default:
		history.state, history.seen = historyKept, strings.Split(string(secret.Data[keyHistoryList]), ",")
	}
	return history, secret, nil
}

func (h *keyHistory) fingerprint(key []byte) string {
	if len(key) == 0 || len(h.hmacKey) == 0 {
		return ""
	}
	digest := sha256.Sum256(key)
	return h.digestFingerprint(digest)
}

func (h *keyHistory) digestFingerprint(digest [sha256.Size]byte) string {
	mac := hmac.New(sha256.New, h.hmacKey)
	_, _ = mac.Write(digest[:])
	return hex.EncodeToString(mac.Sum(nil))
}

func (h *keyHistory) add(pending pendingKeys) bool {
	if h.state == historyDamaged || h.state == historyFull || (!pending.full && len(pending.digests) == 0) {
		return false
	}
	if h.state == historyEmpty {
		h.state, h.hmacKey = historyKept, []byte(rand.Text()+rand.Text())
	}
	changed := false
	for _, digest := range pending.digests {
		if fingerprint := h.digestFingerprint(digest); !contains(h.seen, fingerprint) {
			h.seen, changed = append(h.seen, fingerprint), true
		}
	}
	if pending.full || len(h.seen) > keyHistoryCap {
		h.state, h.seen, changed = historyFull, nil, true
	}
	return changed
}

func (h *keyHistory) write(ctx context.Context, c client.Client, namespace string, cluster *kafscalev1.KafscaleCluster, secret *corev1.Secret) error {
	data := map[string][]byte{keyHistoryHMACEntry: h.hmacKey}
	if h.state == historyFull {
		data[keyHistoryFull] = []byte("true")
	} else {
		data[keyHistoryList] = []byte(strings.Join(h.seen, ","))
	}
	if secret == nil {
		return c.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: keyHistoryName(cluster), Annotations: map[string]string{proxyClusterLabel: cluster.Namespace + "/" + cluster.Name}}, Data: data})
	}
	secret.Data = data
	return c.Update(ctx, secret)
}

func indexKeyHistory(ctx context.Context, c client.Client, namespace string, cluster *kafscalev1.KafscaleCluster) error {
	index := &corev1.Secret{}
	err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: keyHistoryIndex}, index)
	if apierrors.IsNotFound(err) {
		return c.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: keyHistoryIndex}, Data: map[string][]byte{keyHistoryEntry(cluster): []byte(cluster.Namespace + "/" + cluster.Name)}})
	}
	if err != nil {
		return err
	}
	if index.Data == nil {
		index.Data = map[string][]byte{}
	}
	index.Data[keyHistoryEntry(cluster)] = []byte(cluster.Namespace + "/" + cluster.Name)
	return c.Update(ctx, index)
}

func recordKeys(ctx context.Context, c client.Client, cluster *kafscalev1.KafscaleCluster, keys pendingKeys) (*keyHistory, error) {
	namespace := operatorNamespaceFromEnv()
	if namespace == "" {
		return nil, fmt.Errorf("%s is not set, so the operator cannot read the forwarding key history", proxyOperatorNamespaceEnvKey)
	}
	var history *keyHistory
	err := retry.OnError(retry.DefaultRetry, func(err error) bool { return apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) }, func() error {
		current, secret, err := readKeyHistory(ctx, c, namespace, cluster)
		if err != nil {
			return err
		}
		if current.add(keys) {
			if err := current.write(ctx, c, namespace, cluster, secret); err != nil {
				return err
			}
		}
		history = current
		return nil
	})
	if err != nil || history.listed || history.state == historyEmpty || history.state == historyDamaged {
		return history, err
	}
	if err := retry.OnError(retry.DefaultRetry, func(err error) bool { return apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) }, func() error {
		return indexKeyHistory(ctx, c, namespace, cluster)
	}); err != nil {
		ctrl.LoggerFrom(ctx).Info("WARNING: the forwarding key history index could not be written; the history of this cluster is saved and the index is retried on the next check", "cluster", cluster.Namespace+"/"+cluster.Name, "error", err.Error())
	}
	return history, nil
}
