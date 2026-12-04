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
	_ "embed"
	"strings"
	"time"

	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

//go:embed crds/kafscaletopics.yaml
var kafscaleTopicCRD []byte

const crdUpgradeFieldManager = "kafscale-crd-upgrade"

func upgradeKafscaleCRDs(ctx context.Context, c client.Client, log logr.Logger, timeout time.Duration) error {
	for _, data := range [][]byte{kafscaleClusterCRD, kafscaleTopicCRD} {
		if err := upgradeCRD(ctx, c, log, data, timeout); err != nil {
			return err
		}
	}
	return nil
}

func upgradeCRD(ctx context.Context, c client.Client, log logr.Logger, data []byte, timeout time.Duration) error {
	object, err := decodeCRD(data)
	if err != nil {
		return err
	}
	desired := &unstructured.Unstructured{Object: object}
	live := &unstructured.Unstructured{}
	live.SetGroupVersionKind(floorCRDGVK)
	err = c.Get(ctx, client.ObjectKey{Name: desired.GetName()}, live)
	if apierrors.IsNotFound(err) {
		log.Info("the CRD is not installed, so Helm installs it from crds/", "crd", desired.GetName())
		return nil
	}
	if err != nil {
		return err
	}
	if newer := crdSchemaGaps(live.Object, desired.Object); len(newer) > 0 || crdSchemaVersion(live) > crdSchemaVersion(desired) {
		log.Info("the served CRD is newer than this chart, so it is kept", "crd", desired.GetName(), "fields", strings.Join(newer, ", "))
		return nil
	}
	if err := c.Apply(ctx, client.ApplyConfigurationFromUnstructured(desired), client.FieldOwner(crdUpgradeFieldManager), client.ForceOwnership); err != nil {
		return err
	}
	log.Info("applied the CRD", "crd", desired.GetName())
	return waitCRDEstablished(ctx, c, desired.GetName(), timeout, false)
}
