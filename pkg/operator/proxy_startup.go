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
	"strings"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func RunProxyStartupChecks(ctx context.Context, reader client.Reader, log logr.Logger) {
	if !proxyTLSGuardEnabled() {
		return
	}
	if namespace := operatorNamespaceFromEnv(); namespace != "" {
		risks, err := NamespaceRisks(ctx, reader, IsolationScope{Namespace: namespace, OperatorUser: operatorUserFromEnv(), TrustedSubjects: trustedSubjectsFromEnv()})
		switch {
		case err != nil:
			log.Error(err, "could not check the operator namespace isolation")
		case len(risks) > 0:
			log.Info("WARNING: the operator namespace is not isolated, so anyone who can run pods or mint tokens there can write the operator ClusterProxyTLSFloor objects", "namespace", namespace, "risks", strings.Join(risks, "; "))
		}
	}
	crd := &unstructured.Unstructured{}
	crd.SetGroupVersionKind(floorCRDGVK)
	switch err := reader.Get(ctx, client.ObjectKey{Name: kafscaleClusterCRDName}, crd); {
	case err != nil:
		log.Error(err, "could not read the KafscaleCluster CRD")
	case !crdServesProxyNamespace(crd):
		log.Info("WARNING: the served KafscaleCluster CRD has no spec.lfsProxy.namespace; proxies of enforced clusters stay held until the chart hook Job applies the current CRD")
	}
}

func operatorNamespaceFromEnv() string {
	return strings.TrimSpace(os.Getenv(proxyOperatorNamespaceEnvKey))
}
