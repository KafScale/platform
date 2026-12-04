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

package console

import (
	"context"
	"time"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/rest"
)

const guardListTimeout = 10 * time.Second

type kubeGuardLister struct {
	client rest.Interface
}

var guardScheme = func() *runtime.Scheme {
	scheme := runtime.NewScheme()
	utilruntime.Must(kafscalev1.AddToScheme(scheme))
	return scheme
}()

func NewKubeGuardLister(config *rest.Config) (GuardClusterLister, error) {
	copied := rest.CopyConfig(config)
	copied.GroupVersion = &kafscalev1.GroupVersion
	copied.APIPath = "/apis"
	copied.Timeout = guardListTimeout
	copied.NegotiatedSerializer = serializer.WithoutConversionCodecFactory{CodecFactory: serializer.NewCodecFactory(guardScheme)}
	client, err := rest.RESTClientFor(copied)
	if err != nil {
		return nil, err
	}
	return &kubeGuardLister{client: client}, nil
}

func (l *kubeGuardLister) ListClusters(ctx context.Context) ([]kafscalev1.KafscaleCluster, error) {
	list := &kafscalev1.KafscaleClusterList{}
	if err := l.client.Get().Resource("kafscaleclusters").Do(ctx).Into(list); err != nil {
		return nil, err
	}
	return list.Items, nil
}
