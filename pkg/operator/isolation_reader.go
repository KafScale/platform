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
	"sync"

	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type isolationBindingCache struct {
	mu      sync.Mutex
	objects map[string]rbacv1.ClusterRoleBinding
}

type isolationReader struct {
	client.Reader
	bindings *isolationBindingCache
}

var isolationBindingInit sync.Mutex

func (r *ClusterReconciler) isolationReader() client.Reader {
	isolationBindingInit.Lock()
	if r.isolationBindings == nil {
		r.isolationBindings = &isolationBindingCache{}
	}
	bindings := r.isolationBindings
	isolationBindingInit.Unlock()
	return isolationReader{Reader: r.Client, bindings: bindings}
}

func (r isolationReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	bindings, ok := list.(*rbacv1.ClusterRoleBindingList)
	if !ok {
		return r.Reader.List(ctx, list, opts...)
	}
	r.bindings.mu.Lock()
	defer r.bindings.mu.Unlock()
	if r.bindings.objects == nil {
		if err := r.Reader.List(ctx, bindings, opts...); err != nil {
			return err
		}
		r.bindings.objects = make(map[string]rbacv1.ClusterRoleBinding, len(bindings.Items))
		for _, binding := range bindings.Items {
			r.bindings.objects[binding.Name] = *binding.DeepCopy()
		}
		return nil
	}
	inventory := &metav1.PartialObjectMetadataList{}
	inventory.SetGroupVersionKind(rbacv1.SchemeGroupVersion.WithKind("ClusterRoleBindingList"))
	if err := r.Reader.List(ctx, inventory, opts...); err != nil {
		return err
	}
	next := make(map[string]rbacv1.ClusterRoleBinding, len(inventory.Items))
	result := rbacv1.ClusterRoleBindingList{ListMeta: inventory.ListMeta}
	for _, metadata := range inventory.Items {
		binding, found := r.bindings.objects[metadata.Name]
		if !found || metadata.ResourceVersion == "" || binding.ResourceVersion != metadata.ResourceVersion || binding.UID != metadata.UID {
			fresh := &rbacv1.ClusterRoleBinding{}
			if err := r.Get(ctx, client.ObjectKey{Name: metadata.Name}, fresh); err != nil {
				return err
			}
			binding = *fresh
		}
		next[metadata.Name] = binding
		result.Items = append(result.Items, *binding.DeepCopy())
	}
	r.bindings.objects = next
	*bindings = result
	return nil
}
