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
	"errors"
	"fmt"
	"strings"

	"github.com/KafScale/platform/v2/pkg/operator"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func guardIsolationTimedOut(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || apierrors.IsTimeout(err) {
		return true
	}
	var timeout interface{ Timeout() bool }
	if errors.As(err, &timeout) && timeout.Timeout() {
		return true
	}
	return err != nil && strings.Contains(err.Error(), "client rate limiter Wait returned an error:") && strings.Contains(err.Error(), "would exceed context deadline")
}

type guardIsolationReader struct {
	client.Reader
	clusterBindings *rbacv1.ClusterRoleBindingList
	clusterRoles    map[string]rbacv1.ClusterRole
	roles           map[string]map[string]rbacv1.Role
	checked         map[string]error
}

func newGuardIsolationReader(reader client.Reader) *guardIsolationReader {
	return &guardIsolationReader{Reader: reader, roles: map[string]map[string]rbacv1.Role{}, checked: map[string]error{}}
}

func (r *guardIsolationReader) check(ctx context.Context, scope operator.IsolationScope) error {
	if err, checked := r.checked[scope.Namespace]; checked {
		return err
	}
	risks, err := operator.NamespaceRisks(ctx, r, scope)
	if err != nil {
		err = fmt.Errorf("%w: live RBAC check failed: %w", errGuardIsolationCheck, err)
	} else if len(risks) > 0 {
		err = fmt.Errorf("%w: live RBAC check found unsafe permissions", errGuardIsolation)
	}
	r.checked[scope.Namespace] = err
	return err
}

func (r *guardIsolationReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	switch target := obj.(type) {
	case *rbacv1.Role:
		roles, loaded := r.roles[key.Namespace]
		if !loaded {
			list := &rbacv1.RoleList{}
			if err := r.Reader.List(ctx, list, client.InNamespace(key.Namespace)); err != nil {
				return err
			}
			roles = make(map[string]rbacv1.Role, len(list.Items))
			for _, role := range list.Items {
				roles[role.Name] = role
			}
			r.roles[key.Namespace] = roles
		}
		role, found := roles[key.Name]
		if !found {
			return apierrors.NewNotFound(schema.GroupResource{Group: rbacv1.GroupName, Resource: "roles"}, key.Name)
		}
		*target = *role.DeepCopy()
		return nil
	case *rbacv1.ClusterRole:
		if r.clusterRoles == nil {
			list := &rbacv1.ClusterRoleList{}
			if err := r.Reader.List(ctx, list); err != nil {
				return err
			}
			r.clusterRoles = make(map[string]rbacv1.ClusterRole, len(list.Items))
			for _, role := range list.Items {
				r.clusterRoles[role.Name] = role
			}
		}
		role, found := r.clusterRoles[key.Name]
		if !found {
			return apierrors.NewNotFound(schema.GroupResource{Group: rbacv1.GroupName, Resource: "clusterroles"}, key.Name)
		}
		*target = *role.DeepCopy()
		return nil
	default:
		return r.Reader.Get(ctx, key, obj, opts...)
	}
}

func (r *guardIsolationReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	bindings, ok := list.(*rbacv1.ClusterRoleBindingList)
	if !ok {
		return r.Reader.List(ctx, list, opts...)
	}
	if r.clusterBindings == nil {
		loaded := &rbacv1.ClusterRoleBindingList{}
		if err := r.Reader.List(ctx, loaded, opts...); err != nil {
			return err
		}
		r.clusterBindings = loaded
	}
	*bindings = *r.clusterBindings.DeepCopy()
	return nil
}
