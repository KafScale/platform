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
	"flag"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/KafScale/platform/v2/pkg/authn"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"
)

var floorCRDGVK = schema.GroupVersionKind{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"}

type FloorJobOptions struct {
	CRDFile         string
	FloorName       string
	Instance        string
	Namespace       string
	LegacyName      string
	LegacyNamespace string
	Profile         string
	RequirePQ       bool
	Image           string
	ServiceType     string
	Ports           []string
	Services        []string
	AllowDowngrade  bool
	Timeout         time.Duration
}

func RunProxyTLSFloorJob(ctx context.Context, c client.Client, opts FloorJobOptions) error {
	if opts.Timeout <= 0 {
		opts.Timeout = 2 * time.Minute
	}
	if opts.CRDFile != "" {
		data, err := os.ReadFile(opts.CRDFile)
		if err != nil {
			return err
		}
		if err := installFloorCRD(ctx, c, data, opts.Timeout); err != nil {
			return err
		}
	}
	if opts.FloorName == "" {
		return nil
	}
	return applyHelmFloor(ctx, c, opts)
}

func installFloorCRD(ctx context.Context, c client.Client, data []byte, timeout time.Duration) error {
	desired := &unstructured.Unstructured{}
	if err := yaml.Unmarshal(data, &desired.Object); err != nil {
		return fmt.Errorf("decode the ClusterProxyTLSFloor CRD: %w", err)
	}
	if desired.GetKind() != "CustomResourceDefinition" || desired.GetName() == "" {
		return errors.New("the CRD file does not hold a CustomResourceDefinition")
	}
	live := &unstructured.Unstructured{}
	live.SetGroupVersionKind(floorCRDGVK)
	err := c.Get(ctx, client.ObjectKey{Name: desired.GetName()}, live)
	switch {
	case apierrors.IsNotFound(err):
		if err := c.Create(ctx, desired); err != nil {
			return err
		}
	case err != nil:
		return err
	default:
		desired.SetResourceVersion(live.GetResourceVersion())
		if err := c.Update(ctx, desired); err != nil {
			return err
		}
	}
	return wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, timeout, true, func(ctx context.Context) (bool, error) {
		crd := &unstructured.Unstructured{}
		crd.SetGroupVersionKind(floorCRDGVK)
		if err := c.Get(ctx, client.ObjectKey{Name: desired.GetName()}, crd); err != nil {
			return false, nil
		}
		conditions, _, _ := unstructured.NestedSlice(crd.Object, "status", "conditions")
		for _, entry := range conditions {
			item, _ := entry.(map[string]any)
			if item["type"] == "Established" && item["status"] == "True" {
				floor := &unstructured.Unstructured{}
				floor.SetGroupVersionKind(proxyTLSFloorGVK)
				err := c.Get(ctx, client.ObjectKey{Name: "kafscale-crd-probe"}, floor)
				return !meta.IsNoMatchError(err), nil
			}
		}
		return false, nil
	})
}

func floorProfileRank(profile string) int {
	return proxyTLSRank(authn.PQPolicy{Profile: profile})
}

func applyHelmFloor(ctx context.Context, c client.Client, opts FloorJobOptions) error {
	if _, err := authn.ParsePQPolicy(opts.Profile, strconv.FormatBool(opts.RequirePQ)); err != nil {
		return err
	}
	if opts.Namespace == "" {
		return errors.New("the proxy namespace is required")
	}
	if err := refuseBelowLegacy(ctx, c, opts); err != nil {
		return err
	}
	desired := &unstructured.Unstructured{}
	desired.SetGroupVersionKind(proxyTLSFloorGVK)
	desired.SetName(opts.FloorName)
	desired.SetLabels(map[string]string{
		"app.kubernetes.io/instance":  opts.Instance,
		"app.kubernetes.io/part-of":   "kafscale",
		"app.kubernetes.io/component": "proxy-tls-floor",
	})
	fillFloorSpec(desired, opts)
	if opts.AllowDowngrade {
		desired.SetAnnotations(map[string]string{proxyTLSAllowDowngradeAnnotation: "true"})
	}

	live := &unstructured.Unstructured{}
	live.SetGroupVersionKind(proxyTLSFloorGVK)
	err := c.Get(ctx, client.ObjectKey{Name: opts.FloorName}, live)
	if apierrors.IsNotFound(err) {
		return c.Create(ctx, desired)
	}
	if err != nil {
		return err
	}
	liveAllow := live.GetAnnotations()[proxyTLSAllowDowngradeAnnotation] == "true"
	liveProfile, _, _ := unstructured.NestedString(live.Object, "spec", "profile")
	liveRequire, _, _ := unstructured.NestedBool(live.Object, "spec", "requirePQ")
	weaker := floorProfileRank(opts.Profile) < floorProfileRank(liveProfile) || (liveRequire && !opts.RequirePQ)
	protected := !reflect.DeepEqual(floorProtected(live), floorProtected(desired)) || !reflect.DeepEqual(live.GetLabels(), desired.GetLabels())
	if (weaker || protected) && !liveAllow {
		if !opts.AllowDowngrade {
			return fmt.Errorf("the ClusterProxyTLSFloor %s must be lowered or changed (image, ports, services, serviceType or labels) and does not carry the annotation %s: run kubectl annotate clusterproxytlsfloor %s %s=true, then repeat the upgrade, or set proxy.tls.pq.allowDowngrade=true", opts.FloorName, proxyTLSAllowDowngradeAnnotation, opts.FloorName, proxyTLSAllowDowngradeAnnotation)
		}
		annotations := live.GetAnnotations()
		if annotations == nil {
			annotations = map[string]string{}
		}
		annotations[proxyTLSAllowDowngradeAnnotation] = "true"
		live.SetAnnotations(annotations)
		if err := c.Update(ctx, live); err != nil {
			return err
		}
	}
	annotations := live.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	if opts.AllowDowngrade {
		annotations[proxyTLSAllowDowngradeAnnotation] = "true"
	} else {
		delete(annotations, proxyTLSAllowDowngradeAnnotation)
	}
	if reflect.DeepEqual(floorProtected(live), floorProtected(desired)) && reflect.DeepEqual(live.GetLabels(), desired.GetLabels()) && (len(annotations) == len(live.GetAnnotations()) && (len(annotations) == 0 || reflect.DeepEqual(annotations, live.GetAnnotations()))) && liveProfile == opts.Profile && liveRequire == opts.RequirePQ {
		return nil
	}
	live.SetLabels(desired.GetLabels())
	live.SetAnnotations(annotations)
	fillFloorSpec(live, opts)
	return c.Update(ctx, live)
}

func fillFloorSpec(floor *unstructured.Unstructured, opts FloorJobOptions) {
	_ = unstructured.SetNestedField(floor.Object, opts.Namespace, "spec", "namespace")
	_ = unstructured.SetNestedField(floor.Object, opts.Profile, "spec", "profile")
	_ = unstructured.SetNestedField(floor.Object, opts.RequirePQ, "spec", "requirePQ")
	_ = unstructured.SetNestedField(floor.Object, opts.Image, "spec", "image")
	_ = unstructured.SetNestedField(floor.Object, opts.ServiceType, "spec", "serviceType")
	_ = unstructured.SetNestedStringSlice(floor.Object, nonNil(opts.Ports), "spec", "ports")
	_ = unstructured.SetNestedStringSlice(floor.Object, nonNil(opts.Services), "spec", "services")
}

func nonNil(in []string) []string {
	if in == nil {
		return []string{}
	}
	return in
}

func floorProtected(floor *unstructured.Unstructured) map[string]any {
	out := map[string]any{}
	for _, field := range []string{"namespace", "image", "serviceType"} {
		value, _, _ := unstructured.NestedString(floor.Object, "spec", field)
		out[field] = value
	}
	for _, field := range []string{"ports", "services"} {
		value, _, _ := unstructured.NestedStringSlice(floor.Object, "spec", field)
		out[field] = nonNil(value)
	}
	return out
}

func refuseBelowLegacy(ctx context.Context, c client.Client, opts FloorJobOptions) error {
	if opts.LegacyName == "" || opts.LegacyNamespace == "" {
		return nil
	}
	legacy := &unstructured.Unstructured{}
	legacy.SetGroupVersionKind(legacyProxyTLSFloorGVK)
	err := c.Get(ctx, client.ObjectKey{Namespace: opts.LegacyNamespace, Name: opts.LegacyName}, legacy)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return nil
	}
	if err != nil {
		return err
	}
	held, err := proxyTLSFloorSpecPolicy(legacy)
	if err != nil {
		return err
	}
	next := authn.PQPolicy{Profile: opts.Profile, RequirePQ: opts.RequirePQ}
	if proxyTLSWeaker(next, held) {
		return fmt.Errorf("the namespaced ProxyTLSFloor %s/%s holds a stronger level than the requested policy; the migration never lowers a floor", opts.LegacyNamespace, opts.LegacyName)
	}
	return nil
}

func splitList(value string) []string {
	var out []string
	for _, part := range strings.Split(value, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

func ParseFloorJobArgs(args []string) (FloorJobOptions, error) {
	var opts FloorJobOptions
	var ports, services string
	set := flag.NewFlagSet("proxy-tls-floor", flag.ContinueOnError)
	set.StringVar(&opts.CRDFile, "crd-file", "", "path of the ClusterProxyTLSFloor CRD to apply")
	set.StringVar(&opts.FloorName, "floor-name", "", "name of the ClusterProxyTLSFloor to apply; empty applies only the CRD")
	set.StringVar(&opts.Instance, "instance", "", "Helm release name")
	set.StringVar(&opts.Namespace, "namespace", "", "proxy namespace")
	set.StringVar(&opts.LegacyName, "legacy-name", "", "name of the namespaced ProxyTLSFloor to migrate")
	set.StringVar(&opts.LegacyNamespace, "legacy-namespace", "", "namespace of the namespaced ProxyTLSFloor to migrate")
	set.StringVar(&opts.Profile, "profile", "", "TLS profile of the floor")
	set.BoolVar(&opts.RequirePQ, "require-pq", false, "require post quantum key exchange")
	set.StringVar(&opts.Image, "image", "", "proxy image of the floor")
	set.StringVar(&opts.ServiceType, "service-type", "", "proxy Service type of the floor")
	set.StringVar(&ports, "ports", "", "comma separated proxy container ports")
	set.StringVar(&services, "services", "", "comma separated proxy Service names")
	set.BoolVar(&opts.AllowDowngrade, "allow-downgrade", false, "annotate the floor so it can be lowered")
	set.DurationVar(&opts.Timeout, "timeout", 2*time.Minute, "time to wait for the CRD")
	if err := set.Parse(args); err != nil {
		return FloorJobOptions{}, err
	}
	opts.Ports = splitList(ports)
	opts.Services = splitList(services)
	return opts, nil
}
