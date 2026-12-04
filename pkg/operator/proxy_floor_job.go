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
	"errors"
	"flag"
	"fmt"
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
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"
)

//go:embed crds/clusterproxytlsfloors.yaml
var clusterProxyTLSFloorCRD []byte

//go:embed crds/kafscaleclusters.yaml
var kafscaleClusterCRD []byte

const (
	crdSchemaAnnotation    = "kafscale.io/crd-schema"
	kafscaleClusterCRDName = "kafscaleclusters.kafscale.io"
)

var floorCRDGVK = schema.GroupVersionKind{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"}

type FloorJobOptions struct {
	FloorName                    string
	Instance                     string
	Namespace                    string
	Profile                      string
	RequirePQ                    bool
	Image                        string
	ChartImage                   string
	AllowedImages                []string
	ServiceType                  string
	Ports                        []string
	Services                     []string
	Secrets                      []string
	ServiceAnnotations           map[string]string
	AllowDowngrade               bool
	ApplyClusterCRD              bool
	AllowSharedNamespace         bool
	Deployment                   string
	PodLabels                    map[string]string
	BrokerNamespaces             []string
	OperatorUser                 string
	TrustedSubjects              []string
	OperatorNamespace            string
	AllowSharedOperatorNamespace bool
	Timeout                      time.Duration
	WaitForAddresses             time.Duration
}

func RunProxyTLSFloorJob(ctx context.Context, c client.Client, opts FloorJobOptions) error {
	if opts.Timeout <= 0 {
		opts.Timeout = 2 * time.Minute
	}
	log := ctrl.Log.WithName("proxy-tls-floor")
	if opts.OperatorNamespace != "" {
		risks, err := NamespaceRisks(ctx, c, IsolationScope{Namespace: opts.OperatorNamespace, OperatorUser: opts.OperatorUser, TrustedSubjects: opts.TrustedSubjects})
		if err != nil {
			return err
		}
		if len(risks) > 0 {
			if !opts.AllowSharedOperatorNamespace {
				return fmt.Errorf("the operator namespace %s is the trust root of the operator ClusterProxyTLSFloor objects, and it is not isolated: %s; remove those bindings, or set operator.proxyTLSFloorGuard.allowSharedOperatorNamespace=true to accept the risk", opts.OperatorNamespace, strings.Join(risks, "; "))
			}
			log.Info("WARNING: the operator namespace is not isolated and allowSharedOperatorNamespace accepts that", "risks", risks)
		}
	}
	if err := installCRD(ctx, c, clusterProxyTLSFloorCRD, opts.Timeout, true); err != nil {
		return err
	}
	if opts.ApplyClusterCRD {
		if err := upgradeKafscaleCRDs(ctx, c, log, opts.Timeout); err != nil {
			return err
		}
	}
	if opts.FloorName == "" {
		if opts.OperatorNamespace == "" {
			return nil
		}
		return failOnExternalIPs(ctx, c, nil)
	}
	clusters, err := liveClusterNamespaces(ctx, c)
	if err != nil {
		return err
	}
	opts.BrokerNamespaces = append(opts.BrokerNamespaces, clusters...)
	if contains(opts.BrokerNamespaces, opts.Namespace) {
		opts.Secrets = nil
	}
	if err := checkProxyNamespace(ctx, c, opts); err != nil {
		return err
	}
	if err := applyHelmFloor(ctx, c, opts); err != nil {
		return err
	}
	ips, err := syncHelmProtectedIPs(ctx, c, opts)
	if err != nil {
		return err
	}
	return failOnExternalIPs(ctx, c, ips)
}

func failOnExternalIPs(ctx context.Context, c client.Client, protected []string) error {
	risks, err := ExternalIPRisks(ctx, c, protected)
	if err != nil {
		return err
	}
	if len(risks) > 0 {
		return fmt.Errorf("spec.externalIPs can intercept the proxy address and is denied while a floor is active: %s; remove them, or label the Namespace %s=true", strings.Join(risks, "; "), allowExternalIPsLabel)
	}
	return nil
}

func checkProxyNamespace(ctx context.Context, c client.Client, opts FloorJobOptions) error {
	if opts.Profile == "" && !opts.RequirePQ {
		return nil
	}
	risks, err := NamespaceRisks(ctx, c, IsolationScope{
		Namespace:        opts.Namespace,
		OperatorUser:     opts.OperatorUser,
		TrustedSubjects:  opts.TrustedSubjects,
		BrokerNamespaces: opts.BrokerNamespaces,
		Deployment:       opts.Deployment,
		PodLabels:        opts.PodLabels,
		Services:         opts.Services,
	})
	if err != nil {
		return err
	}
	if len(risks) == 0 {
		return nil
	}
	if opts.AllowSharedNamespace {
		ctrl.Log.WithName("proxy-tls-floor").Info("WARNING: the proxy namespace is not isolated and proxy.guard.allowSharedNamespace accepts that", "risks", risks)
		return nil
	}
	return fmt.Errorf("the proxy namespace %s is not isolated: %s; remove those rights, or set proxy.guard.allowSharedNamespace=true to accept the risk", opts.Namespace, strings.Join(risks, "; "))
}

func crdSchemaVersion(crd *unstructured.Unstructured) int {
	version, _ := strconv.Atoi(crd.GetAnnotations()[crdSchemaAnnotation])
	return version
}

func installCRD(ctx context.Context, c client.Client, data []byte, timeout time.Duration, probeFloor bool) error {
	desired := &unstructured.Unstructured{}
	if err := yaml.Unmarshal(data, &desired.Object); err != nil {
		return fmt.Errorf("decode the embedded CRD: %w", err)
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
	case crdSchemaVersion(live) >= crdSchemaVersion(desired):
		return nil
	default:
		desired.SetResourceVersion(live.GetResourceVersion())
		if err := c.Update(ctx, desired); err != nil {
			return err
		}
	}
	return waitCRDEstablished(ctx, c, desired.GetName(), timeout, probeFloor)
}

func waitCRDEstablished(ctx context.Context, c client.Client, name string, timeout time.Duration, probeFloor bool) error {
	return wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, timeout, true, func(ctx context.Context) (bool, error) {
		crd := &unstructured.Unstructured{}
		crd.SetGroupVersionKind(floorCRDGVK)
		if err := c.Get(ctx, client.ObjectKey{Name: name}, crd); err != nil {
			return false, nil
		}
		conditions, _, _ := unstructured.NestedSlice(crd.Object, "status", "conditions")
		for _, entry := range conditions {
			item, _ := entry.(map[string]any)
			if item["type"] == "Established" && item["status"] == "True" {
				if !probeFloor {
					return true, nil
				}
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

func jobImageAllowed(opts FloorJobOptions) bool {
	return opts.Image == opts.ChartImage || contains(opts.AllowedImages, opts.Image)
}

func applyHelmFloor(ctx context.Context, c client.Client, opts FloorJobOptions) error {
	if _, err := authn.ParsePQPolicy(opts.Profile, strconv.FormatBool(opts.RequirePQ)); err != nil {
		return err
	}
	if opts.Namespace == "" {
		return errors.New("the proxy namespace is required")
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
	liveImage, _, _ := unstructured.NestedString(live.Object, "spec", "image")
	weaker := floorProfileRank(opts.Profile) < floorProfileRank(liveProfile) || (liveRequire && !opts.RequirePQ)
	protected := !reflect.DeepEqual(floorProtected(live), floorProtected(desired)) || !reflect.DeepEqual(live.GetLabels(), desired.GetLabels())
	consent := weaker || (liveImage != opts.Image && !jobImageAllowed(opts))
	if (weaker || protected) && !liveAllow {
		if consent && !opts.AllowDowngrade {
			return fmt.Errorf("the ClusterProxyTLSFloor %s would be lowered, or would take the proxy image %q that is neither the chart image nor in proxy.guard.allowedImages; set proxy.tls.pq.allowDowngrade=true for this upgrade, then set it back to false", opts.FloorName, opts.Image)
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
	if reflect.DeepEqual(floorProtected(live), floorProtected(desired)) && reflect.DeepEqual(live.GetLabels(), desired.GetLabels()) && len(annotations) == len(live.GetAnnotations()) && (len(annotations) == 0 || reflect.DeepEqual(annotations, live.GetAnnotations())) && liveProfile == opts.Profile && liveRequire == opts.RequirePQ {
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
	_ = unstructured.SetNestedStringSlice(floor.Object, nonNil(opts.Secrets), "spec", "secrets")
	_ = unstructured.SetNestedStringMap(floor.Object, opts.ServiceAnnotations, "spec", "serviceAnnotations")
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
	for _, field := range []string{"ports", "services", "secrets"} {
		value, _, _ := unstructured.NestedStringSlice(floor.Object, "spec", field)
		out[field] = nonNil(value)
	}
	annotations, _, _ := unstructured.NestedStringMap(floor.Object, "spec", "serviceAnnotations")
	if annotations == nil {
		annotations = map[string]string{}
	}
	out["serviceAnnotations"] = annotations
	return out
}

func syncHelmProtectedIPs(ctx context.Context, c client.Client, opts FloorJobOptions) ([]string, error) {
	floor := &unstructured.Unstructured{}
	floor.SetGroupVersionKind(proxyTLSFloorGVK)
	if err := c.Get(ctx, client.ObjectKey{Name: opts.FloorName}, floor); err != nil {
		return nil, err
	}
	found, err := waitForProxyAddresses(ctx, c, opts.Namespace, opts.Services, opts.WaitForAddresses)
	if err != nil {
		return nil, err
	}
	if found.Waiting {
		ctrl.Log.WithName("proxy-tls-floor").Info("WARNING: a proxy Service has no address yet, so protectedIPs lacks it; spec.externalIPs stays denied by the Namespace label rule", "namespace", opts.Namespace)
	}
	ips := found.IPs
	if ips == nil {
		ips = []string{}
	}
	current, _, _ := unstructured.NestedStringSlice(floor.Object, "spec", "protectedIPs")
	if strings.Join(current, ",") == strings.Join(ips, ",") {
		return ips, nil
	}
	_ = unstructured.SetNestedStringSlice(floor.Object, ips, "spec", "protectedIPs")
	return ips, c.Update(ctx, floor)
}

func parseKeyValues(value string) (map[string]string, error) {
	out := map[string]string{}
	for _, part := range splitList(value) {
		key, val, ok := strings.Cut(part, "=")
		if !ok || key == "" {
			return nil, fmt.Errorf("%q is not key=value", part)
		}
		out[key] = val
	}
	return out, nil
}

type repeatedFlag []string

func (r *repeatedFlag) String() string { return strings.Join(*r, ",") }

func (r *repeatedFlag) Set(value string) error {
	*r = append(*r, value)
	return nil
}

func ParseFloorJobArgs(args []string) (FloorJobOptions, error) {
	var opts FloorJobOptions
	var ports, services, secrets, allowedImages, trusted, brokers, podLabels string
	var annotations repeatedFlag
	set := flag.NewFlagSet("proxy-tls-floor", flag.ContinueOnError)
	set.StringVar(&opts.FloorName, "floor-name", "", "name of the ClusterProxyTLSFloor to apply; empty applies only the CRDs and the operator namespace check")
	set.StringVar(&opts.Instance, "instance", "", "Helm release name")
	set.StringVar(&opts.Namespace, "namespace", "", "proxy namespace")
	set.StringVar(&opts.Profile, "profile", "", "TLS profile of the floor")
	set.BoolVar(&opts.RequirePQ, "require-pq", false, "require post quantum key exchange")
	set.StringVar(&opts.Image, "image", "", "proxy image of the floor")
	set.StringVar(&opts.ChartImage, "chart-image", "", "the proxy image the chart ships; moving to it needs no consent")
	set.StringVar(&allowedImages, "allowed-images", "", "comma separated proxy images that need no consent")
	set.StringVar(&opts.ServiceType, "service-type", "", "proxy Service type of the floor")
	set.StringVar(&ports, "ports", "", "comma separated proxy container ports")
	set.StringVar(&services, "services", "", "comma separated proxy Service names")
	set.StringVar(&secrets, "secrets", "", "comma separated Secret names the proxy mounts")
	set.Var(&annotations, "service-annotation", "proxy Service annotation as key=value, repeatable")
	set.BoolVar(&opts.AllowDowngrade, "allow-downgrade", false, "annotate the floor so it can be lowered")
	set.BoolVar(&opts.ApplyClusterCRD, "apply-cluster-crd", false, "apply the embedded KafscaleCluster and KafscaleTopic CRDs with server-side apply")
	set.BoolVar(&opts.AllowSharedNamespace, "allow-shared-namespace", false, "accept a proxy namespace that is not isolated")
	set.StringVar(&opts.Deployment, "deployment", "", "name of the proxy Deployment")
	set.StringVar(&podLabels, "pod-labels", "", "comma separated key=value labels of the proxy pods")
	set.StringVar(&brokers, "broker-namespaces", "", "comma separated broker namespaces")
	set.StringVar(&opts.OperatorUser, "operator-user", "", "user name of the operator service account")
	set.StringVar(&trusted, "trusted-subjects", "", "comma separated trusted subjects")
	set.StringVar(&opts.OperatorNamespace, "operator-namespace", "", "operator namespace to check; empty skips the check")
	set.BoolVar(&opts.AllowSharedOperatorNamespace, "allow-shared-operator-namespace", false, "accept an operator namespace that is not isolated")
	set.DurationVar(&opts.Timeout, "timeout", 2*time.Minute, "time to wait for a CRD")
	set.DurationVar(&opts.WaitForAddresses, "wait-addresses", 0, "time to wait for the proxy Services to get their addresses")
	if err := set.Parse(args); err != nil {
		return FloorJobOptions{}, err
	}
	opts.Ports = splitList(ports)
	opts.Services = splitList(services)
	opts.Secrets = splitList(secrets)
	opts.AllowedImages = splitList(allowedImages)
	opts.TrustedSubjects = splitList(trusted)
	opts.BrokerNamespaces = splitList(brokers)
	var err error
	if opts.PodLabels, err = parseKeyValues(podLabels); err != nil {
		return FloorJobOptions{}, err
	}
	opts.ServiceAnnotations = map[string]string{}
	for _, entry := range annotations {
		key, value, ok := strings.Cut(entry, "=")
		if !ok || key == "" {
			return FloorJobOptions{}, fmt.Errorf("%q is not key=value", entry)
		}
		opts.ServiceAnnotations[key] = value
	}
	return opts, nil
}
