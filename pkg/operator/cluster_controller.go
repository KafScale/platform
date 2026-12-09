// Copyright 2025 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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
	"os"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	"github.com/KafScale/platform/v2/internal/s3env"
)

const (
	defaultBrokerImage           = "ghcr.io/kafscale/kafscale-broker:latest"
	defaultBrokerImagePullPolicy = string(corev1.PullIfNotPresent)
	publishRequeueDelay          = 5 * time.Second
)

var brokerImage = getEnv("BROKER_IMAGE", defaultBrokerImage)
var brokerImagePullPolicy = getEnv("BROKER_IMAGE_PULL_POLICY", defaultBrokerImagePullPolicy)

// ClusterReconciler reconciles KafscaleCluster resources into Deployments/Services.
type ClusterReconciler struct {
	Client    client.Client
	Scheme    *runtime.Scheme
	Publisher *SnapshotPublisher
	Recorder  events.EventRecorder

	snapshotAccess    *snapshotAccessCache
	crdSchema         *crdSchemaCache
	isolationBindings *isolationBindingCache
}

func NewClusterReconciler(mgr ctrl.Manager, publisher *SnapshotPublisher) *ClusterReconciler {
	return &ClusterReconciler{
		Client:         mgr.GetClient(),
		Scheme:         mgr.GetScheme(),
		Publisher:      publisher,
		Recorder:       mgr.GetEventRecorder("kafscale-operator"),
		snapshotAccess: &snapshotAccessCache{},
		crdSchema:      &crdSchemaCache{},
	}
}

// Reconcile ensures broker workloads exist for every KafscaleCluster spec.
func (r *ClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var cluster kafscalev1.KafscaleCluster
	if err := r.Client.Get(ctx, req.NamespacedName, &cluster); err != nil {
		if apierrors.IsNotFound(err) {
			r.snapshotAccess.forget(req.String())
			clearAddressPending(r, req.NamespacedName)
			return ctrl.Result{}, r.cleanupProxyObjects(ctx, req.NamespacedName)
		}
		return ctrl.Result{}, err
	}

	if !cluster.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.finalizeProxy(ctx, &cluster)
	}

	clearAddressPending(r, req.NamespacedName)
	initialConditions := append([]metav1.Condition(nil), cluster.Status.Conditions...)
	r.populateS3CredentialsStatus(ctx, &cluster)
	r.syncCRDCondition(ctx, &cluster)
	etcdResolution, err := r.reconcileClusterSetup(ctx, &cluster)
	if err != nil {
		r.persistStatusAfterFailure(ctx, &cluster, initialConditions)
		return ctrl.Result{}, err
	}
	if snapshotErr := r.verifySnapshotS3Access(ctx, &cluster, etcdResolution); snapshotErr != nil {
		err := snapshotErr
		if r.brokerStatefulSetExists(ctx, &cluster) {
			if workloadErr := r.reconcileClusterWorkloads(ctx, &cluster, etcdResolution.Endpoints); workloadErr != nil {
				err = errors.Join(err, workloadErr)
			} else if publishErr := r.Publisher.Publish(ctx, &cluster, etcdResolution.Endpoints); publishErr != nil {
				err = errors.Join(err, publishErr)
				setClusterCondition(&cluster.Status.Conditions, metav1.Condition{
					Type:               "EtcdAvailable",
					Status:             metav1.ConditionFalse,
					Reason:             "EtcdUnavailable",
					Message:            publishErr.Error(),
					LastTransitionTime: metav1.NewTime(time.Now()),
				})
			} else {
				setClusterCondition(&cluster.Status.Conditions, metav1.Condition{
					Type:               "EtcdAvailable",
					Status:             metav1.ConditionTrue,
					Reason:             "EtcdReady",
					Message:            "Etcd metadata publish succeeded",
					LastTransitionTime: metav1.NewTime(time.Now()),
				})
			}
		}
		_ = r.updateStatus(ctx, &cluster, metav1.ConditionFalse, "SnapshotAccessFailed", snapshotErr.Error())
		return ctrl.Result{}, err
	}
	snapshotRecheck := r.populateEtcdSnapshotStatus(ctx, &cluster, etcdResolution)
	r.pollManagedEtcdHealth(ctx, &cluster, etcdResolution)
	r.populateEtcdMaintenanceStatus(ctx, &cluster, etcdResolution)
	if err := r.reconcileClusterWorkloads(ctx, &cluster, etcdResolution.Endpoints); err != nil {
		r.persistStatusAfterFailure(ctx, &cluster, initialConditions)
		return ctrl.Result{}, err
	}
	if err := r.Publisher.Publish(ctx, &cluster, etcdResolution.Endpoints); err != nil {
		setClusterCondition(&cluster.Status.Conditions, metav1.Condition{
			Type:               "EtcdAvailable",
			Status:             metav1.ConditionFalse,
			Reason:             "EtcdUnavailable",
			Message:            err.Error(),
			LastTransitionTime: metav1.NewTime(time.Now()),
		})
		if err := r.updateStatus(ctx, &cluster, metav1.ConditionFalse, "EtcdUnavailable", "Etcd metadata publish failed"); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: crdRecheckDelay(&cluster, publishRequeueDelay)}, nil
	}
	setClusterCondition(&cluster.Status.Conditions, metav1.Condition{
		Type:               "EtcdAvailable",
		Status:             metav1.ConditionTrue,
		Reason:             "EtcdReady",
		Message:            "Etcd metadata publish succeeded",
		LastTransitionTime: metav1.NewTime(time.Now()),
	})
	if reason, message, notReady := isolationNotReady(&cluster); notReady {
		if err := r.updateStatus(ctx, &cluster, metav1.ConditionFalse, reason, message); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: crdRecheckDelay(&cluster, notReadyRequeueDelay(r.requeueDelay(req.NamespacedName, snapshotRecheck)))}, nil
	}
	if err := r.updateStatus(ctx, &cluster, metav1.ConditionTrue, "Ready", "Reconciled"); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: crdRecheckDelay(&cluster, r.requeueDelay(req.NamespacedName, snapshotRecheck))}, nil
}

func (r *ClusterReconciler) reconcileClusterSetup(ctx context.Context, cluster *kafscalev1.KafscaleCluster) (EtcdResolution, error) {
	if err := r.reconcileKafkaNetworkPolicy(ctx, cluster); err != nil {
		return EtcdResolution{}, err
	}
	return EnsureEtcd(ctx, r.Client, r.Scheme, cluster)
}

func (r *ClusterReconciler) reconcileClusterWorkloads(ctx context.Context, cluster *kafscalev1.KafscaleCluster, endpoints []string) error {
	if err := r.deleteLegacyBrokerDeployment(ctx, cluster); err != nil {
		return err
	}
	if err := r.reconcileBrokerDeployment(ctx, cluster, endpoints); err != nil {
		return err
	}
	if err := r.reconcileBrokerHeadlessService(ctx, cluster); err != nil {
		return err
	}
	if err := r.reconcileBrokerService(ctx, cluster); err != nil {
		return err
	}
	if err := r.reconcileLfsProxyResources(ctx, cluster, endpoints); err != nil {
		return err
	}
	return r.reconcileBrokerHPA(ctx, cluster)
}

func (r *ClusterReconciler) brokerStatefulSetExists(ctx context.Context, cluster *kafscalev1.KafscaleCluster) bool {
	sts := &appsv1.StatefulSet{}
	return r.Client.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: fmt.Sprintf("%s-broker", cluster.Name)}, sts) == nil
}

func (r *ClusterReconciler) persistStatusAfterFailure(ctx context.Context, cluster *kafscalev1.KafscaleCluster, initial []metav1.Condition) {
	var computed []metav1.Condition
	for _, condition := range cluster.Status.Conditions {
		if previous := meta.FindStatusCondition(initial, condition.Type); previous == nil || !equality.Semantic.DeepEqual(*previous, condition) {
			computed = append(computed, condition)
		}
	}
	if len(computed) == 0 {
		return
	}
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		stored := &kafscalev1.KafscaleCluster{}
		if err := r.Client.Get(ctx, client.ObjectKeyFromObject(cluster), stored); err != nil {
			return err
		}
		// A retry can observe a recreated resource or a newer spec. Do not
		// attach observations from the old reconcile to that object/version.
		if stored.UID != cluster.UID || stored.Generation != cluster.Generation {
			return nil
		}
		changed := false
		for _, condition := range computed {
			if meta.SetStatusCondition(&stored.Status.Conditions, condition) {
				changed = true
			}
		}
		if !changed {
			return nil
		}
		return r.Client.Status().Update(ctx, stored)
	})
	if err != nil && !apierrors.IsNotFound(err) {
		ctrl.LoggerFrom(ctx).Error(err, "persist cluster status after a failed reconcile")
	}
}

func (r *ClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&kafscalev1.KafscaleCluster{}).
		Owns(&appsv1.StatefulSet{}).
		Owns(&networkingv1.NetworkPolicy{}).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.Service{}).
		Owns(&batchv1.CronJob{}).
		WatchesMetadata(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(r.clustersForACLSecret)).
		Owns(&autoscalingv2.HorizontalPodAutoscaler{}).
		Complete(r)
}

const (
	operatorBrokerTerminationGraceEnv    = "KAFSCALE_OPERATOR_BROKER_TERMINATION_GRACE_SECONDS"
	defaultBrokerTerminationGraceSeconds = 60
	brokerShutdownReserveSeconds         = 30
	brokerShutdownFlushEnv               = "KAFSCALE_SHUTDOWN_FLUSH_TIMEOUT_SECONDS"
)

func brokerTerminationGraceSeconds() int64 {
	parsed, err := strconv.ParseInt(strings.TrimSpace(os.Getenv(operatorBrokerTerminationGraceEnv)), 10, 64)
	if err != nil || parsed <= brokerShutdownReserveSeconds {
		return defaultBrokerTerminationGraceSeconds
	}
	return parsed
}

func brokerShutdownFlushSeconds() int64 {
	return brokerTerminationGraceSeconds() - brokerShutdownReserveSeconds
}

func (r *ClusterReconciler) reconcileBrokerDeployment(ctx context.Context, cluster *kafscalev1.KafscaleCluster, endpoints []string) error {
	if err := validateKafkaSecurity(cluster.Spec.Security); err != nil {
		return err
	}
	checksum, err := r.kafkaACLChecksum(ctx, cluster)
	if err != nil {
		return err
	}
	s3Checksum, s3ChecksumKnown := r.s3CredentialsChecksum(ctx, cluster)

	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{
		Name:      fmt.Sprintf("%s-broker", cluster.Name),
		Namespace: cluster.Namespace,
	}}

	hpaActive, err := r.brokerHPAActive(ctx, cluster)
	if err != nil {
		return err
	}

	_, err = controllerutil.CreateOrUpdate(ctx, r.Client, sts, func() error {
		replicas := desiredBrokerReplicas(cluster, sts.Spec.Replicas, hpaActive)
		labels := map[string]string{
			"app":     "kafscale-broker",
			"cluster": cluster.Name,
		}
		sts.Spec.ServiceName = brokerHeadlessServiceName(cluster)
		sts.Spec.Selector = &metav1.LabelSelector{MatchLabels: labels}
		sts.Spec.Replicas = &replicas
		sts.Spec.Template.Labels = labels
		setACLChecksum(&sts.Spec.Template, checksum)
		setS3CredentialsChecksum(&sts.Spec.Template, s3Checksum, s3ChecksumKnown)
		sts.Spec.Template.Spec.Affinity = workloadAffinity(cluster.Spec.Brokers.Affinity, labels)
		sts.Spec.Template.Spec.SecurityContext = restrictedPodSecurityContext(false)
		grace := brokerTerminationGraceSeconds()
		sts.Spec.Template.Spec.TerminationGracePeriodSeconds = &grace
		sts.Spec.Template.Spec.Containers = []corev1.Container{
			r.brokerContainer(cluster, endpoints),
		}
		sts.Spec.Template.Spec.Volumes = nil
		brokerKafkaSecurity(&sts.Spec.Template.Spec, cluster.Spec.Security)
		return controllerutil.SetControllerReference(cluster, sts, r.Scheme)
	})
	return err
}

func (r *ClusterReconciler) brokerHPAActive(ctx context.Context, cluster *kafscalev1.KafscaleCluster) (bool, error) {
	hpa := &autoscalingv2.HorizontalPodAutoscaler{}
	err := r.Client.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: fmt.Sprintf("%s-broker", cluster.Name)}, hpa)
	if apierrors.IsNotFound(err) || runtime.IsNotRegisteredError(err) || meta.IsNoMatchError(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return metav1.IsControlledBy(hpa, cluster), nil
}

func desiredBrokerReplicas(cluster *kafscalev1.KafscaleCluster, live *int32, hpaActive bool) int32 {
	replicas := int32(3)
	if cluster.Spec.Brokers.Replicas != nil {
		replicas = *cluster.Spec.Brokers.Replicas
	}
	if !hpaActive || live == nil || replicas <= 0 {
		return replicas
	}
	minReplicas, maxReplicas := brokerHPABounds(cluster)
	return min(max(*live, minReplicas), maxReplicas)
}

func brokerHPABounds(cluster *kafscalev1.KafscaleCluster) (int32, int32) {
	minReplicas := int32(3)
	if cluster.Spec.Brokers.Replicas != nil && *cluster.Spec.Brokers.Replicas > 0 {
		minReplicas = *cluster.Spec.Brokers.Replicas
	}
	return minReplicas, minReplicas * 4
}

// workloadAffinity uses an explicit override as a complete replacement. Keeping
// nil and an empty object distinct lets admins opt out of the default rule.
func workloadAffinity(override *corev1.Affinity, labels map[string]string) *corev1.Affinity {
	if override != nil {
		return override.DeepCopy()
	}
	return softPodAntiAffinity(labels)
}

// softPodAntiAffinity returns a preferred (soft) pod anti-affinity that spreads
// replicas across nodes by hostname, so a single-node loss does not take the
// whole quorum (broker or etcd) at once. The selector reuses the pod-template
// label map, so it always matches the very pods it is meant to spread. Soft
// (not required) so a single-node cluster still schedules every replica instead
// of leaving them Pending; on a multi-node cluster the scheduler spreads them.
func softPodAntiAffinity(labels map[string]string) *corev1.Affinity {
	return &corev1.Affinity{
		PodAntiAffinity: &corev1.PodAntiAffinity{
			PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{
				{
					Weight: 100,
					PodAffinityTerm: corev1.PodAffinityTerm{
						LabelSelector: &metav1.LabelSelector{MatchLabels: labels},
						TopologyKey:   "kubernetes.io/hostname",
					},
				},
			},
		},
	}
}

func (r *ClusterReconciler) deleteLegacyBrokerDeployment(ctx context.Context, cluster *kafscalev1.KafscaleCluster) error {
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("%s-broker", cluster.Name),
			Namespace: cluster.Namespace,
		},
	}
	if err := r.Client.Delete(ctx, deploy); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

func (r *ClusterReconciler) brokerContainer(cluster *kafscalev1.KafscaleCluster, endpoints []string) corev1.Container {
	image := strings.TrimSpace(cluster.Spec.Brokers.Image.Repository)
	if image == "" {
		image = brokerImage
	}
	if tag := strings.TrimSpace(cluster.Spec.Brokers.Image.Tag); tag != "" {
		image, _, _ = strings.Cut(image, "@")
		if colon := strings.LastIndex(image, ":"); colon > strings.LastIndex(image, "/") {
			image = image[:colon]
		}
		image += ":" + tag
	}
	pullPolicy := parsePullPolicy(brokerImagePullPolicy)
	replicas := int32(3)
	if cluster.Spec.Brokers.Replicas != nil {
		replicas = *cluster.Spec.Brokers.Replicas
	}
	brokerHost := strings.TrimSpace(cluster.Spec.Brokers.AdvertisedHost)
	if replicas > 1 {
		brokerHost = ""
	}
	brokerPort := int32(9092)
	if cluster.Spec.Brokers.AdvertisedPort != nil && *cluster.Spec.Brokers.AdvertisedPort > 0 {
		brokerPort = *cluster.Spec.Brokers.AdvertisedPort
	}
	env := []corev1.EnvVar{
		{Name: "KAFSCALE_S3_BUCKET", Value: cluster.Spec.S3.Bucket},
		{Name: "KAFSCALE_S3_REGION", Value: cluster.Spec.S3.Region},
		{Name: "KAFSCALE_S3_NAMESPACE", Value: cluster.Namespace},
		{Name: "KAFSCALE_ETCD_ENDPOINTS", Value: strings.Join(endpoints, ",")},
		{Name: "KAFSCALE_BROKER_ADDR", Value: ":9092"},
		{Name: "KAFSCALE_BROKER_SERVICE", Value: brokerHeadlessServiceName(cluster)},
		{Name: "POD_NAME", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}},
		{Name: "POD_NAMESPACE", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"}}},
		{Name: "KAFSCALE_BROKER_PORT", Value: fmt.Sprintf("%d", brokerPort)},
		{Name: "KAFSCALE_METRICS_ADDR", Value: ":9093"},
		{Name: brokerShutdownFlushEnv, Value: strconv.FormatInt(brokerShutdownFlushSeconds(), 10)},
	}
	if brokerHost != "" {
		env = append(env, corev1.EnvVar{Name: "KAFSCALE_BROKER_HOST", Value: brokerHost})
	}
	if s3env.Trim(cluster.Spec.S3.Endpoint) != "" {
		env = append(env, corev1.EnvVar{Name: "KAFSCALE_S3_ENDPOINT", Value: cluster.Spec.S3.Endpoint})
		env = append(env, corev1.EnvVar{Name: "KAFSCALE_S3_PATH_STYLE", Value: "true"})
	}
	if kmsKeyARN := s3env.Trim(cluster.Spec.S3.KMSKeyARN); kmsKeyARN != "" {
		env = append(env, corev1.EnvVar{Name: "KAFSCALE_S3_KMS_ARN", Value: kmsKeyARN})
	}
	if strings.TrimSpace(cluster.Spec.S3.ReadBucket) != "" {
		env = append(env, corev1.EnvVar{Name: "KAFSCALE_S3_READ_BUCKET", Value: cluster.Spec.S3.ReadBucket})
	}
	if s3env.Trim(cluster.Spec.S3.ReadRegion) != "" {
		env = append(env, corev1.EnvVar{Name: "KAFSCALE_S3_READ_REGION", Value: cluster.Spec.S3.ReadRegion})
	}
	if s3env.Trim(cluster.Spec.S3.ReadEndpoint) != "" {
		env = append(env, corev1.EnvVar{Name: "KAFSCALE_S3_READ_ENDPOINT", Value: cluster.Spec.S3.ReadEndpoint})
	}
	if cluster.Spec.Config.SegmentBytes > 0 {
		env = append(env, corev1.EnvVar{
			Name:  "KAFSCALE_SEGMENT_BYTES",
			Value: fmt.Sprintf("%d", cluster.Spec.Config.SegmentBytes),
		})
	}
	if value := cluster.Spec.Config.OffsetsRetentionMinutes; value != nil {
		env = append(env, corev1.EnvVar{Name: "KAFSCALE_OFFSETS_RETENTION_MINUTES", Value: fmt.Sprintf("%d", *value)})
	}

	if cluster.Spec.Config.FlushIntervalMs > 0 {
		env = append(env, corev1.EnvVar{
			Name:  "KAFSCALE_FLUSH_INTERVAL_MS",
			Value: fmt.Sprintf("%d", cluster.Spec.Config.FlushIntervalMs),
		})
	}
	if cluster.Spec.Config.CacheSize != "" {
		env = append(env, corev1.EnvVar{
			Name:  "KAFSCALE_CACHE_BYTES",
			Value: cluster.Spec.Config.CacheSize,
		})
	}
	if cluster.Spec.Config.ResponseWriteTimeoutMs > 0 {
		env = append(env, corev1.EnvVar{Name: "KAFSCALE_RESPONSE_WRITE_TIMEOUT_MS", Value: fmt.Sprintf("%d", cluster.Spec.Config.ResponseWriteTimeoutMs)})
	}

	if val := strings.TrimSpace(os.Getenv("KAFSCALE_ACL_ENABLED")); val != "" {
		env = append(env, corev1.EnvVar{Name: "KAFSCALE_ACL_ENABLED", Value: val})
	}
	if val := strings.TrimSpace(os.Getenv("KAFSCALE_ACL_JSON")); val != "" {
		env = append(env, corev1.EnvVar{Name: "KAFSCALE_ACL_JSON", Value: val})
	}
	if val := strings.TrimSpace(os.Getenv("KAFSCALE_ACL_FILE")); val != "" {
		env = append(env, corev1.EnvVar{Name: "KAFSCALE_ACL_FILE", Value: val})
	}
	if val := strings.TrimSpace(os.Getenv("KAFSCALE_ACL_FAIL_OPEN")); val != "" {
		env = append(env, corev1.EnvVar{Name: "KAFSCALE_ACL_FAIL_OPEN", Value: val})
	}
	if val := strings.TrimSpace(os.Getenv("KAFSCALE_PRINCIPAL_SOURCE")); val != "" {
		env = append(env, corev1.EnvVar{Name: "KAFSCALE_PRINCIPAL_SOURCE", Value: val})
	}
	if val := strings.TrimSpace(os.Getenv("KAFSCALE_PROXY_PROTOCOL")); val != "" {
		env = append(env, corev1.EnvVar{Name: "KAFSCALE_PROXY_PROTOCOL", Value: val})
	}
	for _, name := range []string{s3ProbePrefixEnv, s3ProbeSkipDeleteEnv, "KAFSCALE_S3_HEALTH_WINDOW_SEC", "KAFSCALE_S3_LATENCY_WARN_MS", "KAFSCALE_S3_LATENCY_CRIT_MS", "KAFSCALE_S3_ERROR_RATE_WARN", "KAFSCALE_S3_ERROR_RATE_CRIT"} {
		if val := strings.TrimSpace(os.Getenv(name)); val != "" {
			env = append(env, corev1.EnvVar{Name: name, Value: val})
		}
	}
	if val := strings.TrimSpace(os.Getenv("KAFSCALE_LOG_LEVEL")); val != "" {
		env = append(env, corev1.EnvVar{Name: "KAFSCALE_LOG_LEVEL", Value: val})
	}
	if val := strings.TrimSpace(os.Getenv("KAFSCALE_TRACE_KAFKA")); val != "" {
		env = append(env, corev1.EnvVar{Name: "KAFSCALE_TRACE_KAFKA", Value: val})
	}
	var envFrom []corev1.EnvFromSource
	if s3env.Trim(cluster.Spec.S3.CredentialsSecretRef) != "" {
		envFrom = append(envFrom, corev1.EnvFromSource{
			SecretRef: &corev1.SecretEnvSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: cluster.Spec.S3.CredentialsSecretRef},
				Optional:             boolPtr(true),
			},
		})
	}

	resources := corev1.ResourceRequirements{
		Requests: cloneResourceList(cluster.Spec.Brokers.Resources.Requests),
		Limits:   cloneResourceList(cluster.Spec.Brokers.Resources.Limits),
	}

	return corev1.Container{
		Name:            "broker",
		SecurityContext: restrictedContainerSecurityContext(),
		Image:           image,
		ImagePullPolicy: pullPolicy,
		Ports: []corev1.ContainerPort{
			{Name: "kafka", ContainerPort: 9092},
			{Name: "metrics", ContainerPort: 9093},
		},
		ReadinessProbe: &corev1.Probe{
			ProbeHandler:        corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/readyz", Port: intstr.FromString("metrics")}},
			InitialDelaySeconds: 2,
			PeriodSeconds:       5,
			TimeoutSeconds:      2,
			FailureThreshold:    3,
		},
		Env:       env,
		EnvFrom:   envFrom,
		Resources: resources,
	}
}

func parsePullPolicy(policy string) corev1.PullPolicy {
	switch strings.TrimSpace(policy) {
	case string(corev1.PullAlways):
		return corev1.PullAlways
	case string(corev1.PullNever):
		return corev1.PullNever
	default:
		return corev1.PullIfNotPresent
	}
}

func parseServiceType(serviceType string) corev1.ServiceType {
	switch strings.TrimSpace(serviceType) {
	case string(corev1.ServiceTypeLoadBalancer):
		return corev1.ServiceTypeLoadBalancer
	case string(corev1.ServiceTypeNodePort):
		return corev1.ServiceTypeNodePort
	case string(corev1.ServiceTypeClusterIP):
		return corev1.ServiceTypeClusterIP
	default:
		return ""
	}
}

func parseExternalTrafficPolicy(policy string) corev1.ServiceExternalTrafficPolicy {
	switch strings.TrimSpace(policy) {
	case string(corev1.ServiceExternalTrafficPolicyTypeLocal):
		return corev1.ServiceExternalTrafficPolicyTypeLocal
	case string(corev1.ServiceExternalTrafficPolicyTypeCluster):
		return corev1.ServiceExternalTrafficPolicyTypeCluster
	default:
		return ""
	}
}

func copyStringMap(source map[string]string) map[string]string {
	if len(source) == 0 {
		return nil
	}
	dest := make(map[string]string, len(source))
	for key, val := range source {
		dest[key] = val
	}
	return dest
}

func brokerHeadlessServiceName(cluster *kafscalev1.KafscaleCluster) string {
	return fmt.Sprintf("%s-broker-headless", cluster.Name)
}

func (r *ClusterReconciler) reconcileBrokerHeadlessService(ctx context.Context, cluster *kafscalev1.KafscaleCluster) error {
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      brokerHeadlessServiceName(cluster),
			Namespace: cluster.Namespace,
		},
	}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, svc, func() error {
		svc.Spec.Selector = map[string]string{
			"app":     "kafscale-broker",
			"cluster": cluster.Name,
		}
		svc.Spec.Ports = []corev1.ServicePort{
			{Name: "kafka", Port: 9092, TargetPort: intstr.FromString("kafka")},
			{Name: "metrics", Port: 9093, TargetPort: intstr.FromString("metrics")},
		}
		svc.Spec.ClusterIP = corev1.ClusterIPNone
		return controllerutil.SetControllerReference(cluster, svc, r.Scheme)
	})
	return err
}

func (r *ClusterReconciler) reconcileBrokerService(ctx context.Context, cluster *kafscalev1.KafscaleCluster) error {
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("%s-broker", cluster.Name),
			Namespace: cluster.Namespace,
		},
	}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, svc, func() error {
		svc.Spec.Selector = map[string]string{
			"app":     "kafscale-broker",
			"cluster": cluster.Name,
		}
		ports := []corev1.ServicePort{
			{Name: "kafka", Port: 9092, TargetPort: intstr.FromString("kafka")},
			{Name: "metrics", Port: 9093, TargetPort: intstr.FromString("metrics")},
		}
		if nodePort := cluster.Spec.Brokers.Service.KafkaNodePort; nodePort != nil && *nodePort > 0 {
			ports[0].NodePort = *nodePort
		}
		if nodePort := cluster.Spec.Brokers.Service.MetricsNodePort; nodePort != nil && *nodePort > 0 {
			ports[1].NodePort = *nodePort
		}
		svc.Spec.Ports = ports
		svc.Spec.Type = parseServiceType(cluster.Spec.Brokers.Service.Type)
		if svc.Spec.Type == "" {
			svc.Spec.Type = corev1.ServiceTypeClusterIP
		}
		if annotations := cluster.Spec.Brokers.Service.Annotations; len(annotations) > 0 {
			svc.Annotations = copyStringMap(annotations)
		}
		if strings.TrimSpace(cluster.Spec.Brokers.Service.LoadBalancerIP) != "" {
			svc.Spec.LoadBalancerIP = strings.TrimSpace(cluster.Spec.Brokers.Service.LoadBalancerIP)
		}
		if ranges := cluster.Spec.Brokers.Service.LoadBalancerSourceRanges; len(ranges) > 0 {
			svc.Spec.LoadBalancerSourceRanges = append([]string(nil), ranges...)
		}
		if policy := parseExternalTrafficPolicy(cluster.Spec.Brokers.Service.ExternalTrafficPolicy); policy != "" {
			svc.Spec.ExternalTrafficPolicy = policy
		}
		return controllerutil.SetControllerReference(cluster, svc, r.Scheme)
	})
	return err
}

func (r *ClusterReconciler) reconcileBrokerHPA(ctx context.Context, cluster *kafscalev1.KafscaleCluster) error {
	hpa := &autoscalingv2.HorizontalPodAutoscaler{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("%s-broker", cluster.Name),
			Namespace: cluster.Namespace,
		},
	}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, hpa, func() error {
		minReplicas, maxReplicas := brokerHPABounds(cluster)
		hpa.Spec.MinReplicas = &minReplicas
		hpa.Spec.MaxReplicas = maxReplicas
		if hpa.Spec.Behavior == nil {
			hpa.Spec.Behavior = &autoscalingv2.HorizontalPodAutoscalerBehavior{}
		}
		hpa.Spec.Behavior.ScaleUp = brokerHPAScaleUp()
		hpa.Spec.Behavior.ScaleDown = brokerHPAScaleDown()
		hpa.Spec.ScaleTargetRef = autoscalingv2.CrossVersionObjectReference{
			Kind:       "StatefulSet",
			Name:       fmt.Sprintf("%s-broker", cluster.Name),
			APIVersion: "apps/v1",
		}
		hpa.Spec.Metrics = []autoscalingv2.MetricSpec{
			{
				Type: autoscalingv2.ResourceMetricSourceType,
				Resource: &autoscalingv2.ResourceMetricSource{
					Name: corev1.ResourceCPU,
					Target: autoscalingv2.MetricTarget{
						Type:               autoscalingv2.UtilizationMetricType,
						AverageUtilization: int32Ptr(70),
					},
				},
			},
			{
				Type: autoscalingv2.ResourceMetricSourceType,
				Resource: &autoscalingv2.ResourceMetricSource{
					Name: corev1.ResourceMemory,
					Target: autoscalingv2.MetricTarget{
						Type:               autoscalingv2.UtilizationMetricType,
						AverageUtilization: int32Ptr(80),
					},
				},
			},
		}
		return controllerutil.SetControllerReference(cluster, hpa, r.Scheme)
	})
	return err
}

func brokerHPAScaleUp() *autoscalingv2.HPAScalingRules {
	window := int32(60)
	policy := autoscalingv2.MaxChangePolicySelect
	return &autoscalingv2.HPAScalingRules{
		StabilizationWindowSeconds: &window,
		SelectPolicy:               &policy,
		Policies: []autoscalingv2.HPAScalingPolicy{
			{Type: autoscalingv2.PercentScalingPolicy, Value: 100, PeriodSeconds: 15},
			{Type: autoscalingv2.PodsScalingPolicy, Value: 4, PeriodSeconds: 15},
		},
	}
}

func brokerHPAScaleDown() *autoscalingv2.HPAScalingRules {
	window := int32(300)
	policy := autoscalingv2.MaxChangePolicySelect
	return &autoscalingv2.HPAScalingRules{
		StabilizationWindowSeconds: &window,
		SelectPolicy:               &policy,
		Policies: []autoscalingv2.HPAScalingPolicy{
			{Type: autoscalingv2.PodsScalingPolicy, Value: 1, PeriodSeconds: 60},
		},
	}
}

func (r *ClusterReconciler) updateStatus(ctx context.Context, cluster *kafscalev1.KafscaleCluster, status metav1.ConditionStatus, reason, message string) error {
	condition := metav1.Condition{
		Type:               "Ready",
		Status:             status,
		LastTransitionTime: metav1.NewTime(time.Now()),
		Reason:             reason,
		Message:            message,
	}
	cluster.Status.Phase = reason
	setClusterCondition(&cluster.Status.Conditions, condition)
	if err := r.Client.Status().Update(ctx, cluster); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	recordClusterCount(ctx, r.Client)
	return nil
}

func (r *ClusterReconciler) populateEtcdSnapshotStatus(ctx context.Context, cluster *kafscalev1.KafscaleCluster, resolution EtcdResolution) time.Duration {
	clusterKey := cluster.Namespace + "/" + cluster.Name
	now := time.Now()
	if !resolution.Managed {
		operatorEtcdSnapshotAge.WithLabelValues(clusterKey).Set(0)
		operatorEtcdSnapshotLastSuccess.WithLabelValues(clusterKey).Set(0)
		operatorEtcdSnapshotLastSchedule.WithLabelValues(clusterKey).Set(0)
		operatorEtcdSnapshotStale.WithLabelValues(clusterKey).Set(0)
		operatorEtcdSnapshotSuccess.WithLabelValues(clusterKey).Set(0)
		meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{
			Type:               "EtcdSnapshot",
			Status:             metav1.ConditionFalse,
			Reason:             "SnapshotNotManaged",
			Message:            "Etcd snapshots are managed externally.",
			LastTransitionTime: metav1.NewTime(now),
		})
		return 0
	}

	cron := &batchv1.CronJob{}
	cronKey := client.ObjectKey{Namespace: cluster.Namespace, Name: fmt.Sprintf("%s-etcd-snapshot", cluster.Name)}
	if err := r.Client.Get(ctx, cronKey, cron); err != nil {
		meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{
			Type:               "EtcdSnapshot",
			Status:             metav1.ConditionFalse,
			Reason:             "SnapshotCronMissing",
			Message:            "Etcd snapshot CronJob is missing.",
			LastTransitionTime: metav1.NewTime(now),
		})
		return 0
	}

	var lastSchedule time.Time
	if cron.Status.LastScheduleTime != nil {
		lastSchedule = cron.Status.LastScheduleTime.Time
		operatorEtcdSnapshotLastSchedule.WithLabelValues(clusterKey).Set(float64(lastSchedule.Unix()))
	} else {
		operatorEtcdSnapshotLastSchedule.WithLabelValues(clusterKey).Set(0)
	}

	if cron.Status.LastSuccessfulTime == nil {
		operatorEtcdSnapshotAge.WithLabelValues(clusterKey).Set(0)
		operatorEtcdSnapshotLastSuccess.WithLabelValues(clusterKey).Set(0)
		operatorEtcdSnapshotStale.WithLabelValues(clusterKey).Set(1)
		operatorEtcdSnapshotSuccess.WithLabelValues(clusterKey).Set(0)
		meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{
			Type:               "EtcdSnapshot",
			Status:             metav1.ConditionFalse,
			Reason:             "SnapshotNeverSucceeded",
			Message:            "No successful etcd snapshots recorded yet.",
			LastTransitionTime: metav1.NewTime(now),
		})
		return time.Minute
	}

	lastSuccess := cron.Status.LastSuccessfulTime.Time
	operatorEtcdSnapshotLastSuccess.WithLabelValues(clusterKey).Set(float64(lastSuccess.Unix()))
	age := now.Sub(lastSuccess)
	operatorEtcdSnapshotAge.WithLabelValues(clusterKey).Set(age.Seconds())
	operatorEtcdSnapshotSuccess.WithLabelValues(clusterKey).Set(1)

	staleAfter := time.Duration(snapshotStaleAfterSeconds()) * time.Second
	stale := age > staleAfter
	if stale {
		operatorEtcdSnapshotStale.WithLabelValues(clusterKey).Set(1)
		meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{
			Type:               "EtcdSnapshot",
			Status:             metav1.ConditionFalse,
			Reason:             "SnapshotStale",
			Message:            fmt.Sprintf("Last snapshot %s ago (threshold %s).", age.Round(time.Second), staleAfter),
			LastTransitionTime: metav1.NewTime(now),
		})
		return time.Minute
	}

	operatorEtcdSnapshotStale.WithLabelValues(clusterKey).Set(0)
	message := fmt.Sprintf("Last snapshot %s ago.", age.Round(time.Second))
	if !lastSchedule.IsZero() {
		message = fmt.Sprintf("%s Last scheduled %s ago.", message, now.Sub(lastSchedule).Round(time.Second))
	}
	meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{
		Type:               "EtcdSnapshot",
		Status:             metav1.ConditionTrue,
		Reason:             "SnapshotHealthy",
		Message:            message,
		LastTransitionTime: metav1.NewTime(now),
	})
	recheck := staleAfter - age + time.Second
	if recheck > time.Minute {
		return time.Minute
	}
	return recheck
}

func (r *ClusterReconciler) populateEtcdMaintenanceStatus(ctx context.Context, cluster *kafscalev1.KafscaleCluster, resolution EtcdResolution) {
	now := time.Now()
	if !resolution.Managed || !etcdMaintenanceEnabled() {
		meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{
			Type:               "EtcdMaintenance",
			Status:             metav1.ConditionFalse,
			Reason:             "MaintenanceNotManaged",
			Message:            "Etcd maintenance jobs are not managed for this cluster.",
			LastTransitionTime: metav1.NewTime(now),
		})
		return
	}

	cron := &batchv1.CronJob{}
	cronKey := client.ObjectKey{Namespace: cluster.Namespace, Name: fmt.Sprintf("%s-etcd-maintenance", cluster.Name)}
	if err := r.Client.Get(ctx, cronKey, cron); err != nil {
		meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{
			Type:               "EtcdMaintenance",
			Status:             metav1.ConditionFalse,
			Reason:             "MaintenanceCronMissing",
			Message:            "Etcd maintenance CronJob is missing.",
			LastTransitionTime: metav1.NewTime(now),
		})
		return
	}

	message := "Etcd maintenance CronJobs are scheduled."
	if cron.Status.LastSuccessfulTime != nil {
		message = fmt.Sprintf("Last successful maintenance %s ago.", now.Sub(cron.Status.LastSuccessfulTime.Time).Round(time.Second))
	}
	meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{
		Type:               "EtcdMaintenance",
		Status:             metav1.ConditionTrue,
		Reason:             "MaintenanceScheduled",
		Message:            message,
		LastTransitionTime: metav1.NewTime(now),
	})
}

func setClusterCondition(conditions *[]metav1.Condition, condition metav1.Condition) {
	meta.SetStatusCondition(conditions, condition)
}

func int32Ptr(v int32) *int32 {
	return &v
}

func boolPtr(v bool) *bool {
	return &v
}

func cloneResourceList(in corev1.ResourceList) corev1.ResourceList {
	if len(in) == 0 {
		return nil
	}
	out := corev1.ResourceList{}
	for k, v := range in {
		out[k] = v.DeepCopy()
	}
	return out
}

func getEnv(key, fallback string) string {
	if val := strings.TrimSpace(os.Getenv(key)); val != "" {
		return val
	}
	return fallback
}
