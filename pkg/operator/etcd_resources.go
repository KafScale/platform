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
	"fmt"
	"os"
	"path"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	"github.com/KafScale/platform/v2/internal/s3env"
)

const (
	operatorEtcdEndpointsEnv             = "KAFSCALE_OPERATOR_ETCD_ENDPOINTS"
	operatorEtcdImageEnv                 = "KAFSCALE_OPERATOR_ETCD_IMAGE"
	operatorEtcdReplicasEnv              = "KAFSCALE_OPERATOR_ETCD_REPLICAS"
	operatorEtcdStorageEnv               = "KAFSCALE_OPERATOR_ETCD_STORAGE_SIZE"
	operatorEtcdClassEnv                 = "KAFSCALE_OPERATOR_ETCD_STORAGE_CLASS"
	operatorEtcdSnapshotBucketEnv        = "KAFSCALE_OPERATOR_ETCD_SNAPSHOT_BUCKET"
	operatorEtcdSnapshotPrefixEnv        = "KAFSCALE_OPERATOR_ETCD_SNAPSHOT_PREFIX"
	operatorEtcdSnapshotScheduleEnv      = "KAFSCALE_OPERATOR_ETCD_SNAPSHOT_SCHEDULE"
	operatorEtcdSnapshotImageEnv         = "KAFSCALE_OPERATOR_ETCD_SNAPSHOT_IMAGE"
	operatorEtcdSnapshotEtcdctlEnv       = "KAFSCALE_OPERATOR_ETCD_SNAPSHOT_ETCDCTL_IMAGE"
	operatorEtcdSnapshotEndpointEnv      = "KAFSCALE_OPERATOR_ETCD_SNAPSHOT_S3_ENDPOINT"
	operatorEtcdSnapshotStaleAfterEnv    = "KAFSCALE_OPERATOR_ETCD_SNAPSHOT_STALE_AFTER_SEC"
	operatorEtcdSnapshotCreateBucketEnv  = "KAFSCALE_OPERATOR_ETCD_SNAPSHOT_CREATE_BUCKET"
	operatorEtcdSnapshotProtectBucketEnv = "KAFSCALE_OPERATOR_ETCD_SNAPSHOT_PROTECT_BUCKET"
	operatorEtcdStorageMemoryEnv         = "KAFSCALE_OPERATOR_ETCD_STORAGE_MEMORY"

	// etcd space-management knobs. KafScale writes one MVCC revision per
	// offset update (one per produce), so the store grows fast under load.
	// These three control periodic compaction and the backend quota; all
	// have safe defaults and only need an override on high-write clusters.
	operatorEtcdQuotaBackendBytesEnv           = "KAFSCALE_OPERATOR_ETCD_QUOTA_BACKEND_BYTES"
	operatorEtcdAutoCompactionRetentionEnv     = "KAFSCALE_OPERATOR_ETCD_AUTO_COMPACTION_RETENTION"
	operatorEtcdAutoCompactionModeEnv          = "KAFSCALE_OPERATOR_ETCD_AUTO_COMPACTION_MODE"
	operatorEtcdMaintenanceScheduleEnv         = "KAFSCALE_OPERATOR_ETCD_MAINTENANCE_SCHEDULE"
	operatorEtcdMaintenanceCheckScheduleEnv    = "KAFSCALE_OPERATOR_ETCD_MAINTENANCE_CHECK_SCHEDULE"
	operatorEtcdMaintenanceEnabledEnv          = "KAFSCALE_OPERATOR_ETCD_MAINTENANCE_ENABLED"
	operatorEtcdMaintenanceSizeThresholdPctEnv = "KAFSCALE_OPERATOR_ETCD_MAINTENANCE_SIZE_THRESHOLD_PCT"
	// Deprecated aliases kept for backward compatibility.
	operatorEtcdDefragScheduleEnv = "KAFSCALE_OPERATOR_ETCD_DEFRAG_SCHEDULE"
	operatorEtcdDefragEnabledEnv  = "KAFSCALE_OPERATOR_ETCD_DEFRAG_ENABLED"

	defaultEtcdImage                 = "gcr.io/etcd-development/etcd:v3.6.14@sha256:a491baeaa0cb0c9cd89c0062ac44ece53886e3e5bddad18d2daf36678ce665b6"
	etcdRestoreRevisionBump          = 1000000000
	defaultEtcdctlImage              = "ghcr.io/kafscale/kafscale-etcd-tools:dev"
	defaultEtcdStorageSize           = "10Gi"
	defaultEtcdReplicas              = 3
	defaultSnapshotPrefix            = "_kafscale/etcd-snapshots"
	legacySnapshotBucketPrefix       = "kafscale-etcd"
	legacySnapshotPrefix             = "etcd-snapshots"
	defaultSnapshotSchedule          = "0 * * * *"
	defaultSnapshotImage             = "amazon/aws-cli:2.15.0"
	defaultSnapshotStaleAfterSeconds = 2 * 60 * 60

	// 4 GiB backend quota: headroom above etcd's 2 GiB default so a write
	// burst cannot exceed the quota between compaction cycles.
	defaultEtcdQuotaBackendBytes = int64(4 * 1024 * 1024 * 1024)
	// 5 minutes of retained revisions keeps recovery/audit history while the
	// compactor keeps pace with the broker write rate.
	defaultEtcdAutoCompactionRetention = "5m"
	// "periodic" compacts on a wall-clock interval (the retention value);
	// "revision" is the only other valid mode.
	defaultEtcdAutoCompactionMode = "periodic"
	// Maintenance CronJob: defrag + alarm disarm. One member at a time.
	defaultEtcdMaintenanceSchedule         = "0 */6 * * *"
	defaultEtcdMaintenanceCheckSchedule    = "*/15 * * * *"
	defaultEtcdMaintenanceSizeThresholdPct = int64(75)
)

type EtcdResolution struct {
	Endpoints []string
	Managed   bool
}

func EnsureEtcd(ctx context.Context, c client.Client, scheme *runtime.Scheme, cluster *kafscalev1.KafscaleCluster) (EtcdResolution, error) {
	if endpoints := cleanEndpoints(cluster.Spec.Etcd.Endpoints); len(endpoints) > 0 {
		return EtcdResolution{Endpoints: endpoints}, nil
	}
	if envEndpoints := parseEnvEndpoints(operatorEtcdEndpointsEnv); len(envEndpoints) > 0 {
		return EtcdResolution{Endpoints: envEndpoints}, nil
	}

	if err := reconcileEtcdResources(ctx, c, scheme, cluster); err != nil {
		return EtcdResolution{}, err
	}
	return EtcdResolution{Endpoints: operatorManagedEtcdEndpoints(cluster), Managed: true}, nil
}

func parseEnvEndpoints(key string) []string {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return nil
	}
	return cleanEndpoints(strings.Split(raw, ","))
}

func cleanEndpoints(list []string) []string {
	seen := make(map[string]struct{})
	out := make([]string, 0, len(list))
	for _, entry := range list {
		val := strings.TrimSpace(entry)
		if val == "" {
			continue
		}
		if _, ok := seen[val]; ok {
			continue
		}
		seen[val] = struct{}{}
		out = append(out, val)
	}
	return out
}

var operatorManagedEtcdEndpoints = managedEtcdEndpoints

func managedEtcdEndpoints(cluster *kafscalev1.KafscaleCluster) []string {
	host := fmt.Sprintf("%s-etcd-client.%s.svc.cluster.local:2379", cluster.Name, cluster.Namespace)
	return []string{"http://" + host}
}

func reconcileEtcdResources(ctx context.Context, c client.Client, scheme *runtime.Scheme, cluster *kafscalev1.KafscaleCluster) error {
	if err := reconcileEtcdHeadlessService(ctx, c, scheme, cluster); err != nil {
		return err
	}
	if err := reconcileEtcdClientService(ctx, c, scheme, cluster); err != nil {
		return err
	}
	if err := reconcileEtcdStatefulSet(ctx, c, scheme, cluster); err != nil {
		return err
	}
	if err := reconcileEtcdPDB(ctx, c, scheme, cluster); err != nil {
		return err
	}
	if err := reconcileEtcdSnapshotCronJob(ctx, c, scheme, cluster); err != nil {
		return err
	}
	if err := reconcileEtcdMaintenanceCronJobs(ctx, c, scheme, cluster); err != nil {
		return err
	}
	return nil
}

func reconcileEtcdHeadlessService(ctx context.Context, c client.Client, scheme *runtime.Scheme, cluster *kafscalev1.KafscaleCluster) error {
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{
		Name:      fmt.Sprintf("%s-etcd", cluster.Name),
		Namespace: cluster.Namespace,
	}}
	_, err := controllerutil.CreateOrUpdate(ctx, c, svc, func() error {
		labels := etcdLabels(cluster)
		svc.Labels = labels
		svc.Spec.ClusterIP = corev1.ClusterIPNone
		// Need to allow peer DNS before readiness to avoid etcd bootstrap deadlock.
		svc.Spec.PublishNotReadyAddresses = true
		svc.Spec.Selector = labels
		svc.Spec.Ports = []corev1.ServicePort{
			{Name: "client", Port: 2379, TargetPort: intstr.FromInt(2379)},
			{Name: "peer", Port: 2380, TargetPort: intstr.FromInt(2380)},
		}
		return controllerutil.SetControllerReference(cluster, svc, scheme)
	})
	return err
}

func reconcileEtcdClientService(ctx context.Context, c client.Client, scheme *runtime.Scheme, cluster *kafscalev1.KafscaleCluster) error {
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{
		Name:      fmt.Sprintf("%s-etcd-client", cluster.Name),
		Namespace: cluster.Namespace,
	}}
	_, err := controllerutil.CreateOrUpdate(ctx, c, svc, func() error {
		labels := etcdLabels(cluster)
		svc.Labels = labels
		svc.Spec.Selector = labels
		svc.Spec.Ports = []corev1.ServicePort{
			{Name: "client", Port: 2379, TargetPort: intstr.FromInt(2379)},
		}
		return controllerutil.SetControllerReference(cluster, svc, scheme)
	})
	return err
}

func reconcileEtcdStatefulSet(ctx context.Context, c client.Client, scheme *runtime.Scheme, cluster *kafscalev1.KafscaleCluster) error {
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{
		Name:      fmt.Sprintf("%s-etcd", cluster.Name),
		Namespace: cluster.Namespace,
	}}
	_, err := controllerutil.CreateOrUpdate(ctx, c, sts, func() error {
		labels := etcdLabels(cluster)
		replicas := etcdReplicas()
		sts.Labels = labels
		sts.Spec.ServiceName = fmt.Sprintf("%s-etcd", cluster.Name)
		sts.Spec.Replicas = &replicas
		sts.Spec.Selector = &metav1.LabelSelector{MatchLabels: labels}
		sts.Spec.Template.Labels = labels
		sts.Spec.Template.Spec.Affinity = workloadAffinity(cluster.Spec.Etcd.Affinity, labels)

		useMemory := parseBoolEnv(operatorEtcdStorageMemoryEnv)
		if useMemory {
			sts.Spec.VolumeClaimTemplates = nil
		} else {
			storageSize := getEnv(operatorEtcdStorageEnv, defaultEtcdStorageSize)
			storageClass := strings.TrimSpace(os.Getenv(operatorEtcdClassEnv))
			sts.Spec.VolumeClaimTemplates = []corev1.PersistentVolumeClaim{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "data"},
					Spec: corev1.PersistentVolumeClaimSpec{
						AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
						Resources: corev1.VolumeResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceStorage: resource.MustParse(storageSize),
							},
						},
						StorageClassName: stringPtrOrNil(storageClass),
					},
				},
			}
		}

		image := getEnv(operatorEtcdImageEnv, defaultEtcdImage)
		volumes := []corev1.Volume{
			{
				Name: "snapshots",
				VolumeSource: corev1.VolumeSource{
					EmptyDir: &corev1.EmptyDirVolumeSource{},
				},
			},
		}
		if useMemory {
			volumes = append(volumes, corev1.Volume{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory},
				},
			})
		}
		sts.Spec.Template.Spec.SecurityContext = restrictedPodSecurityContext(true)
		sts.Spec.Template.Spec.Volumes = append([]corev1.Volume{}, volumes...)
		sts.Spec.Template.Spec.InitContainers = nil

		bucket := snapshotBucket(cluster)
		if bucket != "" {
			sts.Spec.Template.Spec.Volumes = append(sts.Spec.Template.Spec.Volumes, snapshotTempVolume())
			prefix := snapshotPrefix(cluster)
			legacyBucket, legacyPrefix := legacySnapshotLocation(cluster)
			endpoint := s3env.Trim(os.Getenv(operatorEtcdSnapshotEndpointEnv))
			if endpoint == "" {
				endpoint = s3env.Trim(cluster.Spec.S3.Endpoint)
			}
			etcdctlImage := getEnv(operatorEtcdSnapshotEtcdctlEnv, defaultEtcdctlImage)
			backupImage := getEnv(operatorEtcdSnapshotImageEnv, defaultSnapshotImage)

			restoreEnv := []corev1.EnvVar{
				{Name: "HOME", Value: "/tmp"},
				{Name: "AWS_REGION", Value: cluster.Spec.S3.Region},
				{Name: "AWS_DEFAULT_REGION", Value: cluster.Spec.S3.Region},
				{Name: "AWS_EC2_METADATA_DISABLED", Value: "true"},
				{Name: "AWS_MAX_ATTEMPTS", Value: "1"},
				{Name: "SNAPSHOT_BUCKET", Value: bucket},
				{Name: "SNAPSHOT_PREFIX", Value: prefix},
				{Name: "LEGACY_SNAPSHOT_BUCKET", Value: legacyBucket},
				{Name: "LEGACY_SNAPSHOT_PREFIX", Value: legacyPrefix},
			}
			restoreEnv = append(restoreEnv, corev1.EnvVar{Name: "AWS_ENDPOINT_URL", Value: endpoint})
			peerSvc := fmt.Sprintf("%s-etcd", cluster.Name)
			initialCluster := buildEtcdInitialCluster(cluster, int(etcdReplicas()))
			restoreScript := "set -euo pipefail\n" +
				"DATA_DIR=/var/lib/etcd\n" +
				"if [ -d \"$DATA_DIR/member\" ] && [ \"$(ls -A \"$DATA_DIR\")\" ]; then\n" +
				"  echo \"etcd data dir not empty; skipping restore\"\n" +
				"  exit 0\n" +
				"fi\n" +
				"if [ ! -f /snapshots/etcd-snapshot.db ]; then\n" +
				"  echo \"no snapshot file; skipping restore\"\n" +
				"  exit 0\n" +
				"fi\n" +
				"if ! command -v etcdutl >/dev/null 2>&1; then\n" +
				"  echo \"etcdutl not found; snapshot restore requires etcdutl in the image\"\n" +
				"  exit 1\n" +
				"fi\n" +
				"INITIAL_CLUSTER=\"" + initialCluster + "\"\n" +
				"PEER_URL=\"http://${POD_NAME}." + peerSvc + ".${POD_NAMESPACE}.svc.cluster.local:2380\"\n" +
				"etcdutl snapshot restore /snapshots/etcd-snapshot.db " +
				"--data-dir \"$DATA_DIR\" " +
				"--name \"$POD_NAME\" " +
				"--initial-cluster \"$INITIAL_CLUSTER\" " +
				"--initial-cluster-token \"" + cluster.Name + "-etcd\" " +
				"--initial-advertise-peer-urls \"$PEER_URL\" " +
				"--bump-revision " + strconv.Itoa(etcdRestoreRevisionBump) + " " +
				"--mark-compacted\n"

			downloadScript := "set -euo pipefail\n" +
				snapshotCredentialsScript(cluster) +
				"DATA_DIR=/var/lib/etcd\n" +
				"ENDPOINT_OPT=\"\"\n" +
				"if [ -n \"${AWS_ENDPOINT_URL:-}\" ]; then ENDPOINT_OPT=\"--endpoint-url $AWS_ENDPOINT_URL\"; fi\n" +
				"AWS_TIMEOUT_OPT=\"--cli-connect-timeout 2 --cli-read-timeout 5\"\n" +
				"if [ -d \"$DATA_DIR/member\" ] && [ \"$(ls -A \"$DATA_DIR\")\" ]; then\n" +
				"  echo \"etcd data dir not empty; skipping snapshot download\"\n" +
				"  exit 0\n" +
				"fi\n" +
				"if ! command -v python >/dev/null 2>&1; then\n" +
				"  echo \"python is required to decode etcd snapshot listings; check KAFSCALE_OPERATOR_ETCD_SNAPSHOT_IMAGE\" >&2\n" +
				"  exit 1\n" +
				"fi\n" +
				"BASE=\"s3://$SNAPSHOT_BUCKET\"\n" +
				"PREFIX=\"$SNAPSHOT_PREFIX\"\n" +
				"if [ -n \"$PREFIX\" ]; then BASE=\"$BASE/$PREFIX\"; PREFIX=\"$PREFIX/\"; fi\n" +
				"LISTING_SUCCEEDED=0\n" +
				"DECODE_FAILED=0\n" +
				"LATEST=\"\"\n" +
				"attempt=0\n" +
				"while [ $attempt -lt 15 ]; do\n" +
				"  LATEST=\"\"\n" +
				"  if LISTING=$(timeout 120 aws $ENDPOINT_OPT $AWS_TIMEOUT_OPT s3api list-objects-v2 --bucket \"$SNAPSHOT_BUCKET\" --prefix \"$PREFIX\" --query 'sort_by(Contents[?ends_with(Key, `.db`)] || `[]`, &Key)[-1].Key' --output json); then\n" +
				"    if LATEST=$(printf '%s' \"$LISTING\" | " + snapshotKeyDecodeCommand + "); then\n" +
				"      LISTING_SUCCEEDED=1\n" +
				"      DECODE_FAILED=0\n" +
				"      case \"$LATEST\" in\n" +
				"        *.db) ;;\n" +
				"        *) LATEST=\"\" ;;\n" +
				"      esac\n" +
				"    else\n" +
				"      DECODE_FAILED=1\n" +
				"      LATEST=\"\"\n" +
				"      echo \"invalid snapshot listing in $BASE\" >&2\n" +
				"    fi\n" +
				"  else\n" +
				"    echo \"snapshot listing failed in $BASE; retrying\" >&2\n" +
				"  fi\n" +
				"  if [ -n \"$LATEST\" ]; then\n" +
				"    break\n" +
				"  fi\n" +
				"  attempt=$((attempt+1))\n" +
				"  echo \"no snapshot found in $BASE (attempt $attempt)\"\n" +
				"  sleep 2\n" +
				"done\n" +
				"if [ $DECODE_FAILED -ne 0 ]; then\n" +
				"  echo \"could not decode snapshot listing in $BASE\" >&2\n" +
				"  exit 1\n" +
				"fi\n" +
				"if [ $LISTING_SUCCEEDED -eq 0 ]; then\n" +
				"  echo \"could not list snapshots successfully in $BASE after $attempt attempts\" >&2\n" +
				"  exit 1\n" +
				"fi\n" +
				"DOWNLOAD_BUCKET=\"$SNAPSHOT_BUCKET\"\n" +
				"if [ -z \"$LATEST\" ] && [ -n \"$LEGACY_SNAPSHOT_BUCKET\" ]; then\n" +
				"  LEGACY_BASE=\"s3://$LEGACY_SNAPSHOT_BUCKET/$LEGACY_SNAPSHOT_PREFIX/\"\n" +
				"  echo \"no snapshot found in $BASE; checking the location used before this release, $LEGACY_BASE, for snapshots from the last 7 days\"\n" +
				"  if LEGACY_LISTING=$(timeout 120 aws $ENDPOINT_OPT $AWS_TIMEOUT_OPT s3api list-objects-v2 --bucket \"$LEGACY_SNAPSHOT_BUCKET\" --prefix \"$LEGACY_SNAPSHOT_PREFIX/\" --delimiter / --query 'Contents[?ends_with(Key, `.db`)].[Key, LastModified]' --output json) && LATEST=$(printf '%s' \"$LEGACY_LISTING\" | python -c '" + legacySnapshotPickScript + "'); then\n" +
				"    case \"$LATEST\" in\n" +
				"      *.db) DOWNLOAD_BUCKET=\"$LEGACY_SNAPSHOT_BUCKET\" ;;\n" +
				"      *) LATEST=\"\" ;;\n" +
				"    esac\n" +
				"  else\n" +
				"    LATEST=\"\"\n" +
				"    echo \"could not read $LEGACY_BASE\" >&2\n" +
				"  fi\n" +
				"fi\n" +
				"if [ -z \"$LATEST\" ]; then\n" +
				"  echo \"no snapshot found in $BASE\"\n" +
				"  exit 0\n" +
				"fi\n" +
				"echo \"restoring s3://$DOWNLOAD_BUCKET/$LATEST\"\n" +
				"aws $ENDPOINT_OPT $AWS_TIMEOUT_OPT s3 cp \"s3://$DOWNLOAD_BUCKET/$LATEST\" /snapshots/etcd-snapshot.db\n"

			sts.Spec.Template.Spec.InitContainers = []corev1.Container{
				{
					Name:            "snapshot-download",
					SecurityContext: restrictedContainerSecurityContext(),
					Image:           backupImage,
					Command:         []string{"/bin/sh", "-c", downloadScript},
					Env:             restoreEnv,
					EnvFrom:         snapshotCredentialsEnvFrom(cluster),
					WorkingDir:      "/tmp",
					VolumeMounts: []corev1.VolumeMount{
						{Name: "snapshot-tmp", MountPath: "/tmp"},
						{Name: "snapshots", MountPath: "/snapshots"},
						{Name: "data", MountPath: "/var/lib/etcd"},
					},
				},
				{
					Name:            "snapshot-restore",
					SecurityContext: restrictedContainerSecurityContext(),
					Image:           etcdctlImage,
					Command: []string{
						"/bin/sh",
						"-c",
						restoreScript,
					},
					Env: []corev1.EnvVar{
						{Name: "ETCDCTL_API", Value: "3"},
						{Name: "POD_NAME", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}},
						{Name: "POD_NAMESPACE", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"}}},
					},
					VolumeMounts: []corev1.VolumeMount{
						{Name: "snapshots", MountPath: "/snapshots"},
						{Name: "data", MountPath: "/var/lib/etcd"},
					},
				},
			}
		}
		etcdContainer := corev1.Container{
			Name:            "etcd",
			SecurityContext: restrictedContainerSecurityContext(),
			Image:           image,
			Ports: []corev1.ContainerPort{
				{Name: "client", ContainerPort: 2379},
				{Name: "peer", ContainerPort: 2380},
			},
			Env: []corev1.EnvVar{
				{Name: "POD_NAME", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}},
				{Name: "POD_NAMESPACE", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"}}},
			},
			Command: []string{"etcd"},
			Args:    etcdArgs(cluster),
			VolumeMounts: []corev1.VolumeMount{
				{Name: "data", MountPath: "/var/lib/etcd"},
			},
		}
		// Memory-mode guard. With storage-memory mode the data dir is a tmpfs
		// emptyDir, so every byte etcd writes (up to the backend quota) is
		// resident node RAM. A tmpfs has no size cap of its own, so a 4 GiB
		// quota could drive ~4 GiB of node memory and risk an OOM that takes
		// the node down. The tmpfs allocation counts against this container's
		// memory cgroup, so a memory limit bounds it: the kernel reclaims/kills
		// inside the container before the node is starved. The limit is the
		// quota plus headroom for etcd's own heap and bbolt mmap pages; the
		// request matches the quota so the scheduler reserves real capacity.
		// Disk-backed (PVC) mode is unchanged: bytes land on the volume, not RAM.
		if useMemory {
			quota := etcdQuotaBackendBytes()
			memLimit := quota + (512 * 1024 * 1024)
			etcdContainer.Resources = corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceMemory: *resource.NewQuantity(quota, resource.BinarySI),
				},
				Limits: corev1.ResourceList{
					corev1.ResourceMemory: *resource.NewQuantity(memLimit, resource.BinarySI),
				},
			}
		}
		sts.Spec.Template.Spec.Containers = []corev1.Container{etcdContainer}
		return controllerutil.SetControllerReference(cluster, sts, scheme)
	})
	return err
}

func etcdArgs(cluster *kafscalev1.KafscaleCluster) []string {
	peerSvc := fmt.Sprintf("%s-etcd", cluster.Name)
	initialCluster := buildEtcdInitialCluster(cluster, int(etcdReplicas()))
	peerURL := fmt.Sprintf("http://$(POD_NAME).%s.$(POD_NAMESPACE).svc.cluster.local:2380", peerSvc)
	clientURL := fmt.Sprintf("http://$(POD_NAME).%s.$(POD_NAMESPACE).svc.cluster.local:2379", peerSvc)
	return []string{
		"--name=$(POD_NAME)",
		"--data-dir=/var/lib/etcd",
		"--listen-peer-urls=http://0.0.0.0:2380",
		"--listen-client-urls=http://0.0.0.0:2379",
		"--advertise-client-urls=" + clientURL,
		"--initial-advertise-peer-urls=" + peerURL,
		"--initial-cluster=" + initialCluster,
		"--initial-cluster-state=new",
		"--initial-cluster-token=" + cluster.Name + "-etcd",
		// Periodic auto-compaction. KafScale writes one etcd revision per
		// offset update (one per produce), so without compaction the DB fills
		// to the default 2 GiB quota under load and the broker starts rejecting
		// produce with `mvcc: database space exceeded`. Compaction reclaims
		// revisions logically (bbolt pages become reusable). Physical reclaim
		// and NOSPACE alarm disarm run on a separate defrag CronJob.
		// Mode + retention + quota are env-configurable for high-write clusters.
		"--auto-compaction-mode=" + etcdAutoCompactionMode(),
		"--auto-compaction-retention=" + etcdAutoCompactionRetention(),
		// Headroom above the default 2 GiB so a burst cannot exceed the quota
		// between compactions; raises the soft cap inside etcd.
		"--quota-backend-bytes=" + strconv.FormatInt(etcdQuotaBackendBytes(), 10),
	}
}

func buildEtcdInitialCluster(cluster *kafscalev1.KafscaleCluster, replicas int) string {
	peerSvc := fmt.Sprintf("%s-etcd", cluster.Name)
	if replicas < 1 {
		replicas = 1
	}
	members := make([]string, 0, replicas)
	for i := 0; i < replicas; i++ {
		member := fmt.Sprintf(
			"%s-etcd-%d=http://%s-etcd-%d.%s.$(POD_NAMESPACE).svc.cluster.local:2380",
			cluster.Name, i, cluster.Name, i, peerSvc,
		)
		members = append(members, member)
	}
	return strings.Join(members, ",")
}

func reconcileEtcdPDB(ctx context.Context, c client.Client, scheme *runtime.Scheme, cluster *kafscalev1.KafscaleCluster) error {
	pdb := &policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{
		Name:      fmt.Sprintf("%s-etcd", cluster.Name),
		Namespace: cluster.Namespace,
	}}
	_, err := controllerutil.CreateOrUpdate(ctx, c, pdb, func() error {
		labels := etcdLabels(cluster)
		pdb.Labels = labels
		pdb.Spec = policyv1.PodDisruptionBudgetSpec{
			MaxUnavailable: intstrPtr(1),
			Selector:       &metav1.LabelSelector{MatchLabels: labels},
		}
		return controllerutil.SetControllerReference(cluster, pdb, scheme)
	})
	return err
}

func reconcileEtcdSnapshotCronJob(ctx context.Context, c client.Client, scheme *runtime.Scheme, cluster *kafscalev1.KafscaleCluster) error {
	bucket := snapshotBucket(cluster)
	if bucket == "" {
		return nil
	}
	prefix := snapshotPrefix(cluster)
	schedule := getEnv(operatorEtcdSnapshotScheduleEnv, defaultSnapshotSchedule)
	endpoint := s3env.Trim(os.Getenv(operatorEtcdSnapshotEndpointEnv))
	if endpoint == "" {
		endpoint = s3env.Trim(cluster.Spec.S3.Endpoint)
	}
	etcdctlImage := getEnv(operatorEtcdSnapshotEtcdctlEnv, defaultEtcdctlImage)
	backupImage := getEnv(operatorEtcdSnapshotImageEnv, defaultSnapshotImage)
	createBucket := parseBoolEnv(operatorEtcdSnapshotCreateBucketEnv)
	protectBucket := parseBoolEnv(operatorEtcdSnapshotProtectBucketEnv)
	versionBucket := protectBucket && bucket != strings.TrimSpace(cluster.Spec.S3.Bucket)

	cron := &batchv1.CronJob{ObjectMeta: metav1.ObjectMeta{
		Name:      fmt.Sprintf("%s-etcd-snapshot", cluster.Name),
		Namespace: cluster.Namespace,
	}}

	_, err := controllerutil.CreateOrUpdate(ctx, c, cron, func() error {
		labels := etcdLabels(cluster)
		cron.Labels = labels
		cron.Spec.Schedule = schedule
		cron.Spec.ConcurrencyPolicy = batchv1.ForbidConcurrent
		cron.Spec.SuccessfulJobsHistoryLimit = int32Ptr(3)
		cron.Spec.FailedJobsHistoryLimit = int32Ptr(3)
		cron.Spec.JobTemplate.Spec.Template.Labels = etcdJobLabels(cluster)
		cron.Spec.JobTemplate.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyNever
		cron.Spec.JobTemplate.Spec.Template.Spec.SecurityContext = restrictedPodSecurityContext(true)
		cron.Spec.JobTemplate.Spec.Template.Spec.Volumes = []corev1.Volume{
			snapshotTempVolume(),
			{
				Name: "snapshots",
				VolumeSource: corev1.VolumeSource{
					EmptyDir: &corev1.EmptyDirVolumeSource{},
				},
			},
		}

		envFrom := append([]corev1.EnvFromSource{}, snapshotCredentialsEnvFrom(cluster)...)

		cron.Spec.JobTemplate.Spec.Template.Spec.InitContainers = []corev1.Container{
			{
				Name:            "snapshot",
				SecurityContext: restrictedContainerSecurityContext(),
				Image:           etcdctlImage,
				Env: []corev1.EnvVar{
					{Name: "ETCD_ENDPOINTS", Value: strings.Join(managedEtcdEndpoints(cluster), ",")},
					{Name: "ETCDCTL_API", Value: "3"},
				},
				Command: []string{"etcdctl"},
				Args: []string{
					"--endpoints=$(ETCD_ENDPOINTS)",
					"snapshot",
					"save",
					"/snapshots/etcd-snapshot.db",
				},
				VolumeMounts: []corev1.VolumeMount{
					{Name: "snapshots", MountPath: "/snapshots"},
				},
			},
		}

		uploadEnv := []corev1.EnvVar{
			{Name: "HOME", Value: "/tmp"},
			{Name: "AWS_REGION", Value: cluster.Spec.S3.Region},
			{Name: "AWS_DEFAULT_REGION", Value: cluster.Spec.S3.Region},
			{Name: "AWS_EC2_METADATA_DISABLED", Value: "true"},
			{Name: "SNAPSHOT_BUCKET", Value: bucket},
			{Name: "SNAPSHOT_PREFIX", Value: strings.Trim(prefix, "/")},
			{Name: "CREATE_BUCKET", Value: boolToString(createBucket)},
			{Name: "PROTECT_BUCKET", Value: boolToString(protectBucket)},
			{Name: "VERSION_BUCKET", Value: boolToString(versionBucket)},
			{Name: "SNAPSHOT_KMS_KEY_ID", Value: s3env.Trim(cluster.Spec.S3.KMSKeyARN)},
		}
		uploadEnv = append(uploadEnv, corev1.EnvVar{Name: "AWS_ENDPOINT_URL", Value: endpoint})
		cron.Spec.JobTemplate.Spec.Template.Spec.Containers = []corev1.Container{
			{
				Name:            "upload",
				SecurityContext: restrictedContainerSecurityContext(),
				Image:           backupImage,
				Command: []string{
					"/bin/sh",
					"-c",
					"set -euo pipefail\n" +
						snapshotCredentialsScript(cluster) +
						"TS=$(date -u +%Y%m%d%H%M%S)\n" +
						"SNAPSHOT=/snapshots/etcd-snapshot.db\n" +
						"CHECKSUM=/snapshots/etcd-snapshot.db.sha256\n" +
						"ENDPOINT_OPT=\"\"\n" +
						"if [ -n \"${AWS_ENDPOINT_URL:-}\" ]; then ENDPOINT_OPT=\"--endpoint-url $AWS_ENDPOINT_URL\"; fi\n" +
						"if [ \"$CREATE_BUCKET\" = \"1\" ]; then\n" +
						"  if ! aws $ENDPOINT_OPT s3api head-bucket --bucket \"$SNAPSHOT_BUCKET\" >/dev/null 2>&1; then\n" +
						"    if [ \"$AWS_REGION\" = \"us-east-1\" ]; then\n" +
						"      aws $ENDPOINT_OPT s3api create-bucket --bucket \"$SNAPSHOT_BUCKET\"\n" +
						"    else\n" +
						"      aws $ENDPOINT_OPT s3api create-bucket --bucket \"$SNAPSHOT_BUCKET\" --create-bucket-configuration LocationConstraint=\"$AWS_REGION\"\n" +
						"    fi\n" +
						"  fi\n" +
						"fi\n" +
						"if [ \"$PROTECT_BUCKET\" = \"1\" ]; then\n" +
						"  aws $ENDPOINT_OPT s3api head-bucket --bucket \"$SNAPSHOT_BUCKET\" >/dev/null\n" +
						"  if [ \"$VERSION_BUCKET\" = \"1\" ]; then\n" +
						"    if ! VERSIONING_OUT=$(aws $ENDPOINT_OPT s3api put-bucket-versioning --bucket \"$SNAPSHOT_BUCKET\" --versioning-configuration Status=Enabled 2>&1); then\n" +
						"      case \"$VERSIONING_OUT\" in\n" +
						"        *NotImplemented*) echo \"bucket versioning unsupported by endpoint; continuing\" ;;\n" +
						"        *) echo \"$VERSIONING_OUT\" >&2; exit 1 ;;\n" +
						"      esac\n" +
						"    fi\n" +
						"  else\n" +
						"    echo \"snapshot bucket has the same name as spec.s3.bucket; leaving bucket versioning off\"\n" +
						"  fi\n" +
						"  if ! aws $ENDPOINT_OPT s3api put-public-access-block --bucket \"$SNAPSHOT_BUCKET\" --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true >/dev/null 2>&1; then\n" +
						"    echo \"public access block unsupported by endpoint; continuing\"\n" +
						"  fi\n" +
						"fi\n" +
						"SSE_OPT=\"\"\n" +
						"if [ -n \"${SNAPSHOT_KMS_KEY_ID:-}\" ]; then SSE_OPT=\"--sse aws:kms --sse-kms-key-id $SNAPSHOT_KMS_KEY_ID\"; fi\n" +
						"sha256sum \"$SNAPSHOT\" > \"$CHECKSUM\"\n" +
						"aws $ENDPOINT_OPT s3 cp $SSE_OPT \"$SNAPSHOT\" \"s3://$SNAPSHOT_BUCKET/$SNAPSHOT_PREFIX/$TS.db\"\n" +
						"aws $ENDPOINT_OPT s3 cp $SSE_OPT \"$CHECKSUM\" \"s3://$SNAPSHOT_BUCKET/$SNAPSHOT_PREFIX/$TS.db.sha256\"",
				},
				Env:        uploadEnv,
				WorkingDir: "/tmp",
				EnvFrom:    envFrom,
				VolumeMounts: []corev1.VolumeMount{
					{Name: "snapshot-tmp", MountPath: "/tmp"},
					{Name: "snapshots", MountPath: "/snapshots"},
				},
			},
		}
		return controllerutil.SetControllerReference(cluster, cron, scheme)
	})
	return err
}

const snapshotCredentialsSelectScript = "kafscale_trim() {\n" +
	"  LC_ALL=C\n" +
	"  set -- \"${1#\"${1%%[![:space:]]*}\"}\"\n" +
	"  printf '%s' \"${1%\"${1##*[![:space:]]}\"}\"\n" +
	"}\n" +
	"KS_ACCESS=$(kafscale_trim \"${KAFSCALE_S3_ACCESS_KEY:-}\")\n" +
	"KS_SECRET=$(kafscale_trim \"${KAFSCALE_S3_SECRET_KEY:-}\")\n" +
	"KS_TOKEN=$(kafscale_trim \"${KAFSCALE_S3_SESSION_TOKEN:-}\")\n" +
	"PAIR_ACCESS=$(kafscale_trim \"${AWS_ACCESS_KEY_ID:-}\")\n" +
	"PAIR_SECRET=$(kafscale_trim \"${AWS_SECRET_ACCESS_KEY:-}\")\n" +
	"PAIR_TOKEN=$(kafscale_trim \"${AWS_SESSION_TOKEN:-}\")\n" +
	"if [ -n \"${KAFSCALE_S3_SESSION_TOKEN+set}\" ]; then KS_PAIR_TOKEN=\"$KS_TOKEN\"; else KS_PAIR_TOKEN=\"$PAIR_TOKEN\"; fi\n" +
	"if [ -n \"$KS_ACCESS\" ] && [ -n \"$KS_SECRET\" ]; then\n" +
	"  AWS_ACCESS_KEY_ID=\"$KS_ACCESS\"; AWS_SECRET_ACCESS_KEY=\"$KS_SECRET\"; AWS_SESSION_TOKEN=\"$KS_PAIR_TOKEN\"\n" +
	"elif [ -n \"$PAIR_ACCESS\" ] && [ -n \"$PAIR_SECRET\" ]; then\n" +
	"  AWS_ACCESS_KEY_ID=\"$PAIR_ACCESS\"; AWS_SECRET_ACCESS_KEY=\"$PAIR_SECRET\"; AWS_SESSION_TOKEN=\"$PAIR_TOKEN\"\n" +
	"else\n" +
	"  AWS_ACCESS_KEY_ID=\"${KS_ACCESS:-$PAIR_ACCESS}\"; AWS_SECRET_ACCESS_KEY=\"${KS_SECRET:-$PAIR_SECRET}\"; AWS_SESSION_TOKEN=\"$KS_PAIR_TOKEN\"\n" +
	"fi\n" +
	"if [ -n \"$AWS_ACCESS_KEY_ID\" ]; then export AWS_ACCESS_KEY_ID; else unset AWS_ACCESS_KEY_ID; fi\n" +
	"if [ -n \"$AWS_SECRET_ACCESS_KEY\" ]; then export AWS_SECRET_ACCESS_KEY; else unset AWS_SECRET_ACCESS_KEY; fi\n" +
	"if [ -n \"$AWS_SESSION_TOKEN\" ]; then export AWS_SESSION_TOKEN; else unset AWS_SESSION_TOKEN; fi\n" +
	"unset KS_ACCESS KS_SECRET KS_TOKEN KS_PAIR_TOKEN PAIR_ACCESS PAIR_SECRET PAIR_TOKEN\n"

const legacySnapshotPickScript = `import calendar, json, re, sys, time
rows = json.load(sys.stdin)
assert rows is None or isinstance(rows, list)
cutoff = time.time() - 7 * 24 * 3600
latest = ""
for row in rows or []:
    assert isinstance(row, list) and len(row) == 2
    key, modified = row
    match = re.match(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(\.\d+)?(Z|[+-]\d{2}:?\d{2})?$", modified)
    assert match
    seconds = calendar.timegm(time.strptime(match.group(1), "%Y-%m-%dT%H:%M:%S"))
    zone = match.group(3)
    if zone and zone != "Z":
        offset = int(zone[1:3]) * 3600 + int(zone[-2:]) * 60
        seconds = seconds - offset if zone[0] == "+" else seconds + offset
    if seconds >= cutoff and key.endswith(".db") and key > latest:
        latest = key
sys.stdout.write(latest.encode("utf-8") if sys.version_info[0] == 2 else latest)`

const snapshotKeyDecodeCommand = "python -c 'import json,sys; key=json.load(sys.stdin); assert key is None or isinstance(key, type(u\"\")); sys.stdout.write((key.encode(\"utf-8\") if sys.version_info[0] == 2 else key) if key is not None else \"\")'"

func snapshotCredentialsScript(cluster *kafscalev1.KafscaleCluster) string {
	if s3env.Trim(cluster.Spec.S3.CredentialsSecretRef) == "" {
		return ""
	}
	return snapshotCredentialsSelectScript
}

func snapshotCredentialsEnvFrom(cluster *kafscalev1.KafscaleCluster) []corev1.EnvFromSource {
	if s3env.Trim(cluster.Spec.S3.CredentialsSecretRef) == "" {
		return nil
	}
	return []corev1.EnvFromSource{{
		SecretRef: &corev1.SecretEnvSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: cluster.Spec.S3.CredentialsSecretRef},
			Optional:             boolPtr(true),
		},
	}}
}

func reconcileEtcdMaintenanceCronJobs(ctx context.Context, c client.Client, scheme *runtime.Scheme, cluster *kafscalev1.KafscaleCluster) error {
	if !etcdMaintenanceEnabled() {
		return nil
	}
	etcdctlImage := getEnv(operatorEtcdSnapshotEtcdctlEnv, defaultEtcdctlImage)
	memberEndpoints := strings.Join(managedEtcdMemberClientEndpoints(cluster), ",")
	quota := strconv.FormatInt(etcdQuotaBackendBytes(), 10)
	thresholdPct := strconv.FormatInt(etcdMaintenanceSizeThresholdPct(), 10)

	if err := reconcileEtcdMaintenanceCronJob(ctx, c, scheme, cluster, etcdMaintenanceCronSpec{
		name:            fmt.Sprintf("%s-etcd-maintenance", cluster.Name),
		schedule:        etcdMaintenanceSchedule(),
		etcdctlImage:    etcdctlImage,
		memberEndpoints: memberEndpoints,
		quotaBytes:      quota,
		thresholdPct:    thresholdPct,
		checkOnly:       "0",
		taskLabel:       "maintenance",
	}); err != nil {
		return err
	}

	return reconcileEtcdMaintenanceCronJob(ctx, c, scheme, cluster, etcdMaintenanceCronSpec{
		name:            fmt.Sprintf("%s-etcd-maintenance-check", cluster.Name),
		schedule:        etcdMaintenanceCheckSchedule(),
		etcdctlImage:    etcdctlImage,
		memberEndpoints: memberEndpoints,
		quotaBytes:      quota,
		thresholdPct:    thresholdPct,
		checkOnly:       "1",
		taskLabel:       "maintenance-check",
	})
}

type etcdMaintenanceCronSpec struct {
	name            string
	schedule        string
	etcdctlImage    string
	memberEndpoints string
	quotaBytes      string
	thresholdPct    string
	checkOnly       string
	taskLabel       string
}

func reconcileEtcdMaintenanceCronJob(ctx context.Context, c client.Client, scheme *runtime.Scheme, cluster *kafscalev1.KafscaleCluster, spec etcdMaintenanceCronSpec) error {
	cron := &batchv1.CronJob{ObjectMeta: metav1.ObjectMeta{
		Name:      spec.name,
		Namespace: cluster.Namespace,
	}}

	_, err := controllerutil.CreateOrUpdate(ctx, c, cron, func() error {
		labels := etcdMaintenanceLabels(cluster, spec.taskLabel)
		cron.Labels = labels
		cron.Spec.Schedule = spec.schedule
		cron.Spec.ConcurrencyPolicy = batchv1.ForbidConcurrent
		cron.Spec.SuccessfulJobsHistoryLimit = int32Ptr(3)
		cron.Spec.FailedJobsHistoryLimit = int32Ptr(3)
		cron.Spec.JobTemplate.Spec.Template.Labels = labels
		cron.Spec.JobTemplate.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyNever
		cron.Spec.JobTemplate.Spec.Template.Spec.SecurityContext = restrictedPodSecurityContext(false)
		activeDeadline := int64(1800)
		cron.Spec.JobTemplate.Spec.Template.Spec.ActiveDeadlineSeconds = &activeDeadline
		cron.Spec.JobTemplate.Spec.Template.Spec.Containers = []corev1.Container{
			{
				Name:            "maintenance",
				SecurityContext: restrictedContainerSecurityContext(),
				Image:           spec.etcdctlImage,
				Env: []corev1.EnvVar{
					{Name: "ETCD_MEMBERS", Value: spec.memberEndpoints},
					{Name: "ETCDCTL_API", Value: "3"},
					{Name: "ETCD_QUOTA_BYTES", Value: spec.quotaBytes},
					{Name: "THRESHOLD_PCT", Value: spec.thresholdPct},
					{Name: "CHECK_ONLY", Value: spec.checkOnly},
				},
				Command: []string{"/bin/sh", "-c"},
				Args:    []string{etcdMaintenanceShellScript()},
			},
		}
		return controllerutil.SetControllerReference(cluster, cron, scheme)
	})
	return err
}

func etcdMaintenanceLabels(cluster *kafscalev1.KafscaleCluster, task string) map[string]string {
	labels := etcdJobLabels(cluster)
	labels["app.kubernetes.io/component"] = "etcd-maintenance"
	labels["kafscale.io/etcd-task"] = task
	return labels
}

func etcdMaintenanceShellScript() string {
	return "set -eu\n" +
		"THRESHOLD_BYTES=$(( ETCD_QUOTA_BYTES * THRESHOLD_PCT / 100 ))\n" +
		"needs_work=0\n" +
		"set -f\n" +
		"saved_ifs=$IFS\n" +
		"IFS=,\n" +
		"set -- ${ETCD_MEMBERS}\n" +
		"IFS=$saved_ifs\n" +
		"for ep in \"$@\"; do\n" +
		"  status_json=$(etcdctl --endpoints=\"${ep}\" endpoint status -w json 2>/dev/null || true)\n" +
		"  if [ -z \"${status_json}\" ]; then\n" +
		"    echo \"status unavailable for ${ep}\"\n" +
		"    needs_work=1\n" +
		"    continue\n" +
		"  fi\n" +
		"  db_size=$(printf '%s' \"${status_json}\" | sed -n 's/.*\"dbSize\":\\([0-9]*\\).*/\\1/p' | head -1)\n" +
		"  db_size=${db_size:-0}\n" +
		"  echo \"member ${ep} dbSize=${db_size} threshold=${THRESHOLD_BYTES}\"\n" +
		"  if [ \"${db_size}\" -ge \"${THRESHOLD_BYTES}\" ]; then\n" +
		"    needs_work=1\n" +
		"  fi\n" +
		"  if etcdctl --endpoints=\"${ep}\" alarm list 2>/dev/null | grep -q NOSPACE; then\n" +
		"    echo \"NOSPACE alarm on ${ep}\"\n" +
		"    needs_work=1\n" +
		"  fi\n" +
		"done\n" +
		"if [ \"${CHECK_ONLY}\" = \"1\" ] && [ \"${needs_work}\" -eq 0 ]; then\n" +
		"  echo \"check: below threshold, skipping maintenance\"\n" +
		"  exit 0\n" +
		"fi\n" +
		"for ep in \"$@\"; do\n" +
		"  echo \"defrag ${ep}\"\n" +
		"  etcdctl --endpoints=\"${ep}\" defrag\n" +
		"  echo \"disarm alarms on ${ep}\"\n" +
		"  etcdctl --endpoints=\"${ep}\" alarm disarm\n" +
		"  sleep 2\n" +
		"done\n"
}

func managedEtcdMemberClientEndpoints(cluster *kafscalev1.KafscaleCluster) []string {
	peerSvc := fmt.Sprintf("%s-etcd", cluster.Name)
	replicas := int(etcdReplicas())
	if replicas < 1 {
		replicas = 1
	}
	endpoints := make([]string, 0, replicas)
	for i := 0; i < replicas; i++ {
		endpoints = append(endpoints, fmt.Sprintf(
			"http://%s-etcd-%d.%s.%s.svc.cluster.local:2379",
			cluster.Name, i, peerSvc, cluster.Namespace,
		))
	}
	return endpoints
}

func snapshotBucket(cluster *kafscalev1.KafscaleCluster) string {
	if bucket := strings.TrimSpace(os.Getenv(operatorEtcdSnapshotBucketEnv)); bucket != "" {
		return bucket
	}
	return strings.TrimSpace(cluster.Spec.S3.Bucket)
}

func snapshotPrefix(cluster *kafscalev1.KafscaleCluster) string {
	base := strings.Trim(strings.TrimSpace(os.Getenv(operatorEtcdSnapshotPrefixEnv)), "/")
	if base == "" {
		base = defaultSnapshotPrefix
	}
	return path.Join(base, cluster.Namespace, cluster.Name)
}

func legacySnapshotLocation(cluster *kafscalev1.KafscaleCluster) (string, string) {
	if strings.TrimSpace(os.Getenv(operatorEtcdSnapshotBucketEnv)) != "" {
		return "", ""
	}
	bucket := legacySnapshotBucket(cluster)
	prefix := strings.Trim(strings.TrimSpace(os.Getenv(operatorEtcdSnapshotPrefixEnv)), "/")
	if prefix == "" {
		prefix = legacySnapshotPrefix
	}
	return bucket, prefix
}

func legacySnapshotBucket(cluster *kafscalev1.KafscaleCluster) string {
	raw := strings.ToLower(strings.Join([]string{legacySnapshotBucketPrefix, cluster.Namespace, cluster.Name}, "-"))
	var b strings.Builder
	lastDash := false
	for _, r := range raw {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			lastDash = false
		} else if !lastDash {
			b.WriteByte('-')
			lastDash = true
		}
	}
	return strings.Trim(b.String(), "-")
}

func etcdLabels(cluster *kafscalev1.KafscaleCluster) map[string]string {
	return map[string]string{
		"app":     "kafscale-etcd",
		"cluster": cluster.Name,
	}
}

func etcdJobLabels(cluster *kafscalev1.KafscaleCluster) map[string]string {
	return map[string]string{
		"app":     "kafscale-etcd-job",
		"cluster": cluster.Name,
	}
}

func intstrPtr(val int) *intstr.IntOrString {
	v := intstr.FromInt(val)
	return &v
}

func snapshotStaleAfterSeconds() int64 {
	val := strings.TrimSpace(os.Getenv(operatorEtcdSnapshotStaleAfterEnv))
	if val == "" {
		return defaultSnapshotStaleAfterSeconds
	}
	parsed, err := strconv.ParseInt(val, 10, 64)
	if err != nil || parsed <= 0 {
		return defaultSnapshotStaleAfterSeconds
	}
	return parsed
}

func parseBoolEnv(key string) bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(key))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func boolToString(val bool) string {
	if val {
		return "1"
	}
	return "0"
}

func etcdReplicas() int32 {
	raw := strings.TrimSpace(os.Getenv(operatorEtcdReplicasEnv))
	if raw == "" {
		return int32(defaultEtcdReplicas)
	}
	parsed, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || parsed < 1 {
		return int32(defaultEtcdReplicas)
	}
	return int32(parsed)
}

func stringPtrOrNil(val string) *string {
	if strings.TrimSpace(val) == "" {
		return nil
	}
	return &val
}

// etcdQuotaBackendBytes returns the configured backend quota in bytes, or the
// default. Empty or non-positive / unparseable values fall back to the default
// so a garbage override never disables the quota.
func etcdQuotaBackendBytes() int64 {
	raw := strings.TrimSpace(os.Getenv(operatorEtcdQuotaBackendBytesEnv))
	if raw == "" {
		return defaultEtcdQuotaBackendBytes
	}
	parsed, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || parsed <= 0 {
		return defaultEtcdQuotaBackendBytes
	}
	return parsed
}

// etcdAutoCompactionRetention returns the configured retention window, or the
// default. The value is passed verbatim to etcd, which interprets it per the
// compaction mode (a duration like "5m" for periodic, a count for revision).
func etcdAutoCompactionRetention() string {
	raw := strings.TrimSpace(os.Getenv(operatorEtcdAutoCompactionRetentionEnv))
	if raw == "" {
		return defaultEtcdAutoCompactionRetention
	}
	return raw
}

// etcdAutoCompactionMode returns the configured compaction mode, restricted to
// the two values etcd accepts ("periodic", "revision"); anything else falls
// back to the default.
func etcdAutoCompactionMode() string {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(operatorEtcdAutoCompactionModeEnv))) {
	case "periodic":
		return "periodic"
	case "revision":
		return "revision"
	default:
		return defaultEtcdAutoCompactionMode
	}
}

func etcdMaintenanceSchedule() string {
	if raw := strings.TrimSpace(os.Getenv(operatorEtcdMaintenanceScheduleEnv)); raw != "" {
		return raw
	}
	return getEnv(operatorEtcdDefragScheduleEnv, defaultEtcdMaintenanceSchedule)
}

func etcdMaintenanceCheckSchedule() string {
	return getEnv(operatorEtcdMaintenanceCheckScheduleEnv, defaultEtcdMaintenanceCheckSchedule)
}

// etcdMaintenanceEnabled returns true unless explicitly disabled.
func etcdMaintenanceEnabled() bool {
	for _, key := range []string{operatorEtcdMaintenanceEnabledEnv, operatorEtcdDefragEnabledEnv} {
		switch strings.ToLower(strings.TrimSpace(os.Getenv(key))) {
		case "0", "false", "no", "off":
			return false
		}
	}
	return true
}
