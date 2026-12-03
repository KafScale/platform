# Proxy PQ guard, round 8 design

This note answers the round 7 security review of PR 503 (head 4e8eb2f). It lists, per finding, how the finding is closed, what new surface the fix adds, and why the fix opens no new hole. Where I could remove surface instead of adding it, I removed it.

Attacker model (from the review): a non-admin namespace user with write verbs on Pods, workloads, Services, EndpointSlices, Endpoints, ConfigMaps and KafscaleClusters in their own namespace, or in the proxy namespace when it is shared. They cannot write VAPs, bindings, CRDs, Namespaces or other cluster scoped objects. Cluster-admin actions stay documented limits.

## Shape of the design

1. One Go function, `NamespaceRisks`, decides whether a namespace is isolated. The operator reconcile, the Helm hook Job and the operator start-up check all call it against the live API. The CEL copy and the Helm `lookup` copy are deleted. This removes a duplicated trust decision, which is where C2 and L3 came from.
2. The trust set is exact and closed (C2). Nothing outside it is trusted by prefix.
3. Admin intent is a Namespace annotation, `kafscale.io/proxy-for: <cluster namespace>/<cluster>` (C1). Only an administrator can write a Namespace.
4. The floor carries everything a policy needs to compare: `spec.secrets`, `spec.serviceAnnotations`, `spec.protectedIPs` (new, all optional, all plain string lists or maps). Policies never read anything user writable.
5. Policies are narrowed by name, never by an object label the writer controls (H1). `parameterNotFoundAction: Allow` is used only where a Deny would block the whole cluster, and each such rule is also enforced in Go or by a policy without a parameter (H3).

## Findings

| # | Closure | New surface | Hole check |
|---|---|---|---|
| C1 | The operator honours `spec.lfsProxy.namespace` only when the Namespace carries `kafscale.io/proxy-for` equal to `<cluster namespace>/<cluster>`, with the guard on or off. Otherwise it sets `ProxyNamespaceIsolated` False with reason `ProxyNamespaceNotAllowed`, emits an Event and writes nothing to that namespace, so no Secret is mounted. The floor is named `<proxy ns>.<cluster ns>.<cluster>` and carries `kafscale.io/cluster-namespace` as a label and an annotation; pod and Service policies compare cluster and cluster namespace. A Deployment, Service or metrics Service in the proxy namespace is adopted only when it carries this cluster's labels (another namespace) or this cluster's controller reference (same namespace, guard on); otherwise the operator refuses it with the Event `ProxyObjectForeign` and does not write it. Cleanup deletes only objects with those labels. A new `-ns` policy (operator guard) denies objects labelled `kafscale.io/cluster-namespace` in another namespace unless that namespace carries the annotation. | Operator RBAC `get` on Namespaces. One Namespace annotation. Floor name and labels change (the floor is new in this PR, never released). | The annotation is cluster scoped, so a tenant cannot set it. The operator reads the Namespace uncached. Same-namespace upgrade from 2.2.0 with the guard off still adopts the existing Deployment, so the default upgrade is unchanged. |
| C2 | `trustedSubject` accepts exactly: the users `system:kube-controller-manager`, `system:kube-scheduler`, `system:kube-proxy`, the group `system:masters`, service accounts in `kube-system`, the operator service account, and `KAFSCALE_PROXY_TRUSTED_SUBJECTS` (Helm `proxy.guard.trustedSubjects`). `system:authenticated`, `system:unauthenticated`, `system:anonymous` and all `system:serviceaccounts*` groups are untrusted. `cluster-admin` is skipped only for ClusterRoleBindings. `riskyRule` covers write verbs on pods, `pods/exec`, `pods/attach`, `pods/ephemeralcontainers`, services, `services/status`, endpoints, endpointslices, deployments, replicasets, statefulsets, daemonsets, jobs, cronjobs, `serviceaccounts/token`, the verbs impersonate, bind and escalate, secrets get, list, watch and write. Wildcards (`*`, `pods/*`, `*/exec`) count. | One env var and one Helm value for extra trusted subjects. | The list is closed and matched on kind and exact name. A new list entry can only widen trust through an administrator's own values. Table tests cover every subject and verb. |
| H1 | The operator `-svc` and `-sts` policies drop the objectSelector and match by the name suffix, with Allow-on-missing. While a floor is active, CREATE of a proxy Service name needs the operator service account (operator set) or no ownerReferences plus the selector, type and annotation rules (Helm set, already matched by name). The operator never adopts a label-less Service (C1). | None. | A label-less Service is matched by name now. Without a floor the policy allows, but the operator refuses to adopt the Service, and a floor exists before the operator creates its own. |
| H2 | The floor gets `spec.protectedIPs` (ClusterIPs and load balancer IPs of the proxy Services). A cluster-wide `-net` policy, with no namespace restriction, denies any Service whose `externalIPs` intersect `protectedIPs` of any floor, and denies `services/status` writes that put a protected IP into `loadBalancer.ingress` unless the writer is a trusted controller. The operator writes the list after each Service reconcile, the Job on each run. Docs name `DenyServiceExternalIPs`. | One optional floor field (max 64 entries). One extra resource (`services/status`) in the existing `-net` policy. | `protectedIPs` is not a protected field, so writing it needs no annotation window. It can only grow what the policy denies. Window: an address chosen by a Service that does not exist yet is not known. This is documented, and the admin hardening closes it. |
| H3 | `-eps` becomes paramless and trusted-only: CREATE and UPDATE of EndpointSlices and Endpoints for a proxy Service name need a trusted controller, floor or no floor. Helm matches the exact name in the proxy namespace, the operator matches the name suffixes. Before writing a floor the operator (guard on) deletes EndpointSlices of its Services that are not managed by the endpoint controllers, and the Job fails on them. | Operator RBAC `list` and `delete` on EndpointSlices (guard on only). | A suffix match can catch a user Service called `x-lfs-proxy` in an unrelated namespace. Such a Service gets no manually managed slice. This is documented. Broker slices are never matched. |
| H4 | The Job ClusterRole creates CRDs and floors (create cannot be name scoped), and gets and updates only the named CRDs and floors by `resourceNames`. Delete policy adds `hook-failed`. CRDs are embedded in the operator binary, the ConfigMap is gone. The Helm `-floor` policy accepts writes only from the hook service account, `system:masters` and trusted subjects. An envtest applies the rendered RBAC and runs the Job as that service account. | A `trustedSubjects` list on the Helm `-floor` rule. | The hook service account exists only while the hook runs. Naming the SA in the Pod spec needs the RBAC to exist; it is deleted on failure too, and the update scope is by name. |
| H5 | The Job runs `NamespaceRisks` (isolation, broker namespace, stray Pods, Services selecting the proxy, foreign EndpointSlices) against the real API whenever a pq policy is set, and fails with the list. `proxy.guard.allowSharedNamespace=true` logs and continues. `proxy.guard.enforceNamespaceIsolation` and the template `lookup` block are removed. | Job RBAC: read-only get and list on services, pods, replicasets, endpointslices, RBAC objects. | Read-only. Under `helm template` there is no check, but the Job runs on install and upgrade. |
| H6 | The cluster gets the finalizer `kafscale.io/proxy-cleanup` when LFS runs outside the cluster namespace or the guard is on. On delete, and on a namespace change, the operator removes the old Deployment, Services and floor itself, doing the annotate, delete, release dance on its own objects. The floor is kept on delete unless `allowDowngrade`. Old namespaces are found by the cluster labels and by the floors; no status field. The manual annotate steps leave the docs. | One finalizer. Operator RBAC `delete` on Services and Deployments already exists. | The operator holds the strongest policy over all floors of the cluster, so a move cannot lower it. A stuck finalizer is visible in the cluster resource, and an administrator can remove it. |
| M1 | The operator annotates the floor, then writes the change and clears the annotation in one update (the floor policy allows it because the old object carries the annotation). On the operator set the Service `allow` also needs the operator service account. | None. | Windows with an open annotation are one API call long. |
| M2 | Unknown counts as not ready. A floor read error sets Unknown. While the condition is not ready, the operator creates no Deployment and no Service and does not raise replicas. Running Pods are left alone. | None. | Only opt-in clusters are affected. |
| M3 | The floor gets `spec.serviceAnnotations`. The Service policy requires the annotation set equal to it (minus `kubectl.kubernetes.io/last-applied-configuration`, the allow annotation and the Helm release annotations). The denylist is deleted. | One optional floor field. | An allowlist cannot miss a provider. Helm adds `meta.helm.sh/release-name` and `-namespace`, which are exempt because they do not touch the load balancer. |
| M4 | The Job treats the chart image and `proxy.guard.allowedImages` as not a downgrade, same as the operator. Only other images need consent. | `--allowed-images` Job flag, `proxy.guard.allowedImages` value. | The list is administrator values. |
| M5 | With the guard on, the Job runs `NamespaceRisks` on the release namespace and fails unless `operator.proxyTLSFloorGuard.allowSharedOperatorNamespace` is set. The operator logs a WARNING at start. | One value, one env var. | Fail closed, with an explicit logged opt-out. |
| M6 | The floor gets `spec.secrets` (identity, tls, acl Secret names). A `-sec` policy denies Pods that are not proxy Pods and reference those Secrets by volume, projected volume, env, envFrom, init or ephemeral container. An `-exec` policy denies `pods/exec` and `pods/attach` on Pods whose name starts with the proxy Deployment name. | One optional floor field, two policies. | A CONNECT request has no labels, so only the name prefix can match. A bare Pod with another name is covered by the namespace isolation check. Both policies allow when the floor is missing, because they cannot be narrowed. |
| M7 | The Job applies the embedded KafscaleCluster CRD (guard on) with get and update guarded by a `kafscale.io/crd-schema` annotation, so a newer CRD is never replaced. At start the operator checks that the served schema has `spec.lfsProxy.namespace`, and holds a dedicated proxy namespace with the reason `KafscaleClusterCRDOutdated` until it has. | CRD get by name for the operator. | The comparison is monotonic. A default upgrade renders no Job. |
| L1 | The namespaced floor, the ConfigMap reader, `refuseBelowLegacy` and the `--legacy-*` flags are removed, with their tests and RBAC. | none | v2.2.0 never shipped them. |
| L2 | `allowSharedNamespace` sets Status False, reason `ProxyNamespaceSharedAccepted`, and the readiness check skips that reason. | none | Condition is honest, behaviour unchanged. |
| L3 | A ReplicaSet owner counts only when the ReplicaSet exists, has the same UID and is controlled by the proxy Deployment. | none | |
| L4 | Docs: remove the wrong ephemeral claim and the manual delete steps, add Ingress and Gateway listener guidance and `DenyServiceExternalIPs`, add `trustedSubjects` to values and README, remove the dead `weaker` test code. | none | |
| L5 | Floors carry `kafscale.io/operator-release`; the floor policy objectSelector and the paramRef selector include it. A second operator release no longer deadlocks the first. | One label. | A release can only guard its own floors. |

## Known limits that stay

Cluster-admin edits of policies or bindings, an API server without the admission plugin, Secret read RBAC, the `externalIPs` window before the Service exists, bare Pods with a name outside the Deployment prefix (covered by isolation), and a Helm load balancer address that lags until the next hook run.

## Default upgrade and scaling

Nothing renders without an opt-in. Policies match only proxy names, so broker StatefulSets, their scale, HPAs and broker EndpointSlices are never matched. The existing scaling and default-install envtests stay and must stay green.

## Tests per finding

Unit tests are in `pkg/operator`, envtests (Kubernetes 1.35 API server) in `test/chart` and `pkg/operator`.

| # | Bypass test that must stay blocked |
|---|---|
| C1 | `TestProxyNamespaceNeedsTheAdministratorOptIn`, `TestForeignProxyObjectsAreNeverAdopted`, `TestSameNameClustersNeverShareAFloorOrOverwriteEachOther`, envtest `TestOperatorProxyPQAdmission` |
| C2 | `TestTrustedSubjectTable`, `TestRiskyRuleTable`, `TestIsolationEnv` |
| H1 | envtest `TestOperatorProxyPQAdmission` (label-less Service), `TestForeignProxyObjectsAreNeverAdopted` |
| H2 | `TestProtectedIPsFollowTheProxyServices`, `TestJobRecordsTheProtectedIPs`, envtests `TestProxyPQAdmissionPodsServicesAndFloor`, `TestOperatorProxyPQAdmission` (externalIPs, status write) |
| H3 | `TestSweepDeletesEndpointSlicesTheControllersDoNotManage`, envtest `TestProxyPQAdmissionPodsServicesAndFloor` (manual EndpointSlice) |
| H4 | envtest `TestProxyPQHookServiceAccountRights` (rendered RBAC, install, repeat, Forbidden for delete, Secrets, other CRDs and floors, a non-writer with floor RBAC), `TestOperatorGuardRendersCRDOnlyJob` |
| H5 | `TestJobChecksTheProxyAndOperatorNamespaces`, `TestNamespaceRisksOfRoleBindings`, `TestNamespaceRisksOfPodsServicesAndSlices` |
| H6 | `TestFinalizerLifecycle`, `TestMovingTheProxyRemovesTheOldOneUnderTheTwoStepRelease`, `TestMovingBackToTheClusterNamespaceKeepsForeignObjects`, `TestRemoveProxyOutsideSurfacesEveryFailure` |
| M1 | `TestProxyTLSFloorTwoStepLowering`, `TestLowerAndDeleteFloorSteps`, envtest `TestProxyPQAdmissionPodsServicesAndFloor` |
| M2 | `TestProxyGateHoldsTheProxyBackUnlessIsolated`, `TestProxyGateConditions`, `TestProxyNamespaceNotReadyTable` |
| M3 | `TestFloorFieldsFollowTheClusterAndTheOperatorRelease`, envtest `TestProxyPQAdmissionPodsServicesAndFloor` (Service annotation changes) |
| M4 | `TestApplyHelmFloorImageConsent`, `TestProxyImageDowngradeGate` |
| M5 | `TestJobChecksTheProxyAndOperatorNamespaces`, `TestStartupChecksWarnAboutTheOperatorNamespace` |
| M6 | envtests `TestProxyPQAdmissionPodsServicesAndFloor`, `TestOperatorProxyPQAdmission` (`-sec` and `-exec`) |
| M7 | `TestInstallCRDNeverReplacesANewerSchema`, `TestEmbeddedCRDsEqualTheChartCopies`, `TestRunJobAppliesTheKafscaleClusterCRDOnRequest` |
| L1 | `TestParseFloorJobArgs`, `TestProxyPQChart` (no legacy flags or ConfigMap RBAC) |
| L2 | `TestReconcileHoldsTheClusterNotReadyInASharedProxyNamespace`, `TestProxyNamespaceNotReadyTable` |
| L3 | `TestNamespaceRisksOfPodsServicesAndSlices` |
| L4 | docs rewritten in `docs/kafka-authentication.md` and the chart README |
| L5 | `TestFloorFieldsFollowTheClusterAndTheOperatorRelease`, envtest `TestOperatorProxyPQAdmission` (floor of a foreign release) |

## Implementation notes

- A stray Pod or Service in the proxy namespace is reported by `NamespaceRisks`, never deleted. Only EndpointSlices that the endpoint controllers do not manage are swept, and only with the guard on.
- There is no status field for old namespaces. They are found through the cluster labels and the floors.
- The Job is idempotent and repeats at the post hooks. A Helm load balancer address reaches `protectedIPs` at the next Job run.
- M7 uses get and update with the `kafscale.io/crd-schema` annotation, not server side apply.
- A refused or moved namespace removes the old proxy objects. Secrets are protected by `spec.secrets` only for a dedicated proxy namespace.
- The Service `status` check applies to the `services/status` subresource only. The main resource carries the old status on every update, so judging it there would deny every unrelated update of a Service that has a load balancer address.
