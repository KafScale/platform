{{- define "kafscale.pq.annotationSet" -}}
(has({{ . }}.metadata.annotations) && ("kafscale.io/pq-allow-downgrade" in {{ . }}.metadata.annotations) && {{ . }}.metadata.annotations["kafscale.io/pq-allow-downgrade"] == "true")
{{- end -}}

{{- define "kafscale.pq.celMap" -}}
{{- $map := . -}}
{{- $pairs := list -}}
{{- range $key := keys $map | sortAlpha -}}
{{- $pairs = append $pairs (printf "%s: %s" ($key | quote) (get $map $key | quote)) -}}
{{- end -}}
{{- printf "{%s}" (join ", " $pairs) -}}
{{- end -}}

{{- define "kafscale.pq.variables" -}}
{{- $spec := .spec -}}
{{- $old := .old -}}
{{- $container := .container | quote -}}
- name: proxies
  expression: '{{ $spec }}.containers.filter(c, c.name == {{ $container }})'
- name: oldProxies
  expression: 'request.operation == "UPDATE" ? {{ $old }}.containers.filter(c, c.name == {{ $container }}) : []'
- name: env
  expression: 'size(variables.proxies) == 1 && has(variables.proxies[0].env) ? variables.proxies[0].env : []'
- name: profiles
  expression: 'variables.env.filter(e, e.name == "KAFSCALE_PROXY_TLS_PROFILE")'
- name: requires
  expression: 'variables.env.filter(e, e.name == "KAFSCALE_PROXY_TLS_REQUIRE_PQ")'
- name: profile
  expression: 'size(variables.profiles) == 1 && has(variables.profiles[0].value) ? variables.profiles[0].value : ""'
- name: requirePQ
  expression: 'size(variables.requires) == 1 && has(variables.requires[0].value) && variables.requires[0].value == "true"'
- name: rank
  expression: 'variables.profile == "pq-strict" ? 2 : (variables.profile == "hybrid-cnsa" ? 1 : 0)'
- name: floorRank
  expression: 'params.spec.profile == "pq-strict" ? 2 : (params.spec.profile == "hybrid-cnsa" ? 1 : 0)'
- name: floorActive
  expression: 'variables.floorRank > 0 || params.spec.requirePQ'
- name: image
  expression: 'size(variables.proxies) == 1 ? variables.proxies[0].image : ""'
- name: floorImage
  expression: 'has(params.spec.image) ? params.spec.image : ""'
- name: overrides
  expression: 'size(variables.proxies) == 1 && ((has(variables.proxies[0].command) && size(variables.proxies[0].command) > 0) || (has(variables.proxies[0].args) && size(variables.proxies[0].args) > 0))'
- name: mounts
  expression: 'size(variables.proxies) == 1 && has(variables.proxies[0].volumeMounts) ? variables.proxies[0].volumeMounts : []'
- name: oldProfile
  expression: 'size(variables.oldProxies) == 1 && has(variables.oldProxies[0].env) && variables.oldProxies[0].env.exists(e, e.name == "KAFSCALE_PROXY_TLS_PROFILE" && has(e.value) && e.value == "pq-strict") ? 2 : (size(variables.oldProxies) == 1 && has(variables.oldProxies[0].env) && variables.oldProxies[0].env.exists(e, e.name == "KAFSCALE_PROXY_TLS_PROFILE" && has(e.value) && e.value == "hybrid-cnsa") ? 1 : 0)'
- name: oldRequire
  expression: 'size(variables.oldProxies) == 1 && has(variables.oldProxies[0].env) && variables.oldProxies[0].env.exists(e, e.name == "KAFSCALE_PROXY_TLS_REQUIRE_PQ" && has(e.value) && e.value == "true")'
- name: oldImage
  expression: 'size(variables.oldProxies) == 1 ? variables.oldProxies[0].image : ""'
- name: unchanged
  expression: 'request.operation == "UPDATE" && variables.rank == variables.oldProfile && variables.requirePQ == variables.oldRequire'
{{- end -}}

{{- define "kafscale.pq.validations" -}}
{{- $spec := .spec -}}
{{- $kind := .kind -}}
{{- $allowText := .allowText -}}
{{- $mounts := .mounts -}}
{{- $relax := .relax -}}
- expression: '!variables.mine || variables.allow || (size(variables.profiles) <= 1 && size(variables.requires) <= 1)'
  message: 'the proxy container must define KAFSCALE_PROXY_TLS_PROFILE and KAFSCALE_PROXY_TLS_REQUIRE_PQ at most once unless {{ $allowText }}'
- expression: '!variables.mine || variables.allow || (variables.rank >= variables.floorRank && (variables.requirePQ || !params.spec.requirePQ)){{ if $relax }} || (variables.oldMine && variables.unchanged){{ end }}'
  message: 'proxy TLS policy cannot be weaker than the ClusterProxyTLSFloor unless {{ $allowText }}'
- expression: '!variables.mine || variables.allow || variables.rank >= variables.oldProfile && (variables.requirePQ || !variables.oldRequire)'
  message: 'proxy TLS policy cannot be weaker than the previous {{ $kind }} unless {{ $allowText }}'
- expression: '!variables.mine || variables.allow || !variables.floorActive || (size(variables.proxies) == 1 && variables.image != "" && (variables.image == variables.floorImage{{ if $relax }} || (request.operation == "UPDATE" && variables.oldMine && variables.image == variables.oldImage){{ end }}))'
  message: 'the proxy image must equal the image in the ClusterProxyTLSFloor unless {{ $allowText }}'
- expression: '!variables.mine || variables.allow || !variables.floorActive || !variables.overrides'
  message: 'the proxy container must not set command or args while a ClusterProxyTLSFloor is active unless {{ $allowText }}'
- expression: '!variables.mine || variables.allow || !variables.floorActive || !has({{ $spec }}.initContainers) || size({{ $spec }}.initContainers) == 0'
  message: 'the proxy pod must not have init containers while a ClusterProxyTLSFloor is active unless {{ $allowText }}'
- expression: '!variables.mine || variables.allow || !variables.floorActive || size({{ $spec }}.containers) == 1'
  message: 'the proxy pod must run only the proxy container while a ClusterProxyTLSFloor is active unless {{ $allowText }}'
- expression: '!variables.mine || variables.allow || !variables.floorActive || variables.mounts.all(m, m.mountPath in {{ $mounts }})'
  message: 'the proxy container must not mount volumes outside the paths the chart renders while a ClusterProxyTLSFloor is active unless {{ $allowText }}'
{{- end -}}

{{- define "kafscale.proxyNamespace" -}}
{{- default .Release.Namespace (dig "namespace" "" .Values.proxy) -}}
{{- end -}}

{{- define "kafscale.pq.trusted" -}}
{{- $names := list "system:kube-controller-manager" "system:serviceaccount:kube-system:endpointslice-controller" "system:serviceaccount:kube-system:endpoint-controller" "system:serviceaccount:kube-system:endpointslicemirroring-controller" "system:serviceaccount:kube-system:cloud-controller-manager" "system:cloud-controller-manager" "system:serviceaccount:kube-system:service-controller" -}}
{{- $extra := dig "guard" "trustedControllers" (list) .Values.proxy -}}
{{- $names = concat $names $extra -}}
{{- $quoted := list -}}
{{- range $names }}{{ $quoted = append $quoted (quote .) }}{{ end -}}
[{{ join ", " $quoted }}]
{{- end -}}

{{- define "kafscale.pq.floorVars" -}}
- name: floorRank
  expression: 'params.spec.profile == "pq-strict" ? 2 : (params.spec.profile == "hybrid-cnsa" ? 1 : 0)'
- name: floorActive
  expression: 'variables.floorRank > 0 || params.spec.requirePQ'
- name: trusted
  expression: 'request.userInfo.username in {{ .trusted }}'
{{- end -}}

{{- define "kafscale.pq.binding" -}}
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicyBinding
metadata:
  name: {{ .name }}
  labels:
{{ include "kafscale.labels" .root | indent 4 }}
  annotations:
    helm.sh/resource-policy: keep
spec:
  policyName: {{ .name }}
  validationActions: ["Deny"]
{{- if .paramRef }}
{{ .paramRef | indent 2 }}
{{- end }}
{{- if .matchRes }}
{{ .matchRes | indent 2 }}
{{- end }}
{{- end -}}

{{- define "kafscale.pq.policyHead" -}}
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicy
metadata:
  name: {{ .name }}
  labels:
{{ include "kafscale.labels" .root | indent 4 }}
  annotations:
    helm.sh/resource-policy: keep
spec:
  failurePolicy: Fail
{{- if not .noParam }}
  paramKind:
    apiVersion: kafscale.io/v1
    kind: ClusterProxyTLSFloor
{{- end }}
{{- end -}}

{{- define "kafscale.pq.guardSet" -}}
{{- $root := .root -}}
{{- $name := .name -}}
{{- $trusted := include "kafscale.pq.trusted" $root -}}
{{- $podMine := .podMine -}}
{{- $podLabel := .podLabel -}}
{{- $podMatch := printf "(%s) || (oldObject != null && (%s))" ($podLabel | replace "OBJ" "object") ($podLabel | replace "OBJ" "oldObject") -}}
{{- $kafkaHead := dict "root" $root -}}
---
{{ include "kafscale.pq.policyHead" (dict "root" $root "name" (printf "%s-pod" $name)) }}
  matchConstraints:
    resourceRules:
      - apiGroups: [""]
        apiVersions: ["v1"]
        operations: ["CREATE", "UPDATE"]
        resources: ["pods"]
{{ .podSelector | indent 4 }}
  matchConditions:
    - name: proxy
      expression: '{{ $podMatch }}'
  variables:
    - name: mine
      expression: '{{ $podMine | replace "OBJ" "object" }}'
    - name: oldMine
      expression: 'request.operation == "UPDATE" && {{ $podMine | replace "OBJ" "oldObject" }}'
    - name: allow
      expression: 'false'
{{ include "kafscale.pq.variables" (dict "spec" "object.spec" "old" "oldObject.spec" "container" .container) | indent 4 }}
  validations:
{{ include "kafscale.pq.validations" (dict "spec" "object.spec" "kind" "Pod" "allowText" "the ClusterProxyTLSFloor is lowered first, which takes two steps" "mounts" .podMounts "relax" true) | indent 4 }}
    - expression: '!variables.oldMine || variables.mine || !variables.floorActive'
      message: 'the proxy labels cannot be removed from a proxy pod while a ClusterProxyTLSFloor is active'
---
{{ include "kafscale.pq.binding" (dict "root" $root "name" (printf "%s-pod" $name) "paramRef" .paramRef "matchRes" .matchRes) }}
---
{{ include "kafscale.pq.policyHead" (dict "root" $root "name" (printf "%s-eph" $name)) }}
  matchConstraints:
    resourceRules:
      - apiGroups: [""]
        apiVersions: ["v1"]
        operations: ["UPDATE"]
        resources: ["pods/ephemeralcontainers"]
{{ .podSelector | indent 4 }}
  matchConditions:
    - name: proxy
      expression: '{{ $podLabel | replace "OBJ" "object" }}'
  variables:
    - name: mine
      expression: '{{ $podMine | replace "OBJ" "object" }}'
{{ include "kafscale.pq.floorVars" (dict "trusted" $trusted) | indent 4 }}
  validations:
    - expression: '!variables.mine || !variables.floorActive'
      message: 'ephemeral containers (kubectl debug) are not allowed on proxy pods while a ClusterProxyTLSFloor is active; lower the floor first, which takes two steps'
---
{{ include "kafscale.pq.binding" (dict "root" $root "name" (printf "%s-eph" $name) "paramRef" .paramRef "matchRes" .matchRes) }}
---
{{ include "kafscale.pq.policyHead" (dict "root" $root "name" (printf "%s-svc" $name)) }}
  matchConstraints:
    resourceRules:
      - apiGroups: [""]
        apiVersions: ["v1"]
        operations: ["CREATE", "UPDATE", "DELETE"]
        resources: ["services"]
{{- if .svcNames }}
        resourceNames: {{ .svcNames }}
{{- end }}
{{ .svcSelector | indent 4 }}
  matchConditions:
    - name: proxy
      expression: '(request.operation != "DELETE" && ({{ .svcNameOnly | replace "NAMEREF" "object.metadata.name" }})) || (request.operation != "CREATE" && ({{ .svcNameOnly | replace "NAMEREF" "oldObject.metadata.name" }}))'
  variables:
{{ .svcVars | indent 4 }}
    - name: name
      expression: 'request.operation == "DELETE" ? oldObject.metadata.name : object.metadata.name'
    - name: isProxy
      expression: 'variables.nsOK && variables.name in variables.names'
    - name: svcAllow
      expression: 'request.operation == "DELETE" ? {{ include "kafscale.pq.annotationSet" "oldObject" }} : {{ include "kafscale.pq.annotationSet" "object" }}'
    - name: floorAllow
      expression: '{{ include "kafscale.pq.annotationSet" "params" }}'
    - name: allow
      expression: 'variables.svcAllow && variables.floorAllow'
{{ include "kafscale.pq.floorVars" (dict "trusted" $trusted) | indent 4 }}
    - name: terminating
      expression: 'has(namespaceObject.metadata.deletionTimestamp)'
    - name: collector
      expression: '{{ .collector }}'
    - name: oldOwners
      expression: 'request.operation == "UPDATE" && has(oldObject.metadata.ownerReferences) ? oldObject.metadata.ownerReferences : []'
    - name: newOwners
      expression: 'request.operation != "DELETE" && has(object.metadata.ownerReferences) ? object.metadata.ownerReferences : []'
  validations:
    - expression: '!variables.isProxy || request.operation != "DELETE" || !variables.floorActive || variables.allow || variables.terminating || variables.collector'
      message: 'the proxy Service cannot be deleted while a ClusterProxyTLSFloor is active unless the Service and the ClusterProxyTLSFloor both carry the annotation kafscale.io/pq-allow-downgrade "true"'
    - expression: '!variables.isProxy || request.operation == "DELETE" || !variables.floorActive || variables.allow || (has(object.spec.selector) && object.spec.selector == {{ .selectorEq }})'
      message: 'the proxy Service selector must stay the proxy pod labels while a ClusterProxyTLSFloor is active unless the Service and the ClusterProxyTLSFloor both carry the annotation kafscale.io/pq-allow-downgrade "true"'
    - expression: '!variables.isProxy || request.operation == "DELETE" || !variables.floorActive || variables.allow || (has(params.spec.ports) && size(params.spec.ports) > 0 && has(object.spec.ports) && object.spec.ports.all(p, string(p.targetPort) in params.spec.ports))'
      message: 'the proxy Service target ports must stay the proxy container ports listed in spec.ports of the ClusterProxyTLSFloor while a ClusterProxyTLSFloor is active unless the Service and the ClusterProxyTLSFloor both carry the annotation kafscale.io/pq-allow-downgrade "true"; a ClusterProxyTLSFloor without spec.ports needs the chart upgrade'
    - expression: '!variables.isProxy || request.operation == "DELETE" || !variables.floorActive || variables.allow || (variables.name.endsWith("-metrics") ? object.spec.type == "ClusterIP" : (has(params.spec.serviceType) && object.spec.type == params.spec.serviceType))'
      message: 'the proxy Service type must stay the type in spec.serviceType of the ClusterProxyTLSFloor while a ClusterProxyTLSFloor is active unless the Service and the ClusterProxyTLSFloor both carry the annotation kafscale.io/pq-allow-downgrade "true"'
    - expression: '!variables.isProxy || request.operation == "DELETE" || !variables.floorActive || ((!has(object.spec.externalName) || object.spec.externalName == "") && (!has(object.spec.externalIPs) || size(object.spec.externalIPs) == 0))'
      message: 'the proxy Service must not set externalName or externalIPs while a ClusterProxyTLSFloor is active'
    - expression: '!variables.isProxy || request.operation == "DELETE" || !variables.floorActive || !has(object.metadata.annotations) || !object.metadata.annotations.exists(k, k.startsWith("service.beta.kubernetes.io/aws-load-balancer-ssl-") || k == "service.beta.kubernetes.io/aws-load-balancer-backend-protocol" || k.startsWith("service.beta.kubernetes.io/oci-load-balancer-tls") || k.startsWith("service.beta.kubernetes.io/oci-load-balancer-ssl") || k == "cloud.google.com/app-protocols" || k == "cloud.google.com/backend-config")'
      message: 'the proxy Service must not carry cloud load balancer TLS annotations (ssl, backend-protocol, app-protocols, backend-config) while a ClusterProxyTLSFloor is active, because they move TLS termination to the load balancer'
    - expression: '!variables.isProxy || request.operation != "UPDATE" || !variables.floorActive || variables.allow || variables.oldOwners == variables.newOwners'
      message: 'the ownerReferences of the proxy Service cannot change while a ClusterProxyTLSFloor is active unless the Service and the ClusterProxyTLSFloor both carry the annotation kafscale.io/pq-allow-downgrade "true"'
---
{{ include "kafscale.pq.binding" (dict "root" $root "name" (printf "%s-svc" $name) "paramRef" .paramRef "matchRes" .matchRes) }}
---
{{ include "kafscale.pq.policyHead" (dict "root" $root "name" (printf "%s-net" $name)) }}
  matchConstraints:
    resourceRules:
      - apiGroups: [""]
        apiVersions: ["v1"]
        operations: ["CREATE", "UPDATE"]
        resources: ["services"]
  matchConditions:
    - name: proxy-or-external-ips
      expression: '(has(object.spec.externalIPs) && size(object.spec.externalIPs) > 0) || ({{ .svcMatch | replace "OBJ" "object" }})'
  variables:
{{ .svcVars | indent 4 }}
    - name: name
      expression: 'object.metadata.name'
    - name: selects
      expression: 'variables.nsOK && has(object.spec.selector) && {{ .selectsCEL }}'
    - name: svcAllow
      expression: '{{ include "kafscale.pq.annotationSet" "object" }}'
    - name: floorAllow
      expression: '{{ include "kafscale.pq.annotationSet" "params" }}'
    - name: allow
      expression: 'variables.svcAllow && variables.floorAllow'
{{ include "kafscale.pq.floorVars" (dict "trusted" $trusted) | indent 4 }}
  validations:
    - expression: '!variables.nsOK || !variables.floorActive || !has(object.spec.externalIPs) || size(object.spec.externalIPs) == 0'
      message: 'no Service in the proxy namespace may set externalIPs while a ClusterProxyTLSFloor is active, because externalIPs can intercept the proxy address'
    - expression: '!variables.selects || !variables.floorActive || variables.allow || variables.name in variables.names'
      message: 'only the proxy Service may select the proxy pods while a ClusterProxyTLSFloor is active unless the Service and the ClusterProxyTLSFloor both carry the annotation kafscale.io/pq-allow-downgrade "true"'
---
{{ include "kafscale.pq.binding" (dict "root" $root "name" (printf "%s-net" $name) "paramRef" (.paramRef | replace "parameterNotFoundAction: Deny" "parameterNotFoundAction: Allow") "matchRes" .matchRes) }}
---
{{ include "kafscale.pq.policyHead" (dict "root" $root "name" (printf "%s-sts" $name)) }}
  matchConstraints:
    resourceRules:
      - apiGroups: [""]
        apiVersions: ["v1"]
        operations: ["UPDATE"]
        resources: ["services/status"]
{{- if .svcNames }}
        resourceNames: {{ .svcNames }}
{{- end }}
{{ .svcSelector | indent 4 }}
  matchConditions:
    - name: proxy
      expression: '{{ .svcNameOnly | replace "NAMEREF" "object.metadata.name" }}'
  variables:
{{ .svcVars | indent 4 }}
    - name: isProxy
      expression: 'variables.nsOK && object.metadata.name in variables.names'
{{ include "kafscale.pq.floorVars" (dict "trusted" $trusted) | indent 4 }}
  validations:
    - expression: '!variables.isProxy || !variables.floorActive || variables.trusted'
      message: 'only the Kubernetes service and cloud controllers may write the status of the proxy Service while a ClusterProxyTLSFloor is active; add other controllers with proxy.guard.trustedControllers'
---
{{ include "kafscale.pq.binding" (dict "root" $root "name" (printf "%s-sts" $name) "paramRef" .paramRef "matchRes" .matchRes) }}
---
{{ include "kafscale.pq.policyHead" (dict "root" $root "name" (printf "%s-eps" $name)) }}
  matchConstraints:
    resourceRules:
      - apiGroups: ["discovery.k8s.io"]
        apiVersions: ["v1"]
        operations: ["CREATE", "UPDATE"]
        resources: ["endpointslices"]
      - apiGroups: [""]
        apiVersions: ["v1"]
        operations: ["CREATE", "UPDATE"]
        resources: ["endpoints"]
  matchConditions:
    - name: proxy
      expression: '{{ include "kafscale.pq.epMatch" (dict "svcNameOnly" .svcNameOnly) }}'
  variables:
{{ .svcVars | indent 4 }}
    - name: target
      expression: 'request.resource.resource == "endpoints" ? object.metadata.name : (has(object.metadata.labels) && ("kubernetes.io/service-name" in object.metadata.labels) ? object.metadata.labels["kubernetes.io/service-name"] : "")'
    - name: oldTarget
      expression: 'request.operation != "UPDATE" || oldObject == null ? "" : (request.resource.resource == "endpoints" ? oldObject.metadata.name : (has(oldObject.metadata.labels) && ("kubernetes.io/service-name" in oldObject.metadata.labels) ? oldObject.metadata.labels["kubernetes.io/service-name"] : ""))'
    - name: isProxy
      expression: 'variables.nsOK && (variables.target in variables.names || variables.oldTarget in variables.names)'
{{ include "kafscale.pq.floorVars" (dict "trusted" $trusted) | indent 4 }}
  validations:
    - expression: '!variables.isProxy || !variables.floorActive || variables.trusted'
      message: 'only the Kubernetes endpoint controllers may write the EndpointSlices and Endpoints of the proxy Service while a ClusterProxyTLSFloor is active; a manual slice would redirect proxy traffic'
---
{{ include "kafscale.pq.binding" (dict "root" $root "name" (printf "%s-eps" $name) "paramRef" (.paramRef | replace "parameterNotFoundAction: Deny" "parameterNotFoundAction: Allow") "matchRes" .matchRes) }}
{{- end -}}

{{- define "kafscale.pq.epMatch" -}}
{{- $slice := printf "(request.resource.resource == \"endpointslices\" && ((has(object.metadata.labels) && (\"kubernetes.io/service-name\" in object.metadata.labels) && (%s)) || (oldObject != null && has(oldObject.metadata.labels) && (\"kubernetes.io/service-name\" in oldObject.metadata.labels) && (%s))))" (.svcNameOnly | replace "NAMEREF" "object.metadata.labels[\"kubernetes.io/service-name\"]") (.svcNameOnly | replace "NAMEREF" "oldObject.metadata.labels[\"kubernetes.io/service-name\"]") -}}
{{- $endpoints := printf "(request.resource.resource == \"endpoints\" && (%s))" (.svcNameOnly | replace "NAMEREF" "object.metadata.name") -}}
{{- printf "%s || %s" $slice $endpoints -}}
{{- end -}}

{{- define "kafscale.pq.floorGuardVars" -}}
- name: oldAllow
  expression: '{{ include "kafscale.pq.annotationSet" "oldObject" }}'
- name: rank
  expression: 'request.operation == "DELETE" ? 0 : (object.spec.profile == "pq-strict" ? 2 : (object.spec.profile == "hybrid-cnsa" ? 1 : 0))'
- name: oldRank
  expression: 'request.operation == "CREATE" ? 0 : (oldObject.spec.profile == "pq-strict" ? 2 : (oldObject.spec.profile == "hybrid-cnsa" ? 1 : 0))'
- name: lowered
  expression: 'request.operation == "UPDATE" && (variables.rank < variables.oldRank || (!object.spec.requirePQ && oldObject.spec.requirePQ))'
- name: sameSpec
  expression: 'request.operation == "UPDATE" && object.spec.namespace == oldObject.spec.namespace && (has(object.spec.image) ? object.spec.image : "") == (has(oldObject.spec.image) ? oldObject.spec.image : "") && (has(object.spec.serviceType) ? object.spec.serviceType : "") == (has(oldObject.spec.serviceType) ? oldObject.spec.serviceType : "") && (has(object.spec.ports) ? object.spec.ports : []) == (has(oldObject.spec.ports) ? oldObject.spec.ports : []) && (has(object.spec.services) ? object.spec.services : []) == (has(oldObject.spec.services) ? oldObject.spec.services : [])'
- name: newAnnotations
  expression: 'request.operation == "UPDATE" && has(object.metadata.annotations) ? object.metadata.annotations : {}'
- name: oldAnnotations
  expression: 'request.operation == "UPDATE" && has(oldObject.metadata.annotations) ? oldObject.metadata.annotations : {}'
- name: sameMeta
  expression: 'request.operation == "UPDATE" && (has(object.metadata.labels) ? object.metadata.labels : {}) == (has(oldObject.metadata.labels) ? oldObject.metadata.labels : {}) && variables.newAnnotations.filter(k, k != "kafscale.io/pq-allow-downgrade").all(k, k in variables.oldAnnotations && variables.oldAnnotations[k] == variables.newAnnotations[k]) && variables.oldAnnotations.filter(k, k != "kafscale.io/pq-allow-downgrade").all(k, k in variables.newAnnotations)'
{{- end -}}

{{- define "kafscale.pq.floorGuardRules" -}}
{{- if .operatorUser }}
- expression: 'request.userInfo.username == {{ .operatorUser | quote }}'
  message: 'only the operator service account {{ .operatorUser }} may write operator ClusterProxyTLSFloor objects'
- expression: 'request.operation != "CREATE" || object.metadata.name.startsWith(object.spec.namespace + ".")'
  message: 'an operator ClusterProxyTLSFloor must be named <namespace>.<name> with the namespace in spec.namespace'
{{- end }}
- expression: 'request.operation != "DELETE" || (variables.oldAllow && variables.oldRank == 0 && !oldObject.spec.requirePQ)'
  message: 'the ClusterProxyTLSFloor can be deleted only after it was lowered to no policy under the annotation kafscale.io/pq-allow-downgrade "true"'
- expression: 'request.operation != "UPDATE" || variables.oldAllow || (!variables.lowered && variables.sameSpec && variables.sameMeta)'
  message: 'the ClusterProxyTLSFloor cannot be lowered, and its image, ports, services, serviceType, namespace, labels and annotations cannot change, unless it already carries the annotation kafscale.io/pq-allow-downgrade "true"'
{{- end -}}

{{- define "kafscale.pq.isolationRisks" -}}
{{- $ns := .ns -}}
{{- $root := .root -}}
{{- $operatorSA := printf "system:serviceaccount:%s:%s" $root.Release.Namespace (include "kafscale.operatorServiceAccountName" $root) -}}
{{- $extra := dig "guard" "trustedSubjects" (list) $root.Values.proxy -}}
{{- $bindings := list -}}
{{- $rbs := lookup "rbac.authorization.k8s.io/v1" "RoleBinding" $ns "" -}}
{{- range $b := (default (list) (get (default dict $rbs) "items")) }}{{ $bindings = append $bindings $b }}{{ end -}}
{{- $crbs := lookup "rbac.authorization.k8s.io/v1" "ClusterRoleBinding" "" "" -}}
{{- range $b := (default (list) (get (default dict $crbs) "items")) }}{{ $bindings = append $bindings $b }}{{ end -}}
{{- $risks := list -}}
{{- range $b := $bindings -}}
{{- $rname := $b.roleRef.name -}}
{{- $role := dict -}}
{{- if eq $b.roleRef.kind "Role" -}}
{{- $role = lookup "rbac.authorization.k8s.io/v1" "Role" $ns $rname -}}
{{- else -}}
{{- $role = lookup "rbac.authorization.k8s.io/v1" "ClusterRole" "" $rname -}}
{{- end -}}
{{- $risky := false -}}
{{- if ne $rname "cluster-admin" -}}
{{- range $rule := (default (list) (get (default dict $role) "rules")) -}}
{{- $verbs := default (list) $rule.verbs -}}
{{- $res := default (list) $rule.resources -}}
{{- $write := or (has "*" $verbs) (has "create" $verbs) (has "update" $verbs) (has "patch" $verbs) -}}
{{- $read := or (has "*" $verbs) (has "get" $verbs) (has "list" $verbs) -}}
{{- $wRes := or (has "*" $res) (has "pods" $res) (has "services" $res) (has "endpoints" $res) (has "endpointslices" $res) -}}
{{- $rRes := or (has "*" $res) (has "secrets" $res) -}}
{{- if or (and $write $wRes) (and $read $rRes) -}}{{- $risky = true -}}{{- end -}}
{{- end -}}
{{- end -}}
{{- if $risky -}}
{{- range $s := (default (list) $b.subjects) -}}
{{- $full := $s.name -}}
{{- if eq $s.kind "ServiceAccount" -}}{{- $full = printf "system:serviceaccount:%s:%s" (default "" $s.namespace) $s.name -}}{{- end -}}
{{- $trusted := or (hasPrefix "system:" $full) (and (eq $s.kind "ServiceAccount") (eq (default "" $s.namespace) "kube-system")) (eq $full $operatorSA) (has $full $extra) -}}
{{- if not $trusted -}}{{- $risks = append $risks (printf "%s %s grants %s to %s" $b.kind $b.metadata.name $rname $full) -}}{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- join "; " $risks -}}
{{- end -}}
