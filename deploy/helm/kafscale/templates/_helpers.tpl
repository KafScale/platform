{{- define "kafscale.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "kafscale.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := include "kafscale.name" . -}}
{{- if eq .Release.Name $name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "kafscale.labels" -}}
app.kubernetes.io/name: {{ include "kafscale.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/part-of: kafscale
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version | replace "+" "_" }}
{{- end -}}

{{- define "kafscale.selectorLabels" -}}
app.kubernetes.io/name: {{ include "kafscale.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "kafscale.operatorServiceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "kafscale.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "kafscale.mcpServiceAccountName" -}}
{{- if .Values.mcp.serviceAccount.create -}}
{{- default (printf "%s-mcp" (include "kafscale.fullname" .)) .Values.mcp.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.mcp.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "kafscale.componentName" -}}
{{- printf "%s-%s" (include "kafscale.fullname" .root) .component | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "kafscale.componentSelectorLabels" -}}
app.kubernetes.io/name: {{ printf "%s-%s" (include "kafscale.name" .root) .component | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{- define "kafscale.operatorMetricsHeadlessName" -}}
{{- $suffix := "-metrics-headless" -}}
{{- $limit := sub 63 (len $suffix) | int -}}
{{- printf "%s%s" (include "kafscale.componentName" (dict "root" . "component" "operator") | trunc $limit | trimSuffix "-") $suffix -}}
{{- end -}}

{{- define "kafscale.requireCurrentValues" -}}
{{- if not (hasKey .Values "schemaRegistry") -}}
{{- fail "these values come from a chart before 2.0 and lack the 2.0 defaults: upgrade with --reset-then-reuse-values (Helm 3.14+) or with -f and your saved values, not --reuse-values (see docs/upgrade/v1-to-v2.0.1.md)" -}}
{{- end -}}
{{- end -}}

{{- define "kafscale.proxyTLSFloorName" -}}
{{- printf "%s.%s" (include "kafscale.proxyNamespace" .) .Release.Name | trunc 253 | trimSuffix "-" -}}
{{- end -}}

{{- define "kafscale.proxyTLSPolicyName" -}}
{{- printf "%s-%s-proxy-tls" .Release.Namespace .Release.Name | trunc 220 | trimSuffix "-" -}}
{{- end -}}

{{- define "kafscale.operatorRelease" -}}
{{- printf "%s.%s" .Release.Namespace .Release.Name | trunc 63 | trimAll "-_." -}}
{{- end -}}

{{- define "kafscale.proxyFloorJobName" -}}
{{- printf "%s-proxy-tls-floor" (include "kafscale.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "kafscale.operatorProxyPodPolicyName" -}}
{{- $base := printf "%s-%s-operator-proxy" .Release.Namespace .Release.Name | trunc 200 | trimSuffix "-" -}}
{{- printf "%s-pod" $base -}}
{{- end -}}
