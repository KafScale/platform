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
- expression: '!variables.mine || variables.allow || (variables.rank >= variables.floorRank && (variables.requirePQ || !params.spec.requirePQ)){{ if $relax }} || variables.unchanged{{ end }}'
  message: 'proxy TLS policy cannot be weaker than the ProxyTLSFloor unless {{ $allowText }}'
- expression: '!variables.mine || variables.allow || variables.rank >= variables.oldProfile && (variables.requirePQ || !variables.oldRequire)'
  message: 'proxy TLS policy cannot be weaker than the previous {{ $kind }} unless {{ $allowText }}'
- expression: '!variables.mine || variables.allow || !variables.floorActive || (size(variables.proxies) == 1 && variables.image != "" && (variables.image == variables.floorImage{{ if $relax }} || (request.operation == "UPDATE" && variables.image == variables.oldImage){{ end }}))'
  message: 'the proxy image must equal the image in the ProxyTLSFloor unless {{ $allowText }}'
- expression: '!variables.mine || variables.allow || !variables.floorActive || !variables.overrides'
  message: 'the proxy container must not set command or args while a ProxyTLSFloor is active unless {{ $allowText }}'
- expression: '!variables.mine || variables.allow || !variables.floorActive || !has({{ $spec }}.initContainers) || size({{ $spec }}.initContainers) == 0'
  message: 'the proxy pod must not have init containers while a ProxyTLSFloor is active unless {{ $allowText }}'
- expression: '!variables.mine || variables.allow || !variables.floorActive || size({{ $spec }}.containers) == 1'
  message: 'the proxy pod must run only the proxy container while a ProxyTLSFloor is active unless {{ $allowText }}'
- expression: '!variables.mine || variables.allow || !variables.floorActive || variables.mounts.all(m, m.mountPath in {{ $mounts }})'
  message: 'the proxy container must not mount volumes outside the paths the chart renders while a ProxyTLSFloor is active unless {{ $allowText }}'
{{- end -}}
