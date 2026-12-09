<!--
Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
This project is supported and financed by Scalytics, Inc. (www.scalytics.io).

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Quantum resistance at the proxy

Enable the quantum guard, use `hybrid-cnsa` to observe weak clients, fix them, and then use `pq-strict` to reject clients without ML-KEM-1024. With the guard never enabled, any profile logs weak clients and accepts them. Turning it off after strict enforcement retains the strict floor until an administrator explicitly lowers it. `requirePQ` without guard-on `pq-strict` also only logs.

The Guard overview and Cluster Health card distinguish logging from rejection. During Stage B, read the recent weak-client list across all replicas: IP, certificate subject, listener, reason, groups offered, count, first/last seen and proxy. Entries expire after two hours, are capped at 1,024 per proxy, and disappear on restart. Use the strict-readiness filter: `not_strict_ready` identifies clients that did not offer both TLS 1.3 and ML-KEM-1024, including clients that negotiate a hybrid group today. Offering ML-KEM-1024 is what matters, even when observation mode negotiates a hybrid group. Check every client, including infrequent callers, before enforcing. The replica list shows each running process's actual rejecting/logging mode; mixed or unavailable replicas cannot produce a green all-clear.

Strict mode requires TLS 1.3 and ML-KEM-1024; it does not enforce AES-256 or quantum-resistant certificates. Those weaknesses still produce address-bearing WARNs. Changing away from `pq-strict` is a policy downgrade and requires a cluster administrator while guard admission policies are installed.

See the [Stage B commands](upgrade/v2.2.0-to-v2.3.0.md#stage-b-enable-the-guard-optional-one-way), [policy reference and limits](kafka-authentication.md#post-quantum-key-exchange), and [recent client list](kafka-authentication.md#recent-weak-and-rejected-clients).

## Lower a retained strict policy after guard off

For operator-managed proxies, turning the guard off after `pq-strict` retains
the strict TLS floor and its rejection behavior. As a cluster administrator,
explicitly lower that floor to `hybrid-cnsa` to accept classical TLS 1.3 clients again. This keeps the admission
policies and floors installed.

The Kafka listener requires TLS 1.3 in every mode. Only the LFS HTTPS endpoint
accepts TLS 1.2 before strict enforcement; lowering the retained strict floor
restores that behavior. It never enables TLS 1.2 on Kafka.

Replace `NAMESPACE`, `CLUSTER` and `PROXY_NAMESPACE` with your cluster's namespace,
name and proxy namespace. Use `spec.lfsProxy.namespace` when set, or the cluster's
own namespace when it is unset. First inspect the spec and the
`ProxyTLSPolicyDowngradeBlocked` condition: approval applies every pending change,
including a held image or namespace change. Resolve any isolation or forwarding
key rotation warning before proceeding.

```sh
kubectl -n NAMESPACE get kafscalecluster CLUSTER -o yaml
```

Arm fresh consent by setting `allowDowngrade` to false and waiting for the
operator to observe it. This is safe when it is already false:

```sh
kubectl -n NAMESPACE patch kafscalecluster CLUSTER --type merge \
  -p '{"spec":{"proxy":{"tls":{"pq":{"allowDowngrade":false}}}}}'
generation=$(kubectl -n NAMESPACE get kafscalecluster CLUSTER -o jsonpath='{.metadata.generation}')
kubectl -n NAMESPACE wait kafscalecluster CLUSTER \
  --for=jsonpath='{.status.conditions[?(@.type=="ProxyTLSPolicyDowngradeBlocked")].observedGeneration}'="$generation" \
  --timeout=180s
```

Patch the profile and consent together, preserving the existing `requirePQ`
setting. A separate consent-only patch can be consumed before the policy change
arrives:

```sh
kubectl -n NAMESPACE patch kafscalecluster CLUSTER --type merge \
  -p '{"spec":{"proxy":{"tls":{"pq":{"profile":"hybrid-cnsa","allowDowngrade":true}}}}}'
generation=$(kubectl -n NAMESPACE get kafscalecluster CLUSTER -o jsonpath='{.metadata.generation}')
kubectl -n NAMESPACE wait kafscalecluster CLUSTER \
  --for=jsonpath='{.status.conditions[?(@.type=="ProxyTLSPolicyDowngradeBlocked")].observedGeneration}'="$generation" \
  --timeout=180s
kubectl -n NAMESPACE wait kafscalecluster CLUSTER \
  --for=jsonpath='{.status.conditions[?(@.type=="ProxyTLSPolicyDowngradeBlocked")].reason}'=ProxyTLSAllowDowngradeLeftOn \
  --timeout=180s
kubectl -n PROXY_NAMESPACE rollout status deployment/CLUSTER-lfs-proxy --timeout=180s
```

`ProxyTLSAllowDowngradeLeftOn` is the reason of the
`ProxyTLSPolicyDowngradeBlocked=False` condition. Check that its
`observedGeneration` matches the cluster's `metadata.generation`, and that the
rolled Deployment uses `hybrid-cnsa`, before clearing consent. If a wait fails,
inspect the condition and operator logs before continuing.

```sh
kubectl -n NAMESPACE get kafscalecluster CLUSTER -o yaml
kubectl -n NAMESPACE patch kafscalecluster CLUSTER --type merge \
  -p '{"spec":{"proxy":{"tls":{"pq":{"allowDowngrade":false}}}}}'
```

After the rollout, a classical `X25519` client can connect to Kafka using TLS 1.3,
and TLS 1.2 can connect to LFS HTTPS. Kafka continues to refuse TLS 1.2. Verify with
your configured client certificates and trusted CA.
