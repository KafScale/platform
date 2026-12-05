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

Enable the quantum guard, use `hybrid-cnsa` to observe weak clients, fix them, and then use `pq-strict` to reject clients without ML-KEM-1024. With the guard off, any profile logs weak clients and accepts them. `requirePQ` without guard-on `pq-strict` also only logs.

The Guard overview and Cluster Health card distinguish logging from rejection. During Stage B, read the recent weak-client list across all replicas: IP, certificate subject, listener, reason, groups offered, count, first/last seen and proxy. Entries expire after two hours, are capped at 1,024 per proxy, and disappear on restart. Use the strict-readiness filter: `not_strict_ready` identifies clients that did not offer both TLS 1.3 and ML-KEM-1024, including clients that negotiate a hybrid group today. Offering ML-KEM-1024 is what matters, even when observation mode negotiates a hybrid group. Check every client, including infrequent callers, before enforcing. The replica list shows each running process's actual rejecting/logging mode; mixed or unavailable replicas cannot produce a green all-clear.

Strict mode requires TLS 1.3 and ML-KEM-1024; it does not enforce AES-256 or quantum-resistant certificates. Those weaknesses still produce address-bearing WARNs. Changing away from `pq-strict` is a policy downgrade and requires a cluster administrator while guard admission policies are installed.

See the [Stage B commands](upgrade/v2.2.0-to-v2.3.0.md#stage-b-enable-the-guard-optional-one-way), [policy reference and limits](kafka-authentication.md#post-quantum-key-exchange), and [recent client list](kafka-authentication.md#recent-weak-and-rejected-clients).
