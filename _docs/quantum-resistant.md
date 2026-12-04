---
layout: doc
title: "Is KafScale quantum resistant?"
description: "KafScale v2.3.0 key exchange is hybrid post-quantum and certificates are classical. What is covered, how we compare, and the path to full quantum resistance."
permalink: /quantum-resistant/
nav_title: Quantum resistant?
nav_order: 315
nav_group: Run it
schema:
  "@type": TechArticle
  headline: "Is KafScale quantum resistant?"
  about: "Post-quantum TLS key exchange, certificates and in-cluster encryption in KafScale, a Kafka-compatible streaming platform"
  proficiencyLevel: Expert
  author: {"@type": Organization, name: KafScale, url: "https://kafscale.io"}
  publisher: {"@type": Organization, name: KafScale, url: "https://kafscale.io"}
schema_extra:
  - {"@type": "FAQPage", "mainEntity": [{"@type": "Question", "name": "Is KafScale quantum resistant?", "acceptedAnswer": {"@type": "Answer", "text": "Not fully yet. Since v2.3.0 the proxy logs, counts and can enforce post-quantum key exchange on its Kafka and LFS HTTPS listeners, and TLS listeners already negotiate hybrid X25519MLKEM768 by default. Certificates are still classical, and traffic between the proxy, brokers, etcd and the console is not encrypted yet. Being the first quantum resistant Kafka-compatible system is an aim, not a claim."}}, {"@type": "Question", "name": "Does KafScale support post-quantum TLS?", "acceptedAnswer": {"@type": "Answer", "text": "Yes, for key exchange. The KafScale proxy offers the hybrid group X25519MLKEM768 by default, and v2.3.0 adds the profiles hybrid-cnsa (SecP384r1MLKEM1024) and pq-strict (ML-KEM-1024 only). Certificates and signatures are classical, so identity is not post-quantum yet."}}, {"@type": "Question", "name": "How do I require post-quantum key exchange in KafScale?", "acceptedAnswer": {"@type": "Answer", "text": "Set KAFSCALE_PROXY_TLS_REQUIRE_PQ to true, or set a profile, with proxy.tls.pq.requirePQ and proxy.tls.pq.profile in Helm, or spec.proxy.tls.pq on a KafscaleCluster. The proxy then rejects clients that offer no accepted ML-KEM group, and it refuses to start if the policy cannot be met."}}, {"@type": "Question", "name": "What is the difference between hybrid-cnsa and pq-strict?", "acceptedAnswer": {"@type": "Answer", "text": "hybrid-cnsa accepts only SecP384r1MLKEM1024, a hybrid of P-384 and ML-KEM-1024. pq-strict accepts only pure ML-KEM-1024, with no classical part, and clients must offer it explicitly. Both require TLS 1.3. Neither enforces AES-256, because Go fixes the TLS 1.3 cipher suites, so the proxy counts AES-128 sessions as weak_suite."}}, {"@type": "Question", "name": "Can someone lower the post-quantum setting by accident?", "acceptedAnswer": {"@type": "Answer", "text": "Not with a normal edit. A downgrade needs allowDowngrade in the same change, and on Helm installs an admission policy and a ClusterProxyTLSFloor object block lowering the policy unless it is marked as allowed. A cluster administrator can still remove those policies."}}]}
---

# Is KafScale quantum resistant?

**Not fully yet.** TLS key exchange on the KafScale proxy is hybrid post-quantum today, and since **v2.3.0** you can see it, count it and require it. Certificates are still classical, and some hops inside the cluster have no TLS at all. This page says what is covered, what is not, how we compare, and what we plan to do next.

We want KafScale to be the first quantum resistant Kafka-compatible system. That is an aim, not a claim.

## The short answer

| Question | Answer |
| --- | --- |
| Is key exchange on the proxy's TLS listeners post-quantum? | Yes. Hybrid X25519MLKEM768 is the default (measured on v2.2.0, same default in v2.3.0) |
| Can I see which group each client got? | Yes, since v2.3.0. A log line and a metric for every handshake |
| Can I refuse classical clients? | Yes, since v2.3.0, on the Kafka and LFS HTTPS listeners |
| Can I require pure ML-KEM-1024? | Yes, since v2.3.0, with the `pq-strict` profile |
| Are certificates post-quantum? | No. KafScale does not issue them, and the proxy warns when a certificate is classical |
| Is traffic inside the cluster encrypted? | No. Broker, console and etcd have no TLS, and the proxy talks to brokers in plaintext |
| Is the connection to object storage post-quantum? | Yes to AWS S3 and Cloudflare R2, measured. Not to a plain `http://` endpoint |

## What "quantum resistant" covers

A TLS connection has two parts that a quantum computer could attack.

- **Key exchange** sets the session keys. Someone who records traffic today can decrypt it later if the key exchange can be broken ("harvest now, decrypt later"). Hybrid ML-KEM closes this gap now.
- **Authentication** is the certificate and its signature. This is a threat to live connections once a capable quantum computer exists. ML-DSA certificates close it. KafScale does not use them yet.

"Hybrid" means the session key comes from both a classical exchange and ML-KEM, so an attacker has to break both. KafScale v2.3.0 covers the first part on the proxy. It does not cover the second.

## Available in v2.3.0

KafScale v2.3.0 builds with Go 1.27.4. The proxy now logs and counts the key exchange of every TLS handshake, warns about weak cryptography, and can enforce a policy. All of this applies to the **Kafka listener and the LFS HTTPS listener** of the proxy. The SQL processor's pgwire listener keeps Go's default, which prefers the hybrid group, but it has no policy, log line or metric.

### Settings

| Environment variable | Helm value | CRD field | Default |
| --- | --- | --- | --- |
| `KAFSCALE_PROXY_TLS_REQUIRE_PQ` | `proxy.tls.pq.requirePQ` | `spec.proxy.tls.pq.requirePQ` | `false` |
| `KAFSCALE_PROXY_TLS_PROFILE` | `proxy.tls.pq.profile` | `spec.proxy.tls.pq.profile` | empty |
| none | `proxy.tls.pq.allowDowngrade` | `spec.proxy.tls.pq.allowDowngrade` | `false` |

A policy needs server TLS on the proxy (`proxy.security.tlsSecretRef` in Helm, `spec.security.tlsSecretRef` on a cluster). The full reference is in [mTLS authentication](/kafka-authentication/#post-quantum-key-exchange). A step-by-step setup is in [How to run KafScale with quantum-ready encryption](/howto/quantum-ready-encryption/).

### Profiles

| Profile | Key exchange the proxy accepts | TLS version |
| --- | --- | --- |
| empty (default) | Go's default list, X25519MLKEM768 first. Classical clients still connect unless `requirePQ` is `true` | Listener default |
| `hybrid-cnsa` | SecP384r1MLKEM1024 only, a hybrid of P-384 and ML-KEM-1024 | 1.3 only |
| `pq-strict` | ML-KEM-1024 only, pure, no classical part | 1.3 only |

- `requirePQ: true` rejects any client that does not negotiate an ML-KEM group.
- `hybrid-cnsa` is CNSA 2.0 style. Go clients offer SecP384r1MLKEM1024 by default. Java clients need it set explicitly.
- `pq-strict` follows the key exchange of the [CNSA 2.0 TLS profile draft](https://datatracker.ietf.org/doc/html/draft-becker-cnsa2-tls-profile-06). Clients must offer ML-KEM-1024 by itself, for example Go 1.27 with `tls.MLKEM1024` or OpenSSL 3.5 with `-groups MLKEM1024`. JEP 527 for Java lists only hybrid groups, so Java clients cannot use it.
- `cnsa2` is reserved and not accepted. The CNSA 2.0 suite needs AES-256, and Go does not let a server enforce that for TLS 1.3. Setting `cnsa2` makes the proxy refuse to start.
- With `pq-strict` or `hybrid-cnsa`, a client can still negotiate `TLS_AES_128_GCM_SHA256`. The proxy logs a warning at startup and counts each such session as `weak_suite`. It does not reject them.

### Logs, warnings and metrics

Every handshake logs `negotiated_group` and `pq=true` or `pq=false`. The proxy health port serves three counters on `/metrics`:

| Metric | Label | What it counts |
| --- | --- | --- |
| `kafscale_proxy_tls_handshakes_total` | `group` | Handshakes by negotiated key exchange group |
| `kafscale_proxy_tls_weak_total` | `reason` | Accepted sessions or certificates with weaker cryptography |
| `kafscale_proxy_tls_rejected_total` | `reason` | Handshakes refused by `requirePQ` or a profile |

Reasons for `weak_total`. Each one also logs a warning:

- `classical_kex`: the key exchange is not ML-KEM. With a policy set, this is rejected instead.
- `classical_cert`: the certificate key is not ML-DSA. This is true for every certificate in use today. Server certificates are logged once. Client certificates are counted on every handshake.
- `old_tls`: a TLS 1.2 session. Only the LFS HTTPS listener allows TLS 1.2, and only without a policy.
- `weak_suite`: a profile is set and the cipher suite is not AES-256. This includes `hybrid-cnsa`.

Reasons for `rejected_total` are `classical_fallback` (no ML-KEM group offered) and `profile_mismatch` (ML-KEM groups offered, but not the one the profile requires). Log lines are rate limited to one per minute for each listener and reason, with a count of what was suppressed.

### The proxy fails closed

The proxy refuses to start when the profile or `requirePQ` has an unknown value, when a policy is set but an enabled listener has no TLS, or when its startup self-test cannot complete a handshake that meets the policy.

### Strict mode and certificates

With `requirePQ` or a profile set, there is no fallback. If a certificate or key is invalid, expired, or replaced without an overlap, **new handshakes fail for every client on that listener**. Your data in S3 is not affected. Brokers, segments and etcd keep running, and clients reconnect once the certificate is fixed. To avoid the outage:

- **Rotate the CA with an overlap.** Add the new CA to the trust bundle (`ca.crt`) first, roll out certificates signed by it, and only then remove the old CA. The proxy reloads certificates and CAs for each new connection.
- **Renew well before expiry.** Renew when a third of the lifetime is left, which is also cert-manager's default, and never in the last week.
- **Alert on expiry.** Alert on certificate expiry with your own monitoring, and on a rise in `kafscale_proxy_tls_rejected_total` and `kafscale_proxy_tls_weak_total{reason="classical_cert"}`.
- **Roll out in steps.** Watch `kafscale_proxy_tls_handshakes_total` by group first. Set `requirePQ` only when no classical group shows up.

## Downgrades, and who can make one

A policy is a floor. Lowering it takes a deliberate step.

- **Operator-managed proxy.** The API server rejects a lower `spec.proxy.tls.pq` (for example `pq-strict` to `hybrid-cnsa`, `requirePQ` from `true` to `false`, or removing the block) unless `allowDowngrade` is `true` in the same update. The operator also refuses a weaker spec on create after a delete. It keeps the stored floor, sets the `ProxyTLSPolicyDowngradeBlocked` condition and emits an Event. When a downgrade is applied, it emits a `ProxyTLSDowngrade` Warning Event. Set `allowDowngrade` back to `false` afterwards.
- **Standalone Helm proxy.** The chart installs a ValidatingAdmissionPolicy and a cluster scoped `ClusterProxyTLSFloor` object (`kafscale.io/v1`). The Helm hook Job installs that CRD. You do not apply it by hand. Lowering is a consented downgrade of the TLS requirement, not a removal of the guard. First a user who can write `ClusterProxyTLSFloor` objects annotates the floor with `kafscale.io/pq-allow-downgrade: "true"`. Then you run `helm upgrade` with `proxy.tls.pq.allowDowngrade=true`. Namespace editors cannot write that CRD, so they cannot do the first step.
- **Operator proxy TLS floor guard.** `operator.proxyTLSFloorGuard.enabled` is off by default. Enabling it needs Kubernetes 1.30 or later, and it is a one-way move to 2.3.0 with quantum resistant proxy key exchange. Turning the flag off later leaves the cluster on 2.3.0 with the extra security in place. A dedicated proxy namespace needs the administrator annotation `kafscale.io/proxy-for`. While a floor is active, `spec.externalIPs` is denied on every Service unless the Namespace is labelled `kafscale.io/allow-external-ips: "true"`. See [Upgrading from v2.2.0 to v2.3.0](/upgrade/v2.2.0-to-v2.3.0/).
- **Existing installs.** Helm does not upgrade CRDs from `crds/`. Apply the updated `kafscaleclusters.yaml` before `helm upgrade`. Without it, the API server drops `spec.proxy.tls.pq`. The `ClusterProxyTLSFloor` CRD is installed by the hook Job.
- **Fail closed.** If the floor is missing, the policy denies writes to the proxy Deployment. A namespace that holds a floor stays in `Terminating` until an administrator removes the policy bindings.

What this does not stop:

- **A cluster administrator.** Anyone who can delete the policies or their bindings, or who runs an API server with the `ValidatingAdmissionPolicy` admission plugin disabled, can remove the floor. Restrict who may change `admissionregistration.k8s.io` objects. `helm template` renders the policies only when you pass Kubernetes 1.30 or later.
- **Other workloads in the namespace.** Someone who can create Pods or edit the Service can put an unguarded workload behind the proxy.
- **A rollback.** `helm rollback` to a revision that had `allowDowngrade=true` applies that downgrade again.
- **A Kubernetes bug.** Built-in parameter kinds such as ConfigMap do not work with admission policies on some versions ([kubernetes/kubernetes#130887](https://github.com/kubernetes/kubernetes/issues/130887), fixed by [#141015](https://github.com/kubernetes/kubernetes/pull/141015) in Kubernetes 1.38). The floor is a custom resource, so it is not affected.

## What we measured

On 3 December 2026 we tested KafScale v2.2.0 with a Go 1.27.3 client and OpenSSL 3.5.9, using self-signed ECDSA P-256 test certificates that were deleted afterwards. v2.3.0 keeps the same default key exchange list. We will add measurements for v2.3.0 here once its test run is published.

| Endpoint | Client offers | Negotiated |
| --- | --- | --- |
| Proxy, Kafka listener | default | X25519MLKEM768 |
| Proxy, Kafka listener | classical only | X25519 |
| Proxy, Kafka listener | SecP384r1MLKEM1024 | SecP384r1MLKEM1024 |
| Proxy, LFS HTTPS listener | same three cases | same three results |
| SQL processor, pgwire after SSLRequest | same three cases | same three results |
| Broker, console | not applicable | no TLS listener |
| Outbound to the Cloudflare R2 S3 endpoint | default Go client | X25519MLKEM768 (seen again from the broker pods on 4 December 2026) |

## What is not covered

- **Certificates.** Server and client certificates use classical signatures. KafScale does not issue ML-DSA certificates. The proxy is built with Go 1.27, which can load them, but we have not tested it, and Java clients cannot verify them until JDK 28.
- **Broker, console and etcd.** No TLS listener. The console speaks plaintext HTTP, and the operator-managed etcd listens on plain HTTP.
- **Proxy to broker.** Plaintext inside the cluster, protected by an HMAC identity proof and NetworkPolicies. See [Security](/security/).
- **pgwire and other clients.** The SQL processor, the LFS backend client and the object store clients use Go's default. They prefer the hybrid group, but `requirePQ` and the profiles do not apply to them.

If your threat model includes someone recording traffic inside the cluster network, encrypt those hops now with your service mesh or CNI. Key exchange on the proxy listeners does not cover them.

## How does this compare?

This is a snapshot as of December 2026, built only from public documentation. "Not documented" means we found no statement, not that the feature is missing. Every product here is moving on this, and we would like to hear about corrections.

| | Hybrid post-quantum key exchange | Pure ML-KEM-1024 | Refuse classical clients | Post-quantum metrics |
| --- | --- | --- | --- | --- |
| KafScale v2.3.0 | Yes, Go default plus profiles | Yes, `pq-strict` | Yes, `requirePQ` and profiles on the Kafka and LFS HTTPS listeners | Yes, handshake, weak and rejected counters |
| Apache Kafka | Via the JVM default on JDK 27, or a JDK 25.0.5 or later build with the JEP 527 backport. Kafka's documentation that we reviewed does not mention it | No. JEP 527 adds hybrid groups only | Not as a Kafka setting. `jdk.tls.namedGroups` limits groups for the whole JVM. KIP-1376 proposes `ssl.named.groups` and is in discussion | Not documented |
| Confluent Platform | Not documented | Not documented | Not documented | Not documented |
| Confluent Cloud | Not documented as available. Confluent says it is investigating ML-KEM for its public endpoints and moving to a hybrid key exchange model | Not documented | Not documented | Not documented |
| Redpanda | Not documented. Redpanda uses OpenSSL, and OpenSSL 3.5 prefers hybrid groups by default, but the docs do not say whether the Kafka API negotiates one | Not documented | Not documented | Not documented |
| WarpStream | Yes, via Go. The docs list X25519MLKEM768 among the curves of every TLS profile | Not documented | Not documented. All profiles include classical curves | Not documented |
| AutoMQ | Not documented. As a Java system it follows the JVM default, as Kafka does | Not documented | Not documented | Not documented |
| Amazon MSK | Not documented. TLS 1.3 policies arrived in October 2026 and list TLS versions and cipher suites only | Not documented | Not documented | Not documented |

Notes:

- The JDK facts are from [JEP 527](https://openjdk.org/jeps/527), which delivered hybrid TLS 1.3 key exchange in JDK 27, and the [OpenJDK 25.0.5 release notes](https://mail.openjdk.org/archives/list/jdk-updates-dev@openjdk.org/message/THBV76BSYXLVI3X7H6N6V3CS7HABRXFS/), which carry the same change. [JEP 496](https://openjdk.org/jeps/496) added ML-KEM to the JDK crypto API in JDK 24, but not to TLS.
- For Kafka, see [KIP-1376](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/451974516/KIP-1376+Support+setting+TLS+named+groups) and [KAFKA-20728](https://issues.apache.org/jira/browse/KAFKA-20728).
- Confluent Cloud: [Post-Quantum Cryptography in Confluent Cloud](https://www.confluent.io/blog/confluent-cloud-post-quantum-cryptography-roadmap/) (5 March 2026).
- Redpanda: [Configure Kafka TLS Encryption](https://docs.redpanda.com/current/manage/security/encryption/), [Configure Redpanda for FIPS](https://docs.redpanda.com/current/manage/security/fips-compliance/) and the [OpenSSL 3.5.0 release notes](https://github.com/openssl/openssl/releases/tag/openssl-3.5.0).
- WarpStream: [TLS](https://docs.warpstream.com/warpstream/kafka/manage-security/protect-data-in-motion-with-tls-encryption).
- AutoMQ: [Mutual TLS authentication](https://docs.automq.com/automq-cloud/manage-security/authentication/mutual-tls-mtls-authentication).
- Amazon MSK: [TLS security policies for Amazon MSK](https://docs.aws.amazon.com/msk/latest/developerguide/msk-tls-security-policies.html).
- Quantum resistance also needs post-quantum certificates, and none of the products above documents those for Kafka listeners.

## The path to quantum resistance

The order is deliberate. Each step helps on its own.

### Step 1: the object store

KafScale writes every segment, snapshot and Iceberg file to S3-compatible storage, so this hop carries all your data. KafScale already offers the hybrid group on this outbound connection. The work here is mostly checking and documenting.

| Object store | Hybrid key exchange | Source |
| --- | --- | --- |
| AWS S3 | Yes. X25519MLKEM768 and SecP256r1MLKEM768, on all S3 endpoints except Multi-Region Access Points. CloudTrail records the negotiated group in `tlsDetails.keyExchange` | [AWS S3 User Guide](https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingEncryptionInTransit.PQ-TLS.html) and our test on 3 December 2026 |
| Cloudflare R2 | Yes on the S3 API endpoint. We measured X25519MLKEM768. Cloudflare documents post-quantum key agreement for inbound TLS to its edge, including R2 public buckets, and does not name the S3 API endpoint | [Cloudflare PQC in products](https://developers.cloudflare.com/ssl/post-quantum-cryptography/pqc-cloudflare-products/) and our test |
| MinIO | X25519MLKEM768 since release RELEASE.2025-07-23T15-54-02Z, through the Go 1.24 default. Your build must be at least that new | [MinIO pull request 21435](https://github.com/minio/minio/pull/21435) |

- **CNSA-grade key exchange to the object store is not available yet.** On 3 December 2026 neither AWS S3 nor the R2 S3 endpoint accepted a handshake that offered only SecP384r1MLKEM1024. R2 also refused SecP256r1MLKEM768 and pure MLKEM1024. On 4 December 2026, in the v2.3.0 release QA on kind, a packet capture of the broker's own connections to R2 showed the ClientHello and ServerHello key share X25519MLKEM768, and OpenSSL 3.5.9 still got `handshake failure` from R2 for SecP384r1MLKEM1024 and MLKEM1024. For now the best on this hop is X25519MLKEM768.
- **Use `https://`.** A plain `http://` endpoint, common for a local MinIO, has no key exchange to protect.
- **Check which group you got.** For AWS, read `tlsDetails.keyExchange` in CloudTrail. For anything else, use [the check below](#check-the-group-yourself).

### Step 2: broker and in-cluster traffic

Four hops are plaintext today: client to broker, proxy to broker, broker to etcd, and the console. They need TLS first, and TLS needs certificates, so the cluster needs an internal certificate authority (CA).

Our proposal is that the Helm chart creates a small self-signed CA with cert-manager by default and issues one certificate per component. cert-manager renews them before they expire. Admins can replace the issuer with their own, for example a corporate CA, Vault or a cloud private CA. Clusters without cert-manager could use a CA built into the operator instead. This is a proposal. The Helm values do not exist yet.

Key exchange comes with TLS, because Go negotiates the hybrid group by default. The certificates can start classical and move to ML-DSA later, so this step can ship before post-quantum certificates are practical.

### Step 3: post-quantum certificates

Go 1.27 ships `crypto/mldsa` and supports ML-DSA certificates in `crypto/x509` and TLS 1.3 ([Go 1.27 release notes](https://go.dev/doc/go1.27)). It has no composite or hybrid certificates, only pure ML-DSA. cert-manager can issue ML-DSA in v1.22, which is still a pre-release, behind the `MLDSAPrivateKeys` feature gate, for its SelfSigned and CA issuers ([design](https://github.com/cert-manager/cert-manager/blob/master/design/20261007.mldsa-private-keys.md)).

Client support is the limit. Go 1.27 and OpenSSL 3.5 handle ML-DSA certificates in TLS 1.3. Java gets it in JDK 28, still in early access ([JDK 28 notes](https://jdk.java.net/28/release-notes)). We tried an ML-DSA server against JDK 21 and the handshake failed. So the plan for external listeners is two certificates side by side, one ML-DSA and one classical, each with its own CA, and each client gets the one it can verify. Internal hops, where you control every client, can be ML-DSA only. Keep the whole chain post-quantum. An ML-DSA certificate under an ECDSA CA can still be forged by anyone who breaks that CA's key.

## Roadmap

| Step | Status |
| --- | --- |
| Hybrid key exchange on the proxy Kafka and LFS HTTPS listeners, SQL pgwire and S3 or R2 | Shipped, v2.2.0 |
| Logs, metrics, weak-crypto warnings, `requirePQ`, `hybrid-cnsa` and `pq-strict`, downgrade guard, Go 1.27 build | Available in v2.3.0 |
| Document and verify the object store hop | Planned |
| TLS for proxy to broker, broker, etcd and console, with an internal CA | Proposed, design open |
| ML-DSA certificates, two-certificate external listeners | Proposed |
| Strict CNSA 2.0 profile (needs AES-256 enforcement) | Not started |

Dates are not promised. "Proposed" means we have not committed to it.

## Try it yourself

These steps need KafScale v2.3.0, a proxy with server TLS (see [the how-to](/howto/quantum-ready-encryption/) for certificates and Secrets) and OpenSSL 3.5 or newer. Output marked *expected output* shows what a v2.3.0 proxy should print. It comes from the code and from a Go 1.27 test server, not from a published v2.3.0 run.

### Check the group yourself

Offer only the hybrid group and print what was negotiated:

```bash
openssl s_client -connect kafka.example.org:9092 -servername kafka.example.org \
  -CAfile ca.crt -groups X25519MLKEM768 -tls1_3 </dev/null 2>&1 \
  | grep "Negotiated TLS1.3 group"
```

Expected output:

```text
Negotiated TLS1.3 group: X25519MLKEM768
```

The same command works against an object store, for example `s3.us-east-1.amazonaws.com:443` without `-CAfile`. For the SQL processor add `-starttls postgres`. If the line is missing, the handshake failed: run the command without `grep` to see the error.

A Go 1.27 version that also prints the certificate signature:

```go
package main

import (
	"crypto/tls"
	"crypto/x509"
	"flag"
	"fmt"
	"os"
)

func main() {
	addr := flag.String("addr", "", "host:port")
	name := flag.String("name", "", "server name to verify")
	caFile := flag.String("ca", "", "CA bundle in PEM format, empty for system roots")
	mode := flag.String("mode", "default", "default, classical, hybrid, cnsa or strict")
	flag.Parse()

	cfg := &tls.Config{ServerName: *name, MinVersion: tls.VersionTLS13}
	if *caFile != "" {
		pem, err := os.ReadFile(*caFile)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		cfg.RootCAs = x509.NewCertPool()
		cfg.RootCAs.AppendCertsFromPEM(pem)
	}
	switch *mode {
	case "classical":
		cfg.CurvePreferences = []tls.CurveID{tls.X25519, tls.CurveP256}
	case "hybrid":
		cfg.CurvePreferences = []tls.CurveID{tls.X25519MLKEM768}
	case "cnsa":
		cfg.CurvePreferences = []tls.CurveID{tls.SecP384r1MLKEM1024}
	case "strict":
		cfg.CurvePreferences = []tls.CurveID{tls.MLKEM1024}
	}

	conn, err := tls.Dial("tcp", *addr, cfg)
	if err != nil {
		fmt.Println("handshake failed:", err)
		os.Exit(1)
	}
	defer conn.Close()
	state := conn.ConnectionState()
	fmt.Println("tls version:", tls.VersionName(state.Version))
	fmt.Println("key exchange group:", state.CurveID)
	fmt.Println("server certificate signature:", state.PeerCertificates[0].SignatureAlgorithm)
}
```

Save it as `main.go`, run `go mod init groupcheck`, then `go run . -addr kafka.example.org:9092 -name kafka.example.org -ca ca.crt`. Against `s3.us-east-1.amazonaws.com:443` the default mode prints (measured on 3 December 2026):

```text
tls version: TLS 1.3
key exchange group: X25519MLKEM768
server certificate signature: SHA256-RSA
```

The last line is the point of this page. Key exchange is post-quantum, and the certificate signature is still classical.

### Require post-quantum and watch it work

1. Check the proxy logs and metrics for weak certificates and clients before you set a policy. The health port is 9094 by default and serves `/metrics`. Look for `msg="weak proxy TLS cryptography"` with `reason=classical_kex`, and do not raise the policy while `kafscale_proxy_tls_weak_total{reason="classical_kex"}` is still climbing, unless those clients are meant to be cut off. The exact strings and metric names are in [Logs and metrics](/kafka-authentication/#logs-and-metrics) and in Stage B of [Upgrading from v2.2.0 to v2.3.0](/upgrade/v2.2.0-to-v2.3.0/).

2. Set `proxy.tls.pq.requirePQ: true` in your Helm values, or `spec.proxy.tls.pq.requirePQ: true` on the cluster, then run `helm upgrade` or `kubectl apply`. The operator path also needs `operator.proxyTLSFloorGuard.enabled=true` if you want the floor guard. That enablement is one way. With the guard on, the operator applies a profile only when the proxy runs in its own namespace (`spec.lfsProxy.namespace`, annotated `kafscale.io/proxy-for`). A proxy in the cluster namespace, which is where every v2.2.0 proxy runs, stays without the profile and the cluster reports `ProxyNamespaceNotIsolated`. On an existing Helm install, apply the `KafscaleCluster` CRD first. The `ClusterProxyTLSFloor` CRD is installed by the hook Job:

   ```bash
   kubectl apply --server-side -f deploy/helm/kafscale/crds/kafscaleclusters.yaml
   ```

3. Connect with a classical-only client:

   ```bash
   openssl s_client -connect kafka.example.org:9092 -servername kafka.example.org \
     -CAfile ca.crt -groups X25519 -tls1_3 </dev/null 2>&1 | grep -E "alert|Negotiated"
   ```

   Expected output:

   ```text
   SSL alert number 40
   Negotiated TLS1.3 group: <NULL>
   ```

4. Read the counters from the proxy health port:

   ```bash
   kubectl -n kafscale port-forward \
     "$(kubectl -n kafscale get pod -l app.kubernetes.io/component=proxy -o name | head -n 1)" 9094:9094 &
   curl -s localhost:9094/metrics | grep kafscale_proxy_tls
   ```

   Expected output, with your own numbers:

   ```text
   kafscale_proxy_tls_handshakes_total{group="X25519MLKEM768"} 12
   kafscale_proxy_tls_rejected_total{reason="classical_fallback"} 1
   kafscale_proxy_tls_weak_total{reason="classical_cert"} 1
   ```

## Questions and answers

### Is KafScale quantum resistant?

Not fully yet. Since v2.3.0 the proxy logs, counts and can enforce post-quantum key exchange on its Kafka and LFS HTTPS listeners, and TLS listeners already negotiate hybrid X25519MLKEM768 by default. Certificates are still classical, and traffic between the proxy, brokers, etcd and the console is not encrypted yet. Being the first quantum resistant Kafka-compatible system is an aim, not a claim.

### Does KafScale support post-quantum TLS?

Yes, for key exchange. The KafScale proxy offers the hybrid group X25519MLKEM768 by default, and v2.3.0 adds the profiles hybrid-cnsa (SecP384r1MLKEM1024) and pq-strict (ML-KEM-1024 only). Certificates and signatures are classical, so identity is not post-quantum yet.

### How do I require post-quantum key exchange in KafScale?

Set KAFSCALE_PROXY_TLS_REQUIRE_PQ to true, or set a profile, with proxy.tls.pq.requirePQ and proxy.tls.pq.profile in Helm, or spec.proxy.tls.pq on a KafscaleCluster. The proxy then rejects clients that offer no accepted ML-KEM group, and it refuses to start if the policy cannot be met.

### What is the difference between hybrid-cnsa and pq-strict?

hybrid-cnsa accepts only SecP384r1MLKEM1024, a hybrid of P-384 and ML-KEM-1024. pq-strict accepts only pure ML-KEM-1024, with no classical part, and clients must offer it explicitly. Both require TLS 1.3. Neither enforces AES-256, because Go fixes the TLS 1.3 cipher suites, so the proxy counts AES-128 sessions as weak_suite.

### Can someone lower the post-quantum setting by accident?

Not with a normal edit. A downgrade needs allowDowngrade in the same change, and on Helm installs an admission policy and a ClusterProxyTLSFloor object block lowering the policy unless it is marked as allowed. A cluster administrator can still remove those policies.

## Related

- [How to run KafScale with quantum-ready encryption](/howto/quantum-ready-encryption/)
- [mTLS authentication](/kafka-authentication/)
- [Security](/security/)
- [Connect your S3](/s3-connection/)
- [How to run KafScale on Cloudflare R2](/howto/cloudflare-r2/)

## Sources

- [Go 1.27 release notes](https://go.dev/doc/go1.27) and [crypto/x509](https://pkg.go.dev/crypto/x509)
- [cert-manager ML-DSA design](https://github.com/cert-manager/cert-manager/blob/master/design/20261007.mldsa-private-keys.md) and [tracking issue 8929](https://github.com/cert-manager/cert-manager/issues/8929)
- [Using hybrid post-quantum TLS with Amazon S3](https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingEncryptionInTransit.PQ-TLS.html)
- [Cloudflare: PQC in Cloudflare products](https://developers.cloudflare.com/ssl/post-quantum-cryptography/pqc-cloudflare-products/)
- [MinIO: add support for X25519MLKEM768](https://github.com/minio/minio/pull/21435)
- [JEP 527: post-quantum hybrid key exchange for TLS 1.3](https://openjdk.org/jeps/527) and [JDK 28 early-access notes](https://jdk.java.net/28/release-notes)
- [Draft CNSA 2.0 TLS profile](https://datatracker.ietf.org/doc/html/draft-becker-cnsa2-tls-profile-06)
