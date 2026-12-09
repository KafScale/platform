---
layout: doc
title: "How to run KafScale with quantum-ready encryption"
description: "Turn on hybrid post-quantum key exchange on the KafScale proxy: certificates, Secrets, Helm and CRD settings, hybrid-cnsa and pq-strict, checks with OpenSSL and kcat, CA rotation and downgrades."
permalink: /howto/quantum-ready-encryption/
nav_title: Quantum-ready encryption
nav_order: 410
nav_group: How-to
schema:
  "@type": HowTo
  name: "How to run KafScale with quantum-ready encryption"
  about: "Hybrid post-quantum TLS key exchange on the KafScale proxy, a Kafka-compatible streaming platform"
  totalTime: PT30M
  step:
    - {"@type": HowToStep, name: "Create the certificates"}
    - {"@type": HowToStep, name: "Store them as Kubernetes Secrets"}
    - {"@type": HowToStep, name: "Install with the policy"}
    - {"@type": HowToStep, name: "Verify with OpenSSL and kcat"}
    - {"@type": HowToStep, name: "Check the metrics and the warnings"}
    - {"@type": HowToStep, name: "Rotate the CA and renew safely"}
    - {"@type": HowToStep, name: "Lower the policy on purpose"}
---

# How to run KafScale with quantum-ready encryption

This guide turns on what KafScale v2.3.0 offers today: hybrid post-quantum key exchange on the proxy, an optional guard that first observes weak clients and then refuses them, and metrics and warnings that show what every client negotiated. It takes about 30 minutes. For the background and the limits, read [Is KafScale quantum resistant?](/quantum-resistant/) first.

What you get, and what you do not:

- **Quantum-ready key exchange.** With the guard on, `hybrid-cnsa` observes: the proxy accepts every client and warns with its address. `pq-strict` then accepts only pure ML-KEM-1024 on TLS 1.3. Only guard on together with `pq-strict` rejects clients. With the guard never enabled, every profile only logs. Turning it off after strict enforcement retains the strict floor until an administrator explicitly lowers it (step 7).
- **Classical certificates.** This guide uses ECDSA P-384, the curve CNSA 2.0 style setups use for classical certificates. They are not post-quantum, so the proxy logs a `classical_cert` warning. That is expected. KafScale does not issue ML-DSA certificates, Java clients cannot verify them until JDK 28, and cert-manager can only issue them in a pre-release behind a feature gate.
- **No encryption inside the cluster yet.** Proxy to broker, etcd and the console stay plaintext. See [the roadmap](/quantum-resistant/#the-path-to-quantum-resistance).

Output marked *expected output* is what a v2.3.0 proxy prints. The group names, alert numbers and reasons were checked on the v2.3.0 on kind with OpenSSL 3.5.9. Log layout and counts depend on your setup.

## Before you start

- KafScale v2.3.0 and Kubernetes 1.30 or later. The admission policy that protects the floor needs 1.30.
- A KafScale cluster in the `kafscale` namespace with object storage, for example from the [R2 how-to](/howto/cloudflare-r2/) or the [quickstart](/quickstart/). This guide adds TLS and a policy to the proxy.
- OpenSSL 3.5 or newer on your machine. Older versions cannot offer ML-KEM groups. Check with `openssl version`.
- kcat built with OpenSSL 3.5 or newer for the kcat checks. Check with `kcat -V` and `ldd "$(command -v kcat)" | grep ssl`. A kcat linked to OpenSSL 3.4 or older cannot offer the groups.
- A DNS name for the proxy. This guide uses `kafka.example.org`.

## 1. Create the certificates

You need a CA, a server certificate for the proxy, and a client certificate for the mTLS user. The client certificate carries a URI SAN, which the proxy maps to a principal. See [mTLS authentication](/kafka-authentication/) for the rules.

Run this in an empty directory. `umask 077` keeps the keys private.

```bash
umask 077

openssl ecparam -name secp384r1 -genkey -noout -out ca.key
openssl req -new -x509 -key ca.key -sha384 -days 1825 \
  -subj "/CN=kafscale-pq-demo-ca" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign" \
  -out ca.crt

openssl ecparam -name secp384r1 -genkey -noout -out server.key
openssl req -new -key server.key -sha384 -subj "/CN=kafka.example.org" -out server.csr
printf 'subjectAltName=DNS:kafka.example.org\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nbasicConstraints=CA:FALSE\n' > server.ext
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -sha384 -days 90 -extfile server.ext -out server.crt

openssl ecparam -name secp384r1 -genkey -noout -out client.key
openssl req -new -key client.key -sha384 -subj "/CN=pq-demo-client" -out client.csr
printf 'subjectAltName=URI:spiffe://example.org/services/pq-demo\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=clientAuth\nbasicConstraints=CA:FALSE\n' > client.ext
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -sha384 -days 90 -extfile client.ext -out client.crt

openssl verify -CAfile ca.crt server.crt client.crt
```

Expected output:

```text
server.crt: OK
client.crt: OK
```

The server and client certificates last 90 days on purpose. Short lifetimes are fine as long as you renew early, see [step 6](#6-rotate-the-ca-and-renew-safely).

### Alternative: cert-manager with a self-signed issuer

If cert-manager runs in your cluster, let it create the CA and the certificates. Save this as `pq-pki.yaml`:

```yaml
apiVersion: cert-manager.io/v1
kind: Issuer
metadata:
  name: kafscale-selfsigned
  namespace: kafscale
spec:
  selfSigned: {}
---
apiVersion: cert-manager.io/v1
kind: Certificate
metadata:
  name: kafscale-pq-demo-ca
  namespace: kafscale
spec:
  isCA: true
  commonName: kafscale-pq-demo-ca
  secretName: kafscale-pq-demo-ca
  duration: 43800h
  privateKey:
    algorithm: ECDSA
    size: 384
  issuerRef:
    name: kafscale-selfsigned
    kind: Issuer
---
apiVersion: cert-manager.io/v1
kind: Issuer
metadata:
  name: kafscale-pq-demo
  namespace: kafscale
spec:
  ca:
    secretName: kafscale-pq-demo-ca
---
apiVersion: cert-manager.io/v1
kind: Certificate
metadata:
  name: kafka-proxy-cert
  namespace: kafscale
spec:
  secretName: kafka-proxy-cert
  commonName: kafka.example.org
  dnsNames:
    - kafka.example.org
  usages:
    - digital signature
    - server auth
  duration: 2160h
  renewBefore: 720h
  privateKey:
    algorithm: ECDSA
    size: 384
  issuerRef:
    name: kafscale-pq-demo
    kind: Issuer
---
apiVersion: cert-manager.io/v1
kind: Certificate
metadata:
  name: pq-demo-client
  namespace: kafscale
spec:
  secretName: pq-demo-client
  commonName: pq-demo-client
  uris:
    - spiffe://example.org/services/pq-demo
  usages:
    - digital signature
    - client auth
  duration: 2160h
  renewBefore: 720h
  privateKey:
    algorithm: ECDSA
    size: 384
  issuerRef:
    name: kafscale-pq-demo
    kind: Issuer
```

```bash
kubectl apply -f pq-pki.yaml
kubectl -n kafscale wait certificate/kafka-proxy-cert certificate/pq-demo-client --for=condition=Ready --timeout=120s
```

Expected output:

```text
certificate.cert-manager.io/kafka-proxy-cert condition met
certificate.cert-manager.io/pq-demo-client condition met
```

Write the files that the next step needs. This puts private keys in the current directory, so keep `umask 077`:

```bash
umask 077
kubectl -n kafscale get secret kafka-proxy-cert -o jsonpath='{.data.tls\.crt}' | base64 -d > server.crt
kubectl -n kafscale get secret kafka-proxy-cert -o jsonpath='{.data.tls\.key}' | base64 -d > server.key
kubectl -n kafscale get secret kafka-proxy-cert -o jsonpath='{.data.ca\.crt}' | base64 -d > ca.crt
kubectl -n kafscale get secret pq-demo-client -o jsonpath='{.data.tls\.crt}' | base64 -d > client.crt
kubectl -n kafscale get secret pq-demo-client -o jsonpath='{.data.tls\.key}' | base64 -d > client.key
```

There is a limit. The proxy reads `principals.json` from the same Secret as its certificate, and cert-manager cannot add that key. So you build `kafka-proxy-tls` from the issued files in the next step, and a renewal reaches the proxy only when you run that step again. Closing this gap is part of the internal CA work on [the roadmap](/quantum-resistant/#step-2-broker-and-in-cluster-traffic).

## 2. Store them as Kubernetes Secrets

The proxy needs three Secrets, as described in [mTLS authentication](/kafka-authentication/). First the two small files that map the client and allow it to use one topic:

```bash
cat > principals.json <<'JSON'
{"spiffe://example.org/services/pq-demo": "pq-demo"}
JSON

cat > acl.json <<'JSON'
{
  "default_policy": "deny",
  "principals": [
    {
      "name": "pq-demo",
      "allow": [
        {"action": "produce", "resource": "topic", "name": "pq-demo"},
        {"action": "fetch", "resource": "topic", "name": "pq-demo"}
      ]
    }
  ]
}
JSON
```

Then the Secrets. The key never appears on a command line, only the file names do:

```bash
kubectl create namespace kafscale --dry-run=client -o yaml | kubectl apply -f -

kubectl -n kafscale create secret generic kafka-proxy-tls \
  --from-file=tls.crt=server.crt \
  --from-file=tls.key=server.key \
  --from-file=ca.crt=ca.crt \
  --from-file=principals.json=principals.json

openssl rand -out identity-key 32
kubectl -n kafscale create secret generic kafka-proxy-identity --from-file=key=identity-key

kubectl -n kafscale create secret generic kafka-acl --from-file=acl.json=acl.json
rm identity-key
```

Expected output:

```text
secret/kafka-proxy-tls created
secret/kafka-proxy-identity created
secret/kafka-acl created
```

Keep `client.crt` and `client.key` on the machine that runs the client. Store `ca.key` offline, or delete it if you use the cert-manager path. Anyone with the CA key can mint client certificates.

## 3. Install with the policy

On an existing install, apply the `KafscaleCluster` CRD first. Helm does not upgrade CRDs from `crds/`. Without that apply, the API server drops `spec.proxy.tls.pq`. The `ClusterProxyTLSFloor` CRD is installed by a Helm hook Job when you set a `proxy.tls.pq` policy, or when you enable the operator guard. You do not apply that CRD by hand.

The guard is off by default (`operator.proxyTLSFloorGuard.enabled=false`). Enabling it is a one-way move to 2.3.0 with quantum resistant proxy key exchange. Turning the flag off later leaves the cluster on 2.3.0 with the extra security in place. See [Upgrading from v2.2.0 to v2.3.0](/upgrade/v2.2.0-to-v2.3.0/).

Before you raise a policy, check the proxy logs and metrics for weak certificates and clients, as in [step 5](#5-check-the-metrics-and-the-warnings). Do not raise the policy while `kafscale_proxy_tls_weak_total{reason="classical_kex"}` is still climbing, unless those clients are meant to be cut off.

If the proxy runs in a dedicated namespace, that Namespace needs the administrator annotation `kafscale.io/proxy-for`. Services that set `spec.externalIPs` need the Namespace label `kafscale.io/allow-external-ips: "true"`, or you must remove the field, once a floor is active.

```bash
git clone --branch v2.3.0 --depth 1 https://github.com/KafScale/platform.git kafscale
kubectl apply --server-side -f kafscale/deploy/helm/kafscale/crds/kafscaleclusters.yaml
```

Add this to your Helm values, for example `values-pq.yaml`, next to the operator and etcd settings you already have:

```yaml
proxy:
  enabled: true
  replicaCount: 2
  etcdEndpoints:
    - http://kafscale-etcd-client.kafscale.svc.cluster.local:2379
  advertisedHost: kafka.example.org
  advertisedPort: 9092
  security:
    tlsSecretRef: kafka-proxy-tls
    identitySecretRef: kafka-proxy-identity
    aclSecretRef: kafka-acl
```

Point the cluster at the same identity and ACL Secrets, and let the Helm proxy reach the brokers. Add this to the `KafscaleCluster` spec and apply it:

```yaml
spec:
  security:
    identitySecretRef: kafka-proxy-identity
    aclSecretRef: kafka-acl
    proxyPodSelector:
      app.kubernetes.io/component: proxy
      app.kubernetes.io/instance: kafscale
```

Raise the policy in steps. Each step is stricter than the one before, so none of them needs `allowDowngrade`. Enabling the guard is a one-way move. These steps are not the Stage A and Stage B of the [2.2 to 2.3 upgrade guide](/upgrade/v2.2.0-to-v2.3.0/), but Stage B is where the guard is enabled for an operator-managed proxy.

**Watch first, guard on, no policy.** Enable the guard so the later steps can reject clients:

```bash
helm upgrade --install kafscale kafscale/deploy/helm/kafscale -n kafscale -f values-pq.yaml \
  --set operator.proxyTLSFloorGuard.enabled=true
```

Let your real clients connect for a while, then look at the handshake counters and the weak-TLS warnings in [step 5](#5-check-the-metrics-and-the-warnings). If a classical group such as `X25519` shows up, or `kafscale_proxy_tls_weak_total{reason="classical_kex"}` is still climbing, find that client and upgrade it before you go on.

**hybrid-cnsa, observe.** Prefers SecP384r1MLKEM1024, accepts every client and warns with the client address. Go 1.26 and later clients offer SecP384r1MLKEM1024 by default. OpenSSL and Java clients need it set explicitly.

```bash
helm upgrade kafscale kafscale/deploy/helm/kafscale -n kafscale -f values-pq.yaml \
  --set operator.proxyTLSFloorGuard.enabled=true \
  --set proxy.tls.pq.requirePQ=true \
  --set proxy.tls.pq.profile=hybrid-cnsa
```

Read the weak-client list (the Guard tab in the console shows IP, certificate subject, listener, reason, offered groups, count and proxy) and the warnings, and fix every client whose reason is `not_strict_ready`. Include clients that connect rarely.

**pq-strict, reject.** Accepts only pure ML-KEM-1024 on TLS 1.3. Clients must offer it by itself. Java clients cannot yet. Only with the guard on does this reject weak clients.

```bash
helm upgrade kafscale kafscale/deploy/helm/kafscale -n kafscale -f values-pq.yaml \
  --set operator.proxyTLSFloorGuard.enabled=true \
  --set proxy.tls.pq.requirePQ=true \
  --set proxy.tls.pq.profile=pq-strict
```

Put the final values in `values-pq.yaml` afterwards, so the next `helm upgrade` does not reset them:

```yaml
operator:
  proxyTLSFloorGuard:
    enabled: true
proxy:
  tls:
    pq:
      requirePQ: true
      profile: pq-strict
```

**Operator-managed proxy.** If the operator runs your proxy, set the same fields on the cluster instead, and enable the guard in the Helm values of the operator. The proxy must run in its own namespace. They need `spec.security.tlsSecretRef`:

```yaml
spec:
  security:
    tlsSecretRef: kafka-proxy-tls
    identitySecretRef: kafka-proxy-identity
    aclSecretRef: kafka-acl
  proxy:
    tls:
      pq:
        requirePQ: true
        profile: hybrid-cnsa
```

Setting a profile also turns on TLS for an enabled LFS HTTP listener. LFS clients must switch to `https://` and trust the CA of your server certificate.

Last, create the topic the client will use:

```bash
cat <<'EOF' | kubectl apply -n kafscale -f -
apiVersion: kafscale.io/v1
kind: KafscaleTopic
metadata:
  name: pq-demo
spec:
  clusterRef: kafscale
  partitions: 3
EOF
```

If the proxy does not start, see [Troubleshooting](#troubleshooting). It refuses to start when a policy has no TLS certificate, when the value is not valid, or when its self-test cannot meet the policy. That is by design.

## 4. Verify with OpenSSL and kcat

### OpenSSL 3.5

Use the client certificate so the mTLS handshake can finish. Under `hybrid-cnsa`, offer SecP384r1MLKEM1024:

```bash
openssl s_client -connect kafka.example.org:9092 -servername kafka.example.org \
  -CAfile ca.crt -cert client.crt -key client.key \
  -groups SecP384r1MLKEM1024 -tls1_3 </dev/null 2>&1 \
  | grep -E "Negotiated TLS1.3 group|Peer signature type|Verification"
```

Expected output:

```text
Peer signature type: ecdsa_secp384r1_sha384
Negotiated TLS1.3 group: SecP384r1MLKEM1024
Verification: OK
```

Under `hybrid-cnsa` a classical TLS 1.3 client such as `-groups X25519` is accepted too. The proxy warns with its address (`classical_kex`, `not_strict_ready`). A TLS 1.2 client (`-tls1_2`) is refused with `SSL alert number 70` (`protocol_version`) and listed with the reason `old_tls`.

With guard-on `pq-strict`, only `-groups MLKEM1024` succeeds and prints `Negotiated TLS1.3 group: MLKEM1024`. Try the groups the policy must refuse. Each should fail with a handshake alert:

```bash
for g in X25519 X25519MLKEM768 SecP384r1MLKEM1024; do
  echo "== $g"
  openssl s_client -connect kafka.example.org:9092 -servername kafka.example.org \
    -CAfile ca.crt -cert client.crt -key client.key \
    -groups "$g" -tls1_3 </dev/null 2>&1 | grep -E "alert|Negotiated TLS1.3 group"
done
```

Expected output with `pq-strict`:

```text
== X25519
SSL alert number 40
Negotiated TLS1.3 group: <NULL>
== X25519MLKEM768
SSL alert number 40
Negotiated TLS1.3 group: <NULL>
== SecP384r1MLKEM1024
SSL alert number 40
Negotiated TLS1.3 group: <NULL>
```

We saw this on the KafScale v2.3.0 on kind with OpenSSL 3.5.9 and P-384 certificates made as in step 1: under `pq-strict` only MLKEM1024 connected, and every other group got `SSL alert number 40` (`handshake_failure`). Right after a rollout, the first connection can fail with `connection refused` until the new proxy Pods are ready. Wait and retry.

### kcat

kcat passes the group list to OpenSSL with `ssl.curves.list`. Use a config file, as described in [kcat with KafScale](/kafka-tools/kcat/#connect-with-mtls), and keep it private:

```bash
umask 077
cat > kcat-pq.conf <<'CONF'
bootstrap.servers=kafka.example.org:9092
security.protocol=ssl
ssl.ca.location=ca.crt
ssl.certificate.location=client.crt
ssl.key.location=client.key
ssl.curves.list=MLKEM1024
CONF
```

```bash
kcat -F kcat-pq.conf -L -t pq-demo
echo 'quantum-ready' | kcat -F kcat-pq.conf -P -t pq-demo -k k1
kcat -F kcat-pq.conf -C -t pq-demo -o beginning -e -q -f '%p %o %k %s\n'
```

Expected output:

```text
Metadata for pq-demo (from broker -1: ssl://kafka.example.org:9092/bootstrap):
 1 brokers:
  broker 0 at kafka.example.org:9092 (controller)
 1 topics:
  topic "pq-demo" with 3 partitions:
    partition 0, leader 0, replicas: 0, isrs: 0
    partition 1, leader 0, replicas: 0, isrs: 0
    partition 2, leader 0, replicas: 0, isrs: 0
0 0 k1 quantum-ready
```

This config is for `pq-strict`. Under `hybrid-cnsa`, use `SecP384r1MLKEM1024`. Now change `ssl.curves.list` to `X25519` and run `kcat -F kcat-pq.conf -L` again. Under `pq-strict` it must fail:

```text
% ERROR: Failed to acquire metadata: Local: Broker transport failure
```

With `-X debug=broker`, kcat shows `SSL handshake failed: ... alert handshake failure`. Under `hybrid-cnsa` the `X25519` client is accepted. If your kcat uses an OpenSSL older than 3.5, it rejects these group names.

## 5. Check the metrics and the warnings

Port-forward to the proxy health port and read the counters:

```bash
kubectl -n kafscale port-forward \
  "$(kubectl -n kafscale get pod -l app.kubernetes.io/component=proxy -o name | head -n 1)" 9094:9094 &
curl -s localhost:9094/metrics | grep kafscale_proxy_tls
```

Expected output under `pq-strict`, with your own numbers:

```text
kafscale_proxy_tls_handshakes_total{group="MLKEM1024"} 5
kafscale_proxy_tls_rejected_total{reason="classical_fallback"} 3
kafscale_proxy_tls_rejected_total{reason="profile_mismatch"} 2
kafscale_proxy_tls_rejected_total{reason="old_tls"} 1
kafscale_proxy_tls_weak_total{reason="classical_cert"} 5
kafscale_proxy_tls_weak_total{reason="weak_suite"} 5
```

What each line tells you:

- `handshakes_total` by `group` is the inventory. Under `pq-strict`, only `MLKEM1024` should appear.
- `rejected_total{reason="classical_fallback"}` counts clients that offered no ML-KEM group. `profile_mismatch` counts clients that offered ML-KEM groups, but not ML-KEM-1024. `old_tls` counts TLS 1.2 clients. A steady count means a client still needs an upgrade. Under `hybrid-cnsa`, only `old_tls` is counted here. The other clients are accepted and show up in `weak_total`.
- `weak_total{reason="classical_kex"}` and `weak_total{reason="not_strict_ready"}` count accepted clients that `pq-strict` would reject. Fix those clients before you switch.
- `weak_total{reason="classical_cert"}` rises because the certificates are classical. Expect it until post-quantum certificates exist.
- `weak_total{reason="weak_suite"}` counts sessions that used `TLS_AES_128_GCM_SHA256`. Go cannot make the proxy refuse AES-128, so the proxy counts it instead.

The logs show the same events:

```bash
kubectl -n kafscale logs -l app.kubernetes.io/component=proxy --tail=200 \
  | grep -E "key exchange policy|negotiated_group|weak proxy TLS|rejected by"
```

Expected output. The exact layout depends on your log format. The field names come from the code:

```text
msg="proxy TLS key exchange policy" profile=pq-strict require_pq=true rejecting=true groups=[MLKEM1024]
msg="proxy TLS handshake" listener=kafka negotiated_group=MLKEM1024 pq=true tls_version="TLS 1.3" cipher_suite=TLS_AES_128_GCM_SHA256
msg="weak proxy TLS cryptography" listener=kafka reason=weak_suite
msg="weak proxy TLS cryptography" listener=kafka reason=classical_cert role=server detail="the leaf certificate key is not ML-DSA"
msg="proxy TLS handshake rejected by the post-quantum policy" listener=kafka reason=classical_fallback remote_addr=172.18.0.2:43642 client_groups=[X25519] profile=pq-strict require_pq=true
```

A rejected handshake logs only that one line. There is no separate `client authentication failed` line for it. A client refused for TLS 1.2 logs `proxy TLS handshake rejected by the listener TLS version requirement` with `reason=old_tls`.

Under `hybrid-cnsa`, an accepted weak client logs `weak proxy TLS cryptography` with its `remote_addr`. Handshake, rejection and most warning lines are rate limited to one per minute for each listener and reason, and accepted weak sessions are also limited to 64 per reason per minute, with a `suppressed` count. Use the counters for numbers, not the logs.

## 6. Rotate the CA and renew safely

With guard-on `pq-strict` there is no fallback. A certificate or key that is invalid, expired or replaced without an overlap stops new handshakes for every client on that listener. Your data in S3 stays safe and clients reconnect once it is fixed, but it is an outage you can avoid.

### Rotate the CA with an overlap

Do it in this order, and never remove the old CA before every certificate has moved.

1. Create the new CA with a different common name:

   ```bash
   umask 077
   openssl ecparam -name secp384r1 -genkey -noout -out ca2.key
   openssl req -new -x509 -key ca2.key -sha384 -days 1825 \
     -subj "/CN=kafscale-pq-demo-ca-2" \
     -addext "basicConstraints=critical,CA:TRUE" \
     -addext "keyUsage=critical,keyCertSign,cRLSign" \
     -out ca2.crt
   cat ca.crt ca2.crt > ca-bundle.crt
   ```

2. Make the proxy trust both CAs. Update `kafka-proxy-tls` with the bundle as `ca.crt`, and keep the old server certificate for now:

   ```bash
   kubectl -n kafscale create secret generic kafka-proxy-tls \
     --from-file=tls.crt=server.crt \
     --from-file=tls.key=server.key \
     --from-file=ca.crt=ca-bundle.crt \
     --from-file=principals.json=principals.json \
     --dry-run=client -o yaml | kubectl apply -f -
   ```

   The proxy reloads certificates and CAs for each new connection. Kubernetes can take about a minute to project the changed Secret into the pod.

3. Issue new server and client certificates from the new CA, as in step 1 with `-CA ca2.crt -CAkey ca2.key`. Give your clients the bundle as their trusted CA, then move them to the new client certificate.
4. Put the new server certificate and key into `kafka-proxy-tls`, with the bundle still as `ca.crt`.
5. Run the OpenSSL command from step 4 with the old and the new client certificate. Both must still work. Check that `kafscale_proxy_tls_rejected_total` stays flat.
6. Only when no client uses the old CA, update `kafka-proxy-tls` again with `ca2.crt` alone as `ca.crt`.

### Renew well before expiry

- Renew when a third of the lifetime is left. That is the cert-manager default, and it is a sound rule for hand-made certificates too. For 90-day certificates, renew at day 60.
- Check a file from a script or a cron job. This exits with a non-zero status when the certificate expires in the next 30 days:

  ```bash
  openssl x509 -checkend 2592000 -noout -in server.crt
  ```

  Expected output when the certificate is close to expiry:

  ```text
  Certificate will expire
  ```

### Alert before it breaks

If you use cert-manager and the Prometheus Operator, alert on cert-manager's expiry metric, and on rejections at the proxy:

```yaml
apiVersion: monitoring.coreos.com/v1
kind: PrometheusRule
metadata:
  name: kafscale-pq-tls
  namespace: kafscale
spec:
  groups:
    - name: kafscale-pq-tls
      rules:
        - alert: KafScaleCertificateExpiresSoon
          expr: certmanager_certificate_expiration_timestamp_seconds{namespace="kafscale"} - time() < 21 * 24 * 3600
          for: 1h
        - alert: KafScaleTLSRejections
          expr: increase(kafscale_proxy_tls_rejected_total[15m]) > 0
          for: 15m
```

## 7. Lower the policy on purpose

A policy is a floor, and lowering it takes a deliberate step. With the guard on, only a cluster administrator may lower the policy of a KafscaleCluster or set `allowDowngrade`. The same rule holds after you turn the guard setting off, as long as a strict policy is retained. Use this to move from `pq-strict` to `hybrid-cnsa`, or to drop `requirePQ`, as a consented downgrade of the TLS requirement. This is not a removal of the guard and not a rollback to 2.2. Enabling the guard is a one-way move. Turning `operator.proxyTLSFloorGuard.enabled` off leaves the cluster on 2.3.0, and the admission policies and TLS floors of an operator-managed proxy stay. KafScale does not offer a way to turn the policy off completely as a normal step. If support asks you to remove the objects, use the [support appendix](/upgrade/v2.2.0-to-v2.3.0/#appendix-removing-the-guard-objects-support-only).

### Operator-managed proxy: lower a retained strict policy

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

Without `allowDowngrade`, the API server rejects the lowering patch. With it,
the operator applies the change and emits a `ProxyTLSDowngrade` Warning Event:

```sh
kubectl -n NAMESPACE get events --field-selector reason=ProxyTLSDowngrade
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

**Standalone Helm proxy.** This takes two steps by two kinds of user. The floor is a cluster scoped `ClusterProxyTLSFloor`, created by the hook Job. First, someone who can write `ClusterProxyTLSFloor` objects, normally a cluster administrator, marks the floor as allowed to move down:

```bash
kubectl get clusterproxytlsfloors -l app.kubernetes.io/instance=kafscale,app.kubernetes.io/component=proxy-tls-floor
kubectl annotate clusterproxytlsfloor <floor-name> kafscale.io/pq-allow-downgrade=true
```

Then the release owner runs the upgrade with `allowDowngrade`:

```bash
helm upgrade kafscale kafscale/deploy/helm/kafscale -n kafscale -f values-pq.yaml \
  --set proxy.tls.pq.requirePQ=true \
  --set proxy.tls.pq.profile=hybrid-cnsa \
  --set proxy.tls.pq.allowDowngrade=true
```

Without the first step, the API server denies the Deployment update, even when `allowDowngrade` is set. After the change, close both doors:

```bash
kubectl annotate clusterproxytlsfloor <floor-name> kafscale.io/pq-allow-downgrade-
helm upgrade kafscale kafscale/deploy/helm/kafscale -n kafscale -f values-pq.yaml \
  --set proxy.tls.pq.requirePQ=true \
  --set proxy.tls.pq.profile=hybrid-cnsa
```

Things to know before you rely on this:

- A cluster administrator can still delete the policies or their bindings. Restrict who may change `admissionregistration.k8s.io` objects. The operator guard is off by default. Enabling `operator.proxyTLSFloorGuard.enabled` needs Kubernetes 1.30 or later, and it is a one-way move.
- `helm rollback` to a revision that had `allowDowngrade=true` applies that downgrade again.
- Someone who can create Pods or edit the Service in the namespace can put an unguarded workload behind the proxy.
- The details and the Kubernetes issues behind them are in [the downgrade section](/quantum-resistant/#downgrades-and-who-can-make-one) and in [mTLS authentication](/kafka-authentication/#post-quantum-key-exchange).

## Troubleshooting

| Symptom | Check |
| --- | --- |
| `pq-strict` is set but weak clients still connect | The guard is off. Only guard on together with `pq-strict` rejects. Set `operator.proxyTLSFloorGuard.enabled=true` and check the log line `proxy TLS key exchange policy` for `rejecting=true` |
| A TLS 1.2 client cannot connect | The Kafka listener requires TLS 1.3 in every mode. The client is listed with the reason `old_tls` |
| The proxy pod exits at startup | Read its log. It refuses to start for an unknown profile (`cnsa2` is reserved and not accepted), for `requirePQ` or a profile with no `tlsSecretRef` certificate, and when the startup self-test cannot meet the policy, for example with `GODEBUG=tlsmlkem=0` |
| `helm upgrade` fails when a policy is set | Apply the `KafscaleCluster` CRD first. The `ClusterProxyTLSFloor` CRD is installed by the hook Job, on Kubernetes 1.30 or later |
| Every client is rejected after a stage | A client offers no accepted group. Read `rejected_total` and the `client_groups` field in the log. Go back one step, upgrade the client, then try again |
| OpenSSL or kcat rejects the group name | The client's OpenSSL is older than 3.5. Check `openssl version` and `ldd "$(command -v kcat)"` |
| Java clients cannot connect with `pq-strict` | JEP 527 lists hybrid groups only. Stay on `hybrid-cnsa`, which accepts them and warns, or use another client |
| `classical_cert` warnings | Expected. The certificates are classical |
| A Helm downgrade is denied | The floor was not annotated first. See step 7 |
| A KafscaleCluster downgrade is denied | Only a cluster administrator may lower the policy or set `allowDowngrade`, and the operator must have seen `allowDowngrade: false` first. See step 7 |

## Clean up

Delete the local key material and the demo objects when you are done:

```bash
shred -u ca.key ca2.key server.key client.key identity-key 2>/dev/null
rm -f kcat-pq.conf principals.json acl.json
kubectl -n kafscale delete secret kafka-proxy-tls kafka-proxy-identity kafka-acl
kubectl -n kafscale delete kafscaletopic pq-demo
```

## Related

- [Is KafScale quantum resistant?](/quantum-resistant/)
- [mTLS authentication](/kafka-authentication/)
- [How to work with kcat and KafScale](/kafka-tools/kcat/)
- [How to run KafScale on Cloudflare R2](/howto/cloudflare-r2/)
