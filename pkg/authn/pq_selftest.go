// Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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

package authn

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"math/big"
	"net"
	"time"
)

const selfTestName = "kafscale-pq-self-test"

var (
	selfTestGenerateKey = func() (*ecdsa.PrivateKey, error) { return ecdsa.GenerateKey(elliptic.P384(), rand.Reader) }
	selfTestSign        = func(template, parent *x509.Certificate, pub, priv any) ([]byte, error) {
		return x509.CreateCertificate(rand.Reader, template, parent, pub, priv)
	}
	selfTestParse      = x509.ParseCertificate
	selfTestHandshaker = selfTestHandshake
)

func (p PQPolicy) SelfTest(ctx context.Context) error {
	if !p.Enforced() {
		return nil
	}
	cert, roots, err := selfTestCertificate()
	if err != nil {
		return err
	}
	server := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
	p.Apply(server)
	client := &tls.Config{RootCAs: roots, ServerName: selfTestName, MinVersion: tls.VersionTLS13, CurvePreferences: p.Groups()}
	state, err := selfTestHandshaker(ctx, server, client)
	if err != nil {
		return fmt.Errorf("post-quantum TLS self test failed: %w", err)
	}
	if !p.Accepts(state.CurveID) {
		return fmt.Errorf("post-quantum TLS self test negotiated %s, which the policy does not accept", GroupName(state.CurveID))
	}
	return nil
}

func selfTestCertificate() (tls.Certificate, *x509.CertPool, error) {
	key, err := selfTestGenerateKey()
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: selfTestName}, DNSNames: []string{selfTestName}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := selfTestSign(template, template, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	leaf, err := selfTestParse(der)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, roots, nil
}

func selfTestHandshake(ctx context.Context, server, client *tls.Config) (tls.ConnectionState, error) {
	ctx, cancel := context.WithTimeout(ctx, handshakeTimeout)
	defer cancel()
	serverConn, clientConn := net.Pipe()
	defer func() { _ = serverConn.Close() }()
	defer func() { _ = clientConn.Close() }()
	done := make(chan error, 1)
	go func() {
		done <- tls.Server(serverConn, server).HandshakeContext(ctx)
	}()
	secured := tls.Client(clientConn, client)
	clientErr := secured.HandshakeContext(ctx)
	if clientErr != nil {
		_ = clientConn.Close()
	}
	serverErr := <-done
	if err := errors.Join(clientErr, serverErr); err != nil {
		return tls.ConnectionState{}, err
	}
	return secured.ConnectionState(), nil
}
