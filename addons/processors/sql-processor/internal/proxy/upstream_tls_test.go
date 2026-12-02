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

package proxy

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"log"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgproto3/v2"

	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/config"
	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/pgwire"
)

const executorPassword = "executor-secret-for-test"

func executorCertificate(t *testing.T, host string) (tls.Certificate, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: host},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		DNSNames:              []string{host},
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	caFile := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, caFile
}

func tcpConnPair(t *testing.T) (net.Conn, net.Conn, error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = ln.Close() }()
	type accepted struct {
		conn net.Conn
		err  error
	}
	result := make(chan accepted, 1)
	go func() {
		conn, err := ln.Accept()
		result <- accepted{conn, err}
	}()
	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		return nil, nil, err
	}
	got := <-result
	if got.err != nil {
		_ = client.Close()
		return nil, nil, got.err
	}
	t.Cleanup(func() {
		_ = client.Close()
		_ = got.conn.Close()
	})
	return got.conn, client, nil
}

type tlsExecutor struct {
	sawTLS   chan bool
	password chan string
}

func startTLSExecutor(t *testing.T, cert tls.Certificate) (*tlsExecutor, func(context.Context, string) (net.Conn, error)) {
	t.Helper()
	exec := &tlsExecutor{sawTLS: make(chan bool, 1), password: make(chan string, 1)}
	serverTLS := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	dial := func(ctx context.Context, addr string) (net.Conn, error) {
		serverConn, clientConn, err := tcpConnPair(t)
		if err != nil {
			return nil, err
		}
		go func() {
			defer func() { _ = serverConn.Close() }()
			conn, backend, startup, err := pgwire.Startup(serverConn, serverTLS)
			if err != nil || startup == nil {
				return
			}
			_, isTLS := conn.(*tls.Conn)
			exec.sawTLS <- isTLS
			if !isTLS {
				_ = backend.Send(&pgproto3.ErrorResponse{Severity: "FATAL", Code: "28000", Message: "password authentication requires TLS"})
				return
			}
			_ = backend.Send(&pgproto3.AuthenticationCleartextPassword{})
			_ = backend.SetAuthType(pgproto3.AuthTypeCleartextPassword)
			msg, err := backend.Receive()
			if err != nil {
				return
			}
			p, ok := msg.(*pgproto3.PasswordMessage)
			if !ok || p.Password != executorPassword {
				_ = backend.Send(&pgproto3.ErrorResponse{Severity: "FATAL", Code: "28P01", Message: "password authentication failed"})
				return
			}
			exec.password <- p.Password
			_ = backend.Send(&pgproto3.AuthenticationOk{})
			_ = backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
			for {
				if _, err := backend.Receive(); err != nil {
					return
				}
			}
		}()
		return clientConn, nil
	}
	return exec, dial
}

func upstreamTLSServer(t *testing.T, upstream, caFile string) *Server {
	t.Helper()
	srv := New(config.ProxyConfig{Listen: ":0", Upstreams: []string{upstream}, UpstreamTLS: true, UpstreamCAFile: caFile}, log.New(io.Discard, "", 0))
	clientTLS, err := pgwire.LoadClientTLS(caFile)
	if err != nil {
		t.Fatal(err)
	}
	srv.upstreamTLS = clientTLS
	return srv
}

func TestProxyUpstreamTLSLoginWorksAgainstTLSExecutor(t *testing.T) {
	cert, caFile := executorCertificate(t, "executor.test")
	exec, dial := startTLSExecutor(t, cert)
	srv := upstreamTLSServer(t, "executor.test:5432", caFile)
	srv.dialer = dial
	client, frontend, done := startProxyConn(t, srv)
	if err := sendStartupMessage(client); err != nil {
		t.Fatal(err)
	}
	msg, err := frontend.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := msg.(*pgproto3.AuthenticationCleartextPassword); !ok {
		t.Fatalf("client got %T, want AuthenticationCleartextPassword", msg)
	}
	buf, err := (&pgproto3.PasswordMessage{Password: executorPassword}).Encode(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Write(buf); err != nil {
		t.Fatal(err)
	}
	if err := readUntilReady(frontend); err != nil {
		t.Fatalf("login through the proxy failed: %v", err)
	}
	if !<-exec.sawTLS {
		t.Fatal("the executor saw a connection without TLS")
	}
	if got := <-exec.password; got != executorPassword {
		t.Fatalf("executor got password %q", got)
	}
	buf, err = (&pgproto3.Terminate{}).Encode(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Write(buf); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("handleConn: %v", err)
	}
}

func TestProxyUpstreamTLSRefusesAnythingButS(t *testing.T) {
	_, caFile := executorCertificate(t, "executor.test")
	for name, answer := range map[string]byte{"N": 'N', "E": 'E'} {
		t.Run(name, func(t *testing.T) {
			srv := upstreamTLSServer(t, "executor.test:5432", caFile)
			leaked := make(chan int64, 1)
			srv.dialer = func(ctx context.Context, addr string) (net.Conn, error) {
				serverConn, clientConn := net.Pipe()
				go func() {
					defer func() { _ = serverConn.Close() }()
					request := make([]byte, 8)
					if _, err := io.ReadFull(serverConn, request); err != nil {
						leaked <- -1
						return
					}
					if _, err := serverConn.Write([]byte{answer}); err != nil {
						leaked <- -1
						return
					}
					n, _ := io.Copy(io.Discard, serverConn)
					leaked <- n
				}()
				return clientConn, nil
			}
			client, _, done := startProxyConn(t, srv)
			if err := sendStartupMessage(client); err != nil {
				t.Fatal(err)
			}
			err := <-done
			if err == nil || !strings.Contains(err.Error(), "refusing to continue without tls") {
				t.Fatalf("handleConn error = %v, want a refusal to continue without TLS", err)
			}
			if n := <-leaked; n != 0 {
				t.Fatalf("the proxy sent %d bytes to the executor after a %q answer", n, answer)
			}
		})
	}
}

func TestProxyUpstreamTLSRejectsAnUntrustedCertificate(t *testing.T) {
	cert, _ := executorCertificate(t, "executor.test")
	_, otherCA := executorCertificate(t, "executor.test")
	exec, dial := startTLSExecutor(t, cert)
	srv := upstreamTLSServer(t, "executor.test:5432", otherCA)
	srv.dialer = dial
	client, _, done := startProxyConn(t, srv)
	if err := sendStartupMessage(client); err != nil {
		t.Fatal(err)
	}
	err := <-done
	var verify *tls.CertificateVerificationError
	if !errors.As(err, &verify) {
		t.Fatalf("handleConn error = %v, want a certificate verification error", err)
	}
	select {
	case <-exec.password:
		t.Fatal("the executor received a password over an untrusted connection")
	default:
	}
}

func TestProxyUpstreamTLSChecksTheUpstreamHostName(t *testing.T) {
	cert, caFile := executorCertificate(t, "executor.test")
	_, dial := startTLSExecutor(t, cert)
	srv := upstreamTLSServer(t, "other.test:5432", caFile)
	srv.dialer = dial
	client, _, done := startProxyConn(t, srv)
	if err := sendStartupMessage(client); err != nil {
		t.Fatal(err)
	}
	err := <-done
	var verify *tls.CertificateVerificationError
	if !errors.As(err, &verify) {
		t.Fatalf("handleConn error = %v, want a certificate verification error for the host name", err)
	}
}

func TestProxyRunFailsWhenTheUpstreamCAIsUnusable(t *testing.T) {
	noPEM := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(noPEM, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, caFile := range map[string]string{
		"missing": filepath.Join(t.TempDir(), "absent.crt"),
		"no pem":  noPEM,
	} {
		t.Run(name, func(t *testing.T) {
			srv := New(config.ProxyConfig{Listen: "127.0.0.1:0", Upstreams: []string{"executor.test:5432"}, UpstreamTLS: true, UpstreamCAFile: caFile}, log.New(io.Discard, "", 0))
			err := srv.Run(context.Background())
			if err == nil || !strings.Contains(err.Error(), "proxy upstream tls") {
				t.Fatalf("Run error = %v, want a proxy upstream tls error", err)
			}
		})
	}
}
