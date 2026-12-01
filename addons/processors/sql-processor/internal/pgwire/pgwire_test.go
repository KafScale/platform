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

package pgwire

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgproto3/v2"
)

type startupResult struct {
	conn    net.Conn
	backend *pgproto3.Backend
	startup *pgproto3.StartupMessage
	err     error
}

func runStartup(t *testing.T, tlsConfig *tls.Config) (net.Conn, chan startupResult) {
	t.Helper()
	serverConn, clientConn := net.Pipe()
	t.Cleanup(func() {
		_ = serverConn.Close()
		_ = clientConn.Close()
	})
	done := make(chan startupResult, 1)
	go func() {
		conn, backend, startup, err := Startup(serverConn, tlsConfig)
		done <- startupResult{conn: conn, backend: backend, startup: startup, err: err}
	}()
	return clientConn, done
}

func send(t *testing.T, conn net.Conn, msg interface{ Encode([]byte) ([]byte, error) }) {
	t.Helper()
	buf, err := msg.Encode(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(buf); err != nil {
		t.Fatal(err)
	}
}

func readByte(t *testing.T, conn net.Conn) byte {
	t.Helper()
	reply := make([]byte, 1)
	if _, err := conn.Read(reply); err != nil {
		t.Fatal(err)
	}
	return reply[0]
}

func startupMessage() *pgproto3.StartupMessage {
	return &pgproto3.StartupMessage{ProtocolVersion: pgproto3.ProtocolVersionNumber, Parameters: map[string]string{"user": "test"}}
}

func TestStartupDeclinesSSLWithoutTLS(t *testing.T) {
	client, done := runStartup(t, nil)
	send(t, client, &pgproto3.SSLRequest{})
	if got := readByte(t, client); got != 'N' {
		t.Fatalf("SSLRequest reply = %q, want N", got)
	}
	send(t, client, &pgproto3.GSSEncRequest{})
	if got := readByte(t, client); got != 'N' {
		t.Fatalf("GSSEncRequest reply = %q, want N", got)
	}
	send(t, client, startupMessage())
	res := <-done
	if res.err != nil || res.startup == nil || res.startup.Parameters["user"] != "test" {
		t.Fatalf("startup = %+v err = %v", res.startup, res.err)
	}
}

func TestStartupCancelRequest(t *testing.T) {
	client, done := runStartup(t, nil)
	send(t, client, &pgproto3.CancelRequest{ProcessID: 1, SecretKey: 2})
	res := <-done
	if res.err != nil || res.startup != nil {
		t.Fatalf("startup = %+v err = %v", res.startup, res.err)
	}
}

func TestStartupUpgradesToTLS(t *testing.T) {
	certFile, keyFile := writeSelfSigned(t)
	tlsConfig, err := LoadTLS(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	client, done := runStartup(t, tlsConfig)
	send(t, client, &pgproto3.SSLRequest{})
	if got := readByte(t, client); got != 'S' {
		t.Fatalf("SSLRequest reply = %q, want S", got)
	}
	tlsClient := tls.Client(client, &tls.Config{InsecureSkipVerify: true})
	if err := tlsClient.Handshake(); err != nil {
		t.Fatalf("client handshake: %v", err)
	}
	send(t, tlsClient, startupMessage())
	res := <-done
	if res.err != nil || res.startup == nil {
		t.Fatalf("startup = %+v err = %v", res.startup, res.err)
	}
	if _, ok := res.conn.(*tls.Conn); !ok {
		t.Fatalf("conn = %T, want *tls.Conn", res.conn)
	}
}

func TestLoadTLS(t *testing.T) {
	if cfg, err := LoadTLS("", ""); cfg != nil || err != nil {
		t.Fatalf("no files: cfg=%v err=%v", cfg, err)
	}
	if _, err := LoadTLS("/only/cert", ""); err == nil {
		t.Fatal("cert without key must fail")
	}
	if _, err := LoadTLS(filepath.Join(t.TempDir(), "c"), filepath.Join(t.TempDir(), "k")); err == nil {
		t.Fatal("missing files must fail")
	}
}

func writeSelfSigned(t *testing.T) (string, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "kafsql-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile := filepath.Join(dir, "tls.crt")
	keyFile := filepath.Join(dir, "tls.key")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile
}

func TestLoadClientTLS(t *testing.T) {
	cfg, err := LoadClientTLS("")
	if err != nil || cfg.RootCAs != nil || cfg.MinVersion != tls.VersionTLS12 {
		t.Fatalf("no ca file: cfg=%+v err=%v", cfg, err)
	}
	if _, err := LoadClientTLS(filepath.Join(t.TempDir(), "absent.crt")); err == nil {
		t.Fatal("a missing ca file must fail")
	}
	junk := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(junk, []byte("junk"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadClientTLS(junk); err == nil {
		t.Fatal("a ca file without certificates must fail")
	}
	certFile, _ := writeSelfSigned(t)
	cfg, err = LoadClientTLS(certFile)
	if err != nil || cfg.RootCAs == nil || cfg.MinVersion != tls.VersionTLS12 {
		t.Fatalf("valid ca file: cfg=%+v err=%v", cfg, err)
	}
}
