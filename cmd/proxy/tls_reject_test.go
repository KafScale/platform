// Copyright 2025-2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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

package main

import (
	"context"
	"crypto/tls"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/pkg/authn"
)

type addrConn struct {
	net.Conn
	addr string
}

func (c addrConn) RemoteAddr() net.Addr {
	addr, _ := net.ResolveTCPAddr("tcp", c.addr)
	return addr
}

func TestKeyExchangeRejectionLogsOneWarn(t *testing.T) {
	clearProxyTLSEnv(t)
	p := newTestPKI(t)
	proxySecurityEnv(t, p)
	t.Setenv(authn.TLSGuardEnv, "true")
	t.Setenv(authn.TLSProfileEnv, authn.TLSProfileStrict)
	security, err := loadProxySecurity()
	if err != nil {
		t.Fatal(err)
	}
	logs := &lockedBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	if _, err := loadProxyTLSObserver(context.Background(), logger, security); err != nil {
		t.Fatal(err)
	}
	server := &proxy{logger: logger, security: security}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	dial := func(send func(net.Conn)) {
		done := make(chan struct{})
		go func() {
			defer close(done)
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			server.handleConnection(context.Background(), conn)
		}()
		conn, err := net.Dial("tcp", listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		send(conn)
		_ = conn.Close()
		<-done
	}
	var clientErr error
	dial(func(conn net.Conn) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		clientErr = tls.Client(conn, &tls.Config{RootCAs: p.roots, ServerName: "localhost", MinVersion: tls.VersionTLS13, CurvePreferences: []tls.CurveID{tls.X25519}}).HandshakeContext(ctx)
	})
	if clientErr == nil || !strings.Contains(clientErr.Error(), "handshake failure") {
		t.Fatal("the client must see handshake_failure", clientErr)
	}
	text := logs.snapshot().String()
	if strings.Contains(text, "client authentication failed") || strings.Contains(text, "tls: tls:") || strings.Count(text, "proxy TLS handshake rejected by the post-quantum policy") != 1 {
		t.Fatal("a policy rejection must log one WARN", text)
	}
	dial(func(conn net.Conn) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		clientErr = tls.Client(conn, &tls.Config{RootCAs: p.roots, ServerName: "localhost", MinVersion: tls.VersionTLS12, MaxVersion: tls.VersionTLS12}).HandshakeContext(ctx)
	})
	if clientErr == nil || !strings.Contains(clientErr.Error(), "protocol version") {
		t.Fatal("the TLS 1.2 client must see protocol_version", clientErr)
	}
	text = logs.snapshot().String()
	if strings.Contains(text, "client authentication failed") || strings.Count(text, "reason=old_tls") != 1 {
		t.Fatal("a TLS version rejection must log one WARN", text)
	}
	dial(func(conn net.Conn) { _, _ = conn.Write([]byte("not tls")) })
	if !strings.Contains(logs.snapshot().String(), "client authentication failed") {
		t.Fatal("other authentication failures must still be logged", logs.snapshot().String())
	}
}

func TestLFSHTTPErrorLogDropsPolicyRejections(t *testing.T) {
	logs := &lockedBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	observer := authn.NewTLSObserver(authn.PQPolicy{Profile: authn.TLSProfileStrict}, logger, tlsLogInterval, true)
	config := &tls.Config{}
	observer.Configure(config, authn.ListenerLFSHTTP)
	if _, err := config.GetConfigForClient(&tls.ClientHelloInfo{SupportedVersions: []uint16{tls.VersionTLS13}, SupportedCurves: []tls.CurveID{tls.X25519}, Conn: addrConn{addr: "192.0.2.7:5"}}); err != nil {
		t.Fatal("the rejection must be left to CurvePreferences", err)
	}
	errorLog := lfsHTTPErrorLog(observer, logger)
	errorLog.Print("http: TLS handshake error from 192.0.2.7:5: tls: no ECDHE curve supported by both client and server")
	if strings.Contains(logs.snapshot().String(), "lfs http connection error") {
		t.Fatal("a policy rejection was logged twice", logs.snapshot().String())
	}
	errorLog.Print("http: TLS handshake error from 192.0.2.7:5: EOF")
	errorLog.Print("http: superfluous response.WriteHeader call")
	if strings.Count(logs.snapshot().String(), "lfs http connection error") != 2 {
		t.Fatal("other HTTP errors must be logged", logs.snapshot().String())
	}
	lfsHTTPErrorLog(nil, logger).Print("http: TLS handshake error from 192.0.2.8:5: EOF")
	if strings.Count(logs.snapshot().String(), "lfs http connection error") != 3 {
		t.Fatal("errors without an observer must be logged", logs.snapshot().String())
	}
}

func TestLFSHTTPErrorLogNeverEchoesTheLine(t *testing.T) {
	logs := &lockedBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	errorLog := lfsHTTPErrorLog(nil, logger)
	errorLog.Print("http: TLS handshake error from 192.0.2.9:7: password=hunter2\nlevel=ERROR msg=forged\r\nAuthorization: Bearer s3cr3t")
	errorLog.Print("http: TLS handshake error from 192.0.2.9:7\nmsg=forged: EOF")
	errorLog.Print("http: TLS handshake error from not-an-address: EOF")
	errorLog.Print("http: panic serving 192.0.2.9:7: token=abc123\nmsg=forged")
	out := logs.snapshot().String()
	for _, leaked := range []string{"hunter2", "forged", "Bearer", "s3cr3t", "token", "abc123", "not-an-address", "panic"} {
		if strings.Contains(out, leaked) {
			t.Fatal("the raw error line was logged", leaked, out)
		}
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 4 || !strings.Contains(lines[0], "reason=tls_handshake remote_addr=192.0.2.9:7") || !strings.Contains(lines[1], `remote_addr=""`) || !strings.Contains(lines[2], `remote_addr=""`) || !strings.Contains(lines[3], "reason=other") {
		t.Fatal("each error must be one fixed line", out)
	}
}
