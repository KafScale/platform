// Copyright 2025, 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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
	"crypto/tls"
	"errors"
	"io"
	"log"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgproto3/v2"

	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/config"
	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/pgwire"
	kafsql "github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/sql"
)

func TestHandleConnAllowsQuery(t *testing.T) {
	srv := New(config.ProxyConfig{
		Listen:    ":0",
		Upstreams: []string{"upstream"},
		ACL: config.ProxyACLConfig{
			Allow: []string{"orders"},
		},
	}, log.New(io.Discard, "", 0))
	upstreamConn := startPipeUpstream(t)
	srv.dialer = func(ctx context.Context, addr string) (net.Conn, error) {
		return upstreamConn, nil
	}

	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.handleConn(context.Background(), serverConn)
	}()

	frontend := pgproto3.NewFrontend(pgproto3.NewChunkReader(clientConn), clientConn)
	if err := sendStartupMessage(clientConn); err != nil {
		t.Fatalf("send startup: %v", err)
	}
	if err := readUntilReady(frontend); err != nil {
		t.Fatalf("startup response: %v", err)
	}

	if err := frontend.Send(&pgproto3.Query{String: "SELECT * FROM orders LAST 1h;"}); err != nil {
		t.Fatalf("send query: %v", err)
	}
	tag, err := readCommandTag(frontend)
	if err != nil {
		t.Fatalf("read tag: %v", err)
	}
	if tag == "" {
		t.Fatalf("expected command tag")
	}
	if err := readUntilReady(frontend); err != nil {
		t.Fatalf("ready after command: %v", err)
	}

	_ = frontend.Send(&pgproto3.Terminate{})
	if err := <-errCh; err != nil && err != io.EOF {
		t.Fatalf("handle conn: %v", err)
	}
}

func TestHandleConnRejectsExtendedProtocol(t *testing.T) {
	srv := New(config.ProxyConfig{
		Listen:    ":0",
		Upstreams: []string{"upstream"},
	}, log.New(io.Discard, "", 0))
	upstreamConn := startPipeUpstream(t)
	srv.dialer = func(ctx context.Context, addr string) (net.Conn, error) {
		return upstreamConn, nil
	}

	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.handleConn(context.Background(), serverConn)
	}()

	frontend := pgproto3.NewFrontend(pgproto3.NewChunkReader(clientConn), clientConn)
	if err := sendStartupMessage(clientConn); err != nil {
		t.Fatalf("send startup: %v", err)
	}
	if err := readUntilReady(frontend); err != nil {
		t.Fatalf("startup response: %v", err)
	}

	if err := frontend.Send(&pgproto3.Parse{Name: "stmt", Query: "SELECT 1;"}); err != nil {
		t.Fatalf("send parse: %v", err)
	}
	errResp, err := readError(frontend)
	if err != nil {
		t.Fatalf("read error: %v", err)
	}
	if errResp == "" {
		t.Fatalf("expected error response")
	}
	if err := readUntilReady(frontend); err != nil {
		t.Fatalf("ready after error: %v", err)
	}

	_ = frontend.Send(&pgproto3.Terminate{})
	if err := <-errCh; err != nil && err != io.EOF {
		t.Fatalf("handle conn: %v", err)
	}
}

func TestHandleConnDeniesQuery(t *testing.T) {
	srv := New(config.ProxyConfig{
		Listen:    ":0",
		Upstreams: []string{"upstream"},
		ACL: config.ProxyACLConfig{
			Deny: []string{"orders"},
		},
	}, log.New(io.Discard, "", 0))
	upstreamConn := startPipeUpstream(t)
	srv.dialer = func(ctx context.Context, addr string) (net.Conn, error) {
		return upstreamConn, nil
	}

	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.handleConn(context.Background(), serverConn)
	}()

	frontend := pgproto3.NewFrontend(pgproto3.NewChunkReader(clientConn), clientConn)
	if err := sendStartupMessage(clientConn); err != nil {
		t.Fatalf("send startup: %v", err)
	}
	if err := readUntilReady(frontend); err != nil {
		t.Fatalf("startup response: %v", err)
	}

	if err := frontend.Send(&pgproto3.Query{String: "SELECT * FROM orders LAST 1h;"}); err != nil {
		t.Fatalf("send query: %v", err)
	}
	errResp, err := readError(frontend)
	if err != nil {
		t.Fatalf("read error: %v", err)
	}
	if errResp == "" {
		t.Fatalf("expected error response")
	}
	if err := readUntilReady(frontend); err != nil {
		t.Fatalf("ready after error: %v", err)
	}

	_ = frontend.Send(&pgproto3.Terminate{})
	if err := <-errCh; err != nil && err != io.EOF {
		t.Fatalf("handle conn: %v", err)
	}
}

func TestDialUpstreamRoundRobin(t *testing.T) {
	srv := New(config.ProxyConfig{
		Listen:    ":0",
		Upstreams: []string{"one", "two"},
	}, log.New(io.Discard, "", 0))
	addrs := make([]string, 0, 2)
	srv.dialer = func(ctx context.Context, addr string) (net.Conn, error) {
		addrs = append(addrs, addr)
		c1, c2 := net.Pipe()
		c1.Close()
		return c2, nil
	}

	conn, err := srv.dialUpstream(context.Background())
	if err != nil {
		t.Fatalf("dial upstream: %v", err)
	}
	conn.Close()
	conn, err = srv.dialUpstream(context.Background())
	if err != nil {
		t.Fatalf("dial upstream: %v", err)
	}
	conn.Close()

	if len(addrs) != 2 || addrs[0] == addrs[1] {
		t.Fatalf("expected round robin addresses, got %v", addrs)
	}
}

func TestRelayUntilReady(t *testing.T) {
	upstreamServer, upstreamClient := net.Pipe()
	clientServer, clientClient := net.Pipe()
	defer upstreamServer.Close()
	defer upstreamClient.Close()
	defer clientServer.Close()
	defer clientClient.Close()

	frontend := pgproto3.NewFrontend(pgproto3.NewChunkReader(upstreamClient), upstreamClient)
	go func() {
		backend := pgproto3.NewBackend(pgproto3.NewChunkReader(upstreamServer), upstreamServer)
		_ = backend.Send(&pgproto3.AuthenticationOk{})
		_ = backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	}()

	readDone := make(chan error, 1)
	go func() {
		clientFrontend := pgproto3.NewFrontend(pgproto3.NewChunkReader(clientClient), clientClient)
		if _, err := clientFrontend.Receive(); err != nil {
			readDone <- err
			return
		}
		if _, err := clientFrontend.Receive(); err != nil {
			readDone <- err
			return
		}
		readDone <- nil
	}()

	if err := relayUntilReady(frontend, clientServer); err != nil {
		t.Fatalf("relay: %v", err)
	}
	if err := <-readDone; err != nil {
		t.Fatalf("read relayed messages: %v", err)
	}
}

func TestSendError(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	backend := pgproto3.NewBackend(pgproto3.NewChunkReader(serverConn), serverConn)
	frontend := pgproto3.NewFrontend(pgproto3.NewChunkReader(clientConn), clientConn)

	errCh := make(chan error, 1)
	go func() {
		errCh <- sendError(backend, "nope")
	}()

	msg, err := frontend.Receive()
	if err != nil {
		t.Fatalf("receive error: %v", err)
	}
	if errResp, ok := msg.(*pgproto3.ErrorResponse); !ok || errResp.Message != "nope" {
		t.Fatalf("unexpected error response: %#v", msg)
	}
	msg, err = frontend.Receive()
	if err != nil {
		t.Fatalf("receive ready: %v", err)
	}
	if _, ok := msg.(*pgproto3.ReadyForQuery); !ok {
		t.Fatalf("expected ready for query")
	}
	if err := <-errCh; err != nil {
		t.Fatalf("send error: %v", err)
	}
}

func TestQueryTopicsExplain(t *testing.T) {
	parsed, err := kafsql.Parse("EXPLAIN SELECT * FROM orders LAST 1h;")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	topics, showTopics := queryTopics(parsed)
	if showTopics || len(topics) != 1 || topics[0] != "orders" {
		t.Fatalf("unexpected topics: %v show=%t", topics, showTopics)
	}
}

func TestTrimQuery(t *testing.T) {
	query := strings.Repeat("a", 600)
	trimmed := trimQuery(query)
	if len(trimmed) <= 512 || !strings.HasSuffix(trimmed, "...") {
		t.Fatalf("expected trimmed query, got len=%d", len(trimmed))
	}
}

func TestDialUpstreamError(t *testing.T) {
	srv := New(config.ProxyConfig{
		Listen:    ":0",
		Upstreams: []string{"bad"},
	}, log.New(io.Discard, "", 0))
	srv.dialer = func(ctx context.Context, addr string) (net.Conn, error) {
		return nil, errors.New("boom")
	}
	if _, err := srv.dialUpstream(context.Background()); err == nil {
		t.Fatalf("expected dial error")
	}
}

func configForTest() config.ProxyConfig {
	return config.ProxyConfig{
		Listen:    ":0",
		Upstreams: []string{"127.0.0.1:5432"},
	}
}

func startPipeUpstream(t *testing.T) net.Conn {
	t.Helper()
	serverConn, clientConn := net.Pipe()
	go func() {
		defer serverConn.Close()
		backend := pgproto3.NewBackend(pgproto3.NewChunkReader(serverConn), serverConn)
		if _, err := backend.ReceiveStartupMessage(); err != nil {
			return
		}
		_ = backend.Send(&pgproto3.AuthenticationOk{})
		_ = backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		for {
			msg, err := backend.Receive()
			if err != nil {
				return
			}
			switch msg.(type) {
			case *pgproto3.Query:
				_ = backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
				_ = backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
			case *pgproto3.Terminate:
				return
			default:
				_ = backend.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Message: "unsupported"})
				_ = backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
			}
		}
	}()
	return clientConn
}

func sendStartupMessage(conn net.Conn) error {
	startup := &pgproto3.StartupMessage{
		ProtocolVersion: pgproto3.ProtocolVersionNumber,
		Parameters: map[string]string{
			"user": "test",
		},
	}
	buf, err := startup.Encode(nil)
	if err != nil {
		return err
	}
	_, err = conn.Write(buf)
	return err
}

func readUntilReady(frontend *pgproto3.Frontend) error {
	for {
		msg, err := frontend.Receive()
		if err != nil {
			return err
		}
		if _, ok := msg.(*pgproto3.ReadyForQuery); ok {
			return nil
		}
	}
}

func readCommandTag(frontend *pgproto3.Frontend) (string, error) {
	for {
		msg, err := frontend.Receive()
		if err != nil {
			return "", err
		}
		switch m := msg.(type) {
		case *pgproto3.CommandComplete:
			return string(m.CommandTag), nil
		case *pgproto3.ErrorResponse:
			return "", errors.New(m.Message)
		case *pgproto3.ReadyForQuery:
			return "", nil
		}
	}
}

func readError(frontend *pgproto3.Frontend) (string, error) {
	for {
		msg, err := frontend.Receive()
		if err != nil {
			return "", err
		}
		if errMsg, ok := msg.(*pgproto3.ErrorResponse); ok {
			return errMsg.Message, nil
		}
	}
}

func TestHandleConnRelaysPasswordToUpstream(t *testing.T) {
	srv := New(config.ProxyConfig{Listen: ":0", Upstreams: []string{"upstream"}}, log.New(io.Discard, "", 0))
	upstreamServer, upstreamClient := net.Pipe()
	gotPassword := make(chan string, 1)
	go func() {
		defer func() { _ = upstreamServer.Close() }()
		backend := pgproto3.NewBackend(pgproto3.NewChunkReader(upstreamServer), upstreamServer)
		if _, err := backend.ReceiveStartupMessage(); err != nil {
			return
		}
		_ = backend.Send(&pgproto3.AuthenticationCleartextPassword{})
		_ = backend.SetAuthType(pgproto3.AuthTypeCleartextPassword)
		msg, err := backend.Receive()
		if err != nil {
			return
		}
		if p, ok := msg.(*pgproto3.PasswordMessage); ok {
			gotPassword <- p.Password
		}
		_ = backend.Send(&pgproto3.AuthenticationOk{})
		_ = backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		_, _ = backend.Receive()
	}()
	srv.dialer = func(ctx context.Context, addr string) (net.Conn, error) { return upstreamClient, nil }

	serverConn, clientConn := net.Pipe()
	defer func() { _ = clientConn.Close() }()
	if err := clientConn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.handleConn(context.Background(), serverConn) }()

	frontend := pgproto3.NewFrontend(pgproto3.NewChunkReader(clientConn), clientConn)
	if err := sendStartupMessage(clientConn); err != nil {
		t.Fatal(err)
	}
	msg, err := frontend.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := msg.(*pgproto3.AuthenticationCleartextPassword); !ok {
		t.Fatalf("client got %T, want AuthenticationCleartextPassword", msg)
	}
	buf, err := (&pgproto3.PasswordMessage{Password: "relay-me"}).Encode(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Write(buf); err != nil {
		t.Fatal(err)
	}
	if got := <-gotPassword; got != "relay-me" {
		t.Fatalf("upstream got password %q", got)
	}
	if err := readUntilReady(frontend); err != nil {
		t.Fatal(err)
	}
	buf, err = (&pgproto3.Terminate{}).Encode(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Write(buf); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("handleConn: %v", err)
	}
}

func passwordUpstream() net.Conn {
	upstreamServer, upstreamClient := net.Pipe()
	go func() {
		defer func() { _ = upstreamServer.Close() }()
		backend := pgproto3.NewBackend(pgproto3.NewChunkReader(upstreamServer), upstreamServer)
		if _, err := backend.ReceiveStartupMessage(); err != nil {
			return
		}
		_ = backend.Send(&pgproto3.AuthenticationCleartextPassword{})
		_ = backend.SetAuthType(pgproto3.AuthTypeCleartextPassword)
		if _, err := backend.Receive(); err != nil {
			return
		}
		_ = backend.Send(&pgproto3.AuthenticationOk{})
		_ = backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		_, _ = backend.Receive()
	}()
	return upstreamClient
}

func startProxyConn(t *testing.T, srv *Server) (net.Conn, *pgproto3.Frontend, chan error) {
	t.Helper()
	serverConn, clientConn := net.Pipe()
	t.Cleanup(func() { _ = clientConn.Close() })
	if err := clientConn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.handleConn(context.Background(), serverConn) }()
	return clientConn, pgproto3.NewFrontend(pgproto3.NewChunkReader(clientConn), clientConn), done
}

func TestProxyRefusesCleartextPasswordWithoutClientTLS(t *testing.T) {
	srv := New(config.ProxyConfig{Listen: ":0", Upstreams: []string{"upstream"}}, log.New(io.Discard, "", 0))
	srv.tlsConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	srv.dialer = func(ctx context.Context, addr string) (net.Conn, error) { return passwordUpstream(), nil }
	client, frontend, done := startProxyConn(t, srv)
	if err := sendStartupMessage(client); err != nil {
		t.Fatal(err)
	}
	msg, err := frontend.Receive()
	if err != nil {
		t.Fatal(err)
	}
	fail, ok := msg.(*pgproto3.ErrorResponse)
	if !ok || fail.Code != "28000" {
		t.Fatalf("client got %T %+v, want FATAL 28000 instead of a password request", msg, msg)
	}
	if err := <-done; err == nil {
		t.Fatal("handleConn must fail")
	}
}

func TestProxyWarnsOnceAboutPlaintextPasswords(t *testing.T) {
	var logs strings.Builder
	srv := New(config.ProxyConfig{Listen: ":0", Upstreams: []string{"upstream"}}, log.New(&logs, "", 0))
	srv.dialer = func(ctx context.Context, addr string) (net.Conn, error) { return passwordUpstream(), nil }
	for i := 0; i < 2; i++ {
		client, frontend, done := startProxyConn(t, srv)
		if err := sendStartupMessage(client); err != nil {
			t.Fatal(err)
		}
		if _, err := frontend.Receive(); err != nil {
			t.Fatal(err)
		}
		buf, _ := (&pgproto3.PasswordMessage{Password: "pw-for-test"}).Encode(nil)
		if _, err := client.Write(buf); err != nil {
			t.Fatal(err)
		}
		if err := readUntilReady(frontend); err != nil {
			t.Fatal(err)
		}
		buf, _ = (&pgproto3.Terminate{}).Encode(nil)
		if _, err := client.Write(buf); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if got := strings.Count(logs.String(), "passwords are sent in plain text"); got != 1 {
		t.Fatalf("warning logged %d times: %q", got, logs.String())
	}
	if strings.Contains(logs.String(), "pw-for-test") {
		t.Fatal("log leaks the password")
	}
}

func TestProxyStartupHasADeadline(t *testing.T) {
	old := pgwire.StartupTimeout
	pgwire.StartupTimeout = 50 * time.Millisecond
	t.Cleanup(func() { pgwire.StartupTimeout = old })
	srv := New(configForTest(), log.New(io.Discard, "", 0))
	_, _, done := startProxyConn(t, srv)
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("silent client must fail the startup")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("silent client held the proxy connection")
	}
}

func TestProxyUpstreamStartupHasADeadline(t *testing.T) {
	old := pgwire.StartupTimeout
	pgwire.StartupTimeout = 50 * time.Millisecond
	t.Cleanup(func() { pgwire.StartupTimeout = old })
	srv := New(configForTest(), log.New(io.Discard, "", 0))
	upstream, hung := net.Pipe()
	t.Cleanup(func() {
		_ = upstream.Close()
		_ = hung.Close()
	})
	srv.dialer = func(ctx context.Context, addr string) (net.Conn, error) {
		return upstream, nil
	}
	serverConn, clientConn := net.Pipe()
	t.Cleanup(func() { _ = clientConn.Close() })
	if err := clientConn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.handleConn(context.Background(), serverConn) }()
	if err := sendStartupMessage(clientConn); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("silent upstream must fail the startup")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("silent upstream held the proxy connection")
	}
}
