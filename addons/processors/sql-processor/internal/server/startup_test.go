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

package server

import (
	"context"
	"crypto/tls"
	"io"
	"log"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgproto3/v2"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/config"
	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/metrics"
	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/pgwire"
)

func startConn(t *testing.T, cfg config.Config) (net.Conn, *pgproto3.Frontend) {
	t.Helper()
	srv := New(cfg, log.New(io.Discard, "", 0))
	serverConn, clientConn := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.handleConnection(context.Background(), serverConn)
	}()
	if err := clientConn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = clientConn.Close()
		_ = serverConn.Close()
		<-done
	})
	return clientConn, pgproto3.NewFrontend(pgproto3.NewChunkReader(clientConn), clientConn)
}

func write(t *testing.T, conn net.Conn, msg interface{ Encode([]byte) ([]byte, error) }) {
	t.Helper()
	buf, err := msg.Encode(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(buf); err != nil {
		t.Fatal(err)
	}
}

func startup(user string) *pgproto3.StartupMessage {
	return &pgproto3.StartupMessage{ProtocolVersion: pgproto3.ProtocolVersionNumber, Parameters: map[string]string{"user": user}}
}

func expectReady(t *testing.T, frontend *pgproto3.Frontend) {
	t.Helper()
	for {
		msg, err := frontend.Receive()
		if err != nil {
			t.Fatalf("waiting for ReadyForQuery: %v", err)
		}
		switch m := msg.(type) {
		case *pgproto3.ReadyForQuery:
			return
		case *pgproto3.ErrorResponse:
			t.Fatalf("unexpected error: %s", m.Message)
		}
	}
}

func TestSSLRequestIsDeclinedThenStartupContinues(t *testing.T) {
	client, frontend := startConn(t, config.Config{})
	write(t, client, &pgproto3.SSLRequest{})
	reply := make([]byte, 1)
	if _, err := io.ReadFull(client, reply); err != nil {
		t.Fatal(err)
	}
	if reply[0] != 'N' {
		t.Fatalf("SSLRequest reply = %q, want N", reply[0])
	}
	write(t, client, startup("reader"))
	msg, err := frontend.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := msg.(*pgproto3.AuthenticationOk); !ok {
		t.Fatalf("first message = %T, want AuthenticationOk", msg)
	}
	expectReady(t, frontend)
}

func authConfig() config.Config {
	return config.Config{Server: config.ServerConfig{Auth: config.AuthConfig{Username: "reader", Password: "s3cret-for-test"}}}
}

func TestPasswordAuthAcceptsTheConfiguredLogin(t *testing.T) {
	client, frontend := startConn(t, authConfig())
	write(t, client, startup("reader"))
	msg, err := frontend.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := msg.(*pgproto3.AuthenticationCleartextPassword); !ok {
		t.Fatalf("first message = %T, want AuthenticationCleartextPassword", msg)
	}
	write(t, client, &pgproto3.PasswordMessage{Password: "s3cret-for-test"})
	msg, err = frontend.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := msg.(*pgproto3.AuthenticationOk); !ok {
		t.Fatalf("after password = %T, want AuthenticationOk", msg)
	}
	expectReady(t, frontend)
}

func TestPasswordAuthRejectsWrongLogins(t *testing.T) {
	cases := map[string][2]string{
		"wrong password": {"reader", "nope"},
		"wrong user":     {"admin", "s3cret-for-test"},
	}
	for name, login := range cases {
		t.Run(name, func(t *testing.T) {
			before := testutil.ToFloat64(metrics.AuthFailures)
			client, frontend := startConn(t, authConfig())
			write(t, client, startup(login[0]))
			if _, err := frontend.Receive(); err != nil {
				t.Fatal(err)
			}
			write(t, client, &pgproto3.PasswordMessage{Password: login[1]})
			msg, err := frontend.Receive()
			if err != nil {
				t.Fatal(err)
			}
			fail, ok := msg.(*pgproto3.ErrorResponse)
			if !ok || fail.Code != "28P01" || fail.Severity != "FATAL" {
				t.Fatalf("got %T %+v, want FATAL 28P01", msg, msg)
			}
			if _, err := frontend.Receive(); err == nil {
				t.Fatal("connection stayed open after a failed login")
			}
			if got := testutil.ToFloat64(metrics.AuthFailures); got != before+1 {
				t.Fatalf("auth failures %v -> %v", before, got)
			}
		})
	}
}

func TestPasswordAuthRequiresTLSWhenTLSIsConfigured(t *testing.T) {
	srv := New(authConfig(), log.New(io.Discard, "", 0))
	srv.tlsConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	serverConn, client := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.handleConnection(context.Background(), serverConn)
	}()
	t.Cleanup(func() {
		_ = client.Close()
		<-done
	})
	if err := client.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	frontend := pgproto3.NewFrontend(pgproto3.NewChunkReader(client), client)
	write(t, client, startup("reader"))
	msg, err := frontend.Receive()
	if err != nil {
		t.Fatal(err)
	}
	fail, ok := msg.(*pgproto3.ErrorResponse)
	if !ok || fail.Code != "28000" || fail.Severity != "FATAL" {
		t.Fatalf("got %T %+v, want FATAL 28000 before any password is sent", msg, msg)
	}
}

func TestStartupHasADeadline(t *testing.T) {
	old := pgwire.StartupTimeout
	pgwire.StartupTimeout = 50 * time.Millisecond
	t.Cleanup(func() { pgwire.StartupTimeout = old })
	client, _ := startConn(t, authConfig())
	start := time.Now()
	if _, err := client.Read(make([]byte, 1)); err == nil {
		t.Fatal("server sent data to a silent client")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("silent client held the connection for %v", elapsed)
	}
}

func TestRunWarnsAboutPasswordWithoutTLS(t *testing.T) {
	var logs strings.Builder
	cfg := authConfig()
	cfg.Server.Listen = "127.0.0.1:0"
	srv := New(cfg, log.New(&logs, "", 0))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()
	time.Sleep(100 * time.Millisecond)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "server.auth.password is set without server.tls; passwords are sent in plain text") {
		t.Fatalf("logs = %q", logs.String())
	}
	if strings.Contains(logs.String(), "s3cret-for-test") {
		t.Fatal("log leaks the password")
	}
}

func TestConstantTimeStringEq(t *testing.T) {
	if !constantTimeStringEq("secret", "secret") {
		t.Fatal("equal strings should match")
	}
	if constantTimeStringEq("secret", "secvet") {
		t.Fatal("different strings of the same length should not match")
	}
	if constantTimeStringEq("secret", "secret!") {
		t.Fatal("a string should not match a prefix of a longer string")
	}
	if !constantTimeStringEq("", "") {
		t.Fatal("empty strings should match")
	}
	if constantTimeStringEq("", "x") || constantTimeStringEq("x", "") {
		t.Fatal("an empty string should not match a non-empty string")
	}
}
