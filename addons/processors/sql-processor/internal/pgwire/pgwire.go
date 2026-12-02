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
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"time"

	"github.com/jackc/pgproto3/v2"
)

var StartupTimeout = 30 * time.Second

func LoadTLS(certFile, keyFile string) (*tls.Config, error) {
	if certFile == "" && keyFile == "" {
		return nil, nil
	}
	if certFile == "" || keyFile == "" {
		return nil, errors.New("tls needs both a cert file and a key file")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load tls key pair: %w", err)
	}
	return &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}, nil
}

func LoadClientTLS(caFile string) (*tls.Config, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if caFile == "" {
		return cfg, nil
	}
	pemData, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("read ca file: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemData) {
		return nil, fmt.Errorf("ca file %s has no PEM certificates", caFile)
	}
	cfg.RootCAs = pool
	return cfg, nil
}

func ClientTLS(ctx context.Context, conn net.Conn, base *tls.Config, serverName string) (net.Conn, error) {
	request, err := (&pgproto3.SSLRequest{}).Encode(nil)
	if err != nil {
		return nil, err
	}
	if _, err := conn.Write(request); err != nil {
		return nil, fmt.Errorf("send ssl request: %w", err)
	}
	var answer [1]byte
	if _, err := io.ReadFull(conn, answer[:]); err != nil {
		return nil, fmt.Errorf("read ssl answer: %w", err)
	}
	if answer[0] != 'S' {
		return nil, fmt.Errorf("server answered %q to the ssl request, refusing to continue without tls", answer[0])
	}
	cfg := base.Clone()
	cfg.ServerName = serverName
	if cfg.MinVersion < tls.VersionTLS12 {
		cfg.MinVersion = tls.VersionTLS12
	}
	tlsConn := tls.Client(conn, cfg)
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		return nil, fmt.Errorf("tls handshake: %w", err)
	}
	return tlsConn, nil
}

func Startup(conn net.Conn, tlsConfig *tls.Config) (net.Conn, *pgproto3.Backend, *pgproto3.StartupMessage, error) {
	backend := pgproto3.NewBackend(pgproto3.NewChunkReader(conn), conn)
	upgraded := false
	for {
		msg, err := backend.ReceiveStartupMessage()
		if err != nil {
			return conn, backend, nil, err
		}
		switch m := msg.(type) {
		case *pgproto3.SSLRequest:
			if tlsConfig == nil || upgraded {
				if _, err := conn.Write([]byte("N")); err != nil {
					return conn, backend, nil, err
				}
				continue
			}
			if _, err := conn.Write([]byte("S")); err != nil {
				return conn, backend, nil, err
			}
			tlsConn := tls.Server(conn, tlsConfig)
			if err := tlsConn.Handshake(); err != nil {
				return conn, backend, nil, fmt.Errorf("tls handshake: %w", err)
			}
			conn = tlsConn
			upgraded = true
			backend = pgproto3.NewBackend(pgproto3.NewChunkReader(conn), conn)
		case *pgproto3.GSSEncRequest:
			if _, err := conn.Write([]byte("N")); err != nil {
				return conn, backend, nil, err
			}
		case *pgproto3.StartupMessage:
			return conn, backend, m, nil
		case *pgproto3.CancelRequest:
			return conn, backend, nil, nil
		default:
			return conn, backend, nil, fmt.Errorf("unsupported startup message: %T", msg)
		}
	}
}
