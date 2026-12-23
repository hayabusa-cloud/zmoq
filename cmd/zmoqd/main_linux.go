// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && !android && (amd64 || arm64 || riscv64 || loong64)

// Command zmoqd runs a native MOQT relay on a urex owner.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"net/netip"
	"os"
	"os/signal"
	"syscall"

	"code.hybscloud.com/sock"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/uring"
	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/native"
	"code.hybscloud.com/zmoq/relay"
)

func main() {
	addr := flag.String("listen", "127.0.0.1:4433", "IPv4 UDP address")
	cert := flag.String("cert", "", "server certificate chain in PEM format")
	key := flag.String("key", "", "server private key in PEM format")
	ca := flag.String("client-ca", "", "trusted client CA bundle, required outside loopback")
	ns := flag.String("namespace", "demo", "first namespace component shared by trusted peers")
	path := flag.String("path", "/live", "MOQT path")
	limit := flag.Int("connections", 16, "simultaneous sessions")
	publishers := flag.Int("publishers", 1, "maximum publishers per track")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *addr, *cert, *key, *ca, *ns, *path, *limit, *publishers); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, listen, cert, key, ca, ns, path string, limit, publishers int) error {
	addr, err := netip.ParseAddrPort(listen)
	if err != nil {
		return err
	}
	if !addr.Addr().Is4() || ns == "" || len(ns) > 4096 || path == "" || path[0] != '/' || limit < 1 || publishers < 1 {
		return zmoq.ErrState
	}
	if !addr.Addr().IsLoopback() && ca == "" {
		return errors.New("non-loopback listeners require -client-ca")
	}
	if cert == "" || key == "" {
		return errors.New("provide -cert and -key")
	}
	id, err := tls.LoadX509KeyPair(cert, key)
	if err != nil {
		return err
	}
	tc := &tls.Config{Certificates: []tls.Certificate{id}}
	if ca != "" {
		roots, err := os.ReadFile(ca)
		if err != nil {
			return err
		}
		tc.ClientCAs = x509.NewCertPool()
		if !tc.ClientCAs.AppendCertsFromPEM(roots) {
			return errors.New("no client CA certificates")
		}
		tc.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return serve(ctx, addr, ns, path, limit, publishers, tc, nil)
}

// Serve runs a shared namespace on a native IPv4 listener. ready observes the bound address before the owner starts.
func Serve(ctx context.Context, addr netip.AddrPort, ns, path string, limit int, tc *tls.Config, ready func(netip.AddrPort)) error {
	return serve(ctx, addr, ns, path, limit, 1, tc, ready)
}

func serve(ctx context.Context, addr netip.AddrPort, ns, path string, limit, publishers int, tc *tls.Config, ready func(netip.AddrPort)) error {
	grant := func(_ zmoq.Session, t zmoq.Track) bool { return len(t.Namespace) > 0 && t.Namespace[0] == ns }
	broker, err := relay.New(relay.Options{Authorize: grant, AuthorizePublish: grant, Publishers: publishers})
	if err != nil {
		return err
	}
	b, err := native.NewBinding(native.Options{Connections: limit})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	pool := &listener{b: b, cancel: cancel, prepared: make(chan preparation, 1)}
	pool.driver, err = urex.NewDriver(urex.DriverOptions{Step: pool.step})
	if err != nil {
		return err
	}
	h := broker.Handler()
	closed := h.OnClose
	h.OnClose = func(s zmoq.Session, err error) { closed(s, err); pool.rearm() }
	h.OnOpenError = func(error) { pool.rearm() }
	cfg := native.Config{Server: true, TLS: tc, Path: path, Session: zmoq.Config{Handler: h}}
	opts := urex.DefaultRuntimeOptions()
	opts.Options = append(opts.Options, func(o *uring.Options) { o.Entries = uring.EntriesPico; o.LockedBufferMem = 1 << 18 })
	rt, err := urex.NewRuntime(urex.Apply(urex.NoopHandler{}, b.Middleware(), pool.driver.Middleware()), opts)
	if err != nil {
		return err
	}
	defer rt.Shutdown()
	udp, err := sock.NewNetUDPSocket(false)
	if err != nil {
		return err
	}
	if err = udp.Bind(sock.NewSockaddrInet4(addr.Addr().As4(), addr.Port())); err != nil {
		_ = udp.Close()
		return err
	}
	if err = b.BindFD(udp.FD().Raw()); err != nil {
		_ = udp.Close()
		return err
	}
	for range limit {
		op, err := b.Prepare(cfg)
		if err != nil {
			return err
		}
		if err = b.Accept(op); err != nil {
			_ = op.Close()
			return err
		}
	}
	// Preparation consumes fresh TLS randomness. It runs off the owner.
	go pool.prepare(ctx, cfg)
	if ready != nil {
		ready(b.LocalAddr())
	}
	err = rt.Run(ctx)
	cancel()
	pool.drain()
	if pool.err != nil {
		return pool.err
	}
	if err == context.Canceled {
		return nil
	}
	return err
}
