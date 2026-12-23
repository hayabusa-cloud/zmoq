// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && !android && (amd64 || arm64 || riscv64 || loong64)

package main_test

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"code.hybscloud.com/urex"
	"code.hybscloud.com/zmoq"
	broker "code.hybscloud.com/zmoq/cmd/zmoqd"
	"code.hybscloud.com/zmoq/internal/bindingtest"
	"code.hybscloud.com/zmoq/internal/localcert"
	"code.hybscloud.com/zmoq/native"
)

// A retired session must return capacity to the native listener.
func TestListener(t *testing.T) {
	const host = bindingtest.Host
	tc, err := localcert.New(host)
	bindingtest.Check(t, err)
	first, err := native.NewBinding(native.Options{})
	bindingtest.Check(t, err)
	client := bindingtest.Runtime(t, first.Middleware(), first.BindFD)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	ready := make(chan netip.AddrPort, 1)
	stopped := make(chan error, 1)
	go func() {
		stopped <- broker.Serve(ctx, netip.MustParseAddrPort("127.0.0.1:0"), "demo", "/live", 1, tc, func(a netip.AddrPort) { ready <- a })
	}()
	var addr netip.AddrPort
	select {
	case addr = <-ready:
	case err := <-stopped:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	defer func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	}()
	call := func(b *native.Binding, rt *urex.Runtime) {
		round, done := context.WithTimeout(ctx, 5*time.Second)
		defer done()
		var accepted, denied bool
		cfg := native.Config{TLS: tc, Path: "/live", Authority: host}
		cfg.Session.Handler = zmoq.Handler{
			OnReady: func(s zmoq.Session) {
				if _, err := s.PublishNamespace([]string{"demo"}); err != nil {
					t.Error(err)
				}
				if _, err := s.SubscribeNamespace([]string{"outside"}); err != nil {
					t.Error(err)
				}
			},
			OnWatching: func(w zmoq.Watch, err error) {
				if w.Kind() == zmoq.PublishNamespace {
					accepted = err == nil
				} else if e, ok := err.(*zmoq.Error); ok {
					denied = e.Code == 1
				}
				if accepted && denied {
					_ = w.Session().Close()
				}
			},
			OnClose: func(_ zmoq.Session, err error) {
				if err != nil {
					t.Error(err)
				}
				done()
			},
		}
		op, err := b.Prepare(cfg)
		bindingtest.Check(t, err)
		bindingtest.Check(t, b.Dial(addr, op))
		err = rt.Run(round)
		if err != nil && err != context.Canceled || !accepted || !denied {
			t.Fatalf("run %v accepted %v denied %v", err, accepted, denied)
		}
	}
	call(first, client)
	next, err := native.NewBinding(native.Options{})
	bindingtest.Check(t, err)
	call(next, bindingtest.Runtime(t, next.Middleware(), next.BindFD))
}
