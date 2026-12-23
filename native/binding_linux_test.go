// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && !android && (amd64 || arm64 || riscv64 || loong64)

package native_test

import (
	"context"
	"crypto/tls"
	"testing"
	"time"

	"code.hybscloud.com/urex"
	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/bindingtest"
	"code.hybscloud.com/zmoq/internal/localcert"
	"code.hybscloud.com/zmoq/native"
	"code.hybscloud.com/zqic"
)

func TestRequests(t *testing.T)       { run(t, bindingtest.Requests) }
func TestActiveTimeout(t *testing.T)  { run(t, bindingtest.ActiveTimeout) }
func TestFillCapacity(t *testing.T)   { run(t, bindingtest.FillCapacity) }
func TestFetchRejection(t *testing.T) { run(t, bindingtest.FetchRejection) }
func TestFetchReset(t *testing.T)     { run(t, bindingtest.FetchReset) }
func TestLive(t *testing.T)           { run(t, bindingtest.Exchange) }
func TestDatagram(t *testing.T)       { run(t, bindingtest.Datagram) }

func TestRequiresDatagrams(t *testing.T) {
	b, err := native.NewBinding(native.Options{})
	bindingtest.Check(t, err)
	peer, err := zqic.NewService(zqic.ServiceConfig{
		EndpointConfig: zqic.EndpointConfig{Capacity: 1, LocalCIDLength: 8},
		MaxPacket:      2048,
		Receives:       4,
	})
	bindingtest.Check(t, err)
	rt := bindingtest.Runtime(t, urex.Chain(b.Middleware(), peer.Middleware()), b.BindFD)
	bindingtest.BindLoopback(t, peer.BindFD)
	tc, err := localcert.New(bindingtest.Host)
	bindingtest.Check(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var opening error
	h := zmoq.Handler{
		OnReady:     func(zmoq.Session) { t.Error("ready without DATAGRAM"); cancel() },
		OnOpenError: func(err error) { opening = err; cancel() },
	}
	server, err := b.Prepare(native.Config{Server: true, TLS: tc, Session: zmoq.Config{Handler: h}})
	bindingtest.Check(t, err)
	bindingtest.Check(t, b.Accept(server))

	// The raw QUIC client selects MOQT but omits max_datagram_frame_size.
	tc.NextProtos = []string{zmoq.Protocol}
	client, err := zqic.PrepareOpening(zqic.OpeningConfig{Role: zqic.ClientRole, TLS: tc})
	bindingtest.Check(t, err)
	_, err = peer.Dial(zqic.DatagramPath{Local: peer.LocalAddr(), Peer: b.LocalAddr()}, client)
	bindingtest.Check(t, err)
	if err := rt.Run(ctx); err != nil && err != context.Canceled {
		t.Fatal(err)
	}
	if opening != zqic.ErrDatagramUnsupported {
		t.Fatalf("opening error = %v, want DATAGRAM negotiation failure", opening)
	}
}

func run(t *testing.T, exchange func(*testing.T, bindingtest.Start)) {
	b, err := native.NewBinding(native.Options{Connections: 2, SendBuffer: 1024})
	bindingtest.Check(t, err)
	rt := bindingtest.Runtime(t, b.Middleware(), b.BindFD)
	exchange(t, func(tc *tls.Config, server, client zmoq.Config) *urex.Runtime {
		srv, err := b.Prepare(native.Config{Server: true, TLS: tc, Authority: bindingtest.Host, Path: "/live", Session: server})
		bindingtest.Check(t, err)
		bindingtest.Check(t, b.Accept(srv))
		cli, err := b.Prepare(native.Config{TLS: tc, Authority: bindingtest.Host, Path: "/live", Session: client})
		bindingtest.Check(t, err)
		bindingtest.Check(t, b.Dial(b.LocalAddr(), cli))
		return rt
	})
}
