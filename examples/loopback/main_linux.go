// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && !android && (amd64 || arm64 || riscv64 || loong64)

// Command loopback publishes and receives one live MOQT object.
// Two QUIC connections share one local UDP socket and one urex owner.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"code.hybscloud.com/sock"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/uring"
	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/localcert"
	"code.hybscloud.com/zmoq/native"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	const host = "loopback.test"
	tc, err := localcert.New(host)
	if err != nil {
		return err
	}
	b, err := native.NewBinding(native.Options{Connections: 2})
	if err != nil {
		return err
	}
	handler := urex.Apply(urex.NoopHandler{}, b.Middleware())
	opts := urex.DefaultRuntimeOptions()
	opts.Options = append(opts.Options, func(o *uring.Options) {
		o.Entries = uring.EntriesPico
		o.LockedBufferMem = 1 << 18
	})
	rt, err := urex.NewRuntime(handler, opts)
	if err != nil {
		return err
	}
	defer rt.Shutdown()

	// Port zero lets the kernel choose a free loopback port.
	socket, err := sock.ListenUDP4(&sock.UDPAddr{IP: sock.IPv4LoopBack})
	if err != nil {
		return err
	}
	if err := b.BindFD(socket.FD().Raw()); err != nil {
		_ = socket.Close()
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var failure error
	complete := false
	fail := func(err error) {
		if err != nil && !complete && failure == nil {
			failure = err
			cancel()
		}
	}
	closed := func(_ zmoq.Session, err error) { fail(err) }
	server := native.Config{TLS: tc, Server: true, Authority: host, Path: "/live"}
	server.Session.Handler = zmoq.Handler{
		OnClose: closed,
		OnSubscribe: func(o zmoq.Offer, t zmoq.Track) {
			if len(t.Namespace) != 1 || t.Namespace[0] != "demo" || t.Name != "status" {
				fail(o.Reject(0x10, "unknown track"))
				return
			}
			fail(publish(o, fail))
		},
	}
	opening, err := b.Prepare(server)
	if err != nil {
		return err
	}
	if err := b.Accept(opening); err != nil {
		_ = opening.Close()
		return err
	}

	var received [5]byte
	used := 0
	client := native.Config{TLS: tc, Authority: host, Path: "/live"}
	client.Session.Handler = zmoq.Handler{
		OnClose: closed,
		OnReady: func(s zmoq.Session) {
			_, err := s.Subscribe(zmoq.Track{Namespace: []string{"demo"}, Name: "status"})
			fail(err)
		},
		OnSubscribed: func(_ zmoq.Subscription, err error) { fail(err) },
		OnData: func(_ zmoq.Delivery, p []byte) int {
			// Only the consumed prefix belongs to this call. Copy it before returning.
			n := copy(received[used:], p)
			used += n
			if n != len(p) {
				fail(zmoq.ErrLimit)
			}
			return n
		},
		OnEnd: func(_ zmoq.Delivery, err error) { fail(err) },
		OnDone: func(_ zmoq.Subscription, err error) {
			fail(err)
			complete = true
			cancel()
		},
	}
	dial, err := b.Prepare(client)
	if err != nil {
		return err
	}
	if err := b.Dial(b.LocalAddr(), dial); err != nil {
		_ = dial.Close()
		return err
	}
	if err := rt.Run(ctx); err != nil && err != context.Canceled {
		return err
	}
	if failure != nil {
		return failure
	}
	if !complete || string(received[:used]) != "ready" {
		return errors.New("incomplete object")
	}
	fmt.Printf("demo/status: %s\n", received[:used])
	return nil
}

func publish(o zmoq.Offer, fail func(error)) error {
	p, err := o.Accept()
	if err != nil {
		return err
	}
	g, err := p.OpenSubgroup(zmoq.Group{ID: 1, Priority: 128, First: true, EndGroup: true})
	if err != nil {
		return err
	}
	// The owner retries short writes. The body stays immutable until the result.
	body := []byte("ready")
	if err := g.Send(0, body, func(n int, err error) {
		fail(err)
		if n != len(body) {
			fail(zmoq.ErrState)
		}
	}); err != nil {
		return err
	}
	if err := g.Finish(); err != nil {
		return err
	}
	return p.Finish()
}
