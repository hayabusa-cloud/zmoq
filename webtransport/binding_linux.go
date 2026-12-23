// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && !android && (amd64 || arm64 || riscv64 || loong64)

// Package webtransport carries MOQT draft 23 over zh3's draft 17
// WebTransport session. Each binding attaches to a single CONNECT.
package webtransport

import (
	"strings"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh3"
	wt "code.hybscloud.com/zh3/webtransport"
	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/core"
)

const quotedProtocol = "\"" + zmoq.Protocol + "\""

// Binding drives MOQT on the same urex owner as the HTTP/3 connection.
type Binding struct {
	driver  *urex.Driver
	handler wt.Handler
}

type port struct {
	b               *Binding
	e               *core.Engine
	s               wt.Session
	streams         map[uint64]wt.Stream
	done            wt.Result
	active, closing bool
	closeCode       uint32
}

// NewBinding prepares one session. On the server, allow must approve
// the CONNECT path and Origin before the HTTP handler calls Accept.
func NewBinding(cfg zmoq.Config, server bool, allow func(path, origin string) bool) (*Binding, error) {
	b := &Binding{}
	p := &port{b: b, streams: make(map[uint64]wt.Stream)}
	e, err := core.New(core.Opening{Server: server, WebTransport: true}, cfg, p)
	if err != nil {
		return nil, err
	}
	p.e = e
	p.done = func(st wt.Stream, n int, err error) { e.Written(st.ID(), n, err) }
	b.driver, err = urex.NewDriver(urex.DriverOptions{Step: p.step})
	if err != nil {
		return nil, err
	}
	b.handler = wt.Handler{
		Protocol: zmoq.Protocol, Allow: allow,
		OnSession: func(s wt.Session) { p.s = s; p.active = true; p.Wake() },
		OnStream: func(_ wt.Session, st wt.Stream) {
			p.streams[st.ID()] = st
			e.Remote(st.ID(), st.Unidirectional())
		},
		OnStreamAvailable: func(_ wt.Session, uni bool) { e.Available(uni) },
		OnData:            func(st wt.Stream, data []byte) int { return e.Input(st.ID(), data) },
		OnEnd:             func(st wt.Stream, err error) { e.End(st.ID(), streamError("stream", err)) },
		OnStop:            func(st wt.Stream, err error) { e.Stopped(st.ID(), streamError("stop", err)) },
		OnDatagram:        func(_ wt.Session, data []byte) { e.Datagram(data) },
		OnClose: func(_ wt.Session, code uint32, reason string, err error) {
			p.closing = false
			if err == nil && code != 0 {
				err = &zmoq.Error{Scope: "webtransport", Code: uint64(code), Reason: strings.Clone(reason)}
			}
			e.Lost(err)
			p.Wake()
		},
		OnControlReady: func(_ wt.Session) {
			if p.closing {
				p.Close(uint64(p.closeCode))
				p.Wake()
			}
		},
	}
	return b, nil
}

func streamError(scope string, err error) error {
	if reset, ok := err.(wt.ResetError); ok {
		return &zmoq.Error{Scope: scope, Code: uint64(reset)}
	}
	return err
}

// Middleware registers this driver alongside zh3.Binding.Middleware.
func (b *Binding) Middleware() urex.Middleware { return b.driver.Middleware() }

// Handler returns the callbacks for zh3.Config.WebTransport.
func (b *Binding) Handler() *wt.Handler { return &b.handler }

// Connect issues a WebTransport CONNECT after peer SETTINGS permit it.
// On a final non-2xx response, call Finish(nil) on the returned exchange
// in the client's OnHeaders. The response body remains readable.
func Connect(c *zh3.Conn, authority, path, origin string) (zh3.Exchange, error) {
	return c.Request([]zh3.Field{
		{Name: ":method", Value: "CONNECT"}, {Name: ":protocol", Value: "webtransport-h3"},
		{Name: ":scheme", Value: "https"}, {Name: ":authority", Value: authority},
		{Name: ":path", Value: path}, {Name: "origin", Value: origin},
		{Name: "wt-available-protocols", Value: quotedProtocol},
	}, nil)
}

// Accept responds to an authorized WebTransport CONNECT and selects moqt-23.
func Accept(x zh3.Exchange) error {
	return x.Headers([]zh3.Field{{Name: ":status", Value: "200"}, {Name: "wt-protocol", Value: quotedProtocol}}, nil)
}

func (p *port) step(now time.Time, stopping bool) urex.DriverState {
	if !p.active {
		return urex.DriverState{Retired: stopping}
	}
	if stopping {
		p.e.Lost(urex.ErrClosed)
		p.closing = false
	}
	ready, d, retired := p.e.Step(now)
	return urex.DriverState{Ready: ready, Deadline: d, Retired: retired && !p.closing}
}
func (p *port) Open(uni bool) (uint64, error) {
	st, err := p.s.Open(uni)
	if err != nil {
		return 0, err
	}
	p.streams[st.ID()] = st
	return st.ID(), nil
}
func (p *port) Write(id uint64, b []byte, fin bool) (int, error) {
	st := p.streams[id]
	var err error
	if fin {
		err = st.Finish(p.done)
	} else {
		err = st.Send(b, p.done)
	}
	if err != nil {
		return 0, err
	}
	return 0, core.ErrPending
}

// zh3 protects the stream association. It does not expose MOQT prefix protection.
func (*port) Protect(uint64, uint64)    {}
func (p *port) Reset(id, code uint64)   { _ = p.streams[id].Reset(uint32(code)) }
func (p *port) Stop(id, code uint64)    { _ = p.streams[id].Stop(uint32(code)) }
func (p *port) Resume(id uint64)        { p.streams[id].Resume() }
func (p *port) Release(id uint64)       { delete(p.streams, id) }
func (p *port) Datagram(b []byte) error { return p.s.Datagram(b) }
func (p *port) Wake()                   { _ = p.b.driver.Wake() }
func (p *port) Close(code uint64) {
	p.closeCode = uint32(code)
	p.closing = p.s.Close(p.closeCode, "") == iox.ErrWouldBlock
}
