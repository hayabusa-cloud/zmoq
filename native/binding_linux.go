// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && !android && (amd64 || arm64 || riscv64 || loong64)

// Package native binds zmoq to zqic and the urex runtime on Linux.
// Both peers must negotiate QUIC DATAGRAM, including for stream-only tracks.
// Mount Middleware before starting the runtime. Prepare TLS off the I/O path.
package native

import (
	"crypto/tls"
	"net/netip"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/core"
	"code.hybscloud.com/zmoq/internal/wire"
	q "code.hybscloud.com/zqic"
)

// Options sets the number of concurrent openings and the per-stream send window.
type Options struct {
	Connections int
	SendBuffer  int
}

// Config describes a single native session. The server matches nonempty
// Authority and Path fields against the client's SETUP.
type Config struct {
	TLS             *tls.Config
	Server          bool
	Authority, Path string
	Session         zmoq.Config
}

// Binding owns the socket and serializes all admitted sessions.
type Binding struct {
	service  *q.Service
	driver   *urex.Driver
	slots    []*conn
	buffer   int
	stopping bool
}

// Opening is prepared once and consumed by a successful Accept or Dial.
type Opening struct {
	c *conn
	p *q.PreparedOpening
}

type conn struct {
	b                     *Binding
	engine                *core.Engine
	f                     *q.ApplicationFlight
	ref                   q.ConnRef
	server, ready, failed bool
	bidi, uni             uint64
	deadline              time.Time
	reads                 map[q.StreamID]q.StreamReader
}

// NewBinding allocates one connection by default, with a 4 KiB writer window.
func NewBinding(o Options) (*Binding, error) {
	if o.Connections == 0 {
		o.Connections = 1
	}
	if o.SendBuffer == 0 {
		o.SendBuffer = 4096
	}
	if o.Connections < 1 || o.Connections > 65535 || o.SendBuffer < 4 || o.SendBuffer&(o.SendBuffer-1) != 0 {
		return nil, zmoq.ErrLimit
	}
	b := &Binding{slots: make([]*conn, o.Connections), buffer: o.SendBuffer}
	service, err := q.NewService(q.ServiceConfig{EndpointConfig: q.EndpointConfig{Capacity: o.Connections, LocalCIDLength: 8}, MaxPacket: 2048, Receives: 4, OnError: b.failed})
	if err != nil {
		return nil, err
	}
	b.service = service
	b.driver, err = urex.NewDriver(urex.DriverOptions{Step: b.step})
	return b, err
}

// Middleware registers both the QUIC service and the MOQT owner.
func (b *Binding) Middleware() urex.Middleware {
	return urex.Chain(b.service.Middleware(), b.driver.Middleware())
}

// BindFD transfers the bound UDP descriptor to the runtime on success.
func (b *Binding) BindFD(fd int32) error { return b.service.BindFD(fd) }

// LocalAddr returns the address of the bound socket.
func (b *Binding) LocalAddr() netip.AddrPort { return b.service.LocalAddr() }

// Prepare configures QUIC v1 with TLS 1.3 and moqt-23 as its only ALPN.
func (b *Binding) Prepare(cfg Config) (*Opening, error) {
	if cfg.TLS == nil {
		return nil, zmoq.ErrState
	}
	tc := cfg.TLS.Clone()
	if len(tc.NextProtos) != 0 && (len(tc.NextProtos) != 1 || tc.NextProtos[0] != zmoq.Protocol) {
		return nil, zmoq.ErrState
	}
	tc.MinVersion = tls.VersionTLS13
	tc.NextProtos = []string{zmoq.Protocol}
	c := &conn{b: b, server: cfg.Server, reads: make(map[q.StreamID]q.StreamReader)}
	e, err := core.New(core.Opening{Server: cfg.Server, TimedFinish: true, Route: wire.Route{Path: cfg.Path, Authority: cfg.Authority}}, cfg.Session, c)
	if err != nil {
		return nil, err
	}
	c.engine = e
	c.bidi, c.uni = e.Windows()
	role := q.ClientRole
	if cfg.Server {
		role = q.ServerRole
	}
	tp := q.DefaultTransportParams()
	tp.ChosenVersion, tp.CompatibleVersions = q.Version1, []uint32{q.Version1}
	tp.MaxUDPPayloadSize, tp.MaxDatagramFrameSize = 2048, 2048
	tp.ReliableResetEnabled = true
	tp.InitialMaxStreamsUni, tp.InitialMaxStreamsBidi = c.uni, c.bidi
	tp.InitialMaxStreamDataBL, tp.InitialMaxStreamDataBR, tp.InitialMaxStreamDataUni = 4096, 4096, 4096
	tp.InitialMaxData = 4096 * (c.uni + 2*c.bidi)
	p, err := q.PrepareOpening(q.OpeningConfig{Role: role, TLS: tc, Params: &tp, StreamBufferSize: 4096, StreamSendBufferSize: b.buffer, Handler: c, OnEstablished: c.established, OnReadable: c.readable, OnWritable: c.writable})
	if err != nil {
		return nil, err
	}
	return &Opening{c, p}, nil
}

// Close releases an unconsumed preparation.
func (o *Opening) Close() error {
	if o == nil || o.p == nil {
		return zmoq.ErrState
	}
	err := o.p.Close()
	o.c, o.p = nil, nil
	return err
}

// Accept arms one server opening. A refusal leaves o reusable.
func (b *Binding) Accept(o *Opening) error { return b.admit(o, true, netip.AddrPort{}) }

// Dial starts a client opening using [Binding.LocalAddr] as the source.
// Bind to a concrete IP in the peer's address family. A refusal leaves o reusable.
func (b *Binding) Dial(peer netip.AddrPort, o *Opening) error { return b.admit(o, false, peer) }

func (b *Binding) admit(o *Opening, server bool, peer netip.AddrPort) error {
	if o == nil || o.c == nil || o.c.b != b || o.c.server != server {
		return zmoq.ErrState
	}
	if b.stopping {
		return zmoq.ErrClosed
	}
	for i, v := range b.slots {
		if v != nil {
			continue
		}
		var ref q.ConnRef
		var err error
		if server {
			ref, err = b.service.Accept(o.p)
		} else {
			ref, err = b.service.Dial(q.DatagramPath{Local: b.LocalAddr(), Peer: peer}, o.p)
		}
		if err != nil {
			return err
		}
		o.c.ref = ref
		b.slots[i] = o.c
		o.c, o.p = nil, nil
		return nil
	}
	return iox.ErrWouldBlock
}

func (c *conn) established(ref q.ConnRef, ps q.PeerState) {
	f, ok := ref.Flight()
	if !ok || ref != c.ref || ps.NegotiatedProtocol != zmoq.Protocol {
		c.fail(zmoq.ErrState)
		return
	}
	c.f = f
	// MOQT requires QUIC DATAGRAM even for stream-only subscriptions.
	if _, ok := f.MaxDatagramPayload(); !ok {
		c.fail(q.ErrDatagramUnsupported)
		_ = f.Close(uint64(wire.Protocol), nil, time.Now())
		return
	}
	if err := f.SetPeerStreamWindow(q.StreamBidi, c.bidi); err != nil {
		c.fail(err)
		return
	}
	if err := f.SetPeerStreamWindow(q.StreamUni, c.uni); err != nil {
		c.fail(err)
		return
	}
	c.Wake()
}
func (b *Binding) failed(ref q.ConnRef, err error) {
	for _, c := range b.slots {
		if c != nil && (ref == (q.ConnRef{}) || ref == c.ref) {
			c.fail(err)
		}
	}
}
func (c *conn) fail(err error) {
	c.failed = true
	c.engine.Lost(err)
}
func (c *conn) Wake() {
	c.ready = true
	_ = c.b.driver.Wake()
}
func (b *Binding) step(now time.Time, stopping bool) urex.DriverState {
	b.stopping = stopping
	state := urex.DriverState{Retired: stopping}
	for i, c := range b.slots {
		if c == nil {
			continue
		}
		if stopping && !c.failed {
			c.fail(urex.ErrClosed)
		}
		if c.ready || !c.deadline.IsZero() && !now.Before(c.deadline) {
			c.ready = false
			if !c.failed {
				if f, ok := c.ref.Flight(); !ok || f != c.f {
					c.fail(zmoq.ErrClosed)
				} else {
					c.read()
				}
			}
			ready, d, retired := c.engine.Step(now)
			if retired {
				b.slots[i] = nil
				continue
			}
			c.deadline = d
			c.ready = c.ready || ready || len(c.reads) > 0
		}
		state.Ready = state.Ready || c.ready
		state.Retired = false
		if !c.deadline.IsZero() && (state.Deadline.IsZero() || c.deadline.Before(state.Deadline)) {
			state.Deadline = c.deadline
		}
	}
	return state
}
