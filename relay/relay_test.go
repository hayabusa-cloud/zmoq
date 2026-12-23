// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package relay_test

import (
	"bytes"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/core"
	"code.hybscloud.com/zmoq/internal/wire"
	"code.hybscloud.com/zmoq/relay"
)

type peer struct {
	e                              *core.Engine
	uni, id, blocked, resetCode    uint64
	slow                           bool
	hold                           uint64
	loan                           []byte
	b                              map[uint64][]byte
	ends                           map[uint64]uint64 // optional per-stream reset codes
	resets, stops, datagrams, fins int
}

func (p *peer) Wake() {}
func (p *peer) Open(uni bool) (uint64, error) {
	if uni {
		p.uni += 4
		return p.uni - 4, nil
	}
	p.id += 4
	return p.id - 4, nil
}
func (p *peer) Write(id uint64, b []byte, fin bool) (int, error) {
	if id >= 7 && (p.slow || p.blocked == id) {
		return 0, iox.ErrWouldBlock
	}
	if fin && id >= 7 {
		p.fins++
	}
	if id == p.hold && p.hold != 0 && len(p.b[id]) != 0 && len(b) != 0 {
		p.loan = b
		return 0, core.ErrPending
	}
	p.b[id] = append(p.b[id], b...)
	return len(b), nil
}
func (*peer) Protect(uint64, uint64) {}
func (p *peer) Reset(id uint64, code uint64) {
	p.resets++
	p.resetCode = code
	if p.ends != nil {
		p.ends[id] = code
	}
}
func (p *peer) Stop(uint64, uint64)   { p.stops++ }
func (*peer) Resume(uint64)           {}
func (*peer) Release(uint64)          {}
func (p *peer) Datagram([]byte) error { p.datagrams++; return nil }
func (*peer) Close(uint64)            {}

func attach(t testing.TB, h zmoq.Handler, server bool) *peer {
	return attachWithLimits(t, h, server, zmoq.Limits{})
}

func attachWithLimits(t testing.TB, h zmoq.Handler, server bool, limits zmoq.Limits) *peer {
	return attachWithSetup(t, h, server, limits, []byte{0xaf, 0, 0})
}

func attachWithSetup(t testing.TB, h zmoq.Handler, server bool, limits zmoq.Limits, setup []byte) *peer {
	p := &peer{uni: 2, b: make(map[uint64][]byte)}
	if server {
		p.uni = 3
		p.id = 1
	}
	e, err := core.New(core.Opening{Server: server, TimedFinish: true}, zmoq.Config{Handler: h, Limits: limits}, p)
	if err != nil {
		t.Fatal(err)
	}
	p.e = e
	id := p.uni ^ 1
	e.Remote(id, true)
	e.Input(id, setup)
	p.run()
	return p
}
func (p *peer) run() {
	for range 8 {
		p.e.Step(time.Now())
	}
}
func (p *peer) join() {
	p.e.Remote(0, false)
	p.e.Input(0, []byte{3, 7, 0, 1, 1, 's', 1, 'v', 0})
	p.e.End(0, nil)
	p.run()
}

func TestSlowConsumer(t *testing.T) {
	t.Run("queue", func(t *testing.T) { slowConsumer(t, 4, 1) })
	t.Run("shared pool", func(t *testing.T) { slowConsumer(t, 2, 8) })
}

func slowConsumer(t *testing.T, objects, queue int) {
	r, err := relay.New(relay.Options{Objects: objects, ObjectBytes: 8, Queue: queue, Authorize: func(_ zmoq.Session, tr zmoq.Track) bool { return tr.Name == "v" }})
	if err != nil {
		t.Fatal(err)
	}
	src := attach(t, r.Upstream(), false)
	slow := attach(t, r.Downstream(), true)
	fast := attach(t, r.Downstream(), true)
	slow.slow = true
	slow.join()
	fast.join()
	src.run()
	if src.id != 4 || len(slow.b[0])+len(fast.b[0]) != 0 {
		t.Fatal("upstream interest or premature acceptance")
	}
	src.e.Input(0, []byte{4, 2, 7, 0})
	slow.run()
	fast.run()
	if len(slow.b[0]) != 4 || len(fast.b[0]) != 4 {
		t.Fatal("missing response")
	}
	src.e.Remote(7, true)
	src.e.Input(7, []byte{0x58, 7, 1, 128})
	want := []byte{0x58, 0, 1, 128}
	for i := byte(0); i < 16; i++ {
		b := []byte{0, 1, i}
		want = append(want, b...)
		if n := src.e.Input(7, b); n != len(b) {
			t.Fatal(i, n)
		}
		b[2] = 255
		fast.run()
		slow.run()
		src.run()
	}
	if slow.resets == 0 || src.stops != 0 || !bytes.Equal(fast.b[7], want) {
		t.Fatalf("resets %d stops %d data %x", slow.resets, src.stops, fast.b[7])
	}
	kind, b, _, c := wire.Frame(slow.b[0][4:])
	if c != 0 || kind != wire.PublishDone || b[0] != 5 {
		t.Fatalf("slow outcome %x", slow.b[0])
	}
	src.e.End(7, nil)
	src.e.Input(0, []byte{11, 3, 2, 1, 0})
	src.e.End(0, nil)
	src.run()
	fast.run()
	if !bytes.Equal(fast.b[0][4:], []byte{11, 3, 2, 1, 0}) {
		t.Fatalf("fast outcome %x", fast.b[0])
	}
}

func TestLastOfferWithdrawn(t *testing.T) {
	r, err := relay.New(relay.Options{Authorize: func(zmoq.Session, zmoq.Track) bool { return true }})
	if err != nil {
		t.Fatal(err)
	}
	src := attach(t, r.Upstream(), false)
	p := attach(t, r.Downstream(), true)
	p.join()
	src.run()
	p.e.Stopped(0, zmoq.ErrCanceled)
	p.run()
	src.run()
	if src.stops != 1 {
		t.Fatal(src.stops)
	}
}
