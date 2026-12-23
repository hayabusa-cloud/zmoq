// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package core

import (
	"slices"
	"sort"
	"time"

	"code.hybscloud.com/zmoq/internal/wire"
)

// Link is serialized with the engine. A pending Write must complete once
// through Written, including if Reset or Close interrupts it. Report a
// completed write before delivering input that depends on its bytes.
type Link interface {
	Open(uni bool) (uint64, error)
	Write(id uint64, p []byte, fin bool) (int, error)
	Protect(id, end uint64)
	Reset(id, code uint64)
	Stop(id, code uint64)
	Resume(id uint64)
	Release(id uint64)
	Datagram(p []byte) error
	Close(code uint64)
	Wake()
}

type Opening struct {
	Server, WebTransport bool
	Route                wire.Route
	// TimedFinish requires a transport able to reset a submitted FIN.
	TimedFinish bool
}

const maxRequests = 4096

type Engine struct {
	tokens                          map[uint64]Token
	tokenBytes                      uint64
	h                               Handler
	l                               Limits
	open                            Opening
	link                            Link
	sendOrder                       []*sender
	receipts                        []receipt
	timed                           int
	requestsDue, readsDue, sendsDue workset
	parkedTimers, work              workset
	streams                         map[uint64]*stream
	control                         stream
	peerControl                     bool
	goingAway                       bool
	goAwayDue                       time.Time
	requests                        []request
	senders                         []sender
	receivers                       []receiver
	peerRanges                      uint64
	nextID, nextAlias               uint64
	ids                             []interval
	aliases                         map[uint64]*request
	peerParity                      uint64
	retained, early, incoming       int
	unassigned                      int // shared subgroups waiting for their first object
	datagram                        []byte
	ready, sent, received, draining bool
	closing, closed, local          bool
	cause                           error
	capacity, waitRequest, waitSend bool
	waitBytes                       int
}

type stream struct {
	slot   int
	e      *Engine
	id     uint64
	opened bool
	req    *request
	send   *sender
	recv   *receiver
	input  []byte
	tx     output
}

// Windows includes one dedicated peer control stream.
func (e *Engine) Windows() (uint64, uint64) { return uint64(e.l.Requests), uint64(len(e.receivers)) }

// New reserves separate stream tables so early data cannot consume control slots.
func New(o Opening, c Config, link Link) (*Engine, error) {
	l := c.Limits
	if l.Requests == 0 {
		l.Requests = 32
	}
	if l.Subgroups == 0 {
		l.Subgroups = 64
	}
	if l.EarlyStreams == 0 {
		l.EarlyStreams = 4
	}
	if l.PendingBytes == 0 {
		l.PendingBytes = 4 << 20
	}
	if l.DatagramBytes == 0 {
		l.DatagramBytes = 1200
	}
	if l.DrainTimeout == 0 {
		l.DrainTimeout = 5 * time.Second
	}
	if link == nil || l.Requests < 1 || l.Requests > maxRequests ||
		l.Subgroups < 1 || l.Subgroups > 4096 || l.EarlyStreams < 0 || l.EarlyStreams > 4096 ||
		l.PendingBytes < 1 || l.DatagramBytes < 1 || l.DatagramBytes > 65535 ||
		l.DrainTimeout < 0 || len(o.Route.Path)+len(o.Route.Authority) > wire.MaxControl-24 {
		return nil, ErrLimit
	}
	e := &Engine{
		l: l, h: c.Handler, open: o, link: link,
		streams:   make(map[uint64]*stream, l.Requests+l.Subgroups+2),
		requests:  make([]request, l.Requests*2),
		senders:   make([]sender, l.Subgroups),
		receivers: make([]receiver, l.Subgroups+l.EarlyStreams+1),
		ids:       make([]interval, 0, l.Requests*2), aliases: make(map[uint64]*request),
		datagram: make([]byte, 0, l.DatagramBytes),
	}
	e.initWorksets()
	// The second half holds deferred fills when group orders disagree.
	e.sendOrder = make([]*sender, 0, 2*len(e.senders))
	e.receipts = make([]receipt, 0, l.Subgroups)
	if o.Server {
		e.nextID = 1
	} else {
		e.peerParity = 1
	}
	e.control.e = e

	route := o.Route
	if o.Server || o.WebTransport {
		route = wire.Route{}
	}
	if !validParams(wire.Params{Tokens: &c.SetupTokens}, 0) {
		return nil, ErrLimit
	}
	setup := wire.Settings(nil, route.Path, route.Authority, wire.MaxRanges, l.TokenBytes, c.SetupTokens)
	_, body, _, framing := wire.Frame(setup)
	if framing != 0 {
		return nil, ErrLimit
	}
	if _, c := wire.ParseSetup(body, true); c != 0 {
		return nil, ErrState
	}
	e.control.queue(setup, false)
	return e, nil
}
func (e *Engine) wake() {
	if !e.closed {
		e.link.Wake()
	}
}
func (e *Engine) session() Session { return Session{e} }
func (e *Engine) fail(c wire.Code) {
	e.shutdown(&Error{Scope: "session", Code: uint64(c)}, true)
}
func (e *Engine) shutdown(err error, local bool) {
	if e.closing {
		return
	}
	e.cause, e.local, e.closing = err, local, true
	for i := range e.requests {
		if e.requests[i].used {
			e.requestsDue.add(i)
		}
	}
	for i := range e.receivers {
		if e.receivers[i].opened {
			e.readsDue.add(i)
		}
	}
	for i := range e.senders {
		if e.senders[i].used {
			e.sendsDue.add(i)
		}
	}
	e.wake()
}

// Lost records terminal transport failure. A pending result still owns its input.
func (e *Engine) Lost(err error) { e.shutdown(err, false); e.local = false }
func (e *Engine) err() error {
	if e.cause != nil {
		return e.cause
	}
	return ErrClosed
}
func (e *Engine) checkReady() {
	if e.ready || e.closing || !e.sent || !e.received {
		return
	}
	e.ready = true
	if e.h.OnReady != nil {
		e.h.OnReady(e.session())
	}
	e.wake()
}

func (s *stream) attach(id uint64) {
	s.id, s.opened = id, true
	s.e.streams[id] = s
}
func (s *stream) detach() {
	if s.opened {
		delete(s.e.streams, s.id)
		s.e.link.Release(s.id)
		s.opened = false
	}
}

// Remote introduces a peer-initiated stream before its first input.
func (e *Engine) Remote(id uint64, uni bool) {
	if e.closing {
		return
	}
	if _, ok := e.streams[id]; ok {
		e.fail(wire.Protocol)
		return
	}
	if !uni {
		r := e.request(false)
		if r == nil {
			e.link.Stop(id, 9)
			e.link.Reset(id, 9)
			e.link.Release(id)
			return
		}
		r.attach(id)
		return
	}
	for i := range e.receivers {
		d := &e.receivers[i]
		if !d.opened {
			*d = receiver{stream: stream{e: e, slot: i, input: d.input[:0]}, gen: d.gen + 1}
			d.recv = d
			d.attach(id)
			return
		}
	}
	e.link.Stop(id, 9)
	e.link.Release(id)
}

func (e *Engine) request(local bool) *request {
	base := 0
	if local {
		base = e.l.Requests
	}
	for i := base; i < base+e.l.Requests; i++ {
		r := &e.requests[i]
		if r.used {
			continue
		}
		*r = request{stream: stream{e: e, slot: i, input: r.input[:0]}, used: true, local: local, gen: r.gen + 1}
		r.req = r
		e.requestsDue.add(i)
		return r
	}
	return nil
}

// Keep exact peer history independently of the active request slots. A
// canceled stream can leave a permanent hole. Bound sparse history by the
// largest request table, even when the configured concurrency is small.
const maxIDRanges = 2 * maxRequests

type interval struct{ lo, hi uint64 }

func (e *Engine) record(id uint64) wire.Code {
	if id&1 != e.peerParity {
		return wire.InvalidID
	}
	v := id >> 1
	// Most arrivals extend the final run. Search only for reordered IDs.
	i := len(e.ids)
	if i != 0 && v <= e.ids[i-1].hi {
		i = sort.Search(i, func(j int) bool { return e.ids[j].hi >= v })
		if v >= e.ids[i].lo {
			return wire.InvalidID
		}
	}
	left := i > 0 && e.ids[i-1].hi+1 == v
	right := i < len(e.ids) && v+1 == e.ids[i].lo
	switch {
	case left && right:
		e.ids[i-1].hi = e.ids[i].hi
		e.ids = slices.Delete(e.ids, i, i+1)
	case left:
		e.ids[i-1].hi = v
	case right:
		e.ids[i].lo = v
	case len(e.ids) == maxIDRanges:
		return wire.Internal
	default:
		e.ids = slices.Insert(e.ids, i, interval{v, v})
	}
	return 0
}

func (e *Engine) available() {
	e.capacity = true
	e.wake()
}

func earlier(a, b time.Time) time.Time {
	if a.IsZero() || !b.IsZero() && b.Before(a) {
		return b
	}
	return a
}
func after(t time.Time, ms uint64) time.Time {
	if ms == 0 {
		return time.Time{}
	}
	return t.Add(time.Duration(min(ms, uint64((1<<63-1)/time.Millisecond))) * time.Millisecond)
}
