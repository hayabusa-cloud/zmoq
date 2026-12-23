// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package core

import (
	"cmp"
	"time"

	"code.hybscloud.com/zmoq/internal/wire"
)

type receiver struct {
	earlyErr error
	stream
	gen, remaining, last          uint64
	group                         wire.Subgroup
	overrides                     wire.TimeoutOverrides
	fetch                         bool
	rid                           uint64
	cursor                        wire.Cursor
	classified, control, padding  bool
	early, paused, resume         bool
	active, committed, fin        bool
	unassigned, firstObject, seen bool
	deadline, first               time.Time
}

// HeaderStart reports when the first fragment of a split object or marker
// header arrived. It returns zero for a contiguous header and outside the
// matching OnObject or OnMarker callback.
func (s Subscription) HeaderStart() time.Time {
	if s.valid() && s.r.receiving != nil {
		return s.r.receiving.first
	}
	return time.Time{}
}

// SubgroupProgress gives the relay the physical stream and its preceding
// object during OnObject, or its final object during OnSubgroupEnd.
// A replacement can start mid-subgroup, with FirstObject false.
func SubgroupProgress(s Subscription) (stream, last uint64, seen bool) {
	d := s.r.receiving
	return d.id, d.last, d.seen
}

// FirstObject reports whether this active delivery carries the original
// first object of a live subgroup. Group.First describes the stream header
// and remains the same for every object on that stream.
func (h Delivery) FirstObject() bool {
	d := h.d
	return d != nil && d.gen == h.gen && d.active && d.firstObject
}

// Resume continues at the first byte not consumed by OnData.
func (h Delivery) Resume() error {
	d := h.d
	if d == nil || d.gen != h.gen || !d.active || d.e.closing || d.req.cause != nil {
		return ErrClosed
	}
	if !d.paused {
		return ErrState
	}
	d.paused = false
	d.resume = true
	d.e.readsDue.add(d.slot)
	d.e.wake()
	return nil
}

func (d *receiver) assign(r *request) {
	if d.unassigned {
		d.e.unassigned--
		d.unassigned = false
	} else if old := d.req; old != nil {
		old.active--
		// A filter change can release the last stream after request FIN.
		if old.done && old.drained() {
			d.e.requestsDue.add(old.slot)
			d.e.wake()
		}
	}
	d.req = r
	if r == nil {
		return
	}
	if d.group.DefaultPriority {
		d.group.Priority = r.priority
	}
	r.active++
}

func (d *receiver) waitForObject() {
	d.assign(nil)
	d.unassigned = true
	d.e.unassigned++
}

// Count a stream once its owner can no longer change. The active
// receiver still keeps that request alive until FIN or reset.
func (d *receiver) commit() {
	d.req.count++
	d.committed = true
}

func (d *receiver) bind(r *request) {
	d.e.incoming++
	if d.fetch {
		d.assign(r)
		d.commit() // The request ID identifies the owner even for a fill.
	} else if r.aliasNext != nil {
		// A split read must not give the alias head cancellation rights.
		if owner, multiple := r.groupOwner(d.group.Group); owner != nil && !multiple {
			d.assign(owner)
		} else {
			d.waitForObject()
		}
	} else {
		d.assign(r)
	}
	if d.early {
		d.e.early--
		d.early = false
		d.resume = true
		d.deadline = time.Time{}
	}
	if d.e.incoming > d.e.l.Subgroups {
		d.stop(ErrLimit)
	}
}

func (d *receiver) end(err error) {
	if !d.active {
		return
	}
	d.active = false
	d.paused = false
	if d.e.h.OnEnd != nil {
		// OnObject or the final OnData can cancel before completion.
		if err == nil {
			err = d.req.cause
			if err == nil && d.e.closing {
				err = d.e.err()
			}
		}
		d.e.h.OnEnd(Delivery{d, d.gen}, err)
	}
}
func (d *receiver) stop(err error) {
	if !d.fin {
		d.e.link.Stop(d.id, 1)
	}
	d.release(err)
}
func (d *receiver) release(err error) {
	e := d.e
	d.end(err)
	if d.early {
		e.early--
	}
	if d.req != nil || d.unassigned {
		e.incoming--
	}
	if d.unassigned {
		var owner *request
		if err != ErrFiltered {
			owner, _ = e.aliases[d.group.Alias].groupOwner(d.group.Group)
			if owner != nil {
				owner.assignments++
			}
		}
		d.assign(owner)
	}
	if r := d.req; r != nil {
		if !d.committed {
			d.commit() // Subgroup ended before the first object.
		}
		// Retire the charge before a callback can accept another alias.
		d.req = nil
		r.active--
		e.requestsDue.add(r.slot)
		if d.fetch {
			if r.kind == wire.Fetch && r.cause == nil && r.outcome == nil {
				r.done = true
				// A reset can precede the update decision. Keep the data
				// error unless the peer supplies a request error.
				if err != nil && r.pending == nil {
					r.cancel(err)
				} else if !r.fin {
					r.outcome = err
					r.deadline = time.Now().Add(e.l.DrainTimeout)
				}
			}
			if e.h.OnFetchEnd != nil {
				e.h.OnFetchEnd(Subscription{r.key()}, d.rid, err)
			}
		} else if e.h.OnSubgroupEnd != nil {
			d.first = time.Time{}
			r.receiving = d
			e.h.OnSubgroupEnd(Subscription{r.key()}, object(d.group, wire.Header{}).Group, err)
			r.receiving = nil
		}
		e.wake()
	}
	d.detach()
}

func (e *Engine) setup(kind uint64, b []byte) wire.Code {
	if !e.received {
		if kind != wire.Setup {
			return wire.Unexpected
		}
		route, c := wire.ParseSetup(b, e.open.Server && !e.open.WebTransport)
		if c != 0 {
			return c
		}
		if e.open.Server && !e.open.WebTransport {
			want := e.open.Route
			if want.Authority != "" && route.Authority != want.Authority {
				return wire.InvalidAuthority
			}
			if want.Path != "" && route.Path != want.Path {
				return wire.InvalidPath
			}
		}
		tokens, code := e.resolve(route.Tokens, true)
		if code != 0 {
			return code
		}
		if fn := e.h.AuthorizeSetup; fn != nil {
			if !fn(tokens) {
				return 2
			}
		} else if len(tokens) > 0 {
			return 2
		}
		e.peerRanges = route.MaxRanges
		e.received = true
		e.checkReady()
		return 0
	}
	if kind != wire.GoAway || e.draining {
		return wire.Unexpected
	}
	uri, ms, c := wire.ParseGoAway(b)
	if c != 0 {
		return c
	}
	if e.open.Server && uri != "" {
		return wire.RoleViolation
	}
	e.draining = true
	if e.h.OnGoAway != nil {
		e.h.OnGoAway(e.session(), uri, ms)
	}
	return 0
}

func (s *stream) parse() (int, wire.Code) {
	e, d := s.e, s.recv
	if d == nil || d.control {
		kind, b, n, c := wire.Frame(s.input)
		if c != 0 {
			return n, c
		}
		if d != nil {
			return n, e.setup(kind, b)
		}
		return n, s.req.message(kind, b)
	}
	if !d.classified {
		kind, n := wire.Read(s.input)
		if n > len(s.input) {
			return n, wire.Short
		}
		switch kind {
		case wire.Setup:
			if e.peerControl {
				return 0, wire.Protocol
			}
			e.peerControl = true
			d.control = true
			d.classified = true
			return s.parse()
		case wire.Padding:
			d.padding = true
			d.classified = true
			return n, 0
		}
		var c wire.Code
		if kind == wire.FetchStream {
			d.fetch = true
			d.rid, n, c = wire.ParseFetchHeader(s.input)
		} else {
			d.group, n, c = wire.ParseGroup(s.input)
		}
		if c != 0 {
			return n, c
		}
		d.classified = true
		if r := d.request(); r != nil {
			d.bind(r)
		} else if e.early < e.l.EarlyStreams {
			d.early = true
			e.readsDue.add(d.slot)
			e.early++
			d.deadline = time.Now().Add(e.l.DrainTimeout)
			e.wake()
		} else {
			d.stop(ErrLimit)
		}
		return n, 0
	}
	if d.fetch {
		return d.record()
	}
	first := !d.committed && d.group.First
	var limits *wire.TimeoutOverrides
	if first && d.group.Properties {
		limits = &d.overrides
	}
	h, n, c := wire.ParseObjectWithTimeouts(s.input, d.group.Properties, limits)
	if c != 0 {
		return n, c
	}
	if d.committed {
		if h.ID >= ^uint64(0)-d.last {
			return n, wire.Overflow
		}
		h.ID += d.last + 1
	} else {
		if d.group.ImplicitID {
			d.group.ID = h.ID
		}
		// Another subscription can acquire the alias after the stream header.
		if d.unassigned || e.aliases[d.group.Alias].aliasNext != nil {
			r := e.selectAlias(d.group, h, false)
			if r == nil {
				d.stop(ErrFiltered)
				return n, 0
			}
			if r != d.req {
				d.assign(r)
			}
		}
		d.commit()
	}
	d.firstObject = first
	d.req.observeObject(d.group.Group, h.ID, h.Status)
	m := object(d.group, h)
	m.timeouts = d.overrides.Timeouts
	m.hasObjectTimeout, m.hasSubgroupTimeout = d.overrides.HasObject, d.overrides.HasSubgroup
	d.begin(m)
	return n, 0
}
func (d *receiver) begin(h Object) {
	d.gen++
	d.active = true
	d.remaining = h.Size
	if d.e.h.OnObject != nil {
		d.req.receiving = d
		d.e.h.OnObject(Delivery{d, d.gen}, h)
		d.req.receiving = nil
	}
	d.first = time.Time{}
	d.last, d.seen = h.ID, true
	if d.remaining == 0 {
		d.end(nil)
	}
}

func object(g wire.Subgroup, h wire.Header) Object {
	return Object{Group: Group{ID: g.Group, Subgroup: g.ID, Priority: g.Priority, First: g.First, EndGroup: g.EndGroup, WithProperties: g.Properties}, ID: h.ID, Size: h.Size, Status: h.Status, Properties: h.Properties}
}

// Input consumes a prefix. Only incomplete framing and control bodies are copied.
func (e *Engine) Input(id uint64, p []byte) int {
	s := e.streams[id]
	if s == nil || e.closing {
		return len(p)
	}
	d := s.recv
	total := len(p)
	for len(p) > 0 && !e.closing && s.opened {
		if s.req != nil && s.req.cause != nil {
			return total
		}
		if d != nil {
			if d.padding {
				return total
			}
			if d.paused || d.early {
				if d.early && d.first.IsZero() {
					d.first = time.Now()
				}
				break
			}
			if d.active {
				n := int(min(uint64(len(p)), d.remaining))
				k := n
				if e.h.OnData != nil {
					k = e.h.OnData(Delivery{d, d.gen}, p[:n:n])
				}
				if k < 0 || k > n {
					e.fail(1)
					break
				}
				p = p[k:]
				d.remaining -= uint64(k)
				if k < n {
					d.paused = true
					break
				}
				if d.remaining == 0 {
					d.end(nil)
				}
				continue
			}
		}
		for {
			n, c := s.parse()
			if c == wire.Short {
				if len(p) == 0 {
					if d != nil && d.classified && !d.control && d.first.IsZero() {
						d.first = time.Now()
					}
					return total
				}
				m := min(len(p), n-len(s.input))
				s.input = append(s.input, p[:m]...)
				p = p[m:]
				continue
			}
			if c != 0 {
				e.fail(c)
				return total
			}
			s.input = s.input[:0]
			break
		}
	}
	return total - len(p)
}

// End reports FIN (nil) or a peer reset. Request FIN is independent of the response.
func (e *Engine) End(id uint64, err error) {
	s := e.streams[id]
	if s == nil || e.closing {
		return
	}
	if d := s.recv; d != nil {
		if d.control {
			e.fail(wire.ClosedControl)
			return
		}
		d.fin = true
		// Input discards the suffix after cancellation, even before Step.
		if d.req != nil && d.req.cause != nil {
			d.release(d.req.cause)
			return
		}
		if d.early && err != nil {
			d.earlyErr = err
			return
		}
		if err == nil {
			if !d.classified || d.active || len(d.input) != 0 {
				e.fail(wire.Truncated)
				err = e.err()
			} else if d.early {
				return
			}
		}
		d.release(err)
		return
	}
	r := s.req
	if r == nil {
		return
	}
	r.fin = true
	if r.kind == wire.Fetch && r.local && r.accepted && !r.fetchBound && r.outcome == nil {
		r.drain()
	}
	e.requestsDue.add(r.slot)
	// The peer can no longer answer our update. Stop any unsent suffix
	// and preserve an explicit reset or publication failure.
	if err == nil && r.pending != nil {
		err = cmp.Or(r.outcome, ErrState)
	}
	if err != nil {
		r.cancel(err)
		return
	}
	if r.local && r.watch() && r.accepted {
		r.done = true
	}
	var incomplete bool
	if r.local {
		incomplete = !r.answered || r.kind == wire.Subscribe && !r.done
	} else {
		incomplete = !r.seen || r.kind == wire.Publish && !r.done && !r.ending
	}
	if len(s.input) != 0 || incomplete {
		r.cancel(ErrState)
		return
	}
	e.wake()
}

// Datagram delivers a complete object with callback-scoped storage.
func (e *Engine) Datagram(b []byte) {
	if e.closing || !e.ready {
		return
	}
	if k, n := wire.Read(b); n <= len(b) && k == wire.Padding+1 {
		return
	}
	g, h, p, c := wire.ParseDatagram(b)
	if c != 0 {
		e.fail(c)
		return
	}
	if r := e.selectAlias(g, h, true); r != nil {
		r.observeObject(g.Group, h.ID, h.Status)
		if e.h.OnDatagram == nil {
			return
		}
		if g.DefaultPriority {
			g.Priority = r.priority
		}
		o := object(g, h)
		o.Datagram = true
		e.h.OnDatagram(Subscription{r.key()}, o, p[:len(p):len(p)])
	}
}
