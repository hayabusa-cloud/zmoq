// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package core

import (
	"slices"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zmoq/internal/wire"
)

// Update admits one ordered update. Wait for a successful OnUpdated before
// changing it again. Rejection ends the request.
func (s Subscription) Update(u Update) error { return s.key.update(u, nil) }
func (s Subscription) Pause() error          { return s.Update(Update{Paused: new(true)}) }
func (s Subscription) Resume() error         { return s.Update(Update{Paused: new(false)}) }

// Update requests a change to a watch. OnWatchUpdate reports acceptance.
// A rejection ends the watch through OnWatchEnd.
func (w Watch) Update(u Update) error { return w.key.update(u, nil) }

// SetPrefix requests a new prefix for namespace or track discovery.
// The old prefix remains in effect until the peer accepts the change.
func (w Watch) SetPrefix(ns []string) error { return w.key.update(Update{}, &ns) }

func (r *request) canUpdate() bool {
	return r.accepted && !r.done && !r.ending && r.outcome == nil &&
		!r.fin && !r.outFin && (!r.watch() || r.local)
}

func (k key) update(u Update, prefix *[]string) error {
	if !k.valid() {
		return ErrClosed
	}
	r := k.r
	e := r.e
	if !r.canUpdate() {
		return ErrState
	}
	if r.pending != nil {
		r.waiting = true
		return iox.ErrWouldBlock
	}
	if e.nextID > ^uint64(0)-2 || prefix != nil && (!wire.Valid(Track{Namespace: *prefix}) || reserved(Track{Namespace: *prefix})) {
		return ErrLimit
	}
	p := wire.Params{Priority: 128, Prefix: prefix, NewGroup: u.NewGroup, Fill: u.Fill.params(), Filters: filters(u.Filters)}
	var mask uint64
	if u.NewGroup != nil && !r.params.OmitProperties {
		if v, _ := wire.Property([]byte(r.properties), 48); v != 1 {
			return ErrState
		}
	}
	if u.Paused != nil {
		p.Paused = *u.Paused
		mask |= wire.Pause
	}
	if u.Priority != nil {
		p.Priority = *u.Priority
		mask |= wire.Priority
	}
	if u.Filter != nil {
		p.Filter = *u.Filter
		mask |= wire.LocationFilter
	}
	if u.ObjectTimeout != nil {
		p.ObjectTimeout = *u.ObjectTimeout
		mask |= 1 << 2
	}
	if u.SubgroupTimeout != nil {
		p.SubgroupTimeout = *u.SubgroupTimeout
		mask |= 1 << 6
	}
	if u.Tokens != nil {
		p.Tokens = &u.Tokens
	}
	if p.Filters != nil {
		if len(u.Filters) > wire.MaxRanges || e.peerRanges == 0 {
			return ErrState
		}
		for _, f := range u.Filters {
			if f.Kind < 37 || f.Kind > 41 {
				return ErrState
			}
		}
		p.Filters = mergeFilters(r.params.Filters, p.Filters)
	} else if p.Fill != nil && p.Fill.Filters != nil {
		p.Filters = r.params.Filters
	}
	if !validParams(p, e.peerRanges) {
		return ErrState
	}
	p.Filters = filters(u.Filters)
	raw := wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{ID: e.nextID, Params: p, Present: mask})
	_, b, _, c := wire.Frame(raw)
	if c != 0 {
		return ErrLimit
	}
	m, c := wire.ParseMessage(wire.RequestUpdate, r.kind, b)
	if c != 0 || m.Params.InvalidFilter {
		return ErrState
	}
	r.pending = &m
	e.nextID += 2
	r.send(raw, false)
	return nil
}

func (r *request) ackUpdate(kind uint64, b []byte) wire.Code {
	h, k := r.e.h, r.key()
	if kind == wire.RequestError {
		err, c := r.requestError(b)
		if c != 0 {
			return c
		}
		// A live subscription still expects PUBLISH_DONE. Close update
		// admission now and bound the wait for the peer's terminal event.
		r.pending, r.waiting, r.outcome = nil, false, err
		if r.kind == wire.Fetch || r.watch() {
			r.done = true
		}
		r.deadline = earlier(r.deadline, time.Now().Add(r.e.l.DrainTimeout))
		r.e.wake()
		if !r.watch() && h.OnUpdated != nil {
			h.OnUpdated(Subscription{k}, Info{}, err)
		}
		return 0
	}

	m, c := wire.ParseMessage(kind, wire.RequestUpdate, b)
	if c != 0 {
		return c
	}
	i := info(m)
	if i.Largest != nil {
		r.observe(i.Largest.Group, i.Largest.Object)
	}
	msg := r.pending
	r.commit(r.merged(msg.Params, msg.Present), msg.Present, i.Largest)
	r.expectFill(msg.ID, i.Largest)
	if msg.Params.Prefix != nil && !r.trim() {
		return 0
	}
	r.pending = nil
	if r.waiting {
		r.waiting = false
		if r.canUpdate() {
			r.e.available()
		}
	}
	if r.watch() {
		if h.OnWatchUpdate != nil {
			h.OnWatchUpdate(Watch{k}, k.Track().Namespace)
		}
	} else if h.OnUpdated != nil {
		h.OnUpdated(Subscription{k}, i, nil)
	}
	return 0
}

// One incoming update owns updateReply until its last byte is accepted.
// Count earlier frames, excluding notifications queued after the reply.
func (r *request) replyUpdate(b []byte, fin bool) {
	r.send(b, fin)
	r.replyDepth = uint8(len(r.backlog))
	if r.tx.active {
		r.replyDepth++
	}
}

func (r *request) rejectUpdate(code uint64) {
	if r.positionWait {
		r.clearPositionWait()
	}
	live := r.livePublisher()
	r.replyUpdate(wire.AppendResult(r.updateReply[:0], wire.RequestError, code, 0, ""), !live)
	switch {
	case live:
		r.endPublication(8, "", true)
	case r.subscriber():
		// Our FIN ends replies. Only the publisher can send PUBLISH_DONE,
		// which may already have arrived while the update was deferred.
		if r.outcome == nil {
			r.outcome = ErrDenied
		}
		if r.deadline.IsZero() {
			r.deadline = time.Now().Add(r.e.l.DrainTimeout)
		}
	default:
		r.ending, r.done = true, true
		r.outcome = ErrDenied
		r.interrupt(ErrDenied)
	}
}

// ResumeUpdate retries a deferred UpdatePosition on the owner. It can
// invoke OnFill and OnChange before returning. Another would-block keeps
// the original deadline. A nil result means the retry was admitted.
func (p Publication) ResumeUpdate() error {
	if !p.valid() {
		return ErrClosed
	}
	r := p.r
	if !r.positionWait || r.ending {
		return ErrState
	}
	if !time.Now().Before(r.deadline) {
		r.rejectUpdate(2)
		return ErrTimeout
	}
	// Keep the message and deadline if the position is still unavailable.
	r.positionWait = false
	r.applyUpdate(*r.deferred)
	if !r.positionWait {
		r.clearPositionWait()
	}
	return nil
}

func (r *request) clearPositionWait() {
	r.positionWait = false
	r.deferred = nil
	r.deadline = time.Time{}
}

func (r *request) checkUpdate(p, next *wire.Params) uint64 {
	t := r.track
	if p.Prefix != nil {
		t.Namespace = *p.Prefix
	}
	switch {
	case reserved(t) || !r.authorize(t, *next):
		return 1
	case r.ending:
		return 10 // Finish during authorization.
	case p.SubgroupTimeout != 0 && !r.e.open.TimedFinish:
		return 3
	case p.InvalidFilter || next.Filters != nil && !next.Filters.Valid(wire.MaxRanges):
		return 0x36
	case !p.Filter.Valid():
		return 0x11
	case !validFill(next.Fill, next.Filters, wire.MaxRanges):
		return 0x36
	case r.livePublisher() && !r.canTimeSubgroups(next.SubgroupTimeout):
		return 9 // EXCESSIVE_LOAD
	}
	return 0
}

func (r *request) waitPosition(m *wire.Message) {
	if r.deferred == nil {
		r.deferred = new(*m)
		r.deadline = time.Now().Add(r.e.l.DrainTimeout)
		r.e.requestsDue.add(r.slot)
		r.e.wake()
	}
	r.positionWait = true
}

func (r *request) applyUpdate(m wire.Message) {
	if r.ending {
		// Finish closed admission while the update still awaited a decision.
		r.rejectUpdate(10) // UNAVAILABLE
		return
	}
	h, k := r.e.h, r.key()
	next := r.merged(m.Params, m.Present)
	bad := r.checkUpdate(&m.Params, &next)
	// Cancellation during authorization takes precedence over either decision.
	if !k.valid() {
		return
	}
	if bad != 0 {
		r.rejectUpdate(bad)
		return
	}
	// One snapshot bounds both the live filter and the independent fill.
	last, known := r.largest, r.hasLargest
	if r.livePublisher() && h.UpdatePosition != nil {
		filter := r.filter
		if m.Present&wire.LocationFilter != 0 {
			filter = next.Filter
		}
		var err error
		last, known, err = h.UpdatePosition(Publication{k}, filter)
		switch {
		case !k.valid():
			return
		case r.ending:
			r.rejectUpdate(10)
			return
		case err == iox.ErrWouldBlock:
			r.waitPosition(&m)
			return
		case err == ErrDenied:
			r.rejectUpdate(1)
			return
		case err != nil:
			r.rejectUpdate(10)
			return
		case !r.canTimeSubgroups(next.SubgroupTimeout):
			// The position callback can open subgroups under the old settings.
			r.rejectUpdate(9) // EXCESSIVE_LOAD
			return
		}
	}
	ok := wire.Params{Priority: 128}
	if known && !r.watch() {
		ok.Largest = &last
	}
	if next.Fill != nil && r.livePublisher() {
		if r.reserveFill(m.ID, &next, ok.Largest) != nil || r.reservedFill != nil && h.OnFill == nil {
			r.rejectUpdate(9)
			return
		}
	}
	retime := next.ObjectTimeout != r.params.ObjectTimeout || next.SubgroupTimeout != r.params.SubgroupTimeout
	r.commit(next, m.Present, ok.Largest)
	if r.livePublisher() {
		r.largest, r.hasLargest = last, known
		r.recheck(retime)
	}
	r.replyUpdate(wire.AppendMessage(r.updateReply[:0], wire.RequestOK, wire.Message{Params: ok}), false)
	switch {
	case r.subscriber():
		r.reportState()
	case r.watch():
		if m.Params.Prefix != nil && !r.trim() {
			return
		}
		if h.OnWatchUpdate != nil {
			h.OnWatchUpdate(Watch{k}, k.Track().Namespace)
		}
	default:
		if r.livePublisher() {
			r.startFill()
		}
		if h.OnChange != nil && k.valid() {
			h.OnChange(Publication{k}, k.Options())
		}
	}
}

func (r *request) reportState() {
	if f := r.e.h.OnState; f != nil {
		s := Subscription{r.key()}
		f(s, s.Options(), r.info())
	}
}

func (r *request) recheck(retime bool) {
	for i := range r.e.senders {
		a := &r.e.senders[i]
		if !a.used || a.req != r || a.fetch || a.cause != nil {
			continue
		}
		if a.result != nil && !r.allows(a.group, a.last, false, a.props) {
			a.abort(ErrFiltered)
		} else if retime {
			a.objectTimeout = effectiveTimeout(r.params.ObjectTimeout, a.objectLimit)
			a.setTimer(a.updatedTimer(r.params.SubgroupTimeout))
		}
	}
}

// Notify reports the publisher's current pause state and location filter.
func (p Publication) Notify() error {
	if !p.valid() {
		return ErrClosed
	}
	r := p.r
	if !r.accepted || r.ending || !r.livePublisher() {
		return ErrState
	}
	if !r.canNotify() {
		return iox.ErrWouldBlock
	}
	// Resolve the start at the subscription decision. Reporting Next or
	// Relative against a newer largest object would move that start.
	f := r.filter
	if !f.Valid() {
		// Next at the final location has no absolute encoding.
		f = r.params.Filter
	}
	m := wire.Message{Present: wire.Pause | wire.LocationFilter, Params: wire.Params{
		Priority: 128, Paused: r.params.Paused, Filter: f, Largest: r.info().Largest,
	}}
	// Keep only the encoded frame while it waits for control credit.
	var buf [72]byte
	r.send(slices.Clone(wire.AppendMessage(buf[:0], wire.StateNotify, m)), false)
	return nil
}
