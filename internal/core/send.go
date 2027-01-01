// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package core

import (
	"runtime"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zmoq/internal/wire"
)

// An admitted end marker closes the live object sequence. The stream
// still accepts Finish or Reset until its owner chooses one.
type endMarker bool

func (m endMarker) Observe() bool                { return bool(m) }
func (m endMarker) Step(status uint64) endMarker { return m || status != 0 }

type sender struct {
	stream
	gen, last, rid   uint64
	resetAfterHeader error
	fetchLast        *Location
	fetchFilter      Filter
	fetchFilters     *Filters
	cursor           wire.Cursor
	charged          int
	props            []byte
	// The original first object fixes publisher limits. A nonzero effective
	// subgroup timeout owns one slot until reset or transfer to a receipt.
	objectLimit, subgroupLimit      uint64
	objectTimeout                   uint64
	timer                           finTimer
	fetchPriority                   byte
	fetch, used, started, finishing bool
	marker                          endMarker
	group                           Group
	header                          [72]byte
	prefix                          int
	result                          Result
	relayDone                       func(Group, error)
	cause                           error
	startDue, objectDue, finishDue  time.Time
}

func (g Group) wire(alias uint64) wire.Subgroup {
	return wire.Subgroup{Alias: alias, Group: g.ID, ID: g.Subgroup, Priority: g.Priority, First: g.First, EndGroup: g.EndGroup, Properties: g.WithProperties}
}

// LocationFilter returns the absolute location filter for an active publication.
// Relative and Next use the largest location at acceptance or the last filter
// change. Use Matches to include pause state and range filters as well.
func (p Publication) LocationFilter() (Filter, bool) {
	if !p.valid() || !p.r.accepted || p.r.ending || !p.r.livePublisher() {
		return Filter{}, false
	}
	return p.r.filter, true
}

// Matches reports whether the current subscription accepts this object.
// A match reserves no capacity. Each send checks the filter again.
func (p Publication) Matches(o Object) bool {
	return p.valid() && p.r.accepted && !p.r.ending && p.r.livePublisher() && p.r.allows(o.Group, o.ID, o.Datagram, o.Properties)
}

// OpenSubgroup reserves one send direction. Stream credit is acquired on first use.
// After Reset, wait for the outstanding result before reopening the same
// group and subgroup. If retirement is pending, retry on OnCapacity.
func (p Publication) OpenSubgroup(g Group) (Subgroup, error) {
	return RelayFIN{}.Open(p, g)
}

// Open reserves timer credit using the request in effect at the first
// upstream FIN, or the current request if the subgroup is still open.
func (fin RelayFIN) Open(p Publication, g Group) (Subgroup, error) {
	if !p.valid() || p.r.ending || !p.r.accepted || !p.r.livePublisher() {
		return Subgroup{}, ErrClosed
	}
	e := p.r.e
	// Keep the first free slot, but check every sender of this publication
	// for a duplicate key. Fills count toward active without owning a key.
	slot, remaining := -1, p.r.active
	for i := range e.senders {
		a := &e.senders[i]
		if !a.used {
			if slot < 0 {
				slot = i
			}
			if remaining == 0 {
				break
			}
			continue
		}
		if a.req != p.r {
			continue
		}
		remaining--
		if a.group.ID == g.ID && a.group.Subgroup == g.Subgroup && !a.fetch {
			// After the result, a canceled or filtered sender still holds
			// this key until retirement. Capacity signals its release.
			if a.result == nil && (a.cause == ErrCanceled || a.cause == ErrFiltered) {
				e.waitSend = true
				return Subgroup{}, iox.ErrWouldBlock
			}
			return Subgroup{}, ErrState
		}
	}
	timer := finTimer{ms: p.r.params.SubgroupTimeout}
	if !fin.At.IsZero() {
		timer = finTimer{ms: fin.requested, fixed: true}
	}
	if slot < 0 || timer.ms != 0 && e.timed == cap(e.receipts) {
		e.waitSend = true
		return Subgroup{}, iox.ErrWouldBlock
	}
	free := &e.senders[slot]
	*free = sender{stream: stream{e: e, req: p.r, slot: slot}, gen: free.gen + 1, used: true, group: g}
	free.send = free
	free.setTimer(timer)
	p.r.active++
	return Subgroup{free, free.gen}, nil
}

// A pending FIN closes admission but still allows a reset.
func (g Subgroup) live() bool {
	a := g.s
	return a != nil && a.used && a.gen == g.gen && !a.e.closing && a.cause == nil && a.req.cause == nil
}

func (g Subgroup) valid() bool { return g.live() && !g.s.finishing }

// Send borrows data only on success. Keep it immutable until done.
// Object IDs must increase strictly within the subgroup.
func (g Subgroup) Send(id uint64, data []byte, done Result) error {
	return g.SendStatus(id, 0, data, done)
}

// SendStatus can also send an empty end-of-group (3) or end-of-track (4) marker.
// After a marker is admitted, further objects return ErrState. Call Finish or Reset.
func (g Subgroup) SendStatus(id, status uint64, data []byte, done Result) error {
	return g.SendObject(id, status, nil, data, done)
}

// SendObject copies encoded properties and borrows data. Set WithProperties
// on the subgroup before the first object that may carry properties.
func (g Subgroup) SendObject(id, status uint64, props, data []byte, done Result) error {
	return g.send(id, status, props, data, nil, done)
}

// Forward preserves the upstream header timestamp across a relay queue.
// MAX_CACHE_DURATION limits the first handoff of the object. The object
// delivery timeout continues to apply to the remaining bytes.
func (g Subgroup) Forward(m Object, data []byte, received time.Time, done Result) error {
	return g.ForwardFrom(m, data, time.Time{}, received, done)
}

// ForwardFrom preserves both ends of a split header. Pass Subscription.HeaderStart
// as first and the OnObject time as received. A zero first uses received.
// Keep m from OnObject so a filtered suffix retains its original timeouts.
func (g Subgroup) ForwardFrom(m Object, data []byte, first, received time.Time, done Result) error {
	if m.Size != uint64(len(data)) || received.IsZero() || first.After(received) {
		return ErrState
	}
	if first.IsZero() {
		first = received
	}
	at := ingress{first: first, header: received, overrides: wire.TimeoutOverrides{
		Timeouts: m.timeouts, HasObject: m.hasObjectTimeout, HasSubgroup: m.hasSubgroupTimeout,
	}}
	return g.send(m.ID, m.Status, m.Properties, data, &at, done)
}

type ingress struct {
	first, header time.Time
	overrides     wire.TimeoutOverrides
}

func (g Subgroup) send(id, status uint64, props, data []byte, at *ingress, done Result) error {
	if !g.valid() {
		return ErrClosed
	}
	a := g.s
	if done == nil || a.result != nil || a.marker.Observe() || a.started && id <= a.last {
		return ErrState
	}
	if status != 0 && (status != 3 && status != 4 || len(data) > 0) {
		return ErrState
	}
	var limits wire.TimeoutOverrides
	if len(props) != 0 {
		var first *wire.TimeoutOverrides
		if !a.started && a.group.First {
			first = &limits
		}
		if !a.group.WithProperties || status != 0 || !wire.ValidProperties(props, first) {
			return ErrState
		}
	}
	if !a.req.allows(a.group, id, false, props) {
		return ErrFiltered
	}
	if err := a.capacity(len(data), len(props)); err != nil {
		return err
	}
	head := a.header[:0]
	delta := id
	if a.started {
		delta = id - a.last - 1
	} else {
		// A suffix starts a new stream, but its head cannot set new limits.
		if !a.group.First && at != nil {
			limits = at.overrides
		}
		if err := a.initTimeouts(limits); err != nil {
			return err
		}
		head = wire.AppendGroup(head, a.group.wire(a.req.alias))
		a.prefix = len(head)
	}
	headerBytes := len(head)
	head = wire.AppendObject(head, wire.Header{ID: delta, Size: uint64(len(data)), Status: status, Properties: props}, a.group.WithProperties)
	if len(props) > 0 {
		start := headerBytes + wire.Width(delta) + wire.Width(uint64(len(props)))
		end := start + len(props)
		a.props = head[start:end:end]
	}
	a.req.observeObject(a.group.ID, id, status)
	if at != nil && a.req.cacheBound {
		a.startDue = a.req.forwardDeadline(at.first)
	}
	if a.objectTimeout != 0 {
		var header time.Time
		if at != nil {
			header = at.header
		} else {
			header = time.Now()
		}
		a.objectDue = after(header, a.objectTimeout)
	}
	a.marker = a.marker.Step(status)
	a.submit(head, id, data, done, len(props))
	return nil
}

// EnableRelayProperties changes the encoding of a reserved sender without
// giving up its slot or timer credit. The first admission fixes the header.
func EnableRelayProperties(g Subgroup) error {
	if !g.valid() {
		return ErrClosed
	}
	if g.s.started {
		return ErrState
	}
	g.s.group.WithProperties = true
	return nil
}

// CheckRelayCapacity registers the same byte wait as ForwardFrom without
// reserving bytes or retiring the current writer. Retry on OnCapacity.
func CheckRelayCapacity(g Subgroup, payload, properties int) error {
	if !g.valid() {
		return ErrClosed
	}
	return g.s.capacity(payload, properties)
}

func (a *sender) capacity(n, m int) error {
	e := a.e
	if m > wire.MaxControl || n > e.l.PendingBytes-m {
		return ErrLimit
	}
	if n+m > e.l.PendingBytes-e.retained {
		if e.waitBytes == 0 || n+m < e.waitBytes {
			e.waitBytes = n + m
		}
		return iox.ErrWouldBlock
	}
	return nil
}

func (r *request) forwardDeadline(received time.Time) time.Time {
	if !r.cacheBound || received.IsZero() {
		return time.Time{}
	}
	// An explicit zero forbids a later start. An absent limit is unbounded.
	if r.cacheMS == 0 {
		return received
	}
	return after(received, r.cacheMS)
}

func (a *sender) submit(head []byte, id uint64, data []byte, done Result, m int) {
	e := a.e
	a.queue(head, false)
	a.tx.data = data
	a.charged = len(data) + m
	e.retained += a.charged
	a.last, a.started, a.result = id, true, done
	e.sendsDue.add(a.slot)
	e.wake()
}

// Finish submits FIN after any admitted object. Success closes admission.
// For an empty subgroup, see FinishAt for timer credit.
func (g Subgroup) Finish() error { return g.FinishAt(time.Now()) }

// ObserveFIN starts the delivery timer on a subgroup with at least one
// admitted object. A relay can forward queued objects until FinishAt.
// Pass the original upstream FIN time to both calls. Later timestamps
// cannot extend the deadline.
func (g Subgroup) ObserveFIN(received time.Time) error {
	if !g.valid() {
		return ErrClosed
	}
	a := g.s
	if received.IsZero() || !a.started {
		return ErrState
	}
	a.observeFIN(received)
	if !a.finishDue.IsZero() {
		a.e.parkedTimers.add(a.slot)
		a.e.wake()
	}
	return nil
}

// FinishAt preserves the instant when a relay learned of the upstream FIN.
// A zero time returns ErrState and leaves the subgroup open.
// An empty subgroup can need timer credit for the track default. On
// iox.ErrWouldBlock, retry with the same instant after OnCapacity.
func (g Subgroup) FinishAt(received time.Time) error {
	if !g.valid() {
		return ErrClosed
	}
	if received.IsZero() {
		return ErrState
	}
	a := g.s
	if !a.started && !a.fetch && a.req.timeouts.Subgroup != 0 {
		if err := a.initTimeouts(wire.TimeoutOverrides{}); err != nil {
			return err
		}
	}
	a.finishing = true
	a.observeFIN(received)
	if !a.started {
		var h []byte
		if a.fetch {
			h = wire.AppendFetchHeader(a.header[:0], a.rid)
		} else {
			h = wire.AppendGroup(a.header[:0], a.group.wire(a.req.alias))
		}
		a.prefix = len(h)
		a.queue(h, true)
	} else {
		a.tx.fin = true
		// A runnable write already has a turn, possibly inside Allow.
		if a.runnable() {
			return nil
		}
		a.tx.active = true
	}
	a.reschedule()
	return nil
}

// FinishRelay reports retirement of the sender key, which can outlive
// both the last payload result and the admission of the FIN.
func FinishRelay(g Subgroup, at time.Time, done func(Group, error)) error {
	if err := g.FinishAt(at); err != nil {
		return err
	}
	g.s.relayDone = done
	return nil
}

// A new FIN or write result can change a deadline without giving the
// stream credit. A terminal result always needs a turn for settlement.
func (a *sender) reschedule() {
	e := a.e
	// A queued turn already observes the latest progress and deadline.
	if e.sendsDue.has(a.slot) {
		return
	}
	switch {
	case a.cause != nil || !a.tx.pending && (!a.tx.waiting || a.resetAfterHeader != nil):
		e.sendsDue.add(a.slot)
	case a.timed():
		e.parkedTimers.add(a.slot)
	case e.parkedTimers.has(a.slot):
		e.parkedTimers.remove(a.slot)
	default:
		return
	}
	e.wake()
}

// Reset interrupts this direction. An admitted send still has one result.
func (g Subgroup) Reset() error {
	if !g.live() {
		return ErrClosed
	}
	g.s.abort(ErrCanceled)
	return nil
}

// The first failure fixes the error. A pending write can still add bytes.
func (a *sender) setCause(err error) bool {
	if a.cause != nil {
		return false
	}
	a.cause = err
	// A callback can arm a FIN timer during the current turn.
	a.e.parkedTimers.remove(a.slot)
	return true
}

// An external abort needs a turn to reset the stream.
func (a *sender) abort(err error) {
	if a.setCause(err) {
		a.reschedule()
	}
}

func streamResetCode(err error) uint64 {
	switch cause := err.(type) {
	case publicationReset:
		return uint64(cause)
	case *Error:
		if cause.Scope == "stream" {
			return cause.Code
		}
		return uint64(resetForPublication(cause.Code))
	}
	if err == ErrTimeout {
		return 2
	}
	return 1
}

// receipt retains a bounded post-FIN reset obligation without stalling PUBLISH_DONE.
type receipt struct {
	id    uint64
	owner key
	until time.Time
}

// Keep the earliest deadline first, including during in-place compaction.
// The owner can then skip the remaining receipts until one expires.
func appendReceipt(live []receipt, r receipt) []receipt {
	if len(live) > 0 && r.until.Before(live[0].until) {
		live[0], r = r, live[0]
	}
	return append(live, r)
}

func (a *sender) timed() bool {
	return !a.startDue.IsZero() || !a.objectDue.IsZero() || !a.finishDue.IsZero()
}

func (a *sender) deadline() time.Time {
	return earlier(a.startDue, earlier(a.objectDue, a.finishDue))
}

func (a *sender) settle(n int, data []byte, cause error) {
	e := a.e
	done := a.result
	e.retained -= a.charged
	a.props = nil
	a.result = nil
	a.objectDue = time.Time{}
	if e.waitBytes != 0 && e.waitBytes <= e.l.PendingBytes-e.retained {
		e.waitBytes = 0
		e.available()
	}
	done(n, cause)
	runtime.KeepAlive(data)
}

// A fill shares its request stream with live delivery. Preserve just the
// uncommitted FETCH_HEADER suffix so the peer can associate the reset.
func (a *sender) trimFill() {
	if a.prefix == 0 {
		a.setCause(a.resetAfterHeader)
		return
	}
	t := &a.tx
	t.fin = false
	if a.result != nil {
		data := t.data
		t.data = nil
		t.head = t.head[:t.cursor.Offset+a.prefix]
		t.cursor.Header = len(t.head)
		a.settle(0, data, a.resetAfterHeader)
		// The result can close the session before the header is handed off.
		if a.e.closing {
			a.setCause(a.e.err())
		}
	}
}

func (a *sender) expire() {
	if a.fetch && a.req.kind != wire.Fetch && a.prefix > 0 && !a.startDue.IsZero() && a.cause == nil {
		a.startDue = time.Time{}
		a.finishing = true
		a.resetAfterHeader = ErrTimeout
		a.trimFill()
		return
	}
	a.setCause(ErrTimeout)
}

func (a *sender) step(now time.Time) {
	e := a.e
	if e.closing {
		a.setCause(e.err())
	}
	if a.resetAfterHeader != nil && a.cause == nil {
		// A borrowed header may include the first record. Written must
		// commit its exact prefix before we can shorten the remaining span.
		if a.tx.pending {
			return
		}
		a.trimFill()
	}
	if a.timed() && !now.Before(a.deadline()) {
		a.expire()
	}
	if allow := e.h.Allow; a.cause == nil && a.tx.active && allow != nil {
		resetting := a.resetAfterHeader != nil
		allowed := allow(Attempt{
			Publication: Publication{a.req.key()},
			Group:       a.group,
			ID:          a.last,
			Accepted:    a.tx.cursor.Observe(),
		})
		switch {
		case e.closing:
			a.setCause(e.err())
		case !allowed:
			a.setCause(ErrDenied)
		case !resetting && a.resetAfterHeader != nil:
			// Reset scheduled a turn to trim the fill before the next write.
			return
		}
	}
	if a.cause == nil && a.timed() && !time.Now().Before(a.deadline()) {
		a.expire()
	}
	if a.cause == nil && a.tx.active {
		if err := a.write(); err != nil {
			a.setCause(err)
		}
	}
	if a.resetAfterHeader != nil && !a.tx.active && a.cause == nil {
		a.setCause(a.resetAfterHeader)
	}
	if a.cause != nil {
		a.abortIO(streamResetCode(a.cause))
		if a.tx.pending {
			e.sendsDue.remove(a.slot)
			return
		}
	} else if a.tx.active {
		return
	}
	if a.result != nil {
		n, data, cause := a.tx.cursor.Observe(), a.tx.data, a.cause
		a.tx = output{cursor: a.tx.cursor}
		a.settle(n, data, cause)
		if a.result != nil || cause == nil && a.cause != nil {
			return
		}
		if a.cause == nil && (!a.finishing || a.tx.active) {
			return
		}
	}
	if a.cause == nil {
		if !a.finishing {
			return
		}
		if !a.finishDue.IsZero() {
			e.receipts = appendReceipt(e.receipts, receipt{a.id, a.req.key(), a.finishDue})
		}
	}
	if a.cause != nil && a.timer.Observe() != 0 {
		e.releaseTimer()
	}
	a.detach()
	a.used = false
	closed := FetchWriter{Subgroup{a, a.gen}}
	a.req.active--
	// Rejecting an update resets the data stream but still owes the reply.
	if a.fetch && a.req.kind == wire.Fetch && !a.req.ending {
		if a.cause != nil {
			a.req.cancel(a.cause)
		} else {
			a.req.ending = true
		}
	}
	e.requestsDue.add(a.req.slot)
	e.wake()
	// A retired stream also invalidates an outstanding byte-credit wait.
	if e.waitSend || a.cause != nil && e.waitBytes != 0 {
		e.waitSend = false
		e.available()
	}
	if done := a.relayDone; done != nil {
		a.relayDone = nil
		done(a.group, a.cause)
	} else if a.fetch && e.h.OnFetchClosed != nil {
		e.h.OnFetchClosed(closed, a.cause)
	}
}

// Datagram submits one complete object. The transport copies it on success.
// An unavailable datagram queue is lossy and never retains caller data.
func (p Publication) Datagram(g Group, id uint64, data []byte) error {
	return p.DatagramObject(g, id, 0, nil, data)
}

// DatagramObject sends optional properties or an empty status marker.
func (p Publication) DatagramObject(g Group, id, status uint64, props, data []byte) error {
	return p.datagram(g, id, status, props, data, time.Time{})
}

// ForwardDatagram sends one upstream datagram using its original receipt time.
// An expired datagram returns ErrTimeout without borrowing data.
func (p Publication) ForwardDatagram(o Object, data []byte, received time.Time) error {
	if received.IsZero() || o.Size != uint64(len(data)) {
		return ErrState
	}
	return p.datagram(o.Group, o.ID, o.Status, o.Properties, data, received)
}

func (p Publication) datagram(g Group, id, status uint64, props, data []byte, received time.Time) error {
	if !p.valid() || p.r.ending || !p.r.accepted || !p.r.livePublisher() {
		return ErrClosed
	}
	if status != 0 && (status != 3 && status != 4 || len(data) != 0 || len(props) != 0 || g.EndGroup) {
		return ErrState
	}
	var limits wire.TimeoutOverrides
	if len(props) != 0 && !wire.ValidProperties(props, &limits) {
		return ErrState
	}
	if !p.r.allows(g, id, true, props) {
		return ErrFiltered
	}
	r := p.r
	e := r.e
	due := r.forwardDeadline(received)
	object, subgroup := r.publisherLimits(limits)
	object = effectiveTimeout(r.params.ObjectTimeout, object)
	subgroup = effectiveTimeout(r.params.SubgroupTimeout, subgroup)
	if object != 0 || subgroup != 0 {
		if received.IsZero() {
			received = time.Now()
		}
		due = earlier(due, earlier(after(received, object), after(received, subgroup)))
	}
	if allow := e.h.Allow; allow != nil {
		allowed := allow(Attempt{Publication: p, Group: g, ID: id})
		if !p.valid() || r.ending {
			return ErrClosed
		}
		if !allowed {
			return ErrDenied
		}
	}
	if len(props) > e.l.DatagramBytes {
		return ErrLimit
	}
	b := wire.AppendDatagramObject(e.datagram[:0], g.wire(p.r.alias), wire.Header{ID: id, Status: status, Properties: props})
	if len(b)+len(data) > e.l.DatagramBytes {
		return ErrLimit
	}
	b = append(b, data...)
	if !due.IsZero() && !time.Now().Before(due) {
		return ErrTimeout
	}
	err := e.link.Datagram(b)
	if err == nil {
		p.r.observeObject(g.ID, id, status)
	}
	return err
}
