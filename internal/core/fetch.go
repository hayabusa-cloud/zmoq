// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package core

import (
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zmoq/internal/wire"
)

type Marker uint64

const (
	EndGroup Marker = wire.EndGroup
	EndTrack Marker = wire.EndTrack
	Missing  Marker = wire.Missing
	Unknown  Marker = wire.Unknown
	TimedOut Marker = wire.TimedOut
	Gone     Marker = wire.Gone
)

// FetchWriter serializes one FETCH or fill stream. Each successful send
// borrows its payload until its result. Markers have no payload.
type FetchWriter struct{ g Subgroup }

func (w FetchWriter) ID() (uint64, bool) {
	if !w.g.valid() {
		return 0, false
	}
	return w.g.s.rid, true
}

// Largest returns the largest location supplied when this FETCH or fill
// was reserved. It can lie beyond the requested range. Later live objects
// do not change it. The result is absent for an inactive writer or an
// accepted range with no supplied location.
func (w FetchWriter) Largest() (Location, bool) {
	if !w.g.valid() || w.g.s.fetchLast == nil {
		return Location{}, false
	}
	return *w.g.s.fetchLast, true
}

func (w FetchWriter) Publication() Publication {
	if !w.g.valid() {
		return Publication{}
	}
	return Publication{w.g.s.req.key()}
}

func (r *request) fetchSender(id uint64, p wire.Params, last *Location) (*sender, error) {
	e := r.e
	for i := range e.senders {
		a := &e.senders[i]
		if a.used {
			continue
		}
		*a = sender{stream: stream{e: e, req: r, slot: i}, gen: a.gen + 1, used: true, fetch: true, rid: id,
			cursor: wire.Cursor{Descending: p.Descending}, fetchFilter: p.Filter.Absolute(last),
			fetchFilters: p.Filters, fetchLast: ptrCopy(last), fetchPriority: p.Priority}
		a.send = a
		r.active++
		return a, nil
	}
	return nil, iox.ErrWouldBlock
}

// AcceptFetch reserves one response stream. Supply the actual largest object. A relay may omit it for a bounded range below the largest object.
// Only a largest location in the requested range is advertised to the peer.
func (o Offer) AcceptFetch(i Info) (FetchWriter, error) {
	if !o.valid() {
		return FetchWriter{}, ErrClosed
	}
	r := o.r
	if r.answered || r.kind != wire.Fetch {
		return FetchWriter{}, ErrState
	}
	f := r.params.Filter
	if i.Largest == nil && f.Mode != Between && f.Mode != ThroughGroup || i.Largest != nil && f.Mode != All && i.Largest.Before(f.Start) {
		return FetchWriter{}, ErrState
	}
	a, err := r.fetchSender(r.rid, r.params, i.Largest)
	if err != nil {
		r.e.waitSend = true
		return FetchWriter{}, err
	}
	if i.Largest != nil && !f.Contains(*i.Largest) {
		i.Largest = nil
	}
	if err := r.accept(i, false); err != nil {
		a.used = false
		r.active--
		return FetchWriter{}, err
	}
	return FetchWriter{Subgroup{a, a.gen}}, nil
}

// Timeout marks the rest of a known fetch range as timed out. The
// caller still finishes the stream after a successful submission.
func (w FetchWriter) Timeout(done Result) error { return w.Gap(TimedOut, done) }

// Gap marks the remaining range with one gap record. ErrFiltered means
// no gap remains. Finish the stream after either outcome.
func (w FetchWriter) Gap(kind Marker, done Result) error {
	switch kind {
	case Missing, Unknown, TimedOut, Gone:
	default:
		return ErrState
	}
	if !w.g.valid() {
		return ErrClosed
	}
	a := w.g.s
	var end Location
	f := a.fetchFilter
	switch {
	case a.fetchLast != nil && f.Contains(*a.fetchLast):
		end = *a.fetchLast
	case f.Mode == Between:
		end = f.End
	case f.Mode == ThroughGroup:
		end = Location{Group: f.End.Group, Object: ^uint64(0)}
	default:
		return ErrState
	}
	if a.cursor.Descending && end.Group > f.Start.Group {
		end = Location{Group: f.Start.Group, Object: ^uint64(0)}
	}
	c := a.cursor
	if c.Started && (c.Ended || c.Group == end.Group && c.Object >= end.Object) {
		return ErrFiltered
	}
	return w.Mark(kind, end, done)
}

// Send submits one record and preserves its original subgroup or datagram mode.
func (w FetchWriter) Send(o Object, data []byte, done Result) error {
	return w.send(o, data, time.Time{}, done)
}

// Forward submits an upstream object with its original receipt time.
// Waiting for acceptance or writer capacity counts toward MAX_CACHE_DURATION.
func (w FetchWriter) Forward(o Object, data []byte, received time.Time, done Result) error {
	if received.IsZero() || o.Size != uint64(len(data)) {
		return ErrState
	}
	return w.send(o, data, received, done)
}

func (w FetchWriter) send(o Object, data []byte, received time.Time, done Result) error {
	if o.Status != 0 {
		return ErrState
	}
	return w.write(wire.Record{Location: Location{Group: o.Group.ID, Object: o.ID}, Subgroup: o.Subgroup,
		Priority: o.Priority, Datagram: o.Datagram, Properties: o.Properties, Size: uint64(len(data))}, data, received, done)
}

// Mark submits a range or boundary marker.
func (w FetchWriter) Mark(m Marker, l Location, done Result) error {
	return w.mark(m, l, time.Time{}, done)
}

// ForwardMarker preserves the receipt time of a Missing or Gone range.
// Other markers carry no cacheable state.
func (w FetchWriter) ForwardMarker(m Marker, l Location, received time.Time, done Result) error {
	if received.IsZero() {
		return ErrState
	}
	if m != Missing && m != Gone {
		return w.Mark(m, l, done)
	}
	return w.mark(m, l, received, done)
}

func (w FetchWriter) mark(m Marker, l Location, received time.Time, done Result) error {
	if m == 0 {
		return ErrState
	}
	return w.write(wire.Record{Location: l, Marker: uint64(m)}, nil, received, done)
}

func (w FetchWriter) write(h wire.Record, buf []byte, received time.Time, done Result) error {
	if !w.g.valid() {
		return ErrClosed
	}
	a := w.g.s
	if done == nil || a.result != nil {
		return ErrState
	}
	if h.Marker == wire.EndGroup || h.Marker == wire.EndTrack {
		h.Location = a.cursor.Location
	}
	if !a.fetchFilter.Contains(h.Location) || a.fetchLast != nil && a.fetchLast.Before(h.Location) {
		return ErrFiltered
	}
	if h.Marker == 0 && a.fetchFilters != nil && !a.fetchFilters.Match(h.Subgroup, h.Object, h.Priority, h.Datagram, h.Properties, []byte(a.req.properties)) {
		return ErrFiltered
	}
	if err := a.capacity(len(buf), len(h.Properties)); err != nil {
		return err
	}
	b := a.header[:0]
	if !a.started {
		b = wire.AppendFetchHeader(b, a.rid)
	}
	out, c := wire.AppendRecord(b, a.cursor, h)
	if c != 0 {
		return ErrState
	}
	if !a.started {
		a.prefix = len(b)
	}
	a.cursor = a.cursor.Next(h)
	a.group = Group{ID: h.Group, Subgroup: h.Subgroup, Priority: h.Priority}
	a.startDue = a.req.forwardDeadline(received)
	a.submit(out, h.Object, buf, done, len(h.Properties))
	return nil
}

func (w FetchWriter) Finish() error { return w.g.Finish() }

// ResetWith ends this stream with a MOQT stream error code.
func (w FetchWriter) ResetWith(code uint64) error {
	return w.reset(&Error{Scope: "stream", Code: code})
}

func (w FetchWriter) Reset() error { return w.reset(ErrCanceled) }

func (w FetchWriter) reset(err error) error {
	a := w.g.s
	if a == nil || w.g.gen != a.gen || !a.used || a.cause != nil || a.resetAfterHeader != nil {
		return ErrClosed
	}
	if a.req.kind == wire.Fetch || a.prefix == 0 && (a.started || a.finishing) {
		a.abort(err)
		return nil
	}
	if a.prefix == 0 {
		b := wire.AppendFetchHeader(a.header[:0], a.rid)
		a.prefix = len(b)
		a.queue(b, false)
	}
	a.resetAfterHeader = err
	a.finishing = true
	a.startDue = time.Time{}
	a.e.sendsDue.add(a.slot)
	a.e.wake()
	return nil
}

// Resolve both ends against the advertised location. Live delivery can
// advance r.largest before either peer processes the decision.
func fillRange(p *wire.Params, last *Location) (Filter, bool) {
	fill := p.Fill
	if fill == nil || p.Paused || last == nil || fill.Filter.Mode == Next {
		return Filter{}, false
	}
	f := fill.Filter.Absolute(last)
	if f.Contains(*last) {
		return Filter{Mode: Between, Start: f.Start, End: *last}, true
	}
	return f, !last.Before(f.Start)
}
func (r *request) expectFill(id uint64, last *Location) {
	if _, ok := fillRange(&r.params, last); !ok {
		return
	}
	if r.fillOrder == nil {
		r.fillOrder = make(map[uint64]bool)
	}
	if len(r.fillOrder) >= r.e.l.Subgroups {
		r.cancel(ErrLimit)
		return
	}
	r.fillOrder[id] = r.params.Fill.Descending
}

// Reserve before committing the control response. A PUBLISH keeps the
// reservation across the peer decision and the OnPublished callback.
func (r *request) reserveFill(id uint64, params *wire.Params, last *Location) error {
	f, ok := fillRange(params, last)
	if !ok {
		return nil
	}
	p := *params.Fill
	p.Filter = f
	a, err := r.fetchSender(id, p, last)
	r.reservedFill = a
	return err
}

// A writer that never reached OnFill has no stream or callback to settle.
func (r *request) discardFill() {
	if a := r.reservedFill; a != nil {
		r.reservedFill = nil
		a.used = false
		r.active--
		if r.e.waitSend {
			r.e.waitSend = false
			r.e.available()
		}
	}
}

func (r *request) startFill() {
	a := r.reservedFill
	if a == nil {
		return
	}
	r.reservedFill = nil
	// Acceptance can resolve the track order and watch filters.
	p := *r.params.Fill
	p.Filter = a.fetchFilter
	if p.Filters == nil {
		p.Filters = r.params.Filters
	} else if r.params.Filters != nil {
		p.Filters = mergeFilters(r.params.Filters, p.Filters)
	}
	a.cursor.Descending, a.fetchFilters = p.Descending, p.Filters
	w := FetchWriter{Subgroup{a, a.gen}}
	if fn := r.e.h.OnFill; fn != nil {
		fn(Publication{r.key()}, w, *options(wire.Params{Fill: &p}).Fill)
	} else {
		_ = w.Reset()
	}
}

func (d *receiver) request() *request {
	e := d.e
	if !d.fetch {
		return e.alias(d.group.Alias, false)
	}
	for i := range e.requests {
		r := &e.requests[i]
		if !r.used || r.cause != nil || !r.subscriber() || !r.accepted && (r.kind != wire.Fetch || r.answered) {
			continue
		}
		if r.kind == wire.Fetch && r.rid == d.rid {
			if r.fetchBound {
				e.fail(wire.InvalidStream)
				return nil
			}
			r.fetchBound = true
			if r.outcome == nil {
				r.deadline = time.Time{}
			}
			d.cursor.Descending = r.params.Descending
			return r
		}
		if descending, ok := r.fillOrder[d.rid]; ok {
			delete(r.fillOrder, d.rid)
			d.cursor.Descending = descending
			return r
		}
	}
	return nil
}

func (d *receiver) record() (int, wire.Code) {
	h, n, c := wire.ParseRecord(d.input, d.cursor)
	if c != 0 {
		return n, c
	}
	d.cursor = d.cursor.Next(h)
	if h.Marker != 0 {
		if f := d.e.h.OnMarker; f != nil {
			d.req.receiving = d
			f(Subscription{d.req.key()}, d.rid, h.Location, Marker(h.Marker))
			d.req.receiving = nil
		}
		d.first = time.Time{}
		return n, 0
	}
	d.begin(Object{Group: Group{ID: h.Group, Subgroup: h.Subgroup, Priority: h.Priority}, ID: h.Object,
		Size: h.Size, Properties: h.Properties, Datagram: h.Datagram, Fetch: true, RequestID: d.rid})
	return n, 0
}
