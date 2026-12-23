// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package relay

import (
	"cmp"
	"slices"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zmoq"
)

// A transfer consumes one upstream FETCH and one downstream FETCH or fill.
// Its queue shares the fixed object pool with live delivery.
type transfer struct {
	r      *Relay
	track  zmoq.Track
	offer  zmoq.Offer
	sub    zmoq.Subscription
	writer zmoq.FetchWriter
	info   zmoq.Info
	filter zmoq.Filter
	gap    zmoq.Marker
	short  *shortHistory

	// The downstream writer can cover more than the upstream reply.
	sourceEnd zmoq.Location
	live      *interest

	// Consume distinct in-range observations in delivery order.
	expected []zmoq.Location
	inline   [2]zmoq.Location
	greatest zmoq.Location // track maximum, including admitted objects
	beyond   zmoq.Location // later object in the response's final group
	last     zmoq.Location // last admitted upstream record in delivery order

	queue   []record
	pending *frame
	head, n int
	done    zmoq.Result

	started, lastWasObject bool
	descending, filtered   bool
	ready, busy, waiting   bool
	ended, closed          bool
}

// A short response can leave newer groups and part of its final group
// uncovered. Keep at most two descending gap endpoints.
type shortHistory struct {
	missing [2]zmoq.Location
	n       int
}

type record struct {
	frame    *frame
	marker   zmoq.Marker
	location zmoq.Location
	received time.Time
}

// An advertised maximum selects a source. Each known position can still
// contradict a gap, even after another publisher reaches a later group.
func (x *transfer) expect(i *interest, last zmoq.Location, reported bool) {
	x.sourceEnd = last
	x.expected = x.inline[:0]
	add := func(at zmoq.Location) {
		if x.greatest.Before(at) {
			x.greatest = at
		}
		if last.Before(at) {
			// Only the final group can extend past the response interval.
			if at.Group == last.Group && x.beyond.Before(at) {
				x.beyond = at
			}
		} else if x.filter.Contains(at) {
			// The reply, reserved fill and live position often coincide.
			// Limit the linear check to the two inline slots.
			if len(x.expected) <= len(x.inline) && slices.Contains(x.expected, at) {
				return
			}
			x.expected = append(x.expected, at)
		}
	}
	if reported {
		add(last)
	}
	if at, ok := x.writer.Largest(); ok {
		add(at) // A fill keeps its original snapshot.
	}
	x.live = i
	if i != nil {
		for at := range i.positions {
			add(at)
		}
	}
	if len(x.expected) > 1 {
		slices.SortFunc(x.expected, x.order)
		x.expected = slices.Compact(x.expected)
	}
}

// Descending delivery reverses groups only.
func (x *transfer) order(a, b zmoq.Location) int {
	if a.Group == b.Group {
		return cmp.Compare(a.Object, b.Object)
	}
	if x.descending {
		return cmp.Compare(b.Group, a.Group)
	}
	return cmp.Compare(a.Group, b.Group)
}

// A later live FIN must cover an admitted copy. History alone never
// creates a reader or displaces a live entry.
func (i *interest) noteFetched(m zmoq.Object) {
	if i == nil || m.Datagram {
		return
	}
	key := subgroupID(m.Group)
	if j, ok := i.groups[key]; ok && j.observe(m.ID, m.Status) {
		i.groups[key] = j
	}
}

// A live object can arrive after FETCH_OK, even while the writer is
// blocked. Check only the interval this record declares absent. A nil
// record represents the tail at a clean, unfiltered FIN.
func (x *transfer) contradictsLive(v *record) bool {
	if x.live == nil {
		return false
	}
	if v != nil {
		switch v.marker {
		case zmoq.EndGroup, zmoq.EndTrack:
			// These boundaries apply even beyond the request's upper limit.
			if x.lastWasObject && x.live.ends.excludes(v.location) {
				return true
			}
			for at := range x.live.positions {
				if (v.marker == zmoq.EndTrack || at.Group == v.location.Group) && v.location.Before(at) {
					return true
				}
			}
			return false
		case zmoq.Missing:
			// The endpoint itself is also missing.
		case 0:
			if x.filtered || x.started && v.location.Group == x.last.Group && v.location.Object == x.last.Object+1 {
				return false
			}
		default:
			return false
		}
	}
	for at := range x.live.positions {
		if x.sourceEnd.Before(at) || !x.filter.Contains(at) || x.started && x.order(at, x.last) <= 0 {
			continue
		}
		if v == nil || x.order(at, v.location) < 0 || v.marker == zmoq.Missing && at == v.location {
			return true
		}
	}
	return false
}

// Propose the remaining positions without advancing past a blocked write.
func (x *transfer) remaining(v *record) ([]zmoq.Location, bool) {
	// Only the relay may extend a short response with Unknown.
	if x.sourceEnd.Before(v.location) {
		return nil, false
	}
	if i := x.live; i != nil && v.frame != nil {
		if m := v.frame.meta; !m.Datagram {
			if j, ok := i.groups[subgroupID(m.Group)]; ok && !j.accepts(m) {
				return nil, false
			}
		}
		if i.ends.excludes(v.location) || i.replicas != nil && !i.replicas.matches(v.location, v.frame) {
			return nil, false
		}
	}
	left := x.expected
	switch v.marker {
	case zmoq.EndTrack:
		return left, !v.location.Before(x.greatest)
	case zmoq.EndGroup:
		// Object IDs increase within a group. Any later position in this
		// group must be next in the interval or beyond its upper bound.
		if len(left) != 0 && left[0].Group == v.location.Group {
			return nil, false
		}
		return left, x.beyond.Group != v.location.Group || !v.location.Before(x.beyond)
	}
	for len(left) != 0 && x.order(left[0], v.location) <= 0 {
		// A range marker covers its endpoint. An object leaves an
		// implicit gap before it, meaning Unknown only with range filters.
		if v.marker == zmoq.Missing || v.frame != nil && v.location != left[0] && !x.filtered {
			return nil, false
		}
		left = left[1:]
	}
	return left, true
}

func (r *Relay) fetch(o zmoq.Offer, t zmoq.Track) {
	if !r.o.Authorize(o.Session(), t) {
		_ = o.Reject(1, "")
		return
	}
	opts := o.Options()
	if opts.Immediate {
		src, last, known := r.find(t).selectSource(opts.Filter, true)
		if src == nil {
			_ = o.Reject(2, "")
			return
		}
		if !known || last.Before(opts.Filter.Start) {
			_ = o.Reject(0x11, "")
			return
		}
		w, err := o.AcceptFetch(zmoq.Info{Properties: src.i.properties, Largest: &last})
		if err != nil {
			_ = o.Reject(9, "")
			return
		}
		settle(w, zmoq.TimedOut)
		return
	}
	if opts.FillTimeout != 0 {
		_ = o.Wait(opts.FillTimeout)
	}
	opts.Tokens = nil
	opts.OmitProperties = false
	if !r.retrieve(o, zmoq.FetchWriter{}, t, opts) {
		_ = o.Reject(10, "")
	}
}
func settle(w zmoq.FetchWriter, gap zmoq.Marker) {
	if err := w.Gap(gap, func(int, error) {}); err != nil && err != zmoq.ErrFiltered {
		_ = w.Reset()
		return
	}
	_ = w.Finish()
}
func (r *Relay) fill(p zmoq.Publication, w zmoq.FetchWriter, f zmoq.Fill) {
	if f.Immediate {
		settle(w, zmoq.TimedOut)
		return
	}
	t := p.Track()
	opts := zmoq.Options{Priority: f.Priority, Filter: f.Filter, Filters: f.Filters, Descending: f.Descending, FillTimeout: f.Timeout}
	if !r.o.Authorize(p.Session(), t) {
		_ = w.Reset()
	} else if !r.retrieve(zmoq.Offer{}, w, t, opts) {
		settle(w, zmoq.Unknown)
	}
}
func (r *Relay) retrieve(o zmoq.Offer, w zmoq.FetchWriter, t zmoq.Track, opts zmoq.Options) bool {
	if len(r.history) >= r.o.Consumers {
		return false
	}
	var src zmoq.Session
	if s, _, known := r.find(t).selectSource(opts.Filter, true); known {
		src = s.sub.Session()
	} else {
		src = r.publisher(t)
	}
	sub, err := src.Fetch(t, opts)
	if err != nil {
		return false
	}
	if opts.FillTimeout != 0 {
		const maxMS = uint64((1<<63 - 1) / time.Millisecond)
		_ = sub.SetDeadline(time.Now().Add(time.Duration(min(opts.FillTimeout, maxMS)) * time.Millisecond))
	}
	x := &transfer{
		r: r, track: t, offer: o, sub: sub, writer: w, queue: make([]record, r.o.Queue),
		filter: opts.Filter, descending: opts.Descending, filtered: len(opts.Filters) != 0,
	}
	x.done = x.complete
	r.history[sub] = x
	if w != (zmoq.FetchWriter{}) {
		r.writers[w] = x
	}
	return true
}
func (x *transfer) accept(err error) {
	if err != nil {
		x.end(err)
		return
	}
	x.ready = true
	if x.writer == (zmoq.FetchWriter{}) {
		// The upstream request may finish while the downstream session
		// waits for a writer slot. Keep the original decision until then.
		x.info.Properties = x.sub.Properties()
	} else if c := x.r.pubs[x.writer.Publication()]; c == nil || !c.i.acceptsLifetime(x.sub.Properties()) {
		// A fill inherits the live grant. Discard provisional records before
		// reporting the unknown interval on that stream.
		x.discard()
		_ = x.sub.Cancel()
		x.end(zmoq.ErrCanceled)
		return
	}
	x.resolveEnd()
	x.pump()
}

func (x *transfer) resolveEnd() {
	end := filterEnd(x.filter)
	last, reported := x.sub.Largest()
	if !reported {
		// Omission covers the requested interval without asserting
		// that an object exists at its upper bound.
		last = end
	}
	i := x.r.find(x.track)
	if reported && i != nil && !i.admitPosition(last) {
		return
	}
	x.expect(i, last, reported)
	if x.writer == (zmoq.FetchWriter{}) {
		// AcceptFetch retains a position beyond the cap but omits it
		// on the wire. An older live position cannot shorten a full reply.
		if _, live, known := i.selectSource(x.filter, true); known && last.Before(live) {
			x.info.Largest = new(live)
		} else if reported {
			x.info.Largest = new(last)
		}
		if x.info.Largest != nil && x.info.Largest.Before(end) {
			end = *x.info.Largest
		}
	}
	if !last.Before(end) {
		return
	}
	s := &shortHistory{}
	x.short = s
	if !x.descending {
		return
	}
	// Descending reverses groups, not objects. Mark any newer groups
	// before forwarding data, then the tail of the source's last group
	// before crossing into older groups.
	if last.Group < end.Group {
		first := zmoq.Location{Group: last.Group + 1, Object: ^uint64(0)}
		if first.Group == end.Group {
			first = end
		}
		s.missing[0] = first
		s.n++
		end = zmoq.Location{Group: last.Group, Object: ^uint64(0)}
	}
	if last.Before(end) {
		s.missing[s.n] = end
		s.n++
	}
}

func (x *transfer) session() zmoq.Session {
	if x.offer != (zmoq.Offer{}) {
		return x.offer.Session()
	}
	return x.writer.Publication().Session()
}

func (x *transfer) openWriter() bool {
	// A live boundary can arrive while this offer waits for capacity.
	if x.info.Largest != nil && x.live != nil && !x.live.admitPosition(*x.info.Largest) {
		return false
	}
	if !x.r.o.Authorize(x.offer.Session(), x.track) {
		_ = x.offer.Reject(1, "")
		x.stop()
		return false
	}
	w, err := x.offer.AcceptFetch(x.info)
	if err == iox.ErrWouldBlock {
		x.waiting = true
		return false
	}
	if err != nil {
		x.stop()
		return false
	}
	x.writer = w
	x.info = zmoq.Info{}
	x.r.writers[w] = x
	return true
}

func (r *Relay) marker(s zmoq.Subscription, _ uint64, l zmoq.Location, m zmoq.Marker) {
	if x := r.history[s]; x != nil {
		received := s.HeaderStart()
		if received.IsZero() {
			received = time.Now()
		}
		x.push(record{marker: m, location: l, received: received})
	}
}
func (r *Relay) fetchClosed(w zmoq.FetchWriter, _ error) {
	if x := r.writers[w]; x != nil {
		x.stop()
	}
}
func (x *transfer) push(v record) {
	if x.closed {
		return
	}
	if x.n == len(x.queue) {
		x.stop()
		return
	}
	if f := v.frame; f != nil {
		f.refs++
		v.location = zmoq.Location{Group: f.meta.Group.ID, Object: f.meta.ID}
		v.received = f.first
		if v.received.IsZero() {
			v.received = f.received
		}
	}
	x.queue[(x.head+x.n)%len(x.queue)] = v
	x.n++
	x.pump()
}
func (x *transfer) pop() record {
	v := x.queue[x.head]
	x.queue[x.head] = record{}
	x.head = (x.head + 1) % len(x.queue)
	x.n--
	return v
}
func (x *transfer) end(err error) {
	x.ended = true
	if isMalformedTrack(err) {
		x.r.malformed(x.track)
		return
	}
	if !x.ready {
		// Data arriving ahead of a refusal never becomes authoritative.
		x.discard()
		if x.writer == (zmoq.FetchWriter{}) {
			if err == zmoq.ErrTimeout {
				_ = x.offer.Reject(2, "")
			} else {
				reject(x.offer, err)
			}
			x.stop()
			return
		}
		x.ready = true
	}
	if err != nil {
		x.gap = zmoq.Unknown
		e, ok := err.(*zmoq.Error)
		if err == zmoq.ErrTimeout || ok && e.Code == 2 && (e.Scope == "stream" || e.Scope == "stop" || e.Scope == "request") {
			x.gap = zmoq.TimedOut
		}
	}
	x.pump()
}

func (x *transfer) stop() { x.stopWith(0) }

func (x *transfer) stopWith(code uint64) {
	if x.closed {
		return
	}
	x.closed = true
	delete(x.r.history, x.sub)
	delete(x.r.writers, x.writer)
	if !x.ended {
		_ = x.sub.Cancel()
	}
	if x.writer == (zmoq.FetchWriter{}) {
		if code == 0 {
			code = 9
		}
		_ = x.offer.Reject(code, "")
	} else if code != 0 {
		_ = x.writer.ResetWith(code)
	} else {
		_ = x.writer.Reset()
	}
	x.discard()
}

func (x *transfer) discard() {
	for x.n > 0 {
		if v := x.pop(); v.frame != nil {
			v.frame.release()
		}
	}
}
func (x *transfer) complete(_ int, err error) {
	if x.pending != nil {
		x.pending.release()
		x.pending = nil
	}
	x.busy = false
	if err != nil {
		x.stop()
		return
	}
	x.pump()
}

// Synthetic markers take no queue slots. Keep the next record queued
// until all missing groups ahead of it have been marked.
func (x *transfer) gapBeforeNext() bool {
	if x.short == nil || x.short.n == 0 {
		return false
	}
	if x.n == 0 {
		return x.ended && x.gap == 0
	}
	return x.queue[x.head].location.Group < x.short.missing[0].Group
}

func (x *transfer) pump() {
	if x.closed || x.busy || x.waiting || !x.ready {
		return
	}
	if x.writer == (zmoq.FetchWriter{}) && !x.openWriter() {
		return
	}
	// Only a clean source FIN implies a trailing gap. Check it before
	// marking any extension supplied by the relay itself.
	if x.ended && x.n == 0 && x.gap == 0 && !x.filtered && (len(x.expected) != 0 || x.contradictsLive(nil)) {
		x.r.malformed(x.track)
		return
	}
	mark := x.gapBeforeNext()
	if x.n == 0 && !mark {
		if x.ended {
			if x.gap != 0 {
				settle(x.writer, x.gap)
			} else if x.short != nil && !x.descending {
				settle(x.writer, zmoq.Unknown)
			} else if x.writer.Finish() != nil {
				x.stop()
				return
			}
			x.closed = true
			delete(x.r.history, x.sub)
			delete(x.r.writers, x.writer)
		}
		return
	}
	v := &x.queue[x.head]
	left := x.expected
	var err error
	if mark {
		err = x.writer.Mark(zmoq.Unknown, x.short.missing[0], x.done)
	} else {
		var ok bool
		if left, ok = x.remaining(v); !ok || x.contradictsLive(v) {
			x.r.malformed(x.track)
			return
		}
		if f := v.frame; f != nil {
			err = x.writer.Forward(f.meta, f.data, v.received, x.done)
		} else {
			err = x.writer.ForwardMarker(v.marker, v.location, v.received, x.done)
		}
	}
	switch err {
	case nil:
		x.busy = true
		if mark {
			x.short.missing[0] = x.short.missing[1]
			x.short.n--
		} else {
			x.expected = left
			// contradictsLive checked the marker before admission. A range
			// endpoint alone cannot establish a final object.
			if v.frame == nil && x.live != nil && x.lastWasObject {
				switch v.marker {
				case zmoq.EndGroup:
					_ = x.live.rememberGroupEnd(v.location.Group, groupEnd{object: v.location.Object, final: true})
				case zmoq.EndTrack:
					x.live.rememberTrackEnd(trackEnd{at: v.location, final: true})
				}
			}
			x.last, x.started, x.lastWasObject = v.location, true, v.frame != nil
			if v.frame != nil {
				x.live.noteFetched(v.frame.meta)
				if x.greatest.Before(v.location) {
					x.greatest = v.location
				}
			}
			if v.marker == zmoq.EndGroup && x.short != nil {
				// The upstream boundary accounts for the rest of this group.
				x.short.n = 0
			}
			x.pending = x.pop().frame
		}
	case iox.ErrWouldBlock:
		x.waiting = true
	default:
		x.stop()
	}
}
