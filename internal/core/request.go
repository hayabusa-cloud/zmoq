// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package core

import (
	"time"
	"unicode/utf8"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zmoq/internal/wire"
)

type request struct {
	receiving    *receiver // scoped to OnObject, OnMarker or OnSubgroupEnd
	reservedFill *sender   // admitted before exposing the writer to OnFill
	aliasNext    *request
	assignments  uint64
	stream
	gen, alias, count, expected           uint64
	used, local, seen, offered            bool
	accepted, answered, fin, ending, done bool
	redirected, outFin, explicitOrder     bool
	fetchBound, hasLargest, cacheBound    bool
	priority                              byte
	kind, rid, expires                    uint64
	filter                                Filter
	pending, deferred                     *wire.Message
	backlog                               []control
	replyDepth                            uint8 // control frames through the outstanding update reply
	waiting, idReported, positionWait     bool
	updateReply                           [28]byte // framing scratch, parameter count, type and two vi64s
	names                                 []Track
	fillOrder                             map[uint64]bool // outstanding fill ID to descending order
	parent                                key

	params     wire.Params
	track      Track
	properties string
	timeouts   wire.Timeouts
	largest    wire.Location
	cacheMS    uint64

	code            uint64
	reason          string
	cause, outcome  error
	deadline, until time.Time
	active          int
}

// Wait limits the remaining time to decide this offer. Zero retains the
// session's current deadline.
func (o Offer) Wait(ms uint64) error {
	if !o.valid() {
		return ErrClosed
	}
	if o.r.answered {
		return ErrState
	}
	o.r.deadline = earlier(o.r.deadline, after(time.Now(), ms))
	o.r.e.requestsDue.add(o.r.slot)
	o.r.e.wake()
	return nil
}

// Subscribe requests live objects at normal priority.
func (s Session) Subscribe(t Track) (Subscription, error) {
	return s.SubscribeWith(t, Options{Priority: 128})
}

// SubscribeWith admits one request. OnSubscribed reports the peer decision.
func (s Session) SubscribeWith(t Track, o Options) (Subscription, error) {
	k, err := s.start(wire.Subscribe, t, o, Info{}, key{})
	return Subscription{k}, err
}

// SetDeadline bounds the lifetime of a local subscription or fetch, including
// the initial decision and the data streams. A zero time clears this limit.
// Expiration reports ErrTimeout in OnSubscribed or, after acceptance, OnDone.
func (s Subscription) SetDeadline(until time.Time) error {
	if !s.valid() {
		return ErrClosed
	}
	r := s.r
	r.until = until
	r.e.requestsDue.add(r.slot)
	r.e.wake()
	return nil
}

// Cancel withdraws interest, including while awaiting the initial response.
func (s Subscription) Cancel() error {
	if !s.valid() {
		return ErrClosed
	}
	s.r.cancel(ErrCanceled)
	return nil
}

// Largest reports the greatest position announced by the publisher or
// observed on a normal live object. End statuses do not advance it.
// A standalone FETCH reports the publisher's announced position.
// A bounded FETCH can return false even after delivering objects.
func (s Subscription) Largest() (Location, bool) {
	if !s.valid() {
		return Location{}, false
	}
	return s.r.largest, s.r.hasLargest
}

// LocationFilter returns the absolute interval of an active live subscription.
// Later objects and pending updates leave the committed bounds unchanged.
func (s Subscription) LocationFilter() (Filter, bool) {
	if !s.valid() || !s.r.accepted || s.r.ending || !s.r.subscriber() || s.r.kind == wire.Fetch {
		return Filter{}, false
	}
	return s.r.filter, true
}

// DynamicGroups reports whether the publisher supports new group requests.
func (s Subscription) DynamicGroups() bool {
	if !s.valid() {
		return false
	}
	v, _ := wire.Property([]byte(s.r.properties), 48)
	return v == 1
}

// Properties returns the binary track properties supplied by the publisher.
func (s Subscription) Properties() string {
	if !s.valid() {
		return ""
	}
	return s.r.properties
}

// Fetch requests a finite range. OnSubscribed reports acceptance and OnDone
// follows the final record, independently of the request stream's FIN.
func (s Session) Fetch(t Track, o Options) (Subscription, error) {
	k, err := s.start(wire.Fetch, t, o, Info{}, key{})
	return Subscription{k}, err
}

// Publish offers a track. A nonempty fill reserves a sender through the peer
// decision. On iox.ErrWouldBlock, retry on OnCapacity. Wait for OnPublished
// before opening a subgroup.
func (s Session) Publish(t Track, info Info, o Options) (Publication, error) {
	k, err := s.start(wire.Publish, t, o, info, key{})
	return Publication{k}, err
}

func (s Session) start(kind uint64, t Track, o Options, info Info, parent key) (key, error) {
	e := s.e
	if e == nil || e.closing || e.draining {
		return key{}, ErrClosed
	}
	if !e.ready {
		return key{}, ErrState
	}
	if o.Ascending && o.Descending {
		return key{}, ErrState
	}
	p := o.params()
	if !wire.Valid(t) || reserved(t) || e.nextID > ^uint64(0)-2 || len(info.Properties) > wire.MaxControl || !validParams(p, e.peerRanges) {
		return key{}, ErrLimit
	}
	if kind == wire.Fetch && (o.Filter.Mode == Relative || o.Filter.Mode == Next) {
		return key{}, ErrState
	}
	props := info.Properties
	if kind == wire.Publish {
		if e.nextAlias == ^uint64(0) {
			return key{}, ErrLimit
		}
		if o.SubgroupTimeout != 0 && !e.open.TimedFinish {
			return key{}, ErrState
		}
		p.Largest = info.Largest
		p.Expires = info.Expires
		if parent.valid() {
			p.TracksID = &parent.r.rid
			// The watch selects wire metadata. Local forwarding still
			// uses the publisher's properties, including cache lifetime.
			if p.OmitProperties {
				if _, c := wire.TrackPriority([]byte(props)); c != 0 {
					return key{}, ErrState
				}
				props, p.OmitProperties = "", false
			}
		}
	}
	m := wire.Message{ID: e.nextID, Track: t, Alias: e.nextAlias, Params: p, Properties: []byte(props)}
	if o.Ascending {
		m.Present |= wire.Order
	}
	raw := wire.AppendMessage(nil, kind, m)
	_, body, _, c := wire.Frame(raw)
	if c != 0 {
		return key{}, ErrLimit
	}
	// Retain only values parsed from the owned frame, including slices and optional fields.
	owned, c := wire.ParseMessage(kind, 0, body)
	if c != 0 || len(owned.Unsupported) > 0 {
		return key{}, ErrState
	}
	r := e.request(true)
	if r == nil {
		e.waitRequest = true
		return key{}, iox.ErrWouldBlock
	}
	r.kind, r.rid, r.params, r.track, r.parent = kind, e.nextID, owned.Params, owned.Track, parent
	r.explicitOrder = owned.Present&wire.Order != 0
	if kind == wire.Publish {
		if err := r.reserveFill(r.rid, &r.params, r.params.Largest); err != nil {
			// Nothing has been published. Leave both IDs available for retry.
			e.requestsDue.remove(r.slot)
			r.clear()
			e.waitSend = true
			return key{}, err
		}
		r.alias = e.nextAlias
		e.nextAlias++
		r.setInfo(info)
		r.filter = p.Filter.Absolute(info.Largest)
	}
	r.send(raw, kind == wire.TrackStatus)
	e.nextID += 2
	return r.key(), nil
}
func reserved(t Track) bool { return len(t.Namespace) > 0 && t.Namespace[0] == ".session" }

// Accept publishes a track with no earlier objects.
func (o Offer) Accept() (Publication, error) { return o.AcceptInfo(Info{}) }

// AcceptAt accepts a live subscription and reports its largest published location.
func (o Offer) AcceptAt(last Location) (Publication, error) {
	return o.AcceptInfo(Info{Largest: &last})
}

// AcceptInfo advertises known track state to a live subscriber.
// A requested fill can invoke OnFill before AcceptInfo returns.
// On iox.ErrWouldBlock the offer remains open. Retry on OnCapacity.
func (o Offer) AcceptInfo(info Info) (Publication, error) {
	if !o.valid() {
		return Publication{}, ErrClosed
	}
	r, e := o.r, o.r.e
	if r.kind != wire.Subscribe || r.answered {
		return Publication{}, ErrState
	}
	if e.nextAlias == ^uint64(0) {
		return Publication{}, ErrLimit
	}
	r.alias = e.nextAlias
	if err := r.accept(info, false); err != nil {
		return Publication{}, err
	}
	e.nextAlias++
	r.startFill()
	return Publication{o.key}, nil
}

// AcceptPublish accepts publisher-initiated delivery.
func (o Offer) AcceptPublish() (Subscription, error) {
	if !o.valid() {
		return Subscription{}, ErrClosed
	}
	if o.r.kind != wire.Publish || o.r.answered {
		return Subscription{}, ErrState
	}
	r := o.r
	if err := r.accept(Info{}, false); err != nil {
		return Subscription{}, err
	}
	r.reconsiderGroups()
	r.expectFill(r.rid, r.params.Largest)
	return Subscription{o.key}, nil
}

func (r *request) accept(i Info, fin bool) error {
	if r.answered {
		return ErrState
	}
	if len(i.Properties) > wire.MaxControl {
		return ErrLimit
	}
	if _, c := wire.TrackPriority([]byte(i.Properties)); c != 0 {
		return ErrState
	}
	kind := uint64(wire.RequestOK)
	if r.kind == wire.Subscribe {
		kind = wire.SubscribeOK
	}
	props := i.Properties
	if r.params.OmitProperties {
		props = ""
	}
	m := wire.Message{Alias: r.alias, Params: wire.Params{Priority: 128, Largest: i.Largest, Expires: i.Expires}, Properties: []byte(props)}
	raw := wire.AppendMessage(nil, kind, m)
	if _, _, _, c := wire.Frame(raw); c != 0 {
		return ErrLimit
	}
	if r.kind == wire.Subscribe {
		if err := r.reserveFill(r.rid, &r.params, i.Largest); err != nil {
			r.e.waitSend = true
			return err
		}
	}
	r.accepted, r.answered = true, true
	r.deadline = time.Time{}
	if r.kind != wire.Publish {
		r.setInfo(i)
	}
	r.filter = r.params.Filter.Absolute(r.info().Largest)
	r.ending, r.done = fin, fin || r.done
	if r.done && !fin {
		r.drain()
	}
	r.send(raw, fin)
	return nil
}

// Reject ends the offer with a REQUEST_ERROR and no automatic retry.
func (o Offer) Reject(code uint64, reason string) error {
	return o.RejectWith(Error{Code: code, Reason: reason})
}

// RejectWith adds retry information, a redirect or unsupported property IDs.
func (o Offer) RejectWith(f Error) error {
	if !o.valid() {
		return ErrClosed
	}
	r := o.r
	if r.answered {
		return ErrState
	}
	if len(f.Reason) > 1024 || !utf8.ValidString(f.Reason) || len(f.Unsupported) > wire.MaxControl/2 || f.Redirect != nil && (!wire.Valid(f.Redirect.Target) || len(f.Redirect.URI) > 8192) {
		return ErrLimit
	}
	raw := wire.AppendFailure(wire.Failure{Code: f.Code, Reason: f.Reason, Retry: f.RetryInterval, Redirect: f.Redirect, Unsupported: f.Unsupported})
	_, b, _, c := wire.Frame(raw)
	if c != 0 {
		return ErrLimit
	}
	if _, c = wire.ParseFailure(b, !r.e.open.Server, r.watch()); c != 0 {
		return ErrLimit
	}
	// A rejection can cross PUBLISH_DONE. Keep the peer's completion separate.
	r.answered, r.ending = true, true
	r.deadline = time.Time{}
	r.e.requestsDue.add(r.slot)
	r.send(raw, true)
	r.e.wake()
	return nil
}

// Cancel withdraws an outgoing PUBLISH before the peer decides.
func (p Publication) Cancel() error {
	if !p.valid() {
		return ErrClosed
	}
	if !p.r.local || p.r.kind != wire.Publish || p.r.answered {
		return ErrState
	}
	p.r.cancel(ErrCanceled)
	return nil
}

// Finish closes a publication after its subgroups and fills finish.
func (p Publication) Finish() error { return p.end(2, "", false) }

// Abort cancels pending fills, interrupts open streams and queues PUBLISH_DONE.
// Subgroup resets preserve TOO_FAR_BEHIND (0x5) and MALFORMED_TRACK (0x12),
// including while a timed FIN awaits acknowledgment. Other publication codes
// map to CANCELLED (0x1).
// An admitted fill reset first finishes its identifying header.
func (p Publication) Abort(code uint64, reason string) error { return p.end(code, reason, true) }

func (p Publication) end(code uint64, reason string, abort bool) error {
	if !p.valid() {
		return ErrClosed
	}
	r := p.r
	if !r.accepted || r.ending || !r.livePublisher() {
		return ErrState
	}
	if len(reason) > 1024 || !utf8.ValidString(reason) {
		return ErrLimit
	}
	if !abort {
		for i := range r.e.senders {
			s := &r.e.senders[i]
			if s.used && s.req == r && !s.fetch && !s.finishing && s.cause == nil {
				return ErrState
			}
		}
	}
	r.endPublication(code, reason, abort)
	return nil
}

// An update can change PUBLISH_DONE before the sender runs. Keep the
// stream reset fixed at interruption. Only callbacks need the full error.
type publicationReset byte

func (publicationReset) Error() string { return "zmoq: publication aborted" }

func resetForPublication(code uint64) publicationReset {
	switch code {
	case 5, 0x12: // TOO_FAR_BEHIND, MALFORMED_TRACK
		return publicationReset(code)
	}
	return 1
}

func (r *request) endPublication(code uint64, reason string, abort bool) {
	r.ending, r.code, r.reason = true, code, reason
	r.e.requestsDue.add(r.slot)
	if abort {
		r.interrupt(resetForPublication(code))
	}
	r.e.wake()
}

func (r *request) cancel(err error) {
	if r.cause != nil {
		return
	}
	// Only the newest reservation can be withdrawn, and only before
	// either the caller or the transport has seen its ID.
	if r.local && !r.opened && !r.idReported && r.rid+2 == r.e.nextID {
		r.e.nextID = r.rid
	}
	r.cause = err
	r.until = time.Time{}
	r.deadline = time.Time{}
	r.e.requestsDue.add(r.slot)
	r.interrupt(err)
	r.e.wake()
}

// Only a local publication abort supplies a specific reset code.
func (r *request) resetReceipts(err error) {
	code, ok := err.(publicationReset)
	if !ok {
		code = 1
	}
	e := r.e
	live := e.receipts[:0]
	for _, v := range e.receipts {
		if v.owner == r.key() {
			e.link.Reset(v.id, uint64(code))
			e.releaseTimer()
		} else {
			live = appendReceipt(live, v)
		}
	}
	e.receipts = live
}

func (r *request) interrupt(err error) {
	r.discardFill()
	if len(r.e.receipts) != 0 && r.livePublisher() {
		r.resetReceipts(err)
	}
	if r.active == 0 {
		return
	}
	for i := range r.e.senders {
		s := &r.e.senders[i]
		if s.used && s.req == r && s.cause == nil {
			// A local publication abort still owes the peer the fill ID.
			// Cancellation of the request itself revokes that obligation.
			if s.resetAfterHeader != nil && r.cause == nil {
				continue
			}
			if _, ok := err.(publicationReset); ok && (s.result != nil || s.relayDone != nil || s.fetch) {
				err = &Error{Scope: "publication", Code: r.code, Reason: r.reason}
			}
			s.abort(err)
		}
	}
}

type control struct {
	data []byte
	fin  bool
}

func (r *request) send(b []byte, fin bool) {
	if r.tx.active || len(r.backlog) != 0 {
		if len(r.backlog) >= 64 {
			r.cancel(ErrLimit)
			return
		}
		r.backlog = append(r.backlog, control{b, fin})
	} else {
		r.queue(b, fin)
	}
	r.outFin = fin
	r.e.requestsDue.add(r.slot)
	r.e.wake()
}

func (r *request) livePublisher() bool {
	return r.local && r.kind == wire.Publish || !r.local && r.kind == wire.Subscribe
}
func (r *request) subscriber() bool {
	return !r.local && r.kind == wire.Publish || r.local && (r.kind == wire.Subscribe || r.kind == wire.Fetch)
}
func (r *request) watch() bool {
	return r.kind == wire.PublishNamespace || r.kind == wire.SubscribeNamespace || r.kind == wire.SubscribeTracks
}

func (r *request) offer() {
	o := Offer{r.key()}
	t, p := o.Track(), r.params
	switch {
	case reserved(t):
		o.Reject(0x10, "")
	case r.e.goingAway:
		o.Reject(6, "")
	case p.SubgroupTimeout != 0 && !r.e.open.TimedFinish && r.livePublisher():
		o.Reject(3, "unsupported parameter")
	case !p.Filter.Valid() || r.kind == wire.Fetch && (p.Filter.Mode == Relative || p.Filter.Mode == Next):
		o.Reject(0x11, "")
	case !validParams(p, wire.MaxRanges):
		o.Reject(0x36, "")
	case !r.authorize(t, p):
		o.Reject(1, "")
	case o.valid():
		r.dispatchOffer(o, t)
	}
}

func (r *request) dispatchOffer(o Offer, t Track) {
	// Authorize can close the session before the application sees the offer.
	r.offered = true
	h := r.e.h
	switch {
	case r.kind == wire.Subscribe && h.OnSubscribe != nil:
		h.OnSubscribe(o, t)
	case r.kind == wire.Fetch && h.OnFetch != nil:
		h.OnFetch(o, t)
	case r.kind == wire.Publish && r.params.TracksID != nil && !r.parent.valid():
		o.Reject(0x20, "")
	case r.kind == wire.Publish && h.OnPublish != nil:
		h.OnPublish(o, t, r.info())
	case r.kind == wire.Publish:
		o.Reject(0x20, "")
	case r.kind == wire.TrackStatus && h.OnStatus != nil:
		h.OnStatus(o, t)
	case r.watch() && h.OnWatch != nil:
		h.OnWatch(o, WatchKind(r.kind), t.Namespace)
	default:
		o.Reject(0x10, "")
	}
}

func (r *request) drain() {
	now := time.Now()
	r.deadline = now.Add(r.e.l.DrainTimeout)
	if d := after(now, max(r.params.ObjectTimeout, r.params.SubgroupTimeout)); d.After(r.deadline) {
		r.deadline = d
	}
}

func (r *request) drained() bool {
	return r.active == 0 && r.count >= r.expected && (r.fin || r.ending)
}

func (r *request) step(now time.Time) {
	e := r.e
	if e.closing {
		r.cancel(e.err())
	}
	if !r.until.IsZero() && !now.Before(r.until) {
		r.cancel(ErrTimeout)
	}
	if r.cause == nil && r.positionWait && r.ending {
		r.rejectUpdate(10) // UNAVAILABLE
	}
	if r.cause == nil && !r.deadline.IsZero() && !now.Before(r.deadline) {
		if !r.local && !r.answered {
			o := Offer{r.key()}
			o.Reject(2, "")
			if r.offered && e.h.OnWithdraw != nil {
				e.h.OnWithdraw(o, ErrTimeout)
				// The timeout reply is queued but has not reached the transport.
				if e.closing {
					r.cancel(e.err())
				}
			}
		} else if r.positionWait {
			r.rejectUpdate(2) // TIMEOUT
		} else {
			r.cancel(ErrTimeout)
		}
	}
	if r.cause != nil {
		// A FETCH request reset can arrive before the data reset, or be
		// the only signal if the writer has not opened a data stream.
		code := uint64(1)
		if cause, ok := r.cause.(*Error); ok && !r.local && r.kind == wire.Fetch && cause.Scope == "stream" {
			code = cause.Code
		}
		r.abortIO(code)
		// End deliveries now. The control write still owns its request slot.
		if r.active != 0 && r.subscriber() {
			for i := range e.receivers {
				d := &e.receivers[i]
				if d.opened && d.req == r {
					d.stop(r.cause)
				}
			}
		}
		if r.active == 0 && !r.tx.pending {
			r.release(r.cause)
		}
		return
	}
	if !r.local && !r.answered {
		if r.seen && !r.offered && e.ready {
			r.offer()
		}
		return
	}
	if r.deferred != nil && r.accepted && !r.positionWait {
		m := r.deferred
		r.deferred = nil
		r.applyUpdate(*m)
		// The update callback can cancel the request or close the session.
		if r.cause != nil || e.closing {
			return
		}
	}
	if r.tx.active {
		if err := r.write(); err != nil {
			r.cancel(err)
			return
		}
		if r.tx.active {
			return
		}
	}
	if len(r.backlog) > 0 {
		next := r.backlog[0]
		r.backlog[0] = control{}
		r.backlog = r.backlog[1:]
		r.queue(next.data, next.fin)
		// An update queued behind PUBLISH_OK needs the peer's response.
		if r.waiting && r.pending == nil {
			r.waiting = false
			e.available()
		}
		return
	}
	if r.ending && !r.accepted {
		// The rejection has been sent. No data stream can bind to this offer.
		r.release(nil)
		return
	}
	if r.ending && !r.done && r.active == 0 {
		r.done = true
		if r.livePublisher() {
			r.send(wire.AppendResult(nil, wire.PublishDone, r.code, r.count, r.reason), true)
		} else if !r.outFin {
			r.send(nil, true)
		}
		return
	}
	if !r.done || !r.answered {
		return
	}
	if !r.outFin {
		r.send(nil, true)
		return
	}
	if r.drained() {
		r.release(r.outcome)
	}
}

func (r *request) clear() {
	*r = request{stream: stream{e: r.e, slot: r.slot, input: r.input[:0]}, gen: r.gen}
}

func (r *request) release(err error) {
	e, k := r.e, r.key()
	h, kind, local, accepted, answered, offered, watch, publisher, subscriber := e.h, r.kind, r.local, r.accepted, r.answered, r.offered, r.watch(), r.livePublisher(), r.subscriber()
	r.removeAlias()
	r.detach()
	r.clear()
	if local && e.waitRequest {
		e.waitRequest = false
		e.available()
	}
	switch {
	case !local && !answered && offered && h.OnWithdraw != nil:
		h.OnWithdraw(Offer{k}, err)
	case local && !answered:
		switch {
		case kind == wire.TrackStatus:
			if h.OnTrackStatus != nil {
				h.OnTrackStatus(Watch{k}, Info{}, err)
			}
		case watch:
			if h.OnWatching != nil {
				h.OnWatching(Watch{k}, err)
			}
		case publisher:
			if h.OnPublished != nil {
				h.OnPublished(Publication{k}, err)
			}
		case subscriber:
			if h.OnSubscribed != nil {
				h.OnSubscribed(Subscription{k}, err)
			}
		}
	case accepted && watch && h.OnWatchEnd != nil:
		h.OnWatchEnd(Watch{k}, err)
	case accepted && subscriber && h.OnDone != nil:
		h.OnDone(Subscription{k}, err)
	case accepted && publisher && h.OnUnsubscribe != nil:
		h.OnUnsubscribe(Publication{k}, err)
	}
}
