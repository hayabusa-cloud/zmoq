// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package core

import (
	"time"

	"code.hybscloud.com/zmoq/internal/wire"
)

func (r *request) message(kind uint64, b []byte) wire.Code {
	e, h, k := r.e, r.e.h, r.key()
	e.requestsDue.add(r.slot)
	if !r.local && !r.seen {
		switch kind {
		case wire.Subscribe, wire.Publish, wire.Fetch, wire.TrackStatus, wire.SubscribeNamespace, wire.PublishNamespace, wire.SubscribeTracks:
		default:
			return wire.Unexpected
		}
		m, c := wire.ParseMessage(kind, 0, b)
		if c != 0 {
			return c
		}
		if c := e.record(m.ID); c != 0 {
			return c
		}
		if m.Params.Tokens != nil {
			tokens, c := e.resolve(*m.Params.Tokens, false)
			if c != 0 {
				return c
			}
			m.Params.Tokens = &tokens
		}
		r.kind, r.rid, r.params, r.track, r.seen = kind, m.ID, m.Params, m.Track, true
		r.explicitOrder = m.Present&wire.Order != 0
		if len(m.Unsupported) != 0 {
			_ = (Offer{r.key()}).RejectWith(Error{Code: 0x33, Unsupported: m.Unsupported})
			return 0
		}
		if kind == wire.Publish {
			if c := r.registerAlias(m.Alias); c != 0 {
				return c
			}
			r.setInfo(info(m))
			if p := m.Params.TracksID; p != nil {
				if x := e.find(*p); x != nil && x.local && x.kind == wire.SubscribeTracks {
					r.parent = x.key()
				}
			}
		}
		r.deadline = time.Now().Add(e.l.DrainTimeout)
		e.wake()
		return 0
	}
	switch kind {
	case wire.GoAway:
		if !r.local {
			return wire.Protocol
		}
		if r.redirected {
			return wire.Unexpected
		}
		uri, ms, c := wire.ParseGoAway(b)
		if c != 0 {
			return c
		}
		if e.open.Server && uri != "" {
			return wire.RoleViolation
		}
		r.redirected = true
		if h.OnRedirect != nil && r.subscriber() {
			h.OnRedirect(Subscription{k}, uri, ms)
		}
	case wire.RequestUpdate:
		if r.kind == wire.TrackStatus || r.local && r.kind != wire.Publish {
			return wire.Unexpected
		}
		if r.deferred != nil || r.replyDepth != 0 {
			return wire.TooManyUpdates
		}
		m, c := wire.ParseMessage(kind, r.kind, b)
		if c != 0 {
			return c
		}
		// Either peer can update a PUBLISH, but only the subscriber can
		// set or remove subscription range filters.
		if r.subscriber() && m.Params.Filters != nil {
			return wire.RoleViolation
		}
		if c := e.record(m.ID); c != 0 {
			return c
		}
		if m.Params.Tokens != nil {
			tokens, c := e.resolve(*m.Params.Tokens, false)
			if c != 0 {
				return c
			}
			m.Params.Tokens = &tokens
		}
		if !r.answered {
			r.deferred = new(m)
		} else if r.accepted && !r.done && !r.outFin {
			r.applyUpdate(m)
		}
	case wire.StateNotify:
		if r.livePublisher() {
			return wire.RoleViolation
		}
		if !r.accepted || !r.subscriber() || r.kind == wire.Fetch || r.done {
			return wire.Unexpected
		}
		m, c := wire.ParseMessage(kind, 0, b)
		if c != 0 {
			return c
		}
		r.commit(r.merged(m.Params, m.Present), m.Present, m.Params.Largest)
		if m.Params.Largest != nil {
			r.observe(m.Params.Largest.Group, m.Params.Largest.Object)
		}
		r.reportState()
	case wire.SubscribeOK, wire.RequestOK, wire.RequestError:
		if r.answered {
			if r.pending == nil || kind == wire.SubscribeOK {
				return wire.Unexpected
			}
			return r.ackUpdate(kind, b)
		}
		if !r.local || kind != wire.RequestError && (kind == wire.SubscribeOK) != (r.kind == wire.Subscribe) {
			return wire.Unexpected
		}
		var result Info
		if kind == wire.RequestError {
			err, c := r.requestError(b)
			if c != 0 {
				return c
			}
			r.done, r.outcome = true, err
			r.discardFill()
			if r.kind == wire.Fetch && r.active != 0 {
				for i := range e.receivers {
					d := &e.receivers[i]
					if d.req == r && d.opened {
						d.stop(err)
					}
				}
			}
		} else {
			m, c := wire.ParseMessage(kind, r.kind, b)
			if c != 0 {
				return c
			}
			if len(m.Unsupported) != 0 {
				r.cancel(&Error{Scope: "request", Code: 0x33, Unsupported: m.Unsupported})
				return 0
			}
			result = info(m)
			if r.kind == wire.Fetch && m.Params.Largest != nil && !r.params.Filter.Contains(*m.Params.Largest) {
				return wire.InvalidParameter
			}
			if r.kind == wire.Subscribe {
				if c := r.registerAlias(m.Alias); c != 0 {
					return c
				}
			}
			r.accepted = true
			if r.subscriber() {
				r.setInfo(result)
				r.filter = r.params.Filter.Absolute(result.Largest)
				if r.kind == wire.Subscribe {
					r.reconsiderGroups()
					r.expectFill(r.rid, result.Largest)
				}
			}
			if r.kind == wire.TrackStatus {
				r.done = true
			}
		}
		r.answered = true
		if r.done {
			r.deadline = time.Now().Add(e.l.DrainTimeout)
		}
		switch {
		case r.kind == wire.TrackStatus:
			if h.OnTrackStatus != nil {
				h.OnTrackStatus(Watch{k}, result, r.outcome)
			}
		case r.watch():
			if h.OnWatching != nil {
				h.OnWatching(Watch{k}, r.outcome)
			}
		case r.kind == wire.Publish:
			if h.OnPublished != nil {
				h.OnPublished(Publication{k}, r.outcome)
			}
			if r.accepted && k.valid() {
				r.startFill()
			}
		default:
			if h.OnSubscribed != nil {
				h.OnSubscribed(Subscription{k}, r.outcome)
			}
		}
		e.wake()
	case wire.PublishDone:
		if !r.subscriber() || r.kind == wire.Fetch || r.done || !r.accepted && r.kind != wire.Publish {
			return wire.Unexpected
		}
		code, n, reason, c := wire.ParseResult(b, false)
		if c != 0 {
			return c
		}
		r.expected, r.done = n, true
		if code != 2 {
			r.outcome = &Error{Scope: "publication", Code: code, Reason: reason}
		}
		// An undecided PUBLISH keeps its offer deadline. Accept starts the drain.
		if r.accepted {
			r.drain()
		}
		e.wake()
	case wire.Namespace, wire.NamespaceDone, wire.PublishSkipped:
		return r.notification(kind, b)
	default:
		return wire.Unexpected
	}
	return 0
}
func (r *request) requestError(b []byte) (error, wire.Code) {
	f, c := wire.ParseFailure(b, r.e.open.Server, r.watch())
	return &Error{Scope: "request", Code: f.Code, Reason: f.Reason, RetryInterval: f.Retry, Redirect: f.Redirect, Unsupported: f.Unsupported}, c
}
func info(m wire.Message) Info {
	return Info{Largest: ptrCopy(m.Params.Largest), Properties: string(m.Properties), Expires: m.Params.Expires}
}

func (e *Engine) find(id uint64) *request {
	for i := range e.requests {
		r := &e.requests[i]
		if r.used && (r.seen || r.local) && r.rid == id && r.cause == nil {
			return r
		}
	}
	return nil
}
