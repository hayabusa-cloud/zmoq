// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

// Package core drives one MOQT session on its transport owner.
package core

import (
	"errors"
	"strconv"
	"time"

	"code.hybscloud.com/cove"
	"code.hybscloud.com/zmoq/internal/wire"
)

var (
	ErrClosed   = errors.New("zmoq: closed")
	ErrLimit    = errors.New("zmoq: limit exceeded")
	ErrState    = errors.New("zmoq: invalid state")
	ErrDenied   = errors.New("zmoq: permission withdrawn")
	ErrTimeout  = errors.New("zmoq: delivery timeout")
	ErrCanceled = errors.New("zmoq: canceled")
	ErrPending  = errors.New("zmoq: transport owns attempt")
)

// Error preserves a protocol code in its original scope.
type Error struct {
	Scope         string
	Code          uint64
	Reason        string
	RetryInterval uint64
	Redirect      *wire.Redirect
	Unsupported   []uint64
}

func (e *Error) Error() string {
	s := "zmoq: " + e.Scope + " code " + strconv.FormatUint(e.Code, 10)
	if e.Reason != "" {
		s += " " + e.Reason
	}
	return s
}

type Track = wire.Track
type Location = wire.Location

// Group identifies a single subgroup stream. Choose flags before opening.
// A smaller priority number indicates higher publisher priority.
type Group struct {
	ID, Subgroup                    uint64
	Priority                        byte
	First, EndGroup, WithProperties bool
}

// Object describes a received object. Properties are borrowed for the callback.
// Keep the object value when forwarding a suffix of a live subgroup.
type Object struct {
	Group
	ID, Size, Status uint64
	Properties       []byte
	// Fetch records retain their original delivery mode.
	Fetch, Datagram bool
	// Keep presence beside the other flags. An explicit zero overrides a default.
	hasObjectTimeout, hasSubgroupTimeout bool
	// RequestID identifies the fetch request for a fetched object.
	RequestID uint64
	timeouts  wire.Timeouts
}

// ImmutableProperties returns the original encoded pairs in the object's
// Immutable Properties, or nil if absent. The bytes share the lifetime of Properties.
func (o Object) ImmutableProperties() []byte {
	return wire.ImmutableProperties(o.Properties)
}

// Options selects request parameters. Timeouts use milliseconds.
// A zero timeout disables that deadline. Subscribe uses priority 128.
type Options struct {
	// Immediate requests a zero fill timeout. With neither field set the relay chooses its wait.
	Immediate                      bool
	ObjectTimeout, SubgroupTimeout uint64
	Priority                       byte
	// For subscriptions, omit both order flags to follow the publisher's
	// preference. Choose at most one to request an explicit group order.
	Ascending, Descending   bool
	Paused, OmitProperties  bool
	Filter                  wire.Filter
	Filters                 wire.Filters
	Tokens                  []wire.Token
	Rendezvous, FillTimeout uint64
	NewGroup                *uint64
	// Fill requests historical delivery alongside a live subscription.
	Fill *Fill
}

// Attempt describes a send when Allow runs. Accepted counts payload bytes
// confirmed by the local transport for this object. It excludes framing
// and retains the final count when Allow checks the subgroup FIN.
type Attempt struct {
	Publication Publication
	Group       Group
	ID          uint64
	Accepted    int
}

// Result returns the number of payload bytes accepted by the local transport.
type Result func(int, error)

// Handler runs on one transport owner. Never block or drive the owner recursively.
type Handler struct {
	OnRedirect func(Subscription, string, uint64)
	// AuthorizeSetup evaluates resolved peer tokens before OnReady.
	AuthorizeSetup func([]Token) bool
	// OnReady follows local SETUP submission and validation of peer SETUP.
	OnReady func(Session)
	// OnOpenError receives failure before OnReady. If omitted, OnClose handles it.
	OnOpenError func(error)
	// OnSubscribe may defer its single decision until the offer expires.
	OnSubscribe func(Offer, Track)
	// OnPublish receives an unsolicited or prefix-matched publication.
	OnPublish     func(Offer, Track, Info)
	OnPublished   func(Publication, error)
	OnFetch       func(Offer, Track)
	OnStatus      func(Offer, Track)
	OnTrackStatus func(Watch, Info, error)
	OnWatch       func(Offer, WatchKind, []string)
	OnWatching    func(Watch, error)
	OnWatchEnd    func(Watch, error)
	OnNamespace   func(Watch, []string, bool)
	OnSkipped     func(Watch, Track)
	// OnChange runs at the publisher after a subscription update.
	OnChange func(Publication, Options)
	// OnUpdated reports the peer's decision on a local update.
	// On error, wait for OnDone.
	// If the peer closes without a decision, only OnDone reports the failure.
	OnUpdated func(Subscription, Info, error)
	// OnWatchUpdate reports the current prefix after an accepted update.
	OnWatchUpdate func(Watch, []string)
	// OnState reports a publisher notification or an accepted publisher
	// update to the subscriber. A pending local update stays pending.
	OnState func(Subscription, Options, Info)
	// OnFill receives the publication, writer and bounded history range.
	// It can run before AcceptAt or AcceptInfo returns.
	OnFill        func(Publication, FetchWriter, Fill)
	OnFetchClosed func(FetchWriter, error)
	// OnFetchEnd reports one data stream's result. Both bindings report
	// peer resets as *Error with scope "stream" and the application code.
	// A pending update can still receive its decision in OnUpdated.
	OnFetchEnd func(Subscription, uint64, error)
	OnMarker   func(Subscription, uint64, Location, Marker)
	// Authorize checks initial requests and updates, including hop-local tokens.
	Authorize func(Session, Track, []wire.Token) bool
	// OnWithdraw retires an undecided offer on cancellation or timeout.
	OnWithdraw    func(Offer, error)
	OnSubgroupEnd func(Subscription, Group, error)
	OnSubscribed  func(Subscription, error)
	OnObject      func(Delivery, Object)
	// OnData borrows one span. Return a consumed prefix. A short count
	// pauses this stream until Delivery.Resume or termination.
	OnData func(Delivery, []byte) int
	// OnEnd settles each introduced delivery once, including interrupted objects.
	OnEnd      func(Delivery, error)
	OnDatagram func(Subscription, Object, []byte)
	// OnDone reports the final outcome of an accepted subscription or FETCH.
	OnDone        func(Subscription, error)
	OnUnsubscribe func(Publication, error)
	// OnCapacity is a coalesced retry hint for request and stream operations.
	OnCapacity func(Session)
	OnGoAway   func(Session, string, uint64)
	OnClose    func(Session, error)
	// If set, Allow checks each subgroup, FETCH or datagram send attempt.
	// Call Session.Recheck when permission changes for blocked sends.
	Allow cove.Req[Attempt]
	// UpdatePosition supplies one track position for the live filter, fill
	// and reply. The filter is the subscriber's proposed location filter,
	// or the current absolute interval if the update leaves it unchanged.
	// A false presence bit with nil error means the track is empty. Return
	// iox.ErrWouldBlock to defer until Publication.ResumeUpdate. Other errors
	// reject the update. If omitted, the publication uses its own observations.
	UpdatePosition func(Publication, Filter) (Location, bool, error)
}

// Limits bounds one session. Defaults are 32 requests per role, 64 send
// subgroups per direction, 4 early streams, 4 MiB of pending payload, 1200 bytes per
// outbound datagram and 5 seconds to decide an offer, wait for an update
// position or drain late streams.
// Requests limits concurrency. The session separately retains up to 8192
// disjoint runs of peer request IDs. Exhaustion closes it with INTERNAL_ERROR.
type Limits struct {
	// TokenBytes is the inbound token cache budget. Zero disables registration.
	TokenBytes                                                     uint64
	Requests, Subgroups, EarlyStreams, PendingBytes, DatagramBytes int
	DrainTimeout                                                   time.Duration
}

// Config configures the portable endpoint. Bindings supply the role and route.
type Config struct {
	SetupTokens []Token
	Handler     Handler
	Limits      Limits
}

type Session struct{ e *Engine }
type key struct {
	r   *request
	gen uint64
}
type Subscription struct{ key }
type Publication struct{ key }
type Offer struct{ key }
type Subgroup struct {
	s   *sender
	gen uint64
}
type Delivery struct {
	d   *receiver
	gen uint64
}

func (k key) valid() bool {
	return k.r != nil && k.r.gen == k.gen && k.r.used && !k.r.e.closing && k.r.cause == nil
}
func (r *request) key() key { return key{r, r.gen} }

// Session identifies the owner of this request, including during terminal callbacks.
func (k key) Session() Session {
	if k.r == nil {
		return Session{}
	}
	return Session{k.r.e}
}

// Subscription identifies the request receiving this object.
func (d Delivery) Subscription() Subscription {
	if d.d == nil || d.gen != d.d.gen || d.d.req == nil {
		return Subscription{}
	}
	return Subscription{d.d.req.key()}
}

// GoAway sends one session migration hint. Only the server may supply a URI.
// After the timeout in milliseconds, the session closes if requests remain.
func (s Session) GoAway(uri string, ms uint64) error {
	e := s.e
	if e == nil || e.closing {
		return ErrClosed
	}
	if !e.ready || e.goingAway || uri != "" && !e.open.Server {
		return ErrState
	}
	if len(uri) > 8192 {
		return ErrLimit
	}
	e.control.queue(wire.AppendGoAway(uri, ms), false)
	e.goingAway = true
	e.goAwayDue = after(time.Now(), ms)
	e.wake()
	return nil
}

// Close initiates shutdown. Outstanding borrows settle before OnClose.
func (s Session) Close() error {
	if s.e == nil || s.e.closing {
		return ErrClosed
	}
	s.e.shutdown(nil, true)
	return nil
}

// Recheck asks the owner to check Allow again for blocked sends.
// Calls before a sender's next check coalesce. Recheck grants no write credit.
func (s Session) Recheck() {
	e := s.e
	if e == nil || e.closing || e.h.Allow == nil {
		return
	}
	wake := false
	for i := range e.senders {
		a := &e.senders[i]
		if a.used && a.cause == nil && a.tx.active && !a.runnable() && !e.sendsDue.has(i) {
			e.sendsDue.add(i)
			wake = true
		}
	}
	if wake {
		e.wake()
	}
}
