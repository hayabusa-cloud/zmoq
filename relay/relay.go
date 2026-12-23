// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

// Package relay routes MOQT requests and distributes live objects on a single owner.
package relay

import (
	"time"

	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/core"
)

// Options bounds shared payload storage and the number of queued events per
// consumer. Authorize must explicitly permit each downstream subscription.
type Options struct {
	Authorize func(zmoq.Session, zmoq.Track) bool
	// AuthorizePublish grants ownership of a track or a namespace prefix.
	// A nil function disables dynamic publishers.
	AuthorizePublish func(zmoq.Session, zmoq.Track) bool
	// Publishers limits the number of publishing sessions per track. The
	// default is one. Higher limits enable duplicate detection for the
	// most recent Objects entries on each track. A replica cannot shorten
	// the forwarding limit already advertised for that track.
	Publishers                      int
	Consumers, Objects, ObjectBytes int
	// Queue bounds the backlog beyond one current object per consumer.
	// Live subgroups share these slots. Each FETCH has a separate queue.
	Queue int
}

// Relay joins publisher and subscriber sessions on one runtime owner.
type Relay struct {
	o        Options
	source   zmoq.Session
	watches  map[zmoq.Watch]*watch
	waiting  map[zmoq.Offer]zmoq.Track
	status   map[zmoq.Watch]zmoq.Offer
	history  map[zmoq.Subscription]*transfer
	writers  map[zmoq.FetchWriter]*transfer
	tracks   map[*interest]bool
	sources  map[zmoq.Subscription]*source
	offers   map[zmoq.Offer]*consumer
	pubs     map[zmoq.Publication]*consumer
	incoming map[zmoq.Delivery]*frame
	free     []*frame
}

type interest struct {
	r                            *Relay
	track                        zmoq.Track
	sources                      map[zmoq.Session]*source
	established, ended, hasGroup bool
	lastGroup                    uint64
	properties                   string
	replicas                     *replicas
	groups                       map[groupID]joined
	completed                    fifo[groupID]
	ends                         liveEnds
	refresh                      bool
	clients                      map[*consumer]bool
}

// Replacement streams can change header flags while keeping the same IDs.
type groupID struct{ group, subgroup uint64 }

func subgroupID(g zmoq.Group) groupID { return groupID{g.ID, g.Subgroup} }

type frame struct {
	owner           *Relay
	first, received time.Time
	meta            zmoq.Object
	stream          uint64
	previous        uint64 // predecessor proven by any copy, or this object's ID if unknown
	data            []byte
	refs            int
}

// New reserves payload storage once. Defaults allow 64 consumers,
// 32 objects of 64 KiB each and 8 queued objects per consumer.
func New(o Options) (*Relay, error) {
	if o.Authorize == nil {
		return nil, zmoq.ErrDenied
	}
	if o.Publishers == 0 {
		o.Publishers = 1
	}
	if o.Consumers == 0 {
		o.Consumers = 64
	}
	if o.Objects == 0 {
		o.Objects = 32
	}
	if o.ObjectBytes == 0 {
		o.ObjectBytes = 64 << 10
	}
	if o.Queue == 0 {
		o.Queue = 8
	}
	if o.Publishers < 1 || o.Consumers < 1 || o.Objects < 1 || o.ObjectBytes < 1 || o.Queue < 1 || o.Objects > int(^uint(0)>>1)/o.ObjectBytes {
		return nil, zmoq.ErrLimit
	}
	r := &Relay{o: o, tracks: make(map[*interest]bool), sources: make(map[zmoq.Subscription]*source), offers: make(map[zmoq.Offer]*consumer), pubs: make(map[zmoq.Publication]*consumer), incoming: make(map[zmoq.Delivery]*frame), free: make([]*frame, o.Objects)}
	r.watches = make(map[zmoq.Watch]*watch)
	r.waiting = make(map[zmoq.Offer]zmoq.Track)
	r.status = make(map[zmoq.Watch]zmoq.Offer)
	r.history = make(map[zmoq.Subscription]*transfer)
	r.writers = make(map[zmoq.FetchWriter]*transfer)
	pool := make([]byte, o.Objects*o.ObjectBytes)
	for i := range r.free {
		r.free[i] = &frame{owner: r, data: pool[:0:o.ObjectBytes]}
		pool = pool[o.ObjectBytes:]
	}
	return r, nil
}

// Upstream returns the subscriber callbacks for one source session.
func (r *Relay) Upstream() zmoq.Handler {
	return zmoq.Handler{
		OnReady:      func(s zmoq.Session) { r.source = s; r.resolve() },
		OnSubscribed: r.subscribed, OnTrackStatus: r.gotStatus, OnMarker: r.marker,
		OnUpdated: r.updated, OnState: r.state,
		OnObject: r.begin,
		OnData: func(d zmoq.Delivery, b []byte) int {
			if f := r.incoming[d]; f != nil {
				f.data = append(f.data, b...)
			}
			return len(b)
		},
		OnEnd:         r.end,
		OnSubgroupEnd: r.groupEnd,
		OnDatagram:    r.datagram,
		OnDone: func(sub zmoq.Subscription, err error) {
			if x := r.history[sub]; x != nil {
				x.end(err)
				return
			}
			if src := r.sources[sub]; src != nil {
				if isMalformedTrack(err) {
					r.malformed(src.i.track)
					return
				}
				src.remove(err)
			}
		},
		OnClose: func(s zmoq.Session, _ error) {
			if r.source == s {
				r.source = zmoq.Session{}
			}
		},
	}
}

// Downstream returns publisher callbacks for a consumer session.
func (r *Relay) Downstream() zmoq.Handler {
	return zmoq.Handler{
		OnSubscribe: r.join, OnWatch: r.watch, OnWatchUpdate: r.refresh, OnWatchEnd: r.unwatch,
		OnStatus: r.lookup, OnFetch: r.fetch, OnPublished: r.published, OnFill: r.fill, OnChange: r.changed,
		UpdatePosition: r.updatePosition,
		OnFetchClosed:  r.fetchClosed, OnCapacity: r.capacity, Allow: r.allow,
		OnWithdraw: func(o zmoq.Offer, _ error) {
			delete(r.waiting, o)
			for w, v := range r.status {
				if v == o {
					delete(r.status, w)
					_ = w.Cancel()
				}
			}
			for _, x := range r.history {
				if x.offer == o {
					x.stop()
				}
			}
			if c := r.offers[o]; c != nil {
				c.leave()
			}
		},
		OnUnsubscribe: func(p zmoq.Publication, _ error) {
			if c := r.pubs[p]; c != nil {
				c.leave()
			}
		},
	}
}

func (r *Relay) capacity(s zmoq.Session) {
	for w, v := range r.watches {
		if v.waiting && w.Session() == s {
			v.waiting = false
			if v.kind == zmoq.SubscribeNamespace {
				r.refresh(w, v.prefix)
			} else {
				v.resumeSkips(w)
			}
		}
	}
	for p, c := range r.pubs {
		if c.queued != 0 && !c.opening && p.Session() == s {
			c.pump()
		}
	}
	for _, x := range r.history {
		if x.waiting && x.session() == s {
			x.waiting = false
			x.pump()
		}
	}
}

func (r *Relay) join(o zmoq.Offer, t zmoq.Track) {
	c := r.reserve(o, t)
	if c == nil {
		return
	}
	c.accept()
	c.i.sync()
}

// Reserve a direct consumer without changing source demand until admission.
func (r *Relay) reserve(o zmoq.Offer, t zmoq.Track) *consumer {
	if !r.o.Authorize(o.Session(), t) {
		_ = o.Reject(1, "")
		return nil
	}
	if len(r.offers)+len(r.pubs) >= r.o.Consumers {
		_ = o.Reject(9, "")
		return nil
	}
	i := r.find(t)
	opts := o.Options()
	if i == nil {
		if r.publisher(t) == (zmoq.Session{}) {
			if opts.Rendezvous != 0 && len(r.waiting) < r.o.Consumers {
				r.waiting[o] = t
				_ = o.Wait(opts.Rendezvous)
				return nil
			}
			_ = o.Reject(0x10, "")
			return nil
		}
		if len(r.tracks) >= r.o.Consumers {
			_ = o.Reject(9, "")
			return nil
		}
		i = r.interest(t)
		i.connect(opts)
		if len(i.sources) == 0 {
			delete(r.tracks, i)
			_ = o.Reject(10, "source unavailable")
			return nil
		}
	} else {
		i.connect(opts)
		i.requestGroup(opts.NewGroup)
	}
	c := i.consumer()
	c.offer = o
	c.priority, c.paused = opts.Priority, opts.Paused
	r.offers[o] = c
	return c
}

// Live tracks and FETCH share one pool. Only the requesting track
// can sacrifice a complete replay to keep forwarding its suffix.
func (r *Relay) reclaim(requester *interest) {
	if r.o.Publishers > 1 {
		return
	}
	r.trimIncoming(requester, true)
	if len(r.free) != 0 {
		return
	}
	for _, c := range r.pubs {
		c.releaseReplays()
		if len(r.free) != 0 {
			return
		}
	}
	for _, c := range r.pubs {
		// Each release removes at least one delivery. A shared frame
		// returns to the pool only after its last reference retires.
		for c.releaseOverlap(c.i == requester) {
			if len(r.free) != 0 {
				return
			}
		}
	}
}

// Only the track requesting a frame can shed a slow consumer.
func (i *interest) evictSlow() {
	for len(i.r.free) == 0 {
		var slow *consumer
		for c := range i.clients {
			if c.queued > 0 && (slow == nil || c.queued > slow.queued) {
				slow = c
			}
		}
		if slow == nil {
			return
		}
		slow.drop(5)
	}
}

// Skip the payload only if no consumer needs it. Replicas still compare
// complete payloads before suppressing duplicates.
func (i *interest) skip(m *zmoq.Object, stream, previous uint64, preserveEnd bool) bool {
	if i.replicas != nil {
		return false
	}
	key := subgroupID(m.Group)
	spare := len(i.r.free) != 0
	claim := m.EndGroup && previous == m.ID
	for c := range i.clients {
		if !c.accepted() {
			continue
		}
		s := c.streams[key]
		room := c.free != nil && (spare || preserveEnd && s.needsUnflagged(c, key, claim))
		if s.ignores(c, stream, previous, m, room) {
			continue
		}
		if !s.covered && !s.extendsReplay(m, previous) && s.queuedSuccessor(m.ID, previous) != nil {
			continue
		}
		if c.matches(m) {
			return false
		}
	}
	for c := range i.clients {
		if !c.accepted() {
			continue
		}
		s := c.streams[key]
		room := c.free != nil && (spare || preserveEnd && s.needsUnflagged(c, key, claim))
		if !s.covered && s.confirmQueued(m.ID, previous) {
			c.streams[key] = s
		} else if !s.ignores(c, stream, previous, m, room) {
			c.omit(key, s, m.ID)
		} else if !s.ended && s.observePrefix(m.ID, previous) {
			c.streams[key] = s
		}
	}
	return true
}

// A filter change affects one track. Pool pressure can make a partial
// copy redundant on any track.
func (r *Relay) trimIncoming(requester *interest, pressure bool) {
	if r.o.Publishers > 1 || len(r.incoming) == 0 {
		return
	}
	for d, f := range r.incoming {
		if f.meta.Fetch {
			continue
		}
		src := r.sources[d.Subscription()]
		if src == nil || !pressure && src.i != requester {
			continue
		}
		// A filter change releases excluded input. Only pressure from
		// this same track can displace a still-needed replacement.
		if src.i.skip(&f.meta, f.stream, f.previous, !pressure || src.i != requester) {
			// Later input for this delivery must not touch the recycled frame.
			delete(r.incoming, d)
			f.release()
			if pressure {
				return
			}
		}
	}
}

func (r *Relay) begin(d zmoq.Delivery, m zmoq.Object) {
	received := time.Now()
	sub := d.Subscription()
	var x *transfer
	var i *interest
	var stream, previous uint64
	if m.Fetch {
		// A publisher fill shares the live subscription but has no
		// subgroup FIN. Only requested history owns a transfer.
		x = r.history[sub]
		if x == nil {
			return
		}
	} else {
		src := r.sources[sub]
		if src == nil {
			return
		}
		i = src.i
		m.First = d.FirstObject()
		// Live boundaries also constrain history when every consumer
		// filters out the object carrying the evidence.
		if !i.observeLive(m) {
			return
		}
		var seen bool
		stream, previous, seen = core.SubgroupProgress(sub)
		if !i.observeSubgroup(&m, seen) {
			return
		}
		if !seen {
			previous = m.ID // no strictly smaller predecessor
		}
	}
	tooLarge := m.Size > uint64(r.o.ObjectBytes) || len(m.Properties) > r.o.ObjectBytes-int(m.Size)
	if i != nil && i.skip(&m, stream, previous, false) {
		i.noteGroup(m.Group.ID)
		return
	}
	if !tooLarge && len(r.free) == 0 {
		r.reclaim(i)
		if i != nil && len(r.free) == 0 {
			i.evictSlow()
			if i.ended {
				return
			}
		}
	}
	if tooLarge || len(r.free) == 0 {
		if x != nil {
			x.stop()
		} else {
			for c := range i.clients {
				c.drop(9)
			}
		}
		return
	}
	if i != nil {
		i.noteGroup(m.Group.ID)
	}
	n := len(r.free) - 1
	f := r.free[n]
	r.free = r.free[:n]
	f.first, f.received = sub.HeaderStart(), received
	f.meta, f.stream, f.previous = m, stream, previous
	f.meta.Properties = append(f.data[:0], m.Properties...)
	f.data = f.data[len(m.Properties):len(m.Properties)]
	f.refs = 1
	r.incoming[d] = f
}
func (f *frame) release() {
	f.refs--
	if f.refs == 0 {
		f.data = f.meta.Properties[:0]
		f.meta = zmoq.Object{}
		f.owner.free = append(f.owner.free, f)
	}
}
func (r *Relay) end(d zmoq.Delivery, err error) {
	f := r.incoming[d]
	if f == nil {
		return
	}
	delete(r.incoming, d)
	if f.meta.Fetch {
		if x := r.history[d.Subscription()]; x != nil && err == nil {
			x.push(record{frame: f})
		}
	} else if src := r.sources[d.Subscription()]; src != nil && err == nil {
		src.i.forward(f)
	}
	f.release()
}

func (i *interest) forward(f *frame) {
	duplicate, ok := i.checkReplica(&f.meta, f.data)
	if !ok {
		return
	}
	g := f.meta.Group
	if i.replicas != nil {
		// Later copies can carry properties even if the first has none.
		g.WithProperties = true
	}
	for c := range i.clients {
		if c.accepted() {
			c.push(g, f, duplicate)
		}
	}
}

type joined struct {
	fin       time.Time
	highest   uint64
	object    uint64 // highest normal object, excluding end statuses
	readers   int
	claims    int // live readers that declared group end
	priority  byte
	hasObject bool
	hasProps  bool // a reader has supplied a nonempty property list
	clean     bool // a reader in the current set finished normally
	sawFlag   bool // a flagged copy can outlive its reader
	endGroup  bool // a flagged reader finished normally at highest
	evicted   bool // only active readers still retain this entry
}

// A terminal status has an ID but does not occupy a location.
func (j *joined) observe(id, status uint64) bool {
	changed := id > j.highest
	if changed {
		j.highest = id
	}
	if status == 0 && (!j.hasObject || id > j.object) {
		j.object, j.hasObject = id, true
		return true
	}
	return changed
}

func (j joined) accepts(m zmoq.Object) bool {
	return m.Priority == j.priority && (j.fin.IsZero() || m.ID <= j.highest)
}

// Count physical streams once. A clean FIN fixes the highest ID even
// if other streams for this subgroup are still delivering earlier objects.
func (i *interest) observeSubgroup(m *zmoq.Object, seen bool) bool {
	key := subgroupID(m.Group)
	if i.groups == nil {
		i.groups = make(map[groupID]joined)
	}
	j, ok := i.groups[key]
	if ok && !j.accepts(*m) {
		i.r.malformed(i.track)
		return false
	}
	changed := j.observe(m.ID, m.Status)
	if len(m.Properties) != 0 && !j.hasProps {
		j.hasProps, changed = true, true
	}
	if !changed && seen {
		return true
	}
	if !seen {
		// Count the original header before reconciling queued copies.
		if m.EndGroup {
			j.claims++
			j.sawFlag = true
		}
		if j.readers != 0 && j.sawFlag && !j.endGroup {
			i.reconcileStart(key, m)
		}
		j.priority = m.Priority
		j.readers++
	}
	i.groups[key] = j
	return true
}

func (i *interest) retainEnd(key groupID) {
	old, full := i.completed.push(key, i.r.o.Objects)
	if !full {
		return
	}
	if i.replicas != nil {
		for c := range i.clients {
			delete(c.delivered, old)
		}
	}
	if j := i.groups[old]; j.readers == 0 {
		delete(i.groups, old)
	} else {
		j.evicted = true
		i.groups[old] = j
	}
}

func (r *Relay) groupEnd(sub zmoq.Subscription, g zmoq.Group, err error) {
	src := r.sources[sub]
	if src == nil {
		return
	}
	if isMalformedTrack(err) {
		r.malformed(src.i.track)
		return
	}
	_, id, seen := core.SubgroupProgress(sub)
	if !seen {
		return
	}
	i := src.i
	key := subgroupID(g)
	at := time.Now()
	j := i.groups[key]
	j.readers--
	if g.EndGroup {
		j.claims--
	}
	firstFIN := err == nil && j.fin.IsZero()
	confirmed := err == nil && g.EndGroup && !j.endGroup
	if err == nil {
		if id != j.highest {
			r.malformed(i.track)
			return
		}
		// A terminal status already excluded its own location.
		if g.EndGroup && j.hasObject && j.object == id && !i.finalObject(g.ID, id) {
			return
		}
		j.clean = true
		j.endGroup = j.endGroup || g.EndGroup
		if firstFIN {
			j.fin = at
			i.retainEnd(key)
		}
	}
	if j.readers > 0 {
		i.groups[key] = j
		// A reset retires one reader. Other readers can still extend
		// the complete objects retained in a partial replay.
		if firstFIN || confirmed {
			// A later FIN can confirm the group end without moving the deadline.
			for c := range i.clients {
				s, ok := c.streams[key]
				if !ok || s.ended {
					continue
				}
				s.observeFIN(c.pub, j)
				c.streams[key] = s
			}
		}
		return
	}
	if j.fin.IsZero() || j.evicted {
		delete(i.groups, key)
	} else {
		retained := j
		retained.clean = false
		i.groups[key] = retained
	}
	for c := range i.clients {
		if c.accepted() {
			c.end(key, j)
		}
	}
}

func (i *interest) observeLive(m zmoq.Object) bool {
	if m.Status != 0 {
		return i.noteStatus(m.Group.ID, m.ID, m.Status)
	}
	if !i.admitPosition(zmoq.Location{Group: m.Group.ID, Object: m.ID}) {
		return false
	}
	// A stream header requires a clean FIN. A datagram is complete now.
	return !m.Datagram || !m.EndGroup || i.finalObject(m.Group.ID, m.ID)
}

func (r *Relay) datagram(sub zmoq.Subscription, m zmoq.Object, b []byte) {
	received := time.Now()
	src := r.sources[sub]
	if src == nil {
		return
	}
	if !src.i.observeLive(m) {
		return
	}
	if duplicate, ok := src.i.checkReplica(&m, b); !ok || duplicate {
		return
	}
	src.i.noteGroup(m.Group.ID)
	for c := range src.i.clients {
		if c.accepted() && !c.opening {
			_ = c.pub.ForwardDatagram(m, b, received)
		}
	}
}
