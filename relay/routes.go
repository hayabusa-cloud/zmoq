// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package relay

import (
	"slices"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zmoq"
)

// Handler serves both roles on one session. Use the same Relay on one
// runtime owner. Each upstream offer has its own grant.
func (r *Relay) Handler() zmoq.Handler {
	h, d := r.Upstream(), r.Downstream()
	h.OnReady = nil
	h.OnSubscribe, h.OnWithdraw, h.OnUnsubscribe = d.OnSubscribe, d.OnWithdraw, d.OnUnsubscribe
	h.OnStatus, h.OnFetch, h.OnFill = d.OnStatus, d.OnFetch, d.OnFill
	h.OnWatch, h.OnWatchEnd, h.OnWatchUpdate = d.OnWatch, d.OnWatchEnd, d.OnWatchUpdate
	h.OnPublished, h.OnChange, h.OnFetchClosed, h.Allow = d.OnPublished, d.OnChange, d.OnFetchClosed, d.Allow
	h.OnCapacity = d.OnCapacity
	h.UpdatePosition = d.UpdatePosition
	h.OnPublish = r.publish
	return h
}

type watch struct {
	kind    zmoq.WatchKind
	prefix  []string
	known   map[*watch]bool    // one publisher per announced name, false awaits withdrawal
	matched map[*interest]bool // false awaits skip capacity, true commits an offer or skip
	waiting bool
}

func prefix(ns, pre []string) bool { return len(ns) >= len(pre) && slices.Equal(ns[:len(pre)], pre) }
func same(a, b zmoq.Track) bool    { return a.Name == b.Name && slices.Equal(a.Namespace, b.Namespace) }
func (r *Relay) publisher(t zmoq.Track) zmoq.Session {
	for w, v := range r.watches {
		if v.kind == zmoq.PublishNamespace && prefix(t.Namespace, v.prefix) {
			return w.Session()
		}
	}
	if i := r.find(t); i != nil {
		for session, src := range i.sources {
			if src.established {
				return session
			}
		}
	}
	return r.source
}

func (r *Relay) allow(a zmoq.Attempt) bool {
	p := a.Publication
	if c := r.pubs[p]; c != nil {
		return r.o.Authorize(p.Session(), c.i.track)
	}
	return r.o.Authorize(p.Session(), p.Track())
}

func (r *Relay) watch(o zmoq.Offer, kind zmoq.WatchKind, ns []string) {
	if len(r.watches) >= r.o.Consumers {
		_ = o.Reject(9, "")
		return
	}
	t := zmoq.Track{Namespace: ns}
	if kind == zmoq.PublishNamespace {
		if r.o.AuthorizePublish == nil || !r.o.AuthorizePublish(o.Session(), t) {
			_ = o.Reject(1, "")
			return
		}
		if !r.admitNamespace(o.Session(), ns) {
			_ = o.Reject(1, "")
			return
		}
	} else if !r.o.Authorize(o.Session(), t) {
		_ = o.Reject(1, "")
		return
	}
	w, err := o.AcceptWatch()
	if err != nil {
		return
	}
	v := &watch{kind: kind, prefix: ns}
	switch kind {
	case zmoq.SubscribeNamespace:
		v.known = make(map[*watch]bool)
	case zmoq.SubscribeTracks:
		v.matched = make(map[*interest]bool)
	}
	r.watches[w] = v
	if kind == zmoq.PublishNamespace {
		for i := range r.tracks {
			if prefix(i.track.Namespace, ns) && len(i.clients) != 0 {
				i.pull(w.Session(), zmoq.Options{Priority: 128})
			}
		}
		for dst, sub := range r.watches {
			if sub.kind != zmoq.SubscribeNamespace || sub.waiting || dst.Session() == w.Session() {
				continue
			}
			if !r.o.Authorize(dst.Session(), zmoq.Track{Namespace: sub.prefix}) {
				_ = dst.Cancel()
				continue
			}
			r.announce(dst, sub, v)
		}
		r.resolve()
	} else {
		r.refresh(w, ns)
	}
}
func (r *Relay) unwatch(w zmoq.Watch, _ error) {
	old := r.watches[w]
	delete(r.watches, w)
	if old == nil || old.kind != zmoq.PublishNamespace {
		return
	}
	for dst, v := range r.watches {
		if v.known[old] {
			v.known[old] = false
			if !v.waiting {
				r.withdraw(dst, v, old)
			}
		}
	}
}

// Only an admitted notification changes the subscriber's view. A full
// queue needs one capacity wake regardless of how many publishers change.
func (v *watch) admit(w zmoq.Watch, err error) bool {
	switch err {
	case nil:
		return true
	case iox.ErrWouldBlock:
		v.waiting = true
	default:
		_ = w.Cancel()
	}
	return false
}

// A namespace key retains the prefix without retaining its source session.
func (r *Relay) announce(w zmoq.Watch, v, src *watch) bool {
	ns := src.prefix
	if v.known[src] || !prefix(ns, v.prefix) || r.o.Publishers > 1 && v.announced(ns) {
		return true
	}
	if !r.o.Authorize(w.Session(), zmoq.Track{Namespace: ns}) {
		return true
	}
	if !v.admit(w, w.Announce(ns)) {
		return false
	}
	v.known[src] = true
	return true
}

func (r *Relay) withdraw(w zmoq.Watch, v, old *watch) bool {
	if !r.represent(w, v, old.prefix) && !v.admit(w, w.Remove(old.prefix)) {
		return false
	}
	delete(v.known, old)
	return true
}

func (r *Relay) refresh(w zmoq.Watch, ns []string) {
	v := r.watches[w]
	if v == nil || v.kind == zmoq.PublishNamespace {
		return
	}
	if !r.o.Authorize(w.Session(), zmoq.Track{Namespace: ns}) {
		_ = w.Cancel()
		return
	}
	v.prefix = ns
	if v.kind == zmoq.SubscribeTracks {
		for i := range r.tracks {
			if i.established && r.matchOne(w, v, i) {
				i.sync()
			}
		}
		return
	}
	// A prefix change implicitly removes excluded names, even while
	// blocked. Process remaining withdrawals before occupying new name slots.
	for src := range v.known {
		if !prefix(src.prefix, ns) {
			delete(v.known, src)
		}
	}
	if v.waiting {
		return
	}
	for src, active := range v.known {
		if !active && !r.withdraw(w, v, src) {
			return
		}
	}
	for other, src := range r.watches {
		if src.kind == zmoq.PublishNamespace && other.Session() != w.Session() && !r.announce(w, v, src) {
			return
		}
	}
}

func (r *Relay) resolve() {
	for o, t := range r.waiting {
		if r.publisher(t) != (zmoq.Session{}) {
			delete(r.waiting, o)
			r.join(o, t)
		}
	}
}
func (r *Relay) publish(o zmoq.Offer, t zmoq.Track, info zmoq.Info) {
	if r.o.AuthorizePublish == nil || !r.o.AuthorizePublish(o.Session(), t) {
		_ = o.Reject(1, "")
		return
	}
	i := r.find(t)
	if !r.admitTrack(o.Session(), t, i) {
		_ = o.Reject(1, "")
		return
	}
	if i == nil && len(r.tracks) >= r.o.Consumers {
		_ = o.Reject(9, "")
		return
	}
	if i != nil && (i.sources[o.Session()] != nil || !i.acceptsLifetime(info.Properties)) {
		_ = o.Reject(0x20, "")
		return
	}
	sub, err := o.AcceptPublish()
	if err != nil {
		_ = o.Reject(9, "")
		return
	}
	if i == nil {
		i = r.interest(t)
	}
	src := i.attach(sub, true)
	if !src.establish() {
		return
	}
	// Direct requests and watches share the same publication decision.
	for pending, track := range r.waiting {
		if same(track, t) {
			delete(r.waiting, pending)
			r.reserve(pending, track)
		}
	}
	src.admit()
}
func (r *Relay) match(i *interest) {
	// A watch can disappear or change its filter while a pause is in flight.
	// Rebuild demand before the caller synchronizes the source once.
	i.refresh = false
	for w, v := range r.watches {
		if v.kind == zmoq.SubscribeTracks {
			r.matchOne(w, v, i)
		}
	}
}

func (v *watch) skip(w zmoq.Watch, i *interest) {
	// A full relay can skip only a track selected by this watch. The
	// selection may have changed while a previous skip waited for credit.
	if !w.Matches(i.track, zmoq.Info{Properties: i.properties}) {
		delete(v.matched, i)
		return
	}
	v.matched[i] = v.admit(w, w.Skip(i.track))
}

func (v *watch) resumeSkips(w zmoq.Watch) {
	for i, committed := range v.matched {
		if committed {
			continue
		}
		if !v.eligible(w.Session(), i) {
			delete(v.matched, i)
			continue
		}
		v.skip(w, i)
		if v.waiting {
			return
		}
	}
}

// A session can start publishing or subscribing directly while a skip
// waits for capacity. Only direct consumers have an originating offer.
func (v *watch) eligible(s zmoq.Session, i *interest) bool {
	if !prefix(i.track.Namespace, v.prefix) || i.sources[s] != nil || !i.r.o.Authorize(s, i.track) {
		return false
	}
	for c := range i.clients {
		if c.offer.Session() == s {
			return false
		}
	}
	return true
}

// matchOne reports a change in upstream demand. A skip needs no live position.
func (r *Relay) matchOne(w zmoq.Watch, v *watch, i *interest) bool {
	if _, decided := v.matched[i]; decided || !v.eligible(w.Session(), i) {
		return false
	}
	if len(r.offers)+len(r.pubs) >= r.o.Consumers {
		v.skip(w, i)
		return false
	}
	info, ok := i.current(w.Options().Filter)
	if !ok {
		if i.refresh || !w.Matches(i.track, zmoq.Info{Properties: i.properties}) {
			return false
		}
		i.refresh = true
		return true
	}
	p, err := w.Publish(i.track, info)
	if err != nil {
		if err != zmoq.ErrFiltered {
			v.skip(w, i)
		}
		return false
	}
	c := i.consumer()
	c.pub, c.opening = p, true
	c.configure(p.Options())
	r.pubs[p] = c
	v.matched[i] = true
	return true
}
func (r *Relay) published(p zmoq.Publication, err error) {
	if c := r.pubs[p]; c != nil {
		if err != nil {
			c.leave()
			return
		}
		c.recheck()
		c.opening = false
		if c.restricted {
			r.trimIncoming(c.i, false)
		}
		c.pump()
		c.i.sync()
	}
}

func (r *Relay) updatePosition(p zmoq.Publication, filter zmoq.Filter) (zmoq.Location, bool, error) {
	c := r.pubs[p]
	if c == nil || c.i.ended {
		return zmoq.Location{}, false, zmoq.ErrClosed
	}
	if !r.o.Authorize(p.Session(), c.i.track) {
		return zmoq.Location{}, false, zmoq.ErrDenied
	}
	last, known, err := c.i.position(filter)
	if err == iox.ErrWouldBlock && !c.waiting {
		// The pending update needs a current source even if the consumer
		// remains paused until that update commits.
		c.waiting = true
		c.i.sync()
	}
	return last, known, err
}

func (r *Relay) changed(p zmoq.Publication, o zmoq.Options) {
	if c := r.pubs[p]; c != nil {
		c.configure(o)
		if c.restricted {
			r.trimIncoming(c.i, false)
		}
		c.recheck()
		c.i.requestGroup(o.NewGroup)
		if c.waiting {
			// The source admission batches demand across all waiters.
			c.waiting = false
		} else {
			c.i.sync()
		}
	}
}

func (r *Relay) lookup(o zmoq.Offer, t zmoq.Track) {
	if !r.o.Authorize(o.Session(), t) {
		_ = o.Reject(1, "")
		return
	}
	if info, ok := r.find(t).current(zmoq.Filter{}); ok {
		_ = o.Respond(info)
		return
	}
	s := r.publisher(t)
	if len(r.status) >= r.o.Consumers {
		_ = o.Reject(9, "")
		return
	}
	w, err := s.TrackStatus(t, zmoq.Options{})
	if err != nil {
		_ = o.Reject(0x10, "")
		return
	}
	r.status[w] = o
}
func (r *Relay) gotStatus(w zmoq.Watch, info zmoq.Info, err error) {
	if o, ok := r.status[w]; ok {
		delete(r.status, w)
		if err != nil {
			reject(o, err)
			return
		}
		t := o.Track()
		if !r.o.Authorize(o.Session(), t) {
			_ = o.Reject(1, "")
			return
		}
		if i := r.find(t); i != nil {
			if info.Largest != nil && !i.admitPosition(*info.Largest) {
				_ = o.Reject(malformedTrack, "")
				return
			}
			info.Largest = i.statusPosition(w.Session(), info.Largest)
		}
		_ = o.Respond(info)
	}
}
func reject(o zmoq.Offer, err error) {
	code := uint64(10)
	if e, ok := err.(*zmoq.Error); ok && e.Scope == "request" {
		if e.Code == 0x33 {
			_ = o.RejectWith(zmoq.Error{Code: 0x33, Unsupported: e.Unsupported})
			return
		}
		if e.Code != 0x34 {
			code = e.Code
		}
	}
	_ = o.Reject(code, "")
}
