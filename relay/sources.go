// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package relay

import (
	"slices"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zmoq"
)

// A source owns a single upstream request. Its track can survive the
// withdrawal of this session or a failed attempt to add a replica.
type source struct {
	i                                     *interest
	sub                                   zmoq.Subscription
	pushed, established, paused, updating bool
	priority                              byte
	status                                *zmoq.Location // TRACK_STATUS uses a separate request
	newGroup, outstanding                 *uint64
}

func (r *Relay) find(t zmoq.Track) *interest {
	for i := range r.tracks {
		if same(i.track, t) {
			return i
		}
	}
	return nil
}

func (r *Relay) interest(t zmoq.Track) *interest {
	i := &interest{r: r, track: t, sources: make(map[zmoq.Session]*source), clients: make(map[*consumer]bool)}
	if r.o.Publishers > 1 {
		i.replicas = newReplicas(r.o.Objects)
	}
	r.tracks[i] = true
	return i
}

func (i *interest) attach(sub zmoq.Subscription, pushed bool) *source {
	s := &source{i: i, sub: sub, pushed: pushed}
	i.sources[sub.Session()] = s
	i.r.sources[sub] = s
	if len(i.sources) == 1 {
		// A standalone FETCH can precede the first live request. Allow
		// a retry after refusal, but never move an established binding.
		for _, x := range i.r.history {
			if x.ready && (x.live == nil || !x.live.established) && same(x.track, i.track) {
				x.live = i
			}
		}
	}
	return s
}

func (i *interest) pull(session zmoq.Session, opts zmoq.Options) {
	if session == (zmoq.Session{}) || i.sources[session] != nil || len(i.sources) >= i.r.o.Publishers {
		return
	}
	// A broad live subscription can serve consumers with different filters.
	sub, err := session.SubscribeWith(i.track, zmoq.Options{Priority: opts.Priority, NewGroup: opts.NewGroup})
	if err == nil {
		i.attach(sub, false).outstanding = opts.NewGroup
	}
}

func (i *interest) connect(opts zmoq.Options) {
	for w, v := range i.r.watches {
		if v.kind == zmoq.PublishNamespace && prefix(i.track.Namespace, v.prefix) {
			i.pull(w.Session(), opts)
		}
	}
	i.pull(i.r.source, opts)
}

// A shared publication cannot lengthen a later source's forwarding limit.
func (i *interest) acceptsLifetime(properties string) bool {
	if !i.established || properties == i.properties {
		return true
	}
	limit, bound := zmoq.Info{Properties: properties}.MaxCacheDuration()
	current, set := zmoq.Info{Properties: i.properties}.MaxCacheDuration()
	return !bound || set && current <= limit
}

func (s *source) establish() bool {
	i := s.i
	if l, ok := s.sub.Largest(); ok {
		if !i.admitPosition(l) {
			return false
		}
		i.noteGroup(l.Group)
	}
	if !i.established {
		i.properties = s.sub.Properties()
		i.established = true
	}
	s.established = true
	s.set(s.sub.Options())
	return true
}

func (s *source) set(o zmoq.Options) {
	s.paused, s.priority = o.Paused, o.Priority
}

func (r *Relay) subscribed(sub zmoq.Subscription, err error) {
	if x := r.history[sub]; x != nil {
		x.accept(err)
		return
	}
	if s := r.sources[sub]; s != nil {
		if err != nil {
			s.remove(err)
			return
		}
		if !s.i.acceptsLifetime(sub.Properties()) {
			s.remove(zmoq.ErrDenied)
			_ = sub.Cancel()
			return
		}
		if s.establish() {
			s.admit()
		}
	}
}

func filterEnd(f zmoq.Filter) zmoq.Location {
	switch f.Mode {
	case zmoq.ThroughGroup:
		return zmoq.Location{Group: f.End.Group, Object: ^uint64(0)}
	case zmoq.Between:
		return f.End
	}
	return zmoq.Location{Group: ^uint64(0), Object: ^uint64(0)}
}

// Both intervals are absolute. Next past the final location is empty.
// The relay requests all ranges upstream, so only location bounds can
// restrict coverage.
func covers(have, want zmoq.Filter) bool {
	return have.Mode == zmoq.All || !want.Valid() || have.Contains(want.Start) && have.Contains(filterEnd(want))
}

// A live subscription with no end stays open. A FETCH with no end stops
// at the candidate source's largest object.
func (i *interest) selectSource(want zmoq.Filter, fetch bool) (best *source, last zmoq.Location, known bool) {
	if i == nil {
		return
	}
	for _, s := range i.sources {
		if !s.established || s.paused {
			continue
		}
		have, active := s.sub.LocationFilter()
		if !active {
			continue
		}
		l, ok := s.sub.Largest()
		if s.status != nil && (!ok || l.Before(*s.status)) {
			l, ok = *s.status, true
		}
		if known && (!ok || !last.Before(l)) {
			continue
		}
		if fetch && (want.Mode == zmoq.All || want.Mode == zmoq.From) {
			if !have.Contains(want.Start) || ok && !l.Before(want.Start) && !have.Contains(l) {
				continue
			}
		} else if have.Mode != zmoq.All {
			// Next and Relative only move forward. A source that fails
			// at its own position cannot cover an earlier start either.
			var at *zmoq.Location
			if ok {
				at = &l
			}
			if !covers(have, want.Absolute(at)) {
				continue
			}
		}
		best, last, known = s, l, ok
	}
	return
}

// An eligible source with no objects gives a valid empty position.
func (i *interest) position(want zmoq.Filter) (zmoq.Location, bool, error) {
	s, last, known := i.selectSource(want, false)
	if s == nil {
		return zmoq.Location{}, false, iox.ErrWouldBlock
	}
	return last, known, nil
}

func (i *interest) current(filter zmoq.Filter) (zmoq.Info, bool) {
	if i == nil {
		return zmoq.Info{}, false
	}
	last, known, err := i.position(filter)
	info := zmoq.Info{Properties: i.properties}
	if known {
		info.Largest = new(last)
	}
	return info, err == nil
}

// A source may have resumed and advanced while TRACK_STATUS was in flight.
// Keep the upstream answer when no active source has a newer observation.
func (i *interest) statusPosition(session zmoq.Session, reported *zmoq.Location) *zmoq.Location {
	if reported != nil {
		if s := i.sources[session]; s != nil && (s.status == nil || s.status.Before(*reported)) {
			s.status = new(*reported)
		}
		i.noteGroup(reported.Group)
	}
	last, known, err := i.position(zmoq.Filter{})
	if err == nil && known && (reported == nil || reported.Before(last)) {
		return new(last)
	}
	return reported
}

func (s *source) admit() {
	i := s.i
	if !s.paused {
		for c := range i.clients {
			if !c.accepted() {
				c.accept()
			} else if c.waiting {
				// A narrower source can leave the same update waiting.
				// Only a committed change clears demand for its position.
				_ = c.pub.ResumeUpdate()
			}
		}
	}
	if !i.ended {
		i.r.match(i)
	}
	i.sync()
}

func (s *source) remove(err error) {
	i := s.i
	delete(i.r.sources, s.sub)
	delete(i.sources, s.sub.Session())
	if len(i.sources) > 0 {
		return
	}
	i.ended = true
	delete(i.r.tracks, i)
	for _, w := range i.r.watches {
		delete(w.matched, i)
	}
	for c := range i.clients {
		if !c.accepted() {
			reject(c.offer, err)
			c.leave()
		} else if err != nil {
			if e, ok := err.(*zmoq.Error); ok && e.Scope == "publication" {
				c.drop(e.Code)
			} else {
				c.drop(0)
			}
		} else {
			c.finish()
		}
	}
}

// A status excludes its own ID. A final object occupies its ID, even
// when that ID has no representable successor.
type groupEnd struct {
	object uint64
	final  bool
}

func (end groupEnd) excludes(id uint64) bool {
	return id > end.object || id == end.object && !end.final
}

type trackEnd struct {
	at    zmoq.Location
	final bool
}

func (end trackEnd) excludes(at zmoq.Location) bool {
	return end.at.Before(at) || !end.final && at == end.at
}

// Live and FETCH delivery share one track end and a bounded FIFO of groups.
type liveEnds struct {
	track  *trackEnd
	groups map[uint64]groupEnd
	order  fifo[uint64]
}

// Push each distinct boundary once and return the key it displaced.
type fifo[K any] struct {
	keys []K
	next int
}

func (q *fifo[K]) push(key K, limit int) (old K, full bool) {
	if q.keys == nil {
		q.keys = make([]K, 0, limit)
	}
	if len(q.keys) < cap(q.keys) {
		q.keys = append(q.keys, key)
		return old, false
	}
	old, q.keys[q.next] = q.keys[q.next], key
	q.next++
	if q.next == len(q.keys) {
		q.next = 0
	}
	return old, true
}

func (e *liveEnds) excludes(at zmoq.Location) bool {
	if e == nil {
		return false
	}
	if e.track != nil && e.track.excludes(at) {
		return true
	}
	if e.groups == nil {
		return false
	}
	end, ok := e.groups[at.Group]
	return ok && end.excludes(at.Object)
}

func (i *interest) admitPosition(at zmoq.Location) bool {
	if i.ends.excludes(at) {
		i.r.malformed(i.track)
		return false
	}
	return true
}

// Only a final object contributes positive evidence. A status cannot
// establish whether the preceding location was occupied.
func (i *interest) positions(yield func(zmoq.Location) bool) {
	for group, end := range i.ends.groups {
		if end.final && !yield(zmoq.Location{Group: group, Object: end.object}) {
			return
		}
	}
	i.observations(yield)
}

// Group-end admission checks its own retained slot directly and only
// needs these other observations.
func (i *interest) observations(yield func(zmoq.Location) bool) {
	if end := i.ends.track; end != nil && end.final && !yield(end.at) {
		return
	}
	for _, s := range i.sources {
		if !s.established {
			continue
		}
		if at, ok := s.sub.Largest(); ok && !yield(at) {
			return
		}
		if s.status != nil && !yield(*s.status) {
			return
		}
	}
	for key, j := range i.groups {
		if j.hasObject && !yield(zmoq.Location{Group: key.group, Object: j.object}) {
			return
		}
	}
	if i.replicas != nil {
		window := i.replicas.retained()
		for j := range window {
			if window[j].id.status == 0 && !yield(window[j].at) {
				return
			}
		}
	}
}

func (i *interest) noteStatus(group, id, status uint64) bool {
	if status == 4 {
		return i.noteTrackEnd(trackEnd{at: zmoq.Location{Group: group, Object: id}})
	}
	return i.noteGroupEnd(group, groupEnd{object: id})
}

func (i *interest) finalObject(group, id uint64) bool {
	return i.noteGroupEnd(group, groupEnd{object: id, final: true})
}

func (i *interest) noteTrackEnd(end trackEnd) bool {
	for at := range i.positions {
		if end.excludes(at) {
			i.r.malformed(i.track)
			return false
		}
	}
	i.rememberTrackEnd(end)
	return true
}

func (i *interest) rememberTrackEnd(end trackEnd) {
	if old := i.ends.track; old == nil || end.at.Before(old.at) {
		i.ends.track = new(end)
	}
}

func (i *interest) noteGroupEnd(group uint64, end groupEnd) bool {
	for at := range i.observations {
		if at.Group == group && end.excludes(at.Object) {
			i.r.malformed(i.track)
			return false
		}
	}
	if !i.rememberGroupEnd(group, end) {
		i.r.malformed(i.track)
		return false
	}
	return true
}

// Check the previous end in the same lookup that decides whether this
// group needs a new slot. Repeated observations keep their FIFO position.
func (i *interest) rememberGroupEnd(group uint64, end groupEnd) bool {
	e := &i.ends
	if old, ok := e.groups[group]; ok {
		if old.final && end.excludes(old.object) {
			return false
		}
		if end.object < old.object {
			e.groups[group] = end
		}
		return true
	}
	if e.groups == nil {
		e.groups = make(map[uint64]groupEnd, i.r.o.Objects)
	}
	if old, full := e.order.push(group, i.r.o.Objects); full {
		delete(e.groups, old)
	}
	e.groups[group] = end
	return true
}

// Group requests share a track-wide history even when a source leaves.
func (i *interest) noteGroup(group uint64) {
	if i.hasGroup && group <= i.lastGroup {
		return
	}
	// The first group on an empty track also satisfies a sent request.
	for _, s := range i.sources {
		s.outstanding = nil
	}
	i.lastGroup, i.hasGroup = group, true
}

func (i *interest) requestGroup(n *uint64) {
	if n == nil || *n != 0 && *n <= i.lastGroup {
		return
	}
	for _, s := range i.sources {
		if s.outstanding != nil && *s.outstanding >= *n || s.newGroup != nil && *s.newGroup >= *n {
			continue
		}
		s.newGroup = new(*n)
	}
}

// Recompute demand on owner events. Each upstream has at most one
// unacknowledged update. Later changes are folded into the next one.
func (i *interest) sync() {
	if i.ended {
		return
	}
	pause := !i.refresh
	priority := byte(255)
	for c := range i.clients {
		if !c.accepted() || c.waiting || !c.paused {
			pause = false
			priority = min(c.priority, priority)
		}
	}
	for _, s := range i.sources {
		if len(i.clients) == 0 && !i.refresh && !s.pushed {
			s.remove(nil)
			_ = s.sub.Cancel()
			continue
		}
		if !s.established || s.updating {
			continue
		}
		var u zmoq.Update
		if pause != s.paused {
			u.Paused = &pause
		}
		if !pause {
			if s.priority != priority && len(i.clients) > 0 {
				u.Priority = &priority
			}
			if f, ok := s.sub.LocationFilter(); ok && !covers(f, zmoq.Filter{}) {
				u.Filter = &zmoq.Filter{}
			}
		}
		group := s.newGroup
		if group != nil {
			s.newGroup = nil
			if s.sub.DynamicGroups() && (*group == 0 || *group > i.lastGroup) {
				u.NewGroup = group
			}
		}
		if u.Paused == nil && u.Priority == nil && u.Filter == nil && u.NewGroup == nil {
			continue
		}
		if err := s.sub.Update(u); err != nil {
			s.remove(err)
			_ = s.sub.Cancel()
			continue
		}
		if u.NewGroup != nil {
			// Only the group request outlives this update.
			s.outstanding = group
		}
		s.updating = true
		if pause {
			s.paused = true
		}
	}
}

func (r *Relay) updated(sub zmoq.Subscription, info zmoq.Info, err error) {
	if s := r.sources[sub]; s != nil {
		s.updating = false
		if err != nil {
			// PUBLISH_DONE and stream closure retire this source.
			s.established = false
			return
		}
		r.state(sub, sub.Options(), info)
	}
}

func (r *Relay) state(sub zmoq.Subscription, o zmoq.Options, info zmoq.Info) {
	if s := r.sources[sub]; s != nil {
		s.set(o)
		if info.Largest != nil {
			if !s.i.admitPosition(*info.Largest) {
				return
			}
			s.i.noteGroup(info.Largest.Group)
		}
		if s.i.refresh || s.i.pending() {
			s.admit()
		} else {
			s.i.sync()
		}
	}
}

func (i *interest) pending() bool {
	for c := range i.clients {
		if !c.accepted() || c.waiting {
			return true
		}
	}
	return false
}

// Count sessions, not announcements. A single publisher may own both a
// namespace and a matching track.
func (r *Relay) admitTrack(session zmoq.Session, t zmoq.Track, i *interest) bool {
	owners := map[zmoq.Session]bool{session: true}
	if i != nil {
		for s := range i.sources {
			owners[s] = true
		}
	}
	for w, v := range r.watches {
		if v.kind == zmoq.PublishNamespace && prefix(t.Namespace, v.prefix) {
			owners[w.Session()] = true
		}
	}
	return len(owners) <= r.o.Publishers
}

func (r *Relay) admitNamespace(session zmoq.Session, ns []string) bool {
	if !r.admitTrack(session, zmoq.Track{Namespace: ns}, nil) {
		return false
	}
	for w, v := range r.watches {
		if v.kind != zmoq.PublishNamespace || !prefix(v.prefix, ns) {
			continue
		}
		if w.Session() == session && slices.Equal(ns, v.prefix) || !r.admitTrack(session, zmoq.Track{Namespace: v.prefix}, nil) {
			return false
		}
	}
	for i := range r.tracks {
		if prefix(i.track.Namespace, ns) && !r.admitTrack(session, i.track, i) {
			return false
		}
	}
	return true
}

func (v *watch) announced(ns []string) bool {
	for src := range v.known {
		if slices.Equal(src.prefix, ns) {
			return true
		}
	}
	return false
}

// A matching namespace remains visible until its last publisher leaves.
func (r *Relay) represent(dst zmoq.Watch, v *watch, ns []string) bool {
	for w, src := range r.watches {
		if src.kind == zmoq.PublishNamespace && w.Session() != dst.Session() && slices.Equal(ns, src.prefix) {
			v.known[src] = true
			return true
		}
	}
	return false
}
