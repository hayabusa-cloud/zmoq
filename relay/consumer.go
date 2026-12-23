// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package relay

import (
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/core"
)

// A consumer shares its bounded delivery slots across subgroups. Only the
// head of each subgroup may be borrowed by the transport.
type delivery struct {
	c          *consumer
	frame      *frame
	next       *delivery
	done       zmoq.Result
	firstID    uint64 // first object of this copy, including completed writes
	properties bool
	endGroup   bool
	borrowed   bool
	pending    bool // continuity with the queued prefix still needs evidence
	suffix     bool // the writer can cross a filtered gap on admission
}

// Each consumer selects its own header without altering the shared frame.
func (d *delivery) group() zmoq.Group {
	g := d.frame.meta.Group
	g.WithProperties, g.EndGroup = d.properties, d.endGroup
	return g
}

// Keep both headers and the prefix bound inline in the subgroup map.
type headerFlags uint8

const (
	withProperties headerFlags = 1 << iota
	endOfGroup
)

func flagsOf(g zmoq.Group) headerFlags {
	var h headerFlags
	if g.WithProperties {
		h |= withProperties
	}
	if g.EndGroup {
		h |= endOfGroup
	}
	return h
}

func (h headerFlags) properties() bool { return h&withProperties != 0 }
func (h headerFlags) endsGroup() bool  { return h&endOfGroup != 0 }

type subgroup struct {
	out                     zmoq.Subgroup
	first, last             *delivery
	replay                  *delivery // one alternate prefix across readers, newest first
	retiring                *delivery
	fin                     core.RelayFIN
	stream, firstID         uint64
	lastID, finalID         uint64
	minStart                uint64      // least start excluding the missed predecessor, zero if none
	covered                 bool        // contiguous from the subscriber's selected firstID
	source, sent            headerFlags // selected source and current downstream header
	confirmed               bool        // a clean upstream FIN carried END_OF_GROUP
	started, stopped, ended bool
	omitted                 bool
}

type consumer struct {
	i     *interest
	offer zmoq.Offer
	pub   zmoq.Publication

	opening, closed, finished   bool
	restricted, paused, waiting bool
	objectFilter                bool // selection can have gaps inside a subgroup
	priority                    byte

	streams          map[groupID]subgroup
	delivered        map[groupID]bool // successful replica FINs in the retained window
	onRetire         func(zmoq.Group, error)
	free, held       *delivery
	queued, borrowed int
}

func (i *interest) consumer() *consumer {
	c := &consumer{i: i, streams: make(map[groupID]subgroup)}
	c.onRetire = c.retired
	if i.replicas != nil {
		c.delivered = make(map[groupID]bool)
	}
	// Keep the previous limit of one active object plus Queue more.
	// Bind results once so retries and subsequent objects reuse them.
	slots := make([]delivery, min(i.r.o.Queue, i.r.o.Objects-1)+1)
	for j := range slots {
		d := &slots[j]
		d.c, d.done, d.next = c, d.complete, c.free
		c.free = d
	}
	i.clients[c] = true
	return c
}

func (c *consumer) accepted() bool { return c.pub != (zmoq.Publication{}) }

func (c *consumer) configure(o zmoq.Options) {
	c.priority, c.paused = o.Priority, o.Paused
	c.restricted = c.restricted || o.Paused || o.Filter.Mode != zmoq.All || len(o.Filters) != 0
	c.objectFilter = false
	for _, f := range o.Filters {
		if f.Kind == zmoq.FilterObject || f.Kind == zmoq.FilterObjectProperty {
			c.objectFilter = true
			break
		}
	}
}

func (c *consumer) accept() {
	i := c.i
	opts := c.offer.Options()
	info, ok := i.current(opts.Filter)
	if !ok {
		return
	}
	if !i.r.o.Authorize(c.offer.Session(), i.track) {
		_ = c.offer.Reject(1, "")
		c.detach()
		return
	}
	c.configure(opts)
	var err error
	c.pub, err = c.offer.AcceptInfo(info)
	if err != nil {
		_ = c.offer.Reject(9, "")
		c.detach()
		return
	}
	delete(i.r.offers, c.offer)
	i.r.pubs[c.pub] = c
}

func (c *consumer) leave() {
	if c.closed {
		return
	}
	c.detach()
	c.i.sync()
}

// A refused offer releases its slot before other watches are considered.
// The caller recomputes upstream demand after the admission decision.
func (c *consumer) detach() {
	c.closed = true
	i := c.i
	delete(i.r.offers, c.offer)
	delete(i.r.pubs, c.pub)
	delete(i.clients, c)
	for g, s := range c.streams {
		c.discard(g, s)
	}
	if len(i.clients) == 1 {
		// The remaining consumer no longer needs to reserve a shared frame.
		for last := range i.clients {
			last.resumeHeld()
		}
	}
	if !i.ended && c.accepted() {
		i.r.trimIncoming(i, false)
	}
}

func (c *consumer) drop(code uint64) {
	if c.closed {
		return
	}
	if !c.accepted() {
		_ = c.offer.Reject(9, "")
	} else if c.opening {
		_ = c.pub.Cancel()
	} else {
		_ = c.pub.Abort(code, "")
	}
	c.leave()
}

// A queued object already occupies a frame before writer admission.
func (s *subgroup) tail() (id, stream uint64) {
	if s.last != nil {
		return s.last.frame.meta.ID, s.last.frame.stream
	}
	return s.lastID, s.stream
}

func (s *subgroup) completeThrough(last uint64) bool {
	return !s.fin.At.IsZero() && last == s.finalID && (!s.sent.endsGroup() || s.confirmed)
}

// An unresolved transition after the head leaves the selected prefix intact.
func (s *subgroup) pendingTail() bool {
	return s.first != nil && !s.first.pending && s.last.pending && !s.omitted
}

// Before the first admission the entire queue can move. Once the
// writer starts, only a blocked suffix can leave room for a replay.
func (s *subgroup) beforeSuffix(id uint64) bool {
	d := s.first
	if d == nil || d.borrowed || s.omitted || id >= d.frame.meta.ID {
		return false
	}
	return !s.started || d.suffix && (id < s.firstID || id > s.lastID)
}

func (s *subgroup) retains(id, last uint64) bool {
	if id < s.firstID || id > last || s.beforeSuffix(id) {
		return false
	}
	if s.covered {
		return true
	}
	if !s.pendingTail() {
		return false
	}
	if id == last {
		return true
	}
	// Each selected interval includes completed writes. A pending
	// delivery starts at its own ID until its predecessor is known.
	for d := s.first; d != s.last; d = d.next {
		if d.firstID <= id && id <= d.frame.meta.ID {
			return true
		}
	}
	return false
}

func (s *subgroup) startsAt(id uint64) bool {
	return s.firstID == id && (s.covered || s.pendingTail())
}

// A replacement can sit behind a writer that still owns its header.
// Only a start that has not reserved an output can change its flags.
func (s *subgroup) queuedStart() *delivery {
	d := s.first
	if d != nil && (d.borrowed || !s.started && s.out != (zmoq.Subgroup{})) {
		d = d.next
	}
	for ; d != nil; d = d.next {
		if d.frame.meta.ID == s.firstID && d.properties == s.source.properties() {
			return d
		}
	}
	return nil
}

// Reconcile group-end claims before payload completion can reorder
// readers. Each input stream retains its original flag for FIN.
func (i *interest) reconcileStart(g groupID, m *zmoq.Object) {
	id := m.ID
	for in, f := range i.r.incoming {
		if f.meta.Fetch || f.meta.EndGroup == m.EndGroup || f.meta.ID != id || f.previous != id || subgroupID(f.meta.Group) != g {
			continue
		}
		if src := i.r.sources[in.Subscription()]; src != nil && src.i == i {
			f.meta.EndGroup, m.EndGroup = false, false
		}
	}
	if m.EndGroup {
		return
	}
	// After fanout, only private deliveries can change their headers.
	for c := range i.clients {
		s := c.streams[g]
		if s.ended {
			continue
		}
		if d := s.replay; d != nil && d.firstID == id {
			d.endGroup = false
		}
		if s.firstID != id || !s.source.endsGroup() {
			continue
		}
		if d := s.queuedStart(); d != nil {
			d.endGroup = false
			s.source &^= endOfGroup
			c.streams[g] = s
		}
	}
}

// A duplicate can establish the predecessor of an unmarked head
// without another payload copy.
func (s *subgroup) observePrefix(id, previous uint64) bool {
	if previous >= id || !s.startsAt(id) || s.minStart == previous+1 {
		return false
	}
	if !s.started && s.first != nil && s.first.frame.meta.ID == id {
		// Admission may still be waiting for the previous sender's result.
		s.first.frame.previous = previous
	}
	s.minStart = previous + 1
	return true
}

// A second reader can establish continuity while both objects are still
// queued. Keep this lookup read-only until the payload decision is final.
func (s *subgroup) queuedSuccessor(id, previous uint64) *frame {
	if s.first == nil || s.omitted || s.ended || previous >= id || id > s.last.frame.meta.ID {
		return nil
	}
	for p := s.first; p.next != nil; p = p.next {
		d := p.next
		if d.pending && p.frame.meta.ID == previous && d.frame.meta.ID == id {
			return d.frame
		}
	}
	return nil
}

func (s *subgroup) confirmQueued(id, previous uint64) bool {
	f := s.queuedSuccessor(id, previous)
	if f == nil {
		return false
	}
	f.previous = previous
	s.reselect()
	return true
}

// A replay that replaces an unconfirmed group-end declaration can keep
// the selected encoding. Plain objects then carry an empty property list.
func (s *subgroup) replayProperties(incoming bool) bool {
	return incoming || s.sent.endsGroup() && !s.confirmed && s.source.properties() && s.out != (zmoq.Subgroup{})
}

// A writer can have sent the old start before the subscription advanced.
// An alternate may begin at the new start or just beyond an excluded predecessor.
func (s *subgroup) startsAfterUpdate(c *consumer, m *zmoq.Object, previous uint64) bool {
	if !c.restricted || !s.started || m.ID <= s.firstID {
		return false
	}
	if s.replayProperties(m.WithProperties) == s.source.properties() {
		// A filtered replay can replace an unconfirmed group-end flag.
		// A new object on a stream with the same claim can continue.
		if !s.sent.endsGroup() || s.confirmed {
			return false
		}
		if last, _ := s.tail(); m.ID > last && m.EndGroup {
			return false
		}
	} else if !m.WithProperties {
		return false
	}
	filter, ok := c.pub.LocationFilter()
	start := filter.Start
	return ok && start.Group == m.Group.ID && s.firstID < start.Object &&
		(m.ID == start.Object || previous < start.Object && start.Object < m.ID)
}

// Either reader can extend the prefix. A repeated first object only
// needs another frame when it changes the selected header.
func (s *subgroup) ignores(c *consumer, stream, previous uint64, m *zmoq.Object, room bool) bool {
	return s.stopped || s.ended || s.ignoresCopy(c, stream, previous, m, room)
}

func (s *subgroup) ignoresCopy(c *consumer, stream, previous uint64, m *zmoq.Object, room bool) bool {
	last, from := s.tail()
	if !s.retains(m.ID, last) {
		return false
	}
	if s.replay != nil && m.ID == s.replay.firstID && (!m.WithProperties || s.replay.properties) {
		// Only a property upgrade can improve the alternate's start.
		return true
	}
	if m.ID != s.firstID {
		if s.extendsReplay(m, previous) {
			return false
		}
		if !s.startsAfterUpdate(c, m, previous) {
			return true
		}
	}
	// A different header is optional when the object is already covered.
	// Never evict a live delivery to make room for it.
	if !room || s.completeThrough(last) {
		return true
	}
	// A later object may need properties on either stream.
	if s.replayProperties(m.WithProperties) != s.source.properties() {
		return s.source.properties()
	}
	// A queued header can absorb a flag change. A repeated object
	// needs a newer stream to replace a reserved header.
	if stream <= from || (m.ID < last && !c.restricted) || s.queuedStart() != nil {
		return true
	}
	if m.ID < last || m.EndGroup == s.source.endsGroup() {
		// When a filter suppresses a committed declaration, a replacement
		// can still catch up from the start, even with the same input flag.
		return !s.needsUnflagged(c, subgroupID(m.Group), m.EndGroup && previous == m.ID)
	}
	// An object filter can split the replay even when its flags match.
	return !c.objectFilter && s.out != (zmoq.Subgroup{}) &&
		s.sent.endsGroup() == (m.EndGroup && !c.restricted)
}

// The alternate keeps one property encoding across proven transitions.
func (s *subgroup) extendsReplay(m *zmoq.Object, previous uint64) bool {
	return s.replay != nil && s.replayProperties(m.WithProperties) == s.replay.properties &&
		follows(m.ID, previous, s.replay.frame.meta.ID)
}

// Across streams a nonconsecutive ID needs a matching predecessor.
func follows(id, previous, last uint64) bool {
	return id > last && (id == last+1 || previous == last)
}

// Before admission the head can carry an empty property list. Recheck
// the queue because a replay offering that encoding may now be redundant.
func (s *subgroup) enableProperties() {
	if s.started || s.omitted || s.first == nil || s.first.properties {
		return
	}
	s.first.properties = true
	s.reselect()
}

// A replay can enable properties without carrying any on this object.
func (f *frame) fitsHeader(withProperties bool) bool {
	return withProperties || len(f.meta.Properties) == 0
}

// A skipped prefix below the subscription start still permits a clean FIN.
// Other omissions must survive until the stream closes, even across updates.
func (c *consumer) omit(g groupID, s subgroup, id uint64) {
	filter, ok := c.pub.LocationFilter()
	at := zmoq.Location{Group: g.group, Object: id}
	if !ok || s.stopped {
		return
	}
	if at.Before(filter.Start) {
		// A replacement can start after a prefix skipped before the
		// first write. Keep its bound without retaining the payload.
		if !s.started && s.first == nil && id >= s.minStart {
			s.miss(id)
			c.streams[g] = s
		}
		return
	}
	if s.started && s.first == nil && (c.paused || !filter.Contains(at)) {
		s.restart()
	}
	s.clearReplay()
	s.omitted, s.covered = true, false
	c.streams[g] = s
}

// Stream IDs are local to a publisher. A track duplicate can still
// fill a gap or extend this subscriber's queued prefix.
func (s *subgroup) ignoresReplica(f *frame, duplicate bool) bool {
	last, _ := s.tail()
	if s.stopped || s.ended || s.retains(f.meta.ID, last) {
		return true
	}
	if !duplicate || f.meta.First || s.covered || s.pendingTail() {
		return false
	}
	// With no intact prefix, an unmarked copy must prove the handoff.
	return (s.started || s.first != nil) && (s.incomplete() || f.meta.ID <= last || f.previous != last)
}

func (c *consumer) matches(m *zmoq.Object) bool {
	return c.opening || !c.restricted || c.pub.Matches(*m)
}

func (c *consumer) push(header zmoq.Group, f *frame, duplicate bool) {
	g := subgroupID(header)
	s := c.streams[g]
	if !s.covered && s.confirmQueued(f.meta.ID, f.previous) {
		c.streams[g] = s
		// The same object can also complete an alternate prefix.
		if !s.extendsReplay(&f.meta, f.previous) {
			return
		}
	}
	if !s.ended && s.observePrefix(f.meta.ID, f.previous) {
		c.streams[g] = s
	}
	if c.i.replicas != nil {
		if s.ignoresReplica(f, duplicate) || !s.started && s.first == nil && c.delivered[g] {
			return
		}
	} else if s.ignores(c, f.stream, f.previous, &f.meta, c.free != nil) {
		return
	}
	if !c.matches(&f.meta) {
		c.omit(g, s, f.meta.ID)
		return
	}
	// Another subscriber may be the only one that needs this frame.
	// Reclaim a private slot only after deciding to queue the object.
	if c.free == nil && c.i.replicas == nil {
		c.releaseReplays()
		if c.free == nil {
			c.releaseOverlap(true)
		}
		// Discarding a replay can leave this object already covered.
		s = c.streams[g]
		if s.ignores(c, f.stream, f.previous, &f.meta, false) {
			return
		}
	}
	d := c.free
	if d == nil {
		c.drop(5)
		return
	}
	c.free = d.next
	d.frame, d.next = f, nil
	d.firstID = f.meta.ID
	d.properties, d.endGroup = header.WithProperties, header.EndGroup
	f.refs++
	c.queued++
	if len(f.meta.Properties) != 0 {
		s.enableProperties()
	}
	var ready bool
	switch {
	case s.beforeSuffix(f.meta.ID):
		tail := s.first
		if !s.started {
			// The new header must also encode the waiting suffix.
			d.properties = d.properties || tail.properties
			if s.out != (zmoq.Subgroup{}) {
				s.restart()
			}
		}
		s.first, s.last, s.covered = nil, nil, true
		ready = s.enqueue(d)
		s.requeue(tail)
	case !s.covered && s.insertPending(d):
		s.reselect()
	default:
		ready = s.enqueue(d)
	}
	if ready && !c.opening {
		c.send(g, s)
		return
	}
	c.streams[g] = s
}

// Insert inside an unresolved interval without moving the writer's head.
// A known predecessor limits how far into the interval we can insert.
func (s *subgroup) insertPending(d *delivery) bool {
	id := d.frame.meta.ID
	if !s.pendingTail() || d.frame.meta.First || id >= s.last.frame.meta.ID {
		return false
	}
	for p := s.first; p.next != nil; p = p.next {
		next := p.next
		if !next.pending || id <= p.frame.meta.ID || id >= next.frame.meta.ID {
			continue
		}
		if id > next.frame.previous {
			continue
		}
		p.next, d.next = d, next
		return true
	}
	return false
}

// Keep the current prefix usable until a replay can replace all of it.
// Both chains draw from the same delivery slots. Only the selected head
// may enter the writer.
func (s *subgroup) enqueue(d *delivery) bool {
	f := d.frame
	d.pending, d.suffix = false, false
	head := d
	repeat := s.startsAt(f.meta.ID)
	mayShift := d.c.restricted && (s.sent.endsGroup() || f.meta.WithProperties && !s.source.properties())
	if repeat || s.replay != nil || mayShift {
		d.properties = s.replayProperties(d.properties)
		last, _ := s.tail()
		if f.meta.ID < last && (repeat || s.startsAfterUpdate(d.c, &f.meta, f.previous)) {
			s.clearReplay()
			s.replay = d
			return false
		}
		if s.extendsReplay(&f.meta, f.previous) {
			d.firstID = s.replay.firstID
			// Claim group end only if the contributing readers agree.
			d.endGroup = d.endGroup && s.replay.endGroup
			if f.meta.ID < last && s.retains(f.meta.ID, last) {
				d.next, s.replay = s.replay, d
				return false
			}
			// The alternate caught up or supplied a missing object.
			for s.replay != nil {
				prev := s.replay
				s.replay = prev.next
				prev.next, head = head, prev
			}
			head.endGroup = d.endGroup
		}
		// Only a replay that has caught up can change the selected start.
		if h := head.frame; s.startsAfterUpdate(d.c, &h.meta, h.previous) {
			// Reclamation compares both copies over the requested range,
			// including the old writer's unsubmitted suffix.
			for old := s.first; old != nil && old.firstID == s.firstID && !old.pending; old = old.next {
				old.firstID = h.meta.ID
			}
			s.firstID = h.meta.ID
			s.minStart = h.requiredStart()
		}
	}
	// An overlap can replay the selected range or supply an earlier start.
	switch {
	case head.frame.meta.First,
		s.covered && head.frame.meta.ID <= s.firstID,
		!s.started && s.first == nil && !s.omitted:
		s.selectHead(head)
	case s.covered || s.last != nil && s.last.pending:
		last, _ := s.tail()
		fits := f.fitsHeader(s.source.properties())
		next := follows(f.meta.ID, f.previous, last)
		if s.covered && fits && next {
			// Keep the selected header's encoding through queued continuations.
			d.firstID, d.properties = s.firstID, s.source.properties()
			if s.replay != nil && s.completeThrough(f.meta.ID) {
				s.clearReplay()
			}
		} else if !next && s.first == nil && head == d && f.meta.ID > last && d.c.restricted && !s.omitted {
			// This suffix may still be filtered out before the next write.
			s.clearReplay()
			d.suffix = true
		} else {
			// The predecessor may still be missing even when its ID is known.
			d.pending = fits && s.last != nil && (next || f.previous > last)
			if !d.pending {
				s.clearReplay()
			}
			s.covered = false
		}
	}
	if s.last != nil {
		s.last.next = head
	} else {
		s.first = head
	}
	s.last = d
	return s.first == head
}

func (s *subgroup) selectHead(head *delivery) {
	// Confirming a queued edge can reselect the same prefix.
	if s.replay != nil && (s.replay.firstID != head.firstID || head.properties && !s.source.properties()) {
		s.clearReplay()
	}
	// Only the original first object can repair arbitrary omissions.
	if head.frame.meta.First {
		s.omitted = false
	}
	s.firstID, s.covered = head.firstID, true
	s.source = flagsOf(head.group())
}

// Release speculative copies before disturbing the selected queue.
func (c *consumer) releaseReplays() {
	if c.queued == 0 || c.i.replicas != nil {
		return
	}
	for g, s := range c.streams {
		if s.replay != nil {
			s.clearReplay()
			c.streams[g] = s
		}
	}
}

// A delivery slot is private. A shared frame may have other readers.
func (c *consumer) releaseOverlap(allowReset bool) bool {
	if c.queued == 0 || c.i.replicas != nil {
		return false
	}
	for g, s := range c.streams {
		if s.reclaimOverlap(allowReset) {
			c.streams[g] = s
			return true
		}
	}
	return false
}

// A filter can suppress the upstream group-end flag. Once a writer
// has reserved its header, only the downstream flags constrain it.
func (s *subgroup) writerFlags() headerFlags {
	if s.out != (zmoq.Subgroup{}) {
		return s.sent
	}
	if s.first != nil {
		return flagsOf(s.first.group())
	}
	return 0
}

// A filter can suppress the replacement's flag even while its payload
// is arriving. A reserved writer cannot change its own declaration.
func (s *subgroup) needsUnflagged(c *consumer, key groupID, claim bool) bool {
	if s.confirmed || !s.writerFlags().endsGroup() {
		return false
	}
	var j joined
	if !s.ended {
		j = c.i.groups[key]
	}
	allowed := s.canDeclareGroupEnd(c, &j)
	writerEndsGroup := s.out != (zmoq.Subgroup{}) || allowed && s.first.claimsGroupEnd()
	return writerEndsGroup && !(allowed && claim)
}

// Another request cannot take a replacement needed for clean completion.
func (s *subgroup) needsReplacement(d *delivery) bool {
	c := d.c
	key := subgroupID(d.frame.meta.Group)
	if s.needsUnflagged(c, key, d.claimsGroupEnd()) {
		return true
	}
	if !d.properties || s.writerFlags().properties() {
		return false
	}
	for tail := d.next; tail != nil; tail = tail.next {
		if len(tail.frame.meta.Properties) != 0 {
			return true
		}
	}
	// The header is known before the payload enters the delivery queue.
	r := c.i.r
	for in, f := range r.incoming {
		if f.meta.Fetch || len(f.meta.Properties) == 0 || subgroupID(f.meta.Group) != key {
			continue
		}
		src := r.sources[in.Subscription()]
		if src != nil && src.i == c.i && !s.ignores(c, f.stream, f.previous, &f.meta, false) && c.matches(&f.meta) {
			return true
		}
	}
	return false
}

// A complete replay is already in wire order behind the current write.
// Only unsubmitted deliveries can yield their slots under pressure.
func (s *subgroup) reclaimOverlap(allowReset bool) bool {
	head := s.first
	if head == nil || head.pending || s.omitted || !s.startsAt(head.firstID) {
		return false
	}
	for prev := head; prev.next != nil; prev = prev.next {
		d := prev.next
		if d.pending || d.firstID != s.firstID {
			return false
		}
		if d.frame.meta.ID != s.firstID {
			continue
		}
		if prev == head {
			if !allowReset && s.needsReplacement(d) {
				return false
			}
			// Only the current write precedes the replay. Keep its
			// encoding and recheck the suffix against that header.
			head.next = d.next
			d.release()
			s.reselect()
			return true
		}
		// Prefer the complete replacement when it covers the queued
		// tail. A later object may require its property encoding.
		if prev.frame.meta.ID > s.last.frame.meta.ID {
			return false
		}
		for head.next != d {
			old := head.next
			head.next = old.next
			old.release()
		}
		return true
	}
	return false
}

func (s *subgroup) clearReplay() {
	s.replay.releaseReplay()
	s.replay = nil
}

func (d *delivery) releaseReplay() {
	for d != nil {
		next := d.next
		d.release()
		d = next
	}
}

func (d *delivery) release() {
	c := d.c
	if d.borrowed {
		c.borrowed--
	} else {
		c.queued--
		if c.held == d {
			c.held = nil
		}
	}
	d.frame.release()
	d.frame, d.borrowed, d.next = nil, false, c.free
	c.free = d
}

// An interrupted send still owns the head until its result. Detach it
// from the queue so an old result cannot consume the replacement's tail.
func (s *subgroup) unlink(d *delivery) {
	if !d.borrowed {
		d.release()
		return
	}
	s.retiring, d.next = d, nil
	s.out, s.started = zmoq.Subgroup{}, false
}

func (c *consumer) discard(g groupID, s subgroup) {
	s.clearReplay()
	for d := s.first; d != nil; {
		next := d.next
		s.unlink(d)
		d = next
	}
	c.retire(g, s)
}

// A reset stops the current upstream stream. Its successor can queue as
// soon as that stream ends, but only the old result releases the sender.
func (c *consumer) retire(g groupID, s subgroup) {
	if c.closed || s.ended && s.retiring == nil {
		delete(c.streams, g)
	} else {
		c.streams[g] = subgroup{stopped: !s.ended, retiring: s.retiring}
	}
}

func (c *consumer) reset(g groupID, s subgroup) {
	_ = s.out.Reset()
	c.discard(g, s)
}

// A filter can interrupt this stream without ending interest in the tail.
func (s *subgroup) restart() {
	_ = s.out.Reset()
	s.out, s.started = zmoq.Subgroup{}, false
}

func (s *subgroup) incomplete() bool { return s.omitted || s.minStart != 0 }

// Only the effective start at closure can excuse a missing predecessor.
// A gap inside the requested range survives a change of start.
func (s *subgroup) coversStart(p zmoq.Publication, group uint64) bool {
	if !s.incomplete() {
		return true
	}
	if s.omitted || !s.covered {
		return false
	}
	filter, ok := p.LocationFilter()
	return ok && filter.Start.Group == group && filter.Start.Object >= s.minStart
}

func (c *consumer) close(g groupID, s subgroup, at time.Time) {
	// The final ID alone cannot establish that the prefix was delivered.
	if s.started {
		if !s.coversStart(c.pub, g.group) || s.lastID != s.finalID || s.sent.endsGroup() && !s.confirmed {
			_ = s.out.Reset()
		} else if core.FinishRelay(s.out, at, c.onRetire) == nil {
			// A late copy cannot open another sender under this key.
			c.streams[g] = subgroup{ended: true, fin: core.RelayFIN{At: at}}
			return
		}
	}
	c.retire(g, s)
}

func (c *consumer) retired(group zmoq.Group, err error) {
	if c.closed {
		return
	}
	g := subgroupID(group)
	if c.delivered != nil && err == nil {
		// A slow FIN may outlive the retained end or its replacement.
		if j, ok := c.i.groups[g]; ok && !j.evicted && j.fin == c.streams[g].fin.At {
			c.delivered[g] = true
		}
	}
	delete(c.streams, g)
	c.finish()
}

func (s *subgroup) observeFIN(p zmoq.Publication, j joined) {
	s.fin.Observe(p, s.out, j.fin)
	s.finalID, s.confirmed = j.highest, j.endGroup
	if s.replay != nil {
		if last, _ := s.tail(); s.completeThrough(last) {
			s.clearReplay()
		}
	}
}

func (c *consumer) end(g groupID, j joined) {
	s, ok := c.streams[g]
	// A later reader cannot revoke a clean end that is still draining.
	if !ok || s.ended {
		return
	}
	s.ended = true
	if !j.clean {
		c.reset(g, s)
		return
	}
	s.clearReplay()
	s.finalID, s.confirmed = j.highest, j.endGroup
	if s.first == nil {
		c.close(g, s, j.fin)
	} else {
		s.fin.Observe(c.pub, s.out, j.fin)
		c.streams[g] = s
	}
}

func (d *delivery) complete(_ int, err error) {
	c, g, next := d.c, subgroupID(d.frame.meta.Group), d.next
	s := c.streams[g]
	d.release()
	if s.first == d {
		s.first = next
		// A reset or filter update can remove the only difference between
		// two headers while the first write is on loan. Keep its suffix.
		if err == nil && next != nil && next.frame.meta.ID == s.lastID &&
			!c.objectFilter && s.startsAt(s.lastID) && !s.incomplete() &&
			flagsOf(c.outputGroup(g, &s)) == s.sent {
			s.first = next.next
			next.release()
		}
		c.settle(g, s, err)
	} else if s.retiring == d {
		s.retiring = nil
		// Only a local reset or filter change permits a replacement.
		if err == zmoq.ErrCanceled || err == zmoq.ErrFiltered {
			err = nil
		}
		if s.first == nil && !s.stopped && !s.incomplete() && err != zmoq.ErrDenied {
			delete(c.streams, g)
		} else {
			c.settle(g, s, err)
		}
	}
	c.resumeHeld()
	c.finish()
}

func (c *consumer) resumeHeld() {
	if head := c.held; head != nil {
		c.held = nil
		g := subgroupID(head.frame.meta.Group)
		c.send(g, c.streams[g])
	}
}

func (c *consumer) settle(g groupID, s subgroup, err error) {
	switch {
	case err == zmoq.ErrDenied:
		c.discard(g, s)
		c.drop(3)
	case err != nil:
		c.discard(g, s)
	case s.first != nil:
		c.send(g, s)
	case s.ended:
		c.close(g, s, s.fin.At)
	default:
		s.last = nil
		c.streams[g] = s
	}
}

// The alternate runs newest first. A change of start removes its oldest
// entries. Keep the matching suffix tied to its new first object.
func (s *subgroup) trimReplay(p zmoq.Publication, start zmoq.Location) {
	var first *delivery
	for d := s.replay; d != nil; d = d.next {
		if p.Matches(d.frame.meta) {
			first = d
			continue
		}
		if first == nil || d.frame.meta.Group.ID != start.Group || d.frame.meta.ID >= start.Object {
			s.clearReplay()
			return
		}
		first.next = nil
		d.releaseReplay()
		for kept := s.replay; kept != nil; kept = kept.next {
			kept.firstID = first.frame.meta.ID
		}
		break
	}
	// A completed write can still cover an older start. Recheck the
	// alternate against the grant without changing that writer's history.
	if s.started && first.firstID != s.firstID && !s.startsAfterUpdate(first.c, &first.frame.meta, first.frame.previous) {
		s.clearReplay()
	}
}

// The least start that excludes a missing predecessor. An unmarked
// object without a known predecessor can only attest to its own ID.
func (f *frame) requiredStart() uint64 {
	if f.previous < f.meta.ID {
		return f.previous + 1
	}
	return f.meta.ID
}

// Zero means no missing prefix. Saturate at the last possible object ID.
func (s *subgroup) miss(id uint64) {
	s.minStart = max(id, id+1)
}

// Unlink excluded deliveries without moving survivors or releasing a loan.
func (s *subgroup) trim(p zmoq.Publication, start zmoq.Location) {
	covered := s.covered
	head := s.first
	s.last = nil
	for link := &s.first; *link != nil; {
		d := *link
		if p.Matches(d.frame.meta) {
			s.last = d
			link = &d.next
			continue
		}
		*link = d.next
		s.covered = false
		at := zmoq.Location{Group: d.frame.meta.Group.ID, Object: d.frame.meta.ID}
		s.unlink(d)
		if !at.Before(start) {
			s.omitted = true
		} else if s.first == nil && s.started && !s.omitted {
			// The writer still covers its prefix. Any unresolved
			// transition in the discarded tail no longer matters.
			s.covered = true
		} else if s.first == nil {
			// The start can move back into this group before the next reader.
			s.miss(at.Object)
		}
	}
	if s.first == nil || s.omitted {
		return
	}
	if d := s.first; d != head && (d.pending || d.firstID < d.frame.meta.ID) {
		// A promoted continuation has lost its predecessor, even if a
		// later edge is still pending. A reader can refine a sparse start.
		d.pending = false
		if s.started {
			d.firstID, d.suffix = d.frame.meta.ID, true
		} else {
			s.minStart = d.frame.requiredStart()
		}
		s.reselect()
	} else if covered && !s.covered {
		s.reselect()
	}
}

// A filter change or a new predecessor can change which copy
// covers the queue. Keep the first write in place and select as on arrival.
func (s *subgroup) reselect() {
	head := s.first
	if !s.started {
		head.firstID = head.frame.meta.ID
	}
	if head.suffix && !head.borrowed && s.started {
		s.covered = true
	} else {
		s.selectHead(head)
	}
	next := head.next
	head.next, s.last = nil, head
	s.requeue(next)
}

func (s *subgroup) requeue(next *delivery) {
	for next != nil {
		d := next
		next, d.next = d.next, nil
		f := d.frame
		s.observePrefix(f.meta.ID, f.previous)
		if s.ignoresCopy(d.c, f.stream, f.previous, &f.meta, true) {
			d.release()
			continue
		}
		d.firstID = f.meta.ID
		s.enqueue(d)
	}
	if s.ended {
		s.clearReplay()
	}
}

// Recheck queued objects when interest changes. A transport borrow stays
// with its result, even when the update interrupts the stream.
func (c *consumer) recheck() {
	if !c.restricted || c.queued == 0 && c.borrowed == 0 {
		return
	}
	filter, ok := c.pub.LocationFilter()
	if !ok {
		return
	}
	for g, s := range c.streams {
		head := s.first
		if head == nil && s.replay == nil {
			continue
		}
		if s.replay != nil {
			s.trimReplay(c.pub, filter.Start)
		}
		s.trim(c.pub, filter.Start)
		if s.replay != nil && (!s.covered && !s.pendingTail() || !s.started && s.firstID != s.replay.firstID) {
			s.clearReplay()
		}
		if s.first != head && (!s.started || c.paused) && s.out != (zmoq.Subgroup{}) {
			// A reserved header describes the old head. A pause also
			// interrupts a started stream with an unsent tail.
			s.restart()
		}
		switch {
		case s.first == nil && s.ended:
			c.close(g, s, s.fin.At)
		case s.first != nil && s.first != head && !c.opening:
			c.send(g, s)
		default:
			c.streams[g] = s
		}
	}
	c.finish()
}

// Admission records the predecessor independently of the current filter.
// A later update may bring it back into the requested range.
func (s *subgroup) recordPrefix(f *frame) {
	if s.minStart != 0 && !s.startsAt(f.meta.ID) {
		return
	}
	if f.previous < f.meta.ID {
		s.minStart = f.previous + 1
	} else if s.minStart != 0 && (f.meta.ID < s.minStart || s.lastID != 0 && f.meta.ID > s.lastID) {
		// A different unmarked head proves only its own start. Before
		// the first admission the bound can come from a duplicate.
		s.minStart = f.meta.ID
	}
}

// A new head gets one admission attempt. An unchanged blocked head waits
// for the capacity notification that can make it runnable.
func (c *consumer) send(g groupID, s subgroup) {
	d := s.first
	if s.retiring != nil {
		c.streams[g] = s
		return
	}

	// Leave one frame reclaimable on a shared track. With all other
	// frames borrowed by this consumer, only this head can be held.
	if c.borrowed != 0 && c.borrowed+1 == c.i.r.o.Objects && len(c.i.clients) > 1 {
		c.held = d
		c.streams[g] = s
		return
	}

	firstID, minStart, source := s.firstID, s.minStart, s.source
	if d.suffix {
		s.firstID, s.minStart, s.source = d.firstID, d.frame.requiredStart(), flagsOf(d.group())
	}
	switch c.forward(g, &s) {
	case nil:
		d.borrowed = true
		c.queued--
		c.borrowed++
		if !s.started {
			s.recordPrefix(d.frame)
			if !s.fin.At.IsZero() {
				_ = s.out.ObserveFIN(s.fin.At)
			}
		}
		s.started, s.stream, s.lastID = true, d.frame.stream, d.frame.meta.ID
	case iox.ErrWouldBlock:
		// Keep the active prefix until the suffix is admitted.
		// A reset already committed the switch to a new writer.
		if d.suffix && s.started {
			s.firstID, s.minStart, s.source = firstID, minStart, source
		}
	case zmoq.ErrClosed:
		c.discard(g, s)
		return
	default:
		c.streams[g] = s
		c.drop(5)
		return
	}
	c.streams[g] = s
}

func (d *delivery) claimsGroupEnd() bool {
	return d.endGroup && d.frame.previous == d.frame.meta.ID
}

// A queued flag needs a live claimant or a clean flagged FIN. A closed
// subgroup keeps its own FIN evidence while its deliveries drain.
func (s *subgroup) canDeclareGroupEnd(c *consumer, j *joined) bool {
	if c.restricted || s.incomplete() {
		return false
	}
	if s.ended {
		return s.confirmed
	}
	return j.endGroup || j.claims != 0
}

func (c *consumer) outputGroup(key groupID, s *subgroup) zmoq.Group {
	var j joined
	if !s.ended {
		j = c.i.groups[key]
		// A reader can supply the property list before its payload arrives.
		if j.hasProps {
			s.enableProperties()
		}
		if s.fin.At.IsZero() && !j.fin.IsZero() {
			s.observeFIN(c.pub, j)
		}
	}
	g := s.first.group()
	g.EndGroup = s.first.claimsGroupEnd() && s.canDeclareGroupEnd(c, &j)
	return g
}

func (c *consumer) forward(key groupID, s *subgroup) error {
	f := s.first.frame
	// Even a contiguous handoff can need a new header for properties
	// or to drop an unconfirmed group-end flag at the new start.
	switched := c.i.replicas != nil || f.stream != s.stream
	newHeader := s.startsAt(f.meta.ID) && (s.first.properties && !s.sent.properties() ||
		switched && c.restricted && s.sent.endsGroup() && !s.confirmed && !f.meta.EndGroup)
	// A gap on the same upstream stream is valid only while the
	// subscriber's effective start still excludes the skipped objects.
	gap := s.started && s.minStart > s.lastID && !s.coversStart(c.pub, key.group)
	if s.started && (newHeader || !f.fitsHeader(s.sent.properties()) ||
		(switched || gap) && !follows(f.meta.ID, f.previous, s.lastID)) {
		// A replay can still bridge the gap while the suffix waits for bytes.
		if s.first.suffix {
			if err := core.CheckRelayCapacity(s.out, len(f.data), len(f.meta.Properties)); err != nil {
				return err
			}
		}
		if err := s.out.Reset(); err != nil {
			return err
		}
		if !s.startsAt(f.meta.ID) {
			s.minStart = f.meta.ID
		}
		s.out, s.started = zmoq.Subgroup{}, false
	}
	if !s.started {
		reserved := s.out != (zmoq.Subgroup{})
		if !reserved && f.meta.First {
			s.minStart = 0
		}
		g := c.outputGroup(key, s)
		if !reserved {
			out, err := s.fin.Open(c.pub, g)
			if err != nil {
				return err
			}
			s.out = out
			s.sent = flagsOf(g)
		} else if g.WithProperties && !s.sent.properties() {
			if err := core.EnableRelayProperties(s.out); err != nil {
				return err
			}
			s.sent |= withProperties
		}
	}
	return s.out.ForwardFrom(f.meta, f.data, f.first, f.received, s.first.done)
}

func (c *consumer) pump() {
	for g, s := range c.streams {
		if s.first != nil && !s.first.borrowed && s.first != c.held && s.retiring == nil {
			c.send(g, s)
		}
	}
	c.finish()
}

func (c *consumer) finish() {
	if c.i.ended && !c.closed && !c.finished && !c.opening && len(c.streams) == 0 {
		c.finished = true
		if err := c.pub.Finish(); err != nil {
			c.drop(0)
		}
	}
}
