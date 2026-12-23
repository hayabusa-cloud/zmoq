// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package core

import (
	"slices"

	"code.hybscloud.com/zmoq/internal/wire"
)

// Aliases name tracks. Requests sharing one alias keep distinct filters,
// cancellation and stream counts.
func (r *request) registerAlias(id uint64) wire.Code {
	e := r.e
	first := e.aliases[id]
	if first != nil && (r.track.Name != first.track.Name || !slices.Equal(r.track.Namespace, first.track.Namespace)) {
		return wire.DuplicateAlias
	}
	r.alias = id
	r.aliasNext = first
	e.aliases[id] = r
	return 0
}
func (r *request) removeAlias() {
	if !r.subscriber() || r.kind == wire.Fetch {
		return
	}
	e := r.e
	first := e.aliases[r.alias]
	if first == r {
		if r.aliasNext == nil {
			delete(e.aliases, r.alias)
			e.dropUnassigned(r.alias)
		} else {
			e.aliases[r.alias] = r.aliasNext
		}
		return
	}
	for x := first; x != nil; x = x.aliasNext {
		if x.aliasNext == r {
			x.aliasNext = r.aliasNext
			return
		}
	}
}

func (e *Engine) dropUnassigned(alias uint64) {
	if e.unassigned == 0 {
		return
	}
	for i := range e.receivers {
		d := &e.receivers[i]
		if d.unassigned && d.group.Alias == alias {
			d.stop(ErrCanceled)
		}
	}
}

// PUBLISH_DONE can precede late streams. Its stream count excludes datagrams.
func (r *request) canReceive(datagram bool) bool {
	return r.accepted && r.cause == nil && (datagram || !r.done || r.count < r.expected)
}

func (e *Engine) alias(id uint64, datagram bool) *request {
	for r := e.aliases[id]; r != nil; r = r.aliasNext {
		if r.canReceive(datagram) {
			return r
		}
	}
	return nil
}

func (r *request) matchesGroup(group uint64) bool {
	if !r.canReceive(false) || r.params.Paused {
		return false
	}
	first := Location{Group: group}
	if group == r.filter.Start.Group {
		first.Object = r.filter.Start.Object
	}
	return r.filter.Contains(first)
}

// A newly eligible subscriber can claim a header that arrived before its
// control message. A started stream keeps its owner through the last byte.
func (r *request) reconsiderGroups() {
	e := r.e
	remaining := e.incoming - e.unassigned
	if remaining == 0 || r.params.Paused || e.aliases[r.alias].aliasNext == nil {
		return
	}
	for i := 0; i < len(e.receivers) && remaining > 0; i++ {
		d := &e.receivers[i]
		if d.req == nil {
			continue
		}
		remaining--
		if d.req == r || d.committed || d.group.Alias != r.alias {
			continue
		}
		if d.req.cause != nil || !r.matchesGroup(d.group.Group) {
			continue
		}
		if d.req.matchesGroup(d.group.Group) {
			d.waitForObject()
		} else {
			d.assign(r)
		}
	}
}

// groupOwner uses only the location range known at the subgroup header.
// When several ranges overlap, the first object can narrow the choice.
// An empty stream uses the least assigned matching subscription.
func (r *request) groupOwner(group uint64) (best *request, multiple bool) {
	for a := r; a != nil; a = a.aliasNext {
		if !a.matchesGroup(group) {
			continue
		}
		if best != nil {
			multiple = true
		}
		if best == nil || a.assignments < best.assignments {
			best = a
		}
	}
	return best, multiple
}

// Select one matching subscription for each copy the publisher sent.
// A subgroup stays on that request until its stream terminates.
func (e *Engine) selectAlias(g wire.Subgroup, h wire.Header, datagram bool) *request {
	r := e.alias(g.Alias, datagram)
	if r == nil || datagram && r.aliasNext == nil {
		return r
	}
	var best *request
	for a := r; a != nil; a = a.aliasNext {
		if !a.canReceive(datagram) {
			continue
		}
		if g.DefaultPriority {
			g.Priority = a.priority
		}
		if !a.allows(object(g, h).Group, h.ID, datagram, h.Properties) {
			continue
		}
		if best == nil || a.assignments < best.assignments {
			best = a
		}
	}
	if best != nil {
		best.assignments++
	}
	return best
}
