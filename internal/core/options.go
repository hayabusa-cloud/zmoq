// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package core

import (
	"errors"
	"slices"

	"code.hybscloud.com/zmoq/internal/wire"
)

var ErrFiltered = errors.New("zmoq: object outside current interest")

type Filter = wire.Filter
type Filters = wire.Filters
type Range = wire.Range
type RangeFilter = wire.RangeFilter
type Token = wire.Token
type Redirect = wire.Redirect

const (
	All = iota
	Relative
	From
	ThroughGroup
	Between
	Next
)
const (
	FilterSubgroup = 37 + iota
	FilterObject
	FilterPriority
	FilterObjectProperty
	FilterTrackProperty
)

// Info carries immutable encoded track properties and an optional largest location.
type Info struct {
	Largest    *Location
	Properties string
	Expires    uint64
}

// MaxCacheDuration returns the forwarding limit in milliseconds. A present
// zero disallows a later start. A missing property sets no limit.
func (i Info) MaxCacheDuration() (ms uint64, present bool) {
	return wire.Property([]byte(i.Properties), 4)
}

// Fill requests one historical stream alongside a subscription.
type Fill struct {
	Immediate  bool
	Filter     Filter
	Filters    Filters
	Priority   byte
	Descending bool
	Timeout    uint64
}

// Update changes only the specified parameters of an existing request.
type Update struct {
	Priority                                 *byte
	Paused                                   *bool
	Filter                                   *Filter
	Filters                                  Filters
	ObjectTimeout, SubgroupTimeout, NewGroup *uint64
	Tokens                                   []Token
	Fill                                     *Fill
}

func ptrCopy[T any](p *T) *T {
	if p == nil {
		return nil
	}
	return new(*p)
}

func (f *Fill) params() *wire.Params {
	if f == nil {
		return nil
	}
	return &wire.Params{Filter: f.Filter, Priority: f.Priority, Descending: f.Descending, Immediate: f.Immediate, FillTimeout: f.Timeout, Filters: filters(f.Filters)}
}
func filters(fs Filters) *Filters {
	if len(fs) == 0 {
		return nil
	}
	return &fs
}
func copyFilters(fs *Filters) Filters {
	if fs == nil {
		return nil
	}
	out := slices.Clone(*fs)
	for i, f := range out {
		out[i].Ranges = slices.Clone(f.Ranges)
	}
	return out
}
func (o Options) params() wire.Params {
	p := wire.Params{ObjectTimeout: o.ObjectTimeout, SubgroupTimeout: o.SubgroupTimeout, Priority: o.Priority, Descending: o.Descending, Paused: o.Paused, Filter: o.Filter, Filters: filters(o.Filters), Rendezvous: o.Rendezvous, Immediate: o.Immediate, FillTimeout: o.FillTimeout, OmitProperties: o.OmitProperties, NewGroup: o.NewGroup, Fill: o.Fill.params()}
	if len(o.Tokens) != 0 {
		p.Tokens = &o.Tokens
	}
	return p
}
func options(p wire.Params) Options {
	o := Options{ObjectTimeout: p.ObjectTimeout, SubgroupTimeout: p.SubgroupTimeout, Priority: p.Priority, Descending: p.Descending, Paused: p.Paused, Filter: p.Filter, Filters: copyFilters(p.Filters), Rendezvous: p.Rendezvous, Immediate: p.Immediate, FillTimeout: p.FillTimeout, OmitProperties: p.OmitProperties, NewGroup: ptrCopy(p.NewGroup)}
	if p.Tokens != nil {
		o.Tokens = slices.Clone(*p.Tokens)
	}
	if f := p.Fill; f != nil {
		o.Fill = &Fill{Filter: f.Filter, Filters: copyFilters(f.Filters), Priority: f.Priority, Descending: f.Descending, Timeout: f.FillTimeout, Immediate: f.Immediate}
	}
	return o
}

// Options returns a snapshot of the current request parameters.
func (k key) Options() Options {
	if !k.valid() {
		return Options{}
	}
	o := options(k.r.params)
	o.Ascending = k.r.explicitOrder && !o.Descending
	return o
}

// Track returns a copy of the requested name or namespace prefix.
func (k key) Track() Track {
	if !k.valid() {
		return Track{}
	}
	t := k.r.track
	t.Namespace = slices.Clone(t.Namespace)
	return t
}

// ID returns the initiating request ID. Once reported, the ID stays
// reserved in this session even if canceled before the first write.
func (k key) ID() (uint64, bool) {
	if !k.valid() {
		return 0, false
	}
	k.r.idReported = true
	return k.r.rid, true
}

func (r *request) info() Info {
	i := Info{Properties: r.properties, Expires: r.expires}
	if r.hasLargest {
		i.Largest = new(r.largest)
	}
	return i
}
func descending(props string) bool {
	v, _ := wire.Property([]byte(props), 34)
	return v == 2
}

func (r *request) setInfo(i Info) {
	r.properties = i.Properties
	if r.kind == wire.Subscribe && !r.explicitOrder {
		r.params.Descending = descending(i.Properties)
		r.params.ResolveFill()
	}
	r.priority, r.timeouts, _ = wire.TrackProperties([]byte(i.Properties))
	r.cacheMS, r.cacheBound = i.MaxCacheDuration()
	r.expires = i.Expires
	r.hasLargest = i.Largest != nil
	if i.Largest != nil {
		r.largest = *i.Largest
	}
}

// A live end status excludes its own location. A normal object with an
// empty payload still establishes a position.
func (r *request) observeObject(g, id, status uint64) {
	if status == 0 {
		r.observe(g, id)
	}
}

func (r *request) observe(g, id uint64) {
	at := Location{Group: g, Object: id}
	if !r.hasLargest || r.largest.Before(at) {
		r.hasLargest = true
		r.largest = at
	}
}
func (r *request) allows(g Group, id uint64, datagram bool, props []byte) bool {
	if r.params.Paused || !r.filter.Contains(Location{Group: g.ID, Object: id}) {
		return false
	}
	return r.params.Filters == nil || r.params.Filters.Match(g.Subgroup, id, g.Priority, datagram, props, []byte(r.properties))
}
func (r *request) authorize(t Track, p wire.Params) bool {
	var tokens []Token
	if p.Tokens != nil {
		tokens = slices.Clone(*p.Tokens)
	}
	if f := r.e.h.Authorize; f != nil {
		t.Namespace = slices.Clone(t.Namespace)
		return f(r.e.session(), t, tokens)
	}
	return len(tokens) == 0
}

func validParams(p wire.Params, limit uint64) bool {
	if p.Immediate && p.FillTimeout != 0 || !p.Filter.Valid() || p.InvalidFilter || p.Filters != nil && !p.Filters.Valid(limit) {
		return false
	}
	if !validFill(p.Fill, p.Filters, limit) {
		return false
	}
	if p.Tokens != nil {
		left := wire.MaxControl
		for _, t := range *p.Tokens {
			left -= len(t.Value) + 4
			if left < 0 {
				return false
			}
		}
	}
	return true
}

func validFill(f *wire.Params, base *Filters, limit uint64) bool {
	if f == nil {
		return true
	}
	// The validated base already fits. Charge only the kinds that
	// survive the overrides, without allocating a merged list.
	if base != nil && f.Filters != nil {
		if len(*f.Filters) > wire.MaxRanges {
			return false
		}
		kinds := filterKinds(f.Filters)
		for _, b := range *base {
			if kinds&(1<<b.Kind) == 0 && b.Kind != FilterTrackProperty {
				limit -= uint64(len(b.Ranges))
			}
		}
	}
	return validParams(*f, limit)
}

// Compute the prospective request without changing live delivery. A fill
// carried by the update may still fail admission.
func (r *request) merged(p wire.Params, mask uint64) wire.Params {
	q := r.params
	if mask&wire.Pause != 0 {
		q.Paused = p.Paused
	}
	if mask&wire.Priority != 0 {
		q.Priority = p.Priority
	}
	if mask&wire.LocationFilter != 0 {
		q.Filter = p.Filter
	}
	if mask&(1<<2) != 0 {
		q.ObjectTimeout = p.ObjectTimeout
	}
	if mask&(1<<6) != 0 {
		q.SubgroupTimeout = p.SubgroupTimeout
	}
	// A new group request is an event, not a persistent preference.
	q.NewGroup = p.NewGroup
	if p.Tokens != nil {
		q.Tokens = p.Tokens
	}
	q.Prefix = p.Prefix
	if p.Filters != nil {
		q.Filters = mergeFilters(q.Filters, p.Filters)
	}
	q.Fill = p.Fill
	q.ResolveFill()
	return q
}

func (r *request) commit(p wire.Params, mask uint64, last *Location) {
	if p.Prefix != nil {
		r.track.Namespace = *p.Prefix
		p.Prefix = nil
	}
	reconsider := r.params.Paused && !p.Paused
	if mask&wire.LocationFilter != 0 {
		next := p.Filter.Absolute(last)
		reconsider = reconsider || r.filter != next
		r.filter = next
	}
	r.params = p
	if reconsider && r.subscriber() && r.kind != wire.Fetch {
		r.reconsiderGroups()
	}
}

func filterKinds(updates *Filters) uint64 {
	var bits uint64
	for _, f := range *updates {
		bits |= 1 << f.Kind
	}
	return bits
}

func mergeFilters(old, updates *Filters) *Filters {
	bits := filterKinds(updates)
	var out Filters
	if old != nil {
		for _, f := range *old {
			if bits&(1<<f.Kind) == 0 {
				out = append(out, f)
			}
		}
	}
	for _, f := range *updates {
		if len(f.Ranges) > 0 {
			out = append(out, f)
		}
	}
	return filters(out)
}
