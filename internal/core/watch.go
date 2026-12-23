// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package core

import (
	"slices"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zmoq/internal/wire"
)

// Watch is a status query or one long-lived prefix request.
type Watch struct{ key }
type WatchKind uint64

const (
	PublishNamespace   WatchKind = wire.PublishNamespace
	SubscribeNamespace WatchKind = wire.SubscribeNamespace
	SubscribeTracks    WatchKind = wire.SubscribeTracks
)

func (s Session) TrackStatus(t Track, o Options) (Watch, error) {
	o.Priority = 128
	k, err := s.start(wire.TrackStatus, t, o, Info{}, key{})
	return Watch{k}, err
}
func (o Offer) Respond(i Info) error {
	if !o.valid() {
		return ErrClosed
	}
	if o.r.kind != wire.TrackStatus {
		return ErrState
	}
	return o.r.accept(i, true)
}
func (s Session) Watch(kind WatchKind, ns []string, o Options) (Watch, error) {
	switch kind {
	case SubscribeNamespace, PublishNamespace:
		o.Priority = 128
	case SubscribeTracks:
	default:
		return Watch{}, ErrState
	}
	k, err := s.start(uint64(kind), Track{Namespace: ns}, o, Info{}, key{})
	return Watch{k}, err
}
func (s Session) PublishNamespace(ns []string) (Watch, error) {
	return s.Watch(PublishNamespace, ns, Options{})
}
func (s Session) SubscribeNamespace(ns []string) (Watch, error) {
	return s.Watch(SubscribeNamespace, ns, Options{})
}
func (s Session) SubscribeTracks(ns []string, o Options) (Watch, error) {
	return s.Watch(SubscribeTracks, ns, o)
}

func (o Offer) AcceptWatch() (Watch, error) {
	if !o.valid() {
		return Watch{}, ErrClosed
	}
	if !o.r.watch() {
		return Watch{}, ErrState
	}
	if err := o.r.accept(Info{}, false); err != nil {
		return Watch{}, err
	}
	return Watch{o.key}, nil
}
func (w Watch) Cancel() error {
	if !w.valid() {
		return ErrClosed
	}
	w.r.cancel(ErrCanceled)
	return nil
}

// Finish ends a prefix response after all previously queued notifications.
func (w Watch) Finish() error {
	if !w.valid() {
		return ErrClosed
	}
	if w.r.local || w.r.ending || !w.r.accepted {
		return ErrState
	}
	// Let the owner answer any deferred update before queuing FIN.
	w.r.ending = true
	w.r.e.requestsDue.add(w.r.slot)
	w.r.e.wake()
	return nil
}
func (w Watch) Kind() WatchKind {
	if !w.valid() {
		return 0
	}
	return WatchKind(w.r.kind)
}
func (o Offer) Parent() Watch {
	if !o.valid() {
		return Watch{}
	}
	return Watch{o.r.parent}
}

func matches(ns, prefix []string) bool {
	return len(ns) >= len(prefix) && slices.Equal(ns[:len(prefix)], prefix)
}
func (r *request) index(t Track) int {
	for i, x := range r.names {
		if x.Name == t.Name && slices.Equal(x.Namespace, t.Namespace) {
			return i
		}
	}
	return -1
}

// trim stops if a removal callback cancels the watch or closes the session.
func (r *request) trim() bool {
	live := r.names[:0]
	for _, t := range r.names {
		if matches(t.Namespace, r.track.Namespace) {
			live = append(live, t)
		} else if r.local && r.e.h.OnNamespace != nil {
			w := Watch{r.key()}
			r.e.h.OnNamespace(w, slices.Clone(t.Namespace), false)
			if !w.valid() {
				return false
			}
		}
	}
	clear(r.names[len(live):])
	r.names = live
	return true
}

// Leave room for control replies and wait for credit before encoding.
func (r *request) canNotify() bool {
	if len(r.backlog) >= 62 {
		r.waiting = true
		return false
	}
	return true
}
func (w Watch) notify(t Track, kind uint64) error {
	if !w.valid() {
		return ErrClosed
	}
	r := w.r
	if r.local || !r.accepted || r.ending || !matches(t.Namespace, r.track.Namespace) || !wire.Valid(t) || reserved(t) {
		return ErrState
	}
	i := r.index(t)
	if kind == wire.PublishSkipped {
		if r.kind != wire.SubscribeTracks || t.Name == "" {
			return ErrState
		}
	} else if r.kind != wire.SubscribeNamespace || kind == wire.NamespaceDone && i < 0 {
		return ErrState
	}
	if kind == wire.Namespace && i < 0 && len(r.names) >= r.e.l.Requests {
		return ErrLimit
	}
	if !r.canNotify() {
		return iox.ErrWouldBlock
	}
	suffix := Track{Namespace: t.Namespace[len(r.track.Namespace):], Name: t.Name}
	r.send(wire.AppendMessage(nil, kind, wire.Message{Track: suffix, Params: wire.Params{Priority: 128}}), false)
	if kind == wire.Namespace && i < 0 {
		t.Namespace = slices.Clone(t.Namespace)
		r.names = append(r.names, t)
	}
	if kind == wire.NamespaceDone {
		r.names = slices.Delete(r.names, i, i+1)
	}
	return nil
}

// Announce and Remove take the full namespace. The prefix is omitted on the wire.
func (w Watch) Announce(ns []string) error { return w.notify(Track{Namespace: ns}, wire.Namespace) }
func (w Watch) Remove(ns []string) error   { return w.notify(Track{Namespace: ns}, wire.NamespaceDone) }
func (w Watch) Skip(t Track) error         { return w.notify(t, wire.PublishSkipped) }

func (w Watch) selectTrack(t Track, i Info) (wire.FilterSets, error) {
	if !w.valid() {
		return wire.FilterSets{}, ErrClosed
	}
	r := w.r
	if r.kind != wire.SubscribeTracks || r.local || !r.accepted || r.ending || t.Name == "" || !matches(t.Namespace, r.track.Namespace) {
		return wire.FilterSets{}, ErrState
	}
	if r.params.Filters == nil {
		return wire.FilterSets{}, nil
	}
	sets, ok := wire.SelectTrack(*r.params.Filters, []byte(i.Properties))
	if !ok {
		return wire.FilterSets{}, ErrFiltered
	}
	return sets, nil
}

// Matches reports whether an accepted track watch selects this track.
// It reserves no request slot and records no offer or skip.
func (w Watch) Matches(t Track, i Info) bool {
	_, err := w.selectTrack(t, i)
	return err == nil
}

// Publish opens a publication for a matching track. The child inherits
// the object predicates of the sets that matched the track.
func (w Watch) Publish(t Track, i Info) (Publication, error) {
	sets, err := w.selectTrack(t, i)
	if err != nil {
		return Publication{}, err
	}
	r := w.r
	o := w.Options()
	if !r.explicitOrder {
		o.Descending = descending(i.Properties)
		if o.Fill != nil && r.params.Fill.Inherit&wire.Order != 0 {
			o.Fill.Descending = o.Descending
		}
	}
	// PUBLISH carries the watch ID. Keep the selected filters local.
	objectFilters := slices.DeleteFunc(o.Filters, func(f RangeFilter) bool {
		return f.Kind == FilterTrackProperty || !sets.Has(f.Set)
	})
	o.Tokens = nil
	o.Filters = nil
	k, err := w.Session().start(wire.Publish, t, o, i, w.key)
	if err != nil {
		return Publication{}, err
	}
	k.r.params.Filters = filters(objectFilters)
	return Publication{k}, nil
}

func (r *request) notification(kind uint64, b []byte) wire.Code {
	if !r.local || !r.accepted || r.done {
		return wire.Unexpected
	}
	if kind == wire.PublishSkipped && r.kind != wire.SubscribeTracks || kind != wire.PublishSkipped && r.kind != wire.SubscribeNamespace {
		return wire.Unexpected
	}
	m, c := wire.ParseMessage(kind, 0, b)
	if c != 0 {
		return c
	}
	t := m.Track
	t.Namespace = slices.Concat(r.track.Namespace, t.Namespace)
	if len(t.Namespace) > 32 {
		return wire.InvalidNamespace
	}
	if !wire.Valid(t) {
		return wire.TooLong
	}
	w := Watch{r.key()}
	h := r.e.h
	if kind == wire.PublishSkipped {
		if h.OnSkipped != nil {
			h.OnSkipped(w, t)
		}
		return 0
	}
	i := r.index(t)
	if kind == wire.NamespaceDone {
		if i < 0 {
			return wire.Unexpected
		}
		r.names = slices.Delete(r.names, i, i+1)
	} else if i < 0 {
		if len(r.names) >= r.e.l.Requests {
			r.cancel(ErrLimit)
			return 0
		}
		r.names = append(r.names, t)
	}
	if h.OnNamespace != nil {
		h.OnNamespace(w, slices.Clone(t.Namespace), kind == wire.Namespace)
	}
	return 0
}
