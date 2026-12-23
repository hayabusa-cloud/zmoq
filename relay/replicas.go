// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package relay

import (
	"hash/maphash"

	"code.hybscloud.com/zmoq"
)

// A bounded identity window keeps no media. The single-publisher path
// neither allocates this table nor hashes the payload.
type replicas struct {
	seed    maphash.Seed
	recent  []stamp
	buckets []*stamp
	next    int
	full    bool
}
type stamp struct {
	at   zmoq.Location
	id   identity
	next *stamp
}

type identity struct {
	subgroup, size, status uint64
	digest, immutable      uint64
	priority               byte
	datagram, hasImmutable bool
}

func newReplicas(n int) *replicas {
	return &replicas{seed: maphash.MakeSeed(), recent: make([]stamp, n), buckets: make([]*stamp, n)}
}

func (a *replicas) bucket(at zmoq.Location) **stamp {
	return &a.buckets[maphash.Comparable(a.seed, at)%uint64(len(a.buckets))]
}

func (a *replicas) retained() []stamp {
	if a.full {
		return a.recent
	}
	return a.recent[:a.next]
}

func (p *stamp) find(at zmoq.Location) *stamp {
	for ; p != nil; p = p.next {
		if p.at == at {
			return p
		}
	}
	return nil
}

// The ring owns every entry. Evicting the oldest only relinks its bucket,
// so sustained insertions never resize a map or retain media bytes.
func (a *replicas) remember(at zmoq.Location, id identity) (duplicate, consistent bool) {
	head := a.bucket(at)
	if p := (*head).find(at); p != nil {
		return true, p.id == id
	}
	slot := &a.recent[a.next]
	if a.full {
		link := a.bucket(slot.at)
		for *link != slot {
			link = &(*link).next
		}
		*link = slot.next
	}
	*slot = stamp{at: at, id: id, next: *head}
	*head = slot
	a.next++
	if a.next == len(a.recent) {
		a.next = 0
		a.full = true
	}
	return false, true
}

func (a *replicas) identify(o *zmoq.Object, buf []byte) identity {
	id := identity{
		subgroup: o.Subgroup, size: uint64(len(buf)), status: o.Status,
		digest: maphash.Bytes(a.seed, buf), priority: o.Priority, datagram: o.Datagram,
	}
	// Mutable pairs can change between hops. Compare the immutable pairs
	// in their original encoding before the callback releases the bytes.
	if len(o.Properties) != 0 {
		if p := o.ImmutableProperties(); p != nil {
			id.hasImmutable = true
			id.immutable = maphash.Bytes(a.seed, p)
		}
	}
	return id
}

// A requested copy must still be delivered. It cannot evict a live entry
// or suppress a later live delivery. Hash only on a location hit.
func (a *replicas) matches(at zmoq.Location, f *frame) bool {
	p := (*a.bucket(at)).find(at)
	return p == nil || p.id == a.identify(&f.meta, f.data)
}

// A match establishes object identity. Only a consumer knows whether
// the earlier stream still covers this object.
func (i *interest) checkReplica(o *zmoq.Object, buf []byte) (duplicate, consistent bool) {
	a := i.replicas
	if a == nil {
		return false, true
	}
	at := zmoq.Location{Group: o.Group.ID, Object: o.ID}
	duplicate, consistent = a.remember(at, a.identify(o, buf))
	if !consistent {
		i.r.malformed(i.track)
	}
	return duplicate, consistent
}

const malformedTrack = 0x12

func isMalformedTrack(err error) bool {
	e, ok := err.(*zmoq.Error)
	if !ok || e.Code != malformedTrack {
		return false
	}
	switch e.Scope {
	case "stream", "stop", "request", "publication":
		return true
	}
	return false
}

// Standalone FETCHes can share a track without a live subscription.
// Reset history before aborting publications that own fill writers.
func (r *Relay) malformed(t zmoq.Track) {
	for _, x := range r.history {
		if same(x.track, t) {
			x.stopWith(malformedTrack)
		}
	}
	if i := r.find(t); i != nil {
		for _, s := range i.sources {
			s.remove(&zmoq.Error{Scope: "publication", Code: malformedTrack})
			_ = s.sub.Cancel()
		}
	}
}
