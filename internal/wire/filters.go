// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package wire

// Range is an inclusive interval. Use MaxUint64 for an unbounded end.
type Range struct{ Start, End uint64 }
type RangeFilter struct {
	Kind, Set byte
	Property  uint64
	Ranges    []Range
}
type Filters []RangeFilter

func (fs *Filters) add(k byte, b []byte) bool {
	f := RangeFilter{Kind: k}
	if len(b) > 0 {
		r := reader{b: b}
		f.Set = r.octet()
		if k >= 40 {
			f.Property = r.num()
			if f.Property&1 != 0 {
				return false
			}
		}
		var last uint64
		for r.err == 0 && r.n < len(b) {
			lo := r.delta(last)
			hi := ^uint64(0)
			if k == 39 {
				hi = 255
			}
			if r.n < len(b) {
				hi = r.delta(lo)
			}
			if k == 39 && hi > 255 || lo > hi {
				return false
			}
			f.Ranges = append(f.Ranges, Range{lo, hi})
			last = hi
			if len(f.Ranges) > MaxRanges {
				return false
			}
		}
		if r.err != 0 || len(f.Ranges) == 0 {
			return false
		}
	}
	if len(*fs) >= MaxRanges {
		return false
	}
	for _, x := range *fs {
		if x.Kind == k && x.Set == f.Set && x.Property == f.Property {
			return false
		}
	}
	*fs = append(*fs, f)
	return true
}

const MaxRanges = 64

func (fs Filters) Valid(limit uint64) bool {
	if len(fs) > MaxRanges {
		return false
	}
	for i, f := range fs {
		if f.Kind < 37 || f.Kind > 41 || f.Property&1 != 0 || f.Kind < 40 && f.Property != 0 || uint64(len(f.Ranges)) > limit || len(f.Ranges) == 0 {
			return false
		}
		for _, x := range fs[:i] {
			if x.Kind == f.Kind && x.Set == f.Set && x.Property == f.Property {
				return false
			}
		}
		limit -= uint64(len(f.Ranges))
		var last uint64
		for _, v := range f.Ranges {
			if v.Start < last || v.End < v.Start || f.Kind == 39 && v.End > 255 {
				return false
			}
			last = v.End
		}
	}
	return true
}
func (f RangeFilter) appendTo(b []byte) []byte {
	if len(f.Ranges) == 0 {
		return append(b, 0)
	}
	data := []byte{f.Set}
	if f.Kind >= 40 {
		data = Append(data, f.Property)
	}
	var prev uint64
	for _, r := range f.Ranges {
		data = Append(Append(data, r.Start-prev), r.End-r.Start)
		prev = r.End
	}
	return append(Append(b, uint64(len(data))), data...)
}

// Property reads the first integer property of the requested type.
func Property(properties []byte, kind uint64) (uint64, bool) {
	return property(properties, kind, false)
}
func property(properties []byte, kind uint64, nested bool) (uint64, bool) {
	r := reader{b: properties}
	var k uint64
	for r.err == 0 && r.n < len(properties) {
		k = r.delta(k)
		if k > kind && k > 11 {
			break
		}
		if k&1 != 0 {
			b := r.field(MaxControl)
			if k == 11 && !nested {
				if v, ok := property(b, kind, true); ok {
					return v, true
				}
			}
			continue
		}
		v := r.num()
		if k == kind && r.err == 0 {
			return v, true
		}
	}
	return 0, false
}

func (f RangeFilter) contains(v uint64, present bool) bool {
	if !present {
		return false
	}
	for _, r := range f.Ranges {
		if v >= r.Start && v <= r.End {
			return true
		}
	}
	return false
}

// FilterSets holds one bit for each possible SetID.
type FilterSets [4]uint64

func (s *FilterSets) add(id byte)      { s[id>>6] |= 1 << (id & 63) }
func (s *FilterSets) Has(id byte) bool { return s[id>>6]&(1<<(id&63)) != 0 }

// SelectTrack returns the sets whose object predicates still apply.
// A match with no remaining sets accepts every object.
func SelectTrack(fs Filters, track []byte) (FilterSets, bool) {
	var sets, objects, failed FilterSets
	for _, f := range fs {
		sets.add(f.Set)
		if f.Kind != 41 {
			objects.add(f.Set)
		} else if !f.contains(Property(track, f.Property)) {
			failed.add(f.Set)
		}
	}
	for i := range sets {
		sets[i] &^= failed[i]
		if sets[i]&^objects[i] != 0 {
			// One matching track-only alternative makes the rest redundant.
			return FilterSets{}, true
		}
	}
	return sets, len(fs) == 0 || sets != (FilterSets{})
}

func (fs Filters) Match(subgroup, id uint64, priority byte, datagram bool, props, track []byte) bool {
	if len(fs) == 0 {
		return true
	}
	var tested, failed FilterSets
	for _, f := range fs {
		tested.add(f.Set)
		if failed.Has(f.Set) {
			continue
		}
		var v uint64
		ok := true
		switch f.Kind {
		case 37:
			v, ok = subgroup, !datagram
		case 38:
			v = id
		case 39:
			v = uint64(priority)
		case 40:
			v, ok = Property(props, f.Property)
		case 41:
			v, ok = Property(track, f.Property)
		}
		if !f.contains(v, ok) {
			failed.add(f.Set)
		}
	}
	return tested != failed
}
