// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package wire

const (
	EndGroup = 0x80
	EndTrack = 0x81
	Missing  = 0x8c
	Unknown  = 0x10c
	TimedOut = 0x20c
	Gone     = 0x40c
)

// Cursor holds the fields inherited by the next FETCH record.
type Cursor struct {
	Location
	Subgroup                                             uint64
	Priority                                             byte
	Started, HasPriority, HasSubgroup, Ended, Descending bool
}
type Record struct {
	Location
	Subgroup, Size, Marker uint64
	Priority               byte
	Datagram               bool
	Properties             []byte
}

func (c Cursor) Next(h Record) Cursor {
	switch h.Marker {
	case EndGroup, EndTrack:
		c.Object = ^uint64(0)
		c.Ended = h.Marker == EndTrack && !c.Descending
	default:
		c.Started = true
		c.Location = h.Location
		if h.Marker == 0 {
			c.HasPriority = true
			c.Priority = h.Priority
			c.HasSubgroup = !h.Datagram
			c.Subgroup = h.Subgroup
		}
	}
	return c
}
func (r *reader) advance(base, delta uint64, desc bool) uint64 {
	if desc {
		if base < delta {
			r.bad(Overflow)
		}
		return base - delta
	}
	if base+delta < base {
		r.bad(Overflow)
	}
	return base + delta
}

func ParseRecord(b []byte, c Cursor) (h Record, n int, code Code) {
	r := reader{b: b}
	f := r.num()
	if c.Ended {
		r.bad(MalformedObject)
	}
	if f > 127 {
		h.Marker = f
		switch f {
		case EndGroup, EndTrack:
			if !c.Started {
				r.bad(MalformedObject)
			}
			h.Location = c.Location
			return h, r.n, r.err
		case Missing, Unknown, TimedOut, Gone:
		default:
			r.bad(MalformedObject)
		}
	}
	if !c.Started && f&12 != 12 {
		r.bad(MalformedObject)
	}
	h.Group = c.Group
	change := f&8 != 0
	if change {
		d := r.num()
		if !c.Started {
			h.Group = d
		} else {
			if h.Marker == 0 {
				d = r.advance(d, 1, false)
			} else {
				change = d != 0
			}
			h.Group = r.advance(c.Group, d, c.Descending)
		}
	}
	h.Datagram = f&64 != 0
	if !h.Datagram && h.Marker == 0 {
		switch f & 3 {
		case 1, 2:
			if !c.HasSubgroup {
				r.bad(MalformedObject)
			}
			h.Subgroup = r.advance(c.Subgroup, (f&3)-1, false)
		case 3:
			h.Subgroup = r.num()
		}
	}
	if f&4 != 0 {
		h.Object = r.num()
		if !change {
			h.Object = r.advance(c.Object, h.Object, false)
			h.Object = r.advance(h.Object, 1+uint64(bit(h.Marker == 0)), false)
		}
	} else {
		h.Object = r.advance(c.Object, 1, false)
	}
	if h.Marker == 0 {
		if f&16 != 0 {
			h.Priority = r.octet()
		} else if c.HasPriority {
			h.Priority = c.Priority
		} else {
			r.bad(MalformedObject)
		}
		if f&32 != 0 {
			h.Properties = r.field(MaxControl)
			r.bad(pairs(h.Properties))
		}
		h.Size = r.num()
	}
	return h, r.n, r.err
}

// AppendRecord writes a FETCH record header, leaving the payload with the caller.
func AppendRecord(b []byte, c Cursor, h Record) ([]byte, Code) {
	if c.Ended {
		return b, MalformedObject
	}
	switch h.Marker {
	case EndGroup, EndTrack:
		if !c.Started {
			return b, MalformedObject
		}
		return Append(b, h.Marker), 0
	case Missing, Unknown, TimedOut, Gone, 0:
	default:
		return b, MalformedObject
	}
	dg, do := h.Group, h.Object
	change := !c.Started || h.Group != c.Group
	if c.Started {
		if change && (h.Group < c.Group) != c.Descending {
			return b, MalformedObject
		}
		dg = h.Group - c.Group
		if c.Descending {
			dg = c.Group - h.Group
		}
		if !change {
			if h.Object <= c.Object {
				return b, MalformedObject
			}
			do = h.Object - c.Object - 1
		}
	}
	if h.Marker != 0 {
		return Append(Append(Append(b, h.Marker), dg), do), 0
	}
	if len(h.Properties) > MaxControl || pairs(h.Properties) != 0 {
		return b, MalformedPair
	}
	var f byte
	if h.Datagram {
		f = 64
	} else if h.Subgroup != 0 {
		switch {
		case c.HasSubgroup && c.Subgroup == h.Subgroup:
			f = 1
		case c.HasSubgroup && c.Subgroup+1 == h.Subgroup:
			f = 2
		default:
			f = 3
		}
	}
	if change {
		f |= 12
		if c.Started {
			dg--
		}
	} else if do != 0 {
		f |= 4
		do--
	}
	if !c.HasPriority || c.Priority != h.Priority {
		f |= 16
	}
	if len(h.Properties) > 0 {
		f |= 32
	}
	b = append(b, f)
	if change {
		b = Append(b, dg)
	}
	if f&3 == 3 {
		b = Append(b, h.Subgroup)
	}
	if f&4 != 0 {
		b = Append(b, do)
	}
	if f&16 != 0 {
		b = append(b, h.Priority)
	}
	if f&32 != 0 {
		b = append(Append(b, uint64(len(h.Properties))), h.Properties...)
	}
	return Append(b, h.Size), 0
}

func AppendFetchHeader(b []byte, id uint64) []byte { return Append(append(b, FetchStream), id) }
func ParseFetchHeader(b []byte) (uint64, int, Code) {
	r := reader{b: b}
	if r.num() != FetchStream {
		r.bad(InvalidStream)
	}
	id := r.num()
	return id, r.n, r.err
}
