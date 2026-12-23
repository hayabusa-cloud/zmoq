// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package wire

// Subgroup describes a subgroup header. Priority is an octet, not a vi64.
type Subgroup struct {
	Alias, Group, ID                        uint64
	Priority                                byte
	First, EndGroup, Properties, ImplicitID bool
	DefaultPriority                         bool
}

func AppendGroup(b []byte, g Subgroup) []byte {
	flags := byte(0x10)
	if g.Properties {
		flags |= 1
	}
	if g.ID != 0 {
		flags |= 4
	}
	if g.EndGroup {
		flags |= 8
	}
	if g.First {
		flags |= 64
	}
	b = Append(Append(append(b, flags), g.Alias), g.Group)
	if g.ID != 0 {
		b = Append(b, g.ID)
	}
	return append(b, g.Priority)
}
func ParseGroup(b []byte) (g Subgroup, n int, c Code) {
	r := reader{b: b}
	f := r.num()
	if f >= 128 || f&16 == 0 || f&6 == 6 {
		r.bad(InvalidStream)
	}
	g.Alias = r.num()
	g.Group = r.num()
	if f&6 == 4 {
		g.ID = r.num()
	}
	g.Priority = 128
	g.DefaultPriority = f&32 != 0
	if f&32 == 0 {
		g.Priority = r.octet()
	}
	g.Properties = f&1 != 0
	g.ImplicitID = f&6 == 2
	g.First = f&64 != 0
	g.EndGroup = f&8 != 0
	return g, r.n, r.err
}

// Header contains the object ID delta for a stream or the absolute ID for a datagram.
type Header struct {
	ID, Size, Status uint64
	Properties       []byte
}

func AppendObject(b []byte, h Header, props bool) []byte {
	b = Append(b, h.ID)
	if props {
		b = append(Append(b, uint64(len(h.Properties))), h.Properties...)
	}
	b = Append(b, h.Size)
	if h.Size == 0 {
		b = Append(b, h.Status)
	}
	return b
}
func (r *reader) status(props []byte) uint64 {
	s := r.num()
	if s != 0 && (s != 3 && s != 4 || len(props) != 0) {
		r.bad(InvalidStatus)
	}
	return s
}
func ParseObject(b []byte, props bool) (h Header, n int, c Code) {
	return ParseObjectWithTimeouts(b, props, nil)
}

// ParseObjectWithTimeouts also collects timeout properties when limits is
// non-nil. Use the result only after a complete, valid object header.
func ParseObjectWithTimeouts(b []byte, props bool, limits *TimeoutOverrides) (h Header, n int, c Code) {
	r := reader{b: b}
	h.ID = r.num()
	if props {
		h.Properties = r.field(MaxControl)
		_, _, code := inspectProperties(h.Properties, false, limits)
		r.bad(code)
	} else if limits != nil {
		*limits = TimeoutOverrides{}
	}
	h.Size = r.num()
	if h.Size == 0 {
		h.Status = r.status(h.Properties)
	}
	return h, r.n, r.err
}

func AppendDatagram(b []byte, g Subgroup, id uint64, p []byte) []byte {
	f := byte(0)
	if g.EndGroup {
		f = 2
	}
	b = Append(Append(Append(append(b, f), g.Alias), g.Group), id)
	return append(append(b, g.Priority), p...)
}

// ValidProperties validates outbound properties and optionally reads timeouts.
func ValidProperties(p []byte, limits *TimeoutOverrides) bool {
	if len(p) > MaxControl {
		return false
	}
	_, _, c := inspectProperties(p, false, limits)
	return c == 0
}

func AppendDatagramObject(b []byte, g Subgroup, h Header) []byte {
	f := byte(0)
	if g.EndGroup {
		f = 2
	}
	if len(h.Properties) != 0 {
		f |= 1
	}
	if h.Status != 0 {
		f |= 32
	}
	b = Append(Append(Append(append(b, f), g.Alias), g.Group), h.ID)
	b = append(b, g.Priority)
	if len(h.Properties) > 0 {
		b = append(Append(b, uint64(len(h.Properties))), h.Properties...)
	}
	if h.Status != 0 {
		b = Append(b, h.Status)
	}
	return b
}

func ParseDatagram(b []byte) (g Subgroup, h Header, p []byte, c Code) {
	r := reader{b: b}
	f := r.num()
	if f >= 64 || f&16 != 0 || f&34 == 34 {
		r.bad(InvalidStream)
	}
	g.EndGroup = f&2 != 0
	g.Alias = r.num()
	g.Group = r.num()
	if f&4 == 0 {
		h.ID = r.num()
	}
	g.Priority = 128
	g.DefaultPriority = f&8 != 0
	if f&8 == 0 {
		g.Priority = r.octet()
	}
	if f&1 != 0 {
		h.Properties = r.field(MaxControl)
		if len(h.Properties) == 0 {
			r.bad(MalformedObject)
		}
		r.bad(pairs(h.Properties))
	}
	if f&32 != 0 {
		h.Status = r.status(h.Properties)
	} else if r.err == 0 {
		p = b[r.n:]
		h.Size = uint64(len(p))
		r.n = len(b)
	}
	return g, h, p, r.end(MalformedObject)
}
