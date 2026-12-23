// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package wire

const (
	RequestUpdate      = 2
	PublishNamespace   = 6
	RequestOK          = 7
	Namespace          = 8
	TrackStatus        = 13
	NamespaceDone      = 14
	PublishSkipped     = 15
	Fetch              = 22
	Publish            = 29
	StateNotify        = 34
	SubscribeNamespace = 80
	SubscribeTracks    = 81
	FetchStream        = 5
)

type Location struct{ Group, Object uint64 }

// Filter uses absolute endpoints, except in relative mode where Start.Group
// counts groups back from the next group. The zero value selects all objects.
type Filter struct {
	Mode       byte
	Start, End Location
}

func (l Location) Before(x Location) bool {
	return l.Group < x.Group || l.Group == x.Group && l.Object < x.Object
}
func (f Filter) Valid() bool {
	switch f.Mode {
	case 0, 1, 2, 5:
		return true
	case 3:
		return f.Start.Group <= f.End.Group
	case 4:
		return !f.End.Before(f.Start)
	}
	return false
}

func (f Filter) Absolute(last *Location) Filter {
	if f.Mode != 1 && f.Mode != 5 {
		return f
	}
	start := Location{}
	if last != nil {
		if f.Mode == 5 {
			start = *last
			start.Object++
			if start.Object == 0 {
				start.Group++
				if start.Group == 0 {
					return Filter{Mode: 4, Start: *last}
				}
			}
		} else if f.Start.Group <= last.Group {
			start.Group = last.Group - f.Start.Group + 1
			if start.Group == 0 {
				start.Group = ^uint64(0)
			}
		}
	}
	return Filter{Mode: 2, Start: start}
}

func (f Filter) Contains(l Location) bool {
	switch f.Mode {
	case 0:
		return true
	case 2:
		return !l.Before(f.Start)
	case 3:
		return l.Group <= f.End.Group && !l.Before(f.Start)
	case 4:
		return !l.Before(f.Start) && !f.End.Before(l)
	}
	return false
}

// Token is a single inline authorization token scoped to the next hop.
type Token struct {
	Type  uint64
	Value string
	alias uint64
	mode  uint64
}

// Reference is the alias operation for an inbound token. The application
// receives only resolved tokens.
func (t Token) Reference() (uint64, uint64) { return t.mode ^ 3, t.alias }

func (r *reader) token() (t Token) {
	v := reader{b: r.field(MaxControl)}
	action := v.num()
	if action > 3 {
		r.bad(0x16)
		return
	}
	t.mode = action ^ 3
	if action != 3 {
		t.alias = v.num()
	}
	if action == 1 || action == 3 {
		t.Type = v.num()
		if v.err == 0 {
			t.Value = string(v.b[v.n:])
			v.n = len(v.b)
		}
	}
	if v.end(0x16) != 0 {
		r.bad(0x16)
	}
	return
}
func appendToken(b []byte, t Token) []byte {
	var h [10]byte
	v := Append(append(h[:0], 3), t.Type)
	b = Append(b, uint64(len(v)+len(t.Value)))
	b = append(b, v...)
	return append(b, t.Value...)
}

type Params struct {
	ObjectTimeout, SubgroupTimeout, Rendezvous, Expires, FillTimeout uint64
	Priority                                                         byte
	Paused, Descending, OmitProperties                               bool
	Immediate, InvalidFilter                                         bool
	Filter                                                           Filter
	Largest                                                          *Location
	TracksID, NewGroup                                               *uint64
	Tokens                                                           *[]Token
	Prefix                                                           *[]string
	Fill                                                             *Params
	Filters                                                          *Filters
	Inherit                                                          uint64 // omitted scalar fields in FILL_PARAMETERS
}

// ResolveFill applies omitted scalar settings after subscription changes.
// An explicit default in the nested parameter block always wins.
func (p *Params) ResolveFill() {
	f := p.Fill
	if f == nil {
		return
	}
	if f.Inherit&Priority != 0 {
		f.Priority = p.Priority
	}
	if f.Inherit&Order != 0 {
		f.Descending = p.Descending
	}
	if f.Inherit&LocationFilter != 0 {
		f.Filter = p.Filter
	}
}

type Message struct {
	Unsupported []uint64
	ID, Alias   uint64
	Track       Track
	Params      Params
	Properties  []byte
	Present     uint64
}

const (
	object         = 1 << 2
	auth           = 1 << 3
	rendezvous     = 1 << 4
	subgroup       = 1 << 6
	expires        = 1 << 8
	largest        = 1 << 9
	timeout        = 1 << 10
	Pause          = 1 << 17
	Priority       = 1 << 32
	LocationFilter = 1 << 33
	Order          = 1 << 34
	fill           = 1 << 35
	ranges         = 15 << 37
	tracks         = 1 << 41
	group          = 1 << 50
	prefix         = 1 << 52
	include        = 1 << 53
	parent         = 1 << 54
	delivery       = object | auth | subgroup | Pause | Priority | LocationFilter | fill
)

func mask(kind, base uint64) uint64 {
	switch kind {
	case Subscribe:
		return delivery | rendezvous | Order | ranges | group | include
	case Publish:
		return delivery | expires | largest | Order | parent
	case Fetch:
		return auth | timeout | Priority | LocationFilter | Order | ranges | include
	case TrackStatus:
		return auth | include
	case PublishNamespace, SubscribeNamespace:
		return auth
	case SubscribeTracks:
		return delivery | Order | ranges | tracks | include
	case StateNotify:
		return largest | Pause | LocationFilter
	case RequestUpdate:
		switch base {
		case Fetch:
			return auth | Priority
		case PublishNamespace:
			return auth
		case SubscribeNamespace:
			return auth | prefix
		case SubscribeTracks:
			return auth | prefix | Pause | tracks
		case Subscribe, Publish:
			return delivery | ranges | group
		}
	case SubscribeOK:
		return expires | largest
	case RequestOK:
		if base == Fetch || base == TrackStatus || base == RequestUpdate {
			return expires | largest
		}
		return expires
	}
	return 0
}

func name(b []byte, t Track, track bool) []byte {
	b = Append(b, uint64(len(t.Namespace)))
	for _, s := range t.Namespace {
		b = str(b, s)
	}
	if track {
		b = str(b, t.Name)
	}
	return b
}
func (r *reader) name(track bool) (t Track) {
	n := r.num()
	if n > 32 {
		r.bad(InvalidNamespace)
		return
	}
	t.Namespace = make([]string, n)
	left := uint64(4096)
	for i := range t.Namespace {
		part := r.field(left)
		if len(part) == 0 {
			r.bad(InvalidNamespace)
			return
		}
		left -= uint64(len(part))
		t.Namespace[i] = string(part)
	}
	if track {
		t.Name = string(r.field(left))
		if t.Name == "" {
			r.bad(Protocol)
		}
	}
	return
}

func (r *reader) filter() (f Filter) {
	v := r.num()
	if v > 5 {
		r.bad(InvalidParameter)
		return
	}
	f.Mode = byte(v)
	if v == 0 || v == 5 {
		return
	}
	f.Start.Group = r.num()
	if v >= 2 {
		f.Start.Object = r.num()
	}
	if v >= 3 {
		f.End.Group = r.delta(f.Start.Group)
	}
	if v == 4 {
		f.End.Object = r.num()
	}
	return
}

func (r *reader) params(allowed uint64) (p Params, seen uint64) {
	p.Priority = 128
	var prev uint64
	for count := r.num(); r.err == 0 && count > 0; count-- {
		k := r.delta(prev)
		if (1<<k)&allowed == 0 || k == prev && k != 3 && (k < 37 || k > 41) {
			r.bad(InvalidParameter)
			break
		}
		prev = k
		seen |= 1 << k
		switch k {
		case 2:
			p.ObjectTimeout = r.num()
		case 3:
			if p.Tokens == nil {
				p.Tokens = new([]Token)
			}
			*p.Tokens = append(*p.Tokens, r.token())
		case 4:
			p.Rendezvous = r.num()
		case 6:
			p.SubgroupTimeout = r.num()
		case 8:
			p.Expires = r.num()
		case 9:
			p.Largest = &Location{r.num(), r.num()}
		case 10:
			p.FillTimeout = r.num()
			p.Immediate = p.FillTimeout == 0
		case 17, 53:
			x := r.octet()
			if x > 1 {
				r.bad(InvalidParameter)
			}
			if k == 17 {
				p.Paused = x == 1
			} else {
				p.OmitProperties = x == 0
			}
		case 32:
			p.Priority = r.octet()
		case 33:
			p.Filter = r.filter()
		case 34:
			v := r.octet()
			if v != 1 && v != 2 {
				r.bad(InvalidParameter)
			}
			p.Descending = v == 2
		case 35:
			f, m := r.params(timeout | Priority | LocationFilter | Order | ranges)
			f.Inherit = (Priority | Order | LocationFilter) &^ m
			p.Fill = &f
			p.ResolveFill()
		case 37, 38, 39, 40, 41:
			if p.Filters == nil {
				p.Filters = new(Filters)
			}
			if !p.Filters.add(byte(k), r.field(MaxControl)) {
				p.InvalidFilter = true
			}
		case 50:
			v := r.num()
			p.NewGroup = &v
		case 52:
			t := r.name(false)
			p.Prefix = &t.Namespace
		case 54:
			v := r.num()
			p.TracksID = &v
		}
	}
	return
}

func appendParams(b []byte, p Params, force uint64) []byte {
	i := len(b)
	b = append(b, 0)
	var prev, count uint64
	add := func(k uint64) { count++; b = Append(b, k-prev); prev = k }
	if p.ObjectTimeout != 0 || force&object != 0 {
		add(2)
		b = Append(b, p.ObjectTimeout)
	}
	if p.Tokens != nil {
		for _, t := range *p.Tokens {
			add(3)
			b = appendToken(b, t)
		}
	}
	if p.Rendezvous != 0 {
		add(4)
		b = Append(b, p.Rendezvous)
	}
	if p.SubgroupTimeout != 0 || force&subgroup != 0 {
		add(6)
		b = Append(b, p.SubgroupTimeout)
	}
	if p.Expires != 0 {
		add(8)
		b = Append(b, p.Expires)
	}
	if p.Largest != nil {
		add(9)
		b = Append(Append(b, p.Largest.Group), p.Largest.Object)
	}
	if p.Immediate || p.FillTimeout != 0 || force&timeout != 0 {
		add(10)
		b = Append(b, p.FillTimeout)
	}
	if p.Paused || force&Pause != 0 {
		add(17)
		b = append(b, bit(p.Paused))
	}
	if p.Priority != 128 || force&Priority != 0 {
		add(32)
		b = append(b, p.Priority)
	}
	if f := p.Filter; f.Mode != 0 || force&LocationFilter != 0 {
		add(33)
		b = append(b, f.Mode)
		if f.Mode > 0 && f.Mode != 5 {
			b = Append(b, f.Start.Group)
			if f.Mode >= 2 {
				b = Append(b, f.Start.Object)
			}
			if f.Mode >= 3 {
				b = Append(b, f.End.Group-f.Start.Group)
			}
			if f.Mode == 4 {
				b = Append(b, f.End.Object)
			}
		}
	}
	if p.Descending || force&Order != 0 {
		add(34)
		b = append(b, 1+bit(p.Descending))
	}
	if p.Fill != nil {
		add(35)
		b = appendParams(b, *p.Fill, Priority|Order|LocationFilter)
	}
	if p.Filters != nil {
		for k := byte(37); k <= 41; k++ {
			for _, f := range *p.Filters {
				if f.Kind != k {
					continue
				}
				add(uint64(k))
				b = f.appendTo(b)
			}
		}
	}
	if p.NewGroup != nil {
		add(50)
		b = Append(b, *p.NewGroup)
	}
	if p.Prefix != nil {
		add(52)
		b = name(b, Track{Namespace: *p.Prefix}, false)
	}
	if p.OmitProperties {
		add(53)
		b = append(b, 0)
	}
	if p.TracksID != nil {
		add(54)
		b = Append(b, *p.TracksID)
	}
	if count >= 128 {
		var tmp [9]byte
		v := Append(tmp[:0], count)
		n := len(b)
		b = append(b, v[1:]...)
		copy(b[i+len(v):], b[i+1:n])
		copy(b[i:], v)
	} else {
		b[i] = byte(count)
	}
	return b
}
func bit(v bool) byte {
	if v {
		return 1
	}
	return 0
}

func AppendMessage(dst []byte, kind uint64, m Message) []byte {
	b := append(dst[:0], make([]byte, 8)...)
	switch kind {
	case Subscribe, Publish, Fetch, TrackStatus:
		b = name(Append(b, m.ID), m.Track, true)
		if kind == Publish {
			b = Append(b, m.Alias)
		}
	case PublishNamespace, SubscribeNamespace, SubscribeTracks:
		b = name(Append(b, m.ID), m.Track, false)
	case RequestUpdate:
		b = Append(b, m.ID)
	case SubscribeOK:
		b = Append(b, m.Alias)
	case Namespace, NamespaceDone, PublishSkipped:
		b = name(b, m.Track, kind == PublishSkipped)
		if kind != Namespace {
			return wrap(b, kind)
		}
	}
	b = appendParams(b, m.Params, m.Present)
	return wrap(append(b, m.Properties...), kind)
}

func ParseMessage(kind, base uint64, b []byte) (m Message, c Code) {
	r := reader{b: b}
	switch kind {
	case Subscribe, Publish, Fetch, TrackStatus:
		m.ID = r.num()
		m.Track = r.name(true)
		if kind == Publish {
			m.Alias = r.num()
		}
	case PublishNamespace, SubscribeNamespace, SubscribeTracks:
		m.ID = r.num()
		m.Track = r.name(false)
	case RequestUpdate:
		m.ID = r.num()
	case SubscribeOK:
		m.Alias = r.num()
	case RequestOK, StateNotify:
	case Namespace, NamespaceDone, PublishSkipped:
		m.Track = r.name(kind == PublishSkipped)
		if kind != Namespace {
			return m, r.end(Malformed)
		}
	default:
		return m, Unexpected
	}
	m.Params, m.Present = r.params(mask(kind, base))
	if r.err == 0 && r.n < len(b) {
		if kind != SubscribeOK && kind != Publish && !(kind == RequestOK && (base == Fetch || base == TrackStatus)) {
			return m, InvalidField
		}
		m.Properties = b[r.n:]
		_, m.Unsupported, c = InspectProperties(m.Properties, true)
		r.bad(c)
		r.n = len(b)
	}
	return m, r.end(Malformed)
}
func TrackPriority(properties []byte) (byte, Code) {
	p, _, c := TrackProperties(properties)
	return p, c
}

// TrackProperties reads the immutable defaults for a new publication.
func TrackProperties(properties []byte) (byte, Timeouts, Code) {
	var limits TimeoutOverrides
	p, unknown, c := inspectProperties(properties, true, &limits)
	if len(unknown) != 0 && c == 0 {
		c = InvalidField
	}
	return p, limits.Timeouts, c
}

func AppendSubscribe(dst []byte, id uint64, t Track, p Params) []byte {
	return AppendMessage(dst, Subscribe, Message{ID: id, Track: t, Params: p})
}
func ParseSubscribe(b []byte) (uint64, Track, Params, Code) {
	m, c := ParseMessage(Subscribe, 0, b)
	return m.ID, m.Track, m.Params, c
}
func AppendOK(dst []byte, alias uint64, largest *Location) []byte {
	return AppendMessage(dst, SubscribeOK, Message{Alias: alias, Params: Params{Priority: 128, Largest: largest}})
}

type Accepted struct {
	Alias      uint64
	Largest    Location
	HasLargest bool
	Properties []byte
	Priority   byte
}

func ParseOK(b []byte) (Accepted, Code) {
	m, c := ParseMessage(SubscribeOK, Subscribe, b)
	a := Accepted{Alias: m.Alias, Properties: m.Properties}
	a.Priority, _ = TrackPriority(m.Properties)
	if m.Params.Largest != nil {
		a.HasLargest = true
		a.Largest = *m.Params.Largest
	}
	return a, c
}
