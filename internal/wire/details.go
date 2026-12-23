// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package wire

import "unicode/utf8"

// Redirect contains the replacement session URI and full request target.
type Redirect struct {
	URI    string
	Target Track
}

type Failure struct {
	Code, Retry uint64
	Reason      string
	Redirect    *Redirect
	Unsupported []uint64
}

func AppendFailure(f Failure) []byte {
	b := Append(make([]byte, 8), f.Code)
	b = str(Append(b, f.Retry), f.Reason)
	var prev byte
	if d := f.Redirect; d != nil {
		v := name(str(nil, d.URI), d.Target, true)
		b = append(Append(append(b, 1), uint64(len(v))), v...)
		prev = 1
	}
	for _, k := range f.Unsupported {
		b = Append(append(b, 2-prev), k)
		prev = 2
	}
	return wrap(b, RequestError)
}
func ParseFailure(b []byte, server, namespace bool) (Failure, Code) {
	r := reader{b: b}
	f := Failure{Code: r.num(), Retry: r.num(), Reason: string(r.field(1024))}
	if !utf8.ValidString(f.Reason) {
		r.bad(InvalidField)
	}
	var k uint64
	for r.n < len(b) && r.err == 0 {
		k = r.delta(k)
		switch k {
		case 1:
			if f.Redirect != nil || f.Code != 0x34 {
				return f, Malformed
			}
			d := reader{b: r.field(MaxControl)}
			uri := d.field(8192)
			t := d.name(!namespace)
			// A namespace redirect still carries a zero-length name field.
			if namespace && d.num() != 0 {
				d.bad(InvalidField)
			}
			if c := d.end(Malformed); c != 0 {
				return f, c
			}
			if server && len(uri) > 0 {
				return f, RoleViolation
			}
			if !utf8.Valid(uri) {
				return f, InvalidField
			}
			f.Redirect = &Redirect{string(uri), t}
		case 2:
			if f.Code != 0x33 {
				return f, Malformed
			}
			f.Unsupported = append(f.Unsupported, r.num())
		default:
			if k&1 == 0 {
				r.num()
			} else {
				r.field(MaxControl)
			}
		}
	}
	if f.Code == 0x34 && f.Redirect == nil {
		return f, Malformed
	}
	return f, r.end(Malformed)
}

// Timeouts holds the publisher's delivery limits in milliseconds.
type Timeouts struct {
	Object, Subgroup uint64
}

// TimeoutOverrides preserves an explicit zero, which disables the track default.
type TimeoutOverrides struct {
	Timeouts
	HasObject, HasSubgroup bool
}

// ImmutableProperties borrows the encoded pairs of property 0x0b from a
// validated list. A present empty list is distinct from a missing property.
func ImmutableProperties(b []byte) []byte {
	r := reader{b: b}
	var k uint64
	for r.err == 0 && r.n < len(b) {
		k = r.delta(k)
		if k > 11 {
			break
		}
		if k == 11 {
			return r.field(MaxControl)
		}
		if k&1 == 0 {
			r.num()
		} else {
			r.field(MaxControl)
		}
	}
	return nil
}

// InspectProperties walks both mutable and immutable properties without
// rewriting the original bytes. Unknown optional keys remain opaque.
func InspectProperties(b []byte, track bool) (priority byte, unsupported []uint64, c Code) {
	return inspectProperties(b, track, nil)
}

// Collect the two timeouts during validation when the caller needs them.
func inspectProperties(b []byte, track bool, limits *TimeoutOverrides) (priority byte, unsupported []uint64, c Code) {
	priority = 128
	if limits != nil {
		*limits = TimeoutOverrides{}
	}
	var seen uint64
	var immutable []byte
	for depth := 0; depth < 2; depth++ {
		r := reader{b: b}
		var k uint64
		for r.n < len(b) && r.err == 0 {
			k = r.delta(k)
			if k >= 0x4000 && k <= 0x7fff {
				if !track {
					return priority, nil, MalformedObject
				}
				unsupported = append(unsupported, k)
			}
			switch k {
			case 2, 4, 6, 11, 14, 34, 48, 60, 62:
				if seen&(1<<k) != 0 {
					return priority, nil, MalformedPair
				}
				seen |= 1 << k
				if (!track && (k == 4 || k == 14 || k == 34 || k == 48)) || (track && (k == 60 || k == 62)) {
					return priority, nil, MalformedPair
				}
			}
			if k&1 == 1 {
				v := r.field(MaxControl)
				if k == 11 {
					immutable = v
				}
				continue
			}
			v := r.num()
			switch k {
			case 2:
				if limits != nil {
					limits.Object, limits.HasObject = v, true
				}
			case 6:
				if limits != nil {
					limits.Subgroup, limits.HasSubgroup = v, true
				}
			case 14:
				if v > 255 {
					return priority, nil, InvalidField
				}
				priority = byte(v)
			case 34:
				if v < 1 || v > 2 {
					return priority, nil, MalformedPair
				}
			case 48:
				if v > 1 {
					return priority, nil, MalformedPair
				}
			}
		}
		if c := r.end(MalformedPair); c != 0 {
			return priority, nil, c
		}
		if len(immutable) == 0 {
			break
		}
		b = immutable
	}
	return priority, unsupported, 0
}
