// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

// Package wire encodes MOQT draft 23.
// Parsers borrow input. An incomplete prefix returns its next required size.
package wire

import "math/bits"

// Width returns the length of a minimally encoded vi64.
func Width(v uint64) int { return min(9, max(1, (bits.Len64(v)+6)/7)) }

// Append encodes a vi64 using the shortest representation.
func Append(b []byte, v uint64) []byte {
	if v < 128 {
		return append(b, byte(v))
	}
	n := min(9, (bits.Len64(v)+6)/7)
	prefix := byte(uint16(0xff00) >> (n - 1))
	b = append(b, prefix|byte(v>>(8*(n-1))))
	for i := n - 2; i >= 0; i-- {
		b = append(b, byte(v>>(8*i)))
	}
	return b
}

// Read returns the value and encoded width. Width can exceed len(p).
func Read(p []byte) (uint64, int) {
	if len(p) == 0 {
		return 0, 1
	}
	if p[0] < 128 {
		return uint64(p[0]), 1
	}
	n := bits.LeadingZeros8(^p[0]) + 1
	if len(p) < n {
		return 0, n
	}
	v := uint64(p[0] & (0xff >> n))
	for _, x := range p[1:n] {
		v = v<<8 | uint64(x)
	}
	return v, n
}

type reader struct {
	b   []byte
	n   int
	err Code
}

func (r *reader) take(n int) []byte {
	if r.err != 0 {
		return nil
	}
	start := r.n
	r.n += n
	if r.n > len(r.b) {
		r.err = Short
		return nil
	}
	return r.b[start:r.n:r.n]
}
func (r *reader) num() uint64 {
	if r.err != 0 {
		return 0
	}
	v, n := Read(r.b[r.n:])
	r.take(n)
	return v
}
func (r *reader) octet() byte {
	b := r.take(1)
	if len(b) == 0 {
		return 0
	}
	return b[0]
}
func (r *reader) bad(c Code) {
	if r.err == 0 {
		r.err = c
	}
}
func (r *reader) field(limit uint64) []byte {
	n := r.num()
	if n > limit {
		r.bad(TooLong)
		return nil
	}
	return r.take(int(n))
}
func (r *reader) end(c Code) Code {
	if r.err == Short {
		return c
	}
	if r.err != 0 {
		return r.err
	}
	if r.n != len(r.b) {
		return c
	}
	return 0
}
func (r *reader) delta(prev uint64) uint64 {
	n := prev + r.num()
	if n < prev {
		r.bad(Overflow)
	}
	return n
}
func str(b []byte, s string) []byte { return append(Append(b, uint64(len(s))), s...) }
