// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package wire

import (
	"net/url"
	"strings"
	"unicode/utf8"
)

// Code is a session error code. Short is an internal incremental read result.
type Code uint64

const (
	Internal           Code = 1
	Protocol           Code = 3
	InvalidID          Code = 4
	DuplicateAlias     Code = 5
	MalformedPair      Code = 6
	InvalidPath        Code = 8
	MalformedPath      Code = 9
	InvalidAuthority   Code = 0x19
	MalformedAuthority Code = 0x1a
	TooManyUpdates     Code = 0x1b
	InvalidStream      Code = 0x200
	MalformedObject    Code = 0x201
	InvalidStatus      Code = 0x202
	Truncated          Code = 0x203
	Malformed          Code = 0x300
	InvalidField       Code = 0x301
	InvalidNamespace   Code = 0x302
	Unexpected         Code = 0x303
	RoleViolation      Code = 0x304
	InvalidParameter   Code = 0x305
	ClosedControl      Code = 0x306
	Overflow           Code = 0x400
	TooLong            Code = 0x401
	Short              Code = ^Code(0)
)
const (
	Setup        = 0x2f00
	Subscribe    = 3
	SubscribeOK  = 4
	RequestError = 5
	PublishDone  = 11
	GoAway       = 16
	Padding      = 0x132b3e28
	MaxControl   = 65535
)

// Frame reads a delimited message, including type and body length.
func Frame(b []byte) (kind uint64, body []byte, n int, c Code) {
	r := reader{b: b}
	kind = r.num()
	body = r.field(MaxControl)
	return kind, body, r.n, r.err
}

// wrap inserts the length between the type and the body.
func wrap(b []byte, kind uint64) []byte {
	h := Append(b[:0], kind)
	h = Append(h, uint64(len(b)-8))
	return append(h, b[8:]...)
}

func AppendSetup(dst []byte, path, authority string) []byte {
	return AppendSettings(dst, path, authority, 0)
}
func AppendSettings(dst []byte, path, authority string, limit uint64) []byte {
	return Settings(dst, path, authority, limit, 0, nil)
}
func Settings(dst []byte, path, authority string, limit, cache uint64, tokens []Token) []byte {
	b := append(dst[:0], make([]byte, 8)...)
	var prev byte
	key := func(k byte) { b = append(b, k-prev); prev = k }
	if path != "" {
		key(1)
		b = str(b, path)
	}
	for _, t := range tokens {
		key(3)
		b = appendToken(b, t)
	}
	if cache != 0 {
		key(4)
		b = Append(b, cache)
	}
	if authority != "" {
		key(5)
		b = str(b, authority)
	}
	if limit != 0 {
		key(6)
		b = Append(b, limit)
		key(7)
		b = str(b, "zmoq")
		key(8)
		b = append(b, 1)
	}
	return wrap(b, Setup)
}

func validPath(p []byte) bool {
	if len(p) == 0 {
		return true
	}
	if p[0] != '/' && p[0] != '?' {
		return false
	}
	for i, c := range p {
		if c == '%' {
			if i+2 >= len(p) || !hexDigit(p[i+1]) || !hexDigit(p[i+2]) {
				return false
			}
			continue
		}
		if c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || strings.IndexByte("-._~!$&'()*+,;=:@/?", c) >= 0 {
			continue
		}
		return false
	}
	return true
}
func hexDigit(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'A' && c <= 'F' || c >= 'a' && c <= 'f'
}
func validAuthority(p []byte) bool {
	a := string(p)
	if strings.ContainsAny(a, "/?#@") || !utf8.Valid(p) {
		return false
	}
	u, err := url.Parse("moqt://" + a)
	return err == nil && u.Hostname() != ""
}

type Route struct {
	Path, Authority string
	MaxRanges       uint64
	Tokens          []Token
}

func ParseSetup(b []byte, allowRoute bool) (Route, Code) {
	var out Route
	var prev, seen uint64
	r := reader{b: b}
	for r.err == 0 && r.n < len(b) {
		k := r.delta(prev)
		prev = k
		if k <= 9 && k != 3 && k != 0 && k != 2 {
			if seen&(1<<k) != 0 {
				r.bad(Protocol)
				break
			}
			seen |= 1 << k
		}
		if k&1 == 0 {
			v := r.num()
			if k == 6 {
				out.MaxRanges = v
			}
			continue
		}
		if k == 3 {
			out.Tokens = append(out.Tokens, r.token())
			continue
		}
		p := r.field(MaxControl)
		if r.err != 0 {
			break
		}
		switch k {
		case 1:
			if !allowRoute {
				return out, InvalidPath
			}
			if !validPath(p) {
				return out, MalformedPath
			}
			out.Path = string(p)
		case 5:
			if !allowRoute {
				return out, InvalidAuthority
			}
			if !validAuthority(p) {
				return out, MalformedAuthority
			}
			out.Authority = string(p)
		case 9:
			n, w := Read(p)
			if w != len(p) || n < MaxControl {
				return out, MalformedPair
			}
		}
	}
	return out, r.end(MalformedPair)
}

// Track preserves binary namespace components and the binary track name.
type Track struct {
	Namespace []string
	Name      string
}

func Valid(t Track) bool {
	if len(t.Namespace) > 32 || len(t.Name) > 4096 {
		return false
	}
	n := len(t.Name)
	for _, s := range t.Namespace {
		if len(s) == 0 || len(s) > 4096-n {
			return false
		}
		n += len(s)
	}
	return true
}

func pairs(b []byte) Code { _, _, c := InspectProperties(b, false); return c }
func AppendResult(dst []byte, kind, code, count uint64, reason string) []byte {
	b := Append(append(dst[:0], make([]byte, 8)...), code)
	return wrap(str(Append(b, count), reason), kind)
}
func ParseResult(b []byte, details bool) (code, count uint64, reason string, c Code) {
	r := reader{b: b}
	code = r.num()
	count = r.num()
	p := r.field(1024)
	if !utf8.Valid(p) {
		r.bad(InvalidField)
	}
	if details && r.err == 0 {
		_, c := ParseFailure(b, false, false)
		r.bad(c)
		r.n = len(b)
	}
	return code, count, string(p), r.end(Malformed)
}
func AppendGoAway(uri string, ms uint64) []byte {
	return wrap(Append(str(make([]byte, 8), uri), ms), GoAway)
}
func ParseGoAway(b []byte) (string, uint64, Code) {
	r := reader{b: b}
	uri := r.field(8192)
	ms := r.num()
	return string(uri), ms, r.end(Malformed)
}
