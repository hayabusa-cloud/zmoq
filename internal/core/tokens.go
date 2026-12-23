// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package core

import "code.hybscloud.com/zmoq/internal/wire"

// resolve applies alias mutations in stream order, even when the application
// later rejects the request. Setup can arrive before the cache limit is known.
func (e *Engine) resolve(tokens []Token, setup bool) ([]Token, wire.Code) {
	out := tokens[:0]
	for _, t := range tokens {
		mode, id := t.Reference()
		if setup && e.open.Server && (mode == 0 || mode == 2) {
			return nil, wire.RoleViolation
		}
		switch mode {
		case 0, 2:
			v, ok := e.tokens[id]
			if !ok {
				return nil, 0x17
			}
			if mode == 0 {
				delete(e.tokens, id)
				e.tokenBytes -= 16 + uint64(len(v.Value))
				continue
			}
			t = v
		case 1:
			t = Token{Type: t.Type, Value: t.Value}
			if _, ok := e.tokens[id]; ok {
				return nil, 0x14
			}
			size := uint64(len(t.Value)) + 16
			if size > e.l.TokenBytes-e.tokenBytes {
				if !setup {
					return nil, 0x13
				}
			} else {
				if e.tokens == nil {
					e.tokens = make(map[uint64]Token)
				}
				e.tokens[id] = t
				e.tokenBytes += size
			}
		}
		out = append(out, t)
	}
	clear(tokens[len(out):])
	return out, 0
}
