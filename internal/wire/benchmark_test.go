// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package wire_test

import (
	"testing"

	"code.hybscloud.com/zmoq/internal/wire"
)

func BenchmarkFetchRecord(b *testing.B) {
	var buf [64]byte
	cur := wire.Cursor{Started: true, HasPriority: true, HasSubgroup: true, Priority: 128, Location: wire.Location{Group: 42, Object: 7}}
	h := wire.Record{Location: wire.Location{Group: 42, Object: 8}, Priority: 128, Size: 1200}
	b.ReportAllocs()
	for b.Loop() {
		p, c := wire.AppendRecord(buf[:0], cur, h)
		got, n, code := wire.ParseRecord(p, cur)
		if c != 0 || code != 0 || n != len(p) || got.Location != h.Location || got.Size != h.Size {
			b.Fatal(c, code, n, got)
		}
	}
}

func BenchmarkFrame(b *testing.B) {
	t := wire.Track{Namespace: []string{"live", "cam"}, Name: "audio"}
	p := wire.AppendSubscribe(nil, 1024, t, wire.Params{Priority: 128})
	b.SetBytes(int64(len(p)))
	b.ReportAllocs()
	for b.Loop() {
		if kind, _, n, c := wire.Frame(p); kind != wire.Subscribe || n != len(p) || c != 0 {
			b.Fatal(kind, n, c)
		}
	}
}

func BenchmarkObject(b *testing.B) {
	var dst [32]byte
	b.ReportAllocs()
	for b.Loop() {
		p := wire.AppendObject(dst[:0], wire.Header{ID: 0, Size: 1200}, false)
		if h, _, c := wire.ParseObject(p, false); c != 0 || h.Size != 1200 {
			b.Fatal(h, c)
		}
	}
}
