// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package wire_test

import (
	"bytes"
	"math"
	"testing"

	"code.hybscloud.com/zmoq/internal/wire"
)

func TestIntegers(t *testing.T) {
	for i := 0; i <= 64; i++ {
		for _, v := range []uint64{uint64(1) << i, (uint64(1) << i) - 1, math.MaxUint64} {
			b := wire.Append(nil, v)
			for j := 0; j < len(b); j++ {
				if _, n := wire.Read(b[:j]); n <= j {
					t.Fatalf("accepted %x", b[:j])
				}
			}
			if w, n := wire.Read(b); w != v || n != len(b) {
				t.Fatalf("%d %x -> %d %d", v, b, w, n)
			}
		}
	}
	for _, b := range [][]byte{{0x80, 0}, {0xc0, 0, 0}, {0xff, 0, 0, 0, 0, 0, 0, 0, 0}} {
		if v, n := wire.Read(b); v != 0 || n != len(b) {
			t.Fatal(v, n)
		}
	}
}

func TestLiveExchange(t *testing.T) {
	tr := wire.Track{Namespace: []string{"s"}, Name: "v"}
	for _, v := range []struct{ got, want []byte }{
		{wire.AppendSetup(nil, "/live", "peer.test"), append([]byte{0xaf, 0, 18, 1, 5}, []byte("/live\x04\x09peer.test")...)},
		{wire.AppendSetup(nil, "", ""), []byte{0xaf, 0, 0}},
		{wire.AppendSettings(nil, "", "", wire.MaxRanges), []byte{0xaf, 0, 10, 6, 64, 1, 4, 'z', 'm', 'o', 'q', 1, 1}},
		{wire.AppendSubscribe(nil, 0, tr, wire.Params{Priority: 128}), []byte{3, 7, 0, 1, 1, 's', 1, 'v', 0}},
		{wire.AppendOK(nil, 7, nil), []byte{4, 2, 7, 0}},
		{wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{ID: 14, Present: wire.Priority, Params: wire.Params{Priority: 99}}), []byte{2, 4, 14, 1, 32, 99}},
		{wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{ID: 1, Present: wire.Pause, Params: wire.Params{Priority: 128, Paused: true}}), []byte{2, 4, 1, 1, 17, 1}},
		{wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128}}), []byte{7, 1, 0}},
		{wire.AppendResult(nil, 11, 2, 1, ""), []byte{11, 3, 2, 1, 0}},
	} {
		if !bytes.Equal(v.got, v.want) {
			t.Fatalf("%x want %x", v.got, v.want)
		}
		for i := range v.want {
			if _, _, n, c := wire.Frame(v.want[:i]); c != wire.Short || n <= i {
				t.Fatal(i, n, c)
			}
		}
		if _, _, n, c := wire.Frame(v.want); n != len(v.want) || c != 0 {
			t.Fatal(n, c)
		}
	}
	g := wire.Subgroup{Alias: 7, Group: 1, Priority: 128, First: true, EndGroup: true}
	b := wire.AppendGroup(nil, g)
	if !bytes.Equal(b, []byte{0x58, 7, 1, 128}) {
		t.Fatalf("%x", b)
	}
	for i := range b {
		if _, n, c := wire.ParseGroup(b[:i]); c != wire.Short || n <= i {
			t.Fatal(i, n, c)
		}
	}
	if v, n, c := wire.ParseGroup(b); v != g || n != 4 || c != 0 {
		t.Fatal(v, n, c)
	}
	b = wire.AppendObject(b, wire.Header{Size: 3}, false)
	if !bytes.Equal(b[4:], []byte{0, 3}) {
		t.Fatal(b)
	}
}

func TestMalformed(t *testing.T) {
	if _, _, _, c := wire.Frame(wire.Append([]byte{3}, 65536)); c != wire.TooLong {
		t.Fatal(c)
	}
	if _, _, _, c := wire.ParseSubscribe([]byte{0, 1, 0, 0, 0}); c != wire.InvalidNamespace {
		t.Fatal(c)
	}
	if _, c := wire.ParseSetup([]byte{1, 1, '/'}, false); c != wire.InvalidPath {
		t.Fatal(c)
	}
	if _, _, c := wire.ParseGroup([]byte{0x16}); c != wire.InvalidStream {
		t.Fatal(c)
	}
	if _, _, c := wire.ParseObject([]byte{0, 0, 1}, false); c != wire.InvalidStatus {
		t.Fatal(c)
	}
	if _, _, _, c := wire.ParseDatagram([]byte{0x22}); c != wire.InvalidStream {
		t.Fatal(c)
	}
}

func FuzzWire(f *testing.F) {
	f.Add([]byte{0x58, 7, 1, 128, 0, 3, 'a', 'b', 'c'})
	f.Add([]byte{0xff, 0, 0, 0, 0, 0, 0, 0, 0})
	f.Fuzz(func(t *testing.T, p []byte) {
		wire.Frame(p)
		wire.ParseGroup(p)
		wire.ParseObject(p, true)
		wire.ParseDatagram(p)
		wire.ParseSetup(p, true)
		wire.ParseSubscribe(p)
		wire.ParseOK(p)
		wire.ParseResult(p, true)
		wire.ParseMessage(wire.Publish, 0, p)
		wire.ParseMessage(wire.RequestUpdate, wire.Subscribe, p)
		wire.ParseRecord(p, wire.Cursor{})
		wire.ParseRecord(p, wire.Cursor{Started: true, HasPriority: true, HasSubgroup: true, Descending: true})
		wire.InspectProperties(p, true)
	})
}
