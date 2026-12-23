// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package wire_test

import (
	"bytes"
	"math"
	"reflect"
	"testing"

	"code.hybscloud.com/zmoq/internal/wire"
)

func TestParameters(t *testing.T) {
	track := wire.Track{Namespace: []string{"a", "b\x00c"}, Name: "\xff"}
	for _, p := range []wire.Params{{Priority: 128}, {Priority: 255, Descending: true}, {ObjectTimeout: 10, SubgroupTimeout: 233, Priority: 250, Descending: true}} {
		msg := wire.AppendSubscribe(nil, math.MaxUint64, track, p)
		_, body, _, c := wire.Frame(msg)
		if c != 0 {
			t.Fatal(c)
		}
		id, tr, par, c := wire.ParseSubscribe(body)
		if c != 0 || id != math.MaxUint64 || par != p || !reflect.DeepEqual(tr, track) {
			t.Fatal(id, tr, par, c)
		}
		for j := range body {
			if _, _, _, c = wire.ParseSubscribe(body[:j]); c == 0 {
				t.Fatalf("accepted prefix %x", body[:j])
			}
		}
	}
	for _, param := range [][]byte{{32}, {0x21, 6}, {0x22, 3}, {0x35, 2}, {0x11, 2}, {0x66}} {
		if _, _, _, c := wire.ParseSubscribe(append([]byte{0, 0, 1, 'v', 1}, param...)); c == 0 {
			t.Errorf("accepted %x", param)
		}
	}
}

func TestRouting(t *testing.T) {
	for _, tc := range []struct {
		path, host string
		code       wire.Code
	}{
		{"/live?room=a%20b", "example.org:443", 0},
		{"/x", "[::1]:443", 0},
		{"/%Q3", "x", wire.MalformedPath},
		{"/a b", "x", wire.MalformedPath},
		{"/a", "peer/path", wire.MalformedAuthority},
		{"/a", "name@host", wire.MalformedAuthority},
	} {
		_, b, _, _ := wire.Frame(wire.AppendSetup(nil, tc.path, tc.host))
		r, c := wire.ParseSetup(b, true)
		if c != tc.code || c == 0 && (r.Path != tc.path || r.Authority != tc.host) {
			t.Fatal(tc, c, r)
		}
	}
	b := wire.Append([]byte{9, 3}, 65535)
	if _, c := wire.ParseSetup(b, false); c != 0 {
		t.Fatal(c)
	}
	if _, c := wire.ParseSetup([]byte{9, 1, 0}, false); c != wire.MalformedPair {
		t.Fatal(c)
	}
	if _, c := wire.ParseSetup([]byte{1, 1, '/', 0, 1, '/'}, true); c == 0 {
		t.Fatal("duplicate")
	}
}

func TestTrackProperties(t *testing.T) {
	last := wire.Location{Group: 1234, Object: math.MaxUint64}
	_, b, _, _ := wire.Frame(wire.AppendOK(nil, 10, &last))
	m, c := wire.ParseOK(append(b, 14, 0x80, 245))
	if c != 0 || !m.HasLargest || m.Largest != last || m.Alias != 10 || m.Priority != 245 {
		t.Fatal(m, c)
	}
	if _, c := wire.ParseOK([]byte{0, 0, 14, 0x81, 0}); c != wire.InvalidField {
		t.Fatal(c)
	}
	if _, c := wire.ParseOK([]byte{0, 0, 1, 3, 'x'}); c != wire.MalformedPair {
		t.Fatal(c)
	}
}
func TestStatusAndProperties(t *testing.T) {
	g := wire.Subgroup{Alias: 64, Group: 440, ID: 1880, Properties: true, Priority: 255}
	p := wire.AppendGroup(nil, g)
	if got, n, c := wire.ParseGroup(p); c != 0 || got != g || n != len(p) {
		t.Fatal(got, n, c)
	}
	for _, h := range []wire.Header{{ID: 8, Size: 1, Properties: []byte{1, 2, 'a', 'b'}}, {Status: 4}, {ID: 12, Status: 3}, {}} {
		b := wire.AppendObject(nil, h, true)
		for i := range b {
			if _, n, c := wire.ParseObject(b[:i], true); c != wire.Short || n <= i {
				t.Fatal(i, n, c)
			}
		}
		got, n, c := wire.ParseObject(b, true)
		if c != 0 || n != len(b) || h.Status != got.Status || h.Size != got.Size || got.ID != h.ID || !bytes.Equal(h.Properties, got.Properties) {
			t.Fatal(got, n, c)
		}
	}
	if _, _, c := wire.ParseObject([]byte{0, 2, 2, 1, 0, 3}, true); c != wire.InvalidStatus {
		t.Fatal(c)
	}
	g, h, p, c := wire.ParseDatagram([]byte{0x2c, 3, 7, 4})
	if c != 0 || !g.DefaultPriority || g.Alias != 3 || h.ID != 0 || h.Status != 4 || len(p) > 0 {
		t.Fatal(g, h, p, c)
	}
}

func TestGoAway(t *testing.T) {
	const uri = "moqt://peer.test/live"
	_, b, _, _ := wire.Frame(wire.AppendGoAway(uri, 99))
	if s, ms, c := wire.ParseGoAway(b); s != uri || ms != 99 || c != 0 {
		t.Fatal(s, ms, c)
	}
}
