// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package relay_test

import (
	"bytes"
	"testing"

	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/wire"
	"code.hybscloud.com/zmoq/relay"
)

func subscribedPair(t *testing.T, r *relay.Relay, limits zmoq.Limits) (*peer, *peer) {
	t.Helper()
	src := attach(t, r.Upstream(), false)
	dst := attachWithLimits(t, r.Downstream(), true, limits)
	dst.join()
	src.run()
	acceptLive(src, 0, 7, nil)
	dst.run()
	return src, dst
}

func TestOverlappingSubgroup(t *testing.T) {
	for _, tc := range []struct {
		name                                string
		replica, held, properties, earlyFIN bool
	}{
		{name: "gap"},
		{name: "new properties", properties: true},
		{name: "loan", held: true},
		{name: "replicated loan", replica: true, held: true},
		{name: "replacement FIN before reset", earlyFIN: true},
		{name: "replicated FIN before reset", replica: true, earlyFIN: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			build := broker
			if tc.replica {
				build = replicas
			}
			src, dst := subscribedPair(t, build(t), zmoq.Limits{Subgroups: 1})
			if tc.held {
				dst.hold = 7
			}
			g := wire.Subgroup{Group: 3, Alias: 7, Priority: 128, First: true}
			src.e.Remote(7, true)
			src.e.Input(7, append(wire.AppendObject(wire.AppendGroup(nil, g), wire.Header{ID: 1, Size: 1}, false), 41))
			dst.run()
			first := bytes.Clone(dst.b[7])
			if len(first) == 0 {
				t.Fatal("missing first header")
			}

			// The new input arrives ahead of the old stream's reset.
			g.First, g.Properties = false, tc.properties
			h := wire.Header{ID: 4, Size: 1}
			if tc.properties {
				h.ID = 2 // consecutive, but the old stream cannot encode properties
				h.Properties = []byte{11, 2, 16, 1}
			}
			src.e.Remote(11, true)
			src.e.Input(11, append(wire.AppendObject(wire.AppendGroup(nil, g), h, g.Properties), 44))
			if tc.earlyFIN {
				src.e.End(11, nil)
			}
			dst.run()
			src.e.End(7, zmoq.ErrCanceled)
			if !tc.earlyFIN {
				src.e.End(11, nil)
			}
			src.run()
			dst.run()
			if tc.held {
				if !bytes.Equal(dst.loan, []byte{41}) || len(dst.b[11]) != 0 {
					t.Fatalf("loan %x replacement %x", dst.loan, dst.b[11])
				}
				dst.e.Written(7, 1, nil)
				dst.run()
			}
			g.Alias, g.Properties = 0, tc.replica || tc.properties
			want := append(wire.AppendObject(wire.AppendGroup(nil, g), h, g.Properties), 44)
			if !bytes.Equal(dst.b[7], first) || !bytes.Equal(dst.b[11], want) || len(frames(t, dst, 0)) != 1 {
				t.Fatalf("old %x replacement %x want %x control %x", dst.b[7], dst.b[11], want, dst.b[0])
			}
		})
	}
}

func TestEmptySubgroupReset(t *testing.T) {
	src, dst := forwarding(t, zmoq.Limits{}, 0)
	src.e.Remote(7, true)
	src.e.Input(7, []byte{16, 7, 2, 128, 0, 1, 42})
	dst.run()
	src.e.Remote(11, true)
	src.e.Input(11, []byte{16, 7, 2, 128})
	src.e.End(11, zmoq.ErrCanceled)
	src.e.Input(7, []byte{1, 1, 44})
	src.e.End(7, nil)
	src.run()
	dst.run()
	if dst.resets != 0 || dst.fins != 1 || !bytes.HasSuffix(dst.b[7], []byte{42, 1, 1, 44}) {
		t.Fatalf("data %x resets %d FINs %d", dst.b, dst.resets, dst.fins)
	}
}

func requestHistory(t *testing.T, src, dst *peer, start, end wire.Location) uint64 {
	t.Helper()
	stream := src.id
	p := wire.Params{Priority: 128, Filter: wire.Filter{Mode: zmoq.Between, Start: start, End: end}}
	request(t, dst, 0, wire.Fetch, wire.Message{Track: liveTrack, Params: p})
	src.run()
	k, b, _, c := wire.Frame(src.b[stream])
	m, code := wire.ParseMessage(k, 0, b)
	if c != 0 || code != 0 || k != wire.Fetch || m.Params.Filter != p.Filter {
		t.Fatalf("upstream request %x", src.b[stream])
	}
	return m.ID
}

func TestFetchReplicaEvidence(t *testing.T) {
	at := wire.Location{Group: 3, Object: 1}
	next := wire.Location{Group: 4}
	props := []byte{11, 2, 16, 1}
	for _, tc := range []struct {
		name string
		bad  bool
	}{
		{"same", false}, {"mutable", false}, {"unknown", false},
		{"payload", true}, {"immutable", true}, {"mode", true}, {"priority", true}, {"subgroup", true},
		{"missing", true}, {"implicit", true}, {"short missing", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := replicas(t)
			src, live := subscribedPair(t, r, zmoq.Limits{})
			dst := attach(t, r.Downstream(), true)
			g := wire.Subgroup{Alias: 7, Group: 3, Priority: 128, First: true, Properties: true}
			h := wire.Header{ID: 1, Size: 1, Properties: props}
			src.e.Remote(7, true)
			src.e.Input(7, append(wire.AppendObject(wire.AppendGroup(nil, g), h, true), 42))
			src.e.End(7, nil)
			sendGroup(src, 11, 7, 4, 42)
			live.run()
			if live.fins != 2 {
				t.Fatal("missing live objects")
			}
			rec := wire.Record{Location: at, Priority: 128, Size: 1, Properties: props}
			switch tc.name {
			case "mutable":
				rec.Properties = []byte{1, 1, 109, 7, 0, 3, 2, 16, 1, 1, 1}
			case "immutable":
				rec.Properties = []byte{11, 2, 16, 2}
			case "mode":
				rec.Datagram = true
			case "priority":
				rec.Priority++
			case "subgroup":
				rec.Subgroup++
			case "missing", "short missing":
				rec = wire.Record{Location: at, Marker: wire.Missing}
			case "unknown":
				rec = wire.Record{Location: at, Marker: wire.Unknown}
			}
			records := []wire.Record{rec, {Location: next, Priority: 128, Size: 1}}
			if tc.name == "implicit" {
				records = records[1:]
			}
			if tc.name == "short missing" {
				records = records[:1]
			}
			id := requestHistory(t, src, dst, at, records[len(records)-1].Location)
			raw := historyData(t, id, false, records...)
			if tc.name == "payload" {
				raw[len(historyData(t, id, false, rec))-1] = 43
			}
			// Provisional records must be checked when the response is accepted.
			src.e.Remote(15, true)
			src.e.Input(15, raw)
			src.e.End(15, nil)
			src.e.Input(4, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128}}))
			src.e.End(4, nil)
			src.run()
			dst.run()
			live.run()
			if tc.bad {
				checkMalformedHistory(t, live, dst)
				if len(dst.b[7]) != 0 {
					t.Fatalf("forwarded conflicting data %x", dst.b[7])
				}
				return
			}
			checkHistory(t, dst, 0, false, records...)
			if len(frames(t, live, 0)) != 1 {
				t.Fatal("matching history closed the publication")
			}
		})
	}
}

func TestFetchPreservesLiveWindow(t *testing.T) {
	r, err := relay.New(relay.Options{
		Publishers: 2, Objects: 1,
		Authorize: func(zmoq.Session, zmoq.Track) bool { return true },
	})
	if err != nil {
		t.Fatal(err)
	}
	src, live := subscribedPair(t, r, zmoq.Limits{})
	dst := attach(t, r.Downstream(), true)
	g := wire.Subgroup{Group: 3, Alias: 7, Priority: 128}
	packet := wire.AppendDatagram(nil, g, 1, []byte{42})
	src.e.Datagram(packet)
	live.run()

	// A historical object outside the one-slot window must not displace
	// the live entry. Its first live delivery must still reach the consumer.
	at := wire.Location{Group: 2}
	id := requestHistory(t, src, dst, at, at)
	rec := wire.Record{Location: at, Datagram: true, Priority: 128, Size: 1}
	src.e.Input(4, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128}}))
	src.e.End(4, nil)
	src.e.Remote(7, true)
	src.e.Input(7, historyData(t, id, false, rec))
	src.e.End(7, nil)
	src.run()
	dst.run()
	checkHistory(t, dst, 0, false, rec)

	src.e.Datagram(packet)
	if live.datagrams != 1 {
		t.Fatal("FETCH evicted the live entry")
	}
	g.Group = 2
	src.e.Datagram(wire.AppendDatagram(nil, g, 0, []byte{42}))
	if live.datagrams != 2 {
		t.Fatal("FETCH suppressed a live delivery")
	}
}

func TestLiveExclusions(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		status                uint64
		datagram, flag, reset bool
		group, id             uint64
		bad                   bool
	}{
		{"group", 3, false, false, false, 3, 2, true},
		{"group datagram", 3, true, false, false, 3, 4, true},
		{"track", 4, false, false, false, 4, 0, true},
		{"track datagram", 4, true, false, false, 4, 0, true},
		{"flagged FIN", 0, false, true, false, 3, 4, true},
		{"flagged datagram", 0, true, true, false, 3, 4, true},
		{"reset", 0, false, true, true, 3, 4, false},
		{"next group", 3, false, false, false, 4, 0, false},
		{"earlier", 4, true, false, false, 3, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := subscribedPair(t, broker(t), zmoq.Limits{})
			g := wire.Subgroup{Alias: 7, Group: 3, First: true, Priority: 128, EndGroup: tc.flag}
			if tc.datagram {
				src.e.Datagram(wire.AppendDatagram(nil, g, 1, []byte{42}))
				if tc.status != 0 {
					src.e.Datagram(wire.AppendDatagramObject(nil, g, wire.Header{ID: 2, Status: tc.status}))
				}
			} else {
				b := append(wire.AppendObject(wire.AppendGroup(nil, g), wire.Header{ID: 1, Size: 1}, false), 42)
				if tc.status != 0 {
					b = wire.AppendObject(b, wire.Header{Status: tc.status}, false)
				}
				src.e.Remote(7, true)
				src.e.Input(7, b)
				dst.run()
				var err error
				if tc.reset {
					err = zmoq.ErrCanceled
				}
				src.e.End(7, err)
			}
			src.run()
			dst.run()
			n := dst.datagrams
			g.Group, g.ID, g.EndGroup = tc.group, 1, false
			if tc.datagram {
				src.e.Datagram(wire.AppendDatagram(nil, g, tc.id, []byte{43}))
			} else {
				src.e.Remote(11, true)
				src.e.Input(11, append(wire.AppendObject(wire.AppendGroup(nil, g), wire.Header{ID: tc.id, Size: 1}, false), 43))
				src.e.End(11, nil)
			}
			src.run()
			dst.run()
			sent := dst.datagrams > n || bytes.HasSuffix(dst.b[11], []byte{43})
			if sent == tc.bad || malformedPublication(dst) != tc.bad {
				t.Fatalf("control %x data %x datagrams %d", dst.b[0], dst.b[11], dst.datagrams)
			}
		})
	}
}

func TestDelayedLiveEnd(t *testing.T) {
	for _, tc := range []struct {
		name         string
		status       uint64
		advance, bad bool
	}{
		{"current position", 3, false, true},
		{"older retained position", 3, true, true},
		{"track end", 4, true, true},
		{"earlier object", 3, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := subscribedPair(t, replicas(t), zmoq.Limits{})
			g := wire.Subgroup{Alias: 7, Group: 3, Priority: 128}
			src.e.Datagram(wire.AppendDatagram(nil, g, 4, []byte{42}))
			if tc.advance {
				next := g
				next.Group++
				src.e.Datagram(wire.AppendDatagram(nil, next, 0, []byte{43}))
			}
			id := uint64(2)
			if !tc.bad {
				id = 5
			}
			before := dst.datagrams
			src.e.Datagram(wire.AppendDatagramObject(nil, g, wire.Header{ID: id, Status: tc.status}))
			src.run()
			dst.run()
			if malformedPublication(dst) != tc.bad || (dst.datagrams == before) != tc.bad {
				t.Fatalf("control %x datagrams %d to %d", dst.b[0], before, dst.datagrams)
			}
		})
	}
}

func malformedPublication(p *peer) bool {
	_, _, n, _ := wire.Frame(p.b[0])
	k, b, _, c := wire.Frame(p.b[0][n:])
	return c == 0 && k == wire.PublishDone && len(b) != 0 && b[0] == 0x12
}

func TestFetchReportedEnd(t *testing.T) {
	for _, reported := range []bool{true, false} {
		name := "cap only"
		if reported {
			name = "reported"
		}
		t.Run(name, func(t *testing.T) {
			r := broker(t)
			src, live := subscribedPair(t, r, zmoq.Limits{})
			dst := attach(t, r.Downstream(), true)
			g := wire.Subgroup{Alias: 7, Group: 3, Priority: 128}
			src.e.Datagram(wire.AppendDatagramObject(nil, g, wire.Header{ID: 2, Status: 3}))
			end := wire.Location{Group: 3, Object: 4}
			id := requestHistory(t, src, dst, wire.Location{Group: 3}, end)
			reply := wire.Params{Priority: 128}
			if reported {
				reply.Largest = &end
			}
			rec := wire.Record{Location: end, Marker: wire.Unknown}
			src.e.Remote(7, true)
			src.e.Input(7, historyData(t, id, false, rec))
			src.e.End(7, nil)
			src.e.Input(4, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: reply}))
			src.e.End(4, nil)
			src.run()
			dst.run()
			live.run()
			if !reported {
				checkHistory(t, dst, 0, false, rec)
				if malformedPublication(live) {
					t.Fatal("cap established a position")
				}
				return
			}
			k, b, _, c := wire.Frame(dst.b[0])
			why, code := wire.ParseFailure(b, false, false)
			if c != 0 || k != wire.RequestError || code != 0 || why.Code != 0x12 || len(dst.b[7]) != 0 || !malformedPublication(live) {
				t.Fatalf("impossible position live %x response %x data %x", live.b[0], dst.b[0], dst.b[7])
			}
		})
	}
}
