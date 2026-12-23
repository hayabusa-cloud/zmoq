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

// Accept one bounded response without announcing a largest position.
func acceptHistory(t *testing.T, src, dst *peer, start, end wire.Location) uint64 {
	t.Helper()
	control := src.id
	id := requestHistory(t, src, dst, start, end)
	src.e.Input(control, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128}}))
	src.e.End(control, nil)
	return id
}

func standaloneFetch(t *testing.T, r *relay.Relay, at wire.Location) (*peer, *peer, uint64) {
	t.Helper()
	src, dst := attach(t, r.Upstream(), false), attach(t, r.Downstream(), true)
	id := acceptHistory(t, src, dst, at, at)
	src.run()
	dst.run()
	if k := frames(t, dst, 0); len(k) != 1 || k[0] != wire.RequestOK {
		t.Fatalf("FETCH response %x", dst.b[0])
	}
	return src, dst, id
}

func relayHistory(t *testing.T, src, dst *peer, stream uint64, records ...wire.Record) {
	t.Helper()
	id := acceptHistory(t, src, dst, records[0].Location, records[len(records)-1].Location)
	sendHistory(t, src, dst, stream, id, records...)
}

func sendHistory(t *testing.T, src, dst *peer, stream, id uint64, records ...wire.Record) {
	t.Helper()
	src.e.Remote(stream, true)
	src.e.Input(stream, historyData(t, id, false, records...))
	src.e.End(stream, nil)
	src.run()
	dst.run()
}

func TestFetchBeforeSubscription(t *testing.T) {
	at := wire.Location{Group: 3, Object: 6}
	other := wire.Track{Namespace: []string{"s", "other"}, Name: liveTrack.Name}
	for _, tc := range []struct {
		name                     string
		track                    wire.Track
		reject, retire, conflict bool
	}{
		{name: "same track", track: liveTrack, conflict: true},
		{name: "different namespace", track: other},
		{name: "retry after refusal", track: liveTrack, reject: true, conflict: true},
		{name: "new generation", track: liveTrack, retire: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src, dst, id := standaloneFetch(t, r, at)
			if tc.reject || tc.retire {
				old := attach(t, r.Downstream(), true)
				old.join()
				src.run()
				if tc.reject {
					src.e.Input(4, wire.AppendFailure(wire.Failure{Code: 0x10}))
					src.e.End(4, nil)
					src.run()
				} else {
					acceptLive(src, 4, 8, nil)
					finishSource(src, 4, 0)
				}
				old.run()
			}
			live := attach(t, r.Downstream(), true)
			control := src.id
			request(t, live, 0, wire.Subscribe, wire.Message{Track: tc.track, Params: wire.Params{Priority: 128}})
			src.run()
			acceptLive(src, control, 7, nil)
			startSubgroup(t, src, 7, 0, at.Object)
			src.e.End(7, nil)
			src.run()
			live.run()
			if live.fins != 1 {
				t.Fatalf("no live object %x", live.b)
			}

			missing := wire.Record{Location: at, Marker: wire.Missing}
			sendHistory(t, src, dst, 11, id, missing)
			live.run()
			if tc.conflict {
				checkMalformedHistory(t, live, dst)
				if len(dst.b[7]) != 0 {
					t.Fatalf("forwarded gap %x", dst.b[7])
				}
			} else {
				checkHistory(t, dst, 0, false, missing)
				if malformedPublication(live) {
					t.Fatal("unrelated subscription ended")
				}
			}
		})
	}
}

func TestFetchEndDuringSubscribe(t *testing.T) {
	at := wire.Location{Group: 3, Object: 6}
	obj := wire.Record{Location: at, Priority: 128, Size: 1}
	end := wire.Record{Location: at, Marker: wire.EndGroup}
	for _, tc := range []struct {
		name             string
		pending, blocked bool
	}{
		{name: "established"},
		{name: "awaiting reply", pending: true},
		{name: "marker queued", blocked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src, dst, id := standaloneFetch(t, r, at)
			live := attach(t, r.Downstream(), true)
			join := func() {
				live.join()
				src.run()
				if !tc.pending {
					acceptLive(src, 4, 7, nil)
				}
			}
			if tc.blocked {
				dst.blocked = 7
			} else {
				join()
			}
			sendHistory(t, src, dst, 7, id, obj, end)
			if tc.blocked {
				if dst.uni != 11 || len(dst.b[7]) != 0 {
					t.Fatalf("first write %x", dst.b)
				}
				join()
				dst.blocked = 0
				dst.e.Writable(7)
				dst.run()
			}
			checkHistory(t, dst, 0, false, obj, end)
			if tc.pending {
				acceptLive(src, 4, 7, nil)
			}
			// The end applies across subgroups.
			startSubgroup(t, src, 11, 1, at.Object+1)
			src.e.End(11, nil)
			src.run()
			live.run()
			if !malformedPublication(live) || len(live.b[7]) != 0 {
				t.Fatalf("accepted object after FETCH end %x", live.b)
			}
		})
	}
}

func TestFetchEndBeforeLive(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		end, group, id, status uint64
		datagram, bad          bool
	}{
		{"past group", wire.EndGroup, 3, 7, 0, false, true},
		{"past track", wire.EndTrack, 4, 0, 0, false, true},
		{"later datagram", wire.EndGroup, 3, 7, 0, true, true},
		{"earlier group end", wire.EndGroup, 3, 6, 3, true, true},
		{"earlier track end", wire.EndTrack, 2, 7, 4, true, true},
		{"same object", wire.EndGroup, 3, 6, 0, false, false},
		{"next group", wire.EndGroup, 4, 0, 0, false, false},
		{"older group", wire.EndTrack, 2, 7, 0, false, false},
		{"matching status", wire.EndGroup, 3, 7, 3, true, false},
		{"plain FIN", 0, 3, 7, 0, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src, live := subscribedPair(t, r, zmoq.Limits{})
			dst := attach(t, r.Downstream(), true)
			at := wire.Location{Group: 3, Object: 6}
			records := []wire.Record{{Location: at, Size: 1, Priority: 128}}
			if tc.end != 0 {
				records = append(records, wire.Record{Location: at, Marker: tc.end})
			}
			relayHistory(t, src, dst, 7, records...)
			checkHistory(t, dst, 0, false, records...)

			g := wire.Subgroup{Alias: 7, Group: tc.group, Priority: 128}
			if tc.datagram {
				if tc.status == 0 {
					src.e.Datagram(wire.AppendDatagram(nil, g, tc.id, []byte{42}))
				} else {
					src.e.Datagram(wire.AppendDatagramObject(nil, g, wire.Header{ID: tc.id, Status: tc.status}))
				}
			} else {
				b := wire.AppendObject(wire.AppendGroup(nil, g), wire.Header{ID: tc.id, Size: 1}, false)
				src.e.Remote(11, true)
				src.e.Input(11, append(b, 42))
				src.e.End(11, nil)
			}
			src.run()
			live.run()
			sent := live.datagrams != 0 || len(live.b[7]) != 0
			if malformedPublication(live) != tc.bad || sent == tc.bad {
				t.Fatalf("control %x stream %x datagrams %d", live.b[0], live.b[7], live.datagrams)
			}
		})
	}
}

func TestFetchEndBeforeHistory(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		end, group, id, marker uint64
		bad                    bool
	}{
		{"later object", wire.EndGroup, 3, 7, 0, true},
		{"later group", wire.EndTrack, 4, 0, 0, true},
		{"missing final", wire.EndGroup, 3, 6, wire.Missing, true},
		{"unknown final", wire.EndTrack, 3, 6, wire.Unknown, false},
		{"matching copy", wire.EndTrack, 3, 6, 0, false},
		{"next group", wire.EndGroup, 4, 0, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src, live := subscribedPair(t, r, zmoq.Limits{})
			first := attach(t, r.Downstream(), true)
			at := wire.Location{Group: 3, Object: 6}
			obj := wire.Record{Location: at, Priority: 128, Size: 1}
			end := wire.Record{Location: at, Marker: tc.end}
			relayHistory(t, src, first, 7, obj, end)
			checkHistory(t, first, 0, false, obj, end)

			next := attach(t, r.Downstream(), true)
			rec := wire.Record{Location: wire.Location{Group: tc.group, Object: tc.id}, Marker: tc.marker}
			if tc.marker == 0 {
				rec.Priority, rec.Size = 128, 1
			}
			relayHistory(t, src, next, 11, rec)
			live.run()
			if tc.bad {
				checkMalformedHistory(t, live, next)
				if len(next.b[7]) != 0 {
					t.Fatalf("forwarded %x", next.b[7])
				}
				return
			}
			checkHistory(t, next, 0, false, rec)
		})
	}
}

func TestFetchEndAdmission(t *testing.T) {
	for _, tc := range []struct {
		name              string
		withdraw, exclude bool
	}{
		{name: "blocked"},
		{name: "withdrawn", withdraw: true},
		{name: "prior object excluded", exclude: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src, live := subscribedPair(t, r, zmoq.Limits{})
			dst := attach(t, r.Downstream(), true)
			at := wire.Location{Group: 3, Object: 6}
			obj := wire.Record{Location: at, Priority: 128, Size: 1}
			dst.ends = make(map[uint64]uint64)
			dst.blocked = 7
			relayHistory(t, src, dst, 7, obj, wire.Record{Location: at, Marker: wire.EndGroup})
			if dst.uni != 11 || len(dst.b[7]) != 0 {
				t.Fatalf("first write %x", dst.b)
			}
			if tc.withdraw {
				dst.e.Stopped(7, &zmoq.Error{Scope: "stop", Code: 1})
				dst.run()
			}

			// The object was admitted, but the marker is still queued.
			g := wire.Subgroup{Alias: 7, Group: 3, Priority: 128}
			if tc.exclude {
				src.e.Datagram(wire.AppendDatagramObject(nil, g, wire.Header{ID: 6, Status: 3}))
			} else {
				src.e.Datagram(wire.AppendDatagram(nil, g, 7, []byte{43}))
			}
			src.run()
			live.run()
			if live.datagrams != 1 || malformedPublication(live) {
				t.Fatalf("premature end %x", live.b)
			}
			dst.blocked = 0
			dst.e.Writable(7)
			dst.run()
			live.run()
			if tc.withdraw {
				if malformedPublication(live) || len(dst.b[7]) != 0 || dst.fins != 0 || dst.ends[7] != 1 {
					t.Fatalf("withdrawn %x live %x resets %v", dst.b, live.b, dst.ends)
				}
				return
			}
			checkMalformedHistory(t, live, dst)
			if want := historyData(t, 0, false, obj); !bytes.Equal(dst.b[7], want) {
				t.Fatalf("prefix %x want %x", dst.b[7], want)
			}
		})
	}
}

func TestFinalObjectEvidence(t *testing.T) {
	for _, tc := range []struct {
		name              string
		id                uint64
		flag, status, bad bool
	}{
		{"flagged datagram", 6, true, false, true},
		{"maximum ID", ^uint64(0), true, false, true},
		{"status only", 6, false, true, false},
		{"flagged status", 6, true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src, live := subscribedPair(t, r, zmoq.Limits{})
			g := wire.Subgroup{Alias: 7, Group: 3, Priority: 128, EndGroup: tc.flag}
			if tc.status {
				src.e.Remote(7, true)
				src.e.Input(7, wire.AppendObject(wire.AppendGroup(nil, g), wire.Header{ID: tc.id + 1, Status: 3}, false))
				src.e.End(7, nil)
			} else {
				src.e.Datagram(wire.AppendDatagram(nil, g, tc.id, []byte{42}))
			}
			// Move the source maximum past the location under test.
			src.e.Datagram(wire.AppendDatagram(nil, wire.Subgroup{Alias: 7, Group: 4, Priority: 128}, 0, []byte{43}))
			src.run()
			live.run()
			if live.datagrams == 0 || (len(live.b[7]) != 0) != tc.status || malformedPublication(live) {
				t.Fatalf("live %x", live.b)
			}
			dst := attach(t, r.Downstream(), true)
			gap := wire.Record{Location: wire.Location{Group: 3, Object: tc.id}, Marker: wire.Missing}
			relayHistory(t, src, dst, 11, gap)
			live.run()
			if tc.bad {
				checkMalformedHistory(t, live, dst)
				return
			}
			checkHistory(t, dst, 0, false, gap)
		})
	}
}

func TestFetchEndRetention(t *testing.T) {
	for _, tc := range []struct {
		name      string
		end       uint64
		datagrams int
	}{
		{"evict group", wire.EndGroup, 2},
		{"retain track", wire.EndTrack, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := relay.New(relay.Options{Objects: 1, Authorize: func(zmoq.Session, zmoq.Track) bool { return true }})
			if err != nil {
				t.Fatal(err)
			}
			src, live := subscribedPair(t, r, zmoq.Limits{})
			dst := attach(t, r.Downstream(), true)
			at := wire.Location{Group: 3}
			obj := wire.Record{Location: at, Priority: 128, Size: 1}
			end := wire.Record{Location: at, Marker: tc.end}
			relayHistory(t, src, dst, 7, obj, end)
			checkHistory(t, dst, 0, false, obj, end)

			// The older group takes the only group slot. A track end survives.
			g := wire.Subgroup{Alias: 7, Group: 2, Priority: 128, EndGroup: true}
			src.e.Datagram(wire.AppendDatagram(nil, g, 0, []byte{41}))
			g.Group, g.EndGroup = 3, false
			src.e.Datagram(wire.AppendDatagram(nil, g, 1, []byte{43}))
			src.run()
			live.run()
			if malformedPublication(live) != (tc.end == wire.EndTrack) || live.datagrams != tc.datagrams {
				t.Fatalf("control %x datagrams %d", live.b[0], live.datagrams)
			}
		})
	}
}
