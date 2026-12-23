// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package relay_test

import (
	"bytes"
	"testing"

	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/wire"
)

func TestImmediateFetchBounds(t *testing.T) {
	for _, tc := range []struct {
		name       string
		start, end uint64
		filter     wire.Filter
		covered    bool
	}{
		{"explicit", 3, 15, wire.Filter{Mode: zmoq.Between, Start: wire.Location{Group: 5}, End: wire.Location{Group: 10}}, true},
		{"implicit", 3, 15, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 5}}, true},
		{"entire track", 0, 10, wire.Filter{}, true},
		{"late start", 6, 15, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 5}}, false},
		{"early end", 3, 9, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 5}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src, dst := attach(t, r.Handler(), true), attach(t, r.Handler(), true)
			have := wire.Filter{Mode: zmoq.ThroughGroup, Start: wire.Location{Group: tc.start}, End: wire.Location{Group: tc.end}}
			last := wire.Location{Group: 10}
			request(t, dst, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Rendezvous: 30000, Filter: have}})
			request(t, src, 0, wire.Publish, wire.Message{Track: liveTrack, Alias: 7, Params: wire.Params{Priority: 128, Filter: have, Largest: &last}})
			dst.run()
			checkPosition(t, dst.b[0], wire.Subscribe, 10)
			// The source has not acknowledged widening its live interval.
			request(t, dst, 4, wire.Fetch, wire.Message{ID: 2, Track: liveTrack, Params: wire.Params{Priority: 128, Immediate: true, Filter: tc.filter}})
			src.run()
			if len(src.b[1]) != 0 {
				t.Fatal("immediate fetch opened an upstream request")
			}
			if !tc.covered {
				if k, _, _, c := wire.Frame(dst.b[4]); c != 0 || k != wire.RequestError {
					t.Fatalf("accepted uncovered range: %x", dst.b[4])
				}
				return
			}
			checkPosition(t, dst.b[4], wire.Fetch, 10)
			checkHistory(t, dst, 2, false, wire.Record{Marker: wire.TimedOut, Location: last})
		})
	}
}

func TestHistoryChoosesCurrentSource(t *testing.T) {
	r := replicas(t)
	lag, current := attach(t, r.Handler(), true), attach(t, r.Handler(), true)
	live, dst := attach(t, r.Handler(), true), attach(t, r.Handler(), true)
	announce(t, lag)
	live.join()
	lag.run()
	acceptLive(lag, 1, 8, &wire.Location{Group: 1})
	request(t, current, 0, wire.Publish, wire.Message{Track: liveTrack, Alias: 7, Params: wire.Params{Priority: 128}})
	sendGroup(current, 6, 7, 10, 42)
	request(t, dst, 0, wire.Fetch, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128}})
	lag.run()
	current.run()
	if k, _, _, c := wire.Frame(current.b[1]); c != 0 || k != wire.Fetch || len(lag.b[5]) != 0 {
		t.Fatalf("current publisher got %x, older namespace publisher got %x", current.b[1], lag.b[5])
	}
}

func TestShortHistory(t *testing.T) {
	last := wire.Location{Group: 3, Object: 1}
	far := wire.Location{Group: 10}
	adjacent := wire.Location{Group: 4}
	first := wire.Record{Location: last, Priority: 128, Size: 1}
	older := wire.Record{Location: wire.Location{Group: 2}, Priority: 128, Size: 1}
	boundary := wire.Record{Location: last, Marker: wire.EndGroup}
	newer := wire.Record{Location: wire.Location{Group: 4, Object: ^uint64(0)}, Marker: wire.Unknown}
	tail := wire.Record{Location: wire.Location{Group: 3, Object: ^uint64(0)}, Marker: wire.Unknown}
	suffix := wire.Record{Location: far, Marker: wire.Unknown}
	stop := wire.Record{Location: last, Marker: wire.EndTrack}
	limit := wire.Location{Group: 3, Object: 6}
	overrun := wire.Record{Location: limit, Marker: wire.Missing}
	for _, tc := range []struct {
		name                    string
		fill, descending, early bool
		end                     wire.Location
		input, want             []wire.Record
		withdraw                *wire.Location // position of the publisher leaving before FETCH_OK
	}{
		{"fill", true, false, false, far, []wire.Record{first}, []wire.Record{first, suffix}, nil},
		{"marker past source end", false, false, true, limit, []wire.Record{first, overrun}, nil, nil},
		{"descending fill past source end", true, true, false, limit, []wire.Record{first, overrun}, nil, nil},
		{"object past source end", false, false, false, limit, []wire.Record{first, {Location: limit, Priority: 128, Size: 1}}, nil, nil},
		{"empty prefix before fill extension", true, false, false, far, nil, nil, nil},
		{"descending fill", true, true, true, far, []wire.Record{first, older}, []wire.Record{newer, first, tail, older}, nil},
		{"skipped prefix before older group", true, true, false, far, []wire.Record{older}, nil, nil},
		{"fetch", false, false, true, far, []wire.Record{first}, []wire.Record{first, suffix}, nil},
		{"descending fetch", false, true, false, adjacent, []wire.Record{first}, []wire.Record{{Location: adjacent, Marker: wire.Unknown}, first, tail}, nil},
		{"closed group", false, true, true, far, []wire.Record{first, boundary, older}, []wire.Record{newer, first, boundary, older}, nil},
		{"conflicting track end", true, false, false, far, []wire.Record{first, stop}, nil, nil},
		{"conflicting group end", true, true, true, limit, []wire.Record{first, boundary}, nil, nil},
		{"withdrawn evidence", true, false, false, limit, []wire.Record{first, boundary}, nil, &limit},
		{"complete range before known object", true, false, false, last, []wire.Record{first, boundary}, nil, &limit},
		{"complete range before known group", true, false, false, last, []wire.Record{first, stop}, nil, &far},
		{"complete group before later group", true, false, false, last, []wire.Record{first, boundary}, []wire.Record{first, boundary}, &far},
		{"filter cap only", true, false, false, limit, []wire.Record{first, boundary}, []wire.Record{first, boundary}, &far},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := replicas(t)
			src, other := attach(t, r.Handler(), true), attach(t, r.Handler(), true)
			live, dst := attach(t, r.Handler(), true), attach(t, r.Handler(), true)
			announce(t, src)
			live.join()
			src.run()
			acceptLive(src, 1, 8, &last)
			live.run()
			end := tc.end
			announced := end
			if tc.withdraw != nil {
				announced = *tc.withdraw
			}
			kind := uint64(wire.Fetch)
			history := wire.Params{Priority: 128, Descending: tc.descending, Filter: wire.Filter{Mode: zmoq.Between, Start: wire.Location{Group: 1}, End: end}}
			q := wire.Message{Track: liveTrack, Params: history}
			if tc.fill {
				// This publisher covers Next but cannot supply history from group 1.
				request(t, other, 0, wire.Publish, wire.Message{Track: liveTrack, Alias: 7, Params: wire.Params{
					Priority: 128, Filter: wire.Filter{Mode: zmoq.From, Start: end}, Largest: &announced,
				}})
				kind = wire.Subscribe
				q.Params = wire.Params{Priority: 128, Filter: wire.Filter{Mode: zmoq.Next}, Fill: &history}
			}
			request(t, dst, 0, kind, q)
			src.run()
			k, body, _, c := wire.Frame(src.b[5])
			m, code := wire.ParseMessage(k, 0, body)
			if c != 0 || code != 0 || k != wire.Fetch || m.Params.Filter != history.Filter || m.Params.Descending != tc.descending {
				t.Fatalf("unexpected history request %x", src.b[5])
			}
			if tc.withdraw != nil {
				k, b, _, c := wire.Frame(dst.b[0])
				sub, code := wire.ParseMessage(k, wire.Subscribe, b)
				if c != 0 || k != wire.SubscribeOK || code != 0 || sub.Params.Largest == nil || *sub.Params.Largest != announced {
					t.Fatalf("wrong advertised position %x", dst.b[0])
				}
				finishSource(other, 0, 0)
			} else if !tc.fill {
				// The relay learns about a later object while FETCH_OK is in flight.
				request(t, other, 0, wire.Publish, wire.Message{Track: liveTrack, Alias: 7, Params: wire.Params{Priority: 128, Largest: &end}})
			}
			reply := func() {
				src.e.Input(5, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128, Largest: &last}}))
				src.e.End(5, nil)
			}
			if !tc.early {
				reply()
			}
			raw := historyData(t, m.ID, tc.descending, tc.input...)
			src.e.Remote(6, true)
			src.e.Input(6, raw)
			src.e.End(6, nil)
			if tc.early {
				dst.blocked = 7
				reply()
			}
			src.run()
			if tc.early {
				dst.run()
				if len(dst.b[7]) != 0 || dst.fins != 0 || dst.resets != 0 {
					t.Fatal("history advanced while blocked")
				}
				// The accepted endpoint must survive the other publisher's departure.
				finishSource(other, 0, 0)
				dst.blocked = 0
				dst.e.Writable(7)
			}
			for range 3 {
				dst.run()
			}
			if tc.want == nil {
				live.run()
				checkMalformedHistory(t, live, dst)
				return
			}
			checkPosition(t, dst.b[0], kind, announced.Group)
			checkHistory(t, dst, 0, tc.descending, tc.want...)
		})
	}
}

func TestFetchEvidence(t *testing.T) {
	object := func(group, id uint64) wire.Record {
		return wire.Record{Location: wire.Location{Group: group, Object: id}, Priority: 128, Size: 1}
	}
	first, live, later := object(3, 1), object(3, 6), object(3, 8)
	later.Subgroup = 1 // The live FIN ends subgroup 0 at object 6.
	older, newer := object(2, 1), object(4, 0)
	group := wire.Record{Location: first.Location, Marker: wire.EndGroup}
	unknown := wire.Record{Location: live.Location, Marker: wire.Unknown}
	missing := wire.Record{Location: live.Location, Marker: wire.Missing}
	before := wire.Record{Location: object(3, 5).Location, Marker: wire.Missing}
	for _, tc := range []struct {
		name                                      string
		end                                       wire.Location
		omit, filtered, descending, contradiction bool
		records                                   []wire.Record
	}{
		{"group before live object", first.Location, true, false, false, true, []wire.Record{first, group}},
		{"track before live group", older.Location, true, false, false, true, []wire.Record{older, {Location: older.Location, Marker: wire.EndTrack}}},
		{"earlier group", older.Location, true, false, false, false, []wire.Record{older, {Location: older.Location, Marker: wire.EndGroup}}},
		{"omitted position above live", later.Location, true, false, false, false, []wire.Record{live, later}},
		{"missing live object", live.Location, false, false, false, true, []wire.Record{first, missing}},
		{"missing with filter", live.Location, false, true, false, true, []wire.Record{first, missing}},
		{"unmarked tail", live.Location, false, false, false, true, []wire.Record{first}},
		{"filtered tail", live.Location, false, true, false, false, []wire.Record{first}},
		{"unknown", live.Location, false, false, false, false, []wire.Record{first, unknown}},
		{"missing before live object", live.Location, false, false, false, false, []wire.Record{before, live}},
		{"skipped live object", later.Location, false, false, false, true, []wire.Record{first, later}},
		{"missing past live object", later.Location, true, false, false, true, []wire.Record{first, {Location: later.Location, Marker: wire.Missing}}},
		{"descending gap", newer.Location, false, false, true, true, []wire.Record{newer, first, older}},
		{"track ends after descending past live", later.Location, true, false, true, true, []wire.Record{live, older, {Location: older.Location, Marker: wire.EndTrack}}},
		{"track ends at newest group", newer.Location, false, false, true, false, []wire.Record{newer, {Location: newer.Location, Marker: wire.EndTrack}, live}},
		{"descending coverage", newer.Location, false, false, true, false, []wire.Record{newer, first, live, older}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src := attachWithSetup(t, r.Upstream(), false, zmoq.Limits{}, wire.Settings(nil, "", "", wire.MaxRanges, 0, nil))
			sub := attach(t, r.Downstream(), true)
			sub.join()
			src.run()
			acceptLive(src, 0, 7, nil)
			raw := wire.AppendGroup(nil, wire.Subgroup{Group: live.Group, Alias: 7, Priority: 128, First: true})
			raw = wire.AppendObject(raw, wire.Header{ID: live.Object, Size: 1}, false)
			src.e.Remote(7, true)
			src.e.Input(7, append(raw, 42))
			src.e.End(7, nil)
			src.run()
			sub.run()
			if b := sub.b[7]; len(b) == 0 || b[len(b)-1] != 42 {
				t.Fatalf("no live object %x", b)
			}

			dst := attach(t, r.Downstream(), true)
			params := wire.Params{Priority: 128, Filter: wire.Filter{Mode: zmoq.Between, End: tc.end}, Descending: tc.descending}
			if tc.filtered {
				params.Filters = &wire.Filters{{Kind: zmoq.FilterObject, Ranges: []wire.Range{{Start: 1, End: 5}}}}
			}
			request(t, dst, 0, wire.Fetch, wire.Message{Track: liveTrack, Params: params})
			src.run()
			k, b, _, c := wire.Frame(src.b[4])
			m, code := wire.ParseMessage(k, 0, b)
			if c != 0 || code != 0 || k != wire.Fetch || (m.Params.Filters != nil) != tc.filtered {
				t.Fatalf("upstream request %x", src.b[4])
			}
			// The entire response waits for acceptance, then its first write blocks.
			src.e.Remote(11, true)
			src.e.Input(11, historyData(t, m.ID, tc.descending, tc.records...))
			src.e.End(11, nil)
			reply := wire.Params{Priority: 128}
			if !tc.omit {
				reply.Largest = &tc.end
			}
			dst.blocked = 7
			src.e.Input(4, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: reply}))
			src.e.End(4, nil)
			src.run()
			dst.run()
			k, b, _, c = wire.Frame(dst.b[0])
			ok, code := wire.ParseMessage(k, wire.Fetch, b)
			if c != 0 || code != 0 || k != wire.RequestOK || (ok.Params.Largest == nil) != tc.omit || !tc.omit && *ok.Params.Largest != tc.end {
				t.Fatalf("downstream reply %x", dst.b[0])
			}
			dst.blocked = 0
			dst.e.Writable(7)
			for range 2 {
				dst.run()
			}
			sub.run()
			if tc.contradiction {
				checkMalformedHistory(t, sub, dst)
				return
			}
			checkHistory(t, dst, 0, tc.descending, tc.records...)
		})
	}
}

func TestFetchBoundaries(t *testing.T) {
	first := wire.Record{Location: wire.Location{Group: 3, Object: 1}, Priority: 128, Size: 1}
	live := wire.Record{Location: wire.Location{Group: 3, Object: 6}, Priority: 128, Size: 1}
	next := wire.Record{Location: wire.Location{Group: 4}, Priority: 128, Size: 1}
	last := wire.Record{Location: wire.Location{Group: 5}, Priority: 128, Size: 1}
	group := wire.Record{Location: first.Location, Marker: wire.EndGroup}
	stop := wire.Record{Location: first.Location, Marker: wire.EndTrack}
	capAt := wire.Location{Group: 3, Object: 8}
	missing := wire.Record{Location: capAt, Marker: wire.Missing}
	unknown := wire.Record{Location: capAt, Marker: wire.Unknown}
	for _, tc := range []struct {
		name                           string
		end                            wire.Location
		report                         *wire.Location
		replica, descending, malformed bool
		records                        []wire.Record
	}{
		{"replica group end", first.Location, nil, true, false, true, []wire.Record{first, group}},
		{"replica missing", capAt, nil, true, false, true, []wire.Record{first, missing}},
		{"replica implicit gap", capAt, nil, true, false, true, []wire.Record{first}},
		{"replica unknown", capAt, nil, true, false, false, []wire.Record{first, unknown}},
		{"replica cap only", first.Location, nil, true, false, false, []wire.Record{first}},
		{"three positions", last.Location, &last.Location, true, false, false, []wire.Record{first, live, next, last}},
		{"three positions descending", last.Location, &last.Location, true, true, false, []wire.Record{last, next, first, live}},
		{"skipped replica", last.Location, &last.Location, true, true, true, []wire.Record{last, first, live}},
		{"older track end", next.Location, nil, false, true, true, []wire.Record{next, first, stop}},
		{"older group end", next.Location, nil, false, true, false, []wire.Record{next, first, group}},
		{"track end before older group", next.Location, &next.Location, false, true, false, []wire.Record{next, {Location: next.Location, Marker: wire.EndTrack}, first, group}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := replicas(t)
			src, other := attach(t, r.Handler(), true), attach(t, r.Handler(), true)
			sub, dst := attach(t, r.Handler(), true), attach(t, r.Handler(), true)
			announce(t, src)
			sub.join()
			src.run()
			acceptLive(src, 1, 8, nil)
			sub.run()
			stream := uint64(6)
			if tc.replica {
				raw := wire.AppendGroup(nil, wire.Subgroup{Group: live.Group, Alias: 8, First: true, Priority: 128})
				raw = wire.AppendObject(raw, wire.Header{ID: live.Object, Size: 1}, false)
				src.e.Remote(stream, true)
				src.e.Input(stream, append(raw, 42))
				src.e.End(stream, nil)
				src.run()
				sub.run()
				if b := sub.b[7]; len(b) == 0 || b[len(b)-1] != 42 {
					t.Fatalf("missing live object %x", b)
				}
				stream += 4
			}

			params := wire.Params{Priority: 128, Descending: tc.descending, Filter: wire.Filter{Mode: zmoq.Between, Start: first.Location, End: tc.end}}
			request(t, dst, 0, wire.Fetch, wire.Message{Track: liveTrack, Params: params})
			src.run()
			k, b, _, c := wire.Frame(src.b[5])
			m, code := wire.ParseMessage(k, 0, b)
			if c != 0 || code != 0 || k != wire.Fetch || m.Params.Filter != params.Filter || m.Params.Descending != tc.descending {
				t.Fatalf("upstream request %x", src.b[5])
			}
			if tc.replica {
				// A newer publisher joins after the original one received the FETCH.
				request(t, other, 0, wire.Publish, wire.Message{Track: liveTrack, Alias: 7, Params: wire.Params{Priority: 128, Largest: &next.Location}})
				if k, _, _, c := wire.Frame(other.b[0]); c != 0 || k != wire.RequestOK {
					t.Fatalf("replica refused %x", other.b[0])
				}
			}
			// Queue the response before acceptance and suspend the first write.
			src.e.Remote(stream, true)
			src.e.Input(stream, historyData(t, m.ID, tc.descending, tc.records...))
			src.e.End(stream, nil)
			dst.blocked = 7
			src.e.Input(5, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128, Largest: tc.report}}))
			src.e.End(5, nil)
			src.run()
			dst.run()
			if len(dst.b[7]) != 0 || dst.fins != 0 {
				t.Fatal("blocked response advanced")
			}
			if tc.replica {
				finishSource(other, 0, 0)
			}
			dst.blocked = 0
			dst.e.Writable(7)
			for range 3 {
				dst.run()
			}
			sub.run()
			if tc.malformed {
				checkMalformedHistory(t, sub, dst)
				return
			}
			checkHistory(t, dst, 0, tc.descending, tc.records...)
		})
	}
}

func TestFetchAfterLiveEnd(t *testing.T) {
	first := wire.Location{Group: 3, Object: 1}
	later := wire.Location{Group: 3, Object: 2}
	next := wire.Location{Group: 4}
	for _, tc := range []struct {
		name                  string
		status                uint64
		flag, datagram, reset bool
		end                   wire.Location
		malformed             bool
	}{
		{"status excludes its ID", 3, false, false, false, later, true},
		{"datagram status", 3, false, true, false, later, true},
		{"group permits next group", 3, false, false, false, next, false},
		{"track excludes next group", 4, false, false, false, next, true},
		{"datagram track end", 4, false, true, false, next, true},
		{"flag and FIN", 0, true, false, false, later, true},
		{"flag on datagram", 0, true, true, false, later, true},
		{"flag preserves final object", 0, true, false, false, first, false},
		{"flag and reset", 0, true, false, true, later, false},
		{"plain FIN permits another subgroup", 0, false, false, false, later, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src, live, dst := attach(t, r.Upstream(), false), attach(t, r.Downstream(), true), attach(t, r.Downstream(), true)
			live.join()
			src.run()
			acceptLive(src, 0, 7, nil)
			g := wire.Subgroup{Group: first.Group, Alias: 7, First: true, Priority: 128, EndGroup: tc.flag}
			stream := uint64(7)
			if tc.datagram {
				src.e.Datagram(wire.AppendDatagram(nil, g, first.Object, []byte{42}))
				if tc.status != 0 {
					src.e.Datagram(wire.AppendDatagramObject(nil, g, wire.Header{ID: later.Object, Status: tc.status}))
				}
			} else {
				b := wire.AppendGroup(nil, g)
				b = wire.AppendObject(b, wire.Header{ID: first.Object, Size: 1}, false)
				b = append(b, 42)
				if tc.status != 0 {
					b = wire.AppendObject(b, wire.Header{Status: tc.status}, false)
				}
				src.e.Remote(stream, true)
				src.e.Input(stream, b)
				if !tc.flag {
					src.e.End(stream, nil)
				}
				stream += 4
			}
			src.run()
			live.run()
			if tc.datagram && live.datagrams == 0 || !tc.datagram && len(live.b[7]) == 0 {
				t.Fatal("missing live delivery")
			}
			p := wire.Params{Priority: 128, Filter: wire.Filter{Mode: zmoq.Between, Start: first, End: tc.end}}
			request(t, dst, 0, wire.Fetch, wire.Message{Track: liveTrack, Params: p})
			src.run()
			k, b, _, c := wire.Frame(src.b[4])
			m, code := wire.ParseMessage(k, 0, b)
			if c != 0 || code != 0 || k != wire.Fetch {
				t.Fatalf("missing FETCH %x", src.b[4])
			}
			records := []wire.Record{{Location: first, Priority: 128, Size: 1, Datagram: tc.datagram}}
			if tc.end != first {
				last := wire.Record{Location: tc.end, Priority: 128, Size: 1, Datagram: tc.datagram}
				if !tc.datagram && tc.end.Group == first.Group {
					last.Subgroup = 1
				}
				records = append(records, last)
			}
			// Data precedes the reply. An omitted Largest leaves the records
			// themselves as the only source of a contradiction.
			src.e.Remote(stream, true)
			src.e.Input(stream, historyData(t, m.ID, false, records...))
			src.e.End(stream, nil)
			src.e.Input(4, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128}}))
			src.e.End(4, nil)
			src.run()
			if tc.flag && !tc.datagram {
				// The first FETCH object is in flight when the live stream ends.
				// Only a clean FIN can exclude the queued second object.
				var err error
				if tc.reset {
					err = zmoq.ErrCanceled
				}
				src.e.End(7, err)
			}
			dst.run()
			live.run()
			if tc.malformed {
				checkMalformedHistory(t, live, dst)
				if !bytes.Equal(dst.b[7], historyData(t, 0, false, records[0])) {
					t.Fatalf("forwarded beyond live end %x", dst.b[7])
				}
				return
			}
			checkHistory(t, dst, 0, false, records...)
		})
	}
}

func checkMalformedHistory(t *testing.T, live, dst *peer) {
	t.Helper()
	_, _, n, _ := wire.Frame(live.b[0])
	k, b, _, c := wire.Frame(live.b[0][n:])
	if dst.resetCode != 0x12 || dst.fins != 0 || c != 0 || k != wire.PublishDone || len(b) == 0 || b[0] != 0x12 {
		t.Fatalf("expected MALFORMED_TRACK, live %x, history %x, FINs %d, reset %x", live.b[0], dst.b[7], dst.fins, dst.resetCode)
	}
}

func TestFillPositionAllocations(t *testing.T) {
	// All three observations coincide unless live advances past the
	// reserved fill. Decoding the same reply should cost the same either way.
	measure := func(advance bool) float64 {
		r := broker(t)
		src, dst := attach(t, r.Upstream(), false), attach(t, r.Downstream(), true)
		dst.join()
		src.run()
		at := wire.Location{Group: 3, Object: 6}
		acceptLive(src, 0, 7, &at)
		dst.run()
		fill := wire.Params{Priority: 128, Filter: wire.Filter{Mode: zmoq.Between, End: at}}
		p := wire.Params{Priority: 128, Filter: wire.Filter{Mode: zmoq.Next}, Fill: &fill}
		const n = 6
		for v := range uint64(n + 1) {
			j := v + 1
			request(t, dst, j*4, wire.Subscribe, wire.Message{ID: 2 * j, Track: liveTrack, Params: p})
			src.run()
			if k, _, _, c := wire.Frame(src.b[4*j]); c != 0 || k != wire.Fetch {
				t.Fatalf("missing FETCH %d", j)
			}
		}
		if advance {
			src.e.Datagram(wire.AppendDatagram(nil, wire.Subgroup{Group: at.Group, Alias: 7, Priority: 128}, at.Object+1, []byte{42}))
		}
		reply := wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128, Largest: &at}})
		var id uint64
		return testing.AllocsPerRun(n, func() {
			id += 4
			if src.e.Input(id, reply) != len(reply) {
				t.Fatal("short reply")
			}
		})
	}
	advanced, same := measure(true), measure(false)
	if same > advanced {
		t.Fatalf("duplicate position increased allocations from %g to %g", advanced, same)
	}
}

func historyData(t *testing.T, id uint64, descending bool, records ...wire.Record) []byte {
	t.Helper()
	cursor := wire.Cursor{Descending: descending}
	raw := wire.AppendFetchHeader(nil, id)
	for _, rec := range records {
		var code wire.Code
		raw, code = wire.AppendRecord(raw, cursor, rec)
		if code != 0 {
			t.Fatal(code)
		}
		for range rec.Size {
			raw = append(raw, 42)
		}
		cursor = cursor.Next(rec)
	}
	return raw
}

func checkHistory(t *testing.T, dst *peer, id uint64, descending bool, want ...wire.Record) {
	t.Helper()
	raw := dst.b[7]
	rid, n, c := wire.ParseFetchHeader(raw)
	if c != 0 || rid != id || dst.fins != 1 || dst.resets != 0 {
		t.Fatalf("history %x, FINs %d, resets %d", raw, dst.fins, dst.resets)
	}
	raw = raw[n:]
	cursor := wire.Cursor{Descending: descending}
	for _, expected := range want {
		rec, n, code := wire.ParseRecord(raw, cursor)
		if code != 0 || rec.Marker != expected.Marker || rec.Location != expected.Location || rec.Size != expected.Size {
			t.Fatalf("wanted %+v, got %+v in %x", expected, rec, dst.b[7])
		}
		raw = raw[n:]
		if rec.Size != 0 {
			if len(raw) == 0 || raw[0] != 42 {
				t.Fatalf("bad payload %x", raw)
			}
			raw = raw[1:]
		}
		cursor = cursor.Next(rec)
	}
	if len(raw) != 0 {
		t.Fatalf("unexpected trailing records %x", raw)
	}
}
