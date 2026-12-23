// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package relay_test

import (
	"testing"
	"time"

	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/wire"
)

func TestFetchForwardingDeadline(t *testing.T) {
	for _, marker := range []uint64{0, wire.Missing, wire.Gone} {
		r := broker(t)
		up := r.Upstream()
		onMarker := up.OnMarker
		var start time.Time
		up.OnMarker = func(s zmoq.Subscription, id uint64, l zmoq.Location, m zmoq.Marker) {
			start = s.HeaderStart()
			onMarker(s, id, l, m)
		}
		src := attach(t, up, false)
		h := r.Downstream()
		closed := h.OnFetchClosed
		var cause error
		h.OnFetchClosed = func(w zmoq.FetchWriter, err error) {
			cause = err
			closed(w, err)
		}
		dst := attach(t, h, true)
		request(t, dst, 0, wire.Fetch, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128}})
		src.run()
		// An early record must wait for the track properties in FETCH_OK.
		last := wire.Location{Group: 3}
		var records []wire.Record
		if marker != 0 {
			// The gap precedes the object advertised in FETCH_OK.
			records = append(records, wire.Record{Location: wire.Location{Group: 2}, Marker: marker})
		}
		records = append(records, wire.Record{Location: last, Priority: 128, Size: 1})
		b := historyData(t, 0, false, records...)
		src.e.Remote(7, true)
		for _, c := range b {
			src.e.Input(7, []byte{c})
		}
		if marker != 0 && start.IsZero() {
			t.Fatal("lost first marker fragment")
		}
		src.e.End(7, nil)
		src.e.Input(0, wire.AppendMessage(nil, wire.RequestOK, wire.Message{
			Params: wire.Params{Priority: 128, Largest: &last}, Properties: []byte{4, 0},
		}))
		src.e.End(0, nil)
		src.run()
		dst.run()
		if cause != zmoq.ErrTimeout || len(dst.b[7]) != 0 {
			t.Fatalf("expired record %d: %v, bytes %x", marker, cause, dst.b[7])
		}
	}
}

func TestFetchGapAfterAcceptance(t *testing.T) {
	for _, tc := range []struct {
		name   string
		marker uint64
		err    error
	}{
		{"expired", wire.TimedOut, nil},
		{"interrupted", wire.Unknown, zmoq.ErrCanceled},
		{"delivery timeout", wire.TimedOut, &zmoq.Error{Scope: "stream", Code: 2}},
		{"session error", wire.Unknown, &zmoq.Error{Scope: "webtransport", Code: 0x12}},
		{"complete", 0, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src := attach(t, r.Upstream(), false)
			dst := attach(t, r.Downstream(), true)
			request(t, dst, 0, wire.Fetch, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, FillTimeout: 30000}})
			src.run()
			end := wire.Location{Group: 3, Object: 5}
			if tc.marker == 0 {
				end.Object = 0
			}
			src.e.Input(0, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128, Largest: &end}}))
			src.e.Remote(7, true)
			b, c := wire.AppendRecord(wire.AppendFetchHeader(nil, 0), wire.Cursor{}, wire.Record{Location: wire.Location{Group: 3}, Priority: 128, Size: 1})
			if c != 0 {
				t.Fatal(c)
			}
			src.e.Input(7, append(b, 42))
			// Keep the downstream send outstanding when the source ends.
			if tc.name == "session error" {
				src.e.Lost(tc.err)
			} else if tc.err != nil {
				src.e.End(7, tc.err)
			} else {
				ready, due, _ := src.e.Step(time.Now())
				if ready || due.IsZero() {
					t.Fatalf("accepted fetch lost its budget, ready %v due %v", ready, due)
				}
				src.e.Step(due)
			}
			src.run()
			dst.run()
			raw := dst.b[7]
			_, n, c := wire.ParseFetchHeader(raw)
			if c != 0 {
				t.Fatalf("missing record %x", raw)
			}
			first, k, c := wire.ParseRecord(raw[n:], wire.Cursor{})
			if c != 0 || first.Group != 3 || first.Size != 1 || n+k >= len(raw) || raw[n+k] != 42 {
				t.Fatal("lost accepted prefix", raw)
			}
			rest := raw[n+k+1:]
			if tc.marker == 0 {
				if len(rest) != 0 || dst.resets != 0 {
					t.Fatal("gap on complete response", raw, dst.resets)
				}
				return
			}
			gap, k, c := wire.ParseRecord(rest, wire.Cursor{}.Next(first))
			if c != 0 || gap.Marker != tc.marker || gap.Location != end || k != len(rest) || dst.resets != 0 {
				t.Fatal("remaining gap", gap, raw, c, dst.resets)
			}
		})
	}
}

func TestMalformedFetch(t *testing.T) {
	for _, name := range []string{"history only", "live subscription", "request stop", "FETCH rejection", "PUBLISH_DONE", "subgroup reset"} {
		t.Run(name, func(t *testing.T) {
			r := broker(t)
			src := attach(t, r.Upstream(), false)
			last := wire.Location{Group: 3}
			var live *peer
			if name != "history only" {
				live = attach(t, r.Downstream(), true)
				live.join()
				src.run()
				acceptLive(src, 0, 7, &last)
				live.run()
				checkPosition(t, live.b[0], wire.Subscribe, last.Group)
			}
			fetch := func(track wire.Track, stream uint64) *peer {
				t.Helper()
				dst := attach(t, r.Downstream(), true)
				dst.ends = make(map[uint64]uint64)
				id := src.id
				request(t, dst, 0, wire.Fetch, wire.Message{Track: track, Params: wire.Params{Priority: 128}})
				src.run()
				k, b, _, c := wire.Frame(src.b[id])
				m, code := wire.ParseMessage(k, 0, b)
				if c != 0 || k != wire.Fetch || code != 0 {
					t.Fatalf("missing FETCH %x", src.b[id])
				}
				src.e.Input(id, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128, Largest: &last}}))
				src.e.End(id, nil)
				if stream == 0 {
					src.run()
					dst.run()
					checkPosition(t, dst.b[0], wire.Fetch, last.Group)
					return dst
				}
				src.e.Remote(stream, true)
				raw, rc := wire.AppendRecord(wire.AppendFetchHeader(nil, m.ID), wire.Cursor{}, wire.Record{Location: last, Priority: 128, Size: 1})
				if rc != 0 {
					t.Fatal(rc)
				}
				src.e.Input(stream, append(raw, 42))
				src.run()
				dst.run()
				if len(dst.b[7]) == 0 || dst.fins != 0 || dst.resets != 0 {
					t.Fatalf("expected open history stream %x", dst.b[7])
				}
				return dst
			}
			first := fetch(liveTrack, 7)
			second := fetch(liveTrack, 11)
			idle := fetch(liveTrack, 0)
			other := fetch(wire.Track{Namespace: liveTrack.Namespace, Name: "other"}, 15)
			pending := attach(t, r.Downstream(), true)
			id := src.id
			request(t, pending, 0, wire.Fetch, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128}})
			src.run()
			reset := &zmoq.Error{Scope: "stream", Code: 0x12}
			switch name {
			case "request stop":
				src.e.Stopped(4, &zmoq.Error{Scope: "stop", Code: 0x12})
			case "FETCH rejection":
				src.e.Input(id, wire.AppendFailure(wire.Failure{Code: 0x12}))
				src.e.End(id, nil)
			case "PUBLISH_DONE":
				src.e.Input(0, wire.AppendResult(nil, wire.PublishDone, 0x12, 0, ""))
				src.e.End(0, nil)
			case "subgroup reset":
				src.e.Remote(19, true)
				src.e.Input(19, wire.AppendGroup(nil, wire.Subgroup{Alias: 7, Group: 4, Priority: 128, First: true}))
				src.e.End(19, reset)
			default:
				src.e.End(7, reset)
			}
			src.run()
			pending.run()
			k, b, _, c := wire.Frame(pending.b[0])
			failure, code := wire.ParseFailure(b, false, false)
			if c != 0 || k != wire.RequestError || code != 0 || failure.Code != 0x12 {
				t.Errorf("pending FETCH response %x", pending.b[0])
			}
			idle.run()
			if idle.ends[0] != 0x12 {
				t.Errorf("FETCH with no data stream lost the cause, resets %v", idle.ends)
			}
			for _, dst := range []*peer{first, second} {
				dst.run()
				if dst.ends[7] != 0x12 || dst.ends[0] != 0x12 || dst.fins != 0 {
					t.Errorf("history resets %v, FINs %d", dst.ends, dst.fins)
				}
			}
			if live != nil {
				live.run()
				_, _, n, _ := wire.Frame(live.b[0])
				k, b, _, c := wire.Frame(live.b[0][n:])
				if c != 0 || k != wire.PublishDone || len(b) == 0 || b[0] != 0x12 {
					t.Errorf("live subscription still open %x", live.b[0])
				}
			}
			src.e.End(15, nil)
			src.run()
			other.run()
			checkHistory(t, other, 0, false, wire.Record{Location: last, Size: 1})
		})
	}
}

func TestFillWithStricterLifetime(t *testing.T) {
	r := broker(t)
	src := attach(t, r.Upstream(), false)
	dst := attach(t, r.Downstream(), true)
	request(t, dst, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Fill: &wire.Params{Priority: 128}}})
	src.run()
	last := wire.Location{Group: 3}
	acceptLive(src, 0, 1, &last)
	k, b, _, _ := wire.Frame(src.b[4])
	m, code := wire.ParseMessage(k, 0, b)
	if k != wire.Fetch || code != 0 {
		t.Fatal(k, code)
	}
	data, code := wire.AppendRecord(wire.AppendFetchHeader(nil, m.ID), wire.Cursor{}, wire.Record{Location: last, Priority: 128, Size: 1})
	if code != 0 {
		t.Fatal(code)
	}
	src.e.Remote(7, true)
	src.e.Input(7, append(data, 42))
	src.e.End(7, nil)
	src.e.Input(4, wire.AppendMessage(nil, wire.RequestOK, wire.Message{
		Params: wire.Params{Priority: 128, Largest: &last}, Properties: []byte{4, 0},
	}))
	src.run()
	dst.run()
	_, n, code := wire.ParseFetchHeader(dst.b[7])
	if code != 0 {
		t.Fatal(dst.b)
	}
	gap, _, code := wire.ParseRecord(dst.b[7][n:], wire.Cursor{})
	if code != 0 || gap.Marker != wire.Unknown || gap.Location != last {
		t.Fatal("unexpected fill", gap, dst.b)
	}
	sendGroup(src, 11, 1, 4, 43)
	dst.run()
	if b := dst.b[11]; len(b) == 0 || b[len(b)-1] != 43 {
		t.Fatal("live delivery stopped", dst.b)
	}
}

func TestFillUsesAnnouncedEnd(t *testing.T) {
	r := broker(t)
	src := attach(t, r.Upstream(), false)
	dst := attach(t, r.Downstream(), true)
	request(t, dst, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Fill: &wire.Params{Priority: 128}}})
	src.run()
	last := wire.Location{Group: 4, Object: 3}
	acceptLive(src, 0, 1, &last)
	k, b, _, c := wire.Frame(src.b[4])
	m, mc := wire.ParseMessage(k, 0, b)
	if c != 0 || mc != 0 || k != wire.Fetch || m.Params.Filter.Mode != zmoq.Between || m.Params.Filter.End != last {
		t.Fatalf("unbounded fill %x", src.b[4])
	}
	src.e.Input(4, wire.AppendFailure(wire.Failure{Code: 10}))
	src.e.End(4, nil)
	src.run()
	dst.run()
	id, n, c := wire.ParseFetchHeader(dst.b[7])
	if c != 0 || id != 0 {
		t.Fatal("no gap header", dst.b)
	}
	gap, _, c := wire.ParseRecord(dst.b[7][n:], wire.Cursor{})
	if c != 0 || gap.Marker != wire.Unknown || gap.Location != last {
		t.Fatal("missing unknown fill range", gap, dst.b)
	}
}
