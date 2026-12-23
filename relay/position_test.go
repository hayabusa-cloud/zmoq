// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package relay_test

import (
	"testing"

	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/wire"
)

func checkPosition(t *testing.T, b []byte, requestKind, group uint64) {
	t.Helper()
	k, body, n, c := wire.Frame(b)
	m, code := wire.ParseMessage(k, requestKind, body)
	want := uint64(wire.RequestOK)
	if requestKind == wire.Subscribe {
		want = wire.SubscribeOK
	}
	if c != 0 || code != 0 || n != len(b) || k != want || m.Params.Largest == nil || *m.Params.Largest != (wire.Location{Group: group}) {
		t.Errorf("want group %d for request %d, got %x", group, requestKind, b)
	}
}

func TestFilteredUpdatePosition(t *testing.T) {
	r := broker(t)
	src := attach(t, r.Upstream(), false)
	dst := attach(t, r.Downstream(), true)
	from := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 30}}
	request(t, dst, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Filter: from}})
	src.run()
	acceptLive(src, 0, 7, nil)
	sendGroup(src, 7, 7, 10, 42)
	dst.run()
	dst.b[0] = nil
	// The subscriber has seen no objects. Its explicit fill covers the whole
	// history, while live delivery starts after the same advertised position.
	dst.e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{ID: 2, Params: wire.Params{
		Priority: 128, Filter: wire.Filter{Mode: zmoq.Next}, Fill: &wire.Params{Priority: 128},
	}}))
	dst.run()
	src.run()
	checkPosition(t, dst.b[0], wire.RequestUpdate, 10)
	k, body, _, c := wire.Frame(src.b[4])
	m, code := wire.ParseMessage(k, 0, body)
	if c != 0 || code != 0 || k != wire.Fetch || m.Params.Filter != (wire.Filter{Mode: zmoq.Between, End: wire.Location{Group: 10}}) {
		t.Errorf("wrong fill %x", src.b[4])
	}
	sendGroup(src, 11, 7, 5, 43)
	dst.run()
	if len(dst.b[7]) != 0 {
		t.Fatal("old group passed Next", dst.b[7])
	}
}

func TestUpdateWaitsForResume(t *testing.T) {
	r := broker(t)
	src := attach(t, r.Upstream(), false)
	dst := attach(t, r.Downstream(), true)
	watch := attach(t, r.Handler(), true)
	paused := wire.Params{Priority: 128, Paused: true}
	request(t, watch, 0, wire.SubscribeTracks, wire.Message{Track: wire.Track{Namespace: liveTrack.Namespace}, Params: paused})
	request(t, dst, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: paused})
	src.run()
	acceptLive(src, 0, 7, &wire.Location{Group: 1})
	dst.run()
	watch.run()
	watch.e.Input(1, []byte{7, 1, 0}) // Accept the relay's PUBLISH.
	checkPosition(t, dst.b[0], wire.Subscribe, 1)
	dst.b[0], watch.b[1] = nil, nil
	// Both subscribers resume while the upstream pause is outstanding.
	update := wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{ID: 2, Present: wire.Pause,
		Params: wire.Params{Priority: 128, Filter: wire.Filter{Mode: zmoq.Next}}})
	dst.e.Input(0, update)
	watch.e.Input(1, update)
	dst.run()
	src.e.Input(0, []byte{7, 1, 0})
	src.run()
	dst.run()
	watch.run()
	if k := frames(t, src, 0); len(k) != 3 || k[1] != wire.RequestUpdate || k[2] != wire.RequestUpdate || len(dst.b[0])+len(watch.b[1]) != 0 {
		t.Fatalf("upstream %x, premature responses %x %x", src.b[0], dst.b[0], watch.b[1])
	}
	src.e.Input(0, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128, Largest: &wire.Location{Group: 10}}}))
	// Data may arrive before the downstream owner writes the reply.
	sendGroup(src, 7, 7, 5, 43)
	sendGroup(src, 11, 7, 11, 44)
	dst.run()
	watch.run()
	checkPosition(t, dst.b[0], wire.RequestUpdate, 10)
	checkPosition(t, watch.b[1], wire.RequestUpdate, 10)
	for _, p := range []*peer{dst, watch} {
		if b := p.b[7]; len(b) == 0 || b[len(b)-1] != 44 || len(p.b[11]) != 0 {
			t.Fatalf("wrong live objects %x", p.b)
		}
	}
}

func TestReplicaPosition(t *testing.T) {
	for _, tc := range []struct {
		name                string
		filter              wire.Filter
		next, status, fetch uint64
	}{
		{"paused", wire.Filter{}, 1, 1, 1},
		{"gone", wire.Filter{}, 1, 1, 1},
		{"active", wire.Filter{}, 10, 10, 10},
		{"from zero", wire.Filter{Mode: zmoq.From}, 10, 10, 10},
		{"from one", wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 1}}, 10, 1, 1},
		{"narrow", wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 30}}, 1, 1, 1},
		// Only the FETCH ends at the source's known position in group 10.
		{"bounded", wire.Filter{Mode: zmoq.ThroughGroup, End: wire.Location{Group: 15}}, 1, 1, 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := replicas(t)
			a, b := attach(t, r.Handler(), true), attach(t, r.Handler(), true)
			live := attach(t, r.Handler(), true)
			request(t, live, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Rendezvous: 30000}})
			request(t, a, 0, wire.Publish, wire.Message{Track: liveTrack, Alias: 7, Params: wire.Params{Priority: 128, Largest: &wire.Location{Group: 1}}})
			p := wire.Params{Priority: 128, Largest: &wire.Location{Group: 10}, Paused: tc.name == "paused", Filter: tc.filter}
			request(t, b, 0, wire.Publish, wire.Message{Track: liveTrack, Alias: 7, Params: p})
			if tc.name == "gone" {
				finishSource(b, 0, 0)
			}
			dst := attach(t, r.Handler(), true)
			request(t, dst, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Filter: wire.Filter{Mode: zmoq.Next}}})
			checkPosition(t, dst.b[0], wire.Subscribe, tc.next)
			request(t, dst, 4, wire.TrackStatus, wire.Message{ID: 2, Track: liveTrack, Params: wire.Params{Priority: 128}})
			checkPosition(t, dst.b[4], wire.TrackStatus, tc.status)
			request(t, live, 4, wire.Fetch, wire.Message{ID: 2, Track: liveTrack, Params: wire.Params{Priority: 128, Immediate: true}})
			checkPosition(t, live.b[4], wire.Fetch, tc.fetch)
			sendGroup(a, 6, 7, 5, 43)
			dst.run()
			if (len(dst.b[7]) != 0) != (tc.next == 1) {
				t.Fatal("wrong selection", dst.b[7])
			}
		})
	}
}

func TestReplicaFillPosition(t *testing.T) {
	for _, kind := range []string{"subscribe", "update"} {
		t.Run(kind, func(t *testing.T) {
			r := replicas(t)
			a, b := attach(t, r.Handler(), true), attach(t, r.Handler(), true)
			live, dst := attach(t, r.Handler(), true), attach(t, r.Handler(), true)
			request(t, live, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Rendezvous: 30000}})
			request(t, a, 0, wire.Publish, wire.Message{Track: liveTrack, Alias: 7, Params: wire.Params{Priority: 128, Largest: &wire.Location{Group: 1}}})
			from := func(group uint64) wire.Filter {
				return wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: group}}
			}
			// The second publisher has yet to acknowledge the wider request.
			request(t, b, 0, wire.Publish, wire.Message{Track: liveTrack, Alias: 7, Params: wire.Params{Priority: 128, Filter: from(3)}})
			sendGroup(b, 6, 7, 10, 42)
			params := wire.Params{Priority: 128, Filter: from(5), Fill: &wire.Params{Priority: 128, Filter: from(5)}}
			if kind == "subscribe" {
				request(t, dst, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: params})
				checkPosition(t, dst.b[0], wire.Subscribe, 10)
			} else {
				request(t, dst, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Filter: from(2)}})
				checkPosition(t, dst.b[0], wire.Subscribe, 1)
				dst.b[0] = nil
				dst.e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{ID: 2, Params: params}))
				dst.run()
				checkPosition(t, dst.b[0], wire.RequestUpdate, 10)
			}
			a.run()
			b.run()
			// Either publisher can serve the single fill.
			raw := append(a.b[1], b.b[1]...)
			k, body, n, c := wire.Frame(raw)
			m, code := wire.ParseMessage(k, 0, body)
			want := wire.Filter{Mode: zmoq.Between, Start: params.Filter.Start, End: wire.Location{Group: 10}}
			if c != 0 || code != 0 || k != wire.Fetch || n != len(raw) || m.Params.Filter != want {
				t.Errorf("want one fill from 5 through 10, got %x", raw)
			}
		})
	}
}

func TestBoundedReplicaAdmission(t *testing.T) {
	r := replicas(t)
	a, b := attach(t, r.Handler(), true), attach(t, r.Handler(), true)
	dst, watch := attach(t, r.Handler(), true), attach(t, r.Handler(), true)
	f := wire.Filter{Mode: zmoq.Between, Start: wire.Location{Group: 5}, End: wire.Location{Group: 10}}
	request(t, dst, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Filter: f, Rendezvous: 30000}})
	request(t, watch, 0, wire.SubscribeTracks, wire.Message{Track: wire.Track{Namespace: liveTrack.Namespace}, Params: wire.Params{Priority: 128, Filter: f}})
	up := wire.Message{Track: liveTrack, Alias: 7, Params: wire.Params{Priority: 128, Filter: f, Largest: &f.End}}
	request(t, a, 0, wire.Publish, up)
	dst.run()
	watch.run()
	checkPosition(t, dst.b[0], wire.Subscribe, 10)
	k, body, _, c := wire.Frame(watch.b[1])
	m, code := wire.ParseMessage(k, 0, body)
	if c != 0 || code != 0 || k != wire.Publish || m.Params.Largest == nil || *m.Params.Largest != f.End {
		t.Fatalf("missing matching watch offer: %x", watch.b[1])
	}
	request(t, dst, 4, wire.Fetch, wire.Message{ID: 2, Track: liveTrack, Params: wire.Params{Priority: 128, Filter: f, Immediate: true}})
	checkPosition(t, dst.b[4], wire.Fetch, 10)

	// An interval ending at (10,0) cannot supply all of group 10.
	dst.b[0] = nil
	whole := wire.Filter{Mode: zmoq.ThroughGroup, Start: f.Start, End: f.End}
	dst.e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{ID: 4, Params: wire.Params{Priority: 128, Filter: whole}}))
	request(t, b, 0, wire.Publish, up)
	dst.run()
	if len(dst.b[0]) != 0 {
		t.Fatalf("second bounded replica settled the update: %x", dst.b[0])
	}
	a.e.Input(0, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128, Largest: &wire.Location{Group: 11}}}))
	a.run()
	dst.run()
	checkPosition(t, dst.b[0], wire.RequestUpdate, 11)
}

func TestDelayedStatusPosition(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply *wire.Location
		want  uint64
	}{
		{"empty", nil, 20},
		{"older", &wire.Location{Group: 1}, 20},
		{"newer", &wire.Location{Group: 30}, 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src := attach(t, r.Upstream(), false)
			live, query := attach(t, r.Downstream(), true), attach(t, r.Downstream(), true)
			request(t, live, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Paused: true}})
			src.run()
			acceptLive(src, 0, 7, nil)
			live.run()
			src.e.Input(0, []byte{7, 1, 0}) // Confirm the pause.
			src.run()
			request(t, query, 0, wire.TrackStatus, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128}})
			src.run()
			if k, _, _, c := wire.Frame(src.b[4]); c != 0 || k != wire.TrackStatus {
				t.Fatalf("expected forwarded query, got %x", src.b[4])
			}
			// Live traffic resumes before the outstanding status reply.
			live.e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{ID: 2, Present: wire.Pause, Params: wire.Params{Priority: 128}}))
			live.run()
			src.run()
			src.e.Input(0, []byte{7, 1, 0})
			sendGroup(src, 7, 7, 20, 33)
			live.run()
			reply := wire.Message{Params: wire.Params{Priority: 128, Largest: tc.reply, Expires: 60000}, Properties: []byte{2, 1}}
			src.e.Input(4, wire.AppendMessage(nil, wire.RequestOK, reply))
			src.e.End(4, nil)
			src.run()
			query.run()
			checkPosition(t, query.b[0], wire.TrackStatus, tc.want)
			k, body, _, _ := wire.Frame(query.b[0])
			m, _ := wire.ParseMessage(k, wire.TrackStatus, body)
			if m.Params.Expires != reply.Params.Expires || string(m.Properties) != string(reply.Properties) {
				t.Errorf("status lost metadata: %x", query.b[0])
			}
		})
	}
}
