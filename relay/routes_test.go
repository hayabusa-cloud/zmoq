// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package relay_test

import (
	"bytes"
	"strconv"
	"testing"
	"time"

	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/wire"
	"code.hybscloud.com/zmoq/relay"
)

func broker(t *testing.T) *relay.Relay {
	t.Helper()
	grant := func(_ zmoq.Session, t zmoq.Track) bool { return len(t.Namespace) > 0 && t.Namespace[0] == "s" }
	r, err := relay.New(relay.Options{Authorize: grant, AuthorizePublish: grant})
	if err != nil {
		t.Fatal(err)
	}
	return r
}
func request(t testing.TB, p *peer, id, kind uint64, m wire.Message) {
	t.Helper()
	p.e.Remote(id, false)
	b := wire.AppendMessage(nil, kind, m)
	if p.e.Input(id, b) != len(b) {
		t.Fatal(kind)
	}
	p.run()
}

func TestWatchForwardingLimit(t *testing.T) {
	for _, omit := range []bool{false, true} {
		for _, props := range [][]byte{nil, {4, 0}, wire.Append([]byte{4}, 1000)} {
			r := broker(t)
			src, dst := attach(t, r.Handler(), true), attach(t, r.Handler(), true)
			request(t, dst, 0, wire.SubscribeTracks, wire.Message{
				Track: wire.Track{Namespace: liveTrack.Namespace}, Params: wire.Params{Priority: 128, OmitProperties: omit},
			})
			request(t, src, 0, wire.Publish, wire.Message{
				Track: liveTrack, Alias: 7, Params: wire.Params{Priority: 128}, Properties: props,
			})
			dst.run()
			kind, body, _, c := wire.Frame(dst.b[1])
			m, code := wire.ParseMessage(kind, 0, body)
			want := props
			if omit {
				want = nil
			}
			if c != 0 || code != 0 || kind != wire.Publish || !bytes.Equal(m.Properties, want) {
				t.Fatalf("omit %v, properties %x, offer %x", omit, props, dst.b[1])
			}
			// The first send waits for the subscriber's decision.
			sendGroup(src, 6, 7, 1, 42)
			dst.e.Input(1, []byte{7, 1, 0})
			late := time.Now().Add(2 * time.Second)
			for range 6 {
				dst.e.Step(late)
			}
			if (len(dst.b[7]) != 0) != (props == nil) {
				t.Errorf("omit %v, properties %x, delayed stream %x", omit, props, dst.b[7])
			}
			if len(props) <= 2 {
				src.e.Datagram([]byte{0, 7, 2, 0, 128, 'x'})
				dst.run()
				if (dst.datagrams != 0) != (props == nil) {
					t.Errorf("omit %v, properties %x, datagrams %d", omit, props, dst.datagrams)
				}
			}
		}
	}
}

func TestPublisherFillBeforeLive(t *testing.T) {
	r := broker(t)
	h := r.Handler()
	var fills int
	h.OnFetchEnd = func(_ zmoq.Subscription, id uint64, err error) {
		fills++
		if id != 0 || err != nil {
			t.Error(id, err)
		}
	}
	src, dst := attach(t, h, true), attach(t, r.Handler(), true)
	request(t, dst, 0, wire.SubscribeTracks, wire.Message{
		Track: wire.Track{Namespace: liveTrack.Namespace}, Params: wire.Params{Priority: 128},
	})
	last := wire.Location{Group: 1}
	request(t, src, 0, wire.Publish, wire.Message{
		Track: liveTrack, Alias: 7, Params: wire.Params{Priority: 128, Largest: &last, Fill: &wire.Params{Priority: 128}},
	})
	dst.run()
	dst.e.Input(1, []byte{7, 1, 0})
	dst.run()
	b, code := wire.AppendRecord(wire.AppendFetchHeader(nil, 0), wire.Cursor{}, wire.Record{Location: last, Priority: 128, Size: 1})
	src.e.Remote(6, true)
	if code != 0 || src.e.Input(6, append(b, 'x')) != len(b)+1 {
		t.Fatal(code, b)
	}
	src.e.End(6, nil)
	src.run()
	dst.run()
	if fills != 1 || len(dst.b[7]) != 0 {
		t.Fatal("unexpected live delivery", fills, dst.b[7])
	}

	// The live subgroup may carry the very same object.
	sendGroup(src, 10, 7, last.Group, 'x')
	dst.run()
	finishSource(src, 0, 2)
	dst.run()
	kinds := frames(t, dst, 1)
	if !bytes.HasSuffix(dst.b[7], []byte{1, 'x'}) || dst.fins != 1 || dst.resets != 0 ||
		len(kinds) != 2 || kinds[0] != wire.Publish || kinds[1] != wire.PublishDone {
		t.Fatal(dst.b[7], dst.fins, dst.resets, kinds)
	}
}

func TestPausedTrackSelection(t *testing.T) {
	r := broker(t)
	src, dst := attach(t, r.Handler(), true), attach(t, r.Handler(), true)
	request(t, src, 0, wire.Publish, wire.Message{
		Track: liveTrack, Alias: 7, Params: wire.Params{Priority: 128, Paused: true, Largest: &wire.Location{Group: 1}},
	})
	// The track lacks property 2. Its location is irrelevant until it matches.
	fs := wire.Filters{{Kind: zmoq.FilterTrackProperty, Property: 2, Ranges: []wire.Range{{Start: 1, End: 1}}}}
	request(t, dst, 0, wire.SubscribeTracks, wire.Message{
		Track: wire.Track{Namespace: liveTrack.Namespace}, Params: wire.Params{Priority: 128, Filters: &fs},
	})
	src.run()
	if len(frames(t, src, 0)) != 1 || len(frames(t, dst, 0)) != 1 || len(dst.b[1]) != 0 {
		t.Fatal("excluded watch triggered delivery", src.b, dst.b)
	}
	fs[0] = wire.RangeFilter{Kind: zmoq.FilterTrackProperty}
	dst.e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{ID: 2, Params: wire.Params{Priority: 128, Filters: &fs}}))
	dst.run()
	src.run()
	if kinds := frames(t, src, 0); len(kinds) != 2 || kinds[1] != wire.RequestUpdate || len(dst.b[1]) != 0 {
		t.Fatal("expected a refresh before the offer", kinds, dst.b)
	}
	last := wire.Location{Group: 5}
	src.e.Input(0, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128, Largest: &last}}))
	dst.run()
	k, body, _, c := wire.Frame(dst.b[1])
	m, code := wire.ParseMessage(k, 0, body)
	if c != 0 || code != 0 || k != wire.Publish || m.Params.Largest == nil || *m.Params.Largest != last {
		t.Fatalf("missing current location in offer %x", dst.b[1])
	}
}

func TestWatchDuringPause(t *testing.T) {
	for _, action := range []string{"cancel", "narrow", "keep another"} {
		t.Run(action, func(t *testing.T) {
			r := broker(t)
			src := attach(t, r.Handler(), true)
			request(t, src, 0, wire.Publish, wire.Message{Track: liveTrack, Alias: 7, Params: wire.Params{Priority: 128}})
			if kinds := frames(t, src, 0); len(kinds) != 2 || kinds[1] != wire.RequestUpdate {
				t.Fatal("expected an outstanding pause", kinds)
			}
			watch := func() *peer {
				p := attach(t, r.Handler(), true)
				request(t, p, 0, wire.SubscribeTracks, wire.Message{Track: wire.Track{Namespace: liveTrack.Namespace}, Params: wire.Params{Priority: 128}})
				return p
			}
			dst := watch()
			want := 2
			if action == "keep another" {
				watch()
				want++
			}
			if action == "narrow" {
				ns := []string{"s", "other"}
				dst.e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{ID: 2, Params: wire.Params{Priority: 128, Prefix: &ns}}))
			} else {
				dst.e.End(0, zmoq.ErrCanceled)
			}
			dst.run()
			src.e.Input(0, []byte{7, 1, 0})
			src.run()
			if kinds := frames(t, src, 0); len(kinds) != want || len(dst.b[1]) != 0 {
				t.Fatal("unexpected resume after watch change", kinds, dst.b)
			}
		})
	}
}

func TestSharedTrackWatchAdmission(t *testing.T) {
	for _, kind := range []uint64{wire.SubscribeTracks, wire.Subscribe} {
		r := broker(t)
		src := attach(t, r.Handler(), true)
		paused, live := attach(t, r.Handler(), true), attach(t, r.Handler(), true)
		prefix := wire.Track{Namespace: liveTrack.Namespace}
		m := wire.Message{Track: prefix, Params: wire.Params{Priority: 128, Paused: true}}
		stream, want := uint64(1), uint64(wire.Publish)
		if kind == wire.Subscribe {
			m.Track, m.Params.Rendezvous = liveTrack, 60000
			stream, want = 0, wire.SubscribeOK
		}
		request(t, paused, 0, kind, m)
		request(t, live, 0, wire.SubscribeTracks, wire.Message{Track: prefix, Params: wire.Params{Priority: 128}})
		request(t, src, 0, wire.Publish, wire.Message{Track: liveTrack, Alias: 7, Params: wire.Params{Priority: 128}})
		paused.run()
		live.run()
		if kinds := frames(t, paused, stream); len(kinds) != 1 || kinds[0] != want {
			t.Fatal("paused subscriber", kind, kinds)
		}
		if kinds := frames(t, live, 1); len(kinds) != 1 || kinds[0] != wire.Publish {
			t.Fatal("missing live offer", kind, kinds)
		}
		if kinds := frames(t, src, 0); len(kinds) != 1 || kinds[0] != wire.RequestOK {
			t.Fatal("publisher paused despite active demand", kind, kinds)
		}
	}
}

func TestPausedTrackAtCapacity(t *testing.T) {
	r, err := relay.New(relay.Options{Consumers: 1, Authorize: func(zmoq.Session, zmoq.Track) bool { return true }})
	if err != nil {
		t.Fatal(err)
	}
	src := attach(t, r.Upstream(), false)
	keep, dst := attach(t, r.Downstream(), true), attach(t, r.Downstream(), true)
	request(t, keep, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Paused: true}})
	src.run()
	acceptLive(src, 0, 7, nil)
	src.e.Input(0, []byte{7, 1, 0})
	src.run()
	request(t, dst, 0, wire.SubscribeTracks, wire.Message{Track: wire.Track{Namespace: liveTrack.Namespace}, Params: wire.Params{Priority: 128}})
	src.run()
	if kinds := frames(t, dst, 0); len(kinds) != 2 || kinds[1] != wire.PublishSkipped || len(frames(t, src, 0)) != 2 {
		t.Fatal("expected a skip without resuming the source", kinds, src.b)
	}
}

func TestTrackFilterAtCapacity(t *testing.T) {
	r, err := relay.New(relay.Options{Consumers: 2, Authorize: func(zmoq.Session, zmoq.Track) bool { return true }})
	if err != nil {
		t.Fatal(err)
	}
	src := attach(t, r.Upstream(), false)
	keep := attach(t, r.Downstream(), true)
	keep.join()
	src.run()
	acceptLive(src, 0, 7, nil)
	keep.run()
	extra := attach(t, r.Downstream(), true)
	request(t, extra, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128}})

	// The track lacks property 2. Neither an offer nor a skip is due.
	dst := attach(t, r.Downstream(), true)
	fs := wire.Filters{{Kind: zmoq.FilterTrackProperty, Property: 2, Ranges: []wire.Range{{Start: 1, End: 1}}}}
	request(t, dst, 0, wire.SubscribeTracks, wire.Message{
		Track: wire.Track{Namespace: liveTrack.Namespace}, Params: wire.Params{Priority: 128, Filters: &fs},
	})
	if kinds := frames(t, dst, 0); len(kinds) != 1 || kinds[0] != wire.RequestOK || len(dst.b[1]) != 0 {
		t.Error("unexpected discovery", kinds, dst.b[1])
	}
	extra.e.End(0, zmoq.ErrClosed)
	extra.run()
	fs[0] = wire.RangeFilter{Kind: zmoq.FilterTrackProperty}
	dst.e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{ID: 2, Params: wire.Params{Priority: 128, Filters: &fs}}))
	dst.run()
	if kinds := frames(t, dst, 1); len(kinds) != 1 || kinds[0] != wire.Publish {
		t.Fatal("missing offer after removing the filter", kinds, frames(t, dst, 0))
	}
}

func TestSkippedPublication(t *testing.T) {
	r := broker(t)
	src := attach(t, r.Handler(), true)
	var session zmoq.Session
	h := r.Handler()
	h.OnReady = func(s zmoq.Session) { session = s }
	dst := attachWithLimits(t, h, true, zmoq.Limits{Requests: 1})
	reserved, err := session.TrackStatus(liveTrack, zmoq.Options{})
	if err != nil {
		t.Fatal(err)
	}
	dst.run()
	tr := wire.Track{Namespace: []string{"s", "a"}, Name: "v"}
	// Keep the source live while the other watch has no free request slot.
	other := attach(t, r.Handler(), true)
	for _, p := range []*peer{other, dst} {
		request(t, p, 0, wire.SubscribeTracks, wire.Message{Track: wire.Track{Namespace: liveTrack.Namespace}, Params: wire.Params{Priority: 128}})
	}
	publish := wire.Message{Track: tr, Alias: 7, Params: wire.Params{Priority: 128}}
	request(t, src, 0, wire.Publish, publish)
	other.run()
	other.e.Input(1, []byte{7, 1, 0})
	other.run()
	dst.run()
	if kinds := frames(t, dst, 0); len(kinds) != 2 || kinds[1] != wire.PublishSkipped {
		t.Fatal("missing skip", kinds)
	}
	if err := reserved.Cancel(); err != nil {
		t.Fatal(err)
	}
	dst.run()
	dst.e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{
		ID: 2, Params: wire.Params{Priority: 128, Prefix: &tr.Namespace},
	}))
	dst.run()
	if kinds := frames(t, dst, 0); len(kinds) != 3 || kinds[2] != wire.RequestOK || len(dst.b[5]) != 0 {
		t.Fatal("revived skipped track", kinds, dst.b[5])
	}
	finishSource(src, 0, 0)
	request(t, attach(t, r.Handler(), true), 0, wire.Publish, publish)
	dst.run()
	if kinds := frames(t, dst, 5); len(kinds) != 1 || kinds[0] != wire.Publish {
		t.Fatal("new publication skipped", kinds)
	}
}

func TestSkippedPublicationWaitsForCapacity(t *testing.T) {
	allow := true
	grant := func(_ zmoq.Session, tr zmoq.Track) bool { return allow || tr.Name != "revoked" }
	r, err := relay.New(relay.Options{Consumers: 80, Publishers: 2, Authorize: grant, AuthorizePublish: grant})
	if err != nil {
		t.Fatal(err)
	}
	src := attachWithLimits(t, r.Handler(), true, zmoq.Limits{Requests: 80})
	var session zmoq.Session
	h := r.Handler()
	h.OnReady = func(s zmoq.Session) { session = s }
	dst := attachWithLimits(t, h, true, zmoq.Limits{Requests: 3})
	for range 3 {
		if _, err := session.TrackStatus(liveTrack, zmoq.Options{}); err != nil {
			t.Fatal(err)
		}
	}
	request(t, dst, 0, wire.SubscribeTracks, wire.Message{Track: wire.Track{Namespace: liveTrack.Namespace}, Params: wire.Params{Priority: 128}})
	// Fill the watch's control queue without running the downstream owner.
	for j := range 70 {
		tr := wire.Track{Namespace: liveTrack.Namespace, Name: string(rune('A' + j))}
		props := []byte{2, 1}
		switch j {
		case 66:
			tr.Name = "published"
		case 67:
			tr.Name = "direct"
		case 68:
			tr.Name, props = "filtered", nil
		case 69:
			tr.Name = "revoked"
		}
		request(t, src, uint64(j)*4, wire.Publish, wire.Message{
			ID: uint64(j) * 2, Track: tr, Alias: uint64(j), Params: wire.Params{Priority: 128}, Properties: props,
		})
	}
	// Before the first capacity callback, the watcher publishes one track
	// and requests another directly. Two more lose eligibility independently.
	allow = false
	fs := wire.Filters{{Kind: zmoq.FilterTrackProperty, Property: 2, Ranges: []wire.Range{{Start: 1, End: 1}}}}
	dst.e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{ID: 2, Params: wire.Params{Priority: 128, Filters: &fs}}))
	dst.e.Remote(4, false)
	dst.e.Input(4, wire.AppendMessage(nil, wire.Publish, wire.Message{
		ID: 4, Track: wire.Track{Namespace: liveTrack.Namespace, Name: "published"}, Alias: 7,
		Params: wire.Params{Priority: 128, Paused: true}, Properties: []byte{2, 1},
	}))
	dst.e.Remote(8, false)
	dst.e.Input(8, wire.AppendMessage(nil, wire.Subscribe, wire.Message{
		ID: 6, Track: wire.Track{Namespace: liveTrack.Namespace, Name: "direct"}, Params: wire.Params{Priority: 128},
	}))
	for range 24 {
		dst.run()
	}
	if kinds := frames(t, dst, 4); len(kinds) != 1 || kinds[0] != wire.RequestOK {
		t.Fatal("publisher admission", kinds)
	}
	decisions := 0
	skipped := make(map[string]bool)
	for b := dst.b[0]; len(b) > 0; {
		k, body, n, code := wire.Frame(b)
		if code != 0 {
			t.Fatal(code)
		}
		b = b[n:]
		if k == wire.RequestOK {
			decisions++
			continue
		}
		m, code := wire.ParseMessage(k, 0, body)
		if k != wire.PublishSkipped || code != 0 || skipped[m.Track.Name] {
			t.Fatal(k, code, m.Track)
		}
		skipped[m.Track.Name] = true
	}
	if decisions != 2 || len(skipped) != 66 || dst.resets != 0 {
		t.Fatal(decisions, len(skipped), dst.resets)
	}
	for j := range 66 {
		if !skipped[string(rune('A'+j))] {
			t.Fatal("missing skip", j)
		}
	}
}

func TestWatchSessionRoles(t *testing.T) {
	r := broker(t)
	src, dst := attach(t, r.Handler(), true), attach(t, r.Handler(), true)
	for _, id := range []uint64{0, 2} {
		request(t, dst, 2*id, wire.SubscribeTracks, wire.Message{
			ID: id, Track: wire.Track{Namespace: liveTrack.Namespace}, Params: wire.Params{Priority: 128},
		})
	}
	request(t, dst, 8, wire.Subscribe, wire.Message{ID: 4, Track: liveTrack, Params: wire.Params{Priority: 128, Rendezvous: 60000}})
	request(t, src, 0, wire.Publish, wire.Message{Track: liveTrack, Alias: 7, Params: wire.Params{Priority: 128}})
	dst.run()
	if kinds := frames(t, dst, 8); len(kinds) != 1 || kinds[0] != wire.SubscribeOK || len(dst.b[1]) != 0 {
		t.Fatal("direct subscription", kinds, dst.b[1])
	}
	// Both watches still select a different track on this session.
	other := wire.Track{Namespace: liveTrack.Namespace, Name: "other"}
	request(t, src, 4, wire.Publish, wire.Message{ID: 2, Track: other, Alias: 8, Params: wire.Params{Priority: 128}})
	dst.run()
	parents := make(map[uint64]bool)
	for _, stream := range []uint64{1, 5} {
		k, body, _, c := wire.Frame(dst.b[stream])
		m, code := wire.ParseMessage(k, 0, body)
		if c != 0 || code != 0 || k != wire.Publish || m.Track.Name != other.Name || m.Params.TracksID == nil {
			t.Fatalf("watch offer %x", dst.b[stream])
		}
		parents[*m.Params.TracksID] = true
	}
	if !parents[0] || !parents[2] {
		t.Fatal("watch IDs", parents)
	}
}

// Queue more announcements than the response stream can admit in one turn.
func namespaceBurst(t *testing.T, grant func(zmoq.Session, zmoq.Track) bool) (*peer, *peer) {
	t.Helper()
	r, err := relay.New(relay.Options{Consumers: 72, Authorize: grant, AuthorizePublish: grant})
	if err != nil {
		t.Fatal(err)
	}
	limits := zmoq.Limits{Requests: 72}
	src := attachWithLimits(t, r.Handler(), true, limits)
	dst := attachWithLimits(t, r.Handler(), true, limits)
	request(t, dst, 0, wire.SubscribeNamespace, wire.Message{Params: wire.Params{Priority: 128}})
	for j := range 70 {
		request(t, src, uint64(4*j), wire.PublishNamespace, wire.Message{
			ID: uint64(2 * j), Track: wire.Track{Namespace: []string{"live", strconv.Itoa(j)}},
			Params: wire.Params{Priority: 128},
		})
	}
	return src, dst
}

// Replay the response in wire order. An accepted update narrows the
// prefix from the root to "live", so subsequent frames carry one suffix.
func namespaceView(t *testing.T, dst *peer, decisions int) map[string]bool {
	t.Helper()
	for range 20 {
		dst.run()
	}
	names := make(map[string]bool)
	accepted := 0
	for b := dst.b[0]; len(b) != 0; {
		k, body, n, code := wire.Frame(b)
		if code != 0 || n == 0 {
			t.Fatal("invalid frame", code)
		}
		b = b[n:]
		if k == wire.RequestOK {
			accepted++
			continue
		}
		m, code := wire.ParseMessage(k, 0, body)
		ns := m.Track.Namespace
		if accepted == 1 && len(ns) == 2 && ns[0] == "live" {
			ns = ns[1:]
		} else if accepted != 2 {
			t.Fatal("unexpected namespace", ns, accepted)
		}
		if code != 0 || len(ns) != 1 {
			t.Fatal("invalid suffix", ns, code)
		}
		name := ns[0]
		active, seen := names[name]
		switch {
		case k == wire.Namespace && !seen:
			names[name] = true
		case k == wire.NamespaceDone && active:
			names[name] = false
		default:
			t.Fatal("unexpected notification", k, ns)
		}
	}
	if dst.resets != 0 || accepted != decisions {
		t.Fatal("resets", dst.resets, "decisions", accepted)
	}
	return names
}

func TestNamespaceCapacity(t *testing.T) {
	src, dst := namespaceBurst(t, func(zmoq.Session, zmoq.Track) bool { return true })
	if names := namespaceView(t, dst, 1); len(names) != 70 {
		t.Fatal("announcements", len(names))
	}
	for j := range uint64(70) {
		src.e.Stopped(4*j, zmoq.ErrCanceled)
	}
	src.run()
	names := namespaceView(t, dst, 1)
	for j := range 70 {
		if active, ok := names[strconv.Itoa(j)]; !ok || active {
			t.Fatalf("missing announcement or withdrawal for %d", j)
		}
	}
}

func TestNamespaceRefreshWhileBlocked(t *testing.T) {
	allow := true
	src, dst := namespaceBurst(t, func(_ zmoq.Session, tr zmoq.Track) bool {
		return allow || len(tr.Namespace) != 2 || tr.Namespace[1] != "69"
	})
	// Narrow the prefix, revoke a pending name and withdraw one name on
	// each side of the admission boundary before the queue drains.
	request(t, src, 280, wire.PublishNamespace, wire.Message{
		ID: 140, Track: wire.Track{Namespace: []string{"other"}}, Params: wire.Params{Priority: 128},
	})
	allow = false
	src.e.Stopped(0, zmoq.ErrCanceled)
	src.e.Stopped(4*68, zmoq.ErrCanceled)
	src.run()
	prefix := []string{"live"}
	dst.e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{
		ID: 2, Params: wire.Params{Priority: 128, Prefix: &prefix},
	}))
	names := namespaceView(t, dst, 2)
	if active, ok := names["0"]; !ok || active || len(names) != 68 {
		t.Fatal("unexpected namespace set", names)
	}
	for j := 1; j <= 67; j++ {
		if !names[strconv.Itoa(j)] {
			t.Fatal("missing", j)
		}
	}
}

func TestNamespaceReplacementWhileBlocked(t *testing.T) {
	src, dst := namespaceBurst(t, func(zmoq.Session, zmoq.Track) bool { return true })
	src.e.Stopped(0, zmoq.ErrCanceled)
	src.run()
	// A new publisher for the same name arrives before the withdrawal
	// is admitted. Only its departure should become visible.
	request(t, src, 280, wire.PublishNamespace, wire.Message{
		ID: 140, Track: wire.Track{Namespace: []string{"live", "0"}}, Params: wire.Params{Priority: 128},
	})
	if names := namespaceView(t, dst, 1); !names["0"] || len(names) != 70 {
		t.Fatal("lost replacement", names)
	}
	src.e.Stopped(280, zmoq.ErrCanceled)
	src.run()
	if names := namespaceView(t, dst, 1); names["0"] {
		t.Fatal("stale replacement", names)
	}
}

func TestNamespaceLimit(t *testing.T) {
	r := broker(t)
	src := attach(t, r.Handler(), true)
	dst := attachWithLimits(t, r.Handler(), true, zmoq.Limits{Requests: 1})
	request(t, dst, 0, wire.SubscribeNamespace, wire.Message{
		Track: wire.Track{Namespace: liveTrack.Namespace}, Params: wire.Params{Priority: 128},
	})
	for j, name := range []string{"a", "b"} {
		request(t, src, uint64(4*j), wire.PublishNamespace, wire.Message{
			ID: uint64(2 * j), Track: wire.Track{Namespace: []string{"s", name}}, Params: wire.Params{Priority: 128},
		})
		dst.run()
	}
	if kinds := frames(t, dst, 0); len(kinds) != 2 || kinds[1] != wire.Namespace || dst.resets != 1 {
		t.Fatal("name limit", kinds, dst.resets)
	}
}

func TestPrefixPublishAndRendezvous(t *testing.T) {
	r := broker(t)
	first := attach(t, r.Handler(), true)
	watch := attach(t, r.Handler(), true)
	src := attach(t, r.Handler(), true)
	tr := wire.Track{Namespace: []string{"s", "a"}, Name: "v"}
	request(t, first, 0, wire.Subscribe, wire.Message{Track: tr, Params: wire.Params{Rendezvous: 10000, Priority: 128}})
	if len(first.b[0]) != 0 {
		t.Fatal("early acknowledgment")
	}
	request(t, watch, 0, wire.SubscribeTracks, wire.Message{Track: wire.Track{Namespace: []string{"s"}}, Params: wire.Params{Priority: 128}})
	request(t, src, 0, wire.Publish, wire.Message{Track: tr, Alias: 3, Params: wire.Params{Priority: 128}, Properties: []byte{14, 6}})
	first.run()
	watch.run()
	typ, body, _, c := wire.Frame(watch.b[1])
	m, c2 := wire.ParseMessage(typ, 0, body)
	if c != 0 || c2 != 0 || typ != wire.Publish || m.Params.TracksID == nil || *m.Params.TracksID != 0 || m.Track.Name != "v" {
		t.Fatalf("publish %x", watch.b[1])
	}
	if kind, _, _, c := wire.Frame(first.b[0]); c != 0 || kind != wire.SubscribeOK {
		t.Fatal("missing subscribe", first.b[0])
	}
	watch.e.Input(1, []byte{7, 1, 0})
	src.e.Remote(6, true)
	b := []byte{0x59, 3, 1, 6, 0, 2, 120, 17, 1, 42}
	src.e.Input(6, b)
	src.e.End(6, nil)
	src.e.Input(0, []byte{11, 3, 2, 1, 0})
	src.e.End(0, nil)
	src.run()
	b[1] = 0
	for _, p := range []*peer{watch, first} {
		p.run()
		if !bytes.Equal(p.b[7], b) {
			t.Fatalf("payload %x", p.b[7])
		}
	}
}
func TestPauseDuringBackpressure(t *testing.T) {
	r := broker(t)
	src := attach(t, r.Upstream(), false)
	p := attach(t, r.Downstream(), true)
	request(t, p, 0, wire.Subscribe, wire.Message{Track: wire.Track{Namespace: []string{"s"}, Name: "v"}, Params: wire.Params{Priority: 128}})
	src.run()
	src.e.Input(0, []byte{4, 2, 7, 0})
	p.run()
	p.slow = true
	src.e.Remote(7, true)
	src.e.Input(7, []byte{16, 7, 1, 128, 0, 1, 9})
	p.run()
	update := func(id uint64, paused bool) {
		p.e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{ID: id, Params: wire.Params{Priority: 128, Paused: paused}, Present: wire.Pause}))
		p.run()
		src.run()
		src.e.Input(0, []byte{7, 1, 0})
	}
	update(2, true)
	if p.resets != 1 {
		t.Fatal(p.resets)
	}
	src.e.End(7, nil)
	p.run()
	p.slow = false
	update(4, false)
	src.e.Remote(11, true)
	src.e.Input(11, []byte{16, 7, 2, 128, 0, 1, 42})
	src.e.End(11, nil)
	p.run()
	if !bytes.Equal(p.b[11], []byte{16, 0, 2, 128, 0, 1, 42}) {
		t.Fatal(p.b)
	}
}

func TestPublisherOwnership(t *testing.T) {
	r := broker(t)
	src := attach(t, r.Handler(), true)
	other := attach(t, r.Handler(), true)
	m := wire.Message{Track: wire.Track{Namespace: []string{"s"}}, Params: wire.Params{Priority: 128}}
	request(t, src, 0, wire.PublishNamespace, m)
	if k, _, _, _ := wire.Frame(src.b[0]); k != wire.RequestOK {
		t.Fatal(k)
	}
	m.Track.Namespace = []string{"s", "a"}
	request(t, other, 0, wire.PublishNamespace, m)
	if k, _, _, _ := wire.Frame(other.b[0]); k != wire.RequestError {
		t.Fatal(k)
	}
	src.e.Stopped(0, zmoq.ErrCanceled)
	src.run()
	m.ID = 2
	request(t, other, 4, wire.PublishNamespace, m)
	if k, _, _, _ := wire.Frame(other.b[4]); k != wire.RequestOK {
		t.Fatal(k)
	}
}
func TestImmediateFetchUsesNoUpstreamCredit(t *testing.T) {
	r := broker(t)
	src := attach(t, r.Upstream(), false)
	p := attach(t, r.Downstream(), true)
	p.join()
	src.run()
	src.e.Input(0, []byte{4, 5, 7, 1, 9, 5, 3})
	p.run()
	req := wire.Message{ID: 2, Track: wire.Track{Namespace: []string{"s"}, Name: "v"}, Params: wire.Params{Priority: 128, Immediate: true}}
	request(t, p, 4, wire.Fetch, req)
	src.run()
	if src.id != 4 {
		t.Fatal("opened upstream fetch")
	}
	h, n, c := wire.ParseFetchHeader(p.b[7])
	if c != 0 || h != 2 {
		t.Fatal(p.b[7])
	}
	rec, _, c := wire.ParseRecord(p.b[7][n:], wire.Cursor{})
	if c != 0 || rec.Marker != wire.TimedOut || rec.Group != 5 || rec.Object != 3 {
		t.Fatal(rec, c)
	}
}
func TestRendezvousExpiry(t *testing.T) {
	r := broker(t)
	p := attach(t, r.Handler(), true)
	request(t, p, 0, wire.Subscribe, wire.Message{Track: wire.Track{Namespace: []string{"s"}, Name: "v"}, Params: wire.Params{Priority: 128, Rendezvous: 50}})
	p.e.Step(time.Now().Add(time.Second))
	p.run()
	k, b, _, c := wire.Frame(p.b[0])
	failure, fc := wire.ParseFailure(b, false, false)
	if k != wire.RequestError || c != 0 || fc != 0 || failure.Code != 2 {
		t.Fatal(k, c, fc, failure)
	}
}
