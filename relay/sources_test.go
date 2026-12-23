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

var liveTrack = wire.Track{Namespace: []string{"s"}, Name: "v"}

func acceptLive(p *peer, id, alias uint64, last *wire.Location) {
	p.e.Input(id, wire.AppendMessage(nil, wire.SubscribeOK, wire.Message{Alias: alias, Params: wire.Params{Priority: 128, Largest: last}}))
	p.run()
}

func sendGroup(p *peer, id, alias, group uint64, payload byte) {
	b := wire.AppendGroup(nil, wire.Subgroup{Group: group, Alias: alias, Priority: 128, First: true})
	b = wire.AppendObject(b, wire.Header{Size: 1}, false)
	p.e.Remote(id, true)
	p.e.Input(id, append(b, payload))
	p.e.End(id, nil)
	p.run()
}

func TestReorderedDelivery(t *testing.T) {
	r := broker(t)
	src := attach(t, r.Upstream(), false)
	all := attach(t, r.Downstream(), true)
	next := attach(t, r.Downstream(), true)
	all.join()
	src.run()
	acceptLive(src, 0, 7, &wire.Location{Group: 10, Object: 1})
	request(t, next, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Filter: wire.Filter{Mode: zmoq.Next}}})
	sendGroup(src, 7, 7, 8, 42)
	all.run()
	next.run()
	if b := all.b[7]; len(b) == 0 || b[len(b)-1] != 42 {
		t.Fatalf("missing late object %x", b)
	}
	if len(next.b[7]) != 0 {
		t.Fatalf("filtered group opened a stream %x", next.b[7])
	}
	sendGroup(src, 11, 7, 11, 43)
	next.run()
	if b := next.b[7]; len(b) == 0 || b[len(b)-1] != 43 {
		t.Fatalf("missing next object %x", b)
	}
}

func TestNewSubscriberWaitsForCurrentLocation(t *testing.T) {
	r := broker(t)
	src := attach(t, r.Handler(), true)
	sub := attach(t, r.Handler(), true)
	request(t, src, 0, wire.Publish, wire.Message{Track: liveTrack, Alias: 7, Params: wire.Params{Priority: 128, Paused: true, Largest: &wire.Location{Group: 1}}})
	sub.join()
	src.run()
	sub.run()
	if len(sub.b[0]) != 0 {
		t.Fatal("stale location accepted before resume")
	}
	last := wire.Location{Group: 8, Object: 3}
	src.e.Input(0, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128, Largest: &last}}))
	sub.run()
	k, b, _, code := wire.Frame(sub.b[0])
	m, c := wire.ParseMessage(k, wire.Subscribe, b)
	if code != 0 || c != 0 || k != wire.SubscribeOK || m.Params.Largest == nil || *m.Params.Largest != last {
		t.Fatalf("stale response %x", sub.b[0])
	}
}

func TestPublisherPauseUpdate(t *testing.T) {
	r := broker(t)
	src := attach(t, r.Handler(), true)
	first := attach(t, r.Handler(), true)
	request(t, first, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Rendezvous: 30000}})
	request(t, src, 0, wire.Publish, wire.Message{Track: liveTrack, Alias: 7, Params: wire.Params{Priority: 128}})
	first.run()
	if kinds := frames(t, first, 0); len(kinds) != 1 || kinds[0] != wire.SubscribeOK {
		t.Fatal("first subscriber", kinds)
	}
	src.b[0] = nil
	src.e.Input(0, []byte{2, 4, 2, 1, 17, 1}) // Publisher pauses.
	src.run()
	next := attach(t, r.Handler(), true)
	next.join()
	src.run()
	next.run()
	// The relay must acknowledge the pause, then request exactly one resume.
	if !bytes.Equal(src.b[0], []byte{7, 1, 0, 2, 4, 1, 1, 17, 0}) || len(next.b[0]) != 0 {
		t.Fatalf("upstream %x, premature acceptance %x", src.b[0], next.b[0])
	}
	last := wire.Location{Group: 5, Object: 2}
	src.e.Input(0, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128, Largest: &last}}))
	next.run()
	k, b, _, c := wire.Frame(next.b[0])
	m, code := wire.ParseMessage(k, wire.Subscribe, b)
	if c != 0 || code != 0 || k != wire.SubscribeOK || m.Params.Largest == nil || *m.Params.Largest != last {
		t.Fatalf("missing or stale location after resume %x", next.b[0])
	}
}

func TestMissingPublisher(t *testing.T) {
	p := attach(t, broker(t).Handler(), true)
	p.join()
	k, b, _, c := wire.Frame(p.b[0])
	why, code := wire.ParseFailure(b, false, false)
	if c != 0 || code != 0 || k != wire.RequestError || why.Code != 0x10 {
		t.Fatalf("missing publisher %x", p.b[0])
	}
}

func TestRecheckBeforeDownstreamAcceptance(t *testing.T) {
	for _, watched := range []bool{false, true} {
		var denied, direct zmoq.Session
		r, err := relay.New(relay.Options{Authorize: func(s zmoq.Session, _ zmoq.Track) bool { return s != denied }})
		if err != nil {
			t.Fatal(err)
		}
		src := attach(t, r.Upstream(), false)
		h := r.Downstream()
		h.OnReady = func(s zmoq.Session) { direct = s }
		dst := attach(t, h, true)
		dst.join()
		src.run()
		var watch *peer
		if watched {
			watch = attach(t, r.Downstream(), true)
			request(t, watch, 0, wire.SubscribeTracks, wire.Message{Track: wire.Track{Namespace: liveTrack.Namespace}, Params: wire.Params{Priority: 128}})
		}
		denied = direct
		acceptLive(src, 0, 7, nil)
		dst.run()
		if !bytes.HasPrefix(dst.b[0], []byte{wire.RequestError}) {
			t.Fatalf("delayed acceptance after withdrawal %x", dst.b[0])
		}
		if !watched {
			if src.resets != 1 {
				t.Fatal("unused source still active", src.b)
			}
			continue
		}
		watch.run()
		if kinds := frames(t, watch, 1); len(kinds) != 1 || kinds[0] != wire.Publish || src.resets != 0 {
			t.Fatal("refusal interrupted the watch", kinds, src.resets)
		}
		watch.e.Input(1, []byte{7, 1, 0})
		sendGroup(src, 7, 7, 1, 42)
		watch.run()
		if b := watch.b[7]; len(b) != 7 || b[6] != 42 {
			t.Fatalf("watch delivery %x", b)
		}
	}
}

func replicas(t *testing.T) *relay.Relay {
	t.Helper()
	allow := func(zmoq.Session, zmoq.Track) bool { return true }
	r, err := relay.New(relay.Options{Publishers: 2, Authorize: allow, AuthorizePublish: allow})
	if err != nil {
		t.Fatal(err)
	}
	return r
}
func announce(t testing.TB, p *peer) {
	t.Helper()
	request(t, p, 0, wire.PublishNamespace, wire.Message{Track: wire.Track{Namespace: liveTrack.Namespace}, Params: wire.Params{Priority: 128}})
}
func finishSource(p *peer, id, count uint64) {
	p.e.Input(id, wire.AppendResult(nil, wire.PublishDone, 2, count, ""))
	p.e.End(id, nil)
	p.run()
}
func frames(t *testing.T, p *peer, id uint64) []uint64 {
	t.Helper()
	var kinds []uint64
	for b := p.b[id]; len(b) != 0; {
		k, _, n, c := wire.Frame(b)
		if c != 0 {
			t.Fatalf("bad frame %x", b)
		}
		kinds = append(kinds, k)
		b = b[n:]
	}
	return kinds
}
func TestReplicaDelta(t *testing.T) {
	r := replicas(t)
	src, dst := attach(t, r.Handler(), true), attach(t, r.Handler(), true)
	announce(t, src)
	dst.join()
	src.run()
	acceptLive(src, 1, 8, nil)
	dst.run()
	// The same upstream stream proves that object 2 follows object 0
	// in this subgroup, even when both arrive before the first write.
	src.e.Remote(6, true)
	src.e.Input(6, []byte{16, 8, 1, 128, 0, 1, 42, 1, 1, 44})
	src.e.End(6, nil)
	src.run()
	dst.run()
	if dst.resets != 0 || dst.fins != 1 || !bytes.HasSuffix(dst.b[7], []byte{42, 1, 0, 1, 44}) {
		t.Fatal("same stream delta", dst.resets, dst.fins, dst.b)
	}
}

func TestReplicaContinuity(t *testing.T) {
	for _, tc := range []struct {
		name string
		next byte
		held bool
	}{
		{"consecutive", 1, false},
		{"gap", 2, false},
		{"queued before predecessor", 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := replicas(t)
			a, b := attach(t, r.Handler(), true), attach(t, r.Handler(), true)
			dst := attachWithLimits(t, r.Handler(), true, zmoq.Limits{Subgroups: 1})
			announce(t, a)
			dst.join()
			a.run()
			acceptLive(a, 1, 8, nil)
			dst.run()
			if tc.held {
				dst.hold = 7
			}
			a.e.Remote(6, true)
			a.e.Input(6, []byte{16, 8, 1, 128, 0, 1, 42})
			dst.run()
			announce(t, b)
			acceptLive(b, 1, 9, &wire.Location{Group: 1, Object: uint64(tc.next - 1)})
			b.e.Remote(6, true)
			b.e.Input(6, []byte{16, 9, 1, 128, tc.next, 1, 42 + tc.next})
			dst.run()
			a.e.Input(6, []byte{0, 1, 43})
			dst.run()
			if tc.held {
				if !bytes.Equal(dst.loan, []byte{42}) || dst.resets != 0 || dst.uni != 11 {
					t.Fatal("interrupted borrow", dst.loan, dst.resets, dst.uni)
				}
				dst.b[7] = append(dst.b[7], dst.loan...)
				dst.hold = 0
				dst.e.Written(7, len(dst.loan), nil)
				dst.run()
			}
			continuous := tc.next == 1 || tc.held
			if continuous {
				want := []byte{0x11, 0, 1, 128, 0, 0, 1, 42, 0, 0, 1, 43}
				if tc.held {
					// Both transitions are consecutive before 0 settles.
					want = append(want, 0, 0, 1, 44)
				}
				if dst.resets != 0 || dst.uni != 11 || !bytes.Equal(dst.b[7], want) {
					t.Fatal("consecutive replica", dst.resets, dst.b)
				}
			} else if dst.resets != 2 || !bytes.HasSuffix(dst.b[7], []byte{42}) ||
				!bytes.HasSuffix(dst.b[11], []byte{44}) || !bytes.HasSuffix(dst.b[15], []byte{43}) {
				t.Fatal("unproven gap", dst.resets, dst.b)
			}
			if tc.next == 2 {
				// Both publishers finish at object 2. Its second copy
				// must not reopen a downstream stream.
				a.e.Input(6, []byte{0, 1, 44})
			}
			a.e.End(6, nil)
			b.e.End(6, nil)
			a.run()
			b.run()
			dst.run()
			if continuous {
				if dst.fins != 1 || dst.resets != 0 || dst.uni != 11 {
					t.Fatal("subgroup completion", dst.fins, dst.resets)
				}
			} else if dst.fins != 0 || dst.resets != 3 {
				t.Fatal("subgroup completion", dst.fins, dst.resets)
			}
			sendGroup(a, 10, 8, 2, 45)
			dst.run()
			if len(frames(t, dst, 0)) != 1 || !bytes.HasSuffix(dst.b[dst.uni-4], []byte{45}) {
				t.Fatal("lost subscription", dst.b)
			}
		})
	}
}

func TestReplicaNamespaceAndWithdrawal(t *testing.T) {
	r := replicas(t)
	first := attach(t, r.Handler(), true)
	second := attach(t, r.Handler(), true)
	third := attach(t, r.Handler(), true)
	sub := attach(t, r.Handler(), true)
	request(t, sub, 4, wire.SubscribeNamespace, wire.Message{ID: 2, Params: wire.Params{Priority: 128}})
	announce(t, first)
	sub.join()
	first.run()
	if k, _, _, _ := wire.Frame(first.b[1]); k != wire.Subscribe {
		t.Fatal(first.b)
	}
	acceptLive(first, 1, 8, nil)
	sub.run()
	announce(t, second)
	announce(t, third)
	if k, _, _, _ := wire.Frame(second.b[1]); k != wire.Subscribe {
		t.Fatal("missing subscription to new publisher", second.b)
	}
	if k, _, _, _ := wire.Frame(third.b[0]); k != wire.RequestError {
		t.Fatal("third publisher", third.b)
	}
	acceptLive(second, 1, 9, nil)
	sendGroup(first, 6, 8, 2, 42)
	sub.run()
	sendGroup(second, 6, 9, 2, 42)
	sub.run()
	if sub.uni != 11 {
		t.Fatalf("duplicate forwarded %x", sub.b)
	}
	first.e.Stopped(0, zmoq.ErrCanceled)
	finishSource(first, 1, 1)
	sub.run()
	if k := frames(t, sub, 4); len(k) != 2 || k[1] != wire.Namespace {
		t.Fatal(k)
	}
	if k := frames(t, sub, 0); len(k) != 1 || k[0] != wire.SubscribeOK {
		t.Fatal(k)
	}
	sendGroup(second, 10, 9, 3, 43)
	sub.run()
	if b := sub.b[11]; len(b) == 0 || b[len(b)-1] != 43 {
		t.Fatal("second publisher", sub.b)
	}
	second.e.Stopped(0, zmoq.ErrCanceled)
	finishSource(second, 1, 2)
	sub.run()
	if k := frames(t, sub, 4); len(k) != 3 || k[2] != wire.NamespaceDone {
		t.Fatal(k)
	}
	if k := frames(t, sub, 0); len(k) != 2 || k[1] != wire.PublishDone {
		t.Fatal(k)
	}
}

func TestReplicaPendingAfterRefusal(t *testing.T) {
	r := replicas(t)
	first := attach(t, r.Handler(), true)
	second := attach(t, r.Handler(), true)
	dst := attach(t, r.Handler(), true)
	announce(t, first)
	announce(t, second)
	dst.join()
	first.run()
	second.run()
	first.e.Input(1, wire.AppendFailure(wire.Failure{Code: 0x10}))
	first.e.End(1, nil)
	first.run()
	dst.run()
	if len(dst.b[0]) != 0 {
		t.Fatal("other source pending", dst.b)
	}
	acceptLive(second, 1, 3, nil)
	dst.run()
	if k := frames(t, dst, 0); len(k) != 1 || k[0] != wire.SubscribeOK {
		t.Fatal(k)
	}
	dst.e.Stopped(0, zmoq.ErrCanceled)
	dst.run()
	second.run()
	if second.stops != 1 {
		t.Fatal("last subscriber did not cancel upstream", second.stops)
	}
}

func TestPushLifetime(t *testing.T) {
	r := replicas(t)
	first := attach(t, r.Handler(), true)
	m := wire.Message{Track: liveTrack, Alias: 7, Params: wire.Params{Priority: 128}, Properties: []byte{4, 20}}
	request(t, first, 0, wire.Publish, m)
	for _, tc := range []struct {
		limit byte
		want  uint64
	}{{10, wire.RequestError}, {30, wire.RequestOK}} {
		next := attach(t, r.Handler(), true)
		m.Properties = []byte{4, tc.limit}
		request(t, next, 0, wire.Publish, m)
		if k, _, _, code := wire.Frame(next.b[0]); code != 0 || k != tc.want {
			t.Fatal(tc.limit, next.b)
		}
	}
}

func TestReplicaWithStricterLifetime(t *testing.T) {
	r := replicas(t)
	first := attach(t, r.Handler(), true)
	second := attach(t, r.Handler(), true)
	dst := attach(t, r.Handler(), true)
	announce(t, first)
	announce(t, second)
	dst.join()
	first.run()
	second.run()
	acceptLive(first, 1, 4, nil)
	second.e.Input(1, wire.AppendMessage(nil, wire.SubscribeOK, wire.Message{
		Alias: 5, Params: wire.Params{Priority: 128}, Properties: []byte{4, 0},
	}))
	second.run()
	sendGroup(first, 6, 4, 1, 42)
	dst.run()
	if b := dst.b[7]; second.stops != 1 || len(b) == 0 || b[len(b)-1] != 42 {
		t.Fatal(second.stops, dst.b)
	}
}

func replicaPeers(t *testing.T) (first, second, dst *peer) {
	t.Helper()
	r := replicas(t)
	first = attach(t, r.Handler(), true)
	second = attach(t, r.Handler(), true)
	dst = attach(t, r.Handler(), true)
	announce(t, first)
	announce(t, second)
	dst.join()
	first.run()
	second.run()
	acceptLive(first, 1, 4, nil)
	acceptLive(second, 1, 5, nil)
	return first, second, dst
}

func TestReplicaRecovery(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		write, hold, unmarked bool
	}{
		{name: "before write"},
		{name: "after write", write: true},
		{name: "during write", write: true, hold: true},
		{name: "unmarked stream", unmarked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b, dst := replicaPeers(t)
			dst.run()
			if tc.hold {
				dst.hold = 7
			}
			header := byte(0x50)
			if tc.unmarked {
				header = 0x10
			}
			a.e.Remote(6, true)
			a.e.Input(6, []byte{header, 4, 3, 128, 0, 1, 42, 0, 1, 43})
			if tc.write {
				dst.run()
			}
			a.e.End(6, zmoq.ErrCanceled)
			a.run()
			dst.run()
			b.e.Remote(6, true)
			b.e.Input(6, []byte{header, 5, 3, 128, 0, 1, 42, 0, 1, 43, 0, 1, 44})
			b.e.End(6, nil)
			b.run()
			dst.run()
			if tc.hold {
				// Reset interrupts the old stream. Its result still owns the loan.
				if !bytes.Equal(dst.loan, []byte{42}) || dst.resets != 1 || dst.uni != 11 {
					t.Fatalf("loan %x, resets %d, next stream %d", dst.loan, dst.resets, dst.uni)
				}
				dst.hold = 0
				dst.e.Written(7, 1, nil)
				dst.run()
			}
			want := []byte{header | 1, 0, 3, 128, 0, 0, 1, 42, 0, 0, 1, 43, 0, 0, 1, 44}
			if !bytes.Equal(dst.b[dst.uni-4], want) || dst.fins != 1 || len(frames(t, dst, 0)) != 1 {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestReplicaSubscriberCoverage(t *testing.T) {
	r := replicas(t)
	src, first := subscribedPair(t, r, zmoq.Limits{})
	sendGroup(src, 7, 7, 3, 42)
	first.run()
	late := attach(t, r.Downstream(), true)
	late.join()
	sendGroup(src, 11, 7, 3, 42)
	first.run()
	late.run()
	want := []byte{0x51, 0, 3, 128, 0, 0, 1, 42}
	for _, dst := range []*peer{first, late} {
		if !bytes.Equal(dst.b[7], want) || dst.fins != 1 || dst.resets != 0 || dst.uni != 11 {
			t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
		}
	}
}

func TestReplicaImmutableProperties(t *testing.T) {
	pairs := []byte{11, 2, 16, 1}
	for _, tc := range []struct {
		name     string
		a, b     []byte
		conflict bool
	}{
		{"mutable neighbors", pairs, []byte{1, 1, 'm', 7, 0, 3, 2, 16, 1, 1, 1}, false},
		{"different value", pairs, []byte{11, 2, 16, 2}, true},
		{"same value encoded differently", pairs, []byte{11, 3, 16, 0x80, 1}, true},
		{"removed", pairs, nil, true},
		{"added empty", nil, []byte{11, 0}, true},
	} {
		for _, mode := range []string{"subgroup", "datagram"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				a, b, dst := replicaPeers(t)
				send := func(src *peer, alias uint64, props []byte) {
					t.Helper()
					if !wire.ValidProperties(props, nil) {
						t.Fatalf("invalid property list %x", props)
					}
					g := wire.Subgroup{Alias: alias, Group: 1, Priority: 128, First: true, Properties: true}
					h := wire.Header{Size: 1, Properties: props}
					if mode == "datagram" {
						src.e.Datagram(append(wire.AppendDatagramObject(nil, g, h), 42))
					} else {
						raw := wire.AppendObject(wire.AppendGroup(nil, g), h, true)
						src.e.Remote(6, true)
						src.e.Input(6, append(raw, 42))
						src.e.End(6, nil)
					}
					src.run()
					dst.run()
				}
				send(a, 4, tc.a)
				send(b, 5, tc.b)
				if mode == "datagram" {
					if dst.datagrams != 1 {
						t.Fatal("expected one downstream datagram", dst.datagrams)
					}
				} else if dst.uni != 11 || !bytes.HasSuffix(dst.b[7], []byte{42}) {
					t.Fatal("expected one downstream subgroup", dst.b)
				}
				k, _, n, c := wire.Frame(dst.b[0])
				if k != wire.SubscribeOK || c != 0 {
					t.Fatal(dst.b)
				}
				tail := dst.b[0][n:]
				k, body, _, c := wire.Frame(tail)
				if tc.conflict {
					if k != wire.PublishDone || c != 0 || len(body) == 0 || body[0] != 0x12 {
						t.Fatalf("missing MALFORMED_TRACK, got %x", tail)
					}
				} else if len(tail) != 0 {
					t.Fatalf("mutable change ended track: %x", tail)
				}
			})
		}
	}
}

func TestReplicaConflictStopsOnlyTrack(t *testing.T) {
	first, second, dst := replicaPeers(t)
	sendGroup(first, 6, 4, 1, 1)
	dst.run()
	sendGroup(second, 6, 5, 1, 2)
	dst.run()
	_, _, n, _ := wire.Frame(dst.b[0])
	k, b, _, c := wire.Frame(dst.b[0][n:])
	if k != wire.PublishDone || c != 0 || b[0] != 0x12 {
		t.Fatal("missing malformed track", dst.b)
	}
	if dst.uni != 11 {
		t.Fatal("conflicting payload forwarded")
	}
	request(t, dst, 4, wire.Subscribe, wire.Message{ID: 2, Track: wire.Track{Namespace: liveTrack.Namespace, Name: "another"}, Params: wire.Params{Priority: 128}})
	second.run()
	if k, _, _, _ := wire.Frame(second.b[5]); k != wire.Subscribe {
		t.Fatal("another track failed", second.b)
	}
}

func TestCoalescedPauseAndPriority(t *testing.T) {
	r := broker(t)
	src := attach(t, r.Upstream(), false)
	first := attach(t, r.Downstream(), true)
	second := attach(t, r.Downstream(), true)
	first.join()
	src.run()
	acceptLive(src, 0, 7, nil)
	request(t, second, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 1}})
	src.run()
	if k := frames(t, src, 0); len(k) != 2 || k[1] != wire.RequestUpdate {
		t.Fatal(k)
	}
	second.e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{ID: 2, Present: wire.Pause, Params: wire.Params{Priority: 128, Paused: true}}))
	second.run()
	src.run()
	if k := frames(t, src, 0); len(k) != 2 {
		t.Fatalf("concurrent updates %v", k)
	}
	src.e.Input(0, []byte{7, 1, 0})
	src.run()
	if k := frames(t, src, 0); len(k) != 3 || k[2] != wire.RequestUpdate {
		t.Fatal(k)
	}
	src.e.Input(0, []byte{7, 1, 0})
	src.run()
	if k := frames(t, src, 0); len(k) != 3 {
		t.Fatal(k)
	}
}

func TestReplicaWindow(t *testing.T) {
	for _, window := range []int{1, 3, 32} {
		allow := func(zmoq.Session, zmoq.Track) bool { return true }
		r, err := relay.New(relay.Options{Publishers: 2, Objects: window, Authorize: allow, AuthorizePublish: allow})
		if err != nil {
			t.Fatal(err)
		}
		a := attach(t, r.Handler(), true)
		b := attach(t, r.Handler(), true)
		dst := attach(t, r.Handler(), true)
		announce(t, a)
		announce(t, b)
		dst.join()
		a.run()
		b.run()
		acceptLive(a, 1, 7, nil)
		acceptLive(b, 1, 8, nil)
		dst.run()
		send := func(p *peer, alias uint64, id int) {
			p.e.Datagram(wire.AppendDatagram(nil, wire.Subgroup{Alias: alias, Group: 1, Priority: 1}, uint64(id), []byte{42}))
		}
		for id := range 1024 {
			send(a, 7, id)
			send(b, 8, max(0, id-window+1))
			if dst.datagrams != id+1 {
				t.Fatalf("window %d, object %d received %d", window, id, dst.datagrams)
			}
		}
		send(b, 8, 0)
		if dst.datagrams != 1025 {
			t.Fatalf("window %d retained evicted object", window)
		}
	}
}

func TestNewGroupCoalescing(t *testing.T) {
	t.Run("empty", func(t *testing.T) { newGroupCoalescing(t, nil) })
	t.Run("known", func(t *testing.T) { newGroupCoalescing(t, &wire.Location{Group: 1}) })
}

func newGroupCoalescing(t *testing.T, last *wire.Location) {
	r := broker(t)
	src := attach(t, r.Upstream(), false)
	p := attach(t, r.Downstream(), true)
	p.join()
	src.run()
	src.e.Input(0, wire.AppendMessage(nil, wire.SubscribeOK, wire.Message{Alias: 7, Params: wire.Params{Priority: 128, Largest: last}, Properties: []byte{48, 1}}))
	p.run()
	join := func() {
		other := attach(t, r.Downstream(), true)
		request(t, other, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, NewGroup: new(uint64(0))}})
		src.run()
	}
	join()
	src.e.Input(0, []byte{7, 1, 0})
	join()
	if k := frames(t, src, 0); len(k) != 2 || k[1] != wire.RequestUpdate {
		t.Fatalf("duplicate new group %v", k)
	}
	sendGroup(src, 7, 7, 2, 42)
	join()
	if k := frames(t, src, 0); len(k) != 3 || k[2] != wire.RequestUpdate {
		t.Fatalf("new group lost %v", k)
	}
}
