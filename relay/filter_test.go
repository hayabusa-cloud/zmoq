// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package relay_test

import (
	"bytes"
	"testing"
	"time"

	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/wire"
)

func updateFilter(t *testing.T, dst *peer, f wire.Filter) {
	t.Helper()
	msg := wire.Message{ID: 2, Params: wire.Params{Priority: 128, Filter: f}, Present: wire.LocationFilter}
	dst.e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, msg))
	dst.run()
	if kinds := frames(t, dst, 0); len(kinds) != 2 || kinds[1] != wire.RequestOK {
		t.Fatal(kinds)
	}
}

func TestRelayFilterPressure(t *testing.T) {
	bytesWait := zmoq.Limits{PendingBytes: 1}
	for _, tc := range []struct {
		name                   string
		limits                 zmoq.Limits
		update, partial, leave bool
	}{
		{name: "queued bytes", limits: bytesWait, update: true},
		{name: "queued sender", limits: zmoq.Limits{Subgroups: 1}, update: true},
		{name: "full pool", limits: bytesWait},
		{name: "partial input", limits: bytesWait, partial: true},
		{name: "update during input", limits: bytesWait, partial: true, update: true},
		{name: "last reader leaves", limits: bytesWait, partial: true, leave: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := smallRelay(t)
			src := attach(t, r.Upstream(), false)
			dst := attachWithLimits(t, r.Downstream(), true, tc.limits)
			from := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 2}}
			params := wire.Params{Priority: 128}
			if !tc.update {
				params.Filter = from
			}
			request(t, dst, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: params})
			var other *peer
			if tc.leave {
				other = attach(t, r.Downstream(), true)
				other.join()
			}
			src.run()
			acceptLive(src, 0, 7, nil)
			dst.run()

			// Group 2 pins one frame. Only group 3 needs the second.
			dst.blocked = 7
			sendGroup(src, 7, 7, 2, 42)
			dst.run()
			switch {
			case tc.partial:
				src.e.Remote(11, true)
				src.e.Input(11, []byte{16, 7, 1, 128, 0, 3, 99})
			case tc.update:
				sendGroup(src, 11, 7, 1, 44)
			default:
				sendGroup(src, 11, 7, 3, 43)
			}
			dst.run()
			if tc.update {
				updateFilter(t, dst, from)
			}
			if other != nil {
				other.run()
				other.e.Lost(zmoq.ErrCanceled)
				other.run()
			}
			if tc.partial || tc.update {
				sendGroup(src, 15, 7, 3, 43)
			} else {
				sendGroup(src, 15, 7, 1, 44)
			}
			dst.run()
			if tc.partial {
				// The old suffix must not overwrite the reused frame.
				src.e.Input(11, []byte{98, 97})
				src.e.End(11, nil)
				src.run()
			}
			dst.blocked = 0
			dst.e.Writable(7)
			dst.run()
			if b := dst.b[11]; len(b) != 7 || b[6] != 43 || dst.resets != 0 {
				t.Fatalf("group 3 lost, output %x resets %d", dst.b, dst.resets)
			}
		})
	}
}

func TestFilterKeepsSharedPrefix(t *testing.T) {
	r := smallRelay(t)
	src := attach(t, r.Upstream(), false)
	a, b := attach(t, r.Downstream(), true), attach(t, r.Downstream(), true)
	request(t, a, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128}})
	b.join()
	src.run()
	acceptLive(src, 0, 7, nil)
	a.run()
	b.run()
	src.e.Remote(7, true)
	src.e.Input(7, []byte{16, 7, 1, 128, 0, 3, 99})
	updateFilter(t, a, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 2}})
	src.e.Input(7, []byte{98, 97})
	src.e.End(7, nil)
	src.run()
	a.run()
	b.run()
	if len(a.b[7]) != 0 || !bytes.Equal(b.b[7], []byte{16, 0, 1, 128, 0, 3, 99, 98, 97}) {
		t.Fatalf("filtered %x retained %x", a.b, b.b)
	}
}

func TestFilterBeforeFirstWrite(t *testing.T) {
	src, dst := forwarding(t, zmoq.Limits{PendingBytes: 1}, 0)
	dst.blocked = 7
	sendGroup(src, 7, 7, 2, 42)
	dst.run()

	// Group 1 originally advertised FIRST_OBJECT and END_OF_GROUP.
	src.e.Remote(11, true)
	src.e.Input(11, []byte{0x58, 7, 1, 128, 0, 1, 43, 0, 1, 44})
	src.e.End(11, nil)
	src.run()
	dst.run()
	updateFilter(t, dst, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 1, Object: 1}})
	dst.blocked = 0
	dst.e.Writable(7)
	dst.run()
	if !bytes.Equal(dst.b[11], []byte{16, 0, 1, 128, 1, 1, 44}) || dst.resets != 0 || dst.fins != 2 {
		t.Fatalf("output %x resets %d FINs %d", dst.b, dst.resets, dst.fins)
	}
}

func TestFilterDuringBorrow(t *testing.T) {
	r := smallRelay(t)
	src := attach(t, r.Upstream(), false)
	dst := attach(t, r.Downstream(), true)
	request(t, dst, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128}})
	src.run()
	acceptLive(src, 0, 7, nil)
	dst.run()
	dst.hold = 7
	src.e.Remote(7, true)
	src.e.Input(7, []byte{16, 7, 2, 128, 0, 1, 42, 0, 1, 43})
	dst.run()
	src.e.End(7, nil)
	src.run()

	// Drop the queued tail while the transport still owns the head.
	updateFilter(t, dst, wire.Filter{Mode: zmoq.Between, End: wire.Location{Group: 2}})
	sendGroup(src, 11, 7, 1, 44)
	dst.run()
	if !bytes.Equal(dst.loan, []byte{42}) || len(dst.b[11]) != 7 || dst.b[11][6] != 44 {
		t.Fatalf("loan %x output %x", dst.loan, dst.b)
	}
	dst.e.Written(7, 1, nil)
	dst.run()
	if dst.resets != 1 || dst.fins != 1 {
		t.Fatalf("resets %d FINs %d", dst.resets, dst.fins)
	}
}

func TestFilterInterruptsHead(t *testing.T) {
	for _, tc := range []struct {
		name   string
		queued bool
	}{
		{name: "before tail"},
		{name: "after FIN", queued: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := forwarding(t, zmoq.Limits{Subgroups: 1}, 0)
			dst.hold = 7
			src.e.Remote(7, true)
			src.e.Input(7, []byte{0x58, 7, 2, 128, 0, 1, 42})
			dst.run()
			tail := func() {
				src.e.Input(7, []byte{0, 1, 43})
				src.e.End(7, nil)
				src.run()
			}
			if tc.queued {
				tail()
			}
			updateFilter(t, dst, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 2, Object: 1}})
			if !tc.queued {
				tail()
			}
			dst.run()
			if !bytes.Equal(dst.loan, []byte{42}) || len(dst.b[11]) != 0 {
				t.Fatalf("loan %x, premature replacement %x", dst.loan, dst.b)
			}

			// Object 1 starts a new stream. The first object in group 3
			// retains FIRST_OBJECT even with a location filter.
			dst.e.Written(7, 1, nil)
			dst.run()
			sendGroup(src, 11, 7, 3, 44)
			dst.run()
			if !bytes.Equal(dst.b[11], []byte{16, 0, 2, 128, 1, 1, 43}) ||
				!bytes.Equal(dst.b[15], []byte{0x50, 0, 3, 128, 0, 1, 44}) || dst.resets != 1 || dst.fins != 2 {
				t.Fatalf("output %x resets %d FINs %d", dst.b, dst.resets, dst.fins)
			}
		})
	}
}

func TestFilteredSubgroupTimeouts(t *testing.T) {
	for _, limitType := range []struct {
		name string
		key  byte
	}{{"object", 2}, {"FIN", 6}} {
		key := limitType.key
		limit := wire.Append([]byte{key}, 60000)
		for _, tc := range []struct {
			name                string
			track, first, later []byte
			expire              bool
		}{
			{"first override", nil, limit, nil, true},
			{"immutable override", nil, append([]byte{11, byte(len(limit))}, limit...), []byte{key, 0}, true},
			{"later ignored", nil, nil, limit, false},
			{"explicit zero", limit, []byte{key, 0}, nil, false},
			{"track default", limit, nil, []byte{key, 0}, true},
			{"immutable default", append([]byte{11, byte(len(limit))}, limit...), nil, nil, true},
		} {
			t.Run(limitType.name+"/"+tc.name, func(t *testing.T) {
				r := broker(t)
				src, dst := attach(t, r.Upstream(), false), attach(t, r.Downstream(), true)
				from := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 1, Object: 1}}
				request(t, dst, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Filter: from}})
				src.run()
				src.e.Input(0, wire.AppendMessage(nil, wire.SubscribeOK, wire.Message{
					Alias: 7, Params: wire.Params{Priority: 128}, Properties: tc.track,
				}))
				src.run()
				dst.run()

				// Object 0 is outside the subscription. Its properties are
				// borrowed only until the input call returns.
				src.e.Remote(7, true)
				b := wire.AppendGroup(nil, wire.Subgroup{Alias: 7, Group: 1, Priority: 128, First: true, Properties: true})
				b = wire.AppendObject(b, wire.Header{Size: 1, Properties: tc.first}, true)
				b = append(b, 'a')
				src.e.Input(7, b)
				clear(b)
				dst.blocked = 7
				b = wire.AppendObject(nil, wire.Header{Size: 1, Properties: tc.later}, true)
				src.e.Input(7, append(b, 'b'))
				src.e.End(7, nil)
				src.run()
				dst.run()
				late := time.Now().Add(2 * time.Minute)
				dst.e.Step(late)
				dst.blocked = 0
				dst.e.Writable(7)
				for range 8 {
					dst.e.Step(late)
				}
				if tc.expire {
					if dst.resets != 1 || dst.resetCode != 2 || len(dst.b[7]) != 0 {
						t.Fatalf("resets %d, code %d, stream %x", dst.resets, dst.resetCode, dst.b[7])
					}
					return
				}
				want := wire.AppendGroup(nil, wire.Subgroup{Group: 1, Priority: 128, Properties: true})
				want = wire.AppendObject(want, wire.Header{ID: 1, Size: 1, Properties: tc.later}, true)
				if dst.resets != 0 || !bytes.Equal(dst.b[7], append(want, 'b')) {
					t.Fatalf("resets %d, stream %x", dst.resets, dst.b[7])
				}
			})
		}
	}
}

func TestFilteredTimeoutAfterCapacity(t *testing.T) {
	src, dst := forwarding(t, zmoq.Limits{Subgroups: 1}, 0)
	updateFilter(t, dst, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 1, Object: 1}})
	// Occupy the only outbound sender until the upstream receiver is reused.
	dst.blocked = 7
	sendGroup(src, 7, 7, 2, 'a')
	dst.run()

	b := wire.AppendGroup(nil, wire.Subgroup{Alias: 7, Group: 1, Priority: 128, First: true, Properties: true})
	b = wire.AppendObject(b, wire.Header{Size: 1, Properties: wire.Append([]byte{6}, 60000)}, true)
	b = wire.AppendObject(append(b, 'b'), wire.Header{Size: 1}, true)
	src.e.Remote(11, true)
	src.e.Input(11, append(b, 'c'))
	src.e.End(11, nil)
	src.run()
	src.e.Remote(15, true)
	src.e.Input(15, wire.AppendGroup(nil, wire.Subgroup{Alias: 7, Group: 3, Priority: 128}))
	dst.run()
	if dst.uni != 11 {
		t.Fatal("opened a second sender before capacity", dst.uni)
	}

	dst.blocked = 11
	dst.e.Writable(7)
	dst.run()
	_, due, _ := dst.e.Step(time.Now())
	if due.IsZero() || dst.uni != 15 {
		t.Fatal("missing FIN deadline after capacity", due, dst.uni)
	}
	dst.e.Step(due)
	dst.blocked = 0
	dst.e.Writable(11)
	for range 4 {
		dst.e.Step(due)
	}
	if dst.resets != 1 || dst.resetCode != 2 || len(dst.b[11]) != 0 {
		t.Fatal(dst.resets, dst.resetCode, dst.b[11])
	}
}

func TestFilteredReplayGap(t *testing.T) {
	for _, hold := range []bool{false, true} {
		src, dst := forwarding(t, zmoq.Limits{Subgroups: 1, PendingBytes: 1}, 0)
		if hold {
			dst.hold = 7
		}
		src.e.Remote(7, true)
		src.e.Input(7, []byte{0x50, 7, 2, 128, 0, 1, 42})
		dst.run()

		// The replacement carries both selected objects, with a gap at 1.
		fs := wire.Filters{{Kind: zmoq.FilterObject, Ranges: []wire.Range{{Start: 0, End: 0}, {Start: 2, End: 2}}}}
		msg := wire.Message{ID: 2, Params: wire.Params{Priority: 128, Filters: &fs}}
		dst.e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, msg))
		dst.run()
		src.e.Remote(11, true)
		src.e.Input(11, []byte{0x58, 7, 2, 128, 0, 1, 42, 0, 1, 43, 0, 1, 44})
		src.e.End(7, zmoq.ErrCanceled)
		src.e.End(11, nil)
		src.run()
		dst.run()
		if hold {
			finishLoan(t, dst, 42)
		}
		want := []byte{0x50, 0, 2, 128, 0, 1, 42, 1, 1, 44}
		if !bytes.Equal(dst.b[11], want) || dst.resets != 2 || dst.fins != 0 {
			t.Fatalf("hold %t, streams %x, FINs %d resets %d", hold, dst.b, dst.fins, dst.resets)
		}
	}
}

func TestFilteredGapResetsSubgroup(t *testing.T) {
	src, dst := forwarding(t, zmoq.Limits{}, 0)
	src.e.Remote(7, true)
	src.e.Input(7, []byte{16, 7, 2, 128, 0, 1, 42})
	dst.run()
	fs := wire.Filters{{Kind: zmoq.FilterObject, Ranges: []wire.Range{{Start: 0, End: 0}, {Start: 2, End: 2}}}}
	msg := wire.Message{ID: 2, Params: wire.Params{Priority: 128, Filters: &fs}}
	dst.e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, msg))
	dst.run()
	src.e.Input(7, []byte{0, 1, 43, 0, 1, 44})
	src.e.End(7, nil)
	src.run()
	dst.run()
	if !bytes.Equal(dst.b[7], []byte{16, 0, 2, 128, 0, 1, 42, 1, 1, 44}) || dst.resets != 1 || dst.fins != 0 {
		t.Fatalf("output %x resets %d FINs %d", dst.b, dst.resets, dst.fins)
	}
}
