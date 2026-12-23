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
	"code.hybscloud.com/zmoq/relay"
)

func forwarding(t *testing.T, limits zmoq.Limits, timeout uint64) (*peer, *peer) {
	t.Helper()
	r := broker(t)
	src := attach(t, r.Upstream(), false)
	dst := attachWithLimits(t, r.Downstream(), true, limits)
	request(t, dst, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, SubgroupTimeout: timeout}})
	src.run()
	acceptLive(src, 0, 7, nil)
	dst.run()
	return src, dst
}

// Keep the first object borrowed and the second queued on the same stream.
func stall(src, dst *peer) {
	dst.blocked = 7
	src.e.Remote(7, true)
	src.e.Input(7, []byte{16, 7, 1, 128, 0, 1, 42, 0, 1, 43})
	dst.run()
}

func TestIndependentSubgroups(t *testing.T) {
	src, dst := forwarding(t, zmoq.Limits{}, 0)
	stall(src, dst)
	sendGroup(src, 11, 7, 2, 99)
	dst.run()
	if b := dst.b[11]; len(b) != 7 || b[6] != 99 || len(dst.b[7]) != 0 {
		t.Fatalf("second group stalled behind first: %x", dst.b)
	}
	src.e.End(7, nil)
	src.run()
	if ready, due, _ := dst.e.Step(time.Now()); ready || !due.IsZero() {
		t.Fatalf("blocked sender needs no polling, ready %v due %v", ready, due)
	}
	dst.blocked = 0
	dst.e.Writable(7)
	dst.run()
	if !bytes.Equal(dst.b[7], []byte{16, 0, 1, 128, 0, 1, 42, 0, 1, 43}) || dst.resets != 0 {
		t.Fatalf("first group did not drain in order: %x", dst.b)
	}
}

func TestSubgroupFINWhileBlocked(t *testing.T) {
	src, dst := forwarding(t, zmoq.Limits{}, 60000)
	stall(src, dst)
	src.e.End(7, nil)
	src.run()
	dst.run()
	if ready, due, _ := dst.e.Step(time.Now()); ready || due.IsZero() {
		t.Fatalf("upstream FIN lost behind queued payload, ready %v due %v", ready, due)
	} else {
		dst.e.Step(due)
	}
	dst.run()
	if dst.resets != 1 || dst.resetCode != 2 || len(dst.b[7]) != 0 {
		t.Fatalf("timeout resets %d code %d data %x", dst.resets, dst.resetCode, dst.b)
	}
	sendGroup(src, 11, 7, 2, 99)
	dst.run()
	if b := dst.b[11]; len(b) != 7 || b[6] != 99 {
		t.Fatalf("timeout interrupted subscription: %x", dst.b)
	}
}

func TestSubgroupStop(t *testing.T) {
	src, dst := forwarding(t, zmoq.Limits{}, 0)
	stall(src, dst)
	dst.e.Stopped(7, &zmoq.Error{Scope: "stop", Code: 1})
	dst.run()
	src.e.Input(7, []byte{0, 1, 44})
	src.e.End(7, nil)
	sendGroup(src, 11, 7, 2, 99)
	dst.run()
	if b := dst.b[11]; len(b) != 7 || b[6] != 99 || dst.resets != 1 || len(dst.b[7]) != 0 {
		t.Fatalf("stop affected other subgroups or reopened the tail: %x", dst.b)
	}
}

func TestSubgroupCapacity(t *testing.T) {
	for name, limits := range map[string]zmoq.Limits{
		"sender": {Subgroups: 1},
		"bytes":  {PendingBytes: 1},
	} {
		t.Run(name, func(t *testing.T) {
			src, dst := forwarding(t, limits, 0)
			sendGroup(src, 7, 7, 1, 42)
			sendGroup(src, 11, 7, 2, 43)
			src.e.Input(0, []byte{11, 3, 2, 2, 0})
			src.e.End(0, nil)
			src.run()
			dst.run()
			if len(dst.b[7]) != 7 || len(dst.b[11]) != 7 || dst.b[7][6] != 42 || dst.b[11][6] != 43 ||
				!bytes.Equal(dst.b[0][4:], []byte{11, 3, 2, 2, 0}) || dst.resets != 0 {
				t.Fatalf("refusal lost delivery or completion: %x", dst.b)
			}
		})
	}
}

func TestNarrowSubgroupRange(t *testing.T) {
	through := func(id uint64) wire.Filter {
		return wire.Filter{Mode: zmoq.ThroughGroup, End: wire.Location{Group: id}}
	}
	next := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 2, Object: 1}}
	for _, tc := range []struct {
		name               string
		filter             wire.Filter
		tail               bool
		size, fins, resets int
	}{
		{"omitted tail", through(1), true, 7, 0, 1},
		{"group retained", through(3), true, 10, 1, 0},
		{"next object", next, true, 10, 1, 0},
		{"no tail", through(1), false, 7, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := forwarding(t, zmoq.Limits{}, 0)
			src.e.Remote(7, true)
			src.e.Input(7, []byte{16, 7, 2, 128, 0, 1, 42})
			dst.run()
			if len(dst.b[7]) != 7 {
				t.Fatal("first object", dst.b)
			}
			dst.e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{
				ID: 2, Params: wire.Params{Priority: 128, Filter: tc.filter}, Present: wire.LocationFilter,
			}))
			dst.run()
			if kinds := frames(t, dst, 0); len(kinds) != 2 || kinds[1] != wire.RequestOK {
				t.Fatal("update", kinds)
			}
			if tc.tail {
				src.e.Input(7, []byte{0, 1, 43})
			}
			src.e.End(7, nil)
			src.run()
			dst.run()
			if len(dst.b[7]) != tc.size || dst.fins != tc.fins || dst.resets != tc.resets {
				t.Fatalf("data %x, FINs %d, resets %d", dst.b[7], dst.fins, dst.resets)
			}
		})
	}
}

func TestPauseOmitsIdleSubgroupTail(t *testing.T) {
	src, dst := forwarding(t, zmoq.Limits{}, 0)
	src.e.Remote(7, true)
	src.e.Input(7, []byte{16, 7, 1, 128, 0, 1, 42})
	dst.run()
	dst.e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{
		ID: 2, Params: wire.Params{Priority: 128, Paused: true}, Present: wire.Pause,
	}))
	dst.run()
	src.e.Input(7, []byte{0, 1, 43})
	src.e.End(7, nil)
	src.run()
	dst.run()
	if dst.resets != 1 || len(dst.b[7]) != 7 || dst.b[7][6] != 42 {
		t.Fatalf("omitted tail requires reset, got %d resets, data %x", dst.resets, dst.b)
	}
}

func smallRelay(t *testing.T) *relay.Relay {
	t.Helper()
	r, err := relay.New(relay.Options{Objects: 2, Authorize: func(zmoq.Session, zmoq.Track) bool { return true }})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestDatagramForwardingDeadline(t *testing.T) {
	r := broker(t)
	src := attach(t, r.Upstream(), false)
	dst := attach(t, r.Downstream(), true)
	dst.join()
	src.run()
	// MAX_CACHE_DURATION = 0 inside IMMUTABLE_PROPERTIES.
	src.e.Input(0, wire.AppendMessage(nil, wire.SubscribeOK, wire.Message{
		Alias: 7, Params: wire.Params{Priority: 128}, Properties: []byte{11, 2, 4, 0},
	}))
	src.run()
	dst.run()
	if len(dst.b[0]) == 0 || dst.b[0][0] != wire.SubscribeOK {
		t.Fatalf("missing acceptance: %x", dst.b)
	}
	src.e.Datagram([]byte{0, 7, 1, 0, 128, 42})
	if dst.datagrams != 0 {
		t.Fatal("forwarded expired datagram")
	}
}

func TestForwardingDeadline(t *testing.T) {
	for _, started := range []bool{false, true} {
		name := "waiting for credit"
		if started {
			name = "record started"
		}
		t.Run(name, func(t *testing.T) {
			r := broker(t)
			src := attach(t, r.Upstream(), false)
			dst := attach(t, r.Downstream(), true)
			dst.join()
			src.run()
			props := wire.Append([]byte{4}, 60000)
			src.e.Input(0, wire.AppendMessage(nil, wire.SubscribeOK, wire.Message{
				Alias: 7, Params: wire.Params{Priority: 128}, Properties: props,
			}))
			src.run()
			dst.run()
			sendGroup(src, 7, 7, 1, 42)
			if started {
				dst.e.Step(time.Now()) // Accept the record header.
			}
			dst.blocked = 7
			ready, due, _ := dst.e.Step(time.Now())
			if ready || due.IsZero() != started {
				t.Fatalf("ready %v, deadline %v", ready, due)
			}
			dst.blocked = 0
			dst.e.Writable(7)
			dst.e.Step(time.Now().Add(2 * time.Minute))
			dst.run()
			if started {
				if dst.resets != 0 || len(dst.b[7]) != 7 || dst.b[7][6] != 42 {
					t.Fatalf("lost timely record: %x", dst.b)
				}
			} else if dst.resets != 1 || dst.resetCode != 2 || len(dst.b[7]) != 0 {
				t.Fatalf("late handoff: %d resets, data %x", dst.resets, dst.b)
			}
		})
	}
}

func TestExpireWhileWaitingForBytes(t *testing.T) {
	r := smallRelay(t)
	src := attach(t, r.Upstream(), false)
	dst := attachWithLimits(t, r.Handler(), true, zmoq.Limits{PendingBytes: 1})
	request(t, dst, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, SubgroupTimeout: 60000}})
	src.run()
	acceptLive(src, 0, 7, nil)
	src.e.Remote(7, true)
	src.e.Input(7, []byte{16, 7, 1, 128, 0, 1, 42})
	dst.run()

	// The second stream borrows the sole byte. The first has a queued
	// tail and a deadline, but no admitted write to settle on expiry.
	dst.blocked = 11
	src.e.Remote(11, true)
	src.e.Input(11, []byte{16, 7, 2, 128, 0, 1, 44})
	dst.run()
	src.e.Input(7, []byte{0, 1, 43})
	src.e.End(7, nil)
	src.run()
	dst.run()
	ready, due, _ := dst.e.Step(time.Now())
	if ready || due.IsZero() {
		t.Fatal("missing idle deadline", ready, due)
	}
	dst.e.Step(due)
	dst.run()

	// The expired tail must be available before the other writer wakes.
	src.e.Input(11, []byte{0, 1, 45})
	src.e.End(11, nil)
	src.run()
	dst.blocked = 0
	dst.e.Writable(11)
	dst.run()
	if dst.resets != 1 || dst.resetCode != 2 || len(dst.b[7]) != 7 ||
		!bytes.Equal(dst.b[11], []byte{16, 0, 2, 128, 0, 1, 44, 0, 1, 45}) {
		t.Fatalf("resets %d code %d data %x", dst.resets, dst.resetCode, dst.b)
	}
}

func TestResetDuringAsyncWrite(t *testing.T) {
	r := smallRelay(t)
	src := attach(t, r.Upstream(), false)
	dst := attach(t, r.Handler(), true)
	dst.join()
	src.run()
	acceptLive(src, 0, 7, nil)
	dst.hold = 7
	src.e.Remote(7, true)
	src.e.Input(7, []byte{16, 7, 1, 128, 0, 1, 42, 0, 1, 43})
	dst.run()
	src.e.End(7, zmoq.ErrCanceled)
	src.run()
	dst.run()
	// Only the unadmitted tail may be reused while the write is outstanding.
	sendGroup(src, 11, 7, 2, 99)
	dst.run()
	if !bytes.Equal(dst.loan, []byte{42}) || len(dst.b[11]) != 7 || dst.b[11][6] != 99 || dst.resets != 1 {
		t.Fatalf("loan %x resets %d data %x", dst.loan, dst.resets, dst.b)
	}
	dst.e.Written(7, 1, nil)
	dst.run()
	// The delayed result now permits reuse of both frames.
	sendGroup(src, 15, 7, 3, 45)
	sendGroup(src, 19, 7, 4, 46)
	dst.run()
	if len(dst.b[15]) != 7 || len(dst.b[19]) != 7 || dst.resets != 1 {
		t.Fatalf("incomplete settlement: %x", dst.b)
	}
}

func TestReplacementDuringLoan(t *testing.T) {
	for _, tc := range []struct {
		name string
		stop bool
	}{
		{name: "source reset"},
		{name: "peer stop", stop: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := forwarding(t, zmoq.Limits{}, 0)
			dst.hold = 7
			src.e.Remote(7, true)
			src.e.Input(7, []byte{0x58, 7, 2, 128, 0, 1, 42})
			dst.run()
			if tc.stop {
				dst.e.Stopped(7, nil)
			}
			src.e.End(7, zmoq.ErrCanceled)

			// The replacement changes flags, then resets before the first
			// loan settles. Only the latest queued object can survive.
			src.e.Remote(11, true)
			src.e.Input(11, []byte{16, 7, 2, 128, 1, 1, 43})
			src.e.End(11, zmoq.ErrCanceled)
			src.e.Remote(15, true)
			src.e.Input(15, []byte{16, 7, 2, 128, 2, 1, 44})
			src.e.End(15, nil)
			sendGroup(src, 19, 7, 3, 45)
			dst.run()
			if !bytes.Equal(dst.loan, []byte{42}) || len(dst.b[11]) != 7 || dst.b[11][6] != 45 || len(dst.b[15]) != 0 {
				t.Fatalf("loan %x, independent group %x", dst.loan, dst.b)
			}
			if ready, due, _ := dst.e.Step(time.Now()); ready || !due.IsZero() {
				t.Fatalf("waiting for the old result, ready %v due %v", ready, due)
			}
			dst.e.Written(7, 1, nil)
			dst.run()
			want := []byte{16, 0, 2, 128, 2, 1, 44}
			if tc.stop {
				want = nil
			}
			if !bytes.Equal(dst.b[15], want) || dst.resets != 1 {
				t.Fatalf("replacement %x resets %d", dst.b, dst.resets)
			}
		})
	}
}

func TestSharedReserveAfterDeparture(t *testing.T) {
	r := smallRelay(t)
	src := attach(t, r.Upstream(), false)
	dst := attach(t, r.Downstream(), true)
	a, b := attach(t, r.Downstream(), true), attach(t, r.Downstream(), true)
	dst.join()
	a.join()
	b.join()
	src.run()
	acceptLive(src, 0, 7, nil)
	dst.blocked = 7
	sendGroup(src, 7, 7, 1, 42)
	sendGroup(src, 11, 7, 2, 43)
	dst.run()
	a.run()
	b.run()
	a.e.Lost(zmoq.ErrCanceled)
	a.run()
	dst.run()
	if len(dst.b[11]) != 0 || len(b.b[11]) != 7 {
		t.Fatalf("shared reserve lost, blocked %x sibling %x", dst.b, b.b)
	}
	b.e.Lost(zmoq.ErrCanceled)
	b.run()
	dst.run()
	if len(dst.b[7]) != 0 || len(dst.b[11]) != 7 || dst.b[11][6] != 43 {
		t.Fatalf("group 2 still waiting after the last sibling left: %x", dst.b)
	}
	dst.blocked = 0
	dst.e.Writable(7)
	dst.run()
	if len(dst.b[7]) != 7 || dst.resets != 0 || dst.fins != 2 {
		t.Fatalf("output %x resets %d FINs %d", dst.b, dst.resets, dst.fins)
	}
}

func TestSharedPoolAcrossSubgroups(t *testing.T) {
	r := smallRelay(t)
	src := attach(t, r.Upstream(), false)
	slow := attach(t, r.Downstream(), true)
	fast := attach(t, r.Downstream(), true)
	slow.slow = true
	slow.join()
	fast.join()
	src.run()
	acceptLive(src, 0, 7, nil)
	for id := uint64(7); id <= 19; id += 4 {
		sendGroup(src, id, 7, id, byte(id))
		slow.run()
		fast.run()
		if b := fast.b[id]; len(b) != 7 || b[6] != byte(id) {
			t.Fatalf("slow subscriber pinned the entire pool at stream %d: %x", id, fast.b)
		}
	}
	if slow.resets == 0 || fast.resets != 0 {
		t.Fatalf("unexpected slow and fast reset counts %d %d", slow.resets, fast.resets)
	}
}

func TestFetchWaitsForLiveCapacity(t *testing.T) {
	t.Run("sender", func(t *testing.T) { fetchWaits(t, zmoq.Limits{Subgroups: 1}) })
	t.Run("bytes", func(t *testing.T) { fetchWaits(t, zmoq.Limits{PendingBytes: 1}) })
}

func fetchWaits(t *testing.T, limits zmoq.Limits) {
	src, dst := forwarding(t, limits, 0)
	end := wire.Location{Group: 3}
	// The live object holding capacity lies outside the history response.
	params := wire.Params{Priority: 128, Filter: wire.Filter{Mode: zmoq.From, Start: end}}
	request(t, dst, 4, wire.Fetch, wire.Message{ID: 2, Track: liveTrack, Params: params})
	src.run()
	dst.blocked = 7
	sendGroup(src, 7, 7, 1, 42)
	dst.run()
	src.e.Input(4, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128, Largest: &end}}))
	src.e.Remote(11, true)
	b, c := wire.AppendRecord(wire.AppendFetchHeader(nil, 2), wire.Cursor{}, wire.Record{Location: end, Priority: 128, Size: 1})
	if c != 0 {
		t.Fatal(c)
	}
	src.e.Input(11, append(b, 99))
	src.e.End(11, nil)
	src.e.End(4, nil)
	src.run()
	dst.run()
	if len(dst.b[11]) != 0 || dst.resets != 0 {
		t.Fatalf("premature fetch: %x", dst.b)
	}
	dst.blocked = 0
	dst.e.Writable(7)
	dst.run()
	if !bytes.Equal(dst.b[11], append(b, 99)) || dst.resets != 0 {
		t.Fatalf("fetch lost while live stream held capacity: %x", dst.b)
	}
}
