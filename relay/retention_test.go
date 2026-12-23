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

func TestQueuedPredecessor(t *testing.T) {
	for _, tc := range []struct {
		name           string
		objects, queue int
		replica, gap   bool
	}{
		{name: "frame limit", objects: 3, queue: 8},
		{name: "slot limit", objects: 8, queue: 2},
		{name: "replica comparison", objects: 8, queue: 2, replica: true},
		{name: "unconfirmed successor", objects: 3, queue: 8, gap: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := relay.Options{
				Objects: tc.objects, Queue: tc.queue,
				Authorize: func(zmoq.Session, zmoq.Track) bool { return true },
			}
			if tc.replica {
				opts.Publishers = 2
			}
			r, err := relay.New(opts)
			if err != nil {
				t.Fatal(err)
			}
			src, dst := subscribedPair(t, r, zmoq.Limits{Subgroups: 1, PendingBytes: 1})
			dst.hold = 7
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			src.e.Input(7, []byte{0x10, 7, 3, 128})
			src.e.Input(11, []byte{0x50, 7, 3, 128, 4, 1, 44})
			dst.run()

			// Reader 7 gets ahead. Only reader 11 can establish both
			// transitions before the writer returns its loan of 4.
			src.e.Input(7, []byte{8, 1, 48})
			src.e.Input(11, []byte{1, 1, 46})
			if tc.gap {
				src.e.End(11, zmoq.ErrCanceled)
				src.e.End(7, nil)
			} else {
				src.e.Input(11, []byte{1, 1, 48})
				src.e.End(7, zmoq.ErrCanceled)
				src.e.End(11, nil)
			}
			src.run()
			dst.run()
			finishLoan(t, dst, 44)
			dst.run()

			want := []byte{0x50, 0, 3, 128, 4, 1, 44, 1, 1, 46}
			if tc.gap {
				if !bytes.Equal(dst.b[7], want) || !bytes.Equal(dst.b[11], []byte{0x10, 0, 3, 128, 8, 1, 48}) || dst.fins != 0 || dst.resets != 2 {
					t.Fatalf("unconfirmed streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
				}
				return
			}
			want = append(want, 1, 1, 48)
			if tc.replica {
				want = []byte{0x51, 0, 3, 128, 4, 0, 1, 44, 1, 0, 1, 46, 1, 0, 1, 48}
			}
			if !bytes.Equal(dst.b[7], want) || dst.fins != 1 || dst.resets != 0 || len(frames(t, dst, 0)) != 1 {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
			sendGroup(src, 15, 7, 4, 99)
			dst.run()
			if dst.fins != 2 || !bytes.HasSuffix(dst.b[11], []byte{99}) {
				t.Fatalf("next group %x", dst.b)
			}
		})
	}
}

func TestSharedPoolReplay(t *testing.T) {
	for _, tc := range []struct {
		name             string
		history, partial bool
	}{
		{name: "other track"},
		{name: "partial replay", partial: true},
		{name: "same track FETCH", history: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := smallRelay(t)
			src, a := subscribedPair(t, r, zmoq.Limits{})
			b := attach(t, r.Downstream(), true)
			a.hold = 7
			src.e.Remote(7, true)
			src.e.Input(7, []byte{0x50, 7, 3, 128, 4, 1, 44})
			a.run()
			src.e.Remote(11, true)
			src.e.Input(11, []byte{0x51, 7, 3, 128, 4, 0, 1})
			if !tc.partial {
				src.e.Input(11, []byte{44})
			}

			// Only the repeated 4 can yield a frame. Its last byte
			// may arrive while another writer owns that frame.
			if tc.history {
				rec := wire.Record{Location: wire.Location{Group: 2, Object: 1}, Priority: 128, Size: 1}
				relayHistory(t, src, b, 15, rec)
				checkHistory(t, b, 0, false, rec)
			} else {
				other := wire.Track{Namespace: liveTrack.Namespace, Name: "other"}
				request(t, b, 0, wire.Subscribe, wire.Message{Track: other, Params: wire.Params{Priority: 128}})
				src.run()
				acceptLive(src, 4, 8, nil)
				b.hold = 7
				sendGroup(src, 15, 8, 1, 99)
				b.run()
				if tc.partial {
					src.e.Input(11, []byte{44})
				}
				finishLoan(t, b, 99)
				if b.fins != 1 || len(frames(t, b, 0)) != 1 {
					t.Fatalf("other track %x, FINs %d", b.b, b.fins)
				}
			}
			src.e.End(7, zmoq.ErrCanceled)
			src.e.End(11, nil)
			src.run()
			a.run()
			finishLoan(t, a, 44)
			if a.fins != 1 || a.resets != 0 || len(frames(t, a, 0)) != 1 {
				t.Fatalf("original track %x, FINs %d resets %d", a.b, a.fins, a.resets)
			}
		})
	}
}

func TestSharedPoolOverload(t *testing.T) {
	r, err := relay.New(relay.Options{Objects: 1, Authorize: func(zmoq.Session, zmoq.Track) bool { return true }})
	if err != nil {
		t.Fatal(err)
	}
	src, owner := subscribedPair(t, r, zmoq.Limits{})

	// Give each competing track an open sender with no outstanding result.
	// AllocsPerRun uses the first track for warmup.
	var peers [3]*peer
	for j := range peers {
		p := attach(t, r.Downstream(), true)
		peers[j] = p
		track := wire.Track{Namespace: liveTrack.Namespace, Name: string(rune('a' + j))}
		request(t, p, 0, wire.Subscribe, wire.Message{Track: track, Params: wire.Params{Priority: 128}})
		src.run()
		alias := byte(8 + j)
		acceptLive(src, 4*uint64(j+1), uint64(alias), nil)
		id := uint64(11 + 4*j)
		src.e.Remote(id, true)
		src.e.Input(id, []byte{0x50, alias, 2, 128, 0, 1, 98})
		p.run()
	}

	// The loan occupies the only frame. Each refusal must leave it intact.
	owner.hold = 7
	sendGroup(src, 23, 7, 3, 44)
	owner.run()
	data := []byte{0, 1, 99}
	id := uint64(7)
	allocs := testing.AllocsPerRun(len(peers)-1, func() {
		id += 4
		if src.e.Input(id, data) != len(data) {
			t.Fatal("short input")
		}
	})
	for _, p := range peers {
		p.run()
		_, _, n, _ := wire.Frame(p.b[0])
		k, b, _, code := wire.Frame(p.b[0][n:])
		if code != 0 || k != wire.PublishDone || len(b) == 0 || b[0] != 9 || p.resets != 1 || p.resetCode != 1 {
			t.Fatalf("control %x, resets %d code %d", p.b[0], p.resets, p.resetCode)
		}
	}
	finishLoan(t, owner, 44)
	if owner.fins != 1 || owner.resets != 0 || allocs != 0 {
		t.Fatalf("FINs %d, resets %d, allocations %g", owner.fins, owner.resets, allocs)
	}
}

func TestFilteredGroupPreservesReplay(t *testing.T) {
	r := broker(t)
	src := attach(t, r.Upstream(), false)
	a := attach(t, r.Downstream(), true)
	b := attach(t, r.Downstream(), true)
	from := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3}}
	through := wire.Filter{Mode: zmoq.ThroughGroup, End: wire.Location{Group: 2}}
	request(t, a, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Filter: from}})
	request(t, b, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Filter: through}})
	src.run()
	acceptLive(src, 0, 7, nil)
	a.run()
	b.run()

	// A holds 4. A complete replacement with properties on 5 through
	// 11 fills the eight remaining slots in A's default queue.
	a.hold = 7
	src.e.Remote(7, true)
	src.e.Input(7, []byte{0x50, 7, 3, 128, 4, 1, 44})
	a.run()
	replay := []byte{0x51, 7, 3, 128, 4, 0, 1, 44}
	for id := byte(5); id <= 11; id++ {
		replay = append(replay, 0, 4, 11, 2, 16, 1, 1, 40+id)
	}
	src.e.Remote(11, true)
	src.e.Input(11, replay)
	src.e.End(7, zmoq.ErrCanceled)
	src.e.End(11, nil)
	src.run()

	// Only B needs a slot for the late group.
	sendGroup(src, 15, 7, 2, 99)
	b.run()
	if !bytes.Equal(b.b[7], []byte{0x50, 0, 2, 128, 0, 1, 99}) || b.fins != 1 || b.resets != 0 {
		t.Fatalf("late group %x, FINs %d resets %d", b.b, b.fins, b.resets)
	}
	finishLoan(t, a, 44)
	for range 2 {
		a.run()
	}
	replay[1] = 0
	if !bytes.Equal(a.b[11], replay) || a.fins != 1 || a.resets != 1 {
		t.Fatalf("replacement %x, FINs %d resets %d", a.b, a.fins, a.resets)
	}
}

func TestNarrowReplayAtCapacity(t *testing.T) {
	for _, opts := range []relay.Options{{Queue: 3}, {Objects: 4}} {
		opts.Authorize = func(zmoq.Session, zmoq.Track) bool { return true }
		r, err := relay.New(opts)
		if err != nil {
			t.Fatal(err)
		}
		src, dst := subscribedPair(t, r, zmoq.Limits{})
		src.e.Remote(7, true)
		src.e.Input(7, []byte{0x50, 7, 3, 128, 4, 1, 44})
		dst.run()
		dst.hold = 7
		src.e.Input(7, []byte{1, 1, 46, 1, 1, 48})
		dst.run()
		updateFilter(t, dst, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: 5}})

		// While 6 is on loan, the duplicate 8 can make room for 10.
		src.e.Remote(11, true)
		replay := []byte{0x51, 7, 3, 128, 4, 0, 1, 44, 1, 0, 1, 46, 1, 0, 1, 48, 1, 4, 11, 2, 16, 1, 1, 50}
		src.e.Input(11, replay)
		src.e.End(7, zmoq.ErrCanceled)
		src.e.End(11, nil)
		src.run()
		dst.run()
		// The asynchronous write holds the delta and size of 6.
		if !bytes.Equal(dst.loan, []byte{1, 1}) || dst.resets != 0 {
			t.Fatalf("loan %x resets %d", dst.loan, dst.resets)
		}
		dst.b[7] = append(dst.b[7], dst.loan...)
		dst.hold, dst.loan = 0, nil
		dst.e.Written(7, 2, nil)
		dst.run()
		dst.run()
		want := append([]byte{0x11, 0, 3, 128, 6}, replay[9:]...)
		if !bytes.Equal(dst.b[7], []byte{0x50, 0, 3, 128, 4, 1, 44, 1, 1, 46}) ||
			!bytes.Equal(dst.b[11], want) || dst.fins != 1 || dst.resets != 1 || len(frames(t, dst, 0)) != 2 {
			t.Fatalf("queue %d, streams %x, FINs %d resets %d", opts.Queue, dst.b, dst.fins, dst.resets)
		}
	}
}

func TestPartialReplayEndFlag(t *testing.T) {
	for _, unflaggedFirst := range []bool{false, true} {
		r := broker(t)
		src, dst := subscribedPair(t, r, zmoq.Limits{Subgroups: 1})
		other := attach(t, r.Downstream(), true)
		track := wire.Track{Namespace: liveTrack.Namespace, Name: "other"}
		request(t, other, 0, wire.Subscribe, wire.Message{Track: track, Params: wire.Params{Priority: 128}})
		src.run()
		acceptLive(src, 4, 8, nil)

		dst.hold = 7
		src.e.Remote(7, true)
		src.e.Input(7, []byte{0x50, 7, 3, 128, 4, 1, 44, 1, 1, 46})
		dst.run()

		// Both tracks start at group 3, object 4. Only alias 7 has
		// competing headers. Finish the flagged payload first.
		src.e.Remote(11, true)
		src.e.Input(11, []byte{0x59, 8, 3, 128, 4, 0, 1})
		src.e.Remote(15, true)
		src.e.Remote(19, true)
		replay := []byte{0x51, 7, 3, 128, 4, 0, 1, 44, 1, 0, 1, 46, 1, 4, 11, 2, 16, 1, 1, 48}
		if unflaggedFirst {
			src.e.Input(19, replay[:7])
		}
		src.e.Input(15, []byte{0x59, 7, 3, 128, 4, 0, 1})
		if !unflaggedFirst {
			src.e.Input(19, replay[:7])
		}
		src.e.Input(11, []byte{99})
		src.e.End(11, nil)
		other.run()
		src.e.Input(15, replay[7:12])
		finishLoan(t, dst, 44)
		dst.run()
		src.e.Input(19, replay[7:])
		src.e.End(7, zmoq.ErrCanceled)
		src.e.End(15, zmoq.ErrCanceled)
		src.e.End(19, nil)
		src.run()
		dst.run()
		other.run()

		replay[1] = 0
		if !bytes.Equal(dst.b[11], replay) || dst.fins != 1 || dst.resets != 1 {
			t.Errorf("unflagged first %t, replay %x, FINs %d resets %d", unflaggedFirst, dst.b, dst.fins, dst.resets)
		}
		if !bytes.Equal(other.b[7], []byte{0x59, 0, 3, 128, 4, 0, 1, 99}) || other.fins != 1 || other.resets != 0 {
			t.Errorf("unflagged first %t, other %x, FINs %d resets %d", unflaggedFirst, other.b, other.fins, other.resets)
		}
	}
}

func TestPoolPreservesRequiredReplay(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		end, partial, filtered bool
	}{
		{name: "properties"},
		{name: "properties before payload", partial: true},
		{name: "group end", end: true},
		{name: "partial group end", end: true, partial: true},
		{name: "filtered group end", end: true, filtered: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A plain writer needs a replacement to carry properties on 6.
			objects, header := 3, byte(0x50)
			replay := []byte{0x51, 7, 3, 128, 4, 0, 1, 44, 1, 4, 11, 2, 16, 1, 1, 46}
			if tc.end {
				// Only the unflagged copy will finish cleanly. A filtered
				// writer already omitted the flag on its own stream.
				objects, header = 2, 0x58
				replay = []byte{0x50, 7, 3, 128, 4, 1, 44}
			}
			r, err := relay.New(relay.Options{Objects: objects, Authorize: func(zmoq.Session, zmoq.Track) bool { return true }})
			if err != nil {
				t.Fatal(err)
			}
			src, dst := subscribedPair(t, r, zmoq.Limits{})
			if tc.filtered {
				updateFilter(t, dst, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: 4}})
			}
			dst.hold = 7
			src.e.Remote(7, true)
			src.e.Input(7, []byte{header, 7, 3, 128, 4, 1, 44})
			dst.run()
			src.e.Remote(11, true)
			n := len(replay)
			if tc.partial {
				n--
			}
			src.e.Input(11, replay[:n])
			history := attach(t, r.Downstream(), true)
			rec := wire.Record{Location: wire.Location{Group: 2}, Priority: 128, Size: 1}
			relayHistory(t, src, history, 15, rec)
			if tc.filtered {
				checkHistory(t, history, 0, false, rec)
			} else if history.resets != 1 || history.fins != 0 {
				t.Errorf("history %x, FINs %d resets %d", history.b, history.fins, history.resets)
			}
			if tc.partial {
				src.e.Input(11, replay[n:])
			}
			src.e.End(7, zmoq.ErrCanceled)
			src.e.End(11, nil)
			src.run()
			dst.run()
			finishLoan(t, dst, 44)
			dst.run()
			stream, resets := uint64(11), 1
			if tc.filtered {
				stream, resets = 7, 0
			}
			replay[1] = 0
			if !bytes.Equal(dst.b[stream], replay) || dst.fins != 1 || dst.resets != resets {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestPartialReplayAfterFilter(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		duringPayload, fetch bool
	}{
		{name: "filter before header", fetch: true},
		{name: "filter during payload", duringPayload: true},
		{name: "filter during payload with FETCH", duringPayload: true, fetch: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := smallRelay(t)
			src, dst := subscribedPair(t, r, zmoq.Limits{Subgroups: 1})
			dst.hold = 7
			for _, id := range []uint64{7, 11, 15} {
				src.e.Remote(id, true)
			}
			src.e.Input(7, []byte{0x58, 7, 3, 128, 4, 1, 44})
			dst.run()

			// The filter keeps 4 in range. Only the replacement can
			// omit the flag already committed on the first writer.
			filter := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: 4}}
			if !tc.duringPayload {
				updateFilter(t, dst, filter)
			}
			src.e.Input(11, []byte{0x59, 7, 3, 128, 4, 0, 1})
			if tc.duringPayload {
				updateFilter(t, dst, filter)
			}
			if tc.fetch {
				history := attach(t, r.Downstream(), true)
				relayHistory(t, src, history, 19, wire.Record{Location: wire.Location{Group: 2}, Priority: 128, Size: 1})
				if history.fins != 0 || history.resets != 1 {
					t.Errorf("history FINs %d resets %d", history.fins, history.resets)
				}
			}
			src.e.Input(11, []byte{44})
			finishLoan(t, dst, 44)
			dst.run()

			// Both flagged readers reset. The third reader supplies 5
			// and a clean FIN without confirming the end of the group.
			src.e.Input(15, []byte{0x10, 7, 3, 128, 5, 1, 45})
			src.e.End(7, zmoq.ErrCanceled)
			src.e.End(11, zmoq.ErrCanceled)
			src.e.End(15, nil)
			src.run()
			dst.run()
			want := []byte{0x51, 0, 3, 128, 4, 0, 1, 44, 0, 0, 1, 45}
			if !bytes.Equal(dst.b[11], want) || dst.fins != 1 || dst.resets != 1 {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestRepeatedHeaderAfterFilter(t *testing.T) {
	r, err := relay.New(relay.Options{Objects: 3, Authorize: func(zmoq.Session, zmoq.Track) bool { return true }})
	if err != nil {
		t.Fatal(err)
	}
	src, dst := subscribedPair(t, r, zmoq.Limits{Subgroups: 1})
	dst.hold = 7
	for _, id := range []uint64{7, 11, 15, 19} {
		src.e.Remote(id, true)
	}
	first := []byte{0x58, 7, 3, 128, 4, 1, 44}
	src.e.Input(7, first)
	dst.run()
	updateFilter(t, dst, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: 4}})

	// The second copy can omit the flag committed by the first writer.
	// The third is redundant, leaving a frame for history.
	src.e.Input(11, first)
	src.e.Input(15, first)
	history := attach(t, r.Downstream(), true)
	relayHistory(t, src, history, 23, wire.Record{Location: wire.Location{Group: 2}, Priority: 128, Size: 1})
	if history.fins != 1 || history.resets != 0 {
		t.Errorf("history FINs %d resets %d", history.fins, history.resets)
	}
	finishLoan(t, dst, 44)
	src.e.Input(19, []byte{0x10, 7, 3, 128, 5, 1, 45})
	for _, id := range []uint64{7, 11, 15} {
		src.e.End(id, zmoq.ErrCanceled)
	}
	src.e.End(19, nil)
	src.run()
	dst.run()
	want := []byte{0x50, 0, 3, 128, 4, 1, 44, 0, 1, 45}
	if !bytes.Equal(dst.b[11], want) || dst.fins != 1 || dst.resets != 1 {
		t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
	}
}

func TestPoolAfterGroupEndConfirmation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		history bool
	}{
		{name: "other track"},
		{name: "FETCH", history: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := smallRelay(t)
			src, dst := subscribedPair(t, r, zmoq.Limits{})
			dst.hold = 7
			for _, id := range []uint64{7, 11, 15} {
				src.e.Remote(id, true)
			}
			src.e.Input(7, []byte{0x58, 7, 3, 128, 4, 1, 44})
			dst.run()
			plain := []byte{0x50, 7, 3, 128, 4, 1, 44}
			src.e.Input(11, plain)
			src.e.Input(15, plain)

			// The first FIN fixes the final ID. The second confirms the
			// writer's group-end flag while the third reader is still open.
			src.e.End(11, nil)
			src.e.End(7, nil)
			src.run()
			dst.run()
			other := attach(t, r.Downstream(), true)
			if tc.history {
				rec := wire.Record{Location: wire.Location{Group: 2}, Priority: 128, Size: 1}
				relayHistory(t, src, other, 19, rec)
				checkHistory(t, other, 0, false, rec)
			} else {
				track := wire.Track{Namespace: liveTrack.Namespace, Name: "other"}
				request(t, other, 0, wire.Subscribe, wire.Message{Track: track, Params: wire.Params{Priority: 128}})
				src.run()
				acceptLive(src, 4, 8, nil)
				sendGroup(src, 19, 8, 1, 99)
				other.run()
				if other.fins != 1 || !bytes.HasSuffix(other.b[7], []byte{99}) || len(frames(t, other, 0)) != 1 {
					t.Errorf("other track %x, FINs %d", other.b, other.fins)
				}
			}
			src.e.End(15, zmoq.ErrCanceled)
			src.run()
			finishLoan(t, dst, 44)
			if !bytes.Equal(dst.b[7], []byte{0x58, 0, 3, 128, 4, 1, 44}) || dst.fins != 1 || dst.resets != 0 {
				t.Fatalf("original track %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestPoolAfterFlaggedReset(t *testing.T) {
	for _, tc := range []struct {
		name          string
		flag, pending bool
	}{
		{name: "last claim withdrawn", pending: true},
		{name: "unflagged FIN"},
		{name: "live claim", flag: true, pending: true},
		{name: "flagged FIN", flag: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := relay.New(relay.Options{Objects: 4, Authorize: func(zmoq.Session, zmoq.Track) bool { return true }})
			if err != nil {
				t.Fatal(err)
			}
			src, dst := subscribedPair(t, r, zmoq.Limits{})
			dst.hold = 7
			for _, id := range []uint64{7, 11, 15} {
				src.e.Remote(id, true)
			}

			// Stream 15 overtakes the replay on 11. Both reset notifications
			// arrive after the relay has queued the replay behind the loan.
			head := []byte{0x58, 7, 3, 128, 4, 1, 44, 1, 1, 46}
			last := bytes.Clone(head)
			if !tc.flag {
				last[0] = 0x50
			}
			replay := []byte{0x59, 7, 3, 128, 4, 0, 1, 44, 1, 0, 1, 46}
			src.e.Input(7, head)
			dst.run()
			src.e.Input(15, last)
			src.e.Input(11, replay)
			src.e.End(7, zmoq.ErrCanceled)
			src.e.End(11, zmoq.ErrCanceled)
			if !tc.pending {
				src.e.End(15, nil)
			}

			// FETCH can reuse the original 6. It also needs the replay's 4.
			history := attach(t, r.Downstream(), true)
			first := wire.Record{Location: wire.Location{Group: 2}, Priority: 128, Size: 1}
			second := first
			second.Location.Object = 1
			relayHistory(t, src, history, 19, first, second)
			if tc.pending {
				src.e.End(15, nil)
			}
			src.run()
			finishLoan(t, dst, 44)
			dst.run()

			if tc.flag {
				checkHistory(t, history, 0, false, first, second)
				head[1] = 0
				if !bytes.Equal(dst.b[7], head) || dst.fins != 1 || dst.resets != 0 {
					t.Fatalf("live %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
				}
				return
			}
			replay[0], replay[1] = 0x51, 0
			if !bytes.Equal(dst.b[11], replay) || dst.fins != 1 || dst.resets != 1 {
				t.Errorf("live %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
			if history.fins != 0 || history.resets != 1 {
				t.Errorf("history %x, FINs %d resets %d", history.b, history.fins, history.resets)
			}
		})
	}
}
