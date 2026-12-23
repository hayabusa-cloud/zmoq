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

func finishLoan(t *testing.T, dst *peer, want byte) {
	t.Helper()
	if len(dst.loan) != 1 || dst.loan[0] != want || dst.fins != 0 || dst.resets != 0 {
		t.Fatalf("pending write %x, FINs %d resets %d", dst.loan, dst.fins, dst.resets)
	}
	stream := dst.hold
	dst.b[stream] = append(dst.b[stream], dst.loan...)
	dst.hold, dst.loan = 0, nil
	dst.e.Written(stream, 1, nil)
	dst.run()
}

func TestSubgroupReplay(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		loan, overtake, suffix bool
	}{
		{name: "complete"},
		{name: "old write pending", loan: true},
		{name: "old tail overtakes replay", overtake: true},
		{name: "old tail during write", overtake: true, loan: true},
		{name: "incomplete suffix", suffix: true},
		{name: "incomplete suffix during write", suffix: true, loan: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := subscribedPair(t, broker(t), zmoq.Limits{Subgroups: 1, PendingBytes: 1})
			if tc.loan {
				dst.hold = 7
			}
			// The original first object has ID 2. Its successor has ID 4.
			src.e.Remote(7, true)
			src.e.Input(7, []byte{0x50, 7, 3, 128, 2, 1, 42})
			dst.run()
			src.e.Remote(11, true)
			if tc.suffix {
				src.e.Input(11, []byte{0x18, 7, 3, 128, 4, 1, 43})
			} else {
				src.e.Input(11, []byte{0x58, 7, 3, 128, 2, 1, 42})
				if tc.overtake {
					src.e.Input(7, []byte{1, 1, 43})
				}
				src.e.Input(11, []byte{1, 1, 43})
			}
			src.e.End(7, zmoq.ErrCanceled)
			src.e.End(11, nil)
			src.run()
			dst.run()
			if tc.loan {
				finishLoan(t, dst, 42)
			}

			want := []byte{0x58, 0, 3, 128, 2, 1, 42, 1, 1, 43}
			fins, resets := 1, 1
			if tc.suffix {
				want = []byte{0x10, 0, 3, 128, 4, 1, 43}
				fins, resets = 0, 2
			}
			if !bytes.Equal(dst.b[11], want) || dst.fins != fins || dst.resets != resets || malformedPublication(dst) {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestFilteredReplayPrefix(t *testing.T) {
	for _, tc := range []struct {
		name        string
		short, hold bool
	}{
		{name: "complete"},
		{name: "complete during write", hold: true},
		{name: "shorter copy", short: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := subscribedPair(t, broker(t), zmoq.Limits{Subgroups: 1, PendingBytes: 1})
			dst.hold = 7
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			src.e.Input(7, []byte{0x58, 7, 3, 128, 4, 1, 44, 1, 1, 46})
			dst.run()
			updateFilter(t, dst, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: 4}})

			// Repeating 4 alone cannot displace the writer through 6.
			replay := []byte{0x50, 7, 3, 128, 4, 1, 44, 1, 1, 46, 1, 1, 48}
			src.e.Input(11, replay[:7])
			if !tc.hold {
				finishLoan(t, dst, 44)
				if dst.resets != 0 || len(dst.b[11]) != 0 {
					t.Fatalf("premature handoff: %x, resets %d", dst.b, dst.resets)
				}
			}
			if tc.short {
				src.e.End(11, zmoq.ErrCanceled)
				src.e.End(7, nil)
			} else {
				src.e.Input(11, replay[7:])
				src.e.End(7, zmoq.ErrCanceled)
				src.e.End(11, nil)
			}
			src.run()
			dst.run()
			if tc.hold {
				finishLoan(t, dst, 44)
				dst.run()
			}

			stream, resets := uint64(11), 1
			replay[1] = 0
			if tc.short {
				stream, resets = 7, 0
				replay = replay[:10]
				replay[0] = 0x58
			}
			if !bytes.Equal(dst.b[stream], replay) || dst.fins != 1 || dst.resets != resets {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestFilteredReplayAfterAdvance(t *testing.T) {
	for _, tc := range []struct {
		name                string
		past, trim, restore bool
	}{
		{name: "past the writer", past: true},
		{name: "replay the suffix"},
		{name: "trim during replay", trim: true},
		{name: "restore the old start", restore: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := subscribedPair(t, broker(t), zmoq.Limits{Subgroups: 1})
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			// The writer declared group end and sent 4 or the whole 4, 6, 8 prefix.
			original := []byte{0x58, 7, 3, 128, 4, 1, 44, 1, 1, 46, 1, 1, 48}
			if tc.past {
				original = original[:7]
			}
			src.e.Input(7, original)
			dst.run()

			replay := []byte{0x50, 7, 3, 128, 4, 1, 44, 1, 1, 46, 1, 1, 48, 1, 1, 50}
			next := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: 5}}
			if tc.trim {
				updateFilter(t, dst, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: 4}})
				src.e.Input(11, replay[:10]) // Retain 4 and 6 before the start moves.
				replay = replay[10:]
				secondFilterUpdate(t, dst, next)
			} else {
				updateFilter(t, dst, next)
			}
			src.e.Input(11, replay)
			if tc.restore {
				secondFilterUpdate(t, dst, wire.Filter{})
			}
			src.e.End(7, zmoq.ErrCanceled)
			src.e.End(11, nil)
			src.run()
			dst.run()

			// The transition from 4 to 6 covers a start of 5, but not 4.
			want := []byte{0x10, 0, 3, 128, 6, 1, 46, 1, 1, 48, 1, 1, 50}
			fins := 1
			if tc.restore {
				fins = 0
			}
			if !bytes.Equal(dst.b[11], want) || dst.fins != fins || dst.resets != 2-fins {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestPlainReplayAfterGroupEnd(t *testing.T) {
	for _, tc := range []struct {
		name  string
		start uint64
	}{
		{name: "single object on loan"},
		{name: "complete prefix", start: 4},
		{name: "requested suffix", start: 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := subscribedPair(t, broker(t), zmoq.Limits{Subgroups: 1, PendingBytes: 5})
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			src.e.Remote(15, true)
			original := []byte{0x59, 7, 3, 128, 4, 0, 1, 44, 1, 0, 1, 46, 1, 0, 1, 48}
			if tc.start == 0 {
				dst.hold = 7
				original = original[:8]
			}
			src.e.Input(7, original)
			dst.run()
			if tc.start != 0 {
				updateFilter(t, dst, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: tc.start}})
			}

			// A plain replay covers 4, 6 and 8. Another reader supplies properties on 10.
			src.e.Input(11, []byte{0x50, 7, 3, 128, 4, 1, 44, 1, 1, 46, 1, 1, 48})
			src.e.Input(15, []byte{0x11, 7, 3, 128, 8, 0, 1, 48, 1, 4, 11, 2, 16, 1, 1, 50})
			src.e.End(7, zmoq.ErrCanceled)
			src.e.End(11, zmoq.ErrCanceled)
			src.e.End(15, nil)
			src.run()
			dst.run()
			if tc.start == 0 {
				finishLoan(t, dst, 44)
			}
			dst.run()

			want := []byte{0x51, 0, 3, 128, 4, 0, 1, 44, 1, 0, 1, 46, 1, 0, 1, 48, 1, 4, 11, 2, 16, 1, 1, 50}
			if tc.start == 5 {
				want = []byte{0x11, 0, 3, 128, 6, 0, 1, 46, 1, 0, 1, 48, 1, 4, 11, 2, 16, 1, 1, 50}
			}
			if !bytes.Equal(dst.b[11], want) || dst.fins != 1 || dst.resets != 1 || malformedPublication(dst) {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestOverlappingReplays(t *testing.T) {
	for _, tc := range []struct {
		name      string
		winner    uint64
		flag, gap bool
	}{
		{name: "first reader continues", winner: 11},
		{name: "second reader continues", winner: 15},
		{name: "only the reset reader declares group end", winner: 15, flag: true},
		{name: "missing predecessor", winner: 15, gap: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := subscribedPair(t, broker(t), zmoq.Limits{Subgroups: 1})
			dst.hold = 7
			src.e.Remote(7, true)
			src.e.Input(7, []byte{0x50, 7, 3, 128, 4, 1, 44, 1, 1, 46, 1, 1, 48})
			dst.run()

			// Both readers can supply a header that encodes properties on 10.
			// A repeated 4 preserves 6. An unmarked 8 cannot establish 6.
			replay := []byte{0x51, 7, 3, 128, 4, 0, 1, 44, 1, 0, 1, 46, 1, 0, 1, 48, 1, 4, 11, 2, 16, 1, 1, 50}
			src.e.Remote(11, true)
			src.e.Remote(15, true)
			if tc.gap {
				src.e.Input(11, replay[:8])
				src.e.Input(15, []byte{0x11, 7, 3, 128, 8, 0, 1, 48})
				src.e.Input(15, replay[16:])
				src.e.End(11, zmoq.ErrCanceled)
			} else {
				first := bytes.Clone(replay[:12])
				if tc.flag {
					first[0] |= 0x08
				}
				src.e.Input(11, first)
				src.e.Input(15, replay[:8])
				if tc.flag {
					// The flagged reader catches up before resetting.
					src.e.Input(11, replay[12:16])
				}
				if tc.winner == 11 {
					src.e.End(15, zmoq.ErrCanceled)
					src.e.Input(11, replay[12:])
				} else {
					src.e.End(11, zmoq.ErrCanceled)
					src.e.Input(15, replay[8:])
				}
			}
			src.e.End(7, zmoq.ErrCanceled)
			src.e.End(tc.winner, nil)
			src.run()
			finishLoan(t, dst, 44)
			dst.run()

			replay[1] = 0
			want, fins := replay, 1
			if tc.gap {
				want, fins = append([]byte{0x11, 0, 3, 128, 10}, replay[17:]...), 0
			}
			if !bytes.Equal(dst.b[11], want) || dst.fins != fins || dst.resets != 2-fins || malformedPublication(dst) {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestQueuedSubgroupHandoff(t *testing.T) {
	for _, tc := range []struct {
		name       string
		replicated bool
		tail       bool
		separate   bool
		repeat     bool
	}{
		{name: "two frames"},
		{name: "repeat at capacity", repeat: true},
		{name: "replicas", replicated: true},
		{name: "queued tail", tail: true},
		{name: "replicas with tail", replicated: true, tail: true},
		{name: "two gaps", tail: true, separate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := smallRelay(t)
			if tc.replicated {
				r = replicas(t)
			} else if tc.tail {
				r = broker(t)
			}
			src, dst := subscribedPair(t, r, zmoq.Limits{Subgroups: 1, PendingBytes: 1})
			dst.hold = 7
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			src.e.Input(7, []byte{0x10, 7, 3, 128})
			src.e.Input(11, []byte{0x50, 7, 3, 128, 4, 1, 44})
			dst.run()

			// Only reader 11 establishes that 6 follows 4. An unmarked
			// repeat must leave both frames in place until then.
			src.e.Input(7, []byte{6, 1, 46})
			if tc.repeat {
				src.e.Remote(15, true)
				src.e.Input(15, []byte{0x10, 7, 3, 128, 6, 1, 46})
				src.e.End(15, zmoq.ErrCanceled)
			}
			if tc.separate {
				// The 6 to 8 transition is confirmed before 4 to 6.
				src.e.Remote(15, true)
				src.e.Input(15, []byte{0x10, 7, 3, 128, 8, 1, 48})
				src.e.End(15, zmoq.ErrCanceled)
			}
			if tc.tail {
				src.e.Input(7, []byte{1, 1, 48})
			}
			src.e.Input(11, []byte{1, 1, 46})
			if tc.tail {
				src.e.Input(11, []byte{1, 1, 48})
			}
			src.e.End(7, zmoq.ErrCanceled)
			src.e.End(11, nil)
			src.run()
			dst.run()
			finishLoan(t, dst, 44)

			want := []byte{0x50, 0, 3, 128, 4, 1, 44, 1, 1, 46}
			tail := []byte{1, 1, 48}
			if tc.replicated {
				want = []byte{0x51, 0, 3, 128, 4, 0, 1, 44, 1, 0, 1, 46}
				tail = []byte{1, 0, 1, 48}
			}
			if tc.tail {
				want = append(want, tail...)
			}
			if !bytes.Equal(dst.b[7], want) || dst.fins != 1 || dst.resets != 0 || malformedPublication(dst) {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestQueuedHandoffAfterUpdate(t *testing.T) {
	src, dst := subscribedPair(t, broker(t), zmoq.Limits{Subgroups: 1, PendingBytes: 1})
	dst.hold = 7
	src.e.Remote(7, true)
	src.e.Remote(11, true)
	src.e.Input(11, []byte{0x50, 7, 3, 128, 4, 1, 44})
	dst.run()
	src.e.Input(7, []byte{0x10, 7, 3, 128, 6, 1, 46})

	// The new start excludes 4. Reader 11 confirms that 6 is next
	// before the interrupted write of 4 returns its loan.
	updateFilter(t, dst, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: 5}})
	src.e.Input(11, []byte{1, 1, 46})
	src.e.End(7, zmoq.ErrCanceled)
	src.e.End(11, nil)
	src.run()
	dst.run()
	if !bytes.Equal(dst.loan, []byte{44}) || dst.uni != 11 {
		t.Fatalf("loan %x, next stream %d", dst.loan, dst.uni)
	}
	dst.hold = 0
	dst.e.Written(7, 1, nil)
	dst.run()
	if !bytes.Equal(dst.b[11], []byte{0x10, 0, 3, 128, 6, 1, 46}) || dst.fins != 1 || dst.resets != 1 {
		t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
	}
}

func TestPromotedSubgroupHead(t *testing.T) {
	from := func(id uint64) wire.Filter {
		return wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: id}}
	}
	for _, tc := range []struct {
		name    string
		head    byte
		pending bool
		restore bool
		replay  bool
	}{
		{name: "restored start", head: 5, restore: true},
		{name: "restored with pending tail", head: 5, pending: true, restore: true},
		{name: "discard excluded replay", head: 5, pending: true, restore: true, replay: true},
		{name: "excluded predecessor", head: 5, pending: true},
		{name: "sparse successor", head: 6, pending: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src, full := subscribedPair(t, r, zmoq.Limits{})
			dst := attachWithLimits(t, r.Downstream(), true, zmoq.Limits{Subgroups: 1, PendingBytes: 1})
			params := wire.Params{Priority: 128, Filter: from(4)}
			request(t, dst, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: params})
			dst.slow = true
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			src.e.Input(11, []byte{0x50, 7, 3, 128, 4, 1, 44})
			dst.run()

			// Reader 7 supplies the payload. Reader 11 establishes that
			// it follows 4 before the filter removes 4 from the queue.
			head := tc.head
			src.e.Input(7, []byte{0x10, 7, 3, 128, head, 1, 40 + head})
			if tc.pending {
				src.e.Remote(15, true)
				src.e.Input(15, []byte{0x10, 7, 3, 128, head + 2, 1, 42 + head})
				src.e.End(15, zmoq.ErrCanceled)
			}
			src.e.Input(11, []byte{head - 5, 1, 40 + head})
			if tc.replay {
				src.e.Remote(19, true)
				src.e.Input(19, []byte{0x51, 7, 3, 128, 4, 0, 1, 44})
			}
			updateFilter(t, dst, from(5))
			if tc.replay {
				src.e.End(19, zmoq.ErrCanceled)
			}
			src.e.Input(11, []byte{1, 1, 42 + head})
			if tc.restore {
				msg := wire.Message{ID: 4, Params: params, Present: wire.LocationFilter}
				dst.e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, msg))
				dst.run()
				if kinds := frames(t, dst, 0); len(kinds) != 3 || kinds[2] != wire.RequestOK {
					t.Fatal(kinds)
				}
			}
			src.e.End(7, zmoq.ErrCanceled)
			src.e.End(11, nil)
			src.run()
			full.run()
			dst.run()
			if len(dst.b[7]) != 0 || dst.resets != 1 || dst.fins != 0 {
				t.Fatalf("interrupted stream %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
			dst.slow = false
			dst.e.Writable(11)
			dst.run()

			want := []byte{0x10, 0, 3, 128, head, 1, 40 + head, 1, 1, 42 + head}
			if !bytes.Equal(dst.b[11], want) || dst.fins+dst.resets != 2 ||
				(dst.fins == 0) != tc.restore || full.fins != 1 || full.resets != 0 {
				t.Fatalf("streams %x, FINs %d resets %d, full %d/%d", dst.b, dst.fins, dst.resets, full.fins, full.resets)
			}
		})
	}
}

func TestReplayDuringQueuedHandoff(t *testing.T) {
	for _, tc := range []struct {
		name           string
		objects, queue int
	}{
		{"frame limit", 3, 7},
		{"slot limit", 8, 2},
		{"spare capacity", 8, 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := relay.New(relay.Options{
				Objects: tc.objects, Queue: tc.queue,
				Authorize: func(zmoq.Session, zmoq.Track) bool { return true },
			})
			if err != nil {
				t.Fatal(err)
			}
			src, dst := subscribedPair(t, r, zmoq.Limits{Subgroups: 1, PendingBytes: 1})
			dst.hold = 7
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			src.e.Remote(15, true)
			src.e.Input(15, []byte{0x50, 7, 3, 128, 4, 1, 44})
			dst.run()

			// A replay of 4 enables properties before reader 15 confirms
			// the queued 6. Neither payload needs another delivery slot.
			src.e.Input(7, []byte{0x10, 7, 3, 128, 6, 1, 46})
			src.e.Input(11, []byte{0x51, 7, 3, 128, 4, 0, 1, 44})
			src.e.Input(15, []byte{1, 1, 46})
			src.e.End(7, zmoq.ErrCanceled)
			src.e.End(11, zmoq.ErrCanceled)
			src.e.End(15, nil)
			src.run()
			dst.run()
			finishLoan(t, dst, 44)

			want := []byte{0x50, 0, 3, 128, 4, 1, 44, 1, 1, 46}
			if !bytes.Equal(dst.b[7], want) || dst.fins != 1 || dst.resets != 0 || len(frames(t, dst, 0)) != 1 {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
			sendGroup(src, 19, 7, 4, 99)
			dst.run()
			if !bytes.Equal(dst.b[11], []byte{0x50, 0, 4, 128, 0, 1, 99}) || dst.fins != 2 {
				t.Fatalf("next group %x, FINs %d", dst.b, dst.fins)
			}
		})
	}
}

func TestReplayConfirmsQueuedTail(t *testing.T) {
	for _, reader := range []string{"original", "replay"} {
		t.Run(reader, func(t *testing.T) {
			src, dst := subscribedPair(t, broker(t), zmoq.Limits{Subgroups: 1})
			dst.hold = 7
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			src.e.Remote(15, true)
			src.e.Input(15, []byte{0x50, 7, 3, 128, 4, 1, 44})
			dst.run()
			src.e.Input(7, []byte{0x10, 7, 3, 128, 6, 1, 46})

			// Either reader can confirm 6. Only the complete replay
			// can carry the properties on 7.
			replay := []byte{0x51, 7, 3, 128, 4, 0, 1, 44, 1, 0, 1, 46, 0, 4, 11, 2, 16, 1, 1, 47}
			src.e.Input(11, replay[:8])
			if reader == "original" {
				src.e.Input(15, []byte{1, 1, 46})
			}
			src.e.Input(11, replay[8:])
			src.e.End(7, zmoq.ErrCanceled)
			src.e.End(15, zmoq.ErrCanceled)
			src.e.End(11, nil)
			src.run()
			dst.run()
			finishLoan(t, dst, 44)
			dst.run()

			replay[1] = 0
			if !bytes.Equal(dst.b[11], replay) || dst.resets != 1 || dst.fins != 1 || malformedPublication(dst) {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestOverlappingSubgroupTail(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		ahead, resetFirst, hold bool
	}{
		{name: "tail after reset", resetFirst: true},
		{name: "tail before reset"},
		{name: "pending first object", hold: true},
		{name: "tail already sent", ahead: true},
		{name: "tail queued", ahead: true, hold: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := subscribedPair(t, broker(t), zmoq.Limits{PendingBytes: 1})
			if tc.hold {
				dst.hold = 7
			}
			// Both streams start at object 2. Only stream 7 carries object 4.
			first := []byte{0x58, 7, 3, 128, 2, 1, 42}
			tail := []byte{1, 1, 43}
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			if tc.ahead {
				src.e.Input(7, first)
				src.e.Input(7, tail)
				dst.run()
			}
			src.e.Input(11, first)
			dst.run()
			if !tc.ahead {
				src.e.Input(7, first)
			}
			if tc.resetFirst {
				src.e.End(11, zmoq.ErrCanceled)
			}
			if !tc.ahead {
				src.e.Input(7, tail)
			}
			src.e.End(7, nil)
			if !tc.resetFirst {
				src.e.End(11, zmoq.ErrCanceled)
			}
			src.run()
			dst.run()
			if tc.hold {
				finishLoan(t, dst, 42)
			}
			want := []byte{0x58, 0, 3, 128, 2, 1, 42, 1, 1, 43}
			if !bytes.Equal(dst.b[7], want) || dst.fins != 1 || dst.resets != 0 || malformedPublication(dst) {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestDuplicateSubgroupHead(t *testing.T) {
	for _, tc := range []struct {
		name                           string
		burst, hold, blocked, filtered bool
	}{
		{name: "before writer turn", burst: true},
		{name: "pending", hold: true},
		{name: "blocked", blocked: true},
		{name: "written"},
		{name: "filtered group end", filtered: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := subscribedPair(t, smallRelay(t), zmoq.Limits{PendingBytes: 1, Subgroups: 1})
			// Both frames are needed for distinct objects, even while the
			// writer still owns the first one.
			b := []byte{0x50, 7, 3, 128, 0, 1, 42, 0, 1, 43}
			if tc.filtered {
				updateFilter(t, dst, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3}})
				b[0] |= 8
			}
			control := len(frames(t, dst, 0))
			if tc.hold {
				dst.hold = 7
			}
			if tc.blocked {
				dst.blocked = 7
			}
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			src.e.Input(7, b[:7])
			if !tc.burst {
				dst.run()
			}
			src.e.Input(11, b)
			src.e.End(7, zmoq.ErrCanceled)
			src.e.End(11, nil)
			src.run()
			dst.run()
			if tc.hold {
				finishLoan(t, dst, 42)
			}
			if tc.blocked {
				dst.blocked = 0
				dst.e.Writable(7)
				dst.run()
			}

			want := []byte{0x50, 0, 3, 128, 0, 1, 42, 0, 1, 43}
			if !bytes.Equal(dst.b[7], want) || len(dst.b[11]) != 0 || dst.fins != 1 || dst.resets != 0 ||
				len(frames(t, dst, 0)) != control || malformedPublication(dst) {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestEffectiveReplayHeader(t *testing.T) {
	for _, tc := range []struct {
		name            string
		first, replay   byte
		filter, update  bool
		withdraw, reuse bool
	}{
		{name: "writer omitted flag", first: 0x58, replay: 0x50, filter: true, reuse: true},
		{name: "replay omits flag", first: 0x50, replay: 0x58, filter: true, reuse: true},
		{name: "filter during loan", first: 0x50, replay: 0x58, update: true, reuse: true},
		{name: "claim withdrawn during loan", first: 0x50, replay: 0x58, withdraw: true, reuse: true},
		{name: "reserved flag", first: 0x58, replay: 0x50},
		{name: "confirmed flag", first: 0x50, replay: 0x58},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := subscribedPair(t, broker(t), zmoq.Limits{Subgroups: 1, PendingBytes: 1})
			filter := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3}}
			if tc.filter {
				updateFilter(t, dst, filter)
			}
			dst.hold = 7
			src.e.Remote(7, true)
			src.e.Input(7, []byte{tc.first, 7, 3, 128, 4, 1, 44})
			dst.run()
			src.e.Remote(11, true)
			src.e.Input(11, []byte{tc.replay, 7, 3, 128, 4, 1, 44})
			if tc.update {
				updateFilter(t, dst, filter)
			}
			if tc.withdraw {
				src.e.End(11, zmoq.ErrCanceled)
				src.e.Remote(15, true)
				src.e.Input(15, []byte{0x50, 7, 3, 128, 4, 1, 44, 1, 1, 46})
				src.e.End(15, nil)
			} else {
				src.e.Input(11, []byte{1, 1, 46})
				src.e.End(11, nil)
			}
			src.e.End(7, zmoq.ErrCanceled)
			src.run()
			finishLoan(t, dst, 44)

			stream, header, resets := uint64(11), tc.replay, 1
			if tc.reuse {
				stream, header, resets = 7, 0x50, 0
			}
			want := []byte{header, 0, 3, 128, 4, 1, 44, 1, 1, 46}
			if !bytes.Equal(dst.b[stream], want) || dst.fins != 1 || dst.resets != resets {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestPendingSubgroupFIN(t *testing.T) {
	for _, tc := range []struct {
		name        string
		hold, block bool
	}{
		{name: "scheduled"},
		{name: "blocked", block: true},
		{name: "after loan", hold: true, block: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := subscribedPair(t, broker(t), zmoq.Limits{Subgroups: 1})
			if tc.hold {
				dst.hold = 7
			}
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			b := []byte{0x50, 7, 3, 128, 2, 1, 42}
			src.e.Input(11, b)
			dst.run()
			src.e.End(11, nil)
			if tc.block {
				dst.blocked = 7
				if tc.hold {
					finishLoan(t, dst, 42)
				}
				dst.run()
			}
			// The payload is complete, but the sender still owns the key.
			src.e.Input(7, b)
			src.e.End(7, zmoq.ErrCanceled)
			dst.blocked = 0
			if tc.block {
				dst.e.Writable(7)
			}
			dst.run()
			sendGroup(src, 15, 7, 5, 99)
			dst.run()
			if dst.fins != 2 || dst.resets != 0 || len(frames(t, dst, 0)) != 1 || !bytes.HasSuffix(dst.b[11], []byte{99}) {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestDelayedPropertyReplay(t *testing.T) {
	for _, tc := range []struct {
		name              string
		early, hold, full bool
	}{
		{name: "split across FIN"},
		{name: "before FIN", early: true},
		{name: "before FIN during write", early: true, hold: true},
		{name: "both frames occupied", hold: true, full: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			if tc.full {
				r = smallRelay(t)
			}
			src, dst := subscribedPair(t, r, zmoq.Limits{Subgroups: 1, PendingBytes: 1})
			if tc.hold {
				dst.hold = 7
			}
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			plain := []byte{0x50, 7, 3, 128, 2, 1, 42, 1, 1, 43}
			rich := []byte{0x51, 7, 3, 128, 2, 0, 1, 42}
			main := uint64(11)
			if tc.full {
				main = 15
				src.e.Remote(main, true)
				src.e.Input(11, plain[:7])
			} else if !tc.early {
				src.e.Input(7, rich[:7])
				rich = rich[7:]
			}
			src.e.Input(main, plain)
			dst.run()
			if tc.early {
				src.e.Input(7, rich)
				dst.run()
			}
			src.e.End(main, nil)
			if !tc.early {
				src.e.Input(7, rich)
			}
			src.e.End(7, zmoq.ErrCanceled)
			if tc.full {
				src.e.End(11, zmoq.ErrCanceled)
			}
			src.run()
			dst.run()
			if tc.hold {
				finishLoan(t, dst, 42)
				dst.run()
			}
			plain[1] = 0
			if !bytes.Equal(dst.b[7], plain) || dst.fins != 1 || dst.resets != 0 || len(frames(t, dst, 0)) != 1 {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestReplayHeaderAtCapacity(t *testing.T) {
	for _, tc := range []struct {
		name    string
		objects int
		header  byte
	}{
		{"frame", 1, 0x51},
		{"slot", 4, 0x58},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := relay.New(relay.Options{
				Objects: tc.objects, Queue: 1,
				Authorize: func(zmoq.Session, zmoq.Track) bool { return true },
			})
			if err != nil {
				t.Fatal(err)
			}
			src, dst := subscribedPair(t, r, zmoq.Limits{})
			dst.hold = 7
			src.e.Remote(7, true)
			src.e.Input(7, []byte{0x50, 7, 3, 128, 0, 1, 42})
			dst.run()
			fins := 1
			if tc.objects > 1 {
				// A different subgroup occupies the last delivery slot.
				sendGroup(src, 11, 7, 4, 43)
				fins++
			}
			src.e.Remote(15, true)
			replay := []byte{tc.header, 7, 3, 128, 0}
			if tc.header&1 != 0 {
				replay = append(replay, 0)
			}
			src.e.Input(15, append(replay, 1, 42))
			src.e.End(7, zmoq.ErrCanceled)
			src.e.End(15, nil)
			src.run()
			finishLoan(t, dst, 42)
			if dst.fins != fins || dst.resets != 0 || len(frames(t, dst, 0)) != 1 {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestReplayBudget(t *testing.T) {
	for _, tc := range []struct {
		name        string
		objects     int
		beforeWrite bool
	}{
		{"both frames borrowed or queued", 2, true},
		{"both slots borrowed or queued", 4, true},
		{"reclaim frame", 2, false},
		{"reclaim slot", 4, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := relay.New(relay.Options{
				Objects: tc.objects, Queue: 1,
				Authorize: func(zmoq.Session, zmoq.Track) bool { return true },
			})
			if err != nil {
				t.Fatal(err)
			}
			src, dst := subscribedPair(t, r, zmoq.Limits{})
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			plain := []byte{0x50, 7, 3, 128, 0, 1, 42, 0, 1, 43, 0, 1, 44, 0, 1, 45}
			src.e.Input(11, plain[:10])
			if !tc.beforeWrite {
				dst.run()
			}
			// This shorter replay must yield space to the original tail.
			src.e.Input(7, []byte{0x51, 7, 3, 128, 0, 0, 1, 42})
			dst.run()
			src.e.Input(11, plain[10:])
			src.e.End(7, zmoq.ErrCanceled)
			src.e.End(11, nil)
			src.run()
			dst.run()
			plain[1] = 0
			if !bytes.Equal(dst.b[7], plain) || dst.fins != 1 || dst.resets != 0 || len(frames(t, dst, 0)) != 1 {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestCompleteReplayAtCapacity(t *testing.T) {
	for _, tc := range []struct {
		name           string
		objects, queue int
		end, tail      bool
	}{
		{name: "property header", objects: 2, queue: 4},
		{name: "group end", objects: 4, queue: 1, end: true},
		{name: "complete replay at frame limit", objects: 4, queue: 8, tail: true},
		{name: "complete replay at slot limit", objects: 8, queue: 3, tail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := relay.New(relay.Options{
				Objects: tc.objects, Queue: tc.queue,
				Authorize: func(zmoq.Session, zmoq.Track) bool { return true },
			})
			if err != nil {
				t.Fatal(err)
			}
			src, dst := subscribedPair(t, r, zmoq.Limits{Subgroups: 1})
			dst.hold = 7
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			src.e.Input(7, []byte{0x50, 7, 3, 128, 4, 1, 44})
			dst.run()

			// The alternate catches up while 4 is on loan. Its repeated
			// payloads must leave room for the next distinct object.
			replay := []byte{0x51, 7, 3, 128, 4, 0, 1, 44}
			suffix := []byte{1, 0, 1, 46}
			if tc.end {
				replay = []byte{0x58, 7, 3, 128, 4, 1, 44}
				suffix = []byte{1, 1, 46}
			}
			if tc.tail {
				src.e.Input(7, []byte{1, 1, 46})
				replay = append(replay, 1, 0, 1, 46)
				// Only the replay can encode the properties on 7.
				suffix = []byte{0, 4, 11, 2, 16, 1, 1, 47}
			}
			src.e.Input(11, replay)
			src.e.Input(11, suffix)
			src.e.End(7, zmoq.ErrCanceled)
			src.e.End(11, nil)
			src.run()
			dst.run()
			finishLoan(t, dst, 44)
			dst.run()

			want := []byte{0x50, 0, 3, 128, 4, 1, 44, 1, 1, 46}
			stream, resets := uint64(7), 0
			if tc.tail {
				replay[1] = 0
				want = append(replay, suffix...)
				stream, resets = 11, 1
			}
			if !bytes.Equal(dst.b[stream], want) || dst.fins != 1 || dst.resets != resets || len(frames(t, dst, 0)) != 1 {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
			sendGroup(src, 15, 7, 4, 99)
			dst.run()
			if !bytes.Equal(dst.b[stream+4], []byte{0x50, 0, 4, 128, 0, 1, 99}) || dst.fins != 2 {
				t.Fatalf("next group %x, FINs %d", dst.b, dst.fins)
			}
		})
	}
}

func TestReplayPressureWithPendingTail(t *testing.T) {
	r, err := relay.New(relay.Options{
		Objects:   3,
		Authorize: func(zmoq.Session, zmoq.Track) bool { return true },
	})
	if err != nil {
		t.Fatal(err)
	}
	src, dst := subscribedPair(t, r, zmoq.Limits{Subgroups: 1})
	dst.hold = 7
	src.e.Remote(7, true)
	src.e.Remote(11, true)
	src.e.Remote(15, true)
	src.e.Input(7, []byte{0x50, 7, 3, 128, 4, 1, 44})
	dst.run()
	src.e.Input(11, []byte{0x51, 7, 3, 128, 4, 0, 1, 44})
	// Reader 15 needs the duplicate's frame for 8 before reader 11
	// establishes that 6 follows 4.
	src.e.Input(15, []byte{0x10, 7, 3, 128, 6, 1, 46, 1, 1, 48})
	src.e.Input(11, []byte{1, 0, 1, 46, 1, 0, 1, 48})
	src.e.End(7, zmoq.ErrCanceled)
	src.e.End(15, zmoq.ErrCanceled)
	src.e.End(11, nil)
	src.run()
	dst.run()
	finishLoan(t, dst, 44)
	want := []byte{0x50, 0, 3, 128, 4, 1, 44, 1, 1, 46, 1, 1, 48}
	if !bytes.Equal(dst.b[7], want) || dst.fins != 1 || dst.resets != 0 || len(frames(t, dst, 0)) != 1 {
		t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
	}
}

func TestReplayWithSharedFrames(t *testing.T) {
	r, err := relay.New(relay.Options{
		Objects:   4,
		Authorize: func(zmoq.Session, zmoq.Track) bool { return true },
	})
	if err != nil {
		t.Fatal(err)
	}
	src, a := subscribedPair(t, r, zmoq.Limits{Subgroups: 1})
	b := attachWithLimits(t, r.Downstream(), true, zmoq.Limits{Subgroups: 1})
	b.join()
	b.run()
	a.hold = 7
	src.e.Remote(7, true)
	src.e.Remote(11, true)
	src.e.Input(7, []byte{0x50, 7, 3, 128, 4, 1, 44})
	a.run()
	b.run()
	// A holds 4 and B holds 6. Releasing A's queued 6 does not
	// return its frame to the shared pool.
	b.blocked = 7
	src.e.Input(7, []byte{1, 1, 46})
	b.run()
	src.e.Input(11, []byte{0x51, 7, 3, 128, 4, 0, 1, 44, 1, 0, 1, 46, 1, 0, 1, 48})
	src.e.End(7, zmoq.ErrCanceled)
	src.e.End(11, nil)
	src.run()
	finishLoan(t, a, 44)
	b.blocked = 0
	b.e.Writable(7)
	b.run()
	want := []byte{0x50, 0, 3, 128, 4, 1, 44, 1, 1, 46, 1, 1, 48}
	for _, dst := range []*peer{a, b} {
		if !bytes.Equal(dst.b[7], want) || dst.fins != 1 || dst.resets != 0 || len(frames(t, dst, 0)) != 1 {
			t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
		}
	}
}

func TestReplayBeyondQueue(t *testing.T) {
	for _, tc := range []struct {
		name       string
		properties bool
	}{
		{"empty lists", false},
		{"later properties", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := subscribedPair(t, smallRelay(t), zmoq.Limits{Subgroups: 1})
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			plain := []byte{0x50, 7, 3, 128, 0, 1, 42, 0, 1, 43, 0, 1, 44, 0, 1, 45}
			src.e.Input(7, plain[:10])
			dst.run()
			src.e.Input(7, plain[10:13])
			dst.run()

			// Replaying 0 through 2 exceeds the two available slots.
			// Object 3 still fits the original plain stream.
			src.e.Input(11, []byte{0x51, 7, 3, 128, 0, 0, 1, 42, 0, 0, 1, 43, 0, 0, 1, 44, 0, 0, 1, 45})
			dst.run()
			if tc.properties {
				// Object 4 on the same reader needs a new header.
				src.e.Input(11, []byte{0, 4, 11, 2, 16, 1, 1, 46})
			}
			src.e.End(7, zmoq.ErrCanceled)
			src.e.End(11, nil)
			src.run()
			dst.run()
			plain[1] = 0
			if !bytes.Equal(dst.b[7], plain) || len(frames(t, dst, 0)) != 1 {
				t.Fatalf("streams %x", dst.b)
			}
			if tc.properties {
				want := []byte{0x11, 0, 3, 128, 4, 4, 11, 2, 16, 1, 1, 46}
				if !bytes.Equal(dst.b[11], want) || dst.fins != 0 || dst.resets != 2 {
					t.Fatalf("suffix %x, FINs %d resets %d", dst.b[11], dst.fins, dst.resets)
				}
			} else if dst.fins != 1 || dst.resets != 0 {
				t.Fatalf("FINs %d resets %d", dst.fins, dst.resets)
			}
		})
	}
}

func TestRequestedSubgroupReplay(t *testing.T) {
	for _, tc := range []struct {
		name                            string
		trailing, hold, unmarked, split bool
	}{
		{name: "extend after write"},
		{name: "extend during loan", hold: true},
		{name: "delayed copy", trailing: true},
		{name: "delayed copy during loan", trailing: true, hold: true},
		{name: "payload after FIN", trailing: true, split: true},
		{name: "unmarked start", unmarked: true, hold: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := subscribedPair(t, smallRelay(t), zmoq.Limits{Subgroups: 1, PendingBytes: 1})
			start := uint64(3)
			data := []byte{0x50, 7, 3, 128, 2, 1, 42, 1, 1, 43, 1, 1, 44}
			if tc.unmarked {
				start = 4
				data = []byte{0x10, 7, 3, 128, 4, 1, 43, 1, 1, 44}
			}
			updateFilter(t, dst, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: start}})
			if tc.hold {
				dst.hold = 7
			}
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			// Only objects 4 and 6 are requested. A repeat of 4 must
			// leave the second frame available for 6.
			short := data[:len(data)-3]
			if tc.split {
				src.e.Input(7, short[:len(short)-1])
				short = short[len(short)-1:]
			}
			if tc.trailing {
				src.e.Input(11, data)
				dst.run()
				if tc.split {
					src.e.End(11, nil)
				}
				src.e.Input(7, short)
			} else {
				src.e.Input(7, short)
				dst.run()
				src.e.Input(11, data)
			}
			src.e.End(7, zmoq.ErrCanceled)
			if !tc.split {
				src.e.End(11, nil)
			}
			src.run()
			dst.run()
			if tc.hold {
				finishLoan(t, dst, 43)
			}
			want := []byte{0x10, 0, 3, 128, 4, 1, 43, 1, 1, 44}
			if !bytes.Equal(dst.b[7], want) || dst.fins != 1 || dst.resets != 0 || len(frames(t, dst, 0)) != 2 {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestRequestedReplayAfterUpdate(t *testing.T) {
	src, dst := subscribedPair(t, broker(t), zmoq.Limits{Subgroups: 1, PendingBytes: 1})
	dst.hold = 7
	src.e.Remote(7, true)
	src.e.Remote(11, true)
	b := []byte{0x50, 7, 3, 128, 2, 1, 42, 1, 1, 43, 1, 1, 44}
	src.e.Input(7, b[:10])
	dst.run()
	// Remove the borrowed head. Object 4 remains queued during the replay.
	updateFilter(t, dst, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: 3}})
	src.e.Input(11, b)
	src.e.End(7, zmoq.ErrCanceled)
	src.e.End(11, nil)
	src.run()
	dst.run()
	if !bytes.Equal(dst.loan, []byte{42}) || dst.uni != 11 {
		t.Fatalf("loan %x, next stream %d", dst.loan, dst.uni)
	}
	dst.hold = 0
	dst.e.Written(7, 1, nil)
	dst.run()
	want := []byte{0x10, 0, 3, 128, 4, 1, 43, 1, 1, 44}
	if !bytes.Equal(dst.b[11], want) || dst.fins != 1 || dst.resets != 1 {
		t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
	}
}

func TestRequestedReplayForLateSubscriber(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		start                uint64
		replicated, unmarked bool
		fins                 int
	}{
		{name: "single", start: 3, fins: 1},
		{name: "replicas", start: 3, replicated: true, fins: 1},
		{name: "exact start", start: 4, unmarked: true, fins: 1},
		{name: "exact start with replicas", start: 4, replicated: true, unmarked: true, fins: 1},
		{name: "missing earlier object", start: 2, unmarked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			if tc.replicated {
				r = replicas(t)
			}
			src, first := subscribedPair(t, r, zmoq.Limits{})
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			b := []byte{0x50, 7, 3, 128, 2, 1, 42, 1, 1, 43, 1, 1, 44}
			live, replay := uint64(7), uint64(11)
			replacement := b
			if tc.unmarked {
				// The older stream starts at 4 and resets. Only the
				// complete stream can confirm the end at 6.
				live, replay = 11, 7
				replacement = []byte{0x10, 7, 3, 128, 4, 1, 43, 1, 1, 44}
			}
			src.e.Input(live, b[:10])
			first.run()
			late := attach(t, r.Downstream(), true)
			filter := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: tc.start}}
			request(t, late, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Filter: filter}})
			// The late subscriber initially receives 6 without the required 4.
			src.e.Input(live, b[10:])
			first.run()
			late.run()
			src.e.Input(replay, replacement)
			src.e.End(7, zmoq.ErrCanceled)
			src.e.End(11, nil)
			src.run()
			first.run()
			late.run()
			want := []byte{0x10, 0, 3, 128, 4, 1, 43, 1, 1, 44}
			if tc.replicated {
				want = []byte{0x11, 0, 3, 128, 4, 0, 1, 43, 1, 0, 1, 44}
			}
			if !bytes.Equal(late.b[11], want) || late.fins != tc.fins || late.resets != 2-tc.fins || first.fins != 1 || first.resets != 0 {
				t.Fatalf("first %x, late %x, FINs %d resets %d", first.b, late.b, late.fins, late.resets)
			}
		})
	}
}

func TestNarrowQueuedReplay(t *testing.T) {
	for _, tc := range []struct {
		name       string
		start      uint64
		wait, hold bool
		tail       bool
		flags      byte
	}{
		{name: "waiting", start: 6, wait: true},
		{name: "borrowed", start: 5, hold: true},
		{name: "written", start: 5},
		{name: "waiting with tail", start: 6, wait: true, tail: true},
		{name: "borrowed with tail", start: 5, hold: true, tail: true},
		{name: "written with tail", start: 5, tail: true},
		{name: "optional properties", start: 5, hold: true, tail: true, flags: 0x01},
		{name: "unconfirmed end", start: 6, wait: true, tail: true, flags: 0x08},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src, first := subscribedPair(t, r, zmoq.Limits{})
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			src.e.Input(7, []byte{0x10 | tc.flags, 7, 3, 128})
			src.e.Input(11, []byte{0x50, 7, 3, 128, 2, 1, 42, 1, 1, 43})
			first.run()
			late := attachWithLimits(t, r.Downstream(), true, zmoq.Limits{PendingBytes: 1})
			filter := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: 4}}
			request(t, late, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Filter: filter}})
			stream, fins := uint64(7), 1
			switch {
			case tc.wait:
				late.blocked = 7
				sendGroup(src, 15, 7, 4, 45)
				late.run()
				stream, fins = 11, 2
			case tc.hold:
				late.hold = 7
			}
			src.e.Input(11, []byte{1, 1, 44})
			late.run()
			if tc.tail {
				if !tc.wait && !tc.hold {
					late.blocked = stream // 6 was written, 8 is pending.
				}
				src.e.Input(11, []byte{1, 1, 45})
				late.run()
			}
			// Removing 4 leaves a duplicate 6, possibly behind 8.
			filter.Start.Object = tc.start
			pending := late.blocked != 0 || late.hold != 0
			if !pending {
				updateFilter(t, late, filter)
			}
			if tc.flags&1 != 0 {
				src.e.Input(7, []byte{4, 0, 1, 43, 1, 0, 1, 44})
			} else {
				src.e.Input(7, []byte{4, 1, 43, 1, 1, 44})
			}
			if pending {
				updateFilter(t, late, filter)
			}
			src.e.End(7, zmoq.ErrCanceled)
			src.e.End(11, nil)
			src.run()
			first.run()
			late.run()
			switch {
			case late.blocked != 0:
				late.blocked = 0
				late.e.Writable(7)
				late.run()
			case tc.hold:
				finishLoan(t, late, 44)
			}
			want := []byte{0x10, 0, 3, 128, 6, 1, 44}
			if tc.tail {
				want = append(want, 1, 1, 45)
			}
			if !bytes.Equal(late.b[stream], want) || late.fins != fins || late.resets != 0 || first.fins != fins || first.resets != 0 {
				t.Fatalf("late %x, FINs %d resets %d, first %x FINs %d resets %d", late.b, late.fins, late.resets, first.b, first.fins, first.resets)
			}
		})
	}
}

func TestNarrowReplayHeader(t *testing.T) {
	// Only the replay can encode the properties on object 10.
	complete := []byte{6, 0, 1, 44, 1, 0, 1, 45, 1, 4, 11, 2, 16, 1, 1, 46}
	for _, tc := range []struct {
		name   string
		replay []byte
		queued int
		resets int
	}{
		{"tail only", []byte{8, 0, 1, 45}, 0, 0},
		{"complete with properties", complete, 0, 1},
		{"catches up after update", complete, 4, 1},
		{"catches up before update", complete, 8, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src, first := subscribedPair(t, r, zmoq.Limits{})
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			src.e.Remote(15, true)
			src.e.Input(7, []byte{0x11, 7, 3, 128})
			src.e.Input(11, []byte{0x10, 7, 3, 128})
			src.e.Input(15, []byte{0x50, 7, 3, 128, 2, 1, 42, 1, 1, 43})
			first.run()
			late := attach(t, r.Downstream(), true)
			filter := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: 4}}
			request(t, late, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Filter: filter}})
			src.e.Input(15, []byte{1, 1, 44})
			late.run()
			late.blocked = 7
			src.e.Input(15, []byte{1, 1, 45})
			if tc.queued == 0 {
				src.e.Input(11, []byte{4, 1, 43})
			} else {
				// After 4, object 6 uses delta 1 instead of an absolute ID.
				src.e.Input(7, append([]byte{4, 0, 1, 43, 1}, tc.replay[1:tc.queued]...))
			}
			late.run()

			// Removing 4 leaves 8 pending, but a replacement still needs 6.
			filter.Start.Object = 5
			updateFilter(t, late, filter)
			src.e.Input(7, tc.replay[tc.queued:])
			src.e.End(15, zmoq.ErrCanceled)
			src.e.End(11, zmoq.ErrCanceled)
			src.e.End(7, nil)
			src.run()
			first.run()
			late.blocked = 0
			late.e.Writable(7)
			late.run()
			var replacement []byte
			if tc.resets != 0 {
				late.run() // Drain the replay after the old sender retires.
				replacement = append([]byte{0x11, 0, 3, 128}, tc.replay...)
			}
			if !bytes.Equal(late.b[7], []byte{0x10, 0, 3, 128, 6, 1, 44, 1, 1, 45}) ||
				!bytes.Equal(late.b[11], replacement) || late.fins != 1 || late.resets != tc.resets {
				t.Fatalf("streams %x, FINs %d resets %d", late.b, late.fins, late.resets)
			}
		})
	}
}

func secondFilterUpdate(t *testing.T, dst *peer, f wire.Filter) {
	t.Helper()
	msg := wire.Message{ID: 4, Params: wire.Params{Priority: 128, Filter: f}, Present: wire.LocationFilter}
	dst.e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, msg))
	dst.run()
	if kinds := frames(t, dst, 0); len(kinds) != 3 || kinds[2] != wire.RequestOK {
		t.Fatal(kinds)
	}
}

func TestNarrowPartialReplay(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		hold, early, restore bool
	}{
		{name: "pending write", hold: true},
		{name: "completed write"},
		{name: "new start before replay", early: true},
		{name: "restore predecessor", hold: true, restore: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src, full := subscribedPair(t, r, zmoq.Limits{})
			dst := attachWithLimits(t, r.Downstream(), true, zmoq.Limits{Subgroups: 1})
			dst.join()
			if tc.hold {
				dst.hold = 7
			}
			src.e.Remote(7, true)
			src.e.Input(7, []byte{0x50, 7, 3, 128, 4, 1, 44, 1, 1, 46, 1, 1, 48})
			dst.run()
			full.run()

			// Only the second reader can carry the properties on 10.
			// Advancing past 4 must leave its copy of 6 available.
			src.e.Remote(11, true)
			replay := []byte{0x51, 7, 3, 128, 4, 0, 1, 44, 1, 0, 1, 46, 1, 0, 1, 48, 1, 4, 11, 2, 16, 1, 1, 50}
			next := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: 5}}
			if tc.early {
				updateFilter(t, dst, next)
			}
			src.e.Input(11, replay[:12])
			if tc.early {
				// Rechecking the same start must keep the alternate.
				secondFilterUpdate(t, dst, next)
			} else {
				updateFilter(t, dst, next)
			}
			src.e.Input(11, replay[12:])
			if tc.restore {
				secondFilterUpdate(t, dst, wire.Filter{})
			}
			src.e.End(7, zmoq.ErrCanceled)
			src.e.End(11, nil)
			src.run()
			if tc.hold {
				if !bytes.Equal(dst.loan, []byte{44}) || dst.uni != 11 {
					t.Fatalf("loan %x next stream %d", dst.loan, dst.uni)
				}
				dst.hold, dst.loan = 0, nil
				dst.e.Written(7, 1, nil)
			}
			for range 3 {
				full.run()
				dst.run()
			}
			want := append([]byte{0x11, 0, 3, 128, 6}, replay[9:]...)
			fins := 1
			if tc.restore {
				fins = 0
			}
			if !bytes.Equal(dst.b[dst.uni-4], want) || dst.fins != fins || full.fins != 1 ||
				dst.fins+dst.resets != int((dst.uni-7)/4) {
				t.Fatalf("streams %x, FINs %d resets %d, full %d/%d", dst.b, dst.fins, dst.resets, full.fins, full.resets)
			}
		})
	}
}

func TestRestoreStartAfterEmptyQueue(t *testing.T) {
	for _, held := range []bool{true, false} {
		src, dst := subscribedPair(t, broker(t), zmoq.Limits{})
		if held {
			dst.hold = 7
		}
		src.e.Remote(7, true)
		src.e.Input(7, []byte{0x50, 7, 3, 128, 4, 1, 44})
		dst.run()
		updateFilter(t, dst, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: 6}})
		if held {
			dst.hold, dst.loan = 0, nil
			dst.e.Written(7, 1, nil)
			dst.run()
		}

		// The new reader starts at 6 without naming its predecessor.
		src.e.Remote(11, true)
		src.e.Input(11, []byte{0x11, 7, 3, 128, 6, 0, 1, 46, 1, 4, 11, 2, 16, 1, 1, 48})
		dst.run()
		secondFilterUpdate(t, dst, wire.Filter{})
		src.e.End(7, zmoq.ErrCanceled)
		src.e.End(11, nil)
		src.run()
		dst.run()
		want := []byte{0x11, 0, 3, 128, 6, 0, 1, 46, 1, 4, 11, 2, 16, 1, 1, 48}
		if !bytes.Equal(dst.b[11], want) || dst.fins != 0 || dst.resets != 2 {
			t.Errorf("held %t, streams %x, FINs %d resets %d", held, dst.b, dst.fins, dst.resets)
		}
	}
}

func TestSkippedObjectAfterDrain(t *testing.T) {
	for _, tc := range []struct {
		name         string
		start        uint64
		after, split bool
		fins         int
	}{
		{name: "restore before suffix", start: 6, split: true},
		{name: "restore before FIN", start: 6, after: true},
		{name: "skip still applies", start: 7, fins: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := forwarding(t, zmoq.Limits{Subgroups: 1}, 0)
			src.e.Remote(7, true)
			src.e.Input(7, []byte{0x50, 7, 3, 128, 4, 1, 44})
			dst.run()

			// Object 4 has drained before the filter excludes 6.
			from := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: 8}}
			updateFilter(t, dst, from)
			src.e.Input(7, []byte{1, 1, 46})
			from.Start.Object = tc.start
			if !tc.after {
				secondFilterUpdate(t, dst, from)
			}
			src.e.Input(7, []byte{1, 1, 48})
			dst.run()
			if tc.after {
				secondFilterUpdate(t, dst, from)
			}
			src.e.End(7, nil)
			src.run()
			dst.run()

			first := []byte{0x50, 0, 3, 128, 4, 1, 44}
			var next []byte
			if tc.split {
				next = []byte{0x10, 0, 3, 128, 8, 1, 48}
			} else {
				first = append(first, 3, 1, 48)
			}
			if !bytes.Equal(dst.b[7], first) || !bytes.Equal(dst.b[11], next) ||
				dst.fins != tc.fins || dst.resets+dst.fins != int((dst.uni-7)/4) {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestTrimAfterWrite(t *testing.T) {
	for _, tc := range []struct {
		name            string
		start           uint64
		pending, replay bool
		fins            int
	}{
		{name: "skip still applies", start: 6, fins: 2},
		{name: "pending tail", start: 6, pending: true, fins: 2},
		{name: "missing successor", start: 5, fins: 1},
		{name: "successor replayed", start: 4, replay: true, fins: 2},
		{name: "earlier omission", start: 2, replay: true, fins: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src := attach(t, r.Upstream(), false)
			dst := attachWithLimits(t, r.Downstream(), true, zmoq.Limits{PendingBytes: 1})
			from := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: 4}}
			request(t, dst, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Filter: from}})
			src.run()
			acceptLive(src, 0, 7, nil)
			dst.run()

			// The writer skips 2 and sends 4. Group 4 then holds the
			// only byte of credit, so 5 waits in the relay queue.
			src.e.Remote(7, true)
			src.e.Input(7, []byte{0x50, 7, 3, 128, 2, 1, 42, 1, 1, 44})
			dst.run()
			dst.hold = 11
			sendGroup(src, 11, 7, 4, 99)
			dst.run()
			src.e.Input(7, []byte{0, 1, 45})
			if tc.pending {
				// The other reader has not established what precedes 7.
				src.e.Remote(15, true)
				src.e.Input(15, []byte{0x10, 7, 3, 128, 7, 1, 47})
			}
			dst.run()
			want := []byte{0x10, 0, 3, 128, 4, 1, 44}
			if !bytes.Equal(dst.b[7], want) {
				t.Fatalf("before update %x", dst.b)
			}

			from.Start.Object = 8
			updateFilter(t, dst, from)
			if tc.pending {
				src.e.End(15, zmoq.ErrCanceled)
			}
			from.Start.Object = tc.start
			secondFilterUpdate(t, dst, from)
			finishLoan(t, dst, 99)
			if tc.replay {
				src.e.Remote(15, true)
				src.e.Input(15, []byte{0x10, 7, 3, 128, 5, 1, 45})
				src.e.End(15, zmoq.ErrCanceled)
				dst.run()
				want = append(want, 0, 1, 45)
			}
			src.e.Input(7, []byte{1, 1, 47})
			src.e.End(7, nil)
			src.run()
			dst.run()

			var replacement []byte
			switch {
			case tc.replay:
				want = append(want, 1, 1, 47)
			case tc.start > 5:
				want = append(want, 2, 1, 47)
			default:
				replacement = []byte{0x10, 0, 3, 128, 7, 1, 47}
			}
			if !bytes.Equal(dst.b[7], want) || !bytes.Equal(dst.b[15], replacement) ||
				dst.fins != tc.fins || dst.fins+dst.resets != int((dst.uni-7)/4) {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestReplayBeforeQueuedSuffix(t *testing.T) {
	tail := []byte{0, 1, 45, 0, 1, 46, 1, 1, 48}
	replay := []byte{0x10, 7, 3, 128, 5, 1, 45, 0, 1, 46, 1, 1, 48}
	resetTail := []byte{0x10, 0, 3, 128, 8, 1, 48}
	for _, tc := range []struct {
		name        string
		objects     int
		promote     bool
		replay      []byte
		want        []byte
		replacement []byte
		fins        int
	}{
		{name: "replay", objects: 4, replay: replay[:10], want: tail, fins: 2},
		{name: "promoted head repeated at capacity", promote: true, objects: 4, replay: replay, want: tail, fins: 2},
		{name: "missing 6", objects: 4, replay: replay[:7], want: tail[:3], replacement: resetTail, fins: 1},
		{name: "only the queued object", objects: 4, replay: []byte{0x10, 7, 3, 128, 8, 1, 48}, replacement: resetTail, fins: 1},
		{
			name:        "replace from an earlier start",
			objects:     6,
			replay:      []byte{0x50, 7, 3, 128, 2, 1, 42, 1, 1, 44, 0, 1, 45, 0, 1, 46},
			replacement: []byte{0x50, 0, 3, 128, 2, 1, 42, 1, 1, 44, 0, 1, 45, 0, 1, 46, 1, 1, 48},
			fins:        2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Reserve one slot for the blocked stream and one for 8.
			// Only distinct objects in the replay need more slots.
			r, err := relay.New(relay.Options{
				Objects: tc.objects, Queue: tc.objects - 1,
				Authorize: func(zmoq.Session, zmoq.Track) bool { return true },
			})
			if err != nil {
				t.Fatal(err)
			}
			src, dst := subscribedPair(t, r, zmoq.Limits{PendingBytes: 1})
			src.e.Remote(7, true)
			src.e.Input(7, []byte{0x10, 7, 3, 128, 4, 1, 44})
			dst.run()
			dst.blocked = 11
			sendGroup(src, 11, 7, 4, 99)
			dst.run()

			// Exclude 5 and 6 before or after they enter the queue.
			from := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: 7}}
			if !tc.promote {
				updateFilter(t, dst, from)
			}
			src.e.Input(7, tail)
			dst.run()
			if tc.promote {
				updateFilter(t, dst, from)
			}
			secondFilterUpdate(t, dst, wire.Filter{})
			src.e.Remote(15, true)
			src.e.Input(15, tc.replay)
			src.e.End(15, zmoq.ErrCanceled)
			src.e.End(7, nil)
			src.run()
			dst.run()
			dst.blocked = 0
			dst.e.Writable(11)
			for range 2 {
				dst.run()
			}

			want := append([]byte{0x10, 0, 3, 128, 4, 1, 44}, tc.want...)
			if !bytes.Equal(dst.b[7], want) || !bytes.Equal(dst.b[15], tc.replacement) ||
				!bytes.HasSuffix(dst.b[11], []byte{99}) || dst.fins != tc.fins ||
				dst.fins+dst.resets != int((dst.uni-7)/4) {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestReplayBeforeFirstWrite(t *testing.T) {
	for _, tc := range []struct {
		name                string
		limits              zmoq.Limits
		start               uint64
		properties, missing bool
	}{
		{name: "reserved header", limits: zmoq.Limits{PendingBytes: 1}, start: 4},
		{name: "waiting for a sender", limits: zmoq.Limits{Subgroups: 1}, start: 4},
		{name: "unmarked start", limits: zmoq.Limits{PendingBytes: 1}, start: 5},
		{name: "properties on 6", limits: zmoq.Limits{Subgroups: 1}, start: 4, properties: true},
		{name: "missing 5", limits: zmoq.Limits{PendingBytes: 1}, start: 4, missing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := forwarding(t, tc.limits, 0)
			from := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: 6}}
			updateFilter(t, dst, from)
			prefix := []byte{0x50, 7, 3, 128, 4, 1, 44, 0, 1, 45}
			head, tail := prefix, []byte{0, 1, 46}
			if tc.properties {
				head = []byte{0x51, 7, 3, 128, 4, 0, 1, 44, 0, 0, 1, 45}
				tail = []byte{0, 4, 11, 2, 16, 1, 1, 46}
			}
			src.e.Remote(7, true)
			src.e.Input(7, head)

			// Another subgroup holds the only byte or sender slot. Object 6
			// is queued, but this writer has admitted nothing.
			dst.hold = 7
			sendGroup(src, 11, 7, 4, 99)
			dst.run()
			src.e.Input(7, tail)
			dst.run()

			// Restore the start. Only the original reader supplies 6.
			from.Start.Object = tc.start
			secondFilterUpdate(t, dst, from)
			src.e.Remote(15, true)
			if tc.missing {
				prefix = prefix[:7]
			}
			src.e.Input(15, prefix)
			src.e.End(15, zmoq.ErrCanceled)
			src.e.End(7, nil)
			src.run()
			dst.run()
			finishLoan(t, dst, 99)
			dst.run()

			want := []byte{0x50, 0, 3, 128, 4, 1, 44, 0, 1, 45, 0, 1, 46}
			var replacement []byte
			fins, resets := 2, 0
			switch {
			case tc.missing:
				want = want[:7]
				replacement = []byte{0x10, 0, 3, 128, 6, 1, 46}
				fins, resets = 1, 2
			case tc.properties:
				want = []byte{0x51, 0, 3, 128, 4, 0, 1, 44, 0, 0, 1, 45, 0, 4, 11, 2, 16, 1, 1, 46}
			case tc.start == 5:
				want = []byte{0x10, 0, 3, 128, 5, 1, 45, 0, 1, 46}
			}
			if !bytes.Equal(dst.b[11], want) || !bytes.Equal(dst.b[15], replacement) ||
				dst.fins != fins || dst.resets != resets {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestPropertiesBeforeFirstWrite(t *testing.T) {
	for _, tc := range []struct {
		name   string
		limits zmoq.Limits
		order  string
	}{
		{"reserved header", zmoq.Limits{PendingBytes: 5}, "456"},
		{"missing middle arrives last", zmoq.Limits{Subgroups: 1}, "465"},
		{"earlier head arrives second", zmoq.Limits{Subgroups: 1}, "645"},
		{"repeat the head before filling the gap", zmoq.Limits{PendingBytes: 5}, "46r5"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := subscribedPair(t, broker(t), tc.limits)
			// The other subgroup keeps the five-byte head from being admitted.
			dst.hold = 7
			sendGroup(src, 7, 7, 4, 99)
			dst.run()

			// Only object 5 carries properties. Only the reader of 6 finishes.
			objects := map[rune][]byte{
				'4': {0x50, 7, 3, 128, 4, 5, 40, 41, 42, 43, 44},
				'5': {0x11, 7, 3, 128, 5, 4, 11, 2, 16, 1, 1, 45},
				'6': {0x10, 7, 3, 128, 6, 1, 46},
				'r': {0x51, 7, 3, 128, 4, 0, 5, 40, 41, 42, 43, 44},
			}
			for i, id := range tc.order {
				stream := uint64(11 + 4*i)
				src.e.Remote(stream, true)
				src.e.Input(stream, objects[id])
				dst.run()
			}
			for i, id := range tc.order {
				stream := uint64(11 + 4*i)
				if id == '6' {
					src.e.End(stream, nil)
				} else {
					src.e.End(stream, zmoq.ErrCanceled)
				}
			}
			src.run()
			dst.run()
			finishLoan(t, dst, 99)
			dst.run()

			want := []byte{0x51, 0, 3, 128,
				4, 0, 5, 40, 41, 42, 43, 44,
				0, 4, 11, 2, 16, 1, 1, 45,
				0, 0, 1, 46}
			if !bytes.Equal(dst.b[11], want) || dst.fins != 2 || dst.resets != 0 {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestPropertiesDuringPayload(t *testing.T) {
	src, dst := subscribedPair(t, broker(t), zmoq.Limits{})
	src.e.Remote(7, true)
	src.e.Remote(11, true)
	// Only the header of 5 is available when 4 can be sent.
	src.e.Input(7, []byte{0x11, 7, 3, 128, 5, 4, 11, 2, 16, 1, 1})
	src.e.Input(11, []byte{0x50, 7, 3, 128, 4, 1, 44})
	dst.run()
	head := []byte{0x51, 0, 3, 128, 4, 0, 1, 44}
	if !bytes.Equal(dst.b[7], head) {
		t.Fatalf("first write %x", dst.b)
	}
	src.e.Input(7, []byte{45})
	src.e.End(11, zmoq.ErrCanceled)
	src.e.End(7, nil)
	src.run()
	dst.run()
	want := append(head, 0, 4, 11, 2, 16, 1, 1, 45)
	if !bytes.Equal(dst.b[7], want) || dst.fins != 1 || dst.resets != 0 {
		t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
	}
}

func TestReplayBeforeWriterReset(t *testing.T) {
	for _, tc := range []struct {
		name    string
		queued  bool
		replica bool
		replay  []byte
	}{
		{name: "8 queued", queued: true, replay: []byte{6, 5}},
		{name: "8 arrives last", replay: []byte{6, 5}},
		{name: "missing 5", queued: true, replay: []byte{6}},
		{name: "replica fills pending gap", queued: true, replica: true, replay: []byte{5, 6}},
		{name: "replicas in reverse order", queued: true, replica: true, replay: []byte{6, 5}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			newRelay := broker
			if tc.replica {
				newRelay = replicas
			}
			src, dst := subscribedPair(t, newRelay(t), zmoq.Limits{PendingBytes: 1})
			src.e.Remote(7, true)
			src.e.Input(7, []byte{0x50, 7, 3, 128, 4, 1, 44})
			dst.run()
			dst.hold = 11
			sendGroup(src, 11, 7, 4, 99)
			dst.run()

			from := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: 8}}
			updateFilter(t, dst, from)
			src.e.Input(7, []byte{0, 1, 45, 0, 1, 46})
			if tc.queued {
				src.e.Input(7, []byte{1, 1, 48})
			}
			from.Start.Object = 4
			secondFilterUpdate(t, dst, from)

			// Replay each object on a separate reader while the loan is live.
			for i, id := range tc.replay {
				stream := uint64(15 + 4*i)
				src.e.Remote(stream, true)
				src.e.Input(stream, []byte{0x10, 7, 3, 128, id, 1, 40 + id})
				src.e.End(stream, zmoq.ErrCanceled)
				dst.run()
			}
			if !tc.queued {
				src.e.Input(7, []byte{1, 1, 48})
			}
			src.e.End(7, nil)
			src.run()
			dst.run()
			if ready, due, _ := dst.e.Step(time.Now()); ready || !due.IsZero() {
				t.Fatalf("waiting for byte credit, ready %v due %v", ready, due)
			}
			finishLoan(t, dst, 99)
			dst.run()

			want := []byte{0x50, 0, 3, 128, 4, 1, 44, 0, 1, 45, 0, 1, 46, 1, 1, 48}
			var replacement []byte
			fins, resets := 2, 0
			if tc.replica {
				// Replica writers include the property length on every object.
				want = []byte{0x51, 0, 3, 128, 4, 0, 1, 44, 0, 0, 1, 45, 0, 0, 1, 46, 1, 0, 1, 48}
			} else if len(tc.replay) == 1 {
				want = want[:7]
				replacement = []byte{0x10, 0, 3, 128, 6, 1, 46, 1, 1, 48}
				fins, resets = 1, 2
			}
			if !bytes.Equal(dst.b[7], want) || !bytes.Equal(dst.b[15], replacement) ||
				dst.fins != fins || dst.resets != resets {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestTrimBeforeGapAdmission(t *testing.T) {
	for _, tc := range []struct {
		name    string
		promote bool
		replay  []byte
		fins    int
	}{
		{name: "complete", replay: []byte{5, 1, 45, 1, 1, 47}, fins: 2},
		{name: "promoted head", promote: true, replay: []byte{5, 1, 45, 1, 1, 47}, fins: 2},
		{name: "missing predecessor", replay: []byte{7, 1, 47}, fins: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := forwarding(t, zmoq.Limits{PendingBytes: 1}, 0)
			src.e.Remote(7, true)
			src.e.Input(7, []byte{0x50, 7, 3, 128, 4, 1, 44})
			dst.run()
			dst.hold = 11
			sendGroup(src, 11, 7, 4, 99)
			dst.run()

			// Exclude 5 before or after queuing it. In both cases 7
			// reaches the head, then leaves before the writer admits it.
			from := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: 6}}
			if !tc.promote {
				updateFilter(t, dst, from)
			}
			src.e.Input(7, []byte{0, 1, 45, 1, 1, 47})
			dst.run()
			if tc.promote {
				updateFilter(t, dst, from)
			}
			from.Start.Object = 9
			secondFilterUpdate(t, dst, from)

			// Restore the full range before the other reader starts.
			msg := wire.Message{ID: 6, Params: wire.Params{Priority: 128}, Present: wire.LocationFilter}
			dst.e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, msg))
			dst.run()
			if kinds := frames(t, dst, 0); len(kinds) != 4 || kinds[3] != wire.RequestOK {
				t.Fatal(kinds)
			}
			finishLoan(t, dst, 99)
			src.e.Remote(15, true)
			src.e.Input(15, append([]byte{0x10, 7, 3, 128}, tc.replay...))
			src.e.End(15, zmoq.ErrCanceled)
			src.e.Input(7, []byte{1, 1, 49})
			src.e.End(7, nil)
			src.run()
			dst.run()

			want := []byte{0x50, 0, 3, 128, 4, 1, 44}
			var replacement []byte
			if tc.fins == 2 {
				want = append(want, 0, 1, 45, 1, 1, 47, 1, 1, 49)
			} else {
				replacement = []byte{0x10, 0, 3, 128, 7, 1, 47, 1, 1, 49}
			}
			if !bytes.Equal(dst.b[7], want) || !bytes.Equal(dst.b[15], replacement) ||
				dst.fins != tc.fins || dst.fins+dst.resets != int((dst.uni-7)/4) {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestSkippedPrefixBeforeReplay(t *testing.T) {
	for _, tc := range []struct {
		name  string
		start uint64
		full  bool
		fins  int
	}{
		{name: "missing first object", start: 4},
		{name: "start at replacement", start: 6, fins: 1},
		{name: "complete replacement", start: 4, full: true, fins: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := forwarding(t, zmoq.Limits{}, 0)
			from := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 4}}
			updateFilter(t, dst, from)
			src.e.Remote(7, true)
			group := []byte{0x50, 7, 3, 128, 4, 1, 44, 1, 1, 46, 1, 1, 48}
			src.e.Input(7, group[:10])
			secondFilterUpdate(t, dst, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: tc.start}})

			// Only the overlapping reader can supply the skipped prefix.
			replay := []byte{0x10, 7, 3, 128, 6, 1, 46, 1, 1, 48}
			if tc.full {
				replay = group
			}
			src.e.Remote(11, true)
			src.e.Input(11, replay)
			src.e.Input(7, group[10:])
			src.e.End(11, zmoq.ErrCanceled)
			src.e.End(7, nil)
			src.run()
			dst.run()
			replay[1] = 0
			if !bytes.Equal(dst.b[7], replay) || dst.fins != tc.fins || dst.resets != 1-tc.fins {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestRestoreGroupStart(t *testing.T) {
	for _, tc := range []struct {
		name        string
		start, last uint64
		loan, full  bool
		fins        int
	}{
		{name: "blocked", start: 4, last: 6},
		{name: "borrowed", start: 4, last: 6, loan: true},
		{name: "last possible object", start: 4, last: ^uint64(0)},
		{name: "suffix sufficient", start: 6, last: 6, fins: 1},
		{name: "prefix replayed", start: 4, last: 6, full: true, fins: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src := attach(t, r.Upstream(), false)
			dst := attachWithLimits(t, r.Downstream(), true, zmoq.Limits{Subgroups: 1})
			request(t, dst, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128}})
			src.run()
			acceptLive(src, 0, 7, nil)
			dst.run()
			other := attach(t, r.Downstream(), true)
			other.join()
			if tc.loan {
				dst.hold = 7
			} else {
				dst.blocked = 7
			}
			// The second object ID is encoded as a delta from the next ID after 4.
			group := []byte{0x50, 7, 3, 128, 4, 1, 44}
			group = append(wire.AppendObject(group, wire.Header{ID: tc.last - 4 - 1, Size: 1}, false), 46)
			src.e.Remote(7, true)
			src.e.Input(7, group)
			dst.run()
			if !tc.loan && len(dst.b[7]) != 0 {
				t.Fatalf("unexpected progress %x", dst.b[7])
			}
			updateFilter(t, dst, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 4}})
			if tc.loan {
				if !bytes.Equal(dst.loan, []byte{44}) {
					t.Fatalf("lost loan %x", dst.loan)
				}
				dst.hold, dst.loan = 0, nil
				dst.e.Written(7, 1, nil)
			} else {
				dst.blocked = 0
				dst.e.Writable(7)
			}
			dst.run()

			// The first reader finishes cleanly. Only the overlapping reader
			// supplies data after the subscriber restores its start.
			secondFilterUpdate(t, dst, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: tc.start}})
			replay := append(wire.AppendObject([]byte{0x10, 7, 3, 128}, wire.Header{ID: tc.last, Size: 1}, false), 46)
			if tc.full {
				replay = group
			}
			src.e.Remote(11, true)
			src.e.Input(11, replay)
			src.e.End(11, zmoq.ErrCanceled)
			src.e.End(7, nil)
			src.run()
			dst.run()
			other.run()
			group[1] = 0
			replay[1] = 0
			if !bytes.Equal(other.b[7], group) || other.fins != 1 || other.resets != 0 {
				t.Fatalf("other subscriber %x, FINs %d resets %d", other.b, other.fins, other.resets)
			}
			if !bytes.Equal(dst.b[11], replay) || dst.fins != tc.fins || dst.resets != 2-tc.fins {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestNarrowPastBlockedHead(t *testing.T) {
	r := broker(t)
	src, first := subscribedPair(t, r, zmoq.Limits{})
	src.e.Remote(7, true)
	src.e.Input(7, []byte{0x50, 7, 3, 128, 2, 1, 42, 1, 1, 43})
	first.run()
	late := attach(t, r.Downstream(), true)
	filter := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: 4}}
	request(t, late, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Filter: filter}})
	late.blocked = 7
	src.e.Input(7, []byte{1, 1, 44})
	late.run()

	// Exclude 4 and the pending 6 before 8 is available.
	filter.Start.Object = 7
	updateFilter(t, late, filter)
	src.e.Input(7, []byte{1, 1, 45})
	src.e.End(7, nil)
	src.run()
	first.run()
	late.blocked = 0
	late.e.Writable(7)
	late.run()
	if len(late.b[7]) != 0 || !bytes.Equal(late.b[11], []byte{0x10, 0, 3, 128, 8, 1, 45}) ||
		late.resets != 1 || late.fins != 1 || first.resets != 0 || first.fins != 1 {
		t.Fatalf("streams %x, FINs %d resets %d, first %d/%d", late.b, late.fins, late.resets, first.fins, first.resets)
	}
}

func TestRequestedReplayWithProperties(t *testing.T) {
	src, dst := subscribedPair(t, broker(t), zmoq.Limits{Subgroups: 1})
	updateFilter(t, dst, wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: 3}})
	src.e.Remote(7, true)
	src.e.Remote(11, true)
	src.e.Input(11, []byte{0x50, 7, 3, 128, 2, 1, 42, 1, 1, 43, 1, 1, 44, 1, 1, 45})
	dst.run()

	// Only the replacement can encode the properties on object 10.
	g := wire.Subgroup{Alias: 7, Group: 3, Priority: 128, First: true, Properties: true}
	b := wire.AppendGroup(nil, g)
	for j := range 5 {
		h := wire.Header{ID: 1, Size: 1}
		if j == 0 {
			h.ID = 2
		} else if j == 4 {
			h.Properties = []byte{11, 2, 16, 1}
		}
		b = append(wire.AppendObject(b, h, true), byte(42+j))
	}
	src.e.Input(7, b)
	src.e.End(11, zmoq.ErrCanceled)
	src.e.End(7, nil)
	src.run()
	dst.run()
	dst.run() // Drain the replacement after the first sender retires.
	want := []byte{0x11, 0, 3, 128, 4, 0, 1, 43, 1, 0, 1, 44, 1, 0, 1, 45, 1, 4, 11, 2, 16, 1, 1, 46}
	if !bytes.Equal(dst.b[11], want) || dst.fins != 1 || dst.resets != 1 || len(frames(t, dst, 0)) != 2 {
		t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
	}
}

func TestReplayWithProperties(t *testing.T) {
	// Only the replay can encode the properties on the third object.
	g := wire.Subgroup{Alias: 7, Group: 3, Priority: 128, First: true, Properties: true}
	h := wire.Header{Size: 1}
	b := append(wire.AppendObject(wire.AppendGroup(nil, g), h, true), 42)
	b = append(wire.AppendObject(b, h, true), 43)
	h.Properties = []byte{11, 2, 16, 1}
	b = append(wire.AppendObject(b, h, true), 44)
	want := bytes.Clone(b)
	want[1] = 0 // downstream alias

	for _, tc := range []struct {
		name          string
		plain, replay uint64
		hold          bool
	}{
		{name: "higher ID", plain: 7, replay: 11},
		{name: "lower ID", plain: 11, replay: 7},
		{name: "lower ID during write", plain: 11, replay: 7, hold: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := subscribedPair(t, broker(t), zmoq.Limits{Subgroups: 1})
			if tc.hold {
				dst.hold = 7
			}
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			src.e.Input(tc.plain, []byte{0x50, 7, 3, 128, 0, 1, 42, 0, 1, 43})
			dst.run()
			src.e.Input(tc.replay, b)
			src.e.End(tc.plain, zmoq.ErrCanceled)
			src.e.End(tc.replay, nil)
			src.run()
			dst.run()
			if tc.hold {
				finishLoan(t, dst, 42)
				dst.run() // drain the replacement after the original sender retires
			}
			if !bytes.Equal(dst.b[11], want) || dst.fins != 1 || dst.resets != 1 || malformedPublication(dst) {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestSubgroupEndFlag(t *testing.T) {
	for _, tc := range []struct {
		name       string
		flag, hold bool
	}{
		{name: "flag on reset only"},
		{name: "flag on reset during write", hold: true},
		{name: "flag on clean copy", flag: true, hold: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := subscribedPair(t, broker(t), zmoq.Limits{})
			if tc.hold {
				dst.hold = 7
			}
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			src.e.Input(11, []byte{0x58, 7, 3, 128, 2, 1, 42})
			dst.run()
			// The downstream header already claims the end of the group.
			b := []byte{0x50, 7, 3, 128, 2, 1, 42}
			if tc.flag {
				b[0] |= 8
			}
			src.e.Input(7, b)
			src.e.End(7, nil)
			src.e.End(11, zmoq.ErrCanceled)
			src.run()
			dst.run()
			if tc.hold {
				finishLoan(t, dst, 42)
			}
			if !bytes.Equal(dst.b[7], []byte{0x58, 0, 3, 128, 2, 1, 42}) || dst.fins+dst.resets != 1 || (dst.fins == 1) != tc.flag {
				t.Fatalf("stream %x, FINs %d resets %d", dst.b[7], dst.fins, dst.resets)
			}
		})
	}
}

func TestQueuedReplayEndFlag(t *testing.T) {
	r := broker(t)
	src, slow := subscribedPair(t, r, zmoq.Limits{Subgroups: 1})
	fast := attachWithLimits(t, r.Downstream(), true, zmoq.Limits{Subgroups: 1})
	fast.join()
	slow.hold = 7
	src.e.Remote(7, true)
	src.e.Input(7, []byte{0x50, 7, 3, 128, 4, 1, 44, 1, 1, 46})
	slow.run()
	fast.run()

	// The replay catches up on both subscriptions. Only the fast writer
	// has opened its replacement when another reader repeats object 4.
	src.e.Remote(11, true)
	flagged := []byte{0x59, 7, 3, 128, 4, 0, 1, 44, 1, 0, 1, 46}
	src.e.Input(11, flagged)
	fast.run()
	fast.run()
	if len(fast.b[11]) == 0 || fast.b[11][0] != 0x59 || len(slow.b[11]) != 0 {
		t.Fatalf("fast %x slow %x", fast.b, slow.b)
	}

	// The late subscriber needs the payload. The other two already know
	// the repeated start from the header alone.
	late := attach(t, r.Downstream(), true)
	late.join()
	src.e.Remote(15, true)
	replay := []byte{0x51, 7, 3, 128, 4, 0, 1, 44, 1, 0, 1, 46, 1, 4, 11, 2, 16, 1, 1, 48}
	src.e.Input(15, replay[:7])
	finishLoan(t, slow, 44)
	slow.run()
	src.e.Input(15, replay[7:])
	src.e.End(7, zmoq.ErrCanceled)
	src.e.End(11, zmoq.ErrCanceled)
	src.e.End(15, nil)
	src.run()
	slow.run()
	fast.run()
	late.run()

	// Only the unflagged reader finished. The queued header could still
	// omit the flag, but the committed header requires a reset.
	replay[1] = 0
	if !bytes.Equal(late.b[7], replay) || late.fins != 1 || late.resets != 0 {
		t.Errorf("late %x, FINs %d resets %d", late.b, late.fins, late.resets)
	}
	if !bytes.Equal(slow.b[11], replay) || slow.fins != 1 || slow.resets != 1 {
		t.Errorf("slow %x, FINs %d resets %d", slow.b, slow.fins, slow.resets)
	}
	replay[0] = 0x59
	if !bytes.Equal(fast.b[11], replay) || fast.fins != 0 || fast.resets != 2 {
		t.Errorf("fast %x, FINs %d resets %d", fast.b, fast.fins, fast.resets)
	}
}

func TestReplayAfterFlaggedReset(t *testing.T) {
	for _, tc := range []struct {
		name              string
		another, earlyFIN bool
	}{
		{name: "last claim withdrawn"},
		{name: "another claimant active", another: true},
		{name: "claim already confirmed", another: true, earlyFIN: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := subscribedPair(t, broker(t), zmoq.Limits{Subgroups: 1})
			dst.hold = 7
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			// Stream 11 overtakes the data and reset of stream 7.
			src.e.Input(11, []byte{0x50, 7, 3, 128, 4, 1, 44, 1, 1, 46})
			dst.run()
			replay := []byte{0x59, 7, 3, 128, 4, 0, 1, 44, 1, 0, 1, 46, 1, 0, 1, 48}
			src.e.Input(7, replay[:12])
			if tc.another {
				src.e.Remote(15, true)
				src.e.Input(15, replay[:12])
			}
			src.e.End(7, zmoq.ErrCanceled)
			src.e.Input(11, []byte{1, 1, 48})
			if tc.earlyFIN {
				src.e.Input(15, replay[12:])
				src.e.End(15, nil)
			}

			// The writer must choose its header before stream 11 finishes.
			finishLoan(t, dst, 44)
			dst.run()
			src.e.End(11, nil)
			if tc.another && !tc.earlyFIN {
				src.e.Input(15, replay[12:])
				src.e.End(15, nil)
			}
			src.run()
			dst.run()

			replay[1] = 0
			if !tc.another {
				replay[0] = 0x51
			}
			if !bytes.Equal(dst.b[11], replay) || dst.fins != 1 || dst.resets != 1 {
				t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
			}
		})
	}
}

func TestSubgroupReplayDrain(t *testing.T) {
	src, dst := subscribedPair(t, smallRelay(t), zmoq.Limits{PendingBytes: 1})
	dst.hold = 7
	src.e.Remote(7, true)
	src.e.Remote(11, true)
	b := []byte{0x58, 7, 3, 128, 0, 1, 42, 0, 1, 43}
	src.e.Input(11, b)
	src.e.End(11, nil)
	dst.run()

	// Both frames are occupied. The delayed input must neither reclaim
	// the queued tail nor cancel the outstanding write on reset.
	src.e.Input(7, b[:7])
	src.e.End(7, zmoq.ErrCanceled)
	src.run()
	dst.run()
	finishLoan(t, dst, 42)
	if !bytes.Equal(dst.b[7], []byte{0x58, 0, 3, 128, 0, 1, 42, 0, 1, 43}) || dst.fins != 1 || dst.resets != 0 {
		t.Fatalf("streams %x, FINs %d resets %d", dst.b, dst.fins, dst.resets)
	}
}

func TestSubscriberCompletion(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		resetFirst, hold, full bool
	}{
		{name: "late reset"},
		{name: "early reset", resetFirst: true},
		{name: "outstanding write", hold: true},
		{name: "complete copy", full: true},
		{name: "complete after write", full: true, hold: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src, first := subscribedPair(t, r, zmoq.Limits{})
			// The replacement arrives before the old stream's prefix.
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			g := wire.Subgroup{Alias: 7, Group: 3, Priority: 128, First: true, EndGroup: true}
			b := wire.AppendGroup(nil, g)
			header := len(b)
			h := wire.Header{Size: 1}
			b = append(wire.AppendObject(b, h, false), 42)
			prefix := len(b)
			b = append(wire.AppendObject(b, h, false), 43)
			src.e.Input(11, b)
			first.run()
			late := attach(t, r.Downstream(), true)
			late.join()
			if tc.hold {
				late.hold = 7
			}
			var err error
			if !tc.full {
				b, err = b[:prefix], zmoq.ErrCanceled
			}
			src.e.Input(7, b)
			late.run()
			if tc.resetFirst {
				src.e.End(7, err)
			}
			src.e.End(11, nil)
			if !tc.resetFirst {
				src.e.End(7, err)
			}
			src.run()
			first.run()
			if first.fins != 1 || first.resets != 0 {
				t.Fatalf("first subscriber got %d FINs and %d resets", first.fins, first.resets)
			}
			late.run()
			if tc.hold {
				finishLoan(t, late, 42)
			}
			g.Alias = 0
			want := append(wire.AppendGroup(nil, g), b[header:]...)
			if !bytes.Equal(late.b[7], want) || late.fins+late.resets != 1 || (late.fins == 1) != tc.full || malformedPublication(late) {
				t.Fatalf("stream %x, FINs %d resets %d", late.b, late.fins, late.resets)
			}
		})
	}
}

func TestDuplicatePredecessor(t *testing.T) {
	for _, tc := range []struct {
		name       string
		start      uint64
		replicated bool
		pending    bool
	}{
		{"missing", 4, false, false},
		{"excluded", 5, false, false},
		{"missing with replicas", 4, true, false},
		{"excluded with replicas", 5, true, false},
		{"pending tail", 4, false, true},
		{"pending tail with replicas", 4, true, true},
		{"excluded with pending tail", 5, false, true},
		{"excluded with pending replica tail", 5, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			if tc.replicated {
				r = replicas(t)
			}
			src, first := subscribedPair(t, r, zmoq.Limits{})
			src.e.Remote(7, true)
			src.e.Remote(11, true)
			src.e.Input(7, []byte{0x10, 7, 3, 128})
			src.e.Input(11, []byte{0x50, 7, 3, 128, 2, 1, 42, 1, 1, 44})
			first.run()
			late := attach(t, r.Downstream(), true)
			filter := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: tc.start}}
			request(t, late, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Filter: filter}})

			// Only the second copy of 5 establishes that it follows 4.
			if tc.pending {
				late.hold = 7
			}
			src.e.Input(7, []byte{5, 1, 45})
			late.run()
			if tc.pending {
				// Queue 7 before either predecessor is established.
				src.e.Remote(15, true)
				src.e.Input(15, []byte{0x10, 7, 3, 128, 7, 1, 47})
				src.e.End(15, zmoq.ErrCanceled)
				if tc.start == 5 {
					// The first subscriber has already written 4.
					src.e.Remote(19, true)
					src.e.Input(19, []byte{0x10, 7, 3, 128, 4, 1, 44})
					src.e.End(19, zmoq.ErrCanceled)
				}
			}
			src.e.Input(11, []byte{0, 1, 45, 1, 1, 47})
			src.e.End(7, zmoq.ErrCanceled)
			src.e.End(11, nil)
			src.run()
			first.run()
			late.run()
			if tc.pending {
				finishLoan(t, late, 45)
			}
			want := []byte{0x10, 0, 3, 128, 5, 1, 45, 1, 1, 47}
			if tc.replicated {
				want = []byte{0x11, 0, 3, 128, 5, 0, 1, 45, 1, 0, 1, 47}
			}
			if !bytes.Equal(late.b[7], want) || late.fins+late.resets != 1 ||
				(late.resets == 1) != (tc.start == 4) || first.fins != 1 || first.resets != 0 {
				t.Fatalf("late %x, FINs %d resets %d, first %d/%d", late.b, late.fins, late.resets, first.fins, first.resets)
			}
		})
	}
}

func TestLateSubscriberPrefix(t *testing.T) {
	from := func(id uint64) wire.Filter {
		return wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 3, Object: id}}
	}
	for _, tc := range []struct {
		name        string
		filter      wire.Filter
		update      uint64
		blocked     bool
		hold, reset bool
	}{
		{name: "all", reset: true},
		{name: "at predecessor", filter: from(2), hold: true, reset: true},
		{name: "after predecessor", filter: from(3), hold: true},
		{name: "next", filter: wire.Filter{Mode: zmoq.Next}},
		{name: "narrow before admission", filter: from(2), update: 3},
		{name: "widen before admission", filter: from(3), update: 2, reset: true},
		{name: "widen after admission", filter: from(3), update: 2, blocked: true, reset: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src, first := subscribedPair(t, r, zmoq.Limits{})
			// Objects 2 and 4 are consecutive on this physical stream.
			src.e.Remote(7, true)
			src.e.Input(7, []byte{0x58, 7, 3, 128, 2, 1, 42})
			first.run()
			late := attachWithLimits(t, r.Downstream(), true, zmoq.Limits{PendingBytes: 1})
			request(t, late, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Filter: tc.filter}})
			stream, count := uint64(7), 1
			if tc.blocked {
				// Admit the suffix but block the writer before its first byte.
				late.blocked = stream
			} else if tc.update != 0 {
				// Keep the first subgroup send waiting for byte credit.
				late.blocked = 7
				sendGroup(src, 11, 7, 4, 44)
				late.run()
				stream, count = 11, 2
			}
			if tc.hold {
				late.hold = stream
			}
			src.e.Input(7, []byte{1, 1, 43})
			src.e.End(7, nil)
			src.run()
			first.run()
			late.run()
			if tc.update != 0 {
				if len(late.b[stream]) != 0 {
					t.Fatal("suffix sent before update")
				}
				updateFilter(t, late, from(tc.update))
				late.blocked = 0
				late.e.Writable(7)
				late.run()
			}
			if tc.hold {
				finishLoan(t, late, 43)
			}
			if !bytes.Equal(first.b[7], []byte{0x58, 0, 3, 128, 2, 1, 42, 1, 1, 43}) ||
				first.resets != 0 || first.fins != count {
				t.Fatalf("full stream %x, FINs %d resets %d", first.b, first.fins, first.resets)
			}
			if !bytes.Equal(late.b[stream], []byte{16, 0, 3, 128, 4, 1, 43}) ||
				late.resets+late.fins != count || (late.resets == 1) != tc.reset || malformedPublication(late) {
				t.Fatalf("suffix %x, FINs %d resets %d", late.b, late.fins, late.resets)
			}
		})
	}
}

func TestQueuedFINTimeout(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		initial, update, want uint64
		early, bytes, overlap bool
		publisher             uint64
	}{
		{name: "disable", initial: 60000, want: 60000},
		{name: "enable", update: 60000},
		{name: "shorten", initial: 180000, update: 60000, want: 180000},
		{name: "extend", initial: 60000, update: 180000, want: 60000},
		{name: "before FIN", initial: 60000, update: 180000, want: 180000, early: true},
		{name: "reserved sender", initial: 60000, want: 60000, bytes: true},
		{name: "reserved without timeout", update: 60000, bytes: true},
		{name: "other reader", initial: 60000, want: 60000, overlap: true},
		{name: "publisher limit", initial: 180000, update: 30000, publisher: 60000, want: 60000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limits := zmoq.Limits{Subgroups: 1}
			if tc.bytes {
				limits = zmoq.Limits{Subgroups: 2, PendingBytes: 1}
			}
			src, dst := forwarding(t, limits, tc.initial)
			dst.blocked = 7
			startSubgroup(t, src, 7, 2, 0)
			dst.run()
			if tc.publisher == 0 {
				startSubgroup(t, src, 11, 0, 1)
			} else {
				b := wire.AppendGroup(nil, wire.Subgroup{Alias: 7, Group: 3, Priority: 128, First: true, Properties: true})
				h := wire.Header{ID: 1, Size: 1, Properties: wire.Append([]byte{6}, tc.publisher)}
				src.e.Remote(11, true)
				src.e.Input(11, append(wire.AppendObject(b, h, true), 43))
			}
			end := uint64(11)
			if tc.overlap {
				startSubgroup(t, src, 15, 0, 2)
				end = 15
			}
			dst.run()
			update := func() {
				m := wire.Message{ID: 2, Present: 1 << 6, Params: wire.Params{Priority: 128, SubgroupTimeout: tc.update}}
				dst.e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, m))
				dst.run()
				if f := frames(t, dst, 0); len(f) != 2 || f[1] != wire.RequestOK {
					t.Fatalf("update %x", dst.b[0])
				}
			}
			if tc.early {
				update()
			}
			before := time.Now()
			src.e.End(end, nil)
			src.run()
			after := time.Now()
			if !tc.early {
				update()
			}
			// Release credit by reset, leaving only the target's timer.
			dst.blocked = 11
			src.e.End(7, zmoq.ErrCanceled)
			src.run()
			dst.run()
			ready, due, _ := dst.e.Step(time.Now())
			delay := time.Duration(tc.want) * time.Millisecond
			if ready || dst.uni != 15 || due.IsZero() != (delay == 0) ||
				delay > 0 && (due.Before(before.Add(delay)) || due.After(after.Add(delay))) {
				t.Fatalf("delay %v, ready %v, deadline %v, stream credit %d", delay, ready, due, dst.uni)
			}
			if delay != 0 {
				resets := dst.resets
				dst.e.Step(due)
				if dst.resets != resets+1 || dst.resetCode != 2 || len(dst.b[11]) != 0 {
					t.Fatalf("expired write %x resets %d code %d", dst.b, dst.resets, dst.resetCode)
				}
			} else {
				dst.blocked = 0
				dst.e.Writable(11)
				dst.run()
				if len(dst.b[11]) == 0 || dst.fins != 1 {
					t.Fatalf("untimed write %x FINs %d", dst.b, dst.fins)
				}
			}
		})
	}
}

func TestRetainedLivePositions(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		open, history, status bool
	}{
		{name: "active", open: true},
		{name: "completed"},
		{name: "active history", open: true, history: true},
		{name: "completed history", history: true},
		{name: "end status", history: true, status: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src, live := subscribedPair(t, r, zmoq.Limits{})
			startSubgroup(t, src, 7, 0, 6)
			if tc.status {
				// Object 6 remains positive evidence. Status 3 at 7 is an exclusion.
				src.e.Input(7, []byte{0, 0, 3})
			}
			if !tc.open {
				src.e.End(7, nil)
			}
			live.run()
			sendGroup(src, 11, 7, 4, 99)
			live.run()
			if len(live.b[7]) == 0 || len(live.b[11]) == 0 || malformedPublication(live) {
				t.Fatalf("live delivery %x", live.b)
			}
			if !tc.history {
				g := wire.Subgroup{Alias: 7, Group: 3, Priority: 128}
				src.e.Datagram(wire.AppendDatagramObject(nil, g, wire.Header{ID: 2, Status: 3}))
				src.run()
				live.run()
				if !malformedPublication(live) || live.datagrams != 0 {
					t.Fatalf("published contradictory end %x datagrams %d", live.b, live.datagrams)
				}
				return
			}
			dst := attach(t, r.Downstream(), true)
			at := wire.Location{Group: 3, Object: 6}
			id := requestHistory(t, src, dst, at, at)
			src.e.Input(4, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128}}))
			src.e.End(4, nil)
			src.e.Remote(15, true)
			src.e.Input(15, historyData(t, id, false, wire.Record{Location: at, Marker: wire.Missing}))
			src.e.End(15, nil)
			src.run()
			dst.run()
			live.run()
			checkMalformedHistory(t, live, dst)
		})
	}
}

func TestHistoryAtHandoff(t *testing.T) {
	first := wire.Record{Location: wire.Location{Group: 3, Object: 1}, Subgroup: 1, Priority: 128, Size: 1}
	next := wire.Record{Location: wire.Location{Group: 4}, Priority: 128, Size: 1}
	at := wire.Location{Group: 3, Object: 6}
	missing := wire.Record{Location: at, Marker: wire.Missing}
	unknown := wire.Record{Location: at, Marker: wire.Unknown}
	later := wire.Record{Location: wire.Location{Group: 3, Object: 7}, Marker: wire.Missing}
	group := wire.Record{Location: first.Location, Marker: wire.EndGroup}
	track := wire.Record{Location: first.Location, Marker: wire.EndTrack}
	for _, tc := range []struct {
		name                string
		end                 wire.Location
		records             []wire.Record
		descending, blocked bool
		beforeReset         int // number of accepted records, or -1 for a clean FIN
	}{
		{"missing", at, []wire.Record{missing}, false, false, 0},
		{"empty tail", at, nil, false, false, 0},
		{"gap before object", next.Location, []wire.Record{first, next}, false, true, 1},
		{"missing behind blocked write", at, []wire.Record{first, missing}, false, true, 1},
		{"group beyond request", first.Location, []wire.Record{first, group}, false, true, 1},
		{"track beyond request", first.Location, []wire.Record{first, track}, false, true, 1},
		{"descending missing", next.Location, []wire.Record{next, missing}, true, false, 1},
		{"descending tail", next.Location, []wire.Record{next, first}, true, true, 2},
		{"unknown", at, []wire.Record{unknown}, false, false, -1},
		{"descending unknown", next.Location, []wire.Record{next, unknown}, true, false, -1},
		{"already covered", later.Location, []wire.Record{unknown, later}, false, true, -1},
		{"outside range", first.Location, []wire.Record{first}, false, false, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src, live := subscribedPair(t, r, zmoq.Limits{})
			dst := attach(t, r.Downstream(), true)
			f := wire.Filter{Mode: zmoq.Between, Start: first.Location, End: tc.end}
			p := wire.Params{Priority: 128, Filter: f, Descending: tc.descending}
			request(t, dst, 0, wire.Fetch, wire.Message{Track: liveTrack, Params: p})
			src.run()
			k, b, _, code := wire.Frame(src.b[4])
			msg, err := wire.ParseMessage(k, 0, b)
			if code != 0 || err != 0 || k != wire.Fetch || msg.Params.Filter != f || msg.Params.Descending != tc.descending {
				t.Fatalf("request %x", src.b[4])
			}
			src.e.Input(4, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128}}))
			src.e.End(4, nil)
			src.run()
			dst.run()
			if kinds := frames(t, dst, 0); len(kinds) != 1 || kinds[0] != wire.RequestOK {
				t.Fatalf("response %x", dst.b[0])
			}
			history := func() {
				src.e.Remote(11, true)
				src.e.Input(11, historyData(t, msg.ID, tc.descending, tc.records...))
				src.e.End(11, nil)
				src.run()
				dst.run()
			}
			if tc.blocked {
				dst.blocked = 7
				history()
				if dst.uni != 11 || len(dst.b[7]) != 0 {
					t.Fatalf("first write did not block %x", dst.b)
				}
			}
			startSubgroup(t, src, 7, 0, at.Object)
			src.e.End(7, nil)
			src.run()
			live.run()
			if tc.blocked {
				dst.blocked = 0
				dst.e.Writable(7)
				dst.run()
			} else {
				history()
			}
			live.run()
			if tc.beforeReset >= 0 {
				checkMalformedHistory(t, live, dst)
				var want []byte
				if tc.beforeReset > 0 {
					want = historyData(t, 0, tc.descending, tc.records[:tc.beforeReset]...)
				}
				if !bytes.Equal(dst.b[7], want) {
					t.Fatalf("committed prefix %x, want %x", dst.b[7], want)
				}
				return
			}
			checkHistory(t, dst, 0, tc.descending, tc.records...)
		})
	}
}
