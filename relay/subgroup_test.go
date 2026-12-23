// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package relay_test

import (
	"testing"
	"time"

	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/wire"
	"code.hybscloud.com/zmoq/relay"
)

func startSubgroup(t *testing.T, src *peer, stream, subgroup, id uint64) {
	t.Helper()
	g := wire.Subgroup{Alias: 7, Group: 3, ID: subgroup, Priority: 128}
	b := wire.AppendObject(wire.AppendGroup(nil, g), wire.Header{ID: id, Size: 1}, false)
	b = append(b, byte(42+id))
	src.e.Remote(stream, true)
	if n := src.e.Input(stream, b); n != len(b) {
		t.Fatalf("accepted %d of %d bytes", n, len(b))
	}
}

func TestOverlappingSubgroupDeadline(t *testing.T) {
	for _, tc := range []struct {
		name        string
		wait, reset bool
		timeout     uint64
	}{
		{"blocked write", false, false, 60000},
		{"waiting for a sender", true, false, 60000},
		{"reset", false, true, 60000},
		{"disabled", false, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := forwarding(t, zmoq.Limits{Subgroups: 1}, tc.timeout)
			dst.blocked = 7
			if tc.wait {
				startSubgroup(t, src, 7, 2, 0)
				dst.run()
			}
			startSubgroup(t, src, 11, 0, 0)
			dst.run()
			startSubgroup(t, src, 15, 0, 1)
			var err error
			if tc.reset {
				err = zmoq.ErrCanceled
			}
			before := time.Now()
			src.e.End(15, err)
			src.run()
			after := time.Now()
			dst.run()
			if tc.wait {
				// Release the only sender without starting a separate FIN timer.
				dst.blocked = 11
				src.e.End(7, zmoq.ErrCanceled)
				src.run()
				dst.run()
			}
			ready, due, _ := dst.e.Step(time.Now())
			if ready || due.IsZero() != (tc.reset || tc.timeout == 0) {
				t.Fatalf("ready %v due %v", ready, due)
			}
			if due.IsZero() {
				return
			}
			if due.Before(before.Add(time.Minute)) || due.After(after.Add(time.Minute)) {
				t.Fatalf("deadline %v moved away from the first FIN", due)
			}
			// The old stream is still open. Its reset must not be needed to expire this write.
			resets := dst.resets
			dst.e.Step(due)
			dst.run()
			if dst.resets != resets+1 || dst.resetCode != 2 || len(dst.b[dst.blocked]) != 0 {
				t.Fatalf("resets %d code %d data %x", dst.resets, dst.resetCode, dst.b)
			}
			src.e.End(11, zmoq.ErrCanceled)
			src.run()
			sendGroup(src, 19, 7, 4, 99)
			dst.run()
			if b := dst.b[dst.uni-4]; len(b) == 0 || b[len(b)-1] != 99 || len(frames(t, dst, 0)) != 1 {
				t.Fatalf("timeout interrupted the publication %x", dst.b)
			}
		})
	}
}

func TestSubgroupFinalObject(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		first, second                uint64
		overlap, advance, reset, bad bool
	}{
		{"shorter FIN first", 0, 1, true, false, false, true},
		{"shorter FIN last", 1, 0, true, false, false, true},
		{"new object after FIN", 0, 0, true, true, false, true},
		{"later stream", 0, 1, false, false, false, true},
		{"matching replicas", 1, 1, true, false, false, false},
		{"reset permits replacement", 0, 1, false, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := subscribedPair(t, replicas(t), zmoq.Limits{})
			startSubgroup(t, src, 7, 0, tc.first)
			dst.run()
			if tc.overlap {
				startSubgroup(t, src, 11, 0, tc.second)
				dst.run()
			}
			var err error
			if tc.reset {
				err = zmoq.ErrCanceled
			}
			src.e.End(7, err)
			src.run()
			dst.run()
			if !tc.overlap {
				startSubgroup(t, src, 11, 0, tc.second)
			}
			if tc.advance {
				src.e.Input(11, []byte{0, 1, 43})
			}
			src.e.End(11, nil)
			src.run()
			dst.run()
			if malformedPublication(dst) != tc.bad || !tc.bad && dst.fins != 1 {
				t.Fatalf("output %x FINs %d", dst.b, dst.fins)
			}
		})
	}
}

func TestResetAfterSubgroupFIN(t *testing.T) {
	src, dst := subscribedPair(t, broker(t), zmoq.Limits{})
	startSubgroup(t, src, 7, 0, 1)
	src.e.End(7, nil)
	src.run()
	dst.run()
	startSubgroup(t, src, 11, 0, 0)
	dst.run()
	src.e.End(11, zmoq.ErrCanceled)
	src.run()
	dst.run()
	if malformedPublication(dst) || dst.fins != 1 || dst.resets != 1 {
		t.Fatalf("output %x FINs %d resets %d", dst.b, dst.fins, dst.resets)
	}
}

func TestRecentSubgroupEnds(t *testing.T) {
	for _, active := range []bool{false, true} {
		name := "evicted"
		if active {
			name = "reader still active"
		}
		t.Run(name, func(t *testing.T) {
			r, err := relay.New(relay.Options{Publishers: 2, Objects: 1, Authorize: func(zmoq.Session, zmoq.Track) bool { return true }})
			if err != nil {
				t.Fatal(err)
			}
			src, dst := subscribedPair(t, r, zmoq.Limits{})
			startSubgroup(t, src, 7, 0, 0)
			dst.run()
			if active {
				startSubgroup(t, src, 11, 0, 0)
				dst.run()
			}
			src.e.End(7, nil)
			src.run()
			dst.run()
			startSubgroup(t, src, 15, 1, 1)
			src.e.End(15, nil)
			src.run()
			dst.run()
			if malformedPublication(dst) {
				t.Fatal("another subgroup inherited the first end")
			}
			if active {
				src.e.Input(11, []byte{1, 1, 44})
			} else {
				startSubgroup(t, src, 19, 0, 2)
				src.e.End(19, nil)
			}
			src.run()
			dst.run()
			if malformedPublication(dst) != active || !active && dst.fins != 3 {
				t.Fatalf("output %x FINs %d", dst.b, dst.fins)
			}
		})
	}
}

func TestFetchSubgroupEnd(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		object, subgroup       uint64
		priority               byte
		datagram, lateFIN, bad bool
	}{
		{"past final object", 2, 0, 128, false, false, true},
		{"earlier object", 0, 0, 128, false, false, false},
		{"changed priority", 0, 0, 129, false, false, true},
		{"another subgroup", 2, 1, 128, false, false, false},
		{"datagram", 2, 0, 128, true, false, false},
		{"late FIN", 2, 0, 128, false, true, true},
		{"late FIN after another subgroup", 2, 1, 128, false, true, false},
		{"late FIN after datagram", 2, 0, 128, true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := broker(t)
			src, live := subscribedPair(t, r, zmoq.Limits{})
			dst := attach(t, r.Downstream(), true)
			startSubgroup(t, src, 7, 0, 1)
			if !tc.lateFIN {
				src.e.End(7, nil)
			}
			src.run()
			live.run()
			at := wire.Location{Group: 3, Object: tc.object}
			id := requestHistory(t, src, dst, at, at)
			rec := wire.Record{Location: at, Subgroup: tc.subgroup, Priority: tc.priority, Size: 1, Datagram: tc.datagram}
			src.e.Input(4, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128}}))
			src.e.End(4, nil)
			src.e.Remote(11, true)
			src.e.Input(11, historyData(t, id, false, rec))
			src.e.End(11, nil)
			src.run()
			dst.run()
			live.run()
			if !tc.lateFIN && tc.bad {
				checkMalformedHistory(t, live, dst)
				if len(dst.b[7]) != 0 {
					t.Fatal("object past subgroup end was forwarded")
				}
				return
			}
			checkHistory(t, dst, 0, false, rec)
			if tc.lateFIN {
				src.e.End(7, nil)
				src.run()
				live.run()
				if malformedPublication(live) != tc.bad || !tc.bad && live.fins != 1 {
					t.Fatalf("live output %x FINs %d", live.b, live.fins)
				}
			}
		})
	}
}
