// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package core_test

import (
	"testing"
	"time"

	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/wire"
)

func TestCloseDuringOfferAuthorization(t *testing.T) {
	for _, allow := range []bool{false, true} {
		var closes int
		e, _, _ := engine(t, true, zmoq.Handler{
			Authorize: func(s zmoq.Session, _ zmoq.Track, _ []zmoq.Token) bool {
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
				return allow
			},
			OnSubscribe: func(zmoq.Offer, zmoq.Track) { t.Error("offered after close") },
			OnWithdraw:  func(zmoq.Offer, error) { t.Error("withdrew an unseen offer") },
			OnClose:     func(zmoq.Session, error) { closes++ },
		})
		e.Remote(8, false)
		e.Input(8, wire.AppendSubscribe(nil, 0, track, wire.Params{Priority: 128}))
		for range 3 {
			e.Step(time.Now())
		}
		if closes != 1 {
			t.Fatal("session closes", closes)
		}
	}
}

func TestEmptyTrackName(t *testing.T) {
	ns := zmoq.Track{Namespace: track.Namespace}
	_, _, s := engine(t, false, zmoq.Handler{})
	if _, err := s.Subscribe(ns); err != zmoq.ErrState {
		t.Fatalf("empty track name: got %v, want ErrState", err)
	}
	sub, err := s.Subscribe(zmoq.Track{Name: "\x00"})
	if id, ok := sub.ID(); err != nil || !ok || id != 0 {
		t.Fatal("rejected name consumed an ID", id, err)
	}

	var watch zmoq.Watch
	e, l, _ := engine(t, true, zmoq.Handler{
		OnWatch: func(o zmoq.Offer, _ zmoq.WatchKind, _ []string) {
			var err error
			if watch, err = o.AcceptWatch(); err != nil {
				t.Fatal(err)
			}
		},
		OnSubscribe: func(zmoq.Offer, zmoq.Track) { t.Fatal("empty name reached OnSubscribe") },
	})
	e.Remote(0, false)
	e.Input(0, wire.AppendMessage(nil, wire.SubscribeTracks, wire.Message{Track: ns, Params: wire.Params{Priority: 128}}))
	e.Step(time.Now())
	if watch.Matches(ns, zmoq.Info{}) || watch.Skip(ns) != zmoq.ErrState || !watch.Matches(track, zmoq.Info{}) {
		t.Fatal("watch accepted a namespace as a track or rejected a valid track")
	}
	e.Remote(4, false)
	for _, b := range []byte{3, 6, 2, 1, 1, 's', 0, 0} {
		e.Input(4, []byte{b})
	}
	e.Step(time.Now())
	if l.code != uint64(wire.Protocol) {
		t.Fatalf("empty track name: session code %#x", l.code)
	}
}

func TestRequestMessageDirection(t *testing.T) {
	away := wire.AppendGoAway("", 100)
	notify := wire.AppendMessage(nil, wire.StateNotify, wire.Message{Params: wire.Params{Priority: 128, Paused: true}})
	for _, tc := range []struct {
		message []byte
		want    wire.Code
	}{
		{away, wire.Protocol},
		{notify, wire.RoleViolation},
	} {
		e, l, _ := updateReceiver(t, new(int))
		e.Input(8, tc.message)
		e.Step(time.Now())
		if l.code != uint64(tc.want) {
			t.Errorf("publisher received %x, got %#x, want %#x", tc.message, l.code, tc.want)
		}
	}

	e, l, s := engine(t, false, zmoq.Handler{})
	if _, err := s.Subscribe(track); err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Input(0, away)
	e.Input(0, away)
	e.Step(time.Now())
	if l.code != uint64(wire.Unexpected) {
		t.Fatal("repeated GOAWAY", l.code)
	}
}

func TestCanceledRequestID(t *testing.T) {
	e, _, s := engine(t, false, zmoq.Handler{})
	open := func() zmoq.Watch {
		t.Helper()
		w, err := s.TrackStatus(track, zmoq.Options{})
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	cancel := func(w zmoq.Watch) {
		t.Helper()
		if err := w.Cancel(); err != nil {
			t.Fatal(err)
		}
		e.Step(time.Now())
	}
	cancel(open())
	observed := open()
	if id, ok := observed.ID(); !ok || id != 0 {
		t.Fatal("unused reservation", id, ok)
	}
	cancel(observed)
	sent := open()
	e.Step(time.Now())
	cancel(sent)
	if id, ok := open().ID(); !ok || id != 4 {
		t.Fatal("reused an observed or transmitted ID", id, ok)
	}
}

func TestSparseRequestIDs(t *testing.T) {
	var accepted int
	e, l, _ := engineWithLimits(t, true, zmoq.Handler{OnStatus: func(o zmoq.Offer, _ zmoq.Track) {
		accepted++
		if err := o.Respond(zmoq.Info{}); err != nil {
			t.Fatal(err)
		}
	}}, zmoq.Limits{Requests: 1})
	var stream uint64
	send := func(id uint64) {
		e.Remote(stream, false)
		e.Input(stream, wire.AppendMessage(nil, wire.TrackStatus, wire.Message{ID: id, Track: track, Params: wire.Params{Priority: 128}}))
		e.End(stream, nil)
		for range 4 {
			e.Step(time.Now())
		}
		stream += 4
	}
	// Requests on independent streams can arrive in either order.
	for id := uint64(0); id < 512; id += 4 {
		send(id)
	}
	for id := 510; id >= 0; id -= 4 {
		send(uint64(id))
	}
	if accepted != 256 || l.code != 0 {
		t.Fatalf("accepted %d requests, close code %d", accepted, l.code)
	}
	send(4)
	if accepted != 256 || l.code != uint64(wire.InvalidID) {
		t.Fatal("missed duplicate", accepted, l.code)
	}
}

func TestRequestIDGaps(t *testing.T) {
	var decisions int
	e, l, _ := engine(t, true, zmoq.Handler{OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) {
		decisions++
		if err := o.Reject(0x10, ""); err != nil {
			t.Error(err)
		}
	}})
	for j, id := range []uint64{0, 6, 4, 8, 10, 12, 14, 16, 18, 20, 2, 22, 6} {
		stream := uint64(j) * 4
		e.Remote(stream, false)
		b := wire.AppendSubscribe(nil, id, track, wire.Params{Priority: 128})
		e.Input(stream, b)
		e.End(stream, nil)
		for range 3 {
			e.Step(time.Now())
		}
	}
	if decisions != 12 || l.code != 4 {
		t.Fatal(decisions, l.code)
	}
}

func TestGoAwayAndRedirect(t *testing.T) {
	var redirect, drain int
	e, _, s := engine(t, false, zmoq.Handler{
		OnGoAway: func(_ zmoq.Session, uri string, ms uint64) {
			if uri != "" || ms != 500 {
				t.Error(uri, ms)
			}
			drain++
		},
		OnRedirect: func(_ zmoq.Subscription, uri string, _ uint64) {
			if uri != "moqt://host/live" {
				t.Error(uri)
			}
			redirect++
		},
	})
	if err := s.GoAway("moqt://host/live", 0); err != zmoq.ErrState {
		t.Fatal(err)
	}
	if _, err := s.Subscribe(track); err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Step(time.Now())
	e.Input(0, wire.AppendGoAway("moqt://host/live", 0))
	e.Input(3, wire.AppendGoAway("", 500))
	if _, err := s.Subscribe(track); err != zmoq.ErrClosed {
		t.Fatal(err)
	}
	if redirect != 1 || drain != 1 {
		t.Fatal(redirect, drain)
	}
}

func TestHeaderStart(t *testing.T) {
	var starts []time.Time
	e, _, s := engine(t, false, zmoq.Handler{OnObject: func(d zmoq.Delivery, _ zmoq.Object) {
		starts = append(starts, d.Subscription().HeaderStart())
	}})
	sub, err := s.Subscribe(track)
	if err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Input(0, []byte{4, 2, 7, 0})
	e.Remote(7, true)
	e.Input(7, []byte{16, 7, 3, 128})
	before := time.Now()
	e.Input(7, []byte{0})
	after := time.Now()
	e.Input(7, []byte{1, 42, 0, 1, 43})
	if len(starts) != 2 || starts[0].Before(before) || starts[0].After(after) || !starts[1].IsZero() || !sub.HeaderStart().IsZero() {
		t.Fatal(starts, sub.HeaderStart())
	}
}

func TestPriorityInheritedAndDelta(t *testing.T) {
	var n int
	e, _, s := engine(t, false, zmoq.Handler{OnObject: func(d zmoq.Delivery, m zmoq.Object) {
		if m.Subgroup != 7 || m.Priority != 201 || m.ID != uint64(7+2*n) {
			t.Errorf("object %+v", m)
		}
		if len(d.Subscription().Properties()) != 3 {
			t.Error("lost properties")
		}
		n++
	}})
	if _, err := s.Subscribe(track); err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Step(time.Now())
	e.Input(0, []byte{4, 5, 7, 0, 14, 0x80, 201})
	e.Remote(7, true)
	for _, b := range []byte{0x32, 7, 1, 7, 1, 1, 1, 0, 3} {
		if e.Input(7, []byte{b}) != 1 {
			t.Fatal(b)
		}
	}
	e.End(7, nil)
	if n != 2 {
		t.Fatal(n)
	}
}

func TestTruncatedAndLateDeadline(t *testing.T) {
	for _, truncate := range []bool{true, false} {
		var cause error
		e, l, s := engine(t, false, zmoq.Handler{OnDone: func(_ zmoq.Subscription, err error) { cause = err }})
		if _, err := s.Subscribe(track); err != nil {
			t.Fatal(err)
		}
		e.Step(time.Now())
		e.Step(time.Now())
		e.Input(0, []byte{4, 2, 7, 0, 11, 3, 2, 1, 0})
		e.End(0, nil)
		if truncate {
			e.Remote(7, true)
			e.Input(7, []byte{0x58, 7, 1, 128, 0, 3, 'a'})
			e.End(7, nil)
		}
		e.Step(time.Now().Add(time.Hour))
		if truncate {
			if l.code != uint64(wire.Truncated) || cause == nil {
				t.Error(l.code, cause)
			}
		} else if cause != zmoq.ErrTimeout {
			t.Fatal(cause)
		}
	}
}
