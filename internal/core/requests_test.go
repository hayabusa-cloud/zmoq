// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package core_test

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/core"
	"code.hybscloud.com/zmoq/internal/wire"
)

func TestImmutableProperties(t *testing.T) {
	for _, tc := range []struct {
		properties, want []byte
	}{
		{nil, nil},
		{[]byte{2, 1, 10, 2}, nil},
		{[]byte{11, 0}, []byte{}},
		{[]byte{1, 1, 'm', 7, 0, 3, 3, 16, 0x80, 1, 1, 1}, []byte{16, 0x80, 1}},
	} {
		o := zmoq.Object{Properties: tc.properties}
		got := o.ImmutableProperties()
		if !bytes.Equal(got, tc.want) || (got == nil) != (tc.want == nil) || cap(got) != len(got) {
			t.Errorf("properties %x: got %#v, want %#v", o.Properties, got, tc.want)
		}
	}
}

func TestSharedTrackAlias(t *testing.T) {
	var subs []zmoq.Subscription
	e, l, s := engine(t, false, zmoq.Handler{
		OnDatagram: func(s zmoq.Subscription, _ zmoq.Object, _ []byte) { subs = append(subs, s) },
		OnObject:   func(d zmoq.Delivery, _ zmoq.Object) { subs = append(subs, d.Subscription()) },
	})
	a, err := s.SubscribeWith(track, zmoq.Options{Filter: zmoq.Filter{Mode: zmoq.ThroughGroup, End: zmoq.Location{Group: 3}}})
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.SubscribeWith(track, zmoq.Options{Filter: zmoq.Filter{Mode: zmoq.From, Start: zmoq.Location{Group: 4}}})
	if err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Input(0, []byte{4, 2, 7, 0})
	e.Input(4, []byte{4, 2, 7, 0})
	e.Datagram([]byte{0, 7, 1, 0, 128, 42})
	e.Datagram([]byte{0, 7, 7, 0, 128, 42})
	e.Remote(7, true)
	e.Input(7, []byte{16, 7, 3, 128, 0, 1, 2})
	e.End(7, nil)
	if len(subs) != 3 || subs[0] != a || subs[1] != b || subs[2] != a {
		t.Fatal(subs, l.code)
	}
	// Group 8 arrives before the update response. Next still starts at
	// 7/5, so a reordered object at that location belongs to b.
	if err := b.Update(zmoq.Update{Filter: &zmoq.Filter{Mode: zmoq.Next}}); err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Datagram([]byte{0, 7, 8, 0, 128, 42})
	ok := wire.Message{Params: wire.Params{Priority: 128, Largest: &wire.Location{Group: 7, Object: 4}}}
	e.Input(4, wire.AppendMessage(nil, wire.RequestOK, ok))
	e.Datagram([]byte{0, 7, 7, 5, 128, 42})
	if len(subs) != 5 || subs[3] != b || subs[4] != b {
		t.Fatal("reordered delivery", subs)
	}
	if err = b.Cancel(); err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Datagram([]byte{0, 7, 1, 1, 128, 42})
	if len(subs) != 6 || subs[5] != a {
		t.Fatal(subs)
	}
	tr := track
	tr.Name = "other"
	if _, err := s.Subscribe(tr); err != nil {
		t.Fatal(err)
	}
	l.cap = 128
	e.Step(time.Now())
	e.Input(8, []byte{4, 2, 7, 0})
	e.Step(time.Now())
	if l.code != uint64(wire.DuplicateAlias) {
		t.Fatal(l.code)
	}
}

func TestSharedAliasOwnership(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		cut                  int
		empty, overlap, late bool
		resume, notify       bool
	}{
		{name: "group at header", cut: 4},
		{name: "partial object", cut: 5, overlap: true},
		{name: "empty stream", cut: 4, empty: true},
		{name: "late alias", cut: 4, late: true},
		{name: "late empty", cut: 4, late: true, empty: true},
		{name: "late overlap", cut: 5, late: true, overlap: true},
		{name: "resume", cut: 5, resume: true, overlap: true},
		{name: "new range", cut: 5, notify: true, overlap: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var a, b zmoq.Subscription
			var objects, ends, done int
			e, _, s := engine(t, false, zmoq.Handler{
				OnObject: func(d zmoq.Delivery, o zmoq.Object) {
					objects++
					if d.Subscription() != a || o.Group.ID != 3 || o.ID != 0 {
						t.Error("misdirected object", o)
					}
				},
				OnSubgroupEnd: func(sub zmoq.Subscription, g zmoq.Group, err error) {
					ends++
					if sub != a || g.ID != 3 || err != nil {
						t.Error("misdirected end", g, err)
					}
				},
				OnDone: func(sub zmoq.Subscription, err error) {
					if sub == a {
						done++
						if err != nil {
							t.Error(err)
						}
					}
				},
			})
			var err error
			filter := zmoq.Filter{Mode: zmoq.ThroughGroup, End: zmoq.Location{Group: 3}}
			if tc.notify {
				filter.End.Group = 2
			}
			a, err = s.SubscribeWith(track, zmoq.Options{Filter: filter, Paused: tc.resume})
			if err != nil {
				t.Fatal(err)
			}
			start := zmoq.Location{Group: 4}
			if tc.overlap {
				start = zmoq.Location{Group: 3, Object: 1}
			}
			b, err = s.SubscribeWith(track, zmoq.Options{Filter: zmoq.Filter{Mode: zmoq.From, Start: start}})
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			e.Step(now)
			ok := []byte{4, 2, 7, 0}
			if !tc.late {
				e.Input(0, ok)
			}
			e.Input(4, ok)
			if tc.resume {
				if err := a.Resume(); err != nil {
					t.Fatal(err)
				}
				e.Step(now)
			}
			raw := []byte{16, 7, 3, 128, 0, 1, 2}
			e.Remote(7, true)
			e.Input(7, raw[:tc.cut])
			switch {
			case tc.late:
				e.Input(0, ok)
			case tc.resume:
				e.Input(0, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128}}))
			case tc.notify:
				filter.End.Group = 3
				e.Input(0, wire.AppendMessage(nil, wire.StateNotify, wire.Message{Params: wire.Params{Priority: 128, Filter: filter}}))
			}
			if !tc.empty {
				if err := b.Cancel(); err != nil {
					t.Fatal(err)
				}
				e.Step(now)
				e.Input(7, raw[tc.cut:])
			}
			e.End(7, nil)
			e.Input(0, wire.AppendResult(nil, wire.PublishDone, 2, 1, ""))
			e.End(0, nil)
			for range 4 {
				e.Step(now)
			}
			if (tc.empty && objects != 0) || (!tc.empty && objects != 1) || ends != 1 || done != 1 {
				t.Fatal("objects, stream ends, completions", objects, ends, done)
			}
		})
	}
}

func TestPublishSharedAlias(t *testing.T) {
	var offer zmoq.Offer
	var old, sub zmoq.Subscription
	var ends, done int
	e, _, s := engine(t, false, zmoq.Handler{
		OnPublish: func(o zmoq.Offer, _ zmoq.Track, _ zmoq.Info) { offer = o },
		OnSubgroupEnd: func(got zmoq.Subscription, g zmoq.Group, err error) {
			ends++
			if err != nil {
				t.Fatal(err)
			}
			switch {
			case g.ID == 4 && got == old:
				// The empty stream ending now already belongs to old.
				// Only the open header for group 3 can change hands.
				sub, err = offer.AcceptPublish()
				if err != nil {
					t.Fatal(err)
				}
			case g.ID != 3 || got != sub:
				t.Fatal("misdirected subgroup", g)
			}
		},
		OnDone: func(got zmoq.Subscription, err error) {
			if got == old && err != zmoq.ErrCanceled || got == sub && err != nil {
				t.Error(err)
			}
			done++
		},
	})
	var err error
	old, err = s.SubscribeWith(track, zmoq.Options{Filter: zmoq.Filter{Mode: zmoq.From, Start: zmoq.Location{Group: 4}}})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	e.Step(now)
	e.Input(0, []byte{4, 2, 7, 0})
	e.Remote(7, true)
	e.Input(7, []byte{16, 7, 3, 128})
	e.Remote(11, true)
	e.Input(11, []byte{16, 7, 4, 128})
	e.Remote(1, false)
	e.Input(1, wire.AppendMessage(nil, wire.Publish, wire.Message{ID: 1, Track: track, Alias: 7, Params: wire.Params{Priority: 128}}))
	e.Step(now)
	e.End(11, nil)
	if err := old.Cancel(); err != nil {
		t.Fatal(err)
	}
	e.End(7, nil)
	e.Input(1, wire.AppendResult(nil, wire.PublishDone, 2, 1, ""))
	e.End(1, nil)
	for range 5 {
		e.Step(now)
	}
	if ends != 2 || done != 2 {
		t.Fatal("ends, completions", ends, done)
	}
}

func TestSharedAliasWake(t *testing.T) {
	var a, datagram zmoq.Subscription
	var objects, ends, done int
	e, l, s := engine(t, false, zmoq.Handler{
		OnDatagram: func(sub zmoq.Subscription, _ zmoq.Object, _ []byte) { datagram = sub },
		OnObject: func(d zmoq.Delivery, _ zmoq.Object) {
			if d.Subscription() != a {
				t.Fatal("object attributed to a completed subscription")
			}
			objects++
		},
		OnSubgroupEnd: func(sub zmoq.Subscription, _ zmoq.Group, err error) {
			if sub != a || err != nil {
				t.Fatal("misdirected stream end", err)
			}
			ends++
		},
		OnDone: func(_ zmoq.Subscription, err error) {
			if err != nil {
				t.Fatal(err)
			}
			done++
		},
	})
	a, err := s.SubscribeWith(track, zmoq.Options{Paused: true})
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.Subscribe(track)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	e.Step(now)
	ok := []byte{4, 2, 7, 0}
	e.Input(0, ok)
	e.Input(4, ok)
	if err = a.Resume(); err != nil {
		t.Fatal(err)
	}
	e.Step(now)
	e.Remote(7, true)
	e.Input(7, []byte{16, 7, 3, 128})
	e.Remote(11, true)
	e.Input(11, []byte{16, 7, 4, 128})
	// Only the two provisional streams keep B alive after request FIN.
	e.Input(4, wire.AppendResult(nil, wire.PublishDone, 2, 0, ""))
	e.End(4, nil)
	e.Step(now)
	e.Step(now)
	if ready, until, _ := e.Step(now); ready || until.IsZero() || done != 0 {
		t.Fatal("expected a pending drain", ready, until, done)
	}
	e.Datagram([]byte{0, 7, 1, 0, 128, 42})
	if datagram != b {
		t.Fatal("stream count excluded a late datagram")
	}
	wakes := l.wakes
	e.Input(0, []byte{7, 1, 0}) // REQUEST_OK
	if l.wakes != wakes+1 {
		t.Fatal("expected one wake for the drained subscription", l.wakes-wakes)
	}
	// B is still registered until Step, but reported zero streams.
	e.End(7, nil)
	e.Input(11, []byte{0, 1, 2})
	e.End(11, nil)
	e.Step(now)
	if objects != 1 || ends != 2 || done != 1 || b.Cancel() != zmoq.ErrClosed {
		t.Fatal(objects, ends, done)
	}
}

func TestSharedAliasDrain(t *testing.T) {
	for _, tc := range []struct {
		name        string
		fill, empty bool
	}{
		{name: "subgroup"},
		{name: "subgroup then empty", empty: true},
		{name: "fill", fill: true},
		{name: "fill then empty", fill: true, empty: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var datagram, owner zmoq.Subscription
			var done []zmoq.Subscription
			e, l, s := engine(t, false, zmoq.Handler{
				OnDatagram: func(sub zmoq.Subscription, _ zmoq.Object, _ []byte) { datagram = sub },
				OnSubgroupEnd: func(sub zmoq.Subscription, g zmoq.Group, err error) {
					if err != nil {
						t.Fatal(err)
					}
					if g.ID == 3 {
						owner = sub
					}
				},
				OnDone: func(sub zmoq.Subscription, err error) {
					if err != nil {
						t.Fatal(err)
					}
					done = append(done, sub)
				},
			})
			opts := zmoq.Options{Filter: zmoq.Filter{Mode: zmoq.ThroughGroup, End: zmoq.Location{Group: 3}}}
			if tc.fill {
				opts.Fill = &zmoq.Fill{Priority: 128}
			}
			first, err := s.SubscribeWith(track, opts)
			if err != nil {
				t.Fatal(err)
			}
			second, err := s.Subscribe(track)
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			e.Step(now)
			ok := wire.AppendMessage(nil, wire.SubscribeOK, wire.Message{Alias: 7, Params: wire.Params{Priority: 128, Largest: &wire.Location{Group: 1}}})
			e.Input(0, ok)
			// The first subscription owns stream 7 before the alias is shared.
			e.Remote(7, true)
			if tc.fill {
				e.Input(7, wire.AppendFetchHeader(nil, 0))
			} else {
				e.Input(7, []byte{16, 7, 2, 128, 0, 1}) // payload still in flight
			}
			e.Input(4, ok)
			// A datagram for the second subscription consumes no stream count.
			e.Datagram([]byte{0, 7, 4, 0, 128, 42})
			for _, id := range []uint64{0, 4} {
				e.Input(id, wire.AppendResult(nil, wire.PublishDone, 2, 1, ""))
				e.End(id, nil)
			}
			// Group 3 matches both filters. Only the second request has a stream left.
			e.Remote(11, true)
			e.Input(11, []byte{16, 7, 3, 128})
			if !tc.empty {
				e.Input(11, []byte{0, 1, 43})
			}
			e.End(11, nil)
			e.Step(now)
			e.Step(now)
			if datagram != second || owner != second || len(done) != 1 || done[0] != second {
				t.Fatal("second subscription did not drain independently", datagram == second, owner == second, len(done))
			}
			if !tc.fill {
				e.Input(7, []byte{42})
			}
			e.End(7, nil)
			e.Step(now)
			if len(done) != 2 || done[1] != first || l.stops != 0 {
				t.Fatal("original stream", len(done), l.stops)
			}
		})
	}
}

func TestSharedAliasWithdrawal(t *testing.T) {
	e, l, s := engine(t, false, zmoq.Handler{})
	a, err := s.Subscribe(track)
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.Subscribe(track)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	e.Step(now)
	e.Input(0, []byte{4, 2, 7, 0})
	e.Input(4, []byte{4, 2, 7, 0})
	e.Remote(7, true)
	e.Input(7, []byte{16, 7, 3, 128})
	if err := a.Cancel(); err != nil {
		t.Fatal(err)
	}
	if err := b.Cancel(); err != nil {
		t.Fatal(err)
	}
	e.Step(now)
	if l.stops != 3 {
		t.Fatal("expected two requests and one unassigned stream to stop", l.stops)
	}
}

func TestCancelBeforeDeliveryEnd(t *testing.T) {
	for _, tc := range []struct {
		name string
		data []byte
		want error
	}{
		{"empty", nil, zmoq.ErrCanceled},
		{"last span", payload, zmoq.ErrCanceled},
		{"session close", payload, zmoq.ErrClosed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ends, done int
			e, _, s := engine(t, false, zmoq.Handler{
				OnObject: func(d zmoq.Delivery, o zmoq.Object) {
					if o.Size == 0 {
						if err := d.Subscription().Cancel(); err != nil {
							t.Fatal(err)
						}
					}
				},
				OnData: func(d zmoq.Delivery, b []byte) int {
					sub := d.Subscription()
					if tc.want == zmoq.ErrClosed {
						if err := sub.Session().Close(); err != nil {
							t.Fatal(err)
						}
					} else if err := sub.Cancel(); err != nil {
						t.Fatal(err)
					}
					return len(b)
				},
				OnEnd: func(_ zmoq.Delivery, err error) {
					ends++
					if err != tc.want {
						t.Errorf("OnEnd returned %v, want %v", err, tc.want)
					}
				},
				OnDone: func(_ zmoq.Subscription, err error) {
					done++
					if ends != 1 || err != tc.want {
						t.Error(ends, err)
					}
				},
			})
			if _, err := s.Subscribe(track); err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			e.Step(now)
			e.Input(0, []byte{4, 2, 7, 0})
			e.Remote(7, true)
			b := wire.AppendGroup(nil, wire.Subgroup{Alias: 7, Group: 1, Priority: 128})
			b = wire.AppendObject(b, wire.Header{Size: uint64(len(tc.data))}, false)
			e.Input(7, append(b, tc.data...))
			e.End(7, nil)
			e.Step(now)
			if ends != 1 || done != 1 {
				t.Fatal(ends, done)
			}
		})
	}
}

func TestFetchBeforeOK(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		var got []byte
		var ended int
		var outcome error
		e, l, s := engine(t, false, zmoq.Handler{OnData: func(_ zmoq.Delivery, b []byte) int { got = append(got, b...); return len(b) }, OnDone: func(_ zmoq.Subscription, err error) { ended++; outcome = err }})
		sub, err := s.Fetch(track, zmoq.Options{Priority: 128})
		if err != nil {
			t.Fatal(err)
		}
		e.Step(time.Now())
		e.Remote(7, true)
		msg := []byte{5, 0, 28, 1, 3, 128, 3, 'a', 'b', 'c'}
		if n := e.Input(7, msg[:2]); n != 2 {
			t.Fatal(n)
		}
		ok := wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128, Largest: &wire.Location{Group: 1, Object: 3}}})
		for _, v := range ok {
			if e.Input(0, []byte{v}) != 1 {
				t.Fatal(v)
			}
		}
		e.End(0, nil)
		e.Step(time.Now())
		if l.resumes != 0 || ended != 0 {
			t.Fatal(l.resumes, ended)
		}
		if cancel {
			if err := sub.Cancel(); err != nil {
				t.Fatal(err)
			}
		} else {
			for _, v := range msg[2:] {
				if e.Input(7, []byte{v}) != 1 {
					t.Fatal(v)
				}
			}
			e.End(7, nil)
		}
		for range 4 {
			e.Step(time.Now())
		}
		if ended != 1 || cancel && (outcome != zmoq.ErrCanceled || len(got) != 0) || !cancel && (outcome != nil || !bytes.Equal(got, payload)) {
			t.Fatal(ended, outcome, got)
		}
		if sub.Cancel() != zmoq.ErrClosed {
			t.Error("stale fetch")
		}
	}
}

func TestResponseAfterDataFIN(t *testing.T) {
	var calls []string
	e, _, s := engine(t, false, zmoq.Handler{
		OnData: func(_ zmoq.Delivery, p []byte) int { calls = append(calls, string(p)); return len(p) },
		OnSubscribed: func(_ zmoq.Subscription, err error) {
			if err != nil {
				t.Error(err)
			}
			calls = append(calls, "ok")
		},
		OnDone: func(_ zmoq.Subscription, err error) {
			if err != nil {
				t.Error(err)
			}
			calls = append(calls, "done")
		},
	})
	if _, err := s.Fetch(track, zmoq.Options{Priority: 128}); err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Remote(7, true)
	b := []byte{5, 0, 28, 0, 0, 128, 1, 'x'}
	if n := e.Input(7, b); n != len(b) {
		t.Fatal(n)
	}
	e.End(7, nil)
	e.Step(time.Now())
	if len(calls) != 1 {
		t.Fatal(calls)
	}
	e.Input(0, []byte{7, 4, 1, 9, 0, 0})
	e.End(0, nil)
	for range 4 {
		e.Step(time.Now())
	}
	if len(calls) != 3 || calls[0] != "x" || calls[1] != "ok" || calls[2] != "done" {
		t.Fatal(calls)
	}
}

func TestEarlyPublicationCompletion(t *testing.T) {
	var offer zmoq.Offer
	var accepted, done int
	e, l, _ := engine(t, true, zmoq.Handler{
		OnPublish: func(o zmoq.Offer, _ zmoq.Track, _ zmoq.Info) { offer = o; accepted++ },
		OnDone: func(_ zmoq.Subscription, err error) {
			if err != nil {
				t.Error(err)
			}
			done++
		},
	})
	e.Remote(0, false)
	e.Remote(6, true)
	e.Input(6, []byte{16, 7, 3, 128})
	e.End(6, zmoq.ErrCanceled)
	b := wire.AppendMessage(nil, wire.Publish, wire.Message{Track: track, Alias: 7, Params: wire.Params{Priority: 128}})
	b = append(b, wire.AppendResult(nil, wire.PublishDone, 2, 1, "")...)
	e.Input(0, b)
	e.End(0, nil)
	for range 2 {
		e.Step(time.Now())
	}
	if accepted != 1 || done != 0 {
		t.Fatal(accepted, done, l.code)
	}
	if _, err := offer.AcceptPublish(); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		e.Step(time.Now())
	}
	if done != 1 || l.code != 0 {
		t.Fatal(done, l.code)
	}
}

func TestCloseDuringWithdrawal(t *testing.T) {
	var withdrawals, closes int
	e, l, _ := engine(t, true, zmoq.Handler{
		OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) {
			if err := o.Wait(100); err != nil {
				t.Fatal(err)
			}
		},
		OnWithdraw: func(o zmoq.Offer, err error) {
			withdrawals++
			if err != zmoq.ErrTimeout {
				t.Fatal(err)
			}
			if err := o.Session().Close(); err != nil {
				t.Fatal(err)
			}
		},
		OnClose: func(zmoq.Session, error) { closes++ },
	})
	e.Remote(8, false)
	e.Input(8, wire.AppendSubscribe(nil, 0, track, wire.Params{Priority: 128}))
	_, due, _ := e.Step(time.Now())
	for range 3 {
		e.Step(due)
	}
	if withdrawals != 1 || closes != 1 || len(l.data) != 0 {
		t.Fatalf("withdrawals %d, closes %d, reply %x", withdrawals, closes, l.data)
	}
}

func TestDeclinedPublication(t *testing.T) {
	for _, tc := range []struct {
		name        string
		rejectFirst bool
		withdrawals int
	}{
		{"reject before completion", true, 0},
		{"reject after completion", false, 0},
		{"expire", false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var offer zmoq.Offer
			var withdrawals int
			h := zmoq.Handler{
				OnPublish: func(o zmoq.Offer, _ zmoq.Track, _ zmoq.Info) {
					offer = o
					if err := o.Wait(100); err != nil {
						t.Fatal(err)
					}
				},
				OnWithdraw: func(o zmoq.Offer, err error) {
					if o != offer || err != zmoq.ErrTimeout {
						t.Fatal(o, err)
					}
					withdrawals++
				},
				OnDone: func(zmoq.Subscription, error) { t.Fatal("rejected offer reached OnDone") },
			}
			e, l, _ := engineWithLimits(t, true, h, zmoq.Limits{Requests: 1})
			open := func(stream, id uint64) {
				e.Remote(stream, false)
				m := wire.Message{ID: id, Track: track, Alias: 7, Params: wire.Params{Priority: 128}}
				e.Input(stream, wire.AppendMessage(nil, wire.Publish, m))
			}
			open(8, 0)
			now := time.Now()
			_, due, _ := e.Step(now)
			first := offer
			if due.IsZero() || first == (zmoq.Offer{}) {
				t.Fatal("missing offer or deadline")
			}
			l.cap = 1
			complete := func() {
				e.Input(8, wire.AppendResult(nil, wire.PublishDone, 2, 1, ""))
				e.End(8, nil)
			}
			if !tc.rejectFirst {
				complete()
			}
			if tc.withdrawals == 0 {
				if err := first.Reject(1, ""); err != nil {
					t.Fatal(err)
				}
				e.Step(now)
			}
			if tc.rejectFirst {
				complete()
			}
			e.Step(due)
			if len(l.data) != 1 || l.resets != 0 || withdrawals != tc.withdrawals {
				t.Fatalf("pending rejection %x, resets %d, withdrawals %d", l.data, l.resets, withdrawals)
			}
			l.cap = 64
			e.Writable(8)
			e.Step(due) // Remaining rejection bytes.
			e.Step(due) // FIN releases the only request slot.
			open(12, 2)
			e.Step(due)
			if offer == first || l.resets != 0 {
				t.Fatalf("slot reused %t, resets %d", offer != first, l.resets)
			}
		})
	}
}

func TestFetchBlockedRevocation(t *testing.T) {
	var w zmoq.FetchWriter
	allowed := true
	var called, n int
	var cause error
	e, l, _ := engine(t, true, zmoq.Handler{Allow: func(zmoq.Attempt) bool { return allowed }, OnFetch: func(o zmoq.Offer, _ zmoq.Track) {
		var err error
		w, err = o.AcceptFetch(zmoq.Info{Largest: &zmoq.Location{Group: 0, Object: 1}})
		if err != nil {
			t.Error(err)
		}
	}})
	e.Remote(0, false)
	e.Input(0, wire.AppendMessage(nil, wire.Fetch, wire.Message{Track: track, Params: wire.Params{Priority: 128}}))
	e.Step(time.Now())
	l.cap = 8
	if err := w.Send(zmoq.Object{}, payload, func(k int, err error) { n, cause = k, err; called++ }); err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Step(time.Now())
	if called != 0 || len(l.data) != 8 {
		t.Fatal(called, l.data)
	}
	allowed = false
	w.Publication().Session().Recheck()
	for range 4 {
		e.Step(time.Now())
	}
	if called != 1 || n != 1 || cause != zmoq.ErrDenied || len(l.data) != 8 || w.Finish() != zmoq.ErrClosed {
		t.Fatal(called, n, cause, l.data)
	}
}

func TestUpdateAndFilter(t *testing.T) {
	var p zmoq.Publication
	var changes int
	e, l, _ := engine(t, true, zmoq.Handler{
		OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) {
			var err error
			p, err = o.AcceptAt(zmoq.Location{Group: 5, Object: 40})
			if err != nil {
				t.Error(err)
			}
		},
		OnChange: func(_ zmoq.Publication, o zmoq.Options) {
			changes++
			if o.Paused || o.Priority != 99 {
				t.Error(o)
			}
		},
	})
	e.Remote(0, false)
	filters := wire.Filters{{Kind: zmoq.FilterPriority, Ranges: []wire.Range{{Start: 1, End: 100}}}}
	req := wire.AppendSubscribe(nil, 0, track, wire.Params{Priority: 10, Paused: true, Filter: wire.Filter{Mode: zmoq.Next}, Filters: &filters})
	e.Input(0, req)
	for range 2 {
		e.Step(time.Now())
	}
	want := zmoq.Filter{Mode: zmoq.From, Start: zmoq.Location{Group: 5, Object: 41}}
	if f, ok := p.LocationFilter(); !ok || f != want || p.Options().Filter.Mode != zmoq.Next {
		t.Fatalf("accepted filter %v %v, requested %v", f, ok, p.Options().Filter)
	}
	g, err := p.OpenSubgroup(zmoq.Group{ID: 5, Priority: 7})
	if err != nil {
		t.Fatal(err)
	}
	done := func(_ int, err error) {
		if err != nil {
			t.Error(err)
		}
	}
	if g.Send(55, payload, done) != zmoq.ErrFiltered {
		t.Fatal("paused")
	}
	if ready, d, _ := e.Step(time.Now()); ready || !d.IsZero() {
		t.Fatal("idle", ready, d)
	}
	update := wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{ID: 2, Params: wire.Params{Priority: 99}, Present: wire.Pause})
	e.Input(0, update)
	if g.Send(40, payload, done) != zmoq.ErrFiltered || p.Datagram(zmoq.Group{ID: 5, Priority: 110}, 41, payload) != zmoq.ErrFiltered {
		t.Fatal("filter bypass")
	}
	if err := g.Send(41, payload, done); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		e.Step(time.Now())
	}
	if changes != 1 || len(l.data) == 0 {
		t.Fatal(changes, l.data)
	}
	if f, ok := p.LocationFilter(); !ok || f != want {
		t.Fatalf("start moved after resume and send: %v %v", f, ok)
	}
	if err := p.Abort(2, ""); err != nil {
		t.Fatal(err)
	}
	if _, ok := p.LocationFilter(); ok {
		t.Fatal("ended publication has a live filter")
	}
}

func TestPrefixUpdateAndStaleWithdrawal(t *testing.T) {
	var added, removed int
	e, l, s := engine(t, false, zmoq.Handler{OnNamespace: func(_ zmoq.Watch, ns []string, add bool) {
		if len(ns) != 2 {
			t.Error(ns)
		}
		if add {
			added++
		} else {
			removed++
		}
	}})
	w, err := s.SubscribeNamespace([]string{"a"})
	if err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Input(0, []byte{7, 1, 0, 8, 4, 1, 1, 'b', 0})
	if err = w.SetPrefix([]string{"z"}); err != nil {
		t.Fatal(err)
	}
	if err = w.SetPrefix(nil); err != iox.ErrWouldBlock {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Input(0, []byte{7, 1, 0})
	if added != 1 || removed != 1 || w.Track().Namespace[0] != "z" {
		t.Fatal(added, removed, w.Track())
	}
	e.Input(0, []byte{14, 3, 1, 1, 'b'})
	e.Step(time.Now())
	if l.code != uint64(wire.Unexpected) {
		t.Error(l.code)
	}
}

func TestMandatoryTrackProperty(t *testing.T) {
	var got error
	e, l, s := engine(t, false, zmoq.Handler{OnSubscribed: func(_ zmoq.Subscription, err error) { got = err }})
	if _, err := s.Subscribe(track); err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	msg := wire.AppendMessage(nil, wire.SubscribeOK, wire.Message{Params: wire.Params{Priority: 128}, Properties: wire.Append(wire.Append(nil, 0x4000), 1)})
	e.Input(0, msg)
	e.Step(time.Now())
	var perr *zmoq.Error
	if !errors.As(got, &perr) || perr.Code != 0x33 || len(perr.Unsupported) != 1 || perr.Unsupported[0] != 0x4000 || l.stops == 0 {
		t.Fatal(got, l.stops)
	}
}

func TestSetupAndRequestTokens(t *testing.T) {
	var setup, requests int
	l := &link{uni: 3, bidi: 1}
	h := zmoq.Handler{AuthorizeSetup: func(tokens []zmoq.Token) bool {
		setup++
		return len(tokens) == 1 && tokens[0].Type == 1 && tokens[0].Value == "a"
	},
		Authorize: func(_ zmoq.Session, _ zmoq.Track, tokens []zmoq.Token) bool {
			requests++
			return len(tokens) == 1 && tokens[0].Value == "a"
		},
		OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) { _ = o.Reject(1, "") }}
	e, err := core.New(core.Opening{Server: true}, zmoq.Config{Handler: h, Limits: zmoq.Limits{TokenBytes: 17}}, l)
	if err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Remote(2, true)
	e.Input(2, []byte{0xaf, 0, 6, 3, 4, 1, 7, 1, 'a'})
	e.Remote(0, false)
	e.Input(0, []byte{3, 9, 0, 0, 1, 'v', 1, 3, 2, 2, 7})
	e.Step(time.Now())
	if setup != 1 || requests != 1 {
		t.Fatal(setup, requests, l.code)
	}
	e.Remote(4, false)
	e.Input(4, []byte{3, 9, 2, 0, 1, 'v', 1, 3, 2, 2, 8})
	e.Step(time.Now())
	if l.code != 0x17 {
		t.Fatal(l.code)
	}
}
