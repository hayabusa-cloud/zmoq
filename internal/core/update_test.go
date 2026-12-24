// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package core_test

import (
	"bytes"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/core"
	"code.hybscloud.com/zmoq/internal/wire"
)

func checkFailure(t *testing.T, err error, scope string, code uint64) {
	t.Helper()
	if failure, ok := err.(*zmoq.Error); !ok || failure.Scope != scope || failure.Code != code {
		t.Errorf("got %v, want %s code %d", err, scope, code)
	}
}

func priorityUpdate(id uint64) []byte {
	return wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{
		ID: id, Present: wire.Priority, Params: wire.Params{Priority: 99},
	})
}

func updateReceiver(t *testing.T, changes *int) (*core.Engine, *link, zmoq.Publication) {
	t.Helper()
	var pub zmoq.Publication
	e, l, _ := engine(t, true, zmoq.Handler{
		OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) {
			var err error
			pub, err = o.AcceptAt(zmoq.Location{Group: 7})
			if err != nil {
				t.Fatal(err)
			}
		},
		OnChange: func(zmoq.Publication, zmoq.Options) { (*changes)++ },
	})
	e.Remote(8, false)
	e.Input(8, wire.AppendSubscribe(nil, 0, track, wire.Params{Priority: 128}))
	e.Step(time.Now())
	e.Step(time.Now())
	return e, l, pub
}

func TestCloseDuringFillUpdate(t *testing.T) {
	for _, at := range []string{"allow", "deny", "fill"} {
		t.Run(at, func(t *testing.T) {
			var pub zmoq.Publication
			var fills, closed, results int
			e, l, _ := engine(t, true, zmoq.Handler{
				Authorize: func(s zmoq.Session, _ zmoq.Track, _ []zmoq.Token) bool {
					if pub == (zmoq.Publication{}) || at == "fill" {
						return true
					}
					if err := s.Close(); err != nil {
						t.Fatal(err)
					}
					return at == "allow"
				},
				OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) {
					var err error
					pub, err = o.AcceptAt(zmoq.Location{Group: 3})
					if err != nil {
						t.Fatal(err)
					}
				},
				OnFill: func(p zmoq.Publication, _ zmoq.FetchWriter, _ zmoq.Fill) {
					fills++
					if err := p.Session().Close(); err != nil {
						t.Error(err)
					}
				},
				OnFetchClosed: func(_ zmoq.FetchWriter, err error) {
					closed++
					if err != zmoq.ErrClosed {
						t.Error(err)
					}
				},
				OnChange: func(zmoq.Publication, zmoq.Options) { t.Error("change after close") },
			})
			now := time.Now()
			e.Remote(0, false)
			e.Input(0, wire.AppendSubscribe(nil, 0, track, wire.Params{Priority: 128}))
			e.Step(now)
			e.Step(now)
			g, err := pub.OpenSubgroup(group)
			if err != nil {
				t.Fatal(err)
			}
			l.async = true
			if err := g.Send(0, payload, func(n int, err error) {
				results++
				if n != 1 || err != zmoq.ErrClosed {
					t.Error(n, err)
				}
			}); err != nil {
				t.Fatal(err)
			}
			e.Step(now)
			e.Step(now)
			if !bytes.Equal(l.pending, payload) {
				t.Fatal("missing payload loan")
			}
			p := wire.Params{Priority: 128, Fill: &wire.Params{Priority: 128}}
			e.Input(0, wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{ID: 2, Params: p}))
			e.Step(now)
			if results != 0 {
				t.Fatal("settled before the transport returned the payload")
			}
			e.Written(7, 1, nil)
			for range 3 {
				e.Step(now)
			}
			wantFills := 0
			if at == "fill" {
				wantFills = 1
			}
			if results != 1 || fills != wantFills || closed != wantFills {
				t.Fatalf("results %d, fills %d, closed %d", results, fills, closed)
			}
		})
	}
}

func TestFillUpdateCapacity(t *testing.T) {
	var p zmoq.Publication
	e, l, _ := engineWithLimits(t, true, zmoq.Handler{
		OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) {
			var err error
			p, err = o.AcceptAt(zmoq.Location{Group: 3})
			if err != nil {
				t.Fatal(err)
			}
		},
		OnChange: func(zmoq.Publication, zmoq.Options) { t.Fatal("applied rejected update") },
		OnFill:   func(zmoq.Publication, zmoq.FetchWriter, zmoq.Fill) { t.Fatal("started rejected fill") },
	}, zmoq.Limits{Subgroups: 1})
	now := time.Now()
	e.Remote(8, false)
	e.Input(8, wire.AppendSubscribe(nil, 0, track, wire.Params{Priority: 17}))
	e.Step(now)
	e.Step(now)
	if _, err := p.OpenSubgroup(group); err != nil {
		t.Fatal(err)
	}
	l.data, l.cap = nil, 1
	params := wire.Params{Priority: 33, Fill: &wire.Params{Priority: 128}}
	e.Input(8, wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{ID: 2, Present: wire.Priority, Params: params}))
	e.Step(now)
	if len(l.data) != 1 || p.Options().Priority != 17 {
		t.Fatal(l.data, p.Options())
	}
	l.cap = 64
	e.Writable(8)
	for range 5 {
		e.Step(now)
	}
	want := append(wire.AppendFailure(wire.Failure{Code: 9}), wire.AppendResult(nil, wire.PublishDone, 8, 0, "")...)
	if !bytes.Equal(l.data, want) || l.resets != 0 || l.stops != 0 {
		t.Fatal(l.data, l.resets, l.stops)
	}
}

func TestPausedFillUpdate(t *testing.T) {
	changes := 0
	e, l, pub := updateReceiver(t, &changes)
	l.data = nil
	p := wire.Params{Priority: 128, Paused: true, Fill: &wire.Params{Priority: 128}}
	e.Input(8, wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{ID: 2, Present: wire.Pause, Params: p}))
	e.Step(time.Now())
	kind, _, _, c := wire.Frame(l.data)
	if c != 0 || kind != wire.RequestOK || changes != 1 || !pub.Options().Paused {
		t.Fatal(l.data, changes, pub.Options())
	}
}

func TestAbortBeforeUpdate(t *testing.T) {
	var changes int
	e, l, p := updateReceiver(t, &changes)
	g, err := p.OpenSubgroup(group)
	if err != nil {
		t.Fatal(err)
	}
	results := 0
	if err := g.Send(0, payload, func(n int, err error) {
		results++
		if n != len(payload) || err != nil {
			t.Error(n, err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	e.Step(now)
	e.Step(now)
	if results != 1 {
		t.Fatal("expected a completed payload before abort")
	}
	l.data = nil
	if err := p.Abort(0x12, "invalid track"); err != nil {
		t.Fatal(err)
	}
	// The update changes PUBLISH_DONE while the stream reset awaits its turn.
	e.Input(8, priorityUpdate(2))
	for range 5 {
		e.Step(now)
	}
	want := append(wire.AppendFailure(wire.Failure{Code: 10}), wire.AppendResult(nil, wire.PublishDone, 8, 1, "")...)
	if !bytes.Equal(l.data, want) || changes != 0 {
		t.Errorf("control %x, want %x, changes %d", l.data, want, changes)
	}
	if l.resets != 1 || l.code != 0x12 || results != 1 {
		t.Fatalf("resets %d, code %#x, results %d", l.resets, l.code, results)
	}
}

func TestFinishWithDeferredUpdate(t *testing.T) {
	for _, tc := range []struct {
		name        string
		kind, reply uint64
	}{
		{"subscription", wire.Subscribe, wire.SubscribeOK},
		{"watch", wire.SubscribeTracks, wire.RequestOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, when := range []string{"coalesced", "separate", "authorization"} {
				var onUpdate func() error
				accepted := func(finish func() error, err error) {
					t.Helper()
					if err != nil {
						t.Fatal(err)
					}
					if when == "authorization" {
						onUpdate = finish
					} else if err := finish(); err != nil {
						t.Fatal(err)
					}
				}
				e, l, _ := engine(t, true, zmoq.Handler{
					Authorize: func(zmoq.Session, zmoq.Track, []zmoq.Token) bool {
						if onUpdate != nil {
							if err := onUpdate(); err != nil {
								t.Fatal(err)
							}
						}
						return true
					},
					OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) {
						p, err := o.Accept()
						accepted(p.Finish, err)
					},
					OnWatch: func(o zmoq.Offer, _ zmoq.WatchKind, _ []string) {
						w, err := o.AcceptWatch()
						accepted(w.Finish, err)
					},
					OnChange:      func(zmoq.Publication, zmoq.Options) { t.Fatal("late change") },
					OnWatchUpdate: func(zmoq.Watch, []string) { t.Fatal("late watch change") },
				})
				now := time.Now()
				e.Remote(8, false)
				req := wire.AppendMessage(nil, tc.kind, wire.Message{Track: track, Params: wire.Params{Priority: 128}})
				update := wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{ID: 2, Present: wire.Pause, Params: wire.Params{Priority: 128, Paused: true}})
				if when == "coalesced" {
					e.Input(8, append(req, update...))
				} else {
					e.Input(8, req)
					e.Step(now)
					e.Input(8, update)
				}
				e.End(8, nil)
				for range 8 {
					e.Step(now)
				}
				kind, _, n, c := wire.Frame(l.data)
				want := wire.AppendFailure(wire.Failure{Code: 10})
				if tc.kind == wire.Subscribe {
					want = append(want, wire.AppendResult(nil, wire.PublishDone, 8, 0, "")...)
				}
				if c != 0 || kind != tc.reply || !bytes.Equal(l.data[n:], want) || l.stops != 0 || l.resets != 0 {
					t.Fatal(when, l.data, l.code, l.stops, l.resets)
				}
			}
		})
	}
}

func TestIncomingUpdateLimit(t *testing.T) {
	for _, state := range []string{"coalesced", "queued", "partial", "pending", "rejected"} {
		t.Run(state, func(t *testing.T) {
			changes, want := 0, 1
			e, l, pub := updateReceiver(t, &changes)
			switch state {
			case "coalesced":
				e.Input(8, append(priorityUpdate(2), priorityUpdate(4)...))
			case "queued":
				if err := pub.Notify(); err != nil {
					t.Fatal(err)
				}
				e.Input(8, priorityUpdate(2))
				e.Step(time.Now()) // Only the notification has been sent.
			case "partial":
				l.cap = len(l.data) + 1
				e.Input(8, priorityUpdate(2))
				e.Step(time.Now())
				e.Writable(8)
			case "pending":
				l.async = true
				e.Input(8, priorityUpdate(2))
				e.Step(time.Now())
				if len(l.pending) == 0 {
					t.Fatal("missing response loan")
				}
			case "rejected":
				// This publisher has no fill handler. REQUEST_ERROR also
				// consumes the slot until its last byte is accepted.
				want = 0
				params := wire.Params{Priority: 128, Fill: &wire.Params{Priority: 128}}
				e.Input(8, wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{ID: 2, Params: params}))
			}
			if state != "coalesced" {
				e.Input(8, priorityUpdate(4))
			}
			if l.pending != nil {
				e.Written(8, len(l.pending), nil)
			}
			e.Step(time.Now())
			if l.code != 0x1b || changes != want {
				t.Fatalf("session code %#x, changes %d", l.code, changes)
			}
		})
	}
}

func TestUpdatePositionWait(t *testing.T) {
	for _, outcome := range []string{"ready", "denied", "timeout", "finish", "cancel", "second update"} {
		t.Run(outcome, func(t *testing.T) {
			var p zmoq.Publication
			var calls, changes int
			e, l, _ := engine(t, true, zmoq.Handler{
				OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) {
					var err error
					p, err = o.AcceptAt(zmoq.Location{Group: 1})
					if err != nil {
						t.Fatal(err)
					}
				},
				UpdatePosition: func(pub zmoq.Publication, filter zmoq.Filter) (zmoq.Location, bool, error) {
					calls++
					if pub != p || pub.Options().Priority != 128 {
						t.Fatal("uncommitted update changed the publication")
					}
					if filter != (zmoq.Filter{Mode: zmoq.From, Start: zmoq.Location{Group: 1, Object: 1}}) {
						t.Fatal("priority update moved the live start", filter)
					}
					if calls <= 2 {
						return zmoq.Location{}, false, iox.ErrWouldBlock
					}
					if outcome == "denied" {
						return zmoq.Location{}, false, zmoq.ErrDenied
					}
					return zmoq.Location{}, false, nil
				},
				OnChange: func(_ zmoq.Publication, o zmoq.Options) {
					changes++
					if o.Priority != 99 || outcome != "ready" {
						t.Fatal("unexpected change", o.Priority)
					}
				},
			})
			now := time.Now()
			e.Remote(8, false)
			// The update arrives before the offer is accepted.
			req := wire.AppendSubscribe(nil, 0, track, wire.Params{Priority: 128, Filter: wire.Filter{Mode: zmoq.Next}})
			e.Input(8, append(req, priorityUpdate(2)...))
			e.Step(now)
			e.Step(now)
			l.data = nil
			ready, deadline, _ := e.Step(now)
			if ready || deadline.IsZero() || calls != 1 || p.ResumeUpdate() != nil {
				t.Fatal("missing position wait", ready, deadline, calls)
			}
			ready, retry, _ := e.Step(now)
			if ready || !retry.Equal(deadline) || calls != 2 || len(l.data) != 0 {
				t.Fatal("retry moved deadline or emitted reply", ready, retry, calls, l.data)
			}
			var failure uint64
			switch outcome {
			case "ready", "denied":
				if err := p.ResumeUpdate(); err != nil {
					t.Fatal(err)
				}
				if outcome == "denied" {
					failure = 1
				}
			case "timeout":
				now, failure = deadline, 2
			case "finish":
				if err := p.Finish(); err != nil {
					t.Fatal(err)
				}
				failure = 10
			case "cancel":
				e.Stopped(8, zmoq.ErrCanceled)
			case "second update":
				e.Input(8, priorityUpdate(4))
			}
			for range 5 {
				e.Step(now)
			}
			if p.ResumeUpdate() == nil {
				t.Fatal("settled wait resumed")
			}
			switch {
			case failure != 0:
				want := append(wire.AppendFailure(wire.Failure{Code: failure}), wire.AppendResult(nil, wire.PublishDone, 8, 0, "")...)
				if !bytes.Equal(l.data, want) {
					t.Fatalf("failure %x, want %x", l.data, want)
				}
			case outcome == "ready":
				if changes != 1 || !bytes.Equal(l.data, []byte{7, 1, 0}) {
					t.Fatal(changes, l.data)
				}
			case outcome == "second update":
				if l.code != uint64(wire.TooManyUpdates) {
					t.Fatal(l.code)
				}
			case len(l.data) != 0 || calls != 2:
				t.Fatal("late decision", l.data, calls)
			}
		})
	}
}

func TestLiveStatusPosition(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   uint64
		datagram bool
	}{
		{"end group", 3, false},
		{"end track", 4, false},
		{"empty", 0, false},
		{"end group datagram", 3, true},
		{"end track datagram", 4, true},
		{"empty datagram", 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, out, pub := updateReceiver(t, new(int))
			var got zmoq.Object
			dst, in, session := engine(t, false, zmoq.Handler{
				OnDatagram: func(_ zmoq.Subscription, o zmoq.Object, _ []byte) { got = o },
				OnObject:   func(_ zmoq.Delivery, o zmoq.Object) { got = o },
			})
			in.bidi = 8
			sub, err := session.Subscribe(track)
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			dst.Step(now)
			dst.Input(8, out.data)
			out.data = nil
			// A sparse group need not have an object just before the status.
			g := zmoq.Group{ID: 7, Priority: 128, First: true}
			if tc.datagram {
				if err := pub.DatagramObject(g, 5, tc.status, nil, nil); err != nil {
					t.Fatal(err)
				}
				dst.Datagram(out.data)
			} else {
				w, err := pub.OpenSubgroup(g)
				if err != nil {
					t.Fatal(err)
				}
				if err := w.SendStatus(5, tc.status, nil, func(_ int, err error) {
					if err != nil {
						t.Error(err)
					}
				}); err != nil {
					t.Fatal(err)
				}
				src.Step(now)
				dst.Remote(7, true)
				dst.Input(7, out.data)
			}
			if got.ID != 5 || got.Status != tc.status {
				t.Fatalf("delivery %+v", got)
			}
			want := wire.Location{Group: 7}
			if tc.status == 0 {
				want.Object = 5
			}
			if at, ok := sub.Largest(); !ok || at != want {
				t.Errorf("received %v (%t), want %v", at, ok, want)
			}
			out.data = nil
			if err := pub.Notify(); err != nil {
				t.Fatal(err)
			}
			src.Step(now)
			k, b, _, c := wire.Frame(out.data)
			notify, code := wire.ParseMessage(k, 0, b)
			if c != 0 || k != wire.StateNotify || code != 0 || notify.Params.Largest == nil || *notify.Params.Largest != want {
				t.Fatalf("notification %x, want %v", out.data, want)
			}
		})
	}
}

func TestNotifyLocationFilter(t *testing.T) {
	last := zmoq.Location{Group: 7, Object: 4}
	maximum := zmoq.Location{Group: ^uint64(0), Object: ^uint64(0)}
	for _, tc := range []struct {
		name string
		mode byte
		last zmoq.Location
	}{
		{"next object", zmoq.Next, last},
		{"next group", zmoq.Relative, last},
		{"empty at maximum", zmoq.Next, maximum},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var pub zmoq.Publication
			src, out, _ := engine(t, true, zmoq.Handler{
				OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) {
					var err error
					pub, err = o.AcceptAt(tc.last)
					if err != nil {
						t.Fatal(err)
					}
				},
			})
			var notified, delivered zmoq.Subscription
			dst, in, s := engine(t, false, zmoq.Handler{
				OnState: func(sub zmoq.Subscription, opts zmoq.Options, info zmoq.Info) {
					notified = sub
					want, ok := pub.LocationFilter()
					if !ok || info.Largest == nil || opts.Filter.Absolute(info.Largest) != want {
						t.Errorf("reported filter %v at %v, want %v", opts.Filter, info.Largest, want)
					}
					if !opts.Ascending || opts.Descending {
						t.Error("lost ascending order")
					}
				},
				OnDatagram: func(sub zmoq.Subscription, _ zmoq.Object, _ []byte) { delivered = sub },
			})
			now := time.Now()
			in.bidi = 8 // Capture both directions of the request.
			sub, err := s.SubscribeWith(track, zmoq.Options{Ascending: true, Filter: zmoq.Filter{Mode: tc.mode}})
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := sub.LocationFilter(); ok {
				t.Fatal("unaccepted subscription has a committed interval")
			}
			dst.Step(now)
			src.Remote(8, false)
			src.Input(8, in.data)
			src.Step(now)
			src.Step(now)
			dst.Input(8, out.data)
			out.data = nil

			// A shared alias requires the receiver to select by filter.
			other := zmoq.Filter{Mode: zmoq.ThroughGroup, End: zmoq.Location{Group: 6}}
			if _, err := s.SubscribeWith(track, zmoq.Options{Filter: other}); err != nil {
				t.Fatal(err)
			}
			dst.Step(now)
			dst.Input(12, wire.AppendOK(nil, 0, nil))
			if tc.last != maximum {
				if err := pub.Datagram(zmoq.Group{ID: 8, Priority: 128}, 0, payload); err != nil {
					t.Fatal(err)
				}
			}
			datagram := out.data
			out.data = nil
			if err := pub.Notify(); err != nil {
				t.Fatal(err)
			}
			src.Step(now)
			dst.Input(8, out.data)
			if notified != sub {
				t.Fatal("missing state notification")
			}
			if tc.last != maximum {
				dst.Datagram(datagram)
				if delivered != sub {
					t.Fatal("notification excluded the delayed datagram")
				}
			}
			want := zmoq.Filter{Mode: tc.mode}.Absolute(&tc.last)
			if got, ok := sub.LocationFilter(); !ok || got != want {
				t.Fatalf("subscription interval %v, want %v", got, want)
			}
			if err := sub.Cancel(); err != nil {
				t.Fatal(err)
			}
			if _, ok := sub.LocationFilter(); ok {
				t.Fatal("canceled subscription still has an interval")
			}
		})
	}
}

func TestNotifyCapacity(t *testing.T) {
	hints := 0
	e, _, pub := subscribe(t, zmoq.Handler{OnCapacity: func(zmoq.Session) { hints++ }}, wire.Params{}, zmoq.Info{}, testLimits)
	// One active frame and 62 queued notifications leave room for replies.
	for range 63 {
		if err := pub.Notify(); err != nil {
			t.Fatal(err)
		}
	}
	n := testing.AllocsPerRun(100, func() {
		if err := pub.Notify(); err != iox.ErrWouldBlock {
			t.Fatalf("full queue returned %v", err)
		}
	})
	if n != 0 {
		t.Fatalf("blocked notification allocated %v times", n)
	}
	hints = 0
	e.Step(time.Now())
	if hints != 1 {
		t.Fatalf("got %d capacity hints, want 1", hints)
	}
	if err := pub.Notify(); err != nil {
		t.Fatal(err)
	}
}

func TestUpdateReplyAllocations(t *testing.T) {
	last := wire.Location{Group: ^uint64(0), Object: ^uint64(0)}
	e, l, _ := engine(t, true, zmoq.Handler{
		OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) {
			if _, err := o.AcceptAt(last); err != nil {
				t.Fatal(err)
			}
		},
	})
	now := time.Now()
	e.Remote(8, false)
	e.Input(8, wire.AppendSubscribe(nil, 0, track, wire.Params{Priority: 128}))
	e.Step(now)
	e.Step(now)

	// Both coordinates require the maximum vi64 width.
	want := wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128, Largest: &last}})
	var buf [32]byte
	msg := wire.Message{Params: wire.Params{Priority: 128}, Present: wire.Pause}
	n := testing.AllocsPerRun(100, func() {
		l.data = l.data[:0]
		msg.ID += 2
		msg.Params.Paused = !msg.Params.Paused
		e.Input(8, wire.AppendMessage(buf[:0], wire.RequestUpdate, msg))
		e.Step(now)
		if !bytes.Equal(l.data, want) {
			t.Fatalf("reply %x, want %x", l.data, want)
		}
	})
	if n != 0 {
		t.Fatalf("steady update allocations %v", n)
	}
}

func TestIncomingUpdateCredit(t *testing.T) {
	changes := 0
	e, l, pub := updateReceiver(t, &changes)
	l.async = true
	e.Input(8, priorityUpdate(2))
	e.Step(time.Now())
	if len(l.pending) == 0 {
		t.Fatal("missing response loan")
	}
	loan := bytes.Clone(l.pending)
	// A separate request has its own credit while stream 8 is blocked.
	e.Remote(0, false)
	e.Input(0, wire.AppendSubscribe(nil, 4, track, wire.Params{Priority: 128}))
	e.Input(0, priorityUpdate(6))
	e.End(0, nil) // The requester may finish while we still owe its answer.
	e.Step(time.Now())
	e.Step(time.Now())
	if err := pub.Notify(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(l.pending, loan) {
		t.Fatalf("outstanding reply changed from %x to %x", loan, l.pending)
	}
	// Completion restores credit even before the next owner turn and
	// while the notification queued after the response is outstanding.
	e.Written(8, len(l.pending), nil)
	e.Input(8, priorityUpdate(8))
	l.async = false
	start := len(l.data)
	for range 3 {
		e.Step(time.Now())
	}
	data := l.data[start:]
	for _, want := range []uint64{wire.StateNotify, wire.RequestOK} {
		kind, _, n, c := wire.Frame(data)
		if c != 0 || kind != want {
			t.Fatalf("got %d (%d), want %d", kind, c, want)
		}
		data = data[n:]
	}
	e.Input(8, priorityUpdate(10))
	e.Step(time.Now())
	if l.code != 0 || changes != 4 {
		t.Fatalf("session code %#x, changes %d", l.code, changes)
	}
}

func TestUpdateDuringAcceptance(t *testing.T) {
	var offer zmoq.Offer
	changes := 0
	e, l, _ := engine(t, true, zmoq.Handler{
		OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) { offer = o },
		OnChange:    func(zmoq.Publication, zmoq.Options) { changes++ },
	})
	e.Remote(0, false)
	e.Input(0, wire.AppendSubscribe(nil, 0, track, wire.Params{Priority: 128}))
	e.Step(time.Now())
	e.Input(0, priorityUpdate(2))
	if _, err := offer.Accept(); err != nil {
		t.Fatal(err)
	}
	// The first update is deferred until the next owner turn.
	e.Input(0, priorityUpdate(4))
	e.Step(time.Now())
	if l.code != 0x1b || changes != 0 {
		t.Fatalf("session code %#x, changes %d", l.code, changes)
	}
}

func TestWatchUpdateDecision(t *testing.T) {
	for _, outcome := range []string{"accepted", "rejected", "missing FIN", "missing response"} {
		t.Run(outcome, func(t *testing.T) {
			var changes, hints, ends int
			var result error
			e, l, s := engine(t, false, zmoq.Handler{
				OnWatchUpdate: func(w zmoq.Watch, ns []string) {
					changes++
					if len(ns) != 1 || ns[0] != "new" || w.Track().Namespace[0] != "new" {
						t.Error("uncommitted prefix", ns, w.Track())
					}
				},
				OnCapacity: func(zmoq.Session) { hints++ },
				OnWatchEnd: func(_ zmoq.Watch, err error) {
					ends++
					result = err
				},
			})
			w, err := s.SubscribeNamespace([]string{"old"})
			if err != nil {
				t.Fatal(err)
			}
			e.Step(time.Now())
			e.Input(0, []byte{7, 1, 0}) // REQUEST_OK
			if err := w.SetPrefix([]string{"new"}); err != nil {
				t.Fatal(err)
			}
			if outcome != "missing FIN" && w.SetPrefix(nil) != iox.ErrWouldBlock {
				t.Fatal("admitted a second update")
			}
			e.Step(time.Now())
			if outcome == "accepted" {
				e.Input(0, []byte{7, 1, 0})
				e.Step(time.Now())
				if changes != 1 || hints != 1 || ends != 0 || w.SetPrefix(nil) != nil {
					t.Fatal(changes, hints, ends)
				}
				return
			}
			if outcome == "missing response" {
				e.End(0, nil)
				for range 3 {
					e.Step(time.Now())
				}
				if changes != 0 || hints != 0 || ends != 1 || result != zmoq.ErrState {
					t.Fatal(changes, hints, ends, result)
				}
				return
			}
			wakes := l.wakes
			e.Input(0, wire.AppendFailure(wire.Failure{Code: 1}))
			if l.wakes == wakes {
				t.Error("owner was not woken to close the watch")
			}
			e.Step(time.Now())
			ready, due, _ := e.Step(time.Now())
			if ready || due.IsZero() || changes != 0 || hints != 0 || ends != 0 || w.Track().Namespace[0] != "old" {
				t.Error(ready, due, changes, hints, ends, w.Track())
			}
			if outcome == "rejected" {
				e.End(0, nil)
				e.Step(time.Now())
				checkFailure(t, result, "request", 1)
			} else {
				e.Step(due)
				if result != zmoq.ErrTimeout {
					t.Error(result)
				}
			}
			if ends != 1 || w.SetPrefix(nil) != zmoq.ErrClosed {
				t.Fatal("watch not retired", ends)
			}
		})
	}
}

func TestCancelDuringPrefixUpdate(t *testing.T) {
	var removed, updates, ends, hints int
	e, _, s := engine(t, false, zmoq.Handler{
		OnNamespace: func(w zmoq.Watch, _ []string, add bool) {
			if !add {
				removed++
				if err := w.Cancel(); err != nil {
					t.Error(err)
				}
			}
		},
		OnWatchUpdate: func(zmoq.Watch, []string) { updates++ },
		OnCapacity:    func(zmoq.Session) { hints++ },
		OnWatchEnd: func(_ zmoq.Watch, err error) {
			ends++
			if err != zmoq.ErrCanceled {
				t.Error(err)
			}
		},
	})
	w, err := s.SubscribeNamespace([]string{"a"})
	if err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Input(0, []byte{7, 1, 0, 8, 4, 1, 1, 'b', 0, 8, 4, 1, 1, 'c', 0})
	if w.SetPrefix([]string{"z"}) != nil || w.SetPrefix(nil) != iox.ErrWouldBlock {
		t.Fatal("expected one outstanding prefix change")
	}
	e.Step(time.Now())
	e.Input(0, []byte{7, 1, 0})
	e.Step(time.Now())
	if removed != 1 || updates != 0 || hints != 0 || ends != 1 {
		t.Fatal(removed, updates, hints, ends)
	}
}

func TestPublisherRangeFilters(t *testing.T) {
	for _, tc := range []struct {
		name   string
		filter wire.RangeFilter
	}{
		{"subgroup", wire.RangeFilter{Kind: zmoq.FilterSubgroup, Ranges: []wire.Range{{}}}},
		{"object", wire.RangeFilter{Kind: zmoq.FilterObject, Ranges: []wire.Range{{}}}},
		{"priority", wire.RangeFilter{Kind: zmoq.FilterPriority, Ranges: []wire.Range{{}}}},
		{"property", wire.RangeFilter{Kind: zmoq.FilterObjectProperty, Property: 2, Ranges: []wire.Range{{}}}},
		{"remove", wire.RangeFilter{Kind: zmoq.FilterObject}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, l, _ := engine(t, true, zmoq.Handler{
				OnPublish: func(o zmoq.Offer, _ zmoq.Track, _ zmoq.Info) {
					if _, err := o.AcceptPublish(); err != nil {
						t.Fatal(err)
					}
				},
				OnChange: func(zmoq.Publication, zmoq.Options) { t.Fatal("publisher callback") },
				OnState:  func(zmoq.Subscription, zmoq.Options, zmoq.Info) { t.Fatal("applied forbidden filter") },
			})
			now := time.Now()
			e.Remote(8, false)
			e.Input(8, wire.AppendMessage(nil, wire.Publish, wire.Message{Track: track, Params: wire.Params{Priority: 128}}))
			// Exercise removal while the offer is still awaiting acceptance.
			if len(tc.filter.Ranges) != 0 {
				e.Step(now)
				e.Step(now)
				l.data = nil
			}
			p := wire.Params{Priority: 128, Filters: &wire.Filters{tc.filter}}
			for _, b := range wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{ID: 2, Params: p}) {
				e.Input(8, []byte{b})
			}
			e.Step(now)
			if l.code != uint64(wire.RoleViolation) || len(l.data) != 0 {
				t.Fatalf("session code %#x, reply %x", l.code, l.data)
			}
		})
	}
}

func TestSubscriberRangeFilterOnPublish(t *testing.T) {
	var changed zmoq.Publication
	e, l, s := engine(t, true, zmoq.Handler{
		OnChange: func(p zmoq.Publication, _ zmoq.Options) { changed = p },
		OnState:  func(zmoq.Subscription, zmoq.Options, zmoq.Info) { t.Fatal("subscriber callback") },
	})
	pub, err := s.Publish(track, zmoq.Info{}, zmoq.Options{Priority: 128})
	if err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Input(1, []byte{7, 1, 0})
	e.Input(1, []byte{2, 7, 0, 1, zmoq.FilterObject, 3, 0, 0, 0}) // Only object 0.
	e.Step(time.Now())
	if l.code != 0 || changed != pub || !pub.Matches(zmoq.Object{}) || pub.Matches(zmoq.Object{ID: 1}) {
		t.Fatal("subscriber filter not applied", l.code, pub.Options())
	}
}

func TestUpdateBehindPublishOK(t *testing.T) {
	var sub zmoq.Subscription
	var hints, states, updates int
	last := wire.Location{Group: 7}
	e, _, _ := engine(t, true, zmoq.Handler{
		OnPublish: func(o zmoq.Offer, _ zmoq.Track, _ zmoq.Info) {
			var err error
			sub, err = o.AcceptPublish()
			if err != nil || sub.Pause() != nil || sub.Resume() != iox.ErrWouldBlock {
				t.Fatal("expected one update behind PUBLISH_OK", err)
			}
		},
		OnChange: func(zmoq.Publication, zmoq.Options) { t.Fatal("subscriber received OnChange") },
		OnState: func(s zmoq.Subscription, o zmoq.Options, i zmoq.Info) {
			states++
			if s != sub || o.Priority != 99 || o.Paused || i.Largest == nil || *i.Largest != last {
				t.Fatal("wrong publisher state", o, i)
			}
		},
		OnUpdated: func(s zmoq.Subscription, _ zmoq.Info, err error) {
			updates++
			if s != sub || err != nil || !s.Options().Paused || s.Options().Priority != 99 {
				t.Fatal("lost update", s.Options(), err)
			}
		},
		OnCapacity: func(zmoq.Session) { hints++ },
	})
	e.Remote(0, false)
	e.Input(0, wire.AppendMessage(nil, wire.Publish, wire.Message{Track: track, Alias: 7, Params: wire.Params{Priority: 128, Largest: &last}}))
	// A deferred publisher update crosses our pause on the same stream.
	e.Input(0, priorityUpdate(2))
	for range 4 {
		e.Step(time.Now())
	}
	if states != 1 || updates != 0 || hints != 0 || sub.Resume() != iox.ErrWouldBlock {
		t.Fatal("publisher update settled a pending pause", states, updates, hints)
	}
	e.Input(0, []byte{7, 1, 0})
	e.Step(time.Now())
	if states != 1 || updates != 1 || hints != 1 {
		t.Fatal("callbacks after acceptance", states, updates, hints)
	}
}

func TestCancelDuringDeferredUpdate(t *testing.T) {
	for _, closeSession := range []bool{false, true} {
		var updates, ends int
		var outcome error
		e, l, _ := engine(t, true, zmoq.Handler{
			OnPublish: func(o zmoq.Offer, _ zmoq.Track, _ zmoq.Info) {
				if _, err := o.AcceptPublish(); err != nil {
					t.Fatal(err)
				}
			},
			OnState: func(s zmoq.Subscription, _ zmoq.Options, _ zmoq.Info) {
				updates++
				var err error
				if closeSession {
					err = s.Session().Close()
				} else {
					err = s.Cancel()
				}
				if err != nil {
					t.Fatal(err)
				}
			},
			OnDone: func(_ zmoq.Subscription, err error) {
				ends++
				outcome = err
			},
		})
		e.Remote(8, false)
		e.Input(8, wire.AppendMessage(nil, wire.Publish, wire.Message{Track: track, Alias: 7, Params: wire.Params{Priority: 128}}))
		e.Input(8, priorityUpdate(2))
		for range 4 {
			e.Step(time.Now())
		}
		want := zmoq.ErrCanceled
		if closeSession {
			want = zmoq.ErrClosed
		}
		if updates != 1 || ends != 1 || outcome != want || len(l.data) != 0 {
			t.Errorf("close session %t: updates %d, ends %d (%v), reply %x", closeSession, updates, ends, outcome, l.data)
		}
	}
}

func TestRejectedLiveUpdate(t *testing.T) {
	var updates, hints, ends int
	e, _, s := engine(t, false, zmoq.Handler{
		OnUpdated: func(sub zmoq.Subscription, _ zmoq.Info, err error) {
			updates++
			checkFailure(t, err, "request", 1)
			if sub.Options().Paused || sub.Resume() != zmoq.ErrState {
				t.Error("rejected pause changed state or allowed a retry")
			}
		},
		OnCapacity: func(zmoq.Session) { hints++ },
		OnDone: func(_ zmoq.Subscription, err error) {
			ends++
			checkFailure(t, err, "publication", 8)
		},
	})
	sub, err := s.Subscribe(track)
	if err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Input(0, []byte{4, 2, 7, 0}) // SUBSCRIBE_OK
	if sub.Pause() != nil || sub.Resume() != iox.ErrWouldBlock {
		t.Fatal("expected one outstanding update")
	}
	e.Step(time.Now())
	e.Input(0, wire.AppendFailure(wire.Failure{Code: 1}))
	ready, due, _ := e.Step(time.Now())
	if ready || due.IsZero() || hints != 0 || updates != 1 || ends != 0 {
		t.Error(ready, due, hints, updates, ends)
	}
	e.Input(0, wire.AppendResult(nil, wire.PublishDone, 8, 0, ""))
	e.End(0, nil)
	for range 3 {
		e.Step(time.Now())
	}
	if ends != 1 || sub.Pause() != zmoq.ErrClosed {
		t.Fatal(ends)
	}
}

func TestRejectedPublisherUpdate(t *testing.T) {
	for _, tc := range []struct {
		name       string
		streams    uint64
		dataFirst  bool
		finPending bool
		missingEnd bool
	}{
		{name: "PUBLISH_DONE first", streams: 1},
		{name: "subgroup FIN first", streams: 1, dataFirst: true},
		{name: "local FIN pending", finPending: true},
		{name: "missing PUBLISH_DONE", missingEnd: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sub zmoq.Subscription
			var decisions, ends int
			var outcome error
			h := zmoq.Handler{
				Authorize: func(zmoq.Session, zmoq.Track, []zmoq.Token) bool {
					decisions++
					return decisions == 1
				},
				OnPublish: func(o zmoq.Offer, _ zmoq.Track, _ zmoq.Info) {
					var err error
					sub, err = o.AcceptPublish()
					if err != nil {
						t.Fatal(err)
					}
				},
				OnDone:  func(_ zmoq.Subscription, err error) { ends++; outcome = err },
				OnClose: func(_ zmoq.Session, err error) { t.Fatal("session closed", err) },
			}
			l := &controlLoan{}
			l.uni = 3
			e, err := core.New(core.Opening{Server: true, WebTransport: true}, zmoq.Config{Handler: h, Limits: testLimits}, l)
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			e.Step(now)
			e.Written(3, len(l.pending), nil)
			e.Remote(2, true)
			e.Input(2, wire.AppendSetup(nil, "", ""))
			e.Remote(0, false)
			e.Input(0, wire.AppendMessage(nil, wire.Publish, wire.Message{Track: track, Alias: 7, Params: wire.Params{Priority: 128}}))
			e.Step(now)
			e.Step(now)
			e.Written(0, len(l.pending), nil) // PUBLISH_OK
			if tc.streams != 0 {
				e.Remote(6, true)
				e.Input(6, []byte{0x50, 7, 1, 128, 0, 1, 'a'})
			}
			e.Input(0, priorityUpdate(2))
			e.Step(now)
			if !bytes.Equal(l.pending, wire.AppendFailure(wire.Failure{Code: 1})) || sub.Pause() != zmoq.ErrState {
				t.Fatalf("expected rejection and closed update admission, got %x", l.pending)
			}
			e.Written(0, len(l.pending), nil)
			e.Step(now) // Submit our FIN.
			if tc.finPending {
				// The rejection has been sent. No reply can follow our FIN.
				e.Input(0, priorityUpdate(4))
				if decisions != 2 {
					t.Fatal("dispatched another update after rejection", decisions)
				}
			} else {
				e.Written(0, 0, nil)
			}
			if tc.dataFirst {
				e.End(6, nil)
			}
			ready, due, _ := e.Step(now)
			if ready || due.IsZero() || ends != 0 {
				t.Fatal("expected a bounded wait for PUBLISH_DONE", ready, due, ends)
			}
			if tc.missingEnd {
				e.Step(due)
				if ends != 1 || outcome != zmoq.ErrTimeout {
					t.Fatal(ends, outcome)
				}
				return
			}
			e.Input(0, wire.AppendResult(nil, wire.PublishDone, 8, tc.streams, ""))
			e.End(0, nil)
			e.Step(now)
			if tc.finPending || tc.streams != 0 && !tc.dataFirst {
				if ends != 0 {
					t.Fatal("retired before FIN", outcome)
				}
				if tc.finPending {
					e.Written(0, 0, nil)
				} else {
					e.End(6, nil)
				}
				e.Step(now)
			}
			if ends != 1 || sub.Cancel() != zmoq.ErrClosed {
				t.Fatal("terminal callbacks", ends)
			}
			checkFailure(t, outcome, "publication", 8)
		})
	}
}

func TestUpdateResponseFIN(t *testing.T) {
	for _, tc := range []struct {
		name                string
		kind, code          uint64
		dataFirst, answered bool
	}{
		{name: "subscribe", kind: wire.Subscribe, code: 2},
		{name: "publish", kind: wire.Publish, code: 2},
		{name: "fetch", kind: wire.Fetch},
		{name: "fetch data first", kind: wire.Fetch, dataFirst: true},
		{name: "answered after data", kind: wire.Fetch, dataFirst: true, answered: true},
		{name: "publication error during write wait", kind: wire.Subscribe, code: 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sub zmoq.Subscription
			var result error
			var updates, ends int
			e, l, s := engine(t, tc.kind == wire.Publish, zmoq.Handler{
				OnPublish: func(o zmoq.Offer, _ zmoq.Track, _ zmoq.Info) {
					var err error
					sub, err = o.AcceptPublish()
					if err != nil {
						t.Fatal(err)
					}
				},
				OnUpdated: func(_ zmoq.Subscription, _ zmoq.Info, err error) {
					updates++
					if err != nil {
						t.Error(err)
					}
				},
				OnDone: func(_ zmoq.Subscription, err error) {
					ends++
					result = err
				},
			})
			const id = 8
			l.bidi = id
			var err error
			switch tc.kind {
			case wire.Publish:
				e.Remote(id, false)
				e.Input(id, wire.AppendMessage(nil, wire.Publish, wire.Message{Track: track, Params: wire.Params{Priority: 128}}))
				e.Step(time.Now())
				e.Step(time.Now())
			case wire.Fetch:
				sub, err = s.Fetch(track, zmoq.Options{Priority: 128})
				e.Step(time.Now())
				e.Input(id, []byte{7, 1, 0})
			case wire.Subscribe:
				sub, err = s.Subscribe(track)
				e.Step(time.Now())
				e.Input(id, []byte{4, 2, 7, 0})
			}
			if err != nil {
				t.Fatal(err)
			}
			if tc.code == 8 {
				l.cap = len(l.data) // The error must not wait for update credit.
			}
			if err := sub.Update(zmoq.Update{Priority: new(byte(1))}); err != nil {
				t.Fatal(err)
			}
			e.Step(time.Now())
			if tc.kind == wire.Fetch {
				e.Remote(7, true)
				e.Input(7, []byte{5, 0})
				if tc.dataFirst {
					e.End(7, nil)
				}
				if tc.answered {
					e.Input(id, []byte{7, 1, 0})
				}
			} else {
				e.Input(id, wire.AppendResult(nil, wire.PublishDone, tc.code, 0, ""))
			}
			e.End(id, nil)
			if tc.kind == wire.Fetch && !tc.dataFirst {
				e.End(7, nil)
			}
			for range 3 {
				e.Step(time.Now())
			}
			if ends != 1 || sub.Cancel() != zmoq.ErrClosed {
				t.Fatal("terminal callbacks", ends)
			}
			if tc.answered {
				if updates != 1 || result != nil {
					t.Fatal(updates, result)
				}
				return
			}
			if updates != 0 {
				t.Fatal("update without a decision")
			}
			if tc.code == 8 {
				checkFailure(t, result, "publication", tc.code)
			} else if result != zmoq.ErrState {
				t.Fatalf("missing update response, got %v", result)
			}
		})
	}
}

func TestFetchUpdateAfterFIN(t *testing.T) {
	e, _, s := engine(t, false, zmoq.Handler{})
	sub, err := s.Fetch(track, zmoq.Options{Priority: 128})
	if err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Input(0, []byte{7, 1, 0})
	e.End(0, nil)
	if err := sub.Update(zmoq.Update{Priority: new(byte(1))}); err != zmoq.ErrState {
		t.Fatal("no response possible after FIN", err)
	}
}

func TestFetchUpdateDrain(t *testing.T) {
	var done error
	e, _, s := engine(t, false, zmoq.Handler{
		OnDone: func(_ zmoq.Subscription, err error) { done = err },
	})
	sub, err := s.Fetch(track, zmoq.Options{Priority: 128})
	if err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Input(0, []byte{7, 1, 0})
	if err := sub.Update(zmoq.Update{Priority: new(byte(1))}); err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Input(0, wire.AppendFailure(wire.Failure{Code: 1}))
	_, due, _ := e.Step(time.Now())
	// A late FETCH header must not cancel or extend the rejection deadline.
	e.End(0, nil)
	e.Remote(7, true)
	e.Input(7, []byte{5, 0})
	if ready, next, _ := e.Step(time.Now()); ready || due.IsZero() || next != due || done != nil {
		t.Fatal(ready, due, next, done)
	}
	e.Step(due)
	if done != zmoq.ErrTimeout {
		t.Fatal(done)
	}
}

func pendingFetchUpdate(t *testing.T, h zmoq.Handler) *core.Engine {
	t.Helper()
	e, _, s := engine(t, false, h)
	sub, err := s.Fetch(track, zmoq.Options{Priority: 128})
	if err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Input(0, []byte{7, 1, 0})
	e.Remote(7, true)
	e.Input(7, []byte{5, 0})
	if err := sub.Update(zmoq.Update{Priority: new(byte(1))}); err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	return e
}

func TestRejectedFetchUpdate(t *testing.T) {
	for _, tc := range []struct {
		dataFirst bool
		dataErr   error
	}{{true, nil}, {false, nil}, {true, zmoq.ErrCanceled}, {false, zmoq.ErrCanceled}} {
		var update, done error
		var ends int
		e := pendingFetchUpdate(t, zmoq.Handler{
			OnUpdated: func(_ zmoq.Subscription, _ zmoq.Info, err error) { update = err },
			OnDone:    func(_ zmoq.Subscription, err error) { done = err },
			OnFetchEnd: func(_ zmoq.Subscription, id uint64, err error) {
				ends++
				if id != 0 || err != tc.dataErr {
					t.Error(id, err)
				}
			},
		})
		if tc.dataFirst {
			e.End(7, tc.dataErr)
			e.Step(time.Now())
		}
		e.Input(0, wire.AppendFailure(wire.Failure{Code: 1}))
		e.End(0, nil)
		if !tc.dataFirst {
			e.Step(time.Now())
			e.End(7, tc.dataErr)
		}
		for range 3 {
			e.Step(time.Now())
		}
		checkFailure(t, update, "request", 1)
		if done != update || ends != 1 {
			t.Errorf("data first %t (%v), update %v, final %v, data ends %d", tc.dataFirst, tc.dataErr, update, done, ends)
		}
	}
}

func TestFetchResetAwaitingUpdate(t *testing.T) {
	for _, reply := range []bool{true, false} {
		var updates int
		var done error
		e := pendingFetchUpdate(t, zmoq.Handler{
			OnUpdated: func(_ zmoq.Subscription, _ zmoq.Info, err error) {
				updates++
				if err != nil {
					t.Error(err)
				}
			},
			OnDone: func(_ zmoq.Subscription, err error) { done = err },
		})
		e.End(7, zmoq.ErrCanceled)
		now := time.Now()
		_, due, _ := e.Step(now)
		if ready, next, _ := e.Step(now); ready || due.IsZero() || next != due || done != nil {
			t.Fatal(ready, due, next, done)
		}
		if !reply {
			e.Step(due)
			if updates != 0 || done != zmoq.ErrTimeout {
				t.Fatal(updates, done)
			}
			continue
		}
		e.Input(0, []byte{7, 1, 0})
		e.End(0, nil)
		e.Step(now)
		if updates != 1 || done != zmoq.ErrCanceled {
			t.Fatal(updates, done)
		}
	}
}

func TestFetchRejectionWaitsForCredit(t *testing.T) {
	allow := true
	var closed error
	e, l, _ := engine(t, true, zmoq.Handler{
		Authorize: func(zmoq.Session, zmoq.Track, []zmoq.Token) bool { return allow },
		OnFetch: func(o zmoq.Offer, _ zmoq.Track) {
			w, err := o.AcceptFetch(zmoq.Info{Largest: &zmoq.Location{Group: 1}})
			if err != nil {
				t.Fatal(err)
			}
			if err := w.Send(zmoq.Object{Group: group}, payload, func(n int, err error) {
				if n != len(payload) || err != nil {
					t.Error(n, err)
				}
			}); err != nil {
				t.Fatal(err)
			}
		},
		OnFetchClosed: func(_ zmoq.FetchWriter, err error) { closed = err },
	})
	e.Remote(8, false)
	e.Input(8, wire.AppendMessage(nil, wire.Fetch, wire.Message{Track: track, Params: wire.Params{Priority: 128}}))
	now := time.Now()
	for range 4 {
		e.Step(now)
	}
	allow, l.cap, l.data = false, 1, nil
	e.Input(8, priorityUpdate(2))
	for range 3 {
		e.Step(now)
	}
	if len(l.data) != 1 || closed != zmoq.ErrDenied {
		t.Fatal(l.data, closed)
	}
	l.cap = 64
	e.Writable(8)
	for range 3 {
		e.Step(now)
	}
	if !bytes.Equal(l.data, wire.AppendFailure(wire.Failure{Code: 1})) || l.resets != 1 || l.stops != 0 {
		t.Fatalf("reply %x, resets %d, stops %d", l.data, l.resets, l.stops)
	}
}
