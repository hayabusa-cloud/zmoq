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
	"code.hybscloud.com/zmoq/internal/wire"
)

func TestPublishFillReservation(t *testing.T) {
	for _, outcome := range []string{"accept", "reject", "abort", "cancel"} {
		t.Run(outcome, func(t *testing.T) {
			var fills, closed, hints int
			var retired zmoq.FetchWriter
			h := zmoq.Handler{
				OnPublished: func(p zmoq.Publication, err error) {
					if err != nil {
						if outcome == "accept" || outcome == "abort" {
							t.Error(err)
						}
						return
					}
					if _, err := p.OpenSubgroup(group); err != iox.ErrWouldBlock {
						t.Fatal("competing live stream", err)
					}
					if outcome == "abort" {
						if err := p.Abort(3, ""); err != nil {
							t.Fatal(err)
						}
					}
				},
				OnFill: func(_ zmoq.Publication, w zmoq.FetchWriter, f zmoq.Fill) {
					fills++
					retired = w
					if err := w.Finish(); err != nil {
						t.Fatal(err)
					}
				},
				OnFetchClosed: func(_ zmoq.FetchWriter, err error) {
					closed++
					if err != nil {
						t.Error(err)
					}
				},
				OnCapacity: func(zmoq.Session) { hints++ },
			}
			e, l, s := engineWithLimits(t, false, h, zmoq.Limits{Requests: 2, Subgroups: 1})
			info := zmoq.Info{Largest: &zmoq.Location{Group: 2}}
			opts := zmoq.Options{Priority: 128, Fill: &zmoq.Fill{Priority: 128}}
			p, err := s.Publish(track, info, opts)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.Publish(track, info, opts); err != iox.ErrWouldBlock {
				t.Fatal("reserved slot", err)
			}
			now := time.Now()
			e.Step(now)
			switch outcome {
			case "reject":
				e.Input(0, wire.AppendFailure(wire.Failure{Code: 0x20}))
				e.End(0, nil)
			case "cancel":
				if err := p.Cancel(); err != nil {
					t.Fatal(err)
				}
			default:
				e.Input(0, []byte{7, 1, 0})
			}
			for range 5 {
				e.Step(now)
			}
			want := 0
			if outcome == "accept" {
				want = 1
			}
			if hints != 1 || closed != want || fills != want {
				t.Fatal(hints, closed, fills)
			}
			if outcome == "accept" && (l.stops != 0 || p.Finish() != nil) {
				t.Fatal("live publication lost")
			}
			next, err := s.Publish(track, info, opts)
			if id, ok := next.ID(); err != nil || !ok || id != 2 {
				t.Fatal("retry", id, ok, err)
			}
			if _, ok := retired.Largest(); ok {
				t.Fatal("inactive writer exposed a reused slot")
			}
		})
	}
}

func TestAcceptFillWait(t *testing.T) {
	var offer zmoq.Offer
	var hints, fills int
	e, l, _ := engineWithLimits(t, true, zmoq.Handler{
		OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) { offer = o },
		OnCapacity:  func(zmoq.Session) { hints++ },
		OnFill: func(_ zmoq.Publication, w zmoq.FetchWriter, _ zmoq.Fill) {
			fills++
			if err := w.Finish(); err != nil {
				t.Fatal(err)
			}
		},
	}, zmoq.Limits{Requests: 2, Subgroups: 1})
	now := time.Now()
	params := wire.Params{Priority: 128, Fill: &wire.Params{Priority: 128}}
	e.Remote(0, false)
	e.Input(0, wire.AppendSubscribe(nil, 0, track, params))
	e.Step(now)
	p, err := offer.Accept() // No largest location, no reservation.
	if err != nil {
		t.Fatal(err)
	}
	g, err := p.OpenSubgroup(group)
	if err != nil {
		t.Fatal(err)
	}
	e.Remote(8, false)
	e.Input(8, wire.AppendSubscribe(nil, 2, track, params))
	e.Step(now)
	last := zmoq.Location{Group: 1}
	if _, err := offer.AcceptInfo(zmoq.Info{Largest: &last, Properties: "\xff"}); err != zmoq.ErrState {
		t.Fatal("invalid properties", err)
	}
	if _, err := offer.AcceptAt(last); err != iox.ErrWouldBlock {
		t.Fatal("expected a retryable offer", err)
	}
	if ready, due, _ := e.Step(now); ready || due.IsZero() || len(l.data) != 0 || fills != 0 || hints != 0 {
		t.Fatal(ready, due, l.data, fills, hints)
	}
	if err := g.Reset(); err != nil {
		t.Fatal(err)
	}
	e.Step(now)
	if _, err := offer.AcceptAt(last); err != nil || fills != 1 || hints != 1 || l.stops != 0 {
		t.Fatal(err, fills, hints, l.stops)
	}
}

func TestFetchLargest(t *testing.T) {
	at := wire.Location{Group: 3, Object: 1}
	for _, last := range []*wire.Location{nil, &at} {
		var delivered bool
		e, _, s := engine(t, false, zmoq.Handler{OnEnd: func(_ zmoq.Delivery, err error) {
			delivered = err == nil
		}})
		sub, err := s.Fetch(track, zmoq.Options{Priority: 128, Filter: wire.Filter{Mode: zmoq.Between, Start: at, End: at}})
		if err != nil {
			t.Fatal(err)
		}
		e.Step(time.Now())
		e.Input(0, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128, Largest: last}}))
		e.Remote(7, true)
		e.Input(7, []byte{5, 0, 28, 3, 1, 128, 1, 42})
		// The request is still active after the object and before stream FIN.
		if got, ok := sub.Largest(); !delivered || sub.Session() != s || ok != (last != nil) || ok && got != at {
			t.Fatal("FETCH position", got, ok, delivered)
		}
		e.End(7, nil)
		e.End(0, nil)
		e.Step(time.Now())
	}
}

func TestFetchWriterLargest(t *testing.T) {
	limit := wire.Location{Group: 3, Object: 6}
	for _, last := range []*zmoq.Location{nil, {Group: 4}} {
		var w zmoq.FetchWriter
		e, _, _ := engine(t, true, zmoq.Handler{OnFetch: func(o zmoq.Offer, _ zmoq.Track) {
			var err error
			w, err = o.AcceptFetch(zmoq.Info{Largest: last})
			if err != nil {
				t.Fatal(err)
			}
		}})
		params := wire.Params{Priority: 128, Filter: wire.Filter{Mode: zmoq.Between, End: limit}}
		e.Remote(0, false)
		e.Input(0, wire.AppendMessage(nil, wire.Fetch, wire.Message{Track: track, Params: params}))
		e.Step(time.Now())
		if _, ok := w.ID(); !ok {
			t.Fatal("no active writer")
		}
		if last != nil {
			last.Group++ // The writer owns its snapshot.
		}
		if pos, ok := w.Largest(); ok != (last != nil) || ok && pos != (zmoq.Location{Group: 4}) {
			t.Fatal("unexpected snapshot", pos, ok)
		}
	}
}

func TestFillResetOnAbort(t *testing.T) {
	for _, outcome := range []string{"credit", "cancel", "disconnect"} {
		t.Run(outcome, func(t *testing.T) {
			var w zmoq.FetchWriter
			var closed error
			h := zmoq.Handler{
				OnFill:        func(_ zmoq.Publication, writer zmoq.FetchWriter, _ zmoq.Fill) { w = writer },
				OnFetchClosed: func(_ zmoq.FetchWriter, err error) { closed = err },
			}
			params := wire.Params{Priority: 128, Fill: &wire.Params{Priority: 128}}
			e, l, p := subscribe(t, h, params, zmoq.Info{Largest: &zmoq.Location{Group: 1}}, testLimits)
			if err := w.ResetWith(0x12); err != nil {
				t.Fatal(err)
			}
			l.cap = 1
			e.Step(time.Now())
			if err := p.Abort(0x12, ""); err != nil {
				t.Fatal(err)
			}
			e.Step(time.Now())
			if closed != nil || l.resets != 0 || !bytes.Equal(l.data, []byte{5}) {
				t.Fatalf("abandoned fill header %x, reset %d, closed %v", l.data, l.resets, closed)
			}
			switch outcome {
			case "credit":
				l.cap = 2
				e.Writable(7)
			case "cancel":
				e.Stopped(0, zmoq.ErrCanceled)
			case "disconnect":
				e.Lost(zmoq.ErrCanceled)
			}
			for range 4 {
				e.Step(time.Now())
			}
			if outcome == "credit" {
				err, ok := closed.(*zmoq.Error)
				if !ok || err.Scope != "stream" || err.Code != 0x12 || !bytes.Equal(l.data, []byte{5, 0}) || l.protected != 2 || l.resets != 1 || l.code != 0x12 {
					t.Fatal(l.data, l.protected, l.resets, l.code, closed)
				}
			} else if closed != zmoq.ErrCanceled || len(l.data) != 1 {
				t.Fatal(l.data, closed)
			}
		})
	}
}

func TestFillResetDuringSend(t *testing.T) {
	for _, closeSession := range []bool{false, true} {
		var w zmoq.FetchWriter
		var calls, closed int
		h := zmoq.Handler{
			OnFill: func(_ zmoq.Publication, writer zmoq.FetchWriter, _ zmoq.Fill) { w = writer },
			Allow: func(zmoq.Attempt) bool {
				if calls == 0 {
					if err := w.Reset(); err != nil {
						t.Fatal(err)
					}
				}
				return true
			},
			OnFetchClosed: func(_ zmoq.FetchWriter, err error) {
				closed++
				want := zmoq.ErrCanceled
				if closeSession {
					want = zmoq.ErrClosed
				}
				if err != want {
					t.Error(err)
				}
			},
		}
		params := wire.Params{Priority: 128, Fill: &wire.Params{Priority: 128}}
		e, l, p := subscribe(t, h, params, zmoq.Info{Largest: &zmoq.Location{Group: 1}}, testLimits)
		if err := w.Send(zmoq.Object{Group: group}, payload, func(n int, err error) {
			calls++
			if n != 0 || err != zmoq.ErrCanceled {
				t.Error(n, err)
			}
			if closeSession {
				if err := p.Session().Close(); err != nil {
					t.Fatal(err)
				}
			}
		}); err != nil {
			t.Fatal(err)
		}
		for range 4 {
			e.Step(time.Now())
		}
		want := []byte{5, 0} // Only the fill identifier may precede the reset.
		if closeSession {
			want = nil
		}
		if calls != 1 || closed != 1 || !bytes.Equal(l.data, want) {
			t.Fatalf("close %t: results %d, closes %d, bytes %x", closeSession, calls, closed, l.data)
		}
	}
}

func TestFillResetAfterClose(t *testing.T) {
	var w zmoq.FetchWriter
	var closed error
	h := zmoq.Handler{
		OnFill:        func(_ zmoq.Publication, writer zmoq.FetchWriter, _ zmoq.Fill) { w = writer },
		OnFetchClosed: func(_ zmoq.FetchWriter, err error) { closed = err },
	}
	params := wire.Params{Priority: 128, Fill: &wire.Params{Priority: 128}}
	e, l, p := subscribe(t, h, params, zmoq.Info{Largest: &zmoq.Location{Group: 1}}, testLimits)
	if err := p.Session().Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.ResetWith(0x12); err != zmoq.ErrClosed {
		t.Error("late reset", err)
	}
	e.Step(time.Now())
	if closed != zmoq.ErrClosed || len(l.data) != 0 {
		t.Fatal(closed, l.data)
	}
}

func TestFillResetPrefix(t *testing.T) {
	for _, state := range []string{"before write", "short", "borrowed", "empty FIN"} {
		t.Run(state, func(t *testing.T) {
			var w zmoq.FetchWriter
			var calls, closed int
			h := zmoq.Handler{
				OnFill: func(_ zmoq.Publication, writer zmoq.FetchWriter, _ zmoq.Fill) { w = writer },
				OnFetchClosed: func(_ zmoq.FetchWriter, err error) {
					closed++
					if err != zmoq.ErrCanceled {
						t.Error(err)
					}
				},
			}
			params := wire.Params{Priority: 128, Fill: &wire.Params{Priority: 128}}
			e, l, p := subscribe(t, h, params, zmoq.Info{Largest: &zmoq.Location{Group: 1}}, testLimits)
			now := time.Now()
			want := 1
			if state == "empty FIN" {
				want = 0
				if err := w.Finish(); err != nil {
					t.Fatal(err)
				}
			} else if err := w.Send(zmoq.Object{Group: group}, payload, func(n int, err error) {
				calls++
				if n != 0 || err != zmoq.ErrCanceled {
					t.Error(n, err)
				}
			}); err != nil {
				t.Fatal(err)
			}
			switch state {
			case "short":
				l.cap = 1
				e.Step(now)
			case "borrowed":
				l.async, l.data = true, make([]byte, 6)
				e.Step(now)
				l.async, l.data = false, nil
				if len(l.pending) <= 2 {
					t.Fatal("expected the prefix and first record on loan")
				}
			}
			if err := w.Reset(); err != nil {
				t.Fatal(err)
			}
			if state == "borrowed" {
				if ready, _, _ := e.Step(now); ready || calls != 0 || l.resets != 0 {
					t.Fatal("reset during loan", ready, calls, l.resets)
				}
				l.data = append(l.data, l.pending[0])
				e.Written(7, 1, iox.ErrWouldBlock)
			}
			e.Step(now)
			if calls != want {
				t.Fatal("result count", calls)
			}
			l.cap = 64
			e.Writable(7)
			for range 3 {
				e.Step(now)
			}
			if calls != want || closed != 1 || !bytes.Equal(l.data, []byte{5, 0}) || l.protected != 2 || l.resets != 1 || l.stops != 0 {
				t.Fatal(calls, closed, l.data, l.protected, l.resets, l.stops)
			}
			if _, err := p.OpenSubgroup(group); err != nil {
				t.Fatal("live publication", err)
			}
		})
	}
}
