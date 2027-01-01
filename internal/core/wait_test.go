// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package core_test

import (
	"bytes"
	"errors"
	"slices"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/core"
	"code.hybscloud.com/zmoq/internal/wire"
)

func TestRequestWait(t *testing.T) {
	e, l, s := engine(t, false, zmoq.Handler{})
	l.bidi, l.cap, l.noBidi = 8, 6, true
	if _, err := s.Subscribe(track); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	parked := func() {
		t.Helper()
		if ready, due, done := e.Step(now); ready || !due.IsZero() || done {
			t.Fatal(ready, due, done)
		}
	}
	parked()
	l.noBidi = false
	wakes := l.wakes
	e.Available(true)
	parked()
	if l.wakes != wakes || l.bidi != 8 {
		t.Fatal("unrelated stream credit")
	}
	e.Available(false)
	e.Available(false)
	parked()
	if l.wakes != wakes+1 || len(l.data) != 6 {
		t.Fatal(l.wakes-wakes, l.data)
	}
	l.async = true
	e.Writable(8)
	parked()
	if len(l.pending) < 2 {
		t.Fatal("missing suffix loan")
	}
	l.data = append(l.data, l.pending[0])
	l.async, l.cap = false, 64
	e.Written(8, 1, nil)
	parked()
	want := wire.AppendSubscribe(nil, 0, track, wire.Params{Priority: 128})
	if !bytes.Equal(l.data, want) {
		t.Fatalf("got %x, want %x", l.data, want)
	}
}

func TestCancelDuringRequestLoan(t *testing.T) {
	for _, finFirst := range []bool{false, true} {
		var ends, done int
		e, l, s := engineWithLimits(t, false, zmoq.Handler{
			OnObject: func(d zmoq.Delivery, _ zmoq.Object) {
				if err := d.Subscription().Cancel(); err != nil {
					t.Fatal(err)
				}
			},
			OnEnd: func(_ zmoq.Delivery, err error) {
				ends++
				if err != zmoq.ErrCanceled {
					t.Error(err)
				}
			},
			OnDone: func(_ zmoq.Subscription, err error) {
				done++
				if err != zmoq.ErrCanceled {
					t.Error(err)
				}
			},
		}, zmoq.Limits{Requests: 1})
		l.bidi = 8
		sub, err := s.Subscribe(track)
		if err != nil {
			t.Fatal(err)
		}
		now := time.Now()
		e.Step(now)
		e.Input(8, []byte{4, 2, 7, 0})
		l.async = true
		if err := sub.Pause(); err != nil {
			t.Fatal(err)
		}
		e.Step(now)
		if len(l.pending) == 0 {
			t.Fatal("missing update loan")
		}
		e.Remote(7, true)
		b := []byte{0x58, 7, 1, 128, 0, 3, 'a', 'b', 'c'}
		if n := e.Input(7, b); n != len(b) {
			t.Fatal(n)
		}
		if finFirst {
			e.End(7, nil)
		}
		e.Step(now)
		if ends != 1 || done != 0 {
			t.Fatal(finFirst, ends, done)
		}
		if !finFirst {
			e.End(7, nil)
		}
		if _, err := s.Subscribe(track); err != iox.ErrWouldBlock {
			t.Fatal("request slot before loan return", err)
		}
		l.async = false
		e.Written(8, 0, zmoq.ErrCanceled)
		e.Step(now)
		if _, err := s.Subscribe(track); err != nil || ends != 1 || done != 1 || sub.Cancel() != zmoq.ErrClosed {
			t.Fatal(finFirst, err, ends, done)
		}
	}
}

func TestUpdateFailureOrder(t *testing.T) {
	writeErr := errors.New("update write failed")
	for _, tc := range []struct {
		name string
		want error
	}{
		{"write first", writeErr},
		{"FIN first", zmoq.ErrState},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var result error
			var calls int
			e, _, _ := pendingUpdate(t, func(_ zmoq.Subscription, err error) {
				calls++
				result = err
			})
			e.Input(8, wire.AppendResult(nil, wire.PublishDone, 2, 0, ""))
			if tc.want == writeErr {
				e.Written(8, 1, writeErr)
				e.End(8, nil)
			} else {
				e.End(8, nil)
				e.Written(8, 1, writeErr)
			}
			for range 3 {
				e.Step(time.Now())
			}
			if calls != 1 || result != tc.want {
				t.Fatalf("got %d results with %v, want one with %v", calls, result, tc.want)
			}
		})
	}
}

func pendingUpdate(t *testing.T, done func(zmoq.Subscription, error)) (*core.Engine, *link, zmoq.Subscription) {
	t.Helper()
	e, l, s := engine(t, false, zmoq.Handler{OnDone: done})
	l.bidi = 8
	sub, err := s.Subscribe(track)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	e.Step(now)
	e.Input(8, []byte{4, 2, 7, 0})
	l.async = true
	if err := sub.Pause(); err != nil {
		t.Fatal(err)
	}
	e.Step(now)
	if len(l.pending) == 0 {
		t.Fatal("missing update loan")
	}
	return e, l, sub
}

func TestRequestDeadlineDuringLoan(t *testing.T) {
	var result error
	var calls int
	e, l, sub := pendingUpdate(t, func(_ zmoq.Subscription, err error) {
		calls++
		result = err
	})
	now := time.Now()
	until := now.Add(time.Minute)
	if err := sub.SetDeadline(until); err != nil {
		t.Fatal(err)
	}
	if ready, due, _ := e.Step(now); ready || !due.Equal(until) || len(l.pending) == 0 {
		t.Fatal(ready, due, l.pending)
	}
	for range 2 {
		if ready, due, _ := e.Step(until); ready || !due.IsZero() || calls != 0 || l.resets != 1 {
			t.Fatal(ready, due, calls, l.resets)
		}
	}
	e.Written(8, 1, zmoq.ErrCanceled)
	e.Step(until)
	if calls != 1 || result != zmoq.ErrTimeout || sub.Resume() != zmoq.ErrClosed {
		t.Fatal(calls, result)
	}
}

func TestSendWait(t *testing.T) {
	for _, tc := range []struct {
		name    string
		timeout uint64
		loan    bool
	}{
		{"writable", 0, false},
		{"writable with deadline", 60000, false},
		{"completion", 0, true},
		{"completion with deadline", 60000, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checks, results := 0, 0
			h := zmoq.Handler{Allow: func(a zmoq.Attempt) bool {
				if a.Group.ID == group.ID {
					checks++
				}
				return true
			}}
			e, l, p, g := publisher(t, h, wire.Params{ObjectTimeout: tc.timeout})
			now := time.Now()
			l.cap, l.async = 7, tc.loan
			if err := g.Send(0, payload, func(n int, err error) {
				results++
				if n != len(payload) || err != nil {
					t.Error(n, err)
				}
			}); err != nil {
				t.Fatal(err)
			}
			e.Step(now)
			ready, due, _ := e.Step(now)
			if ready || due.IsZero() != (tc.timeout == 0) || checks != 2 {
				t.Fatal(ready, due, checks)
			}

			// A different stream has credit. Neither its progress nor an
			// extra owner turn authorizes another attempt on the first.
			l.cap, l.async = 64, false
			sibling, err := p.OpenSubgroup(zmoq.Group{ID: 2})
			if err != nil {
				t.Fatal(err)
			}
			finished := false
			if err := sibling.Send(0, payload, func(n int, err error) {
				finished = n == len(payload) && err == nil
			}); err != nil {
				t.Fatal(err)
			}
			for range 3 {
				_, next, _ := e.Step(now)
				if !next.Equal(due) {
					t.Fatalf("deadline moved from %v to %v", due, next)
				}
			}
			if !finished || checks != 2 || results != 0 {
				t.Fatalf("sibling finished %v, permission checks %d, results %d", finished, checks, results)
			}
			switch {
			case tc.loan && tc.timeout != 0:
				e.Written(7, 1, iox.ErrWouldBlock)
				if ready, next, _ := e.Step(now); ready || !next.Equal(due) || checks != 2 || results != 0 {
					t.Fatal("partial completion", ready, next, checks, results)
				}
				e.Writable(7)
			case tc.loan:
				e.Written(7, 1, nil)
			default:
				e.Writable(7)
				e.Writable(7)
			}
			ready, due, _ = e.Step(now)
			if ready || !due.IsZero() || results != 1 || checks != 3 || !bytes.HasSuffix(l.data, []byte("bc")) {
				t.Fatal(ready, due, results, checks, l.data)
			}
		})
	}
}

func TestSendTimerReuse(t *testing.T) {
	// Use the first slot beyond a 64-bit workset word.
	e, l, p := subscribe(t, zmoq.Handler{}, wire.Params{ObjectTimeout: 60000}, zmoq.Info{}, zmoq.Limits{Subgroups: 65})
	for i := range 64 {
		if _, err := p.OpenSubgroup(zmoq.Group{ID: uint64(i + 3)}); err != nil {
			t.Fatal(err)
		}
	}
	g, err := p.OpenSubgroup(group)
	if err != nil {
		t.Fatal(err)
	}
	l.cap = 0
	now := time.Now()
	var results []error
	done := func(n int, err error) {
		if n != 0 {
			t.Error(n)
		}
		results = append(results, err)
	}
	o := zmoq.Object{Group: group, Size: uint64(len(payload))}
	if err := g.Forward(o, payload, now.Add(-time.Second), done); err != nil {
		t.Fatal(err)
	}
	_, first, _ := e.Step(now)
	if err := g.Reset(); err != nil {
		t.Fatal(err)
	}
	if _, due, _ := e.Step(now); !due.IsZero() {
		t.Fatal("canceled deadline", due)
	}

	o.Group.ID++
	next, err := p.OpenSubgroup(o.Group)
	if err != nil {
		t.Fatal(err)
	}
	if err := next.Forward(o, payload, now, done); err != nil {
		t.Fatal(err)
	}
	_, second, _ := e.Step(now)
	e.Writable(7) // The replacement now owns stream 11.
	if ready, due, _ := e.Step(first); ready || !due.Equal(second) || !first.Before(second) || len(results) != 1 {
		t.Fatal(ready, due, first, second, results)
	}
	if ready, due, _ := e.Step(second); ready || !due.IsZero() || len(results) != 2 || results[0] != zmoq.ErrCanceled || results[1] != zmoq.ErrTimeout {
		t.Fatal(ready, due, results)
	}
}

func TestSendWaitForOpen(t *testing.T) {
	checks := 0
	h := zmoq.Handler{Allow: func(zmoq.Attempt) bool { checks++; return true }}
	e, l, _, g := publisher(t, h, wire.Params{})
	l.noUni = true
	calls := 0
	if err := g.Send(0, payload, func(n int, err error) {
		calls++
		if n != len(payload) || err != nil {
			t.Error(n, err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	e.Step(now)
	l.noUni = false
	wakes := l.wakes
	e.Available(false)
	e.Writable(7)
	if ready, _, _ := e.Step(now); ready || checks != 1 || len(l.data) != 0 || l.wakes != wakes {
		t.Fatal("unrelated wake", ready, checks, l.data, l.wakes-wakes)
	}
	e.Available(true)
	e.Available(true)
	if l.wakes != wakes+1 {
		t.Fatal("open wakes", l.wakes-wakes)
	}
	e.Step(now)
	e.Step(now)
	if calls != 1 || checks != 3 {
		t.Fatal(calls, checks)
	}
}

func TestRecheckDuringSendTurn(t *testing.T) {
	for _, tc := range []struct {
		name     string
		priority byte
		checks   int
	}{
		{"sibling first", 127, 1},
		{"sibling last", 129, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var want zmoq.Attempt
			checks := 0
			h := zmoq.Handler{Allow: func(a zmoq.Attempt) bool {
				if a.Group.ID == group.ID {
					checks++
					if a != want {
						t.Errorf("got %+v, want %+v", a, want)
					}
				}
				return true
			}}
			e, l, p, g := publisher(t, h, wire.Params{ObjectTimeout: 60000})
			want = zmoq.Attempt{Publication: p, Group: group, ID: 2}
			results := 0
			if err := g.Send(want.ID, payload, func(n int, err error) {
				results++
				if n != len(payload) || err != nil {
					t.Error(n, err)
				}
			}); err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			l.async = true
			e.Step(now)
			_, due, _ := e.Step(now)
			// A partial completion can use the queued check and its deadline.
			wakes := l.wakes
			p.Session().Recheck()
			e.Written(7, 1, iox.ErrWouldBlock)
			if l.wakes != wakes+1 {
				t.Fatalf("got %d wakes for one queued check", l.wakes-wakes)
			}
			l.async = false
			want.Accepted = 1
			checks = 0

			// A notification before the blocked sender's turn is covered by
			// the queued check. A later notification needs another turn.
			sibling, err := p.OpenSubgroup(zmoq.Group{ID: 2, Priority: tc.priority})
			if err != nil {
				t.Fatal(err)
			}
			if err := sibling.Send(0, nil, func(_ int, err error) {
				if err != nil {
					t.Fatal(err)
				}
				p.Session().Recheck()
			}); err != nil {
				t.Fatal(err)
			}
			wakes = l.wakes
			for range 2 {
				if _, next, _ := e.Step(now); due.IsZero() || !next.Equal(due) {
					t.Fatalf("deadline moved from %v to %v", due, next)
				}
			}
			if checks != tc.checks || l.wakes-wakes != tc.checks-1 || results != 0 {
				t.Fatalf("checks %d, extra wakes %d, results %d", checks, l.wakes-wakes, results)
			}
			l.data = nil
			e.Writable(7)
			e.Step(now)
			if results != 1 || !bytes.Equal(l.data, payload[1:]) {
				t.Fatal(results, l.data)
			}
		})
	}
}

func TestRecheckBeforeWritten(t *testing.T) {
	checks, calls := 0, 0
	allowed := true
	h := zmoq.Handler{Allow: func(zmoq.Attempt) bool {
		checks++
		return allowed
	}}
	e, l, p, g := publisher(t, h, wire.Params{SubgroupTimeout: 60000})
	l.async = true
	if err := g.Send(0, payload, func(n int, err error) {
		calls++
		if n != 1 || err != zmoq.ErrDenied {
			t.Error(n, err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	e.Step(now)
	e.Step(now)
	if err := g.FinishAt(now); err != nil {
		t.Fatal(err)
	}
	if ready, due, _ := e.Step(now); ready || !due.Equal(now.Add(time.Minute)) || checks != 2 {
		t.Fatal("FIN while waiting", ready, due, checks)
	}
	wakes := l.wakes
	allowed = false
	p.Session().Recheck()
	p.Session().Recheck()
	if l.wakes != wakes+1 {
		t.Fatal("recheck wakes", l.wakes-wakes)
	}
	if ready, due, _ := e.Step(now); ready || !due.IsZero() || l.resets != 1 || calls != 0 || checks != 3 {
		t.Fatal("revoked loan", ready, due, l.resets, calls, checks)
	}
	if l.wakes != wakes+1 {
		t.Fatal("reset woke the owner before the loan returned")
	}
	e.Written(7, 1, errors.New("transport stopped"))
	if l.wakes != wakes+2 {
		t.Fatal("completion wakes", l.wakes-wakes-1)
	}
	e.Step(now)
	if calls != 1 || checks != 3 || l.resets != 1 {
		t.Fatal(calls, checks, l.resets)
	}
}

func TestFinishDuringSend(t *testing.T) {
	for _, when := range []string{"before", "allow", "result"} {
		t.Run(when, func(t *testing.T) {
			now := time.Now()
			var g zmoq.Subgroup
			finish := func() {
				if err := g.FinishAt(now); err != nil {
					t.Fatal(err)
				}
			}
			var accepted []int
			h := zmoq.Handler{Allow: func(a zmoq.Attempt) bool {
				if a.ID != 2 {
					t.Fatal(a)
				}
				accepted = append(accepted, a.Accepted)
				if when == "allow" && len(accepted) == 2 {
					finish()
				}
				return true
			}}
			e, l, _, g := publisher(t, h, wire.Params{SubgroupTimeout: 60000})
			l.cap = 7 // Header and one payload byte.
			calls := 0
			if err := g.Send(2, payload, func(n int, err error) {
				calls++
				if n != len(payload) || err != nil {
					t.Fatal(n, err)
				}
				if when == "result" {
					finish()
				}
			}); err != nil {
				t.Fatal(err)
			}
			if when == "before" {
				finish()
			}
			e.Step(now)
			wakes := l.wakes
			for range 2 {
				ready, due, _ := e.Step(now)
				if ready || l.wakes != wakes || len(accepted) != 2 || calls != 0 {
					t.Errorf("blocked send: ready %v, extra wakes %d, accepted %v, results %d", ready, l.wakes-wakes, accepted, calls)
				}
				if when != "result" && !due.Equal(now.Add(time.Minute)) {
					t.Fatal("lost FIN deadline", due)
				}
			}
			l.cap = 64
			e.Writable(7)
			e.Step(now)
			_, due, _ := e.Step(now)
			if !slices.Equal(accepted, []int{0, 0, 1, len(payload)}) || calls != 1 || !due.Equal(now.Add(time.Minute)) {
				t.Fatal("FIN", accepted, calls, due)
			}
		})
	}
}

func TestFinishDuringRecheck(t *testing.T) {
	now := time.Now()
	var g zmoq.Subgroup
	allowed := true
	h := zmoq.Handler{Allow: func(zmoq.Attempt) bool {
		if allowed {
			return true
		}
		if err := g.FinishAt(now); err != nil {
			t.Fatal(err)
		}
		return false
	}}
	e, l, p, g := publisher(t, h, wire.Params{SubgroupTimeout: 60000})
	l.async = true
	calls := 0
	if err := g.Send(0, payload, func(n int, err error) {
		calls++
		if n != 1 || err != zmoq.ErrDenied {
			t.Error(n, err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	e.Step(now)
	e.Step(now)
	allowed = false
	p.Session().Recheck()
	for range 2 {
		if ready, due, _ := e.Step(now); ready || !due.IsZero() || l.resets != 1 || calls != 0 {
			t.Fatal("revoked FIN", ready, due, l.resets, calls)
		}
	}
	e.Written(7, 1, nil)
	e.Step(now)
	if calls != 1 || l.resets != 1 {
		t.Fatal(calls, l.resets)
	}
}

func TestWrittenBeforeRecheck(t *testing.T) {
	allowed := true
	h := zmoq.Handler{Allow: func(zmoq.Attempt) bool { return allowed }}
	e, l, p, g := publisher(t, h, wire.Params{})
	l.async = true
	stop := errors.New("transport stopped")
	calls := 0
	if err := g.Send(0, payload, func(n int, err error) {
		calls++
		if n != 1 || err != stop {
			t.Error(n, err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	e.Step(now)
	e.Step(now)
	e.Written(7, 1, stop)
	allowed = false
	p.Session().Recheck()
	e.Step(now)
	if calls != 1 || l.resets != 1 {
		t.Fatal(calls, l.resets)
	}
}

func TestShutdownDuringSend(t *testing.T) {
	for _, event := range []string{"write first", "stop first", "reset first", "late write", "late stop", "late reset"} {
		t.Run(event, func(t *testing.T) {
			var calls, closes int
			e, l, p, g := publisher(t, zmoq.Handler{OnClose: func(_ zmoq.Session, err error) {
				closes++
				if calls != 1 || err != nil {
					t.Error(calls, err)
				}
			}}, wire.Params{})
			l.async = true
			want := zmoq.ErrClosed
			if err := g.Send(0, payload, func(n int, err error) {
				calls++
				if n != 1 || err != want {
					t.Errorf("result (%d, %v), want (1, %v)", n, err, want)
				}
			}); err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			e.Step(now)
			e.Step(now)
			if !bytes.Equal(l.pending, payload) {
				t.Fatal("missing payload loan")
			}
			if err := g.Finish(); err != nil {
				t.Fatal(err)
			}
			switch event {
			case "write first":
				want = errors.New("write failed")
				e.Written(7, 1, want)
			case "stop first":
				want = &zmoq.Error{Scope: "stop", Code: 1}
				e.Stopped(7, want)
			case "reset first":
				want = zmoq.ErrCanceled
				if err := g.Reset(); err != nil {
					t.Fatal(err)
				}
			}
			if err := p.Session().Close(); err != nil {
				t.Fatal(err)
			}
			// The transport can report a stop or completion before the next Step.
			switch event {
			case "late stop":
				e.Stopped(7, nil)
			case "late reset":
				if err := g.Reset(); err != zmoq.ErrClosed {
					t.Error("late reset", err)
				}
			}
			// A duplicate completion cannot advance the prefix or change the cause.
			e.Written(7, 1, errors.New("late write failure"))
			for range 3 {
				e.Step(now)
			}
			if calls != 1 || closes != 1 {
				t.Fatal(calls, closes)
			}
		})
	}
}

func TestShutdownDuringUpdate(t *testing.T) {
	lost := errors.New("connection lost")
	for _, event := range []string{"stop first", "late stop", "late write"} {
		var calls int
		want := lost
		e, _, _ := pendingUpdate(t, func(_ zmoq.Subscription, err error) {
			calls++
			if err != want {
				t.Errorf("%s: got %v, want %v", event, err, want)
			}
		})
		if event == "stop first" {
			e.Stopped(8, nil)
			want = zmoq.ErrCanceled
		}
		e.Lost(lost)
		if event == "late stop" {
			e.Stopped(8, nil)
		}
		e.Written(8, 1, errors.New("update failed"))
		e.Step(time.Now())
		if calls != 1 {
			t.Fatal(event, calls)
		}
	}
}

func TestCancelBeforeResume(t *testing.T) {
	for _, closeSession := range []bool{false, true} {
		var paused zmoq.Delivery
		var active zmoq.Subscription
		var ends, streams, done int
		e, l, s := engine(t, false, zmoq.Handler{
			OnData: func(d zmoq.Delivery, _ []byte) int {
				paused = d
				return 1
			},
			OnEnd: func(_ zmoq.Delivery, err error) {
				ends++
				if err != zmoq.ErrCanceled {
					t.Error("delivery", err)
				}
			},
			OnSubgroupEnd: func(_ zmoq.Subscription, _ zmoq.Group, err error) {
				streams++
				if ends != 1 || err != zmoq.ErrCanceled {
					t.Error("subgroup", ends, err)
				}
			},
			OnDone: func(sub zmoq.Subscription, err error) {
				if err != zmoq.ErrCanceled {
					t.Fatal(err)
				}
				if sub == active {
					done++
					if streams != 1 {
						t.Error("subscription ended before its stream")
					}
					return
				}
				// The active request has already had its turn.
				if err := active.Cancel(); err != nil {
					t.Fatal(err)
				}
				if closeSession {
					if err := sub.Session().Close(); err != nil {
						t.Fatal(err)
					}
				}
			},
		})
		var err error
		active, err = s.Subscribe(track)
		if err != nil {
			t.Fatal(err)
		}
		other, err := s.Subscribe(zmoq.Track{Namespace: []string{"s"}, Name: "other"})
		if err != nil {
			t.Fatal(err)
		}
		now := time.Now()
		e.Step(now)
		e.Input(0, []byte{4, 2, 7, 0})
		e.Input(4, []byte{4, 2, 8, 0})
		e.Remote(7, true)
		e.Input(7, []byte{0x58, 7, 1, 128, 0, 3, 'a', 'b', 'c'})
		if err := paused.Resume(); err != nil {
			t.Fatal(err)
		}
		if err := other.Cancel(); err != nil {
			t.Fatal(err)
		}
		for range 3 {
			e.Step(now)
		}
		if l.resumes != 0 || ends != 1 || streams != 1 || done != 1 {
			t.Errorf("close %t: resumes %d, ends %d, streams %d, done %d", closeSession, l.resumes, ends, streams, done)
		}
	}
}

type controlLoan struct{ link }

func (l *controlLoan) Write(_ uint64, p []byte, _ bool) (int, error) {
	l.pending = p
	return 0, core.ErrPending
}

func TestControlWriteFailure(t *testing.T) {
	failed := errors.New("control write failed")
	lost := errors.New("connection lost")
	for _, tc := range []struct {
		name      string
		ready     bool
		lossFirst bool
	}{
		{"SETUP", false, false},
		{"GOAWAY", true, false},
		{"loss before SETUP result", false, true},
		{"loss before GOAWAY result", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var s zmoq.Session
			var calls int
			var openErr, closeErr error
			h := zmoq.Handler{
				OnReady:     func(session zmoq.Session) { s = session },
				OnOpenError: func(err error) { calls++; openErr = err },
				OnClose:     func(_ zmoq.Session, err error) { calls++; closeErr = err },
			}
			l := &controlLoan{}
			l.uni = 2
			e, err := core.New(core.Opening{WebTransport: true}, zmoq.Config{Handler: h, Limits: testLimits}, l)
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			e.Step(now)
			if tc.ready {
				e.Written(2, len(l.pending), nil)
				l.pending = nil
				e.Remote(3, true)
				e.Input(3, wire.AppendSetup(nil, "", ""))
				e.Step(now)
				if err := s.GoAway("", 0); err != nil {
					t.Fatal(err)
				}
				e.Step(now)
			}
			if len(l.pending) == 0 {
				t.Fatal("missing control write")
			}
			want := failed
			if tc.lossFirst {
				want = lost
				e.Lost(lost)
				if _, _, retired := e.Step(now); retired {
					t.Fatal("retired with a control write pending")
				}
			}
			e.Written(2, 1, failed)
			if calls != 0 {
				t.Fatal("inline callback", openErr, closeErr)
			}
			if tc.ready {
				if _, err := s.Subscribe(track); err != zmoq.ErrClosed {
					t.Error("subscription after control failure", err)
				}
			}
			if !tc.lossFirst {
				e.Lost(lost)
			}
			if _, _, retired := e.Step(now); !retired || calls != 1 {
				t.Fatal("retirement", retired, calls)
			}
			if tc.ready && closeErr != want || !tc.ready && openErr != want {
				t.Fatalf("OnOpenError %v, OnClose %v, want %v", openErr, closeErr, want)
			}
		})
	}
}
